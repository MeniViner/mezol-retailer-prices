"""Checkpoint a single approved pilot window to a private Git state repository."""

import argparse
import os
import re
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, build_opener

from object_storage.backends import MAX_OBJECT
from source_gate import bounded

from .__main__ import emit, worktree
from .plan import Plan, ZONE, instant
from .restart import authorize
from .runner import (
    EXECUTOR,
    STORAGE_LIMITS,
    CheckpointError,
    Paths,
    clock_now,
    error_code,
    run_due,
    summarize,
)

PRIVATE_REPOSITORY = 'MeniViner/mezol-retailer-shadow-state'
BRANCH = 'refs/heads/main'
MAX_STATE = STORAGE_LIMITS['storage_bytes'] + 5_000_000


def git(root, *args, result_codes=(0,)):
    # Keep credentials, filenames and remote errors out of the public job logs.
    try:
        result = subprocess.run(
            ['git', '-C', str(root), *args],
            capture_output=True, text=True, timeout=90, check=False,
            env={**os.environ, 'GIT_TERMINAL_PROMPT': '0'},
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CheckpointError('Private state Git operation was not confirmed') from exc
    if result.returncode not in result_codes:
        raise CheckpointError('Private state Git operation was rejected')
    return result


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def require_private(root):
    url = git(root, 'remote', 'get-url', '--push', 'origin').stdout.strip()
    if url != 'git@github.com:' + PRIVATE_REPOSITORY + '.git':
        raise CheckpointError('Unexpected private state origin')
    # The SSH key admits exactly this personal private repository. Independently
    # refuse to use it whenever unauthenticated GitHub metadata becomes visible.
    try:
        with build_opener(NoRedirect()).open('https://api.github.com/repos/' + PRIVATE_REPOSITORY, timeout=10):
            pass
    except HTTPError as exc:
        if exc.code == 404:
            return
        raise CheckpointError('Private state visibility could not be verified') from exc
    except OSError as exc:
        raise CheckpointError('Private state visibility could not be verified') from exc
    raise CheckpointError('State repository is publicly visible')


def check_tree(root, limit=MAX_STATE):
    total = 0
    for directory, folders, files in os.walk(root):
        for name in folders + files:
            file = Path(directory, name)
            if file.is_symlink() or not (file.is_dir() or file.is_file()):
                raise CheckpointError('Private state must contain ordinary files and directories')
            if file.is_file():
                size = file.stat().st_size
                total += size
                if size > MAX_OBJECT or total > limit:
                    raise CheckpointError('Private state exceeds its checkpoint budget')


@dataclass(frozen=True)
class GitCheckpoint:
    root: Path
    journal: Path
    verify_origin: Callable[[Path], None]

    def __call__(self, report):
        # A sweep can produce up to 28 misses without touching the source.
        if report['status'] != 'missed':
            self.flush(report)

    def flush(self, report):
        # Preserve the release pointer, complete published object set and SQLite
        # operation ledger with the receipt. Skip absolute-path config and scratch.
        durable = [self.journal / name for name in ('plan.json', 'slots', 'object-storage')]
        for path in durable:
            if path.is_dir():
                check_tree(path)
        git(self.root, 'add', '--all', '--force', '--',
            *(str(path.relative_to(self.root)) for path in durable if path.exists()))
        changes = git(self.root, 'diff', '--cached', '--quiet', result_codes=(0, 1))
        if changes.returncode == 0:
            raise CheckpointError('Private state transition produced no staged changes')
        git(self.root, '-c', 'core.hooksPath=/dev/null', '-c', 'commit.gpgsign=false',
            '-c', 'user.name=MeZol shadow runner',
            '-c', 'user.email=mezol-shadow-runner@users.noreply.github.com',
            'commit', '-m', f"Shadow {report['slot_id']} {report['status']} [skip ci]")
        # No force, merge, rebase or automatic retry on unknown outcomes.
        self.verify_origin(self.root)
        git(self.root, '-c', 'core.hooksPath=/dev/null', 'push', 'origin', f'HEAD:{BRANCH}')


def window(root, approved):
    if not re.fullmatch(r'[a-f0-9]{64}', approved or '') or root.is_symlink():
        raise ValueError('Expected the approved plan digest and a private state checkout')
    state = root.resolve(strict=True)
    if Path(git(state, 'rev-parse', '--show-toplevel').stdout.strip()).resolve() != state:
        raise ValueError('Expected the root of the private state checkout')
    require_private(state)
    if git(state, 'status', '--porcelain', '--untracked-files=all').stdout:
        raise ValueError('Start with a fresh private state checkout')
    active = state / 'windows' / approved
    if not active.is_dir() or active.resolve() != active or active.parent.is_symlink():
        raise ValueError('No private window matches the approved plan digest')
    check_tree(active, limit=MAX_STATE + 9_000_000)
    plan_file = active / 'pilot-plan.json'
    bounded(plan_file)
    plan = Plan.read(plan_file)
    paths = Paths(active / 'runtime', GitCheckpoint(state, active / 'runtime' / EXECUTOR, require_private))
    return plan, plan_file, paths


def run(args, clock=clock_now):
    plan, plan_file, paths = window(args.state_repo, args.approved_digest)
    if args.stop_after != date.fromisoformat(plan.slots[-1].local_date) + timedelta(days=1):
        raise ValueError('Stop time must allow one day to reconcile the approved window')
    if args.mode == 'run-due' and instant(clock()).astimezone(ZONE).date() > args.stop_after:
        return {'status': 'stopped'}
    revision = worktree(plan)
    if revision['dirty'] or revision['head'] != args.reader_sha:
        raise ValueError('Use the clean approved reader revision')
    authorize(plan, plan_file, paths, revision['head'], clock, args.approved_digest, plan_file.parent / 'review')
    before = summarize(paths, plan, clock)
    if args.mode == 'preflight' or before['terminal_slots'] == before['slots_expected']:
        return {
            'status': 'preflight' if args.mode == 'preflight' else 'finished',
            'planned': before['slots_expected'], 'terminal': before['terminal_slots'],
            'fresh': before['fresh_reference_slots'], 'missed': before['missed_slots'],
            'expired_unrecorded': before['expired_unrecorded'],
        }
    result = run_due(paths, plan, revision['head'], clock=clock)
    if result['events'] and result['events'][-1]['status'] == 'missed':
        paths.checkpoint.flush(result['events'][-1])
    latest = summarize(paths, plan, clock)
    return {
        'status': result['status'], 'outcomes': [row['status'] for row in result['events']],
        'planned': latest['slots_expected'], 'terminal': latest['terminal_slots'],
        'fresh': latest['fresh_reference_slots'], 'missed': latest['missed_slots'],
        'expired_unrecorded': latest['expired_unrecorded'],
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['preflight', 'run-due'])
    parser.add_argument('--state-repo', type=Path, required=True)
    parser.add_argument('--approved-digest', required=True)
    parser.add_argument('--reader-sha', required=True)
    parser.add_argument('--stop-after', type=date.fromisoformat, required=True)
    try:
        result = run(parser.parse_args(argv))
        emit(result)
        return 2 if result['status'] == 'blocked' else 0
    except (CheckpointError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        emit({'status': 'blocked', 'failure_code': error_code(exc)})
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
