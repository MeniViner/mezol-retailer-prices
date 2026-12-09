"""Run due MeZol shadow slots locally or inspect them without writing."""
import argparse
import json
from datetime import date
from pathlib import Path
import subprocess

from .pipeline import verify_bootstrap
from .restart import authorize, propose
from .plan import Plan
from .runner import Paths, clock_now, error_code, run_due, summarize

REPO = Path(__file__).resolve().parents[1]


def worktree(plan):
    commands = {'head': ['rev-parse', 'HEAD'],
                'status': ['status', '--porcelain', '--untracked-files=normal']}
    result = {key: subprocess.check_output(['git', '-C', str(REPO), *args], text=True).strip()
              for key, args in commands.items()}
    pinned = plan.baseline['mezol-retailer-prices']
    check = subprocess.run(['git', '-C', str(REPO), 'merge-base', '--is-ancestor', pinned, result['head']],
                           capture_output=True, check=False)
    if check.returncode:
        raise ValueError('Pilot code is outside the pinned H ancestry')
    return {'head': result['head'], 'dirty': bool(result['status']), 'h_baseline': pinned}


def emit(value):
    print(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest='command', required=True)
    for name in ('run-due', 'status', 'preflight', 'propose'):
        command = modes.add_parser(name)
        command.add_argument('--plan', type=Path, required=True)
        command.add_argument('--state-dir', type=Path, required=True)
        if name == 'propose':
            command.add_argument('--first-date', type=date.fromisoformat, help='Default tomorrow in Israel')
            command.add_argument('--destination', type=Path, help='Only prepare a new inactive window in an unused directory')
        if name == 'run-due':
            command.add_argument('--approved-plan-sha256')
            command.add_argument('--review-dir', type=Path)
        if name in ('run-due', 'preflight'):
            command.add_argument('--incremental-dir', type=Path)
            command.add_argument('--history-dir', type=Path)
    args = parser.parse_args()
    try:
        plan = Plan.read(args.plan)
        paths = Paths(args.state_dir.resolve())
        if 'bootstrap' in paths.runtime.parts or paths.root.is_symlink():
            raise ValueError('Use the pilot runtime directory, outside the bootstrap output')
        git = worktree(plan)
        incremental = getattr(args, 'incremental_dir', None)
        history = getattr(args, 'history_dir', None)
        if history and not incremental or any(path and not path.is_dir() for path in (incremental, history)):
            raise ValueError('C history requires a readable incremental snapshot directory')
        if args.command == 'propose':
            if git['dirty'] and args.destination:
                raise ValueError('Preparing an inactive plan requires a clean Git revision')
            emit(propose(args.plan, paths, plan, git['head'], clock_now,
                         first_date=args.first_date, destination=args.destination))
            return 0
        if args.command != 'run-due':
            summary = summarize(paths, plan, clock_now)
            summary.update(worktree=git, incremental_supplied=incremental is not None,
                           history_supplied=history is not None)
            bootstrap = paths.runtime/'bootstrap'
            if args.command == 'preflight' and (bootstrap/'result.json').is_file():
                try:
                    result, files, source_at = verify_bootstrap(bootstrap, clock_now)
                    summary['bootstrap'] = {'status': 'read_only_verified', 'release_id': result['release_id'],
                                            'objects': len(files), 'source_at': source_at.isoformat()}
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    summary['bootstrap'] = {'status': 'unusable', 'failure_code': error_code(exc)}
            emit(summary)
            return 0
        if git['dirty']:
            emit({'status': 'blocked', 'failure_code': 'dirty_worktree', 'head': git['head']})
            return 2
        authorize(plan, args.plan, paths, git['head'], clock_now, args.approved_plan_sha256, args.review_dir)
        result = run_due(paths, plan, git['head'], incremental=incremental, history=history)
        emit(result)
        return 2 if result['status'] == 'blocked' else 0
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        result = {'status': 'blocked', 'failure_code': error_code(exc)}
        if type(exc) is ValueError:
            # These errors originate in local plan/worktree validation.
            result['reason'] = str(exc)
        emit(result)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
