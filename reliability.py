"""Build a verified national candidate. The CLI never deploys to Pages or S3."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from jsonschema import Draft202012Validator, FormatChecker

from audit import audit, stamp, strict_json, verify_shard
from audit_identity import split_key
from collector_http import Budget, SafeClient
from incremental.history import export_partitions
from object_storage.__main__ import repository, release_files
from object_storage.backends import Conflict
from observation_bridge import bridge, digest
from refresh import BASE, CHAINS, run
from run_slots import resolve

HERE = Path(__file__).resolve().parent
DIRECTORY = 'https://meniviner.github.io/mezol-ashkelon-feed/national-directory.json'
TRANSIENT = {'server_error', 'transport', 'TimeoutError', 'ConnectionResetError'}
BLOCKED = {'rate_limited', 'access_denied', 'circuit_open', 'request_budget', 'byte_budget', 'deadline'}
OVER_HOST = 'pub-63c02556dabd4956af9500eb8fe7198c.r2.dev'
SHARED_LIMITS = {'over.org.il': 360, OVER_HOST: 240, 'api.priceil.dev': 12,
                 'meniviner.github.io': 900, 'publishedprices.co.il': 1000,
                 'binaprojects.com': 1000, 'laibcatalog.co.il': 450}
SHARED_INTERVALS = {'over.org.il': 2.2, OVER_HOST: 2.2, 'meniviner.github.io': .12}


def now():
    return datetime.now(timezone.utc)


def write(path, doc):
    tmp = path.with_name(path.name+'.tmp')
    tmp.write_bytes(json.dumps(doc, ensure_ascii=False, allow_nan=False, separators=(',', ':'),
                               sort_keys=True).encode())
    tmp.replace(path)


def checksum(data):
    return hashlib.sha256(data).hexdigest()


def parse_index(chain, raw):
    doc = strict_json(raw)
    if not isinstance(doc, dict) or not isinstance(doc.get('stores'), dict):
        raise ValueError('invalid_index')
    names = set()
    for key, entry in doc['stores'].items():
        source, sub, num = split_key(key)
        if (source != chain or (sub, num) in names or not isinstance(entry, dict)
                or not digest(entry.get('sha256'))):
            raise ValueError('invalid_index_entry')
        names.add((sub, num))
    return doc


def read_optional(client, url, *, limit):
    result = client.get(url, max_bytes=limit, params={'capture':uuid4().hex},
                        headers={'Cache-Control': 'no-cache'})
    return None if result.status_code == 404 else result.raise_for_status().content


def restore(chain, prior_root, cache, pages, release):
    """Only the current public index can authorize a cached or recovered shard."""
    folder = chain.replace(':', '-')
    dest = prior_root/folder
    dest.mkdir()
    raw = read_optional(pages, BASE+folder+'/index.json', limit=2_000_000)
    if release:
        expected = release['indexes'].get(chain)
        if (raw is None and expected is not None or
                raw is not None and checksum(raw) != expected):
            raise ValueError('published_index_changed')
    if raw is None:
        return {'stores': {}, 'aliases': {}}, 0
    doc = parse_index(chain, raw)
    hits = 0
    for key, entry in doc['stores'].items():
        _, sub, num = split_key(key)
        name = f'{sub}-{num}.gz'
        cached = cache/folder/name if cache else None
        if cached and cached.is_file() and not cached.is_symlink() and cached.stat().st_size <= 8_000_000:
            body = cached.read_bytes()
            if checksum(body) == entry['sha256']:
                (dest/name).write_bytes(body)
                hits += 1
                continue
        body = pages.get(BASE+folder+'/'+name, max_bytes=8_000_000).raise_for_status().content
        if checksum(body) != entry['sha256']:
            raise ValueError('published_shard_digest_mismatch')
        (dest/name).write_bytes(body)
    (dest/'index.json').write_bytes(raw)
    return doc, hits


def valid_candidate(chain, root, previous):
    doc = parse_index(chain, (root/chain.replace(':','-')/'index.json').read_bytes())
    for key, entry in previous['stores'].items():
        candidate = doc['stores'].get(key, {})
        before, after = (stamp(item.get('stamp'), legacy=True) for item in (entry, candidate))
        if (not candidate or candidate.get('gln') != entry.get('gln')
                or candidate.get('sha256') != entry['sha256'] and before and (not after or after < before)):
            raise ValueError('previous_branch_lost_or_regressed')
    results = {key: verify_shard(root, key, entry) for key, entry in doc['stores'].items()}
    if any(r['availability'] != 'verified' for r in results.values()):
        raise ValueError('candidate_shard_invalid')
    return doc, results


def collect_chain(chain, root, prior_root, previous, budget, direct_only, collector, wait, allow_retry):
    folder = chain.replace(':', '-')
    dest = root/folder
    shutil.copytree(prior_root/folder, dest, copy_function=os.link)
    reports, attempts = [], []
    reason = None
    for attempt in range(2 if allow_retry else 1):
        started = monotonic()
        reason = None
        snapshot = prior_root/folder
        if attempt:
            snapshot = prior_root/(folder+'-retry')
            try:
                valid_candidate(chain, root, previous)
            except (OSError, ValueError, KeyError, TypeError):
                break  # Do not make another attempt on unverified state.
            shutil.copytree(dest, snapshot, copy_function=os.link)
        try:
            collector(chain, direct_only, root=root, budget=budget, prepared=True)
        except Exception as exc:
            reason = getattr(exc, 'code', type(exc).__name__)
        path = dest/'observations.json'
        report = strict_json(path.read_bytes()) if path.exists() else {}
        path.unlink(missing_ok=True)
        if reason:
            # Keep the verified input to this attempt, including good branches
            # from the first pass when the targeted retry gets interrupted.
            shutil.rmtree(dest)
            shutil.copytree(snapshot, dest, copy_function=os.link)
        elif report:
            reports.append(report)
        codes = set(report.get('errors', {}))
        codes.update(stage['code'] for row in report.get('observations', [])
                     for stage in row['stages'].values() if stage.get('status') == 'failed')
        if reason:
            codes.add(reason)
        attempts.append({'seconds': round(monotonic()-started, 3), 'errors': sorted(codes)})
        if attempt or not codes.intersection(TRANSIENT) or codes & BLOCKED or not allow_retry:
            break
        wait(2)
    try:
        doc, results = valid_candidate(chain, root, previous)
    except (OSError, ValueError, KeyError, TypeError):
        reason = 'candidate_rejected'
        shutil.rmtree(dest)
        shutil.copytree(prior_root/folder, dest, copy_function=os.link)
        if previous['stores']:
            doc, results = valid_candidate(chain, root, previous)
        else:
            shutil.rmtree(dest)
            doc, results = previous, {}
        reports.clear()
    if doc['stores']:
        referenced = {f'{split_key(key)[1]}-{split_key(key)[2]}.gz' for key in doc['stores']}
        for path in dest.glob('*.gz'):
            if path.name not in referenced:
                path.unlink()
    elif dest.exists():
        shutil.rmtree(dest)
    if reason:
        attempts[-1]['errors'] = sorted(set(attempts[-1]['errors']) | {reason})
    status = 'failed' if not doc['stores'] else 'degraded' if attempts[-1]['errors'] else 'healthy'
    return doc, results, [row for report in reports for row in report['observations']], {
        'status': status, 'attempts': attempts, 'stores': len(results),
        'requests': sum(budget.requests.values()), 'bytes': budget.bytes,
    }


def build(output, run_id, *, cache=None, direct_only=False, target=None, slot=None, collector=run, wait=sleep,
          pages=None, chains=None, make_report=None):
    started = monotonic()
    started_at = now().isoformat()
    chains = CHAINS if chains is None else chains
    pages_budget = Budget(requests=3000, per_domain=3000, interval=.06, bytes_limit=1_000_000_000,
                          deadline=started+22*60)
    pages = pages or SafeClient({'meniviner.github.io'}, pages_budget)
    root_budget = Budget(requests=8300, per_domain=800, domain_limits=SHARED_LIMITS,
                         domain_intervals=SHARED_INTERVALS, bytes_limit=1_500_000_000)
    current = read_optional(pages, BASE+'publication.json', limit=1_000_000)
    current = strict_json(current) if current is not None else None
    if current is not None and (current.get('schema') != 1 or not isinstance(current.get('indexes'), dict)):
        raise ValueError('invalid_previous_publication')
    if current is not None and current['run_id'] == run_id:
        return {'status': 'duplicate', 'run_id': run_id, 'revision': current['revision']}
    if current and set(current['indexes']) - chains.keys():
        raise ValueError('configured_sources_would_remove_published_data')
    historical, previous_ops = [], {}
    try:
        directory = read_optional(pages, DIRECTORY, limit=3_000_000)
    except (OSError, ValueError):
        directory = None
    if current:
        raw = read_optional(pages, BASE+'observations.json', limit=12_000_000)
        if raw is None:
            raise ValueError('previous_observations_missing')
        if checksum(raw) != current.get('observations_sha256'):
            raise ValueError('previous_observation_digest_mismatch')
        historical = strict_json(raw)['events']
        raw = read_optional(pages, BASE+'operations.json', limit=1_000_000)
        if raw is None:
            raise ValueError('previous_operations_missing')
        if checksum(raw) != current.get('operations_sha256'):
            raise ValueError('previous_operations_digest_mismatch')
        previous_ops = strict_json(raw)
        if slot and slot in previous_ops.get('covered_slots', []):
            return {'status': 'duplicate', 'run_id': run_id, 'revision': current['revision'], 'slot': slot}

    with TemporaryDirectory(prefix='mezol-reliability-', dir=output.parent) as temp:
        prior, root = Path(temp)/'prior', Path(temp)/'candidate'
        prior.mkdir()
        root.mkdir()
        with ThreadPoolExecutor(max_workers=6) as pool:
            restored = dict(zip(chains, pool.map(lambda chain: restore(chain, prior, cache, pages, current), chains), strict=True))
        collection_start = monotonic()
        restore_seconds = collection_start-started
        root_budget.deadline = collection_start+52*60

        def collect(chain):
            budget = Budget(parent=root_budget, interval=0)
            if target is not None and chain not in target:
                folder = chain.replace(':', '-')
                if restored[chain][0]['stores']:
                    shutil.copytree(prior/folder, root/folder, copy_function=os.link)
                    doc, results = valid_candidate(chain, root, restored[chain][0])
                else:
                    doc, results = restored[chain][0], {}
                return doc, results, [], {'status': 'skipped', 'attempts': [], 'stores': len(results),
                                           'requests': 0, 'bytes': 0}
            return collect_chain(chain, root, prior, restored[chain][0], budget, direct_only, collector, wait,
                                 allow_retry=target is None)

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = dict(zip(chains, pool.map(collect, chains), strict=True))
        collection_seconds = monotonic()-collection_start
        documents = {'chains.json': chains}
        if directory is not None:
            documents['national-directory.json'] = strict_json(directory)
        verification, prior_branches, manifests, rows, collectors, indexes = {}, {}, {}, {}, {}, {}
        for chain, (doc, verified, observations, metrics) in results.items():
            prior_branches.update(restored[chain][0]['stores'])
            if verified:
                folder = chain.replace(':','-')
                documents[folder+'/index.json'] = manifests[chain] = doc
                indexes[chain] = checksum((root/folder/'index.json').read_bytes())
            verification.update(verified)
            rows[chain], collectors[chain] = observations, metrics
        finished = now()
        observations = bridge(manifests, prior_branches, rows, historical, verification, run_id, finished)
        observations['source_events'] = [
            dict(source_id=chain, observed_at=finished.isoformat(), provider='retailer', stage='publication',
                 outcome={'healthy': 'success', 'degraded': 'partial', 'failed': 'failure'}[info['status']],
                 error_code=next(iter(info['attempts'][-1]['errors']), None),
                 run_id=run_id, request_count=info['requests'], bytes_received=info['bytes'])
            for chain, info in collectors.items() if info['status'] != 'skipped'
        ]
        validate('observations', observations)
        roster = strict_json((HERE/'audit_data'/'official-roster.v1.json').read_bytes())
        reports = audit(documents, [], finished, observations=observations, verification=verification, roster=roster)
        health = reports['health.json']
        provenance = Counter(entry['provenance'] for entry in health['stores'].values())
        fallback = sum(provenance[name] for name in ('archive', 'over', 'priceil'))
        if health['status'] == 'healthy' and fallback > .2*len(verification):
            health['status'] = reports['run-report.json']['status'] = 'degraded'
        validate('health', health)
        ops = {'schema': 1, 'run_id': run_id, 'status': health['status'], 'collectors': collectors,
               'mode': 'targeted' if target else 'full',
               'last_full_started_at': previous_ops.get('last_full_started_at') if target else started_at,
               'covered_slots': sorted(set(previous_ops.get('covered_slots', [])) | ({slot} if slot else set()))[-16:],
               'cache_hits': sum(hits for _, hits in restored.values()),
               'cache_misses': sum(len(doc['stores'])-hits for doc, hits in restored.values()),
               'restore_seconds': round(restore_seconds, 3),
               'collection_seconds': round(collection_seconds, 3), 'seconds': round(monotonic()-started, 3),
               'collector_requests_by_domain': dict(root_budget.requests), 'collector_bytes': root_budget.bytes,
               'pages_requests': sum(pages_budget.requests.values()), 'pages_bytes': pages_budget.bytes}
        if target is not None:
            # A's audit sources reflect this run only. Retried data can never
            # claim a full healthy sweep when other collectors were skipped.
            ops['status'] = health['status'] = 'degraded' if verification else 'failed'
            reports['run-report.json']['status'] = health['status']
        if make_report:
            make_report(ops)
        if health['status'] == 'failed':
            raise ValueError('no_verified_price_publication')
        for name, report in {**reports, 'observations.json': observations, 'operations.json': ops}.items():
            write(root/name, report)
        revision = checksum(json.dumps(indexes, sort_keys=True).encode())
        manifest = {'schema': 1, 'run_id': run_id, 'created_at': started_at, 'revision': revision, 'indexes': indexes,
                    'health_sha256': checksum((root/'health.json').read_bytes()),
                    'observations_sha256': checksum((root/'observations.json').read_bytes()),
                    'operations_sha256': checksum((root/'operations.json').read_bytes())}
        write(root/'publication.json', manifest)
        # Keep the same request/byte ledger but give the final generation check
        # its own time window, even after a long collection.
        pages_budget.deadline = monotonic()+4*60
        latest = read_optional(pages, BASE+'publication.json', limit=1_000_000)
        if (strict_json(latest) if latest is not None else None) != current:
            raise ValueError('publication_changed_during_collection')
        if latest is None:
            for chain in restored:
                old_path = prior/chain.replace(':','-')/'index.json'
                new = read_optional(pages, BASE+chain.replace(':','-')+'/index.json', limit=2_000_000)
                if new != (old_path.read_bytes() if old_path.exists() else None):
                    raise ValueError('legacy_publication_changed_during_collection')
        (root/'index.html').write_text(f'<meta charset="utf-8"><title>MeZol</title><p>MeZol · {len(verification)} branch price files</p>')
        size = sum(path.stat().st_size for path in root.rglob('*') if path.is_file())
        if size > 950_000_000:
            raise ValueError('pages_size_limit')
        root.replace(output)
        return {**ops, 'revision': revision, 'site_bytes': size}


def validate(name, data):
    schema = strict_json((HERE/'schemas'/'v1'/(name+'.schema.json')).read_bytes())
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(data)


def store_shadow(output, config, *, apply, history_db=None):
    repo = repository(config, allow_s3=False)
    state = repo.status()['state']
    manifest = strict_json((output/'publication.json').read_bytes())
    repeated_run = False
    if state['current']:
        active = repo.open_release(serving=False)
        old = strict_json(repo.read_entry(active, 'manifests/publication.json', serving=False))
        if active.id != state['current']:
            raise Conflict('Shadow release changed during capture')
        repeated_run = old['run_id'] == manifest['run_id']
        if repeated_run and old != manifest:
            raise Conflict('This run id already has a different shadow candidate')
        if not repeated_run and stamp(old['created_at']) >= stamp(manifest['created_at']):
            raise Conflict('Shadow candidate predates the active release')
    files = {}
    for name, path in release_files(output).items():
        prefix = 'manifests' if path.parent == output and path.suffix == '.json' else 'serving'
        files[prefix+'/'+name] = path
    expected = state['current'] or ''
    with TemporaryDirectory(prefix='mezol-history-') as directory:
        if history_db:
            export = Path(directory)/'history'
            with closing(sqlite3.connect(history_db.resolve().as_uri()+'?mode=ro', uri=True)) as db:
                export_partitions(db, export)
            files.update(('history/'+name, path) for name, path in release_files(export).items())
        if repeated_run:
            plan = repo.publish(files, expected_current=expected)
            if plan['changed']:
                raise Conflict('This run id already has different shadow objects')
        return repo.publish(files, apply=apply, expected_current=expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('site'))
    parser.add_argument('--report', type=Path, default=Path('operations.json'))
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--cache', type=Path)
    parser.add_argument('--direct-only', action='store_true')
    parser.add_argument('--only', help='Comma-separated configured chain keys for a targeted retry')
    parser.add_argument('--slot', help='Explicit scheduled slot YYYYMMDDHH:MM for watchdog recovery')
    parser.add_argument('--schedule', help='Original scheduled slot HH:MM in Asia/Jerusalem')
    parser.add_argument('--shadow-config', type=Path)
    parser.add_argument('--apply-local-shadow', action='store_true')
    parser.add_argument('--history-db', type=Path, help='Opt-in read-only C history export for the local shadow')
    args = parser.parse_args()
    target = set(args.only.split(',')) if args.only else None
    if (not re.fullmatch(r'[a-zA-Z0-9_.-]{1,100}', args.run_id) or
            target is not None and (len(target) > 6 or target - CHAINS.keys()) or
            (args.apply_local_shadow or args.history_db) and not args.shadow_config or args.output.exists()):
        parser.error('Invalid run id, retry selection, shadow settings or existing output path')
    try:
        slot = resolve(args.schedule, args.slot, {'05:37', '09:46'}, now())
        if slot and target:
            raise ValueError('A targeted retry cannot cover a scheduled slot')
    except ValueError as exc:
        parser.error(str(exc))
    started = monotonic()
    report = {}
    def save(metrics):
        report.update(metrics)
        write(args.report, report)
    try:
        result = build(args.output, args.run_id, cache=args.cache, direct_only=args.direct_only,
                       target=target, slot=slot, make_report=save)
        if args.shadow_config and result['status'] != 'duplicate':
            result['local_shadow'] = store_shadow(args.output, args.shadow_config,
                                                  apply=args.apply_local_shadow, history_db=args.history_db)
        save(result)
    except Exception as exc:
        code = getattr(exc, 'code', type(exc).__name__)
        if type(exc) is ValueError and re.fullmatch(r'[a-z][a-z0-9_]{3,100}', str(exc)):
            code = str(exc)
        save({'schema': 1, 'run_id': args.run_id, 'status': 'failed',
              'error': code, 'seconds': round(monotonic()-started, 3)})
        raise


if __name__ == '__main__':
    main()
