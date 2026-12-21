"""Refresh configured sources independently and publish verified successes together."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.client import HTTPException, HTTPSConnection
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import BadZipFile

from audit import strict_json
from copy_legacy_release import copy_release
from partition_provenance import archive_provenance, partition_row
from publish_regional import (DIGEST, HOST, MAX_REPLY, copy_partition, describe, fresh,
                              parse_manifest, publish)


COLLECTOR = Path(__file__).with_name('ashkelon.py')
SOURCES = {
    'shufersal': ('shufersal:shufersal', 'ashkelon--7290027600007', False),
    'carrefour': ('carrefour:carrefour', 'ashkelon--7290055700007', True),
    'shuk-hayir': ('bina:shuk-hayir', 'ashkelon--7290058148776', True),
    'rami-levy': ('cerberus:ramilevi', 'ashkelon--7290058140886', False),
    'osher-ad': ('cerberus:osherad', 'ashkelon--7290103152017', False),
    'shufersal-tel-aviv': ('shufersal:shufersal', 'tel-aviv--7290027600007', False),
}
PHARMACY = ('bina:goodpharm', 'ness-ziona', False)
ALLOWED_FAILURES = {
    'transport', 'http_status', 'server_error', 'access_denied', 'rate_limited',
    'deadline', 'circuit_open', 'request_budget', 'byte_budget', 'response_too_large',
    'unsafe_url', 'unsafe_redirect', 'redirect_limit', 'non_public_address',
}


def verified_active(headers, connect=HTTPSConnection):
    client = connect(HOST, timeout=15)
    try:
        client.request('GET', '/v2/manifest', headers=headers)
        reply = client.getresponse()
        if reply.status != 200:
            raise ValueError(f'Active manifest unavailable (HTTP {reply.status})')
        body = reply.read(MAX_REPLY + 1)
        if len(body) > MAX_REPLY:
            raise ValueError('Active manifest exceeds its size limit')
        release, regions = parse_manifest(body)
        if reply.getheader('ETag') != f'"{release}"':
            raise ValueError('Active manifest failed its checksum')
        return release, regions
    finally:
        client.close()


def retained_archive(location, headers, release, partition, descriptor):
    path = location / 'prior.zip'
    if path.exists():
        return path  # Only a verified download survives, in this run's private directory.
    client = HTTPSConnection(HOST, timeout=20)
    try:
        copy_partition(client, headers, release, partition, descriptor, path)
        return path
    except (HTTPException, OSError, ValueError, KeyError, TypeError):
        path.unlink(missing_ok=True)
        return None
    finally:
        client.close()


def collect(name, location, release, current, headers):
    source, partition, supports_witness = SOURCES[name]
    prior = current.get(partition)
    market = partition.split('--', 1)[0]
    command = [sys.executable, str(COLLECTOR), str(location), '--source', source, '--region', market]
    if supports_witness and prior:
        # A verified historic package witness is optional. It can affect exact
        # matching, never the admission of independently reported prices.
        witness = retained_archive(location, headers, release, partition, prior)
        if witness is not None:
            command += ['--prior-archive', str(witness), prior['sha256']]
    try:
        child_env = {name: value for name, value in os.environ.items() if name != 'MEZOL_RELEASE_PUBLISHER_KEY'}
        run = subprocess.run(command, capture_output=True, timeout=180, check=False, env=child_env)
    except subprocess.TimeoutExpired:
        return None, {'status': 'unavailable', 'reason': 'deadline', 'partition': partition}
    except OSError:
        return None, {'status': 'unavailable', 'reason': 'collector_start_failed', 'partition': partition}
    if run.returncode != 0:
        # Only emit a known error category, never arbitrary portal text.
        reason = 'collector_failed'
        try:
            row = strict_json(run.stdout)
            for candidate in (row.get('reason'), row.get('error'), row.get('category')):
                if isinstance(candidate, str) and candidate in ALLOWED_FAILURES:
                    reason = candidate
                    break
        except (ValueError, TypeError, AttributeError):
            pass
        return None, {'status': 'unavailable', 'reason': reason, 'partition': partition}
    try:
        archive = location / (partition + '.zip')
        ident, evidence = describe(archive, datetime.now(timezone.utc))
        if ident != partition:
            raise ValueError('Partition identity mismatch')
    except (BadZipFile, OSError, ValueError, KeyError, TypeError):
        return None, {'status': 'unavailable', 'reason': 'invalid_archive', 'partition': partition}
    return archive, {'status': 'verified', 'partition': partition, **evidence}


def refresh(selected, key, *, sync_good_pharm=False):
    if not DIGEST.fullmatch(key):
        raise ValueError('Invalid publisher credential')
    headers = {'Authorization': 'Bearer ' + key}
    release, current = verified_active(headers)
    if 'ashkelon' in current:
        raise ValueError('The legacy Ashkelon market must be migrated before independent refresh')
    outcomes, candidates = {}, {}
    known = {partition: (name, source)
             for name, (source, partition, _) in (SOURCES | {'good-pharm': PHARMACY}).items()}
    with TemporaryDirectory(prefix='mezol-independent-') as temp:
        directories = {name: Path(temp) / name for name in [*selected, 'good-pharm']}
        for location in directories.values():
            location.mkdir()
        with ThreadPoolExecutor(max_workers=2) as pool:
            work = {name: pool.submit(collect, name, directories[name], release, current, headers)
                    for name in selected}
            for name, attempt in work.items():
                path, outcomes[name] = attempt.result()
                if path is not None:
                    candidates[outcomes[name]['partition']] = path
        if sync_good_pharm:
            _, partition, _ = PHARMACY
            try:
                legacy = directories['good-pharm'] / (partition + '.zip')
                copy_release(legacy)
                ident, evidence = describe(legacy, datetime.now(timezone.utc))
                if ident != partition:
                    raise ValueError('Legacy pharmacy partition identity mismatch')
                candidates[partition] = legacy
                outcomes['good-pharm'] = {'status': 'verified', 'partition': partition, **evidence}
            except (BadZipFile, HTTPException, OSError, ValueError, KeyError, TypeError):
                outcomes['good-pharm'] = {'status': 'unavailable', 'reason': 'legacy_release_unavailable',
                                         'partition': partition}

        clock = datetime.now(timezone.utc)
        eligible = []
        for outcome in outcomes.values():
            if outcome['status'] == 'verified':
                if fresh(outcome['price_baseline_at'], clock) and fresh(outcome['generated_at'], clock):
                    eligible.append(candidates[outcome['partition']])
                else:
                    outcome.update(status='unavailable', reason='candidate_expired')
        for name, outcome in outcomes.items():
            if outcome['status'] == 'unavailable':
                print(f"::warning title=Retailer refresh::{name} {outcome['reason']}", flush=True)
        publication = (publish(eligible, key, expected_current=release, clock=clock) if eligible else
                       {'release_id': release, 'regions': current, 'uploaded': 0, 'held_newer': []})
        for partition in publication['held_newer']:
            name, _ = known[partition]
            outcomes[name].update(status='held_newer', reason='older_source_baseline')
            print(f'::warning title=Retailer refresh::{name} older_source_baseline', flush=True)

        regions = publication['regions']
        checked_at = datetime.now(timezone.utc)
        attempts = {outcome['partition']: outcome for outcome in outcomes.values()}
        configured = {partition for name, (_, partition, _) in SOURCES.items()}
        if sync_good_pharm:
            configured.add(PHARMACY[1])
        rows = {}
        for partition in regions.keys() | attempts.keys() | configured:
            name, source = known.get(partition, (None, None))
            descriptor = regions.get(partition)
            attempt = attempts.get(partition, {})
            candidate = candidates.get(partition)
            attempted_proof = archive_provenance(candidate, attempt, source) if candidate else {}
            released_proof = {}
            if descriptor and candidate and descriptor['sha256'] == attempt['sha256']:
                released_proof = attempted_proof
            elif descriptor and attempt:
                prior = retained_archive(directories[name], headers, release, partition, descriptor)
                if prior is not None:
                    released_proof = archive_provenance(prior, descriptor, source)
            rows[partition] = partition_row(descriptor, checked_at, source=source, attempt=attempt,
                                            evidence=released_proof, attempted_evidence=attempted_proof)

        failed = sum(outcome['status'] != 'verified' for outcome in outcomes.values())
        # A restricted refresh can never claim an unqualified complete
        # configured-source result, even when every selected source verifies.
        restricted = set(selected) != set(SOURCES)
        unavailable = sorted(partition for partition in configured
                             if partition not in regions
                             or attempts.get(partition, {}).get('status') in ('unavailable', 'held_newer'))
        if failed == len(outcomes):
            status = 'failed'
        elif failed or unavailable and not restricted:
            status = 'partial'
        elif restricted:
            status = 'restricted_complete'
        else:
            status = 'complete'
        return {
            **publication, 'outcomes': outcomes, 'refresh_status': status,
            'refresh_scope': 'restricted' if restricted else 'complete_configured',
            'selected_sources': list(selected), 'configured_sources': list(SOURCES),
            'unavailable_partitions': unavailable,
            'publication': 'unchanged' if publication['release_id'] == release else 'committed',
            'partition_provenance_v1': {
                'schema_version': 1, 'release_id': publication['release_id'],
                'checked_at': checked_at.isoformat(), 'partitions': rows,
            },
        }


def write_shadow_manifest(path, result):
    doc = {'schema': 2, 'regions': result['regions'],
           'partition_provenance_v1': result['partition_provenance_v1']}
    if result['release_id'] != doc['partition_provenance_v1']['release_id']:
        raise ValueError('Unbound partition provenance')
    parse_manifest(json.dumps(doc).encode())
    with TemporaryDirectory(prefix='.mezol-provenance-', dir=path.parent) as temp:
        draft = Path(temp) / 'manifest.json'
        draft.write_text(json.dumps(doc, sort_keys=True, separators=(',', ':')) + '\n', encoding='utf-8')
        draft.replace(path)


def refresh_exit(result, *, scheduled):
    status = result['refresh_status']
    if status != 'partial' or not scheduled:
        return {'complete': 0, 'restricted_complete': 0, 'failed': 1, 'partial': 2}[status]
    outcomes = result['outcomes'].values()
    if (result['publication'] not in ('committed', 'unchanged')
            or not DIGEST.fullmatch(result['release_id'])
            or not any(row['status'] == 'verified' for row in outcomes)
            or not any(row['status'] in ('unavailable', 'held_newer') for row in outcomes)):
        return 2
    print('::warning title=Partial retailer refresh::Some sources failed. Check the release report before retrying.')
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', default='all', choices=['all', *SOURCES])
    parser.add_argument('--sync-good-pharm', action='store_true')
    parser.add_argument('--shadow-manifest', type=Path, help='Write a local compatibility fixture')
    args = parser.parse_args()
    selected = list(SOURCES) if args.source == 'all' else [args.source]
    result = refresh(selected, os.environ['MEZOL_RELEASE_PUBLISHER_KEY'], sync_good_pharm=args.sync_good_pharm)
    print(json.dumps(result, sort_keys=True), flush=True)
    if args.shadow_manifest is not None:
        write_shadow_manifest(args.shadow_manifest, result)
    return refresh_exit(result, scheduled=os.environ.get('GITHUB_EVENT_NAME') == 'schedule')


if __name__ == '__main__':
    raise SystemExit(main())
