"""Refresh configured sources independently and publish verified successes together."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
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
from publish_regional import DIGEST, HOST, MAX_REPLY, copy_partition, describe, publish


COLLECTOR = Path(__file__).with_name('ashkelon.py')
SOURCES = {
    'shufersal': ('shufersal:shufersal', 'ashkelon--7290027600007', False),
    'carrefour': ('carrefour:carrefour', 'ashkelon--7290055700007', True),
    'shuk-hayir': ('bina:shuk-hayir', 'ashkelon--7290058148776', True),
    'rami-levy': ('cerberus:ramilevi', 'ashkelon--7290058140886', False),
    'osher-ad': ('cerberus:osherad', 'ashkelon--7290103152017', False),
    'shufersal-tel-aviv': ('shufersal:shufersal', 'tel-aviv--7290027600007', False),
}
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
        release = sha256(body).hexdigest()
        if len(body) > MAX_REPLY or reply.getheader('ETag') != f'"{release}"':
            raise ValueError('Active manifest failed its checksum')
        manifest = strict_json(body)
        if manifest.get('schema') != 2 or not isinstance(manifest.get('regions'), dict):
            raise ValueError('Invalid active manifest')
        return release, manifest['regions']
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
        client = HTTPSConnection(HOST, timeout=20)
        try:
            witness = location / 'prior.zip'
            copy_partition(client, headers, release, partition, prior, witness)
            command += ['--prior-archive', str(witness), prior['sha256']]
        except (HTTPException, OSError, ValueError):
            pass
        finally:
            client.close()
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', default='all', choices=['all', *SOURCES])
    parser.add_argument('--sync-good-pharm', action='store_true')
    args = parser.parse_args()
    key = os.environ['MEZOL_RELEASE_PUBLISHER_KEY']
    if not DIGEST.fullmatch(key):
        raise ValueError('Invalid publisher credential')
    headers = {'Authorization': 'Bearer ' + key}
    release, current = verified_active(headers)
    if 'ashkelon' in current:
        raise ValueError('The legacy Ashkelon market must be migrated before independent refresh')
    selected = list(SOURCES) if args.source == 'all' else [args.source]
    outcomes, paths = {}, []
    with TemporaryDirectory(prefix='mezol-independent-') as temp:
        directories = {source: Path(temp) / source for source in selected}
        for location in directories.values():
            location.mkdir()
        with ThreadPoolExecutor(max_workers=2) as pool:
            work = {name: pool.submit(collect, name, directories[name], release, current, headers)
                    for name in selected}
            for name, attempt in work.items():
                path, outcomes[name] = attempt.result()
                if path is not None:
                    paths.append(path)
        if args.sync_good_pharm:
            try:
                legacy = Path(temp) / 'ness-ziona.zip'
                copy_release(legacy)
                _, evidence = describe(legacy, datetime.now(timezone.utc))
                paths.append(legacy)
                outcomes['good-pharm'] = {'status': 'verified', 'partition': 'ness-ziona', **evidence}
            except (BadZipFile, HTTPException, OSError, ValueError, KeyError) as error:
                outcomes['good-pharm'] = {'status': 'unavailable', 'reason': type(error).__name__}
        for name, outcome in outcomes.items():
            if outcome['status'] == 'unavailable':
                print(f"::warning title=Retailer refresh::{name} {outcome['reason']}", flush=True)
        if not paths:
            print(json.dumps({'outcomes': outcomes, 'release_id': release, 'publication': 'unchanged'}))
            raise SystemExit(1)
        publication = publish(paths, key, expected_current=release)
        print(json.dumps({**publication, 'outcomes': outcomes}, sort_keys=True))


if __name__ == '__main__':
    main()
