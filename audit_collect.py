"""Bounded, read-only audit snapshots. Never imported by production ingestion."""
from __future__ import annotations
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

BASE = 'https://meniviner.github.io/mezol-retailer-prices/'
DIRECTORY = 'https://meniviner.github.io/mezol-ashkelon-feed/national-directory.json'
LIMIT = 8_000_000


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encoded(value))


def fetch(url):
    from collector_http import Budget, SafeClient
    client = SafeClient({'meniviner.github.io'}, Budget(requests=4, interval=.12),
                        timeout=20, max_bytes=LIMIT, retries=0)
    return client.get(url).raise_for_status().content


def official_one(chain, config, *, parent_budget=None):
    from collector_http import Budget, SafeClient, SourceError
    from retailer_sources import AdapterClient, CHAINS, hosts_for
    from israeli_prices import FileType, StoresFile, get_adapter, parse
    result = {'source_id': chain, 'observed_at': utcnow(), 'portal': config['portal'],
              'status': 'unavailable', 'stores': [], 'error': None}
    if not config.get('adapter') and chain not in ('citymarket:citymarket', 'kt:kt'):
        result.update(status='unsupported', error='no_configured_library_adapter')
        return result
    budget = Budget(requests=8, bytes_limit=LIMIT, interval=1.1, parent=parent_budget,
                    deadline=time.monotonic() + 35)
    hosts = hosts_for(chain) if chain in CHAINS else {urlsplit(config['portal']).hostname}
    client = SafeClient(hosts, budget, timeout=8, retries=0, max_bytes=LIMIT)
    try:
        result['stage'] = 'listing'
        if chain == 'citymarket:citymarket':
            from portal_lists import citymarket_registry
            filename = None
            raw = citymarket_registry(client, datetime.now(ZoneInfo('Asia/Jerusalem')).date())
        elif chain == 'kt:kt':
            from portal_lists import kt_registry
            now = datetime.now(ZoneInfo('Asia/Jerusalem')).replace(tzinfo=None)
            filename, url = kt_registry(client, config['expected_gln'], now)
            result['stage'] = 'download'
            raw = client.get(url).raise_for_status().content
        else:
            adapter = get_adapter(config['adapter'], client=AdapterClient(client))
            ref = adapter.latest(FileType.STORES)
            filename = ref.name
            result['stage'] = 'download'
            raw = adapter.download(ref)
        # Bound decompression before passing XML to the library parser.
        from collector_payload import unpack
        xml = unpack(raw, limit=LIMIT)
        result['stage'] = 'parse'
        if chain == 'citymarket:citymarket':
            from portal_lists import citymarket_stores
            parsed = citymarket_stores(xml)
        else:
            parsed = parse(xml)
        if not isinstance(parsed, StoresFile) or not parsed.stores:
            raise ValueError('empty_or_non_stores_file')
        if config.get('expected_gln') and parsed.chain_id != config['expected_gln']:
            raise ValueError('registry_gln_mismatch')
        result.update(status='available', file=filename, source_sha256=hashlib.sha256(raw).hexdigest(),
                      gln=parsed.chain_id, source_timestamp=parsed.last_updated.isoformat() if parsed.last_updated else None,
                      stores=[s.model_dump() for s in parsed.stores])
    except Exception as exc:
        # Exception messages can contain signed URLs: only persist type/status.
        result['error'] = type(exc).__name__
        if isinstance(exc, SourceError):
            result['error_code'] = exc.code
            if exc.status is not None:
                result['http_status'] = exc.status
        elif isinstance(exc, ValueError) and str(exc) in ('empty_or_non_stores_file', 'registry_gln_mismatch'):
            result['error_code'] = str(exc)
        response = getattr(exc, 'response', None)
        if response is not None:
            result['http_status'] = response.status_code
    finally:
        result.update(requests=sum(budget.requests.values()), transferred_bytes=budget.bytes)
        client.close()
    return result


def snapshot(destination, chains, with_official=False):
    destination.mkdir(parents=True, exist_ok=True)
    if any(destination.iterdir()):
        raise ValueError('snapshot_destination_must_be_empty')
    inputs = []
    def get(relative, url):
        record = {'path': relative, 'url': url, 'observed_at': utcnow()}
        try:
            raw = fetch(url)
            json.loads(raw)
            path = destination / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
            record.update(status='available', sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
        except (OSError, ValueError) as exc:
            record.update(status='unavailable', error=type(exc).__name__)
            if isinstance(exc, HTTPError):
                record['http_status'] = exc.code
        return record
    directory = get('national-directory.json', DIRECTORY)
    inputs.append(directory)
    discovered = set(chains)
    if directory['status'] == 'available':
        doc = json.loads((destination / directory['path']).read_bytes())
        for key in doc.get('stores', {}):
            source = key.split('|')[0]
            # Never construct paths from arbitrary directory text.
            import re
            if re.fullmatch(r'[a-z0-9_-]+:[a-z0-9_-]+', source):
                discovered.add(source)
    def index(source):
        path = source.replace(':', '-') + '/index.json'
        return get(path, BASE + path)
    with ThreadPoolExecutor(4) as pool:
        inputs.extend(pool.map(index, sorted(discovered)))
    write(destination / 'chains.json', chains)
    inputs.append({'path': 'chains.json', 'status': 'available', 'observed_at': utcnow(),
                   'sha256': hashlib.sha256((destination/'chains.json').read_bytes()).hexdigest(),
                   'bytes': (destination/'chains.json').stat().st_size, 'url': 'local:chains.json'})
    official = {}
    if with_official:
        # Each domain serial; up to four unrelated domains in parallel.
        groups = {}
        for source, config in chains.items():
            host = urlsplit(config['portal']).hostname or source
            domain = 'publishedprices.co.il' if host.endswith('publishedprices.co.il') else host
            groups.setdefault(domain, []).append((source, config))
        def group(entries):
            rows = []
            for source, config in entries:
                try:
                    proc = subprocess.run([sys.executable, __file__, '--official-one', source],
                                          input=json.dumps(config), text=True, capture_output=True, timeout=35)
                    result = json.loads(proc.stdout) if proc.returncode == 0 else {'source_id': source, 'status': 'unavailable', 'error': 'subprocess_failure', 'stores': []}
                except (subprocess.TimeoutExpired, ValueError):
                    result = {'source_id': source, 'status': 'unavailable', 'error': 'deadline_or_invalid_result', 'stores': []}
                rows.append((source, result))
                print(source, result['status'], len(result['stores']), flush=True)
            return rows
        with ThreadPoolExecutor(4) as pool:
            for rows in pool.map(group, groups.values()):
                official.update(rows)
        write(destination/'official-stores.json', official)
        raw = (destination/'official-stores.json').read_bytes()
        inputs.append({'path': 'official-stores.json', 'status': 'available', 'observed_at': utcnow(),
                       'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw), 'url': 'retailer:Stores'})
    write(destination / 'snapshot.json', {'schema_version': '1.0.0', 'completed_at': utcnow(), 'inputs': inputs})
    print(json.dumps({'inputs': len(inputs), 'bytes': sum(p.stat().st_size for p in destination.rglob('*') if p.is_file())}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--chains', type=Path, default=Path(__file__).with_name('chains.json'))
    parser.add_argument('--official', action='store_true')
    parser.add_argument('--official-one', help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.official_one:
        print(json.dumps(official_one(args.official_one, json.load(sys.stdin)), ensure_ascii=False))
    elif args.output:
        snapshot(args.output, json.loads(args.chains.read_bytes()), args.official)
    else:
        parser.error('--output is required')

if __name__ == '__main__':
    main()
