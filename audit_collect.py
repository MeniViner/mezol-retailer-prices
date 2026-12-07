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
from urllib.parse import urlsplit, urljoin
from urllib.request import Request, urlopen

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
    with urlopen(Request(url, headers={'User-Agent': 'MeZol-data-audit/1.0'}), timeout=20) as response:
        data = response.read(LIMIT + 1)
        if len(data) > LIMIT:
            raise ValueError('response_too_large')
        return data


def official_one(chain, config):
    # Run in a deadline-limited subprocess; do not change collector implementations.
    from israeli_prices import FileType, StoresFile, get_adapter, parse
    from israeli_prices.core.http import HttpClient
    class BudgetClient(HttpClient):
        def __init__(self):
            super().__init__(timeout=8, retries=1)
            self.remaining = 8
            self._client.follow_redirects = False
        def _request(self, method, url, **kwargs):
            if not self.remaining:
                raise ValueError('request_budget_exhausted')
            self.remaining -= 1
            time.sleep(0.25)
            # No automatic redirects, authentication workarounds or alternate proxies.
            with self._client.stream(method, url, **kwargs) as response:
                if response.status_code in (301,302,303,307,308):
                    target = urljoin(url, response.headers.get('location',''))
                    old, new = urlsplit(url), urlsplit(target)
                    if (new.scheme != 'https' or old.hostname != new.hostname or new.username
                            or new.password or new.port not in (None,443)):
                        raise ValueError('redirect_outside_same_https_host')
                    next_method = 'GET' if response.status_code == 303 or (response.status_code in (301,302) and method == 'POST') else method
                    return self._request(next_method, target, **({} if next_method == 'GET' else kwargs))
                response.raise_for_status()
                body = bytearray()
                for chunk in response.iter_bytes():
                    body.extend(chunk)
                    if len(body) > LIMIT:
                        raise ValueError('response_too_large')
                import httpx
                return httpx.Response(response.status_code, headers={k:v for k,v in response.headers.items() if k.lower() not in ('content-encoding','content-length')},
                                      content=bytes(body), request=response.request)
    result = {'source_id': chain, 'observed_at': utcnow(), 'portal': config['portal'],
              'status': 'unavailable', 'stores': [], 'error': None}
    if not config.get('adapter') and chain != 'citymarket:citymarket':
        result.update(status='unsupported', error='no_configured_library_adapter')
        return result
    client = BudgetClient()
    try:
        result['stage'] = 'listing'
        if chain == 'citymarket:citymarket':
            from portal_lists import citymarket_registry
            from zoneinfo import ZoneInfo
            ref = None
            raw = citymarket_registry(client, datetime.now(ZoneInfo('Asia/Jerusalem')).date())
        else:
            adapter = get_adapter(config['adapter'], client=client)
            ref = adapter.latest(FileType.STORES)
            result['stage'] = 'download'
            raw = adapter.download(ref)
        # Bound decompression before passing XML to the library parser.
        import gzip, io, zipfile
        if raw.startswith(b'\x1f\x8b'):
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
                xml = stream.read(LIMIT + 1)
        elif raw.startswith(b'PK'):
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                files = [f for f in archive.infolist() if not f.is_dir()]
                if len(files) != 1:
                    raise ValueError('ambiguous_archive')
                with archive.open(files[0]) as stream:
                    xml = stream.read(LIMIT + 1)
        else:
            xml = raw
        if len(xml) > LIMIT or b'<!DOCTYPE' in xml.upper() or b'<!ENTITY' in xml.upper():
            raise ValueError('unsafe_or_oversized_xml')
        result['stage'] = 'parse'
        if chain == 'citymarket:citymarket':
            from portal_lists import citymarket_stores
            parsed = citymarket_stores(xml)
        else:
            parsed = parse(xml)
        if not isinstance(parsed, StoresFile) or not parsed.stores:
            raise ValueError('empty_or_non_stores_file')
        result.update(status='available', file=ref.name if ref else None, source_sha256=hashlib.sha256(raw).hexdigest(),
                      gln=parsed.chain_id, source_timestamp=parsed.last_updated.isoformat() if parsed.last_updated else None,
                      stores=[s.model_dump() for s in parsed.stores], requests=8-client.remaining)
    except Exception as exc:
        # Exception messages can contain signed URLs: only persist type/status.
        result['error'] = type(exc).__name__
        response = getattr(exc, 'response', None)
        if response is not None:
            result['http_status'] = response.status_code
    finally:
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
