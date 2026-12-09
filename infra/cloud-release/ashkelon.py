"""Collect or reuse a bounded direct retailer capture and build one Ashkelon partition."""
import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import itertools
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.parse import urlsplit
from zipfile import ZIP_STORED, ZipFile, ZipInfo

from israeli_prices import FileType, StoresFile, get_adapter, parse
from lxml import html

from audit import VERSION, audit, strict_json
from audit_identity import metadata_text
from collector_http import Budget, SafeClient, public_url
from collector_payload import unpack
from incremental.engine import Engine
from incremental.feed import parse_feed
from incremental.history import export_partitions
from incremental.model import FILE, Source, compact
from retailer_sources import AdapterClient, CHAINS
from serving.build import build
from serving.model import base_quantity, identity_text, number
from serving.sources import Sources

REGION = 'ashkelon'
BRANCHES = {
    'shufersal:shufersal': (('2', '14'), ('2', '181')),
    'carrefour:carrefour': (('1', '4'),),
    'bina:shuk-hayir': (('0', '5'),),
}
MAX_ARCHIVE = 24_000_000
MAX_INPUT = 6_000_000
MAX_CAPTURE = 32_000_000
MAX_FILES = 36
PRICE_AGE = timedelta(hours=48)
FEED_NAME = re.compile(r'[A-Za-z0-9_.-]{1,100}\Z')
KINDS = (FileType.PRICE_FULL, FileType.PROMO_FULL)


def now():
    return datetime.now(timezone.utc)


def filename_scope(name):
    match = FILE.fullmatch(name)
    if not match or match[1].lower() not in {'pricefull', 'promofull'}:
        return None
    values = match[3].split('-')
    if len(values) != 2:
        return None
    return (match[2], *(str(int(value)) for value in values))


def direct_hosts(source):
    host = urlsplit(CHAINS[source]['portal']).hostname
    extra = {'shufersal:shufersal': {'pricesprodpublic.blob.core.windows.net'}}
    return {host, *extra.get(source, ())}


def shufersal_listing(client, base, number, category):
    page = client.get(base.rstrip('/') + '/FileObject/UpdateCategory',
                      params={'catID': category, 'storeId': number, 'page': 1}).raise_for_status()
    for href in html.fromstring(page.content).xpath('//a/@href'):
        url = urlsplit(href)
        if url.scheme == 'https' and url.hostname == 'pricesprodpublic.blob.core.windows.net':
            yield url.path.rsplit('/', 1)[-1], href


def choices(source, client):
    config = CHAINS[source]
    adapter = get_adapter(config['adapter'], client=AdapterClient(client))
    carrefour = (list(itertools.islice(adapter.iter_files(), 2_500))
                 if source == 'carrefour:carrefour' else None)
    if source == 'shufersal:shufersal':
        stores = list(shufersal_listing(client, config['portal'], '0', 5))
    else:
        refs = (r for r in carrefour if r.file_type == FileType.STORES) if carrefour is not None else (
            itertools.islice(adapter.iter_files(FileType.STORES), 1))
        stores = [(r.name, r.url) for r in refs]
    store_files = [item for item in stores if item[0].lower().startswith('stores' + config['expected_gln'])]
    if not store_files:
        raise ValueError(f'No direct physical registry for {source}')
    yield (*max(store_files), 'stores')

    for sub, number in BRANCHES[source]:
        for kind in KINDS:
            if source == 'shufersal:shufersal':
                category = 2 if kind == FileType.PRICE_FULL else 4
                refs = shufersal_listing(client, config['portal'], number, category)
            else:
                possible = ((r for r in carrefour if r.file_type == kind) if carrefour is not None
                            else itertools.islice(adapter.iter_files(kind, store_id=number), 6))
                refs = ((r.name, r.url) for r in possible)
            candidates = {}
            for name, url in refs:
                if filename_scope(name) != (config['expected_gln'], sub, number):
                    continue
                match = FILE.fullmatch(name)
                if match[1].lower() != kind.value.lower():
                    continue
                candidates[name] = url
            for name in sorted(candidates, reverse=True)[:2 if kind == FileType.PRICE_FULL else 1]:
                yield name, candidates[name], 'feed'


def live_capture(folder):
    """Keep only targeted full files and at most two same-store price observations."""
    files = []
    shared = Budget(requests=70, per_domain=30, bytes_limit=MAX_CAPTURE,
                    deadline=monotonic() + 170)
    folder.mkdir()
    for source in BRANCHES:
        client = SafeClient(direct_hosts(source), shared, timeout=12, max_bytes=MAX_INPUT)
        for filename, url, kind in choices(source, client):
            if not FEED_NAME.fullmatch(filename):
                raise ValueError('Unexpected official filename')
            body = client.get(url).raise_for_status().content
            (folder / filename).write_bytes(body)
            files.append({
                'source_id': source, 'filename': filename, 'kind': kind, 'url': public_url(url),
                'sha256': sha256(body).hexdigest(), 'observed_at': now().isoformat(),
            })
    manifest = folder / 'capture.json'
    manifest.write_text(compact({'files': files, 'schema': 1}), encoding='utf-8')
    return manifest


def captured(path):
    manifest = strict_json(path.read_bytes())
    files = manifest.get('files')
    if manifest.get('schema') != 1 or not isinstance(files, list) or not 1 <= len(files) <= MAX_FILES:
        raise ValueError('Expected a bounded direct retailer capture')
    total = 0
    seen = set()
    for row in files:
        source, name, url = row['source_id'], row['filename'], row['url']
        if (source not in BRANCHES or not FEED_NAME.fullmatch(name) or name in seen
                or row['kind'] not in {'stores', 'feed'} or public_url(url) != url
                or urlsplit(url).scheme != 'https' or urlsplit(url).hostname not in direct_hosts(source)):
            raise ValueError('Invalid direct capture reference')
        seen.add(name)
        file = path.parent / name
        if not file.is_file() or file.is_symlink():
            raise ValueError('Capture does not contain a regular source file')
        with file.open('rb') as stream:
            data = stream.read(MAX_INPUT + 1)
        total += len(data)
        if (not data or len(data) > MAX_INPUT or total > MAX_CAPTURE
                or sha256(data).hexdigest() != row['sha256']):
            raise ValueError('Direct capture file differs from its verified digest or limits')
        yield row, data


def retailer_evidence(capture, clock):
    registries, feeds, evidence = {}, [], []
    for row, data in captured(capture):
        source = row['source_id']
        gln = CHAINS[source]['expected_gln']
        observed = datetime.fromisoformat(row['observed_at'])
        if not observed.tzinfo or observed > clock or observed < clock - PRICE_AGE:
            raise ValueError('Direct capture is outside the publication window')
        if row['kind'] == 'stores':
            registry = parse(unpack(data, limit=16_000_000))
            if (not isinstance(registry, StoresFile) or registry.chain_id != gln or source in registries
                    or not row['filename'].lower().startswith('stores' + gln)):
                raise ValueError('Invalid official Stores registry binding')
            physical = [r.model_dump() for r in registry.stores
                        if str(r.city).strip() in {'7100', 'אשקלון'} and str(r.store_type) == '1']
            registries[source] = {'status': 'available', 'gln': gln, 'file': row['filename'],
                                  'source_sha256': row['sha256'], 'url': row['url'],
                                  'observed_at': row['observed_at'], 'stores': physical}
        else:
            batch = parse_feed(Source(source, gln, 'retailer', row['filename'], row['observed_at'], row['url']), data)
            if (not batch.full or batch.family not in {'price', 'promo'}
                    or tuple(batch.scope[2:]) not in BRANCHES[source] or not batch.rows):
                raise ValueError('Feed differs from the admitted source, branch or family')
            feeds.append(batch)
        evidence.append({**row, 'bytes': len(data)})
    return registries, sorted(feeds, key=lambda b: (b.published_at, b.scope, b.family)), evidence


def package_fingerprint(product):
    base = base_quantity(product)
    if (not product['gtin'] or product['weighted'] is not False or base is None
            or not metadata_text(product['name']) or not metadata_text(product['manufacturer'])):
        return None
    return product['gtin'], base, identity_text(product['name']), identity_text(product['manufacturer'])


def package_witnesses(records):
    witnesses = defaultdict(dict)
    for record in records:
        product = record['value']['product']
        fingerprint = package_fingerprint(product)
        count = number(product['quantity_in_package'])
        if fingerprint and count is not None and count % 1 == 0 and not product['quantity_in_package_raw']:
            witnesses[fingerprint].setdefault(count, []).append(record)
    return witnesses


def enrich(record, witnesses):
    product = record['value']['product']
    raw = product.get('quantity_in_package_raw')
    if product['quantity_in_package'] is not None or (raw is not None and metadata_text(raw)):
        return record
    candidates = witnesses.get(package_fingerprint(product), {})
    if len(candidates) != 1:
        return record
    _, options = next(iter(candidates.items()))
    other = next((row for row in options if row['scope'][0] != record['scope'][0]), None)
    if other is None:
        return record
    evidence = {
        'kind': 'exact_gtin_name_manufacturer_content_size',
        'reported_by': other['scope'], 'filename': other['provenance']['filename'],
        'sha256': other['provenance']['sha256'], 'url': other['provenance']['url'],
        'original_retailer_package_count': raw,
    }
    logical_product = dict(product, quantity_in_package=other['value']['product']['quantity_in_package'],
                           quantity_in_package_raw=None)
    return {**record, 'value': {**record['value'], 'product': logical_product},
            'provenance': dict(record['provenance'], package_evidence=evidence)}


def assemble(capture, destination, clock):
    registries, feeds, evidence = retailer_evidence(capture, clock)
    directory = {'day': clock.date().isoformat(), 'stores': {}}
    published, verification, observations, price_baselines = {}, {}, [], {}
    verified_sizes = {row["sha256"]: row["bytes"] for row in evidence}
    scope_key = lambda scope: '|'.join((scope[0], *scope[2:]))
    for source, report in registries.items():
        for row in report['stores']:
            key = f"{source}|{int(row['sub_chain_id'])}|{int(row['store_id'])}"
            directory['stores'][key] = [source, row['name'], row['address'], 'אשקלון',
                                        7100, '1', report['observed_at'], report['gln'], False]
    for batch in feeds:
        if batch.family == 'price':
            price_baselines[batch.scope] = batch
    for scope, batch in price_baselines.items():
        key = scope_key(scope)
        if key not in directory['stores'] or not metadata_text(directory['stores'][key][2]):
            raise ValueError('No matching physical Stores record for a published candidate')
        if clock - datetime.fromisoformat(batch.published_at) > PRICE_AGE:
            raise ValueError('PriceFull source baseline is older than 48 hours')
        entry = dict(file=batch.source.filename, gln=batch.source.gln, stamp=batch.published_at,
                     checkedAt=batch.source.observed_at, count=len(batch.rows), sha256=batch.sha256,
                     source='retailer')
        published.setdefault(scope[0], {})[key] = entry
        verification[key] = {'availability': 'verified', 'records': len(batch.rows), 'error': None,
                             'bytes': verified_sizes[batch.sha256]}
        observations.append({
            'store_key': key, 'gln': batch.source.gln, 'provider': 'retailer', 'outcome': 'success',
            'observed_at': batch.source.observed_at, 'fetched_at': batch.source.observed_at,
            'sha256': batch.sha256, 'download_ok': True, 'parse_ok': True, 'identity_ok': True, 'retained': False,
        })
    if set(published) != set(BRANCHES) or any(len(rows) != len(BRANCHES[source]) for source, rows in published.items()):
        raise ValueError('Missing an admitted Ashkelon grocery branch; leave the active release in place')
    documents = {'chains.json': {source: CHAINS[source] for source in published},
                 'official-stores.json': registries, 'national-directory.json': directory}
    documents.update({f'{source.replace(":", "-")}/index.json': {'stores': rows}
                      for source, rows in published.items()})
    reports = audit(documents, [], clock, observations={'schema_version': VERSION, 'events': observations},
                    verification=verification)
    counted = defaultdict(int)
    with TemporaryDirectory(prefix='mezol-ashkelon-') as temp:
        work = Path(temp)
        for file in ('identity-registry.json', 'health.json'):
            (work / file).write_text(compact(reports[file]), encoding='utf-8')
        directory_path = work / 'directory.json'
        directory_path.write_text(compact(directory), encoding='utf-8')
        history_dir = work / 'history'
        snapshots = work / 'incremental'
        with Engine(work / 'observations.sqlite3') as engine:
            for batch in feeds:
                if batch.scope in price_baselines:
                    engine.apply(batch)
            engine.expire(clock.isoformat())
            current = [record for scope in price_baselines for record in engine.current('price', scope)]
            witnesses = package_witnesses(current)
            histories = export_partitions(engine.db, history_dir)
            for scope, baseline in price_baselines.items():
                price = [enrich(record, witnesses) for record in engine.current('price', scope)]
                promotions = list(engine.current('promo', scope))
                counted['price_records'] += len(price)
                counted['promotion_records'] += len(promotions)
                counted['package_witnesses'] += sum('package_evidence' in row['provenance'] for row in price)
                promo_times = engine.full_publications('promo', scope)
                doc = {'schema': 1, 'scope': list(scope), 'price_baseline_at': baseline.published_at,
                       'promotion_baseline_at': max(promo_times, default=None), 'records': price + promotions}
                target = snapshots / scope[0].replace(':', '-') / f'{scope[2]}-{scope[3]}.json'
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(compact(doc), encoding='utf-8')
        src = Sources(work, incremental=snapshots, history=history_dir, store_directory=directory_path)
        tree = work / 'regional-tree'
        keys = [scope_key(scope) for scope in price_baselines]
        manifest = build(src, {REGION: keys}, tree, as_of=clock.isoformat(), compact_search=True)
        if manifest['regions'][REGION]['resolved_stores'] != len(keys):
            raise ValueError('Serving compiler did not resolve all admitted physical branches')
        details = {
            'kind': 'retailer_snapshot', 'region': REGION, 'sources': len(published), 'stores': len(keys),
            **counted, 'history_events': sum(row['events'] for row in histories),
            'price_baseline_at': min(batch.published_at for batch in price_baselines.values()),
            'promotion_baseline_at': min((b.published_at for b in feeds if b.family == 'promo'), default=None),
            'source_provenance': evidence,
        }
        pack(tree, destination, details)
    return details


def pack(tree, destination, details):
    with ZipFile(destination, 'x', compression=ZIP_STORED) as out:
        out.writestr(ZipInfo('retailer-release.json'), compact(details))
        for path in sorted(tree.rglob('*')):
            if path.is_file():
                out.writestr(ZipInfo(path.relative_to(tree).as_posix()), path.read_bytes())
    if not 0 < destination.stat().st_size <= MAX_ARCHIVE:
        destination.unlink()
        raise ValueError('Regional ZIP exceeds the serving transport budget')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--capture', type=Path, help='Reuse a digest-verified direct capture manifest')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    capture = args.capture or live_capture(args.output / 'capture')
    result = assemble(capture, args.output / 'ashkelon.zip', now())
    print(compact(result))


if __name__ == '__main__':
    main()
