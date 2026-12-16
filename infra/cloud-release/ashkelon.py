"""Build an independently refreshed city/retailer partition from direct feeds."""
import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import file_digest, sha256
import itertools
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.parse import urlsplit
from zipfile import BadZipFile, ZIP_STORED, ZipFile, ZipInfo

from israeli_prices import FileType, StoresFile, get_adapter, parse
from lxml import html

from audit import VERSION, audit, strict_json
from audit_identity import metadata_text
from collector_http import Budget, SafeClient, SourceError, public_url
from collector_payload import unpack
from incremental.engine import Engine
from incremental.feed import parse_feed
from incremental.history import export_partitions
from incremental.model import FILE, Source, compact
from retailer_sources import AdapterClient, CHAINS
from serving.build import build
from serving.model import barcode, base_quantity, identity_text, number
from serving.sources import Sources

REGION = 'ashkelon'
BRANCHES = {
    'shufersal:shufersal': (('2', '14'), ('2', '181')),
    'carrefour:carrefour': (('1', '4'),),
    'bina:shuk-hayir': (('0', '5'),),
}
PARTITIONS = {
    **BRANCHES,
    'carrefour:carrefour': (('1', '4'), ('1', '65')),
    'cerberus:ramilevi': (('1', '56'),),
    'cerberus:osherad': (('1', '22'),),
}
REGIONAL_BRANCHES = {
    REGION: PARTITIONS,
    'tel-aviv': {'shufersal:shufersal': (('1', '7'),)},
}
CITIES = {
    REGION: ('אשקלון', 7100),
    'tel-aviv': ('תל אביב-יפו', 5000),
}
MAX_ARCHIVE = 24_000_000
MAX_INPUT = 6_000_000
MAX_CAPTURE = 32_000_000
MAX_FILES = 36
PRICE_AGE = timedelta(hours=48)
FEED_NAME = re.compile(r'[A-Za-z0-9_.-]{1,100}\Z')
DIGEST = re.compile(r'[a-f0-9]{64}\Z')
MAX_DETAILS = 65_536
MAX_WITNESS_BYTES = 32_000
WITNESS_PRODUCT_FIELDS = ('gtin', 'weighted', 'quantity', 'quantity_unit', 'name', 'manufacturer',
                          'quantity_in_package', 'quantity_in_package_raw')
WITNESS_PROVENANCE = ('filename', 'sha256', 'url', 'observed_at', 'published_at')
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


def partition_key(source, region=REGION):
    return f"{region}--{CHAINS[source]['expected_gln']}"


def is_direct_url(url, source, name):
    parsed = urlsplit(url)
    return (parsed.scheme == 'https' and parsed.hostname in direct_hosts(source)
            and parsed.path.rsplit('/', 1)[-1] == name and public_url(url) == url)


def shufersal_listing(client, base, number, category):
    page = client.get(base.rstrip('/') + '/FileObject/UpdateCategory',
                      params={'catID': category, 'storeId': number, 'page': 1}).raise_for_status()
    for href in html.fromstring(page.content).xpath('//a/@href'):
        url = urlsplit(href)
        if url.scheme == 'https' and url.hostname == 'pricesprodpublic.blob.core.windows.net':
            yield url.path.rsplit('/', 1)[-1], href


def choices(source, client, branches):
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

    for sub, number in branches:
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


def live_capture(folder, branches=BRANCHES):
    """Keep only targeted full files and at most two same-store price observations."""
    files = []
    shared = Budget(requests=70, per_domain=30, bytes_limit=MAX_CAPTURE,
                    deadline=monotonic() + 170)
    folder.mkdir()
    for source, stores in branches.items():
        client = SafeClient(direct_hosts(source), shared, timeout=12, max_bytes=MAX_INPUT)
        for filename, url, kind in choices(source, client, stores):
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


def captured(path, branches, *, price_only=False):
    with path.open('rb') as stream:
        content = stream.read(65_537)
    if len(content) > 65_536:
        raise ValueError('Capture manifest exceeds its byte limit')
    manifest = strict_json(content)
    files = manifest.get('files')
    if manifest.get('schema') != 1 or not isinstance(files, list) or not 1 <= len(files) <= MAX_FILES:
        raise ValueError('Expected a bounded direct retailer capture')
    total = 0
    seen = set()
    for row in files:
        if not isinstance(row, dict) or row.get('source_id') not in branches:
            continue
        source, name, url = row['source_id'], row['filename'], row['url']
        if price_only and row['kind'] == 'feed' and not name.lower().startswith('pricefull'):
            continue
        if (not FEED_NAME.fullmatch(name) or name in seen or row['kind'] not in {'stores', 'feed'}
                or not is_direct_url(url, source, name)):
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


def retailer_evidence(capture, clock, branches=BRANCHES, *, region=REGION, skip_other_branches=False, price_only=False):
    registries, feeds, evidence = {}, [], []
    city, code = CITIES[region]
    for row, data in captured(capture, branches, price_only=price_only):
        source = row['source_id']
        gln = CHAINS[source]['expected_gln']
        file_scope = filename_scope(row['filename'])
        if (skip_other_branches and row['kind'] == 'feed' and file_scope and file_scope[0] == gln
                and file_scope[1:] not in branches[source]):
            continue
        observed = datetime.fromisoformat(row['observed_at'])
        if not observed.tzinfo or observed > clock or observed < clock - PRICE_AGE:
            raise ValueError('Direct capture is outside the publication window')
        if row['kind'] == 'stores':
            registry = parse(unpack(data, limit=16_000_000))
            if (not isinstance(registry, StoresFile) or registry.chain_id != gln or source in registries
                    or not row['filename'].lower().startswith('stores' + gln)):
                raise ValueError('Invalid official Stores registry binding')
            physical = [r.model_dump() for r in registry.stores
                        if str(r.city).strip() in {str(code), city} and str(r.store_type) == '1']
            registries[source] = {'status': 'available', 'gln': gln, 'file': row['filename'],
                                  'source_sha256': row['sha256'], 'url': row['url'],
                                  'observed_at': row['observed_at'], 'stores': physical}
        else:
            batch = parse_feed(Source(source, gln, 'retailer', row['filename'], row['observed_at'], row['url']), data)
            if (not batch.full or batch.family not in {'price', 'promo'}
                    or tuple(batch.scope[2:]) not in branches[source] or not batch.rows):
                raise ValueError('Feed differs from the admitted source, branch or family')
            feeds.append(batch)
        evidence.append({**row, 'bytes': len(data)})
    return registries, sorted(feeds, key=lambda b: (b.published_at, b.scope, b.family)), evidence


def package_fingerprint(product):
    base = base_quantity(product)
    code = product['gtin']
    if (not code or barcode(code) != code or code.startswith(('2', '02', '002', '0002', '0000002'))
            or product.get('item_type', '1') != '1'
            or ('retailer_item_code' in product and barcode(product['retailer_item_code']) != code)
            or product['weighted'] is not False or base is None
            or not metadata_text(product['name']) or not metadata_text(product['manufacturer'])):
        return None
    return product['gtin'], base, identity_text(product['name']), identity_text(product['manufacturer'])


# Manufacturer catalogue checks are opt-in for offline paired replays.
# Only the literal trade description and its maker-suffixed spelling are
# supported. These are NOT package counts or replacements for source fields.
# https://soglowek.co.il/מוצר/קבנוס-ונקניק-שלם/קבנוס/קבנוס-מעודן-135-גרם/
# https://soglowek.co.il/מוצר/קבנוס-ונקניק-שלם/קבנוס/קבנוס-פפרוני-135-גרם/
CATALOGUE_CHECKS = {
    '07290012227912': ('זוגלובק', 'קבנוס מעודן', 135),
    '07290109581101': ('זוגלובק', 'קבנוס פפרוני', 135),
}


def confirmed_trade_description(product, fingerprint):
    if not fingerprint or fingerprint[0] not in CATALOGUE_CHECKS:
        return None
    code, (unit, mass), title, maker = fingerprint
    brand, trade, grams = CATALOGUE_CHECKS[code]
    if (maker != brand or unit != 'kg' or mass * 1000 != grams
            or title not in (f'{trade} {grams} גרם', f'{trade} {brand}')
            or identity_text(product.get('description') or '') != title
            or product.get('item_type') != '1'
            or barcode(product.get('retailer_item_code')) != code):
        return None
    return (code, unit, mass, trade, maker)


def package_witnesses(records, *, reviewed=False):
    witnesses = defaultdict(dict)
    observed, conflicts = {}, set()
    for record in records:
        product = record['value']['product']
        fingerprint = package_fingerprint(product)
        count = number(product['quantity_in_package'])
        code = product['gtin']
        if not code:
            continue
        # Group before joining. A third observation can contradict a seemingly
        # exact pair even if it falls in a different name/size bucket.
        # The supplemental evidence only checks contradictions across the
        # whole group. Actual joins still require byte-for-byte equal
        # package_fingerprint keys, including the unmodified title.
        comparison = fingerprint
        if reviewed and code in CATALOGUE_CHECKS:
            comparison = confirmed_trade_description(product, fingerprint)
        if not comparison or observed.setdefault(code, comparison) != comparison:
            conflicts.add(code)
        if product['quantity_in_package'] is not None and count != 1:
            conflicts.add(code)
        if metadata_text(product.get('quantity_in_package_raw')):
            conflicts.add(code)
        if (fingerprint and count == 1 and not product['quantity_in_package_raw']
                and not re.search(r'מארז|שישיי?ה|שלישיי?ה|רביעיי?ה|זוגייה|\d\s*[xX×*]\s*\d', product['name'])):
            witnesses[fingerprint].setdefault(count, []).append(record)
    return {key: rows for key, rows in witnesses.items() if key[0] not in conflicts
            and (not reviewed or key[0] in CATALOGUE_CHECKS)}


def in_window(stamp, clock):
    observed = datetime.fromisoformat(stamp)
    return bool(observed.tzinfo and timedelta() <= clock - observed <= PRICE_AGE)


def capture_witnesses(capture, selected, clock, region=REGION):
    if capture is None:
        return
    for source, stores in REGIONAL_BRANCHES[region].items():
        if source == selected:
            continue
        try:
            registries, feeds, _ = retailer_evidence(capture, clock, {source: stores}, region=region, price_only=True)
        except (OSError, ValueError, KeyError, TypeError):
            continue  # Bad optional evidence cannot suppress a verified source partition.
        physical = {(str(int(row['sub_chain_id'])), str(int(row['store_id'])))
                    for row in registries.get(source, {}).get('stores', []) if metadata_text(row['address'])}
        recent = {batch.scope: batch for batch in feeds if batch.scope[2:] in physical
                  and in_window(batch.published_at, clock)}
        for scope, batch in recent.items():
            provenance = {'filename': batch.source.filename, 'sha256': batch.sha256, 'url': batch.source.url,
                          'published_at': batch.published_at, 'observed_at': batch.source.observed_at}
            for row in batch.rows.values():
                if row.value is not None:
                    yield {'scope': list(scope), 'provenance': provenance, 'value': row.value}


def validated_witness(record, selected, clock, region):
    scope = record['scope']
    [source, gln, sub, store] = scope
    provenance = record['provenance']
    name, link = provenance['filename'], provenance['url']
    product = record['value']['product']
    pin, observed = provenance['published_at'], provenance['observed_at']
    scope_options = REGIONAL_BRANCHES[region]
    if (source == selected or source not in scope_options or (sub, store) not in scope_options[source]
            or gln != CHAINS[source]['expected_gln'] or filename_scope(name) != (gln, sub, store)
            or not name.lower().startswith('pricefull') or not is_direct_url(link, source, name)
            or not DIGEST.fullmatch(provenance['sha256']) or not in_window(pin, clock)
            or not in_window(observed, clock) or datetime.fromisoformat(pin) > datetime.fromisoformat(observed)
            or not product['gtin'] or barcode(product['gtin']) != product['gtin']
            or not package_fingerprint(product)):
        return False
    count = number(product['quantity_in_package'])
    return count is not None and count % 1 == 0 and product['quantity_in_package_raw'] is None


def prior_witnesses(prior, source, clock, region=REGION):
    if prior is None:
        return
    path, digest = Path(prior[0]), prior[1]
    try:
        if (not DIGEST.fullmatch(digest) or not path.is_file() or path.is_symlink()
                or not 0 < path.stat().st_size <= MAX_ARCHIVE):
            return
        with path.open('rb') as stream:
            if file_digest(stream, 'sha256').hexdigest() != digest:
                return
            stream.seek(0)
            with ZipFile(stream) as archive:
                meta = archive.getinfo('retailer-release.json')
                if meta.file_size > MAX_DETAILS or meta.compress_type != ZIP_STORED:
                    return
                details = strict_json(archive.read(meta))
        if (details['region'] != region or details['kind'] != 'retailer_snapshot'
                or details['partition'] != partition_key(source, region)):
            return
        for record in details.get('package_witness_evidence', []):
            try:
                valid = validated_witness(record, source, clock, region)
            except (ValueError, TypeError, KeyError, AttributeError):
                continue
            if valid:
                yield record
    except (OSError, BadZipFile, ValueError, TypeError, KeyError):
        return


def retain_witness(record, retained):
    proof = {
        'scope': record['scope'],
        'provenance': {field: record['provenance'][field] for field in WITNESS_PROVENANCE},
        'value': {'product': {field: record['value']['product'][field] for field in WITNESS_PRODUCT_FIELDS}},
    }
    raw = compact(proof)
    size = len(raw.encode()) + 1
    if raw not in retained and sum(retained.values()) + size <= MAX_WITNESS_BYTES:
        retained[raw] = size


def enrich(record, witnesses, *, retained=None):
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
    evidence.update({field: other['provenance'][field] for field in ('observed_at', 'published_at')
                     if field in other['provenance']})
    if retained is not None:
        retain_witness(other, retained)
    logical_product = dict(product, quantity_in_package=other['value']['product']['quantity_in_package'],
                           quantity_in_package_raw=None)
    return {**record, 'value': {**record['value'], 'product': logical_product},
            'provenance': dict(record['provenance'], package_evidence=evidence)}


REPLAY_SOURCES = ('shufersal:shufersal', 'cerberus:ramilevi', 'cerberus:osherad', 'carrefour:carrefour')


def checked_replay_rows(capture, source, clock):
    required = {(other, sub, store) for other in REPLAY_SOURCES if other != source
                for sub, store in PARTITIONS[other]}
    for record in capture_witnesses(capture, source, clock):
        other, _, sub, store = record['scope']
        required.discard((other, sub, store))
        yield record
    if required:
        raise ValueError('Incomplete cross-retailer review evidence')


def assemble(capture, destination, clock, *, source=None, region=REGION, witness_capture=None, prior=None, reviewed=False):
    if reviewed and (source not in REPLAY_SOURCES or region != REGION or prior is not None
                     or capture != witness_capture):
        raise ValueError('Reviewed local replay requires one shared original capture')
    branches = {source: REGIONAL_BRANCHES[region][source]} if source else BRANCHES
    registries, feeds, evidence = retailer_evidence(capture, clock, branches, region=region,
                                                   skip_other_branches=source is None)
    directory = {'day': clock.date().isoformat(), 'stores': {}}
    published, verification, observations, price_baselines = {}, {}, [], {}
    verified_sizes = {row["sha256"]: row["bytes"] for row in evidence}
    scope_key = lambda scope: '|'.join((scope[0], *scope[2:]))
    city, code = CITIES[region]
    for retailer, report in registries.items():
        for row in report['stores']:
            key = f"{retailer}|{int(row['sub_chain_id'])}|{int(row['store_id'])}"
            directory['stores'][key] = [retailer, row['name'], row['address'], city,
                                        code, '1', report['observed_at'], report['gln'], False]
    for batch in feeds:
        if batch.family == 'price':
            price_baselines[batch.scope] = batch
    for scope, batch in price_baselines.items():
        key = scope_key(scope)
        if key not in directory['stores'] or not metadata_text(directory['stores'][key][2]):
            raise ValueError('No matching physical Stores record for a published candidate')
        if not in_window(batch.published_at, clock):
            raise ValueError('PriceFull source baseline is outside the publication window')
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
    if set(published) != set(branches) or any(len(rows) != len(branches[key]) for key, rows in published.items()):
        raise ValueError('Missing an admitted grocery branch; leave the active partition in place')
    documents = {'chains.json': {source: CHAINS[source] for source in published},
                 'official-stores.json': registries, 'national-directory.json': directory}
    documents.update({f'{source.replace(":", "-")}/index.json': {'stores': rows}
                      for source, rows in published.items()})
    reports = audit(documents, [], clock, observations={'schema_version': VERSION, 'events': observations},
                    verification=verification)
    counted = defaultdict(int)
    retained = {} if source else None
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
            witnesses = package_witnesses(itertools.chain(
                current, (checked_replay_rows(capture, source, clock) if reviewed else
                          capture_witnesses(witness_capture, source, clock, region)),
                prior_witnesses(prior, source, clock, region)), reviewed=reviewed)
            histories = export_partitions(engine.db, history_dir)
            for scope, baseline in price_baselines.items():
                price = [enrich(record, witnesses, retained=retained) for record in engine.current('price', scope)]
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
        manifest = build(src, {region: keys}, tree, as_of=clock.isoformat(), compact_search=True)
        if manifest['regions'][region]['resolved_stores'] != len(keys):
            raise ValueError('Serving compiler did not resolve all admitted physical branches')
        details = {
            'kind': 'retailer_snapshot', 'region': region, 'sources': len(published), 'stores': len(keys),
            **counted, 'history_events': sum(row['events'] for row in histories),
            'price_baseline_at': min(batch.published_at for batch in price_baselines.values()),
            'promotion_baseline_at': min((b.published_at for b in feeds if b.family == 'promo'), default=None),
            'source_provenance': evidence,
        }
        if source:
            details['partition'] = partition_key(source, region)
            details['package_witness_evidence'] = [strict_json(raw.encode()) for raw in sorted(retained)]
        pack(tree, destination, details)
    return details


def pack(tree, destination, details):
    metadata = compact(details).encode()
    if len(metadata) > MAX_DETAILS:
        raise ValueError('Retailer release metadata exceeds its byte limit')
    with TemporaryDirectory(prefix='.mezol-package-', dir=destination.parent) as temp:
        staging = Path(temp) / 'release.zip'
        with ZipFile(staging, 'x', compression=ZIP_STORED) as out:
            out.writestr(ZipInfo('retailer-release.json'), metadata)
            for path in sorted(tree.rglob('*')):
                if path.is_file():
                    out.writestr(ZipInfo(path.relative_to(tree).as_posix()), path.read_bytes())
        if not 0 < staging.stat().st_size <= MAX_ARCHIVE:
            raise ValueError('Regional ZIP exceeds the serving transport budget')
        destination.hardlink_to(staging)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    parser.add_argument('--region', default=REGION, choices=REGIONAL_BRANCHES, help='Logical city region')
    parser.add_argument('--source', choices=PARTITIONS, help='Refresh one retailer independently')
    parser.add_argument('--capture', type=Path, help='Reuse a digest-verified direct capture manifest')
    parser.add_argument('--witness-capture', type=Path, help='Optional independently verified package evidence')
    parser.add_argument('--prior-archive', nargs=2, metavar=('ARCHIVE', 'SHA256'),
                        help='Reuse unexpired package evidence from this partition’s pinned prior archive')
    args = parser.parse_args()
    available = REGIONAL_BRANCHES[args.region]
    if (args.source is None and args.region != REGION) or (args.source is not None and args.source not in available):
        parser.error('Choose an admitted retailer for the selected region')
    if args.prior_archive and not args.source:
        parser.error('--prior-archive requires --source')
    name = partition_key(args.source, args.region) if args.source else REGION
    branches = {args.source: available[args.source]} if args.source else BRANCHES
    try:
        args.output.mkdir(parents=True, exist_ok=True)
        capture_dir = f'{name}-capture' if args.source else 'capture'
        capture = args.capture or live_capture(args.output / capture_dir, branches)
        result = assemble(capture, args.output / f'{name}.zip', now(),
                          source=args.source, region=args.region, witness_capture=args.witness_capture,
                          prior=args.prior_archive)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        if args.source is None:
            raise
        failure = {'status': 'unavailable', 'source': args.source, 'partition': name, 'reason': type(exc).__name__}
        if isinstance(exc, SourceError):
            failure.update(reason=exc.code, http_status=exc.status)
        print(compact(failure))
        return 1
    print(compact({'status': 'available', 'source': args.source, **result} if args.source else result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
