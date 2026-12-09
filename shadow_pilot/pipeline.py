"""Bind B to A and F, then independently check the fixed reference basket."""
from datetime import datetime
from hashlib import sha256
import gzip
import io
from pathlib import Path
import re
from time import perf_counter

from audit import audit, strict_json, verify_shard
from audit_collect import encoded
from observation_bridge import bridge
from object_storage.__main__ import release_files
from refresh import CHAINS
from serving.build import build
from serving.query import DirectoryReader, Engine
from serving.sources import Sources

from .collector import Rejected
from .plan import BARCODE, CANONICAL, CHAIN, KEY, QUANTITY, REGION, SUBCHAIN, STORE, instant, iso

FOLDER = CHAIN.replace(':', '-')
METADATA = 'manifests/shadow-pilot.json'
C_MAX_BYTES = 20_000_000


def ask(engine, clock, reference, *, region=REGION):
    result = {'barcode': BARCODE, 'quantity': QUANTITY, 'source_price_cents': reference,
              'expected_total_cents': reference*QUANTITY if reference is not None else None,
              'served_total_cents': None, 'status': 'unverified', 'promotions': {}}
    query_at = iso(clock())
    matches = engine.lookup_barcode(BARCODE, limit=10)
    products = matches['products']
    if len(products) > 1 or matches['has_more']:
        result['status'] = 'ambiguous'
        return result
    if not products:
        result['status'] = 'missing' if reference is None else 'mismatch'
        return result
    quoted = engine.basket([{'product_id': products[0]['id'], 'quantity': QUANTITY}], [region],
                           store_ids=[CANONICAL], at=query_at)
    store = quoted['stores'][CANONICAL]
    cell = quoted['lines'][0]['stores'][CANONICAL]
    result['served_total_cents'] = cell['line_total_cents']
    promotions = cell.get('promotions', [])
    result['promotions'] = {'coverage': cell['promotion_status'],
                            'reported': len(promotions),
                            'offers_with_amount_without_membership': sum(
                                item['offer_total_cents'] is not None for item in promotions),
                            'eligibility': sorted({item['eligibility'] for item in promotions}),
                            'baseline_at': store['promotion_baseline_at'],
                            'history': store['history_coverage']}
    if any(item['offer_total_cents'] is not None and item['eligibility'] != 'eligible'
           for item in promotions):
        result['status'] = 'promotion_guard_failure'
    elif reference is None:
        result['status'] = 'missing' if cell['price_status'] == 'missing' else 'mismatch'
    elif (cell['price_status'] == 'listed' and cell['price_cents'] == reference
          and cell['line_total_cents'] == result['expected_total_cents']):
        result['status'] = 'matched'
    else:
        result['status'] = 'mismatch'
    return result


def portable_file(root, name, limit):
    path = (root/name).resolve()
    if not path.is_relative_to(root.resolve()):
        raise Rejected('c_input_path_invalid')
    with path.open('rb') as stream:
        body = stream.read(limit+1)
    if len(body) > limit:
        raise Rejected('c_input_too_large')
    return body


def capture_c(work, incremental, history, report):
    if incremental is None:
        return None, None
    name = Path(FOLDER)/f'{SUBCHAIN}-{STORE}.json'
    body = portable_file(incremental, name, C_MAX_BYTES)
    snapshot = work/'incremental'
    (snapshot/name).parent.mkdir(parents=True)
    (snapshot/name).write_bytes(body)
    report['c_inputs'] = {'branch_snapshot_sha256': sha256(body).hexdigest()}
    if history is None:
        return snapshot, None
    manifest = strict_json(portable_file(history, Path('manifest.json'), 1_000_000))
    if manifest['version'] != 1:
        raise Rejected('c_history_version_invalid')
    output = work/'history'
    output.mkdir()
    selected = []
    remaining = C_MAX_BYTES
    remaining_plain = C_MAX_BYTES*4
    days = set()
    for row in manifest['partitions']:
        name = row['path']
        if not re.fullmatch(r'bina%3Agoodpharm/[0-9]{4}-[0-9]{2}-[0-9]{2}[.]jsonl[.]gz', name):
            continue
        if (name in days or not 0 < row['gzip_bytes'] <= remaining
                or not 0 < row['jsonl_bytes'] <= remaining_plain
                or not 0 < row['events'] <= 50_000):
            raise Rejected('c_history_partition_invalid')
        days.add(name)
        body = portable_file(history, Path(name), row['gzip_bytes'])
        if len(body) != row['gzip_bytes']:
            raise Rejected('c_history_partition_size_mismatch')
        # Bound an operator-supplied gzip before F reads any records from it.
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
            plain = stream.read(row['jsonl_bytes']+1)
        if len(plain) != row['jsonl_bytes'] or plain.count(b'\n') != row['events']:
            raise Rejected('c_history_partition_size_mismatch')
        (output/name).parent.mkdir(exist_ok=True)
        (output/name).write_bytes(body)
        selected.append(row)
        remaining -= len(body)
        remaining_plain -= len(plain)
    manifest_bytes = encoded({'version': 1, 'partitions': selected})
    (output/'manifest.json').write_bytes(manifest_bytes)
    report['c_inputs'].update(history_manifest_sha256=sha256(manifest_bytes).hexdigest(),
                              history_partitions=len(selected), history_bytes=C_MAX_BYTES-remaining)
    return snapshot, output


def prepare(work, collected, clock, report, *, incremental=None, history=None):
    """Return validated files, with no writes to the live pilot namespace."""
    pages, audited, candidate = (work / name for name in ('pages', 'audit', 'release'))
    shard = pages/FOLDER/f'{SUBCHAIN}-{STORE}.gz'
    shard.parent.mkdir(parents=True)
    shard.write_bytes(collected['shard'])
    index = {'stores': {KEY: collected['entry']}, 'aliases': {}}
    index_path = shard.with_name('index.json')
    index_path.write_bytes(encoded(index))
    verified = {KEY: verify_shard(pages, KEY, collected['entry'])}
    if verified[KEY]['availability'] != 'verified':
        raise Rejected('shard_not_verified')
    now = instant(clock())
    observations = bridge({CHAIN: index}, {}, {CHAIN: [collected['row']]}, [], verified, report['run_id'], now)
    reports = audit({'chains.json': {CHAIN: CHAINS[CHAIN]}, f'{FOLDER}/index.json': index,
                     'official-stores.json': {CHAIN: collected['official']}}, [],
                    now, observations=observations, verification=verified)
    audited.mkdir()
    for name in ('health.json', 'identity-registry.json'):
        (audited/name).write_bytes(encoded(reports[name]))
    health = reports['health.json']['stores'][KEY]
    if (health['canonical_id'] != CANONICAL or health['identity_status'] != 'resolved'
            or health['retained'] is not False or health['fetched_at'] is None
            or health['source_timestamp'] is None):
        raise Rejected('audit_binding_not_verified')
    incremental, history = capture_c(work, incremental, history, report)
    sources = Sources(audited, pages=pages, incremental=incremental, history=history)
    snapshot = sources.store(KEY)
    if incremental and (not sources.has_incremental(KEY) or snapshot.state != 'available'
                        or instant_from_text(snapshot.source_timestamp) != collected['source_at']):
        raise Rejected('c_price_baseline_does_not_match_direct_file')
    started = perf_counter()
    build(sources, {REGION: [KEY]}, candidate, as_of=iso(now))
    report['timings_ms']['build'] = elapsed(started)
    report['promotion_coverage'] = {
        'kind': snapshot.kind, 'baseline_at': snapshot.promotion_baseline_at,
        'rules': len(snapshot.promotions),
        'unsupported_rules': sum(bool(row['value'].get('unsupported_reasons')) for row in snapshot.promotions),
        'history_loaded': history is not None,
    }
    started = perf_counter()
    reference = ask(Engine(DirectoryReader(candidate)), clock, collected['reference_price'])
    report['timings_ms']['basket'] = elapsed(started)
    report['reference'] = reference
    if reference['status'] != 'matched':
        raise Rejected('reference_'+reference['status'])
    report['coverage']['serving_products'] = len(snapshot.prices)
    files = release_files(candidate)
    files.update({'normalized/pilot/source-index.json': index_path, 'normalized/pilot/source.gz': shard,
                  'manifests/pilot-health.json': audited/'health.json',
                  'manifests/pilot-identity.json': audited/'identity-registry.json'})
    return files


def instant_from_text(value):
    return instant(datetime.fromisoformat(value))


def elapsed(start):
    return round((perf_counter()-start)*1000, 3)


def verify_bootstrap(directory, clock):
    result = strict_json((directory/'result.json').read_bytes())
    release = directory/'release'
    if (result['source_key'] != KEY or result['identity']['canonical_id'] != CANONICAL
            or result['barcode'] != BARCODE or result['quantity'] != QUANTITY
            or type(result['price_cents']) is not int or result['price_cents'] <= 0
            or result['line_total_cents'] != result['price_cents']*QUANTITY):
        raise Rejected('bootstrap_scope_mismatch')
    source_at = instant_from_text(result['health']['source_timestamp'])
    fetched_at = instant_from_text(result['observed_at'])
    if source_at > fetched_at or fetched_at > instant(clock()):
        raise Rejected('bootstrap_source_clock_invalid')
    engine = Engine(DirectoryReader(release))
    regions = list(engine.manifest['regions'])
    if len(regions) != 1:
        raise Rejected('bootstrap_region_ambiguous')
    reference = ask(engine, clock, result['price_cents'], region=regions[0])
    if reference['status'] != 'matched':
        raise Rejected('bootstrap_reference_mismatch')
    return result, release_files(release), source_at
