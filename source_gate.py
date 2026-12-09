"""Offline, fail-closed checks for an explicitly selected physical store cohort.

The reviewed inventory and grants are private operator inputs. The CLI does
not fetch, publish, sign, grant permission or infer a national denominator.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from audit import audit, iso, load_inputs, stamp, strict_json, verify_shard
from audit_collect import encoded
from audit_identity import metadata_text, normalize_key, split_key
from observation_bridge import digest

ZONE = ZoneInfo('Asia/Jerusalem')
DAY = timedelta(days=1)
REQUIRED_USES = {'collect', 'cache', 'display', 'redistribute'}


def bounded(path, limit=8_000_000):
    if path.is_symlink() or not path.is_file():
        raise ValueError('expected_regular_file')
    with path.open('rb') as file:
        data = file.read(limit + 1)
    if not data or len(data) > limit:
        raise ValueError('invalid_evidence_size')
    return data


def approved(record, directory, now):
    """Check an operator review and the exact supporting bytes, never a URL."""
    if not isinstance(record, dict) or record.get('decision') != 'approved':
        return False
    if not all(metadata_text(record.get(k)) for k in ('authority', 'reference', 'reviewer')):
        return False
    start, reviewed, expiry = (stamp(record.get(k)) for k in ('valid_from', 'reviewed_at', 'valid_until'))
    proof = record.get('proof_sha256')
    if not (start and reviewed and expiry and start <= now < expiry and reviewed <= now and digest(proof)):
        return False
    try:
        folder = directory / 'proofs'
        return not folder.is_symlink() and sha256(bounded(folder / proof)).hexdigest() == proof
    except (OSError, ValueError):
        return False


def permits(record, directory, now, key, gln, uses):
    source, _, _ = split_key(key)
    stores = record.get('stores') if isinstance(record, dict) else None
    return (approved(record, directory, now) and record.get('provider') == 'retailer'
            and (stores == 'all_stores' or isinstance(stores, list) and key in stores)
            and record.get('source_id') == source and record.get('gln') == gln
            and isinstance(record.get('uses'), list) and uses.issubset(record['uses']))


def validate_observations(raw):
    from jsonschema import Draft202012Validator, FormatChecker
    schema = Path(__file__).parent / 'schemas/v1/observations.schema.json'
    doc = strict_json(raw)
    if not Draft202012Validator(strict_json(schema.read_bytes()), format_checker=FormatChecker()).is_valid(doc):
        raise ValueError('invalid_observations')
    return doc['events']


def observations(path):
    return validate_observations(bounded(path, 32_000_000)) if path else []


def candidate_inputs(candidate, docs, now):
    """Use the staged release in place of the snapshot's historical price indexes."""
    manifest = strict_json(bounded(candidate/'publication.json'))
    indexes = manifest['indexes']
    if (type(manifest.get('schema')) is not int or manifest['schema'] != 1 or not stamp(manifest['created_at'])
            or stamp(manifest['created_at']) > now or not indexes
            or manifest['revision'] != sha256(json.dumps(indexes, sort_keys=True).encode()).hexdigest()):
        raise ValueError('invalid_candidate_revision')
    # Avoid joining even one price to a previous publication.
    for path in list(docs):
        if path.endswith('/index.json'):
            del docs[path]
    for source, expected in indexes.items():
        if source not in docs['chains.json'] or split_key(source+'|0|1')[0] != source:
            raise ValueError('unexpected_candidate_source')
        relative = source.replace(':', '-') + '/index.json'
        if (candidate/relative).parent.is_symlink():
            raise ValueError('invalid_candidate_directory')
        payload = bounded(candidate/relative)
        if sha256(payload).hexdigest() != expected:
            raise ValueError('candidate_index_mismatch')
        docs[relative] = strict_json(payload)
    payload = bounded(candidate/'observations.json', 12_000_000)
    if sha256(payload).hexdigest() != manifest['observations_sha256']:
        raise ValueError('candidate_observation_mismatch')
    return manifest, validate_observations(payload)


def direct_days(events, entry, now, authorized_from=None):
    """Only fresh direct fetches. A retained/failing last event blocks the current quote."""
    if not events:
        return 0, False
    days, runs = set(), set()
    latest = None
    for event in sorted(events, key=lambda x: stamp(x['observed_at']) or now):
        fetched, seen, effective = (stamp(event[k]) for k in ('fetched_at', 'observed_at', 'source_timestamp'))
        if not seen or seen > now or event['gln'] != entry['gln']:
            return 0, False
        valid = (event['provider'] == 'retailer' and event['outcome'] == 'success'
                 and event['retained'] is False and event['stage'] == 'publication'
                 and event['error_code'] is None and event['run_id'].strip()
                 and all(event[k] is True for k in ('download_ok', 'parse_ok', 'identity_ok'))
                 and fetched and effective and effective <= fetched <= seen and fetched-effective <= DAY
                 and now-fetched <= 14*DAY
                 and (authorized_from is None or authorized_from <= fetched))
        current = bool(valid and event['sha256'] == entry['sha256']
                       and effective == stamp(entry['stamp'], legacy=True) and now-effective <= DAY)
        # Two mutually inconsistent observations at the same time are ambiguous.
        if latest and seen == latest[0] and current != latest[1]:
            return 0, False
        latest = seen, current
        if valid and event['run_id'] not in runs:
            days.add(fetched.astimezone(ZONE).date())
            runs.add(event['run_id'])
    return len(days), latest[1]


def assess(snapshot, intended, now, *, review_dir=None, events=(), candidate=None):
    keys = sorted(set(intended))
    if len(keys) != len(intended) or any(normalize_key(k) != k for k in keys):
        raise ValueError('duplicate_or_noncanonical_scope_key')
    docs, inputs, errors = load_inputs(snapshot)
    manifest = None
    if candidate:
        if events:
            raise ValueError('duplicate_observation_sources')
        manifest, events = candidate_inputs(candidate, docs, now)
    roster = strict_json((Path(__file__).parent/'audit_data/official-roster.v1.json').read_bytes())
    reports = audit(docs, inputs, now, initial_errors=errors, roster=roster)
    coverage = reports['coverage.json']
    health = reports['health.json']
    registry = reports['identity-registry.json']
    identity = registry['stores']
    issues = []
    if not keys:
        issues.append('no_intended_stores')
    if any(item['code'] in {'source_key_mismatch', 'duplicate_published_key', 'foreign_alias_claim'}
           for item in reports['run-report.json']['errors']):
        issues.append('conflicting_manifest_identity')
    if len(inputs) != len({item['path'] for item in inputs}):
        issues.append('duplicate_snapshot_input')
    if errors or any(not stamp(row.get('observed_at')) or stamp(row['observed_at']) > now
                     for row in inputs if row['status'] == 'available'):
        issues.append('invalid_snapshot_evidence')
    review = strict_json(bounded(review_dir/'review.json')) if review_dir else {}
    if review_dir and (type(review.get('schema_version')) is not int or review['schema_version'] != 1):
        raise ValueError('unsupported_review_version')
    inventory = review.get('inventory', {})
    rows = inventory.get('stores', {})
    grants = review.get('grants', {})
    confirmed = bool(keys and approved(inventory, review_dir, now) and inventory.get('complete') is True
                     and set(rows) == set(keys) and stamp(inventory.get('as_of'))
                     and stamp(inventory['as_of']) <= stamp(inventory['reviewed_at']))
    locations = set()
    if confirmed:
        for key in keys:
            row = rows[key]
            location = metadata_text(row.get('physical_id'))
            if (not location or location.casefold() in locations or row.get('status') != 'open_physical'
                    or not row.get('gln') or row['gln'] != docs['chains.json'].get(split_key(key)[0], {}).get('expected_gln')):
                confirmed = False
                break
            locations.add(location.casefold())
    if not confirmed:
        issues.append('dated_physical_inventory_unverified')
    by_key = defaultdict(list)
    for event in events:
        by_key[event['store_key']].append(event)
    selected = []
    for key in keys:
        source, _, _ = split_key(key)
        cfg = docs['chains.json'].get(source, {})
        gln = cfg.get('expected_gln')
        descriptor = identity.get(key, {})
        alias = registry['aliases'].get(key, {})
        target = alias['target'] if alias.get('status') == 'verified' else key
        index = docs.get(source.replace(':', '-')+'/index.json', {})
        entry = index.get('stores', {}).get(target)
        official = docs.get('official-stores.json', {}).get(source, {})
        data = health['stores'].get(target, {})
        reasons = []
        if not confirmed or rows[key].get('gln') != gln:
            reasons.append('physical_evidence_missing')
        if not (gln and descriptor.get('identity_status') == 'resolved'
                and descriptor.get('gln') == gln and descriptor.get('in_official_stores')
                and descriptor.get('canonical_id') == data.get('canonical_id')
                and data.get('identity_status') == 'resolved'
                and official.get('source_id') == source and official.get('gln') == gln
                and digest(official.get('source_sha256')) and stamp(official.get('observed_at'))
                and now - 14*DAY <= stamp(official['observed_at']) <= now):
            reasons.append('official_identity_unverified')
        grant = grants.get(source)
        allowed = permits(grant, review_dir, now, key, gln, REQUIRED_USES)
        if not allowed:
            reasons.append('reuse_not_approved')
        days, current = 0, False
        if not entry or entry.get('source') != 'retailer' or entry.get('gln') != gln:
            reasons.append('direct_index_missing')
        elif data.get('availability') == 'invalid':
            reasons.append('invalid_index')
        else:
            if verify_shard(candidate or snapshot, target, entry)['availability'] != 'verified':
                reasons.append('shard_unverified')
            records = by_key[target]
            days, current = direct_days(records, entry, now, stamp(grant['valid_from']) if allowed else None)
            if manifest and current:
                latest = max(records, key=lambda row: stamp(row['observed_at']))
                if (latest['run_id'] != manifest['run_id']
                        or stamp(latest['fetched_at']) < stamp(manifest['created_at'])):
                    reasons.append('candidate_observation_not_current')
        if days < 2:
            reasons.append('repeated_direct_days_missing')
        if not current:
            reasons.append('fresh_current_fetch_missing')
        selected.append({'store_key': key, 'price_key': target, 'direct_days': days,
                         'sha256': data.get('sha256'), 'reasons': reasons})
    summary = coverage['summary']
    return {'schema_version': 1, 'evaluated_at': iso(now), 'scope': 'explicit_store_keys',
            'passed': not issues and all(not row['reasons'] for row in selected), 'blockers': issues,
            'cohort_denominator': len(keys) if confirmed else None,
            'stores_passing': sum(not row['reasons'] for row in selected), 'stores': selected,
            'national_physical_denominator': None, 'indexes': summary,
            'index_freshness_at_evaluation': health['summary']['freshness'],
            'index_identity': health['summary']['identity'],
            'official_source_status': dict(Counter(s['official_stores']['status'] for s in coverage['sources'].values())),
            'candidate_revision': manifest['revision'] if manifest else None,
            'snapshot_sha256': sha256(encoded(inputs)).hexdigest(),
            'review_sha256': sha256(encoded(review)).hexdigest() if review else None,
            'observation_sha256': sha256(encoded(events)).hexdigest() if events else None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, required=True, help='Hash-pinned audit snapshot plus local shards')
    parser.add_argument('--review-dir', type=Path, help='Private review.json and proofs/<sha256>')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--observations', type=Path, help='Observation contract v1 for local snapshot shards')
    mode.add_argument('--candidate', type=Path, help='Staged reliability.py publication, indexes, observations and shards')
    parser.add_argument('--store', action='append', default=[], help='Repeat exact source|subchain|store keys')
    args = parser.parse_args()
    try:
        result = assess(args.snapshot, args.store, datetime.now(timezone.utc),
                        review_dir=args.review_dir, events=observations(args.observations), candidate=args.candidate)
    except (OSError, KeyError, ValueError, AttributeError, TypeError, OverflowError) as exc:
        result = {'passed': False, 'blockers': ['invalid_input'], 'error_type': type(exc).__name__}
    print(json.dumps(result, sort_keys=True, ensure_ascii=False, separators=(',', ':')))
    return 0 if result['passed'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
