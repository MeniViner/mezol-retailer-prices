"""Offline-first national audit. Sidecar reports only; no ingestion mutations."""
from __future__ import annotations
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import time
from zoneinfo import ZoneInfo

from audit_collect import BASE, encoded, fetch
from audit_identity import reconcile, split_key

VERSION = '1.0.0'
HERE = Path(__file__).resolve().parent


def strict_json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('duplicate_json_key')
            result[key] = value
        return result
    def invalid(value):
        raise ValueError('nonfinite_json')
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)


def stamp(value, legacy=False):
    if not isinstance(value, str) or len(value) < 16:
        return None
    try:
        result = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if result.tzinfo is None:
            if not legacy:
                return None
            # Legacy refresh.py emits local Israel timestamps without an offset.
            zone = ZoneInfo('Asia/Jerusalem')
            a, b = result.replace(tzinfo=zone, fold=0), result.replace(tzinfo=zone, fold=1)
            if a.utcoffset() != b.utcoffset():
                return None  # ambiguous/nonexistent DST wall time
            result = a
        return result.astimezone(timezone.utc)
    except ValueError:
        return None


def iso(value):
    return value.isoformat(timespec='seconds') if value else None


def freshness(value, now, fresh=24, stale=48, legacy=False):
    source = stamp(value, legacy)
    if source is None:
        return {'status': 'unknown', 'source_timestamp': None, 'age_hours': None}
    age = (now-source).total_seconds()/3600
    return {'status': 'future' if age < -0.25 else 'fresh' if age <= fresh else 'aging' if age <= stale else 'stale',
            'source_timestamp': iso(source), 'age_hours': round(age, 3)}


def load_inputs(root):
    """A missing/invalid index is not an empty retailer; retain the failure state."""
    manifest = strict_json((root/'snapshot.json').read_bytes())
    documents, inputs, errors = {}, [], []
    for entry in manifest['inputs']:
        record = dict(entry)
        relative = Path(entry['path'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('unsafe_snapshot_path')
        if entry['status'] == 'available':
            try:
                path = root/relative
                if not path.resolve().is_relative_to(root.resolve()):
                    raise ValueError('unsafe_snapshot_symlink')
                raw = path.read_bytes()
                if hashlib.sha256(raw).hexdigest() != entry['sha256']:
                    raise ValueError('input_digest_mismatch')
                documents[entry['path']] = strict_json(raw)
            except (ValueError, OSError) as exc:
                record.update(status='invalid', error=str(exc) if isinstance(exc, ValueError) else type(exc).__name__)
                errors.append({'input': entry['path'], 'code': record['error']})
        inputs.append(record)
    return documents, inputs, errors


def directory_rows(doc, errors):
    if not isinstance(doc, dict) or not isinstance(doc.get('stores'), dict):
        errors.append({'input': 'national-directory.json', 'code': 'missing_or_invalid_directory'})
        return {}
    result = {}
    for key, row in doc['stores'].items():
        if not isinstance(row, list) or len(row)<9:
            result[key] = {}
            errors.append({'input': key, 'code': 'malformed_directory_row'})
            continue
        result[key] = dict(zip(('chain_name','name','address','city','city_code','store_type','source_timestamp','gln','city_inferred'), row))
        for field in ('chain_name','name','address','city','source_timestamp','gln'):
            if not isinstance(result[key][field],str):
                result[key][field] = None
                errors.append({'input':key,'code':'invalid_directory_'+field})
        if type(result[key]['store_type']) not in (str,int):
            result[key]['store_type'] = None
    return result


def verify_shard(root, key, entry, remote=False):
    result = {'availability': 'invalid', 'bytes': 0, 'records': None, 'error': None}
    try:
        source, sub, num = split_key(key)
        relative = f"{source.replace(':','-')}/{sub}-{num}.gz"
        path = root/relative
        if not remote and not path.exists():
            result.update(availability='missing', error='shard_missing')
            return result
        if not remote and not path.resolve().is_relative_to(root.resolve()):
            raise ValueError('unsafe_shard_path')
        if remote:
            raw = fetch(BASE+relative)
        else:
            with path.open('rb') as file:
                raw = file.read(8_000_001)
        result['bytes'] = len(raw)
        if len(raw)>8_000_000:
            raise ValueError('compressed_size_limit')
        if hashlib.sha256(raw).hexdigest() != entry.get('sha256'):
            raise ValueError('shard_digest_mismatch')
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            plain = stream.read(90_000_001)
        if len(plain)>90_000_000:
            raise ValueError('decompressed_size_limit')
        bundle = strict_json(plain)
        if not isinstance(bundle, dict) or any(bundle.get(k)!=entry.get(k) for k in ('file','gln','stamp')) or bundle.get('key')!=key:
            raise ValueError('shard_identity_mismatch')
        rows = bundle.get('rows')
        if not isinstance(rows, list) or len(rows) != entry.get('count') or not rows:
            raise ValueError('shard_count_mismatch')
        seen = set()
        for row in rows:
            if (not isinstance(row,list) or len(row)!=7 or not isinstance(row[0],str)
                    or row[0] in seen or not isinstance(row[1],str) or not row[1]
                    or type(row[5]) is not int or row[5]<=0 or type(row[6]) is not bool):
                raise ValueError('invalid_or_duplicate_price_row')
            seen.add(row[0])
        result.update(availability='verified', records=len(rows))
    except (OSError, ValueError, EOFError, KeyError, TypeError) as exc:
        result['error'] = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
        if isinstance(exc, OSError) and result['bytes']==0:
            result['availability'] = 'unavailable'
    return result


def observation_state(key, entry, events, now):
    """Only explicit successful fetch+parse+identity observations establish success.

    Historical success may be carried in observations; checkedAt is never promoted.
    An unchanged SHA alone does not establish retention or successful refetch.
    """
    valid, problems = [], []
    for event in events:
        if event.get('store_key')!=key:
            continue
        if event.get('gln') != entry.get('gln'):
            problems.append('observation_gln_conflict')
            continue
        observed, fetched = stamp(event.get('observed_at')), stamp(event.get('fetched_at'))
        if observed is None or observed > now or (fetched and fetched>observed):
            problems.append('invalid_observation_time')
            continue
        if event.get('outcome') == 'success':
            if (fetched is None or not all(event.get(k) is True for k in ('download_ok','parse_ok','identity_ok'))
                    or not isinstance(event.get('sha256'),str) or len(event['sha256'])!=64 or event.get('provider') not in ('retailer','archive','over','priceil')):
                problems.append('unverified_success_observation')
                continue
        valid.append(event)
    successes = [e for e in valid if e.get('outcome')=='success']
    direct = [e for e in successes if e.get('provider')=='retailer']
    current = [e for e in valid if e.get('sha256')==entry.get('sha256')]
    latest = max(current, key=lambda e: stamp(e['observed_at']), default={})
    fetched = max((stamp(e['fetched_at']) for e in current if e.get('outcome')=='success'), default=None)
    retained = latest.get('retained') if type(latest.get('retained')) is bool else None
    return {'fetched_at': iso(fetched), 'last_any_success_at': iso(max((stamp(e['fetched_at']) for e in successes), default=None)),
            'last_direct_success_at': iso(max((stamp(e['fetched_at']) for e in direct), default=None)),
            'retained': retained, 'observation_errors': sorted(set(problems))}


def audit(documents, inputs, now, *, fresh_hours=24, stale_hours=48, observations=None,
          roster=None, verification=None, initial_errors=None):
    if not (math.isfinite(fresh_hours) and math.isfinite(stale_hours) and 0 < fresh_hours <= stale_hours):
        raise ValueError('invalid_freshness_thresholds')
    if now.tzinfo is None:
        raise ValueError('audit_time_requires_offset')
    errors = list(initial_errors or [])
    for record in inputs:
        observed = stamp(record.get('observed_at'))
        if observed and observed > now:
            errors.append({'input':record['path'],'code':'input_observed_after_audit_clock'})
    chains = documents.get('chains.json', {})
    if not isinstance(chains, dict):
        raise ValueError('invalid_chain_configuration')
    directory = directory_rows(documents.get('national-directory.json'), errors)
    index_inputs = {x['path']: x for x in inputs}
    published, aliases, sources, invalid = {}, {}, {}, set()
    discovered = set(chains)
    for key in directory:
        try:
            discovered.add(split_key(key)[0])
        except ValueError:
            pass
    for source in sorted(discovered):
        path = source.replace(':','-')+'/index.json'
        doc = documents.get(path)
        state = index_inputs.get(path, {}).get('status', 'missing')
        entries = doc.get('stores') if isinstance(doc,dict) else None
        if not isinstance(entries,dict):
            sources[source] = {'configured': source in chains, 'index_status': 'invalid' if doc is not None else state,
                               'published_entries': 0, 'records_claimed': 0}
            errors.append({'input': path, 'code': 'missing_or_invalid_index'})
            continue
        sources[source] = {'configured': source in chains, 'index_status': 'available',
                           'published_entries': len(entries), 'records_claimed': 0}
        if not entries:
            errors.append({'input':path,'code':'empty_index'})
        for key, entry in entries.items():
            problems = []
            if not isinstance(entry,dict):
                entry = {}
                problems.append('malformed_manifest_row')
            try:
                if split_key(key)[0] != source:
                    problems.append('source_key_mismatch')
            except ValueError:
                problems.append('invalid_store_key')
            if key in published:
                problems.append('duplicate_published_key')
            if type(entry.get('count')) is not int or entry.get('count',0)<=0:
                problems.append('invalid_record_count')
            else:
                sources[source]['records_claimed'] += entry['count']
            import re
            if not isinstance(entry.get('sha256'),str) or not re.fullmatch('[0-9a-f]{64}',entry['sha256']):
                problems.append('invalid_digest')
            if not isinstance(entry.get('file'),str) or not entry['file']:
                problems.append('missing_source_filename')
            published[key] = entry
            if problems:
                invalid.add(key)
                errors.extend({'input': key,'code':p} for p in problems)
        claims = doc.get('aliases', {})
        if isinstance(claims,dict):
            for alias, claim in claims.items():
                # A manifest may only claim its own namespace. Otherwise a second
                # retailer can inject or replace another source's verified alias.
                if not alias.startswith(source+'|'):
                    errors.append({'input': path, 'code': 'foreign_alias_claim'})
                else:
                    aliases[alias] = claim
        else:
            errors.append({'input':path,'code':'malformed_aliases'})
    official, official_status = {}, {}
    inventories = documents.get('official-stores.json', {})
    if not isinstance(inventories,dict):
        inventories = {}
        errors.append({'input':'official-stores.json','code':'invalid_official_inventory'})
    for source, doc in inventories.items():
        if not isinstance(doc,dict) or not isinstance(doc.get('stores',[]),list):
            errors.append({'input':source,'code':'invalid_official_inventory'})
            continue
        official_status[source] = {'status':doc.get('status'), 'error':doc.get('error'),
                                   'entries':len(doc.get('stores',[])), 'source_sha256':doc.get('source_sha256'),
                                   **{k:doc.get(k) for k in ('observed_at','source_timestamp','file','gln','stage','requests','http_status')}}
        if doc.get('status')!='available':
            continue
        for row in doc.get('stores',[]):
            if not isinstance(row,dict):
                errors.append({'input':source,'code':'invalid_official_store'})
                continue
            try:
                sub, num = str(row.get('sub_chain_id') or ''), str(row.get('store_id') or '')
                if not sub.isascii() or not sub.isdigit() or not num.isascii() or not num.isdigit():
                    raise ValueError('invalid_official_key')
                key = f'{source}|{int(sub)}|{int(num)}'
                item = dict(row, gln=doc.get('gln'))
                if key in official:
                    item['duplicate'] = True
                official[key] = item
            except (TypeError,ValueError):
                errors.append({'input':source,'code':'invalid_official_store_key'})
    registry, collisions, alias_results, duplicate_candidates = reconcile(published, directory, official, aliases)
    rows = {}
    if observations is not None and (not isinstance(observations,dict) or observations.get('schema_version')!=VERSION or not isinstance(observations.get('events'),list)):
        raise ValueError('invalid_observations_document')
    events = (observations or {}).get('events', [])
    for event in events:
        if not isinstance(event,dict):
            raise ValueError('invalid_observation_event')
        if event.get('store_key') not in published:
            errors.append({'input':str(event.get('store_key')), 'code':'unknown_observation_store'})
    for key, entry in sorted(published.items()):
        identity = registry[key]
        f = freshness(entry.get('stamp'), now, fresh_hours, stale_hours, legacy=True)
        obs = observation_state(key, entry, events, now)
        verification_row = (verification or {}).get(key,{})
        rows[key] = dict(f, **obs, availability='invalid' if key in invalid else verification_row.get('availability','indexed_unverified'),
                        provenance=entry.get('source') if entry.get('source') in ('retailer','archive','over','priceil') else 'unknown',
                        observed_at=iso(now), canonical_id=identity['canonical_id'], identity_status=identity['identity_status'],
                        manifest_checked_at=entry.get('checkedAt') if isinstance(entry.get('checkedAt'),str) else None, records_claimed=entry.get('count') if type(entry.get('count')) is int else None,
                        sha256=entry.get('sha256') if isinstance(entry.get('sha256'),str) else None, verification_error=verification_row.get('error'))
    def counts(field):
        return dict(sorted(Counter('unknown' if row[field] is None else str(row[field]).lower() for row in rows.values()).items()))
    exact = sorted(set(directory) & set(published))
    alias_candidates = sorted(k for k,v in alias_results.items() if k in directory and k not in published and v['status']=='unverified')
    verified_aliases = sorted(k for k,v in alias_results.items() if k in directory and k not in published and v['status']=='verified')
    directory_missing = sorted(set(directory)-set(published))
    roster_rows = []
    for row in (roster or {}).get('retailers',[]):
        candidates = row.get('source_candidates',[])
        roster_rows.append(dict(row, configured_candidates=[s for s in candidates if s in chains],
                               published_candidates=[s for s in candidates if sources.get(s,{}).get('published_entries',0)>0]))
    mapping_candidates = {s for r in roster_rows for s in r['source_candidates']}
    per_source = {}
    for source in sorted(discovered):
        subset = {k:v for k,v in rows.items() if registry[k]['source_id']==source}
        per_source[source] = dict(sources[source], directory_entries=sum(r['source_id']==source and r['in_directory'] for r in registry.values()),
                                  exact_directory_matches=sum(k in subset for k in exact),
                                  freshness=dict(sorted(Counter(v['status'] for v in subset.values()).items())),
                                  provenance=dict(sorted(Counter(v['provenance'] for v in subset.values()).items())),
                                  official_stores=official_status.get(source,{'status':'not_observed','entries':0,'error':None,'source_sha256':None}))
    summary = {'configured_sources': len(chains), 'discovered_sources':len(discovered),
               'published_entries':sum(r['published_entries'] for r in sources.values()),
               'unique_published_keys':len(published), 'records_claimed':sum(r['records_claimed'] for r in sources.values()),
               'directory_entries':len(directory), 'exact_directory_matches':len(exact),
               'directory_alias_candidates':len(alias_candidates), 'directory_verified_aliases':len(verified_aliases), 'directory_covered_with_verified_aliases':len(exact)+len(verified_aliases), 'directory_without_exact_price':len(directory_missing),
               'published_without_directory':len(set(published)-set(directory)),
               'official_store_keys':len(official), 'identity_collisions':len(collisions),
               'physical_store_denominator':None, 'official_retailer_denominator':len(roster_rows) if roster_rows else None}
    coverage = {'schema_version':VERSION, 'generated_at':iso(now), 'summary':summary,
                'denominator_policy': {'configured_sources':'keys of pinned chains.json',
                    'published_entries':'sum of all manifest stores entries, including malformed rows',
                    'directory_entries':'unique raw keys of pinned national-directory.json; no physical-store claim',
                    'official_retailers':'numbered legal entities in pinned government roster; candidate mappings are not verified entity matches',
                    'physical_stores':'unknown: closure, online-only and duplicate-location status not independently complete'},
                'sources':per_source, 'directory_without_exact_price':directory_missing,
                'published_without_directory':sorted(set(published)-set(directory)),
                'directory_alias_candidates':alias_candidates, 'directory_verified_aliases':verified_aliases,
                'directory_without_exact_or_verified_alias':sorted(set(directory)-set(published)-set(verified_aliases)),
                'metadata_missing_counts':dict(sorted(Counter(field for row in registry.values() for field in row['missing_metadata']).items())),
                'classification_hint_counts':dict(sorted(Counter(hint for row in registry.values() for hint in row['classification_hints']).items())),
                'official_without_exact_price':sorted(set(official)-set(published)),
                'published_without_official_match':sorted(set(published)-set(official)),
                'official_roster':dict(roster or {}, retailers=roster_rows),
                'sources_without_roster_candidate':sorted(set(chains)-mapping_candidates),
                'inputs':inputs}
    source_events = (observations or {}).get('source_events', [])
    current_source_events = {}
    for event in source_events:
        when = stamp(event.get('observed_at'))
        if when is None or when > now or event.get('source_id') not in discovered:
            errors.append({'input':str(event.get('source_id')), 'code':'invalid_source_observation'})
            continue
        event_key = (event['source_id'],event.get('provider'),event.get('stage'))
        previous = current_source_events.get(event_key)
        if previous is None or when > stamp(previous['observed_at']):
            current_source_events[event_key] = event
    source_degraded = any(e.get('outcome') in ('partial','failure','unsupported') for e in current_source_events.values())
    unhealthy = bool(errors or collisions or source_degraded or any(row['status']!='fresh' or row['availability']!='verified'
                     or row['identity_status']!='resolved' or row['retained'] is None for row in rows.values()))
    health = {'schema_version':VERSION, 'generated_at':iso(now), 'status':'failed' if not rows else 'degraded' if unhealthy else 'healthy',
              'thresholds':{'fresh_hours':fresh_hours,'stale_hours':stale_hours,'future_tolerance_minutes':15},
              'summary':{'availability':counts('availability'), 'freshness':counts('status'), 'provenance':counts('provenance'),
                         'retained':counts('retained'), 'identity':counts('identity_status')}, 'stores':rows}
    identities = {'schema_version':VERSION,'generated_at':iso(now), 'stores':registry,
                  'collisions':collisions,'aliases':alias_results,'duplicate_address_candidates':duplicate_candidates}
    report = {'schema_version':VERSION,'generated_at':iso(now),'status':health['status'],'summary':summary,
              'errors':errors,'inputs':inputs,'observations_supplied':observations is not None,
              'source_observations':(observations or {}).get('source_events',[]),
              'verification':{'shards_checked':len(verification or {}),
                              'compressed_bytes_read':sum(v['bytes'] for v in (verification or {}).values()),
                              'records_verified':sum(v['records'] or 0 for v in (verification or {}).values()), 'results':verification or {}},
              'limitations':['No inference of historical successful fetches from manifest checkedAt or snapshot time.',
                             'Only unique official store-number/GLN/name/address alias matches are resolved; remaining claims require review.',
                             'Store type/closure are unknown until documented retailer semantics and evidence are supplied.',
                             'Snapshots across separate URLs are not an atomic national release.']}
    return {'health.json':health,'coverage.json':coverage,'identity-registry.json':identities,'run-report.json':report}


def write_reports(destination, reports, max_bytes=10_000_000):
    payload = {name:encoded(value) for name,value in reports.items()}
    current = sum(p.stat().st_size for p in destination.rglob('*') if p.is_file()) if destination.exists() else 0
    peak = current
    for name,raw in payload.items():
        peak = max(peak,current+len(raw))  # include temporary atomic-write file
        old = (destination/name).stat().st_size if (destination/name).is_file() else 0
        current += len(raw)-old
    if max(peak,current) > max_bytes:
        raise ValueError('output_set_exceeds_10MB')
    destination.mkdir(parents=True,exist_ok=True)
    for name,raw in payload.items():
        temporary = destination/(name+'.tmp')
        temporary.write_bytes(raw)
        temporary.replace(destination/name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--as-of',help='RFC3339 timestamp; pin it for deterministic replay')
    parser.add_argument('--fresh-hours',type=float,default=24)
    parser.add_argument('--stale-hours',type=float,default=48)
    parser.add_argument('--observations',type=Path)
    parser.add_argument('--roster',type=Path,default=HERE/'audit_data/official-roster.v1.json')
    parser.add_argument('--verification-report',type=Path,help='Replay saved verification results bound to identical index hashes')
    parser.add_argument('--reuse-verified',type=Path,help='Prior report folder; only verified identical manifest entries are reusable')
    parser.add_argument('--reuse-snapshot',type=Path,help='Exact snapshot audited by --reuse-verified')
    parser.add_argument('--verify-shards',choices=['none','local','remote'],default='none')
    args = parser.parse_args()
    started = time.monotonic()
    now = stamp(args.as_of) if args.as_of else datetime.now(timezone.utc)
    if now is None:
        parser.error('--as-of requires a timezone-aware timestamp')
    documents,inputs,errors = load_inputs(args.snapshot)
    verification = {}
    verification_mode = args.verify_shards
    if args.verification_report:
        if args.verify_shards!='none' or args.reuse_verified or args.reuse_snapshot:
            parser.error('verification replay cannot also fetch or reuse shards')
        raw = args.verification_report.read_bytes()
        prior = strict_json(raw)
        current_hashes = {x['path']:x.get('sha256') for x in inputs if x['path'].endswith('/index.json')}
        prior_hashes = {x['path']:x.get('sha256') for x in prior['inputs'] if x['path'].endswith('/index.json')}
        if current_hashes != prior_hashes or prior.get('schema_version')!=VERSION:
            raise ValueError('verification_report_index_mismatch')
        verification = prior['verification']['results']
        verification_mode = 'replay'
        inputs.append({'path':'verification-proof.json','status':'available','url':'local:verification-proof',
                       'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)})
    reused_health, reused_entries = {}, {}
    if args.reuse_verified or args.reuse_snapshot:
        if not (args.reuse_verified and args.reuse_snapshot) or args.verify_shards == 'none':
            parser.error('reuse requires both prior reports and snapshot plus shard verification')
        prior_docs, prior_inputs, prior_errors = load_inputs(args.reuse_snapshot)
        if prior_errors:
            raise ValueError('invalid_reuse_snapshot')
        prior_health_raw = (args.reuse_verified/'health.json').read_bytes()
        prior_run_raw = (args.reuse_verified/'run-report.json').read_bytes()
        prior_run = strict_json(prior_run_raw)
        if [i for i in prior_run['inputs'] if i.get('path') in {r['path'] for r in prior_inputs}] != prior_inputs:
            raise ValueError('reuse_report_snapshot_mismatch')
        reused_health = strict_json(prior_health_raw)['stores']
        for path,doc in prior_docs.items():
            if path.endswith('/index.json') and isinstance(doc,dict) and isinstance(doc.get('stores'),dict):
                reused_entries.update(doc['stores'])
        for name,raw in [('prior-health.json',prior_health_raw),('prior-run-report.json',prior_run_raw)]:
            inputs.append({'path':name,'status':'available','url':'local:reuse-proof',
                           'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)})
    if args.verify_shards!='none':
        jobs = [(key,row) for path,doc in documents.items() if path.endswith('/index.json') and isinstance(doc,dict) and isinstance(doc.get('stores'),dict)
                for key,row in doc['stores'].items() if isinstance(row,dict)]
        def verify(job):
            key,row = job
            previous = reused_health.get(key,{})
            if (previous.get('availability') == 'verified' and previous.get('sha256') == row.get('sha256')
                    and reused_entries.get(key) == row):
                return key, {'availability':'verified','bytes':0,'records':previous['records_claimed'],
                             'error':None,'method':'reused_verified_digest'}
            return key,verify_shard(args.snapshot,key,row,args.verify_shards=='remote')
        with ThreadPoolExecutor(4) as pool:
            for i,(key,result) in enumerate(pool.map(verify,jobs),1):
                verification[key] = result
                if i%100==0:
                    print(f'checked {i}/{len(jobs)} shards',flush=True)
    observations = strict_json(args.observations.read_bytes()) if args.observations else None
    roster_raw = args.roster.read_bytes()
    roster = strict_json(roster_raw)
    inputs.append({'path':'official-roster.v1.json','status':'available','url':roster.get('source_url','local:roster'),
                   'sha256':hashlib.sha256(roster_raw).hexdigest(),'bytes':len(roster_raw)})
    if args.observations:
        # Optional observations require the audit-only schema validator.
        from jsonschema import Draft202012Validator, FormatChecker
        schema = strict_json((HERE/'schemas/v1/observations.schema.json').read_bytes())
        Draft202012Validator(schema,format_checker=FormatChecker()).validate(observations)
        raw = args.observations.read_bytes()
        inputs.append({'path':'observations.json','status':'available','url':'local:collector-observations',
                       'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)})
    reports = audit(documents,inputs,now,fresh_hours=args.fresh_hours,stale_hours=args.stale_hours,
                    observations=observations,roster=roster,verification=verification,initial_errors=errors)
    reports['run-report.json']['measurement'] = {'elapsed_seconds':round(time.monotonic()-started,3),
                                               'verification_mode':verification_mode,
                                               **({'verification_elapsed_seconds':prior.get('measurement',{}).get('verification_elapsed_seconds',prior.get('measurement',{}).get('elapsed_seconds'))} if args.verification_report else {}),
                                               'reused_verified_shards':sum(v.get('method')=='reused_verified_digest' for v in verification.values())}
    write_reports(args.output,reports)
    print(json.dumps(reports['run-report.json'],ensure_ascii=False)[:2500])
    return 2 if reports['health.json']['status']=='failed' else 0

if __name__=='__main__':
    raise SystemExit(main())
