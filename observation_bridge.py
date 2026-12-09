"""Join collector observations to the exact verified release selected for publication."""
import re
from zoneinfo import ZoneInfo

from audit import VERSION, iso, stamp

ISRAEL = ZoneInfo('Asia/Jerusalem')
PROVIDERS = {'retailer', 'archive', 'over', 'priceil'}


def digest(value):
    return isinstance(value, str) and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def success_for(row, key, entry, now):
    stages = row.get('stages', {})
    identity = stages.get('identity', {})
    fetched, completed = stamp(row.get('fetchedAt')), stamp(row.get('completedAt'))
    raw = row.get('rawSha256')
    return (row.get('decision') == 'accepted' and row.get('source') == entry.get('source')
            and row.get('file') == entry.get('file') and identity.get('key') == key
            and identity.get('rows') == entry.get('count')
            and row.get('xmlIdentity', {}).get('chainId') == entry.get('gln')
            and digest(raw) and raw == entry.get('rawSha256')
            and row.get('publishedSha256') == entry.get('sha256')
            and all(stages.get(k, {}).get('status') == 'ok'
                    for k in ('download', 'decompression', 'parsing', 'identity'))
            and fetched is not None and completed is not None and fetched <= completed <= now)


def event(key, entry, run_id, now, *, fetched=None, retained=None):
    return dict(store_key=key, gln=entry['gln'], provider=entry['source'], run_id=run_id,
                source_timestamp=iso(stamp(entry.get('stamp'), legacy=True)),
                observed_at=now.isoformat(), fetched_at=fetched, sha256=entry['sha256'],
                retained=retained, outcome='success' if fetched else 'unchanged',
                stage='publication', download_ok=bool(fetched), parse_ok=bool(fetched),
                identity_ok=bool(fetched), error_code=None)


def bridge(manifests, previous, observations, historical, verified, run_id, now):
    """Require a final, physically verified shard for every attributed store event."""
    branches = {key: entry for doc in manifests.values() for key, entry in doc['stores'].items()}
    accepted = {}
    for chain, rows in observations.items():
        for row in rows:
            key = row.get('stages', {}).get('identity', {}).get('key')
            if (row.get('chain') == chain and key in branches and key.startswith(chain+'|')
                    and success_for(row, key, branches[key], now)):
                if key not in accepted or stamp(accepted[key]['completedAt']) < stamp(row['completedAt']):
                    accepted[key] = row

    prior_successes = {}
    for row in historical:
        entry = branches.get(row.get('store_key'), {})
        fetched, observed = stamp(row.get('fetched_at')), stamp(row.get('observed_at'))
        if (row.get('outcome') == 'success' and row.get('gln') == entry.get('gln')
                and row.get('provider') in PROVIDERS and fetched and observed
                and fetched <= observed <= now and digest(row.get('sha256'))
                and all(row.get(k) is True for k in ('download_ok', 'identity_ok', 'parse_ok'))):
            prior_successes.setdefault(row['store_key'], []).append(row)

    events = []
    for key, entry in sorted(branches.items()):
        if verified.get(key, {}).get('availability') != 'verified':
            continue
        prior = prior_successes.get(key, [])
        # Preserve a direct observation from a prior local date as well. A
        # second successful run today must not evict yesterday's only proof.
        direct = [row for row in prior if row['provider'] == 'retailer']
        today = now.astimezone(ISRAEL).date()
        prior_day = [row for row in direct if stamp(row['fetched_at']).astimezone(ISRAEL).date() < today]
        for lane in (prior, direct, prior_day, [row for row in prior if row['sha256'] == entry['sha256']]):
            if lane:
                latest = max(lane, key=lambda row: stamp(row['fetched_at']))
                if latest not in events[-4:]:
                    events.append(latest)
        if entry.get('source') not in PROVIDERS or not re.fullmatch(r'[0-9]{13}', str(entry.get('gln'))):
            continue
        if key in accepted:
            row = accepted[key]
            events.append(event(key, entry, run_id, stamp(row['completedAt']),
                                fetched=row['fetchedAt'], retained=False))
        elif all(previous.get(key, {}).get(field) == entry.get(field)
                 for field in ('sha256', 'gln', 'file', 'stamp')):
            events.append(event(key, entry, run_id, now, retained=True))
    return {'schema_version': VERSION, 'events': events}
