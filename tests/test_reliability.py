import gzip
from datetime import datetime, timezone
import json
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock
from zipfile import BadZipFile

import pytest

import refresh
import reliability as rel
from collector_http import Budget, Response, SourceError
from incremental.engine import Engine
from object_storage.__main__ import repository
from object_storage.backends import Conflict
from test_collectors import Reply, client, name, payload
from test_incremental import item, source, xml
from run_slots import resolve

CHAIN = 'kt:kt'
GLN = '5144744100002'


def read(path):
    return json.loads(path.read_bytes())


class Pages:
    def __init__(self, files=None):
        self.files = files or {}
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(url)
        body = self.files.get(url)
        return Response(url, 200 if body is not None else 404, {}, body or b'')


def collector(monkeypatch, sources, calls):
    def discover(chain, transport, day):
        calls.append(chain)
        rows = sources[chain]
        if isinstance(rows, Exception):
            raise rows
        return iter((filename, 'https://feed.example/'+filename) for filename in rows), None

    def safe_client(hosts, budget):
        def get(url):
            file = url.rsplit('/', 1)[-1]
            if '/versions/' in url:
                raise BadZipFile('corrupt upstream archive')
            return Response(url, 200, {}, bodies[file])
        bodies = {k: v for rows in sources.values() if isinstance(rows, dict) for k, v in rows.items()}
        return Mock(get=get)
    monkeypatch.setattr(refresh, 'discover', discover)
    monkeypatch.setattr(refresh, 'SafeClient', safe_client)


def legacy(*, gln=GLN, chain=CHAIN, store=1, provenance='retailer'):
    day = (refresh.TODAY-timedelta(days=1)).strftime('%Y%m%d')
    filename = name(gln,store).replace(refresh.TODAY.strftime('%Y%m%d'), day)
    key, blob, entry = refresh.branch_file(chain, filename, gzip.compress(payload(gln,store=store)), provenance)
    base = rel.BASE+chain.replace(':','-')+'/'
    return key, {base+'index.json': json.dumps({'stores': {key: entry}, 'aliases': {}}).encode(),
                 base+f'1-{store}.gz': blob}


def as_pages(site):
    return Pages({rel.BASE+p.relative_to(site).as_posix(): p.read_bytes()
                  for p in site.rglob('*') if p.is_file()})


def test_real_collector_observation_to_a_and_atomic_d(tmp_path, monkeypatch):
    key, files = legacy()
    unknown_key, unknown_files = legacy(store=2, provenance='unknown')
    index = rel.BASE+'kt-kt/index.json'
    old_index = json.loads(files[index])
    old_index['stores'].update(json.loads(unknown_files.pop(index))['stores'])
    files.update(unknown_files)
    files[index] = json.dumps(old_index).encode()

    # A real B download and two legacy entries exercise independent A states.
    sources = {CHAIN: {name(store=3): gzip.compress(payload(store=3), mtime=42)}}
    calls = []
    collector(monkeypatch, sources, calls)
    site = tmp_path/'candidate-1'
    result = rel.build(site, 'first', pages=Pages(files), chains={CHAIN: refresh.CHAINS[CHAIN]},
                       direct_only=True, slot='2026120705:37')
    report = read(site/'observations.json')
    rel.validate('observations', report)
    health = read(site/'health.json')
    rel.validate('health', health)
    entries = read(site/'kt-kt/index.json')['stores']
    fresh_key = CHAIN+'|1|3'
    event = next(e for e in report['events'] if e['store_key']==fresh_key)
    assert event['gln'] == GLN and event['sha256'] == rel.checksum((site/'kt-kt/1-3.gz').read_bytes())
    assert event['sha256'] == entries[fresh_key]['sha256'] != entries[fresh_key]['rawSha256']
    assert entries[fresh_key]['rawSha256'] == rel.checksum(sources[CHAIN][name(store=3)])
    assert event['fetched_at'] and health['stores'][fresh_key]['last_direct_success_at']
    assert health['stores'][key]['retained'] is True
    assert health['stores'][key]['fetched_at'] is None
    assert health['stores'][unknown_key]['provenance'] == 'unknown'
    assert health['stores'][unknown_key]['retained'] is None
    assert not health['stores'][unknown_key]['last_any_success_at']
    assert result['status'] == 'degraded' and len(calls) == 1 and result['cache_misses'] == 2

    config = tmp_path/'local.json'
    rel.write(config, {'runtime_dir': str(tmp_path/'store'), 'namespace': 'test-reliability'})
    history = tmp_path/'history.sqlite'
    with Engine(history) as engine:
        engine.ingest(source('PriceFull', 4), xml('PriceFull', item()))
        engine.ingest(source('Price', 8), xml('Price', item('9', hour=7)))
    first = rel.store_shadow(site, config, apply=True, history_db=history)
    assert first['changed'] and first['uploaded_objects'] > 0
    again = rel.store_shadow(site, config, apply=True, history_db=history)
    with pytest.raises(Conflict):
        rel.store_shadow(site, config, apply=True)
    assert again['changed'] is False and again['uploaded_objects'] == 0

    # An exact replay with the same Actions run id stops before any collector.
    served = as_pages(site)
    assert rel.build(tmp_path/'duplicate', 'first', pages=served)['status'] == 'duplicate'
    assert rel.build(tmp_path/'same-slot', 'late-schedule', pages=served, slot='2026120705:37',
                     chains={CHAIN: refresh.CHAINS[CHAIN]})['status'] == 'duplicate'
    assert len(calls) == 1
    served = as_pages(site)
    previous_fetch = health['stores'][fresh_key]['fetched_at']
    sources[CHAIN] = SourceError('server_error', 'fixture retailer outage')
    second = tmp_path/'candidate-2'
    result2 = rel.build(second, 'second', pages=served, cache=site, direct_only=True, wait=lambda _: None,
                        chains={CHAIN: refresh.CHAINS[CHAIN]})
    assert result2['cache_hits'] == 3 and result2['cache_misses'] == 0
    assert len(result2['collectors'][CHAIN]['attempts']) == 2
    second_health = read(second/'health.json')['stores'][fresh_key]
    assert second_health['retained'] is True and second_health['fetched_at'] == previous_fetch
    assert (second/'kt-kt/1-3.gz').read_bytes() == (site/'kt-kt/1-3.gz').read_bytes()
    release2 = rel.store_shadow(second, config, apply=True, history_db=history)
    repo = repository(config, allow_s3=False)
    active = repo.open_release()
    assert active.id == release2['release']
    assert repo.read_entry(active, 'manifests/health.json') == (second/'health.json').read_bytes()
    assert repo.read_entry(active, 'serving/kt-kt/1-3.gz') == (site/'kt-kt/1-3.gz').read_bytes()
    partition = json.loads(repo.read_entry(active, 'history/manifest.json'))['partitions'][0]
    history_row = json.loads(gzip.decompress(repo.read_entry(active, 'history/'+partition['path'])))
    assert history_row['after']['price_cents'] == 900
    with pytest.raises(Conflict):
        repo.publish({'serving/never': b'no'}, apply=True, expected_current='')
    assert repo.rollback(active.id)['current'] == first['release']
    assert repo.read_entry(repo.open_release(), 'manifests/health.json') == (site/'health.json').read_bytes()


def test_corrupt_candidate_and_archive_keep_previous_and_retry_only_affected(tmp_path, monkeypatch):
    other = 'netivhesed:netivhesed'
    gln = refresh.CHAINS[other]['expected_gln']
    key, files = legacy()
    other_key, more = legacy(chain=other, gln=gln)
    files.update(more)
    sources = {CHAIN: SourceError('transport', 'fixture'), other: {name(gln): payload(gln)}}
    calls = []
    collector(monkeypatch, sources, calls)

    def corrupt(chain, direct_only, *, root, **kwargs):
        refresh.run(chain, direct_only, root=root, **kwargs)
        if chain == other:
            blob = root/'netivhesed-netivhesed'/'1-1.gz'
            if blob.stat().st_nlink == 1:
                blob.write_bytes(b'bad gzip')

    site = tmp_path/'site'
    result = rel.build(site, 'run', pages=Pages(files), chains={c: refresh.CHAINS[c] for c in sources},
                       collector=corrupt, wait=lambda _: None)
    assert calls.count(CHAIN) == 2 and calls.count(other) == 1
    assert 'BadZipFile' in result['collectors'][CHAIN]['attempts'][0]['errors']
    assert 'candidate_rejected' in result['collectors'][other]['attempts'][0]['errors']
    assert read(site/'health.json')['stores'][other_key]['retained'] is True
    assert read(site/'health.json')['stores'][key]['retained'] is True


def test_publication_refuses_offline_or_inconsistent_baseline(tmp_path, monkeypatch):
    _, files = legacy()
    files[rel.BASE+'kt-kt/1-1.gz'] = b'corrupt'
    calls = []
    collector(monkeypatch, {CHAIN: {}}, calls)
    site = tmp_path/'aborted'
    with pytest.raises(ValueError, match='published_shard_digest_mismatch'):
        rel.build(site, 'first', pages=Pages(files), chains={CHAIN: refresh.CHAINS[CHAIN]})
    assert not site.exists() and not calls


def test_join_rejects_forged_metadata_and_unknown_fetch_time():
    key, blob, entry = refresh.branch_file(CHAIN, name(), payload(), 'retailer')
    now = rel.now()
    from observation_bridge import bridge
    event = {
        'chain': CHAIN, 'source': 'retailer', 'rawSha256': entry['rawSha256'],
        'publishedSha256': entry['sha256'], 'fetchedAt': now.isoformat(),
        'file': entry['file'], 'decision': 'accepted', 'xmlIdentity': {'chainId': GLN},
        'completedAt': now.isoformat(),
        'stages': {k: {'status': 'ok'} for k in ('download','decompression','parsing','identity')}
    }
    event['stages']['identity'].update(key=key, rows=entry['count'])
    def convert(row, availability='verified'):
        return bridge({CHAIN:{'stores':{key: entry}}}, {}, {CHAIN:[row]}, [],
                      {key:{'availability':availability}}, 'test', now)['events']
    assert convert(event)[0]['sha256'] == rel.checksum(blob)
    for changes in ({'fetchedAt': None}, {'rawSha256': '0'*64}, {'publishedSha256': '0'*64},
                    {'xmlIdentity': {'chainId': '7290055700007'}}, {'file': 'wrong'}):
        assert not convert({**event, **changes})
    assert not convert(event, 'invalid')


def test_shared_budget_and_rate_limit_span_clients():
    parent = Budget(requests=8, per_domain=8, interval=0)
    def request(i):
        try:
            Budget(parent=parent, interval=0).reserve(f'tenant{i}.publishedprices.co.il')
            return True
        except SourceError:
            return False
    with ThreadPoolExecutor(max_workers=12) as pool:
        assert sum(pool.map(request, range(50))) == 8
    assert parent.requests == {'publishedprices.co.il': 8}

    parent = Budget(interval=0)
    first = client([Reply(429)], Budget(parent=parent, interval=0))
    second = client([], Budget(parent=parent, interval=0))
    with pytest.raises(SourceError, match='rate_limited'):
        first.get('https://feed.example/a')
    with pytest.raises(SourceError, match='circuit_open'):
        second.get('https://feed.example/b')
    second.opener.open.assert_not_called()


def test_transient_breaker_is_shared_before_another_source():
    parent = Budget(interval=0, circuit_failures=2)
    for _ in range(2):
        transport = client([Reply(503)], Budget(parent=parent, interval=0))
        with pytest.raises(SourceError, match='server_error'):
            transport.get('https://feed.example/a')
    with pytest.raises(SourceError, match='circuit_open'):
        Budget(parent=parent, interval=0).reserve('feed.example')


def test_slot_is_deduplicated_across_native_and_watchdog_runs_in_israel():
    winter = datetime(2026, 12, 7, 8, tzinfo=timezone.utc)
    summer = datetime(2026, 6, 7, 7, tzinfo=timezone.utc)
    known = {'05:37', '09:46'}
    assert resolve('09:46', None, known, winter) == resolve(None, '2026120709:46', known, winter)
    assert resolve('09:46', None, known, summer) == '2026060709:46'
    with pytest.raises(ValueError):
        resolve(None, '2026120809:46', known, winter)


def test_expired_request_budget_admits_no_network_attempt():
    budget = Budget(interval=0, deadline=0)
    transport = client([], budget)
    with pytest.raises(SourceError, match='deadline'):
        transport.get('https://feed.example/a')
    transport.opener.open.assert_not_called()


def test_bridge_keeps_one_previous_local_day_across_same_day_runs():
    from observation_bridge import bridge, event
    key, _, entry = refresh.branch_file(CHAIN, name(), payload(), 'retailer')
    now = datetime(2026,12,9,10,tzinfo=timezone.utc)
    dates = [now-timedelta(days=2), now-timedelta(days=1), now-timedelta(hours=1)]
    events = [event(key, entry, str(i), at, fetched=at.isoformat(), retained=False) for i,at in enumerate(dates)]
    report = bridge({CHAIN:{'stores':{key:entry}}}, {}, {}, events,
                    {key:{'availability':'verified'}}, 'new', now)
    assert {row['run_id'] for row in report['events']} == {'1','2'}
