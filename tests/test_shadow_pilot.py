"""Local fault injection for the runner. All stores and transports are synthetic."""
from dataclasses import dataclass
from datetime import datetime, timedelta
from unittest.mock import Mock
import gzip
from threading import Barrier, Thread
from types import SimpleNamespace
import subprocess
import sys

import pytest
from israeli_prices import FileType
from audit_collect import encoded
from collector_http import SourceError
from object_storage.__main__ import release_files, repository
from object_storage.budget import BudgetExceeded
from serving.query import Engine, ReleaseReader
from serving.build import build
from serving.sources import Sources
from incremental.engine import Engine as Incremental
from incremental.model import Source
from incremental.history import export_partitions

from shadow_pilot import collector, runner
from shadow_pilot.pipeline import ask, prepare, FOLDER
from test_collectors import Reply
from test_incremental import promotion, ITEM, DAY
from shadow_pilot.plan import BARCODE, CANONICAL, CHAIN, GLN, KEY, REGION, SCOPE, ZONE, Plan, iso

HEAD = 'a'*40


@dataclass
class Clock:
    now: datetime

    def __call__(self):
        return self.now


@pytest.fixture
def rig(tmp_path):
    first = datetime.now(ZONE).date()-timedelta(days=2)
    document = {
        'schema_version': 1, 'timezone': ZONE.key, 'shadow_only': True, 'storage_backend': 'local',
        'slot_times': ['09:15', '19:15'], 'counted_slots': 28, 'slot_grace_minutes': 60,
        'first_date': first.isoformat(), 'last_date': (first+timedelta(days=13)).isoformat(),
        'cohort': [dict(chain=CHAIN, gln=GLN, subchain_id='0', store_id='970',
                        legacy_key=KEY, canonical_id=CANONICAL, region=REGION)],
        'reference_cases': [{'barcode': BARCODE, 'quantity': 2}],
        'baseline_heads': {'mezol-retailer-prices':HEAD, 'mezol-ashkelon-feed':'b'*40, 'MeZol':'c'*40},
        'limits': {'request_count_per_slot':32, 'download_bytes_per_slot':20_000_000, 'min_domain_interval_seconds':1.1},
    }
    path = tmp_path/'plan.json'
    path.write_bytes(encoded(document))
    plan = Plan.read(path)
    return SimpleNamespace(paths=runner.Paths(tmp_path/'runtime'), plan=plan, file=path, doc=document,
                           clock=Clock(plan.slots[0].start+timedelta(minutes=3)))


def item(code=BARCODE, price='10.01', weighted='0'):
    return f'''<Item><ItemCode>{code}</ItemCode><ItemType>1</ItemType><ItemName>Fixture package</ItemName>
      <bIsWeighted>{weighted}</bIsWeighted><Quantity>1</Quantity><UnitQty>unit</UnitQty>
      <ItemPrice>{price}</ItemPrice></Item>'''


def xml(rows, number='970'):
    return f'''<Root><ChainID>{GLN}</ChainID><SubChainID>000</SubChainID>
      <StoreID>{number}</StoreID><Items>{''.join(rows)}</Items></Root>'''.encode()


DIRECTORY = f'''<Root><ChainID>{GLN}</ChainID><ChainName>Good Pharm fixture</ChainName>
<SubChains><SubChain><SubChainID>000</SubChainID><SubChainName>Fixture</SubChainName><Stores>
<Store><StoreID>970</StoreID><StoreName>Independent fixture branch</StoreName>
<Address>Main Street</Address><City>Sample City</City></Store>
</Stores></SubChain></SubChains></Root>'''.encode()


def name(at, store='970', kind='PriceFull'):
    return f"{kind}{GLN}-000-{store}-{at.astimezone(ZONE):%Y%m%d-%H%M%S}.GZ"


class Adapter:
    def __init__(self, source, raw, budget, *, other=None):
        self.raw = raw
        self.source = source
        self.budget = budget
        self.downloaded = []
        self.other = other

    def ref(self, key):
        return SimpleNamespace(name=key, url='https://goodpharm.binaprojects.com/'+key)

    def iter_files(self, kind, store_id):
        assert kind == FileType.PRICE_FULL and store_id == '970'
        yield self.ref(name(self.source, store='971'))
        yield self.ref(name(self.source))
        if self.other:
            yield self.ref(self.other)

    def latest(self, kind):
        assert kind == FileType.STORES
        return self.ref('Stores-fixture.xml')

    def download(self, ref):
        self.downloaded.append(ref.name)
        # Actual transport is tested separately. Inject metering without waits.
        self.budget.interval = 0
        self.budget.reserve('goodpharm.binaprojects.com')
        content = DIRECTORY if ref.name.startswith('Stores') else self.raw
        self.budget.charge(len(content))
        return content


def fake_collect(monkeypatch, clock, *, prices=('10.01',), payload=None, source=None, calls=None):
    adapters = []
    def fake(_, client):
        when = source or clock()-timedelta(hours=1)
        raw = payload if payload is not None else gzip.compress(xml([item(price=value) for value in prices]))
        adapter = Adapter(when, raw, client.client.budget)
        adapters.append(adapter)
        return adapter
    monkeypatch.setattr(collector, 'get_adapter', fake)

    def fetch(budget, clock):
        if calls is not None:
            calls.append(clock())
        return collector.capture(budget, clock)
    return fetch, adapters


def execute(rig, **kwargs):
    return runner.run_due(rig.paths, rig.plan, HEAD, clock=rig.clock, **kwargs)


def event(rig, **kwargs):
    result = execute(rig, **kwargs)
    assert result['status'] == 'recorded', result
    return result['events'][-1]


def test_due_count_and_read_only_status(rig):
    rig.clock.now = rig.plan.slots[0].start-timedelta(seconds=1)
    assert execute(rig)['status'] == 'no_due'
    summary = runner.summarize(rig.paths, rig.plan, rig.clock)
    assert summary['slots_expected'] == 28 and summary['terminal_slots'] == 0
    assert summary['slots'][0]['status'] == 'future' and not rig.paths.runtime.exists()
    rig.clock.now = rig.plan.slots[0].deadline
    seen = event(rig, fetch=lambda *_: pytest.fail('missed slot sent a request'))
    assert seen['status'] == 'missed'
    assert seen['started_at'] is None and seen['finished_at'] is None
    assert not rig.paths.config.exists()
    assert execute(rig)['status'] == 'no_due'
    assert runner.summarize(rig.paths, rig.plan, rig.clock)['missed_slots'] == 1


def test_live_pipeline_fixture_compares_raw_with_f_and_preserves_rollback(rig, monkeypatch):
    calls = []
    fetch, adapters = fake_collect(monkeypatch, rig.clock, calls=calls)
    first = event(rig, fetch=fetch)
    assert first['status'] == 'observed', first
    assert first['scheduled_at'] != first['started_at'] == first['source']['fetched_at']
    assert first['reference']['source_price_cents'] == 1001
    assert first['reference']['served_total_cents'] == 2002
    assert first['promotion_coverage']['baseline_at'] is None
    assert first['network']['domains']['binaprojects.com']['requests'] == 2
    assert first['resources']['process_peak_rss_bytes'] > 0 and first['timings_ms']['basket'] >= 0
    assert adapters[0].downloaded[0].split('-')[2] == '970'
    assert execute(rig, fetch=fetch)['status'] == 'no_due' and len(calls) == 1
    assert not rig.paths.scratch(rig.plan.slots[0]).exists()

    repo = repository(rig.paths.config, allow_s3=False)
    old_reader = ReleaseReader(repo)
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=3)
    fetch, _ = fake_collect(monkeypatch, rig.clock, prices=('12.34',))
    second = event(rig, fetch=fetch)
    assert second['status'] == 'observed', second
    assert second['storage']['previous_release_id'] == first['release_id']
    assert ask(Engine(old_reader), rig.clock, 1001)['status'] == 'matched'
    assert ask(Engine(ReleaseReader(repo)), rig.clock, 1234)['status'] == 'matched'
    assert repo.rollback(second['release_id'])['current'] == first['release_id']
    assert ask(Engine(ReleaseReader(repo)), rig.clock, 1001)['status'] == 'matched'
    assert runner.summarize(rig.paths, rig.plan, rig.clock)['consecutive_days_both_slots_fresh'] == 1


@pytest.mark.parametrize('code,payload', [
    ('reference_missing', gzip.compress(xml([item(code='7290004131074')]))),
    ('source_xml_identity_mismatch', gzip.compress(xml([item()], number='971'))),
    ('BadGzipFile', b'\x1f\x8bBAD ARCHIVE'),
])
def test_failed_candidate_keeps_verified_old_data(rig, monkeypatch, code, payload):
    start_fetch, _ = fake_collect(monkeypatch, rig.clock)
    old = event(rig, fetch=start_fetch)
    assert old['status'] == 'observed', old
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=1)
    broken, _ = fake_collect(monkeypatch, rig.clock, payload=payload)
    result = event(rig, fetch=broken)
    assert result['status'] == 'retained'
    if code == 'source_xml_identity_mismatch':
        # B independently rejects this file before the reference parser can.
        assert result['failure_code'] in (code, 'ValueError')
    else:
        assert result['failure_code'] == code, result
    assert result['release_id'] == old['release_id']
    assert result['served']['fetched_at'] == old['source']['fetched_at']
    if code == 'reference_missing':
        assert result['reference']['status'] == 'missing'
        assert result['reference']['served_total_cents'] is None


def test_concurrent_slot_reuses_single_claim(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    admitted = Barrier(2, timeout=5)
    release = Barrier(2, timeout=5)
    responses = []
    def slow(budget, clock):
        admitted.wait()
        release.wait()
        return fetch(budget, clock)
    worker = Thread(target=lambda: responses.append(execute(rig, fetch=slow)))
    worker.start()
    admitted.wait()
    assert execute(rig, fetch=lambda *_: pytest.fail('second claimant got work'))['status'] == 'busy'
    release.wait()
    worker.join(timeout=5)
    assert not worker.is_alive() and responses[0]['events'][0]['status'] == 'observed'
    assert execute(rig, fetch=slow)['status'] == 'no_due'


def test_death_before_pointer_write_recovers_abandoned_owner(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    orig = runner.open_repo
    first = event(rig, fetch=fetch)
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=3)
    interrupted = []

    def opener(paths):
        repo = orig(paths)
        write = repo.store.put
        def disappear(key, body, *args, **kwargs):
            if key == repo.state_key and repo._state()[0].owner:
                interrupted.append(True)
                raise SystemExit(99)
            return write(key, body, *args, **kwargs)
        repo.store.put = disappear
        return repo

    with pytest.raises(SystemExit):
        execute(rig, fetch=fetch, opener=opener)
    assert interrupted
    assert runner.read(rig.paths.receipt(rig.plan.slots[1]))['status'] == 'prepared'
    rig.clock.now += timedelta(hours=2)
    recovered = event(rig, fetch=lambda *_: pytest.fail('recovery must not re-collect'))
    assert recovered['status'] == 'interrupted'
    assert recovered['release_id'] == first['release_id']
    assert runner.open_repo(rig.paths).status()['state']['owner'] is None


def test_death_after_pointer_write_reconciles_without_second_publish(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    def opener(paths):
        repo = runner.open_repo(paths)
        publish = repo.publish
        def cut(*args, **kwargs):
            result = publish(*args, **kwargs)
            if kwargs.get('apply'):
                raise SystemExit(99)
            return result
        repo.publish = cut
        return repo

    with pytest.raises(SystemExit):
        execute(rig, fetch=fetch, opener=opener)
    provisional = runner.read(rig.paths.receipt(rig.plan.slots[0]))
    assert provisional['status'] == 'prepared'
    rig.clock.now += timedelta(hours=2)
    recovered = event(rig, fetch=lambda *_: pytest.fail('recovery must not re-collect'))
    assert recovered['status'] == 'observed'
    assert recovered['release_id'] == provisional['candidate_release_id']
    assert recovered['source']['fetched_at'] == provisional['source']['fetched_at']
    assert recovered['finished_at'] is None
    assert recovered['recovered_at'] == iso(rig.clock())


def test_network_429_stop_and_quota_keep_last_release(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    initial = event(rig, fetch=fetch)
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=1)
    def throttled(budget, _):
        budget.reserve('goodpharm.binaprojects.com')
        raise SourceError('rate_limited', 'redacted', 429)
    limited = event(rig, fetch=throttled)
    assert limited['status'] == 'retained' and limited['failure_code'] == 'rate_limited'
    assert limited['network']['requests'] == 1

    rig.clock.now = rig.plan.slots[2].start+timedelta(minutes=1)
    repo = runner.open_repo(rig.paths)
    path = repo.store.budget.stop_file
    path.touch()
    stopped = event(rig, fetch=lambda *_: pytest.fail('STOP admitted network'))
    assert stopped['failure_code'] == 'Disabled'
    path.unlink()
    assert repo.open_release().id == initial['release_id']

    rig.clock.now = rig.plan.slots[3].start+timedelta(minutes=1)
    def opener(paths):
        repo = runner.open_repo(paths)
        def reject(_):
            raise BudgetExceeded('fixture storage quota')
        repo.store.budget.check_storage = reject
        return repo
    denied = event(rig, fetch=fetch, opener=opener)
    assert denied['status'] == 'retained' and denied['failure_code'] == 'BudgetExceeded'
    assert repo.open_release().id == initial['release_id']


def test_stale_and_backsliding_data_cannot_replace_previous(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    initial = event(rig, fetch=fetch)
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=1)
    older, _ = fake_collect(monkeypatch, rig.clock, source=rig.plan.slots[0].start-timedelta(hours=4))
    second = event(rig, fetch=older)
    assert second['failure_code'] == 'source_regression_or_equal_time_conflict'
    rig.clock.now = rig.plan.slots[2].start+timedelta(minutes=1)
    stale, _ = fake_collect(monkeypatch, rig.clock, source=rig.clock()-timedelta(hours=49))
    third = event(rig, fetch=stale)
    assert third['source']['freshness'] == 'stale'
    assert third['release_id'] == initial['release_id']
    assert third['served']['mode'] == 'retained' and third['served']['freshness'] == 'aging'


def test_c_read_only_snapshot_and_history_match_same_b_price(rig, monkeypatch, tmp_path):
    timestamp = rig.clock()-timedelta(hours=1)
    fetch, _ = fake_collect(monkeypatch, rig.clock, source=timestamp)
    inc = tmp_path/'incremental'
    folder = inc/FOLDER
    folder.mkdir(parents=True)
    history = tmp_path/'history'
    with Incremental(':memory:') as engine:
        source_file = name(timestamp)
        batch = Source(CHAIN, GLN, 'retailer', source_file, iso(rig.clock()))
        old_time = timestamp-timedelta(minutes=30)
        engine.ingest(Source(CHAIN, GLN, 'retailer', name(old_time), iso(rig.clock())), xml([item(price='9.01')]))
        engine.ingest(batch, xml([item()]))
        promo = promotion(club='123', start=1, end=22).replace(ITEM, BARCODE)
        promo = promo.replace(DAY, timestamp.astimezone(ZONE).date().isoformat())
        promo_xml = (f'<Root><ChainID>{GLN}</ChainID><SubChainID>000</SubChainID><StoreID>970</StoreID>'
                     f'<Promotions>{promo}</Promotions></Root>').encode()
        engine.ingest(Source(CHAIN, GLN, 'retailer', name(timestamp, kind='PromoFull'), iso(rig.clock())), promo_xml)
        prices = list(engine.current('price', tuple(SCOPE)))
        promos = list(engine.current('promo', tuple(SCOPE)))
        export_partitions(engine.db, history)
    path = folder/'0-970.json'
    path.write_bytes(encoded({'schema': 1, 'scope': SCOPE, 'price_baseline_at': iso(timestamp),
                              'promotion_baseline_at': iso(timestamp), 'records': prices+promos}))
    result = event(rig, fetch=fetch, incremental=inc, history=history)
    assert result['status'] == 'observed', result
    assert result['promotion_coverage']['kind'] == 'incremental'
    assert result['promotion_coverage']['history_loaded'] is True
    assert result['reference']['served_total_cents'] == 2002
    assert result['reference']['promotions']['offers_with_amount_without_membership'] == 0
    assert result['reference']['promotions']['eligibility'] == ['membership_required']
    assert result['c_inputs']['history_partitions'] == 1


def test_plan_change_cannot_overwrite_receipts(rig):
    rig.clock.now = rig.plan.slots[0].deadline
    event(rig)
    payload = rig.file.read_bytes()
    rig.file.write_bytes(payload+b'\n')
    invalid = Plan.read(rig.file)
    with pytest.raises(collector.Rejected, match='plan_changed'):
        runner.run_due(rig.paths, invalid, HEAD, clock=rig.clock)
    assert runner.read(rig.paths.receipt(rig.plan.slots[0]))['status'] == 'missed'


def test_transport_circuit_has_no_429_retry_and_charges_partial_bytes():
    budget = collector.SlotBudget({'request_count_per_slot': 2, 'download_bytes_per_slot': 9,
                                   'min_domain_interval_seconds': 0}, None)
    transport = collector.PilotClient({'goodpharm.binaprojects.com'}, budget, retries=0, validate_dns=False)
    transport.opener = Mock()
    transport.opener.open.side_effect = [Reply(200, body=b'1234567890')]
    with pytest.raises(SourceError, match='response_too_large'):
        transport.get('https://goodpharm.binaprojects.com/test.gz')
    assert budget.bytes == 9
    assert budget.metrics()['binaprojects.com'] == {'requests': 1, 'bytes': 9}
    with pytest.raises(SourceError, match='byte_budget'):
        transport.get('https://goodpharm.binaprojects.com/other.gz')
    assert transport.opener.open.call_count == 1

    other = collector.SlotBudget({'request_count_per_slot': 2, 'download_bytes_per_slot': 20_000,
                                  'min_domain_interval_seconds': 0}, None)
    transport.budget = other
    transport.opener.reset_mock()
    transport.opener.open.side_effect = [Reply(429)]
    with pytest.raises(SourceError, match='rate_limited'):
        transport.get('https://goodpharm.binaprojects.com/blocked.gz')
    with pytest.raises(SourceError, match='circuit_open'):
        transport.get('https://goodpharm.binaprojects.com/next.gz')
    assert transport.opener.open.call_count == 1


def test_bootstrap_is_read_only_and_occupies_previous_release_slot(rig, monkeypatch, tmp_path):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    budget = collector.SlotBudget(rig.plan.limits, deadline=None)
    captured = fetch(budget, rig.clock)
    directory = rig.paths.runtime/'bootstrap'
    directory.mkdir(parents=True)
    sample = {'run_id': 'fixture-seed', 'timings_ms': {}, 'coverage': {}}
    prepare(directory, captured, rig.clock, sample)
    (directory/'release').rename(directory/'pilot-fixture')
    build(Sources(directory/'audit', pages=directory/'pages'), {'h-live': [KEY]}, directory/'release',
          as_of=iso(rig.clock()))
    original = tmp_path/'original-storage.json'
    original.write_bytes(encoded({'runtime_dir': str(tmp_path/'original'), 'namespace': 'bootstrap'}))
    repo = repository(original, allow_s3=False)
    release = repo.publish(release_files(directory/'release'), apply=True)
    data = {'source_key': KEY, 'identity': {'canonical_id': CANONICAL}, 'barcode': BARCODE,
            'quantity': 2, 'price_cents': 1001, 'line_total_cents': 2002,
            'health': {'source_timestamp': iso(captured['source_at']), 'fetched_at': iso(captured['fetched_at'])},
            'observed_at': iso(rig.clock()), 'filename': captured['entry']['file'],
            'raw_sha256': captured['entry']['rawSha256'], 'shard_sha256': captured['entry']['sha256'],
            'rows': captured['entry']['count'], 'release_id': release['release']}
    (directory/'result.json').write_bytes(encoded(data))
    frozen = {str(p): p.read_bytes() for p in directory.rglob('*') if p.is_file()}
    result = event(rig, fetch=fetch)
    assert result['status'] == 'observed', result
    assert result['storage']['previous_release_id'] == result['bootstrap_release_id'] != release['release']
    assert runner.summarize(rig.paths, rig.plan, rig.clock)['terminal_slots'] == 1
    assert frozen == {str(p): p.read_bytes() for p in directory.rglob('*') if p.is_file()}


def test_source_observed_after_grace_is_not_counted(rig, monkeypatch):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    def late(budget, clock):
        rig.clock.now = rig.plan.slots[0].deadline+timedelta(seconds=1)
        return fetch(budget, clock)
    result = event(rig, fetch=late)
    assert result['failure_code'] == 'observation_outside_slot'
    assert result['release_id'] is None and result['coverage']['fresh_stores'] == 0


def test_late_partial_method_does_not_replay_elapsed_slots(rig, monkeypatch):
    rig.clock.now = rig.plan.slots[3].start+timedelta(minutes=57)
    calls = []
    fetch, _ = fake_collect(monkeypatch, rig.clock, calls=calls)
    result = execute(rig, fetch=fetch)
    assert [x['status'] for x in result['events']] == ['missed', 'missed', 'missed', 'observed']
    assert len(calls) == 1 and result['events'][-1]['delay_seconds'] == 57*60
    assert all(not rig.paths.receipt(slot).exists() for slot in rig.plan.slots[4:])


def test_flock_is_shared_by_separate_processes(rig):
    script = """
import sys
from pathlib import Path
from shadow_pilot.runner import Paths, lease
with lease(Paths(Path(sys.argv[1]))) as held:
    print('ready' if held else 'busy', flush=True)
    sys.stdin.read()
"""
    child = subprocess.Popen([sys.executable, '-c', script, str(rig.paths.runtime)],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert child.stdout.readline().strip() == 'ready'
        result = execute(rig, fetch=lambda *_: pytest.fail('an independent process still holds the lease'))
        assert result['status'] == 'busy'
        assert not rig.paths.receipt(rig.plan.slots[0]).exists()
    finally:
        child.communicate('', timeout=5)
    assert child.returncode == 0


def test_large_product_count_drop_remains_explicit(rig, monkeypatch):
    before, _ = fake_collect(monkeypatch, rig.clock,
                            payload=gzip.compress(xml([item(), item(code='7290004131074')])))
    good = event(rig, fetch=before)
    assert good['status'] == 'observed' and good['coverage']['source_products'] == 2
    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=2)
    after, _ = fake_collect(monkeypatch, rig.clock)
    worse = event(rig, fetch=after)
    assert worse['failure_code'] == 'coverage_drop_over_5_percent'
    assert worse['status'] == 'retained' and worse['release_id'] == good['release_id']
    assert runner.summarize(rig.paths, rig.plan, rig.clock)['coverage_drop_slots'] == 1


def test_proposal_preserves_old_evidence_and_never_schedules(rig, tmp_path):
    from shadow_pilot.restart import propose
    previous = rig.file.read_bytes()
    rig.clock.now = rig.plan.slots[2].deadline
    result = propose(rig.file, rig.paths, rig.plan, HEAD, rig.clock)
    assert result['status']=='proposal' and result['prior_expired_unrecorded']==3
    assert not result['scheduler_activated'] and result['prior_terminal_slots']==0
    assert not rig.paths.runtime.exists() and rig.file.read_bytes()==previous
    assert result['window_request_cap']==896 and result['window_download_byte_cap']==560_000_000
    with pytest.raises(ValueError, match='future'):
        propose(rig.file, rig.paths, rig.plan, HEAD, rig.clock, first_date=rig.plan.slots[0].start.date())
    with pytest.raises(ValueError, match='outside'):
        propose(rig.file, rig.paths, rig.plan, HEAD, rig.clock, destination=tmp_path/'sneaky')


def test_copied_legacy_plan_cannot_bypass_restart_authorization(rig, tmp_path):
    from shadow_pilot.restart import authorize
    clean = tmp_path/'detached'
    clean.mkdir()
    copy = clean/'pilot-plan.json'
    copy.write_bytes(rig.file.read_bytes())
    plan = Plan.read(copy)
    for digest in (None, plan.digest):
        with pytest.raises(ValueError, match='Missing restart binding'):
            authorize(plan, copy, runner.Paths(clean/'runtime'), HEAD, rig.clock, digest, None)
    assert not (clean/'runtime').exists()


def test_prepared_window_requires_approved_hash_code_review_and_untampered_record(rig, tmp_path):
    from shadow_pilot.restart import authorize, propose
    from test_source_gate import review
    previous = tmp_path/'previous'
    previous.mkdir()
    rig.file = rig.file.rename(previous/'pilot-plan.json')
    rig.paths = runner.Paths(previous/'runtime')
    rig.clock.now = rig.plan.slots[2].deadline
    target = tmp_path/'next'
    result = propose(rig.file, rig.paths, rig.plan, HEAD, rig.clock, destination=target)
    candidate = target/'pilot-plan.json'
    plan = Plan.read(candidate)
    assert result['status']=='prepared_inactive' and result['plan_sha256']==plan.digest
    assert len(plan.slots)==28 and plan.slots[0].start > rig.clock()
    paths = runner.Paths(target/'runtime')
    assert not paths.runtime.exists() and not rig.paths.runtime.exists()
    with pytest.raises(FileExistsError):
        propose(rig.file, rig.paths, rig.plan, HEAD, rig.clock, destination=target)
    directory, _ = review(tmp_path, now=rig.clock())
    def check(head=HEAD, token=plan.digest, evidence=directory):
        authorize(plan, candidate, paths, head, rig.clock, token, evidence)
    check()
    for kwargs in ({'token':None},{'head':'c'*40},{'evidence':None}):
        with pytest.raises(ValueError):
            check(**kwargs)
    (target/'prior-status.json').write_bytes(b'{}')
    with pytest.raises(ValueError, match='preserved status'):
        check()


@pytest.mark.parametrize('tamper', ['window', 'quote', 'references', 'future', 'source', 'wrong_release', 'start_after_fetch', 'finish_before_fetch'])
def test_tampered_results_never_count_toward_observations(rig, monkeypatch, tamper):
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    report = event(rig, fetch=fetch)
    slot = rig.plan.slots[0]
    assert runner.summarize(rig.paths,rig.plan,rig.clock)['fresh_reference_slots']==1
    if tamper=='start_after_fetch': report['recorded_at']=iso(rig.clock()+timedelta(minutes=1))
    if tamper=='finish_before_fetch': report['finished_at']=iso(slot.start)
    if tamper=='window': report['source']['fetched_at']=iso(slot.deadline)
    if tamper=='quote': report['reference']['served_total_cents']+=1
    if tamper=='references': report['reference']['barcode']='0'*13
    if tamper=='future': report['finalized_at']=iso(rig.clock()+timedelta(hours=1))
    if tamper=='source': report['source']['provenance']='archive'
    if tamper=='wrong_release': report['release_id']='c'*64
    runner.save(rig.paths.receipt(slot),report)
    with pytest.raises(collector.Rejected):
        runner.summarize(rig.paths,rig.plan,rig.clock)
    with pytest.raises(collector.Rejected):
        execute(rig, fetch=lambda *_: pytest.fail('corrupt earlier receipt admitted collection'))


@pytest.fixture
def private_git(tmp_path):
    from shadow_pilot.cloud import git

    remote = tmp_path/'private-state.git'
    git(tmp_path, 'init', '--bare', '--initial-branch=main', str(remote))

    def clone(name):
        path = tmp_path/name
        git(tmp_path, 'clone', '--depth=1', remote.as_uri(), str(path))
        return path

    def publish_inputs(path):
        git(path, 'add', '.')
        git(path, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
            'commit', '-m', 'Synthetic pilot inputs')
        git(path, 'push', 'origin', 'HEAD:refs/heads/main')

    seed = clone('seed')
    (seed/'README.md').write_text('synthetic private state\n')
    publish_inputs(seed)
    return SimpleNamespace(seed=seed, clone=clone, publish_inputs=publish_inputs)


def cloud_paths(checkout):
    from shadow_pilot.cloud import GitCheckpoint

    runtime = checkout/'runtime'
    return runner.Paths(runtime, GitCheckpoint(checkout, runtime/runner.EXECUTOR, lambda _: None))


def test_private_git_checkpoint_prevents_duplicate_fetch_from_stale_clone(rig, private_git, monkeypatch):
    primary = cloud_paths(private_git.clone('primary'))
    stale = cloud_paths(private_git.clone('stale'))
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    completed = runner.run_due(primary, rig.plan, HEAD, clock=rig.clock, fetch=fetch)['events'][0]
    assert completed['status'] == 'observed'

    def no_fetch(*_):
        pytest.fail('stale Git checkout started a second retailer request')

    with pytest.raises(runner.CheckpointError):
        runner.run_due(stale, rig.plan, HEAD, clock=rig.clock, fetch=no_fetch)

    restored = cloud_paths(private_git.clone('restored'))
    assert not restored.config.exists()
    assert not restored.scratch(rig.plan.slots[0]).exists()
    repo = runner.open_repo(restored)
    assert repo.open_release(serving=False).id == completed['release_id']
    assert repo.store.budget.usage()['class_a'] >= completed['storage']['usage_rolling_32_utc_days']['class_a']
    assert runner.run_due(restored, rig.plan, HEAD, clock=rig.clock, fetch=no_fetch)['status'] == 'no_due'


def test_private_git_recovers_prepared_slot_and_preserves_previous_release(rig, private_git, monkeypatch):
    paths = cloud_paths(private_git.clone('first-runner'))
    fetch, _ = fake_collect(monkeypatch, rig.clock)
    good = runner.run_due(paths, rig.plan, HEAD, clock=rig.clock, fetch=fetch)['events'][0]
    assert good['status'] == 'observed'

    rig.clock.now = rig.plan.slots[1].start+timedelta(minutes=3)
    next_paths = cloud_paths(private_git.clone('second-runner'))
    fetch, _ = fake_collect(monkeypatch, rig.clock, prices=('11.70',))

    def interrupt_after_durable_prepare(report):
        next_paths.checkpoint(report)
        if report['status'] == 'prepared':
            raise runner.CheckpointError('Runner lost the prepared push confirmation')

    with pytest.raises(runner.CheckpointError):
        runner.run_due(runner.Paths(next_paths.runtime, interrupt_after_durable_prepare),
                       rig.plan, HEAD, clock=rig.clock, fetch=fetch)
    restored = cloud_paths(private_git.clone('recovery-runner'))
    assert runner.read(restored.receipt(rig.plan.slots[1]))['status'] == 'prepared'

    def no_fetch(*_):
        pytest.fail('recovery must reconcile the original claim without refetching')

    result = runner.run_due(restored, rig.plan, HEAD, clock=rig.clock, fetch=no_fetch)['events'][0]
    assert result['status'] == 'interrupted' and result['release_id'] == good['release_id']
    assert result['finished_at'] is None
    final = cloud_paths(private_git.clone('post-recovery'))
    assert runner.read(final.receipt(rig.plan.slots[1])) == result


def test_slot_never_contacts_source_after_checkpoint_passes_deadline(rig):
    slot = rig.plan.slots[0]

    def pass_deadline(report):
        if report['status'] == 'running':
            rig.clock.now = slot.deadline

    rig.paths = runner.Paths(rig.paths.runtime, pass_deadline)
    result = event(rig, fetch=lambda *_: pytest.fail('claim checkpoint exhausted the collection window'))
    assert result['status'] == 'failed'
    assert result['failure_code'] == 'collection_window_closed_before_network'
    assert result['network']['requests'] == 0


def test_cloud_preflight_is_read_only_and_batches_expired_slots(rig, private_git, tmp_path, monkeypatch):
    from shadow_pilot import cloud
    from shadow_pilot.restart import propose
    from test_source_gate import review

    prior = tmp_path/'prior'
    prior.mkdir()
    rig.file = rig.file.rename(prior/'pilot-plan.json')
    seed = private_git.seed
    proposal = propose(rig.file, runner.Paths(prior/'runtime'), rig.plan, HEAD,
                       rig.clock, destination=tmp_path/'prepared')
    digest = proposal['plan_sha256']
    windows = seed/'windows'
    windows.mkdir()
    prepared = (tmp_path/'prepared').rename(windows/digest)
    source_review, doc = review(tmp_path, now=rig.clock())
    doc['grants'][CHAIN]['valid_until'] = (rig.clock()+timedelta(days=30)).isoformat()
    (source_review/'review.json').write_bytes(encoded(doc))
    source_review.rename(prepared/'review')
    private_git.publish_inputs(seed)

    state = private_git.clone('cloud-runner')
    monkeypatch.setattr(cloud, 'require_private', lambda _: None)
    monkeypatch.setattr(cloud, 'worktree', lambda _: {'dirty':False, 'head':HEAD})
    plan = Plan.read(prepared/'pilot-plan.json')
    args = SimpleNamespace(state_repo=state, approved_digest=digest, reader_sha=HEAD,
                           stop_after=plan.slots[-1].deadline.astimezone(ZONE).date()+timedelta(days=1),
                           mode='preflight')

    preflight = cloud.run(args, rig.clock)
    assert preflight == {'status':'preflight', 'planned':28, 'terminal':0, 'fresh':0,
                         'missed':0, 'expired_unrecorded':0}
    assert not (state/'windows'/digest/'runtime').exists()

    args.mode = 'run-due'
    rig.clock.now = plan.slots[-1].deadline
    result = cloud.run(args, rig.clock)
    assert result['status'] == 'recorded' and result['outcomes'] == ['missed']*28
    post = private_git.clone('after-sweep')
    head = cloud.git(post, 'show', '-s', '--format=%s', 'HEAD').stdout.strip()
    assert head == f'Shadow {plan.slots[-1].id} missed [skip ci]'
    assert len(list((post/'windows'/digest/'runtime'/runner.EXECUTOR/'slots').glob('*.json'))) == 28
    assert not (post/'windows'/digest/'runtime'/runner.EXECUTOR/'object-storage').exists()

    args.state_repo = post
    rig.clock.now = plan.slots[-1].deadline+timedelta(days=2)
    assert cloud.run(args, rig.clock) == {'status':'stopped'}
