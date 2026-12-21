from datetime import datetime, timedelta
import gzip
from hashlib import sha256
from importlib import import_module
import io
import json
from pathlib import Path
import sys
from zipfile import ZipFile

import pytest

from serving.model import MANIFEST, store_path


SCRIPTS = Path(__file__).resolve().parents[1] / 'infra' / 'cloud-release'
CLOCK = datetime.fromisoformat('2026-12-09T12:00:00+00:00')
KEY = 'a' * 64
SHUF = 'ashkelon--7290027600007'
CARREFOUR = 'ashkelon--7290055700007'
UNKNOWN = 'ashkelon--7290103152017'


def snapshot(path, partition, published, fetched=None, *, history=None):
    market, gln = partition.split('--')
    details = {'kind': 'retailer_snapshot', 'region': market, 'partition': partition, 'stores': 1,
               'price_baseline_at': published.isoformat()}
    manifest = {'schema_version': 1, 'generated_at': (fetched or published).isoformat(),
                'regions': {market: {'resolved_stores': 1, 'unresolved_stores': 0}}}
    if fetched is not None:
        source = {'7290027600007': 'shufersal:shufersal', '7290055700007': 'carrefour:carrefour'}[gln]
        details['source_provenance'] = [{'source_id': source, 'kind': 'feed',
                                        'filename': 'PriceFull-fixture.xml', 'sha256': 'b' * 64,
                                        'observed_at': fetched.isoformat()}]
    if history is not None:
        manifest['history_input_loaded'] = history
        details['history_events'] = 0
    with ZipFile(path, 'x') as bundle:
        bundle.writestr(MANIFEST, json.dumps(manifest))
        bundle.writestr('retailer-release.json', json.dumps(details))
        stores = {'stores': {f'mezol:store:v1:{gln}:1:2': {}}}
        bundle.writestr(store_path(market), gzip.compress(json.dumps(stores).encode()))
    return path


class Gate:
    def __init__(self, publisher, regions, paths, *, previous=None):
        self.active = publisher.manifest_bytes(regions)
        self.previous = previous
        self.archives = {sha256(path.read_bytes()).hexdigest(): path.read_bytes() for path in paths}
        self.writes = []

    def __call__(self, *_args, **_kwargs):
        return self

    def close(self):
        pass

    def request(self, method, route, *, headers, body=None):
        assert headers['Authorization'] == 'Bearer ' + KEY
        if method != 'GET':
            self.writes.append(route)
        if route == '/v2/manifest':
            self.reply(200, self.active, digest=sha256(self.active).hexdigest())
        elif route == '/v2/status':
            self.reply(200, json.dumps({'current': sha256(self.active).hexdigest(),
                                       'previous': sha256(self.previous).hexdigest()
                                       if self.previous else None}).encode())
        elif route.startswith('/v2/manifest/'):
            assert route.endswith(sha256(self.previous).hexdigest())
            self.reply(200, self.previous)
        elif route.startswith('/v2/region/'):
            release, partition = route.split('/')[-2:]
            manifest = next(raw for raw in (self.active, self.previous)
                            if raw and sha256(raw).hexdigest() == release)
            digest = json.loads(manifest)['regions'][partition]['sha256']
            archive = self.archives[digest]
            self.reply(200, archive, digest=digest)
        elif route == '/v2/staging':
            assert headers['If-Match'] == '"' + sha256(self.active).hexdigest() + '"'
            manifest = json.loads(body)
            assert set(manifest) == {'schema', 'regions'}
            self.staged = body
            missing = [name for name, row in manifest['regions'].items() if row['sha256'] not in self.archives]
            self.reply(200, json.dumps({'id': sha256(body).hexdigest(), 'missing': missing}).encode())
        elif route.startswith('/v2/staging/'):
            release, partition = route.split('/')[-2:]
            assert release == sha256(self.staged).hexdigest()
            data = body.read()
            digest = sha256(data).hexdigest()
            assert digest == json.loads(self.staged)['regions'][partition]['sha256']
            self.archives[digest] = data
            self.reply(204)
        elif route.startswith('/v2/commit/'):
            assert route.endswith(sha256(self.staged).hexdigest())
            self.previous, self.active = self.active, self.staged
            self.reply(201)
        else:
            pytest.fail(f'Unexpected route {method} {route}')

    def reply(self, status, body=b'', *, digest=None):
        self.response = io.BytesIO(body)
        self.response.status = status
        headers = {'Content-Length': str(len(body)), 'ETag': f'"{digest}"'}
        self.response.getheader = headers.get

    def getresponse(self):
        return self.response


@pytest.fixture
def modules(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    runner = import_module('refresh_partitions')
    publisher = import_module('publish_regional')

    class Clock(datetime):
        @classmethod
        def now(cls, _zone):
            return CLOCK

    monkeypatch.setattr(runner, 'datetime', Clock)
    monkeypatch.setenv('MEZOL_RELEASE_PUBLISHER_KEY', KEY)
    return runner, publisher


def install_gate(monkeypatch, runner, publisher, gate):
    original_active = runner.verified_active

    def publish(paths, key, **options):
        return publisher.publish(paths, key, connect=gate, **options)

    monkeypatch.setattr(runner, 'verified_active',
                        lambda headers: original_active(headers, connect=gate))
    monkeypatch.setattr(runner, 'HTTPSConnection', gate)
    monkeypatch.setattr(runner, 'publish', publish)


def test_partial_commit_exposes_expired_retained_partition_without_renewing_it(
        modules, monkeypatch, tmp_path, capsys):
    runner, publisher = modules
    original = CLOCK - timedelta(hours=50)
    fetched = original + timedelta(hours=1)
    retained = snapshot(tmp_path / 'retained.zip', CARREFOUR, original, fetched)
    _, before = publisher.describe(retained, fetched)
    gate = Gate(publisher, {CARREFOUR: before}, [retained])
    install_gate(monkeypatch, runner, publisher, gate)
    monkeypatch.setattr(runner, 'SOURCES', {name: runner.SOURCES[name]
                                         for name in ('shufersal', 'carrefour', 'osher-ad')})

    def collect(name, location, *_args):
        if name == 'shufersal':
            path = snapshot(location / 'fresh.zip', SHUF, CLOCK - timedelta(hours=3), CLOCK, history=True)
            ident, metadata = publisher.describe(path, CLOCK)
            return path, {'status': 'verified', 'partition': ident, **metadata}
        return None, {'status': 'unavailable', 'reason': 'transport',
                      'partition': CARREFOUR if name == 'carrefour' else UNKNOWN}

    monkeypatch.setattr(runner, 'collect', collect)
    shadow = tmp_path / 'shadow.json'
    monkeypatch.setattr(sys, 'argv', ['refresh_partitions.py', '--shadow-manifest', str(shadow)])
    assert runner.main() == 2
    report = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert (report['refresh_status'], report['publication'], report['publication_http']) == ('partial', 'committed', 201)
    active = json.loads(gate.active)
    assert active['regions'][CARREFOUR] == before
    assert active['regions'][SHUF]['resolved_stores'] == 1
    assert UNKNOWN not in active['regions']
    assert report['release_id'] == sha256(gate.active).hexdigest()
    sidecar = report['partition_provenance_v1']
    assert sidecar['release_id'] == report['release_id']
    rows = sidecar['partitions']
    assert rows[SHUF]['history'] == {'status': 'loaded', 'events': 0}
    assert rows[SHUF]['last_direct_success_at'] == CLOCK.isoformat()
    assert rows[UNKNOWN]['freshness'] == 'missing'
    assert rows[UNKNOWN]['source_published_at'] is None
    retained_row = rows[CARREFOUR]
    assert retained_row['source_published_at'] == original.isoformat()
    assert retained_row['last_direct_success_at'] == fetched.isoformat()
    assert retained_row['valid_until'] == (original + timedelta(hours=48)).isoformat()
    assert (retained_row['freshness'], retained_row['failure_code']) == ('expired', 'transport')
    assert retained_row['history'] == {'status': 'unknown', 'events': None}
    assert json.loads(shadow.read_bytes()) == active | {'partition_provenance_v1': sidecar}
    assert publisher.parse_manifest(shadow.read_bytes())[1] == active['regions']
    assert publisher.parse_manifest(gate.active)[1] == active['regions']

    for target, field in [(sidecar, 'release_id'), (rows[SHUF], 'archive_sha256'),
                          (report['regions'][SHUF], 'resolved_stores')]:
        original_value = target[field]
        target[field] = '0' * 64
        with pytest.raises(ValueError, match='Unbound|Malformed'):
            runner.write_shadow_manifest(shadow, report)
        target[field] = original_value
    assert json.loads(shadow.read_bytes()) == active | {'partition_provenance_v1': sidecar}

    # A subsequent successful collection clears the failure and leaves the sibling pinned.
    def recovered(_name, location, *_args):
        path = snapshot(location / 'recovered.zip', CARREFOUR, CLOCK - timedelta(hours=4), CLOCK, history=False)
        ident, metadata = publisher.describe(path, CLOCK)
        return path, {'status': 'verified', 'partition': ident, **metadata}

    monkeypatch.setattr(runner, 'collect', recovered)
    result = runner.refresh(['carrefour'], KEY)
    row = result['partition_provenance_v1']['partitions'][CARREFOUR]
    assert result['refresh_status'] == 'restricted_complete'
    assert result['refresh_scope'] == 'restricted'
    assert UNKNOWN in result['unavailable_partitions']
    assert result['regions'][SHUF] == active['regions'][SHUF]
    assert row['history'] == {'status': 'not_loaded', 'events': None}
    assert row['freshness'] == 'within_validity_window'
    assert row['failure_code'] is None
    assert row['last_direct_success_at'] == CLOCK.isoformat()


def test_all_failed_and_older_recovery_leave_the_active_release_pinned(modules, monkeypatch, tmp_path):
    runner, publisher = modules
    source_at = CLOCK - timedelta(hours=10)
    archive = snapshot(tmp_path / 'current.zip', SHUF, source_at, source_at, history=True)
    _, desc = publisher.describe(archive, CLOCK)
    gate = Gate(publisher, {SHUF: desc}, [archive])
    original = gate.active
    install_gate(monkeypatch, runner, publisher, gate)
    monkeypatch.setattr(runner, 'collect', lambda *_: (None, {'status': 'unavailable', 'reason': 'deadline',
                                                            'partition': SHUF}))
    result = runner.refresh(['shufersal'], KEY)
    assert (result['refresh_status'], result['publication']) == ('failed', 'unchanged')
    row = result['partition_provenance_v1']['partitions'][SHUF]
    assert row['failure_code'] == 'deadline'
    assert row['last_direct_success_at'] == source_at.isoformat()

    def older(_name, location, *_args):
        path = snapshot(location / 'older.zip', SHUF, source_at - timedelta(hours=1), CLOCK)
        ident, metadata = publisher.describe(path, CLOCK)
        return path, {'status': 'verified', 'partition': ident, **metadata}

    monkeypatch.setattr(runner, 'collect', older)
    held = runner.refresh(['shufersal'], KEY)
    row = held['partition_provenance_v1']['partitions'][SHUF]
    assert held['refresh_status'] == 'failed'
    assert held['held_newer'] == [SHUF]
    assert row['failure_code'] == 'older_source_baseline'
    assert row['source_published_at'] == source_at.isoformat()
    assert row['last_direct_success_at'] == CLOCK.isoformat()
    assert row['history'] == {'status': 'loaded', 'events': 0}
    assert gate.active == original and gate.writes == []


def test_rollback_is_selective_and_cannot_restore_expired_or_missing_predecessors(modules, tmp_path):
    _, publisher = modules
    source_at = CLOCK - timedelta(hours=48)
    prior = snapshot(tmp_path / 'old.zip', CARREFOUR, source_at, source_at, history=True)
    newer = snapshot(tmp_path / 'new.zip', CARREFOUR, CLOCK - timedelta(hours=4), CLOCK)
    sibling = snapshot(tmp_path / 'sibling.zip', SHUF, CLOCK - timedelta(hours=6), CLOCK)
    previous = publisher.describe(prior, CLOCK)[1]
    regions = {CARREFOUR: publisher.describe(newer, CLOCK)[1], SHUF: publisher.describe(sibling, CLOCK)[1]}
    gate = Gate(publisher, regions, [prior, newer, sibling],
                previous=publisher.manifest_bytes({CARREFOUR: previous}))
    options = {'expected_current': sha256(gate.active).hexdigest(), 'connect': gate}
    with pytest.raises(ValueError, match='no eligible predecessor'):
        publisher.publish([], KEY, rollback_partition=CARREFOUR, clock=CLOCK + timedelta(microseconds=1), **options)
    with pytest.raises(ValueError, match='no eligible predecessor'):
        publisher.publish([], KEY, rollback_partition=SHUF, clock=CLOCK, **options)
    assert gate.writes == []
    result = publisher.publish([], KEY, rollback_partition=CARREFOUR, clock=CLOCK, **options)
    assert result['regions'] == {CARREFOUR: previous, SHUF: regions[SHUF]}
    assert result['uploaded'] == 0
    assert gate.archives[previous['sha256']] == prior.read_bytes()
    with pytest.raises(ValueError, match='active release changed'):
        publisher.publish([], KEY, rollback_partition=CARREFOUR, clock=CLOCK, **options)


@pytest.mark.parametrize('status,scheduled,expected', [
    ('complete', True, 0), ('restricted_complete', True, 0), ('restricted_complete', False, 0), ('failed', True, 1), ('partial', False, 2), ('partial', True, 0)])
def test_scheduler_partial_exit(modules, capsys, status, scheduled, expected):
    runner, _ = modules
    report = {'refresh_status': status, 'publication': 'committed', 'release_id': KEY,
              'outcomes': {'a': {'status': 'verified'}, 'b': {'status': 'unavailable'}}}
    assert runner.refresh_exit(report, scheduled=scheduled) == expected
    assert ('::warning' in capsys.readouterr().out) == (scheduled and status == 'partial')
    if scheduled and status == 'partial':
        for bad in [{'release_id': 'invalid'}, {'publication': 'invalid'}, {'outcomes': {}}]:
            assert runner.refresh_exit(report | bad, scheduled=True) == 2


def test_sidecar_cannot_extend_validity_or_hide_failure(modules, tmp_path):
    runner, publisher = modules
    archive = snapshot(tmp_path / 'a.zip', SHUF, CLOCK - timedelta(hours=4), CLOCK, history=True)
    _, descriptor = publisher.describe(archive, CLOCK)
    from partition_provenance import partition_row
    row = partition_row(descriptor, CLOCK, source='shufersal:shufersal',
                        attempt={'status': 'unavailable', 'reason': 'transport'},
                        evidence={}, attempted_evidence={})
    doc = {'schema': 2, 'regions': {SHUF: descriptor}}
    release = sha256(publisher.manifest_bytes(doc['regions'])).hexdigest()
    doc['partition_provenance_v1'] = {'schema_version': 1, 'release_id': release,
                                      'checked_at': CLOCK.isoformat(),
                                      'partitions': {SHUF: row}}
    assert publisher.parse_manifest(json.dumps(doc).encode())[1] == doc['regions']
    for mutate in (
            lambda r: r.update(valid_until=(CLOCK + timedelta(days=30)).isoformat()),
            lambda r: r.update(freshness='expired'),
            lambda r: r.update(attempt_status='verified'),
            lambda r: r.update(failure_code=None),
            lambda r: r.update(last_direct_success_at=(CLOCK + timedelta(hours=1)).isoformat()),
            lambda r: r.update(source_id='not a source'),
            lambda r: r.update(history={'status': 'loaded', 'events': None})):
        tampered = json.loads(json.dumps(doc))
        mutate(tampered['partition_provenance_v1']['partitions'][SHUF])
        with pytest.raises(ValueError, match='Unbound'):
            publisher.parse_manifest(json.dumps(tampered).encode())


def test_corrupt_archive_provenance_is_explicitly_invalid(modules, tmp_path):
    from partition_provenance import archive_provenance, partition_row
    broken = tmp_path / 'broken.zip'
    broken.write_bytes(b'not a zip')
    proof = archive_provenance(broken, {'generated_at': CLOCK.isoformat()}, 'shufersal:shufersal')
    assert proof['provenance_status'] == 'invalid'
    assert proof['last_direct_success_at'] is None
    row = partition_row(None, CLOCK, source='shufersal:shufersal', attempt={},
                        evidence=proof, attempted_evidence={})
    assert row['provenance_status'] == 'invalid'
    assert row['history'] == {'status': 'unknown', 'events': None}
