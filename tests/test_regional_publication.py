from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from runpy import run_path
import io
import json
from zipfile import ZipFile

import pytest
from serving.model import MANIFEST, store_path

SCRIPTS = Path(__file__).resolve().parents[1] / 'infra' / 'cloud-release'
REGIONAL = run_path(str(SCRIPTS / 'ashkelon.py'))
PUBLISHER = run_path(str(SCRIPTS / 'publish_regional.py'))
CLOCK = datetime.fromisoformat('2026-12-09T12:00:00+00:00')
BASELINE = '2026-12-09T02:00:00+00:00'


def observation(source='shufersal:shufersal', qty='1', *, raw=None, name='טוויקס מיני',
                maker='מרס', size='333'):
    return {'scope': [source, '7290027600007', '2', '14'],
            'value': {'product': {
                'gtin': '05000159954211', 'weighted': False, 'quantity': size,
                'quantity_unit': 'גרם', 'name': name, 'manufacturer': maker,
                'quantity_in_package': qty, 'quantity_in_package_raw': raw,
            }, 'price_cents': 2000},
            'provenance': {'filename': 'PriceFull.gz', 'sha256': 'c' * 64,
                           'url': 'https://prices.shufersal.co.il/PriceFull.gz'}}


def unknown(**changes):
    return observation('carrefour:carrefour', None, raw='לא ידוע', **changes)


def test_package_witness_preserves_retailer_provenance_and_amount():
    authoritative = observation(name='טְוויקס מיני')
    candidate = unknown()
    witness = REGIONAL['package_witnesses']([authoritative])
    result = REGIONAL['enrich'](candidate, witness)
    assert result['value']['product']['quantity_in_package'] == '1'
    assert result['value']['price_cents'] == candidate['value']['price_cents']
    assert candidate['value']['product']['quantity_in_package'] is None
    assert result['provenance']['package_evidence'] == {
        'kind': 'exact_gtin_name_manufacturer_content_size',
        'reported_by': authoritative['scope'], 'filename': 'PriceFull.gz', 'sha256': 'c' * 64,
        'url': 'https://prices.shufersal.co.il/PriceFull.gz',
        'original_retailer_package_count': 'לא ידוע',
    }


@pytest.mark.parametrize('edits', ({'name': 'טוויקס מיני מארז'}, {'maker': 'לא ידוע'}, {'size': '330'}))
def test_package_witness_needs_all_exact_trade_item_fields(edits):
    candidate = unknown(**edits)
    assert REGIONAL['enrich'](candidate, REGIONAL['package_witnesses']([observation()])) is candidate


def test_conflicting_or_same_retailer_package_witness_fails_closed():
    candidate = unknown()
    conflicting = [observation(), observation('bina:shuk-hayir', '2')]
    only_same = [observation('carrefour:carrefour')]
    for examples in (conflicting, only_same):
        assert REGIONAL['enrich'](candidate, REGIONAL['package_witnesses'](examples)) is candidate


def bundle(path, region):
    with ZipFile(path, 'w') as zip:
        counts = {'resolved_stores': 2, 'unresolved_stores': 0}
        zip.writestr(MANIFEST, json.dumps({'schema_version': 1, 'generated_at': BASELINE,
                                           'regions': {region: counts}}))
        zip.writestr(store_path(region), 'test gzip member')
        zip.writestr('retailer-release.json', json.dumps({'kind': 'retailer_snapshot',
                     'region': region, 'stores': 2, 'price_baseline_at': BASELINE}))
    return path


class FakeGate:
    def __init__(self, active=None):
        self.active = active
        self.stage = None
        self.requests = []

    def request(self, method, path, *, body, headers):
        assert headers['Authorization'] == 'Bearer ' + 'a' * 64
        if hasattr(body, 'read'):
            body = body.read()
            assert len(body) == int(headers['Content-Length'])
        self.requests.append((method, path, headers))
        if path == '/v2/manifest':
            self.pending_response = ((200, self.active) if self.active else (404, b''))
        elif path == '/v2/staging':
            base = sha256(self.active).hexdigest() if self.active else 'empty'
            assert headers['If-Match'] == '"' + base + '"'
            previous = json.loads(self.active)['regions'] if self.active else {}
            next_regions = json.loads(body)['regions']
            self.stage = body
            missing = [slug for slug in next_regions if slug not in previous]
            data = {'id': sha256(body).hexdigest(), 'missing': missing}
            self.pending_response = 201, json.dumps(data).encode()
        elif path.startswith('/v2/staging/'):
            slug = path.rsplit('/', 1)[1]
            assert sha256(body).hexdigest() == json.loads(self.stage)['regions'][slug]['sha256']
            self.pending_response = 201, b''
        elif path.startswith('/v2/commit/'):
            self.active = self.stage
            self.pending_response = 201, b''
        else:
            assert False, path

    def getresponse(self):
        status, content = self.pending_response
        result = io.BytesIO(content)
        result.status = status
        return result

    def close(self):
        pass


def test_publisher_preserves_fresh_hosted_region_and_uploads_only_missing(tmp_path):
    publish = PUBLISHER['publish']
    ashkelon = bundle(tmp_path / 'ashkelon.zip', 'ashkelon')
    previous = PUBLISHER['describe'](bundle(tmp_path / 'ness-ziona.zip', 'ness-ziona'), CLOCK)[1]
    worker = FakeGate(PUBLISHER['manifest_bytes']({'ness-ziona': previous}))
    connect = lambda *_args, **_kwargs: worker
    result = publish([ashkelon], 'a' * 64, clock=CLOCK, connect=connect)
    assert result['regions']['ness-ziona'] == previous
    assert result['uploaded'] == 1
    assert result['release_id'] == sha256(worker.active).hexdigest()
    writes = len([entry for entry in worker.requests if entry[0] != 'GET'])
    repeated = publish([ashkelon], 'a' * 64, clock=CLOCK, connect=connect)
    assert repeated['publication_http'] == 204
    assert len([entry for entry in worker.requests if entry[0] != 'GET']) == writes


def test_publisher_checks_region_layout_and_age(tmp_path):
    path = bundle(tmp_path / 'region.zip', 'ashkelon')
    with pytest.raises(ValueError, match='fresh retailer release'):
        PUBLISHER['describe'](path, datetime(2026, 12, 12, tzinfo=timezone.utc))
    with ZipFile(path, 'a') as archive:
        archive.writestr('../outside', b'test')
    with pytest.raises(ValueError, match='layout'):
        PUBLISHER['describe'](path, CLOCK)


def test_invalid_barcode_and_mismatched_sku_do_not_prove_a_package():
    for edits in ({'gtin': '05000159954219'}, {'retailer_item_code': '12345'}, {'item_type': '0'}):
        author, candidate = observation(), unknown()
        for row in (author, candidate):
            row['value']['product'].update(edits)
        assert REGIONAL['enrich'](candidate, REGIONAL['package_witnesses']([author])) is candidate


def test_package_evidence_vetoes_conflicting_groups_in_either_input_order():
    for conflicting in (observation(size='330'), observation(maker='אחר'), observation(qty='2'),
                        observation(qty=None, raw='2×3')):
        candidate = unknown()
        for records in ([observation(), conflicting], [conflicting, observation()]):
            assert REGIONAL['enrich'](candidate, REGIONAL['package_witnesses'](records)) is candidate
    for name in ('טוויקס מיני מארז', 'טוויקס מיני 3x111'):
        candidate = unknown(name=name)
        assert REGIONAL['enrich'](candidate, REGIONAL['package_witnesses']([observation(name=name)])) is candidate


def test_reviewed_trade_spelling_never_grants_a_join_by_itself():
    def item(name, source='cerberus:ramilevi', count=None):
        record = observation(source, count, raw=None if count else 'לא ידוע',
                             name=name, maker='זוגלובק', size='135')
        record['value']['product'].update(gtin='07290012227912', item_type='1',
            retailer_item_code='7290012227912', description=name)
        return record

    name = 'קבנוס מעודן 135 גרם'
    author = item(name, 'shufersal:shufersal', '1')
    target = item(name)
    other = item('קבנוס מעודן זוגלובק', 'carrefour:carrefour')
    rows = [author, target, other]
    index = REGIONAL['package_witnesses']
    enrich = REGIONAL['enrich']
    assert not index(rows)  # Original mode still requires a unanimous exact title.
    assert not index(rows[1:], reviewed=True)
    for order in (rows, rows[::-1]):
        witnesses = index(order, reviewed=True)
        assert enrich(other, witnesses) is other
        result = enrich(target, witnesses)
        assert result['value']['product']['quantity_in_package'] == '1'
        assert result['provenance']['package_evidence']['original_retailer_package_count'] == 'לא ידוע'
        assert target['value']['product']['quantity_in_package'] is None
    for patch in [{'quantity': '130'}, {'quantity_in_package': '2'}, {'name': 'קבנוס פפרוני 135 גרם'},
                  {'description': 'מארז זוגי'}, {'manufacturer': 'אחר'}, {'weighted': True},
                  {'retailer_item_code': '123'}, {'item_type': '2'}, {'quantity_in_package_raw': 'מארז'}]:
        bad = item(name)
        bad['value']['product'].update(patch)
        assert not index([*rows, bad], reviewed=True)


def test_reviewed_replay_cannot_omit_conflicting_sources(tmp_path):
    with pytest.raises(ValueError, match='Incomplete cross-retailer'):
        list(REGIONAL['checked_replay_rows'](tmp_path/'absent', 'cerberus:ramilevi', CLOCK))
    with pytest.raises(ValueError, match='shared original capture'):
        REGIONAL['assemble'](tmp_path/'one', tmp_path/'out', CLOCK, source='cerberus:ramilevi',
                            witness_capture=tmp_path/'other', reviewed=True)
