from datetime import datetime, timedelta
from hashlib import sha256
import gzip
import json
from pathlib import Path
from runpy import run_path
from zipfile import ZipFile

import pytest

from incremental.model import FeedError
from serving.model import MANIFEST, store_path
from test_incremental import item, xml


COLLECTOR = run_path(str(Path(__file__).resolve().parents[1] / 'infra' / 'cloud-release' / 'ashkelon.py'))
CLOCK = datetime.fromisoformat('2026-12-09T12:00:00+00:00')
RAMI = 'cerberus:ramilevi'
RAMI_GLN = '7290058140886'
SHUF = 'shufersal:shufersal'
SHUF_GLN = '7290027600007'
OSHER = 'cerberus:osherad'


def fixture_capture(tmp_path, *, source=RAMI, gln=RAMI_GLN, store='056', city='אשקלון',
                    host='url.publishedprices.co.il', xml_store=None):
    stores = (f'<Root><ChainID>{gln}</ChainID><LastUpdateDate>2026-12-09</LastUpdateDate>'
              '<LastUpdateTime>00:00:00</LastUpdateTime><SubChains><SubChain><SubChainID>001</SubChainID>'
              f'<Stores><Store><StoreID>{store}</StoreID><StoreType>1</StoreType><StoreName>סניף לדוגמה</StoreName>'
              f'<Address>הפרחים 1</Address><City>{city}</City></Store></Stores></SubChain></SubChains></Root>').encode()
    prices = xml('PriceFull', item(), store=xml_store or store, gln=gln)
    records = []
    for name, content, kind in ((f'Stores{gln}-000-20261209-040000.xml', stores, 'stores'),
                                (f'PriceFull{gln}-001-{store}-20261209-050000.gz', prices, 'feed')):
        body = gzip.compress(content, mtime=0) if name.endswith('.gz') else content
        (tmp_path / name).write_bytes(body)
        records.append({'source_id': source, 'filename': name, 'kind': kind, 'observed_at': CLOCK.isoformat(),
                        'url': f'https://{host}/file/d/{name}', 'sha256': sha256(body).hexdigest()})
    # Unrelated failure in a combined prior capture cannot affect the selected chain.
    records.append({'source_id': OSHER, 'filename': '../../bad', 'url': 'https://other.invalid/secret?token=hidden'})
    path = tmp_path / 'capture.json'
    path.write_text(json.dumps({'schema': 1, 'files': records}), encoding='utf-8')
    return path


def test_independent_archive_ignores_unrelated_source_and_keeps_logical_region(tmp_path):
    destination = tmp_path / f'ashkelon--{RAMI_GLN}.zip'
    result = COLLECTOR['assemble'](fixture_capture(tmp_path), destination, CLOCK, source=RAMI)
    assert (result['partition'], result['region'], result['stores'], result['price_records']) == (
        'ashkelon--' + RAMI_GLN, 'ashkelon', 1, 1)
    assert {item['source_id'] for item in result['source_provenance']} == {RAMI}
    with ZipFile(destination) as archive:
        assert set(json.loads(archive.read(MANIFEST))['regions']) == {'ashkelon'}
        served = json.loads(gzip.decompress(archive.read(store_path('ashkelon'))))
        assert list(served['stores']) == [f'mezol:store:v1:{RAMI_GLN}:1:56']


def test_mismatched_selected_xml_never_emits_an_archive(tmp_path):
    destination = tmp_path / 'bad.zip'
    with pytest.raises(FeedError, match='branch differs'):
        COLLECTOR['assemble'](fixture_capture(tmp_path, xml_store='057'), destination, CLOCK, source=RAMI)
    assert not destination.exists()


def test_default_archive_keeps_the_original_region_key_without_source_suffix(tmp_path, monkeypatch):
    assemble = COLLECTOR['assemble']
    monkeypatch.setitem(assemble.__globals__, 'BRANCHES', {RAMI: (('1', '56'),)})
    result = assemble(fixture_capture(tmp_path), tmp_path / 'ashkelon.zip', CLOCK)
    assert result['region'] == 'ashkelon'
    assert 'partition' not in result


def test_tel_aviv_checks_official_city_code_and_preserves_its_own_logical_region(tmp_path):
    capture = fixture_capture(tmp_path, source=SHUF, gln=SHUF_GLN, store='007', city='5000',
                              host='prices.shufersal.co.il')
    destination = tmp_path / f'tel-aviv--{SHUF_GLN}.zip'
    result = COLLECTOR['assemble'](capture, destination, CLOCK, source=SHUF, region='tel-aviv')
    assert result['partition'] == f'tel-aviv--{SHUF_GLN}'
    with ZipFile(destination) as archive:
        assert set(json.loads(archive.read(MANIFEST))['regions']) == {'tel-aviv'}
        assert store_path('ashkelon') not in archive.namelist()
        served = json.loads(gzip.decompress(archive.read(store_path('tel-aviv'))))
        assert list(served['stores']) == [f'mezol:store:v1:{SHUF_GLN}:1:7']


def test_prior_witness_is_bound_to_actual_authority_partition_digest_and_expiry(tmp_path):
    file = f'PriceFull{SHUF_GLN}-002-014-20261209-050000.gz'
    author = {
        'scope': [SHUF, SHUF_GLN, '2', '14'],
        'provenance': {'filename': file, 'sha256': 'a' * 64, 'url': f'https://prices.shufersal.co.il/{file}',
                       'published_at': (CLOCK - timedelta(hours=9)).isoformat(), 'observed_at': CLOCK.isoformat()},
        'value': {'product': {'gtin': '05000159567350', 'weighted': False, 'quantity': '300',
                              'quantity_unit': 'גרם', 'name': 'מלטיזרס 300 גרם', 'manufacturer': 'מרס הולנד',
                              'quantity_in_package': '1', 'quantity_in_package_raw': None}},
    }
    proof = {'kind': 'retailer_snapshot', 'region': 'ashkelon', 'partition': 'ashkelon--' + RAMI_GLN,
             'package_witness_evidence': [author]}
    archive = tmp_path / 'trusted.zip'
    with ZipFile(archive, 'w') as bundle:
        bundle.writestr('retailer-release.json', json.dumps(proof))
    pin = (str(archive), sha256(archive.read_bytes()).hexdigest())
    witness = COLLECTOR['prior_witnesses']
    assert list(witness(pin, RAMI, CLOCK)) == [author]
    assert not list(witness(pin, OSHER, CLOCK))
    assert not list(witness(pin, RAMI, CLOCK + timedelta(hours=40)))
    assert not list(witness((str(archive), 'b' * 64), RAMI, CLOCK))
