import gzip
import io
import json
import zipfile
from datetime import date, timedelta
from email.message import Message
from pathlib import Path
from unittest.mock import Mock
import socket

import pytest
import refresh
from audit_collect import official_one
from collector_http import Budget, SafeClient, SourceError, connect_public, public_url
from collector_contract import may_replace, observation, failure
from collector_payload import unpack
from collector_archive import RangeReader
from portal_lists import KT, KT_DOWNLOAD_HOST, published
from carrefour_ids import store_bindings
from retailer_sources import AdapterClient, discover


def payload(gln='5144744100002', sub=1, store=1, weighted='0', items=True):
    item = f'''<Item><ItemCode>7290004131074</ItemCode><ItemType>1</ItemType>
    <ItemName>Fixture milk</ItemName><bIsWeighted>{weighted}</bIsWeighted><Quantity>1</Quantity>
    <UnitQty>ליטר</UnitQty><ItemPrice>5.90</ItemPrice></Item>'''
    return f'<Root><ChainID>{gln}</ChainID><SubChainID>{sub}</SubChainID><StoreID>{store}</StoreID><Items>{item if items else ""}</Items></Root>'.encode()


def name(gln='5144744100002', store=1):
    return f'PriceFull{gln}-001-{store:03d}-{refresh.TODAY:%Y%m%d}-000001.xml.gz'


def test_kt_envelope_and_wrong_host():
    c = Mock()
    rows = [{'type':'PriceFull', 'name':name(), 'url':'https://kt-prices.s3.eu-central-003.backblazeb2.com/'+name()},
            {'type':'PriceFull', 'name':name(), 'url':'https://evil.example/'+name()}]
    c.get.return_value.raise_for_status.return_value.json.return_value = {'data':rows}
    assert list(published('kt:kt', c, date.today())) == [(rows[0]['name'], rows[0]['url'])]


@pytest.mark.parametrize('xml_gln', ['5144744100002', '7290000000003'])
def test_kt_audit_uses_newest_recent_same_chain_directory(monkeypatch, xml_gln):
    gln, today = '5144744100002', refresh.TODAY
    current = f'Stores{gln}-000-{today:%Y%m%d}-000000.xml.gz'
    older = f'Stores{gln}-000-{today - timedelta(days=1):%Y%m%d}-000000.xml.gz'
    future = f'Stores{gln}-000-{today + timedelta(days=1):%Y%m%d}-000000.xml.gz'
    download = f'https://{KT_DOWNLOAD_HOST}/{current}'
    rows = [{'type': 'Stores', 'name': source, 'url': f'https://{KT_DOWNLOAD_HOST}/{source}'}
            for source in (older, future, current.replace(gln, '7290000000003'), current)]
    rows.append({'type': 'Stores', 'name': current, 'url': f'https://other.example/{current}'})
    xml = f'''<Root><ChainID>{xml_gln}</ChainID><LastUpdateDate>{today}</LastUpdateDate>
      <LastUpdateTime>00:00:00</LastUpdateTime><SubChains><SubChain><SubChainID>001</SubChainID>
      <Stores><Store><StoreID>1</StoreID><StoreType>2</StoreType><StoreName>Fixture online</StoreName>
      </Store></Stores></SubChain></SubChains></Root>'''.encode()
    transport = client([Reply(body=json.dumps({'data': rows}).encode()), Reply(body=gzip.compress(xml))],
                       hosts={'list-files.w5871031-kt.workers.dev', KT_DOWNLOAD_HOST})
    get = Mock(wraps=transport.get)
    monkeypatch.setattr(transport, 'get', get)
    monkeypatch.setattr('collector_http.SafeClient', lambda *args, **kwargs: transport)

    result = official_one('kt:kt', refresh.CHAINS['kt:kt'])
    assert [call.args[0] for call in get.call_args_list] == [KT, download]
    if xml_gln == gln:
        assert result['status'] == 'available' and result['file'] == current
        assert [store['store_type'] for store in result['stores']] == [2]
        assert len(result['source_sha256']) == 64
    else:
        assert result['status'] == 'unavailable' and result['error_code'] == 'registry_gln_mismatch'
        assert result['stores'] == []


def test_transport_connects_only_to_the_validated_numeric_address(monkeypatch):
    target = ('93.184.216.34', 443)
    resolver = Mock(return_value=[(socket.AF_INET, socket.SOCK_STREAM, 6, '', target)])
    sock = Mock()
    monkeypatch.setattr(socket, 'getaddrinfo', resolver)
    monkeypatch.setattr(socket, 'socket', lambda *args: sock)
    assert connect_public(('feed.example', 443), 2) is sock
    sock.connect.assert_called_once_with(target)
    resolver.assert_called_once_with('feed.example', 443, type=socket.SOCK_STREAM)
    resolver.return_value.append((socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 443)))
    with pytest.raises(SourceError, match='non_public_address'):
        connect_public(('feed.example', 443), 2)
    assert sock.connect.call_count == 1


def test_netiv_variable_columns():
    c = Mock()
    c.get.return_value.raise_for_status.return_value.content = f'<table><tbody><tr><td>{name()}</td><td><a href="/Prices/Download?fileName={name()}">download</a></td></tr></tbody></table>'.encode()
    assert next(published('netivhesed:netivhesed', c, date.today()))[0] == name()


def test_city_market_discovers_extensionless_full_price_without_relaxing_identity():
    chain, gln = 'citymarket:citymarket', '7290000000003'
    plain = f'PriceFull{gln}-001-{refresh.TODAY:%Y%m%d}0000'
    archive = f'PriceFull{gln}-000-009-{refresh.TODAY:%Y%m%d}-000000.gz'
    rows = [(plain, '/downloadFile/one'), (archive, '/downloadFile/nine'),
            (plain.replace('PriceFull', 'PromoFull'), '/downloadFile/promotions'),
            (f'{plain}.exe', '/downloadFile/invalid'), (plain, 'https://other.example/foreign')]
    table = ''.join(f'<tr><td>Branch</td><td>{name}</td><td><a href="{link}">download</a></td></tr>'
                    for name, link in rows)
    client = Mock()
    client.get.return_value.raise_for_status.return_value.content = f'<table><tbody>{table}</tbody></table>'.encode()

    names, _ = discover(chain, client, refresh.TODAY)
    assert list(names) == [(plain, 'https://www.citymarket-shops.co.il/downloadFile/one'),
                           (archive, 'https://www.citymarket-shops.co.il/downloadFile/nine')]
    key, _, entry = refresh.branch_file(chain, plain, payload(gln=gln, sub=0), 'retailer')
    assert key == f'{chain}|0|1' and entry['file'] == plain
    with pytest.raises(ValueError, match='Unverified alternative store ID'):
        refresh.branch_file(chain, plain, payload(gln=gln, sub=0, store=9), 'retailer')


def test_cerberus_text_plain_json_is_validated_before_relabeling():
    c=client([Reply(body=b'{"aaData":[]}',**{'Content-Type':'text/plain'})])
    response=AdapterClient(c).post('https://feed.example/file/json/dir',data={})
    assert response.headers.get('Content-Type')=='application/json'
    c=client([Reply(body=b'<html>login</html>',**{'Content-Type':'text/html'})])
    response=AdapterClient(c).post('https://feed.example/file/json/dir',data={})
    assert response.headers.get('Content-Type')=='text/html'


def test_identity_provenance_and_original_format():
    key, blob, entry = refresh.branch_file('kt:kt', name(), gzip.compress(payload()), 'retailer')
    assert key == 'kt:kt|1|1'
    assert json.loads(gzip.decompress(blob))['rows'][0][5:] == [590, False]
    assert entry['identityStatus'] == 'verified' and len(entry['rawSha256']) == 64


def test_price_rows_keep_zero_and_ambiguous_evidence_out_of_a_release():
    for raw in (
        payload().replace(b'5.90', b'0.001'),
        payload().replace(b'<ItemPrice>5.90', b'<ItemPrice>4.90</ItemPrice><ItemPrice>5.90'),
        payload().replace(b'<StoreID>1', b'<StoreID>7</StoreID><StoreID>1'),
    ):
        with pytest.raises(refresh.UnusablePrices):
            refresh.branch_file('kt:kt', name(), raw, 'retailer')
    assert refresh.barcode('0000000000000') is False


@pytest.mark.parametrize('gln,sub,store', [('7290058289400',1,1),('5144744100002',2,1),('5144744100002',1,2)])
def test_cross_tenant_or_store_rejected(gln,sub,store):
    with pytest.raises(ValueError):
        refresh.branch_file('kt:kt', name(), payload(gln,sub,store), 'retailer')


@pytest.mark.parametrize('weighted,items', [('',True),('0',False),('1',True)])
def test_unknown_weight_empty_or_wrong_weight_unit_never_published(weighted,items):
    with pytest.raises(ValueError): refresh.branch_file('kt:kt', name(), payload(weighted=weighted,items=items), 'retailer')


@pytest.mark.parametrize('new,old,allowed', [
    (('2026-12-06','retailer'),('2026-12-07','archive'),False),
    (('2026-12-07','archive'),('2026-12-07','retailer'),False),
    (('2026-12-07','retailer'),('2026-12-07','archive'),True),
    (('2026-12-07','retailer'),('2026-12-07','retailer'),False),
    (('2026-12-08','archive'),('2026-12-07','retailer'),True)])
def test_no_age_regression_and_stable_priority(new,old,allowed):
    assert may_replace(dict(zip(('stamp','source'),old)),dict(zip(('stamp','source'),new))) is allowed


@pytest.mark.parametrize('raw', [b'<!DOCTYPE x><x/>', '<!DOCTYPE x><x/>'.encode('utf-16'), b'<!ENTITY x SYSTEM "file:///etc/passwd"><x/>'])
def test_dtd_rejected(raw):
    with pytest.raises(ValueError): unpack(raw)


def test_expansion_limit_and_corruption():
    with pytest.raises(ValueError): unpack(gzip.compress(b'a'*1000),limit=100)
    with pytest.raises((OSError,EOFError)): unpack(b'\x1f\x8bnot gzip')


@pytest.mark.parametrize('names', [['../a.xml'], ['a.xml','b.xml']])
def test_zip_ambiguity_and_traversal(names):
    stream=io.BytesIO()
    with zipfile.ZipFile(stream,'w') as z:
        for n in names: z.writestr(n,b'<Root/>')
    with pytest.raises(ValueError): unpack(stream.getvalue())


def test_zip_magic_under_gz_filename():
    stream=io.BytesIO()
    with zipfile.ZipFile(stream,'w') as z: z.writestr('a.xml',payload())
    assert unpack(stream.getvalue()) == payload()


class Reply(io.BytesIO):
    def __init__(self,status=200,body=b'{}',**headers):
        super().__init__(body)
        self.code=status
        self.headers=Message()
        for k,v in headers.items(): self.headers[k]=v


def client(replies,budget=None,*,hosts=('feed.example',)):
    c=SafeClient(set(hosts),budget or Budget(interval=0),retries=0,validate_dns=False)
    c.opener=Mock()
    c.opener.open.side_effect=replies
    return c


@pytest.mark.parametrize('status', [401,403,429])
def test_denial_opens_circuit_without_retry(status):
    c=client([Reply(status)])
    with pytest.raises(SourceError): c.get('https://feed.example/a')
    with pytest.raises(SourceError,match='circuit_open'): c.get('https://feed.example/b')
    assert c.opener.open.call_count == 1


@pytest.mark.parametrize('url', ['http://feed.example/a','https://127.0.0.1/a','https://feed.example:444/a','https://user:password@feed.example/a'])
def test_unsafe_urls_never_requested(url):
    c=client([])
    with pytest.raises(SourceError): c.get(url)
    c.opener.open.assert_not_called()


def test_redirect_rechecked_before_request():
    c=client([Reply(302,Location='https://127.0.0.1/secret')])
    with pytest.raises(SourceError): c.get('https://feed.example/a')
    assert c.opener.open.call_count == 1


def test_budget_accounts_for_redirects_and_bytes():
    c=client([Reply(302,Location='/b')],Budget(requests=1,interval=0))
    with pytest.raises(SourceError,match='request_budget'): c.get('https://feed.example/a')
    c=client([Reply(body=b'abcdefgh')],Budget(bytes_limit=4,interval=0))
    with pytest.raises(SourceError,match='byte_budget'): c.get('https://feed.example/a')


def test_response_size_stops_ignored_range():
    c=client([Reply(body=b'abcdef',**{'Content-Length':'6'})])
    with pytest.raises(SourceError,match='response_too_large'): c.get('https://feed.example/a',max_bytes=1)


def test_range_requires_immutable_etag_and_exact_content_range():
    c=client([Reply(206,b'a',**{'Content-Range':'bytes 0-0/3','ETag':'"v1"'}),
              Reply(206,b'abc',**{'Content-Range':'bytes 0-2/3','ETag':'"v2"'})])
    r=RangeReader(c,'https://feed.example/a')
    with pytest.raises(SourceError,match='range_changed'): r.readinto(bytearray(3))


def test_not_reached_and_url_redaction():
    row=observation('x','archive','https://feed.example/a?sig=secret#fragment')
    failure(row,'download',SourceError('rate_limited','feed.example',429))
    assert 'secret' not in json.dumps(row)
    assert row['stages']['identity']['blockedBy']=='download'


def test_carrefour_ambiguous_legacy_binding_rejected():
    raw=b'''<Root><ChainID>7290055700007</ChainID><SubChains><SubChain><SubChainID>1</SubChainID><Stores>
    <Store><StoreID>101</StoreID><StoreName>A (1234)</StoreName></Store>
    <Store><StoreID>102</StoreID><StoreName>B (1235)</StoreName></Store>
    </Stores></SubChain></SubChains></Root>'''
    assert not store_bindings(raw)


@pytest.mark.parametrize('remote_older',[False,True])
def test_refresh_retains_current_and_writes_observation(tmp_path,monkeypatch,remote_older):
    monkeypatch.setattr(refresh,'ROOT',tmp_path)
    key,blob,entry=refresh.branch_file('kt:kt',name(),payload(),'retailer')
    folder=tmp_path/'kt-kt';folder.mkdir()
    (folder/'1-1.gz').write_bytes(blob)
    (folder/'index.json').write_text(json.dumps({'stores':{key:entry},'aliases':{}}))
    c=Mock();c.budget=Budget()
    response=Mock(is_success=remote_older,status_code=200 if remote_older else 404)
    response.json.return_value={'stores':{key:{**entry,'stamp':'2020-01-01 00:00:00'}},'aliases':{}}
    c.get.return_value=response
    monkeypatch.setattr(refresh,'SafeClient',lambda *a,**k:c)
    monkeypatch.setattr(refresh,'discover',lambda *a,**k:(iter([(name(),'https://feed.example/a')]),None))
    refresh.run('kt:kt',True)
    assert (folder/'1-1.gz').read_bytes()==blob
    assert json.loads((folder/'index.json').read_text())['stores'][key]==entry
    rows=json.loads((folder/'observations.json').read_text())['observations']
    assert any(r.get('decision')=='retained_equal_or_newer' for r in rows)
