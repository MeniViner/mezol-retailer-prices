"""Focused regressions from the 2026-12-08 source coverage investigation."""
import gzip
import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import diagnose_collectors
import refresh
import retailer_sources
from collector_http import Budget, Response, SourceError
from collector_contract import observation
from retailer_fields import weight_declaration

WOLT = 'wolt:wolt'
GLN = '7290058249350'


def item(flag='<blsWeighted>0</blsWeighted>', quantity='200', unit='גרם', price='24.90', code='7290004131074'):
    # Synthetic product values; exact field spelling/layout observed in official Wolt XML.
    return f'''<Item><ItemCode>{code}</ItemCode><ItemType>1</ItemType><ItemName>Fixture package</ItemName>
    {flag}<Quantity>{quantity}</Quantity><UnitQty>{unit}</UnitQty><ItemPrice>{price}</ItemPrice></Item>'''


def raw(items=None, gln=GLN, store=26):
    return f'<Root><ChainID>{gln}</ChainID><SubChainID>0</SubChainID><StoreID>{store}</StoreID><Items>{item() if items is None else items}</Items></Root>'.encode()


def filename(day=None, gln=GLN):
    return f'PriceFull{gln}-000-026-{day or refresh.TODAY:%Y%m%d}-000039.gz'


def test_explicit_wolt_alias_preserves_price_identity_and_quantity():
    observed=observation(WOLT,"retailer")
    key, blob, entry=refresh.branch_file(WOLT,filename(),raw(),'retailer',observed=observed)
    row=json.loads(gzip.decompress(blob))['rows'][0]
    assert key=='wolt:wolt|0|26'
    assert row[0]=='7290004131074' and row[2:4]==[200.0,'גרם'] and row[5:]==[2490,False]
    assert entry['source']=='retailer' and entry['weightFieldAlias']=='blsWeighted'
    assert observed['weightDeclaration']=={'field':'blsWeighted','retailer':WOLT,'acceptedRows':1}


@pytest.mark.parametrize('chain',['kt:kt','citymarket:citymarket'])
def test_wolt_typo_is_not_assumed_for_another_retailer(chain):
    assert weight_declaration(chain,{'blsweighted':'0'})==('',False)


@pytest.mark.parametrize('flag', ['', '<blsWeighted/>', '<blsWeighted>unknown</blsWeighted>',
    '<bIsWeighted>0</bIsWeighted><blsWeighted>1</blsWeighted>',
    '<bIsWeighted>1</bIsWeighted><IsWeighted>0</IsWeighted>',
    '<bIsWeighted>0</bIsWeighted><blsWeighted/>'])
def test_missing_invalid_or_conflicting_weight_is_rejected(flag):
    with pytest.raises(refresh.UnusablePrices):
        refresh.branch_file(WOLT,filename(),raw(item(flag)),'retailer')


def test_concordant_flags_remain_valid():
    assert weight_declaration(WOLT,{'bisweighted':'false','blsweighted':'0'})==('0',True)


@pytest.mark.parametrize('flag', ['', '<bIsWeighted/>'])
def test_citymarket_existing_catalogue_confirmation_still_handles_missing_flag(flag):
    gln='7290000000003'
    _,blob,entry=refresh.branch_file('citymarket:citymarket',filename(gln=gln),
        raw(item(flag),gln=gln),'retailer',known_packs={'7290004131074'})
    assert entry['weightFromCatalogue'] is True
    assert json.loads(gzip.decompress(blob))['rows'][0][6] is False
    assert 'weightFieldAlias' not in entry


def test_weighted_price_needs_the_existing_explicit_kg_basis():
    with pytest.raises(refresh.UnusablePrices):
        refresh.branch_file(WOLT,filename(),raw(item('<blsWeighted>1</blsWeighted>',quantity='1000')),'retailer')
    key,blob,_=refresh.branch_file(WOLT,filename(),raw(item('<blsWeighted>1</blsWeighted>',quantity='1',unit='קילוגרם')),'retailer')
    row=json.loads(gzip.decompress(blob))['rows'][0]
    assert row[0].startswith(GLN+'-') and row[6] is True


@pytest.mark.parametrize('gln,store',[('5144744100002',26),(GLN,27)])
def test_alias_never_relaxes_retailer_or_store_identity(gln,store):
    with pytest.raises(ValueError): refresh.branch_file(WOLT,filename(),raw(gln=gln,store=store),'retailer')


def test_alias_counts_only_surviving_nonconflicting_rows():
    items=item(price='5')+item(price='6')+item(code='7290004127329')
    obs=observation(WOLT,"retailer");_,blob,entry=refresh.branch_file(WOLT,filename(),raw(items),'retailer',observed=obs)
    assert len(json.loads(gzip.decompress(blob))['rows'])==entry['count']==1
    assert obs['weightDeclaration']['acceptedRows']==1


@pytest.mark.parametrize('refs,expected',[
    ([], 'candidates=0'),
    ([('PriceFull'+GLN+'-000-026-20200101-000000.gz','https://wm-gateway.wolt.com/a')], 'stale=1'),
    ([('PriceFull-bad.gz','https://wm-gateway.wolt.com/a')], 'invalid_filename=1'),
    ([(filename(gln='5144744100002'),'https://wm-gateway.wolt.com/a')], 'wrong_gln=1')])
def test_empty_discovery_reports_the_precise_filter_boundary(monkeypatch,refs,expected):
    adapter=Mock()
    adapter.iter_files.return_value=[SimpleNamespace(name=n,url=u) for n,u in refs]
    monkeypatch.setattr(retailer_sources,'get_adapter',lambda *a,**k:adapter)
    found,_=retailer_sources.discover(WOLT,Mock(),refresh.TODAY)
    with pytest.raises(SourceError,match=expected) as error: list(found)
    assert error.value.code=='no_eligible_pricefull'


@pytest.mark.parametrize('outcome',['accepted','unknown_weight','empty_listing','older_file'])
def test_collection_preserves_backup_or_accepts_only_valid_newer_alias(tmp_path,monkeypatch,outcome):
    old_day=refresh.TODAY-timedelta(days=1)
    key,blob,entry=refresh.branch_file(WOLT,filename(old_day),raw(item('<bIsWeighted>0</bIsWeighted>')),'archive')
    folder=tmp_path/'wolt-wolt';folder.mkdir()
    shard=folder/'0-26.gz';shard.write_bytes(blob)
    index=folder/'index.json';index.write_text(json.dumps({'stores':{key:entry},'aliases':{}}))
    new_name=filename(old_day-timedelta(days=1)) if outcome=='older_file' else filename()
    data=raw(item('')) if outcome=='unknown_weight' else raw()
    c=Mock();c.get.return_value=Response('https://wm-gateway.wolt.com/a',200,{},data)
    monkeypatch.setattr(refresh,'SafeClient',lambda *a,**k:c)
    def discover(*args):
        if outcome=='empty_listing': raise SourceError('no_eligible_pricefull','fixture: candidates=0')
        return iter([(new_name,'https://wm-gateway.wolt.com/a')]),None
    monkeypatch.setattr(refresh,'discover',discover)
    refresh.run(WOLT,True,root=tmp_path,prepared=True)
    result=json.loads(index.read_text())['stores'][key]
    observations=json.loads((folder/'observations.json').read_text())['observations']
    if outcome=='accepted':
        assert result['source']=='retailer' and result['weightFieldAlias']=='blsWeighted'
        assert result['stamp']>entry['stamp'] and any(r.get('decision')=='accepted' for r in observations)
    else:
        assert result==entry and shard.read_bytes()==blob
        assert all(r.get('decision')!='accepted' for r in observations)


def test_blocked_probe_retains_source_time_and_separate_completion(monkeypatch):
    c=Mock();c.get.return_value=Response('https://wm-gateway.wolt.com/a',200,{},raw(item('')))
    monkeypatch.setattr(diagnose_collectors,'SafeClient',lambda *a,**k:c)
    monkeypatch.setattr(retailer_sources,'discover',lambda *a,**k:(iter([(filename(),'https://wm-gateway.wolt.com/a')]),None))
    result=diagnose_collectors.probe(WOLT,Budget(),True,timeout=12)
    assert result['publication']['status']=='blocked'
    assert datetime.fromisoformat(result['sourceEffectiveAt']).tzinfo is not None
    assert result['completedAt'] and result['durationSeconds']>=0
    assert result['stages']['identity']['status']=='ok'


def test_eligible_probe_keeps_timezone_and_weight_provenance(monkeypatch):
    c=Mock();c.get.return_value=Response('https://wm-gateway.wolt.com/a',200,{},raw())
    monkeypatch.setattr(diagnose_collectors,'SafeClient',lambda *a,**k:c)
    monkeypatch.setattr(retailer_sources,'discover',lambda *a,**k:(iter([(filename(),'https://wm-gateway.wolt.com/a')]),None))
    result=diagnose_collectors.probe(WOLT,Budget(),True,timeout=12)
    assert result['publication']=={'status':'eligible','rows':1}
    assert datetime.fromisoformat(result['sourceEffectiveAt']).tzinfo is not None
    assert result['weightDeclaration']['acceptedRows']==1


def test_probe_reports_invalid_xml_at_parsing_boundary(monkeypatch):
    c=Mock();c.get.return_value=Response('https://wm-gateway.wolt.com/a',200,{},b'<Root>')
    monkeypatch.setattr(diagnose_collectors,'SafeClient',lambda *a,**k:c)
    monkeypatch.setattr(retailer_sources,'discover',lambda *a,**k:(iter([(filename(),'https://wm-gateway.wolt.com/a')]),None))
    result=diagnose_collectors.probe(WOLT,Budget(),True)
    assert result['stages']['parsing']['status']=='failed'
    assert result['stages']['identity']['status']=='not_reached'
    assert result['stages']['identity']['blockedBy']=='parsing'
