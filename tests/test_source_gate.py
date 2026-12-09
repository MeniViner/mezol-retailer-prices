"""No connections to retailers. Fixtures are never operator evidence."""
from datetime import datetime, timedelta, timezone
import gzip
from hashlib import sha256
from unittest.mock import Mock

import pytest

from audit import audit
from audit_collect import encoded
from audit_identity import gln_checksum, reconcile
from collector_http import Budget, SourceError
from observation_bridge import event
import refresh
from source_gate import assess, observations
import source_recovery as recovery
from test_collectors import Reply, name, payload

SOURCE = 'bina:goodpharm'
KEY = SOURCE+'|0|970'
GLN = '7290058197699'
NOW = datetime(2026, 12, 9, 8, tzinfo=timezone.utc)


def review(root, *, now=NOW, source=SOURCE, gln=GLN):
    directory = root/'operator'
    folder = directory/'proofs'
    folder.mkdir(parents=True)
    def record(body):
        proof = sha256(body).hexdigest()
        (folder/proof).write_bytes(body)
        return {'authority':'fixture authority', 'reviewer':'fixture reviewer', 'reference':'test',
                'valid_from':(now-timedelta(days=3)).isoformat(), 'valid_until':(now+timedelta(days=2)).isoformat(),
                'decision':'approved', 'proof_sha256':proof, 'reviewed_at':now.isoformat()}
    result = {'schema_version':1,
              'inventory':dict(record(b'fixture-inventory'), as_of=now.isoformat(), complete=True,
                               stores={KEY:{'physical_id':'test-site', 'status':'open_physical','gln':gln}}),
              'grants':{source:dict(record(b'fixture-grant'), provider='retailer', source_id=source,
                                    gln=gln, stores='all_stores', uses=['display', 'cache', 'collect', 'redistribute'])}}
    (directory/'review.json').write_bytes(encoded(result))
    return directory, result


def snapshot(root, key=KEY, alias=None):
    snapshot = root/'snapshot'
    folder = snapshot/'bina-goodpharm'
    folder.mkdir(parents=True)
    row = {'gln':GLN, 'stamp':'2026-12-09 09:00:00', 'file':'PriceFull7290058197699-000-970-20261209-090000.GZ'}
    body = gzip.compress(encoded(dict(row, key=key, rows=[['gtin','Fixture',1,'pack','maker',900,False]])))
    (folder/'0-970.gz').write_bytes(body)
    entry = dict(row, source='retailer', count=1, sha256=sha256(body).hexdigest())
    official = {'source_id':SOURCE, 'gln':GLN,'status':'available','source_sha256':'f'*64,'observed_at':NOW.isoformat(),
                'stores':[{'sub_chain_id':'1' if alias else '0', 'store_id':'970', 'name':'Store', 'address':'Street 1'}]}
    docs = {'chains.json':{SOURCE:{'expected_gln':GLN}},
            'national-directory.json':{'stores':{(alias or key):['chain','Store','Street 1','City',1,1,'',GLN,False]}},
            'official-stores.json':{SOURCE:official},
            'bina-goodpharm/index.json':{'stores':{key:entry},
                                       'aliases':{alias:{'target':key,'name':'Store','address':'Street 1'}} if alias else {}}}
    inputs = []
    for path, doc in docs.items():
        data = encoded(doc)
        (snapshot/path).write_bytes(data)
        inputs.append({'path':path, 'sha256':sha256(data).hexdigest(), 'status':'available','observed_at':NOW.isoformat()})
    (snapshot/'snapshot.json').write_bytes(encoded({'schema_version':'1.0.0','inputs':inputs}))
    events = []
    for i in (1, 0):
        when = NOW-timedelta(days=i)
        previous = dict(entry, sha256='d'*64, stamp='2026-12-08 09:00:00') if i else entry
        events.append(event(key, previous, str(i), when, fetched=when.isoformat(), retained=False))
    return snapshot, events


@pytest.mark.parametrize('missing', ['unknown', 'N/A', ' --- ', '0', 'ללא כתובת', None])
def test_same_placeholder_never_proves_an_alias(missing):
    other = SOURCE+'|1|970'
    row = {'name':'Known', 'address':missing, 'gln':GLN}
    registry, _, aliases, _ = reconcile({KEY:{'gln':GLN}}, {}, {other:row}, {other:dict(row,target=KEY)})
    assert aliases[other]['status'] == 'unverified'
    assert aliases[other]['reason'] == 'missing_official_name_or_address'
    assert registry[KEY]['canonical_id'] != registry[other]['canonical_id']
    assert 'address' in registry[other]['missing_metadata']


def test_alias_provenance_rejects_foreign_manifest_and_placeholder_gln():
    other = 'fixture:other'
    docs = {'chains.json':{SOURCE:{}, other:{}}, 'national-directory.json':{'stores':{}},
            'fixture-other/index.json':{'stores':{}, 'aliases':{KEY:{'target':SOURCE+'|1|970'}}}}
    report = audit(docs, [], NOW)
    assert report['identity-registry.json']['aliases'] == {}
    assert any(e['code']=='foreign_alias_claim' for e in report['run-report.json']['errors'])
    assert not gln_checksum('0'*13)


def test_exact_store_and_verified_alias_use_only_selected_price_key(tmp_path):
    alias = SOURCE+'|1|970'
    snap, events = snapshot(tmp_path, alias=alias)
    private, review_doc = review(tmp_path)
    rows = review_doc['inventory']['stores']
    rows[alias] = rows.pop(KEY)
    (private/'review.json').write_bytes(encoded(review_doc))
    (tmp_path/'events.json').write_bytes(encoded({'schema_version':'1.0.0','events':events}))
    result = assess(snap, [alias], NOW, review_dir=private, events=observations(tmp_path/'events.json'))
    assert result['passed'] and result['cohort_denominator']==1
    assert result['stores'][0]['price_key']==KEY and result['stores'][0]['direct_days']==2
    assert result['national_physical_denominator'] is None
    assert not assess(snap, [KEY], NOW, review_dir=private, events=events)['passed']


@pytest.mark.parametrize('defect', ['no_review','missing_file','wrong_proof','revoked','expired','wrong_source','no_cache',
                                    'future_review','unknown_physical','wrong_gln','no_shard','bad_snapshot','late_clock',
                                    'same_day','duplicate_run','future_fetch','stale_current','retained','archive',
                                    'newer_failure','wrong_hash','bad_time','missing_observations','wrong_store','wrong_grant_scope','future_effective_date','stale_grant'])
def test_gate_rejects_partial_or_stale_evidence(tmp_path, defect):
    snap, events = snapshot(tmp_path)
    directory, doc = review(tmp_path)
    assert assess(snap, [KEY], NOW, review_dir=directory, events=events)['passed']
    grant = doc['grants'][SOURCE]
    last = events[-1]
    if defect == 'no_review': directory=None
    if defect == 'missing_file': (directory/'proofs'/grant['proof_sha256']).unlink()
    if defect == 'wrong_proof': (directory/'proofs'/grant['proof_sha256']).write_bytes(b'changed')
    if defect == 'revoked': grant['decision']='withdrawn'
    if defect == 'expired': grant['valid_until']=NOW.isoformat()
    if defect == 'wrong_source': grant['source_id']='fixture:other'
    if defect == 'no_cache': grant['uses'].remove('cache')
    if defect == 'future_review': grant['reviewed_at']=(NOW+timedelta(minutes=1)).isoformat()
    if defect == 'unknown_physical': doc['inventory']['stores'][KEY]['status']='unknown'
    if defect == 'wrong_gln': doc['inventory']['stores'][KEY]['gln']='0'*13
    if defect == 'no_shard': (snap/'bina-goodpharm/0-970.gz').unlink()
    if defect == 'bad_snapshot': (snap/'national-directory.json').write_bytes(b'{}')
    if defect == 'same_day': events[0].update(fetched_at=NOW.isoformat(),observed_at=NOW.isoformat())
    if defect == 'duplicate_run': last['run_id']=events[0]['run_id']
    if defect == 'future_fetch': last['fetched_at']=(NOW+timedelta(seconds=1)).isoformat()
    if defect == 'stale_current': last['source_timestamp']=events[0]['source_timestamp']
    if defect == 'retained': last['retained']=True
    if defect == 'archive': last['provider']='archive'
    if defect == 'newer_failure': events.append(dict(last,outcome='failure',fetched_at=None))
    if defect == 'wrong_hash': last['sha256']='0'*64
    if defect == 'bad_time': last['fetched_at']=''
    if defect == 'missing_observations': events=[]
    if defect == 'future_effective_date': last['source_timestamp'] = (NOW+timedelta(minutes=1)).isoformat()
    if defect == 'wrong_grant_scope': grant['stores']=[SOURCE+'|0|971']
    if defect == 'stale_grant': grant['valid_from']=(NOW-timedelta(hours=1)).isoformat()
    if defect == 'wrong_store': last['store_key']=SOURCE+'|0|999'
    if directory: (directory/'review.json').write_bytes(encoded(doc))
    evaluated = NOW + timedelta(days=1) if defect=='late_clock' else NOW
    result = assess(snap, [KEY], evaluated, review_dir=directory, events=events)
    assert not result['passed'], result


def test_probe_retries_one_exact_branch_with_reviewed_provenance(tmp_path,monkeypatch):
    store = 'kt:kt|1|1'
    client = Mock()
    client.get.return_value.raise_for_status.return_value.content = payload()
    factory = Mock(return_value=client)
    monkeypatch.setattr(recovery, 'LimitedClient', factory)
    monkeypatch.setattr(recovery, 'discover', lambda *args: ([(name(store=2),'https://other.invalid'),(name(),'https://chosen.invalid')], None))
    directory, doc = review(tmp_path, now=datetime.now(timezone.utc), source='kt:kt', gln='5144744100002')
    result = recovery.retry(store, refresh.TODAY, directory)
    assert result['status']=='sample_eligible' and not result['published']
    client.get.assert_called_once_with('https://chosen.invalid')
    assert factory.call_args.kwargs['retries']==0
    doc['grants']['kt:kt']['decision']='withdrawn'
    (directory/'review.json').write_bytes(encoded(doc))
    with pytest.raises(ValueError, match='collection_not_approved'):
        recovery.retry(store, refresh.TODAY, directory)
    assert factory.call_count==1


def test_recovery_stops_on_missing_and_ambiguous_candidates():
    for refs, code in [([(name(store=2),'other')],'no_exact_pricefull'),
                       ([(name(),'first'),(name(),'second')],'ambiguous_source_revision')]:
        with pytest.raises(SourceError, match=code):
            recovery.exact_file(refs, 'kt:kt|1|1', refresh.TODAY)


def test_recovery_session_charges_partial_bytes_and_stops():
    budget = Budget(requests=2, per_domain=2, bytes_limit=9, interval=0)
    client = recovery.LimitedClient({'feed.example'},budget,retries=0,validate_dns=False)
    client.opener=Mock()
    client.opener.open.side_effect=[Reply(200,body=b'1234567890')]
    with pytest.raises(SourceError, match='response_too_large'):
        client.get('https://feed.example/file')
    assert budget.bytes == 9
    with pytest.raises(SourceError, match='byte_budget'):
        client.get('https://feed.example/next')
    assert client.opener.open.call_count == 1


def test_diagnosis_separates_the_six_failures_without_returning_urls():
    rows = []
    for key, failure in zip(sorted(recovery.SOURCES), ['no_eligible_pricefull','missing_weight_semantics',
            'empty_or_unusable_items','no_eligible_pricefull','transport','transport']):
        rows.append({'chain':key,'source':'retailer','completedAt':NOW.isoformat(),
                     'url':'private','stages':{'listing':{'status':'failed','code':failure}}})
    result = recovery.diagnostics([rows])
    assert len(result['six_sources'])==6 and result['requests_sent']==0 and 'private' not in str(result)
    assert result['six_sources']['kt:kt']['action']=='require_nonempty_valid_replacement'


def test_staged_release_uses_bound_observations_and_never_falls_back_to_snapshot(tmp_path):
    import json
    import shutil
    snap, events = snapshot(tmp_path)
    directory, _ = review(tmp_path)
    target = tmp_path/'private-candidate'
    shutil.copytree(snap/'bina-goodpharm', target/'bina-goodpharm')
    index = target/'bina-goodpharm/index.json'
    indexes = {SOURCE:sha256(index.read_bytes()).hexdigest()}
    data = encoded({'schema_version':'1.0.0','events':events})
    (target/'observations.json').write_bytes(data)
    manifest = {'schema':1, 'created_at':NOW.isoformat(), 'indexes':indexes, 'run_id':'0',
                'revision':sha256(json.dumps(indexes, sort_keys=True).encode()).hexdigest(),
                'observations_sha256':sha256(data).hexdigest()}
    def check():
        (target/'publication.json').write_bytes(encoded(manifest))
        return assess(snap, [KEY], NOW, review_dir=directory, candidate=target)
    assert check()['passed'] and check()['candidate_revision']==manifest['revision']
    manifest['run_id']='different-run'
    assert not check()['passed']
    manifest['run_id']='0'
    (target/'bina-goodpharm/0-970.gz').unlink()
    assert not check()['passed']
    (target/'observations.json').write_bytes(b'{}')
    with pytest.raises(ValueError,match='candidate_observation_mismatch'):
        check()
    index.write_bytes(b'{}')
    with pytest.raises(ValueError,match='candidate_index_mismatch'):
        check()
