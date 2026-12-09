import copy
from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import audit
from audit_identity import reconcile, normalize_key

NOW=datetime(2026,12,7,12,tzinfo=timezone.utc)
KEY='test:chain|1|1'
GLN='7290027600007'

def fixture():
    row={'gln':GLN,'stamp':'2026-12-07 10:00:00','count':1,'file':'PriceFull.gz','source':'retailer','sha256':'a'*64,'checkedAt':'2026-12-07T11:00:00Z'}
    docs={'chains.json':{'test:chain':{}},'test-chain/index.json':{'stores':{KEY:row}},
          'national-directory.json':{'stores':{KEY:['Chain','Store','Road 1','Town',1,'1','',GLN,False]}}}
    return docs

class AuditTests(unittest.TestCase):
    def run_audit(self,docs=None,**kwargs):
        return audit.audit(docs or fixture(),[],NOW,**kwargs)
    def test_freshness_boundaries_and_unknown(self):
        for age,status in [(24,'fresh'),(24.001,'aging'),(48,'aging'),(48.001,'stale'),(-1,'future')]:
            from datetime import timedelta
            self.assertEqual(audit.freshness((NOW-timedelta(hours=age)).isoformat(),NOW)['status'],status)
        for value in [None,'','nope','2026-12-07','2026-12-07T10:00:00']:
            self.assertEqual(audit.freshness(value,NOW)['status'],'unknown')
        self.assertIsNone(audit.stamp('2026-10-25 01:30:00',True))
        self.assertEqual(audit.stamp('2026-12-07 10:00:00',True).hour,8)
    def test_invalid_thresholds(self):
        with self.assertRaises(ValueError):self.run_audit(fresh_hours=48,stale_hours=24)
    def test_never_invent_fetch_success_from_manifest(self):
        row=self.run_audit()['health.json']['stores'][KEY]
        for field in ['fetched_at','last_any_success_at','last_direct_success_at','retained']:
            self.assertIsNone(row[field])
        self.assertEqual(row['availability'],'indexed_unverified')
    def test_missing_index_not_empty_success(self):
        docs=fixture();del docs['test-chain/index.json']
        report=self.run_audit(docs)
        self.assertEqual(report['health.json']['status'],'failed')
        self.assertEqual(report['coverage.json']['sources']['test:chain']['index_status'],'missing')
        self.assertEqual(report['coverage.json']['directory_without_exact_price'],[KEY])
    def test_malformed_rows_accounted(self):
        docs=fixture();docs['test-chain/index.json']['stores'][KEY]=None
        r=self.run_audit(docs)
        self.assertEqual(r['health.json']['stores'][KEY]['availability'],'invalid')
        self.assertEqual(r['coverage.json']['summary']['published_entries'],1)
    def test_duplicate_json_and_nan_rejected(self):
        for text in ['{"x":1,"x":2}','{"x":NaN}']:
            with self.assertRaises(ValueError):audit.strict_json(text)
    def test_no_fuzzy_merge(self):
        docs=fixture();another='test:chain|2|1'
        docs['national-directory.json']['stores'][another]=docs['national-directory.json']['stores'][KEY]
        r=self.run_audit(docs)['identity-registry.json']
        self.assertNotEqual(r['stores'][KEY]['canonical_id'],r['stores'][another]['canonical_id'])
        self.assertEqual(len(r['duplicate_address_candidates']),1)
    def test_same_gln_cross_tenant_collision(self):
        other='other:chain|1|1'
        registry,collisions,_,_=reconcile({KEY:{'gln':GLN},other:{'gln':GLN}},{},{},{})
        self.assertEqual(len(collisions),1)
        for row in registry.values():
            self.assertEqual(row['identity_status'],'ambiguous');self.assertIsNone(row['canonical_id'])
    def test_zero_padded_key_collision(self):
        other='test:chain|01|001'
        self.assertEqual(normalize_key(other),KEY)
        registry,collisions,_,_=reconcile({KEY:{'gln':GLN},other:{'gln':GLN}},{},{},{})
        self.assertTrue(collisions);self.assertIsNone(registry[KEY]['canonical_id'])
    def test_conflicting_gln(self):
        r,_,_,_=reconcile({KEY:{'gln':GLN}},{KEY:{'gln':'7290058289400'}},{},{})
        self.assertIn('gln_conflict',r[KEY]['issues'])
    def test_alias_claim_not_automatically_merged(self):
        key='test:chain|2|1'
        _,_,aliases,_=reconcile({KEY:{'gln':GLN}},{key:{'gln':GLN}},{},{key:{'target':KEY}})
        self.assertEqual(aliases[key]['status'],'unverified')
    def test_alias_cycles_cross_source_shadow_missing(self):
        other='test:chain|2|1'
        aliases={KEY:{'target':other},other:{'target':KEY},'other:chain|3|1':{'target':KEY},'test:chain|5|1':{'target':'test:chain|6|1'}}
        _,_,results,_=reconcile({KEY:{'gln':GLN}}, {},{},aliases)
        self.assertTrue(all(x['status']=='rejected' for x in results.values()))
    def test_verified_alias_uses_official_canonical_identity(self):
        key='test:chain|2|1'
        official={key:{'gln':GLN,'name':'A Store','address':'Road 1'}}
        registry,_,aliases,_=reconcile({KEY:{'gln':GLN}}, {},official,{key:{'target':KEY,'name':'A Store','address':'Road 1'}})
        self.assertEqual(aliases[key]['status'],'verified')
        self.assertEqual(registry[KEY]['canonical_id'],registry[key]['canonical_id'])
        self.assertTrue(registry[KEY]['canonical_id'].endswith(':2:1'))
        official['test:chain|3|1']=dict(official[key])
        _,_,aliases,_=reconcile({KEY:{'gln':GLN}}, {},official,{key:{'target':KEY,'name':'A Store','address':'Road 1'}})
        self.assertEqual(aliases[key]['status'],'unverified')
    def test_old_success_does_not_claim_current_fetched_time(self):
        event={'store_key':KEY,'gln':GLN,'provider':'retailer','outcome':'success','observed_at':'2026-12-07T11:00:00Z','fetched_at':'2026-12-07T10:59:00Z','sha256':'b'*64,'download_ok':True,'parse_ok':True,'identity_ok':True,'retained':False}
        r=self.run_audit(observations={'schema_version':'1.0.0','events':[event]})['health.json']['stores'][KEY]
        self.assertIsNone(r['fetched_at']);self.assertIsNone(r['retained'])
        self.assertEqual(r['last_direct_success_at'],'2026-12-07T10:59:00+00:00')
    def test_invalid_observation_document(self):
        with self.assertRaises(ValueError):self.run_audit(observations={'events':[]})
    def test_invalid_key_does_not_crash(self):
        docs=fixture();docs['test-chain/index.json']['stores']['../../bad']=copy.deepcopy(docs['test-chain/index.json']['stores'][KEY])
        r=self.run_audit(docs)
        self.assertEqual(len(r['health.json']['stores']),2)
        self.assertEqual(r['health.json']['stores']['../../bad']['availability'],'invalid')
    def test_explicit_retained_and_success_dimensions(self):
        event={'store_key':KEY,'gln':GLN,'provider':'archive','outcome':'success','observed_at':'2026-12-07T11:00:00Z','fetched_at':'2026-12-07T10:59:00Z','sha256':'a'*64,'download_ok':True,'parse_ok':True,'identity_ok':True,'retained':False}
        failure=dict(event,outcome='failure',observed_at='2026-12-07T11:30:00Z',fetched_at=None,retained=True)
        r=self.run_audit(observations={'schema_version':'1.0.0','events':[event,failure]})['health.json']['stores'][KEY]
        self.assertTrue(r['retained']);self.assertIsNone(r['last_direct_success_at'])
        self.assertEqual(r['last_any_success_at'],'2026-12-07T10:59:00+00:00')
    def test_invalid_observation_not_success(self):
        event={'store_key':KEY,'gln':GLN,'provider':'retailer','outcome':'success','observed_at':'2026-12-07T11:00:00Z','fetched_at':None,'sha256':'a'*64}
        r=self.run_audit(observations={'schema_version':'1.0.0','events':[event]})['health.json']['stores'][KEY]
        self.assertIsNone(r['last_any_success_at']);self.assertTrue(r['observation_errors'])
    def test_shards_valid_corrupt_missing_wrong_identity_count(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);folder=root/'test-chain';folder.mkdir();path=folder/'1-1.gz'
            entry=fixture()['test-chain/index.json']['stores'][KEY]
            bundle={k:entry[k] for k in ('gln','stamp','file')} | {'key':KEY,'rows':[['7290000000000','Product',1,'יחידה','Maker',123,False]]}
            raw=gzip.compress(audit.encoded(bundle));path.write_bytes(raw);entry['sha256']=hashlib.sha256(raw).hexdigest()
            self.assertEqual(audit.verify_shard(root,KEY,entry)['availability'],'verified')
            entry['count']=2;self.assertEqual(audit.verify_shard(root,KEY,entry)['error'],'shard_count_mismatch')
            entry['count']=1;entry['gln']='other';self.assertEqual(audit.verify_shard(root,KEY,entry)['error'],'shard_identity_mismatch')
            path.write_bytes(b'corrupt');self.assertEqual(audit.verify_shard(root,KEY,entry)['error'],'shard_digest_mismatch')
            path.unlink();self.assertEqual(audit.verify_shard(root,KEY,entry)['availability'],'missing')
    def test_output_budget_and_replay(self):
        reports=self.run_audit()
        self.assertEqual(audit.encoded(reports),audit.encoded(self.run_audit()))
        with tempfile.TemporaryDirectory() as temp:
            with self.assertRaises(ValueError):audit.write_reports(Path(temp),reports,max_bytes=100)
            self.assertFalse(list(Path(temp).iterdir()))
    def test_schema_validation(self):
        import jsonschema
        for name,report in self.run_audit().items():
            schema=json.loads((Path('schemas/v1')/(name.removesuffix('.json')+'.schema.json')).read_text())
            jsonschema.Draft202012Validator(schema,format_checker=jsonschema.FormatChecker()).validate(report)
    def test_nested_output_budget_cannot_hide_same_basename(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'nested').mkdir();(root/'nested/health.json').write_text('x'*1000)
            with self.assertRaises(ValueError):audit.write_reports(root,{'health.json':{}},max_bytes=1000)
    def test_empty_configured_source_is_degraded(self):
        docs=fixture();docs['chains.json']['empty:chain']={};docs['empty-chain/index.json']={'stores':{}}
        self.assertTrue(any(e['code']=='empty_index' for e in self.run_audit(docs)['run-report.json']['errors']))
    def test_observation_gln_conflict(self):
        event={'store_key':KEY,'gln':'7290058289400','provider':'retailer','outcome':'success','observed_at':'2026-12-07T11:00:00Z','fetched_at':'2026-12-07T10:59:00Z','sha256':'a'*64,'download_ok':True,'parse_ok':True,'identity_ok':True,'retained':False}
        row=self.run_audit(observations={'schema_version':'1.0.0','events':[event]})['health.json']['stores'][KEY]
        self.assertIsNone(row['last_direct_success_at']);self.assertIn('observation_gln_conflict',row['observation_errors'])
    def test_cli_verification_reuse_and_replay_reject_changed_indexes(self):
        import subprocess, sys, shutil
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);snapshot=root/'snapshot';snapshot.mkdir()
            docs=fixture();entry=docs['test-chain/index.json']['stores'][KEY]
            bundle={k:entry[k] for k in ('gln','stamp','file')} | {'key':KEY,'rows':[['7290000000000','Product',1,'unit','Maker',123,False]]}
            blob=gzip.compress(audit.encoded(bundle));entry['sha256']=hashlib.sha256(blob).hexdigest()
            inputs=[]
            for name,doc in docs.items():
                raw=audit.encoded(doc);path=snapshot/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
                inputs.append({'path':name,'status':'available','sha256':hashlib.sha256(raw).hexdigest()})
            (snapshot/'snapshot.json').write_bytes(audit.encoded({'inputs':inputs}))
            (snapshot/'test-chain/1-1.gz').write_bytes(blob)
            def command(output,*flags):
                return subprocess.run([sys.executable,'audit.py','--snapshot',str(snapshot),'--output',str(output),'--as-of',NOW.isoformat(),*flags],capture_output=True,text=True)
            first=root/'first';result=command(first,'--verify-shards','local');self.assertEqual(result.returncode,0,result.stderr)
            (snapshot/'test-chain/1-1.gz').unlink()
            second=root/'second';result=command(second,'--verify-shards','local','--reuse-verified',str(first),'--reuse-snapshot',str(snapshot))
            self.assertEqual(result.returncode,0,result.stderr)
            report=json.loads((second/'run-report.json').read_bytes());self.assertEqual(report['measurement']['reused_verified_shards'],1)
            replay=root/'replay';result=command(replay,'--verification-report',str(second/'run-report.json'));self.assertEqual(result.returncode,0,result.stderr)
            self.assertEqual(json.loads((replay/'health.json').read_bytes())['stores'][KEY]['availability'],'verified')
            entry['count']=2;raw=audit.encoded(docs['test-chain/index.json']);(snapshot/'test-chain/index.json').write_bytes(raw)
            next(i for i in inputs if i['path']=='test-chain/index.json')['sha256']=hashlib.sha256(raw).hexdigest()
            (snapshot/'snapshot.json').write_bytes(audit.encoded({'inputs':inputs}))
            result=command(root/'bad','--verification-report',str(second/'run-report.json'))
            self.assertNotEqual(result.returncode,0);self.assertIn('verification_report_index_mismatch',result.stderr)
    def test_source_observation_example_schema(self):
        import jsonschema
        schema=json.loads(Path('schemas/v1/observations.schema.json').read_text())
        example=json.loads(Path('docs/audit/observations.example.json').read_text())
        jsonschema.Draft202012Validator(schema,format_checker=jsonschema.FormatChecker()).validate(example)
    def test_snapshot_hash_and_duplicate_keys(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'chains.json').write_text('{}')
            (root/'snapshot.json').write_text(json.dumps({'inputs':[{'path':'chains.json','status':'available','sha256':'0'*64}]}))
            docs,inputs,errors=audit.load_inputs(root)
            self.assertFalse(docs);self.assertEqual(inputs[0]['status'],'invalid');self.assertTrue(errors)

if __name__=='__main__':unittest.main()
