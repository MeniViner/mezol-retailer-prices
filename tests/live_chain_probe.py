import argparse,json,time,gzip
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from datetime import datetime,timezone
from xml.etree import ElementTree
from collector_http import SafeClient,Budget
from collector_contract import observation,success,fingerprint
from retailer_sources import discover,hosts_for
from refresh import CHAINS,TODAY,branch_file,location
from audit_collect import official_one
from audit import audit,verify_shard,write_reports
from observation_bridge import bridge
from serving.sources import Sources
from serving.build import build
from serving.query import Engine,ReleaseReader
from object_storage.__main__ import repository,release_files
from collector_payload import unpack
from object_storage.forecast import forecast
from object_storage.releases import encode
from serving.benchmark import measure_serving


def independent_price_cents(data, code):
    root = ElementTree.fromstring(unpack(data))
    matches = []
    for item in root.iter():
        if item.tag.rsplit('}', 1)[-1].casefold() != 'item':
            continue
        fields = {child.tag.rsplit('}', 1)[-1].casefold(): (child.text or '').strip() for child in item}
        if fields.get('itemcode') == code:
            matches.append(Decimal(fields['itemprice']) * 100)
    if len(matches) != 1 or matches[0] != matches[0].to_integral_value():
        raise AssertionError('The XML reference is ambiguous or has a fractional cent')
    return int(matches[0])


def local_profile(repo, request, expected, *, total_bytes, object_count):
    timing, reply = measure_serving(None, request, expected, repeat=9, repo=repo)
    engine = Engine(ReleaseReader(repo))
    assert engine.execute(request) == reply
    def serve(_):
        started = time.perf_counter()
        assert engine.execute(request) == reply
        return (time.perf_counter() - started) * 1000
    started, cpu = time.perf_counter(), time.process_time()
    with ThreadPoolExecutor(8) as workers:
        samples = sorted(workers.map(serve, range(64)))
    wall = time.perf_counter() - started
    cpu = time.process_time() - cpu
    return {
        'method': 'Local POSIX D. Nine cold engine opens and nine warm queries. '
                  'Burst shares one pinned, warmed Engine across eight threads.',
        'request_bytes': len(encode(request)), 'timing': timing,
        'burst': {'attempted': len(samples), 'verified': len(samples), 'workers': 8,
                  'service_p95_ms': round(samples[60], 3), 'wall_ms': round(wall * 1000, 3),
                  'process_cpu_ms': round(cpu * 1000, 3)},
        'r2_scenarios': {str(users): forecast(total_bytes, object_count, 16, 20, 2, users,
                                               timing['cold_gets'], 100)
                         for users in (100, 1000, 10000)},
        'cost_assumptions': 'One-store sample, 16 retained versions, hypothetical 20% changed, two runs/day, '
                            'one cold user query/day, no cache hits assumed; excludes compute and account storage.',
    }


parser=argparse.ArgumentParser(description='Bounded live Good Pharm source-to-local-serving check; never deploys')
parser.add_argument('output',type=Path,help='New scratch folder; not an evidence bundle')
parser.add_argument('--profile', action='store_true', help='Measure local pinned serving and hypothetical object storage usage')
parser.add_argument('--store-directory', type=Path, help='Previously captured national directory for city-name resolution')
args = parser.parse_args()
work=args.output.resolve();work.mkdir(parents=True,exist_ok=False)
chain='bina:goodpharm';folder=chain.replace(':','-')
budget=Budget(requests=12,bytes_limit=8_000_000,interval=1.1)
client=SafeClient(hosts_for(chain),budget,retries=0)
start=time.perf_counter()
refs,_=discover(chain,client,TODAY,max_files=1)
filename,url=next(iter(refs))
row=observation(chain,'retailer',url);row['file']=filename
success(row,'listing');data=client.get(url).raise_for_status().content
success(row,'download',bytes=len(data));row['rawSha256']=fingerprint(data)
row['fetchedAt']=datetime.now(timezone.utc).isoformat()
key,blob,entry=branch_file(chain,filename,data,'retailer',observed=row)
row.update(decision='accepted',publishedSha256=entry['sha256'],completedAt=datetime.now(timezone.utc).isoformat())
path=work/'pages'/location(chain,key);path.parent.mkdir(parents=True);path.write_bytes(blob)
index={'stores':{key:entry},'aliases':{}}
(path.parent/'index.json').write_text(json.dumps(index))
verification={key:verify_shard(work/'pages',key,entry)}
official=official_one(chain,CHAINS[chain]);assert official['status']=='available',official
now=datetime.now(timezone.utc)
obs=bridge({chain:index},{},{chain:[row]},[],verification,'H-live-chain',now)
reports=audit({'chains.json':{chain:CHAINS[chain]},folder+'/index.json':index,'official-stores.json':{chain:official}},[],now,verification=verification,observations=obs)
write_reports(work/'audit',reports)
assert reports['health.json']['stores'][key]['last_direct_success_at']
identity=reports['identity-registry.json']['stores'][key];assert identity['identity_status']=='resolved'
start_build=time.perf_counter()
result=build(Sources(work/'audit',pages=work/'pages',store_directory=args.store_directory),
             {'h-live':[key]},work/'release',as_of=now.isoformat())
build_seconds=time.perf_counter()-start_build
config=work/'storage.json';config.write_text(json.dumps({'runtime_dir':str(work/'storage'),'namespace':'h-live'}))
repo=repository(config,allow_s3=False)
published=repo.publish(release_files(work/'release'),apply=True,expected_current='')
engine=Engine(ReleaseReader(repo))
source_rows=json.loads(gzip.decompress(blob))['rows']
for raw in source_rows:
 if not raw[6] and len(raw[0])==13:
  products=engine.lookup_barcode(raw[0])['products']
  if products:
   product=products[0]
   quoted=engine.basket([{'product_id':product['id'],'quantity':2}],['h-live'])
   cell=quoted['lines'][0]['stores'][identity['canonical_id']]
   if cell['line_total_cents'] is not None: break
else: raise AssertionError('No priced product')
assert cell['line_total_cents']==raw[5]*2
reference_cents = independent_price_cents(data, raw[0])
assert reference_cents == raw[5] == cell['price_cents']
summary={'observed_at':now.isoformat(),'chain':chain,'source_key':key,'filename':filename,'raw_sha256':fingerprint(data),'shard_sha256':entry['sha256'],'rows':entry['count'],'requests':sum(budget.requests.values()),'download_bytes':budget.bytes,'official_requests':official['requests'],'official_sha256':official['source_sha256'],'official_observed_at':official['observed_at'],'identity':{k:identity.get(k) for k in ('canonical_id','name','city','address')},'health':reports['health.json']['stores'][key],'release_id':published['release'],'objects':len(release_files(work/'release')),'release_bytes':sum(p.stat().st_size for p in release_files(work/'release').values()),'build_seconds':round(build_seconds,3),'elapsed_seconds':round(time.perf_counter()-start,3),'barcode':raw[0],'product_id':product['id'],'name':product['name'],'price_cents':raw[5],'quantity':2,'line_total_cents':cell['line_total_cents'],'storage_usage':repo.store.budget.usage()}
summary['independent_xml_price_cents'] = reference_cents
if args.profile:
    request = {'operation':'basket', 'at':now.isoformat(), 'regions':['h-live'],
               'lines':[{'product_id':product['id'], 'quantity':2}]}
    summary['profile'] = local_profile(repo, request, {(product['id'],identity['canonical_id']):reference_cents},
                                       total_bytes=published['new_payload_bytes'], object_count=published['objects']+1)
(work/'result.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False))
