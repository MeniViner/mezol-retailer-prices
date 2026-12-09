"""At most one archive member and one public product spot check; no publication."""
import json
from pathlib import Path
from datetime import datetime
from collector_http import SafeClient, Budget
from collector_contract import observation, success, failure, fingerprint
from collector_archive import open_archive, read_member, ARCHIVE_HOST
from carrefour_ids import store_bindings
from refresh import branch_file, identity, CHAINS, UnusablePrices


def run(output):
    budget = Budget(requests=30, per_domain=20, bytes_limit=12_000_000)
    client = SafeClient({'www.over.org.il', ARCHIVE_HOST, 'api.priceil.dev', 'meniviner.github.io'}, budget, retries=0)
    rows = []
    chain = 'carrefour:carrefour'
    url = 'https://www.over.org.il/api/v1/datasets/' + CHAINS[chain]['dataset'] + '/versions/latest'
    row = observation(chain, 'archive', url)
    row['_stage'] = 'listing'
    before = budget.bytes
    try:
        version = client.get(url).raise_for_status().json()
        parts = [r for r in version['resources'] if r['name'] == '_zip_parts']
        success(row, 'listing', version=version['version_number'])
        row['_stage'] = 'download'
        with open_archive(client, parts[0]['download_url']) as arc:
            registry = max(n for n in arc.namelist() if Path(n).name.startswith('Stores7290055700007-'))
            bindings = store_bindings(read_member(arc, registry))
            candidates = [(identity(Path(i.filename).name), i) for i in arc.infolist() if identity(Path(i.filename).name)]
            ids, entry = max(candidates, key=lambda x:x[0][3])
            data = read_member(arc, entry)
            name = Path(entry.filename).name
            row.update(file=name, rawSha256=fingerprint(data), archiveBytes=arc.fp.raw.length)
            success(row, 'download', bytes=len(data))
            key, _, meta = branch_file(chain,name,data,'archive',bindings,observed=row)
            row['publication'] = {'status':'eligible','rows':meta['count'],'key':key}
    except Exception as exc:
        failure(row, row['_stage'], exc)
    row.pop('_stage',None)
    row['transferredBytes'] = budget.bytes-before
    rows.append(row)

    url = 'https://api.priceil.dev/products/7290004131074/prices'
    row = observation('national','priceil',url)
    stage = 'listing'
    before = budget.bytes
    try:
        response = client.get(url).raise_for_status()
        success(row,'listing')
        success(row,'download',bytes=len(response.content))
        row['stages']['decompression'] = {'status':'not_applicable','reason':'plain_json'}
        stage='parsing'
        payload=response.json()
        if payload.get('success') is not True: raise ValueError('PriceIL API rejected request')
        data=payload['data']
        success(row,'parsing',quotes=len(data['prices']))
        stage='identity'
        if data['product']['itemCode'] != '7290004131074' or data['product'].get('isWeighted') is not False:
            raise ValueError('Unverified product/weight identity')
        newest=max(data['prices'],key=lambda p:str(p.get('priceUpdateDate') or ''))
        store=client.get('https://api.priceil.dev/stores/'+str(newest['storeId'])).raise_for_status().json()['data']
        directory=client.get('https://meniviner.github.io/mezol-ashkelon-feed/national-directory.json').raise_for_status().json()['stores']
        import re
        def text(x): return re.sub(r'[^א-תa-z0-9]','',str(x or '').lower())
        matches=[k for k,v in directory.items() if v[7]==str(store.get('chainId')) and
                 k.split('|')[-1].isdigit() and int(k.split('|')[-1])==int(store.get('storeId') or -1) and
                 text(v[2]) and text(v[2])==text(store.get('address'))]
        if len(matches)!=1: raise ValueError('No unique GLN/store/address match')
        success(row,'identity',key=matches[0])
        row['sourceEffectiveAt']=newest.get('priceUpdateDate')
        row['publication']={'status':'spot_check_only','quotes':1}
    except Exception as exc:
        failure(row,stage,exc)
    row['transferredBytes']=budget.bytes-before
    rows.append(row)
    row=observation('national','open_israeli_supermarkets','https://www.openisraelisupermarkets.co.il/')
    failure(row,'listing',ValueError('API key not provisioned; code license permits non-commercial use only without written permission'))
    rows.append(row)
    output.parent.mkdir(parents=True,exist_ok=True)
    output.write_text(json.dumps({'schemaVersion':1,'requestsByDomain':dict(budget.requests),
                                  'transferredBytes':budget.bytes,'observations':rows},ensure_ascii=False,indent=2))
    print(json.dumps(rows,ensure_ascii=False))


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True)
    run(p.parse_args().output)
