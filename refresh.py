"""Publish branch-specific full retailer price files. No shopping lists or API keys."""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
import zipfile
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo
from portal_lists import PORTALS, published, shufersal_store, citymarket_registry, citymarket_stores
from carrefour_ids import store_bindings, paired_bindings

from lxml import etree
from israeli_prices import FileType, get_adapter, parse as parse_retailer_xml
from israeli_prices.chains.base import parse_filename
from collector_http import SafeClient, Budget, SourceError, public_url
from collector_contract import observation, success, failure, may_replace, fingerprint
from collector_archive import open_archive, read_member
from collector_payload import unpack
from retailer_sources import discover, hosts_for
from retailer_fields import weight_declaration

ROOT = Path("site")
CHAINS = json.loads(Path(__file__).with_name("chains.json").read_text())
BASE = "https://meniviner.github.io/mezol-retailer-prices/"
NOW = datetime.now(ZoneInfo("Asia/Jerusalem"))
TODAY = NOW.date()
FILE = re.compile(r"^pricefull(\d{13})-(\d+)(?:-(\d{1,6}))?-(?:\d{8}(?:-\d{6})?|\d{12})\.(?:gz|xml|zip)$", re.I)
KG = {"קג", "קילוגרם", "קילוגרמים", "kg"}


class UnusablePrices(ValueError):
    """Identity verified, but no rows have safe price/quantity semantics."""
    pass

def compact(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()

def barcode(code):
    return (len(code) in (8,12,13,14) and code.isascii() and code.isdigit() and int(code) != 0
            and not code.startswith(("2","02"))
            and sum(int(n)*(1 if i%2==0 else 3) for i,n in enumerate(reversed(code)))%10 == 0)

def identity(name):
    # Some chains omit the extension in their listing or add .xml before .gz.
    name = re.sub(r"\.xml\.gz$", ".gz", name, flags=re.I)
    if re.search(r"-[0-9]+$",name): name += ".gz"
    m = FILE.fullmatch(name)
    kind, store, stamp = parse_filename(name)
    if not m or kind != FileType.PRICE_FULL or not store or not stamp:
        return None
    now = datetime.now(ZoneInfo('Asia/Jerusalem'))
    if not now.date()-timedelta(days=7) <= stamp.date() <= now.date() or stamp > now.replace(tzinfo=None)+timedelta(minutes=15):
        return None
    return m[1], int(m[2]) if m[3] else None, int(store), stamp

def branch_file(chain, name, data, source, bindings=None, known_packs=frozenset(), observed=None):
    ids = identity(name)
    if not ids: raise ValueError("Invalid or stale filename")
    gln, sub, number, when = ids
    if gln != CHAINS[chain]["expected_gln"]: raise ValueError("Filename belongs to another configured retailer")
    if observed is not None: observed['_stage'] = 'decompression'
    raw = unpack(data)
    if observed is not None:
        success(observed, 'decompression', bytes=len(raw))
        observed['_stage'] = 'parsing'

    parser = etree.XMLParser(resolve_entities=False, no_network=True, collect_ids=False)
    root = etree.fromstring(raw, parser)
    if root.getroottree().docinfo.doctype: raise ValueError("DTD is not permitted")
    if observed is not None:
        success(observed, 'parsing')
        observed['_stage'] = 'identity'
    def tag(e): return e.tag.rsplit("}",1)[-1].lower() if isinstance(e.tag,str) else ""
    def scalars(node, checked):
        output = {}
        for field in node:
            name, value = tag(field), (field.text or "").strip()
            if name in checked and (len(field) or (name in output and output[name] != value)):
                raise UnusablePrices('conflicting_or_nested_source_field')
            output[name] = value
        return output

    head = scalars(root, {"chainid", "subchainid", "storeid"})
    inside = int(head["subchainid"])
    xml_number = int(head["storeid"])
    proof = None
    if xml_number != number:
        proof = (bindings or {}).get((inside, number)) if chain=="carrefour:carrefour" and gln=="7290055700007" else None
        if not proof or proof.get("collision") or proof["xmlStore"] != xml_number: raise ValueError("Unverified alternative store ID")
    if head["chainid"] != gln or sub is not None and inside != sub:
        raise ValueError("XML identity differs from filename")
    if inside < 0 or number < 0: raise ValueError("Negative store identity")
    if observed is not None:
        observed['xmlIdentity'] = {'chainId': gln, 'subChainId': str(inside), 'storeId': str(xml_number)}
        success(observed, 'identity', key=f'{chain}|{inside}|{number}')
    items = next((e for e in root if tag(e)=="items"), None)
    if items is None: raise ValueError("Missing Items collection")
    records = {}
    missing_weight = 0
    weight_alias_keys = set()
    conflicts = set()
    pack_confirmation = False
    for item in items:
        f = scalars(item, {"itemcode", "itemtype", "itemprice", "itemname", "itemnm", "quantity",
                           "unitqty", "unitofmeasure", "bisweighted", "isweighted", "blsweighted"})
        code = f.get("itemcode","")
        label = f.get("itemname") or f.get("itemnm")
        weighted, used_weight_alias = weight_declaration(chain, f)
        if not weighted: missing_weight += 1
        if (chain=="citymarket:citymarket" and not weighted and f.get("itemtype")=="1"
                and code in known_packs):
            weighted = "0"
            pack_confirmation = True
        if not re.fullmatch(r"[0-9]+",code) or not label or weighted not in ("0","false","1","true"): continue
        try:
            price = Decimal(f.get("itemprice",""))
            if not price.is_finite() or not 0 < price <= 1000000: continue
            cents = int((price*100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
            if cents <= 0: continue
        except (InvalidOperation, ValueError): continue
        try: qty = float(f.get("quantity",""))
        except ValueError: qty = 0
        if not 0 < qty <= 1e7: qty = 0
        unit = f.get("unitqty") or f.get("unitofmeasure","")
        weight = weighted in ("1","true")
        if weight and (qty != 1 or re.sub(r'[\s".׳״\x27]','',unit.lower()) not in KG): continue
        key = code if not weight and f.get("itemtype")=="1" and barcode(code) else gln+"-"+code
        row = [key,label,qty,unit,f.get("manufacturename") or f.get("manufacturername",""),cents,weight]
        if key in records and records[key][1:] != row[1:]: conflicts.add(key)
        records[key] = row
        if used_weight_alias: weight_alias_keys.add(key)
    for key in conflicts: records.pop(key,None)
    weight_alias_keys.difference_update(conflicts)
    if not records:
        reason = 'missing_weight_semantics' if missing_weight else 'empty_or_unusable_items'
        raise UnusablePrices(reason)
    key = f"{chain}|{inside}|{number}"
    if observed is not None: success(observed, 'identity', key=key, rows=len(records))
    if observed is not None and weight_alias_keys:
        observed['weightDeclaration'] = {'field':'blsWeighted', 'retailer':'wolt:wolt',
                                         'acceptedRows':len(weight_alias_keys)}
    stamp = when.isoformat(sep=" ",timespec="seconds")
    blob = gzip.compress(compact({"key":key,"gln":gln,"stamp":stamp,"file":name,"rows":list(records.values())}),compresslevel=5,mtime=0)
    return key, blob, {"stamp":stamp,"file":name,"gln":gln,"count":len(records),"source":source, **({"weightFromCatalogue":True} if pack_confirmation else {}), **({"binding":proof} if proof else {}),
                      **({'weightFieldAlias':'blsWeighted'} if weight_alias_keys else {}),
                      "sha256":hashlib.sha256(blob).hexdigest(),"checkedAt":NOW.isoformat(timespec="seconds"),
                      "observationVersion":1,"rawSha256":fingerprint(data),"sourceEffectiveAt":when.replace(tzinfo=ZoneInfo("Asia/Jerusalem")).isoformat(),
                      "observedAt":datetime.now(ZoneInfo("Asia/Jerusalem")).isoformat(timespec="seconds"),
                      "identityStatus":"verified"}

def location(chain,key):
    _,sub,num = key.split("|")
    return f"{chain.replace(':','-')}/{int(sub)}-{int(num)}.gz"

def run(chain, direct_only=False, max_requests=1200, *, root=None, budget=None, prepared=False):
    root = ROOT if root is None else root
    cfg = CHAINS[chain]
    folder = root/chain.replace(":","-")
    folder.mkdir(parents=True,exist_ok=True)
    index = folder/"index.json"
    manifest = {}
    budget = budget or Budget(requests=max_requests)
    client = SafeClient(hosts_for(chain), budget)
    observations = []
    old_index = json.loads(index.read_bytes()) if index.exists() else {}
    if not prepared:
        try:
            previous = client.get(BASE+folder.name+"/index.json")
            if previous.is_success:
                remote = previous.json()
                # An older serving release must not roll back a newer cached shard.
                merged = dict(remote.get('stores', {}))
                for key, entry in old_index.get('stores', {}).items():
                    path = root/location(chain, key)
                    if (path.exists() and fingerprint(path.read_bytes()) == entry.get('sha256') and
                            (key not in merged or not may_replace(entry, merged[key]))):
                        merged[key] = entry
                old_index = {**remote, 'stores':merged}
            elif previous.status_code != 404: previous.raise_for_status()
        except (OSError, ValueError):
            if not old_index: raise
    manifest = dict(old_index.get("stores",{}))
    errors=Counter()
    bindings = {}
    def write_observations():
        report = {'schemaVersion':1, 'chain':chain, 'observedAt':datetime.now(ZoneInfo('Asia/Jerusalem')).isoformat(),
                  'requestsByDomain':dict(budget.requests), 'transferredBytes':budget.bytes, 'observations':observations, 'errors':dict(errors)}
        (folder/'observations.json').write_bytes(compact(report))
    def saved(key, entry):
        path=root/location(chain,key)
        return path.exists() and hashlib.sha256(path.read_bytes()).hexdigest()==entry["sha256"]
    known_packs = set()
    if chain=="citymarket:citymarket":
        # An explicit non-weighted row for this exact GTIN in this retailer's
        # other full files supplies the unit classification, never its price.
        candidates=sorted(manifest.items(),key=lambda pair:-pair[1]["count"])
        for key,entry in candidates:
            if entry.get("weightFromCatalogue") or entry["source"]!="retailer": continue
            try:
                path=location(chain,key)
                data=(root/path).read_bytes() if saved(key,entry) else client.get(BASE+path).raise_for_status().content
                if hashlib.sha256(data).hexdigest()!=entry["sha256"]: continue
                from collector_payload import bounded_gzip
                bundle=json.loads(bounded_gzip(data))
                if bundle["key"]!=key or bundle["file"]!=entry["file"]: continue
                known_packs.update(row[0] for row in bundle["rows"]
                                   if row[6] is False and row[0].isascii() and row[0].isdigit() and barcode(row[0]))
            except (OSError, ValueError): continue
    def attempt(name, reader, provider, url=''):
        row = observation(chain, provider, url)
        row['file'] = name
        success(row, 'listing')
        row['_stage'] = 'download'
        try:
            ids = identity(name)
            if not ids: raise ValueError('Invalid or stale filename')
            gln, sub, num, when = ids
            if sub is not None:
                old = manifest.get(f'{chain}|{sub}|{num}', {})
                proposed = {'stamp': when.isoformat(sep=' ', timespec='seconds'), 'source': provider}
                if old and saved(f'{chain}|{sub}|{num}', old) and not may_replace(old, proposed):
                    row['decision'] = 'retained_equal_or_newer'
                    return
            data = reader()
            success(row, 'download', bytes=len(data))
            row['rawSha256'] = fingerprint(data)
            row['fetchedAt'] = datetime.now(ZoneInfo('Asia/Jerusalem')).isoformat()
            key, blob, entry = branch_file(chain, name, data, provider, bindings, known_packs, row)
            old = manifest.get(key)
            rehydrate = old and old.get('sha256') == entry['sha256'] and not saved(key, old)
            if not may_replace(old, entry) and not rehydrate:
                row['decision'] = 'retained_equal_or_newer'
                return
            entry['sourceUrl'] = public_url(url)
            path = root/location(chain,key)
            temp = path.with_suffix('.tmp')
            temp.write_bytes(blob)
            temp.replace(path)
            manifest[key] = entry
            row['decision'] = 'accepted'
            row['publishedSha256'] = entry['sha256']
            row['completedAt'] = datetime.now(ZoneInfo('Asia/Jerusalem')).isoformat()
        except Exception as exc:
            errors[getattr(exc, 'code', type(exc).__name__)] += 1
            if isinstance(exc, UnusablePrices):
                row['publication'] = {'status':'blocked', 'reason':str(exc)}
            else:
                failure(row, row['_stage'], exc)
        finally:
            row.pop('_stage', None)
            observations.append(row)

    direct, adapter = {}, None
    listing = observation(chain, 'retailer', cfg['portal'])
    try:
        refs, adapter = discover(chain, client, TODAY)
        for name, url in refs:
            ids = identity(name)
            if ids and (ids[:3] not in direct or ids[3] > direct[ids[:3]][0]):
                direct[ids[:3]] = (ids[3], name, url)
        if not direct: raise ValueError('No fresh PriceFull references')
        success(listing, 'listing', files=len(direct))
    except Exception as exc:
        failure(listing, 'listing', exc)
        errors['direct-list-' + getattr(exc, 'code', type(exc).__name__)] += 1
    observations.append(listing)
    if chain == 'carrefour:carrefour' and adapter:
        registry = observation(chain, 'retailer', cfg['portal'])
        registry['fileType'] = 'Stores'
        try:
            directory_ref = adapter.latest(FileType.STORES)
            success(registry, 'listing')
            data = adapter.download(directory_ref)
            success(registry, 'download', bytes=len(data))
            raw = unpack(data)
            success(registry, 'decompression', bytes=len(raw))
            etree.fromstring(raw, etree.XMLParser(resolve_entities=False, no_network=True))
            success(registry, 'parsing')
            bindings = store_bindings(raw)
            success(registry, 'identity', bindings=len(bindings))
        except Exception as exc:
            failure(registry, 'identity', exc)
        observations.append(registry)
    for _, name, url in direct.values():
        attempt(name, lambda url=url: client.get(url).raise_for_status().content, 'retailer', url)
    if chain=="shufersal:shufersal":
        try:
            directory=client.get("https://me-zol.web.app/national-directory.json").raise_for_status().json()
            known = set(manifest) | {k for k in directory["stores"] if k.startswith(chain+"|")}
            wanted = {int(k.split("|")[2]) for k in known if manifest.get(k,{}).get("source")!="retailer"
                      or manifest[k]["stamp"][:10]<TODAY.isoformat()}
            def fetch_signed(number):
                try:
                    available=[]
                    for name,url in shufersal_store(client,number):
                        ids=identity(name)
                        if ids and ids[0]=="7290027600007" and ids[2]==number: available.append((ids[3],name,url))
                    if available:
                        _, name, url = max(available)
                        attempt(name,lambda:client.get(url).raise_for_status().content,"retailer",url)
                except Exception as e: errors["specific-store-"+type(e).__name__]+=1
            for number in sorted(wanted): fetch_signed(number)
        except Exception as e: errors["shufersal-directory-"+type(e).__name__]+=1
    # Optional archive fills gaps in the retailer's public listing. The direct
    # path above and the published previous files both work during an Over outage.
    versions_url="https://www.over.org.il/api/v1/datasets/"+cfg["dataset"]+"/versions"
    def ingest_archive(version):
        nonlocal bindings
        for part in version["resources"]:
            if part["name"]!="_zip_parts": continue
            url=part.get("download_url","")
            if not re.fullmatch(r"https://[a-z0-9-]+\.r2\.dev/[^?#]+",url): continue
            with open_archive(client, url) as arc:
                if chain=="carrefour:carrefour":
                    registries=sorted(n for n in arc.namelist() if re.fullmatch(r"Stores7290055700007[-0-9]+\.(?:xml|gz)",Path(n).name,re.I))
                    bindings=store_bindings(read_member(arc, registries[-1])) if registries else {}
                latest={}
                for entry in arc.infolist():
                    name=Path(entry.filename).name
                    ids=identity(name)
                    if ids and (ids[:3] not in latest or ids[3]>latest[ids[:3]][0]):
                        latest[ids[:3]]=(ids[3],entry)
                if chain=="carrefour:carrefour" and bindings:
                    bindings = paired_bindings(bindings, latest, arc)
                for (gln,sub,num),(stamp,entry) in latest.items():
                    key=f"{chain}|{sub}|{num}"
                    if manifest.get(key,{}).get("stamp","")>=stamp.isoformat(sep=" ",timespec="seconds") and saved(key,manifest[key]): continue
                    name=Path(entry.filename).name
                    if cfg["adapter"] in ("victory","mahsanei-hashuk","het-cohen"):
                        attempt(name,lambda:client.get(f"https://laibcatalog.co.il/webapi/{gln}/{quote(name)}",timeout=5).raise_for_status().content,"retailer")
                        if manifest.get(key,{}).get("file")==name and saved(key,manifest[key]): continue
                    attempt(name,lambda:read_member(arc, entry),"archive",url)
    def recover_from_archive():
        newest=client.get(versions_url+"/latest").raise_for_status().json()
        ingest_archive(newest)
        # When a retailer publishes only part of its stores today, bootstrap
        # missing branches using the date of the last official full release.
        directory=client.get("https://meniviner.github.io/mezol-ashkelon-feed/national-directory.json").raise_for_status().json()
        missing_days={row[6][:10] for key,row in directory["stores"].items()
                      if key.startswith(chain+"|") and row[6] and key not in manifest
                      and (TODAY-timedelta(days=7)).isoformat()<=row[6][:10]<newest["detected_at"][:10]}
        if missing_days:
            versions=client.get(versions_url).raise_for_status().json()
            for day in sorted(missing_days,reverse=True)[:2]:
                hit=next((v for v in versions if v["detected_at"][:10]==day),None)
                if hit:
                    detail=client.get(versions_url+"/"+str(hit["version_number"])).raise_for_status().json()
                    ingest_archive(detail)
    direct_complete = (listing['stages']['listing']['status'] == 'ok' and manifest and
                       all(e.get('source') == 'retailer' and e['stamp'][:10] == TODAY.isoformat()
                           for e in manifest.values()))
    if not direct_only and not direct_complete:
        archive_observation = observation(chain, 'archive', versions_url)
        try:
            recover_from_archive()
            success(archive_observation, 'listing')
        except Exception as exc:
            failure(archive_observation, 'listing', exc)
            errors['archive-' + getattr(exc, 'code', type(exc).__name__)] += 1
        observations.append(archive_observation)
    # A cache eviction must not erase a branch whose portal is temporarily down.
    write_observations()
    for key,row in list(manifest.items()):
        if saved(key,row): continue
        path=location(chain,key)
        restoration = observation(chain, 'last_known_good', BASE+path)
        success(restoration, 'listing', key=key)
        try:
            data=client.get(BASE+path).raise_for_status().content
            success(restoration, 'download', bytes=len(data))
            if fingerprint(data)!=row["sha256"]: raise ValueError("previous branch digest mismatch")
            restoration['decision'] = 'retained_checksum_verified'
            (root/path).write_bytes(data)
        except Exception as exc:
            failure(restoration, 'download', exc)
            raise
        finally:
            observations.append(restoration)
            write_observations()
    aliases = dict(old_index.get("aliases",{}))
    if chain=="citymarket:citymarket" or adapter and chain in ("shufersal:shufersal","cerberus:yohananof","cerberus:tivtaam","cerberus:keshet"):
        try:
            if chain=="citymarket:citymarket":
                stores_file=citymarket_stores(unpack(citymarket_registry(client,TODAY)))
            else:
                stores_ref=adapter.latest(FileType.STORES)
                stores_file=parse_retailer_xml(unpack(adapter.download(stores_ref)))
            counts=Counter(int(s.store_id) for s in stores_file.stores if (s.store_id or "").isdigit())
            by_number={}
            for key,entry in manifest.items():
                by_number.setdefault(int(key.split("|")[2]),[]).append((key,entry))
            aliases={}
            for store in stores_file.stores:
                if not (store.store_id or "").isdigit() or not (store.sub_chain_id or "").isdigit(): continue
                num=int(store.store_id)
                choices=by_number.get(num,[])
                if counts[num]!=1 or len(choices)!=1 or not store.name: continue
                target,entry=choices[0]
                key=f"{chain}|{int(store.sub_chain_id)}|{num}"
                if key!=target and stores_file.chain_id==entry["gln"]:
                    aliases[key]={"target":target,"name":store.name.strip(),"address":(store.address or "").strip()}
        except Exception as e: errors["stores-identity-"+type(e).__name__]+=1
    write_observations()
    temporary_index = index.with_suffix('.tmp')
    temporary_index.write_bytes(compact({"stores":manifest,"aliases":aliases}))
    temporary_index.replace(index)
    client.close()
    print(chain,len(manifest),"branches",sum(e["count"] for e in manifest.values()),"rows",dict(errors),flush=True)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("chain",choices=sorted(CHAINS))
    parser.add_argument("--direct-only",action="store_true")
    parser.add_argument('--max-requests', type=int, default=1200)
    args=parser.parse_args()
    run(args.chain,args.direct_only,args.max_requests)
