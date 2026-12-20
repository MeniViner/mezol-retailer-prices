"""Publish branch-specific full retailer price files. No shopping lists or API keys."""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
import tempfile
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo
from portal_lists import PORTALS, published, shufersal_store, citymarket_registry, citymarket_stores
from carrefour_ids import store_bindings, paired_bindings
from resilience import FetchError, fetch_json_dict, fetch_verified, log_error

import httpx
from lxml import etree
from israeli_prices import FileType, get_adapter, parse as parse_retailer_xml
from israeli_prices.chains.base import parse_filename
from israeli_prices.core.http import HttpClient

ROOT = Path("site")
CHAINS = json.loads(Path(__file__).with_name("chains.json").read_text())
BASE = os.environ.get("MEZOL_BASE_URL", "https://meniviner.github.io/mezol-retailer-prices/")
NOW = datetime.now(ZoneInfo("Asia/Jerusalem"))
TODAY = NOW.date()
FILE = re.compile(r"^pricefull(\d{13})-(\d+)(?:-(\d{1,6}))?-(?:\d{8}(?:-\d{6})?|\d{12})\.(?:gz|xml|zip)$", re.I)
KG = {"קג", "קילוגרם", "קילוגרמים", "kg"}
def compact(x):
    return json.dumps(x, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()

def barcode(code):
    return (len(code) in (8,12,13,14) and not code.startswith(("2","02"))
            and sum(int(n)*(1 if i%2==0 else 3) for i,n in enumerate(reversed(code)))%10 == 0)

def identity(name):
    # Some chains omit the extension in their listing or add .xml before .gz.
    name = re.sub(r"\.xml\.gz$", ".gz", name, flags=re.I)
    if re.search(r"-[0-9]+$",name): name += ".gz"
    m = FILE.fullmatch(name)
    kind, store, stamp = parse_filename(name)
    if not m or kind != FileType.PRICE_FULL or not store or not stamp:
        return None
    if not TODAY-timedelta(days=7) <= stamp.date() <= TODAY or stamp > NOW.replace(tzinfo=None)+timedelta(minutes=15):
        return None
    return m[1], int(m[2]) if m[3] else None, int(store), stamp

def unpack(data):
    if data.startswith(b"\x1f\x8b"):
        stream = gzip.GzipFile(fileobj=io.BytesIO(data))
    elif data.startswith(b"PK"):
        z = zipfile.ZipFile(io.BytesIO(data))
        names = [i for i in z.infolist() if not i.is_dir()]
        if len(names) != 1: raise ValueError("ambiguous ZIP")
        stream = z.open(names[0])
    else: stream = io.BytesIO(data)
    with stream: raw = stream.read(90_000_001)
    if len(raw)>90_000_000: raise ValueError("oversize")
    return raw

def branch_file(chain, name, data, source, bindings=None, known_packs=frozenset()):
    gln, sub, number, when = identity(name)
    parser = etree.XMLParser(resolve_entities=False, no_network=True, collect_ids=False)
    root = etree.fromstring(unpack(data), parser)
    def tag(e): return e.tag.rsplit("}",1)[-1].lower() if isinstance(e.tag,str) else ""
    head = {tag(e):(e.text or "").strip() for e in root}
    inside = int(head["subchainid"])
    xml_number = int(head["storeid"])
    proof = None
    if xml_number != number:
        proof = (bindings or {}).get((inside, number)) if chain=="carrefour:carrefour" and gln=="7290055700007" else None
        if not proof or proof.get("collision") or proof["xmlStore"] != xml_number: raise ValueError("Unverified alternative store ID")
    if head["chainid"] != gln or sub is not None and inside != sub:
        raise ValueError("XML identity differs from filename")
    items = next(e for e in root if tag(e)=="items")
    records = {}
    conflicts = set()
    pack_confirmation = False
    for item in items:
        f = {tag(e):(e.text or "").strip() for e in item}
        code = f.get("itemcode","")
        label = f.get("itemname") or f.get("itemnm")
        weighted = f.get("bisweighted",f.get("isweighted","")).lower()
        if (chain=="citymarket:citymarket" and not weighted and f.get("itemtype")=="1"
                and code in known_packs):
            weighted = "0"
            pack_confirmation = True
        if not re.fullmatch(r"[0-9]+",code) or not label or weighted not in ("0","false","1","true"): continue
        try:
            price = Decimal(f.get("itemprice",""))
            if not price.is_finite() or not 0 < price <= 1000000: continue
            cents = int((price*100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        except (InvalidOperation, ValueError): continue
        try: qty = float(f.get("quantity",""))
        except ValueError: qty = 0
        if not 0 < qty <= 1e7: qty = 0
        unit = f.get("unitqty") or f.get("unitofmeasure","")
        weight = weighted in ("1","true")
        if weight and (qty != 1 or re.sub(r'[\s".׳״\x27]','',unit.lower()) not in KG): continue
        key = code if not weight and f.get("itemtype")=="1" and barcode(code) else gln+"-"+code
        row = [key,label,qty,unit,f.get("manufacturename") or f.get("manufacturername",""),cents,weight]
        if key in records and records[key][5:] != row[5:]: conflicts.add(key)
        records[key] = row
    for key in conflicts: records.pop(key,None)
    if not records: raise ValueError("empty price file")
    key = f"{chain}|{inside}|{number}"
    stamp = when.isoformat(sep=" ",timespec="seconds")
    blob = gzip.compress(compact({"key":key,"gln":gln,"stamp":stamp,"file":name,"rows":list(records.values())}),compresslevel=5,mtime=0)
    return key, blob, {"stamp":stamp,"file":name,"gln":gln,"count":len(records),"source":source, **({"weightFromCatalogue":True} if pack_confirmation else {}), **({"binding":proof} if proof else {}),
                      "sha256":hashlib.sha256(blob).hexdigest(),"checkedAt":NOW.isoformat(timespec="seconds")}

def location(chain,key):
    _,sub,num = key.split("|")
    return f"{chain.replace(':','-')}/{int(sub)}-{int(num)}.gz"

def run(chain, direct_only=False):
    cfg = CHAINS[chain]
    folder = ROOT/chain.replace(":","-")
    folder.mkdir(parents=True,exist_ok=True)
    index = folder/"index.json"
    manifest = {}
    client = httpx.Client(follow_redirects=True,timeout=20,headers={"User-Agent":"MeZol/1.0 (public retailer price feeds)"})
    errors=Counter()
    # The cache copy may be corrupt and the published site intermittently
    # returns an empty body with status 200. Neither may kill the job:
    # fall back to whichever copy parses, or start from an empty manifest.
    old_index = {}
    if index.exists():
        try:
            cached = json.loads(index.read_bytes())
            if isinstance(cached, dict) and isinstance(cached.get("stores"), dict):
                old_index = cached
            else:
                log_error("cache-index", str(index), ValueError("cached index has no stores object"))
                errors["cache-index-ValueError"]+=1
        except (OSError, ValueError) as e:
            log_error("cache-index", str(index), e)
            errors["cache-index-"+type(e).__name__]+=1
    try:
        previous = fetch_json_dict(client, BASE+folder.name+"/index.json", event="previous-index")
        if previous is not None and isinstance(previous.get("stores"), dict):
            old_index = previous
        elif previous is not None:
            log_error("previous-index", BASE+folder.name+"/index.json",
                      ValueError("previous index has no stores object"))
            errors["previous-index-ValueError"]+=1
    except FetchError as e:
        errors["previous-index-"+type(e.error).__name__]+=1
    manifest = dict(old_index.get("stores",{}))
    bindings = {}
    def saved(key, entry):
        path=ROOT/location(chain,key)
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
                data=(ROOT/path).read_bytes() if saved(key,entry) else fetch_verified(client,BASE+path,entry["sha256"],event="known-packs-branch")
                bundle=json.loads(gzip.decompress(data))
                if bundle["key"]!=key or bundle["file"]!=entry["file"]: continue
                known_packs.update(row[0] for row in bundle["rows"]
                                   if row[6] is False and row[0].isascii() and row[0].isdigit() and barcode(row[0]))
            except (OSError, ValueError, httpx.HTTPError, FetchError): continue
    def consume(name, read, provider):
        gln,sub,num,when=identity(name)
        if sub is not None:
            key=f"{chain}|{sub}|{num}"
            old=manifest.get(key,{})
            if old.get("file")==name and saved(key,old) and (old["source"]=="retailer" or provider=="archive"): return
        key,blob,entry=branch_file(chain,name,read(),provider,bindings,known_packs)
        if manifest.get(key,{}).get("stamp","") > entry["stamp"]: return
        (ROOT/location(chain,key)).write_bytes(blob)
        manifest[key]=entry
    def attempt(name,reader,provider):
        try: consume(name,reader,provider)
        except Exception as e: errors[type(e).__name__]+=1
    if chain in PORTALS or chain=="kt:kt":
        try:
            latest = {}
            for name,url in published(chain,client,TODAY):
                ids=identity(name)
                if ids and (ids[:3] not in latest or ids[3]>latest[ids[:3]][0]):
                    latest[ids[:3]]=(ids[3],name,url)
            def fetch_public(ref):
                _,name,url=ref
                attempt(name,lambda:client.get(url).raise_for_status().content,"retailer")
            with ThreadPoolExecutor(3) as pool: list(pool.map(fetch_public,latest.values()))
        except Exception as e: errors["retailer-list-"+type(e).__name__]+=1
    direct={}
    adapter=None
    try:
        if cfg["adapter"]:
            adapter=get_adapter(cfg["adapter"],client=HttpClient(timeout=12,retries=3))
            if chain=="carrefour:carrefour":
                directory_ref=adapter.latest(FileType.STORES)
                bindings=store_bindings(adapter.download(directory_ref))
            for r in adapter.iter_files(FileType.PRICE_FULL):
                j=identity(r.name)
                if j:
                    key=j[:3]
                    if key not in direct or j[3]>direct[key].published_at: direct[key]=r
                elif r.published_at and r.published_at.date()<TODAY-timedelta(days=7) and cfg["adapter"]=="shufersal": break
    except Exception as e: errors["direct-list-"+type(e).__name__]+=1
    def fetch_ref(ref):
        attempt(ref.name,lambda:adapter.download(ref),"retailer")
    with ThreadPoolExecutor(3) as pool: list(pool.map(fetch_ref,direct.values()))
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
                        attempt(name,lambda:client.get(url).raise_for_status().content,"retailer")
                except Exception as e: errors["specific-store-"+type(e).__name__]+=1
            with ThreadPoolExecutor(3) as pool: list(pool.map(fetch_signed,sorted(wanted)))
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
            with tempfile.TemporaryFile() as tmp:
                with client.stream("GET",url,timeout=50) as resp:
                    resp.raise_for_status()
                    for chunk in resp.iter_bytes(262144): tmp.write(chunk)
                with zipfile.ZipFile(tmp) as arc:
                    if chain=="carrefour:carrefour":
                        registries=sorted(n for n in arc.namelist() if re.fullmatch(r"Stores7290055700007[-0-9]+\.(?:xml|gz)",Path(n).name,re.I))
                        bindings=store_bindings(arc.read(registries[-1])) if registries else {}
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
                        attempt(name,lambda:arc.read(entry),"archive")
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
            for day in sorted(missing_days,reverse=True):
                hit=next((v for v in versions if v["detected_at"][:10]==day),None)
                if hit:
                    detail=client.get(versions_url+"/"+str(hit["version_number"])).raise_for_status().json()
                    ingest_archive(detail)
    if not direct_only:
        try: recover_from_archive()
        except Exception as e: errors["archive-"+type(e).__name__]+=1
    # A cache eviction must not erase a branch whose portal is temporarily down.
    # The published site intermittently serves an empty variant of the same
    # object, so recovery retries with hash verification. A branch that still
    # cannot be recovered is dropped from the index and counted, instead of
    # killing the whole retailer job after every fetch already succeeded.
    for key,row in list(manifest.items()):
        if saved(key,row): continue
        path=location(chain,key)
        try:
            data=fetch_verified(client,BASE+path,row["sha256"],event="previous-branch")
        except (FetchError, KeyError, TypeError) as e:
            cause = e.error if isinstance(e, FetchError) else e
            errors["previous-branch-"+type(cause).__name__]+=1
            del manifest[key]
            continue
        (ROOT/path).write_bytes(data)
    aliases = dict(old_index.get("aliases",{}))
    if chain=="citymarket:citymarket" or adapter and chain in ("shufersal:shufersal","cerberus:yohananof","cerberus:tivtaam","cerberus:keshet"):
        try:
            if chain=="citymarket:citymarket":
                stores_file=citymarket_stores(unpack(citymarket_registry(client,TODAY)))
            else:
                stores_ref=adapter.latest(FileType.STORES)
                stores_file=parse_retailer_xml(adapter.download(stores_ref))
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
    index.write_bytes(compact({"stores":manifest,"aliases":aliases}))
    print(chain,len(manifest),"branches",sum(e["count"] for e in manifest.values()),"rows",dict(errors),flush=True)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("chain",choices=sorted(CHAINS))
    parser.add_argument("--direct-only",action="store_true")
    args=parser.parse_args()
    run(args.chain,args.direct_only)
