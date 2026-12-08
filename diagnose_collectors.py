"""Bounded live sample per source; no publication or full national crawl."""
import argparse
import json
from pathlib import Path
from urllib.parse import urlsplit
from lxml import etree
from israeli_prices import get_adapter, FileType
from collector_http import Budget, SafeClient
from collector_contract import observation, success, failure, fingerprint
from portal_lists import PORTALS, published
from refresh import CHAINS, TODAY, identity, unpack, branch_file, UnusablePrices
from carrefour_ids import store_bindings
from datetime import datetime
from zoneinfo import ZoneInfo
import time

EXTRA_HOSTS = {'url.publishedprices.co.il', 'pricesprodpublic.blob.core.windows.net',
               'hazihinamprod01.blob.core.windows.net', 'list-files.w5871031-kt.workers.dev',
               'kt-prices.s3.eu-central-003.backblazeb2.com'}


def hosts_for(chain):
    return {urlsplit(CHAINS[chain]['portal']).hostname} | EXTRA_HOSTS


def probe(chain, budget, fixed=False, timeout=8):
    cfg = CHAINS[chain]
    row = observation(chain, 'retailer', cfg['portal'])
    client = SafeClient(hosts_for(chain), budget, timeout=timeout, retries=0)
    start_requests, start_bytes = sum(budget.requests.values()), budget.bytes
    started = time.monotonic()
    stage, bindings = 'listing', {}
    try:
        if fixed:
            from retailer_sources import discover
            refs, adapter = discover(chain, client, datetime.now(ZoneInfo('Asia/Jerusalem')).date(), max_files=1)
            name, url = next(iter(refs))
        elif chain in PORTALS or chain == 'kt:kt':
            name, url = next(published(chain, client, TODAY))
            adapter = None
        else:
            adapter = get_adapter(cfg['adapter'], client=client)
            ref = next(adapter.iter_files(FileType.PRICE_FULL))
            name, url = ref.name, ref.url
        row.update(file=name, url=__import__('collector_http').public_url(url))
        ids = identity(name)
        if ids:
            row['sourceEffectiveAt'] = ids[3].replace(tzinfo=ZoneInfo('Asia/Jerusalem')).isoformat()
        success(row, stage, sampleCount=1)
        stage = 'download'
        data = client.get(url).raise_for_status().content
        row.update(rawSha256=fingerprint(data), downloadedBytes=len(data))
        success(row, stage, bytes=len(data))
        stage = 'decompression'
        raw = unpack(data)
        success(row, stage, bytes=len(raw))
        stage = 'parsing'
        root = etree.fromstring(raw, etree.XMLParser(resolve_entities=False, no_network=True))
        header = {str(e.tag).rsplit('}', 1)[-1].lower(): (e.text or '').strip() for e in root}
        success(row, stage)
        row['xmlIdentity'] = {k:header.get(k) for k in ('chainid','subchainid','storeid')}
        stage = 'identity'
        if chain == 'carrefour:carrefour':
            try:
                reg = adapter.latest(FileType.STORES)
                bindings = store_bindings(adapter.download(reg))
            except Exception as exc:
                row['registryBlocker'] = type(exc).__name__
        key, blob, entry = branch_file(chain, name, data, 'retailer', bindings, observed=row)
        success(row, stage, key=key, rows=entry['count'])
        row['publication'] = {'status':'eligible', 'rows':entry['count']}
        row['sourceEffectiveAt'] = entry['sourceEffectiveAt']
    except UnusablePrices as exc:
        row['publication'] = {'status':'blocked', 'reason':str(exc), 'rows':0}
    except Exception as exc:
        failure(row, row.get('_stage', stage), exc)
    finally:
        client.close()
        row.pop('_stage', None)
        row['requests'] = sum(budget.requests.values()) - start_requests
        row['transferredBytes'] = budget.bytes - start_bytes
        row['completedAt'] = datetime.now(ZoneInfo('Asia/Jerusalem')).isoformat(timespec='seconds')
        row['durationSeconds'] = round(time.monotonic() - started, 3)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--chain', action='append')
    parser.add_argument('--fixed', action='store_true')
    parser.add_argument('--timeout', type=float, default=8, help='Per-request timeout, 1–30 seconds')
    args = parser.parse_args()
    if not 1 <= args.timeout <= 30:
        parser.error('--timeout must be between 1 and 30 seconds')
    priority = ['carrefour:carrefour', 'laib:victory', 'laib:mshuk', 'laib:hcohen',
                'hazihinam:hazihinam', 'netivhesed:netivhesed', 'kt:kt', 'bina:ktshivuk',
                'wolt:wolt', 'cerberus:paz_bo']
    chains = args.chain or priority + sorted(set(CHAINS) - set(priority))
    budget = Budget(requests=180, per_domain=80, bytes_limit=60_000_000)
    rows = []
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for chain in chains:
        rows.append(probe(chain, budget, args.fixed, args.timeout))
        args.output.write_text(json.dumps(rows, ensure_ascii=False, indent=2))
        print(chain, {k:v['status'] for k,v in rows[-1]['stages'].items()}, flush=True)


if __name__ == '__main__':
    main()
