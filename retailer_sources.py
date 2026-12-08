"""Direct discovery with a bounded freshness window and explicit file references."""
import json
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from israeli_prices import FileType, get_adapter
from israeli_prices.chains.base import parse_filename
from collector_http import SafeClient, SourceError
from portal_lists import PORTALS, published

CHAINS = json.loads(Path(__file__).with_name('chains.json').read_text())
EXTRA_HOSTS = {'url.publishedprices.co.il', 'pricesprodpublic.blob.core.windows.net',
               'hazihinamprod01.blob.core.windows.net', 'list-files.w5871031-kt.workers.dev',
               'kt-prices.s3.eu-central-003.backblazeb2.com', 'www.over.org.il',
               'meniviner.github.io', 'me-zol.web.app'}


def hosts_for(chain):
    return {urlsplit(CHAINS[chain]['portal']).hostname} | EXTRA_HOSTS


class AdapterClient:
    def __init__(self, client):
        self.client = client

    def get(self, url, **kwargs):
        # The public Super-Pharm endpoint supports HTTPS; upstream 0.2 used HTTP.
        if url.startswith('http://prices.super-pharm.co.il/'):
            url = 'https://' + url.split('://', 1)[1]
        return self.client.get(url, **kwargs).raise_for_status()

    def post(self, url, **kwargs):
        response = self.client.post(url, **kwargs).raise_for_status()
        if urlsplit(url).path == '/file/json/dir':
            # Cerberus sometimes labels a valid DataTables JSON response text/plain.
            # Upstream otherwise mistakes it for session expiry and logs in again.
            try:
                payload = response.json()
            except ValueError:
                payload = None
            if isinstance(payload, dict) and isinstance(payload.get('aaData'), list):
                if response.headers.get('Content-Type'):
                    response.headers.replace_header('Content-Type', 'application/json')
                else:
                    response.headers['Content-Type'] = 'application/json'
        return response


def discover(chain, client, today, max_files=None):
    cfg = CHAINS[chain]
    adapter = get_adapter(cfg['adapter'], client=AdapterClient(client)) if cfg['adapter'] else None

    def refs():
        seen = set()
        if chain in PORTALS or chain == 'kt:kt':
            source = published(chain, client, today)
        else:
            source = ((r.name, r.url) for r in adapter.iter_files(FileType.PRICE_FULL))
        count = 0
        candidates, stale, invalid, wrong_gln = 0, 0, 0, 0
        for name, url in source:
            candidates += 1
            canonical = name.replace('.xml.gz', '.gz')
            if canonical.rsplit('-', 1)[-1].isdigit(): canonical += '.gz'
            _, _, stamp = parse_filename(canonical)
            # Upstream returns newest first; Wolt previously walked its entire history.
            if stamp and stamp.date() < today - timedelta(days=7):
                stale += 1
                if cfg['adapter'] in ('wolt', 'shufersal', 'hatzi-hinam'): break
                continue
            if not stamp:
                invalid += 1
                continue
            if name in seen: continue
            if not canonical.lower().startswith('pricefull' + cfg['expected_gln'] + '-'):
                wrong_gln += 1
                continue
            client.validate(url)
            seen.add(name)
            yield name, url
            count += 1
            if max_files is not None and count >= max_files: break
        if count == 0:
            raise SourceError('no_eligible_pricefull',
                              f'{chain}: candidates={candidates}, stale={stale}, '
                              f'invalid_filename={invalid}, wrong_gln={wrong_gln}')
    return refs(), adapter
