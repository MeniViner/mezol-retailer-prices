"""Collect the exact pilot store under one bounded HTTP session."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from hashlib import sha256
from time import monotonic, sleep
from urllib.parse import urlsplit
from xml.etree import ElementTree

from israeli_prices import FileType, StoresFile, get_adapter, parse
from audit import stamp
from collector_contract import observation, success
from collector_http import Budget, SafeClient, SourceError, domain
from collector_payload import unpack
from refresh import CHAINS, branch_file, identity
from retailer_sources import AdapterClient

from .plan import BARCODE, CHAIN, GLN, KEY, STORE, SUBCHAIN, ZONE, instant


class Rejected(ValueError):
    """An incident code that is safe to persist in the operational ledger."""

    def __init__(self, code):
        self.code = code
        super().__init__(code)


class SlotBudget(Budget):
    """Collector transport is synchronous and records bytes by the last admitted host."""

    def __init__(self, limits, deadline):
        count = limits['request_count_per_slot']
        super().__init__(requests=count, per_domain=count, bytes_limit=limits['download_bytes_per_slot'],
                         interval=limits['min_domain_interval_seconds'], deadline=deadline)
        self.bytes_by_domain = {}
        self.group = None

    def reserve(self, host):
        super().reserve(host)
        self.group = domain(host)

    def charge(self, size):
        self.bytes_by_domain[self.group] = self.bytes_by_domain.get(self.group, 0)+size
        super().charge(size)

    def metrics(self):
        return {key: {'requests': int(count), 'bytes': self.bytes_by_domain.get(key, 0)}
                for key, count in sorted(self.requests.items()) if count}


class PilotClient(SafeClient):
    def request(self, method, url, **kwargs):
        # H's transport reads at most response_limit+1. Keep one byte of
        # headroom and re-admit bounded transport retries against the same ledger.
        requested = kwargs.pop('max_bytes', None)
        for attempt in range(2):
            remaining = self.budget.bytes_limit-self.budget.bytes
            if remaining <= 1:
                raise SourceError('byte_budget', 'pilot')
            limit = min(remaining-1, requested if requested is not None else self.max_bytes)
            try:
                return super().request(method, url, max_bytes=limit, **kwargs)
            except SourceError as exc:
                if attempt or exc.code not in {'server_error', 'transport'}:
                    raise
                sleep(1)
        raise AssertionError('unreachable')


def newest(adapter, at):
    matches = []
    for ref in adapter.iter_files(FileType.PRICE_FULL, store_id=STORE):
        parsed = identity(ref.name)
        if not parsed or parsed[:3] != (GLN, int(SUBCHAIN), int(STORE)):
            continue
        source_time = stamp(parsed[3].isoformat(), legacy=True)
        if source_time and (source_time-at).total_seconds() <= 900:
            matches.append((source_time, ref))
    if not matches:
        raise Rejected('fixed_store_file_missing')
    latest = max(value for value, _ in matches)
    candidates = {ref.name: ref for value, ref in matches if value == latest}
    if len(candidates) != 1:
        raise Rejected('ambiguous_source_revision')
    return next(iter(candidates.values())), latest


def reference_price(raw):
    """Read source XML independently of normalization, A, F and serving lookup."""
    root = ElementTree.fromstring(unpack(raw))

    def fields(node):
        return {child.tag.rsplit('}', 1)[-1].lower(): (child.text or '').strip() for child in node}

    head = fields(root)
    if (head.get('chainid') != GLN or int(head['subchainid']) != int(SUBCHAIN)
            or int(head['storeid']) != int(STORE)):
        raise Rejected('source_xml_identity_mismatch')
    prices = set()
    found = False
    for element in root.iter():
        if element.tag.rsplit('}', 1)[-1].lower() != 'item':
            continue
        row = fields(element)
        if row.get('itemcode') != BARCODE:
            continue
        found = True
        if (row.get('itemtype') != '1'
                or row.get('bisweighted', row.get('isweighted', '')).lower() not in {'0', 'false'}):
            raise Rejected('reference_basis_unverified')
        try:
            price = Decimal(row['itemprice'])
            if not price.is_finite() or not 0 < price <= 1_000_000:
                raise InvalidOperation
            prices.add(int((price*100).quantize(Decimal('1'), rounding=ROUND_HALF_UP)))
        except (InvalidOperation, KeyError):
            raise Rejected('reference_price_unusable') from None
    if not found:
        return None
    if len(prices) != 1 or 0 in prices:
        raise Rejected('reference_price_ambiguous')
    return prices.pop()


def capture(budget, clock):
    config = CHAINS[CHAIN]
    host = urlsplit(config['portal']).hostname
    client = PilotClient({host}, budget, timeout=12, max_bytes=8_000_000, retries=0)
    adapter = get_adapter(config['adapter'], client=AdapterClient(client))
    try:
        ref, source_time = newest(adapter, instant(clock()))
        row = observation(CHAIN, 'retailer', ref.url)
        row.update(file=ref.name, observedAt=instant(clock()).isoformat())
        success(row, 'listing')
        raw = adapter.download(ref)
        fetched = instant(clock())
        success(row, 'download', bytes=len(raw))
        row.update(fetchedAt=fetched.isoformat(), rawSha256=sha256(raw).hexdigest())
        key, shard, entry = branch_file(CHAIN, ref.name, raw, 'retailer', observed=row)
        if key != KEY or entry['gln'] != GLN or source_time != stamp(entry['stamp'], legacy=True):
            raise Rejected('normalized_store_identity_mismatch')
        row.update(decision='accepted', publishedSha256=entry['sha256'], completedAt=instant(clock()).isoformat())
        reference = reference_price(raw)

        stores_ref = adapter.latest(FileType.STORES)
        directory = adapter.download(stores_ref)
        parsed = parse(unpack(directory, limit=8_000_000))
        if not isinstance(parsed, StoresFile) or parsed.chain_id != GLN:
            raise Rejected('official_directory_identity_mismatch')
        stores = [store.model_dump() for store in parsed.stores
                  if str(store.store_id or '').lstrip('0') == STORE
                  and str(store.sub_chain_id).strip('0') == '']
        if len(stores) != 1:
            raise Rejected('official_store_missing_or_ambiguous')
        stores[0].update(sub_chain_id=SUBCHAIN, store_id=STORE)
        official = {'source_id': CHAIN, 'status': 'available', 'gln': GLN, 'stores': stores,
                    'file': stores_ref.name, 'observed_at': instant(clock()).isoformat(),
                    'source_sha256': sha256(directory).hexdigest(), 'stage': 'identity'}
        return {'source_at': source_time, 'fetched_at': fetched, 'row': row, 'entry': entry, 'shard': shard,
                'official': official, 'reference_price': reference}
    finally:
        client.close()
