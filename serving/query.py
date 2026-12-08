"""Read one immutable D release and answer local or batched JSON queries."""
from collections import OrderedDict, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from os import fstat
from pathlib import Path
from threading import Lock

from audit import stamp, strict_json
from incremental.model import instant
from incremental.promotions import quote
from object_storage.backends import IntegrityError, MAX_OBJECT

from .model import (BUCKETS, MANIFEST, PRODUCT, barcode, bucket, catalog_path, decimal_string,
                    history_path, inflate, number, price_path, promo_path, rounded, store_path, tokens)

MAX_LINES = 50
MAX_STORES = 64
MAX_CELLS = 2000


class DirectoryReader:
    """Read an immutable, locally built directory before staging it with D."""

    def __init__(self, root):
        self.root = Path(root).resolve()
        self.release_id = None

    def read(self, path):
        target = self.root / path
        if not target.resolve().is_relative_to(self.root):
            raise IntegrityError("Serving path leaves its build directory")
        try:
            with target.open("rb") as stream:
                size = fstat(stream.fileno()).st_size
                if size > MAX_OBJECT:
                    raise IntegrityError("Serving object exceeds stored size limit")
                result = stream.read(size + 1)
        except FileNotFoundError:
            return None
        if len(result) != size:
            raise IntegrityError("Local serving object size changed")
        return result


class ReleaseReader:
    """Reuse a pinned D release for a bounded session shorter than blob retention."""

    def __init__(self, repository, release=None):
        self.repository = repository
        self.release = release if release is not None else repository.open_release()
        self.release_id = self.release.id

    def read(self, path):
        if path not in self.release.objects:
            return None
        return self.repository.read_entry(self.release, path)


class PayloadCache:
    """Bound retained decoded bytes and entry count. Parsed records are per call."""

    def __init__(self, byte_limit, object_limit):
        if (type(byte_limit) is not int or type(object_limit) is not int
                or not 0 <= byte_limit <= 64_000_000 or not 0 <= object_limit <= 512):
            raise ValueError("Invalid cache bounds")
        self.bytes = 0
        self.byte_limit = byte_limit
        self.object_limit = object_limit
        self._entries = OrderedDict()
        self._lock = Lock()

    def read(self, path, read):
        with self._lock:
            if path in self._entries:
                self._entries.move_to_end(path)
                return self._entries[path]
        body = read(path)
        if body is None:
            return None
        plain = inflate(body) if path.endswith(".gz") else body
        if self.object_limit and len(plain) <= self.byte_limit:
            with self._lock:
                if path in self._entries:
                    self._entries.move_to_end(path)
                    return self._entries[path]
                while (self.bytes + len(plain) > self.byte_limit or len(self._entries) >= self.object_limit):
                    _, old = self._entries.popitem(last=False)
                    self.bytes -= len(old)
                self._entries[path] = plain
                self.bytes += len(plain)
        return plain


def require_limit(value, maximum):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"Expected limit in [1, {maximum}]")


def validate_store_ids(store_ids):
    if store_ids is not None and (
        not isinstance(store_ids, list) or not 1 <= len(store_ids) <= MAX_STORES
        or any(not isinstance(value, str) for value in store_ids) or len(set(store_ids)) != len(store_ids)
    ):
        raise ValueError("Invalid canonical store selection")


def product_id(value):
    if not isinstance(value, str) or not PRODUCT.fullmatch(value):
        raise ValueError("Expected opaque v1 product ID")
    return value


def basket_line(line):
    ident = product_id(line["product_id"])
    raw = line.get("quantity", 1)
    if type(raw) not in (int, str) or (isinstance(raw, str) and len(raw) > 40):
        raise ValueError("Basket quantity must be a positive integer or decimal string")
    quantity = number(raw)
    unit = line.get("unit", "package")
    if quantity is None or unit not in ("package", "kg") or (unit == "package" and quantity % 1):
        raise ValueError("Expected whole packages or a positive kilogram quantity")
    return ident, quantity, unit


def shopper_by_store(value, stores):
    if value is None:
        return {}
    if not isinstance(value, dict) or not value.keys() <= stores.keys():
        raise ValueError("Eligibility must be scoped to selected canonical stores")
    for terms in value.values():
        if not isinstance(terms, dict) or terms.keys() - {"club_ids", "qualifying_basket_cents"}:
            raise ValueError("Invalid store eligibility")
        clubs = terms.get("club_ids", [])
        amount = terms.get("qualifying_basket_cents")
        if (not isinstance(clubs, list) or len(clubs) > 30
                or any(not isinstance(club, str) or len(club) > 100 for club in clubs)
                or (amount is not None and (type(amount) is not int or not 0 <= amount <= 1_000_000_000))):
            raise ValueError("Invalid store eligibility")
    return value


def freshness(timestamp, at, thresholds):
    value, query_at = stamp(timestamp), stamp(at)
    if value is None:
        return {"status": "unknown", "source_timestamp": None, "age_hours": None}
    age = (query_at - value).total_seconds() / 3600
    if age < -thresholds["future_tolerance_minutes"] / 60:
        status = "future"
    elif age <= thresholds["fresh_hours"]:
        status = "fresh"
    elif age <= thresholds["stale_hours"]:
        status = "aging"
    else:
        status = "stale"
    return {"status": status, "source_timestamp": timestamp, "age_hours": round(age, 3)}


def promotion_result(record, raw_offer, product, at, quantity, shopper, is_fresh):
    terms = record["value"]
    start = instant(terms["starts_at"]) if terms["starts_at"] else None
    end = instant(terms["ends_at"]) if terms["ends_at"] else None
    valid_window = bool(start and end and start < end)
    if valid_window and not start <= at < end:
        return None
    offer_cents = None
    if not valid_window or terms["rule"] is None or terms["unsupported_reasons"]:
        status = "conditions_unverified"
    elif not is_fresh:
        status = "price_or_promotion_freshness_unverified"
    elif quantity is None:
        status = "quantity_unverified"
    else:
        price = {
            "scope": record["scope"],
            "value": {
                "price_cents": raw_offer["price_cents"], "allows_discount": raw_offer["allows_discount"],
                "product": {"retailer_item_code": raw_offer["retailer_item_code"],
                            "item_type": raw_offer["item_type"], "weighted": product["weighted"]},
            },
        }
        # Scope was validated on assembly. Offers are never joined across stores.
        result = quote(record, price, at=at, quantity=quantity, **shopper)
        status, offer_cents = result.status, result.offer_total_cents
    reasons = [] if status == "eligible" else (terms["unsupported_reasons"] or [status])
    return {"terms": terms, "eligibility": status, "offer_total_cents": offer_cents,
            "reason_codes": reasons, "source_timestamp": record["source_timestamp"],
            "provenance": record["provenance"]}


def price_result(raw_offer, store, product, promo_records, at, thresholds, quantity, unit, shopper):
    timestamp = store["source_timestamp"]
    if raw_offer is not None and store["data_kind"] == "incremental":
        timestamp = raw_offer["provenance"]["published_at"]
    source_freshness = freshness(timestamp, at, thresholds)
    if raw_offer is None:
        reason = store["price_coverage"] if store["price_coverage"] != "available" else "not_in_snapshot"
        return {"price_status": "missing", "missing_reason": reason, "price_cents": None,
                "line_total_cents": None, "freshness": source_freshness,
                "promotion_status": "price_missing", "promotions": []}
    result = {key: value for key, value in raw_offer.items() if key != "promo_ids"}
    basis = result["price_basis"]
    if basis == unit:
        result["line_total_cents"] = rounded(Decimal(result["price_cents"]) * quantity)
    else:
        result["line_total_cents"] = None
    baseline = store["promotion_baseline_at"]
    promo_freshness = freshness(baseline, at, thresholds)
    promos = []
    for ident in raw_offer.get("promo_ids", []):
        record = promo_records[ident]
        promo_at = record["provenance"]["published_at"]
        promo_is_fresh = (source_freshness["status"] == "fresh" and promo_freshness["status"] == "fresh"
                          and instant(promo_at) <= at)
        offer_quantity = int(quantity) if basis == unit == "package" else None
        promotion = promotion_result(record, raw_offer, product, at, offer_quantity, shopper, promo_is_fresh)
        if promotion is not None:
            promos.append(promotion)
    if not baseline:
        promo_status = "feed_not_loaded"
    elif promo_freshness["status"] != "fresh":
        promo_status = "feed_freshness_unverified"
    elif promos:
        promo_status = "offers_present"
    elif store["unattributed_promotions"]:
        promo_status = "unattributed_conditions_present"
    else:
        promo_status = "no_linked_offers"
    eligible = [offer for offer in promos if offer["eligibility"] == "eligible"]
    winner = min(eligible, key=lambda offer: (
        offer["offer_total_cents"], offer["terms"]["promotion_id"]
    ), default=None)
    for offer in eligible:
        if offer is not winner:
            offer["reason_codes"] = ["alternative_not_stacked"]
    return {**result, "price_status": "listed", "missing_reason": None, "freshness": source_freshness,
            "quantity_status": "supported" if basis == unit else "basis_unverified_or_mismatched",
            "promotion_status": promo_status, "promotion_freshness": promo_freshness, "promotions": promos,
            "selected_promotion_id": winner["terms"]["promotion_id"] if winner else None,
            "checkout_estimate_cents": winner["offer_total_cents"] if winner else result["line_total_cents"]}


class Engine:
    def __init__(self, reader, *, cache_bytes=16_000_000, cache_objects=128):
        self.reader = reader
        self.cache = PayloadCache(cache_bytes, cache_objects)
        self.manifest = self._read(MANIFEST, required=True)
        if (type(self.manifest["schema_version"]) is not int or self.manifest["schema_version"] != 1
                or self.manifest["buckets"] != BUCKETS or self.manifest["currency"] != "ILS"):
            raise ValueError("Unsupported serving manifest")

    def _read(self, path, *, required=False):
        body = self.cache.read(path, self.reader.read)
        if body is not None:
            return strict_json(body)
        if required:
            raise IntegrityError(f"Required serving object is absent: {path}")
        return None

    def _response(self, **data):
        return {"schema_version": 1, "release_id": self.reader.release_id,
                "generated_at": self.manifest["generated_at"], **data}

    def _regions(self, regions, store_ids):
        validate_store_ids(store_ids)
        known = self.manifest["regions"]
        if (not isinstance(regions, list) or not 1 <= len(regions) <= 8
                or any(not isinstance(region, str) or region not in known for region in regions)
                or len(set(regions)) != len(regions)):
            raise ValueError("Expected 1 to 8 distinct manifest regions")
        wanted = set(store_ids) if store_ids else None
        groups, stores, quarantine = {}, {}, {}
        for region in sorted(regions):
            data = self._read(store_path(region), required=True)
            selected = {
                store: info for store, info in data["stores"].items()
                if wanted is None or store in wanted
            }
            if selected:
                groups[region] = sorted(selected)
                stores.update(selected)
            quarantine.update(data["unresolved_stores"])
        if wanted is not None and wanted != stores.keys():
            raise ValueError("Some selected store IDs are outside the requested regions")
        if len(stores) > MAX_STORES:
            raise ValueError("Provide a narrower store selection")
        return groups, stores, quarantine

    def search(self, text, *, limit=20):
        require_limit(limit, 100)
        if not isinstance(text, str) or not 1 <= len(text) <= 100:
            raise ValueError("Invalid search query")
        terms = tokens(text)
        lead = max(terms, key=len, default="")
        if len(lead) < 2:
            raise ValueError("Use at least two letters or digits in one word")
        rows = self._read(catalog_path("search", bucket(lead[:2]))) or []
        ranked = []
        for product in rows:
            name = tokens(product["name"])
            available = (*name, *tokens(product["manufacturer"]))
            if all(any(word.startswith(term) for word in available) for term in terms):
                exact = sum(term in name for term in terms)
                ranked.append((-exact, len(name), name, product["id"], product))
        ranked.sort()
        return self._response(products=[row[-1] for row in ranked[:limit]], has_more=len(ranked) > limit)

    def lookup_barcode(self, code, *, limit=20):
        require_limit(limit, 100)
        gtin = barcode(code)
        rows = (self._read(catalog_path("barcode", bucket(gtin))) or []) if gtin else []
        matched = [row for row in rows if row["gtin"] == gtin]
        return self._response(query_gtin=gtin, products=matched[:limit], has_more=len(matched) > limit)

    def basket(self, lines, regions, *, store_ids=None, at=None, eligibility=None):
        if not isinstance(lines, list) or not 1 <= len(lines) <= MAX_LINES:
            raise ValueError("Invalid basket size")
        request = [basket_line(line) for line in lines]
        if len({ident for ident, _, _ in request}) != len(request):
            raise ValueError("Duplicate basket product; combine quantities before quoting")
        clock = instant(at if at is not None else datetime.now(timezone.utc).isoformat())
        if clock < self.manifest["generated_at"]:
            raise ValueError("Basket time precedes this serving snapshot")
        groups, stores, quarantine = self._regions(regions, store_ids)
        if len(lines) * len(stores) > MAX_CELLS:
            raise ValueError("Use a narrower basket or store selection")
        shopper = shopper_by_store(eligibility, stores)
        thresholds = self.manifest["thresholds"]
        indexes = sorted({bucket(ident) for ident, _, _ in request})
        # Keep only requested products and stores after decoding each bucket.
        wanted = {ident for ident, _, _ in request}
        products, offers = {}, {}
        for region, keys in groups.items():
            for index in indexes:
                for ident, row in (self._read(price_path(region, index)) or {}).items():
                    if ident in wanted:
                        products[ident] = row["product"]
                        offers.setdefault(ident, {}).update({
                            key: row["stores"][key] for key in keys if key in row["stores"]
                        })
        promo_ids = defaultdict(set)
        for per_product in offers.values():
            for store, offer in per_product.items():
                if offer.get("promo_ids"):
                    promo_ids[store].update(offer["promo_ids"])
        promo_records = {}
        for region, keys in groups.items():
            for store in sorted(promo_ids.keys() & set(keys)):
                records = self._read(promo_path(region, store), required=True)["records"]
                promo_records[store] = {ident: records[ident] for ident in promo_ids[store]}
        result = []
        for ident, quantity, unit in request:
            product = products.get(ident)
            per_store = {key: price_result(offers.get(ident, {}).get(key), info, product, promo_records.get(key, {}),
                                           clock, thresholds, quantity, unit, shopper.get(key, {}))
                         for key, info in stores.items()}
            result.append({"product_id": ident, "product": product, "quantity": decimal_string(quantity),
                           "unit": unit, "stores": per_store})
        comparisons = {}
        for key in stores:
            cells = [line["stores"][key] for line in result]
            complete = all(cell["line_total_cents"] is not None for cell in cells)
            comparisons[key] = {
                "complete": complete,
                "shelf_total_cents": sum(cell["line_total_cents"] for cell in cells) if complete else None,
                "checkout_estimate_cents": sum(cell["checkout_estimate_cents"] for cell in cells) if complete else None,
                "stacking": "one_offer_per_line",
            }
        return self._response(at=clock, currency="ILS", stores=stores, unresolved_stores=quarantine,
                              lines=result, comparisons=comparisons)

    def history(self, ident, regions, *, store_ids=None, since=None, until=None, limit=100):
        product_id(ident)
        require_limit(limit, 200)
        start, end = instant(since) if since else None, instant(until) if until else None
        if start and end and start >= end:
            raise ValueError("Invalid history interval")
        groups, stores, quarantine = self._regions(regions, store_ids)
        records = []
        for region, keys in groups.items():
            rows = (self._read(history_path(region, bucket(ident))) or {}).get(ident, [])
            for event in rows:
                observed = instant(event["observed_at"])
                if event["store_id"] in keys and (start is None or observed >= start) and (end is None or observed < end):
                    records.append((observed, event["id"], event))
        records.sort(key=lambda row: row[:2], reverse=True)
        return self._response(product_id=ident, history_input_loaded=self.manifest["history_input_loaded"],
                              events=[row[2] for row in records[:limit]], has_more=len(records) > limit,
                              stores=stores, unresolved_stores=quarantine)

    def unattributed_promotions(self, region, store_id):
        groups, stores, _ = self._regions([region], [store_id])
        store = stores[store_id]
        records = []
        if store["unattributed_promotions"]:
            data = self._read(promo_path(next(iter(groups)), store_id), required=True)
            records = [data["records"][ident] for ident in data["unattributed"]]
        return self._response(store=store, records=records)

    def execute(self, request):
        method = {
            "search": self.search, "barcode": self.lookup_barcode, "basket": self.basket,
            "history": self.history, "unattributed_promotions": self.unattributed_promotions,
        }.get(request.get("operation"))
        if method is None:
            raise ValueError("Unknown serving operation")
        return method(**{key: value for key, value in request.items() if key != "operation"})
