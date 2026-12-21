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

from .discovery import alternatives, page, rank, search_words
from .model import (BUCKETS, MANIFEST, PRODUCT, barcode, bucket, catalog_path, decimal_string,
                    history_path, identify, inflate, number, price_path, promo_bucket, promo_path, promo_shard_path,
                    rounded, store_path)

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
                "line_total_cents": None, "historical_line_total_cents": None,
                "checkout_estimate_cents": None, "current_eligible": False,
                "eligibility_reason": "missing", "freshness": source_freshness,
                "promotion_status": "price_missing", "promotions": []}
    result = {key: value for key, value in raw_offer.items() if key != "promo_ids"}
    if store["data_kind"] == "pages":
        audit = store["audit"]
        result.update(source_timestamp=timestamp, observed_at=audit.get("observed_at"), provenance={
            "provider": audit.get("provenance"), "kind": "pages_snapshot",
            "store_key": store["source_key"], "sha256": audit.get("sha256"),
            "published_at": timestamp, "observed_at": audit.get("observed_at"),
            "retained": audit.get("retained"),
        })
    basis = result["price_basis"]
    # Only a fresh base price may contribute to a current quote. Aging,
    # stale, future-suspicious and unknown observations stay visible as
    # historical evidence with their original timestamp, but their totals
    # must never make a basket look currently complete.
    current_eligible = source_freshness["status"] == "fresh" and basis == unit
    historical_total = (rounded(Decimal(result["price_cents"]) * quantity)
                        if basis == unit else None)
    result["historical_line_total_cents"] = historical_total
    result["line_total_cents"] = historical_total if current_eligible else None
    result["current_eligible"] = current_eligible
    result["eligibility_reason"] = ("fresh" if current_eligible else
                                    source_freshness["status"] if basis == unit
                                    else "basis_unverified_or_mismatched")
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
            "checkout_estimate_cents": (winner["offer_total_cents"] if winner
                                        else result["line_total_cents"]) if current_eligible else None}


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

    def _region_names(self, regions):
        known = self.manifest["regions"]
        if (not isinstance(regions, list) or not 1 <= len(regions) <= 8
                or any(not isinstance(region, str) or region not in known for region in regions)
                or len(set(regions)) != len(regions)):
            raise ValueError("Expected 1 to 8 distinct manifest regions")
        return sorted(regions)

    def _regions(self, regions, store_ids):
        validate_store_ids(store_ids)
        wanted = set(store_ids) if store_ids else None
        groups, stores, quarantine = {}, {}, {}
        for region in self._region_names(regions):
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

    def _page_key(self, *fields):
        return [self.reader.release_id, self.manifest["generated_at"], *fields]

    def regions(self, *, limit=50, cursor=None):
        require_limit(limit, 100)
        regions = self.manifest["regions"]
        keys = sorted(regions)
        selected, next_cursor = page(keys, self._page_key("regions", keys), limit, cursor)
        return self._response(regions=[{"id": key, **regions[key]} for key in selected],
                              next_cursor=next_cursor, has_more=next_cursor is not None)

    def stores(self, regions, *, text="", limit=50, cursor=None):
        require_limit(limit, 100)
        if not isinstance(text, str) or len(text) > 100:
            raise ValueError("Invalid store search")
        scope, words = self._region_names(regions), search_words(text)
        entries = []
        for region in scope:
            chunk = self._read(store_path(region), required=True)
            for is_unresolved, group in ((False, chunk["stores"]), (True, chunk["unresolved_stores"])):
                for key, row in group.items():
                    location = row.get("city_location") or {}
                    fields = (row.get("name"), row.get("city"), location.get("label"), row.get("address"),
                              row.get("source_key", key), key)
                    corpus = search_words(" ".join(str(field) for field in fields if field))
                    if all(any(word.startswith(term) for word in corpus) for term in words):
                        entries.append({**row, "id": None if is_unresolved else key, "region": region,
                                        "source_key": row.get("source_key", key)})
        entries.sort(key=lambda row: (row["id"] is None, row["region"], row["id"] or row["source_key"]))
        keys = [row["id"] or row["source_key"] for row in entries]
        selected, next_cursor = page(entries, self._page_key("stores", scope, words, keys), limit, cursor)
        return self._response(stores=selected, total_matches=len(entries), next_cursor=next_cursor,
                              has_more=next_cursor is not None)

    def product(self, ident, regions):
        product_id(ident)
        scope = self._region_names(regions)
        product = None
        found = []
        for region in scope:
            row = (self._read(price_path(region, bucket(ident))) or {}).get(ident)
            if row:
                product = row["product"]
                found.append(region)
        return self._response(product=product, listed_regions=found,
                              state="found" if product else "not_listed_in_regions")

    def search(self, text, *, limit=20, regions=None, cursor=None):
        require_limit(limit, 100)
        if not isinstance(text, str) or not 1 <= len(text) <= 100:
            raise ValueError("Invalid search query")
        terms = search_words(text)
        if not any(len(term) >= 2 for term in terms):
            raise ValueError("Use at least two letters or digits in one word")
        scope = self._region_names(regions) if regions is not None else []
        layout = self.manifest.get("search_index")
        indexed = layout in ("regional-edges-v1", "regional-compact-v2")
        shards = {}

        def candidates(variants, spelling=False):
            ranked = {}
            for variant in variants:
                lead = max(variant, key=len)
                edges = {lead[:2]}
                if indexed and spelling and len(lead) >= 4 and lead.isalpha():
                    edges.add(lead[-2:])
                for index in sorted({bucket(edge) for edge in edges}):
                    if index not in shards:
                        shards[index] = self._read(catalog_path("search", index)) or []
                    for row in shards[index]:
                        if scope and indexed and not any(region in row["listed_regions"] for region in scope):
                            continue
                        score = rank(variant, row, spelling)
                        if score is not None and (row["id"] not in ranked or score < ranked[row["id"]][0]):
                            ranked[row["id"]] = (score, row)
            return [row for _, row in sorted(ranked.values(), key=lambda match: match[0])]

        rows = candidates((terms,))
        kind = "prefix"
        if not rows:
            rows = candidates(alternatives(terms))
            kind = "alias"
        if not rows:
            rows = candidates((terms,), spelling=True)
            kind = "spelling" if rows else "none"

        # Old v1 snapshots have global postings only. Scan at most 16 ranked
        # candidates per page and check the selected regional price shards.
        membership = {}
        def in_legacy_region(row):
            index = bucket(row["id"])
            if index not in membership:
                ids = set()
                for region in scope:
                    ids.update(self._read(price_path(region, index)) or {})
                membership[index] = ids
            return row["id"] in membership[index]

        legacy = scope and not indexed and len(scope) < len(self.manifest["regions"])
        ids = [row["id"] for row in rows]
        selected, next_cursor = page(rows, self._page_key("search", terms, scope, kind, ids), limit, cursor,
                                     accept=in_legacy_region if legacy else None, scan_limit=16 if legacy else None)
        products = [{k: v for k, v in row.items() if k != "listed_regions"}
                    for row in self._catalog_results(selected)]
        return self._response(products=products, match_mode=kind, next_cursor=next_cursor,
                              has_more=next_cursor is not None)

    def _catalog_results(self, rows):
        if self.manifest.get("search_index") != "regional-compact-v2":
            return rows
        products = []
        metadata = {}
        for row in rows:
            if "identity_confidence" in row:
                products.append(row)
                continue
            ident = product_id(row["id"])
            index = bucket(ident)
            if index not in metadata:
                metadata[index] = self._read(catalog_path("products", index), required=True)
            product = metadata[index].get(ident)
            if not product or product.get("id") != ident:
                raise IntegrityError("Missing product in compact catalog index")
            products.append(product)
        return products

    def lookup_barcode(self, code, *, limit=20, regions=None, store_ids=None, cursor=None):
        require_limit(limit, 100)
        scope = self._region_names(regions) if regions is not None else []
        stores = None
        if store_ids is not None:
            if not scope:
                raise ValueError("Store-scoped barcode lookup requires a region")
            _, stores, _ = self._regions(scope, store_ids)
        gtin = barcode(code)
        rows = (self._read(catalog_path("barcode", bucket(gtin))) or []) if gtin else []
        matched = [row for row in rows if row["gtin"] == gtin]
        if scope:
            by_bucket = defaultdict(set)
            for row in matched:
                by_bucket[bucket(row["id"])].add(row["id"])
            listed = set()
            for region in scope:
                for index, ids in by_bucket.items():
                    offers = self._read(price_path(region, index)) or {}
                    for ident in ids & offers.keys():
                        if stores is None or not stores.keys().isdisjoint(offers[ident]["stores"]):
                            listed.add(ident)
            matched = [row for row in matched if row["id"] in listed]
        if gtin is None:
            state = "invalid"
        elif not matched:
            state = "unknown"
        elif len(matched) > 1:
            state = "ambiguous"
        else:
            [item] = self._catalog_results(matched)
            state = "exact" if item["identity_confidence"] == "gtin_package_reported" else "needs_verification"
            matched = [item]
        result, next_cursor = page(matched, self._page_key("barcode", gtin, scope, sorted(stores or {}),
                                                            [row["id"] for row in matched]), limit, cursor)
        return self._response(query_gtin=gtin, products=self._catalog_results(result), has_more=next_cursor is not None,
                              next_cursor=next_cursor, lookup_state=state)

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
                promo_records[store] = self._promotion_records(region, store, stores[store], promo_ids[store])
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
            complete = all(cell["current_eligible"] and cell["line_total_cents"] is not None
                           for cell in cells)
            comparisons[key] = {
                "complete": complete,
                "eligible_lines": sum(cell["current_eligible"] for cell in cells),
                "incomplete_reasons": sorted({cell["eligibility_reason"] for cell in cells
                                              if not cell["current_eligible"]}),
                "shelf_total_cents": sum(cell["line_total_cents"] for cell in cells) if complete else None,
                "checkout_estimate_cents": sum(cell["checkout_estimate_cents"] for cell in cells) if complete else None,
                "stacking": "one_offer_per_line",
            }
        return self._response(at=clock, currency="ILS", stores=stores, unresolved_stores=quarantine,
                              lines=result, comparisons=comparisons)

    def history(self, ident, regions, *, store_ids=None, since=None, until=None, limit=100, cursor=None):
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
        # A recovered batch can observe several historical publications at once.
        records.sort(key=lambda row: (row[0], instant(row[2].get("effective_at") or row[0]), row[1]), reverse=True)
        result, next_cursor = page(records, self._page_key("history", ident, sorted(regions), sorted(stores),
                                                            start, end, [entry[1] for entry in records]), limit, cursor)
        events = []
        for _, _, raw in result:
            # Existing releases may index one event under two IDs when a local
            # product code was reassigned to a different commercial package.
            event = dict(raw)
            for side in ("before", "after"):
                value = raw[side]
                if value and identify(value["product"], raw["scope"], "incremental", raw["store_id"])[0] != ident:
                    event[side] = None
                    event["identity_transition"] = "left" if side == "after" else "entered"
            events.append(event)
        return self._response(product_id=ident, history_input_loaded=self.manifest["history_input_loaded"],
                              events=events, has_more=next_cursor is not None, next_cursor=next_cursor,
                              history_coverage={sid: row["history_coverage"] for sid, row in stores.items()},
                              stores=stores, unresolved_stores=quarantine)

    def _promotion_records(self, region, store_id, store, ids, *, legacy_data=None):
        if store.get("promotion_index") == "store-bucket-v1":
            groups = defaultdict(list)
            for ident in ids:
                groups[promo_bucket(ident)].append(ident)
            result = {}
            for index, pending in groups.items():
                rows = self._read(promo_shard_path(region, store_id, index), required=True)
                result.update((ident, rows[ident]) for ident in pending)
            return result
        data = legacy_data if legacy_data is not None else self._read(promo_path(region, store_id), required=True)
        return {ident: data["records"][ident] for ident in ids}

    def unattributed_promotions(self, region, store_id):
        groups, stores, _ = self._regions([region], [store_id])
        store = stores[store_id]
        records = []
        if store["unattributed_promotions"]:
            [selected] = groups
            data = self._read(promo_path(selected, store_id), required=True)
            matched = self._promotion_records(selected, store_id, store, data["unattributed"], legacy_data=data)
            records = [matched[ident] for ident in data["unattributed"]]
        return self._response(store=store, records=records)

    def execute(self, request):
        method = {
            "search": self.search, "barcode": self.lookup_barcode, "basket": self.basket,
            "history": self.history, "unattributed_promotions": self.unattributed_promotions,
            "regions": self.regions, "stores": self.stores, "product": self.product,
        }.get(request.get("operation"))
        if method is None:
            raise ValueError("Unknown serving operation")
        return method(**{key: value for key, value in request.items() if key != "operation"})
