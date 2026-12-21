"""Deterministic publication assembly with disk-backed sorting and grouping."""
from collections import defaultdict
from contextlib import closing
from itertools import groupby
from json import loads as decode
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from incremental.model import compact, instant
from object_storage.releases import encode

from .discovery import search_words
from .model import (BUCKETS, MANIFEST, PRODUCT, REGION, bucket, catalog_path, comparable_price, history_path,
                    identify, merged_metadata, packed, price_basis, price_path, promo_bucket, promo_path,
                    promo_shard_path, store_path, validated_previous_ids)
from .sources import scope_key

DDL = """
CREATE TABLE catalog (
    id TEXT PRIMARY KEY, barcode_bucket INTEGER, product_bucket INTEGER NOT NULL,
    signature TEXT NOT NULL, metadata TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE search (
    bucket INTEGER, id TEXT, PRIMARY KEY (bucket,id)
) WITHOUT ROWID;
CREATE TABLE catalog_regions (
    id TEXT, region TEXT, PRIMARY KEY (id,region)
) WITHOUT ROWID;
CREATE INDEX barcode ON catalog (barcode_bucket,id);
CREATE INDEX product ON catalog (product_bucket,id);
CREATE TABLE prices (
    region TEXT, bucket INTEGER, id TEXT, store TEXT, value TEXT NOT NULL,
    PRIMARY KEY (region,bucket,id,store)
) WITHOUT ROWID;
CREATE TABLE history (
    region TEXT, bucket INTEGER, id TEXT, observed_at TEXT, event_id TEXT, value TEXT NOT NULL,
    PRIMARY KEY (region,bucket,id,observed_at,event_id)
) WITHOUT ROWID;
CREATE TABLE aliases (
    previous_id TEXT PRIMARY KEY, id TEXT NOT NULL
) WITHOUT ROWID;
"""


def write(root, path, body):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(body)


def identity_fields(identity):
    return {field: identity.get(field) for field in (
        "name", "city", "address", "gln", "identity_status", "metadata_source", "classification_hints",
        "physical_status", "closure_status", "missing_metadata", "issues",
    )}


def audit_fields(health):
    return {field: health.get(field) for field in (
        "availability", "status", "source_timestamp", "observed_at", "fetched_at",
        "last_direct_success_at", "last_any_success_at", "retained", "provenance", "sha256",
    )}


def promotion_links(records):
    by_item = defaultdict(list)
    unattributed = []
    for record in records:
        terms = record["value"]
        codes = {item["retailer_item_code"] for group in terms["groups"] for item in group["items"]}
        if terms["rule"] is not None:
            codes.add(terms["rule"]["retailer_item_code"])
        if not codes:
            unattributed.append(record)
        for code in sorted(codes):
            by_item[code].append(record)
    return by_item, unattributed


def offer(record, kind, promos):
    value = record["value"]
    price = value["price_cents"]
    if type(price) is not int or price <= 0:
        raise ValueError("Price must be positive integer ILS cents")
    product = value["product"]
    own_code = product["retailer_item_code"]
    if kind == "incremental" and (record["key"] != own_code or value["currency"] != "ILS"):
        raise ValueError("Incorrect incremental price binding or currency")
    result = {
        "price_cents": price, "retailer_item_code": own_code, "item_type": product["item_type"],
        "price_basis": price_basis(product), "allows_discount": value["allows_discount"],
        "comparable_unit_price": comparable_price(product, price),
        "source_unit_price_cents": value["unit_price_cents"],
        "source_unit_of_measure": product.get("unit_of_measure"),
    }
    if kind == "incremental":
        result.update(source_timestamp=record["source_timestamp"], effective_at=record["effective_at"],
                      observed_at=record["observed_at"], provenance=record["provenance"])
    if promos:
        result["promo_ids"] = [record["key"] for record in promos]
    return result


def write_store(root, db, sources, region, store, key, clock, *, compact_search):
    identity = sources.identity(key)
    snapshot = sources.store(key)
    promotions = sorted(snapshot.promotions, key=lambda record: record["key"])
    by_item, unattributed = promotion_links(promotions)
    if promotions:
        metadata = {"unattributed": [entry["key"] for entry in unattributed]}
        if compact_search:
            shards = defaultdict(dict)
            for entry in promotions:
                shards[promo_bucket(entry["key"])][entry["key"]] = entry
            for index, records in sorted(shards.items()):
                write(root, promo_shard_path(region, store, index), packed(records))
        else:
            metadata["records"] = {entry["key"]: entry for entry in promotions}
        write(root, promo_path(region, store), packed(metadata))
    for record in (*snapshot.prices, *snapshot.promotions):
        if snapshot.kind == "incremental" and instant(record["observed_at"]) > clock:
            raise ValueError(f"Incremental input is newer than the serving snapshot for {key}")
    seen = set()
    for record in sorted(snapshot.prices, key=lambda record: record["key"]):
        if record["key"] in seen:
            raise ValueError(f"Duplicate price code for {key}")
        seen.add(record["key"])
        product = record["value"]["product"]
        product_id, signature, metadata = identify(product, record["scope"], snapshot.kind, store)
        barcode_bucket = bucket(metadata["gtin"]) if metadata["gtin"] else None
        # Alias ownership is exclusive and validated before aggregation:
        # one historical ID may resolve to exactly one current identity,
        # and a historical ID must never shadow a different live product.
        for previous_id in validated_previous_ids(metadata, product_id):
            owner = db.execute("SELECT id FROM aliases WHERE previous_id=?", (previous_id,)).fetchone()
            if owner is not None and owner[0] != product_id:
                raise ValueError("Conflicting historical product ID alias")
            if db.execute("SELECT 1 FROM catalog WHERE id=?", (previous_id,)).fetchone():
                raise ValueError("Historical product ID alias shadows a live product")
            db.execute("INSERT OR IGNORE INTO aliases VALUES(?,?)", (previous_id, product_id))
        if db.execute("SELECT 1 FROM aliases WHERE previous_id=?", (product_id,)).fetchone():
            raise ValueError("Current product ID is claimed as a historical alias")
        existing = db.execute("SELECT signature,metadata FROM catalog WHERE id=?", (product_id,)).fetchone()
        if existing is not None and existing[0] != signature:
            raise ValueError("Serving product digest collision")
        if existing is None:
            db.execute("INSERT INTO catalog VALUES(?,?,?,?,?)",
                       (product_id, barcode_bucket, bucket(product_id), signature, compact(metadata)))
        else:
            # Union previous_ids across every record that merged into this
            # canonical ID; min(metadata) alone discarded aliases.
            merged = merged_metadata(decode(existing[1]), metadata)
            db.execute("UPDATE catalog SET metadata=? WHERE id=?", (compact(merged), product_id))
        db.execute("INSERT OR IGNORE INTO catalog_regions VALUES(?,?)", (product_id, region))
        words = (*search_words(metadata["name"]), *search_words(metadata["manufacturer"]))
        # A misspelt long word can still be found via its unchanged end.
        prefixes = {word[:2] for word in words if len(word) >= 2}
        prefixes.update(word[-2:] for word in words if len(word) >= 4 and word.isalpha())
        db.executemany("INSERT OR IGNORE INTO search VALUES(?,?)",
                       [(bucket(prefix), product_id) for prefix in sorted(prefixes)])
        row = offer(record, snapshot.kind, by_item.get(product["retailer_item_code"]))
        db.execute("INSERT INTO prices VALUES(?,?,?,?,?)",
                   (region, bucket(product_id), product_id, store, compact(row)))
    return {
        "id": store, "source_key": key, **identity_fields(identity),
        "city_location": sources.city_label(key, identity, clock),
        "audit": audit_fields(sources.health["stores"].get(key, {})),
        "data_kind": snapshot.kind, "price_coverage": snapshot.state,
        "source_timestamp": snapshot.source_timestamp,
        "promotion_baseline_at": snapshot.promotion_baseline_at,
        "unattributed_promotions": len(unattributed),
        "history_coverage": ("export_available" if snapshot.kind == "incremental" and sources.paths[3]
                             else "not_loaded"),
        **({"promotion_index": "store-bucket-v1"} if promotions and compact_search else {}),
    }


def write_history(db, sources, clock, history_scope):
    for event in sources.history_events():
        if event["family"] != "price":
            continue
        if type(event["version"]) is not int or event["version"] != 1:
            raise ValueError("Unsupported price history event")
        key = scope_key(event["scope"])
        selected = history_scope.get(key)
        if selected is None:
            continue
        region, store, gln = selected
        if event["scope"][1] != gln:
            raise ValueError(f"History GLN does not match the audit for {key}")
        observed = instant(event["observed_at"])
        if observed > clock:
            raise ValueError(f"History is newer than the serving snapshot for {key}")
        products = set()
        for value in (event["before"], event["after"]):
            if value is not None:
                product = value["product"]
                if product["retailer_item_code"] != event["key"]:
                    raise ValueError("History item does not match its source code")
                products.add(identify(product, event["scope"], "incremental", store)[0])
        for ident in sorted(products):
            db.execute("INSERT INTO history VALUES(?,?,?,?,?,?)",
                       (region, bucket(ident), ident, observed, event["id"], compact(dict(event, store_id=store))))


def emit_indexes(root, db, *, compact_search):
    joined = db.execute(
        "SELECT p.region,p.bucket,p.id,c.metadata,p.store,p.value "
        "FROM prices p JOIN catalog c ON c.id=p.id ORDER BY p.region,p.bucket,p.id,p.store"
    )
    for (region, index), rows in groupby(joined, key=lambda row: row[:2]):
        data = {}
        for ident, offers in groupby(rows, key=lambda row: row[2]):
            _, _, _, meta, store, value = next(offers)
            data[ident] = {
                "product": decode(meta),
                "stores": {store: decode(value), **{r[4]: decode(r[5]) for r in offers}},
            }
        write(root, price_path(region, index), packed(data))
    history = db.execute("SELECT region,bucket,id,value FROM history ORDER BY 1,2,3,observed_at,event_id")
    for (region, index), rows in groupby(history, key=lambda row: row[:2]):
        data = {ident: [decode(row[3]) for row in events] for ident, events in groupby(rows, key=lambda row: row[2])}
        write(root, history_path(region, index), packed(data))
    if compact_search:
        products = db.execute("SELECT product_bucket,id,metadata FROM catalog ORDER BY product_bucket,id")
        for index, rows in groupby(products, key=lambda row: row[0]):
            write(root, catalog_path("products", index), packed({row[1]: decode(row[2]) for row in rows}))
    postings = db.execute(
        "SELECT s.bucket,s.id,c.metadata,r.region FROM search s JOIN catalog c ON c.id=s.id "
        "JOIN catalog_regions r ON r.id=s.id ORDER BY s.bucket,s.id,r.region"
    )
    for index, rows in groupby(postings, key=lambda row: row[0]):
        listing = []
        for _, matches in groupby(rows, key=lambda row: row[1]):
            _, _, metadata, first = next(matches)
            product = decode(metadata)
            if compact_search:
                product = {key: product[key] for key in ("id", "name", "manufacturer")}
            listing.append(dict(product, listed_regions=[first, *(row[3] for row in matches)]))
        write(root, catalog_path("search", index), packed(listing))
    barcodes = db.execute(
        "SELECT barcode_bucket,metadata FROM catalog WHERE barcode_bucket IS NOT NULL ORDER BY barcode_bucket,id"
    )
    for index, rows in groupby(barcodes, key=lambda row: row[0]):
        items = [decode(row[1]) for row in rows]
        if compact_search:
            items = [{key: item[key] for key in ("id", "gtin")} for item in items]
        write(root, catalog_path("barcode", index), packed(items))
    # Historical-ID alias index, bucketed by the previous ID so a reader
    # holding a saved reference resolves it in one shard read. Provenance
    # is the release itself; the mapping is reversible via previous_ids
    # on the current product metadata.
    alias_rows = db.execute(
        "SELECT a.previous_id,a.id,c.metadata FROM aliases a JOIN catalog c ON c.id=a.id "
        "ORDER BY a.previous_id")
    by_bucket = defaultdict(dict)
    for previous_id, ident, meta in alias_rows:
        if not PRODUCT.fullmatch(previous_id):
            raise ValueError("Invalid historical product ID alias")
        by_bucket[bucket(previous_id)][previous_id] = {
            "id": ident, "previous_ids": validated_previous_ids(decode(meta), ident),
            "reason": "identity_continuity", "reversible": True,
        }
    for index, entries in sorted(by_bucket.items()):
        write(root, catalog_path("aliases", index), packed(entries))


def build(sources, regions, output, *, as_of, compact_search=False):
    """Write a fresh directory suitable for Repository.publish or storage CLI publish."""
    clock = instant(as_of)
    audited_at = instant(sources.health["generated_at"])
    if clock < audited_at:
        raise ValueError("Serving snapshot cannot precede its audit input")
    if (not isinstance(regions, dict) or not regions
            or any(not REGION.fullmatch(region) or not isinstance(keys, list)
                   or not keys for region, keys in regions.items())):
        raise ValueError("Expected region slugs mapped to nonempty arrays of audit store keys")
    destination = Path(output)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    with TemporaryDirectory(prefix=".mezol-index-", dir=destination.parent) as temp:
        scratch = Path(temp)
        root = scratch / "release"
        with closing(sqlite3.connect(scratch / "stage.db")) as db:
            db.executescript(DDL)
            metadata = {}
            covered = set()
            history_scope = {}
            for region, keys in sorted(regions.items()):
                resolved, unresolved = sources.members(keys)
                if covered.intersection(resolved):
                    raise ValueError("A canonical store appears in multiple index regions")
                covered.update(resolved)
                stores = {}
                for store, key in resolved.items():
                    row = write_store(root, db, sources, region, store, key, clock,
                                      compact_search=compact_search)
                    stores[store] = row
                    if row["history_coverage"] == "export_available":
                        history_scope[key] = (region, store, row["gln"])
                quarantine = {key: {**identity_fields(sources.identity(key)),
                                    "audit": audit_fields(sources.health["stores"].get(key, {}))}
                              for key in unresolved}
                write(root, store_path(region), packed({"stores": stores, "unresolved_stores": quarantine}))
                metadata[region] = {"resolved_stores": len(stores), "unresolved_stores": len(quarantine)}
            write_history(db, sources, clock, history_scope)
            emit_indexes(root, db, compact_search=compact_search)
            manifest = {
                "schema_version": 1, "generated_at": clock, "audit_generated_at": audited_at,
                "currency": "ILS", "encoding": "gzip-json", "buckets": BUCKETS,
                "thresholds": sources.thresholds, "regions": metadata,
                "search_index": "regional-compact-v2" if compact_search else "regional-edges-v1",
                "history_input_loaded": sources.paths[3] is not None,
            }
            write(root, MANIFEST, encode(manifest))
        root.rename(destination)
    return manifest
