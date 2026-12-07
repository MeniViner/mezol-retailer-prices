"""Compare one real regional basket across physical representations, with local I/O."""
import argparse
from collections import Counter, defaultdict
import gzip
from pathlib import Path
from statistics import median
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter
import tracemalloc

from audit import strict_json
from audit_identity import split_key
from incremental.model import compact
from incremental.promotions import quote
from object_storage.__main__ import release_files, repository
from object_storage.backends import sha256
from object_storage.forecast import forecast
from object_storage.releases import encode

from .build import build, promotion_links
from .model import MANIFEST, bucket, identify, packed, price_path, store_path, unpacked
from .query import DirectoryReader, Engine, ReleaseReader
from .sources import Sources, load, pages_record, scope_key


class Wire:
    """Count actual stored object bodies read, with a per-scenario byte cache."""

    def __init__(self):
        self.touched = {}
        self.cache = {}

    def read(self, path):
        if path not in self.cache:
            body = path.read_bytes()
            self.touched[path] = len(body)
            self.cache[path] = body
        return self.cache[path]


class CountedReader:
    def __init__(self, reader):
        self.reader = reader
        self.release_id = reader.release_id
        self.paths = {}

    def read(self, path):
        body = self.reader.read(path)
        if body is not None:
            self.paths[path] = len(body)
        return body


def measured(query, expected, repeat):
    def run(samples):
        times = []
        result = None
        for session in samples:
            started = perf_counter()
            result = query(session)
            times.append((perf_counter() - started) * 1000)
            if result != expected:
                raise AssertionError("Result differs from the original source price matrix")
        return round(median(times), 3)

    cold = run(Wire() for _ in range(repeat))
    session = Wire()
    query(session)
    touched = session.touched.copy()
    warm = run(session for _ in range(repeat))
    if session.touched != touched:
        raise AssertionError("Warm query read additional bytes")
    tracemalloc.start()
    try:
        query(Wire())
        _, memory = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return {"cold_ms": cold, "warm_ms": warm, "cold_body_bytes": sum(touched.values()),
            "cold_gets": len(touched), "warm_body_bytes": 0, "warm_gets": 0,
            "cold_python_peak_bytes": memory}


def pages_files(pages, key):
    source, sub, number = split_key(key)
    folder = pages / source.replace(":", "-")
    return folder / "index.json", folder / f"{sub}-{number}.gz"


def projection(pages, sources, regions):
    all_rows = {}
    for region, keys in sorted(regions.items()):
        rows = []
        for store, key in sources.members(keys)[0].items():
            _, path = pages_files(pages, key)
            if not path.is_file():
                continue
            doc = unpacked(path.read_bytes(), limit=90_000_000)
            source, sub, number = split_key(key)
            scope = [source, doc["gln"], sub, number]
            for row in doc["rows"]:
                product = pages_record(row, scope)["value"]["product"]
                ident, _, _ = identify(product, scope, "pages", store)
                rows.append((ident, store, row[5], row[0], product["gtin"] or ident))
        all_rows[region] = rows
    return all_rows


def legacy_query(wire, pages, sites, witness):
    outcome = {}
    for store, key in sites.items():
        index, path = pages_files(pages, key)
        entry = load_index(wire.read(index))[key]
        data = wire.read(path)
        if sha256(data) != entry["sha256"]:
            raise ValueError("Legacy source index and bytes differ")
        for row in unpacked(data, limit=90_000_000)["rows"]:
            ident = witness.get((store, row[0]))
            if ident:
                outcome[ident, store] = row[5]
    return outcome


def load_index(body):
    return strict_json(body)["stores"]


def values(rows, products, stores):
    return {(product, store): cents for product, store, cents in rows if product in products and store in stores}


def sqlite_writer(path, rows):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE price(id TEXT, store TEXT, cents INTEGER, PRIMARY KEY(id,store)) WITHOUT ROWID")
        db.executemany("INSERT INTO price VALUES(?,?,?)", rows)
    db.close()


def parquet_writer(path, rows):
    import duckdb
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("CREATE TABLE price(id VARCHAR, store VARCHAR, cents INTEGER)")
        # Load the same projection in one bulk operation.
        csv = path.with_suffix(".csv")
        csv.write_text("id,store,cents\n" + "".join(f"{ident},{store},{cents}\n" for ident, store, cents in rows))
        db.execute("INSERT INTO price SELECT * FROM read_csv(?, columns={'id':'VARCHAR','store':'VARCHAR','cents':'INTEGER'})",
                   (str(csv),))
        db.execute("COPY (SELECT * FROM price ORDER BY id,store) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                   (str(path),))
        csv.unlink()


def select_database(wire, path, products, scratch):
    import duckdb
    # Model a downloadable immutable whole-region file. SQL applies the IN
    # predicate locally; this variant does not model remote Parquet range reads.
    data = wire.read(path)
    slots = ",".join("?" for _ in products)
    if path.suffix != ".parquet":
        if path.name.endswith(".sqlite.gz"):
            data = gzip.decompress(data)
        with sqlite3.connect(":memory:") as db:
            db.deserialize(data)
            rows = db.execute(f"SELECT id,store,cents FROM price WHERE id IN ({slots})", sorted(products)).fetchall()
        db.close()
    else:
        scratch.write_bytes(data)
        with duckdb.connect(config={"threads": 1}) as db:
            rows = db.execute(f"SELECT id,store,cents FROM read_parquet(?) WHERE id IN ({slots})",
                              [str(scratch), *sorted(products)]).fetchall()
    return rows


def build_alternative(root, name, write):
    path = root / name
    path.mkdir()
    started = perf_counter()
    write(path)
    files = sorted(path.iterdir())
    return path, {"build_ms": round((perf_counter() - started) * 1000, 3), "objects": len(files),
                  "stored_bytes": sum(file.stat().st_size for file in files)}


def write_gtin_buckets(root, all_rows):
    buckets = defaultdict(list)
    for rows in all_rows.values():
        for row in rows:
            buckets[bucket(row[4])].append(row[:3])
    for index, rows in sorted(buckets.items()):
        (root / f"{index}.gz").write_bytes(packed(sorted(rows)))


def write_region_representation(root, all_rows, extension, write):
    for region, rows in all_rows.items():
        if rows:
            write(root / f"{region}.{extension}", sorted(row[:3] for row in rows))


def reply_prices(reply):
    return {(line["product_id"], store): offer["price_cents"] for line in reply["lines"]
            for store, offer in line["stores"].items() if offer["price_status"] == "listed"}


def measure_serving(source, request, expected, repeat, repo=None):
    cold_times, warm_times = [], []
    paths, reply = {}, None

    def reader():
        return ReleaseReader(repo) if repo is not None else DirectoryReader(source)

    measurement = {}
    for index in range(repeat):
        if repo is not None:
            repo.store.attempts.clear()
        started = perf_counter()
        read = CountedReader(reader())
        engine = Engine(read)
        reply = engine.execute(request)
        cold_times.append((perf_counter() - started) * 1000)
        paths = read.paths.copy()
        if repo is not None:
            measurement["cold_body_bytes"] = repo.store.attempts["serving_bytes"]
            measurement["cold_gets"] = repo.store.attempts["class_b"]
            repo.store.attempts.clear()
        read.paths.clear()
        started = perf_counter()
        warm = engine.execute(request)
        warm_times.append((perf_counter() - started) * 1000)
        if reply_prices(reply) != expected or reply != warm or read.paths or (
            repo is not None and repo.store.attempts["class_b"]
        ):
            raise AssertionError(f"Cold/warm serving result differs on repeat {index}")
    if repo is None:
        measurement.update(cold_body_bytes=sum(paths.values()), cold_gets=len(paths))
    tracemalloc.start()
    try:
        Engine(reader()).execute(request)
        _, memory = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return {**measurement, "cold_ms": round(median(cold_times), 3), "warm_ms": round(median(warm_times), 3),
            "warm_body_bytes": 0, "warm_gets": 0, "cold_python_peak_bytes": memory,
            "body_reads": paths, "response_json_bytes": len(encode(reply)),
            "response_gzip_bytes": len(packed(reply))}, reply


def verify_coverage(output, sources, at, regions):
    reader = CountedReader(DirectoryReader(output))
    engine = Engine(reader)
    stale_store, key = next(iter(sources.members(regions["netanya"])[0].items()))
    original = sources.store(key).prices[0]
    stale_ident, _, _ = identify(original["value"]["product"], original["scope"], "pages", stale_store)
    lines = [{"product_id": stale_ident}]
    stale = engine.basket(lines, ["netanya"], at=at)
    stale_row = stale["lines"][0]["stores"][stale_store]
    quarantined = engine.basket(lines, ["hod-hasharon"], at=at)
    if (stale_row["price_cents"] != original["value"]["price_cents"]
            or stale_row["freshness"]["status"] != "stale" or quarantined["stores"]
            or len(quarantined["unresolved_stores"]) != 1):
        raise AssertionError("Published sample must include stale and unresolved coverage")
    reader.paths.clear()
    started = perf_counter()
    search = engine.search("חלב")
    search_ms = (perf_counter() - started) * 1000
    search_bytes = sum(reader.paths.values())
    if not search["products"]:
        raise AssertionError("Real sample returned no Hebrew search matches")
    result = {
        "stale_sample": {"region": "netanya", "product_id": stale_ident, "store": stale_store,
                         "source_freshness": stale_row["freshness"], "price_cents": stale_row["price_cents"]},
        "unresolved_sample": sorted(quarantined["unresolved_stores"]),
        "hebrew_search": {"query": "חלב", "returned": len(search["products"]),
                          "body_bytes_with_pinned_manifest": search_bytes, "single_cold_ms": round(search_ms, 3)},
    }
    for region, keys in sorted(regions.items()):
        for store, key in sources.members(keys)[0].items():
            if not sources.has_incremental(key):
                continue
            snapshot = sources.store(key)
            promos, _ = promotion_links(snapshot.promotions)
            for record in snapshot.prices:
                product = record["value"]["product"]
                original_promos = promos.get(product["retailer_item_code"], [])
                if not original_promos:
                    continue
                ident, _, _ = identify(product, record["scope"], "incremental", store)
                if "promotion" not in result:
                    reply = engine.basket([{"product_id": ident}], [region], at=at)
                    row = reply["lines"][0]["stores"][store]
                    unverified = next((offer for offer in row["promotions"]
                                       if offer["eligibility"] == "conditions_unverified"), None)
                    if unverified:
                        if (unverified["terms"] not in [entry["value"] for entry in original_promos]
                                or unverified["offer_total_cents"] is not None
                                or row["price_cents"] != record["value"]["price_cents"]):
                            raise AssertionError("Serving differs from incremental promotion source")
                        result["promotion"] = {
                            "region": region, "store": store, "product_id": ident,
                            "promotion_id": unverified["terms"]["promotion_id"],
                            "eligibility": unverified["eligibility"], "offer_total_cents": None,
                            "unsupported_reasons": unverified["terms"]["unsupported_reasons"],
                        }
                if "verified_eligibility" not in result:
                    for entry in original_promos:
                        rule = entry["value"]["rule"]
                        if rule is None:
                            continue
                        units = rule["quantity"]
                        expected = quote(entry, record, at=at, quantity=units)
                        if expected.status != "eligible":
                            continue
                        reply = engine.basket([{"product_id": ident, "quantity": units}], [region], at=at)
                        row = reply["lines"][0]["stores"][store]
                        match = next((offer for offer in row["promotions"] if offer["terms"] == entry["value"]), None)
                        if match is None or (match["eligibility"], match["offer_total_cents"]) != (
                            expected.status, expected.offer_total_cents,
                        ):
                            raise AssertionError("Serving eligibility differs from the verified C rule")
                        result["verified_eligibility"] = {
                            "region": region, "store": store, "product_id": ident, "quantity": units,
                            "promotion_id": entry["key"], "offer_total_cents": expected.offer_total_cents,
                        }
                        break
                if "promotion" in result and "verified_eligibility" in result:
                    break
            if "price_history" in result:
                continue
            for event in sources.history_events():
                if (event["family"] != "price" or scope_key(event["scope"]) != key
                        or event["before"] is None or event["after"] is None
                        or event["before"]["price_cents"] == event["after"]["price_cents"]):
                    continue
                ident, _, _ = identify(event["after"]["product"], event["scope"], "incremental", store)
                events = engine.history(ident, [region], store_ids=[store])["events"]
                if dict(event, store_id=store) not in events:
                    raise AssertionError("Serving differs from incremental history event")
                result["price_history"] = {
                    "region": region, "store": store, "product_id": ident, "event_id": event["id"],
                    "before_cents": event["before"]["price_cents"], "after_cents": event["after"]["price_cents"],
                }
                break
    if sources.paths[2] and "promotion" not in result:
        raise AssertionError("Normalized sample must include an unverified linked promotion")
    if sources.paths[3] and "price_history" not in result:
        raise AssertionError("Normalized sample must include one actual price change")
    return result


def benchmark(args, scratch):
    pages = args.pages
    regions = load(pages / "regions.json")
    if args.additional_regions:
        regions.update(load(args.additional_regions))
    sources = Sources(args.audit, pages=pages, incremental=args.incremental, history=args.history)
    all_rows = projection(pages, sources, regions)
    region = "ashkelon"
    totals = Counter(row[0] for row in all_rows[region])
    # Deterministic selection with both common items and gaps.
    preferred = [ident for ident, count in sorted(totals.items()) if count >= 3][:16]
    preferred.extend(ident for ident, count in sorted(totals.items()) if count == 1 and len(preferred) < 20)
    if len(preferred) != 20:
        raise ValueError("The sample cannot form a 20-item basket")
    products = set(preferred)
    stores = sources.members(regions[region])[0]
    witness = {(store, key): ident for ident, store, _, key, _ in all_rows[region] if ident in products}
    expected = legacy_query(Wire(), pages, stores, witness)
    configured = {"legacy_pages": measured(
        lambda wire: legacy_query(wire, pages, stores, witness), expected, args.repeat)}
    configured["legacy_pages"].update(
        build_ms=None, objects=len(load(pages / "capture.json")["requests"]),
        stored_bytes=sum(ref["size"] for ref in load(pages / "capture.json")["requests"].values()),
    )

    folder, sizing = build_alternative(scratch, "gtin-national-buckets",
                                       lambda root: write_gtin_buckets(root, all_rows))
    indexes = sorted({bucket(ident) for ident in products})
    gtin_indexes = sorted({bucket(key) for ident, _, _, _, key in all_rows[region] if ident in products})
    configured["gtin_national_buckets"] = {**sizing, **measured(lambda wire: values(
        (row for index in gtin_indexes for row in unpacked(wire.read(folder / f"{index}.gz"))),
        products, stores), expected, args.repeat)}

    def gzip_writer(path, rows):
        path.write_bytes(packed(rows))

    def compressed_sqlite(path, rows):
        original = path.with_suffix("")
        sqlite_writer(original, rows)
        path.write_bytes(gzip.compress(original.read_bytes(), compresslevel=5, mtime=0))
        original.unlink()

    for name, extension, writer in (
        ("region_gzip", "gz", gzip_writer), ("region_parquet", "parquet", parquet_writer),
        ("region_sqlite", "sqlite", sqlite_writer),
        ("region_sqlite_gzip", "sqlite.gz", compressed_sqlite),
    ):
        folder, sizing = build_alternative(scratch, name, lambda root: write_region_representation(
            root, all_rows, extension, writer))
        path = folder / f"{region}.{extension}"
        if extension == "gz":
            def read_rows(wire):
                return unpacked(wire.read(path))
        else:
            def read_rows(wire):
                return select_database(wire, path, products, scratch / "query.parquet")
        configured[name] = {**sizing, **measured(lambda wire: values(
            read_rows(wire), products, stores), expected, args.repeat)}

    output = scratch / "serving"
    started = perf_counter()
    build(sources, regions, output, as_of=args.as_of)
    runtime_config = scratch / "storage.json"
    runtime_config.write_bytes(encode({"runtime_dir": str(scratch / "object-store"), "namespace": "serving-sample"}))
    build_ms = round((perf_counter() - started) * 1000, 3)
    repo = repository(runtime_config, allow_s3=False)
    files = release_files(output)
    started = perf_counter()
    receipt = repo.publish(files, apply=True)
    publish_ms = round((perf_counter() - started) * 1000, 3)
    request = {"operation": "basket", "at": args.as_of, "regions": [region],
               "lines": [{"product_id": ident} for ident in preferred]}
    direct, _ = measure_serving(output, request, expected, args.repeat)
    staged, reply = measure_serving(output, request, expected, args.repeat, repo)
    expected_paths = {MANIFEST, store_path(region), *(price_path(region, index) for index in indexes)}
    if direct["body_reads"].keys() != expected_paths or staged["body_reads"] != direct["body_reads"]:
        raise AssertionError("Serving fetched objects outside the requested region and product buckets")
    bucket_count = sum(len(unpacked((output / path).read_bytes())) for path in expected_paths
                       if path.startswith(f"{MANIFEST.rsplit('/', 1)[0]}/regions/{region}/prices/"))
    snapshot = repo.open_release(serving=False)
    release_manifest = encode({"schema": 1, "objects": {key: vars(ref) for key, ref in snapshot.objects.items()}})
    if sha256(release_manifest) != snapshot.id:
        raise AssertionError("D release manifest size cannot be reconstructed")
    size = sum(ref.size for ref in snapshot.objects.values()) + len(release_manifest)
    sizing = {"build_ms": build_ms, "objects": len(files), "stored_bytes": size - len(release_manifest)}
    configured["regional_static_buckets"] = {**sizing, **direct}
    configured["regional_batched_d"] = {**sizing, **staged, "publish_ms": publish_ms,
                                        "release_manifest_bytes": len(release_manifest)}
    costs = {}
    for users in (100, 1000, 10000):
        cases = {}
        for label, count in (("all_cold", staged["cold_gets"]), ("reused_release", direct["cold_gets"] - 1)):
            cases[label] = forecast(size, len(files) + 1, 16, 20, 2, users, count, 100)
        cases["ten_percent_origin_misses"] = forecast(
            size, len(files) + 1, 16, 20, 2, users, staged["cold_gets"], 10,
        )
        costs[str(users)] = cases
    coverage = verify_coverage(output, sources, args.as_of, regions)
    object_sizes = Counter()
    for path, ref in snapshot.objects.items():
        parts = path.split("/")
        family = parts[4] if parts[3] == "catalog" else (
            "history" if parts[0] == "history" else parts[5] if len(parts) > 6 else "metadata"
        )
        object_sizes[family] += ref.size
    manifest_bytes = (output / MANIFEST).read_bytes()
    result = {
        "capture": load(pages / "capture.json"), "as_of": args.as_of, "repeat": args.repeat,
        "published_legacy_rows": {region: len(rows) for region, rows in all_rows.items()},
        "normalized_regions": sorted(load(args.additional_regions)) if args.additional_regions else [],
        "region": region, "basket_products": len(products), "stores": len(stores),
        "matched_price_cells": len(expected), "missing_cells": len(products) * len(stores) - len(expected),
        "price_buckets": len(indexes), "products_in_read_price_buckets": bucket_count,
        "sample_release": receipt["release"], "representations": configured, "costs": costs,
        "source_state_checks": coverage, "stored_bytes_by_family": dict(sorted(object_sizes.items())),
    }
    return result, manifest_bytes, request, reply


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit", required=True, type=Path)
    parser.add_argument("--pages", required=True, type=Path)
    parser.add_argument("--incremental", type=Path)
    parser.add_argument("--history", type=Path)
    parser.add_argument("--additional-regions", type=Path)
    parser.add_argument("--as-of", required=True)
    parser.add_argument("--repeat", type=int, default=7)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.repeat <= 30:
        parser.error("--repeat must be between 1 and 30")
    args.output.mkdir(parents=True, exist_ok=False)
    with TemporaryDirectory(prefix="mezol-serving-bench-") as temp:
        report, manifest, request, reply = benchmark(args, Path(temp))
        for name, data in (("metrics.json", report), ("basket-request.json", request), ("basket-result.json", reply)):
            (args.output / name).write_text(compact(data) + "\n", encoding="utf-8")
        (args.output / "manifest.example.json").write_bytes(manifest + b"\n")


if __name__ == "__main__":
    main()
