"""Replay captured inputs in publication order and measure the local pilot."""
import argparse
from collections import Counter
from pathlib import Path
import json
import tempfile
from time import perf_counter

from .__main__ import read_file
from .engine import Engine
from .feed import parse_feed
from .history import export_partitions
from .model import FILE, FeedError, Source, compact
from .promotions import quote

PROFILES = {
    "shufersal": "shufersal:shufersal",
    "rami-levy": "cerberus:ramilevi",
    "good-pharm": "bina:goodpharm",
}


def replay(manifest, root):
    retailer = PROFILES[manifest["retailer"]]
    files = []
    for entry in manifest["files"]:
        name = entry["filename"]
        match = FILE.fullmatch(name)
        if not match:
            raise FeedError("Manifest includes an unrecognized file")
        source = Source(retailer, match[2], retailer, name, entry["observed_at"])
        content = read_file(root / name)
        start = perf_counter()
        batch = parse_feed(source, content)
        files.append((batch, {
            "filename": name, "kind": batch.kind, "published_at": batch.published_at,
            "sha256": batch.sha256, "scope": batch.scope,
            "bytes": len(content), "parse_seconds": round(perf_counter() - start, 4),
            "download_seconds": entry.get("seconds"), "conditional_status": entry.get("conditional_status"),
        }))
    files.sort(key=lambda item: (item[0].published_at, not item[0].full, item[0].kind))
    with tempfile.TemporaryDirectory(prefix="mezol-bench-") as temp:
        database = Path(temp) / "state.db"
        series = set()
        with Engine(database) as engine:
            by_slot = {}
            for batch, metrics in files:
                key = (batch.family, batch.scope)
                start = perf_counter()
                result = engine.apply(batch)
                metrics.update(vars(result), apply_seconds=round(perf_counter() - start, 4))
                previous_full = by_slot.get(key)
                if batch.family != "stores" and previous_full:
                    metrics["previous_full_records"] = previous_full
                    metrics["changes_percent_of_previous_full"] = round(100 * result.changes / previous_full, 2)
                if batch.full:
                    by_slot[key] = max(1, len(batch.rows))
                if batch.family != "stores" and result.status != "needs_baseline":
                    series.add(key)
            partitions = export_partitions(engine.db, Path(temp) / "history")
            operations = Counter(
                (event["family"], event["reason"])
                for (data,) in engine.db.execute("SELECT event FROM history")
                for event in [json.loads(data)]
            )
            promotion_rules = Counter()
            for key in series:
                if key[0] != "promo":
                    continue
                prices = {price["key"]: price for price in engine.current("price", key[1])}
                at = max(batch.source.observed_at for batch, _ in files if batch.scope == key[1])
                for row in engine.current(*key):
                    rule = row["value"]["rule"]
                    if rule is None:
                        promotion_rules["unsupported"] += 1
                        continue
                    promotion_rules["rule_available"] += 1
                    price = prices.get(rule["retailer_item_code"])
                    if price is None:
                        promotion_rules["no_listed_price"] += 1
                        continue
                    eligibility = quote(row, price, at=at, quantity=rule["quantity"])
                    promotion_rules[eligibility.status] += 1
        return {
            "retailer": retailer, "files": [metrics for _, metrics in files],
            "sqlite_bytes": database.stat().st_size, "history": partitions,
            "history_reasons": {"/".join(key): n for key, n in operations.items()},
            "retained_promotion_rules": dict(promotion_rules),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifests", nargs="+", type=Path)
    args = parser.parse_args()
    print(compact([replay(json.loads(path.read_text()), path.parent) for path in args.manifests]))


if __name__ == "__main__":
    main()
