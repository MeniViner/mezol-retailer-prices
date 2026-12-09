"""Adapters for A's audit, legacy Pages and C's portable records."""
from collections import defaultdict
from dataclasses import dataclass, field
import gzip
import re
from pathlib import Path

from audit import stamp, strict_json
from audit_identity import gln_checksum, split_key
from incremental.model import gtin, instant
from object_storage.backends import sha256

from .model import unpacked


def load(path):
    return strict_json(path.read_bytes())


def scope_key(scope):
    if not isinstance(scope, list) or len(scope) != 4:
        raise ValueError("Invalid incremental store scope")
    source, gln, sub, number = scope
    key = f"{source}|{sub}|{number}"
    if "|".join(split_key(key)) != key or not isinstance(gln, str):
        raise ValueError("Expected normalized incremental store scope")
    return key


def _paths(root, key, extension):
    source, sub, number = split_key(key)
    folder = root / source.replace(":", "-")
    return folder / "index.json", folder / f"{sub}-{number}.{extension}"


@dataclass
class InputStore:
    kind: str | None = None
    state: str = "prices_not_loaded"
    source_timestamp: str | None = None
    promotion_baseline_at: str | None = None
    prices: list = field(default_factory=list)
    promotions: list = field(default_factory=list)


class Sources:
    def __init__(self, audit_root, *, pages=None, incremental=None, history=None):
        self.paths = tuple(Path(path) if path is not None else None for path in (
            audit_root, pages, incremental, history,
        ))
        self.registry = load(self.paths[0] / "identity-registry.json")
        self.health = load(self.paths[0] / "health.json")
        if any(doc["schema_version"] != "1.0.0" for doc in (self.registry, self.health)):
            raise ValueError("Expected audit v1.0.0")
        if instant(self.registry["generated_at"]) != instant(self.health["generated_at"]):
            raise ValueError("Audit health and identity must describe one snapshot")
        self.thresholds = self.health["thresholds"]
        if (not 0 < self.thresholds["fresh_hours"] <= self.thresholds["stale_hours"]
                or not 0 <= self.thresholds["future_tolerance_minutes"]):
            raise ValueError("Invalid audit freshness thresholds")
        self._indexes = {}

    def identity(self, key):
        split_key(key)
        identity = self.registry["stores"].get(key, {})
        health = self.health["stores"].get(key)
        if health and any(health[field] != identity.get(field) for field in ("canonical_id", "identity_status")):
            raise ValueError(f"Audit identity and health disagree for {key}")
        if identity.get("identity_status") == "resolved" and (
            not isinstance(identity.get("canonical_id"), str)
            or not re.fullmatch(r"mezol:store:v1:[0-9]{13}:[0-9]+:[0-9]+", identity["canonical_id"])
            or not gln_checksum(identity.get("gln"))
            or not identity["canonical_id"].startswith(f"mezol:store:v1:{identity['gln']}:")
        ):
            raise ValueError(f"Resolved identity is malformed for {key}")
        return identity

    def members(self, keys):
        """Select one input store per canonical identity and retain quarantined keys."""
        candidates = defaultdict(set)
        unresolved = []
        for key in sorted(set(keys)):
            identity = self.identity(key)
            ident = identity.get("canonical_id")
            if identity.get("identity_status") != "resolved" or ident is None:
                unresolved.append(key)
                continue
            alias = self.registry["aliases"].get(key, {})
            candidates[ident].add(key)
            if alias.get("status") == "verified":
                target = alias["target"]
                binding = self.identity(target)
                if (binding.get("canonical_id") != ident or binding.get("identity_status") != "resolved"
                        or binding.get("gln") != identity["gln"]):
                    raise ValueError(f"Audit alias identity and target disagree for {key}")
                candidates[ident].add(target)
        resolved = {}
        for ident, options in sorted(candidates.items()):
            # Use an explicit normalized source for this scope if provided.
            c_keys = [key for key in sorted(options) if self.has_incremental(key)]
            pages_keys = [key for key in sorted(options) if key in self.health["stores"]]
            if len(c_keys) > 1 or len(pages_keys) > 1:
                raise ValueError(f"Multiple input scopes for canonical store {ident}")
            resolved[ident] = (c_keys or pages_keys or sorted(options))[0]
        return resolved, unresolved

    def has_incremental(self, key):
        return self.paths[2] is not None and _paths(self.paths[2], key, "json")[1].is_file()

    def store(self, key):
        source, sub, number = split_key(key)
        identity = self.identity(key)
        scope = [source, identity["gln"], sub, number]
        if self.has_incremental(key):
            return self._incremental(key, scope)
        if self.paths[1] is None:
            return InputStore()
        return self._pages(key, scope)

    def _incremental(self, key, scope):
        path = _paths(self.paths[2], key, "json")[1]
        doc = load(path)
        if type(doc["schema"]) is not int or doc["schema"] != 1 or doc["scope"] != scope:
            raise ValueError(f"Invalid normalized snapshot or scope for {key}")
        baselines = {family: instant(doc[field]) if doc[field] is not None else None
                     for family, field in (("price", "price_baseline_at"), ("promo", "promotion_baseline_at"))}
        records = defaultdict(list)
        seen = set()
        for record in doc["records"]:
            family = record["family"]
            identity = family, record["key"]
            if (type(record["version"]) is not int or record["version"] != 1 or record["scope"] != scope
                    or family not in baselines or baselines[family] is None or identity in seen
                    or type(record["expired"]) is not bool):
                raise ValueError(f"Invalid or duplicate current record for {key}")
            seen.add(identity)
            instant(record["effective_at"])
            instant(record["provenance"]["published_at"])
            if family == "promo" and record["key"] != record["value"]["promotion_id"]:
                raise ValueError(f"Promotion key does not match its source record for {key}")
            if not record["expired"]:
                records[family].append(record)
        return InputStore(
            "incremental", "available" if baselines["price"] else "prices_not_loaded",
            baselines["price"], baselines["promo"], records["price"], records["promo"],
        )

    def _pages(self, key, scope):
        audit = self.health["stores"].get(key, {})
        index, path = _paths(self.paths[1], key, "gz")
        if not audit or audit["availability"] not in ("verified", "indexed_unverified"):
            return InputStore("pages", "audit_unavailable", audit.get("source_timestamp"))
        if not index.is_file() or not path.is_file():
            return InputStore("pages", source_timestamp=audit["source_timestamp"])
        if index not in self._indexes:
            self._indexes[index] = load(index)["stores"]
        entry = self._indexes[index].get(key)
        if not entry or entry["sha256"] != audit["sha256"]:
            raise ValueError(f"Pages input no longer matches the audit snapshot for {key}")
        with path.open("rb") as stream:
            payload = stream.read(8_000_001)
        if len(payload) > 8_000_000 or sha256(payload) != entry["sha256"]:
            raise ValueError(f"Invalid Pages shard bytes for {key}")
        doc = unpacked(payload, limit=90_000_000)
        if (doc["key"] != key or doc["gln"] != scope[1]
                or any(doc[field] != entry[field] for field in ("file", "gln", "stamp"))
                or len(doc["rows"]) != entry["count"] or not doc["rows"]):
            raise ValueError(f"Incorrect Pages shard binding for {key}")
        timestamp = stamp(doc["stamp"], legacy=True)
        audited = stamp(audit["source_timestamp"])
        if timestamp != audited:
            raise ValueError(f"Pages source timestamp does not match audit for {key}")
        prices = [pages_record(row, scope) for row in doc["rows"]]
        return InputStore("pages", "available", audit["source_timestamp"], prices=prices)

    def history_events(self):
        directory = self.paths[3]
        if directory is None:
            return
        doc = load(directory / "manifest.json")
        if type(doc["version"]) is not int or doc["version"] != 1:
            raise ValueError("Unsupported incremental history version")
        for entry in sorted(doc["partitions"], key=lambda entry: entry["path"]):
            path = (directory / entry["path"]).resolve()
            if not path.is_relative_to(directory.resolve()) or not path.name.endswith(".jsonl.gz"):
                raise ValueError("Invalid incremental history partition")
            with gzip.open(path, "rb") as stream:
                for _ in range(entry["events"]):
                    yield strict_json(stream.readline(1_000_001))
                if stream.read(1):
                    raise ValueError("History partition exceeded claimed event count")


def pages_record(row, scope):
    key, label, quantity, unit, manufacturer, price, weighted = row
    if not isinstance(key, str) or not isinstance(label, str) or not label or type(weighted) is not bool:
        raise ValueError("Invalid legacy product")
    prefix = f"{scope[1]}-"
    local = key.startswith(prefix)
    code = key[len(prefix):] if local else key
    item_type = None if local else "1"
    code_gtin = None if local or not code.isascii() or not code.isdigit() else gtin(code, item_type, weighted)
    if not local and code_gtin is None:
        raise ValueError("Invalid legacy product barcode")
    product = {
        "retailer_item_code": code, "gtin": code_gtin, "item_type": item_type, "name": label,
        "manufacturer": manufacturer, "weighted": weighted, "quantity": quantity, "quantity_unit": unit,
        "quantity_in_package": None, "quantity_in_package_raw": None,
    }
    return {"scope": scope, "key": key, "value": {
        "product": product, "price_cents": price, "unit_price_cents": None, "allows_discount": None,
    }}
