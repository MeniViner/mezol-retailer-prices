"""Adapters for A's audit, legacy Pages and C's portable records."""
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
import gzip
from hashlib import sha256 as sha256_digest
import re
from pathlib import Path
from zoneinfo import ZoneInfo

from audit import directory_rows, stamp, strict_json
from audit_identity import gln_checksum, metadata_text, split_key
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
    def __init__(self, audit_root, *, pages=None, incremental=None, history=None, store_directory=None):
        self.paths = tuple(Path(path) if path is not None else None for path in (
            audit_root, pages, incremental, history,
        ))
        self.registry = load(self.paths[0] / "identity-registry.json")
        self.health = load(self.paths[0] / "health.json")
        if any(doc["schema_version"] != "1.0.0" for doc in (self.registry, self.health)):
            raise ValueError("Expected audit v1.0.0")
        if instant(self.registry["generated_at"]) != instant(self.health["generated_at"]):
            raise ValueError("Audit health and identity must describe one snapshot")
        for alias, claim in self.registry["aliases"].items():
            if claim.get("status") != "verified":
                continue
            # Old v1 registries may have accepted identical placeholder strings.
            # Reject the whole registry, including direct reads of the bound target.
            row = self.registry["stores"].get(alias, {})
            source, _, number = split_key(alias)
            other, _, other_number = split_key(claim["target"])
            if (source != other or number != other_number or not metadata_text(row.get("address"))
                    or not metadata_text(row.get("name"))):
                raise ValueError("Alias needs a new audit with verified branch metadata")
        self.thresholds = self.health["thresholds"]
        if (not 0 < self.thresholds["fresh_hours"] <= self.thresholds["stale_hours"]
                or not 0 <= self.thresholds["future_tolerance_minutes"]):
            raise ValueError("Invalid audit freshness thresholds")
        self._indexes = {}
        self.locations = {}
        self.directory_source = None
        self.directory_day = None
        if store_directory is not None:
            with Path(store_directory).open("rb") as stream:
                raw = stream.read(8_000_001)
            if len(raw) > 8_000_000:
                raise ValueError("Store directory exceeds the audit input limit")
            doc, errors = strict_json(raw), []
            self.locations = directory_rows(doc, errors)
            if errors or not isinstance(doc.get("day"), str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", doc["day"]):
                raise ValueError("Invalid store directory")
            self.directory_day = date.fromisoformat(doc["day"])
            self.directory_source = {"source": "national_directory", "day": doc["day"], "sha256": sha256(raw)}

    def city_label(self, key, identity, clock):
        city = str(identity.get("city") or "").strip()
        if not city or city == "ללא עיר מזוהה":
            return {"label": None, "code": None, "provenance": None}
        if not city.isdecimal():
            return {"label": city, "code": None, "provenance": {"source": identity.get("metadata_source")}}
        row = self.locations.get(key, {})
        label = (row.get("city") or "").strip()
        if (self.directory_day and self.directory_day <= stamp(clock).astimezone(ZoneInfo("Asia/Jerusalem")).date()
                and identity.get("identity_status") == "resolved"
                and row.get("gln") == identity.get("gln") and row.get("city_inferred") is False
                and str(row.get("city_code")) == city and label and not label.isdecimal()
                and label != "ללא עיר מזוהה"):
            return {"label": label, "code": city, "provenance": self.directory_source}
        return {"label": None, "code": city, "provenance": None}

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
        seen = set()
        for entry in sorted(doc["partitions"], key=lambda entry: entry["path"]):
            path = (directory / entry["path"]).resolve()
            if (not path.is_relative_to(directory.resolve()) or not path.name.endswith(".jsonl.gz")
                    or path in seen):
                raise ValueError("Invalid incremental history partition")
            seen.add(path)
            if (any(type(entry[k]) is not int or entry[k] < 1 for k in ("events", "jsonl_bytes", "gzip_bytes"))
                    or path.stat().st_size != entry["gzip_bytes"] or entry["events"] > entry["jsonl_bytes"]):
                raise ValueError("Incorrect history partition size")
            remaining = entry["jsonl_bytes"]
            digest = sha256_digest()
            with gzip.open(path, "rb") as stream:
                for _ in range(entry["events"]):
                    line = stream.readline(min(1_000_001, remaining + 1))
                    if not line.endswith(b"\n") or len(line) > min(1_000_000, remaining):
                        raise ValueError("Invalid history record length")
                    remaining -= len(line)
                    digest.update(line)
                    yield strict_json(line)
                if remaining or stream.read(1):
                    raise ValueError("History partition differs from its declared size or count")
            if "jsonl_sha256" in entry and entry["jsonl_sha256"] != digest.hexdigest():
                raise ValueError("History partition checksum mismatch")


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
