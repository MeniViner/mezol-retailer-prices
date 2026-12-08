"""Transactional current state and a change-only observation ledger."""
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3

from .feed import parse_feed
from .model import FeedError, Row, VERSION, compact, instant

DDL = """
CREATE TABLE IF NOT EXISTS streams (
    family TEXT, scope TEXT, provider TEXT NOT NULL, full_at TEXT,
    PRIMARY KEY (family, scope)
);
CREATE TABLE IF NOT EXISTS slots (
    kind TEXT, scope TEXT, published_at TEXT, semantic_sha TEXT NOT NULL,
    PRIMARY KEY (kind, scope, published_at)
);
CREATE TABLE IF NOT EXISTS fingerprints (
    scope TEXT, kind TEXT, filename TEXT, sha TEXT,
    PRIMARY KEY (scope, kind, filename, sha)
);
CREATE TABLE IF NOT EXISTS rows (
    family TEXT, scope TEXT, key TEXT,
    value TEXT, published_at TEXT NOT NULL, source_at TEXT, source_raw TEXT,
    provenance TEXT NOT NULL, observed_at TEXT NOT NULL, expired INTEGER NOT NULL, ends_at TEXT,
    PRIMARY KEY (family, scope, key)
);
CREATE INDEX IF NOT EXISTS promotion_expiry ON rows (ends_at)
    WHERE family = 'promo' AND expired = 0 AND ends_at IS NOT NULL;
CREATE TABLE IF NOT EXISTS history (
    id TEXT PRIMARY KEY, retailer TEXT NOT NULL, day TEXT NOT NULL,
    observed_at TEXT NOT NULL, event TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS history_partitions ON history (retailer, day, observed_at, id);
CREATE TABLE IF NOT EXISTS retrieval (
    resource TEXT PRIMARY KEY, etag TEXT, last_modified TEXT
);
CREATE TABLE IF NOT EXISTS clock (id INTEGER PRIMARY KEY CHECK (id = 1), at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS applied_observations (
    scope TEXT PRIMARY KEY, observed_at TEXT NOT NULL
);
"""


@dataclass
class Result:
    status: str
    records: int = 0
    changes: int = 0
    stale_rows: int = 0


def provenance(batch):
    return {
        "provider": batch.source.provider,
        "filename": batch.source.filename,
        "kind": batch.kind,
        "url": batch.source.url,
        "sha256": batch.sha256,
        "published_at": batch.published_at,
        "publication_precision": batch.publication_precision,
        "observed_at": batch.source.observed_at,
    }


def price_signature(value):
    product = value["product"]
    return (
        value["price_cents"], value["unit_price_cents"], value["allows_discount"],
        product["gtin"], product["weighted"], product["quantity"],
        product["quantity_unit"], product["unit_of_measure"], product["quantity_in_package"],
        product["quantity_in_package_raw"],
    )


class Engine:
    def __init__(self, database):
        self.db = sqlite3.connect(database, isolation_level=None, timeout=15)
        self.db.row_factory = sqlite3.Row
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if version not in (0, VERSION):
            self.db.close()
            raise FeedError(f"Unsupported database version: {version}")
        self.db.executescript(DDL)
        self.db.execute(f"PRAGMA user_version = {VERSION}")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def ingest(self, source, content, *, validators=None):
        batch = parse_feed(source, content)
        return self.apply(batch, validators=validators)

    def apply(self, batch, *, validators=None):
        with self.transaction():
            result = self._apply(batch)
            if validators is not None and result.status != "needs_baseline":
                resource, etag, last_modified = validators
                self.db.execute("INSERT OR REPLACE INTO retrieval VALUES (?, ?, ?)",
                                (resource, etag, last_modified))
            return result

    def validators(self, resource):
        row = self.db.execute("SELECT etag, last_modified FROM retrieval WHERE resource = ?",
                              (resource,)).fetchone()
        return tuple(row) if row else (None, None)

    def _apply(self, batch):
        family, scope = batch.family, compact(batch.scope)
        stream = self.db.execute("SELECT provider, full_at FROM streams WHERE family=? AND scope=?",
                                 (family, scope)).fetchone()
        if stream and stream["provider"] != batch.source.provider:
            raise FeedError("Provider differs from the bound stream")
        full_at = stream["full_at"] if stream else None
        if not full_at and not batch.full:
            return Result("needs_baseline", len(batch.rows))

        fingerprint = (scope, batch.kind, batch.source.filename, batch.sha256)
        if self.db.execute("SELECT 1 FROM fingerprints WHERE (scope,kind,filename,sha) = (?,?,?,?)",
                           fingerprint).fetchone():
            return Result("duplicate", len(batch.rows))
        slot = (batch.kind, scope, batch.published_at)
        existing = self.db.execute("SELECT semantic_sha FROM slots WHERE (kind,scope,published_at)=(?,?,?)",
                                   slot).fetchone()
        if existing:
            if self._semantic_hash(batch) != existing["semantic_sha"]:
                raise FeedError("Conflicting files for one published slot")
            self.db.execute("INSERT INTO fingerprints VALUES (?,?,?,?)", fingerprint)
            return Result("duplicate", len(batch.rows))
        if full_at and (batch.published_at < full_at or not batch.full and batch.published_at == full_at):
            return Result("stale", len(batch.rows), stale_rows=len(batch.rows))

        params = (family, scope)
        if batch.full:
            current = {row["key"]: row for row in self.db.execute(
                "SELECT * FROM rows WHERE family=? AND scope=?", params
            )}
        else:
            current = {key: self.db.execute(
                "SELECT * FROM rows WHERE (family,scope,key)=(?,?,?)", (*params, key)
            ).fetchone() for key in batch.rows}
        tracked = set(batch.rows)
        if batch.full:
            tracked.update(current)
        origin = provenance(batch)
        encoded_origin = compact(origin)
        clock = self.db.execute("SELECT at FROM clock WHERE id=1").fetchone()
        expired_through = clock["at"] if clock else None
        result = Result("baseline" if full_at is None else "applied", len(batch.rows))
        for key in sorted(tracked):
            old = current.get(key)
            row = batch.rows.get(key, Row(None))
            if self._row_is_stale(old, row, batch):
                result.stale_rows += 1
                continue
            if key not in batch.rows and old["value"] is None:
                continue
            previous = json.loads(old["value"]) if old and old["value"] is not None else None
            ends = row.value["ends_at"] if family == "promo" and row.value is not None else None
            valid_window = ends and row.value["starts_at"] and row.value["starts_at"] < ends
            cutoff = max(batch.published_at, expired_through or "")
            expired = bool(valid_window and ends <= cutoff)
            self.db.execute("INSERT OR REPLACE INTO rows VALUES (?,?,?,?,?,?,?,?,?,?,?)", (
                family, scope, key, compact(row.value) if row.value is not None else None,
                batch.published_at, row.source_timestamp, row.source_timestamp_raw,
                encoded_origin, batch.source.observed_at, int(expired), ends if valid_window else None,
            ))
            if full_at is None or family == "stores":
                continue
            if family == "price" and previous and row.value and price_signature(previous) == price_signature(row.value):
                continue
            before = None if old and old["expired"] else previous
            after = None if expired else row.value
            if before != after:
                observed = max(batch.source.observed_at, old["observed_at"] if old else "")
                reason = "source_change"
                if key not in batch.rows:
                    reason = "snapshot_absence"
                elif row.value is None:
                    reason = "explicit_removal"
                effective = row.source_timestamp or batch.published_at
                if (before and not after and family == "promo" and old["ends_at"]
                        and old["ends_at"] <= (row.source_timestamp or cutoff)):
                    reason = "validity_end"
                    effective = old["ends_at"]
                    origin_for_event = json.loads(old["provenance"])
                    self._event(batch.scope, family, key, before, after, reason, effective,
                                observed, origin_for_event, old["source_at"], old["source_raw"])
                else:
                    self._event(batch.scope, family, key, before, after, reason, effective,
                                observed, origin, row.source_timestamp, row.source_timestamp_raw)
                result.changes += 1
        if batch.full:
            self.db.execute("INSERT OR REPLACE INTO streams VALUES (?,?,?,?)",
                            (*params, batch.source.provider, batch.published_at))
            # Full watermark already guards all missing keys at or before the snapshot.
            self.db.execute("""DELETE FROM rows WHERE family=? AND scope=?
                                AND value IS NULL AND published_at<=?""", (*params, batch.published_at))
        self.db.execute("INSERT INTO slots VALUES (?,?,?,?)", (*slot, self._semantic_hash(batch)))
        self.db.execute("""INSERT INTO applied_observations VALUES (?,?)
                           ON CONFLICT(scope) DO UPDATE SET observed_at=max(observed_at,excluded.observed_at)""",
                        (scope, batch.source.observed_at))
        self.db.execute("INSERT INTO fingerprints VALUES (?,?,?,?)", fingerprint)
        return result

    @staticmethod
    def _semantic_hash(batch):
        digest = sha256()
        for key, row in sorted(batch.rows.items()):
            digest.update((compact([key, row.value, row.source_timestamp]) + "\n").encode())
        return digest.hexdigest()

    @staticmethod
    def _row_is_stale(old, row, batch):
        if old is None:
            return False
        if old["published_at"] > batch.published_at:
            return True
        if old["published_at"] == batch.published_at and not batch.full:
            return True
        if not batch.full and row.source_timestamp and old["source_at"]:
            return row.source_timestamp < old["source_at"]
        if batch.full and row.value and row.source_timestamp and old["source_at"]:
            # A full snapshot reconciles omissions and newer values. A row
            # that explicitly carries an older effective timestamp cannot regress.
            return row.source_timestamp < old["source_at"]
        return False

    def _event(self, scope, family, key, before, after, reason, effective_at, observed_at, origin,
               source_at, source_raw=None):
        event = {
            "version": VERSION, "scope": list(scope), "family": family, "key": key,
            "operation": "expire" if reason == "validity_end" else (
                "remove" if after is None else "upsert"
            ),
            "reason": reason, "before": before, "after": after,
            "effective_at": effective_at, "observed_at": observed_at,
            "source_timestamp": source_at, "source_timestamp_raw": source_raw, "provenance": origin,
        }
        digest = sha256(compact(event).encode()).hexdigest()
        event["id"] = digest
        self.db.execute("INSERT OR IGNORE INTO history VALUES (?,?,?,?,?)",
                        (digest, scope[0], observed_at[:10], observed_at, compact(event)))

    def expire(self, at):
        at = instant(at)
        with self.transaction():
            clock = self.db.execute("SELECT at FROM clock WHERE id=1").fetchone()
            if clock and at <= clock["at"]:
                return 0
            due = self.db.execute("""SELECT * FROM rows WHERE family='promo' AND expired=0
                                   AND ends_at<=? AND observed_at<=? ORDER BY scope,key""", (at, at)).fetchall()
            for row in due:
                self._event(json.loads(row["scope"]), "promo", row["key"], json.loads(row["value"]),
                            None, "validity_end", row["ends_at"], at, json.loads(row["provenance"]),
                            row["source_at"], row["source_raw"])
            self.db.execute("""UPDATE rows SET expired=1 WHERE family='promo' AND expired=0
                               AND ends_at<=? AND observed_at<=?""", (at, at))
            self.db.execute("INSERT OR REPLACE INTO clock VALUES (1,?)", (at,))
            return len(due)

    def full_publications(self, family, scope):
        """Publication times of accepted full files, suitable for baseline-day reporting."""
        kind = {"price": "PriceFull", "promo": "PromoFull", "stores": "Stores"}[family]
        return [row[0] for row in self.db.execute(
            "SELECT published_at FROM slots WHERE kind=? AND scope=? ORDER BY published_at",
            (kind, compact(scope)),
        )]

    def snapshot_clock(self, scope):
        """Latest retained evidence time, including a transition whose row was removed."""
        scope_key = compact(scope)
        rows = self.db.execute("SELECT MAX(observed_at) FROM rows WHERE scope=?", (scope_key,)).fetchone()[0]
        # A dedicated workspace binds all history to one store.
        history = self.db.execute(
            "SELECT MAX(observed_at) FROM history WHERE retailer=? AND json_extract(event,'$.scope')=json(?)",
            (scope[0], scope_key),
        ).fetchone()[0]
        applied = self.db.execute(
            "SELECT observed_at FROM applied_observations WHERE scope=?", (scope_key,)
        ).fetchone()
        return max((stamp for stamp in (rows, history, applied[0] if applied else None) if stamp), default=None)

    def current(self, family, scope, *, include_expired=False):
        for row in self.db.execute("""SELECT * FROM rows WHERE family=? AND scope=? AND value IS NOT NULL
                                   AND (? OR expired=0) ORDER BY key""",
                                   (family, compact(scope), int(include_expired))):
            yield {
                "version": VERSION, "family": family, "scope": list(scope), "key": row["key"],
                "value": json.loads(row["value"]), "expired": bool(row["expired"]),
                "source_timestamp": row["source_at"], "source_timestamp_raw": row["source_raw"],
                "effective_at": row["source_at"] or row["published_at"],
                "observed_at": row["observed_at"],
                "provenance": json.loads(row["provenance"]),
            }
