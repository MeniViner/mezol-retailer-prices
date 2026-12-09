"""Fail-closed per-request limits and activity counters for one shadow namespace."""

import os
import sqlite3
import warnings
from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from time import time

from .backends import MAX_OBJECT, StorageError


class BudgetExceeded(StorageError):
    pass


class Disabled(StorageError):
    pass


@dataclass(frozen=True)
class Limits:
    storage_bytes: int = 5_000_000_000
    class_a: int = 300_000
    class_b: int = 3_000_000
    serving_reads: int = 1_000_000

    def __post_init__(self):
        for name, ceiling in (
            ("storage_bytes", 5_000_000_000), ("class_a", 300_000),
            ("class_b", 3_000_000), ("serving_reads", 1_000_000),
        ):
            value = getattr(self, name)
            if type(value) is not int or not 0 <= value <= ceiling:
                raise ValueError(f"{name} must be an integer in [0, {ceiling}]")


class Budget:
    # A rolling window covers any monthly billing period even when it is not a
    # calendar month. Round to UTC days and keep the current day plus 31 more.
    def __init__(self, ledger, limits, stop_file, clock=time):
        self.ledger = Path(ledger)
        self.limits = limits
        self.stop_file = Path(stop_file)
        self.clock = clock
        with closing(self._connect()) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS usage (
                    day INTEGER NOT NULL, metric TEXT NOT NULL, amount INTEGER NOT NULL,
                    PRIMARY KEY (day, metric)
                )
            """)

    def _connect(self):
        return sqlite3.connect(self.ledger, timeout=15)

    def enabled(self):
        if os.environ.get("MEZOL_STORAGE_DISABLED", "") or (
            self.stop_file.exists() or self.stop_file.is_symlink()
        ):
            raise Disabled("Storage emergency stop is active")

    def _usage(self, db, day):
        return dict(db.execute(
            "SELECT metric, SUM(amount) FROM usage WHERE day >= ? GROUP BY metric", (day - 31,)
        ))

    def _record(self, db, day, amounts):
        db.executemany("""
            INSERT INTO usage(day, metric, amount) VALUES (?, ?, ?)
            ON CONFLICT(day, metric) DO UPDATE SET amount = amount + excluded.amount
        """, [(day, metric, amount) for metric, amount in amounts.items()])

    def _day(self):
        return int(self.clock() // 86_400)

    def admit(self, **amounts):
        self.enabled()
        day = self._day()
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            totals = self._usage(db, day)
            for metric, amount in amounts.items():
                used = totals.get(metric, 0)
                limit = getattr(self.limits, metric)
                self._check(metric, used + amount, limit, old=used)
            self._record(db, day, amounts)
        return day

    def delivered(self, count):
        with closing(self._connect()) as db, db:
            self._record(db, self._day(), {"serving_bytes": count})

    def usage(self):
        with closing(self._connect()) as db:
            return self._usage(db, self._day())

    @staticmethod
    def _check(metric, total, limit, old=0):
        if total > limit:
            raise BudgetExceeded(f"{metric}: {total:,} exceeds the limit of {limit:,}")
        if old * 10 < limit * 8 <= total * 10:
            warnings.warn(f"{metric} is at {total:,} of {limit:,} (at least 80%)", stacklevel=3)

    def check_storage(self, peak):
        self._check("storage_bytes", peak, self.limits.storage_bytes)

    def check_class_a(self, anticipated):
        used = self.usage().get("class_a", 0)
        self._check("class_a", used + anticipated, self.limits.class_a, old=used)


class Metered:
    """Counts attempted operations even when the provider rejects or times out."""

    def __init__(self, backend, budget):
        self.backend = backend
        self.budget = budget
        self.attempts = Counter()

    def get(self, key, limit=MAX_OBJECT, serving=False):
        amounts = {"class_b": 1}
        if serving:
            amounts["serving_reads"] = 1
        self.budget.admit(**amounts)
        self.budget.enabled()
        self.attempts.update(amounts)
        result = self.backend.get(key, limit)
        if serving and result is not None:
            size = len(result[0])
            self.budget.delivered(size)
            self.attempts["serving_bytes"] += size
        return result

    def put(self, key, data, expected=None, reserved_day=None):
        if reserved_day != self.budget._day():
            self.budget.admit(class_a=1)
        self.budget.enabled()
        self.attempts["class_a"] += 1
        return self.backend.put(key, data, expected)

    def inventory(self, prefix):
        objects = {}
        cursor = None
        seen = set()
        while True:
            self.budget.admit(class_a=1)
            self.budget.enabled()
            self.attempts["class_a"] += 1
            rows, cursor = self.backend.page(prefix, cursor)
            for row in rows:
                if not row.key.startswith(prefix) or row.key in objects or row.size < 0:
                    raise StorageError("Invalid inventory page")
                objects[row.key] = row
            if cursor is None:
                return objects
            if cursor in seen:
                raise StorageError("Repeated inventory cursor")
            seen.add(cursor)

    def delete(self, key):
        self.budget.enabled()
        self.attempts["deletes"] += 1
        self.backend.delete(key)
