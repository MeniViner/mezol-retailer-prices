import json
import logging
import subprocess
import sys
import tempfile
import threading
import unittest
import warnings
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import time
from unittest.mock import patch

from object_storage.backends import (
    S3,
    Conflict,
    IntegrityError,
    Local,
    StorageError,
    UncertainWrite,
)
from object_storage.budget import Budget, BudgetExceeded, Disabled, Limits, Metered
from object_storage.forecast import forecast
from object_storage.pages import CITY_MARKET, chain_files
from object_storage.releases import DAY, Repository, sha256

try:
    from moto.server import ThreadedMotoServer
except ImportError:
    ThreadedMotoServer = None


class Clock:
    def __init__(self):
        self.now = time()

    def __call__(self):
        return self.now


class StorageContract:
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.clock = Clock()
        self.backend = self.make_backend()
        self.repo = self.make_repo()

    def make_repo(self, limits=None, **retention):
        budget = Budget(self.work / "budget.sqlite", limits or Limits(), self.work / "STOP", self.clock)
        return Repository(Metered(self.backend, budget), "shadow", clock=self.clock, **retention)

    def publish(self, body, **files):
        return self.repo.publish({"serving/rice.gz": body, **files}, apply=True)["release"]

    def current(self):
        return self.repo.open_release(serving=False).id

    def test_local_default_dry_run_and_repeat_dedup(self):
        files = {"raw/rice.xml": b"same", "serving/rice.gz": b"same", "normalized/branch.json": b"json"}
        plan = self.repo.publish(files)
        self.assertEqual(plan["new_object_count"], 3)
        self.assertEqual(self.repo.status()["objects"], 0)
        result = self.repo.publish(files, apply=True)
        self.assertEqual(result["uploaded_objects"], 3)
        count = self.repo.store.attempts["class_a"]
        repeat = self.repo.publish(dict(reversed(list(files.items()))), apply=True)
        self.assertEqual(repeat["release"], result["release"])
        self.assertEqual(repeat["uploaded_objects"], 0)
        self.assertEqual(self.repo.store.attempts["class_a"], count)
        self.assertEqual(self.repo.publish(files, apply=True), repeat)

    def test_serving_cursor_rechecks_pointer_budget_and_periodic_manifest_integrity(self):
        first = self.publish(b"first")
        ticks = [100]
        current = self.repo.serving_cursor(clock=lambda: ticks[0])
        self.assertEqual(current().id, first)
        reads = self.repo.store.attempts["class_b"]
        self.assertEqual(current().id, first)
        self.assertEqual(self.repo.store.attempts["class_b"] - reads, 1)
        second = self.publish(b"second")
        self.assertEqual(current().id, second)
        key = self.repo._manifest(second)
        record = self.backend.get(key, 8000000)
        self.backend.put(key, b"corrupt", record[1])
        ticks[0] += 30
        with self.assertRaises(IntegrityError):
            current()
        # Restore the exact bytes to the disposable store, then exercise rollback.
        self.backend.put(key, record[0], self.backend.get(key, 8000000)[1])
        self.repo.rollback(second)
        self.assertEqual(current().id, first)
        (self.work / "STOP").touch()
        with self.assertRaises(StorageError):
            current()

    def test_interrupted_stage_preserves_both_roots(self):
        first = self.publish(b"first")
        second = self.publish(b"second")
        real_put = self.backend.put

        def fail_before_manifest(key, data, expected):
            if "/releases/" in key:
                raise StorageError("injected failure after uploading blobs")
            return real_put(key, data, expected)

        with (
            patch.object(self.backend, "put", side_effect=fail_before_manifest),
            self.assertRaisesRegex(StorageError, "injected"),
        ):
            self.publish(b"third")
        self.assertEqual(self.current(), second)
        state = self.repo.status()["state"]
        self.assertIsNone(state["owner"])
        self.assertEqual(state["previous"], first)
        retry = self.repo.publish({"serving/rice.gz": b"third"}, apply=True)
        self.assertEqual(retry["uploaded_objects"], 1)
        self.assertEqual(self.current(), retry["release"])

    def test_ambiguous_stage_blocks_mutators_and_recovers(self):
        first = self.publish(b"first")
        real_put = self.backend.put

        def lose_blob_reply(key, data, expected):
            result = real_put(key, data, expected)
            if "/blobs/" in key:
                raise UncertainWrite("lost staging response")
            return result

        with (
            patch.object(self.backend, "put", side_effect=lose_blob_reply),
            self.assertRaises(UncertainWrite),
        ):
            self.publish(b"second")
        self.assertEqual(self.current(), first)
        with self.assertRaises(Conflict):
            self.repo.gc(apply=True)
        owner = self.repo.status()["state"]["owner"]
        with self.assertRaises(Conflict):
            self.repo.recover("0" * 32)
        self.repo.recover(owner)
        self.assertIsNone(self.repo.status()["state"]["owner"])
        self.publish(b"second")

    def test_ambiguous_pointer_commit_verified_by_reread(self):
        first = self.publish(b"first")
        put = self.backend.put

        def lose_commit_reply(key, data, expected):
            result = put(key, data, expected)
            if key == self.repo.state_key and json.loads(data)["owner"] is None:
                raise UncertainWrite("lost commit response")
            return result

        with (
            patch.object(self.backend, "put", side_effect=lose_commit_reply),
            self.assertRaises(UncertainWrite),
        ):
            self.publish(b"second")
        state = self.repo.status()["state"]
        self.assertIsNone(state["owner"])
        self.assertEqual(state["previous"], first)
        reread = self.repo.open_release()
        self.assertEqual(reread.id, state["current"])
        self.assertEqual(self.repo.read_entry(reread, "serving/rice.gz"), b"second")
        self.assertFalse(self.repo.publish({"serving/rice.gz": b"second"}, apply=True)["changed"])

    def test_concurrent_cas_from_same_snapshot(self):
        first = self.publish(b"before")
        barrier = threading.Barrier(2, timeout=10)
        lock_key = self.repo.state_key
        original = self.backend.put

        def at_cas(key, data, expected):
            if key == lock_key and json.loads(data)["owner"]:
                barrier.wait()
            return original(key, data, expected)

        def race(body):
            repo = self.make_repo()
            try:
                return repo.publish({"serving/rice.gz": body}, apply=True, expected_current=first)["release"]
            except Conflict:
                return None

        with (
            patch.object(self.backend, "put", side_effect=at_cas),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            winners = [result for result in pool.map(race, [b"one", b"two"]) if result]
        self.assertEqual(winners, [self.current()])
        self.assertEqual(self.repo.status()["state"]["previous"], first)

    def test_rollback_checks_expected_revision_and_payload(self):
        first = self.publish(b"first")
        second = self.publish(b"second")
        self.assertEqual(self.repo.rollback(second), {"current": first, "previous": second})
        with self.assertRaises(Conflict):
            self.repo.rollback(second)
        prior = self.repo.open_release(previous=True)
        self.assertEqual(self.repo.read_entry(prior, "serving/rice.gz"), b"second")

    def test_invalid_rollback_remains_active(self):
        first = self.publish(b"first")
        second = self.publish(b"second")
        key = self.repo._blob(sha256(b"first"))
        self.backend.put(key, b"wrong", self.backend.get(key, 64)[1])
        with self.assertRaises(IntegrityError):
            self.repo.rollback(second)
        self.assertEqual(self.current(), second)
        self.assertEqual(self.repo.status()["state"]["previous"], first)

    def test_corrupt_active_is_never_used_as_rollback_target(self):
        first = self.publish(b"first")
        second = self.publish(b"second")
        key = self.repo._blob(sha256(b"second"))
        self.backend.put(key, b"broken", self.backend.get(key, 64)[1])
        with self.assertRaises(IntegrityError):
            self.publish(b"second")
        self.assertEqual(self.repo.rollback(second), {"current": first, "previous": None})

    def test_repeat_checks_remote_manifest_as_well_as_blobs(self):
        release = self.publish(b"first")
        key = self.repo._manifest(release)
        self.backend.put(key, b"{}", self.backend.get(key, 1024)[1])
        with self.assertRaises(IntegrityError):
            self.publish(b"first")

    def test_retention_gc_preserves_two_releases_and_shared_blobs(self):
        a = self.publish(b"old", **{"history/change.json": b"shared"})
        b = self.publish(b"previous", **{"raw/retained.xml": b"previous-only"})
        self.clock.now += 10 * DAY  # Creation time is not retirement time.
        c = self.publish(b"active", **{"history/change.json": b"shared"})
        self.assertEqual(self.repo.gc()["candidate_objects"], 0)
        self.clock.now += 8 * DAY
        # The unknown key looks similar to a blob but must never be collected.
        unknown = self.repo.prefix + "blobs/sha256/00/" + "1" * 64
        self.backend.put(unknown, b"x", None)
        plan = self.repo.gc()
        self.assertEqual(set(plan["keys"]), {self.repo._blob(sha256(b"old")), self.repo._manifest(a)})
        self.assertIsNotNone(self.backend.get(self.repo._manifest(a), 1024))
        self.repo.gc(apply=True)
        self.assertIsNone(self.backend.get(self.repo._manifest(a), 1024))
        self.assertIsNotNone(self.backend.get(unknown, 1024))
        active = self.repo.open_release()
        prior = self.repo.open_release(previous=True)
        self.assertEqual((active.id, prior.id), (c, b))
        self.assertEqual(self.repo.read_entry(active, "history/change.json"), b"shared")
        self.assertEqual(self.repo.read_entry(prior, "raw/retained.xml"), b"previous-only")

    def test_gc_refuses_missing_protected_blob_before_any_delete(self):
        self.publish(b"root")
        orphan = self.repo._blob(sha256(b"orphan"))
        self.backend.put(orphan, b"orphan", None)
        self.backend.delete(self.repo._blob(sha256(b"root")))
        self.clock.now += 10 * DAY
        with self.assertRaises(IntegrityError):
            self.repo.gc(apply=True)
        self.assertIsNotNone(self.backend.get(orphan, 1024))

    def test_gc_blocks_publication_until_deletes_finish(self):
        first = self.publish(b"first")
        orphan = self.repo._blob(sha256(b"orphan"))
        self.backend.put(orphan, b"orphan", None)
        self.clock.now += 10 * DAY
        entered = threading.Event()
        unpause = threading.Event()
        original = self.backend.delete

        def pause_delete(key):
            entered.set()
            if not unpause.wait(timeout=10):
                raise RuntimeError("GC test timed out")
            return original(key)

        with (
            patch.object(self.backend, "delete", side_effect=pause_delete),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            result = pool.submit(self.make_repo().gc, apply=True)
            try:
                self.assertTrue(entered.wait(timeout=10))
                with self.assertRaises(Conflict):
                    self.publish(b"orphan")
                self.assertEqual(self.current(), first)
            finally:
                unpause.set()
            self.assertEqual(result.result(timeout=10)["candidate_objects"], 1)
        self.publish(b"orphan")

    def test_storage_and_class_a_denials_preserve_publication(self):
        tight_storage = self.make_repo(Limits(storage_bytes=32))
        with self.assertRaises(BudgetExceeded):
            tight_storage.publish({"raw/rice": b"ice"}, apply=True)
        self.assertEqual(self.repo.status()["objects"], 0)
        previous = self.publish(b"normal")
        existing = self.repo.status()["objects"]
        used_a = self.repo.store.budget.usage()["class_a"]
        tight_ops = self.make_repo(Limits(class_a=used_a + 3))
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            with self.assertRaisesRegex(BudgetExceeded, "class_a"):
                tight_ops.publish({"raw/rice": b"new"}, apply=True)
        self.assertEqual(self.current(), previous)
        state = self.repo.status()
        self.assertIsNone(state["state"]["owner"])
        self.assertEqual(state["objects"], existing)

    def test_operational_class_b_denial_never_advances_state(self):
        first = self.publish(b"first")
        used = self.repo.store.budget.usage()["class_b"]
        tight = self.make_repo(Limits(class_b=used + 1))
        with (
            warnings.catch_warnings(record=True),
            self.assertRaisesRegex(BudgetExceeded, "class_b"),
        ):
            tight.publish({"serving/rice.gz": b"new"}, apply=True)
        self.assertEqual(self.current(), first)
        self.assertIsNone(self.repo.status()["state"]["owner"])

    def test_serving_limits_stop_switch_and_shared_ledger(self):
        self.publish(b"first")
        limited = self.make_repo(Limits(serving_reads=3))
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            release = limited.open_release()
            self.assertEqual(limited.read_entry(release, "serving/rice.gz"), b"first")
            self.assertTrue(any("80%" in str(msg.message) for msg in recorded))
        second_client = self.make_repo(Limits(serving_reads=3))
        with self.assertRaisesRegex(BudgetExceeded, "serving_reads"):
            second_client.open_release()
        self.assertEqual(second_client.store.budget.usage()["serving_bytes"], self.repo.store.attempts["serving_bytes"] + limited.store.attempts["serving_bytes"])
        (self.work / "STOP").touch()
        calls = second_client.store.attempts.copy()
        with self.assertRaises(Disabled):
            second_client.open_release(serving=False)
        self.assertEqual(second_client.store.attempts, calls)

    def test_unknown_schema_and_unsafe_input_rejected(self):
        for name in ("serving/../x", "serving//x", "/raw/file", "unknown/file", "history/x\\z"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.repo.publish({name: b"data"}, apply=True)
        self.backend.put(self.repo.state_key, b'{"schema":1,"schema":2}', None)
        with self.assertRaises(IntegrityError):
            self.repo.gc(apply=True)


class LocalTests(StorageContract, unittest.TestCase):
    def make_backend(self):
        return Local(self.work / "objects")

    def test_abrupt_process_exit_during_stage_leaves_current_usable(self):
        first = self.publish(b"first")
        second = self.publish(b"second")
        child = """
import os
import sys
from pathlib import Path
from object_storage.backends import Local
from object_storage.budget import Budget, Limits, Metered
from object_storage.releases import Repository

work = Path(sys.argv[1])

class InterruptedLocal(Local):
    def put(self, key, data, expected):
        if "/releases/" in key:
            os._exit(23)
        return super().put(key, data, expected)

budget = Budget(work / "budget.sqlite", Limits(), work / "STOP")
repo = Repository(Metered(InterruptedLocal(work / "objects"), budget), "shadow")
repo.publish({"serving/rice.gz": b"third"}, apply=True)
"""
        crashed = subprocess.run([sys.executable, "-c", child, str(self.work)], check=False)
        self.assertEqual(crashed.returncode, 23)
        state = self.repo.status()["state"]
        self.assertEqual((state["current"], state["previous"]), (second, first))
        self.assertEqual(self.current(), second)
        self.repo.recover(state["owner"])
        self.publish(b"third")

    def test_estimate_rounds_usage_over_free_class_b_and_storage(self):
        report = forecast(10_000_000_001, 4, 1, 0, 0, 1_000_001, 1, 100)
        self.assertEqual(report["class_b"], 30_000_030)
        self.assertEqual(report["standard_r2_only_usd"], "7.575")

    def test_list_paginates_every_key(self):
        folder = self.backend.root / self.repo.prefix / "unknown"
        folder.mkdir(parents=True)
        for number in range(1002):
            (folder / f"{number:04}").write_bytes(b"x")
        self.assertEqual(self.repo.status()["objects"], 1002)
        self.assertEqual(self.repo.store.attempts["class_a"], 2)

    def test_cli_no_remote_and_default_plan(self):
        source = self.work / "input" / "raw"
        source.mkdir(parents=True)
        (source / "file").write_bytes(b"x")
        config = self.work / "local.json"
        config.write_text(json.dumps({"runtime_dir": str(self.work / "cli")}))
        run = [sys.executable, "-m", "object_storage", "--config", str(config)]
        result = subprocess.check_output([*run, "publish", str(source.parent)])
        self.assertFalse(json.loads(result)["applied"])
        result = subprocess.check_output([*run, "status"])
        self.assertEqual(json.loads(result)["objects"], 0)
        config.write_text(json.dumps({"runtime_dir": str(self.work / "cli"), "backend": "s3"}))
        denied = subprocess.run([*run, "status"], check=False, capture_output=True, text=True)
        self.assertEqual(denied.returncode, 1)
        self.assertIn("--allow-s3", denied.stderr)

    def test_pages_checksum_and_compatibility(self):
        folder = self.work / CITY_MARKET.replace(":", "-")
        folder.mkdir()
        body = b"compressed payload"
        index = json.dumps({"stores": {f"{CITY_MARKET}|0|79": {"sha256": sha256(body)}}}).encode()
        (folder / "index.json").write_bytes(index)
        shard = folder / "0-79.gz"
        shard.write_bytes(body)
        files = chain_files(folder, CITY_MARKET)
        self.repo.publish(files, apply=True)
        active = self.repo.open_release()
        self.assertEqual(self.repo.read_entry(active, f"serving/{folder.name}/index.json"), index)
        self.assertEqual(self.repo.read_entry(active, f"serving/{folder.name}/0-79.gz"), body)
        shard.write_bytes(b"mismatch")
        with self.assertRaises(IntegrityError):
            chain_files(folder, CITY_MARKET)

    def test_ledger_window_covers_previous_31_utc_days(self):
        budget = self.make_repo().store.budget
        budget.admit(class_b=1)
        self.clock.now += 31 * DAY
        self.assertEqual(budget.usage()["class_b"], 1)
        self.clock.now += DAY
        self.assertEqual(budget.usage(), {})


@unittest.skipUnless(ThreadedMotoServer, "install infra/object-storage/requirements-test.txt for S3 tests")
class S3Tests(StorageContract, unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logger = logging.getLogger("werkzeug")
        cls.addClassCleanup(logger.setLevel, logger.level)
        logger.setLevel(logging.ERROR)
        srv = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
        srv.start()
        cls.addClassCleanup(srv.stop)
        host, port = srv.get_host_and_port()
        cls.endpoint = f"http://{host}:{port}"

    def make_backend(self):
        backend = S3.connect(
            self.work.name.lower().replace("_", "-"), self.endpoint, "us-east-1",
            {"aws_access_key_id": "test", "aws_secret_access_key": "test"},
        )
        backend.client.create_bucket(Bucket=backend.bucket)
        return backend


if __name__ == "__main__":
    unittest.main()
