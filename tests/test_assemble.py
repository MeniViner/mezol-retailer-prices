import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import assemble as assemble_module

TODAY = datetime.now(ZoneInfo("Asia/Jerusalem")).date().isoformat()


def branch_row(payload, checked_at):
    return {
        "stamp": "2026-12-13 10:00:00",
        "file": "PriceFull7290000000001-001-20261213.gz",
        "gln": "7290000000001",
        "count": 3,
        "source": "retailer",
        "sha256": hashlib.sha256(payload).hexdigest(),
        "checkedAt": checked_at,
    }


class AssembleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.site = Path(self.tmp.name) / "site"
        self.site.mkdir()
        self.chains = {"a:one": {}, "b:two": {}, "c:three": {}}
        self._old_base = assemble_module.BASE
        assemble_module.BASE = "https://example.test/"

    def tearDown(self):
        assemble_module.BASE = self._old_base
        self.tmp.cleanup()

    def write_fresh(self, chain, payload=b"fresh-bytes", checked_at=None):
        folder = self.site / chain.replace(":", "-")
        folder.mkdir(parents=True, exist_ok=True)
        row = branch_row(payload, checked_at or (TODAY + "T06:00:00+02:00"))
        key = chain + "|0|1"
        (folder / "0-1.gz").write_bytes(payload)
        (folder / "index.json").write_text(json.dumps({"stores": {key: row}, "aliases": {}}))
        return key, row

    def previous_site_client(self, previous, flaky_empty_first=False):
        """Serve a previous publication: {folder: (index_dict, {file: bytes})}."""
        seen = {}

        def handler(request):
            path = request.url.path.lstrip("/")
            folder, _, name = path.partition("/")
            if folder not in previous:
                return httpx.Response(404, content=b"not found")
            index, files = previous[folder]
            if flaky_empty_first and seen.get(path, 0) == 0:
                seen[path] = 1
                return httpx.Response(200, content=b"", headers={"Content-Length": "0"})
            if name == "index.json":
                return httpx.Response(200, json=index)
            if name in files:
                return httpx.Response(200, content=files[name])
            return httpx.Response(404, content=b"not found")

        return httpx.Client(transport=httpx.MockTransport(handler))

    def run_assemble(self, client, max_failed=11):
        return assemble_module.assemble(
            client=client, root=self.site, chains=self.chains, max_failed=max_failed
        )

    def test_all_fresh_writes_manifest(self):
        for chain in self.chains:
            self.write_fresh(chain)
        manifest = self.run_assemble(self.previous_site_client({}))
        self.assertEqual(manifest["failedChains"], [])
        for chain in self.chains:
            entry = manifest["chains"][chain]
            self.assertEqual(entry["status"], "fresh")
            self.assertEqual(entry["freshBranches"], 1)
            self.assertEqual(entry["staleBranches"], 0)
        on_disk = json.loads((self.site / "manifest.json").read_text())
        self.assertEqual(on_disk["generatedAt"], manifest["generatedAt"])

    def test_missing_chain_is_seeded_and_marked_stale(self):
        self.write_fresh("a:one")
        self.write_fresh("c:three")
        payload = b"previous-bytes"
        key = "b:two|0|1"
        row = branch_row(payload, "2026-12-13T06:00:00+02:00")
        previous = {"b-two": ({"stores": {key: row}, "aliases": {}}, {"0-1.gz": payload})}
        manifest = self.run_assemble(
            self.previous_site_client(previous, flaky_empty_first=True)
        )
        self.assertEqual(manifest["failedChains"], ["b:two"])
        entry = manifest["chains"]["b:two"]
        self.assertEqual(entry["status"], "stale-seeded")
        self.assertEqual(entry["freshBranches"], 0)
        self.assertEqual(entry["staleBranches"], 1)
        self.assertEqual((self.site / "b-two" / "0-1.gz").read_bytes(), payload)
        seeded_index = json.loads((self.site / "b-two" / "index.json").read_text())
        self.assertIn(key, seeded_index["stores"])

    def test_threshold_refuses_publication(self):
        self.write_fresh("a:one")
        with self.assertRaises(SystemExit) as ctx:
            self.run_assemble(self.previous_site_client({}), max_failed=1)
        self.assertIn("Refusing to publish", str(ctx.exception))
        self.assertFalse((self.site / "manifest.json").exists())

    def test_unseedable_previously_published_chain_refuses(self):
        self.write_fresh("a:one")
        self.write_fresh("c:three")
        payload = b"previous-bytes"
        key = "b:two|0|1"
        row = branch_row(payload, "2026-12-13T06:00:00+02:00")
        # Previous index exists but the branch file is gone: seeding must fail
        # and publication must be refused rather than dropping the retailer.
        previous = {"b-two": ({"stores": {key: row}, "aliases": {}}, {})}
        with self.assertRaises(SystemExit) as ctx:
            self.run_assemble(self.previous_site_client(previous))
        self.assertIn("could not be seeded", str(ctx.exception))

    def test_never_published_chain_gets_empty_index(self):
        self.write_fresh("a:one")
        self.write_fresh("c:three")
        manifest = self.run_assemble(self.previous_site_client({}))
        entry = manifest["chains"]["b:two"]
        self.assertEqual(entry["status"], "failed-unpublished")
        self.assertEqual(entry["branches"], 0)
        index = json.loads((self.site / "b-two" / "index.json").read_text())
        self.assertEqual(index["stores"], {})

    def test_corrupt_fresh_index_counts_as_failed_and_seeds(self):
        self.write_fresh("a:one")
        self.write_fresh("c:three")
        folder = self.site / "b-two"
        folder.mkdir()
        (folder / "index.json").write_bytes(b"")
        payload = b"previous-bytes"
        key = "b:two|0|1"
        row = branch_row(payload, "2026-12-13T06:00:00+02:00")
        previous = {"b-two": ({"stores": {key: row}, "aliases": {}}, {"0-1.gz": payload})}
        manifest = self.run_assemble(self.previous_site_client(previous))
        self.assertEqual(manifest["chains"]["b:two"]["status"], "stale-seeded")


if __name__ == "__main__":
    unittest.main()
