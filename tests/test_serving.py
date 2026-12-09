import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from incremental.engine import Engine as IncrementalEngine
from incremental.history import export_partitions
from object_storage.__main__ import release_files, repository
from object_storage.backends import IntegrityError, sha256
from object_storage.releases import encode

from serving.build import build
from serving.model import MANIFEST, bucket, identify, packed, price_path, store_path
from serving.query import DirectoryReader, Engine, ReleaseReader
from serving.sources import Sources, load
from test_incremental import GLN, ITEM, SCOPE, item, promotion, source, xml

KEY = f"{SCOPE[0]}|{SCOPE[2]}|{SCOPE[3]}"
STORE = f"mezol:store:v1:{GLN}:1:7"
OTHER_KEY = f"{SCOPE[0]}|1|8"
OTHER = f"mezol:store:v1:{GLN}:1:8"
EMPTY_KEY = f"{SCOPE[0]}|1|9"
EMPTY = f"mezol:store:v1:{GLN}:1:9"
UNRESOLVED = f"{SCOPE[0]}|1|10"
ALIAS = f"{SCOPE[0]}|0|8"
OLD = "2026-12-03T08:00:00+00:00"
NOW = "2026-12-07T10:00:00+00:00"
OBSERVED = "2026-12-07T09:00:00+00:00"


def save(path, doc):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encode(doc))


class RecordingReader(DirectoryReader):
    def __init__(self, root):
        super().__init__(root)
        self.paths = []

    def read(self, path):
        self.paths.append(path)
        return super().read(path)


def named_item(*args, **kwargs):
    return item(*args, label="חָלָב תנובה", **kwargs).replace("</Item>", "<QtyInPackage>1</QtyInPackage></Item>")


def audited(canonical, city="עיר דוגמה"):
    return {
        "canonical_id": canonical, "identity_status": "resolved" if canonical else "unresolved",
        "name": "חנות", "city": city, "gln": GLN, "metadata_source": "retailer_stores",
        "classification_hints": ["name_suggests_online"], "physical_status": "unknown",
        "closure_status": "unknown", "issues": [] if canonical else ["gln_conflict"],
    }


class ServingTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.pages = self.root / "pages"
        self.incremental = self.root / "incremental"
        self.history = self.root / "history"
        self.audit = self.root / "audit"
        self.output = self.root / "out"
        self.regions = {"south": [KEY, OTHER_KEY, EMPTY_KEY, UNRESOLVED, ALIAS]}
        self.config = self.root / "storage.json"
        save(self.config, {"runtime_dir": str(self.root / "objects"), "namespace": "serving-test"})
        registry = {
            "schema_version": "1.0.0", "generated_at": NOW,
            "stores": {
                KEY: audited(STORE), OTHER_KEY: audited(OTHER), EMPTY_KEY: audited(EMPTY),
                UNRESOLVED: audited(None), ALIAS: audited(OTHER),
            },
            "aliases": {ALIAS: {"status": "verified", "target": OTHER_KEY}},
        }
        self.audit_health = {
            "schema_version": "1.0.0", "generated_at": NOW,
            "thresholds": {"fresh_hours": 24, "stale_hours": 48, "future_tolerance_minutes": 15},
            "stores": {},
        }
        self.pages_folder = self.pages / "shufersal-shufersal"
        self.pages_folder.mkdir(parents=True)
        self.pages_entries = {}
        self.pages_add(OTHER_KEY, "8", OTHER, OLD, [
            [ITEM, "חָלָב תנובה", 1, "ליטר", "", 800, False],
            [f"{GLN}-{ITEM}", "תוצרת מקומית", 1, "קילוגרם", "", 679, True],
        ])
        self.pages_add(UNRESOLVED, "10", None, OLD, [[ITEM, "מוצר בהסגר", 1, "ליטר", "", 100, False]])
        save(self.pages_folder / "index.json", {"stores": self.pages_entries})
        save(self.audit / "identity-registry.json", registry)
        save(self.audit / "health.json", self.audit_health)
        with IncrementalEngine(":memory:") as engine:
            def apply(kind, hour, rows):
                return engine.ingest(source(kind, hour, observed=OBSERVED), xml(kind, rows))

            apply("PriceFull", 4, named_item())
            apply("Price", 6, named_item("9", hour=5))
            apply("PromoFull", 5, promotion(code="1", amount="12.50", club="999")
                  + promotion(code="2", extra="<Remarks>קופון לפי פרסום</Remarks>")
                  + promotion(code="3", end=8))
            records = [record for family in ("price", "promo") for record in engine.current(family, SCOPE)]
            export_partitions(engine.db, self.history)
        self.c_path = self.incremental / "shufersal-shufersal/1-7.json"
        self.c_doc = {
            "schema": 1, "scope": list(SCOPE), "records": records,
            "price_baseline_at": "2026-12-07T02:00:00Z",
            "promotion_baseline_at": "2026-12-07T03:00:00Z",
        }
        save(self.c_path, self.c_doc)

    def pages_add(self, key, num, ident, published, rows):
        doc = {"key": key, "gln": GLN, "stamp": "2026-12-03 10:00:00", "file": f"PriceFull-{num}.gz",
               "rows": rows}
        raw = gzip.compress(encode(doc), mtime=0)
        (self.pages_folder / f"1-{num}.gz").write_bytes(raw)
        self.pages_entries[key] = dict({field: doc[field] for field in ("gln", "stamp", "file")},
                                      sha256=sha256(raw), count=len(rows))
        self.audit_health["stores"][key] = {
            **{field: audited(ident)[field] for field in ("canonical_id", "identity_status")},
            "availability": "verified", "source_timestamp": published, "status": "stale",
            "sha256": sha256(raw), "provenance": "archive", "retained": True,
        }

    def assemble(self, **kwargs):
        sources = Sources(self.audit, pages=self.pages, incremental=self.incremental, history=self.history)
        return build(sources, kwargs.get("regions", self.regions), kwargs.get("path", self.output), as_of=NOW)

    def test_basket_preserves_store_identity_missing_stale_and_weight(self):
        self.assemble()
        reader = RecordingReader(self.output)
        query = Engine(reader)
        shared = query.lookup_barcode(ITEM)["products"]
        self.assertEqual(len(shared), 2)  # Legacy evidence has no pack count.
        legacy = next(row for row in shared if row["identity_confidence"] == "legacy_retailer_gtin")
        weighted = query.search("מקומי")["products"][0]
        lines = [{"product_id": legacy["id"]}, {"product_id": weighted["id"], "unit": "kg", "quantity": ".5"}]
        reader.paths.clear()
        reply = query.basket(lines, ["south"], at=NOW)
        self.assertEqual(set(reply["stores"]), {STORE, OTHER, EMPTY})
        self.assertEqual(list(reply["unresolved_stores"]), [UNRESOLVED])
        self.assertEqual(reply["stores"][OTHER]["physical_status"], "unknown")
        self.assertIs(reply["stores"][OTHER]["audit"]["retained"], True)
        listed = reply["lines"][0]["stores"][OTHER]
        self.assertEqual((listed["price_cents"], listed["freshness"]["status"]), (800, "stale"))
        self.assertEqual(listed["promotion_status"], "feed_not_loaded")
        missing = reply["lines"][0]["stores"][EMPTY]
        self.assertEqual((missing["price_status"], missing["price_cents"]), ("missing", None))
        self.assertEqual(missing["missing_reason"], "audit_unavailable")
        self.assertEqual(reply["lines"][0]["stores"][STORE]["missing_reason"], "not_in_snapshot")
        weight_offer = reply["lines"][1]["stores"][OTHER]
        self.assertEqual((weight_offer["price_basis"], weight_offer["line_total_cents"]), ("kg", 340))
        self.assertEqual(weight_offer["comparable_unit_price"], {"per": "kg", "price_cents": 679})
        self.assertEqual(weighted["local_code"], ITEM)
        self.assertIsNone(weighted["gtin"])
        self.assertEqual(set(reader.paths), {store_path("south"), *(price_path("south", bucket(line["product_id"]))
                                                                     for line in lines)})
        self.assertEqual(query.search("מוצר בהסגר")["products"], [])
        self.assertEqual(query.search("חלב תנו")["products"], shared)
        reader.paths.clear()
        self.assertEqual(query.basket(lines, ["south"], at=NOW), reply)
        self.assertEqual(reader.paths, [])

    def test_normalized_price_history_and_scoped_promo_terms(self):
        self.assemble()
        query = Engine(DirectoryReader(self.output))
        current = next(row for row in query.lookup_barcode(ITEM)["products"] if row["quantity_in_package"] == "1")
        line = {"product_id": current["id"], "quantity": 2}

        def quote(**kwargs):
            return query.basket([line], ["south"], store_ids=[STORE], at=kwargs.pop("at", NOW),
                                **kwargs)["lines"][0]["stores"][STORE]

        price = quote()
        self.assertEqual(price["line_total_cents"], 1800)
        self.assertEqual(price["comparable_unit_price"], {"per": "kg", "price_cents": 900})
        self.assertEqual(price["source_unit_price_cents"], 124)
        self.assertEqual([offer["eligibility"] for offer in price["promotions"]],
                         ["membership_required", "conditions_unverified"])
        joined = quote(eligibility={STORE: {"club_ids": ["999"]}})
        self.assertEqual(joined["promotions"][0]["offer_total_cents"], 1250)
        self.assertEqual(joined["line_total_cents"], 1800)
        self.assertIn("source_terms", price["promotions"][1]["terms"])
        with self.assertRaises(ValueError):
            quote(eligibility={OTHER: {"club_ids": ["999"]}})
        aged = quote(at="2026-12-12T12:00:00Z")
        self.assertEqual(aged["freshness"]["status"], "stale")
        self.assertEqual(aged["promotions"], [])
        history = query.history(current["id"], ["south"])
        self.assertEqual(len(history["events"]), 1)
        self.assertEqual((history["events"][0]["before"]["price_cents"],
                          history["events"][0]["after"]["price_cents"]), (1000, 900))
        self.assertEqual(history["stores"][STORE]["history_coverage"], "export_available")
        self.assertEqual(history["stores"][OTHER]["history_coverage"], "not_loaded")
        self.assertEqual(query.history(current["id"], ["south"], until=OBSERVED)["events"], [])

    def test_variants_local_and_uncertain_quantity_do_not_join(self):
        value = next(row["value"]["product"] for row in self.c_doc["records"] if row["family"] == "price")
        alt_scope = ["laib:victory", "7290696200003", "1", "41"]

        def identity(product, scope=SCOPE, store=STORE):
            return identify(product, scope, "incremental", store)[0]

        same = identity(value)
        self.assertEqual(same, identity(dict(value, quantity="1000", quantity_unit="גרם"), alt_scope, OTHER))
        legacy = dict(value, quantity_in_package=None)
        self.assertNotEqual(identify(legacy, SCOPE, "pages", STORE)[0],
                            identify(legacy, alt_scope, "pages", OTHER)[0])
        for changed in (dict(value, name="חלב וניל"), dict(value, quantity="0.5"),
                        dict(value, quantity_in_package="6"), dict(value, quantity_in_package=None)):
            self.assertNotEqual(same, identity(changed))
        local = dict(value, item_type="0", gtin=None)
        self.assertNotEqual(identity(local), identity(local, alt_scope, OTHER))
        self.assertNotEqual(identity(local), identity(dict(local, retailer_item_code=f"00{ITEM}")))
        self.assertNotEqual(identity(local), identity(dict(local, weighted=True)))
        unknown = dict(value, gtin=None, weighted=None)
        self.assertNotEqual(identity(unknown), identity(unknown, SCOPE, OTHER))
        with self.assertRaisesRegex(ValueError, "Unverified GTIN"):
            identity(dict(value, weighted=True))

    def test_build_determinism_and_verified_d_release(self):
        summary = self.assemble()
        second_path = self.root / "second"
        self.assertEqual(self.assemble(path=second_path, regions={"south": list(reversed(self.regions["south"]))}),
                         summary)
        first = release_files(self.output)
        second = release_files(second_path)
        self.assertEqual({key: sha256(path.read_bytes()) for key, path in first.items()},
                         {key: sha256(path.read_bytes()) for key, path in second.items()})
        repo = repository(self.config, allow_s3=False)
        repo.publish(first, apply=True)
        pinned = ReleaseReader(repo)
        engine = Engine(pinned, cache_bytes=10, cache_objects=1)
        prod = engine.search("חלב")["products"][0]
        request = {"operation": "basket", "lines": [{"product_id": prod["id"]}], "regions": ["south"], "at": NOW}
        reply = engine.execute(request)
        self.assertEqual(reply["release_id"], pinned.release.id)
        self.assertLessEqual(engine.cache.bytes, 10)
        manifest = repo.open_release().objects[MANIFEST]
        (repo.store.backend.root / repo._blob(manifest.sha256)).write_bytes(b"corrupted")
        with self.assertRaises(IntegrityError):
            Engine(ReleaseReader(repo))

    def test_malformed_scope_or_changed_source_aborts_build(self):
        path = self.pages_folder / "1-8.gz"
        body = path.read_bytes()
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "shard bytes"):
            self.assemble()
        self.assertFalse(self.output.exists())
        path.write_bytes(body)
        save(self.c_path, dict(self.c_doc, scope=["laib:mshuk", *SCOPE[1:]]))
        with self.assertRaisesRegex(ValueError, "normalized snapshot or scope"):
            self.assemble()
        self.assertFalse(self.output.exists())

    def test_query_limits_and_unresolved_only_region(self):
        self.assemble(regions={"south": [KEY, OTHER_KEY], "quarantine": [UNRESOLVED]})
        query = Engine(DirectoryReader(self.output))
        self.assertEqual(query.lookup_barcode("00000000")["products"], [])
        prod = query.lookup_barcode(ITEM)["products"][0]["id"]
        with self.assertRaises(ValueError):
            query.basket([{"product_id": prod, "quantity": ".5"}], ["south"], at=NOW)
        with self.assertRaises(ValueError):
            query.basket([{"product_id": prod}], ["south"], store_ids=[EMPTY], at=NOW)
        with self.assertRaises(ValueError):
            query.basket([{"product_id": prod}], ["south"], at=OLD)
        reply = query.basket([{"product_id": prod}], ["quarantine"], at=NOW)
        self.assertEqual(reply["lines"][0]["stores"], {})
        self.assertIn(UNRESOLVED, reply["unresolved_stores"])
        self.assertNotIn("canonical_id", reply["unresolved_stores"][UNRESOLVED])
