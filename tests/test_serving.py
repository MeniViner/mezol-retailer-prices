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
from serving.model import (
    LEGACY_UNITS, MANIFEST, base_quantity, bucket, catalog_path, comparable_price, identify,
    identity_alias, merged_metadata, packed, price_path, promo_path, unpacked,
    validated_previous_ids,
    promo_shard_path, store_path,
)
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
                UNRESOLVED: audited(None), ALIAS: dict(audited(OTHER), address="Test Street 8"),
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

    def test_legacy_placeholder_alias_cannot_reach_regional_build(self):
        path = self.audit / "identity-registry.json"
        registry = load(path)
        registry["stores"][ALIAS]["address"] = "unknown"
        save(path, registry)
        with self.assertRaisesRegex(ValueError, "Alias needs a new audit"):
            Sources(self.audit, pages=self.pages)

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
        return build(sources, kwargs.get("regions", self.regions), kwargs.get("path", self.output),
                     as_of=NOW, compact_search=kwargs.get("compact_search", False))

    def test_compact_search_preserves_product_contract_and_pages(self):
        self.assemble()
        alternate = self.output.parent / "compact-search"
        self.assemble(path=alternate, compact_search=True)
        legacy = Engine(DirectoryReader(self.output))
        compact = Engine(DirectoryReader(alternate))
        comparison = {"regions": ["south"], "limit": 1}
        first = compact.search("חלב", **comparison)
        self.assertEqual(first, legacy.search("חלב", **comparison))
        self.assertTrue(first["next_cursor"])
        self.assertEqual(
            compact.search("חלב", cursor=first["next_cursor"], **comparison),
            legacy.search("חלב", cursor=first["next_cursor"], **comparison),
        )
        self.assertEqual(compact.lookup_barcode(ITEM), legacy.lookup_barcode(ITEM))

    def test_compact_promotion_reads_only_product_buckets_and_keeps_quote(self):
        self.assemble()
        alternate = self.output.parent / "compact-search"
        self.assemble(path=alternate, compact_search=True)
        legacy = Engine(DirectoryReader(self.output))
        reader = RecordingReader(alternate)
        compact = Engine(reader)
        current = next(row for row in compact.lookup_barcode(ITEM)["products"] if row["quantity_in_package"] == "1")
        args = ([{"product_id": current["id"], "quantity": 2}], ["south"])
        options = {"store_ids": [STORE], "at": NOW, "eligibility": {STORE: {"club_ids": ["999"]}}}
        reader.paths.clear()
        before = legacy.basket(*args, **options)
        after = compact.basket(*args, **options)
        self.assertEqual((before["lines"], before["comparisons"]), (after["lines"], after["comparisons"]))
        self.assertEqual(after["comparisons"][STORE]["checkout_estimate_cents"], 1250)
        self.assertNotIn(promo_path("south", STORE), reader.paths)
        shards = {promo_shard_path("south", STORE, index) for index in range(16)}
        self.assertTrue(shards.intersection(reader.paths))
        self.assertLess(len(shards.intersection(reader.paths)), 16)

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
        self.assertEqual((listed["current_eligible"], listed["eligibility_reason"]), (False, "stale"))
        self.assertIsNone(listed["line_total_cents"])
        self.assertIsNone(listed["checkout_estimate_cents"])
        self.assertEqual(listed["historical_line_total_cents"], 800)
        self.assertFalse(reply["comparisons"][OTHER]["complete"])
        self.assertIsNone(reply["comparisons"][OTHER]["shelf_total_cents"])
        self.assertIn("stale", reply["comparisons"][OTHER]["incomplete_reasons"])
        self.assertEqual(listed["promotion_status"], "feed_not_loaded")
        missing = reply["lines"][0]["stores"][EMPTY]
        self.assertEqual((missing["price_status"], missing["price_cents"]), ("missing", None))
        self.assertEqual(missing["missing_reason"], "audit_unavailable")
        self.assertEqual(reply["lines"][0]["stores"][STORE]["missing_reason"], "not_in_snapshot")
        weight_offer = reply["lines"][1]["stores"][OTHER]
        self.assertEqual((weight_offer["price_basis"], weight_offer["historical_line_total_cents"]), ("kg", 340))
        self.assertIsNone(weight_offer["line_total_cents"])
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
        # A price that was current during the journey must not stay a
        # current quote once stale, and changing quantity cannot resurrect
        # the previous quote as current.
        self.assertEqual((aged["current_eligible"], aged["line_total_cents"],
                          aged["checkout_estimate_cents"]), (False, None, None))
        self.assertEqual(aged["historical_line_total_cents"], 1800)
        requoted = query.basket([{"product_id": current["id"], "quantity": 3}], ["south"],
                                store_ids=[STORE], at="2026-12-12T12:00:00Z")
        cell = requoted["lines"][0]["stores"][STORE]
        self.assertEqual((cell["current_eligible"], cell["line_total_cents"]), (False, None))
        self.assertEqual(cell["historical_line_total_cents"], 2700)
        self.assertFalse(requoted["comparisons"][STORE]["complete"])
        self.assertIsNone(requoted["comparisons"][STORE]["checkout_estimate_cents"])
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

    def test_plural_unit_spellings_keep_package_evidence_across_retailers(self):
        # The app-side identity and catalog maps already recognize גרמים,
        # ליטרים and יחי. Publication must not drop that evidence: the same
        # trade item reported with a plural unit joins the singular report
        # from another retailer and keeps its comparable unit price.
        value = next(row["value"]["product"] for row in self.c_doc["records"] if row["family"] == "price")
        alt_scope = ["laib:victory", "7290696200003", "1", "41"]
        other = "mezol:store:v1:7290696200003:1:41"
        for plural, singular in (
            (dict(value, quantity="1", quantity_unit="ליטרים"),
             dict(value, quantity="1000", quantity_unit="מל")),
            (dict(value, quantity="500", quantity_unit="גרמים"),
             dict(value, quantity="0.5", quantity_unit="קילוגרם")),
            (dict(value, quantity="1", quantity_unit="יחי"),
             dict(value, quantity="1", quantity_unit="יחידה")),
        ):
            with self.subTest(unit=plural["quantity_unit"]):
                ident, _, metadata = identify(plural, SCOPE, "incremental", STORE)
                self.assertEqual(ident, identify(singular, alt_scope, "incremental", other)[0])
                self.assertEqual(metadata["identity_confidence"], "gtin_package_reported")
                self.assertIsNone(metadata["local_code"])
                self.assertEqual(base_quantity(plural), base_quantity(singular))
                self.assertEqual(comparable_price(plural, 590), comparable_price(singular, 590))
                self.assertIsNotNone(comparable_price(plural, 590))
        # An unrecognized unit still abstains, and a plural unit never
        # turns a multipack into a comparable single package.
        unknown = dict(value, quantity="1", quantity_unit="??")
        ident, _, metadata = identify(unknown, SCOPE, "incremental", STORE)
        self.assertEqual(metadata["identity_confidence"], "store_scoped")
        self.assertNotEqual(ident, identify(unknown, alt_scope, "incremental", other)[0])
        self.assertIsNone(comparable_price(unknown, 590))
        multipack = dict(value, quantity="500", quantity_unit="גרמים", quantity_in_package="6")
        self.assertIsNone(comparable_price(multipack, 590))
        self.assertNotEqual(
            identify(multipack, SCOPE, "incremental", STORE)[0],
            identify(dict(value, quantity="500", quantity_unit="גרם"), SCOPE, "incremental", STORE)[0],
        )

    def test_plural_fix_replay_and_identity_continuity(self):
        # Before/after replay of one immutable fixture capture: identical
        # raw records, publisher unit map before (LEGACY_UNITS, pre-925385e)
        # and after (current UNITS). Fixture evidence, not real-data coverage.
        value = next(row["value"]["product"] for row in self.c_doc["records"] if row["family"] == "price")
        alt_scope = ["laib:victory", "7290696200003", "1", "41"]
        other = "mezol:store:v1:7290696200003:1:41"
        capture = [
            (dict(value, quantity="1", quantity_unit="ליטרים"), SCOPE, STORE),
            (dict(value, quantity="1000", quantity_unit="מל"), alt_scope, other),
            (dict(value, quantity="500", quantity_unit="גרמים"), SCOPE, STORE),
            (dict(value, quantity="0.5", quantity_unit="קילוגרם"), alt_scope, other),
            (dict(value, quantity="1", quantity_unit="יחי"), SCOPE, STORE),
            (dict(value, quantity="1", quantity_unit="יחידה"), alt_scope, other),
            (dict(value, quantity="1", quantity_unit="??"), SCOPE, STORE),
        ]
        def replay(units):
            rows = []
            for product, scope, store in capture:
                ident, _, metadata = identify(product, scope, "incremental", store, units=units)
                rows.append({"id": ident, "confidence": metadata["identity_confidence"],
                             "unit": product["quantity_unit"],
                             "comparable": comparable_price(product, 590) if units is None else None,
                             "previous_ids": metadata["previous_ids"]})
            return rows
        before, after = replay(LEGACY_UNITS), replay(None)
        # Denominators: 7 records, 3 plural spellings, 3 singular equivalents,
        # 1 unknown unit. Before: plurals store-scoped, no shared groups.
        self.assertEqual([r["confidence"] for r in before].count("store_scoped"), 4)
        self.assertEqual(len({r["id"] for r in before}), 7)
        # After: each plural joins its singular equivalent cross-retailer.
        self.assertEqual([r["confidence"] for r in after].count("store_scoped"), 1)
        for plural_index, singular_index in ((0, 1), (2, 3), (4, 5)):
            self.assertEqual(after[plural_index]["id"], after[singular_index]["id"])
            self.assertIsNotNone(after[plural_index]["comparable"])
            # Continuity: the historical store-scoped ID is carried as a
            # reversible alias, so saved references resolve instead of orphaning.
            self.assertEqual(after[plural_index]["previous_ids"], [before[plural_index]["id"]])
            alias = identity_alias(capture[plural_index][0], capture[plural_index][1],
                                   "incremental", capture[plural_index][2])
            self.assertEqual(alias, {"previous_id": before[plural_index]["id"],
                                     "id": after[plural_index]["id"],
                                     "reason": "plural_unit_spelling", "reversible": True})
            # Rollback: republishing with the legacy map reproduces the old ID.
            self.assertEqual(identify(capture[plural_index][0], capture[plural_index][1],
                                      "incremental", capture[plural_index][2],
                                      units=LEGACY_UNITS)[0], before[plural_index]["id"])
        # Singular and unknown records did not change identity; unknown stays
        # scoped and gets no alias into a shared identity.
        for index in (1, 3, 5, 6):
            self.assertEqual(before[index]["id"], after[index]["id"])
            self.assertEqual(after[index]["previous_ids"], [])
            self.assertIsNone(identity_alias(capture[index][0], capture[index][1],
                                             "incremental", capture[index][2]))

    def test_alias_union_survives_canonical_metadata_merge(self):
        # Two records merging into one canonical ID, each carrying a
        # distinct historical ID: neither alias may be discarded by the
        # deterministic metadata merge (the old min(metadata) defect).
        ident, old_a, old_b = "a" * 32, "b" * 32, "c" * 32
        left = {"id": ident, "name": "חלב", "previous_ids": [old_a]}
        right = {"id": ident, "name": "חלב בקרטון", "previous_ids": [old_b, old_a]}
        merged = merged_metadata(left, right)
        self.assertEqual(merged["previous_ids"], [old_a, old_b])
        self.assertEqual(merged_metadata(right, left)["previous_ids"], [old_a, old_b])
        # Invalid, self-referential, or cross-product aliases fail closed.
        for bad in ({"id": ident, "previous_ids": ["not-an-id"]},
                    {"id": ident, "previous_ids": [ident]},
                    {"id": ident, "previous_ids": "b" * 32}):
            with self.assertRaises(ValueError):
                validated_previous_ids(bad)
        with self.assertRaises(ValueError):
            merged_metadata(left, {"id": "d" * 32, "previous_ids": []})

    def test_build_publishes_historical_alias_index(self):
        # Make the incremental record a plural-spelling record so its
        # pre-fix store-scoped ID must be carried and indexed.
        for record in self.c_doc["records"]:
            if record["family"] == "price":
                record["value"]["product"]["quantity_unit"] = "ליטרים"
        save(self.c_path, self.c_doc)
        self.assemble(compact_search=True)
        value = next(row["value"]["product"] for row in self.c_doc["records"]
                     if row["family"] == "price")
        ident, _, metadata = identify(value, SCOPE, "incremental", STORE)
        [previous] = metadata["previous_ids"]
        shard = self.output / catalog_path("aliases", bucket(previous))
        entry = unpacked(shard.read_bytes())[previous]
        self.assertEqual(entry["id"], ident)
        self.assertIn(previous, entry["previous_ids"])
        self.assertTrue(entry["reversible"])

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

    def test_regional_discovery_pages_bind_query_scope_and_release(self):
        self.assemble(regions={"north": [OTHER_KEY, ALIAS], "south": [KEY, UNRESOLVED, EMPTY_KEY]})
        reader = RecordingReader(self.output)
        engine = Engine(reader)
        regions = engine.execute({"operation": "regions", "limit": 1})
        self.assertEqual(regions["regions"][0], {"id": "north", "resolved_stores": 1, "unresolved_stores": 0})
        second = engine.regions(cursor=regions["next_cursor"])["regions"][0]
        self.assertEqual(second["id"], "south")
        page = engine.stores(["south"], limit=1)
        self.assertEqual(page["total_matches"], 3)
        rest = engine.stores(["south"], cursor=page["next_cursor"])
        self.assertEqual({r["id"] for r in page["stores"] + rest["stores"]}, {None, STORE, EMPTY})
        self.assertEqual(engine.stores(["north"])["total_matches"], 1)
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.stores(["north"], cursor=page["next_cursor"])
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.stores(["south"], text="אחר", cursor=page["next_cursor"])
        engine.reader.release_id = "a" * 64
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.stores(["south"], cursor=page["next_cursor"])
        reader.paths.clear()
        found = engine.search("חלב", regions=["north"])
        self.assertEqual(len(found["products"]), 1)
        ident = found["products"][0]["id"]
        self.assertFalse(any("/prices/" in path for path in reader.paths))
        self.assertEqual(engine.product(ident, ["north"])["product"]["id"], ident)
        self.assertIsNone(engine.product(ident, ["south"])["product"])
        global_page = engine.search("חלב", limit=1)
        self.assertEqual(len(engine.search("חלב", cursor=global_page["next_cursor"])["products"]), 1)
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.search("חלב", regions=["north"], cursor=global_page["next_cursor"])
        barcode = engine.lookup_barcode(ITEM, limit=1)
        self.assertEqual((barcode["lookup_state"], barcode["has_more"]), ("ambiguous", True))
        remaining = engine.lookup_barcode(ITEM, cursor=barcode["next_cursor"])
        self.assertNotEqual(barcode["products"][0]["id"], remaining["products"][0]["id"])
        self.assertEqual(remaining["lookup_state"], "ambiguous")
        south = engine.lookup_barcode(ITEM, regions=["north", "south"], store_ids=[STORE])
        self.assertEqual((south["lookup_state"], len(south["products"])), ("exact", 1))
        self.assertEqual(engine.lookup_barcode(ITEM, regions=["north"])["lookup_state"], "needs_verification")
        self.assertEqual(engine.lookup_barcode(ITEM, regions=["south"], store_ids=[EMPTY])["lookup_state"], "unknown")
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.lookup_barcode(ITEM, regions=["north", "south"], store_ids=[STORE], cursor=barcode["next_cursor"])
        with self.assertRaisesRegex(ValueError, "region"):
            engine.lookup_barcode(ITEM, store_ids=[STORE])
        self.assertEqual(engine.lookup_barcode("0000000000017")["lookup_state"], "unknown")
        self.assertEqual(engine.lookup_barcode("0000000000018")["lookup_state"], "invalid")
        # Older v1 publications do not have membership annotations.
        engine.manifest.pop("search_index")
        self.assertEqual(engine.search("חלב", regions=["north"])["products"], found["products"])

    def test_spelling_and_alias_candidates_keep_constraints_and_exact_results_first(self):
        def local(code, name):
            return [f"{GLN}-{code}", name, 1, "יחידה", "", 500, False]
        self.pages_add(OTHER_KEY, "8", OTHER, OLD, [
            local("101", "יוגורט טבעי 3%"), local("102", "יוגורט טבעי 30%"),
            local("103", "תפוחי אדמה"), local("104", "אטריות ביצים"),
            local("105", "איטריות אורז"), local("106", "תפוחי אדמה אורגני"),
        ])
        save(self.pages_folder / "index.json", {"stores": self.pages_entries})
        save(self.audit / "health.json", self.audit_health)
        self.assemble()
        engine = Engine(DirectoryReader(self.output))
        self.assertEqual(engine.search("איטריות")["match_mode"], "prefix")
        self.assertEqual([item["name"] for item in engine.search("איטריות")["products"]], ["איטריות אורז"])
        alias = engine.search('תפו"א אורגני')
        self.assertEqual(alias["match_mode"], "alias")
        self.assertEqual([product["name"] for product in alias["products"]], ["תפוחי אדמה אורגני"])
        misspelling = engine.search("נוגורט טבעי 3%")
        self.assertEqual(misspelling["match_mode"], "spelling")
        self.assertEqual([product["name"] for product in misspelling["products"]], ["יוגורט טבעי 3%"])
        self.assertEqual(engine.search("נוגורט טבעי 4%")["products"], [])
        self.assertEqual(engine.search('תפו"א ללא')["products"], [])

    def test_history_cursor_keeps_reassigned_package_prices_separate(self):
        def with_quantity(price, qty, hour):
            return named_item(price, hour=hour).replace("<Quantity>1.00</Quantity>", f"<Quantity>{qty}</Quantity>")
        self.history = self.root / "reassigned-history"
        with IncrementalEngine(":memory:") as ledger:
            for kind, hour, price, qty in (("PriceFull", 3, "10", "1"),
                                         ("Price", 5, "9", "1"), ("Price", 7, "14", "2")):
                ledger.ingest(source(kind, hour, observed=OBSERVED), xml(kind, with_quantity(price, qty, hour)))
                row = next(iter(ledger.current("price", SCOPE)))
                ident = identify(row["value"]["product"], SCOPE, "incremental", STORE)[0]
                if qty == "1":
                    previous = ident
            self.c_doc["records"] = [row]
            save(self.c_path, self.c_doc)
            export_partitions(ledger.db, self.history)
        self.assemble()
        engine = Engine(DirectoryReader(self.output))
        old = engine.history(previous, ["south"], limit=1)
        self.assertEqual(old["events"][0]["before"]["price_cents"], 900)
        self.assertIsNone(old["events"][0]["after"])
        self.assertEqual(old["events"][0]["identity_transition"], "left")
        next_row = engine.history(previous, ["south"], limit=1, cursor=old["next_cursor"])
        self.assertEqual(next_row["events"][0]["after"]["price_cents"], 900)
        self.assertIsNone(next_row["next_cursor"])
        new = engine.history(ident, ["south"])
        self.assertIsNone(new["events"][0]["before"])
        self.assertEqual(new["events"][0]["after"]["price_cents"], 1400)
        with self.assertRaisesRegex(ValueError, "Cursor"):
            engine.history(ident, ["south"], cursor=old["next_cursor"])

    def test_history_checksum_failure_leaves_no_output_and_old_manifests_still_load(self):
        path = self.history / "manifest.json"
        manifest = load(path)
        manifest["partitions"][0]["jsonl_sha256"] = "0" * 64
        save(path, manifest)
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.assemble()
        self.assertFalse(self.output.exists())
        del manifest["partitions"][0]["jsonl_sha256"]
        save(path, manifest)
        self.assemble()

    def test_numeric_city_uses_only_a_matching_reported_directory_label(self):
        path = self.root / "directory.json"
        fields = ["Chain", "Store", "Road", "רמת גן", 8600, "1", "", GLN, False]
        identity = audited(STORE, city="8600")
        for i, value, expected in ((8, False, "רמת גן"), (8, True, None), (4, 1111, None),
                                   (7, "7290696200003", None)):
            row = list(fields)
            row[i] = value
            save(path, {"day": NOW[:10], "stores": {KEY: row}})
            sources = Sources(self.audit, store_directory=path)
            location = sources.city_label(KEY, identity, NOW)
            self.assertEqual((location["label"], location["code"]), (expected, "8600"))
            if expected:
                self.assertEqual(location["provenance"]["sha256"], sha256(path.read_bytes()))
                self.assertIsNone(sources.city_label(KEY, identity, OLD)["label"])
                self.assertEqual(sources.city_label(KEY, identity, "2026-12-06T23:00:00Z")["label"], expected)
        save(path, {"day": "2026-00-99", "stores": {KEY: fields}})
        with self.assertRaises(ValueError):
            Sources(self.audit, store_directory=path)

    def test_single_barcode_candidate_requires_supported_package_identity(self):
        first = self.root / "known"
        self.assemble(path=first, regions={"local": [KEY]})
        self.assertEqual(Engine(DirectoryReader(first)).lookup_barcode(ITEM)["lookup_state"], "exact")
        second = self.root / "legacy"
        self.assemble(path=second, regions={"local": [OTHER_KEY]})
        self.assertEqual(Engine(DirectoryReader(second)).lookup_barcode(ITEM)["lookup_state"], "needs_verification")
