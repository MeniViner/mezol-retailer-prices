import gzip
import io
import json
from pathlib import Path
import tempfile
import sqlite3
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import httpx

from incremental.engine import Engine
from incremental.feed import parse_feed
from incremental.history import export_partitions
from incremental.model import FeedError, Source
from incremental.promotions import quote
from incremental.retrieval import fetch

GLN = "7290027600007"
RETAILER = "shufersal:shufersal"
SCOPE = (RETAILER, GLN, "1", "7")
DAY = "2026-12-07"
OBS = DAY + "T23:00:00+02:00"
ITEM = "7290000933184"
HOST = "public.example"


def file(kind, hour, day="20261207"):
    identity = "000" if kind == "Stores" else "001-007"
    return f"{kind}{GLN}-{identity}-{day}-{hour:02d}0000.gz"


def source(kind, hour, **kwargs):
    return Source(RETAILER, GLN, kwargs.get("provider", "retailer"), file(kind, hour, kwargs.get("day", "20261207")),
                  kwargs.get("observed", OBS), kwargs.get("url"))


def xml(kind, rows, *, store="007", gln=GLN):
    wrapper = "Items" if kind.startswith("Price") else "Promotions"
    return (f"<Root><ChainID>{gln}</ChainID><SubChainID>001</SubChainID>"
            f"<StoreID>{store}</StoreID><{wrapper}>{rows}</{wrapper}></Root>").encode()


def item(amount="10.00", code=ITEM, status="", hour=2, *, weighted="0", label="מוצר"):
    return f"""<Item><ItemCode>{code}</ItemCode><ItemType>1</ItemType><ItemName>{label}</ItemName>
      <ItemPrice>{amount}</ItemPrice><bIsWeighted>{weighted}</bIsWeighted><AllowDiscount>1</AllowDiscount>
      <Quantity>1.00</Quantity><UnitQty>קילוגרם</UnitQty><UnitOfMeasure>1 קילוגרם</UnitOfMeasure>
      <UnitOfMeasurePrice>1.237</UnitOfMeasurePrice><ItemStatus>{status}</ItemStatus>
      <PriceUpdateTime>{DAY}T{hour:02d}:00:00</PriceUpdateTime></Item>"""


def promotion(*, code="001", start=3, end=18, reward="1", minimum="2", amount="15.01", percentage="",
              basket="", club="0", item_conditions="", extra="", grouped=False, other_code=""):
    details = (f"<RewardType>{reward}</RewardType><MinQty>{minimum}</MinQty>"
               f"<DiscountedPrice>{amount}</DiscountedPrice><DiscountRate>{percentage}</DiscountRate>")
    def promo_item(code, details=""):
        return (f"<PromotionItem><ItemCode>{code}</ItemCode><ItemType>1</ItemType>"
                f"{details}{item_conditions}</PromotionItem>")
    if grouped:
        items = promo_item(ITEM, details) + (promo_item(other_code, details) if other_code else "")
        rules = ("<Groups><Group><GroupID>1</GroupID><PromotionItems>"
                 f"{items}</PromotionItems></Group></Groups>")
    else:
        rules = details + f"<PromotionItems>{promo_item(ITEM)}</PromotionItems>"
    return f"""<Promotion><PromotionID>{code}</PromotionID><PromotionDescription>מבצע</PromotionDescription>
        <ClubID>{club}</ClubID><MinPurchaseAmount>{basket}</MinPurchaseAmount>
        <PromotionUpdateTime>{DAY}T02:00:00</PromotionUpdateTime>
        <PromotionStartDate>{DAY}</PromotionStartDate><PromotionStartHour>{start:02d}:00:00</PromotionStartHour>
        <PromotionEndDateTime>{DAY}T{end:02d}:00:00</PromotionEndDateTime>
        {rules}{extra}</Promotion>"""


class IncrementalTest(unittest.TestCase):
    def setUp(self):
        self.engine = Engine(":memory:")
        self.addCleanup(self.engine.db.close)

    def ingest(self, kind, hour, rows, **kwargs):
        return self.engine.ingest(source(kind, hour, **kwargs), xml(kind, rows))

    def current(self, family="price", **kwargs):
        return {row["key"]: row for row in self.engine.current(family, SCOPE, **kwargs)}

    def ledger(self):
        return [json.loads(row[0]) for row in self.engine.db.execute("SELECT event FROM history ORDER BY rowid")]

    def test_fresh_baseline_missing_delta_and_idempotent_replay(self):
        self.assertEqual(self.ingest("Price", 8, item("9")).status, "needs_baseline")
        self.assertEqual(self.ingest("PriceFull", 4, item(status="0")).status, "baseline")
        self.assertFalse(self.ledger())
        self.assertEqual(self.ingest("Price", 8, item("9")).changes, 1)
        self.assertEqual(self.ingest("Price", 8, item("9")).status, "duplicate")
        recompressed = gzip.compress(xml("Price", item("9")), mtime=1)
        self.assertEqual(self.engine.ingest(source("Price", 8), recompressed).status, "duplicate")
        self.assertEqual(len(self.ledger()), 1)
        self.assertEqual(self.ledger()[0]["after"]["price_cents"], 900)
        self.assertEqual(self.current()[ITEM]["value"]["product"]["gtin"], "07290000933184")

    def test_late_full_recovers_missed_updates_and_protects_newer_records(self):
        self.ingest("PriceFull", 4, item() + item(code="2") + item(code="3"))
        self.ingest("Price", 12, item("9", hour=11) + item(code="3", status="0", hour=11))
        result = self.ingest("PriceFull", 10, item("10", hour=9) + item("7", code="2", hour=9) + item(code="3"))
        self.assertEqual((result.changes, result.stale_rows), (1, 2))
        self.assertEqual(self.ingest("Price", 9, item("2", code="99")).status, "stale")
        self.assertEqual(self.ingest("Price", 13, item("8", hour=8)).stale_rows, 1)
        self.assertEqual(set(self.current()), {ITEM, "2"})
        self.assertEqual(self.current()[ITEM]["value"]["price_cents"], 900)
        self.assertEqual(self.current()["2"]["value"]["price_cents"], 700)
        self.assertEqual(self.ingest("PriceFull", 15, item("9", hour=11)).changes, 1)
        self.assertEqual(self.ledger()[-1]["reason"], "snapshot_absence")
        self.assertEqual(self.ingest("PriceFull", 14, item("8", hour=13)).status, "stale")

    def test_unrelated_late_delta_and_metadata_only_refresh(self):
        self.ingest("PriceFull", 4, item() + item(code="2"))
        self.ingest("Price", 12, item("9", hour=11))
        self.assertEqual(self.ingest("Price", 7, item("7", code="2", hour=6)).changes, 1)
        self.assertEqual(self.ingest("Price", 13, item("9", hour=12, label="שם מתוקן")).changes, 0)
        self.assertEqual(self.current()[ITEM]["value"]["product"]["name"], "שם מתוקן")

    def test_conflicting_duplicates_corruption_and_identity_leave_state_intact(self):
        self.ingest("PriceFull", 4, item())
        with self.assertRaisesRegex(FeedError, "duplicate record"):
            self.ingest("PriceFull", 5, item() + item("9"))
        with self.assertRaisesRegex(FeedError, "Invalid XML"):
            self.engine.ingest(source("PriceFull", 5), xml("PriceFull", item())[:-9])
        with self.assertRaisesRegex(FeedError, "branch differs"):
            self.engine.ingest(source("PriceFull", 5), xml("PriceFull", item(), store="008"))
        with self.assertRaisesRegex(FeedError, "Empty"):
            self.ingest("PriceFull", 5, "")
        self.ingest("PriceFull", 5, item("9") + item("9"))
        with self.assertRaisesRegex(FeedError, "Conflicting files"):
            self.ingest("PriceFull", 5, item("8"))
        with self.assertRaisesRegex(FeedError, "Provider"):
            self.ingest("Price", 6, item("8"), provider="mirror")
        self.assertEqual(self.current()[ITEM]["value"]["price_cents"], 900)
        self.assertEqual(len(self.ledger()), 1)

    def test_transaction_rolls_back_rows_and_fingerprint_on_interruption(self):
        self.ingest("PriceFull", 4, item())
        self.engine.db.execute("""CREATE TEMP TRIGGER interrupt BEFORE INSERT ON history
                                BEGIN SELECT RAISE(ABORT,'simulated write failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated write failure"):
            self.ingest("Price", 8, item("9"))
        self.assertEqual(self.current()[ITEM]["value"]["price_cents"], 1000)
        self.assertFalse(self.ledger())
        self.engine.db.execute("DROP TRIGGER interrupt")
        self.assertEqual(self.ingest("Price", 8, item("9")).changes, 1)

    def test_archives_stores_identity_and_weighted_product(self):
        stores = (f"<Chain><ChainID>{GLN}</ChainID><LastUpdateDate>{DAY}</LastUpdateDate>"
                  "<LastUpdateTime>02:01:34</LastUpdateTime><SubChains>"
                  "<SubChain><SubChainID>001</SubChainID><Stores><Store><StoreID>007</StoreID>"
                  "<StoreType>1</StoreType></Store></Stores></SubChain></SubChains></Chain>")
        filename = f"Stores{GLN}-000-20261207-020.gz"
        batch = parse_feed(Source(RETAILER, GLN, "retailer", filename, OBS), stores.encode("utf-16"))
        self.assertEqual(batch.publication_precision, "stores-header")
        self.engine.apply(batch)
        self.assertEqual(list(self.engine.current("stores", (*SCOPE[:2], "0")))[0]["key"], "1/7")
        zip_bytes = io.BytesIO()
        with ZipFile(zip_bytes, "w") as archive:
            archive.writestr("published.xml", xml("PriceFull", item(weighted="1") + item(code="001")))
        self.engine.ingest(source("PriceFull", 4), zip_bytes.getvalue())
        product = self.current()[ITEM]["value"]["product"]
        self.assertTrue(product["weighted"])
        self.assertIsNone(product["gtin"])
        self.assertEqual(self.current()["001"]["value"]["product"]["retailer_item_code"], "001")
        self.assertEqual(self.current()[ITEM]["value"]["unit_price_cents"], 124)
        for payload in (b"\x1f\x8b", b"PKbad", b"<!DOCTYPE Root><Root/>"):
            with self.subTest(payload=payload), self.assertRaises(FeedError):
                parse_feed(source("PriceFull", 5), payload)

    def test_expiry_effective_observation_times_and_explicit_promo_removal(self):
        self.ingest("PromoFull", 4, promotion() + promotion(code="002"))
        result = self.ingest("Promo", 8, '<Promotion><PromotionID>002</PromotionID><IsDeleted>true</IsDeleted></Promotion>')
        self.assertEqual(result.changes, 1)
        self.assertEqual(self.engine.expire(DAY + "T18:00:00+02:00"), 0)  # before file was observed
        self.assertEqual(self.engine.expire(OBS), 1)
        self.assertEqual(self.engine.expire(OBS), 0)
        self.assertFalse(self.current("promo"))
        self.assertEqual([e["operation"] for e in self.ledger()], ["remove", "expire"])
        event = self.ledger()[-1]
        self.assertEqual(event["effective_at"], DAY + "T16:00:00.000000+00:00")
        self.assertEqual(event["observed_at"], DAY + "T21:00:00.000000+00:00")
        self.assertEqual(self.ingest("Promo", 12, promotion()).changes, 0)
        self.assertEqual(self.ingest("Promo", 13, promotion(end=23)).changes, 0)
        self.assertEqual(self.ingest("Promo", 14, promotion(end=23, extra="<UnknownRestriction>1</UnknownRestriction>")).changes, 0)
        renewed = promotion().replace(f"{DAY}T18:00:00", "2026-12-08T18:00:00")
        self.assertEqual(self.ingest("Promo", 15, renewed).changes, 1)
        self.assertIn("001", self.current("promo"))

    def test_quote_membership_weighted_and_quantity(self):
        self.ingest("PriceFull", 4, item())
        self.ingest("PromoFull", 4, promotion(club="club-1", grouped=True))
        offer = self.current("promo")["001"]
        price = self.current()[ITEM]
        at = DAY + "T10:00:00+02:00"
        self.assertEqual(quote(offer, price, at=at, quantity=2).status, "membership_required")
        self.assertEqual(quote(offer, price, at=at, quantity=2,
                               club_ids="not-club-1").status, "membership_required")
        self.assertEqual(quote(offer, price, at=at, quantity=1, club_ids=["club-1"]).status, "ineligible_quantity")
        self.assertEqual(quote(offer, price, at=at, quantity=2, club_ids=["club-1"]).offer_total_cents, 1501)
        self.assertEqual(quote(offer, price, at=DAY + "T18:00:00+02:00", quantity=2).status, "expired")
        price["value"]["product"]["weighted"] = True
        self.assertEqual(quote(offer, price, at=at, quantity=2, club_ids=["club-1"]).status, "ineligible_item")
        price["scope"] = [*SCOPE[:3], "99"]
        self.assertEqual(quote(offer, price, at=at, quantity=2).status, "ineligible_store")

    def test_quote_percentage_basket_and_unknown_terms(self):
        self.ingest("PriceFull", 4, item())
        self.ingest("PromoFull", 4, promotion(reward="2", minimum="1", amount="", percentage="15.05")
                    + promotion(code="002", reward="4", basket="150")
                    + promotion(code="003", grouped=True, other_code="444")
                    + promotion(code="004", extra='<Eligibility mode="unknown"><Code>9</Code></Eligibility>')
                    + promotion(code="005", amount="-20")
                    + promotion(code="006", extra="<AdditionalRestrictions>online</AdditionalRestrictions>")
                    + promotion(code="007", basket="unknown")
                    + promotion(code="008", extra="<Condition>one</Condition><Condition>two</Condition>")
                    + promotion(code="009", club="0 - כלל הלקוחות",
                                extra="<MinNoOfItemOffered>10</MinNoOfItemOffered>"))
        promos = self.current("promo")
        price = self.current()[ITEM]
        at = DAY + "T11:00:00+02:00"
        self.assertEqual(quote(promos["001"], price, at=at, quantity=1).offer_total_cents, 850)
        self.assertEqual(quote(promos["002"], price, at=at, quantity=2).status, "basket_requirement")
        self.assertEqual(quote(promos["002"], price, at=at, quantity=2,
                               qualifying_basket_cents=15000).offer_total_cents, 1501)
        self.assertEqual(quote(promos["009"], price, at=at, quantity=2).offer_total_cents, 1501)
        self.assertEqual(promos["009"]["value"]["minimum_items_offered"], "10")
        for key in ("003", "004", "005", "006", "007", "008"):
            self.assertEqual(quote(promos[key], price, at=at, quantity=2).status, "unsupported")
        self.assertIn('"mode":"unknown"', json.dumps(promos["004"]["value"]["source_terms"], separators=(",", ":")))

    def test_partition_bytes_stable_and_retention_uses_observation_date(self):
        self.ingest("PriceFull", 4, item())
        self.ingest("Price", 8, item("9", hour=7))
        with tempfile.TemporaryDirectory() as tmp:
            left, right, empty = (Path(tmp) / part for part in ("left", "right", "empty"))
            a = export_partitions(self.engine.db, left)
            b = export_partitions(self.engine.db, right)
            self.assertEqual(a, b)
            data = (left / a[0]["path"]).read_bytes()
            self.assertEqual(data, (right / b[0]["path"]).read_bytes())
            self.assertEqual(json.loads(gzip.decompress(data))["after"]["price_cents"], 900)
            self.assertFalse(export_partitions(self.engine.db, empty, since="2026-12-08"))

    def test_history_manifest_failure_leaves_the_destination_available_for_retry(self):
        self.ingest("PriceFull", 4, item())
        self.ingest("Price", 8, item("9", hour=7))
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "history"
            with patch.object(Path, "write_text", side_effect=OSError("interrupted")):
                with self.assertRaisesRegex(OSError, "interrupted"):
                    export_partitions(self.engine.db, target)
            self.assertEqual(list(Path(tmp).iterdir()), [])
            partitions = export_partitions(self.engine.db, target)
            self.assertEqual(partitions[0]["events"], 1)
            with self.assertRaises(FileExistsError):
                export_partitions(self.engine.db, target)

    def test_conditional_transport_only_commits_applied_validators(self):
        name = file("Price", 8)
        params = dict(retailer=RETAILER, gln=GLN, provider="retailer", filename=name,
                      url=f"https://{HOST}/{name}?ephemeral=secret", allowed_hosts=[HOST])
        requests = []
        def handle(request):
            requests.append(request)
            headers = {"etag": '"v1"'}
            if request.headers.get("If-None-Match"):
                return httpx.Response(304, headers=headers, stream=httpx.ByteStream(b""))
            payload = xml("Price", item("9"))
            return httpx.Response(200, headers=headers, stream=httpx.ByteStream(payload))
        with httpx.Client(transport=httpx.MockTransport(handle)) as client:
            self.assertEqual(fetch(self.engine, **params, client=client)["status"], "needs_baseline")
            self.ingest("PriceFull", 4, item())
            self.assertEqual(fetch(self.engine, **params, client=client)["status"], "applied")
            self.assertEqual(fetch(self.engine, **params, client=client)["status"], "not_modified")
            with self.assertRaisesRegex(FeedError, "allowed host"):
                fetch(self.engine, **{**params, "allowed_hosts": ["elsewhere.example"]}, client=client)
        self.assertNotIn("If-None-Match", requests[1].headers)
        self.assertNotIn("ephemeral", self.ledger()[0]["provenance"]["url"])


if __name__ == "__main__":
    unittest.main()
