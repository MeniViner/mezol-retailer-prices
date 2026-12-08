"""Run C → F → D and verify it independently of the promotion matcher."""
import json
from pathlib import Path

import pytest

from incremental.feed import parse_feed
from incremental.model import FeedError, Source
from object_storage.__main__ import repository
from pilot_promotions import run_shadow
from serving.query import Engine, ReleaseReader
from test_incremental import GLN, ITEM, RETAILER, file, item, promotion, xml
from test_serving import STORE, audited, named_item, save

KEY = f"{RETAILER}|1|7"
REGION = "pilot"
FIRST_SEEN = "2026-12-07T09:00:00Z"
NEXT_SEEN = "2026-12-07T09:30:00Z"
BEFORE = "2026-12-07T09:15:00Z"
AFTER = "2026-12-07T10:15:00Z"
OTHER = "7290000066134"


def capture(root, filenames, observed_at):
    root.mkdir(parents=True)
    files = []
    for name, raw in filenames.items():
        (root / name).write_bytes(raw)
        files.append({"filename": name, "observed_at": observed_at})
    save(root / "manifest.json", {"schema_version": 1, "files": files})
    return root / "manifest.json"


def fixture(root):
    root = Path(root)
    audit = root / "audit"
    save(audit / "identity-registry.json", {"schema_version": "1.0.0", "generated_at": FIRST_SEEN,
                                          "stores": {KEY: audited(STORE)}, "aliases": {}})
    save(audit / "health.json", {"schema_version": "1.0.0", "generated_at": FIRST_SEEN, "stores": {},
                                "thresholds": {"fresh_hours": 24, "stale_hours": 48,
                                               "future_tolerance_minutes": 15}})
    p = (
        promotion(code="01", amount="15", end=12) +
        promotion(code="02", amount="12", end=12, club="999") +
        promotion(code="03", reward="4", amount="10", basket="150", end=12, club="999") +
        promotion(code="04", amount="1", end=12, extra="<Remarks>קופון</Remarks>") +
        promotion(code="05", amount="5", end=12, minimum="1").replace(ITEM, OTHER)
    )
    baseline = capture(root / "baseline", {
        file("PriceFull", 4): xml("PriceFull", named_item() + named_item("8", code=OTHER)),
        file("PromoFull", 4): xml("PromoFull", p),
    }, FIRST_SEEN)
    update = capture(root / "update", {
        file("Price", 11): xml("Price", item(code=OTHER, status="0", hour=10)),
    }, NEXT_SEEN)
    return audit, baseline, update


def query_report(report):
    return Engine(ReleaseReader(repository(Path(report["storage_config"]), allow_s3=False)))


def test_basket_quantity_membership_qualifying_spend_and_exclusive_selection(tmp_path):
    audit, baseline, update = fixture(tmp_path)
    workspace = tmp_path / "workspace"
    first = run_shadow(workspace, audit, KEY, REGION, manifest=baseline, at=BEFORE)
    assert first["status"] == "verified"
    assert first["baseline_days"] == {"price": ["2026-12-07"], "promo": ["2026-12-07"]}
    assert first["history_events"] == 0
    engine = query_report(first)
    ident = engine.lookup_barcode(ITEM)["products"][0]["id"]
    removed_id = engine.lookup_barcode(OTHER)["products"][0]["id"]

    def calculate(quantity, club=False, subtotal=None):
        result = engine.basket([{"product_id": ident, "quantity": quantity}], [REGION], at=BEFORE,
                               eligibility={STORE: {"club_ids": ["999"] if club else [],
                                                    "qualifying_basket_cents": subtotal}})
        cell = result["lines"][0]["stores"][STORE]
        return cell, result["comparisons"][STORE]

    # Independent arithmetic on fixture amounts. Neither C nor F supplies expectations.
    for units, club, subtotal, expected in (
        (1, False, None, 1000), (2, False, 15000, 1500), (2, True, 14999, 1200),
        (2, True, 15000, 1000), (3, True, 20000, 3000),
    ):
        cell, comparison = calculate(units, club, subtotal)
        assert comparison["shelf_total_cents"] == 1000 * units
        assert comparison["checkout_estimate_cents"] == expected
        assert comparison["stacking"] == "one_offer_per_line"
        assert cell["line_total_cents"] == 1000 * units
    cell, _ = calculate(2, True, 15000)
    assert cell["selected_promotion_id"] == "03"
    assert [p["reason_codes"] for p in cell["promotions"]] == [
        ["alternative_not_stacked"], ["alternative_not_stacked"], [], ["unstructured_conditions"],
    ]

    # Apply a real pipeline deletion and advance the C expiration clock.
    second = run_shadow(workspace, audit, KEY, REGION, manifest=update, at=AFTER)
    third = run_shadow(workspace, audit, KEY, REGION, manifest=update, at=AFTER)
    assert second["expirations"] == 5 and third["expirations"] == 0
    assert second["history_events"] == third["history_events"] == 6
    assert second["publication"]["release"] == third["publication"]["release"]
    assert third["publication"]["uploaded_objects"] == 0
    assert third["files"][0]["status"] == "duplicate"
    final = query_report(second)
    assert final.lookup_barcode(OTHER)["products"] == []
    basket = final.basket([{"product_id": ident, "quantity": 2}, {"product_id": removed_id}],
                          [REGION], at=AFTER)
    assert basket["lines"][0]["stores"][STORE]["promotions"] == []
    assert basket["lines"][0]["stores"][STORE]["checkout_estimate_cents"] == 2000
    assert basket["lines"][1]["stores"][STORE]["price_status"] == "missing"
    assert basket["comparisons"][STORE]["checkout_estimate_cents"] is None
    assert final.history(removed_id, [REGION])["events"][0]["operation"] == "remove"
    assert "history/manifest.json" in final.reader.release.objects


def test_corrupt_capture_leaves_the_verified_release_active(tmp_path):
    audit, baseline, update = fixture(tmp_path)
    workspace = tmp_path / "workspace"
    first = run_shadow(workspace, audit, KEY, REGION, manifest=baseline, at=BEFORE)
    (update.parent / file("Price", 11)).write_bytes(b"<Root>incomplete")
    with pytest.raises(FeedError, match="Invalid XML"):
        run_shadow(workspace, audit, KEY, REGION, manifest=update, at=AFTER)
    assert query_report(first).reader.release_id == first["publication"]["release"]


@pytest.mark.parametrize("quantity_text, header, restriction, expected", [
    ("2 ב-15.01 ש\"ח", "2.0000", "", True),
    ("2 ב-15.00 ש\"ח", "2.0000", "", False),
    ("3 ב-15.01 ש\"ח", "2.0000", "", False),
    ("2 ב-15.01 ש\"ח", "3.0000", "", False),
    ("לחברי מועדון 2 ב-15.01 ש\"ח", "2.0000", "", False),
    ("2 ב-15.01 ש\"ח", "2.0000", "<AdditionalRestrictions>קופון</AdditionalRestrictions>", False),
])
def test_good_pharm_header_requires_an_independent_description_match(quantity_text, header, restriction, expected):
    gln = "7290058197699"
    promo = promotion(grouped=True, item_conditions="<bIsWeighted>0</bIsWeighted>",
                      extra=f"<IsGiftItem>{header}</IsGiftItem>{restriction}")
    promo = promo.replace("<PromotionDescription>מבצע", f"<PromotionDescription>מוצר {quantity_text}")
    raw = xml("PromoFull", promo, gln=gln)
    name = f"PromoFull{gln}-001-007-20261207-040000.gz"
    for retailer in ("bina:goodpharm", "cerberus:example"):
        batch = parse_feed(Source(retailer, gln, "retailer", name, FIRST_SEEN), raw)
        rule = next(iter(batch.rows.values())).value["rule"]
        assert (rule is not None) == (retailer == "bina:goodpharm" and expected)


def browser_fixture(root):
    audit, baseline, update = fixture(root)
    first = run_shadow(root / "before", audit, KEY, REGION, manifest=baseline, at=BEFORE)
    initial = run_shadow(root / "after", audit, KEY, REGION, manifest=baseline, at=BEFORE)
    second = run_shadow(root / "after", audit, KEY, REGION, manifest=update, at=AFTER)
    engine = query_report(first)
    save(root / "browser.json", {
        "store_id": STORE, "city": "עיר דוגמה", "before_at": BEFORE, "after_at": AFTER, "region": REGION,
        "before_release": first["publication"]["release"], "after_release": second["publication"]["release"],
        "discounted_id": engine.lookup_barcode(ITEM)["products"][0]["id"], "discounted_barcode": ITEM,
        "removed_id": engine.lookup_barcode(OTHER)["products"][0]["id"], "removed_barcode": OTHER,
        "before_storage": first["storage_config"], "after_storage": second["storage_config"],
    })
    assert initial["publication"]["release"] == first["publication"]["release"]


if __name__ == "__main__":
    import sys
    browser_fixture(Path(sys.argv[1]))
