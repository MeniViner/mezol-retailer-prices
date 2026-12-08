"""Preserve retailer promotion terms and quote only supported offers."""
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
import re

from .model import FeedError, cents, compact, flag, identifier, quantity, source_time, instant
from .xml_fields import fields, tag, tree, value

UPDATE_FIELDS = {"promotionupdatetime", "promotionupdatedate"}
HEADER_FIELDS = {
    "promotionid", "promotiondescription", *UPDATE_FIELDS,
    "promotionstartdatetime", "promotionstartdate", "promotionstarthour",
    "promotionenddatetime", "promotionenddate", "promotionendhour",
    "clubid", "allowmultiplediscounts", "additionaliscoupon", "iscoupon",
    "minnoofitemoffered", "minnoofitemofered", "isgiftitem", "additionalrestrictions",
    "remarks", "promotiondays", "redemptionlimit", "action", "isdeleted",
    "groups", "promotionitems", "rewardtype", "minqty", "maxqty", "discountrate",
    "discountedprice", "discountedpricepermida", "minpurchaseamount", "minpurchaseamnt",
}
ITEM_FIELDS = {
    "itemcode", "itemtype", "bisweighted", "isweighted", "blsweighted", "isgiftitem",
    "rewardtype", "minqty", "maxqty", "discountrate", "discountedprice", "discountedpricepermida",
}
GROUP_FIELDS = {"groupid", "minpurchaseamount", "minpurchaseamnt", "discounttype", "promotionitems"}


def window(elements, endpoint):
    whole = value(elements, f"promotion{endpoint}datetime")
    day = value(elements, f"promotion{endpoint}date")
    hour = value(elements, f"promotion{endpoint}hour")
    if whole and day and whole[:10] != day:
        return None
    if hour:
        proposed = source_time((day or (whole or "")[:10]) + "T" + hour)
        if whole and whole[11:] not in ("00:00:00", "00:00:00.000") and source_time(whole) != proposed:
            return None
        return proposed
    return source_time(whole or day)


def unknown(node, allowed):
    if node.attrib or (node.text or "").strip():
        return True
    return any(tag(child) not in allowed or child.attrib or (child.tail or "").strip() for child in node)


def terms(f, issues):
    def term(parse, key, name, **kwargs):
        try:
            return parse(value(f, key), name, **kwargs)
        except FeedError:
            issues.add("unverified_numeric_condition")
            return None

    return {
        "reward_type": value(f, "rewardtype"),
        "minimum_quantity": term(quantity, "minqty", "MinQty"),
        "maximum_quantity": term(quantity, "maxqty", "MaxQty"),
        "percentage": term(quantity, "discountrate", "DiscountRate"),
        "offer_price_cents": term(cents, "discountedprice", "DiscountedPrice"),
        "offer_unit_price_cents": term(cents, "discountedpricepermida", "DiscountedPricePerMida", round_unit=True),
    }


def parse_group(container, parent, issues, group_id=None, basket=None):
    group = {"group_id": group_id, "minimum_basket_cents": basket, "items": []}
    if container is None:
        issues.add("missing_promotion_items")
        return group
    if unknown(container, {"promotionitem"}):
        issues.add("unrecognized_item_collection")
    for item in container:
        if tag(item) != "promotionitem":
            continue
        f = fields(item, ITEM_FIELDS)
        if unknown(item, ITEM_FIELDS):
            issues.add("unrecognized_item_condition")
        code = identifier(value(f, "itemcode"), "promotion item code")
        group["items"].append({
            "retailer_item_code": code,
            "item_type": value(f, "itemtype"),
            "weighted": flag(value(f, "bisweighted", "isweighted", "blsweighted"), "weighted"),
            "gift": flag(value(f, "isgiftitem"), "gift"),
            **(terms(f, issues) if parent is None else parent),
        })
        if parent is not None and any(name in f for name in ITEM_FIELDS - {
            "itemcode", "itemtype", "bisweighted", "isweighted", "blsweighted", "isgiftitem",
        }):
            issues.add("overlapping_flat_and_item_rules")
    group["items"].sort(key=compact)
    return group


def parse_groups(f, issues, basket):
    container = f.get("groups")
    if container is None:
        return [parse_group(f.get("promotionitems"), terms(f, issues), issues, basket=basket)]
    if unknown(container, {"group"}):
        issues.add("unrecognized_group_collection")
    if f.get("promotionitems") is not None or any(v is not None for v in terms(f, issues).values()):
        issues.add("overlapping_flat_and_group_rules")
    groups = []
    for node in container:
        if tag(node) != "group":
            continue
        g = fields(node, GROUP_FIELDS)
        if unknown(node, GROUP_FIELDS) or value(g, "discounttype") not in (None, "0"):
            issues.add("unrecognized_group_condition")
        group_basket = cents(value(g, "minpurchaseamount", "minpurchaseamnt"), "MinPurchaseAmount")
        if basket and group_basket and basket != group_basket:
            issues.add("overlapping_basket_conditions")
        groups.append(parse_group(g.get("promotionitems"), None, issues,
                                  value(g, "groupid"), group_basket or basket))
    return sorted(groups, key=compact)


GOOD_PHARM_PACK = re.compile(
    r"(?:^|\s)([2-9]|[1-9][0-9])\s*ב\s*[-–־]?\s*([0-9]+(?:\.[0-9]{1,2})?)"
    r"""\s*(?:ש["״']?ח|₪)?\s*$"""
)
UNSTRUCTURED_GOOD_PHARM = re.compile(r"מועדון|לחברי|בקני|מותנה|קופון|בלבד|מתנה|בהצגת|מינימום|בכפוף|בצירוף")


def good_pharm_pack(scope, group, item, fields, club_id):
    """Corroborate the Bina header quantity with the published item rule and description."""
    if (scope[:2] != ("bina:goodpharm", "7290058197699") or club_id != "0"
            or group["minimum_basket_cents"] or item["reward_type"] != "1"
            or item["weighted"] is not False or item["gift"] is True):
        return False
    description = value(fields, "promotiondescription") or ""
    match = GOOD_PHARM_PACK.search(description)
    if not match or UNSTRUCTURED_GOOD_PHARM.search(description):
        return False
    minimum = quantity(value(fields, "isgiftitem"), "Bina promotion header quantity")
    return (minimum == match[1] == item["minimum_quantity"]
            and cents(match[2], "description price") == item["offer_price_cents"])


def safe_rule(scope, groups, f, club_id, issues):
    if len(groups) != 1 or len(groups[0]["items"]) != 1:
        issues.add("mixed_products_or_groups")
        return None
    item = groups[0]["items"][0]
    if item["weighted"] is True or item["gift"] is True:
        issues.add("weighted_or_gift_offer")
    qty = Decimal(item["minimum_quantity"] or "1")
    cap = Decimal(item["maximum_quantity"] or qty)
    if qty < 1 or qty != int(qty) or cap < qty or cap != int(cap):
        issues.add("unsupported_quantity")
    # Some grouped feeds put a numeric threshold in the header IsGiftItem.
    # Its positive values have no stable meaning across feeds.
    if (value(f, "isgiftitem") not in (None, "0", "false", "False")
            and not good_pharm_pack(scope, groups[0], item, f, club_id)):
        issues.add("unverified_gift_condition")
    if any(value(f, name) not in (None, "0") for name in ("promotiondays", "redemptionlimit")):
        issues.add("additional_limits")
    if value(f, "additionalrestrictions") or value(f, "remarks"):
        issues.add("unstructured_conditions")
    if flag(value(f, "additionaliscoupon", "iscoupon"), "coupon") is True:
        issues.add("requires_coupon")
    reward = item["reward_type"]
    if reward == "1" and item["minimum_quantity"] is None:
        issues.add("missing_quantity_condition")
    amount = item["offer_price_cents"]
    percentage = Decimal(item["percentage"] or "0")
    basket = groups[0]["minimum_basket_cents"] or 0
    if reward == "2" and amount is None and 0 < percentage < 100:
        operation = "percentage"
    elif reward in ("1", "4", "5") and amount is not None:
        operation = "fixed_total"
        if (reward == "4" and not basket) or (reward == "5" and club_id in (None, "0")):
            issues.add("missing_required_condition")
    else:
        issues.add("unverified_reward")
        return None
    if issues:
        return None
    return {
        "operation": operation, "retailer_item_code": item["retailer_item_code"],
        "item_type": item["item_type"],
        "quantity": int(qty), "maximum_quantity": int(cap),
        "percentage": item["percentage"] if operation == "percentage" else None,
        "offer_price_cents": amount if operation == "fixed_total" else None,
        "minimum_basket_cents": basket,
    }


def raw_terms(node):
    # Only known containers are treated as sets. Unknown child ordering is preserved.
    raw = tree(node, recursive=False)
    name = raw["tag"]
    if name in {"promotion", "groups", "group", "promotionitems", "promotionitem"}:
        children = [raw_terms(child) for child in node
                    if name != "promotion" or tag(child) not in UPDATE_FIELDS]
        if children:
            raw["children"] = sorted(children, key=compact)
    elif len(node):
        raw["children"] = [tree(child) for child in node]
    return raw


def normalize_promotion(node, code, scope=()):
    endpoints = {}
    for endpoint in ("start", "end"):
        names = {f"promotion{endpoint}{suffix}" for suffix in ("datetime", "date", "hour")}
        try:
            endpoints[endpoint] = window(fields(node, names), endpoint)
        except FeedError:
            endpoints[endpoint] = None
    try:
        return _normalize(node, fields(node, HEADER_FIELDS), code, scope, **endpoints)
    except FeedError:
        # A verified ID and validity window can still carry opaque rules.
        return {
            "promotion_id": code, "description": None, "starts_at": endpoints["start"],
            "ends_at": endpoints["end"], "club_id": None, "allow_multiple_discounts": None,
            "minimum_basket_cents": None, "minimum_items_offered": None,
            "groups": [], "rule": None, "unsupported_reasons": ["unverified_rule_structure"],
            "source_terms": raw_terms(node),
        }


def _normalize(node, f, code, scope, start, end):
    issues = set()
    if not start or not end or start >= end:
        issues.add("unverified_validity_window")
    if unknown(node, HEADER_FIELDS):
        issues.add("unrecognized_promotion_condition")
    club_id = value(f, "clubid")
    if club_id == "0 - כלל הלקוחות":
        club_id = "0"
    if club_id is None:
        issues.add("unverified_membership")
    # This field describes how many items the retailer offered in the store.
    # It carries no shopper quantity condition or real-time inventory.
    minimum_offered = quantity(value(f, "minnoofitemoffered", "minnoofitemofered"),
                               "MinNoOfItemOffered")
    basket = cents(value(f, "minpurchaseamount", "minpurchaseamnt"), "MinPurchaseAmount")
    groups = parse_groups(f, issues, basket)
    rule = safe_rule(scope, groups, f, club_id, issues)
    return {
        "promotion_id": code,
        "description": value(f, "promotiondescription"),
        "starts_at": start,
        "ends_at": end,
        "club_id": club_id,
        "minimum_items_offered": minimum_offered,
        "allow_multiple_discounts": flag(value(f, "allowmultiplediscounts"), "AllowMultipleDiscounts"),
        "minimum_basket_cents": basket,
        "groups": groups,
        "rule": rule,
        "unsupported_reasons": sorted(issues),
        "source_terms": raw_terms(node),
    }


@dataclass(frozen=True)
class Quote:
    status: str
    offer_total_cents: int | None = None


def quote(promo_record, price_record, *, at, quantity, club_ids=(), qualifying_basket_cents=None):
    """Quote one exact purchase tranche at the same store, with no stacking.

    Basket subtotal is externally verified for the offer's qualifying spend.
    The returned total covers only the requested units of the matched item.
    """
    promo, price = promo_record["value"], price_record["value"]
    if promo_record["scope"] != price_record["scope"]:
        return Quote("ineligible_store")
    timestamp = instant(at)
    if promo["starts_at"] and timestamp < promo["starts_at"]:
        return Quote("not_started")
    if promo["ends_at"] and timestamp >= promo["ends_at"]:
        return Quote("expired")
    if promo["rule"] is None:
        return Quote("unsupported")
    rule = promo["rule"]
    if isinstance(club_ids, str):
        club_ids = (club_ids,)
    if promo["club_id"] != "0" and promo["club_id"] not in club_ids:
        return Quote("membership_required")
    product = price["product"]
    if (rule["retailer_item_code"] != product["retailer_item_code"]
            or (rule["item_type"] is not None and rule["item_type"] != product["item_type"])
            or product["weighted"] is not False or price["allows_discount"] is not True):
        return Quote("ineligible_item")
    if type(quantity) is not int or not rule["quantity"] <= quantity <= rule["maximum_quantity"]:
        return Quote("ineligible_quantity")
    if rule["minimum_basket_cents"] and (
        type(qualifying_basket_cents) is not int or qualifying_basket_cents < rule["minimum_basket_cents"]
    ):
        return Quote("basket_requirement")
    baseline = price["price_cents"] * quantity
    if rule["operation"] == "fixed_total":
        if quantity != rule["quantity"]:
            return Quote("unsupported_quantity")
        offer = rule["offer_price_cents"]
    else:
        discounted = baseline * (1 - Decimal(rule["percentage"]) / 100)
        offer = int(discounted.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    return Quote("eligible", offer) if offer < baseline else Quote("no_savings")
