"""Serving v1 identifiers, units and wire encoding."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import gzip
from hashlib import sha256
import io
import re
import unicodedata

from audit import strict_json
from incremental.model import compact, gtin

PREFIX = "serving/mezol/v1"
MANIFEST = f"{PREFIX}/manifest.json"
BUCKETS = 256
MAX_PLAIN = 16_000_000
REGION = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\Z")
PRODUCT = re.compile(r"[0-9a-f]{32}\Z")
BARCODE = re.compile(r"(?:[0-9]{8}|[0-9]{12,14})\Z")


def normalized_text(value):
    text = unicodedata.normalize("NFKC", value or "").casefold()
    return "".join(char for char in text if not unicodedata.category(char).startswith("M"))


def tokens(value):
    return tuple(re.findall(r"[^\W_]+", normalized_text(value), re.UNICODE))


def identity_text(value):
    return " ".join(normalized_text(value).split())


def unit_key(value):
    return "".join(tokens(value))


UNITS = {
    **dict.fromkeys(("קג", "קילו", "קילוגרם", "kg", "kilogram"), ("kg", "1")),
    # Plural spellings the app-side identity and catalog maps already
    # recognize. Without them here, a retailer reporting גרמים, ליטרים or
    # יחי loses base quantity at publication: store-scoped identity, no
    # comparable unit price and no package witness, even though the raw
    # quantity and unit were present upstream.
    **dict.fromkeys(("גרם", "גרמים", "גר", "ג", "g", "gr", "gram"), ("kg", ".001")),
    **dict.fromkeys(("ליטר", "ליטרים", "ל", "l", "liter"), ("l", "1")),
    **dict.fromkeys(("מל", "מיליליטר", "ml"), ("l", ".001")),
    **dict.fromkeys(("יח", "יחי", "יחידה", "יחידות", "unit", "units"), ("unit", "1")),
}


def number(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    if not amount.is_finite() or not 0 < amount <= 100_000_000 or amount.as_tuple().exponent < -12:
        return None
    return amount


# Spellings added in Cycle 2 (925385e). Records published before that fix
# carry store-scoped IDs for these units; identity_alias() below maps those
# historical IDs to the current shared ID so saved references do not orphan.
PLURAL_UNIT_SPELLINGS = ("גרמים", "ליטרים", "יחי")
LEGACY_UNITS = {key: value for key, value in UNITS.items()
                if key not in PLURAL_UNIT_SPELLINGS}


def base_quantity(product, units=None):
    amount = number(product["quantity"])
    unit = (UNITS if units is None else units).get(unit_key(product["quantity_unit"]))
    if amount is None or unit is None:
        return None
    return unit[0], amount * Decimal(unit[1])


def barcode(value):
    if not isinstance(value, str) or not BARCODE.fullmatch(value):
        return None
    # A scan searches catalogued GTINs only. It cannot create an identity.
    if not int(value) or sum(int(n) * (1 if i % 2 == 0 else 3)
                             for i, n in enumerate(reversed(value))) % 10:
        return None
    return value.zfill(14)


def identify(product, scope, kind, store_id, units=None):
    """Conservative exact identity. A barcode lookup can return several variants."""
    code, weighted = product["retailer_item_code"], product["weighted"]
    if not isinstance(code, str) or not re.fullmatch(r"[0-9]{1,40}", code):
        raise ValueError("Invalid retailer item code")
    if weighted is not None and type(weighted) is not bool:
        raise ValueError("Invalid weight flag")
    claimed = product["gtin"]
    global_code = gtin(code, product["item_type"], weighted)
    if claimed is not None and claimed != global_code:
        raise ValueError("Unverified GTIN in price input")
    label = identity_text(product["name"])
    maker = identity_text(product["manufacturer"])
    base = base_quantity(product, units)
    pack = number(product["quantity_in_package"])
    raw_pack = product.get("quantity_in_package_raw")
    amount = number(product["quantity"])
    quantity = (base[0], decimal_string(base[1])) if base else (
        unit_key(product["quantity_unit"]), decimal_string(amount) if amount else None,
    )
    # Legacy Pages omits package count. Even exact matching legacy rows are
    # comparable only within the reporting retailer namespace.
    known_pack = pack is not None and pack % 1 == 0 and not raw_pack
    share = claimed is not None and bool(label) and base is not None and known_pack
    legacy = kind == "pages" and claimed is not None and bool(label) and base is not None
    if share:
        namespace = ["gtin", claimed]
        confidence = "gtin_package_reported"
    elif legacy:
        namespace = ["legacy_gtin", *scope[:2], claimed]
        confidence = "legacy_retailer_gtin"
    else:
        namespace = ["retailer", *scope[:2], code]
        confidence = "retailer_scoped"
        if weighted is None or base is None or raw_pack or (kind != "pages" and not known_pack):
            namespace.append(store_id)
            confidence = "store_scoped"
    signature = [namespace, weighted, quantity, decimal_string(pack) if pack else None,
                 raw_pack, label, maker]
    ident = sha256(compact(signature).encode()).hexdigest()[:32]
    # Continuity: if this record would have published under a different ID
    # before the plural-spelling fix, carry that historical ID as a
    # reversible alias. Historical purchases stay immutable; readers may
    # resolve the old ID through this list, never the reverse silently.
    previous_ids = []
    if units is None and unit_key(product["quantity_unit"]) in PLURAL_UNIT_SPELLINGS:
        legacy_id = identify(product, scope, kind, store_id, units=LEGACY_UNITS)[0]
        if legacy_id != ident:
            previous_ids = [legacy_id]
    # Scoped products keep the declared GTIN for barcode discovery only.
    metadata = {
        "id": ident, "gtin": claimed, "name": product["name"], "manufacturer": product["manufacturer"],
        "weighted": weighted, "quantity": product["quantity"], "quantity_unit": product["quantity_unit"],
        "quantity_in_package": product["quantity_in_package"], "quantity_in_package_raw": raw_pack,
        "identity_confidence": confidence,
        "local_code": None if share or legacy else code, "retailer": None if share else scope[0],
        "retailer_gln": None if share else scope[1], "store_id": store_id if confidence == "store_scoped" else None,
        "previous_ids": previous_ids,
    }
    return ident, compact(signature), metadata


def decimal_string(value):
    return format(value.normalize(), "f")


def price_basis(product):
    base = base_quantity(product)
    if product["weighted"] is True and base == ("kg", Decimal(1)):
        return "kg"
    if product["weighted"] is False:
        return "package"
    return None


def comparable_price(product, price_cents):
    base = base_quantity(product)
    if base is None:
        return None
    unit, amount = base
    # The upstream quantity's interpretation in multipacks needs additional evidence.
    if price_basis(product) != "kg" and (
        product["weighted"] is not False or number(product["quantity_in_package"]) != 1
        or product.get("quantity_in_package_raw")
    ):
        return None
    return {"per": unit, "price_cents": rounded(Decimal(price_cents) / amount)}


def rounded(value):
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def bucket(value):
    return sha256(value.encode()).digest()[0]


def price_path(region, index):
    return f"{PREFIX}/regions/{region}/prices/{index:02x}.json.gz"


def history_path(region, index):
    return f"history/mezol/v1/{region}/prices/{index:02x}.json.gz"


def catalog_path(kind, index):
    return f"{PREFIX}/catalog/{kind}/{index:02x}.json.gz"


def promo_path(region, store):
    return f"{PREFIX}/regions/{region}/promotions/{store}.json.gz"


def promo_bucket(value):
    return bucket(value) % 16


def promo_shard_path(region, store, index):
    return f"{PREFIX}/regions/{region}/promotions/{store}/{index:02x}.json.gz"


def store_path(region):
    return f"{PREFIX}/regions/{region}/stores.json.gz"


def packed(value):
    plain = compact(value).encode()
    if len(plain) > MAX_PLAIN:
        raise ValueError("Serving object exceeds decoded size limit")
    body = io.BytesIO()
    with gzip.GzipFile(filename="", fileobj=body, mode="wb", compresslevel=5, mtime=0) as target:
        target.write(plain)
    return body.getvalue()


def inflate(body, limit=MAX_PLAIN):
    plain = bytearray()
    with gzip.GzipFile(fileobj=io.BytesIO(body)) as source:
        while chunk := source.read1(min(131_072, limit - len(plain) + 1)):
            plain.extend(chunk)
            if len(plain) > limit:
                raise ValueError("Serving object exceeds decoded size limit")
    return bytes(plain)


def unpacked(body, limit=MAX_PLAIN):
    return strict_json(inflate(body, limit))


def validated_previous_ids(metadata, ident=None):
    """Deterministic, validated historical-ID aliases for one product.

    Aliases are continuity evidence only: each must be a well-formed v1
    product ID distinct from the current ID. Anything else is a corrupt
    or unsupported transition and fails closed instead of being dropped.
    """
    ident = metadata.get("id") if ident is None else ident
    values = metadata.get("previous_ids", [])
    if not isinstance(values, list) or any(
            not isinstance(value, str) or not PRODUCT.fullmatch(value) or value == ident
            for value in values):
        raise ValueError("Invalid previous product ID alias")
    return sorted(set(values))


def merged_metadata(existing, incoming):
    """Merge duplicate canonical records without losing identity aliases.

    The descriptive base stays deterministic (lexicographically smallest
    encoding, as before), but previous_ids are unioned across every
    contributing record. The old min(metadata) merge could silently
    discard a historical ID carried by the losing record, orphaning
    saved references that pointed at it.
    """
    if existing.get("id") != incoming.get("id"):
        raise ValueError("Cannot merge metadata for different products")
    aliases = sorted(set(validated_previous_ids(existing))
                     | set(validated_previous_ids(incoming)))
    base = min((existing, incoming),
               key=lambda row: compact({k: v for k, v in row.items()
                                        if k != "previous_ids"}))
    return {**base, "previous_ids": aliases}


def identity_alias(product, scope, kind, store_id):
    """Reversible old-to-new ID mapping for the Cycle 2 normalization fix.

    Returns None when the published ID did not change. Unknown or
    conflicting records stay scoped under both unit maps and get no alias
    into a shared identity.
    """
    ident, _, metadata = identify(product, scope, kind, store_id)
    if not metadata["previous_ids"]:
        return None
    return {"previous_id": metadata["previous_ids"][0], "id": ident,
            "reason": "plural_unit_spelling", "reversible": True}
