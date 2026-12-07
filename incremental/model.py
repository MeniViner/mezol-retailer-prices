"""Versioned source bindings and normalization primitives."""
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
import re
from urllib.parse import urlsplit, urlunsplit
from zoneinfo import ZoneInfo

VERSION = 1
ISRAEL = ZoneInfo("Asia/Jerusalem")
KINDS = {
    "stores": "Stores", "storesfull": "Stores", "pricefull": "PriceFull",
    "price": "Price", "promofull": "PromoFull", "promo": "Promo",
}
FILE = re.compile(
    r"(storesfull|stores|pricefull|price|promofull|promo)([0-9]{13})-"
    r"([0-9]{1,6}(?:-[0-9]{1,6})?)-([0-9]{12}|[0-9]{8})"
    r"(?:-([0-9]{6}|[0-9]{3,4}))?(?:\.xml)?\.(?:xml|gz|zip)", re.I,
)


class FeedError(ValueError):
    """The input did not establish one unambiguous update."""


def compact(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def utc(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise FeedError("Expected a timezone-aware instant")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def instant(value, *, local=False):
    try:
        result = datetime.fromisoformat(value)
    except (ValueError, TypeError) as exc:
        raise FeedError(f"Invalid timestamp: {value!r}") from exc
    if result.tzinfo is None and local:
        first = result.replace(tzinfo=ISRAEL)
        if first.utcoffset() != first.replace(fold=1).utcoffset():
            raise FeedError(f"Ambiguous or nonexistent Israel time: {value!r}")
        result = first
    return utc(result)


def source_time(value):
    if not value or value[:10] in ("0001-01-01", "1900-01-01"):
        return None
    if len(value) < 16:
        return None
    try:
        return instant(value, local=True)
    except FeedError:
        return None


def decimal(value, field):
    if value is None or value == "":
        return None
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise FeedError(f"Invalid {field}") from exc
    if not result.is_finite() or result < 0 or result > 100_000_000 or result.as_tuple().exponent < -12:
        raise FeedError(f"Out of range: {field}")
    return result


def quantity(value, field):
    result = decimal(value, field)
    if result is None:
        return None
    return format(result.normalize(), "f") if result else "0"


def cents(value, field, *, round_unit=False):
    result = decimal(value, field)
    if result is None:
        return None
    scaled = result * 100
    integral = scaled.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    if integral != scaled and not round_unit:
        raise FeedError(f"Sub-cent {field}")
    return int(integral)


def flag(value, field):
    if value is None or value == "":
        return None
    token = value.lower()
    if token in ("0", "false"):
        return False
    if token in ("1", "true"):
        return True
    raise FeedError(f"Invalid {field}")


def identifier(value, field):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,40}", value):
        raise FeedError(f"Invalid {field}")
    return value


def branch_number(value):
    return str(int(identifier(value, "branch identifier")))


def gtin(code, item_type, weighted):
    # Restricted circulation codes and weighed items are scoped to their retailer.
    if item_type != "1" or weighted is not False or len(code) not in (8, 12, 13, 14):
        return None
    if code.startswith(("2", "02")) or not int(code):
        return None
    if sum(int(n) * (1 if i % 2 == 0 else 3) for i, n in enumerate(reversed(code))) % 10:
        return None
    return code.zfill(14)


def public_url(url):
    if url is None:
        return None
    try:
        parsed = urlsplit(url)
        valid = parsed.scheme == "https" and parsed.hostname and parsed.port in (None, 443)
    except ValueError as exc:
        raise FeedError("Invalid public HTTPS URL") from exc
    if not valid or parsed.username is not None or parsed.password is not None:
        raise FeedError("Expected a public HTTPS URL")
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))


@dataclass(frozen=True)
class Source:
    """Collector-supplied binding for a specific public retailer stream."""
    retailer: str
    gln: str
    provider: str
    filename: str
    observed_at: str
    url: str | None = None

    def __post_init__(self):
        if not re.fullmatch(r"[a-z0-9][a-z0-9:_-]{0,79}", self.retailer):
            raise FeedError("Invalid retailer namespace")
        if not re.fullmatch(r"[a-z0-9][a-z0-9:_-]{0,79}", self.provider):
            raise FeedError("Invalid provider")
        if not re.fullmatch(r"[0-9]{13}", self.gln):
            raise FeedError("Expected a 13-digit retailer GLN")
        object.__setattr__(self, "observed_at", instant(self.observed_at))
        object.__setattr__(self, "url", public_url(self.url))


@dataclass(frozen=True)
class Row:
    value: dict | None
    source_timestamp: str | None = None
    source_timestamp_raw: str | None = None


@dataclass(frozen=True)
class Batch:
    kind: str
    scope: tuple[str, ...]
    published_at: str
    source: Source
    sha256: str
    rows: dict[str, Row]
    publication_precision: str

    @property
    def family(self):
        return {"Stores": "stores", "PriceFull": "price", "Price": "price",
                "PromoFull": "promo", "Promo": "promo"}[self.kind]

    @property
    def full(self):
        return self.kind in ("Stores", "PriceFull", "PromoFull")
