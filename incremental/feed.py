"""Read scoped, complete XML documents before applying any state changes."""
import gzip
from hashlib import sha256
import io
from datetime import datetime
from zipfile import BadZipFile, ZipFile
from zlib import error as ZlibError

from lxml import etree

from .model import (
    Batch, FeedError, FILE, KINDS, Row, branch_number, cents, flag, gtin,
    identifier, instant, quantity, source_time,
)
from .promotions import normalize_promotion
from .xml_fields import fields, records, tag, value

MAX_INPUT = 16_000_000
MAX_XML = 90_000_000


def unpack(data):
    if len(data) > MAX_INPUT:
        raise FeedError("Compressed input exceeds limit")
    try:
        if data.startswith(b"\x1f\x8b"):
            with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
                raw = stream.read(MAX_XML + 1)
        elif data.startswith(b"PK"):
            with ZipFile(io.BytesIO(data)) as archive:
                entries = [entry for entry in archive.infolist() if not entry.is_dir()]
                if len(entries) != 1 or entries[0].file_size > MAX_XML:
                    raise FeedError("Expected a ZIP with one bounded document")
                with archive.open(entries[0]) as stream:
                    raw = stream.read(MAX_XML + 1)
        else:
            raw = data
    except (OSError, EOFError, BadZipFile, ZlibError, RuntimeError, NotImplementedError) as exc:
        raise FeedError("Unreadable archive") from exc
    if len(raw) > MAX_XML:
        raise FeedError("XML exceeds limit")
    return raw


def deleted(elements):
    action = value(elements, "action")
    if action and action.lower() not in ("upsert", "update", "add", "delete", "remove"):
        raise FeedError("Unknown record action")
    explicit = flag(value(elements, "isdeleted"), "IsDeleted")
    if action and explicit is not None and explicit != (action.lower() in ("delete", "remove")):
        raise FeedError("Conflicting record actions")
    return explicit is True or bool(action and action.lower() in ("delete", "remove"))


def price(node, delta):
    f = fields(node)
    code = identifier(value(f, "itemcode"), "item code")
    stamp = value(f, "priceupdatetime", "priceupdatedate")
    status = value(f, "itemstatus")
    if status not in (None, "0", "1", "2"):
        raise FeedError("Unknown ItemStatus")
    if deleted(f) or (delta and status == "0"):
        return code, Row(None, source_time(stamp), stamp)
    weighted = flag(value(f, "bisweighted", "isweighted", "blsweighted"), "weighted")
    item_type = value(f, "itemtype")
    amount = cents(value(f, "itemprice"), "item price")
    if amount is None or amount <= 0:
        raise FeedError("Invalid item price")
    package = value(f, "qtyinpackage")
    try:
        package_quantity = quantity(package, "package quantity")
    except FeedError:
        package_quantity = None
    product = {
        "retailer_item_code": code,
        "gtin": gtin(code, item_type, weighted),
        "item_type": item_type,
        "name": value(f, "itemname", "itemnm"),
        "manufacturer": value(f, "manufacturename", "manufacturername"),
        "country": value(f, "manufacturecountry", "manufacturercountry"),
        "description": value(f, "manufactureitemdescription", "manufactureritemdescription"),
        "quantity": quantity(value(f, "quantity"), "quantity"),
        "quantity_unit": value(f, "unitqty"),
        "unit_of_measure": value(f, "unitofmeasure"),
        "quantity_in_package": package_quantity,
        "quantity_in_package_raw": package if package_quantity is None else None,
        "weighted": weighted,
    }
    result = {
        "product": product,
        "currency": "ILS",
        "price_cents": amount,
        "unit_price_cents": cents(value(f, "unitofmeasureprice"), "unit price", round_unit=True),
        "allows_discount": flag(value(f, "allowdiscount"), "AllowDiscount"),
    }
    return code, Row(result, source_time(stamp), stamp)


def promotion(node):
    f = fields(node, {"promotionid", "action", "isdeleted", "promotionupdatetime", "promotionupdatedate"})
    code = identifier(value(f, "promotionid"), "promotion ID")
    stamp = value(f, "promotionupdatetime", "promotionupdatedate")
    if deleted(f):
        return code, Row(None, source_time(stamp), stamp)
    return code, Row(normalize_promotion(node, code), source_time(stamp), stamp)


def store_rows(head, subchain):
    date = value(head, "lastupdatedate")
    hour = value(head, "lastupdatetime")
    stamp = f"{date}T{hour}" if date and hour else date
    for group in records(head.get("subchains"), "subchain"):
        group_fields = fields(group)
        sub = branch_number(value(group_fields, "subchainid"))
        if subchain != "0" and sub != subchain:
            raise FeedError("Registry contains a different subchain")
        for node in records(group_fields.get("stores"), "store"):
            f = fields(node)
            store = branch_number(value(f, "storeid"))
            yield f"{sub}/{store}", Row({
                "subchain_id": sub,
                "store_id": store,
                "source_store_id": value(f, "storeid"),
                "source_subchain_id": value(group_fields, "subchainid"),
                "subchain_name": value(group_fields, "subchainname"),
                "chain_name": value(head, "chainname"),
                **{key: value(f, xml) for key, xml in {
                    "name": "storename", "city": "city", "address": "address",
                    "zip_code": "zipcode", "store_type": "storetype", "check_digit": "bikoretno",
                }.items()},
            }, source_time(stamp), stamp)


def merge_rows(entries):
    rows = {}
    for key, row in entries:
        previous = rows.get(key)
        if previous is not None and row.value != previous.value:
            raise FeedError(f"Conflicting duplicate record: {key}")
        if previous is None or (row.source_timestamp or "", row.source_timestamp_raw or "") > (
            previous.source_timestamp or "", previous.source_timestamp_raw or ""
        ):
            rows[key] = row
    return rows


def publication(day, hour, kind, head):
    if len(day) == 12 and not hour:
        clock = datetime.strptime(day, "%Y%m%d%H%M")
        return instant(clock.isoformat(), local=True), "minute"
    if len(day) == 8 and hour and len(hour) == 6:
        clock = datetime.strptime(day + hour, "%Y%m%d%H%M%S")
        return instant(clock.isoformat(), local=True), "second"
    if len(day) == 8 and kind == "Stores":
        date = datetime.strptime(day, "%Y%m%d").date().isoformat()
        if date == value(head, "lastupdatedate"):
            stamp = source_time(date + "T" + (value(head, "lastupdatetime") or ""))
            if stamp:
                return stamp, "stores-header"
    raise FeedError("Filename does not establish an unambiguous publication time")


def parse_feed(source, content):
    match = FILE.fullmatch(source.filename)
    if match is None or match[2] != source.gln:
        raise FeedError("Filename does not match the bound retailer GLN")
    kind = KINDS[match[1].lower()]
    parser = etree.XMLParser(resolve_entities=False, no_network=True, collect_ids=False,
                             remove_comments=True, remove_pis=True)
    try:
        root = etree.fromstring(unpack(content), parser)
    except etree.XMLSyntaxError as exc:
        raise FeedError("Invalid XML") from exc
    if root.getroottree().docinfo.doctype:
        raise FeedError("Unexpected document type declaration")
    if tag(root) not in ("root", "chain", "stores", "prices", "promotions"):
        raise FeedError("Unexpected XML root")
    head = fields(root)
    if value(head, "chainid") != source.gln:
        raise FeedError("XML GLN differs from the bound retailer")
    pieces = [branch_number(piece) for piece in match[3].split("-")]
    scope = (source.retailer, source.gln)
    if kind == "Stores":
        if len(pieces) != 1:
            raise FeedError("Ambiguous directory scope")
        scope += (pieces[0],)
        rows = merge_rows(store_rows(head, pieces[0]))
    else:
        sub = branch_number(value(head, "subchainid"))
        store = branch_number(value(head, "storeid"))
        if store != pieces[-1] or (len(pieces) == 2 and sub != pieces[0]):
            raise FeedError("XML branch differs from filename")
        scope += (sub, store)
        if kind.startswith("Price"):
            rows = merge_rows(price(node, kind == "Price") for node in records(head.get("items"), "item"))
        else:
            rows = merge_rows(promotion(node) for node in records(head.get("promotions"), "promotion"))
    if kind in ("Stores", "PriceFull") and not any(row.value is not None for row in rows.values()):
        raise FeedError("Empty full registry or price snapshot")
    try:
        stamp, precision = publication(match[4], match[5], kind, head)
    except ValueError as exc:
        raise FeedError("Invalid publication timestamp") from exc
    if stamp > source.observed_at:
        raise FeedError("Publication is later than observation")
    return Batch(kind, scope, stamp, source, sha256(content).hexdigest(), rows, precision)
