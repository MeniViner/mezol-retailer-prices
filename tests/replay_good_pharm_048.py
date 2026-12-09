"""Replay three hash-pinned Good Pharm files from a private reference cache."""
import argparse
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from xml.etree import ElementTree as ET
from zoneinfo import ZoneInfo

from collector_payload import unpack
from incremental.feed import parse_feed
from incremental.model import Source
from incremental.promotions import Quote, quote

GLN = '7290058197699'
ZONE = ZoneInfo('Asia/Jerusalem')
REPLAY_AT = '2026-12-09T00:40:00Z'
PROMO = ('PromoFull7290058197699-000-048-20261208-040315.GZ',
         '48408763f39e11b0938d237b4e7e9078f636f41671d8003c8398c0c48548880e')
CASES = (
    ('27569', '7290108352894', 'Price7290058197699-000-048-20261208-160316.GZ',
     '0a6234597fb5c7c04e99f64b56d21f01c1c468cfeee1336c80b86cfc52842a70'),
    ('27603', '7290005424700', 'Price7290058197699-000-048-20261208-190315.GZ',
     'f0332dbf2d7a2feed21b8d70f1312459ebf084e03b4bc3c8cee240d9b6d98e2e'),
)


def capture(folder, filename, digest):
    with (folder / f'reference-{digest}.gz').open('rb') as handle:
        raw = handle.read(1_000_001)
    if len(raw) > 1_000_000 or sha256(raw).hexdigest() != digest:
        raise ValueError(f'Unexpected capture for {filename}')
    xml = ET.fromstring(unpack(raw, limit=8_000_000))
    assert (xml.findtext('ChainID'), int(xml.findtext('SubChainID')), int(xml.findtext('StoreID'))) == (GLN, 0, 48)
    batch = parse_feed(Source('bina:goodpharm', GLN, 'retailer', filename, REPLAY_AT), raw)
    assert batch.scope == ('bina:goodpharm', GLN, '0', '48')
    return xml, batch


def replay(folder):
    promotions, offer_batch = capture(folder, *PROMO)
    shelf_total, estimated_total = 0, 0
    for campaign, item, filename, digest in CASES:
        price_xml, price_batch = capture(folder, filename, digest)
        [raw_offer] = [row for row in promotions.findall('.//Promotion')
                       if row.findtext('PromotionID') == campaign]
        [raw_price] = [row for row in price_xml.findall('.//Item') if row.findtext('ItemCode') == item]
        [tranche] = raw_offer.findall('.//PromotionItem')
        assert tranche.findtext('ItemCode') == item
        qty = int(Decimal(tranche.findtext('MinQty')))
        shelf_each = int(Decimal(raw_price.findtext('ItemPrice')) * 100)
        offer_cents = int(Decimal(tranche.findtext('DiscountedPrice')) * 100)
        assert qty == 2 and not tranche.findtext('MaxQty')
        assert raw_offer.findtext('ClubID') == '0' and raw_offer.findtext('AllowMultipleDiscounts') == '0'
        assert raw_offer.findtext('AdditionalIsCoupon') == '0' and not raw_offer.findtext('.//MinPurchaseAmount')
        start, end = (datetime.fromisoformat(raw_offer.findtext(f'Promotion{side}DateTime')).replace(tzinfo=ZONE)
                      for side in ('Start', 'End'))
        offer = {'scope': offer_batch.scope, 'value': offer_batch.rows[campaign].value}
        listed = {'scope': price_batch.scope, 'value': price_batch.rows[item].value}
        assert listed['value']['price_cents'] == shelf_each
        assert offer['value']['club_id'] == '0' and offer['value']['allow_multiple_discounts'] is False
        assert offer['value']['rule']['minimum_basket_cents'] == 0
        for quantity in (qty - 1, qty + 1):
            assert quote(offer, listed, at=REPLAY_AT, quantity=quantity) == Quote('ineligible_quantity')
        assert quote(offer, listed, at=REPLAY_AT, quantity=qty) == Quote('eligible', offer_cents)
        for clock, expected in ((start - timedelta(seconds=1), Quote('not_started')),
                                (start, Quote('eligible', offer_cents)),
                                (end - timedelta(seconds=1), Quote('eligible', offer_cents)),
                                (end, Quote('expired'))):
            assert quote(offer, listed, at=clock.isoformat(), quantity=qty) == expected
        # A counterfactual shelf reduction exercises the no-savings branch.
        # It never modifies the cached file or represents an observed price change.
        at_offer_price = {**listed, 'value': {**listed['value'], 'price_cents': offer_cents // qty}}
        assert quote(offer, at_offer_price, at=REPLAY_AT, quantity=qty) == Quote('no_savings')
        shelf_total += shelf_each * qty
        estimated_total += offer_cents
    assert (shelf_total, estimated_total) == (5360, 4000)
    return {'files_verified': 3, 'campaigns': len(CASES), 'shelf_cents': shelf_total,
            'estimated_cents': estimated_total, 'paid_cents': None}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture_directory', type=Path)
    print(json.dumps(replay(parser.parse_args().capture_directory)))
