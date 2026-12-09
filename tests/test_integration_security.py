"""Release regressions for boundaries between A, B, C and F."""
import gzip
import io
from unittest.mock import Mock, patch
from zipfile import ZipFile

import pytest

from audit_collect import official_one
from incremental.feed import unpack as incremental_unpack
from incremental.model import FeedError
from serving.query import DirectoryReader, Engine
import test_serving as serving_fixture
from test_serving import NOW, STORE
from collector_payload import bounded_gzip
from collector_http import SourceError


@pytest.mark.parametrize('encoding', ['utf-8', 'utf-16', 'utf-32'])
def test_official_inventory_rejects_dtd_before_upstream_parser(encoding):
    adapter = Mock()
    adapter.download.return_value = '<!DOCTYPE Root [<!ENTITY label "injected">]><Root>&label;</Root>'.encode(encoding)
    with patch('israeli_prices.get_adapter', return_value=adapter), patch('israeli_prices.parse') as parse:
        result = official_one('fixture:fixture', {'adapter': 'fixture', 'portal': 'https://public.example'})
    assert result['status'] == 'unavailable'
    parse.assert_not_called()


def test_inventory_keeps_the_retailer_error_code_without_a_signed_url():
    adapter = Mock()
    adapter.latest.side_effect = SourceError('http_status', 'https://public.example/private?token=fixture', 429)
    with patch('israeli_prices.get_adapter', return_value=adapter):
        result = official_one('fixture:fixture', {'adapter': 'fixture', 'portal': 'https://public.example'})
    assert (result['status'], result['error_code'], result['http_status']) == ('unavailable', 'http_status', 429)
    assert 'token=' not in str(result)


@pytest.mark.parametrize('name', ['../prices.xml', '/prices.xml', 'folder\\..\\prices.xml'])
def test_incremental_rejects_unsafe_archive_member_names(name):
    stream = io.BytesIO()
    with ZipFile(stream, 'w') as archive:
        archive.writestr(name, b'<Root/>')
    with pytest.raises(FeedError):
        incremental_unpack(stream.getvalue())


def test_repeated_basket_product_cannot_quote_a_limited_offer_twice():
    fixture = serving_fixture.ServingTest()
    fixture.setUp()
    try:
        fixture.assemble()
        engine = Engine(DirectoryReader(fixture.output))
        product = next(p for p in engine.search('חלב תנובה')['products'] if p['quantity_in_package'] == '1')
        line = {'product_id': product['id'], 'quantity': 2}
        with pytest.raises(ValueError, match='Duplicate'):
            engine.basket([line, line], ['south'], store_ids=[STORE], at=NOW,
                          eligibility={STORE: {'club_ids': ['999']}})
    finally:
        fixture.doCleanups()


def test_json_gzip_expansion_is_bounded_across_members():
    compressed = gzip.compress(b'a' * 60) + gzip.compress(b'b' * 60)
    with pytest.raises(ValueError, match='Expanded'):
        bounded_gzip(compressed, limit=100)
    assert bounded_gzip(compressed, limit=120) == b'a' * 60 + b'b' * 60


@pytest.mark.parametrize('url', ['http://127.0.0.1/private', 'https://metadata.google.internal/',
                               'https://meniviner.github.io.evil.example/'])
def test_audit_fetch_cannot_leave_the_public_feed_host(url):
    from audit_collect import fetch
    with patch('socket.getaddrinfo') as dns:
        with pytest.raises(SourceError, match='unsafe_url'):
            fetch(url)
    dns.assert_not_called()
