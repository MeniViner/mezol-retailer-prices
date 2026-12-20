import hashlib
import json
import sys
import unittest
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from resilience import FetchError, fetch_json_dict, fetch_verified

NO_SLEEP = lambda seconds: None


def client_returning(responses):
    """httpx client whose transport serves the given responses in order.

    Each item is either an httpx.Response or an Exception to raise.
    The last item repeats if more requests arrive.
    """
    queue = list(responses)

    def handler(request):
        item = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(item, Exception):
            raise item
        return item

    return httpx.Client(transport=httpx.MockTransport(handler))


def empty200():
    return httpx.Response(200, content=b"", headers={"Content-Length": "0"})


class FetchJsonDictTests(unittest.TestCase):
    def test_empty_body_then_valid_json(self):
        client = client_returning([empty200(), httpx.Response(200, json={"stores": {}})])
        self.assertEqual(
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP),
            {"stores": {}},
        )

    def test_html_error_page_then_valid_json(self):
        client = client_returning([
            httpx.Response(200, content=b"<html>maintenance</html>"),
            httpx.Response(200, json={"stores": {"a": 1}}),
        ])
        self.assertEqual(
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP),
            {"stores": {"a": 1}},
        )

    def test_malformed_json_exhausts_retries(self):
        client = client_returning([httpx.Response(200, content=b"{not json")])
        with self.assertRaises(FetchError):
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP)

    def test_empty_body_every_time_raises_fetch_error_not_json_error(self):
        client = client_returning([empty200()])
        with self.assertRaises(FetchError) as ctx:
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP)
        self.assertEqual(ctx.exception.status, 200)

    def test_server_error_then_valid_json(self):
        client = client_returning([
            httpx.Response(500, content=b"error"),
            httpx.Response(503, content=b"error"),
            httpx.Response(200, json={"stores": {}}),
        ])
        self.assertEqual(
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP),
            {"stores": {}},
        )

    def test_transport_error_then_valid_json(self):
        client = client_returning([
            httpx.ConnectError("dns failed"),
            httpx.Response(200, json={"stores": {}}),
        ])
        self.assertEqual(
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP),
            {"stores": {}},
        )

    def test_404_returns_none_without_retry_storm(self):
        calls = []

        def handler(request):
            calls.append(request.url)
            return httpx.Response(404, content=b"not found")

        client = httpx.Client(transport=httpx.MockTransport(handler))
        self.assertIsNone(
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP)
        )
        self.assertEqual(len(calls), 1)

    def test_non_object_json_is_rejected(self):
        client = client_returning([httpx.Response(200, json=["stores"])])
        with self.assertRaises(FetchError):
            fetch_json_dict(client, "https://example.test/index.json", sleep=NO_SLEEP)


class FetchVerifiedTests(unittest.TestCase):
    def test_empty_variant_then_real_bytes(self):
        payload = b"branch-bytes"
        digest = hashlib.sha256(payload).hexdigest()
        client = client_returning([empty200(), httpx.Response(200, content=payload)])
        self.assertEqual(
            fetch_verified(client, "https://example.test/0-1.gz", digest, sleep=NO_SLEEP),
            payload,
        )

    def test_digest_mismatch_exhausts_retries(self):
        client = client_returning([httpx.Response(200, content=b"wrong")])
        with self.assertRaises(FetchError):
            fetch_verified(
                client, "https://example.test/0-1.gz",
                hashlib.sha256(b"right").hexdigest(), sleep=NO_SLEEP,
            )

    def test_404_is_a_failure_for_branch_recovery(self):
        client = client_returning([httpx.Response(404, content=b"gone")])
        with self.assertRaises(FetchError):
            fetch_verified(
                client, "https://example.test/0-1.gz",
                hashlib.sha256(b"x").hexdigest(), sleep=NO_SLEEP,
            )


if __name__ == "__main__":
    unittest.main()
