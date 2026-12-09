"""Optional conditional GET for a collector-resolved public file URL."""
from datetime import datetime, timezone
from hashlib import sha256
from time import monotonic, perf_counter
from urllib.parse import unquote, urlsplit

import httpx
from collector_http import Budget, SafeClient, SourceError

from .feed import MAX_INPUT, parse_feed
from .model import FeedError, Source, compact, public_url

READ_TIMEOUT = 15.0
MAX_TRANSFER_SECONDS = 45.0


def fetch(engine, *, retailer, gln, provider, filename, url, allowed_hosts, client=None):
    safe_url = public_url(url)
    parsed = urlsplit(safe_url)
    if parsed.hostname not in allowed_hosts or unquote(parsed.path.rsplit("/", 1)[-1]) != filename:
        raise FeedError("URL must bind an allowed host to the supplied filename")
    resource = sha256(compact([retailer, gln, provider, filename, safe_url]).encode()).hexdigest()
    etag, modified = engine.validators(resource)
    headers = {"Accept-Encoding": "identity", "User-Agent": "MeZol/1.0 (public feed pilot)"}
    if etag:
        headers["If-None-Match"] = etag
    if modified:
        headers["If-Modified-Since"] = modified
    if client is None:
        started = perf_counter()
        budget = Budget(requests=1, bytes_limit=MAX_INPUT, deadline=monotonic() + MAX_TRANSFER_SECONDS)
        owned = SafeClient({parsed.hostname}, budget, max_bytes=MAX_INPUT, timeout=READ_TIMEOUT, retries=0)
        try:
            response = owned.get(url, headers=headers, follow_redirects=False)
        except SourceError as exc:
            raise FeedError(f"Public file GET failed: {exc.code}") from exc
        finally:
            owned.close()
        if _not_modified(response, headers):
            return {"status": "not_modified", "bytes": 0, "http_status": 304}
        return _apply(engine, resource, response.headers, retailer, gln, provider, filename, url,
                      response.content, started)
    return _download(client, engine, resource, headers, retailer, gln, provider, filename, url)


def _not_modified(response, headers):
    if response.status_code == 304:
        if "If-None-Match" not in headers and "If-Modified-Since" not in headers:
            raise FeedError("Unexpected 304 without an applied validator")
        return True
    if response.status_code != 200:
        raise FeedError(f"Public file GET returned HTTP {response.status_code}")
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise FeedError("Expected identity HTTP transfer encoding")
    return False


def _download(client, engine, resource, headers, retailer, gln, provider, filename, url):
    started = perf_counter()
    try:
        with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
            if _not_modified(response, headers):
                return {"status": "not_modified", "bytes": 0, "http_status": 304}
            data = bytearray()
            for chunk in response.iter_raw():
                if len(data) + len(chunk) > MAX_INPUT or perf_counter() - started > MAX_TRANSFER_SECONDS:
                    raise FeedError("Public file exceeds retrieval budget")
                data.extend(chunk)
    except httpx.HTTPError as exc:
        raise FeedError(f"Public file GET failed: {type(exc).__name__}") from exc
    return _apply(engine, resource, response.headers, retailer, gln, provider, filename, url, data, started)


def _apply(engine, resource, headers, retailer, gln, provider, filename, url, data, started):
    validators = (resource, headers.get("etag"), headers.get("last-modified"))
    observed = datetime.now(timezone.utc).isoformat()
    download_seconds = perf_counter() - started
    source = Source(retailer, gln, provider, filename, observed, url)
    started = perf_counter()
    batch = parse_feed(source, bytes(data))
    parse_seconds = perf_counter() - started
    outcome = engine.apply(batch, validators=validators)
    return {**vars(outcome), "bytes": len(data), "http_status": 200, "sha256": batch.sha256,
            "download_seconds": download_seconds, "parse_seconds": parse_seconds}
