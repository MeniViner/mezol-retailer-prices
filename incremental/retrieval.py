"""Optional conditional GET for a collector-resolved public file URL."""
from datetime import datetime, timezone
from hashlib import sha256
from time import perf_counter
from urllib.parse import unquote, urlsplit

import httpx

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
        with httpx.Client(timeout=READ_TIMEOUT, trust_env=False) as owned:
            return _download(owned, engine, resource, headers, retailer, gln, provider, filename, url)
    return _download(client, engine, resource, headers, retailer, gln, provider, filename, url)


def _download(client, engine, resource, headers, retailer, gln, provider, filename, url):
    started = perf_counter()
    try:
        with client.stream("GET", url, headers=headers, follow_redirects=False) as response:
            if response.status_code == 304:
                if "If-None-Match" not in headers and "If-Modified-Since" not in headers:
                    raise FeedError("Unexpected 304 without an applied validator")
                return {"status": "not_modified", "bytes": 0, "http_status": 304}
            if response.status_code != 200:
                raise FeedError(f"Public file GET returned HTTP {response.status_code}")
            if response.headers.get("content-encoding", "identity").lower() != "identity":
                raise FeedError("Expected identity HTTP transfer encoding")
            data = bytearray()
            for chunk in response.iter_raw():
                if len(data) + len(chunk) > MAX_INPUT or perf_counter() - started > MAX_TRANSFER_SECONDS:
                    raise FeedError("Public file exceeds retrieval budget")
                data.extend(chunk)
            validators = (resource, response.headers.get("etag"), response.headers.get("last-modified"))
    except httpx.HTTPError as exc:
        raise FeedError(f"Public file GET failed: {type(exc).__name__}") from exc
    observed = datetime.now(timezone.utc).isoformat()
    download_seconds = perf_counter() - started
    source = Source(retailer, gln, provider, filename, observed, url)
    started = perf_counter()
    batch = parse_feed(source, bytes(data))
    parse_seconds = perf_counter() - started
    outcome = engine.apply(batch, validators=validators)
    return {**vars(outcome), "bytes": len(data), "http_status": 200, "sha256": batch.sha256,
            "download_seconds": download_seconds, "parse_seconds": parse_seconds}
