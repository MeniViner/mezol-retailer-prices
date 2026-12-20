"""Resilient fetching of previously published state.

The published GitHub Pages site intermittently returns an empty body with
status 200. Bootstrap code that parses that body as JSON, or verifies a
branch file downloaded from it, must retry and then degrade to local cache
instead of killing the whole retailer job.
"""
import hashlib
import json
import sys
import time

import httpx

ATTEMPTS = 3
BACKOFF_SECONDS = (1.0, 3.0)


def log_error(event, url, error, status=None, attempt=None):
    """One structured JSON line per failure. Never includes headers or secrets."""
    record = {"event": event, "url": url, "error": type(error).__name__}
    if status is not None:
        record["status"] = status
    if attempt is not None:
        record["attempt"] = attempt
    print(json.dumps(record, ensure_ascii=False), file=sys.stderr, flush=True)


class FetchError(Exception):
    def __init__(self, url, error, status=None):
        super().__init__(f"{url}: {type(error).__name__}")
        self.url = url
        self.error = error
        self.status = status


def _get_once(client, url, event, attempt):
    try:
        response = client.get(url)
    except httpx.HTTPError as e:
        log_error(event, url, e, attempt=attempt)
        raise FetchError(url, e) from e
    if response.status_code == 404:
        return response
    if not response.is_success:
        error = httpx.HTTPStatusError(
            f"status {response.status_code}", request=response.request, response=response
        )
        log_error(event, url, error, status=response.status_code, attempt=attempt)
        raise FetchError(url, error, status=response.status_code)
    if not response.content:
        error = ValueError("empty body with success status")
        log_error(event, url, error, status=response.status_code, attempt=attempt)
        raise FetchError(url, error, status=response.status_code)
    return response


def fetch_response(client, url, event="fetch", attempts=ATTEMPTS, sleep=time.sleep):
    """GET with retry and backoff. Returns the response, including a 404.

    Raises FetchError after the last attempt. Empty success bodies, error
    statuses and transport errors are all retried, because the published
    site has been observed alternating between an empty variant and the
    real object for the same URL.
    """
    last = None
    for attempt in range(1, attempts + 1):
        try:
            return _get_once(client, url, event, attempt)
        except FetchError as e:
            last = e
            if attempt < attempts:
                sleep(BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)])
    raise last


def fetch_json_dict(client, url, event="fetch-json", attempts=ATTEMPTS, sleep=time.sleep):
    """Fetch and parse a JSON object with retry.

    Returns the parsed dict, or None on 404. Raises FetchError when every
    attempt fails, including empty bodies, HTML error pages served with
    status 200, malformed JSON, and JSON that is not an object.
    """
    last = None
    for attempt in range(1, attempts + 1):
        try:
            response = _get_once(client, url, event, attempt)
            if response.status_code == 404:
                return None
            try:
                parsed = json.loads(response.content)
            except ValueError as e:
                log_error(event, url, e, status=response.status_code, attempt=attempt)
                raise FetchError(url, e, status=response.status_code) from e
            if not isinstance(parsed, dict):
                error = ValueError("JSON root is not an object")
                log_error(event, url, error, status=response.status_code, attempt=attempt)
                raise FetchError(url, error, status=response.status_code)
            return parsed
        except FetchError as e:
            last = e
            if attempt < attempts:
                sleep(BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)])
    raise last


def fetch_verified(client, url, sha256, event="fetch-verified",
                   attempts=ATTEMPTS, sleep=time.sleep):
    """Fetch bytes whose sha256 must match, retrying empty or corrupt variants."""
    last = None
    for attempt in range(1, attempts + 1):
        try:
            response = _get_once(client, url, event, attempt)
            if response.status_code == 404:
                error = ValueError("previous branch file not found")
                log_error(event, url, error, status=404, attempt=attempt)
                raise FetchError(url, error, status=404)
            if hashlib.sha256(response.content).hexdigest() != sha256:
                error = ValueError("previous branch digest mismatch")
                log_error(event, url, error, status=response.status_code, attempt=attempt)
                raise FetchError(url, error, status=response.status_code)
            return response.content
        except FetchError as e:
            last = e
            if attempt < attempts:
                sleep(BACKOFF_SECONDS[min(attempt - 1, len(BACKOFF_SECONDS) - 1)])
    raise last
