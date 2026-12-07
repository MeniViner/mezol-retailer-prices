"""Bounded public-feed HTTP transport. No proxies, credentials or block bypasses.

The small response API also fits israeli-prices' injected client interface.
Budgets are shared by clients in one process, including redirects and retries.
Cross-job budgets must be enforced by the orchestrator (see docs/collectors.md).
"""
import ipaddress
import json
import socket
import ssl
import threading
import time
from collections import Counter
from http.cookiejar import CookieJar
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPCookieProcessor, HTTPSHandler, Request, build_opener


class SourceError(OSError):
    def __init__(self, code, detail, status=None):
        self.code, self.status = code, status
        super().__init__(f"{code}: {detail}")


def public_url(url):
    """Observation URLs never include signed queries, credentials or fragments."""
    p = urlsplit(str(url))
    return urlunsplit((p.scheme, p.hostname or '', p.path, '', ''))


def domain(host):
    for suffix in ('publishedprices.co.il', 'binaprojects.com', 'over.org.il'):
        if host == suffix or host.endswith('.' + suffix):
            return suffix
    return host


class Budget:
    def __init__(self, requests=1200, per_domain=600, bytes_limit=500_000_000,
                 interval=1.1, domain_limits=None):
        self.limit, self.per_domain, self.bytes_limit = requests, per_domain, bytes_limit
        self.interval = interval
        self.domain_limits = domain_limits or {'api.priceil.dev': 12}
        self.requests, self.bytes, self.next_at = Counter(), 0, {}
        self.blocked = set()
        self.lock = threading.Lock()

    def reserve(self, host):
        group = domain(host)
        with self.lock:
            if group in self.blocked:
                raise SourceError('circuit_open', group)
            if (sum(self.requests.values()) >= self.limit or
                    self.requests[group] >= self.domain_limits.get(group, self.per_domain)):
                raise SourceError('request_budget', group)
            if self.bytes >= self.bytes_limit:
                raise SourceError('byte_budget', group)
            interval = max(self.interval, 3.2) if group == 'api.priceil.dev' else self.interval
            delay = max(0, self.next_at.get(group, 0) - time.monotonic())
            self.next_at[group] = time.monotonic() + delay + interval
            self.requests[group] += 1
        time.sleep(delay)

    def charge(self, size):
        with self.lock:
            self.bytes += size
            if self.bytes > self.bytes_limit:
                raise SourceError('byte_budget', str(self.bytes_limit))


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Response:
    def __init__(self, url, status, headers, content):
        self.url, self.status_code = urlsplit(url), status
        self.headers, self.content = headers, content

    @property
    def text(self):
        return self.content.decode('utf-8-sig', errors='replace')

    @property
    def is_success(self):
        return 200 <= self.status_code < 300

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if not self.is_success:
            raise SourceError('http_status', public_url(self.url.geturl()), self.status_code)
        return self


class SafeClient:
    def __init__(self, hosts, budget=None, timeout=15, max_bytes=20_000_000,
                 retries=1, validate_dns=True):
        self.hosts = set(hosts)
        self.budget = budget or Budget()
        self.timeout, self.max_bytes, self.retries = timeout, max_bytes, retries
        self.validate_dns = validate_dns
        # Use the maintained CA bundle when installed; never disable TLS checks.
        try:
            import certifi
            context = ssl.create_default_context(cafile=certifi.where())
        except ImportError:
            context = ssl.create_default_context()
        self.opener = build_opener(NoRedirect(), HTTPCookieProcessor(CookieJar()), HTTPSHandler(context=context))

    def validate(self, url):
        p = urlsplit(url)
        if (p.scheme != 'https' or p.hostname not in self.hosts or p.username or
                p.password or p.port not in (None, 443)):
            raise SourceError('unsafe_url', public_url(url))
        if self.validate_dns:
            addresses = socket.getaddrinfo(p.hostname, 443, type=socket.SOCK_STREAM)
            if not addresses or any(not ipaddress.ip_address(a[4][0]).is_global for a in addresses):
                raise SourceError('non_public_address', p.hostname)
        return p.hostname

    def get(self, url, params=None, **kwargs):
        return self.request('GET', url, params=params, **kwargs)

    def post(self, url, data=None, **kwargs):
        return self.request('POST', url, data=data, **kwargs)

    def request(self, method, url, params=None, data=None, headers=None, timeout=None,
                max_bytes=None):
        if params:
            url += ('&' if '?' in url else '?') + urlencode(params)
        payload = urlencode(data).encode() if data is not None else None
        limit = self.max_bytes if max_bytes is None else min(max_bytes, self.max_bytes)
        supplied_headers = dict(headers or {})
        for attempt in range(self.retries + 1):
            current, verb, body = url, method, payload
            try:
                for redirect in range(4):
                    host = self.validate(current)
                    self.budget.reserve(host)
                    req = Request(current, data=body, method=verb, headers={
                        'User-Agent': 'MeZol/1.1 (+https://github.com/MeniViner/mezol-retailer-prices)',
                        'Accept-Encoding': 'identity', **supplied_headers})
                    try:
                        res = self.opener.open(req, timeout=timeout or self.timeout)
                    except HTTPError as exc:
                        res = exc
                    with res:
                        status = res.code
                        if status in (301, 302, 303, 307, 308):
                            target = urljoin(current, res.headers.get('Location', ''))
                            self.validate(target)
                            # No login POST or cookie/header replay to another host.
                            if urlsplit(target).hostname != host and verb != 'GET':
                                raise SourceError('unsafe_redirect', public_url(target))
                            current = target
                            if status == 303 or status in (301, 302) and verb == 'POST':
                                verb, body = 'GET', None
                            continue
                        if status in (401, 403, 429):
                            self.budget.blocked.add(domain(host))
                            raise SourceError('access_denied' if status != 429 else 'rate_limited',
                                              public_url(current), status)
                        if status >= 500:
                            raise SourceError('server_error', public_url(current), status)
                        if status >= 400:
                            return Response(current, status, res.headers, b'')
                        if int(res.headers.get('Content-Length', 0)) > limit:
                            raise SourceError('response_too_large', str(limit))
                        chunks, size = [], 0
                        while True:
                            chunk = res.read(min(65536, limit + 1 - size))
                            if not chunk:
                                break
                            size += len(chunk)
                            self.budget.charge(len(chunk))
                            if size > limit:
                                raise SourceError('response_too_large', str(limit))
                            chunks.append(chunk)
                        return Response(current, status, res.headers, b''.join(chunks))
                raise SourceError('redirect_limit', public_url(url))
            except SourceError as exc:
                if exc.code != 'server_error' or attempt == self.retries:
                    raise
            except (URLError, TimeoutError, ConnectionError) as exc:
                if attempt == self.retries:
                    reason = getattr(exc, 'reason', exc)
                    raise SourceError('transport', type(reason).__name__ + ': ' + str(reason)[:120]) from exc
            time.sleep(2 ** attempt)

    def close(self):
        pass  # urllib responses are closed in request(), including errors.
