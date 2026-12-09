"""Bounded public-feed HTTP transport. No proxies, credentials or block bypasses.

The small response API also fits israeli-prices' injected client interface.
Budgets are shared by clients in one process, including redirects and retries.
The orchestration runner shares a parent budget across its collectors.
"""
import ipaddress
import json
import socket
import ssl
import threading
import time
from collections import Counter
from http.client import HTTPSConnection, IncompleteRead
from http.cookiejar import CookieJar
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPCookieProcessor, HTTPSHandler, ProxyHandler, Request, build_opener


class SourceError(OSError):
    def __init__(self, code, detail, status=None):
        self.code, self.status = code, status
        super().__init__(f"{code}: {detail}")


def public_url(url):
    """Observation URLs never include signed queries, credentials or fragments."""
    p = urlsplit(str(url))
    return urlunsplit((p.scheme, p.hostname or '', p.path, '', ''))


def domain(host):
    for suffix in ('publishedprices.co.il', 'binaprojects.com', 'over.org.il', 'laibcatalog.co.il'):
        if host == suffix or host.endswith('.' + suffix):
            return suffix
    return host


class Budget:
    def __init__(self, requests=1200, per_domain=600, bytes_limit=500_000_000,
                 interval=1.1, domain_limits=None, domain_intervals=None, parent=None,
                 circuit_failures=4, deadline=None):
        self.limit, self.per_domain, self.bytes_limit = requests, per_domain, bytes_limit
        self.interval = interval
        self.domain_limits = domain_limits or {'api.priceil.dev': 12}
        self.domain_intervals = domain_intervals or {}
        self.parent = parent
        self.circuit_failures = circuit_failures
        self.deadline = deadline
        self.requests, self.bytes, self.next_at = Counter(), 0, {}
        self.blocked, self.failures = set(), Counter()
        self.lock = threading.Lock()

    def reserve(self, host):
        group = domain(host)
        interval = self.domain_intervals.get(group, self.interval)
        if group == 'api.priceil.dev':
            interval = max(interval, 3.2)
        while True:
            with self.lock:
                if group in self.blocked:
                    raise SourceError('circuit_open', group)
                if (sum(self.requests.values()) >= self.limit or
                        self.requests[group] >= self.domain_limits.get(group, self.per_domain)):
                    raise SourceError('request_budget', group)
                if self.bytes >= self.bytes_limit:
                    raise SourceError('byte_budget', group)
                now = time.monotonic()
                if self.deadline is not None and now >= self.deadline:
                    raise SourceError('deadline', group)
                delay = self.next_at.get(group, 0) - now
                if delay <= 0:
                    self.next_at[group] = now + interval
                    self.requests[group] += 1
                    break
            time.sleep(delay)
        if self.parent:
            try:
                self.parent.reserve(host)
            except SourceError:
                with self.lock:
                    self.requests[group] -= 1
                raise

    def charge(self, size):
        if self.parent:
            self.parent.charge(size)
        with self.lock:
            if self.deadline is not None and time.monotonic() >= self.deadline:
                raise SourceError('deadline', 'response')
            self.bytes += size
            if self.bytes > self.bytes_limit:
                raise SourceError('byte_budget', str(self.bytes_limit))

    def result(self, host, *, blocked=False, transient=False):
        if self.parent:
            self.parent.result(host, blocked=blocked, transient=transient)
        group = domain(host)
        with self.lock:
            if transient:
                self.failures[group] += 1
            else:
                self.failures[group] = 0
            if blocked or self.failures[group] >= self.circuit_failures:
                self.blocked.add(group)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def public_addresses(host, port):
    addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    for _, _, _, _, address in addresses:
        ip = ipaddress.ip_address(address[0])
        if not ip.is_global or ip.is_multicast:
            raise SourceError('non_public_address', host)
    if not addresses:
        raise SourceError('non_public_address', host)
    return addresses


def connect_public(address, timeout=socket._GLOBAL_DEFAULT_TIMEOUT, source_address=None):
    # Connect to the validated sockaddr. TLS still checks the original hostname.
    last_error = None
    for family, kind, proto, _, target in public_addresses(*address):
        sock = socket.socket(family, kind, proto)
        try:
            if timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:
                sock.settimeout(timeout)
            if source_address:
                sock.bind(source_address)
            sock.connect(target)
            return sock
        except OSError as exc:
            last_error = exc
            sock.close()
    raise last_error


class PublicHTTPSConnection(HTTPSConnection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._create_connection = connect_public


class PublicHTTPSHandler(HTTPSHandler):
    def https_open(self, req):
        return self.do_open(PublicHTTPSConnection, req, context=self._context)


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
        self.opener = build_opener(ProxyHandler({}), NoRedirect(), HTTPCookieProcessor(CookieJar()),
                                   PublicHTTPSHandler(context=context))

    def validate(self, url):
        p = urlsplit(url)
        if (p.scheme != 'https' or p.hostname not in self.hosts or p.username or
                p.password or p.port not in (None, 443)):
            raise SourceError('unsafe_url', public_url(url))
        if self.validate_dns:
            public_addresses(p.hostname, 443)
        return p.hostname

    def get(self, url, params=None, **kwargs):
        return self.request('GET', url, params=params, **kwargs)

    def post(self, url, data=None, **kwargs):
        return self.request('POST', url, data=data, **kwargs)

    def request(self, method, url, params=None, data=None, headers=None, timeout=None,
                max_bytes=None, follow_redirects=True):
        if params:
            url += ('&' if '?' in url else '?') + urlencode(params)
        payload = urlencode(data).encode() if data is not None else None
        limit = self.max_bytes if max_bytes is None else min(max_bytes, self.max_bytes)
        for attempt in range(self.retries + 1):
            supplied_headers = dict(headers or {})
            current, verb, body, host = url, method, payload, None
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
                            if not follow_redirects:
                                return Response(current, status, res.headers, b'')
                            target = urljoin(current, res.headers.get('Location', ''))
                            self.validate(target)
                            if urlsplit(target).hostname != host:
                                if verb != 'GET':
                                    raise SourceError('unsafe_redirect', public_url(target))
                                supplied_headers = {key: value for key, value in supplied_headers.items()
                                                    if key.lower() in ('accept', 'accept-encoding', 'range')}
                            current = target
                            if status == 303 or status in (301, 302) and verb == 'POST':
                                verb, body = 'GET', None
                            continue
                        if status in (401, 403, 429):
                            self.budget.result(host, blocked=True)
                            raise SourceError('access_denied' if status != 429 else 'rate_limited',
                                              public_url(current), status)
                        if status >= 500:
                            self.budget.result(host, transient=True)
                            raise SourceError('server_error', public_url(current), status)
                        if status >= 400:
                            self.budget.result(host)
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
                        self.budget.result(host)
                        return Response(current, status, res.headers, b''.join(chunks))
                raise SourceError('redirect_limit', public_url(url))
            except SourceError as exc:
                if exc.code != 'server_error' or attempt == self.retries:
                    raise
            except (URLError, TimeoutError, ConnectionError, IncompleteRead, socket.gaierror) as exc:
                if host is not None:
                    self.budget.result(host, transient=True)
                if attempt == self.retries:
                    reason = getattr(exc, 'reason', exc)
                    raise SourceError('transport', type(reason).__name__ + ': ' + str(reason)[:120]) from exc
            time.sleep(2 ** attempt)

    def close(self):
        pass  # urllib responses are closed in request(), including errors.
