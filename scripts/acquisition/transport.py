"""Bounded, byte-preserving HTTP capture; failed attempts remain separate evidence."""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import ipaddress
import json
import os
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from email.message import Message
from pathlib import Path
from types import TracebackType
from typing import Any

from scripts.acquisition import rate_limit
from scripts.acquisition.raw_root import RAW_ROOT, is_test_root
from scripts.acquisition.source_registry import reject_constant, unique_object

# Exact publisher resource reviewed on 2026-09-24; no bucket-wide redirect permission.
SIGNED_REDIRECT_ROUTES = {
    "https://data.chhs.ca.gov/dataset/9c594ceb-fe46-4e6d-9553-c138a868bdc5/resource/e887fd1f-331c-45ea-ab9f-332ab21224bd/download/49hospitaldata.xlsx": "https://s3.amazonaws.com/og-production-open-data-chelseama-892364687672/resources/e887fd1f-331c-45ea-ab9f-332ab21224bd/49hospitaldata.xlsx"
}
# Reviewed unsigned redirect routes: a download from the source host may be redirected once, below the exact target prefix only, over HTTPS without
# credentials, a query or a fragment, by a new request that carries no header of the first one. Every other cross-host redirect is refused. Owner
# decision "CHHS S3 redirect route for Run 3" (Nov 10 2026): CHHS open-data resources redirect to their public bucket.
UNSIGNED_REDIRECT_ROUTES = {
    "data.chhs.ca.gov": "https://s3.amazonaws.com/og-production-open-data-chelseama-892364687672/resources/",
}
REDIRECT_CODES = {301, 302, 303, 307, 308}
# Reviewed release download route (owner decision "PDC archives as public GitHub release assets", Nov 21 2026): a seed file is a public asset of one release of
# this repository. GitHub answers the download address with one redirect to a signed address on its release asset host (checked live on Nov 21 2026: 302 to
# release-assets.githubusercontent.com, then 200). Only that one hop is followed, only from an address below the prefix, and the query of the destination is
# dropped from every saved record, as for a signed publisher redirect.
RELEASE_DOWNLOAD_PREFIX = "https://github.com/ian-mungai/healthcare-hai-prediction/releases/download/"
RELEASE_DOWNLOAD_HOST = "github.com"
RELEASE_ASSET_HOST = "release-assets.githubusercontent.com"


APPROVED_HOSTS_VARIABLE = "HAI_APPROVED_HOSTS"
APPROVED_HOSTS_APPROVAL_VARIABLE = "HAI_APPROVED_HOSTS_APPROVAL"
CAPTURE_ROOT_VARIABLE = "HAI_CAPTURE_ROOT"


class CaptureError(ValueError):
    """A capture validation failure that must not promote incomplete bytes."""

    pass


@dataclass(frozen=True)
class Limits:
    """Validated retry, time, byte and pagination bounds for one capture."""

    attempts: int = 3
    timeout_seconds: float = 30
    max_seconds: float = 300
    max_bytes: int = 512 * 1024 * 1024
    max_retry_delay: float = 30
    max_pages: int = 100

    def __post_init__(self) -> None:
        if not 1 <= self.attempts <= 5 or not 0 < self.timeout_seconds <= 120 or not 0 < self.max_seconds <= 3600:
            raise CaptureError("Invalid retry or timeout bounds.")
        if not 0 < self.max_bytes <= 4 * 1024**3 or not 0 <= self.max_retry_delay <= 300 or not 1 <= self.max_pages <= 1000:
            raise CaptureError("Invalid size, delay or pagination bounds.")


@dataclass(frozen=True)
class StopAtRateLimit(Limits):
    """The bounds of a capture run's download: when the final answer is HTTP 429 the download raises ``RateLimited`` with the publisher's Retry-After header,
    so the run stores the publisher's delay instead of a default. Every other bound and every other caller's behavior is that of ``Limits``."""


@dataclass(frozen=True)
class Download:
    """Immutable payload and transport metadata for one bounded download attempt."""

    path: Path
    requested_url: str
    resolved_url: str | None
    retrieved_at_utc: str
    http_status: int | None
    byte_count: int
    sha256: str
    media_type: str | None
    complete: bool
    failure: str | None
    partial: bool
    attempt: int
    original_file_name: str | None = None
    resolved_url_redacted: bool = False


def utc_now() -> str:
    """Return the current UTC timestamp in ISO 8601 form."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def safe_url(url: str) -> str:
    """Validate and return an unsigned public HTTPS URL without credential fields."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise CaptureError("Capture requires a public HTTPS URL without credentials or a fragment.")
    secret_fields = {"key", "api_key", "apikey", "token", "access_token", "password", "authorization", "registrationkey", "signature", "x-amz-signature"}
    if any(key.lower() in secret_fields or key.lower().startswith(("x-amz-", "x-goog-")) for key, _ in urllib.parse.parse_qsl(parsed.query)):
        raise CaptureError("Credentials and signed URLs cannot be saved in capture metadata.")
    try:
        nonpublic = not ipaddress.ip_address(parsed.hostname).is_global
    except ValueError:
        nonpublic = parsed.hostname == "localhost" or parsed.hostname.endswith(".localhost")
    if nonpublic:
        raise CaptureError("Local and metadata-service URLs are not public source routes.")
    return url


def hosts_digest(hosts: list[str]) -> str:
    """Return the SHA-256 of a sorted host list, as the approved hosts file records it."""
    return hashlib.sha256(json.dumps(sorted(hosts), separators=(",", ":")).encode()).hexdigest()


def approved_hosts() -> frozenset[str] | None:
    """Return the owner approved publisher hosts when a hosts file is set, or None when none is set. An unusable file refuses the run."""
    path = os.environ.get(APPROVED_HOSTS_VARIABLE)
    if not path:
        return None
    try:
        document = json.loads(Path(path).read_text(encoding="utf-8"))
        hosts = document["hosts"]
        if (
            not isinstance(hosts, list)
            or not hosts
            or not all(isinstance(host, str) and host for host in hosts)
            or document["hosts_sha256"] != hosts_digest(hosts)
        ):
            raise ValueError("hosts list differs from its digest")
        approval = json.loads(Path(os.environ[APPROVED_HOSTS_APPROVAL_VARIABLE]).read_text(encoding="utf-8"))
        if approval["hosts_sha256"] != document["hosts_sha256"] or not approval["approved_by"]:
            raise ValueError("the approval does not name this hosts list")
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise CaptureError("The approved hosts file is unusable, so the run is refused.") from error
    return frozenset(hosts)


def on_raw_route() -> bool:
    """True when this process captures under the raw root or a test folder, which are the AWS route."""
    root = os.environ.get(CAPTURE_ROOT_VARIABLE, "")
    return root == RAW_ROOT or is_test_root(root)


def require_approved(url: str) -> None:
    """Refuse a URL whose host is not on the approved hosts file; no file set means no extra limit."""
    approved = approved_hosts()
    if approved is None and on_raw_route():
        raise CaptureError("The raw route requires an approved hosts file.")
    if approved is not None and urllib.parse.urlsplit(url).hostname not in approved:
        raise CaptureError("The host is not on the approved hosts file.")


UNRESERVED = re.compile(r"%([0-9A-Fa-f]{2})")
UNRESERVED_CHARACTERS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
DEFAULT_PORTS = {"https": 443, "http": 80}


def _encoded_form(text: str) -> str:
    def one(match: re.Match[str]) -> str:
        character = chr(int(match[1], 16))
        return character if character in UNRESERVED_CHARACTERS else f"%{match[1].upper()}"

    return urllib.parse.quote(UNRESERVED.sub(one, text), safe="!$&'()*+,;=:@/?%~-._")


def source_identity(url: str) -> str:
    """The source of a redirect in one spelling, for the route tables: lowercase scheme and host, no trailing dot on the host and no default port. The path
    and query stay as they are, so only the same resource matches a route. A port that cannot be read leaves the URL unmatched."""
    parts = urllib.parse.urlsplit(url.strip())
    scheme = parts.scheme.lower()
    try:
        port = parts.port
    except ValueError:
        return url
    authority = (parts.hostname or "").rstrip(".") + ("" if port in (None, DEFAULT_PORTS.get(scheme)) else f":{port}")
    return urllib.parse.urlunsplit((scheme, authority, parts.path, parts.query, ""))


def canonical_url(url: str) -> str:
    """The one form every route comparison uses. A host reads these spellings as one address: percent-encoded unreserved characters, the case of the scheme and
    host, a default port, dot segments, a fragment and a host's trailing dot. A repeated or trailing slash is folded too.
    The route tables match on this form, to deny an address or to select the route that approves it."""
    parts = urllib.parse.urlsplit(url.strip())
    scheme = parts.scheme.lower()
    host = urllib.parse.unquote(parts.hostname or "").lower().rstrip(".")
    port = "" if parts.port in (None, DEFAULT_PORTS.get(scheme)) else f":{parts.port}"
    segments: list[str] = []
    for segment in _encoded_form(parts.path).split("/"):
        if segment == "..":
            if segments:
                segments.pop()
        elif segment not in {"", "."}:
            segments.append(segment)
    return urllib.parse.urlunsplit((scheme, host + port, "/" + "/".join(segments), _encoded_form(parts.query), ""))


def public_addresses(host: str, port: int) -> list[str]:
    """Return the addresses a name resolves to, refusing the name when any answer is not a public address."""
    addresses = [str(info[4][0]).split("%")[0] for info in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)]
    for address in addresses:
        parsed = ipaddress.ip_address(address)
        mapped = getattr(parsed, "ipv4_mapped", None)
        if not parsed.is_global or (mapped is not None and not mapped.is_global):
            raise CaptureError("The host resolves to a non-public address, so the request is refused.")
    if not addresses:
        raise CaptureError("The host did not resolve, so the request is refused.")
    return addresses


def addresses_within(host: str, port: int, seconds: float) -> list[str]:
    """Resolve a name on a thread, because the system's lookup takes no timeout. A lookup still running at the deadline is abandoned and connects to nothing."""
    answer: list[Any] = []

    def resolve() -> None:
        try:
            answer.append(public_addresses(host, port))
        except (OSError, CaptureError) as error:
            answer.append(error)

    worker = threading.Thread(target=resolve, name="bounded-lookup", daemon=True)
    worker.start()
    worker.join(seconds)
    if not answer:
        raise TimeoutError("The name lookup did not finish before the deadline.")
    if isinstance(answer[0], Exception):
        raise answer[0]
    return answer[0]


def connect_within(connection: Any, seconds: float) -> None:
    """Open a connection with one absolute deadline across the name lookup, the TCP connection and the TLS handshake."""
    connection.deadline, connection.timeout = time.monotonic() + seconds, seconds
    connection.connect()


class RequestClock:
    """One absolute deadline over a whole request: the reply headers and every read of the body, not each socket receive.

    A socket timeout bounds one receive, so a publisher that sends a byte a second keeps a ``getresponse`` or a 1 MiB read alive for as long as it likes.
    The clock starts a timer; at the deadline it shuts down the socket of every ``PublicHTTPSConnection`` that connected while the clock was active, which
    ends a receive that is blocked on it. ``stop`` returns only after a timer callback that is already running has ended, and a callback that starts after
    ``stop`` does nothing, so no socket is shut down once the request has been handed back. A clock that expired is a ``TimeoutError``: ``stop`` returns
    True and the ``with`` block raises it, whatever the interrupted request raised or returned, so a short body is never taken as a whole one. A connection
    that is not a ``PublicHTTPSConnection`` (a test's stand-in) holds no socket the clock can reach and keeps its own timeouts."""

    ACTIVE: ContextVar[RequestClock | None] = ContextVar("request_clock", default=None)

    def __init__(self, seconds: float, deadline: float | None = None) -> None:
        # ``deadline`` is the absolute ``time.monotonic`` time of the end, for a caller that already knows it. The connection of the request holds the name
        # lookup, the TCP connection and the TLS handshake to it.
        self.deadline = time.monotonic() + seconds if deadline is None else deadline
        self.expired = threading.Event()
        self.sockets: list[socket.socket] = []
        self.lock = threading.Lock()
        self.stopped = False
        self.timer = threading.Timer(seconds, self.expire)
        self.timer.daemon = True
        self.token: Any = None

    def start(self) -> RequestClock:
        self.token = self.ACTIVE.set(self)
        self.timer.start()
        return self

    def stop(self) -> bool:
        """End the clock and return True when it had expired. A callback already past ``Timer.cancel`` holds the lock while it shuts the sockets, so taking
        the lock here waits for it, and the flag set under the lock stops one that has not taken the lock yet."""
        self.timer.cancel()
        with self.lock:
            self.stopped = True
        if self.token is not None:
            self.ACTIVE.reset(self.token)
            self.token = None
        return self.expired.is_set()

    def watch(self, sock: socket.socket) -> None:
        """Hold a connected socket to the deadline; a socket that connects after the deadline is shut down at once."""
        with self.lock:
            self.sockets.append(sock)
            late = self.expired.is_set()
        if late:
            self.shut(sock)

    def expire(self) -> None:
        with self.lock:
            if self.stopped:
                return
            self.expired.set()
            for sock in self.sockets:
                self.shut(sock)

    @staticmethod
    def shut(sock: socket.socket) -> None:
        # The plain socket method, not the TLS socket's: that one drops the TLS object, and the blocked reader would meet a ValueError, not a closed stream.
        with contextlib.suppress(OSError):
            socket.socket.shutdown(sock, socket.SHUT_RDWR)

    def __enter__(self) -> RequestClock:
        return self.start()

    def __exit__(self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None) -> None:
        if self.stop():
            raise TimeoutError("The request did not finish before its deadline.") from error


REAL_HTTPS_CONNECTION = http.client.HTTPSConnection


class PublicHTTPSConnection(REAL_HTTPS_CONNECTION):
    """Connect only to a validated public address and keep the approved name for the TLS check."""

    def __init__(self, *args: Any, context: ssl.SSLContext | None = None, source_address: tuple[str, int] | None = None, **kwargs: Any) -> None:
        self.tls_context = context if context is not None else ssl.create_default_context()
        self.bound_source = source_address
        self.deadline: float | None = None
        super().__init__(*args, context=self.tls_context, source_address=source_address, **kwargs)

    def connect(self) -> None:
        if self.deadline is None and (clock := RequestClock.ACTIVE.get()) is not None:
            # A request under a clock holds the name lookup, the TCP connection and the TLS handshake to the clock's deadline too.
            self.deadline = clock.deadline
        try:
            self.open_socket()
        except TimeoutError:
            # urllib turns an error of the connection into a URLError, so the clock is told that its own deadline ended the request: it is a TimeoutError.
            if (clock := RequestClock.ACTIVE.get()) is not None and self.deadline == clock.deadline:
                clock.expire()
            raise

    def open_socket(self) -> None:
        if self.deadline is None:
            address = public_addresses(self.host, self.port)[0]
            sock = socket.create_connection((address, self.port), self.timeout, self.bound_source)
        else:
            # The name lookup is held to the absolute deadline. Each socket operation after it waits at most the configured socket timeout, and never past the
            # deadline, so a silent publisher costs one socket timeout for an attempt and not the whole budget of the download.
            address = addresses_within(self.host, self.port, self.time_left())[0]
            sock = socket.create_connection((address, self.port), self.socket_timeout(), self.bound_source)
            # Python applies one socket timeout across the whole TLS handshake, so this bounds it too, and it is the timeout of every later receive.
            sock.settimeout(self.socket_timeout())
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = self.tls_context.wrap_socket(sock, server_hostname=self.host)
        if (clock := RequestClock.ACTIVE.get()) is not None:
            clock.watch(self.sock)

    def socket_timeout(self) -> float:
        """The timeout of one socket operation under a deadline: the configured socket timeout cut to the time left, or the time left alone."""
        left = self.time_left()
        configured = self.timeout
        return min(float(configured), left) if isinstance(configured, int | float) and configured > 0 else left

    def time_left(self) -> float:
        left = (self.deadline or 0.0) - time.monotonic()
        if left <= 0:
            raise TimeoutError("The connection did not finish before its deadline.")
        return left


class PublicHTTPSHandler(urllib.request.HTTPSHandler):
    """The urllib handler for PublicHTTPSConnection, so a redirect target is validated like the first request."""

    def __init__(self, context: ssl.SSLContext | None = None) -> None:
        super().__init__(context=context)
        self.tls_context = context

    def https_open(self, req: Any) -> Any:
        return self.do_open(PublicHTTPSConnection, req, context=self.tls_context)


class ReviewedTransport:
    """Handlers a caller or a test adds below the redirect policy. The reviewed redirect handler is always installed above them."""

    def __init__(self, *handlers: urllib.request.BaseHandler) -> None:
        self.handlers = handlers


def https_connection(netloc: str, timeout: float) -> Any:
    """Return the connection every live collector uses. The host must be on the approved hosts file.

    A test may replace ``http.client.HTTPSConnection`` with a stand-in. It is used below the host check, which always runs first.
    """
    require_approved(f"https://{netloc}/")
    if http.client.HTTPSConnection is not REAL_HTTPS_CONNECTION:
        return http.client.HTTPSConnection(netloc, timeout=timeout)
    return PublicHTTPSConnection(netloc, timeout=timeout)


class HttpsRequest(urllib.request.Request):
    """Construct only public HTTPS requests, retaining already-reviewed signed query strings."""

    def __init__(self, url: str, data: bytes | None = None, headers: dict[str, str] | None = None, method: str | None = None) -> None:
        unsigned = urllib.parse.urlunsplit(urllib.parse.urlsplit(url)._replace(query=""))
        safe_url(unsigned)
        require_approved(unsigned)
        super().__init__(url, data=data, headers=headers or {}, method=method)


class HeaderSet(urllib.request.BaseHandler):
    """Give a reply without a header set an empty one before urllib reads it, so a redirect without headers names no target and stays a refused reply."""

    def https_response(self, request: Any, response: Any) -> Any:
        """The same reply, which now has a header set."""
        response.headers = rate_limit.headers_of(response)
        return response


class ReviewedRedirects(HeaderSet, urllib.request.HTTPRedirectHandler):
    """Restrict redirects to reviewed HTTPS destinations and redact signed metadata."""

    def __init__(self, allowed_hosts: set[str], source_url: str | None = None) -> None:
        self.allowed_hosts = allowed_hosts
        self.source_url = source_url
        self.signed_destination: str | None = None
        self.unsigned_destination: str | None = None

    def resolved_metadata(self, url: str) -> tuple[str, bool]:
        """Return the reviewed resolved URL and whether signed query metadata was removed."""
        if self.signed_destination is not None:
            if url != self.signed_destination:
                raise CaptureError("Resolved URL differs from the reviewed signed redirect.")
            return urllib.parse.urlunsplit(urllib.parse.urlsplit(url)._replace(query="")), True
        safe_url(url)
        if urllib.parse.urlsplit(url).hostname not in self.allowed_hosts:
            raise CaptureError("Resolved URL left the reviewed host.")
        return url, False

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        """Permit only a reviewed HTTPS redirect without forwarding sensitive headers across hosts."""
        if self.signed_destination is not None:
            raise CaptureError("Additional redirects after a signed download are not approved.")
        if self.unsigned_destination is not None:
            raise CaptureError("Additional redirects after a reviewed cross-host redirect are not approved.")
        require_approved(newurl)
        if (self.source_url or "").startswith(RELEASE_DOWNLOAD_PREFIX):
            return self.follow_release_route(req, code, newurl)
        # A source with a reviewed signed route keeps that exact handling; only a source without one may take its host's unsigned route. Both lookups read
        # the source in one spelling, so another case or the default port cannot turn the signed source into an unsigned one.
        source = source_identity(self.source_url or req.full_url)
        route = None if source in SIGNED_REDIRECT_ROUTES else UNSIGNED_REDIRECT_ROUTES.get(urllib.parse.urlsplit(source).hostname or "")
        if route is not None and urllib.parse.urlsplit(newurl).hostname == urllib.parse.urlsplit(route).hostname:
            return self.follow_unsigned_route(req, code, newurl, route)
        target = SIGNED_REDIRECT_ROUTES.get(source_identity(self.source_url)) if self.source_url else None
        if target is not None:
            parsed = urllib.parse.urlsplit(newurl)
            unsigned = urllib.parse.urlunsplit(parsed._replace(query=""))
            permitted_targets = {target, target.replace("https://s3.amazonaws.com/", "https://s3.amazonaws.com:443/")}
            pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
            parameters = dict(pairs)
            required = {"X-Amz-Algorithm", "X-Amz-Credential", "X-Amz-Date", "X-Amz-Expires", "X-Amz-SignedHeaders", "X-Amz-Signature"}
            if (
                req.full_url != self.source_url
                or req.get_method() != "GET"
                or code not in {302, 303, 307, 308}
                or unsigned not in permitted_targets
                or len(pairs) != len(parameters)
                or not required <= parameters.keys()
                or parameters.keys() - required - {"X-Amz-Security-Token"}
                or not all(parameters.values())
                or parameters["X-Amz-Algorithm"] != "AWS4-HMAC-SHA256"
                or parameters["X-Amz-SignedHeaders"] != "host"
                or not re.fullmatch(r"[a-f0-9]{64}", parameters["X-Amz-Signature"])
                or not re.fullmatch(r"\d{8}T\d{6}Z", parameters["X-Amz-Date"])
                or not parameters["X-Amz-Expires"].isdigit()
                or not 1 <= int(parameters["X-Amz-Expires"]) <= 86400
            ):
                raise CaptureError("Signed redirect differs from the exact reviewed publisher resource.")
            self.signed_destination = newurl
            # Start a clean request so no publisher Authorization, cookies or custom headers cross hosts.
            # Canonical HTTPS authority omits the default port in the signed Host header.
            return HttpsRequest(newurl, headers={"Accept-Encoding": "identity", "User-Agent": "HistoricalSourceCapture/1.0", "Host": str(parsed.hostname)})
        safe_url(newurl)
        if urllib.parse.urlsplit(newurl).hostname not in self.allowed_hosts:
            raise CaptureError("Redirect host has not been reviewed for this capture.")
        return super().redirect_request(req, fp, code, msg, headers, newurl)

    def follow_release_route(self, req: Any, code: int, newurl: str) -> Any:
        """Follow the one reviewed redirect of a release download: a GET of the exact release address, answered by a redirect to the release asset host over
        HTTPS, without credentials, a fragment or another port. The signed query is allowed, sent to that host only and redacted from the saved record. The
        refusals never repeat the target."""
        parts = urllib.parse.urlsplit(newurl)
        if (
            req.full_url != self.source_url
            or req.get_method() != "GET"
            or code not in REDIRECT_CODES
            or parts.hostname != RELEASE_ASSET_HOST
            or parts.port not in (None, 443)
            or parts.username
            or parts.password
            or parts.fragment
        ):
            raise CaptureError("Redirect differs from the reviewed release download route.")
        safe_url(urllib.parse.urlunsplit(parts._replace(query="")))
        self.signed_destination = newurl
        return HttpsRequest(newurl, headers={"Accept-Encoding": "identity", "User-Agent": "HistoricalSourceCapture/1.0"})

    def follow_unsigned_route(self, req: Any, code: int, newurl: str, route: str) -> Any:
        """Follow one reviewed unsigned redirect below its exact prefix with a new request; the refusals never repeat the target.

        The request keeps the raw path, so the check reads the raw path too: it starts with the route's own path, and the rest has no empty or dot
        segment and no percent escape (no folded slash, encoded slash or encoded dot can pass). Every recorded CHHS object path has that plain shape.
        """
        parts = urllib.parse.urlsplit(newurl)
        prefix = urllib.parse.urlsplit(route)
        rest = parts.path[len(prefix.path) :].split("/") if parts.path.startswith(prefix.path) else [""]
        if (
            req.full_url != self.source_url
            or req.get_method() != "GET"
            or code not in REDIRECT_CODES
            or parts.scheme != "https"
            or parts.port not in (None, 443)
            or parts.query
            or "%" in newurl
            or any(segment in {"", ".", ".."} for segment in rest)
        ):
            raise CaptureError("Redirect differs from the reviewed redirect route of this source.")
        safe_url(newurl)
        self.unsigned_destination = newurl
        self.allowed_hosts = {*self.allowed_hosts, str(parts.hostname)}
        # A new request, so no Authorization, cookie or custom header of the publisher request reaches the other host.
        return HttpsRequest(newurl, headers={"Accept-Encoding": "identity", "User-Agent": "HistoricalSourceCapture/1.0"})


# Most specific first. Codes keep the spellings earlier receipts used, but always come from this table, never a run-time name.
FAILURE_CODES: tuple[tuple[type[BaseException], str], ...] = (
    (CaptureError, "CaptureError"),
    (urllib.error.HTTPError, "HTTPError"),
    (urllib.error.URLError, "URLError"),
    (TimeoutError, "TimeoutError"),
    (ConnectionResetError, "ConnectionResetError"),
    (OSError, "OSError"),
)
PAYLOAD_FAILURES = frozenset(
    {
        "empty_response",
        "html_instead_of_data",
        "invalid_archive_structure",
        "invalid_document_structure",
        "invalid_pdf_structure",
        "json_inspection_size_limit",
        "invalid_json",
        "invalid_xls_signature",
        "invalid_gzip_signature",
        "unexpected_text_payload",
    }
)
KNOWN_FAILURES = (
    PAYLOAD_FAILURES
    | {code for _kind, code in FAILURE_CODES}
    | {
        "invalid_content_length",
        "unexpected_signed_response_media_type",
        "size_limit",
        "partial_http_response",
        "encoded_response_requires_review",
        "content_length_mismatch",
        "incomplete_read",
        "other",
    }
)


# The failures that a new attempt can repair: no reply, or a reply that was cut off.
RETRYABLE_FAILURES = frozenset({"URLError", "TimeoutError", "ConnectionResetError", "incomplete_read", "content_length_mismatch"})


def failure_code(error: BaseException) -> str:
    """Map a caught download exception to a fixed code, so a dynamically named subclass carries no text."""
    return next((code for kind, code in FAILURE_CODES if isinstance(error, kind)), "other")


def known_failure(code: object) -> str:
    """Return a recorded failure code only when it is a fixed code or ``http_`` plus three digits."""
    text = str(code)
    return text if text in KNOWN_FAILURES or re.fullmatch(r"http_\d{3}", text) else "unrecognised_failure"


def page_for_data(prefix: bytes, media: str | None) -> bool:
    """Whether the reply to a csv or txt data request is a page: it says so in its media type, or its text starts with markup after any byte order mark."""
    return (media or "").split(";")[0].strip().lower() == "text/html" or prefix.lstrip(b"\xef\xbb\xbf\xfe\xff\x00 \r\n\t\v\f").startswith(b"<")


def inspect_payload(path: Path, expected_format: str, role: str, media: str | None = None) -> str | None:
    """Return a failure code for empty, malformed or unexpected payload bytes."""
    with path.open("rb") as handle:
        prefix = handle.read(8192).lstrip(b"\xef\xbb\xbf \r\n\t").lower()
    if not prefix:
        return "empty_response"
    html = prefix.startswith((b"<!doctype html", b"<html", b"<head", b"<body"))
    if html and (expected_format != "html" or role in {"data", "api_page"}):
        return "html_instead_of_data"
    if expected_format in {"csv", "txt"} and role in {"data", "api_page"} and page_for_data(prefix, media):
        return "html_instead_of_data"
    if expected_format in {"zip", "xlsx", "docx"}:
        try:
            with zipfile.ZipFile(path) as archive:
                if not archive.infolist() or (expected_format == "xlsx" and "[Content_Types].xml" not in archive.namelist()):
                    return "invalid_archive_structure"
                if expected_format == "docx" and not {"[Content_Types].xml", "word/document.xml"} <= set(archive.namelist()):
                    return "invalid_document_structure"
        except (zipfile.BadZipFile, OSError):
            return "invalid_archive_structure"
    elif expected_format == "pdf":
        with path.open("rb") as handle:
            handle.seek(max(0, path.stat().st_size - 4096))
            tail = handle.read()
        if not prefix.startswith(b"%pdf-") or b"%%EOF" not in tail:
            return "invalid_pdf_structure"
    elif expected_format == "json":
        if path.stat().st_size > 32 * 1024**2:
            return "json_inspection_size_limit"
        try:
            with path.open("rb") as handle:
                json.load(handle, object_pairs_hook=unique_object, parse_constant=reject_constant)
        except (ValueError, UnicodeError):
            return "invalid_json"
    elif expected_format == "xls" and not prefix.startswith(b"\xd0\xcf\x11\xe0"):
        return "invalid_xls_signature"
    elif expected_format == "gzip" and not prefix.startswith(b"\x1f\x8b"):
        return "invalid_gzip_signature"
    elif expected_format in {"csv", "txt"} and (b"\x00" in prefix or prefix.startswith((b"{", b"[", b"<?xml"))):
        return "unexpected_text_payload"
    return None


def validate_request(url: str, file_name: str, expected_format: str, role: str) -> None:
    """Reject an unsafe source URL, filename, format or artifact role before capture."""
    safe_url(url)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,199}", file_name) or file_name == "transport.json":
        raise CaptureError("Use a plain stored filename without directories.")
    if expected_format not in {"csv", "txt", "zip", "xlsx", "xls", "pdf", "json", "html", "gzip", "docx"}:
        raise CaptureError("Unsupported expected format; review a parser before capture.")
    if expected_format == "html" and role in {"data", "api_page"}:
        raise CaptureError("HTML routes cannot be numeric artifacts.")


def download(url: str, dest: Path, file_name: str, expected_format: str, role: str, limits: Limits, body: dict | None = None, opener: Any = None) -> Download:
    """Return bounded capture evidence while retaining each failed attempt separately."""
    from scripts.acquisition import redownload_controls as controls

    validate_request(url, file_name, expected_format, role)
    if (boundary := controls.CURRENT.get()) is not None:
        controls.validate_path(dest, boundary.root)
    host = urllib.parse.urlsplit(url).hostname
    supplied_opener = opener
    if supplied_opener is not None and not isinstance(supplied_opener, ReviewedTransport) and (approved_hosts() is not None or on_raw_route()):
        raise CaptureError("A supplied opener must be a reviewed transport on the raw route, so its redirects are reviewed.")
    started = time.monotonic()
    last: Download | None = None
    for attempt in range(1, limits.attempts + 1):
        controls.begin(url)
        redirects = ReviewedRedirects({str(host)}, source_url=url)
        if isinstance(supplied_opener, ReviewedTransport):
            opener = urllib.request.build_opener(redirects, *supplied_opener.handlers)
        else:
            opener = supplied_opener or urllib.request.build_opener(redirects, PublicHTTPSHandler())
        resolve_metadata = getattr(supplied_opener, "resolved_metadata", redirects.resolved_metadata)
        directory = dest / f"attempt_{attempt:02}"
        directory.mkdir(parents=True, exist_ok=False)
        path = directory / file_name
        request = HttpsRequest(url, data=None if body is None else json.dumps(body).encode(), method="GET" if body is None else "POST")
        request.add_header("Accept-Encoding", "identity")
        request.add_header("User-Agent", "HistoricalSourceCapture/1.0")
        if body is not None:
            request.add_header("Content-Type", "application/json")
        status, resolved, media, length, retry_after = None, None, None, None, None
        original_name = None
        resolved_redacted = False
        failure, partial, count, digest = None, False, 0, hashlib.sha256()
        retrieved = utc_now()
        response = None
        # One clock over the headers and every read of this attempt, so a slow publisher cannot hold one receive past what is left of max_seconds.
        clock = RequestClock(max(limits.max_seconds - (time.monotonic() - started), 0.001), started + limits.max_seconds).start()
        timed_out = False
        try:
            try:
                response = opener.open(request, timeout=limits.timeout_seconds)
            except urllib.error.HTTPError as error:
                response = error
            status = response.status if hasattr(response, "status") else response.code
            controls.response_status(response)
            resolved, resolved_redacted = resolve_metadata(response.geturl())
            headers = rate_limit.headers_of(response)
            media = headers.get("Content-Type") if not resolved_redacted else headers.get_content_type()
            length = headers.get("Content-Length")
            retry_after = headers.get("Retry-After")
            if resolved_redacted and length is not None and not length.isdigit():
                length = None
                failure = "invalid_content_length"
            if resolved_redacted and status != 200:
                failure = f"http_{status}"
            format_media = {
                "pdf": {"application/pdf"},
                "xls": {"application/vnd.ms-excel"},
                "txt": {"text/plain"},
                "csv": {"text/csv", "application/csv", "text/plain"},
                "xlsx": {
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    "application/vnd.ms-excel.sheet.macroenabled.12",
                    "application/vnd.ms-excel",
                },
                "docx": {"application/vnd.openxmlformats-officedocument.wordprocessingml.document"},
                "zip": {"application/zip"},
            }
            permitted_media = {"application/octet-stream", "binary/octet-stream"} | format_media.get(expected_format, set())
            if resolved_redacted and not failure and (media or "").lower() not in permitted_media:
                failure = "unexpected_signed_response_media_type"
            disposition = Message()
            disposition["Content-Disposition"] = "" if resolved_redacted else headers.get("Content-Disposition", "")
            original_name = disposition.get_filename()
            if original_name is None:
                last_segment = urllib.parse.unquote(urllib.parse.urlsplit(resolved).path.rsplit("/", 1)[-1])
                original_name = last_segment if "." in last_segment else None
            with path.open("xb") as handle:
                # Signed error bodies may echo request credentials; retain status only, never their bytes.
                while not failure:
                    if time.monotonic() - started >= limits.max_seconds:
                        raise TimeoutError("capture deadline")
                    block = controls.read(response, min(1024 * 1024, limits.max_bytes - count + 1))
                    if not block:
                        break
                    if count + len(block) > limits.max_bytes:
                        allowed = block[: limits.max_bytes - count]
                        handle.write(allowed)
                        digest.update(allowed)
                        count += len(allowed)
                        failure, partial = "size_limit", True
                        break
                    handle.write(block)
                    digest.update(block)
                    count += len(block)
            if not failure and (status == 206 or headers.get("Content-Range")):
                failure, partial = "partial_http_response", True
            if not failure and status != 200:
                failure = f"http_{status}"
            if not failure and headers.get("Content-Encoding", "identity").lower() != "identity":
                failure = "encoded_response_requires_review"
            if not failure and length is not None and (not length.isdigit() or int(length) != count):
                failure, partial = "content_length_mismatch", True
            if not failure:
                failure = inspect_payload(path, expected_format, role, media)
        except http.client.IncompleteRead as error:
            block = error.partial[: max(0, limits.max_bytes - count)]
            with path.open("ab") as handle:
                handle.write(block)
            digest.update(block)
            count += len(block)
            failure, partial = "incomplete_read", True
        except (OSError, urllib.error.URLError, CaptureError) as error:
            failure, partial = failure_code(error), count > 0
        except http.client.HTTPException:
            # A reply cut off at the deadline can end as a bad status line or a short chunk; any other HTTP error is not this module's to hide.
            if not clock.expired.is_set():
                raise
            failure, partial = "TimeoutError", count > 0
        finally:
            timed_out = clock.stop()
            if response is not None:
                response.close()
        if timed_out:
            # Whatever the cut-off request returned, its bytes are not a whole reply.
            failure, partial = "TimeoutError", partial or count > 0
        if not path.exists():
            path.touch(exist_ok=False)
        last = Download(
            path,
            url,
            resolved,
            retrieved,
            status,
            count,
            digest.hexdigest(),
            media,
            failure is None,
            failure,
            partial,
            attempt,
            original_name,
            resolved_redacted,
        )
        with (directory / "transport.json").open("x", encoding="utf-8") as handle:
            metadata = json.dumps({**asdict(last), "path": file_name, "content_length": length, "request_body": body}, indent=2)
            controls.writing(directory / "transport.json", len(metadata.encode()))
            handle.write(metadata)
        retryable = status in {408, 429, 500, 502, 503, 504} or failure in RETRYABLE_FAILURES
        if not retryable or attempt == limits.attempts:
            break
        delay = min(2 ** (attempt - 1), limits.max_retry_delay)
        if retry_after is not None:
            if not retry_after.isdigit() or int(retry_after) > limits.max_retry_delay:
                break
            delay = max(delay, int(retry_after))
        if time.monotonic() - started + delay >= limits.max_seconds:
            break
        time.sleep(delay)
    if last is None:
        raise CaptureError("No capture attempt was made.")
    if isinstance(limits, StopAtRateLimit) and last.http_status == 429:
        raise rate_limit.from_header(retry_after)
    return last
