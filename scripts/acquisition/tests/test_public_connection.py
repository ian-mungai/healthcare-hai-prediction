from __future__ import annotations

import ast
import gzip
import itertools
import json
import re
import signal
import socket
import ssl
import string
import sys
import threading
import time
import urllib.request
import zlib
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import nullcontext, suppress
from datetime import UTC, datetime
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from scripts.acquisition import (
    capture_mode,
    compare_mmd_api,
    county_change_pages,
    county_changes,
    history_redirects,
    rate_limit,
    redownload_controls,
    run_county_changes_e2e,
    source_cooldown,
    transport,
)
from scripts.acquisition import census_acs_api_transport as census
from scripts.acquisition import census_acs_tables_transport as tables
from scripts.acquisition import collect_mmd_api as mmd
from scripts.acquisition.bls_api_transport import RetryableRequest
from scripts.acquisition.s3_store import AwsCli
from scripts.acquisition.tests.test_approved_hosts import SIGNED_QUERY, SIGNED_SOURCE
from scripts.acquisition.tests.test_collector_hosts import MMD_URL, hosts
from scripts.acquisition.tests.test_mmd_fetch_retry import FakeSocket
from scripts.acquisition.tests.test_source_cooldown import CLIENT, SHORT_CASES
from tests.support import check


def answers(*addresses: str) -> list[tuple[Any, ...]]:
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, 443)) for address in addresses]


class Recorder:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, *addresses: str) -> None:
        self.connected: list[tuple[str, int]] = []
        monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: answers(*addresses))
        monkeypatch.setattr(socket, "create_connection", self.create)

    def create(self, address: tuple[str, int], *args: Any, **kwargs: Any) -> Any:
        self.connected.append(address)
        raise OSError("stand-in connection stops here")


@pytest.mark.parametrize("private", ["169.254.169.254", "10.0.0.7", "127.0.0.1", "192.168.1.1", "::1", "fd00::1"])
def test_a_name_that_resolves_to_a_private_address_is_refused_before_any_connection(monkeypatch: pytest.MonkeyPatch, private: str) -> None:
    recorder = Recorder(monkeypatch, private)
    connection = transport.PublicHTTPSConnection("data.example.gov", timeout=5)
    with pytest.raises(transport.CaptureError, match="non-public"):
        connection.connect()
    check(recorder.connected == [], "no connection was attempted")


def test_one_private_answer_among_public_ones_refuses_the_name(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = Recorder(monkeypatch, "93.184.216.34", "169.254.169.254")
    with pytest.raises(transport.CaptureError, match="non-public"):
        transport.PublicHTTPSConnection("data.example.gov", timeout=5).connect()
    check(recorder.connected == [], "no connection was attempted")


def test_a_public_answer_is_the_address_the_connection_uses(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = Recorder(monkeypatch, "93.184.216.34")
    with pytest.raises(OSError, match="stand-in"):
        transport.PublicHTTPSConnection("data.example.gov", timeout=5).connect()
    check(recorder.connected == [("93.184.216.34", 443)], "the validated address, not the name, is dialed")


def test_the_default_downloader_opener_refuses_a_private_answer_after_a_redirect_too(monkeypatch: pytest.MonkeyPatch) -> None:
    recorder = Recorder(monkeypatch, "169.254.169.254")
    opener = urllib.request.build_opener(transport.PublicHTTPSHandler())
    with pytest.raises(transport.CaptureError, match="non-public"):
        opener.open(transport.HttpsRequest("https://data.example.gov/file.csv"), timeout=5)
    check(recorder.connected == [], "no connection was attempted")


def test_a_collector_connection_refuses_a_private_answer(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    hosts(monkeypatch, tmp_path, ["data.cms.gov"])
    recorder = Recorder(monkeypatch, "169.254.169.254")
    (tmp_path / "mmd").mkdir()
    with pytest.raises(transport.CaptureError, match="non-public"):
        mmd.fetch(tmp_path / "mmd", "page", MMD_URL, True)
    check(recorder.connected == [], "no connection was attempted")


HEADERS = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 1000000\r\n\r\n"
DEADLINE = 1.0
ALLOWED_SECONDS = 3.5
SENDER_SECONDS = 9.0


class Publisher:
    """A publisher on a real local connection that sends one byte every ``pause`` seconds: its headers, or its body after quick headers. It stops after
    SENDER_SECONDS, so a transport with no total bound ends the case instead of hanging it."""

    def __init__(self, pause: float, slow_part: str) -> None:
        self.pause, self.slow_part = pause, slow_part
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.port = self.listener.getsockname()[1]
        self.thread = threading.Thread(target=self.serve, name="slow_publisher", daemon=True)
        self.thread.start()

    def drip(self, connection: socket.socket, data: bytes) -> bool:
        end = time.monotonic() + SENDER_SECONDS
        for index in range(len(data)):
            if time.monotonic() >= end:
                return False
            try:
                connection.sendall(data[index : index + 1])
            except OSError:
                return False
            time.sleep(self.pause)
        return True

    def serve(self) -> None:
        try:
            connection, _ = self.listener.accept()
        except OSError:
            return
        with connection:
            try:
                connection.recv(65536)
            except OSError:
                return
            if self.slow_part == "headers":
                self.drip(connection, HEADERS)
                return
            connection.sendall(HEADERS)
            self.drip(connection, b"[" + b"0," * 100_000)

    def close(self) -> None:
        self.listener.close()
        self.thread.join(timeout=SENDER_SECONDS + 5)


@pytest.fixture
def publisher_for(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """Point every connection of the transport at a local slow publisher, with the name and TLS steps of the transport left as they run."""
    started: list[Publisher] = []

    def start(pause: float, slow_part: str) -> Publisher:
        publisher = Publisher(pause, slow_part)
        started.append(publisher)
        monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: answers("93.184.216.34"))

        def to_the_publisher(address: tuple[str, int], timeout: float | None = None, source_address: Any = None) -> socket.socket:
            """Dial the local publisher, never the public address that the name lookup stand-in answered."""
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            sock.connect(("127.0.0.1", publisher.port))
            return sock

        monkeypatch.setattr(socket, "create_connection", to_the_publisher)

        class PassThrough:
            def wrap_socket(self, sock: socket.socket, **_options: Any) -> socket.socket:
                return sock

        monkeypatch.setattr(ssl, "create_default_context", PassThrough)
        monkeypatch.delenv(transport.APPROVED_HOSTS_VARIABLE, raising=False)
        monkeypatch.delenv(transport.CAPTURE_ROOT_VARIABLE, raising=False)
        return publisher

    yield start
    for publisher in started:
        publisher.close()


class KeyClient:
    """A task's key reader, so the keyed requests need no identity call."""

    def read_api_key(self, name: str) -> str:
        return "abcdefghijklmnop1234567890ABCDEF"


@pytest.mark.parametrize("slow_part", ["headers", "body"])
def test_a_download_from_a_slow_publisher_ends_at_its_deadline(publisher_for: Any, tmp_path: Path, slow_part: str) -> None:
    publisher_for(0.1, slow_part)
    limits = transport.Limits(attempts=1, timeout_seconds=30, max_seconds=DEADLINE)
    started = time.monotonic()
    result = transport.download("https://data.example.gov/file.json", tmp_path, "file.json", "json", "data", limits)
    elapsed = time.monotonic() - started
    check(elapsed < ALLOWED_SECONDS, f"the download ran {elapsed:.1f} s past a {DEADLINE} s deadline")
    check(not result.complete and result.failure == "TimeoutError", f"the failure is {result.failure}")


@pytest.mark.parametrize("slow_part", ["headers", "body"])
def test_the_census_tables_request_ends_at_its_deadline(publisher_for: Any, monkeypatch: pytest.MonkeyPatch, slow_part: str) -> None:
    publisher_for(0.1, slow_part)
    monkeypatch.setattr(tables, "REQUEST_SECONDS", DEADLINE)
    started = time.monotonic()
    with pytest.raises(RetryableRequest, match="network failure"):
        tables.bounded_get("https://api.census.gov/data/2023/acs/acs5/groups/B01001.json", "/data/2023/acs/acs5/groups/B01001.json", 8 * 1024**2, "dictionary")
    elapsed = time.monotonic() - started
    check(elapsed < ALLOWED_SECONDS, f"the request ran {elapsed:.1f} s past a {DEADLINE} s deadline")


@pytest.mark.parametrize("slow_part", ["headers", "body"])
def test_the_census_api_request_ends_at_its_deadline(publisher_for: Any, monkeypatch: pytest.MonkeyPatch, slow_part: str) -> None:
    publisher_for(0.1, slow_part)
    monkeypatch.setattr(census, "REQUEST_SECONDS", DEADLINE)
    started = time.monotonic()
    with pytest.raises(RetryableRequest, match="network failure"):
        census.request_json("https://api.census.gov/data/2009/acs/acs5/profile", {"get": "NAME"}, cast(AwsCli, KeyClient()))
    elapsed = time.monotonic() - started
    check(elapsed < ALLOWED_SECONDS, f"the request ran {elapsed:.1f} s past a {DEADLINE} s deadline")


def test_stop_waits_for_a_timer_callback_that_is_already_running(monkeypatch: pytest.MonkeyPatch) -> None:
    """The callback is held inside its socket shutdown, as a callback past Timer.cancel is: stop must not return before it ends."""
    entered, release, order = threading.Event(), threading.Event(), list[str]()

    def held(_sock: object) -> None:
        order.append("shutdown began")
        entered.set()
        release.wait(5)
        order.append("shutdown ended")

    monkeypatch.setattr(transport.RequestClock, "shut", staticmethod(held))
    clock = transport.RequestClock(0.01).start()
    clock.watch(socket.socket())
    check(entered.wait(5), "the timer callback never reached its shutdown")
    threading.Timer(0.3, release.set).start()
    started = time.monotonic()
    expired = clock.stop()
    order.append("stop returned")
    check(time.monotonic() - started >= 0.2, "stop returned while the callback was still shutting a socket")
    check(order == ["shutdown began", "shutdown ended", "stop returned"] and expired, f"the order was {order}, expired {expired}")


def test_a_clock_that_stopped_first_shuts_no_socket_afterwards(monkeypatch: pytest.MonkeyPatch) -> None:
    """A callback that starts after stop has returned finds the clock stopped and leaves every socket alone."""
    shut: list[object] = []
    monkeypatch.setattr(transport.RequestClock, "shut", staticmethod(shut.append))
    clock = transport.RequestClock(60).start()
    clock.watch(socket.socket())
    check(clock.stop() is False, "a clock that did not expire said it had")
    clock.expire()
    check(shut == [] and not clock.expired.is_set(), "a stopped clock shut a socket or marked itself expired")


class ReplySocket(FakeSocket):
    """The socket of one request: it takes what is sent and answers with the raw bytes of one reply."""

    def sendall(self, _data: bytes) -> None:
        return None

    def settimeout(self, _seconds: float | None) -> None:
        return None

    def close(self) -> None:
        return None


@pytest.fixture
def raw_replies(monkeypatch: pytest.MonkeyPatch) -> Callable[..., list[str]]:
    """Answer the requests of the transport's own connection class with raw replies, in order. Only the socket is a stand-in."""

    def serve(*replies: bytes) -> list[str]:
        left, asked = iter(replies), list[str]()

        def open_socket(connection: Any) -> None:
            asked.append(connection.host)
            connection.sock = ReplySocket(next(left))

        monkeypatch.setattr(transport.PublicHTTPSConnection, "open_socket", open_socket)
        monkeypatch.setattr(transport.time, "sleep", lambda _seconds: None)
        monkeypatch.setattr(mmd, "SLEEP", lambda _seconds: None)
        monkeypatch.setattr(census.api_keys, "checked_read", lambda _client, _name, _label: "a" * 32)
        monkeypatch.delenv(transport.APPROVED_HOSTS_VARIABLE, raising=False)
        monkeypatch.delenv(transport.CAPTURE_ROOT_VARIABLE, raising=False)
        return asked

    return serve


FILE_URL = "https://data.example.gov/file.json"
LIST = b'[{"fips": "1001"}]'


def file_download(folder: Path) -> None:
    result = transport.download(FILE_URL, folder, "file.json", "json", "data", transport.Limits(attempts=2))
    if not result.complete:
        raise ValueError(f"not complete: {result.failure}")


def keyed(name: str) -> Callable[[Path], Any]:
    module, plan, batch, _bodies = SHORT_CASES[name]
    return lambda folder: module.fetch(plan, batch, folder, True, CLIENT, sleep=lambda _seconds: None)


# Every reader of a publisher's body, with the bodies that it asks for: the keyed API transports, both MMD collectors and the file download.
READERS: dict[str, tuple[Callable[[Path], Any], list[bytes]]] = {
    **{name: (keyed(name), case[3]) for name, case in SHORT_CASES.items()},
    "mmd": (lambda folder: mmd.fetch(folder, "page", MMD_URL, True), [LIST]),
    "mmd_comparison": (lambda folder: compare_mmd_api.api_bytes(folder, 2020, MMD_URL, True), [LIST]),
    "file": (file_download, [LIST]),
}


def raw_reply(body: bytes, *lines: str, status: str = "200 OK") -> bytes:
    """A raw reply with the header LINES as they are given, each ended by CR LF."""
    return "".join(f"{line}\r\n" for line in (f"HTTP/1.1 {status}", "Content-Type: application/json", *lines, "")).encode("iso-8859-1") + body


def chunks(body: bytes) -> bytes:
    """BODY as one chunk and the end mark of a chunked transfer."""
    return b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body)


# Header lines that hide the length in the last of them from the header parser of Python.
HIDDEN_LENGTHS = {
    "line_that_is_no_header": ("Broken Header: test", "Content-Length: {0}"),
    "line_without_a_colon": ("Broken", "Content-Length: {0}"),
    "space_before_the_colon": ("Content-Length : {0}",),
    "folded_after_an_empty_value": ("X-Note: ", " Content-Length: {0}"),
    "second_carriage_return": ("X-Note: a\r", "Content-Length: {0}"),
    "line_break_character": ("X-Note: a\x0bContent-Length: {0}",),
}


@pytest.mark.parametrize("form", sorted(HIDDEN_LENGTHS))
@pytest.mark.parametrize("observed", [False, True], ids=["direct", "observed"])
@pytest.mark.parametrize("name", sorted(READERS))
def test_a_short_body_whose_length_the_header_parser_does_not_see_is_refused_once(
    raw_replies: Any, tmp_path: Path, name: str, observed: bool, form: str
) -> None:
    fetch, bodies = READERS[name]
    # The short body is whole JSON of the right type, so only its headers show that bytes are missing.
    lines = [line.format(len(bodies[0]) + 600) for line in HIDDEN_LENGTHS[form]]
    asked = raw_replies(*[raw_reply(bodies[0], *lines)] * 9)
    with capture_mode.observing(capture_mode.Observer(10**9)) if observed else nullcontext(), pytest.raises(ValueError) as refused:
        fetch(tmp_path)
    expected = "not complete: CaptureError" if name == "file" else "The reply has a status or header line that is not in the plain form of HTTP."
    check(str(refused.value) == expected, f"a fixed text: {refused.value}")
    check(len(asked) == 1, f"one request: {asked}")
    check(not [path for path in tmp_path.rglob("*") if path.is_file() and bodies[0] in path.read_bytes()], "no part of the body was saved")


@pytest.mark.parametrize("name", sorted(READERS))
def test_a_whole_reply_in_the_plain_form_is_read_whatever_its_headers_hold(raw_replies: Any, tmp_path: Path, name: str) -> None:
    fetch, bodies = READERS[name]
    lines = ("X-Empty:", "x-lower:no space", "X-Tab:\ta\tb ", 'Set-Cookie: a=1; b="2"', "Set-Cookie: c", "X-Latin: a\xe9 \xa0", "Content-Length: {0}")
    asked = raw_replies(*(raw_reply(body, *(line.format(len(body)) for line in lines)) for body in bodies))
    fetch(tmp_path)
    check(len(asked) == len(bodies), f"one request for each body: {asked}")


# RFC 9110, section 5.5: a field value holds visible characters, spaces, tabs and the bytes from 0x80 (obs-text). RFC 9112, section 4, gives a status phrase
# the same characters.
OBS_TEXT = bytes(range(0x80, 0x100)).decode("iso-8859-1")
CONTROL_CHARACTERS = [*map(chr, range(0x09)), *map(chr, range(0x0A, 0x20)), "\x7f"]


def test_a_reply_with_any_byte_from_0x80_in_a_header_value_or_its_status_phrase_is_read(raw_replies: Any, tmp_path: Path) -> None:
    wrong = []
    for number, character in enumerate(OBS_TEXT):
        raw_replies(raw_reply(LIST, f"X-Note: a{character}b", f"Content-Length: {len(LIST)}", status=f"200 O{character}K"))
        result = transport.download(FILE_URL, tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        if result.failure is not None:
            wrong.append((hex(ord(character)), result.failure))
    check(not wrong, f"{len(wrong)} bytes, the first: {wrong[:5]}")


@pytest.mark.parametrize("place", ["X-Note: a{}b", "200 O{}K"], ids=["header_value", "status_phrase"])
def test_a_reply_with_a_control_character_in_a_header_value_or_its_status_phrase_is_refused(raw_replies: Any, tmp_path: Path, place: str) -> None:
    wrong = []
    for number, character in enumerate(CONTROL_CHARACTERS):
        text = place.format(character)
        lines, status = ((text,), "200 OK") if text.startswith("X-Note") else ((), text)
        raw_replies(raw_reply(LIST, *lines, f"Content-Length: {len(LIST)}", status=status))
        result = transport.download(FILE_URL, tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        if result.failure != "CaptureError":
            wrong.append((hex(ord(character)), result.failure))
    check(not wrong, f"{len(wrong)} characters, the first: {wrong[:5]}")


CUT_HEADERS = {
    "after_a_line": b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n",
    "inside_a_line": b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConte",
}


@pytest.mark.parametrize("form", sorted(CUT_HEADERS))
@pytest.mark.parametrize("name", sorted(set(READERS) - {"mmd_comparison"}))
def test_a_reply_that_ends_inside_its_headers_is_tried_again(raw_replies: Any, tmp_path: Path, name: str, form: str) -> None:
    fetch, bodies = READERS[name]
    asked = raw_replies(*(reply for body in bodies for reply in (CUT_HEADERS[form], raw_reply(body, f"Content-Length: {len(body)}"))))
    fetch(tmp_path)
    check(len(asked) == 2 * len(bodies), f"one more try for each cut reply: {asked}")


@pytest.mark.parametrize("name", ["census", "census_tables", "hud", "mmd"])
def test_a_429_with_a_broken_header_line_still_stops_the_reader_as_a_rate_limit(raw_replies: Any, tmp_path: Path, name: str) -> None:
    asked = raw_replies(*[raw_reply(b"{}", "Retry-After: 120", "Broken Header: test", "Content-Length: 2", status="429 Too Many Requests")] * 9)
    with pytest.raises(rate_limit.RateLimited) as limited:
        READERS[name][0](tmp_path)
    check(limited.value.retry_after == "120" and len(asked) == 1, f"the pause of the publisher, after one request: {limited.value.retry_after} {asked}")


@pytest.mark.parametrize("name", ["bls", "census", "census_tables", "hud", "mmd"])
def test_a_server_failure_with_a_broken_header_line_is_tried_again_as_before(raw_replies: Any, tmp_path: Path, name: str) -> None:
    fetch, bodies = READERS[name]
    failure = raw_reply(b"{}", "Broken Header: test", "Content-Length: 2", status="503 Service Unavailable")
    asked = raw_replies(*(reply for body in bodies for reply in (failure, raw_reply(body, f"Content-Length: {len(body)}"))))
    fetch(tmp_path)
    check(len(asked) == 2 * len(bodies), f"one more try for each failure: {asked}")


def test_a_file_that_is_not_there_keeps_its_status_whatever_its_headers_are(raw_replies: Any, tmp_path: Path) -> None:
    asked = raw_replies(*[raw_reply(b"{}", "Broken Header: test", "Content-Length: 2", status="404 Not Found")] * 9)
    with pytest.raises(ValueError, match="^not complete: http_404$"):
        file_download(tmp_path)
    check(len(asked) == 1, f"one request: {asked}")


def test_a_redirect_of_a_file_download_with_a_broken_header_line_is_not_followed(raw_replies: Any, tmp_path: Path) -> None:
    moved = raw_reply(b"", "Location: https://data.example.gov/moved.json", "Broken Header: test", "Content-Length: 0", status="302 Found")
    asked = raw_replies(moved, raw_reply(LIST, f"Content-Length: {len(LIST)}"))
    with pytest.raises(ValueError, match="^not complete: CaptureError$"):
        file_download(tmp_path)
    check(len(asked) == 1, f"the second address was not asked: {asked}")


# Transfer codings that the HTTP code does not take off the body, or not all of them: it looks at the first field only.
UNREAD_CODINGS = {
    "chunked_twice_in_one_field": ("chunked, chunked",),
    "gzip_and_chunked_in_one_field": ("gzip, chunked",),
    "gzip_then_chunked": ("gzip", "chunked"),
    "chunked_then_gzip": ("chunked", "gzip"),
    "chunked_twice": ("chunked", "chunked"),
    "chunked_then_identity": ("chunked", "identity"),
    "identity_then_chunked": ("identity", "chunked"),
    "chunked_then_empty": ("chunked", ""),
    "empty": ("",),
}


@pytest.mark.parametrize("lengths", [(), ("Content-Length: 5",)], ids=["no_length", "length"])
@pytest.mark.parametrize("form", sorted(UNREAD_CODINGS))
def test_a_file_whose_transfer_coding_is_not_read_is_no_complete_file(raw_replies: Any, tmp_path: Path, form: str, lengths: tuple[str, ...]) -> None:
    """The HTTP code hands over what is left of such a body, so chunk sizes or coded bytes would be stored as the file."""
    raw_replies(raw_reply(chunks(b"id\n1\n"), *(f"Transfer-Encoding: {coding}" for coding in UNREAD_CODINGS[form]), *lengths))
    result = transport.download("https://data.example.gov/file.csv", tmp_path, "file.csv", "csv", "data", transport.Limits(attempts=1))
    check(not result.complete and result.failure == "content_length_mismatch", f"complete {result.complete}, failure {result.failure}")


@pytest.mark.parametrize("form", sorted(UNREAD_CODINGS))
@pytest.mark.parametrize("name", sorted(set(READERS) - {"file"}))
def test_an_api_reply_whose_transfer_coding_is_not_read_is_refused_once(raw_replies: Any, tmp_path: Path, name: str, form: str) -> None:
    fetch, bodies = READERS[name]
    codings = UNREAD_CODINGS[form]
    # The body that the HTTP code hands over is whole JSON of the right type, so only the header fields show that a coding is left.
    body = chunks(bodies[0]) if codings[0] == "chunked" else bodies[0]
    asked = raw_replies(*[raw_reply(body, *(f"Transfer-Encoding: {coding}" for coding in codings))] * 9)
    with pytest.raises(ValueError, match="^Reply names a transfer coding that is not read$"):
        fetch(tmp_path)
    check(len(asked) == 1, f"one request: {asked}")
    check(not [path for path in tmp_path.rglob("*") if path.is_file() and bodies[0] in path.read_bytes()], "no part of the body was saved")


TRANSFERS = [(), ("identity",), ("chunked",), ("chunked ",), ("gzip",), *UNREAD_CODINGS.values()]
LENGTHS = [(), ("{0}",), ("{0}", "{0}"), ("999",)]
# The plain right forms: each must be read.
RIGHT_FORMS = {*itertools.product(TRANSFERS[:2], LENGTHS[:3]), (("chunked",), ())}


@pytest.mark.parametrize("version", ["1.0", "1.1"])
def test_a_complete_file_never_holds_the_chunk_sizes_of_a_named_transfer_coding(raw_replies: Any, tmp_path: Path, version: str) -> None:
    """Every transfer form with every length form, over a body that is in chunks as often as the reply names them, and once for any other coding."""
    data, wrong, read = b"id\n1\n", [], set()
    for number, (transfer, lengths) in enumerate(itertools.product(TRANSFERS, LENGTHS)):
        body = data
        for _ in range(0 if transfer in TRANSFERS[:2] else max(1, ",".join(transfer).count("chunked"))):
            body = chunks(body)
        lines = [*(f"Transfer-Encoding: {coding}" for coding in transfer), *(f"Content-Length: {length.format(len(body))}" for length in lengths)]
        raw_replies(raw_reply(body, *lines).replace(b"HTTP/1.1", f"HTTP/{version}".encode(), 1))
        folder = tmp_path / str(number)
        result = transport.download("https://data.example.gov/file.csv", folder, "file.csv", "csv", "data", transport.Limits(attempts=1))
        if result.complete and (kept := result.path.read_bytes()) != data:
            wrong.append((transfer, lengths, kept))
        elif result.complete:
            read.add((transfer, lengths))
    check(not wrong, f"complete files that are not the data: {wrong}")
    check(read >= RIGHT_FORMS, f"right replies that were not read: {RIGHT_FORMS - read}")


@pytest.mark.parametrize("lines", [("Transfer-Encoding: chunked",), ("transfer-encoding:Chunked",), ("Transfer-Encoding: chunked", "Content-Length: 5")])
def test_a_chunked_file_is_read_without_its_chunk_sizes(raw_replies: Any, tmp_path: Path, lines: tuple[str, ...]) -> None:
    raw_replies(raw_reply(chunks(b"id\n1\n"), *lines))
    result = transport.download("https://data.example.gov/file.csv", tmp_path, "file.csv", "csv", "data", transport.Limits(attempts=1))
    check(result.complete and result.path.read_bytes() == b"id\n1\n", f"failure {result.failure}")


def test_a_file_that_names_the_identity_transfer_coding_is_complete(raw_replies: Any, tmp_path: Path) -> None:
    raw_replies(raw_reply(LIST, "Transfer-Encoding: identity", f"Content-Length: {len(LIST)}"))
    file_download(tmp_path)


# A deflated CSV with the column id and the rows 0 to 18. No byte of it is zero, so only the header fields show that it is no CSV.
DEFLATED_CSV = bytes.fromhex("789c0dc83b01c0201404b03d6a383e0ff0d3a5fe0db419f33e9ae8866929db71e5cf4897215396946c393ebcc20730")
ENCODED_FILES = {
    "identity_then_deflate": ("identity", "deflate"),
    "deflate_then_identity": ("deflate", "identity"),
    "identity_and_deflate_in_one_field": ("identity, deflate",),
    "identity_twice_then_a_list": ("identity", "identity", "identity, deflate"),
    "empty_then_deflate": ("", "deflate"),
    "deflate_then_empty": ("deflate", ""),
    "deflate": ("deflate",),
}


@pytest.mark.parametrize("form", sorted(ENCODED_FILES))
def test_a_file_that_names_a_content_encoding_in_any_field_is_no_complete_file(raw_replies: Any, tmp_path: Path, form: str) -> None:
    raw_replies(raw_reply(DEFLATED_CSV, *(f"Content-Encoding: {coding}" for coding in ENCODED_FILES[form]), f"Content-Length: {len(DEFLATED_CSV)}"))
    result = transport.download("https://data.example.gov/file.csv", tmp_path, "file.csv", "csv", "data", transport.Limits(attempts=1))
    check(not result.complete and result.failure == "encoded_response_requires_review", f"complete {result.complete}, failure {result.failure}")


@pytest.mark.parametrize("codings", [("GZIP",), ("identity", "GZIP")])
def test_a_compressed_page_whose_encoding_is_named_in_upper_case_is_no_complete_file(raw_replies: Any, tmp_path: Path, codings: tuple[str, ...]) -> None:
    body = gzip.compress(b"<html></html>", mtime=0)
    raw_replies(raw_reply(body, *(f"Content-Encoding: {coding}" for coding in codings), f"Content-Length: {len(body)}"))
    result = transport.download("https://data.example.gov/page.html", tmp_path, "page.html", "html", "methodology", transport.Limits(attempts=1))
    check(not result.complete and result.failure == "encoded_response_requires_review", f"complete {result.complete}, failure {result.failure}")


PLAIN_FILES = {
    "absent": (),
    "identity": ("identity",),
    "identity_in_mixed_case": ("Identity",),
    "identity_twice": ("identity", "identity"),
    "identity_twice_in_one_field": ("identity, identity",),
    "empty": ("",),
    "empty_then_identity": ("", "identity"),
}


@pytest.mark.parametrize("form", sorted(PLAIN_FILES))
def test_a_file_that_names_no_content_encoding_or_identity_only_is_complete(raw_replies: Any, tmp_path: Path, form: str) -> None:
    raw_replies(raw_reply(LIST, *(f"Content-Encoding: {coding}" for coding in PLAIN_FILES[form]), f"Content-Length: {len(LIST)}"))
    file_download(tmp_path)


PARTIAL_FILES = {
    "empty_then_range": ("", "bytes 0-4/7"),
    "range_then_empty": ("bytes 0-4/7", ""),
    "empty": ("",),
    "range": ("bytes 0-4/7",),
}


@pytest.mark.parametrize(("status", "form"), [*(("200 OK", form) for form in sorted(PARTIAL_FILES)), ("206 Partial Content", "none")])
def test_a_file_whose_reply_holds_any_content_range_is_no_complete_file(raw_replies: Any, tmp_path: Path, status: str, form: str) -> None:
    """The whole file has one more row, so only the range fields or the status show that the end is missing."""
    ranges = (f"Content-Range: {value}" for value in PARTIAL_FILES.get(form, ()))
    raw_replies(raw_reply(b"id\n1\n", *ranges, "Content-Length: 5", status=status))
    result = transport.download("https://data.example.gov/file.csv", tmp_path, "file.csv", "csv", "data", transport.Limits(attempts=1))
    check(result.failure == "partial_http_response" and result.partial and not result.complete, f"complete {result.complete}, failure {result.failure}")


@pytest.mark.parametrize("form", sorted(PARTIAL_FILES))
@pytest.mark.parametrize("name", sorted(set(READERS) - {"file"}))
def test_an_api_reply_that_holds_any_content_range_is_refused_once(raw_replies: Any, tmp_path: Path, name: str, form: str) -> None:
    """The body is whole JSON of the right type and as long as its length says, so only the range fields show that it is a part."""
    fetch, bodies = READERS[name]
    ranges = (f"Content-Range: {value}" for value in PARTIAL_FILES[form])
    asked = raw_replies(*[raw_reply(bodies[0], *ranges, f"Content-Length: {len(bodies[0])}")] * 9)
    with pytest.raises(ValueError, match="^Reply holds only a part of the data$"):
        fetch(tmp_path)
    check(len(asked) == 1, f"one request: {asked}")
    check(not [path for path in tmp_path.rglob("*") if path.is_file() and bodies[0] in path.read_bytes()], "no part of the body was saved")


def typed_reply(body: bytes, kinds: tuple[str, ...]) -> bytes:
    """A whole reply that names the media types KINDS, each in a field of its own."""
    reply = raw_reply(body, *(f"Content-Type: {kind}" for kind in kinds), f"Content-Length: {len(body)}")
    return reply.replace(b"Content-Type: application/json\r\n", b"", 1)


@pytest.mark.parametrize(
    ("kinds", "reason"),
    [
        (("text/html", "application/pdf"), "unexpected_media_type"),
        (("text/html; charset=utf-8", "application/pdf"), "unexpected_media_type"),
        (("application/pdf", "text/html"), "unexpected_media_type"),
        (("text/html",), "below_size_band"),
        (("text/html", "Text/HTML; charset=utf-8"), "below_size_band"),
        (('text/html; profile="a,b"',), "below_size_band"),
        (('text/html; profile="a\\",b"',), "below_size_band"),
        (('text/html; a="a\\""', 'application/pdf; b="b\\""'), "unexpected_media_type"),
        (("text/html; charset=utf-8, application/pdf",), "unexpected_media_type"),
        (('text/html; a="open', "application/pdf"), "unexpected_media_type"),
        (('text/html; a="b, application/pdf',), "unexpected_media_type"),
        (("text/html, text/html",), "unexpected_media_type"),
        (("text/html; charset=",), "unexpected_media_type"),
        (("text/html;",), "below_size_band"),
    ],
)
def test_a_page_is_accepted_only_when_all_its_media_types_are_the_expected_one(raw_replies: Any, tmp_path: Path, kinds: tuple[str, ...], reason: str) -> None:
    """The size is judged after the media type, so the short page shows which of the two refused it."""
    raw_replies(typed_reply(b"<html></html>", kinds))
    spec = {"url": "https://www.census.gov/county-changes.1970.html", "file_name": "county-changes.1970.html", "page": 1970}
    entry = county_changes.fetch_one(spec, tmp_path / "captures")
    check(entry["reason"] == reason, f"{entry['reason']}: {entry['media_type']}")


@pytest.mark.parametrize(
    ("kinds", "failure"),
    [
        (("text/csv", "text/html"), "unexpected_signed_response_media_type"),
        (("", "text/html"), "unexpected_signed_response_media_type"),
        (("text/html", "text/csv"), "unexpected_signed_response_media_type"),
        (("text/csv",), None),
        (("text/csv", "text/csv; charset=utf-8"), None),
        (('text/csv; a="a\\""', 'text/html; b="b\\""'), "unexpected_signed_response_media_type"),
        (('text/html; a="a\\""', 'text/csv; b="b\\""'), "unexpected_signed_response_media_type"),
        (("text/csv; charset=utf-8, text/html",), "unexpected_signed_response_media_type"),
        (('text/csv; a="open', "text/html"), "unexpected_signed_response_media_type"),
        (('text/csv; profile="a\\",b"',), None),
        (("text/csv, text/csv",), "unexpected_signed_response_media_type"),
        (("",), "unexpected_signed_response_media_type"),
        (("text/csv;", "text/csv; ; a=b"), None),
        ((), None),
    ],
)
def test_a_signed_file_is_complete_only_when_all_its_media_types_are_permitted(
    raw_replies: Any, tmp_path: Path, kinds: tuple[str, ...], failure: str | None
) -> None:
    moved = raw_reply(b"", f"Location: https://{transport.RELEASE_ASSET_HOST}/table.csv?sig=x", "Content-Length: 0", status="302 Found")
    raw_replies(moved, typed_reply(b"id\n1\n", kinds))
    result = transport.download(transport.RELEASE_DOWNLOAD_PREFIX + "v1/table.csv", tmp_path, "table.csv", "csv", "data", transport.Limits(attempts=1))
    check(result.failure == failure and result.resolved_url_redacted, f"failure {result.failure}, media type {result.media_type}")


TOKEN_CHARACTERS = set("!#$%&'*+-.^_`|~" + string.ascii_letters + string.digits)


def whole_media_type(field: str) -> str | None:
    """The media type of FIELD in lower case when the whole of it has the form of a media type with parameters (RFC 9110, sections 8.3 and 5.6.6), else
    None. It reads one character at a time and uses no pattern, so it shares nothing with the reader that it judges."""

    def after(at: int, characters: set[str]) -> int:
        while field[at : at + 1] in characters:
            at += 1
        return at

    slash = after(0, TOKEN_CHARACTERS)
    at = after(slash + 1, TOKEN_CHARACTERS)
    if slash == 0 or field[slash : slash + 1] != "/" or at == slash + 1:
        return None
    kind = field[:at].lower()
    while at < len(field):
        at = after(at, {" ", "\t"})
        if field[at : at + 1] != ";":
            return None
        at = after(at + 1, {" ", "\t"})
        value = after(at, TOKEN_CHARACTERS) + 1
        if value == at + 1:
            continue
        if field[value - 1 : value] != "=":
            return None
        if field[value : value + 1] != '"':
            if (at := after(value, TOKEN_CHARACTERS)) == value:
                return None
            continue
        at = value + 1
        while field[at : at + 1] not in {'"', ""}:
            at += 2 if field[at] == "\\" else 1
        if field[at : at + 1] != '"':
            return None
        at += 1
    return kind


RIGHT_TYPES = [
    "text/csv",
    "Text/CSV;charset=utf-8",
    'text/csv; a="b, text/html"',
    'text/csv; profile="a\\",b"',
    "text/csv; ; a=b;",
    "text/html; charset=utf-8",
    'application/pdf;a="\\\\"',
    "text/plain",
]
SIGNED_CSV_TYPES = {"text/csv", "application/csv", "text/plain", "application/octet-stream", "binary/octet-stream"}


def cut_doubled_and_joined(fields: list[str]) -> list[str]:
    """Each field cut at every position from both ends, each with one of its quotation marks doubled, and each two joined by each separator."""
    cut = {part for field in fields for at in range(len(field) + 1) for part in (field[:at], field[at:])}
    doubled = {field[:at] + '"' + field[at:] for field in fields for at, mark in enumerate(field) if mark == '"'}
    joined = {between.join(pair) for pair in itertools.product(fields, repeat=2) for between in (",", ", ", ";", "; ", " ", "")}
    return sorted(cut | doubled | joined)


def test_a_signed_file_is_complete_only_when_its_whole_media_type_field_names_a_permitted_type(raw_replies: Any, tmp_path: Path) -> None:
    """No accepted field names a type that the whole field does not have: a field that only starts like a permitted type is refused."""
    moved = raw_reply(b"", f"Location: https://{transport.RELEASE_ASSET_HOST}/table.csv?sig=x", "Content-Length: 0", status="302 Found")
    fields = cut_doubled_and_joined(RIGHT_TYPES)
    wrong, complete = [], 0
    for number, field in enumerate(fields):
        raw_replies(moved, typed_reply(b"id\n1\n", (field,)))
        folder = tmp_path / str(number)
        result = transport.download(transport.RELEASE_DOWNLOAD_PREFIX + "v1/table.csv", folder, "table.csv", "csv", "data", transport.Limits(attempts=1))
        permitted = whole_media_type(field.strip(" \t")) in SIGNED_CSV_TYPES
        complete += result.complete
        if result.failure != (None if permitted else "unexpected_signed_response_media_type"):
            wrong.append((field, result.failure, result.media_type))
    check(not wrong, f"{len(wrong)} of {len(fields)} fields, the first: {wrong[:5]}")
    check(len(fields) > 500 and 5 <= complete < 40, f"{len(fields)} fields, {complete} complete files")


COMMENT_PAGE = b"<!-- error -->\n<html>Service unavailable</html>\n"
COMMENT_PAGES = {
    "signed_with_an_open_quotation": (True, "csv", 'text/csv; a="b, text/html', COMMENT_PAGE, "unexpected_signed_response_media_type"),
    "signed_csv": (True, "csv", "text/csv", COMMENT_PAGE, "html_instead_of_data"),
    "csv": (False, "csv", "text/csv", COMMENT_PAGE, "html_instead_of_data"),
    "txt": (False, "txt", "text/plain", COMMENT_PAGE, "html_instead_of_data"),
    "txt_with_a_comment_after_its_start": (False, "txt", "text/plain", b"notes <!-- kept -->\n", None),
    "csv_with_a_comment_in_a_cell": (False, "csv", "text/csv", b"id,note\n1,<!-- kept -->\n", None),
    "csv_with_a_comment_in_its_first_cell": (False, "csv", "text/csv", b"<!-- note -->,count\nalpha,2\n", None),
    "signed_csv_with_a_comment_in_its_first_cell": (True, "csv", "text/csv", b"<!-- note -->,count\nalpha,2\n", None),
    "csv_with_a_page_start_after_its_first_cell": (False, "csv", "text/csv", b"<!-- note -->,count\n<html>,2\n", None),
    "txt_with_a_page_start_inside_its_comment": (False, "txt", "text/plain", b"<!-- <html> -->\nnotes\n", None),
    "txt_with_a_comment_that_does_not_end": (False, "txt", "text/plain", b"<!-- notes\n<html>\n", None),
    "doctype_after_two_comments": (False, "csv", "text/csv", b"\xef\xbb\xbf <!-- a -->\r\n<!--b--><!DOCTYPE HTML>\n<p>error</p>", "html_instead_of_data"),
    "page_after_a_long_comment": (False, "csv", "text/csv", b"<!-- " + b"error " * 5000 + b"-->\n<html>Service unavailable</html>\n", "html_instead_of_data"),
}


@pytest.mark.parametrize("form", sorted(COMMENT_PAGES))
def test_a_page_that_starts_with_a_comment_is_no_complete_data_file(raw_replies: Any, tmp_path: Path, form: str) -> None:
    signed, kind, media, body, failure = COMMENT_PAGES[form]
    moved = raw_reply(b"", f"Location: https://{transport.RELEASE_ASSET_HOST}/table.{kind}?sig=x", "Content-Length: 0", status="302 Found")
    raw_replies(*[moved] * signed, typed_reply(body, (media,)))
    address = transport.RELEASE_DOWNLOAD_PREFIX + f"v1/table.{kind}" if signed else f"https://data.example.gov/table.{kind}"
    result = transport.download(address, tmp_path, f"table.{kind}", kind, "data", transport.Limits(attempts=1))
    check((result.failure, result.complete) == (failure, failure is None), f"failure {result.failure}, media type {result.media_type}")


# The rows for HTML of the table in section 7.1 of the MIME Sniffing standard of WHATWG, by their notes and without the row for a comment: a name in any
# case, then a tag-terminating byte. Whitespace bytes before the name are ignored. Section 3 of that standard names the bytes of both kinds.
PAGE_TAGS = ["!DOCTYPE HTML", "HTML", "HEAD", "SCRIPT", "IFRAME", "H1", "DIV", "FONT", "TABLE", "A", "STYLE", "TITLE", "B", "BODY", "BR", "P"]
WHITESPACE_BYTES = [b"\t", b"\n", b"\x0c", b"\r", b" "]
TAG_TERMINATING_BYTES = [b" ", b">"]
EVERY_BYTE = [bytes([value]) for value in range(1, 256)]


def spellings(tag: str) -> list[bytes]:
    """TAG in upper case, in lower case and with every second letter in lower case."""
    return [tag.encode(), tag.lower().encode(), "".join(letter.lower() if at % 2 else letter for at, letter in enumerate(tag)).encode()]


def page_failures(raw_replies: Any, folder: Path, starts: list[bytes]) -> dict[bytes, str | None]:
    """The failure of the download of a CSV file that begins with each of STARTS and goes on as a table."""
    failures = {}
    for number, start in enumerate(starts):
        raw_replies(typed_reply(start + b",count\nalpha,2\n", ("text/csv",)))
        result = transport.download("https://data.example.gov/table.csv", folder / str(number), "table.csv", "csv", "data", transport.Limits(attempts=1))
        failures[start] = result.failure
    return failures


def check_pages(raw_replies: Any, folder: Path, pages: list[bytes], files: list[bytes]) -> None:
    failures = page_failures(raw_replies, folder, [*pages, *files])
    stored = [start for start in pages if failures[start] != "html_instead_of_data"]
    refused = [(start, failures[start]) for start in files if failures[start] is not None]
    check(not stored and not refused, f"{len(stored)} pages were stored, the first: {stored[:5]}; {len(refused)} files were refused, the first: {refused[:5]}")


def test_each_tag_of_the_table_starts_a_page_in_any_case_before_each_tag_terminating_byte(raw_replies: Any, tmp_path: Path) -> None:
    pages = [b"<" + name + end for tag in PAGE_TAGS for name in spellings(tag) for end in TAG_TERMINATING_BYTES]
    check_pages(raw_replies, tmp_path, pages, [])
    check(len(pages) == 16 * 3 * 2, f"{len(pages)} starts")


def test_a_name_starts_a_page_only_before_a_tag_terminating_byte(raw_replies: Any, tmp_path: Path) -> None:
    """Every byte but NUL after ``<html``, and for every name of the table the bytes that end a name in HTML but not in the table, a letter and a comma."""
    after_html = {b"<html" + byte: byte in TAG_TERMINATING_BYTES for byte in EVERY_BYTE}
    files = [b"<" + tag.lower().encode() + byte for tag in PAGE_TAGS for byte in (b"\t", b"\n", b"\x0c", b"\r", b"/", b"x", b",", b"")]
    files += [b"<header_id>", b"<htmlx", b"<bodyshop>", b"<!-- note --><header_id>", b"<!--note--><htmlx", b"<h2>", b"<p1>", b"<html", b"< html>", b"<\nhtml>"]
    check_pages(raw_replies, tmp_path, [start for start, page in after_html.items() if page], [start for start, page in after_html.items() if not page] + files)


def test_only_the_whitespace_bytes_of_the_table_and_whole_comments_may_stand_before_the_tag(raw_replies: Any, tmp_path: Path) -> None:
    blanks = [*WHITESPACE_BYTES, b"".join(WHITESPACE_BYTES), b"\xef\xbb\xbf", b"\xef\xbb\xbf \x0c"]
    # A comment ends as the HTML standard reads it (sections 13.2.5.43 to 13.2.5.52): at once in the two short forms, else at the next of the two end marks.
    comments = [
        b"<!-- a -->",
        b"<!---->",
        b"<!-->",
        b"<!--->",
        b"<!--a--!>",
        b"<!----!>",
        b"<!--a--->",
        b"<!--<!-->",
        b"<!--a>b-->",
        b"<!--a--!-->",
        b"<!---!>-->",
    ]
    pages = [blank + b"<html>" for blank in blanks]
    pages += [comment + b"<html>" for comment in comments]
    pages += [first + blank + second + blank + b"<HTML " for first, second in zip(comments, comments[1:], strict=False) for blank in blanks[:6]]
    files = [byte + b"<html>" for byte in EVERY_BYTE if byte not in {*WHITESPACE_BYTES, b"<", b"{", b"[", b"\xef", b"\xbb", b"\xbf"}]
    files += [comment for comment in comments]
    files += [comment + b"x<html>" for comment in comments]
    files += [b"<!--a--\n><html>", b"<!--a-- ><html>", b"<!--a-!><html>", b"<!---!><html>", b"<!-- <html> -->", b"<!-- a", b"<! --a--><html>", b"<!-a--><html>"]
    files += [b"<!-- a -->,<!-- b --><html>", b"<!-->,--><html>", b"<!--a--!>,--><html>"]
    check_pages(raw_replies, tmp_path, pages, files)


def test_a_doctype_starts_a_page_only_when_it_names_html_after_one_or_more_blanks(raw_replies: Any, tmp_path: Path) -> None:
    """The table has one space between the two words. Here one or more whitespace bytes of the table may stand there, and nothing else."""
    between = [*WHITESPACE_BYTES, b"  ", b"\t\t", b" \t\r\n\x0c "]
    pages = [b"<!--one-->\n<!DOCTYPE\thtml><html><body>Maintenance</body></html>", b"<!--one-->\n<!DOCTYPE  html><html><body>Maintenance</body></html>"]
    pages += [
        b"<!" + word + blank + name + end for word, name in ((b"DOCTYPE", b"html"), (b"doctype", b"HTML")) for blank in between for end in TAG_TERMINATING_BYTES
    ]
    files = [b"<!DOCTYPE" + byte + b"html>" for byte in EVERY_BYTE if byte not in WHITESPACE_BYTES]
    files += [
        b"<!DOCTYPEhtml>",
        b"<!DOCTYPE>",
        b"<!DOCTYPE >",
        b"<!DOCTYPE svg>",
        b'<!DOCTYPE note SYSTEM "note.dtd">',
        b"<!DOCTYPE htmlx>",
        b"<!DOCTYPE html5 >",
    ]
    files += [
        b"<!DOCTYPE xhtml>",
        b"<!DOCTYPE svg html>",
        b"<!DOCTYPE html\n>",
        b"<!DOCTYPE html\tPUBLIC>",
        b"<!DOCTYP html>",
        b"<DOCTYPE html>",
        b"<!DOCTYPE <html>",
    ]
    check_pages(raw_replies, tmp_path, pages, files)


@pytest.mark.parametrize("name", sorted(set(READERS) - {"file"}))
def test_an_api_reply_is_judged_by_its_body_whatever_its_media_type_field_holds(raw_replies: Any, tmp_path: Path, name: str) -> None:
    """Each API reader looks for the word JSON in the media type fields only to stop early; a page that passes this look is refused by the parser."""
    fetch, bodies = READERS[name]
    replies = [*bodies[:-1], COMMENT_PAGE]
    asked = raw_replies(*(typed_reply(body, ('text/html; a="application/json',)) for body in replies), *[b""] * 9)
    with pytest.raises(ValueError) as refused:
        fetch(tmp_path)
    by_parser = (
        isinstance(refused.value, json.JSONDecodeError) or "invalid JSON" in str(refused.value) or str(refused.value) == "Invalid or oversized MMD response"
    )
    check(by_parser, f"the parser: {refused.value!r}")
    check(len(asked) == len(replies), f"one request for each body: {asked}")
    check(not [path for path in tmp_path.rglob("*") if path.is_file() and COMMENT_PAGE in path.read_bytes()], "the page was not saved")


MOVED = "https://data.example.gov/moved.json"
OTHER = "https://data.example.gov/other.json"
# The failure of each reply: none when the address is followed, ``CaptureError`` when its Location is refused, and its own status when it names no Location.
# RFC 9110 has no field URI, so a reply is never followed to the address of one, and a field URI changes nothing beside a Location.
REDIRECTS = {
    "two_addresses": (("Location: " + MOVED, "Location: " + OTHER), "CaptureError"),
    "empty_then_an_address": (("Location: ", "Location: " + MOVED), "CaptureError"),
    "no_field": ((), "http_302"),
    "only_the_old_field": (("URI: " + MOVED,), "http_302"),
    "two_addresses_in_the_old_field": (("URI: " + MOVED, "URI: " + OTHER), "http_302"),
    "another_address_in_the_old_field": (("Location: " + MOVED, "URI: " + OTHER), None),
    "the_old_field_first": (("URI: " + OTHER, "Location: " + MOVED), None),
    "no_address_in_the_old_field": (("URI: <" + OTHER + ">; vary=type", "Location: " + MOVED), None),
    "one_address": (("Location: " + MOVED,), None),
    "one_address_twice": (("Location: " + MOVED, "location:" + MOVED), None),
    "space_after_the_address": (("Location: " + MOVED + " ",), "CaptureError"),
    "space_after_one_of_two_equal_addresses": (("Location: " + MOVED, "Location: " + MOVED + " "), "CaptureError"),
    "path_only": (("Location: /moved.json",), None),
    "two_addresses_in_one_field": (("Location: " + MOVED + ", " + OTHER,), "CaptureError"),
    "space_in_the_address": (("Location: https://data.example.gov/mo ved.json",), "CaptureError"),
    "tab_in_the_address": (("Location: https://data.example.gov/mo\tved.json",), "CaptureError"),
    "letter_outside_ascii": (("Location: https://data.example.gov/mov\xe9d.json",), "CaptureError"),
    "quotation_marks": (('Location: "' + MOVED + '"',), "CaptureError"),
    "half_an_escape": (("Location: https://data.example.gov/moved%2.json",), "CaptureError"),
}


@pytest.mark.parametrize("form", sorted(REDIRECTS))
def test_a_redirect_is_followed_only_to_the_one_whole_address_that_its_location_names(raw_replies: Any, tmp_path: Path, form: str) -> None:
    lines, failure = REDIRECTS[form]
    asked = raw_replies(raw_reply(b"", *lines, "Content-Length: 0", status="302 Found"), raw_reply(LIST, f"Content-Length: {len(LIST)}"))
    result = transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.Limits(attempts=1))
    check(len(asked) == 1 + (failure is None), f"requests {asked}")
    resolved = {None: MOVED, "http_302": FILE_URL, "CaptureError": None}[failure]
    check((result.failure, result.resolved_url) == (failure, resolved), f"{result.failure} {result.resolved_url}")


SITE = "https://data.example.gov"
# Every example of RFC 3986, sections 5.4.1 and 5.4.2, as the text gives it for the base http://a/b/c/d;p?q. The last one is read strictly.
RFC_3986_BASE = "http://a/b/c/d;p?q"
RFC_3986_EXAMPLES = {
    **{"g:h": "g:h", "g": "http://a/b/c/g", "./g": "http://a/b/c/g", "g/": "http://a/b/c/g/", "/g": "http://a/g", "//g": "http://g"},
    **{"?y": "http://a/b/c/d;p?y", "g?y": "http://a/b/c/g?y", "#s": "http://a/b/c/d;p?q#s", "g#s": "http://a/b/c/g#s", "g?y#s": "http://a/b/c/g?y#s"},
    **{";x": "http://a/b/c/;x", "g;x": "http://a/b/c/g;x", "g;x?y#s": "http://a/b/c/g;x?y#s", "": "http://a/b/c/d;p?q", ".": "http://a/b/c/"},
    **{"./": "http://a/b/c/", "..": "http://a/b/", "../": "http://a/b/", "../g": "http://a/b/g", "../..": "http://a/", "../../": "http://a/"},
    **{"../../g": "http://a/g", "../../../g": "http://a/g", "../../../../g": "http://a/g", "/./g": "http://a/g", "/../g": "http://a/g"},
    **{"g.": "http://a/b/c/g.", ".g": "http://a/b/c/.g", "g..": "http://a/b/c/g..", "..g": "http://a/b/c/..g", "./../g": "http://a/b/g"},
    **{"./g/.": "http://a/b/c/g/", "g/./h": "http://a/b/c/g/h", "g/../h": "http://a/b/c/h", "g;x=1/./y": "http://a/b/c/g;x=1/y"},
    **{"g;x=1/../y": "http://a/b/c/y", "g?y/./x": "http://a/b/c/g?y/./x", "g?y/../x": "http://a/b/c/g?y/../x", "g#s/./x": "http://a/b/c/g#s/./x"},
    **{"g#s/../x": "http://a/b/c/g#s/../x", "http:g": "http:g"},
}


def test_the_followed_address_is_the_target_of_every_example_of_the_standard() -> None:
    wrong = {reference: found for reference, target in RFC_3986_EXAMPLES.items() if (found := transport.address_from(RFC_3986_BASE, reference)) != target}
    check(not wrong and len(RFC_3986_EXAMPLES) == 42, f"{len(wrong)} of {len(RFC_3986_EXAMPLES)} examples: {wrong}")


def redirect_forms(reference: str) -> list[str]:
    """REFERENCE as it is, and with its path below the folder of the base after a host and after a scheme and a host. Section 5.2.2 gives these forms the
    same path and query when the path of REFERENCE is not empty, because section 5.2.3 merges a relative path with that folder."""
    if re.match("[^/?#]*:|//|[?#]|$", reference):
        return [reference]
    path = reference if reference.startswith("/") else "/b/c/" + reference
    return [reference, "//data.example.gov" + path, SITE + path]


# Addresses that ``urljoin`` or the old method of ``urllib`` changes, the two that kept their dot segments, and a query of the CMS data service, which has
# brackets that the standard does not allow there. Each with the path and query that RFC 3986 gives it for the base /b/c/d;p?q.
KEPT = {
    "g//h": "/b/c/g//h",
    "/g;": "/g;",
    "/g?": "/g?",
    "./1:g": "/b/c/1:g",
    "/1:g": "/1:g",
    "g%20h": "/b/c/g%20h",
    "g;x?y": "/b/c/g;x?y",
    "/a/..//v": "//v",
    "//data.example.gov/g//h;?": "/g//h;?",
    "//data.example.gov//r": "//r",
    "//data.example.gov/a/./b": "/a/b",
    "//data.example.gov": "/",
    "//data.example.gov?g": "/?g",
    SITE + "/g;?": "/g;?",
    SITE + "?g": "/?g",
    SITE + "/r/../v?": "/v?",
    SITE + "/a/../z?q[0]=%23": "/z?q[0]=%23",
    SITE.upper() + "/A/./B": "/A/B",
    "/v#": "/v",
    "/api/1/datastore/query?conditions[0][property]=year&limit=5": "/api/1/datastore/query?conditions[0][property]=year&limit=5",
}


def test_a_redirect_is_followed_to_the_target_that_the_standard_gives_it_in_every_form(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A target that stays on the site and names no place inside a page is asked, with its path and query as the standard gives them. Every other target
    is refused."""
    sent: list[bytes] = []
    monkeypatch.setattr(ReplySocket, "sendall", lambda _self, data: sent.append(data))
    expected = {form: target.removeprefix("http://a") for reference, target in RFC_3986_EXAMPLES.items() for form in redirect_forms(reference)} | KEPT
    wrong = []
    for number, (address, target) in enumerate(expected.items()):
        sent.clear()
        raw_replies(raw_reply(b"", f"Location: {address}", "Content-Length: 0", status="302 Found"), raw_reply(LIST, f"Content-Length: {len(LIST)}"))
        result = transport.download(SITE + "/b/c/d;p?q", tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        asked = [data.split(b" ")[1].decode() for data in sent if data.startswith(b"GET ")]
        followed = target.startswith("/") and "#" not in target
        if (result.failure, asked) != ((None, ["/b/c/d;p?q", target]) if followed else ("CaptureError", ["/b/c/d;p?q"])):
            wrong.append((address, result.failure, asked))
    check(not wrong and len(expected) == 42 + 2 * 36 + len(KEPT), f"{len(wrong)} of {len(expected)} addresses, the first: {wrong[:5]}")


# RFC 3986, section 5.2.3: a relative path after a base with a host and an empty path starts at the root. Section 5.2.2: an empty path keeps that of the base.
OTHER_BASES = [
    (SITE, "g", ["/", "/g"]),
    (SITE, "./", ["/", "/"]),
    (SITE, "../g?y", ["/", "/g?y"]),
    (SITE + "/", "g", ["/", "/g"]),
    (SITE + "/b/c/", "g", ["/b/c/", "/b/c/g"]),
    (SITE + "?q", "g", ["/?q", "/g"]),
    (SITE + "?q", "", ["/?q", "/?q"]),
    (SITE + "?q", "?y", ["/?q", "/?y"]),
    (SITE + "/b/./c/../d", "", ["/b/./c/../d", "/b/./c/../d"]),
    (SITE + "/b/./c/../d", "g", ["/b/./c/../d", "/b/g"]),
]


@pytest.mark.parametrize(("source", "address", "targets"), OTHER_BASES)
def test_a_redirect_is_resolved_against_the_address_that_was_asked(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str, address: str, targets: list[str]
) -> None:
    sent: list[bytes] = []
    monkeypatch.setattr(ReplySocket, "sendall", lambda _self, data: sent.append(data))
    raw_replies(raw_reply(b"", f"Location: {address}", "Content-Length: 0", status="302 Found"), raw_reply(LIST, f"Content-Length: {len(LIST)}"))
    result = transport.download(source, tmp_path, "file.json", "json", "data", transport.Limits(attempts=1))
    asked = [data.split(b" ")[1].decode() for data in sent if data.startswith(b"GET ")]
    check((result.failure, asked) == (None, targets), f"failure {result.failure}, asked {asked}")


def target_by_the_text(base: str, reference: str) -> str:
    """The target of REFERENCE for BASE, word for word by RFC 3986: the pattern of appendix B, the strict transformation of section 5.2.2, the merge of
    section 5.2.3, the two buffers of section 5.2.4 and the recomposition of section 5.3. It shares nothing with the code that it judges."""

    def parse(text: str) -> tuple[str | None, str | None, str, str | None, str | None]:
        found = re.findall(r"^(([^:/?#]+):)?(//([^/?#]*))?([^?#]*)(\?([^#]*))?(#(.*))?", text, re.DOTALL)[0]
        return (found[1] if found[0] else None, found[3] if found[2] else None, found[4], found[6] if found[5] else None, found[8] if found[7] else None)

    def remove_dot_segments(buffer: str) -> str:
        output = ""
        while buffer:
            if buffer.startswith(("../", "./")):
                buffer = buffer.partition("/")[2]
            elif buffer.startswith("/./") or buffer == "/.":
                buffer = "/" + buffer[3:]
            elif buffer.startswith("/../") or buffer == "/..":
                buffer, output = "/" + buffer[4:], output[: max(output.rfind("/"), 0)]
            elif buffer in {".", ".."}:
                buffer = ""
            else:
                end = buffer.find("/", 1) if "/" in buffer[1:] else len(buffer)
                buffer, output = buffer[end:], output + buffer[:end]
        return output

    base_scheme, base_authority, base_path, base_query, _ = parse(base)
    scheme, authority, path, query, fragment = parse(reference)
    if scheme is not None:
        path = remove_dot_segments(path)
    else:
        if authority is not None:
            path = remove_dot_segments(path)
        else:
            if path == "":
                path = base_path
                if query is None:
                    query = base_query
            elif path.startswith("/"):
                path = remove_dot_segments(path)
            elif base_authority is not None and base_path == "":
                path = remove_dot_segments("/" + path)
            else:
                path = remove_dot_segments(base_path[: base_path.rfind("/") + 1] + path)
            authority = base_authority
        scheme = base_scheme
    result = ""
    if scheme is not None:
        result += scheme + ":"
    if authority is not None:
        result += "//" + authority
    result += path
    if query is not None:
        result += "?" + query
    if fragment is not None:
        result += "#" + fragment
    return result


def test_the_followed_address_is_the_target_of_the_standard_for_every_path_of_a_few_segments() -> None:
    """A base with and without a host, a path and a query, and references of every form whose path has up to three segments, each of them empty, a dot
    segment or a name. A download never has a base without a host, so only this direct look reaches the steps of the standard for a path without a slash
    at its start."""
    bases = [RFC_3986_BASE, "http://a", "http://a/", "http://a?q", "http://a/b//c/./d/", "x:b/c", "x:b", "x:"]
    paths = [
        lead + "/".join(names) for size in range(4) for names in itertools.product(["", ".", "..", "g", ".g", "g..", "g;x"], repeat=size) for lead in ("", "/")
    ]
    references = [start + path + end for start in ("", "//h", "s://h", "s:") for path in paths for end in ("", "?", "?y/../x", "#s/./x")]
    misread = {reference: target for reference, target in RFC_3986_EXAMPLES.items() if target_by_the_text(RFC_3986_BASE, reference) != target}
    check(not misread and target_by_the_text("x:b", "../g?y") == "x:g?y", f"the steps of the standard give its own examples: {misread}")
    wrong = [(base, reference) for base in bases for reference in references if transport.address_from(base, reference) != target_by_the_text(base, reference)]
    check(not wrong and len(references) > 10_000, f"{len(wrong)} of {len(bases) * len(references)} addresses, the first: {wrong[:5]}")


NO_ADDRESSES = [
    *("/bad[path", "/bad]", "1:bad", "a:b", "/a ", "/a\t", "/a%2", "/a%zz", "/a\\b", "/a|b", "/a?b^c", "/a#b#c", "/a#b[c", "///x", "//", "//?x"),
    *(
        "https:",
        "https:x",
        "https:/x",
        "https://",
        "https:///x",
        "https://[bad/x",
        "https://[::1]/x",
        "https://data.example.gov]/x",
        SITE.replace("//", "//user@") + "/x",
    ),
    *(f"https://{host}/x" for host in ("@data.example.gov", "data.example.gov:x", "data.example.gov:443:443", "data%2.example.gov")),
]
# A port is digits (RFC 3986, section 3.2.3) and a TCP port is at most 65535. A text of more than five digits is refused, also when it names such a port.
PORTS = {"": True, "0": True, "443": True, "0443": True, "8443": True, "65535": True, "65536": False, "99999": False, "000443": False, "9" * 4400: False}
PORT_ROUTES = {
    "same_host": (FILE_URL, "data.example.gov"),
    "release": (transport.RELEASE_DOWNLOAD_PREFIX + "v1/file.json", transport.RELEASE_ASSET_HOST),
    "unsigned": ("https://data.chhs.ca.gov/file.json", "s3.amazonaws.com"),
}


@pytest.mark.parametrize("route", sorted(PORT_ROUTES))
@pytest.mark.parametrize("form", ["https://{0}:{1}/x", "//{0}:{1}/x", "//{0}:{1}", "//{0}:{1}?x"])
def test_a_redirect_to_a_port_that_is_none_is_refused_with_the_address(raw_replies: Any, tmp_path: Path, route: str, form: str) -> None:
    """No port ends a download with an error of another kind, on any redirect route. Another port than 443 is followed on the same host only."""
    source, host = PORT_ROUTES[route]
    wrong = []
    for number, (port, right) in enumerate(PORTS.items()):
        moved = raw_reply(b"", "Location: " + form.format(host, port), "Content-Length: 0", status="302 Found")
        asked = raw_replies(moved, raw_reply(LIST, f"Content-Length: {len(LIST)}"))
        result = transport.download(source, tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        followed = right and (route == "same_host" or (route == "release" and port in {"", "443", "0443"}))
        if (len(asked), result.failure == "CaptureError") != ((2, False) if followed else (1, True)):
            wrong.append((port[:9], result.failure, len(asked)))
    check(not wrong, f"{len(wrong)} ports, the first: {wrong[:5]}")


# The seconds that a signed address lives: 1 to 5 digits of ASCII, from 1 to 86400 (a day). The last three texts pass ``str.isdigit``.
EXPIRIES = {"1": True, "60": True, "00060": True, "86400": True, "0": False, "86401": False, "99999": False, "000060": False, "": False}
EXPIRIES |= {"-1": False, "1.5": False, "6_0": False, "60%20": False, "60%0A": False, "9" * 4400: False, "%C2%B2": False, "%D9%A6%D9%A0": False}


def test_a_signed_address_is_followed_only_with_a_plain_expiry(raw_replies: Any, tmp_path: Path) -> None:
    wrong = []
    for number, (expiry, right) in enumerate(EXPIRIES.items()):
        query = SIGNED_QUERY.replace("X-Amz-Expires=60&", f"X-Amz-Expires={expiry}&")
        moved = raw_reply(b"", f"Location: {transport.SIGNED_REDIRECT_ROUTES[SIGNED_SOURCE]}{query}", "Content-Length: 0", status="302 Found")
        asked = raw_replies(moved, typed_reply(LIST, ("application/octet-stream",)))
        result = transport.download(SIGNED_SOURCE, tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        if (len(asked), result.failure) != ((2, None) if right else (1, "CaptureError")):
            wrong.append((expiry[:9], result.failure, len(asked)))
    check(not wrong, f"{len(wrong)} expiries, the first: {wrong[:5]}")


# The file name that a reply gives, and the one that is recorded. The parser of the standard library raises a ValueError for the damaged ones: a number of more
# digits than Python converts, a character set with a zero byte in its name, and the two character sets that refuse to replace a wrong byte.
FILE_NAMES = {
    "none": (None, "file.json"),
    "plain": ('attachment; filename="table.csv"', "table.csv"),
    "encoded": ("attachment; filename*=UTF-8''t%C3%A9.csv", "t\xe9.csv"),
    "unknown_character_set": ("attachment; filename*=none''table.csv", "table.csv"),
    "most_digits": (f"attachment; filename*{'9' * 4300}=table.csv", "table.csv"),
    "too_many_digits": (f"attachment; filename*{'9' * 4400}=table.csv", "file.json"),
    "too_many_digits_beside_a_name": (f"attachment; filename=table.csv; note*{'9' * 4400}=x", "file.json"),
    "zero_byte": ("attachment; filename*=%00''table.csv", "file.json"),
    "idna": ("attachment; filename*=idna''table.csv", "file.json"),
    "undefined": ("attachment; filename*=undefined''table.csv", "file.json"),
}


@pytest.mark.parametrize("form", sorted(FILE_NAMES))
def test_a_file_is_kept_with_the_name_of_its_address_when_the_name_in_the_reply_is_damaged(raw_replies: Any, tmp_path: Path, form: str) -> None:
    field, name = FILE_NAMES[form]
    raw_replies(raw_reply(LIST, *([f"Content-Disposition: {field}"] if field else []), f"Content-Length: {len(LIST)}"))
    result = transport.download(FILE_URL, tmp_path, "stored.json", "json", "data", transport.Limits(attempts=1))
    check((result.failure, result.original_file_name) == (None, name), f"failure {result.failure}, name {result.original_file_name!r}")
    recorded = json.loads((tmp_path / "attempt_01" / "transport.json").read_bytes())
    check(result.path.read_bytes() == LIST and recorded["original_file_name"] == name, f"recorded {recorded['original_file_name']!r}")


@pytest.mark.parametrize("address", NO_ADDRESSES)
def test_a_redirect_to_a_text_that_is_no_whole_address_is_not_followed(raw_replies: Any, tmp_path: Path, address: str) -> None:
    asked = raw_replies(raw_reply(b"", f"Location: {address}", "Content-Length: 0", status="302 Found"), raw_reply(LIST, f"Content-Length: {len(LIST)}"))
    result = transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.Limits(attempts=1))
    check((result.failure, len(asked)) == ("CaptureError", 1), f"failure {result.failure}, requests {asked}")


def test_each_part_of_a_redirect_holds_only_its_own_characters(raw_replies: Any, tmp_path: Path) -> None:
    """Every character of a header line at one place of the first part of a relative path, of a later part and of a query. The two marks that end a part are
    left out: ``?`` starts a query, and ``#`` names a place inside a page, which no download follows."""
    plain = set(string.ascii_letters + string.digits + "-._~" + "!$&'()*+,;=" + "@/")
    places = {"a{}zz": plain, "/a{}zz": plain | {":"}, "/a?b{}zz": plain | set(":?[]")}
    wrong = []
    for number, (place, character) in enumerate(itertools.product(places, ["\t", *map(chr, range(0x20, 0x7F)), "\xe9"])):
        address = place.format(character)
        if character == "#" or (character == "?" and "?" not in place):
            continue
        asked = raw_replies(raw_reply(b"", f"Location: {address}", "Content-Length: 0", status="302 Found"), raw_reply(LIST, f"Content-Length: {len(LIST)}"))
        result = transport.download(FILE_URL, tmp_path / str(number), "file.json", "json", "data", transport.Limits(attempts=1))
        expected = (2, f"{SITE}/{address.removeprefix('/')}") if character in places[place] else (1, None)
        if (len(asked), result.resolved_url) != expected:
            wrong.append((address, len(asked), result.resolved_url))
    check(not wrong, f"{len(wrong)} addresses, the first: {wrong[:5]}")


def test_redirects_that_go_round_end_the_download(raw_replies: Any, tmp_path: Path) -> None:
    asked = raw_replies(*[raw_reply(b"", "Location: /file.json", "Content-Length: 0", status="302 Found")] * 20)
    result = transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.Limits(attempts=1))
    check((result.failure, len(asked)) == ("http_302", 5), f"failure {result.failure}, {len(asked)} requests")


def stopped_after(seconds: float, call: Callable[[], Any]) -> float:
    """The processor time of CALL, or SECONDS when it is stopped there. A pattern that tries a text again and again can be stopped only by a signal."""

    def stop(_number: int, _frame: Any) -> None:
        raise TimeoutError

    before, started = signal.signal(signal.SIGVTALRM, stop), time.process_time()
    signal.setitimer(signal.ITIMER_VIRTUAL, seconds)
    try:
        call()
    except TimeoutError:
        return seconds
    finally:
        signal.setitimer(signal.ITIMER_VIRTUAL, 0)
        signal.signal(signal.SIGVTALRM, before)
    return time.process_time() - started


def fields_of(name: str, text: str) -> SimpleNamespace:
    reply = Message()
    reply[name] = text
    return SimpleNamespace(headers=reply)


def redirected(text: str) -> None:
    handler = transport.ReviewedRedirects({"data.example.gov"})
    reply = SimpleNamespace(headers=fields_of("Location", text).headers, read=lambda: b"", close=lambda: None)
    handler.parent = cast(Any, SimpleNamespace(open=lambda _request, timeout: None))
    request = transport.HttpsRequest(SITE + "/a/b?c")
    request.timeout = 1
    handler.follow(request, reply, 302, "Found", reply.headers)


def county_page(text: str) -> None:
    items = [f"<li>{county_change_pages.NARRATIVE_CREATED} {text}</li>"]
    county_change_pages.bytes_problem(run_county_changes_e2e.page_html(1980, [(run_county_changes_e2e.SUMMARY, items)], 0), 1980, None)


def payload(folder: Path) -> Callable[[str], None]:
    def look(text: str) -> None:
        (folder / "start").write_text(text, encoding="latin-1")
        transport.inspect_payload(folder / "start", "csv", "data")

    return look


# Every reader of a text from the network that uses a pattern, with a start and a repeated part for each repeat of the pattern, and the ends that make it fail.
REPEATED: dict[str, tuple[Callable[[Path], Callable[[str], Any]], tuple[str, ...], tuple[tuple[str, str], ...]]] = {
    "media_type": (
        lambda _folder: lambda text: transport.media_types(fields_of("Content-Type", text)),
        ("@", '"', ";a", ""),
        (
            *(
                ("", "a"),
                ("text/", "a"),
                ("text/csv", " "),
                ("text/csv;", " "),
                ("text/csv;", "\t"),
                ("text/csv", ";"),
                ("text/csv", "; "),
                ("text/csv", " ;\t"),
            ),
            *(("text/csv;", "a"), ("text/csv;a=", "a"), ("text/csv", ";a=b"), ("text/csv", ' ; a="b"'), ('text/csv;a="', "b"), ('text/csv;a="', '\\"')),
            *(('text/csv;a="', "\\\\"), ("text/csv", ';a="b";;')),
        ),
    ),
    "address": (
        lambda _folder: redirected,
        ("\\", ":", "%", ""),
        (
            *(("", "a"), ("", "+"), ("", "/a"), ("", "a/"), ("", "%41"), ("/", "a"), ("/", "/"), ("/", "%41"), ("", "../"), ("", "./"), ("", "a/../")),
            *(("/", "../"), ("/", "./"), ("/", "a/../"), ("/a", "/.."), ("//data.example.gov/", "../"), (SITE, "/a/.."), (SITE + "/", "./")),
            *(
                ("//", "a"),
                ("//", "%41"),
                ("//a:", "1"),
                ("https://", "a"),
                ("https://data.example.gov/", "a:"),
                ("?", "a"),
                ("?", "?"),
                ("?", "[]"),
                ("#", "a"),
            ),
        ),
    ),
    "length": (
        lambda _folder: lambda text: redownload_controls.declared_length(fields_of("Content-Length", text)),
        ("x", ""),
        (("", "0"), ("", "1"), ("", "1,"), ("", " "), ("0", " 0")),
    ),
    "wait": (
        lambda _folder: lambda text: rate_limit.retry_after(fields_of("Retry-After", text)),
        ("x", ""),
        (("", "1"), ("", " "), ("Fri, 13 Nov 2026 ", "1"), ("", "Fri, ")),
    ),
    "page_start": (
        payload,
        ("<", "x", ""),
        (
            *((("", " "), ("", "<!---->"), ("", "<!-- a --> "), ("<!--", "-"), ("<!--", "<!--"), ("", "<!-->"), ("<!--", "a"), ("", "\x0c"))),
            *((("", "<!--->"), ("", "<!--a--!>"), ("<!--", "--!"), ("<!--", "-- >"), ("<!doctype", " "), ("<!doctype", "\t\x0c"), ("<!doctype ", "html"))),
        ),
    ),
    "county_page": (lambda _folder: county_page, ("(", "", " (02-070)"), (("", "A"), ("", "Aa "), ("", "a"), ("A", " "), ("", "A (02-070)"))),
}


@pytest.mark.parametrize("name", sorted(REPEATED))
def test_the_time_to_read_a_hostile_text_grows_with_its_length_only(tmp_path: Path, name: str) -> None:
    """The same number of characters is read as many short texts and as one long text. A pattern that tries a text twice needs far more for the long one."""
    reader, ends, parts = REPEATED[name]
    read, slow = reader(tmp_path), []

    def spent(size: int, start: str, part: str, end: str) -> float:
        text = (start + part * (size // len(part)))[:size] + end

        def every() -> None:
            for _ in range(60_000 // size):
                with suppress(ValueError):
                    read(text)

        return min(stopped_after(0.5, every) for _ in range(2))

    for (start, part), end in itertools.product(parts, ends):
        times = [spent(size, start, part, end) for size in (100, 1_000, 60_000)]
        if max(times[1:]) > 5 * times[0] + 0.005 or times[2] > 5 * times[1] + 0.005:
            slow.append((start, part, end, [round(value, 4) for value in times]))
        if len(slow) == 3:
            break
    check(not slow, f"at least {len(slow)} hostile texts: {slow}")


@pytest.mark.parametrize("size", [24, 25_000])
def test_a_reply_with_a_hostile_media_type_is_refused_at_once(raw_replies: Any, tmp_path: Path, size: int) -> None:
    moved = raw_reply(b"", f"Location: https://{transport.RELEASE_ASSET_HOST}/table.csv?sig=x", "Content-Length: 0", status="302 Found")
    raw_replies(moved, typed_reply(b"id\n1\n", ("text/csv" + "; " * size + "@",)))
    results: list[transport.Download] = []

    def fetch() -> None:
        source = transport.RELEASE_DOWNLOAD_PREFIX + "v1/table.csv"
        results.append(transport.download(source, tmp_path, "table.csv", "csv", "data", transport.Limits(attempts=1)))

    spent = stopped_after(2, fetch)
    failures = [result.failure for result in results]
    check(spent < 2 and failures == ["unexpected_signed_response_media_type"], f"failures {failures} after {spent} seconds of the processor")


@pytest.mark.parametrize("window", [15, 31, -15], ids=["zlib", "gzip", "raw_deflate"])
@pytest.mark.parametrize("name", sorted(set(READERS) - {"file"}))
def test_a_compressed_api_reply_is_refused_by_the_parser_once_and_never_saved(raw_replies: Any, tmp_path: Path, name: str, window: int) -> None:
    """Each API reader parses the bytes as they came before it saves them, so a compressed body is refused also when no header field names it."""
    fetch, bodies = READERS[name]
    # The last body is the compressed one, so the bodies before it show that the reader reads and saves plain replies.
    replies = [*bodies[:-1], zlib.compress(bodies[-1], wbits=window)]
    asked = raw_replies(*(raw_reply(body, f"Content-Length: {len(body)}") for body in replies), *[b""] * 9)
    with pytest.raises(ValueError) as refused:
        fetch(tmp_path)
    check(isinstance(refused.value, UnicodeDecodeError | json.JSONDecodeError) or "invalid JSON" in str(refused.value), f"the parser: {refused.value!r}")
    check(len(asked) == len(replies), f"one request for each body: {asked}")
    kept = [path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()]
    check(not [body for body in kept if replies[-1] in body or replies[-1].hex().encode() in body], "no compressed body was saved")


@pytest.mark.parametrize(
    ("lines", "reviewed"),
    [
        (("Location: {0}", "X-Note: a"), 1),
        (("Location: {0}", "Broken Header: test"), 0),
        (("Location: {0}", "Location: https://data.example.gov/other.xlsx"), 0),
        (("Location: {0}", "Location: {0}"), 1),
        (("Location: {1}",), 0),
    ],
)
def test_the_redirect_review_reads_one_whole_location_from_plain_headers_only(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, lines: tuple[str, ...], reviewed: int
) -> None:
    source, target = next(iter(transport.SIGNED_REDIRECT_ROUTES.items()))
    monkeypatch.setattr(transport, "SIGNED_REDIRECT_ROUTES", dict(transport.SIGNED_REDIRECT_ROUTES))
    address = f"{target}?signature=x"
    with_a_tab = address.replace("/resources/", "/\tresources/")
    asked = raw_replies(raw_reply(b"", *(line.format(address, with_a_tab) for line in lines), "Content-Length: 0", status="302 Found"))
    candidates, output = tmp_path / "candidates.json", tmp_path / "output.json"
    candidates.write_text(json.dumps({"candidates": [{"url": source, "evidence": {}}]}))
    monkeypatch.setattr(sys, "argv", ["history_redirects", "--candidates", str(candidates), "--output", str(output)])
    history_redirects.main()
    check(asked == ["data.chhs.ca.gov"], f"the request goes through the connection of the transport: {asked}")
    check(len(json.loads(output.read_text())["candidates"]) == reviewed, output.read_text())


ODD_WAITS = {"superscript": "²", "too_many_digits_for_python": "9" * 5000, "eleven_digits": "0" * 10 + "1", "sign": "+1", "word": "soon"}


@pytest.mark.parametrize("form", sorted(ODD_WAITS))
def test_an_odd_wait_time_ends_a_download_with_its_status_and_no_more_tries(raw_replies: Any, tmp_path: Path, form: str) -> None:
    asked = raw_replies(*[raw_reply(b"", f"Retry-After: {ODD_WAITS[form]}", "Content-Length: 0", status="503 Service Unavailable")] * 9)
    result = transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.Limits(attempts=2))
    check(result.failure == "http_503" and len(asked) == 1, f"failure {result.failure}, requests {asked}")


@pytest.mark.parametrize(
    ("waits", "waited"),
    [
        (("1", "3600"), []),
        (("3600", "1"), []),
        (("7", "Fri, 13 Nov 2099 13:00:00 GMT"), []),
        (("7", "7"), [7]),
        (("1", "7"), [7]),
        (("7", "1"), [7]),
        (("7", ""), [7]),
        (("soon", "7"), [7]),
        (("7", "soon"), [7]),
        (("7", "13 Nov 2099 13:00:00 GMT"), [7]),
        (("7",), [7]),
    ],
)
def test_a_download_is_tried_again_after_the_longest_wait_only_when_it_is_short(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, waits: tuple[str, ...], waited: list[int]
) -> None:
    asked = raw_replies(*[raw_reply(b"", *(f"Retry-After: {wait}" for wait in waits), "Content-Length: 0", status="503 Service Unavailable")] * 9)
    slept: list[float] = []
    monkeypatch.setattr(transport.time, "sleep", slept.append)
    result = transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.Limits(attempts=2))
    check(result.failure == "http_503" and len(asked) == 1 + len(waited), f"failure {result.failure}, requests {asked}")
    check(slept == waited, f"the waits between the tries: {slept}")


NOON = datetime(2026, 11, 13, 12, tzinfo=UTC)
AT_NOON = SimpleNamespace(now=lambda _zone: NOON)
ONE_O_CLOCK, TWO_O_CLOCK = "Fri, 13 Nov 2026 13:00:00 GMT", "Fri, 13 Nov 2026 14:00:00 GMT"
COOLDOWNS = {
    "equal_seconds": (("7200", "7200"), 7200),
    "short_then_long": (("60", "7200"), 7200),
    "long_then_short": (("7200", "60"), 7200),
    "empty_then_seconds": (("", "7200"), 7200),
    "early_then_late_date": ((ONE_O_CLOCK, TWO_O_CLOCK), 7200),
    "equal_dates": ((TWO_O_CLOCK, TWO_O_CLOCK), 7200),
    "seconds_then_date": (("60", TWO_O_CLOCK), 7200),
    "date_then_seconds": ((ONE_O_CLOCK, "7200"), 7200),
    "word_then_seconds": (("SOON", "7200"), 7200),
    "small_word_then_seconds": (("soon", "7200"), 7200),
    "seconds_then_small_word": (("7200", "soon"), 7200),
    "seconds_then_two_dates": (("7200", ONE_O_CLOCK, TWO_O_CLOCK), 7200),
    "two_dates_then_seconds": ((TWO_O_CLOCK, ONE_O_CLOCK, "60"), 7200),
    "long_text_then_seconds": (("x" * 500, "7200"), 7200),
    "seconds_and_a_word_in_one_field": (("60, soon",), 3600),
    "seconds": (("60",), 60),
    "date": ((TWO_O_CLOCK,), 7200),
    "date_within_the_hour": (("Fri, 13 Nov 2026 12:10:00 GMT",), 600),
    "date_without_its_day": (("13 Nov 2026 14:00:00 GMT",), 3600),
    "date_of_another_day_name": (("Mon, 13 Nov 2026 14:00:00 GMT",), 3600),
    "date_in_another_zone": (("Fri, 13 Nov 2026 13:10:00 +0100",), 3600),
    "date_and_seconds_in_one_field": ((TWO_O_CLOCK + " 60",), 3600),
    "odd_date_then_seconds": (("Fri, 13 Nov 2026 16:00:00 +0000", "60"), 60),
}


@pytest.mark.parametrize("form", sorted(COOLDOWNS))
@pytest.mark.parametrize("name", ["census", "census_tables", "hud", "mmd", "file"])
def test_a_rate_limit_keeps_the_longest_wait_that_any_field_names(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str, form: str
) -> None:
    monkeypatch.setattr(rate_limit, "datetime", AT_NOON, raising=False)
    waits, seconds = COOLDOWNS[form]
    raw_replies(raw_reply(b"{}", *(f"Retry-After: {wait}" for wait in waits), "Content-Length: 2", status="429 Too Many Requests"))
    with pytest.raises(rate_limit.RateLimited) as limited:
        if name == "file":
            transport.download(FILE_URL, tmp_path, "file.json", "json", "data", transport.StopAtRateLimit(attempts=1))
        READERS[name][0](tmp_path)
    kept = limited.value.retry_after
    check(source_cooldown.retry_after_seconds(kept, NOON)[0] == seconds, f"{kept}: {source_cooldown.retry_after_seconds(kept, NOON)}")


# Retry-After fields with the seconds that each names at noon, or None for a field that cannot be read.
WAIT_FIELDS = {
    "60": 60,
    "7200": 7200,
    ONE_O_CLOCK: 3600,
    "Fri, 13 Nov 2026 16:00:00 GMT": 14400,
    "Fri, 13 Nov 2026 11:00:00 GMT": 0,
    "soon": None,
    "": None,
    "60, 7200": None,
    "9" * 65: None,
    "Fri, 13 Nov 2026" + " " * 60 + "16:00:00 GMT": None,
    "Fri, 13 Nov 2026 16:00:00 +0000": None,
    "13 Nov 2026 16:00:00 GMT": None,
    TWO_O_CLOCK + " 60": None,
}


def test_the_wait_is_the_longest_that_any_field_names_in_every_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every choice of up to three fields in every order: a field that cannot be read hides no other, and no further field makes the wait shorter."""
    monkeypatch.setattr(rate_limit, "datetime", AT_NOON, raising=False)
    wrong = []
    for size in range(4):
        for fields in itertools.product(WAIT_FIELDS, repeat=size):
            reply = Message()
            for field in fields:
                reply["Retry-After"] = field
            kept = rate_limit.from_response(SimpleNamespace(headers=reply)).retry_after
            longest = max((seconds for field in fields if (seconds := WAIT_FIELDS[field]) is not None), default=source_cooldown.DEFAULT_SECONDS)
            if source_cooldown.retry_after_seconds(kept, NOON)[0] != longest or (kept is not None and kept not in fields):
                wrong.append((fields, kept))
    check(not wrong, f"{len(wrong)} choices of fields, the first: {wrong[:3]}")


WAITS = {
    "plain": (("120",), 120),
    "over_a_day": (("9999999999",), 86400),
    "empty": (("",), 0),
    "equal": (("120", "120"), 120),
    "short_then_long": (("60", "120"), 120),
    "small_word_then_seconds": (("soon", "120"), 120),
    "seconds_then_date": (("60", TWO_O_CLOCK), 7200),
    "date": ((TWO_O_CLOCK,), 7200),
    "date_in_another_zone": (("Fri, 13 Nov 2026 15:00:00 +0100",), 0),
    **{form: ((value,), 0) for form, value in ODD_WAITS.items()},
}


@pytest.mark.parametrize("form", sorted(WAITS))
def test_the_pause_of_a_redownload_names_the_longest_wait_and_none_for_an_odd_one(
    raw_replies: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, form: str
) -> None:
    monkeypatch.setattr(rate_limit, "datetime", AT_NOON, raising=False)
    monkeypatch.setattr(redownload_controls, "datetime", AT_NOON)
    waits, seconds = WAITS[form]
    asked = raw_replies(*[raw_reply(b"{}", *(f"Retry-After: {wait}" for wait in waits), "Content-Length: 2", status="429 Too Many Requests")] * 9)
    boundary = redownload_controls.Boundary(tmp_path, tmp_path, "unit", 10**6)
    with redownload_controls.active(boundary), pytest.raises(redownload_controls.Pause, match=f"^publisher_rate_limit; retry_after_seconds={seconds}$"):
        file_download(tmp_path / "file")
    check(len(asked) == 1, f"one request: {asked}")


# The calls that return one header field, or all fields of a name joined to one text.
FIELD_READS = {"get", "__getitem__", "getheader", "get_content_type", "get_content_maintype", "get_content_charset", "get_filename", "get_param", "get_params"}


def single_field_reads(source: str) -> Counter[tuple[str, str]]:
    """How often each function of SOURCE reads a header of a reply by one field or by one joined text. A read of a request that it made itself is left out.

    Not seen: a reply or its headers under a name that another function or an attribute gave them, a copy such as ``dict(response.headers)``, a loop over
    all fields, and the choice of one entry of ``header_values``.
    """
    found: Counter[tuple[str, str]] = Counter()

    def visit(scope: ast.AST, name: str, requests: set[str], headers: set[str]) -> None:
        own, inner, left = [], [], list(ast.iter_child_nodes(scope))
        while left:
            node = left.pop()
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                inner.append(node)
            else:
                own.append(node)
                left.extend(ast.iter_child_nodes(node))
        bound: dict[str, list[ast.expr | None]] = {}
        for node in own:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, ast.AnnAssign | ast.NamedExpr) else []
            for target in targets:
                if isinstance(target, ast.Name):
                    bound.setdefault(target.id, []).append(getattr(node, "value", None))
        parameters = {node.arg: ast.unparse(node.annotation) if node.annotation else "" for node in own if isinstance(node, ast.arg)}
        made = {key for key, values in bound.items() if all(isinstance(value, ast.Call) and ast.unparse(value.func).endswith("Request") for value in values)}
        requests = (requests - bound.keys() - parameters.keys()) | made | {key for key, kind in parameters.items() if kind.endswith("Request")}

        def holds_fields(node: ast.AST | None) -> bool:
            match node:
                case ast.Attribute(value=owner, attr="headers" | "msg") | ast.Call(func=ast.Attribute(value=owner, attr="info")):
                    return not (isinstance(owner, ast.Name) and owner.id in requests)
                case ast.Call(func=ast.Name(id="getattr"), args=[owner, ast.Constant(value="headers"), *_]):
                    return not (isinstance(owner, ast.Name) and owner.id in requests)
                case ast.Call(func=ast.Name(id="headers_of") | ast.Attribute(attr="headers_of")):
                    return True
                case ast.Name(id=key):
                    return key in headers
            return False

        headers = (headers - bound.keys() - parameters.keys()) | ({"headers"} & parameters.keys())
        headers |= {key for key, values in bound.items() if any(holds_fields(value) for value in values)}
        for node in own:
            match node:
                case ast.Call(func=ast.Attribute(value=owner, attr=read), args=fields) if read in FIELD_READS and (read == "getheader" or holds_fields(owner)):
                    pass
                case ast.Subscript(value=owner, slice=field, ctx=ast.Load()) if holds_fields(owner):
                    fields = [field]
                case _:
                    continue
            field = fields[0] if fields else ast.Constant(value=read)
            found[name, str(field.value) if isinstance(field, ast.Constant) else ast.unparse(field)] += 1
        for node in inner:
            visit(node, f"{name}.{node.name}".lstrip("."), requests, headers)

    visit(ast.parse(source), "", set(), set())
    return found


READ_SAMPLES = {
    "one_line": ('def f(reply):\n    return reply.headers.get("Content-Range")', {("f", "Content-Range"): 1}),
    "over_several_lines": ('def f(reply):\n    return reply.headers.get(\n        "Content-Range"\n    )', {("f", "Content-Range"): 1}),
    "twice": ('def f(reply):\n    if reply.headers.get("A"):\n        return reply.headers["A"]', {("f", "A"): 2}),
    "in_a_method": ('class C:\n    def f(self, reply):\n        return reply.info().get("A")', {("C.f", "A"): 1}),
    "joined_text": ('def f(reply):\n    return reply.getheader("A", "")', {("f", "A"): 1}),
    "other_name": ('def f(reply):\n    fields = reply.headers\n    return fields.get("A")', {("f", "A"): 1}),
    "index_of_another_name": ('def f(reply):\n    fields = reply.headers\n    return fields["Content-Range"]', {("f", "Content-Range"): 1}),
    "index_of_a_parameter": ('def f(headers):\n    return headers["Location"]', {("f", "Location"): 1}),
    "index_of_an_own_table": ('def f(reply):\n    fields = {"A": 1}\n    fields["B"] = 2\n    return fields["A"]', {}),
    "name_of_a_field": ("def f(reply, field):\n    return getattr(reply, 'headers', {}).get(field)", {("f", "field"): 1}),
    "parser_of_the_first_field": ("def f(reply):\n    return reply.headers.get_content_type()", {("f", "get_content_type"): 1}),
    "header_set_of_the_helper": ('def f(reply):\n    fields = rate_limit.headers_of(reply)\n    return fields.get("A")', {("f", "A"): 1}),
    "own_request": ('def f(url):\n    outgoing = HttpsRequest(url)\n    return outgoing.headers.get("Accept")', {}),
    "request_of_a_caller": ('def f(outgoing: urllib.request.Request):\n    return outgoing.headers.get("Accept")', {}),
    "reply_under_the_name_of_a_request": ('def f(url):\n    item = Request(url)\n    item = send(item)\n    return item.headers.get("A")', {("f", "A"): 1}),
    "all_fields": ('def f(reply):\n    return header_values(reply, "a"), reply.headers.get_all("A"), {}.get("A")', {}),
}


@pytest.mark.parametrize("form", sorted(READ_SAMPLES))
def test_the_check_of_header_reads_sees_each_form(form: str) -> None:
    source, reads = READ_SAMPLES[form]
    check(single_field_reads(source) == reads, f"{single_field_reads(source)}")


# Each place that may read a header so, with the number of its reads: the file download only records the media type and the file name that they give, and each
# API reader looks for JSON in the joined media types before its parser decides.
ALLOWED_READS = {
    ("transport.py", "download", "Content-Type"): 1,
    ("transport.py", "download", "Content-Disposition"): 1,
    ("bls_api_transport.py", "request_live", "Content-Type"): 1,
    ("census_acs_api_transport.py", "request_json", "Content-Type"): 1,
    ("census_acs_tables_transport.py", "bounded_get", "Content-Type"): 1,
    ("collect_mmd_api.py", "request_once", "Content-Type"): 1,
    ("compare_mmd_api.py", "api_bytes", "Content-Type"): 1,
    ("hud_api_transport.py", "request_live", "Content-Type"): 1,
}


def test_no_program_decides_from_one_field_of_a_reply() -> None:
    folder = Path(transport.__file__).parent
    found: dict[tuple[str, str, str], int] = {}
    for path in folder.rglob("*.py"):
        name = path.relative_to(folder).as_posix()
        if not name.startswith("tests/") and not path.name.startswith("run_"):
            found |= {(name, *place): count for place, count in single_field_reads(path.read_text(encoding="utf-8")).items()}
    differing = {place: found.get(place, 0) for place in found.keys() | ALLOWED_READS.keys() if found.get(place) != ALLOWED_READS.get(place)}
    check(not differing, f"read each field with redownload_controls.header_values, or name the place as allowed: {differing}")
