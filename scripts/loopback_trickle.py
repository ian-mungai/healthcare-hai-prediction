"""Loopback HTTP servers for the cases that need a real exchange: one that answers a byte at a time and one that sends each answer in a chosen shape.

A peer that keeps sending a few bytes inside every read timeout defeats a socket timeout, so a case that needs it must use a real HTTP exchange and not a
stand-in that sleeps exactly the read timeout. ``trickling_server`` listens on 127.0.0.1 only, sends ``pad`` space bytes at ``interval`` seconds each
and then ``body``, with a Content-Length that names all of them, so a client that reads the whole body waits ``pad * interval`` seconds. Leading spaces are
valid JSON.

``shaping_server`` answers each request with the status and the body that a function gives, in one of these shapes. The filler is spaces after the body, which
are valid JSON, so a reader that does not count its bytes takes a part for the whole.

- ``whole``: the body with its Content-Length.
- ``pieces``: the same, sent in three parts with a pause between them.
- ``no_length``: no Content-Length; the end of the connection ends the body.
- ``at_the_limit`` and ``over_the_limit``: filled up to ``limit`` bytes or to one byte more.
- ``dropped_late``: the Content-Length counts one byte of filler that is never sent, so the text that arrives is complete JSON.
- ``dropped_early``: the same Content-Length, and nothing of the body.
"""

from __future__ import annotations

import contextlib
import http.client
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


@dataclass
class Trickle:
    """The server: its base URL, an event set when a request arrives and the count of requests answered."""

    url: str
    started: threading.Event = field(default_factory=threading.Event)
    stop: threading.Event = field(default_factory=threading.Event)
    requests: list[str] = field(default_factory=list)


@contextlib.contextmanager
def trickling_server(body: bytes, *, pad: int, interval: float) -> Iterator[Trickle]:
    """Serve ``body`` after ``pad`` bytes sent ``interval`` seconds apart; the server is stopped and joined on exit."""
    holder: list[Trickle] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            state = holder[0]
            state.requests.append(self.path)
            state.started.set()
            self.send_response(200)
            self.send_header("Content-Length", str(pad + len(body)))
            self.end_headers()
            try:
                for _ in range(pad):
                    if state.stop.wait(interval):
                        return
                    self.wfile.write(b" ")
                    self.wfile.flush()
                self.wfile.write(body)
                self.wfile.flush()
            except OSError:
                return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    state = Trickle(f"http://127.0.0.1:{server.server_address[1]}")
    holder.append(state)
    serving = threading.Thread(target=server.serve_forever, name="loopback-trickle", daemon=True)
    serving.start()
    try:
        yield state
    finally:
        state.stop.set()
        server.shutdown()
        server.server_close()
        serving.join(timeout=5)


PAUSE_SECONDS = 0.02
FORWARD_SECONDS = 10


def forwarded(port: int) -> Callable[[str, str, Mapping[str, str], bytes | None], tuple[int, bytes]]:
    """The answers of another loopback server, for ``shaping_server`` in front of a stand-in that is a server itself."""

    def answer(method: str, path: str, headers: Mapping[str, str], body: bytes | None) -> tuple[int, bytes]:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=FORWARD_SECONDS)
        try:
            connection.request(method, path, body, {name: value for name, value in headers.items() if name.lower() in ("authorization", "content-type")})
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    return answer


@contextlib.contextmanager
def shaping_server(
    answer: Callable[[str, str, Mapping[str, str], bytes | None], tuple[int, bytes]], shape: str, limit: int = 0, part: str = ""
) -> Iterator[str]:
    """Serve ``answer(method, path, headers, body)`` in ``shape`` for each request whose ``<method> <path>`` holds ``part`` and whole for the others. Yields the
    base URL; the server is stopped and joined on exit."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def reply(self) -> None:
            size = int(self.headers.get("Content-Length") or 0)
            status, body = answer(self.command, self.path, dict(self.headers.items()), self.rfile.read(size) if size else None)
            form = shape if part in f"{self.command} {self.path}" else "whole"
            if form in ("at_the_limit", "over_the_limit"):
                body = body.ljust(limit + (form == "over_the_limit"))
            self.send_response(status)
            if form != "no_length":
                self.send_header("Content-Length", str(len(body) + form.startswith("dropped")))
            self.end_headers()
            third = len(body) // 3 + 1
            parts = [body[:third], body[third : 2 * third], body[2 * third :]] if form == "pieces" else [] if form == "dropped_early" else [body]
            try:
                for index, piece in enumerate(parts):
                    if index:
                        time.sleep(PAUSE_SECONDS)
                    self.wfile.write(piece)
                    self.wfile.flush()
            except OSError:
                return

    for method in ("GET", "POST", "PATCH", "DELETE"):
        setattr(Handler, f"do_{method}", Handler.reply)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    serving = threading.Thread(target=server.serve_forever, name="loopback-shapes", daemon=True)
    serving.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        serving.join(timeout=5)
