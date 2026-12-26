"""The page worker of scripts/lakehouse/glossary_reread.py over a stand-in network, for tests/test_glossary_reread.py.

It runs the worker's real entry point. Two outside things are stand-ins: the HTTPS connection, which answers with the raw reply that ``web.json`` in the working
folder holds for the address, and the PDF reader, whose behavior the body of the PDF names. Each address asked for is added to ``asked.txt`` with the seconds
it was given, and each worker adds its process ID to ``workers.txt``.
"""

from __future__ import annotations

import base64
import io
import json
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

from scripts.acquisition import transport
from scripts.lakehouse import glossary_reread

PDF_TEXT = "ZQI_PCT\nPercent of the bene\ufb01ciaries\n"
BUSY_SECONDS = 12.0


class Stream(io.BytesIO):
    """The bytes of a reply. A read that begins after its headers first waits ``wait`` seconds, as a slow host does."""

    def __init__(self, reply: bytes, wait: float) -> None:
        super().__init__(reply)
        self.wait = wait

    def read(self, size: int | None = -1) -> bytes:
        time.sleep(self.wait)
        return super().read(size)


class Connection:
    """What ``http.client`` needs of a socket."""

    def __init__(self, stream: Stream) -> None:
        self.stream = stream

    def makefile(self, _mode: str) -> Stream:
        return self.stream


class StandInHttps(urllib.request.HTTPSHandler):
    """Answer a request with the stored reply, read by the same HTTP code as a real one."""

    def https_open(self, req: Any) -> Any:
        with Path("asked.txt").open("a", encoding="utf-8") as asked:
            asked.write(f"{req.full_url} {req.timeout}\n")
        stored = json.loads(Path("web.json").read_text(encoding="utf-8"))[req.full_url]
        connection: Any = Connection(Stream(base64.b64decode(stored["reply"]), stored["wait"]))
        response: Any = transport.PlainResponse(connection, method="GET")
        response.begin()
        response.url, response.msg = req.full_url, response.reason
        return response


def read_pdf(body: bytes) -> str:
    if body.startswith(b"%PDF-busy"):
        end = time.monotonic() + BUSY_SECONDS
        while time.monotonic() < end:
            pass
    if body.startswith(b"%PDF-broken"):
        sys.stderr.write("Wording of the page\n")
        raise ValueError("Wording of the page")
    if body.startswith(b"%PDF-noisy"):
        sys.stdout.write("Wording of the page\n")
    if body.startswith(b"%PDF-crash"):
        os._exit(9)
    return PDF_TEXT


if __name__ == "__main__":
    with Path("workers.txt").open("a", encoding="utf-8") as workers:
        workers.write(f"{os.getpid()}\n")
    sys.exit(glossary_reread.main(sys.argv[1:], https=StandInHttps(), read_pdf=read_pdf))
