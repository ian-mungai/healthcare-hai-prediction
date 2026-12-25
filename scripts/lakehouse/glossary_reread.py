"""Read every publisher page the glossary cites again and report each record whose quote or source name is no longer on its page.

    PYTHONPATH=.review_dependencies .venv/bin/python -m scripts.lakehouse.glossary_reread --output data/local_keep/<folder>/glossary_reread.json

Run it by hand from the repository root, after a change to config/lakehouse/glossary.json and when the glossary is reviewed. It is not part of a commit hook or
of CI: the offline check (scripts/quality/layer_glossary.py) reads no page. The PDF reader, pypdf, is in the ``review`` dependency group.

It sends one plain GET per page, with a generic client name, to https pages of the hosts in config/lakehouse/glossary_publisher_hosts.txt only. A page is data:
it is searched for the quote and the name, and nothing else is taken from it. White space is left out of the comparison, because a page, a table cell and a PDF
break a line at different places; everything else, letter case included, must be the same.

Everything that comes from the network is checked against the limits of this script before it is used:

- a redirect is followed only to an https page of a listed host (``listed``), whatever the download code may follow for the same address;
- each page is read by a worker process of its own (``--page``), which does all the work on it: the transfer, the PDF, archive and markup reading and the
  comparison. The worker and everything it started are stopped at the page's deadline and at the total deadline, so nothing runs on after them;
- a body, an unpacked archive and the text taken from a page have a size limit, and a body that is encoded or shorter than its stated length is not read;
- a reply is read only when each line of its status and header block is in the plain form, as the host sent it (``PlainResponse``): the header parser of the
  HTTP code reads other forms in ways that hide the line that says how the body ends;
- the report and the terminal hold one of the fixed ``REASONS`` and an HTTP status from 100 to 599, never words of a page, a host or an error.

The results are ``found``, ``gone`` (with what is gone), ``unread`` (with the reason) and ``no_page_record``: a publisher's entry that rests on a row of the
publisher's dictionary in the bronze layer, which the live run writes for an open short form, has no page to read, so a reader checks that row in its place.

The exit status is 0 when every publisher entry has a page and every page was read and holds its records, 1 when a page was not read or does not hold a record,
2 when no page was read, and 3 when every page holds its records and at least one publisher entry has no page record. The last line gives the counts.
A worker whose stop cannot be confirmed ends the run with an error and no report.
"""

from __future__ import annotations

import argparse
import html
import http.client
import importlib
import io
import json
import logging
import os
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from scripts.acquisition import transport
from scripts.command_flags import Once
from scripts.process import CompletedProcess, LaunchPool, TimeoutExpired, run_command

CONFIG = Path("config")
GLOSSARY = CONFIG / "lakehouse/glossary.json"
HOSTS = CONFIG / "lakehouse/glossary_publisher_hosts.txt"
CLIENT = "PublicPageReader/1.0"
HEADERS = {"User-Agent": CLIENT, "Accept": "*/*", "Accept-Encoding": "identity"}
WORKERS = 4
MAX_BYTES = 64 * 1024 * 1024  # of one page
MAX_UNPACKED = 4 * MAX_BYTES  # of all the members read from one archive
MAX_TEXT = 4 * MAX_BYTES  # characters taken from one page
NO_PAGE_RECORD = 3  # the exit status when the only finding is a publisher entry without a page record
CHECKED = ("quote", "form_in_source")
# Why a page was not read. A report and the terminal show one of these, so no text of a page, a host or an error reaches them.
REASONS = {
    "http_status": "the host answered with an HTTP status and no page",
    "redirect_refused": "the host answered with a redirect that does not lead to an https page of a listed host",
    "no_answer": "no usable HTTP answer came from the host",
    "encoded": "the host sent an encoded body",
    "incomplete": "the host sent less than the length it stated",
    "too_large": "it is larger than a limit of this script",
    "unreadable": "its content could not be read",
    "page_deadline": "the page deadline passed before the work on it ended",
    "total_deadline": "the total deadline passed before the work on it ended",
    "worker_failed": "its worker process failed or gave no usable answer",
}
BREAK = "\0"  # between two values of a page, so that no quote is found across them
SCRIPT = re.compile(r"<(script|style)\b.*?</\1\s*>", re.IGNORECASE | re.DOTALL)
TAG = re.compile(r"<[^>]*>")
STRING_ITEM = re.compile(r"<(?:\w+:)?(si|is)\b[^>]*>(.*?)</(?:\w+:)?\1>", re.DOTALL)
STRING_TEXT = re.compile(r"<(?:\w+:)?t\b[^>]*>([^<]*)</(?:\w+:)?t>")

ReadPdf = Callable[[bytes], str]
StartWorker = Callable[[str, float], CompletedProcess[str]]
Records = Mapping[str, list[tuple[str, Mapping[str, str]]]]


class PageError(RuntimeError):
    """A page was not read, for one of the fixed ``REASONS``; a status outside 100 to 599 is left out."""

    def __init__(self, reason: str, status: int | None = None) -> None:
        super().__init__(REASONS[reason])
        self.reason = reason
        self.status = status if status is not None and 100 <= status <= 599 else None


def listed(url: str, hosts: Collection[str]) -> bool:
    """Whether an address is an https page of a listed host, without a user name or a port."""
    parts = urllib.parse.urlsplit(url)
    return parts.scheme == "https" and parts.netloc in hosts


class ListedRedirects(urllib.request.HTTPRedirectHandler):
    """Follow a redirect only to an https page of a listed host."""

    def __init__(self, hosts: Collection[str]) -> None:
        self.hosts = hosts

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        if not listed(newurl, self.hosts):
            raise PageError("redirect_refused")
        fp.close()  # urllib would read the whole body of the redirect, of any length, before it follows it
        return transport.HttpsRequest(newurl, headers=HEADERS)


# The characters of a header value and of a status phrase. The header parser also breaks a line at the control characters left out here.
TEXT = rb"[\t\x20-\x7e\xa0-\xff]*"
STATUS_LINE = re.compile(rb"HTTP/1\.[01] [0-9]{3}(?: " + TEXT + rb")?\r\n")
HEADER_LINE = re.compile(rb"[!#$%&'*+\-.^_`|~0-9A-Za-z]+:" + TEXT + rb"\r\n")


class Recorded:
    """The stream of a reply, which keeps every line that is read from it as the host sent it."""

    def __init__(self, stream: Any) -> None:
        self.stream = stream
        self.lines: list[bytes] = []

    def readline(self, size: int = -1) -> bytes:
        line: bytes = self.stream.readline(size)
        self.lines.append(line)
        return line

    def __getattr__(self, name: str) -> Any:
        return getattr(self.stream, name)


class PlainResponse(http.client.HTTPResponse):
    """A reply whose status and header lines are all in the plain form: one status line, then ``name: value`` lines, then one empty line, each ended by CR LF.

    The HTTP code hands the lines to a parser of mail headers, which reads more than HTTP allows: a value that goes on in the next line, a line without a
    colon, a line that ends at a lone carriage return or at another control character. Each of these can hide the line that states the length or the
    transfer of the body, from the HTTP code and from this script alike. So the lines are checked as bytes, before anything that the parser made of them is
    used; in the plain form the parser reads each line as the one header it is. An interim reply (status 100) before the page is refused too.
    """

    def begin(self) -> None:
        reply: Any = self  # the HTTP code declares the stream as a buffered reader; the recorder passes everything but ``readline`` on to it
        stream = reply.fp
        recorded = reply.fp = Recorded(stream)
        try:
            super().begin()
        finally:
            if reply.fp is recorded:
                reply.fp = stream
        status, *headers = recorded.lines
        if not STATUS_LINE.fullmatch(status) or not headers or headers.pop() != b"\r\n" or not all(HEADER_LINE.fullmatch(line) for line in headers):
            raise http.client.HTTPException


class PlainConnection(transport.PublicHTTPSConnection):
    response_class = PlainResponse


class PlainHTTPSHandler(transport.PublicHTTPSHandler):
    """Connect to a public address only and read the reply as a ``PlainResponse``."""

    def https_open(self, req: Any) -> Any:
        return self.do_open(PlainConnection, req, context=self.tls_context)


def stated_length(headers: Any) -> int | None:
    """The one body length that the host states, none for a chunked transfer or when it states no length.

    Every line of the encoding and length headers is read, not the first one: a host that names an encoding other than identity anywhere has sent an encoded
    body, and one that states two lengths, a length that is no plain number or a length beside a chunked transfer has not said what it sent.
    """

    def values(name: str) -> list[str]:
        return [part.strip().lower() for line in headers.get_all(name, []) for part in line.split(",")]

    transfers = values("Transfer-Encoding")
    if any(part != "identity" for part in values("Content-Encoding")) or transfers not in ([], ["chunked"]):
        raise PageError("encoded")
    lengths = set(values("Content-Length"))
    if not lengths:
        return None
    if transfers or len(lengths) != 1 or not (only := next(iter(lengths))).isascii() or not only.isdigit():
        raise PageError("no_answer")
    return int(only)


def fetch_page(url: str, seconds: float, hosts: Collection[str], https: urllib.request.HTTPSHandler | None = None) -> bytes:
    """The body of one public page. ``https`` opens the connections; the default connects to a public address only."""
    opener = urllib.request.build_opener(ListedRedirects(hosts), https or PlainHTTPSHandler())
    try:
        request = transport.HttpsRequest(transport.safe_url(url), headers=HEADERS)
        with transport.RequestClock(seconds), opener.open(request, timeout=seconds) as response:
            if response.status != 200:
                raise PageError("http_status", response.status)
            if not isinstance(response, PlainResponse):
                raise PageError("no_answer")
            length = stated_length(response.headers)
            # The HTTP reader reads the same headers by its own rules (the first line, the value as written). It must have come to the same transfer;
            # where it has not, what it hands over is not the body that the headers describe. Its length is checked on the body below.
            if bool(response.chunked) != bool(response.headers.get_all("Transfer-Encoding")):
                raise PageError("no_answer")
            body: bytes = response.read(MAX_BYTES + 1)
    except urllib.error.HTTPError as error:
        raise PageError("redirect_refused") if 300 <= error.code <= 399 else PageError("http_status", error.code) from None
    except TimeoutError:
        raise PageError("page_deadline") from None
    except http.client.IncompleteRead:
        raise PageError("incomplete") from None
    except (OSError, http.client.HTTPException, ValueError):
        raise PageError("no_answer") from None
    if len(body) > MAX_BYTES:
        raise PageError("too_large")
    if length is not None and len(body) != length:
        raise PageError("incomplete")
    return body


def joined(separator: str, parts: Iterable[str]) -> str:
    """The parts as one text. They are counted as they come, so a page that grows while it is read ends at the limit."""
    kept: list[str] = []
    size = 0
    for part in parts:
        size += len(part) + len(separator)
        if size > MAX_TEXT:
            raise PageError("too_large")
        kept.append(part)
    return separator.join(kept)


def pdf_text(body: bytes) -> str:
    """The text of every page of a PDF, page after page: a sentence may go on over a page break."""
    reader = importlib.import_module("pypdf").PdfReader(io.BytesIO(body))
    return joined("\n", (page.extract_text() or "" for page in reader.pages))


def strings_of(value: Any) -> Iterator[str]:
    """Every key and every value of a JSON document, as text."""
    if isinstance(value, dict):
        for key, inner in value.items():
            yield str(key)
            yield from strings_of(inner)
    elif isinstance(value, list):
        for inner in value:
            yield from strings_of(inner)
    else:
        yield str(value)


def visible(markup: str) -> str:
    return html.unescape(TAG.sub("", SCRIPT.sub(BREAK, markup)))


def plain_text(body: bytes) -> str:
    """The text of a page that is no PDF and no archive: as it was sent, and as a reader sees it (the values of a JSON document, HTML without its tags)."""
    text = body.decode("utf-8-sig", errors="replace")
    try:
        values: Iterable[str] = strings_of(json.loads(text))
    except ValueError:
        values = [text]
    return joined(BREAK, (part for parts in ([text], map(visible, values)) for part in parts))


def member_bytes(archive: zipfile.ZipFile, info: zipfile.ZipInfo) -> bytes:
    """One member, unpacked no further than the size it declares. ``ZipFile.read`` unpacks all of it first and cuts it afterwards."""
    with archive.open(info) as member:
        return member.read(info.file_size + 1)


def archive_text(body: bytes, read_pdf: ReadPdf, nested: bool) -> str:
    """The text of a workbook's cells, or of the text, PDF and workbook members of an archive. An archive inside an archive is not opened."""
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        members = [info for info in archive.infolist() if not info.is_dir()]
        workbook = any(info.filename == "xl/workbook.xml" for info in members)
        wanted = re.compile(r"xl/(?:sharedStrings|worksheets/[^/]+)\.xml" if workbook else r"(?i).*\.(?:txt|csv|pdf|xlsx)")
        members = [info for info in members if wanted.fullmatch(info.filename)]
        if sum(info.file_size for info in members) > MAX_UNPACKED:
            raise PageError("too_large")
        if workbook:
            sheets = (member_bytes(archive, info).decode("utf-8", errors="replace") for info in members)
            return joined(BREAK, (html.unescape("".join(STRING_TEXT.findall(item[2]))) for sheet in sheets for item in STRING_ITEM.finditer(sheet)))
        if nested:
            return ""
        return joined(BREAK, (page_text(member_bytes(archive, info), read_pdf, nested=True) for info in members))


def page_text(body: bytes, read_pdf: ReadPdf, nested: bool = False) -> str:
    if body.startswith(b"%PDF-"):
        return read_pdf(body)
    if body.startswith(b"PK\x03\x04"):
        return archive_text(body, read_pdf, nested)
    return plain_text(body)


def squeezed(text: str) -> str:
    """Text without white space. A ligature or a full-width letter of a PDF is the letters it stands for."""
    return "".join(unicodedata.normalize("NFKC", text).split())


def entries_of(glossary: Mapping[str, Any]) -> list[tuple[str, Mapping[str, Any]]]:
    """Every entry of the glossary that has a meaning, with its form."""
    return [*glossary["short_forms"].items(), *((entry["pattern"], entry) for entry in glossary["patterns"]), *glossary["upper_case_forms"].items()]


def page_records(glossary: Mapping[str, Any]) -> dict[str, list[tuple[str, Mapping[str, str]]]]:
    """The records of the glossary that cite a page, by page: each with its form."""
    pages: dict[str, list[tuple[str, Mapping[str, str]]]] = defaultdict(list)
    for form, entry in entries_of(glossary):
        if "url" in entry["evidence"]:
            pages[entry["evidence"]["url"]].append((form, entry["evidence"]))
    return dict(pages)


def without_page_record(glossary: Mapping[str, Any]) -> list[str]:
    """The forms that are not the project's own and cite no page, so no page can confirm them."""
    return [form for form, entry in entries_of(glossary) if entry["origin"] != "project" and "url" not in entry["evidence"]]


def read_page(
    url: str, records: Records, hosts: Collection[str], seconds: float, https: urllib.request.HTTPSHandler | None, read_pdf: ReadPdf
) -> dict[str, Any]:
    """The worker's answer about one page: for each of its records the keys that are gone, or the reason it was not read."""
    try:
        text = squeezed(page_text(fetch_page(url, seconds, hosts, https), read_pdf))
    except PageError as error:
        return {"result": "unread", "reason": error.reason} | ({} if error.status is None else {"status": error.status})
    except Exception:  # a parser may raise anything on a page it cannot read, and its words are the page's
        return {"result": "unread", "reason": "unreadable"}
    return {"result": "read", "gone": [[key for key in CHECKED if squeezed(evidence[key]) not in text] for _, evidence in records[url]]}


def checked_answer(text: str, count: int) -> dict[str, Any]:
    """The answer of a worker about a page with ``count`` records when it has exactly the form ``read_page`` gives it, and ``worker_failed`` otherwise."""
    failed = {"result": "unread", "reason": "worker_failed"}
    try:
        answer = json.loads(text)
    except ValueError:
        return failed
    if not isinstance(answer, dict):
        return failed
    gone, status = answer.get("gone"), answer.get("status", 100)
    if answer.keys() == {"result", "gone"} and answer["result"] == "read" and isinstance(gone, list) and len(gone) == count:
        return answer if all(keys in ([], ["quote"], ["form_in_source"], [*CHECKED]) for keys in gone) else failed
    if answer.keys() - {"status"} == {"result", "reason"} and answer["result"] == "unread" and type(status) is int and 100 <= status <= 599:
        return answer if isinstance(answer["reason"], str) and answer["reason"] in REASONS else failed
    return failed


def start_worker(url: str, seconds: float) -> CompletedProcess[str]:
    """Run this script's own work on one page in a process of its own, stopped with everything it started when ``seconds`` have passed."""
    arguments = ["-m", "scripts.lakehouse.glossary_reread", "--page", url, "--page-seconds", str(seconds)]
    return run_command(sys.executable, arguments, timeout=seconds, errors="replace")


def read_again(pages: Records, worker: StartWorker, each: float, total: float) -> list[dict[str, Any]]:
    """One result for each record that cites a page. Every page has its own worker process, which is stopped at the page's deadline or the total one."""
    deadline = time.monotonic() + total

    def ask(url: str) -> dict[str, Any]:
        left = deadline - time.monotonic()
        if left <= 0:
            return {"result": "unread", "reason": "total_deadline"}
        seconds = min(each, left)
        try:
            done = worker(url, seconds)
        except TimeoutExpired:
            return {"result": "unread", "reason": "page_deadline" if each < left else "total_deadline"}
        return checked_answer(done.stdout if done.returncode == 0 else "", len(pages[url]))

    results: list[dict[str, Any]] = []
    with LaunchPool(WORKERS) as pool:
        for url, answer in zip(pages, pool.map(ask, pages), strict=True):
            for number, (form, evidence) in enumerate(pages[url]):
                if answer["result"] == "unread":
                    results.append({"form": form, "url": url, **answer})
                elif answer["gone"][number]:
                    results.append({"form": form, "url": url, "result": "gone", "gone": {key: evidence[key] for key in answer["gone"][number]}})
                else:
                    results.append({"form": form, "url": url, "result": "found"})
    return results


def line_of(result: Mapping[str, Any]) -> str:
    """What the terminal shows of a result that is not ``found``."""
    if result["result"] == "no_page_record":
        return f"{result['form']}: no page record: its meaning rests on a row of the publisher's dictionary, so check that row"
    if result["result"] == "gone":
        return f"{result['form']}: not on the page: {result['gone']} ({result['url']})"
    status = f" ({result['status']})" if "status" in result else ""
    return f"{result['form']}: not read: {REASONS[result['reason']]}{status} ({result['url']})"


def main(
    argv: Sequence[str] | None = None, worker: StartWorker = start_worker, https: urllib.request.HTTPSHandler | None = None, read_pdf: ReadPdf = pdf_text
) -> int:
    """Run the re-read, or with ``--page`` the work on one page. ``worker`` starts the process that does the latter, over ``https`` and ``read_pdf``."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    task = parser.add_mutually_exclusive_group(required=True)
    task.add_argument("--output", type=Path, help="the report to write, outside the config folder")
    task.add_argument("--page", action=Once, help="do the work on one page of the glossary and print the answer: the script starts itself with it")
    parser.add_argument("--page-seconds", type=float, default=120.0, help="the deadline of all the work on one page")
    parser.add_argument("--seconds", type=float, default=900.0, help="the deadline of all the pages together")
    args = parser.parse_args(argv)
    glossary = json.loads(GLOSSARY.read_text(encoding="utf-8"))
    pages, hosts = page_records(glossary), frozenset(HOSTS.read_text(encoding="utf-8").split())
    refused = sorted(url for url in pages if not listed(url, hosts))
    if args.page is not None:
        if refused or args.page not in pages:
            return 2
        logging.disable()  # a parser's warnings hold words of the page
        sys.stdout.write(json.dumps(read_page(args.page, pages, hosts, args.page_seconds, https, read_pdf)))
        return 0
    if args.output.resolve().is_relative_to(CONFIG.resolve()):
        sys.stderr.write(f"{args.output} is in the config folder. Name an output outside it, such as one under data/local_keep.\n")
        return 2
    if refused:
        sys.stderr.write(f"no page was read: {refused[0]} is not an https page of a host in {HOSTS}\n")
        return 2
    without = [{"form": form, "result": "no_page_record"} for form in without_page_record(glossary)]
    if not pages and not without:
        sys.stderr.write("no page was read: the glossary cites none\n")
        return 2
    started = datetime.now(UTC).isoformat(timespec="seconds")
    on_pages = read_again(pages, worker, args.page_seconds, args.seconds)
    missing = [result for result in on_pages if result["result"] != "found"]
    report = {
        "schema": 2,
        "started_at": started,
        "pages": len(pages),
        "records": len(on_pages),
        "without_page_record": len(without),
        "not_confirmed": [*missing, *without],
        "results": [*on_pages, *without],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    partial = args.output.with_name(args.output.name + ".part")
    partial.write_text(json.dumps(report, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(partial, args.output)
    for result in [*missing, *without]:
        sys.stdout.write(f"{line_of(result)}\n")
    sys.stdout.write(
        f"{len(on_pages) - len(missing)} of {len(on_pages)} records are on their page, from {len(pages)} pages; "
        f"{len(without)} publisher entries have no page record: {args.output}\n"
    )
    if missing:
        return 1
    return NO_PAGE_RECORD if without else 0


if __name__ == "__main__":
    sys.exit(main())
