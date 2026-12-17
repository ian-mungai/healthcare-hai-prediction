"""The re-read of the publisher pages the glossary cites, run through its command line over a stand-in network.

Contract: each record whose quote or source name is no longer on its page is reported by name and fails the run, a page that cannot be read fails the records
that cite it and no other, and the run writes its report outside the config folder and changes nothing else. Everything the network sends is checked against the
script's own limits before it is used: only https pages of the listed hosts are asked for, a redirect included; all the work on a page ends at the page's
deadline and at the total deadline, with no process left; the report and the terminal hold fixed reasons and a checked status number, never words of a page, a
host or an error. A publisher entry without a page record is reported under its own result and exit status.

Each page is read by the script's real worker process and its real HTTP code. The connection and the PDF reader are stand-ins (tests/glossary_reread_worker.py).
No test opens a connection. The tests start processes and list them, so they run outside a sandbox that refuses ``ps``.
"""

from __future__ import annotations

import base64
import contextlib
import http.client
import io
import json
import os
import struct
import sys
import time
import tracemalloc
import urllib.request
import zipfile
from collections.abc import Iterator, Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.lakehouse import glossary_reread
from scripts.process import CompletedProcess, TimeoutExpired, run_command
from tests import glossary_reread_worker as stand_in
from tests.support import check, with_user

ROOT = Path(__file__).resolve().parents[1]
GLOSSARY = "config/lakehouse/glossary.json"
HOSTS = "config/lakehouse/glossary_publisher_hosts.txt"


def archive(**members: bytes) -> bytes:
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as target:
        for name, data in members.items():
            target.writestr(name.replace("__", "/").replace("_dot_", "."), data)
    return body.getvalue()


WORKBOOK = archive(
    xl__workbook_dot_xml=b"<workbook/>",
    xl__sharedStrings_dot_xml=b'<sst><si><t>AREA_CD</t></si><si><r><t xml:space="preserve">Area </t></r><r><t>code &amp; name</t></r></si></sst>',
    docProps__app_dot_xml=b"<si><t>Hidden words</t></si>",
)
PAGES: dict[str, bytes] = {
    "https://a.example.gov/page": b"<p>The <b>Zebra\n Quality</b> Index (ZQI) &#8211; overview</p><script>var gone = 'Script words';</script>",
    "https://a.example.gov/variable.json": json.dumps({"name": "ZQI_001E", "label": "Estimate!!Café score"}).encode(),
    "https://a.example.gov/layout.txt": "\ufeffZQI_AREA  Area of the\r\nindex".encode(),
    "https://b.example.gov/book.xlsx": WORKBOOK,
    "https://b.example.gov/files.zip": archive(readme_dot_txt=b"FY 2026 Fiscal Year", book_dot_xlsx=WORKBOOK, picture_dot_png=b"Picture words"),
    "https://b.example.gov/layout.pdf": b"%PDF-1.7 stand-in",
}
RECORDS = {
    "zqi": ("https://a.example.gov/page", "Zebra Quality Index (ZQI) – overview", "ZQI"),
    "001e": ("https://a.example.gov/variable.json", "Estimate!!Café score", "ZQI_001E"),
    "area": ("https://a.example.gov/layout.txt", "Area of the index", "ZQI_AREA"),
    "cd": ("https://b.example.gov/book.xlsx", "Area code & name", "AREA_CD"),
    "fy": ("https://b.example.gov/files.zip", "Fiscal Year", "FY"),
    "pct": ("https://b.example.gov/layout.pdf", "Percent of the beneficiaries", "ZQI_PCT"),
}


def entry(url: str, quote: str, name: str) -> dict[str, Any]:
    return {"meaning": quote, "origin": "publisher", "evidence": {"url": url, "read": "2026-12-17", "quote": quote, "form_in_source": name}}


def write_glossary(root: Path, **records: tuple[str, str, str]) -> None:
    """The stand-in records as short forms, one pattern and one upper-case form, beside an entry of the project that cites a file."""
    entries = {form: entry(*record) for form, record in (RECORDS | records).items()}
    document: dict[str, Any] = {
        "short_forms": {"dbt": {"meaning": "a tool", "origin": "project", "evidence": {"file": "a.yml", "quote": "a"}}, **entries},
        "patterns": [{"pattern": "[0-9]{3}e", **entries.pop("001e")}],
        "upper_case_forms": {"FY": entries.pop("fy")},
    }
    document["short_forms"] = {"dbt": document["short_forms"]["dbt"], **entries}
    (root / GLOSSARY).write_text(json.dumps(document))


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    (tmp_path / "config/lakehouse").mkdir(parents=True)
    (tmp_path / HOSTS).write_text("a.example.gov\nb.example.gov\ndata.chhs.ca.gov\n")
    write_glossary(tmp_path)
    monkeypatch.setenv("PYTHONPATH", str(ROOT))
    with contextlib.chdir(tmp_path):
        yield tmp_path


def reply(body: bytes = b"", status: str = "200 OK", **headers: str) -> bytes:
    """A raw HTTP reply with its true length, unless ``headers`` gives another."""
    fields = {"Content-Length": str(len(body))} | {name.replace("_", "-"): value for name, value in headers.items()}
    return f"HTTP/1.1 {status}\r\n{''.join(f'{name}: {value}\r\n' for name, value in fields.items())}\r\n".encode() + body


def reply_of_lines(body: bytes, *lines: str) -> bytes:
    """A raw HTTP reply with exactly the header lines given, so that one header can stand twice."""
    return f"HTTP/1.1 200 OK\r\n{''.join(f'{line}\r\n' for line in lines)}\r\n".encode() + body


def moved(location: str, body: bytes = b"") -> bytes:
    return reply(body, "302 Found", Location=location)


def serve(root: Path, replies: Mapping[str, bytes] | None = None, waits: Mapping[str, float] | None = None) -> None:
    """Put the stand-in pages behind their addresses, with ``replies`` over or beside them and ``waits`` before a body is sent."""
    stored = {url: reply(body) for url, body in PAGES.items()} | dict(replies or {})
    web = {url: {"reply": base64.b64encode(raw).decode(), "wait": (waits or {}).get(url, 0.0)} for url, raw in stored.items()}
    (root / "web.json").write_text(json.dumps(web))


def start_stand_in(url: str, seconds: float) -> CompletedProcess[str]:
    """As ``glossary_reread.start_worker``, with the stand-in network under the same worker."""
    arguments = ["-m", "tests.glossary_reread_worker", "--page", url, "--page-seconds", str(seconds)]
    return run_command(sys.executable, arguments, timeout=seconds, errors="replace")


def run(*arguments: str, worker: glossary_reread.StartWorker = start_stand_in) -> tuple[int, str]:
    output = io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
        code = glossary_reread.main(["--output", "out/report.json", *arguments], worker=worker)
    return code, output.getvalue()


def asked(root: Path) -> list[tuple[str, float]]:
    """Every address the workers asked for, with the seconds it was given."""
    path = root / "asked.txt"
    lines = [line.split() for line in path.read_text().splitlines()] if path.exists() else []
    return [(url, float(seconds)) for url, seconds in lines]


def report_of(root: Path) -> dict[str, Any]:
    document: dict[str, Any] = json.loads((root / "out/report.json").read_text())
    return document


def result_of(root: Path, form: str) -> dict[str, Any]:
    results = [result for result in report_of(root)["results"] if result["form"] == form]
    check(len(results) == 1, f"{form} has {len(results)} results")
    return dict(results[0])


def check_no_worker_is_left(root: Path) -> None:
    path = root / "workers.txt"
    workers = [int(line) for line in path.read_text().split()] if path.exists() else []
    for worker in workers:
        with pytest.raises(ProcessLookupError):
            os.kill(worker, 0)


def test_every_format_is_read_and_every_page_asked_for_once(root: Path) -> None:
    write_glossary(root, quality=("https://a.example.gov/page", "Zebra Quality", "ZQI"))
    serve(root)
    before = (root / GLOSSARY).read_bytes()
    code, output = run("--page-seconds", "60")
    check(code == 0, output)
    check("7 of 7 records are on their page, from 6 pages; 0 publisher entries have no page record" in output, output)
    check(sorted(url for url, _ in asked(root)) == sorted(PAGES), f"{asked(root)}")
    check(all(0 < seconds <= 60 for _, seconds in asked(root)), f"{asked(root)}")
    report = report_of(root)
    check(report["pages"] == 6 and report["records"] == 7 and not report["not_confirmed"], f"{report}")
    check((root / GLOSSARY).read_bytes() == before, "the glossary changed")
    check_no_worker_is_left(root)


def test_a_complete_page_of_several_parts_is_read(root: Path) -> None:
    """The header parser reports a multipart content type without its body as defective; the headers themselves are plain, so the page is read."""
    serve(root, {PAGE: reply(PAGES[PAGE], Content_Type="multipart/mixed; boundary=abc")})
    code, output = run()
    check(code == 0 and "6 of 6 records are on their page" in output, f"exit {code}\n{output}")


def test_a_reply_that_another_reader_took_is_not_used() -> None:
    """A connection whose reply was not read by the script's own reply class has had no check of its header lines, so its body is not used."""

    class OtherReader(urllib.request.HTTPSHandler):
        def https_open(self, req: Any) -> Any:
            connection: Any = stand_in.Connection(stand_in.Stream(reply(PAGES[PAGE]), 0.0))
            response: Any = http.client.HTTPResponse(connection, method="GET")
            response.begin()
            response.url, response.msg = req.full_url, response.reason
            return response

    with pytest.raises(glossary_reread.PageError) as refused:
        glossary_reread.fetch_page(PAGE, 5.0, {"a.example.gov"}, https=OtherReader())
    check(refused.value.reason == "no_answer", refused.value.reason)


GONE: dict[str, tuple[tuple[str, str, str], str]] = {
    "a_quote_one_word_off": (("https://a.example.gov/page", "Zebra Quality Number", "ZQI"), "zqi: not on the page: {'quote': 'Zebra Quality Number'}"),
    "a_quote_in_another_case": (("https://a.example.gov/page", "zebra quality index", "ZQI"), "zqi: not on the page: {'quote'"),
    "a_name_of_another_page": (("https://a.example.gov/page", "Zebra Quality Index", "ZQX"), "zqi: not on the page: {'form_in_source': 'ZQX'}"),
    "a_quote_over_two_cells": (("https://b.example.gov/book.xlsx", "AREA_CD Area", "AREA_CD"), "zqi: not on the page: {'quote': 'AREA_CD Area'}"),
    "words_of_a_workbook_that_no_cell_holds": (("https://b.example.gov/book.xlsx", "Hidden words", "AREA_CD"), "zqi: not on the page: {'quote'"),
    "words_of_a_member_that_is_no_text": (("https://b.example.gov/files.zip", "Picture words", "FY"), "zqi: not on the page: {'quote'"),
}


@pytest.mark.parametrize("case", GONE)
def test_a_record_that_is_no_longer_on_its_page_is_reported(root: Path, case: str) -> None:
    record, expected = GONE[case]
    write_glossary(root, zqi=record)
    serve(root)
    code, output = run()
    check(code == 1, f"exit {code}\n{output}")
    check(expected in output and "5 of 6 records are on their page" in output, output)
    check([result["form"] for result in report_of(root)["not_confirmed"]] == ["zqi"], output)


PAGE = "https://a.example.gov/page"
PDF = "https://b.example.gov/layout.pdf"
MOVED = "https://a.example.gov/moved"
CHHS = "https://data.chhs.ca.gov/api/3/action/package_show?id=1902083c-f16a-434d-b8ac-f7a573a305df"
CHHS_BUCKET = "https://s3.amazonaws.com/og-production-open-data-chelseama-892364687672/resources/util.xlsx"
REDIRECTS_OFF_THE_LIST = {
    "a_host_the_download_code_may_follow": (CHHS, CHHS_BUCKET),
    "another_host": (MOVED, "https://c.example.gov/page"),
    "another_host_without_a_scheme": (MOVED, "//c.example.gov/page"),
    "a_listed_host_over_http": (MOVED, "http://a.example.gov/page"),
    "a_listed_host_at_another_port": (MOVED, "https://a.example.gov:8443/page"),
    "a_listed_host_as_a_user_name": (MOVED, with_user("a.example.gov", "c.example.gov", "/page")),
    "a_listed_host_inside_another_host": (MOVED, "https://a.example.gov.c.example.gov/page"),
    "a_file_of_this_machine": (MOVED, "file:///etc/hosts"),
}


@pytest.mark.parametrize("case", REDIRECTS_OFF_THE_LIST)
def test_a_redirect_off_the_host_list_is_refused_before_it_is_followed(root: Path, case: str) -> None:
    source, target = REDIRECTS_OFF_THE_LIST[case]
    write_glossary(root, zqi=(source, "Zebra Quality Index", "ZQI"))
    serve(root, {source: moved(target), target: reply(PAGES[PAGE])})
    code, output = run()
    check(target not in [url for url, _ in asked(root)], f"{asked(root)}")
    check(code == 1 and result_of(root, "zqi") == {"form": "zqi", "url": source, "result": "unread", "reason": "redirect_refused"}, f"exit {code}\n{output}")
    check("5 of 6 records are on their page" in output and target not in output, output)


def test_a_redirect_is_refused_at_every_hop(root: Path) -> None:
    write_glossary(root, zqi=(MOVED, "Zebra Quality Index", "ZQI"))
    second = "https://b.example.gov/moved"
    serve(root, {MOVED: moved(second), second: moved("https://c.example.gov/page")})
    code, output = run()
    check(code == 1 and result_of(root, "zqi").get("reason") == "redirect_refused", f"exit {code}\n{output}")
    check({url for url, _ in asked(root)} == ({*PAGES} - {PAGE}) | {MOVED, second}, f"{asked(root)}")


def test_a_redirect_to_a_listed_host_is_followed_without_reading_its_own_body(root: Path) -> None:
    second = "https://b.example.gov/moved"
    write_glossary(root, zqi=(MOVED, "Zebra Quality Index", "ZQI"))
    serve(
        root,
        {MOVED: moved("/again"), "https://a.example.gov/again": moved(second, b"Moved"), second: reply(PAGES[PAGE])},
        {"https://a.example.gov/again": 30.0},
    )
    started = time.monotonic()
    code, output = run("--page-seconds", "20")
    check(code == 0, f"exit {code}\n{output}")
    check(time.monotonic() - started < 15, "the body of a redirect was read")


def test_work_on_a_page_that_is_already_running_ends_at_the_page_deadline(root: Path) -> None:
    serve(root, {PDF: reply(b"%PDF-busy")})
    started = time.monotonic()
    code, output = run("--page-seconds", "5")
    took = time.monotonic() - started
    check(code == 1 and result_of(root, "pct") == {"form": "pct", "url": PDF, "result": "unread", "reason": "page_deadline"}, f"exit {code}\n{output}")
    check("5 of 6 records are on their page" in output and took < 10, f"{took:.1f} s\n{output}")
    check_no_worker_is_left(root)


def test_a_transfer_that_is_already_running_ends_at_the_page_deadline(root: Path) -> None:
    serve(root, waits={PAGE: 30.0})
    started = time.monotonic()
    code, output = run("--page-seconds", "5")
    check(code == 1 and result_of(root, "zqi").get("reason") == "page_deadline", f"exit {code}\n{output}")
    check("5 of 6 records are on their page" in output and time.monotonic() - started < 10, output)
    check_no_worker_is_left(root)


def test_the_real_worker_is_stopped_at_its_deadline(root: Path) -> None:
    """The other cases start the worker over the stand-in network with their own function. This one starts the real worker, which waits for a glossary that
    never comes, so it opens no connection."""
    check(glossary_reread.start_worker("https://c.example.gov/page", 60).returncode == 2, "a worker read a page the glossary does not cite")
    (root / GLOSSARY).unlink()
    os.mkfifo(root / GLOSSARY)
    started = time.monotonic()
    with pytest.raises(TimeoutExpired):
        glossary_reread.start_worker(PAGE, 2)
    check(time.monotonic() - started < 8, "the worker ran on after its deadline")


def test_running_and_queued_work_ends_at_the_total_deadline(root: Path) -> None:
    pages = [f"https://b.example.gov/{number}.pdf" for number in range(8)]
    write_glossary(root, **{f"pct{number}": (url, "Percent of the beneficiaries", "ZQI_PCT") for number, url in enumerate(pages)})
    serve(root, {url: reply(b"%PDF-busy") for url in pages})
    begun: list[str] = []

    def start(url: str, seconds: float) -> CompletedProcess[str]:
        begun.append(url)
        return start_stand_in(url, seconds)

    started = time.monotonic()
    code, output = run("--seconds", "4", "--page-seconds", "60", worker=start)
    took = time.monotonic() - started
    check(code == 1 and took < 9, f"exit {code} after {took:.1f} s\n{output}")
    check({result_of(root, f"pct{number}").get("reason") for number in range(8)} == {"total_deadline"}, output)
    check(0 < len([url for url in begun if url in pages]) <= glossary_reread.WORKERS, f"queued work was started: {begun}")
    check_no_worker_is_left(root)


WORDS = "Wording of the page"
UNREAD: dict[str, tuple[str, bytes, dict[str, Any]]] = {
    "status_with_a_made_up_phrase": (PAGE, reply(b"", f"503 {WORDS}"), {"reason": "http_status", "status": 503}),
    "status_of_an_answer_without_the_page": (PAGE, reply(WORDS.encode(), f"202 {WORDS}"), {"reason": "http_status", "status": 202}),
    "status_that_no_standard_has": (PAGE, reply(b"", f"999 {WORDS}"), {"reason": "http_status"}),
    "status_line_that_is_none": (PAGE, f"{WORDS}\r\n\r\n".encode(), {"reason": "no_answer"}),
    "redirect_without_a_target": (PAGE, reply(b"", f"302 {WORDS}"), {"reason": "redirect_refused"}),
    "encoded_body": (PAGE, reply(WORDS.encode(), Content_Encoding="gzip"), {"reason": "encoded"}),
    "body_shorter_than_its_length": (PAGE, reply(PAGES[PAGE], Content_Length="9999"), {"reason": "incomplete"}),
    # A host that states its encoding or its length twice, or in a form that is no single number, has not said what it sent.
    "second_encoding_after_identity": (
        PAGE,
        reply_of_lines(PAGES[PAGE], f"Content-Length: {len(PAGES[PAGE])}", "Content-Encoding: identity", "Content-Encoding: gzip"),
        {"reason": "encoded"},
    ),
    "two_encodings_in_one_header": (PAGE, reply(PAGES[PAGE], Content_Encoding="identity, gzip"), {"reason": "encoded"}),
    "transfer_encoding_that_is_not_chunked": (PAGE, reply_of_lines(PAGES[PAGE], "Transfer-Encoding: gzip", "Connection: close"), {"reason": "encoded"}),
    "two_lengths_that_differ": (
        PAGE,
        reply_of_lines(PAGES[PAGE], f"Content-Length: {len(PAGES[PAGE])}", "Content-Length: 9999", "Connection: close"),
        {"reason": "no_answer"},
    ),
    "two_lengths_in_one_header": (PAGE, reply(PAGES[PAGE], Content_Length=f"{len(PAGES[PAGE])}, 9999", Connection="close"), {"reason": "no_answer"}),
    "length_with_a_sign": (PAGE, reply(PAGES[PAGE], Content_Length=f"+{len(PAGES[PAGE])}"), {"reason": "no_answer"}),
    # The HTTP reader decides for itself whether a body is chunked and how long it is. Where it decides otherwise than the headers were read here (a space
    # after the word chunked), it would hand over the chunk framing as the page, so a body cut short would pass.
    "chunked_with_a_space_that_the_reader_does_not_take": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Transfer-Encoding: chunked ", "Connection: close"),
        {"reason": "no_answer"},
    ),
    "chunked_body_cut_short": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Transfer-Encoding: chunked", "Connection: close"),
        {"reason": "incomplete"},
    ),
    "chunked_body_in_upper_case": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Transfer-Encoding: CHUNKED", "Connection: close"),
        {"reason": "incomplete"},
    ),
    # A header block that is not in its plain form can hide the line that says how the body ends, from this script and from the HTTP reader alike: both
    # would then read a body that was cut short as a whole one.
    "line_that_is_no_header_before_the_length": (
        PAGE,
        reply_of_lines(PAGES[PAGE][:-1], "Connection: close", "Bad header", f"Content-Length: {len(PAGES[PAGE])}"),
        {"reason": "no_answer"},
    ),
    "line_that_is_no_header_before_the_transfer": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Connection: close", "Bad header", "Transfer-Encoding: chunked"),
        {"reason": "no_answer"},
    ),
    "transfer_folded_into_the_line_before": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Connection: close", " Transfer-Encoding: chunked"),
        {"reason": "no_answer"},
    ),
    "length_folded_into_the_line_before": (
        PAGE,
        reply_of_lines(PAGES[PAGE][:-1], "Connection: close", f"\tContent-Length: {len(PAGES[PAGE])}"),
        {"reason": "no_answer"},
    ),
    "space_before_the_colon_of_the_transfer": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Connection: close", "Transfer-Encoding : chunked"),
        {"reason": "no_answer"},
    ),
    "space_before_the_colon_of_the_length": (
        PAGE,
        reply_of_lines(PAGES[PAGE][:-1], "Connection: close", f"Content-Length : {len(PAGES[PAGE])}"),
        {"reason": "no_answer"},
    ),
    # The header parser strips a fold after an empty value into that value, ends the block at a stray carriage return and breaks a line at more characters
    # than the two a host may end a line with. Each hides the line after it, so each physical line is checked before the reply is used.
    "length_folded_after_an_empty_value": (
        PAGE,
        reply_of_lines(PAGES[PAGE][:-1], "Connection: close", "X-Note: ", f" Content-Length: {len(PAGES[PAGE])}"),
        {"reason": "no_answer"},
    ),
    "transfer_folded_after_an_empty_value": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Connection: close", "X-Note: ", " Transfer-Encoding: chunked"),
        {"reason": "no_answer"},
    ),
    "length_after_a_line_with_a_second_carriage_return": (
        PAGE,
        reply_of_lines(PAGES[PAGE][:-1], "Connection: close", "X-Note: a\r", f"Content-Length: {len(PAGES[PAGE])}"),
        {"reason": "no_answer"},
    ),
    "transfer_after_a_line_with_a_second_carriage_return": (
        PAGE,
        reply_of_lines(f"{len(PAGES[PAGE]):x}\r\n".encode() + PAGES[PAGE], "Connection: close", "X-Note: a\r", "Transfer-Encoding: chunked"),
        {"reason": "no_answer"},
    ),
    **{
        f"length_after_the_line_break_character_{ord(mark):02x}": (
            PAGE,
            reply_of_lines(PAGES[PAGE][:-1], "Connection: close", f"X-Note: a{mark}Content-Length: {len(PAGES[PAGE])}").decode().encode("iso-8859-1"),
            {"reason": "no_answer"},
        )
        for mark in "\x0b\x0c\x1c\x1d\x1e\x85"
    },
    "lines_that_end_without_a_carriage_return": (
        PAGE,
        f"HTTP/1.1 200 OK\nContent-Length: {len(PAGES[PAGE])}\n\n".encode() + PAGES[PAGE],
        {"reason": "no_answer"},
    ),
    "header_block_that_ends_at_a_lone_line_feed": (
        PAGE,
        f"HTTP/1.1 200 OK\r\nContent-Length: {len(PAGES[PAGE])}\r\n\n".encode() + PAGES[PAGE],
        {"reason": "no_answer"},
    ),
    "header_line_that_ends_at_a_lone_line_feed": (
        PAGE,
        f"HTTP/1.1 200 OK\r\nX-Note: a\nContent-Length: {len(PAGES[PAGE])}\r\n\r\n".encode() + PAGES[PAGE],
        {"reason": "no_answer"},
    ),
    "status_line_with_a_line_break_character": (PAGE, reply(PAGES[PAGE], "200 O\x0bK"), {"reason": "no_answer"}),
    "status_line_with_a_second_carriage_return": (
        PAGE,
        f"HTTP/1.1 200 OK\r\r\nContent-Length: {len(PAGES[PAGE])}\r\n\r\n".encode() + PAGES[PAGE],
        {"reason": "no_answer"},
    ),
    "header_block_that_ends_with_the_stream": (PAGE, b"HTTP/1.1 200 OK\r\nConnection: close\r\n", {"reason": "no_answer"}),
    "interim_answer_before_the_page": (PAGE, b"HTTP/1.1 100 Continue\r\n\r\n" + reply(PAGES[PAGE]), {"reason": "no_answer"}),
    "length_beside_a_chunked_transfer": (
        PAGE,
        reply_of_lines(b"0\r\n\r\n", "Transfer-Encoding: chunked", "Content-Length: 5"),
        {"reason": "no_answer"},
    ),
    "json_nested_too_deep": (PAGE, reply(b"[" * 200_000 + b"]" * 200_000), {"reason": "unreadable"}),
    "archive_that_is_none": (PAGE, reply(b"PK\x03\x04" + WORDS.encode()), {"reason": "unreadable"}),
    "parser_error_with_words_of_the_page": (PDF, reply(b"%PDF-broken"), {"reason": "unreadable"}),
    "parser_that_prints_words_of_the_page": (PDF, reply(b"%PDF-noisy"), {"reason": "worker_failed"}),
    "parser_that_ends_the_worker": (PDF, reply(b"%PDF-crash"), {"reason": "worker_failed"}),
}


@pytest.mark.parametrize("case", UNREAD)
def test_a_page_that_cannot_be_read_gives_a_fixed_reason_and_fails_its_own_records_only(root: Path, case: str) -> None:
    url, raw, expected = UNREAD[case]
    form = "zqi" if url == PAGE else "pct"
    serve(root, {url: raw})
    code, output = run()
    check(code == 1 and result_of(root, form) == {"form": form, "url": url, "result": "unread", **expected}, f"exit {code}\n{output}")
    check(f"{form}: not read: {glossary_reread.REASONS[expected['reason']]}" in output and f"({url})" in output, output)
    check("5 of 6 records are on their page" in output, output)
    check(WORDS not in output and WORDS not in (root / "out/report.json").read_text(), f"words of the page are shown\n{output}")


ANSWERS = {
    "no_json": "Wording of the page",
    "no_object": "[]",
    "unknown_result": '{"result": "Wording of the page"}',
    "unknown_reason": '{"result": "unread", "reason": "Wording of the page"}',
    "status_that_is_text": '{"result": "unread", "reason": "http_status", "status": "Wording of the page"}',
    "status_that_is_no_status": '{"result": "unread", "reason": "http_status", "status": 99999}',
    "another_key": '{"result": "unread", "reason": "encoded", "detail": "Wording of the page"}',
    "gone_that_is_no_list": '{"result": "read", "gone": "Wording of the page"}',
    "gone_of_another_number_of_records": '{"result": "read", "gone": [[]]}',
    "gone_of_an_unknown_key": '{"result": "read", "gone": [[], ["Wording of the page"]]}',
}


@pytest.mark.parametrize("case", ANSWERS)
def test_an_answer_of_a_worker_that_is_not_in_its_form_is_not_used(case: str) -> None:
    check(glossary_reread.checked_answer(ANSWERS[case], 2) == {"result": "unread", "reason": "worker_failed"}, ANSWERS[case])


def declared_smaller(body: bytes, size: int) -> bytes:
    """The archive of one member with the uncompressed size in its headers changed to ``size``."""
    local, central = body.index(b"PK\x03\x04"), body.index(b"PK\x01\x02")
    changed = bytearray(body)
    struct.pack_into("<I", changed, local + 22, size)
    struct.pack_into("<I", changed, central + 24, size)
    return bytes(changed)


def packed(data: bytes, compression: int) -> bytes:
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w", compression) as target:
        target.writestr("readme.txt", data)
    return body.getvalue()


MEGABYTES = 1024 * 1024
ARCHIVES_THAT_GROW = {
    "member_larger_than_it_says": declared_smaller(packed(bytes(32 * MEGABYTES), zipfile.ZIP_DEFLATED), 10),
    "bzip2_member_larger_than_it_says": declared_smaller(packed(bytes(32 * MEGABYTES), zipfile.ZIP_BZIP2), 10),
}


@pytest.mark.parametrize("case", ARCHIVES_THAT_GROW)
def test_an_archive_member_is_never_unpacked_past_the_size_it_declares(case: str) -> None:
    """Called directly, because the run shows only that the page is unread: what the worker unpacked before it noticed is visible from inside only."""
    tracemalloc.start()
    try:
        with pytest.raises((glossary_reread.PageError, zipfile.BadZipFile)):
            glossary_reread.page_text(ARCHIVES_THAT_GROW[case], lambda body: "")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    check(peak < 8 * MEGABYTES, f"{peak} bytes were held")


TEXTS_PAST_THE_LIMIT = {
    "text": b"word " * 300,
    "json_values": json.dumps(["word"] * 300).encode(),
    "archive_members": archive(a_dot_txt=b"word " * 150, b_dot_txt=b"word " * 150),
    "pdf": b"%PDF-1.7",
}


class PdfOfManyWords:
    """A stand-in for the PDF reader of pypdf, which is not in the project's environment: two pages of text."""

    def __init__(self, _body: object) -> None:
        self.pages = [self, self]

    def extract_text(self) -> str:
        return "word " * 150


@pytest.mark.parametrize("case", TEXTS_PAST_THE_LIMIT)
def test_text_past_the_limit_is_refused_while_it_is_read(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """Called directly, because a page past the real limit would take gigabytes."""
    monkeypatch.setattr(glossary_reread, "MAX_TEXT", 1000)
    monkeypatch.setitem(sys.modules, "pypdf", SimpleNamespace(PdfReader=PdfOfManyWords))
    with pytest.raises(glossary_reread.PageError) as refused:
        glossary_reread.page_text(TEXTS_PAST_THE_LIMIT[case], glossary_reread.pdf_text)
    check(refused.value.reason == "too_large", refused.value.reason)


def without_a_page(root: Path, *forms: str) -> None:
    """Give the publisher's short forms ``forms`` the evidence of a publisher dictionary row in place of a page."""
    document = json.loads((root / GLOSSARY).read_text())
    for form in forms:
        row = {"file": "config/lakehouse/glossary_publisher_evidence.json", "quote": "a quote"}
        document["short_forms"][form] = {"meaning": "a quote", "origin": "publisher", "evidence": row}
    (root / GLOSSARY).write_text(json.dumps(document))


def test_a_publisher_entry_without_a_page_record_is_reported_under_its_own_result(root: Path) -> None:
    without_a_page(root, "bus", "oth")
    serve(root)
    code, output = run()
    check(code == glossary_reread.NO_PAGE_RECORD == 3, f"exit {code}\n{output}")
    expected = [{"form": form, "result": "no_page_record"} for form in ("bus", "oth")]
    report = report_of(root)
    check(report["not_confirmed"] == expected and report["without_page_record"] == 2 and report["records"] == 6, f"{report}")
    check("bus: no page record" in output and "oth: no page record" in output and "dbt" not in output, output)
    last = output.splitlines()[-1]
    check("6 of 6 records are on their page, from 6 pages; 2 publisher entries have no page record" in last, last)


def test_a_glossary_whose_publisher_entries_all_lack_a_page_record_is_still_reported(root: Path) -> None:
    document = json.loads((root / GLOSSARY).read_text())
    cited = [form for form, entry in glossary_reread.entries_of(document) if "url" in entry["evidence"]]
    row = {"file": "config/lakehouse/glossary_publisher_evidence.json", "quote": "a quote"}
    for section in (document["short_forms"], document["upper_case_forms"]):
        for entry in section.values():
            if "url" in entry["evidence"]:
                entry["evidence"] = dict(row)
    document["patterns"] = [entry | {"evidence": dict(row)} if "url" in entry["evidence"] else entry for entry in document["patterns"]]
    (root / GLOSSARY).write_text(json.dumps(document))
    serve(root)
    code, output = run()
    check(code == glossary_reread.NO_PAGE_RECORD, f"exit {code}\n{output}")
    report = report_of(root)
    check(report["pages"] == 0 and report["records"] == 0 and report["without_page_record"] == len(cited) > 0, f"{report}")
    check([result["form"] for result in report["not_confirmed"]] == cited, f"{report['not_confirmed']}")
    check(f"{len(cited)} publisher entries have no page record" in output.splitlines()[-1], output)


def test_a_glossary_without_any_publisher_entry_is_refused(root: Path) -> None:
    document = json.loads((root / GLOSSARY).read_text())
    for section in (document["short_forms"], document["upper_case_forms"]):
        for form in [form for form, entry in section.items() if entry["origin"] != "project"]:
            del section[form]
    document["patterns"] = [entry for entry in document["patterns"] if entry["origin"] == "project"]
    (root / GLOSSARY).write_text(json.dumps(document))
    code, output = run()
    check(code == 2 and "no page was read" in output and not (root / "out/report.json").exists(), f"exit {code}\n{output}")


def test_a_record_that_is_gone_outranks_an_entry_without_a_page_record(root: Path) -> None:
    without_a_page(root, "bus")
    write = json.loads((root / GLOSSARY).read_text())
    write["short_forms"]["zqi"]["evidence"]["quote"] = "Zebra Quality Number"
    (root / GLOSSARY).write_text(json.dumps(write))
    serve(root)
    code, output = run()
    check(code == 1 and "1 publisher entries have no page record" in output.splitlines()[-1], f"exit {code}\n{output}")


# The publisher entries of the committed glossary that rest on a publisher dictionary row, by name. The live run adds the first ones.
WITHOUT_A_PAGE_RECORD: list[str] = []


def test_the_committed_publisher_entries_without_a_page_record_are_pinned() -> None:
    document = json.loads((ROOT / GLOSSARY).read_text())
    entries = [*document["short_forms"].items(), *((entry["pattern"], entry) for entry in document["patterns"]), *document["upper_case_forms"].items()]
    found = [form for form, entry in entries if entry["origin"] == "publisher" and not entry["evidence"].get("url")]
    check(found == WITHOUT_A_PAGE_RECORD, f"{found}")
    check(glossary_reread.without_page_record(document) == found, "the run would report other entries")


@pytest.mark.parametrize(
    "url", ["http://a.example.gov/page", "https://c.example.gov/page", "https://a.example.gov:8443/page", with_user("x", "a.example.gov", "/page")]
)
def test_a_page_off_the_list_stops_the_run_before_any_request(root: Path, url: str) -> None:
    write_glossary(root, zqi=(url, "Zebra Quality Index", "ZQI"))
    serve(root, {url: reply(PAGES[PAGE])})
    code, output = run()
    check(code == 2 and f"no page was read: {url} is not an https page of a host in" in output, f"exit {code}\n{output}")
    check(not asked(root) and not (root / "out").exists(), f"{asked(root)}")


def test_an_output_in_the_config_folder_is_refused(root: Path) -> None:
    serve(root)
    code, output = run("--output", "config/lakehouse/glossary.json")
    check(code == 2 and "is in the config folder" in output and not asked(root), f"exit {code}\n{output}")
