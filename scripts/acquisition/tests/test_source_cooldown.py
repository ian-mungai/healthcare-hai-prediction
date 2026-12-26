"""A publisher's Retry-After delay becomes one stored per-source cooldown: both header forms, a stated default, a key form and a typed 429 per transport."""

from __future__ import annotations

import http.client
import json
import socket
from collections.abc import Iterator
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from botocore.exceptions import ClientError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError

from scripts.acquisition import (
    bls_api_transport,
    census_acs_api_contract,
    census_acs_api_transport,
    census_acs_tables_contract,
    census_acs_tables_transport,
    collect_census_acs_api,
    collect_census_acs_detailed,
    collect_census_acs_tables,
    collect_hud_api,
    collect_mmd_api,
    compare_mmd_api,
    hud_api_contract,
    hud_api_transport,
    rate_limit,
    source_cooldown,
)
from scripts.acquisition import capture_mode as mode
from scripts.acquisition.run_census_acs_tables_e2e import Reply, connection_class, dictionary
from scripts.acquisition.tests.test_mmd_fetch_retry import FakeSocket
from tests.support import check

NOW = datetime(2026, 11, 19, 4, 0, 0, tzinfo=UTC)
ROOT = "raw/"
CLIENT: Any = object()
HUD_PLAN = {"endpoint": hud_api_contract.ENDPOINT, "credential_reference": hud_api_contract.CREDENTIAL, "request_spacing_seconds": 1}
HUD_BATCH = {"id": "synthetic_hud", "type": next(iter(hud_api_contract.CROSSWALKS)), "query": "All", "year": 2024, "quarter": 1}
CENSUS_PLAN = {"endpoint": census_acs_api_contract.ENDPOINT, "credential_reference": "census_api_key", "request_spacing_seconds": 1}
CENSUS_BATCH = {"id": "synthetic_census", "table": census_acs_api_contract.TABLES[0]}
BLS_PLAN = {
    "endpoint": "https://api.bls.gov/publicAPI/v2/timeseries/data/",
    "credential_reference": "bls_api_key",
    "request_limit_24h": 450,
    "request_spacing_seconds": 1,
}
BLS_BATCH = {"id": "synthetic_bls", "series_ids": ["S1"], "start_year": 2020, "end_year": 2020}
TABLES_PLAN = {"credential_reference": "census_api_key", "request_spacing_seconds": 1}
TABLES_BATCH = next(item for item in census_acs_tables_contract.planned_batches() if item["table"] == "DP03")
# Each transport with its plan, its batch and the whole JSON bodies that it asks for, in order.
SHORT_CASES: dict[str, tuple[Any, dict, dict, list[bytes]]] = {
    "bls": (bls_api_transport, BLS_PLAN, BLS_BATCH, [b'{"status": "REQUEST_SUCCEEDED", "Results": {}}']),
    "hud": (hud_api_transport, HUD_PLAN, HUD_BATCH, [b'{"data": {"results": []}}']),
    "census": (census_acs_api_transport, CENSUS_PLAN, CENSUS_BATCH, [b'[["GEO_ID"], ["0500000US01001"]]']),
    "census_tables": (census_acs_tables_transport, TABLES_PLAN, TABLES_BATCH, [b'[["GEO_ID"], ["0500000US01001"]]', dictionary("DP03")]),
}


@pytest.mark.parametrize(
    ("header", "seconds"),
    [("3600", 3600), (" 120 ", 120), ("0", 0), ("999999", 999999), ("2678400", source_cooldown.MAX_SECONDS), ("9999999999", source_cooldown.MAX_SECONDS)],
)
def test_a_seconds_header_is_kept_as_the_publisher_named_it_up_to_the_bound(header: str, seconds: int) -> None:
    check(source_cooldown.retry_after_seconds(header, NOW) == (seconds, "seconds"), f"{header!r}")


def test_an_http_date_header_gives_the_whole_seconds_to_that_date_and_never_less() -> None:
    target = NOW + timedelta(seconds=7200)
    check(source_cooldown.retry_after_seconds(format_datetime(target, usegmt=True), NOW) == (7200, "http_date"), "the date form")
    check(
        source_cooldown.retry_after_seconds(format_datetime(target, usegmt=True), NOW + timedelta(milliseconds=400)) == (7200, "http_date"),
        "a part second rounds up",
    )


def test_an_http_date_in_the_past_means_no_delay() -> None:
    past = format_datetime(NOW - timedelta(seconds=30), usegmt=True)
    check(source_cooldown.retry_after_seconds(past, NOW) == (0, "http_date"), "no delay")


@pytest.mark.parametrize(
    "header",
    [None, "", "  ", "abc", "-5", "1.5", "1e3", "٣٠", "12345678901", "3600 seconds", "Wed, 32 Nov 2026 25:61:00 GMT", "Wed, 18 Nov 2026 19:00:00 -0000"],
)
def test_a_missing_or_malformed_header_gets_the_stated_default(header: str | None) -> None:
    check(source_cooldown.retry_after_seconds(header, NOW) == (source_cooldown.DEFAULT_SECONDS, "default"), f"{header!r}")
    check(source_cooldown.DEFAULT_SECONDS == 3600, "the stated default is one hour")


def test_a_date_names_a_delay_only_in_its_whole_form() -> None:
    """A date in the one form that a sender writes (RFC 9110, section 5.6.7) is read; each cut of it and each other spelling of the same time gets the
    default, so no delay is read from a part of a header."""
    target = NOW + timedelta(seconds=7200)
    date = format_datetime(target, usegmt=True)
    check(source_cooldown.retry_after_seconds(date, NOW) == (7200, "http_date"), f"the whole date {date}")
    cuts = {part for at in range(1, len(date)) for part in (date[:at], date[at:])}
    changes = [("GMT", "UTC"), ("GMT", "+0000"), ("GMT", "gmt"), (", ", ","), (", ", ",  "), ("GMT", "GMT 60"), (str(target.year), str(target.year)[2:])]
    spellings = {date.replace(old, new) for old, new in changes}
    spellings |= {date[5:], date[:3] + date[4:], "x" + date[1:], f"{date} (soon)", f"{date}, 60", f"60, {date}", target.ctime()}
    read = {text: source_cooldown.retry_after_seconds(text, NOW) for text in cuts | spellings}
    wrong = {text: delay for text, delay in read.items() if delay != (source_cooldown.DEFAULT_SECONDS, "default")}
    check(not wrong and len(read) > 60 and date not in read, f"{len(wrong)} of {len(read)} texts name a delay: {sorted(wrong.items())[:5]}")


def test_the_key_names_the_resume_time_and_run_and_sorts_in_time_order() -> None:
    key = source_cooldown.key(ROOT, "ACS", NOW + timedelta(seconds=3600), "ingestion_ab12cd34")
    check(key == "raw/ingestion_cooldowns/ACS/20261119T050000Z.ingestion_ab12cd34.json", key)
    later = source_cooldown.key(ROOT, "ACS", NOW + timedelta(days=1), "ingestion_ab12cd34")
    check(sorted([later, key]) == [key, later], "later resume times sort later")
    for bad in ("A/B", "", "a b", "../x"):
        with pytest.raises(source_cooldown.CooldownError):
            source_cooldown.key(ROOT, bad, NOW, "ingestion_ab12cd34")
    with pytest.raises(source_cooldown.CooldownError):
        source_cooldown.key(ROOT, "ACS", NOW, "bad run id")


def test_every_source_of_the_tracked_queue_can_name_a_cooldown_folder() -> None:
    queue = json.loads((Path(__file__).resolve().parents[3] / "config/acquisition/baseline_run/queue.json").read_text(encoding="utf-8"))["queue"]
    sources = {unit["source_id"] for unit in queue}
    check(sources and all(source_cooldown.prefix(ROOT, source) for source in sources), f"sources: {sorted(sources)}")


def test_the_latest_resume_time_is_the_largest_and_a_foreign_key_is_refused() -> None:
    keys = [source_cooldown.key(ROOT, "ACS", NOW + timedelta(seconds=n), f"run{n}") for n in (60, 7200, 600)]
    check(source_cooldown.latest(ROOT, "ACS", keys) == NOW + timedelta(seconds=7200), "the largest wins, so no later record shortens an earlier delay")
    check(source_cooldown.latest(ROOT, "ACS", []) is None, "no record means no cooldown")
    for bad in (
        "raw/ingestion_cooldowns/ACS/notes.txt",
        "raw/ingestion_cooldowns/HUD/20261119T050000Z.run1.json",
        "raw/ingestion_cooldowns/ACS/20261319T050000Z.run1.json",
    ):
        with pytest.raises(source_cooldown.CooldownError):
            source_cooldown.latest(ROOT, "ACS", [*keys, bad])


def test_the_stored_body_holds_the_normalized_delay_and_no_header_text() -> None:
    body = json.loads(source_cooldown.body("ACS", "ingestion_ab12cd34", NOW, 3600, "seconds", NOW + timedelta(seconds=3600)))
    check(
        body
        == {
            "kind": "source_cooldown",
            "schema_version": 1,
            "source_id": "ACS",
            "reason": "http_429",
            "run_id": "ingestion_ab12cd34",
            "observed_at_utc": "2026-11-19T04:00:00+00:00",
            "retry_after_seconds": 3600,
            "retry_after_form": "seconds",
            "not_before_utc": "2026-11-19T05:00:00+00:00",
        },
        str(body),
    )


class Store:
    """A bucket stand-in for the cooldown reads and writes of one root: a listing and create-once puts."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}


def stand_in(monkeypatch: pytest.MonkeyPatch, store: Store) -> Any:
    """A run with only what the cooldown functions read: storage, root, run ID and clock."""
    monkeypatch.setattr(mode, "list_objects", lambda _storage, prefix: [{"Key": key} for key in sorted(store.objects) if key.startswith(prefix)])

    def put(_run: Any, key: str, body: bytes) -> None:
        if key in store.objects and store.objects[key] != body:
            raise mode.RegistryError("The saved record differs")
        store.objects[key] = body

    monkeypatch.setattr(mode, "put_once", put)
    return SimpleNamespace(storage=None, root=ROOT, run_id="ingestion_ab12cd34", clock=lambda: NOW, holds=None)


def test_a_saved_cooldown_blocks_only_its_source_until_it_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store()
    run = stand_in(monkeypatch, store)
    until = mode.save_cooldown(run, "ACS", 3600, "seconds")
    check(until == NOW + timedelta(seconds=3600), "the resume time is the observation plus the delay")
    check(mode.cooldown_status(run, "ACS", NOW) == ("cooling", until), "blocked at once")
    check(mode.cooldown_status(run, "ACS", until - timedelta(seconds=1)) == ("cooling", until), "blocked one second before the end")
    check(mode.cooldown_status(run, "ACS", until) == ("open", None), "open at the resume time")
    check(mode.cooldown_status(run, "HUD", NOW) == ("open", None), "another source is not blocked")
    other_root: Any = SimpleNamespace(storage=None, root="ingestion_test/ingestion_x/")
    check(mode.cooldown_status(other_root, "ACS", NOW) == ("open", None), "another root has its own cooldowns")


def test_saving_the_same_cooldown_again_creates_nothing_new_and_a_different_one_at_that_key_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store()
    run = stand_in(monkeypatch, store)
    mode.save_cooldown(run, "ACS", 3600, "seconds")
    mode.save_cooldown(run, "ACS", 3600, "seconds")
    check(len(store.objects) == 1, f"one record after a retried save: {sorted(store.objects)}")
    (key,) = store.objects
    store.objects[key] = b"{}"
    with pytest.raises(mode.RegistryError):
        mode.save_cooldown(run, "ACS", 3600, "seconds")


def test_an_unreadable_listing_or_a_foreign_key_blocks_the_source(monkeypatch: pytest.MonkeyPatch) -> None:
    store = Store()
    run = stand_in(monkeypatch, store)
    store.objects["raw/ingestion_cooldowns/ACS/notes.txt"] = b"x"
    check(mode.cooldown_status(run, "ACS", NOW) == ("unreadable", None), "a key that is no cooldown record is not skipped over")

    def broken(_storage: Any, _prefix: str) -> list[dict]:
        raise mode.StorageError("listing failed", "AccessDenied")

    monkeypatch.setattr(mode, "list_objects", broken)
    check(mode.cooldown_status(run, "ACS", NOW) == ("unreadable", None), "a failed listing never allows a request")


SDK_FAILURES = [
    (ClientError({"Error": {"Code": "AccessDenied", "Message": "synthetic bucket detail"}}, "ListObjectsV2"), "AccessDenied"),
    (ClientError({"Error": {"Message": "synthetic"}}, "ListObjectsV2"), "request_failed"),
    (EndpointConnectionError(endpoint_url="https://s3.invalid"), "request_failed"),
    (ConnectTimeoutError(endpoint_url="https://s3.invalid"), "request_failed"),
    (ReadTimeoutError(endpoint_url="https://s3.invalid"), "request_failed"),
]


@pytest.mark.parametrize(("failure", "code"), SDK_FAILURES)
def test_a_listing_that_raises_an_sdk_error_is_a_sanitized_storage_error_and_the_cooldown_reads_as_unreadable(failure: Exception, code: str) -> None:
    def refuse(**_arguments: Any) -> dict:
        raise failure

    chosen = SimpleNamespace(
        client=SimpleNamespace(list_objects_v2=refuse), configuration={"data_bucket_name": "synthetic-bucket", "expected_account_id": "111111111111"}
    )
    with pytest.raises(mode.StorageError) as caught:
        mode.list_objects(chosen, "raw/ingestion_cooldowns/ACS/")
    check(caught.value.code == code, f"a fixed code: {caught.value.code}")
    check("synthetic" not in str(caught.value) and "s3.invalid" not in str(caught.value), f"no SDK text: {caught.value}")
    run: Any = SimpleNamespace(storage=chosen, root="raw/")
    check(mode.cooldown_status(run, "ACS", NOW) == ("unreadable", None), "the source is blocked, not skipped over and not a crash")


def test_a_typed_rate_limit_keeps_only_a_bounded_printable_header() -> None:
    check(rate_limit.RateLimited("120").retry_after == "120", "a plain header is kept")
    check(rate_limit.RateLimited(None).retry_after is None, "no header")
    check(not issubclass(rate_limit.RateLimited, ValueError), "a batch loop that holds a ValueError and goes on never swallows a rate limit")

    def kept(value: str) -> str | None:
        return rate_limit.from_response(SimpleNamespace(headers={"Retry-After": value})).retry_after

    check(kept("45") == "45", "read from a response")
    check(kept("x" * 500) is None, "a header over the bound is dropped")
    check(kept("4\n5") is None, "a header with control characters is dropped")
    check(kept("") is None, "an empty header is none")


ADAPTERS = [
    ("adapt_census_api", collect_census_acs_api),
    ("adapt_census_detailed", collect_census_acs_detailed),
    ("adapt_census_tables", collect_census_acs_tables),
    ("adapt_hud_api", collect_hud_api),
    ("adapt_mmd", collect_mmd_api),
]


@pytest.mark.parametrize(("adapter", "collector"), ADAPTERS)
def test_every_keyed_adapter_turns_a_typed_rate_limit_into_the_pausing_failure_with_the_normalized_delay(
    monkeypatch: pytest.MonkeyPatch, adapter: str, collector: Any
) -> None:
    for header, expected in (
        ("90", (90, "seconds")),
        (format_datetime(NOW + timedelta(seconds=600), usegmt=True), (600, "http_date")),
        (None, (3600, "default")),
    ):

        def limited(*_arguments: Any, header: str | None = header, **_keywords: Any) -> None:
            raise rate_limit.RateLimited(header)

        monkeypatch.setattr(collector, "execute", limited)
        monkeypatch.setattr(mode, "planned_item", lambda _run, _handler, _spec: ({}, {}))
        monkeypatch.setattr(mode, "client_for", lambda _run, _handler: None)
        run: Any = SimpleNamespace(api_request=None, clock=lambda: NOW, storage=None, holds=None)
        with pytest.raises(mode.RateLimit) as caught:
            getattr(mode, adapter)({"source_id": "SYNTHETIC"}, {"mmd": {"measure_id": "synthetic", "year": 2023}}, Path("."), run, None)
        check((caught.value.retry_after_seconds, caught.value.form) == expected, f"{adapter} {header!r}: {caught.value.retry_after_seconds}")
        check(str(caught.value) == "http_429", "the fixed reason that pauses the source")
    check("http_429" in mode.PAUSING, "that reason pauses")


def limited_reply(seconds: str | None) -> type:
    class Limited(Reply):
        def __init__(self) -> None:
            super().__init__(429, b"{}")
            self.headers = {} if seconds is None else {"Retry-After": seconds}

        def close(self) -> None:
            self.closed = True

    return Limited


def test_the_hud_transport_stops_at_a_429_without_a_retry_and_keeps_the_header(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sent: list[str] = []
    slept: list[float] = []
    reply = limited_reply("120")
    monkeypatch.setattr(hud_api_transport, "https_connection", connection_class(lambda _path: reply(), sent))
    monkeypatch.setattr(hud_api_transport.api_keys, "checked_read", lambda _client, _name, _label: "a" * 24)
    with pytest.raises(rate_limit.RateLimited) as caught:
        hud_api_transport.fetch(HUD_PLAN, HUD_BATCH, tmp_path, True, CLIENT, sleep=slept.append)
    check(caught.value.retry_after == "120" and len(sent) == 1 and slept == [], f"one attempt, no backoff: {sent} {slept}")


def test_the_census_api_transport_stops_at_a_429_without_a_retry_and_keeps_the_header(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sent: list[str] = []
    slept: list[float] = []
    reply = limited_reply(None)
    monkeypatch.setattr(census_acs_api_transport, "https_connection", connection_class(lambda _path: reply(), sent))
    monkeypatch.setattr(census_acs_api_transport.api_keys, "checked_read", lambda _client, _name, _label: "a" * 32)
    with pytest.raises(rate_limit.RateLimited) as caught:
        census_acs_api_transport.fetch(CENSUS_PLAN, CENSUS_BATCH, tmp_path, True, CLIENT, sleep=slept.append)
    check(caught.value.retry_after is None and len(sent) == 1 and slept == [], f"one attempt, no backoff: {sent} {slept}")


def test_the_mmd_request_stops_at_a_429_with_the_typed_outcome_and_keeps_the_header(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sent: list[str] = []
    reply = limited_reply("1800")
    monkeypatch.setattr(collect_mmd_api, "https_connection", connection_class(lambda _path: reply(), sent))
    with pytest.raises(rate_limit.RateLimited) as caught:
        collect_mmd_api.fetch(tmp_path, "page", "https://data.cms.gov/data-api/v1/mmd-tool/?measure=x", True)
    check(caught.value.retry_after == "1800" and len(sent) == 1, f"one request: {sent}")
    check(not list(tmp_path.iterdir()), "a rate limit stores no response and no metadata")


def test_a_server_error_of_either_transport_is_still_retried_three_times(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for module, label, plan, batch in (
        (hud_api_transport, "hud", HUD_PLAN, HUD_BATCH),
        (census_acs_api_transport, "census", CENSUS_PLAN, CENSUS_BATCH),
    ):
        sent: list[str] = []
        slept: list[float] = []
        monkeypatch.setattr(module, "https_connection", connection_class(lambda _path: Reply(503, b"{}"), sent))
        monkeypatch.setattr(module.api_keys, "checked_read", lambda _client, _name, _label: "a" * 32)
        with pytest.raises(module.RetryableRequest):
            module.fetch(plan, batch, tmp_path / label, True, CLIENT, sleep=slept.append)
        check(len(sent) == 3 and slept == [2, 4], f"{label}: three attempts with the two backoffs: {len(sent)} {slept}")


def reply_with(body: bytes, *fields: str) -> Any:
    """A real ``http.client`` reply with the header FIELDS, whose connection ends after BODY."""
    head = "".join(f"{field}\r\n" for field in ("HTTP/1.1 200 OK", "Content-Type: application/json", *fields, ""))
    reply = http.client.HTTPResponse(cast(socket.socket, FakeSocket(head.encode() + body)))
    reply.begin()
    return reply


# The ways a reply can declare one body length. ``http.client`` itself reads only the first of them and drops the length of the last.
LENGTH_FIELDS = {
    "one_field": ("Content-Length: {0}",),
    "repeated_fields": ("Content-Length: {0}", "Content-Length: {0}"),
    "comma_list": ("Content-Length: {0}, {0}",),
    "leading_zeros": ("Content-Length: 0000000000000000{0}",),
    "thousands_of_zeros": ("Content-Length: " + "0" * 5000 + "{0}",),
    "zeros_in_one_of_two": ("Content-Length: {0}, 0000000000000000{0}",),
}


def declared(body: bytes, length: int, form: str = "one_field") -> Any:
    """A real ``http.client`` reply that declares LENGTH bytes in FORM and whose connection ends after BODY."""
    return reply_with(body, *(field.format(length) for field in LENGTH_FIELDS[form]))


def short_world(monkeypatch: pytest.MonkeyPatch, module: Any, replies: Iterator[Any]) -> list[str]:
    sent: list[str] = []
    monkeypatch.setattr(module, "https_connection", connection_class(lambda _path: next(replies), sent))
    monkeypatch.setattr(module.api_keys, "checked_read", lambda _client, _name, _label: "a" * 32)
    return sent


@pytest.mark.parametrize("form", sorted(LENGTH_FIELDS))
@pytest.mark.parametrize("observed", [False, True], ids=["direct", "observed"])
@pytest.mark.parametrize("name", sorted(SHORT_CASES))
def test_a_body_shorter_than_its_declared_length_is_tried_again(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str, observed: bool, form: str) -> None:
    module, plan, batch, bodies = SHORT_CASES[name]
    # Every body is cut once. The cut body is whole JSON of the right type, so only the missing bytes show the cut.
    replies = [reply for body in bodies for reply in (declared(body, len(body) + 600, form), declared(body, len(body), form))]
    sent = short_world(monkeypatch, module, iter(replies))
    slept: list[float] = []
    with mode.observing(mode.Observer(10**9)) if observed else nullcontext():
        module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=slept.append)
    check(len(sent) == 2 * len(bodies) and slept == [2, 1] * len(bodies), f"one more try for each cut body, then the spacing: {len(sent)} {slept}")


@pytest.mark.parametrize("name", sorted(SHORT_CASES))
def test_a_body_that_is_short_on_every_try_fails_after_three_and_is_never_saved(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str) -> None:
    module, plan, batch, bodies = SHORT_CASES[name]
    sent = short_world(monkeypatch, module, (declared(bodies[0], len(bodies[0]) + 600) for _ in range(9)))
    slept: list[float] = []
    with pytest.raises(bls_api_transport.RetryableRequest, match="network"):
        module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=slept.append)
    check(len(sent) == 3 and slept == [2, 4], f"three tries with the two backoffs: {len(sent)} {slept}")
    check(not [path for path in (tmp_path / "batches").rglob("*") if path.is_file()], "no part of a short body was saved")


def test_a_body_over_the_size_limit_is_refused_and_not_tried_again_as_a_short_one(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module, plan, batch, bodies = SHORT_CASES["census_tables"]
    monkeypatch.setattr(module, "DATA_CAP", 10)
    sent = short_world(monkeypatch, module, (declared(bodies[0], len(bodies[0])) for _ in range(9)))
    with pytest.raises(ValueError, match="Census response size rejected"):
        module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=lambda _seconds: None)
    check(len(sent) == 1, f"one request: {sent}")


@pytest.mark.parametrize("name", sorted(SHORT_CASES))
@pytest.mark.parametrize(
    "fields",
    [
        ("Content-Length: {0}", "Content-Length: {1}"),
        ("Content-Length: {0}, {1}",),
        ("Content-Length: {0},",),
        ("Content-Length: +{0}",),
        ("Content-Length: {0}.0",),
        ("Content-Length: -1",),
        ("Content-Length: ²",),
        ("Content-Length:",),
        ("Content-Length: " + "9" * 5000,),
        ("Content-Length: " + "9" * 19,),
        ("Content-Length: 0000000000000000{0}, {1}",),
        ("Content-Length: 00000000 {0}",),
    ],
    ids=[
        "repeated_conflict",
        "list_conflict",
        "empty_item",
        "sign",
        "fraction",
        "negative",
        "superscript",
        "empty",
        "too_many_digits",
        "one_digit_too_many",
        "conflict_after_zeros",
        "space_after_zeros",
    ],
)
def test_a_length_that_is_not_one_whole_number_is_refused_and_not_tried_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str, fields: tuple[str, ...]
) -> None:
    module, plan, batch, bodies = SHORT_CASES[name]
    # The body is whole and valid, so only its declared length is wrong.
    body = bodies[0]
    sent = short_world(monkeypatch, module, (reply_with(body, *(field.format(len(body), len(body) + 600) for field in fields)) for _ in range(9)))
    with pytest.raises(ValueError, match="^Reply declares no single whole Content-Length$"):
        module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=lambda _seconds: None)
    check(len(sent) == 1, f"one request: {sent}")
    check(not [path for path in (tmp_path / "batches").rglob("*") if path.is_file()], "nothing was saved")


def test_a_body_longer_than_its_combined_length_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    module, plan, batch, bodies = SHORT_CASES["bls"]
    sent = short_world(monkeypatch, module, (declared(bodies[0], len(bodies[0]) - 1, "comma_list") for _ in range(9)))
    with pytest.raises(ValueError, match="^Reply body is longer than its Content-Length$"):
        module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=lambda _seconds: None)
    check(len(sent) == 1, f"one request: {sent}")


@pytest.mark.parametrize("name", sorted(SHORT_CASES))
@pytest.mark.parametrize(
    "fields", [(), ("Transfer-Encoding: chunked",), ("Transfer-Encoding: chunked", "Content-Length: 5, 6")], ids=["none", "chunked", "both"]
)
def test_a_reply_without_a_length_or_with_a_chunked_body_is_accepted_as_before(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str, fields: tuple[str, ...]
) -> None:
    module, plan, batch, bodies = SHORT_CASES[name]
    wire = [b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body) if fields else body for body in bodies]
    sent = short_world(monkeypatch, module, iter([reply_with(body, *fields) for body in wire]))
    module.fetch(plan, batch, tmp_path, True, CLIENT, sleep=lambda _seconds: None)
    check(len(sent) == len(bodies), f"one request for each body: {sent}")


@pytest.mark.parametrize("form", sorted(LENGTH_FIELDS))
def test_the_comparison_collector_refuses_a_short_list_and_saves_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, form: str) -> None:
    body, sent = b'[{"fips": "1001"}]', list[str]()
    replies = iter([declared(body, len(body) + 600, form), declared(body, len(body), form)])
    monkeypatch.setattr(compare_mmd_api, "https_connection", connection_class(lambda _path: next(replies), sent))
    url = "https://data.cms.gov/data-api/v1/mmd-tool/?measure=x"
    with pytest.raises(http.client.IncompleteRead):
        compare_mmd_api.api_bytes(tmp_path, 2020, url, True)
    check(not list(tmp_path.rglob("*")), "no part of a short list was saved")
    check(compare_mmd_api.api_bytes(tmp_path, 2020, url, True)[0] == body, "a whole list is saved")
