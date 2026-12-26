"""A stalled MMD response is retried inside the fetch, so one transient timeout neither fails a unit nor pauses a split source.

Failure modes written before the code (fresh ingestion a043fc2a paused MMD after three simultaneous 25 s timeouts and left 841 units unattempted):

1. A response that stalls past the socket timeout ends the unit at the first try, although the ACS, HUD and BLS transports retry the same failure.
2. The first failed unit of a sub-lane pauses the whole split source, and its two peers pause with it, for a failure that one more try would have cleared.
3. A retry has no end: a response that always stalls keeps the unit open. Three tries, with waits of 2 s and 4 s between them, are all there are.
4. A retry repeats a request that must not be repeated: a 429 (the cooldown is the answer) or a rejected answer (wrong status, body no list).
5. The socket timeout is the fixed 25 s of the old code, or a case cannot make it short.
6. A failed try leaves its connection open, so its slot of the capped host stays held.
7. A final protocol error (two stalls, then a cut chunked body) escapes the capture loop: no failed unit and no shared pause.
8. A try that was cut short is not charged to the byte cap, so retries pass the cap that one read could not.
9. The response of a failed try (a 503) stays open through the wait before the next try.
10. A peer's hold that lands during the wait ends the unit as not attempted, although its first request was sent.
11. A durable attempt budget of two sends makes the third wait and then replaces the transport failure with the budget failure.
12. A read that a timeout cut off charges nothing, although its buffered bytes arrived, so the retries pass the cap. It charges a fixed reserve instead (the
    size of the cut-off read, at least 8 KiB; owner rule 16), which counts against the cap only.
13. The reserve enters the recorded bytes, so the publisher ledger settles more than the body bytes; or a whole chunked answer charges its framing.
14. The cut-off read is the whole 16 MiB body read, so one timeout reserves 16 MiB instead of about 8 KiB. Bodies are read in parts of at most 8 KiB, and a
    body of several parts is still recorded whole and still refused at the cap.
15. A connection reset in the middle of a body read charges nothing, although it cut the read as a timeout does.
16. A cut in the framing of a chunked answer (the separator after a whole chunk) records the framing byte as body, so a retry that fits is refused.
17. A file read cut in a later part loses the body bytes of the earlier parts from its partial file and its byte count.
18. An answer with ``Connection: close`` returns its host slot when ``getresponse`` hands the connection to the response, before its body is read, so a peer
    process opens one more request to the capped host than the cap allows.
19. An answer with a length header that ends before that length (``http.client`` returns the short body without an error) is accepted as a whole JSON list.
20. The response and its metadata are two writes, so a stop between them leaves a half pair, and the next run refuses the unit for good instead of treating
    the half pair as absent and asking again.
21. A saved response under a redownload boundary is removed or written through a symlinked folder, so a file outside the state root is deleted before the
    write refuses the path.
22. Two writers of the same response, both after a miss, publish file by file, so the saved pair holds one writer's body and the other's metadata.
23. A writer that missed before a peer saved the response replaces the saved response, so a reader that already used it later reads another answer.
24. A 503 answer with ``Connection: close`` that the transport never reads stays open after the connection's close, so its host slot stays held through the
    wait before the next try and a peer process waits for it.
25. The slot of a request is returned only when its response is closed, not when its body was read to the end, so a peer waits while the answer is parsed.
26. A connection that fails to be made keeps the slot it took through the wait before the next try.
27. A pair of the earlier two-file layout is read before the record, so a writer of that layout that missed before the record was saved changes the answer
    with a late pair, and a pair whose body does not match its metadata hides a whole record.
28. A read that asks for exactly the rest of a fixed-length body ends it (``http.client`` reports the response closed), yet the slot stays taken until a
    further empty read.
29. The interrupted-write case forks the pytest process while its other threads run and waits for the child without a deadline.
30. A reader that found no record, before a writer published one and a writer of the earlier layout its late pair, reads that pair: it returns the late
    answer, or refuses the key when the pair does not match.
31. A county answer without a whole state is stored as complete, because its three probes read the same partial table.
32. A denominator cell that is a list or an object, or a body nested too deeply for the parser, ends the lane instead of the one unit.

The publisher is a stand-in that answers the MMD route and stalls on a script. The collector, capture loop, sub-lane holds and storage checks are real.
"""

from __future__ import annotations

import http.client
import io
import json
import os
import socket
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collect_mmd_api as collector
from scripts.acquisition import collection_layout, lane_shared, publisher_lanes, rate_limit, redownload_controls, s3_store, transport
from scripts.acquisition import mmd_api_contract as contract
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import mmd_world
from scripts.acquisition.tests import test_capture_mode as capture_cases
from scripts.acquisition.tests.mmd_world import API_MEASURE, Cms, Connection, Response, World
from scripts.process import run_command
from tests.support import check

STALL, UNAVAILABLE, LIMITED, CUT, REAL_CUT, HOLD, REAL_STALL, IMPROPER, REAL_OK, REAL_RESET, REAL_BIG, REAL_FRAMING_CUT, REAL_SHORT = (
    "stall",
    "503",
    "429",
    "cut",
    "real_cut",
    "hold",
    "real_stall",
    "improper",
    "real_ok",
    "real_reset",
    "real_big",
    "real_framing_cut",
    "real_short",
)
# A chunked answer that stops inside its first chunk: the real parser reports the 5 bytes in the cause of an IncompleteRead whose own bytes are empty.
CUT_ANSWER = b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\na\r\n[{"a"'
PARTIAL = b'[{"a"'
stand_in_modes = capture_cases.stand_in_modes


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)


class StallingFile(io.BytesIO):
    """The read side of a socket that sent its bytes and then went silent: every read past them times out."""

    error: type[OSError] = TimeoutError

    def read(self, size: int | None = -1) -> bytes:
        data = super().read(size)
        if not data and size != 0:
            raise self.error("timed out")
        return data

    def readline(self, size: int | None = -1) -> bytes:
        data = super().readline(size)
        if not data:
            raise self.error("timed out")
        return data

    def readinto(self, buffer: Any) -> int:
        count = super().readinto(buffer)
        if not count:
            raise self.error("timed out")
        return count


class ResettingFile(StallingFile):
    """The read side of a socket that sent its bytes and then was reset by the peer."""

    error = ConnectionResetError


class FakeSocket:
    """The socket under a real ``http.client.HTTPResponse``: the bytes that the server sent before it stopped."""

    def __init__(self, data: bytes, file: type[io.BytesIO] = io.BytesIO) -> None:
        self.data, self.file = data, file

    def makefile(self, mode: str) -> io.BytesIO:
        return self.file(self.data)


class Scripted(Response):
    def __init__(self, status: int, cut: bool = False) -> None:
        super().__init__(b"[]")
        self.status, self.cut = status, cut

    def read(self, size: int = -1) -> bytes:
        if self.cut:
            raise http.client.IncompleteRead(PARTIAL)
        return super().read(size)


class ScriptedConnection(Connection):
    def __init__(self, cms: Flaky, timeout: float) -> None:
        super().__init__(cms)
        self.flaky, self.timeout, self.closed = cms, timeout, False

    def getresponse(self) -> Response:
        behavior = self.flaky.next_behavior(self.target)
        if behavior == STALL:
            raise TimeoutError("timed out")
        if behavior == HOLD:
            with self.flaky.lock:
                self.flaky.holding += 1
                if self.flaky.holding == 2:
                    self.flaky.two_held.set()
            check(self.flaky.gate.wait(timeout=30), "the held request was never released")
        if behavior == IMPROPER:
            raise http.client.CannotSendRequest("Request-sent")
        if behavior in {REAL_CUT, REAL_STALL, REAL_OK, REAL_RESET, REAL_BIG, REAL_FRAMING_CUT, REAL_SHORT}:
            raw = {
                REAL_CUT: CUT_ANSWER,
                REAL_STALL: STALL_ANSWER,
                REAL_OK: OK_ANSWER,
                REAL_RESET: STALL_ANSWER,
                REAL_BIG: BIG_ANSWER,
                REAL_FRAMING_CUT: FRAMING_CUT_ANSWER,
                REAL_SHORT: SHORT_ANSWER,
            }[behavior]
            file = {REAL_STALL: StallingFile, REAL_RESET: ResettingFile}.get(behavior, io.BytesIO)
            response: Any = http.client.HTTPResponse(cast(socket.socket, FakeSocket(raw, file)))
            response.begin()
        else:
            response = Scripted(int(behavior)) if behavior in {UNAVAILABLE, LIMITED} else Scripted(200, cut=True) if behavior == CUT else self.response
        response.target = self.target
        self.flaky.responses.append(response)
        return response

    def request(self, method: str, target: str, headers: dict | None = None) -> None:
        self.target = target
        with self.flaky.lock:
            self.flaky.peak = max(self.flaky.peak, sum(not connection.closed for connection in self.flaky.connections))
        super().request(method, target, headers)

    def close(self) -> None:
        self.closed = True


class Flaky(Cms):
    """The MMD API of the world, answering each target by its script: the n-th request of a target takes the n-th behavior, then the answer."""

    def __init__(self, script: list[str] | None = None, per_target: bool = False, by_target: dict[str, list[str]] | None = None) -> None:
        super().__init__()
        self.script, self.per_target, self.by_target = script or [], per_target, by_target or {}
        self.seen: dict[str, int] = {}
        self.calls = 0
        self.connections: list[ScriptedConnection] = []
        self.responses: list[Response] = []
        self.lock = threading.Lock()
        self.holding = self.peak = 0
        self.gate, self.two_held = threading.Event(), threading.Event()

    def connect(self, netloc: str, timeout: float = 0) -> ScriptedConnection:
        check(netloc == "data.cms.gov", f"one host: {netloc}")
        connection = ScriptedConnection(self, timeout)
        self.connections.append(connection)
        return connection

    def next_behavior(self, target: str) -> str | None:
        with self.lock:
            key = target if self.per_target or self.by_target else ""
            count = self.seen.get(key, 0)
            self.seen[key] = count + 1
            self.calls += 1
            script = next((items for name, items in self.by_target.items() if name in target), self.script)
        return script[count] if count < len(script) else None


def world_with(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: list[str]) -> tuple[World, Flaky, list[float]]:
    world = World(tmp_path, monkeypatch)
    flaky = Flaky(script)
    monkeypatch.setattr(http.client, "HTTPSConnection", flaky.connect)
    waits: list[float] = []
    # The waits between tries are recorded and not slept. ``raising=False``: the old code has no such name and must fail on its behavior.
    monkeypatch.setattr(collector, "SLEEP", waits.append, raising=False)
    return world, flaky, waits


def test_a_stalled_first_response_is_retried_and_the_capture_completes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [STALL])
    receipt = world.capture_api(API_MEASURE, tmp_path / "state")
    check(receipt.is_file(), "the capture completed after one stalled try")
    check(waits == [2], f"one wait of 2 s before the second try: {waits}")
    # One stalled try, then the main request and its three probes.
    check(flaky.calls == 5 and len(flaky.connections) == 5, f"{flaky.calls} {len(flaky.connections)}")
    check(all(connection.closed for connection in flaky.connections), "every try closed its connection, the stalled one too")


def test_two_stalls_in_a_row_are_retried_with_waits_of_two_and_four_seconds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [STALL, STALL])
    check(world.capture_api(API_MEASURE, tmp_path / "state").is_file(), "the third try answered")
    check(waits == [2, 4], f"{waits}")


def test_a_stall_on_every_try_still_fails_the_unit_after_exactly_three_tries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [STALL] * 50)
    with pytest.raises(TimeoutError):
        world.capture_api(API_MEASURE, tmp_path / "state")
    check(flaky.calls == 3 and len(flaky.connections) == 3, f"three tries and no more: {flaky.calls}")
    check(waits == [2, 4], f"no wait after the last try: {waits}")
    check(all(connection.closed for connection in flaky.connections), "no connection stays open")
    check(not list((tmp_path / "state").rglob("main.json")), "nothing was saved for the failed request")


def test_an_unavailable_answer_is_retried_like_a_stall(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [UNAVAILABLE])
    check(world.capture_api(API_MEASURE, tmp_path / "state").is_file(), "the second try answered")
    check(waits == [2], f"{waits}")


def test_an_unavailable_answer_on_every_try_ends_with_the_status_failure_of_the_old_code(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [UNAVAILABLE] * 50)
    with pytest.raises(Exception, match="MMD response status/type failed: 503"):
        world.capture_api(API_MEASURE, tmp_path / "state")
    check(flaky.calls == 3 and waits == [2, 4], f"{flaky.calls} {waits}")


def test_a_rate_limit_is_never_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [LIMITED] * 50)
    with pytest.raises(rate_limit.RateLimited):
        world.capture_api(API_MEASURE, tmp_path / "state")
    check(flaky.calls == 1 and waits == [], f"one request and no wait: {flaky.calls} {waits}")


def test_a_rejected_body_is_never_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [])
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b'{"not": "a list"}')
    with pytest.raises(Exception, match="Invalid or oversized MMD response"):
        world.capture_api(API_MEASURE, tmp_path / "state")
    check(flaky.calls == 1 and waits == [], f"one request and no wait: {flaky.calls} {waits}")


def test_a_county_answer_without_a_state_of_the_reviewed_year_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, _ = world_with(tmp_path, monkeypatch, [])
    whole = Cms.rows
    # The table still has more than two rows and its probes agree with it, so only its states show that it is partial.
    monkeypatch.setattr(Cms, "rows", lambda self, condition: [row for row in whole(self, condition) if not row["fips"].startswith("72")])
    with pytest.raises(ValueError, match="MMD county response lacks a state of the reviewed year"):
        world.capture_api(API_MEASURE, tmp_path / "state")
    check(flaky.calls == 4 and not list((tmp_path / "state").rglob("receipt.json")), f"the main request and its probes, and no capture: {flaky.calls}")


def test_the_socket_timeout_is_sixty_seconds_and_a_case_can_shorten_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, _ = world_with(tmp_path, monkeypatch, [])
    world.capture_api(API_MEASURE, tmp_path / "long")
    check({connection.timeout for connection in flaky.connections} == {60}, f"the reviewed timeout: {[c.timeout for c in flaky.connections]}")
    flaky.connections.clear()
    monkeypatch.setattr(collector, "REQUEST_SECONDS", 0.25, raising=False)
    world.capture_api(mmd_world.MOVED_MEASURE, tmp_path / "short")
    check({connection.timeout for connection in flaky.connections} == {0.25}, f"the case's timeout: {[c.timeout for c in flaky.connections]}")


# The capture loop: six units in three sub-lanes of one split source, the first request of each unit stalling once.

URL = "https://data.cms.gov/data-api/v1/mmd-tool/?measure={year}"


def stalling_adapter(folder_of_fetches: Path) -> Any:
    """The collector stand-in of the capture-mode cases, with the real MMD request in front of it: the unit's own API request is made by ``fetch``."""

    def adapt(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, opener: Any) -> Path:
        year = spec["mmd"]["year"]
        with mode.mmd_transport_errors():
            collector.fetch(folder_of_fetches / str(year), "main", URL.format(year=year), True)
        return capture_cases.mmd_adapter(unit, spec, folder, run, opener)

    return adapt


@pytest.mark.usefixtures("stand_in_modes")
def test_a_stall_on_the_first_response_of_each_sub_lane_pauses_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HAI_CAPTURE_ROOT", capture_cases.ROOT)
    flaky = Flaky([STALL], per_target=True)
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    waits: list[float] = []
    monkeypatch.setattr(collector, "SLEEP", waits.append, raising=False)
    # A request the stand-in answers with a list, whatever the target.
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: json.dumps([{"fips": "01001"}]).encode())
    names = [f"mmd_{number}.csv" for number in range(1, 7)]
    world = capture_cases.World(tmp_path, names)
    specs = json.loads((tmp_path / "capture_specs.json").read_text())["specs"]
    for unit, spec, year in zip(world.units, specs.values(), range(2012, 2018), strict=True):
        unit["mode"] = "mmd_api"
        spec |= {"mode": "mmd_api", "mmd": {"measure_id": API_MEASURE, "year": year}}
    world.write_inputs(specs)
    holds = tmp_path / "holds"
    adapters = {"mmd_api": stalling_adapter(tmp_path / "fetches")}
    results = [
        world.run(adapters=adapters, sources=frozenset({capture_cases.SOURCE}), part=(index, 3), holds=lane_shared.Holds(holds, f"mmd_{index + 1}"))
        for index in range(3)
    ]
    completed = sum(len(found["units"]["completed"]) for found in results)
    failed = [item for found in results for item in found["units"]["failed"]]
    paused = [name for found in results for name in found["units"]["paused_not_attempted"]]
    check(not failed and not paused, f"no unit failed and none was left paused: failed {failed} paused {len(paused)}")
    check(completed == 6, f"all six units completed: {completed}")
    check(all(found["units"]["paused_sources"] == [] for found in results), f"no source paused: {[f['units']['paused_sources'] for f in results]}")
    check(not list(holds.rglob("*.json")), "no hold file was made")
    check(waits == [2] * 6, f"each unit waited once: {waits}")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_unit_that_stalls_on_all_three_tries_fails_and_pauses_the_source_as_before(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HAI_CAPTURE_ROOT", capture_cases.ROOT)
    flaky = Flaky([STALL] * 50, per_target=True)
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(collector, "SLEEP", lambda seconds: None, raising=False)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: json.dumps([{"fips": "01001"}]).encode())
    world = capture_cases.World(tmp_path, ["mmd_1.csv", "mmd_2.csv"])
    specs = json.loads((tmp_path / "capture_specs.json").read_text())["specs"]
    for unit, spec, year in zip(world.units, specs.values(), range(2012, 2014), strict=True):
        unit["mode"] = "mmd_api"
        spec |= {"mode": "mmd_api", "mmd": {"measure_id": API_MEASURE, "year": year}}
    world.write_inputs(specs)
    found = world.run(adapters={"mmd_api": stalling_adapter(tmp_path / "fetches")})
    check([item["reason"] for item in found["units"]["failed"]] == ["timeout"], f"the unit failed with its reason: {found['units']['failed']}")
    check(found["units"]["paused_sources"] == [capture_cases.SOURCE] and len(found["units"]["paused_not_attempted"]) == 1, f"{found['units']}")
    check(flaky.calls == 3, f"exactly three tries: {flaky.calls}")


# Round 2: the capture boundary, the byte cap, the open response, the peer hold and the durable attempt budget.


# A whole chunked answer: the 2-byte list [] in two chunks, with the framing around them.
OK_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n[\r\n1\r\n]\r\n0\r\n\r\n"
# A chunked answer whose first chunk (5 bytes) arrived whole, then silence.
STALL_ANSWER = b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n5\r\n[{"a"\r\n'
# A whole answer of 20001 body bytes with a length header: three reads of at most 8 KiB.
BIG_BODY = b"[" + b",".join(b"1" for _ in range(10000)) + b"]"
BIG_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s" % (len(BIG_BODY), BIG_BODY)


def lane_world(tmp_path: Path, count: int) -> capture_cases.World:
    """A frozen queue of COUNT MMD units of one source, one year each, for the capture loop."""
    world = capture_cases.World(tmp_path, [f"mmd_{number}.csv" for number in range(1, count + 1)])
    specs = json.loads((tmp_path / "capture_specs.json").read_text())["specs"]
    for unit, spec, year in zip(world.units, specs.values(), range(2012, 2012 + count), strict=True):
        unit["mode"] = "mmd_api"
        spec |= {"mode": "mmd_api", "mmd": {"measure_id": API_MEASURE, "year": year}}
    world.write_inputs(specs)
    return world


def serve(monkeypatch: pytest.MonkeyPatch, flaky: Flaky, waits: Any) -> None:
    monkeypatch.setenv("HAI_CAPTURE_ROOT", capture_cases.ROOT)
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(collector, "SLEEP", waits, raising=False)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: json.dumps([{"fips": "01001"}]).encode())


@pytest.mark.usefixtures("stand_in_modes")
def test_two_stalls_then_a_cut_body_fail_the_unit_and_pause_the_source_for_every_sub_lane(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    serve(monkeypatch, Flaky([STALL, STALL, CUT], per_target=True), lambda seconds: None)
    world = lane_world(tmp_path, 4)
    holds = tmp_path / "holds"
    adapters = {"mmd_api": stalling_adapter(tmp_path / "fetches")}
    first = world.run(adapters=adapters, sources=frozenset({capture_cases.SOURCE}), part=(0, 2), holds=lane_shared.Holds(holds, "mmd_1"))
    check([item["reason"] for item in first["units"]["failed"]] == ["http_protocol_error"], f"the cut body is a failed unit: {first['units']}")
    check(first["units"]["paused_sources"] == [capture_cases.SOURCE], f"the lane paused the source: {first['units']['paused_sources']}")
    check(len(list(holds.rglob("*.json"))) == 1, "one hold file for the peer lanes")
    second = world.run(adapters=adapters, sources=frozenset({capture_cases.SOURCE}), part=(1, 2), holds=lane_shared.Holds(holds, "mmd_2"))
    check(len(second["units"]["completed"]) == 0 and len(second["units"]["paused_not_attempted"]) == 2, f"the peer lane sent nothing: {second['units']}")


MALFORMED = {
    "a list in a denominator cell": (json.dumps([{"dencat": ["5"]}] * 3).encode(), "Unknown denominator token requires review"),
    "an object in a denominator cell": (json.dumps([{"dencat": {"5": 1}}] * 3).encode(), "Unknown denominator token requires review"),
    "a body nested too deeply": (b"[" * 200_000 + b"]" * 200_000, "Invalid or oversized MMD response"),
}


@pytest.mark.usefixtures("stand_in_modes")
@pytest.mark.parametrize("kind", sorted(MALFORMED))
def test_a_malformed_answer_ends_as_one_failed_unit_and_the_lane_goes_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str) -> None:
    serve(monkeypatch, Flaky(), lambda seconds: None)
    malformed, message = MALFORMED[kind]
    parameters = dict.fromkeys(contract.FIELDS, ".") | {"geography": "c"}
    row = parameters | {"dencat": "5", "rate": "1"}
    rows = [row | {"fips": f"{1001 + number:05}"} for number in range(3)]
    if malformed.startswith(b"[{"):
        malformed = json.dumps([whole | cells for whole, cells in zip(rows, json.loads(malformed), strict=True)]).encode()
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: malformed if target.endswith("2013") else json.dumps(rows).encode())

    def adapt(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, opener: Any) -> Path:
        year = spec["mmd"]["year"]
        raw, _ = collector.fetch(tmp_path / "fetches" / str(year), "main", URL.format(year=year), True)
        contract.validate_rows(raw, parameters)
        return capture_cases.mmd_adapter(unit, spec, folder, run, opener)

    world = lane_world(tmp_path, 3)
    units = world.run(adapters={"mmd_api": adapt})["units"]
    check([item["snapshot_id"] for item in units["failed"]] == [world.units[1]["snapshot_id"]], f"only the malformed unit failed: {units['failed']}")
    check(units["failed"][0]["detail"] == message, f"with the refusal of the contract: {units['failed']}")
    check(len(units["completed"]) == 2 and not units["paused_not_attempted"], f"the unit after it ran: {units}")


def test_a_cut_chunk_counts_against_the_byte_cap_through_the_reserve_and_is_not_recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_CUT])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    observer = mode.Observer(6)
    with mode.observing(observer), pytest.raises(mode.ContractFailure, match="byte_cap_exceeded"):
        collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(observer.bytes == 0 and observer.charged == RESERVE, f"the cut chunk is charged through the reserve: {observer.bytes} {observer.charged}")


def test_the_response_of_a_failed_try_is_closed_before_the_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, _ = world_with(tmp_path, monkeypatch, [UNAVAILABLE])
    closed_at_wait: list[list[bool]] = []
    monkeypatch.setattr(collector, "SLEEP", lambda seconds: closed_at_wait.append([item.closed for item in flaky.responses]), raising=False)
    check(world.capture_api(API_MEASURE, tmp_path / "state").is_file(), "the second try answered")
    check(closed_at_wait == [[True]], f"the 503 response was closed when the wait began: {closed_at_wait}")
    check(all(item.closed for item in flaky.responses), "every response is closed at the end")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_peer_hold_during_the_wait_leaves_the_unit_attempted_and_stops_the_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    holds = tmp_path / "holds"

    def peer_holds(seconds: float) -> None:
        lane_shared.Holds(holds, "mmd_2").make(capture_cases.SOURCE, "http_429")

    flaky = Flaky([STALL], per_target=True)
    serve(monkeypatch, flaky, peer_holds)
    world = lane_world(tmp_path, 4)
    found = world.run(
        adapters={"mmd_api": stalling_adapter(tmp_path / "fetches")},
        sources=frozenset({capture_cases.SOURCE}),
        part=(0, 2),
        holds=lane_shared.Holds(holds, "mmd_1"),
    )
    first = world.units[0]["snapshot_id"]
    check(first not in found["units"]["paused_not_attempted"], f"the unit sent a request, so it is not a not attempted unit: {found['units']}")
    check([item["snapshot_id"] for item in found["units"]["failed"]] == [first], f"it ends as a failed unit: {found['units']['failed']}")
    check(found["counters"]["units_attempted"] == 1 and flaky.calls == 1, f"one attempt and no second request: {found['counters']} {flaky.calls}")
    check(world.units[2]["snapshot_id"] in found["units"]["paused_not_attempted"], "the lane's next unit waits for the hold")


def test_a_durable_attempt_budget_of_two_ends_with_the_transport_failure_and_no_third_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [STALL] * 50)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    boundary = redownload_controls.Boundary(tmp_path / "controls", tmp_path / "controls", "unit", 10**9)
    token = redownload_controls.CURRENT.set(boundary)
    try:
        with pytest.raises(TimeoutError):
            collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    finally:
        redownload_controls.CURRENT.reset(token)
    check(flaky.calls == 2 and waits == [2], f"two sends, one wait, then the last transport failure: {flaky.calls} {waits}")


def test_three_sub_lane_fetches_at_once_share_slots_and_a_hold_and_charge_cut_reads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Three threads stand for three sub-lane processes: each has its own observer over the shared slot folder (2 slots) and the shared hold folder. The
    first sub-lane is cut short once, the second has a 503, the third stalls: every one retries, none leaves a hold or a slot behind."""
    targets = {f"measure={year}": script for year, script in zip((2012, 2013, 2014), ([REAL_CUT], [UNAVAILABLE], [STALL]), strict=True)}
    flaky = Flaky(by_target=targets)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    slots_folder, holds_folder = tmp_path / "slots", tmp_path / "holds"
    local = threading.local()
    real_read = mode.redownload_controls.read
    observers: list[mode.Observer] = []
    errors: list[BaseException] = []
    bound = threading.Barrier(3)

    def connect(netloc: str, timeout: float) -> Any:
        return mode.observed_connection(local.observer, flaky.connect)(netloc, timeout)

    def sleeper(seconds: float) -> None:
        own = [item for item in flaky.responses if item.target.endswith(f"measure={local.year}")]
        check(all(item.closed for item in own if item.status == 503), "the 503 response of this sub-lane is closed before the wait")

    monkeypatch.setattr(collector, "https_connection", connect)
    monkeypatch.setattr(collector, "SLEEP", sleeper, raising=False)
    monkeypatch.setattr(mode.redownload_controls, "read", lambda response, size: local.observer.read(real_read, response, size))

    def lane(number: int) -> None:
        observer = mode.Observer(10**6, lane_shared.HostSlots(slots_folder, {"data.cms.gov": 2}, 30), lane_shared.Holds(holds_folder, f"mmd_{number}"))
        observer.source = capture_cases.SOURCE
        local.observer, local.year = observer, 2011 + number
        observers.append(observer)
        try:
            bound.wait(timeout=30)
            collector.fetch(tmp_path / f"fetch_{number}", "main", URL.format(year=2011 + number), True)
        except BaseException as error:
            errors.append(error)
        finally:
            observer.finished()

    threads = [threading.Thread(target=lane, args=(number,)) for number in (1, 2, 3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    check(not any(thread.is_alive() for thread in threads), "no sub-lane is stuck")
    check(not errors, f"every sub-lane completed its request: {errors}")
    check(not list(holds_folder.rglob("*.json")) if holds_folder.exists() else True, "no hold file")
    cut = next(item for item in observers if item.reserved)
    check(cut.bytes == 2 and cut.charged == 2 + RESERVE, f"the cut read is charged through the reserve, the answer is recorded: {cut.bytes} {cut.charged}")
    free = lane_shared.HostSlots(slots_folder, {"data.cms.gov": 2}, 1)
    free.take("data.cms.gov")
    free.release()


def test_a_bad_status_line_of_a_file_unit_still_stops_the_lane_as_before(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The MMD translation is not a catch of the capture loop: a protocol error of a file download leaves the lane as it did at c335cec."""
    monkeypatch.setenv("HAI_CAPTURE_ROOT", capture_cases.ROOT)
    world = capture_cases.World(tmp_path, ["a.csv"])

    class Broken(capture_cases.Site):
        def open(self, request: Any, timeout: float) -> Any:
            raise http.client.BadStatusLine("")

    world.site = Broken(world.bodies)
    with pytest.raises(http.client.BadStatusLine):
        world.run()


def test_two_slots_hold_two_requests_open_and_the_third_waits_until_one_returns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    flaky = Flaky(by_target={"measure=2012": [HOLD], "measure=2013": [HOLD]})
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    monkeypatch.setattr(collector, "SLEEP", lambda seconds: None, raising=False)
    slots_folder = tmp_path / "slots"
    local = threading.local()
    errors: list[BaseException] = []
    done = {number: threading.Event() for number in (1, 2, 3)}

    def connect(netloc: str, timeout: float) -> Any:
        return mode.observed_connection(local.observer, flaky.connect)(netloc, timeout)

    monkeypatch.setattr(collector, "https_connection", connect)

    def lane(number: int) -> None:
        local.observer = mode.Observer(10**6, lane_shared.HostSlots(slots_folder, {"data.cms.gov": 2}, 30))
        try:
            collector.fetch(tmp_path / f"fetch_{number}", "main", URL.format(year=2011 + number), True)
        except BaseException as error:
            errors.append(error)
        finally:
            local.observer.finished()
            done[number].set()

    threads = [threading.Thread(target=lane, args=(number,)) for number in (1, 2)]
    for thread in threads:
        thread.start()
    check(flaky.two_held.wait(timeout=30), "two requests are open")
    third = threading.Thread(target=lane, args=(3,))
    third.start()
    time.sleep(0.5)
    check(not done[3].is_set() and flaky.peak <= 2, f"the third request waits for a slot: peak {flaky.peak}")
    flaky.gate.set()
    for thread in (*threads, third):
        thread.join(timeout=60)
    check(not errors and all(item.is_set() for item in done.values()), f"all three finished: {errors}")
    check(flaky.peak == 2, f"never more than two connections open at once: {flaky.peak}")
    first, second, extra = (lane_shared.HostSlots(slots_folder, {"data.cms.gov": 2}, 1) for _ in range(3))
    first.take("data.cms.gov")
    second.take("data.cms.gov")
    with pytest.raises(lane_shared.SlotTimeout):
        extra.take("data.cms.gov")
    first.release()
    second.release()


# Round 5 (owner rule 16): a read a timeout cut off charges a fixed reserve against the cap; the recorded bytes and the ledger stay body bytes.

RESERVE = 8192


def test_a_timeout_after_partial_bytes_charges_the_reserve_and_a_retry_past_the_cap_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_STALL])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    # A cap below the 8 KiB floor: the reserve alone passes it, so no second request is sent.
    small = mode.Observer(6)
    with mode.observing(small), pytest.raises(mode.ContractFailure, match="byte_cap_exceeded"):
        collector.fetch(tmp_path / "small", "main", URL.format(year=2012), True)
    check(flaky.calls == 1 and waits == [], f"the retry is refused before it is sent: {flaky.calls} {waits}")
    check(small.bytes == 0 and small.charged == RESERVE, f"the reserve counts against the cap only: {small.bytes} {small.charged}")
    # A cap one byte above the reserve: the retry is sent and its 2-byte answer is refused at the cap.
    flaky.seen.clear()
    middle = mode.Observer(RESERVE + 1)
    with mode.observing(middle), pytest.raises(mode.ContractFailure, match="byte_cap_exceeded"):
        collector.fetch(tmp_path / "middle", "main", URL.format(year=2012), True)
    check(flaky.calls == 3, f"the retry was sent: {flaky.calls}")
    check(not (tmp_path / "middle" / "main.json").exists(), "nothing was saved")
    # A cap with room for the reserve and the answer: the retry completes, only its body is recorded and the reserve is 8 KiB, not the 16 MiB body read.
    flaky.seen.clear()
    large = mode.Observer(10**9)
    with mode.observing(large):
        body, meta = collector.fetch(tmp_path / "large", "main", URL.format(year=2012), True)
    check(body == b"[]" and meta["bytes"] == 2 and large.bytes == 2, f"the recorded bytes are the body: {meta['bytes']} {large.bytes}")
    check(large.charged == 2 + RESERVE, f"one interrupted read charges exactly 8 KiB: {large.charged}")


def test_a_connection_reset_in_the_middle_of_a_body_read_charges_the_reserve(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_RESET])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    observer = mode.Observer(10**9)
    with mode.observing(observer):
        body, meta = collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(body == b"[]" and waits == [2], f"the reset try was retried: {body!r} {waits}")
    check(observer.bytes == 2 and observer.charged == 2 + RESERVE, f"the reset read charges the reserve: {observer.bytes} {observer.charged}")


def test_a_timeout_before_the_body_charges_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [STALL])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    observer = mode.Observer(10**9)
    with mode.observing(observer):
        collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(waits == [2] and observer.charged == observer.bytes == 2, f"a stall waiting for the headers reserves nothing: {waits} {observer.charged}")


def test_a_body_of_several_parts_is_recorded_whole_and_refused_at_the_cap_across_parts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_BIG] * 50)
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    sizes: list[int] = []
    real_read = mode.redownload_controls.read

    def recording(response: Any, size: int) -> bytes:
        sizes.append(size)
        return real_read(response, size)

    monkeypatch.setattr(mode.redownload_controls, "read", recording)
    whole = mode.Observer(len(BIG_BODY) + 1)
    with mode.observing(whole):
        body, meta = collector.fetch(tmp_path / "whole", "main", URL.format(year=2012), True)
    check(body == BIG_BODY and meta["bytes"] == whole.bytes == whole.charged == len(BIG_BODY), f"the whole body is recorded: {meta['bytes']} {whole.bytes}")
    check(len(sizes) >= 3 and max(sizes) <= RESERVE, f"the body was read in parts of at most 8 KiB: {sizes}")
    for cap in (len(BIG_BODY), len(BIG_BODY) - 1, RESERVE + 1):
        refused = mode.Observer(cap)
        with mode.observing(refused), pytest.raises(mode.ContractFailure, match="byte_cap_exceeded"):
            collector.fetch(tmp_path / f"cap_{cap}", "main", URL.format(year=2012), True)
        check(refused.bytes <= cap and not (tmp_path / f"cap_{cap}" / "main.json").exists(), f"cap {cap}: refused, nothing saved: {refused.bytes}")


def test_a_whole_chunked_answer_is_checked_against_the_cap_by_its_body_bytes_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_OK])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    # The answer is 2 body bytes inside 40 bytes of chunk framing: a cap of 3 passes it, and the cap keeps 1 byte.
    observer = mode.Observer(3)
    with mode.observing(observer):
        body, meta = collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(body == b"[]" and meta["bytes"] == 2, f"the answer: {body!r} {meta['bytes']}")
    check(observer.bytes == observer.charged == 2, f"the body bytes alone count: {observer.bytes} {observer.charged}")
    check(observer.received(b"x") == b"x", "one more byte still fits under the cap")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_timed_out_read_leaves_the_ledger_settling_the_body_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    states: list[dict] = []
    real = mode.capture_run

    def keep(run: mode.CaptureRun) -> tuple[dict, dict]:
        record, state = real(run)
        states.append(state)
        return record, state

    monkeypatch.setattr(mode, "capture_run", keep)
    used: list[int | None] = []
    for name, script in (("clean", []), ("stalled", [REAL_STALL])):
        flaky = Flaky(script, per_target=True)
        serve(monkeypatch, flaky, lambda seconds: None)
        (tmp_path / name).mkdir()
        world = lane_world(tmp_path / name, 1)
        record = world.run(adapters={"mmd_api": stalling_adapter(tmp_path / name / "fetches")})
        check(len(record["units"]["completed"]) == 1, f"{name}: the unit completed: {record['units']}")
        check(flaky.calls == len(script) + 1, f"{name}: {flaky.calls}")
        result = tmp_path / f"{name}.result.json"
        result.write_text(json.dumps({"record": record, "state": states[-1]}), encoding="utf-8")
        used.append(publisher_lanes.bytes_used(cast(publisher_lanes.Job, SimpleNamespace(result=result))))
    check(used[0] is not None and used[0] > 0 and used[1] == used[0], f"the ledger settles the same body bytes with and without the reserve: {used}")


def test_a_client_state_error_is_not_retried_and_leaves_the_fetch_as_it_is(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [IMPROPER] * 50)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    with pytest.raises(http.client.CannotSendRequest):
        collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(flaky.calls == 1 and waits == [], f"one try and no wait: {flaky.calls} {waits}")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_client_state_error_of_an_mmd_unit_stops_the_lane(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    serve(monkeypatch, Flaky([IMPROPER] * 50, per_target=True), lambda seconds: None)
    world = lane_world(tmp_path, 2)
    with pytest.raises(http.client.CannotSendRequest):
        world.run(adapters={"mmd_api": stalling_adapter(tmp_path / "fetches")})


def test_a_protocol_error_raised_outside_the_fetch_is_not_translated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*arguments: Any, **options: Any) -> dict:
        raise http.client.BadStatusLine("")

    monkeypatch.setattr(collector, "execute", broken)
    run = SimpleNamespace(storage=None)
    unit, spec = {"source_id": capture_cases.SOURCE}, {"mmd": {"measure_id": API_MEASURE, "year": 2012}}
    with pytest.raises(http.client.BadStatusLine):
        mode.adapt_mmd(unit, spec, tmp_path, cast(mode.CaptureRun, run), None)


# Round 6: chunk framing is not body, and a cut read keeps the body bytes of every earlier part.

# A chunked answer whose body [] arrived whole and whose connection dropped after the first byte of the separator behind it.
FRAMING_CUT_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n[]\r"
# A chunked file answer: one whole chunk of 10,000 bytes, then 1 byte of a 4-byte chunk.
FILE_BODY = b"a" * 10_000
FILE_CUT_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nTransfer-Encoding: chunked\r\n\r\n2710\r\n" + FILE_BODY + b"\r\n4\r\nb"


def test_a_cut_in_the_chunk_framing_records_only_the_body_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_FRAMING_CUT])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[]")
    observer = mode.Observer(4 + RESERVE + 1)
    with mode.observing(observer):
        body, meta = collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(body == b"[]" and waits == [2], f"the retry completed: {body!r} {waits}")
    check(observer.bytes == 4 and observer.charged == 4 + RESERVE, f"two bodies and one reserve, no framing byte: {observer.bytes} {observer.charged}")


class FileOpener:
    """An opener whose one reply is a real ``http.client`` response over ``answer`` (FILE_CUT_ANSWER unless given)."""

    def __init__(self, answer: bytes = FILE_CUT_ANSWER) -> None:
        self.answer = answer

    def open(self, request: Any, timeout: float) -> Any:
        response = http.client.HTTPResponse(cast(socket.socket, FakeSocket(self.answer)))
        response.begin()
        response.url = "https://example.org/data.csv"
        return response


def test_a_file_read_cut_in_a_later_part_keeps_every_earlier_body_byte(tmp_path: Path) -> None:
    observer = mode.Observer(10**9)
    with mode.observing(observer):
        found = transport.download(
            "https://example.org/data.csv", tmp_path / "file", "data.csv", "csv", "data", transport.Limits(attempts=1), opener=FileOpener()
        )
    check(found.byte_count == len(FILE_BODY), f"the downloader counts the whole first chunk: {found.byte_count}")
    check(found.path.read_bytes() == FILE_BODY, f"the partial file keeps the whole first chunk: {len(found.path.read_bytes())}")


# A chunked file answer that declares one 20,000-byte chunk, sends 10,000 bytes of it and closes.
LONG_CHUNK_CUT_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nTransfer-Encoding: chunked\r\n\r\n4e20\r\n" + FILE_BODY


def test_a_file_read_cut_inside_one_long_chunk_keeps_the_body_bytes_of_its_whole_parts(tmp_path: Path) -> None:
    """Reading in 8 KiB parts keeps the body bytes that a whole part returned before the cut (one read of the whole body kept none): the partial file and
    its count are real body bytes, and the error stays an IncompleteRead for the retry."""
    observer = mode.Observer(10**9)
    with mode.observing(observer):
        found = transport.download(
            "https://example.org/data.csv",
            tmp_path / "file",
            "data.csv",
            "csv",
            "data",
            transport.Limits(attempts=1),
            opener=FileOpener(LONG_CHUNK_CUT_ANSWER),
        )
    check(found.byte_count == RESERVE, f"the downloader counts the one whole part: {found.byte_count}")
    check(found.path.read_bytes() == FILE_BODY[:RESERVE], f"the partial file keeps that part's body bytes: {len(found.path.read_bytes())}")


# Round 7 (board card N7T-U): the slot of a Connection: close answer, a short body with a length header and the pair of cache files.

# A whole answer that closes its connection: ``getresponse`` hands the connection to the response and closes the connection before the body is read.
CLOSE_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: 2\r\n\r\n[]"
# An answer whose length header names 10 body bytes and that ends after 2: the 2 bytes are a whole JSON list.
SHORT_ANSWER = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n[]"


class ProbedFile(io.BytesIO):
    """The read side of a socket whose every body read first runs PROBE (``http.client`` reads the status line and headers with ``readline``)."""

    def __init__(self, data: bytes, probe: Any) -> None:
        super().__init__(data)
        self.probe = probe

    def read(self, size: int | None = -1) -> bytes:
        self.probe()
        return super().read(size)


class Wire:
    """The socket of a real ``http.client.HTTPConnection``: it takes the request bytes and answers with RAW."""

    def __init__(self, raw: bytes, probe: Any) -> None:
        self.raw, self.probe = raw, probe

    def sendall(self, data: bytes) -> None:
        return None

    def makefile(self, mode: str) -> io.BytesIO:
        return ProbedFile(self.raw, self.probe)

    def close(self) -> None:
        return None


class WireConnection(http.client.HTTPConnection):
    """A real ``http.client`` connection over a ``Wire``: its ``getresponse`` closes the connection itself when the answer says ``Connection: close``."""

    def __init__(self, raw: bytes, probe: Any, timeout: float) -> None:
        super().__init__("data.cms.gov", timeout=timeout)
        self.raw, self.probe = raw, probe

    def connect(self) -> None:
        self.sock = Wire(self.raw, self.probe)


def test_the_slot_of_a_connection_close_answer_is_held_until_its_body_is_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A peer process (its own slot handle over the same folder, cap 1) tries the host's one slot at each body read: it must find it taken. After the fetch
    the slot is free again, so the hold ends with the response."""
    slots = tmp_path / "slots"
    free_during_body: list[bool] = []

    def peer_tries_the_slot() -> None:
        peer = lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 0)
        try:
            peer.take("data.cms.gov")
        except lane_shared.SlotTimeout:
            free_during_body.append(False)
            return
        peer.release()
        free_during_body.append(True)

    monkeypatch.setattr(collector, "https_connection", lambda netloc, timeout: WireConnection(CLOSE_ANSWER, peer_tries_the_slot, timeout))
    monkeypatch.setattr(collector, "SLEEP", lambda seconds: None, raising=False)
    observer = mode.Observer(10**6, lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 5))
    with mode.observing(observer):
        body, meta = collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
        after = lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 0)
        after.take("data.cms.gov")
        after.release()
    check(body == b"[]" and meta["bytes"] == 2, f"the answer: {body!r}")
    check(free_during_body and not any(free_during_body), f"the slot stays taken while the body is read: {free_during_body}")


@pytest.mark.parametrize("length", [b"10", b"10, 10"])
def test_a_short_body_with_a_length_header_is_refused_as_cut_and_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, length: bytes) -> None:
    monkeypatch.setattr(sys.modules[__name__], "SHORT_ANSWER", SHORT_ANSWER.replace(b"Content-Length: 10", b"Content-Length: " + length))
    world, flaky, waits = world_with(tmp_path, monkeypatch, [REAL_SHORT])
    monkeypatch.setattr(collector, "https_connection", flaky.connect)
    monkeypatch.setattr(Cms, "answer", lambda self, method, target: b"[1]")
    observer = mode.Observer(10**9)
    with mode.observing(observer):
        body, meta = collector.fetch(tmp_path / "retried", "main", URL.format(year=2012), True)
    check(body == b"[1]" and meta["bytes"] == 3, f"the second try's whole answer is kept, not the short one: {body!r}")
    check(flaky.calls == 2 and waits == [2], f"one more try after a wait of 2 s: {flaky.calls} {waits}")
    # Owner rule 16: the short try's body bytes count as they arrived, and no read was cut by an error, so no reserve is charged.
    check(observer.bytes == 2 + 3 and observer.charged == 2 + 3, f"body bytes only: {observer.bytes} {observer.charged}")
    always = Flaky([REAL_SHORT] * 50)
    monkeypatch.setattr(collector, "https_connection", always.connect)
    waits.clear()
    with pytest.raises(collector.MmdTransportError, match="IncompleteRead"):
        collector.fetch(tmp_path / "failed", "main", URL.format(year=2012), True)
    check(always.calls == 3 and waits == [2, 4], f"three tries, then the protocol failure: {always.calls} {waits}")
    check(not (tmp_path / "failed").exists() or not list((tmp_path / "failed").iterdir()), "nothing was saved for the short answers")


def answer_of(body: bytes, url: str = URL.format(year=2012)) -> tuple[bytes, dict]:
    """A whole MMD answer as ``request_once`` returns it."""
    return body, {
        "url": url,
        "status": 200,
        "content_type": "application/json",
        "retrieved_at_utc": "2026-12-03T00:00:00+00:00",
        "sha256": mmd_world.digest(body),
        "bytes": len(body),
    }


def on_each_write(monkeypatch: pytest.MonkeyPatch, before: Any) -> None:
    """Run BEFORE ahead of each file system write that a writer thread or process makes: a writer of a saved response makes its writes through these calls,
    whatever its layout."""

    def wrapped(real: Any) -> Any:
        def write(*arguments: Any, **options: Any) -> Any:
            before()
            return real(*arguments, **options)

        return write

    monkeypatch.setattr(os, "link", wrapped(os.link))
    monkeypatch.setattr(os, "rename", wrapped(os.rename))
    monkeypatch.setattr(os, "replace", wrapped(os.replace))
    monkeypatch.setattr(Path, "write_bytes", wrapped(Path.write_bytes))
    monkeypatch.setattr(Path, "unlink", wrapped(Path.unlink))


class Turns:
    """Two writer threads, ``writer_a`` and ``writer_b``, make their file system writes in the order ORDER names (``a`` or ``b`` per write). A writer that
    has ended is skipped; after the order, ``writer_a`` writes to its end and then ``writer_b``, so every run of one order makes the same writes."""

    def __init__(self, order: str) -> None:
        self.order, self.ended, self.condition = list(order), set[str](), threading.Condition()

    def next_writer(self) -> str:
        while self.order and self.order[0] in self.ended:
            self.order.pop(0)
        if self.order:
            return self.order[0]
        return "b" if "a" in self.ended else "a"

    def before_write(self) -> None:
        me = threading.current_thread().name.removeprefix("writer_")
        if me not in {"a", "b"}:
            return
        with self.condition:
            check(self.condition.wait_for(lambda: self.next_writer() == me, timeout=5), f"writer {me} waited for its turn: {self.order}")
            if self.order:
                self.order.pop(0)
            self.condition.notify_all()

    def end(self, me: str) -> None:
        with self.condition:
            self.ended.add(me)
            self.condition.notify_all()


def two_writers(folder: Path, order: str, answers: dict[str, tuple[bytes, dict]], monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any, Any]:
    """Run two fetches of one response whose file system writes follow ORDER; return each fetch's result and what a reader then reads (a failure as its
    type and text)."""
    url, turns, both_asked, results = URL.format(year=2012), Turns(order), threading.Barrier(2, timeout=5), dict[str, Any]()

    def request(*_: Any) -> tuple[bytes, dict]:
        both_asked.wait()
        return answers[threading.current_thread().name]

    def writer(me: str) -> None:
        try:
            results[me] = collector.fetch(folder, "main", url, True)
        except Exception as error:
            results[me] = f"{type(error).__name__}: {error}"
        finally:
            turns.end(me)

    with monkeypatch.context() as patched:
        patched.setattr(collector, "request_once", request)
        on_each_write(patched, turns.before_write)
        threads = [threading.Thread(target=writer, args=(me,), name=f"writer_{me}") for me in "ab"]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        check(not any(thread.is_alive() for thread in threads), f"order {order}: a writer did not end")
    try:
        saved: Any = collector.fetch(folder, "main", url, False)
    except Exception as error:
        saved = f"{type(error).__name__}: {error}"
    return results["a"], results["b"], saved


def test_two_writers_of_one_response_at_once_save_one_whole_answer_in_every_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Two fetches of the same response both miss and ask the publisher, which answers each with another body. Each order of their file system writes (the
    first ten writes in every order, then each writer to its end) leaves one saved answer: both fetches return it and a reader without the network reads it."""
    answers = {"writer_a": answer_of(b"[1]"), "writer_b": answer_of(b"[2]")}
    failures: list[str] = []
    for number in range(2**10):
        order = format(number, "010b").replace("0", "a").replace("1", "b")
        first, second, saved = two_writers(tmp_path / order / "transport", order, answers, monkeypatch)
        if not (first == second == saved and saved in answers.values()):
            failures.append(f"{order}: a {first!r:.60} b {second!r:.60} saved {saved!r:.60}")
    check(not failures, f"{len(failures)} orders left no single whole answer, first: {failures[:3]}")


def test_a_writer_that_missed_before_a_peer_saved_the_response_keeps_the_peer_answer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A late fetch misses and waits on the publisher while a peer fetch saves the response. The late fetch then returns the saved answer and leaves it in
    place: a reader that used it reads the same answer afterwards."""
    folder, url = tmp_path / "transport", URL.format(year=2012)
    late_asked, peer_saved = threading.Event(), threading.Event()

    def request(*_: Any) -> tuple[bytes, dict]:
        if threading.current_thread().name == "late":
            late_asked.set()
            check(peer_saved.wait(timeout=5), "the peer never saved its answer")
            return answer_of(b"[2]")
        return answer_of(b"[1]")

    monkeypatch.setattr(collector, "request_once", request)
    late: dict[str, Any] = {}
    thread = threading.Thread(target=lambda: late.update(result=collector.fetch(folder, "main", url, True)), name="late")
    thread.start()
    check(late_asked.wait(timeout=5), "the late fetch never asked")
    peer = collector.fetch(folder, "main", url, True)
    used = collector.fetch(folder, "main", url, False)
    peer_saved.set()
    thread.join(timeout=10)
    check(peer == used == answer_of(b"[1]"), f"the peer's answer is saved: {peer!r} {used!r}")
    check(late.get("result") == peer, f"the late fetch returns the saved answer: {late.get('result')!r}")
    check(collector.fetch(folder, "main", url, False) == used, "the saved answer was not replaced")


def test_a_late_pair_of_the_earlier_layout_leaves_the_saved_record_as_the_answer(tmp_path: Path) -> None:
    """A writer of the earlier two-file layout that missed before a record was saved writes its whole pair after it: a later reader still reads the record.
    A whole pair is read only where no record exists."""
    url, first, late = URL.format(year=2012), answer_of(b"[1]"), answer_of(b"[0]")
    folder = tmp_path / "late_pair"
    collector.publish_record(folder / "main_response", first[0], s3_store.encoded_json(first[1]))
    check(collector.fetch(folder, "main", url, False) == first, "the record is read")
    s3_store.write_once(folder / "main.json", late[0])
    s3_store.write_once(folder / "main_metadata.json", s3_store.encoded_json(late[1]))
    check(collector.fetch(folder, "main", url, False) == first, "a late pair of the earlier layout changed the saved answer")
    folder = tmp_path / "pair_only"
    s3_store.write_once(folder / "main.json", late[0])
    s3_store.write_once(folder / "main_metadata.json", s3_store.encoded_json(late[1]))
    check(collector.fetch(folder, "main", url, False) == late, "a whole pair without a record is read")


def test_a_mismatched_pair_of_the_earlier_layout_does_not_hide_a_whole_record(tmp_path: Path) -> None:
    """A pair of the earlier layout whose body does not match its metadata sits beside a whole record: a reader reads the record."""
    url, first, late = URL.format(year=2012), answer_of(b"[1]"), answer_of(b"[0]")
    collector.publish_record(tmp_path / "main_response", first[0], s3_store.encoded_json(first[1]))
    (tmp_path / "main.json").write_bytes(b"[2]")
    (tmp_path / "main_metadata.json").write_bytes(s3_store.encoded_json(late[1]))
    try:
        seen: Any = collector.fetch(tmp_path, "main", url, False)
    except ValueError as error:
        seen = f"{type(error).__name__}: {error}"
    check(seen == first, f"a mismatched pair hid the whole record: {seen!r}")


def test_a_pair_written_after_a_reader_missed_the_record_leaves_the_record_as_the_answer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A reader finds no record; a writer then publishes its record and a writer of the earlier layout its pair (whole, or with a body that does not match its
    metadata). The reader returns the record, in both cases, and so does every later reader."""
    url, first, late = URL.format(year=2012), answer_of(b"[1]"), answer_of(b"[0]")
    exists = Path.exists
    failures: list[str] = []
    for variant, legacy_body in (("whole", late[0]), ("mismatched", b"[2]")):
        folder = tmp_path / variant
        record = folder / "main_response"
        published: list[bool] = []

        def interleave(
            path: Path, *args: Any, folder: Path = folder, record: Path = record, legacy_body: bytes = legacy_body, published: list[bool] = published
        ) -> bool:
            found = exists(path, *args)
            if path == record and not found and not published:
                published.append(True)
                collector.publish_record(record, first[0], s3_store.encoded_json(first[1]))
                s3_store.write_once(folder / "main.json", legacy_body)
                s3_store.write_once(folder / "main_metadata.json", s3_store.encoded_json(late[1]))
            return found

        with monkeypatch.context() as patched:
            patched.setattr(Path, "exists", interleave)
            try:
                seen: Any = collector.fetch(folder, "main", url, False)
            except ValueError as error:
                seen = f"{type(error).__name__}: {error}"
        later = collector.fetch(folder, "main", url, False)
        if not (published and seen == first and later == first):
            failures.append(f"{variant}: interleaved={bool(published)} overlap={seen!r:.80} later={later!r:.80}")
    check(not failures, f"a pair written after a reader missed the record changed the answer: {failures}")


def stop_before_write(folder: Path, url: str, answer: tuple[bytes, dict], stop_at: int) -> None:
    """In a child process: fetch ANSWER into FOLDER and end the process (exit 71) before its STOP_AT-th file system write; exit 70 when it saved the answer
    first, 72 on any failure."""
    written = [0]

    def before() -> None:
        written[0] += 1
        if written[0] == stop_at:
            os._exit(71)

    patches = pytest.MonkeyPatch()
    patches.setattr(collector, "request_once", lambda *_: answer)
    on_each_write(patches, before)
    try:
        collector.fetch(folder, "main", url, True)
    except BaseException:
        os._exit(72)
    os._exit(70)


# The deadline of one crash child, which starts an interpreter and makes one fetch with no network.
CRASH_SECONDS = 60


def test_an_interrupted_cache_write_leaves_no_half_pair_that_a_reader_accepts(tmp_path: Path) -> None:
    """A fetch process stops (``os._exit``) before each of its file system writes in turn, from an empty folder and from the two half pairs that the old
    two-file layout can leave. After each stop a reader without the network reads either nothing (``Missing response``) or the whole answer, and the next
    fetch saves or reads one whole answer that a reader then reads."""
    url = URL.format(year=2012)
    body, meta = answer_of(b"[1]")
    starts = {"absent": {}, "body_only": {"main.json": b"[0]"}, "metadata_only": {"main_metadata.json": s3_store.encoded_json(meta)}}
    child_env = {
        name: value for name, value in os.environ.items() if name not in {transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE}
    }
    stops = 0
    for start, files in starts.items():
        for stop_at in range(1, 9):
            folder = tmp_path / f"{start}_{stop_at}" / "transport"
            folder.mkdir(parents=True)
            for name, content in files.items():
                (folder / name).write_bytes(content)
            # A new interpreter, not a fork of this one: a fork copies only the forking thread, so a lock that another pytest thread held stays held
            # in the child. ``run_command`` stops and reaps the child when it passes its deadline and raises.
            code = run_command(
                sys.executable,
                ["-m", "scripts.acquisition.tests.test_mmd_fetch_retry", str(folder), url, str(stop_at)],
                cwd=REPO_ROOT,
                env=child_env,
                timeout=CRASH_SECONDS,
            ).returncode
            check(code in {70, 71}, f"{start} stop {stop_at}: the fetch process ended with {code}")
            stops += code == 71
            try:
                seen = collector.fetch(folder, "main", url, False)
            except ValueError as error:
                check("Missing response; --fetch is required" in str(error), f"{start} stop {stop_at}: the reader refused a half answer: {error}")
            else:
                check(seen == (body, meta), f"{start} stop {stop_at}: the reader read another answer: {seen!r}")
            with pytest.MonkeyPatch.context() as patches:
                patches.setattr(collector, "request_once", lambda *_: (body, meta))
                check(collector.fetch(folder, "main", url, True) == (body, meta), f"{start} stop {stop_at}: the next fetch saved another answer")
            check(collector.fetch(folder, "main", url, False) == (body, meta), f"{start} stop {stop_at}: the saved answer is not read back")
    check(stops >= 3 * 3, f"the stops reached the writes of each start: {stops}")


def test_a_symlinked_transport_folder_is_refused_before_anything_outside_the_state_root_is_touched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Under a redownload boundary, a transport folder reached through a symlink is refused by name before any removal or write: a half pair outside the
    state root stays as it was and nothing is added there. A plain folder under the same boundary still saves its answer."""
    root, outside = tmp_path / "state", tmp_path / "outside"
    root.mkdir()
    outside.mkdir()
    (outside / "main.json").write_bytes(b"local evidence")
    (root / "link").symlink_to(outside, target_is_directory=True)
    url = URL.format(year=2012)
    monkeypatch.setattr(collector, "request_once", lambda *_: answer_of(b"[1]"))
    with redownload_controls.active(redownload_controls.Boundary(root, root, "unit", 10**6)):
        with pytest.raises(ValueError, match="Symlink in redownload staging path"):
            collector.fetch(root / "link", "main", url, True)
        check(sorted(path.name for path in outside.iterdir()) == ["main.json"], f"outside the root: {sorted(outside.iterdir())}")
        check((outside / "main.json").read_bytes() == b"local evidence", "the outside file is unchanged")
        check(collector.fetch(root / "plain", "main", url, True) == answer_of(b"[1]"), "a plain folder under the boundary saves its answer")
    check(collector.fetch(root / "plain", "main", url, False) == answer_of(b"[1]"), "and reads it back")


def slot_is_free(slots: Path, host: str) -> bool:
    """Whether a peer process (its own slot handle over the same folder, cap 1) can take the host's one slot now."""
    peer = lane_shared.HostSlots(slots, {host: 1}, 0)
    try:
        peer.take(host)
    except lane_shared.SlotTimeout:
        return False
    peer.release()
    return True


class RecordedConnection(WireConnection):
    """A ``WireConnection`` that keeps each real ``http.client`` response it hands out, so a case can see whether its stream was closed."""

    def __init__(self, raw: bytes, timeout: float, replies: list[http.client.HTTPResponse]) -> None:
        super().__init__(raw, lambda: None, timeout)
        self.replies = replies

    def getresponse(self) -> http.client.HTTPResponse:
        response = super().getresponse()
        self.replies.append(response)
        return response


def test_a_census_unavailable_answer_that_closes_its_connection_frees_the_slot_and_its_stream_before_the_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Census transport raises on a 503 without reading its body and closes only the connection. The answer says ``Connection: close``, so
    ``getresponse`` handed the stream to the response: at each wait before the next try the response is closed and a peer process can take the host's one
    slot."""
    from scripts.acquisition import census_acs_api_transport as census

    slots, replies, seen = tmp_path / "slots", list[http.client.HTTPResponse](), list[tuple[bool, bool]]()
    unavailable = CLOSE_ANSWER.replace(b"200 OK", b"503 Service Unavailable")
    monkeypatch.setattr(census, "https_connection", lambda netloc, timeout: RecordedConnection(unavailable, timeout, replies))
    monkeypatch.setattr(census.api_keys, "checked_read", lambda *_arguments, **_options: "A" * 16)

    def wait(seconds: float) -> None:
        seen.append((replies[-1].isclosed(), slot_is_free(slots, "api.census.gov")))

    def request(plan: dict, batch: dict, client: Any) -> bytes:
        return census.request_json("https://api.census.gov/data/example", {}, client)

    observer = mode.Observer(10**6, lane_shared.HostSlots(slots, {"api.census.gov": 1}, 5))
    with mode.observing(observer), pytest.raises(census.RetryableRequest):
        census.fetch({"request_spacing_seconds": 0}, {"id": "b1"}, tmp_path / "census", True, cast(Any, object()), request, wait)
    check(len(replies) == 3 and seen == [(True, True), (True, True)], f"(stream closed, slot free) at each wait: {seen}")


def test_the_slot_returns_when_the_body_is_read_to_its_end_before_the_answer_is_parsed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A whole answer (``Connection: close``, a length header) is read to its end; while the collector parses it a peer process can take the host's one
    slot. During the body read the slot is still taken."""
    slots, during_body, at_parse = tmp_path / "slots", list[bool](), list[bool]()
    monkeypatch.setattr(
        collector, "https_connection", lambda netloc, timeout: WireConnection(CLOSE_ANSWER, lambda: during_body.append(slot_is_free(slots, netloc)), timeout)
    )

    def parse(payload: bytes) -> Any:
        at_parse.append(slot_is_free(slots, "data.cms.gov"))
        return json.loads(payload)

    monkeypatch.setattr(collector, "json", SimpleNamespace(loads=parse, dumps=json.dumps))
    observer = mode.Observer(10**6, lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 5))
    with mode.observing(observer):
        body, _ = collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(body == b"[]" and during_body and not any(during_body), f"the slot is taken while the body is read: {during_body}")
    check(at_parse == [True], f"the slot is free once the body was read to its end: {at_parse}")


# The block size of ``transport.download``'s body reads.
BLOCK = 1024 * 1024


def test_the_slot_returns_when_a_read_of_one_whole_block_ends_the_body(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A fixed-length answer of exactly one block is read with one block read, as ``transport.download`` reads it. That read ends the body (``http.client``
    reports the response closed), so a peer process can take the host's one slot before the caller handles the block, without a further empty read. During
    the body read the slot is still taken."""
    slots, during_body = tmp_path / "slots", list[bool]()
    data = b"x" * BLOCK
    raw = b"HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nConnection: close\r\nContent-Length: %d\r\n\r\n%s" % (len(data), data)
    monkeypatch.setattr(
        collector, "https_connection", lambda netloc, timeout: WireConnection(raw, lambda: during_body.append(slot_is_free(slots, netloc)), timeout)
    )
    observer = mode.Observer(10 * BLOCK, lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 5))
    with mode.observing(observer):
        connection = collector.https_connection("data.cms.gov", 5)
        try:
            connection.request("GET", "/")
            response = connection.getresponse()
            block = redownload_controls.read(response, BLOCK)
            free_before_handling = slot_is_free(slots, "data.cms.gov")
            rest = redownload_controls.read(response, BLOCK)
        finally:
            connection.close()
    check(block == data and rest == b"" and response.isclosed(), f"one whole block, then the end: {len(block)} {rest!r}")
    check(during_body and not any(during_body), f"the slot is taken while the body is read: {during_body}")
    check(free_before_handling, "the slot is still taken after the read that ended the body")


def test_a_connection_that_fails_to_be_made_frees_its_slot_before_the_wait(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The connection factory fails on each try (as a refused TLS setup does): at each wait before the next try a peer process can take the host's slot."""
    slots, free_at_wait = tmp_path / "slots", list[bool]()

    def refused(netloc: str, timeout: float) -> Any:
        raise ConnectionRefusedError("refused")

    monkeypatch.setattr(collector, "https_connection", refused)
    monkeypatch.setattr(collector, "SLEEP", lambda seconds: free_at_wait.append(slot_is_free(slots, "data.cms.gov")))
    observer = mode.Observer(10**6, lane_shared.HostSlots(slots, {"data.cms.gov": 1}, 5))
    with mode.observing(observer), pytest.raises(ConnectionRefusedError):
        collector.fetch(tmp_path / "fetch", "main", URL.format(year=2012), True)
    check(free_at_wait == [True, True], f"the slot is free at each wait: {free_at_wait}")


if __name__ == "__main__":
    # The child of the interrupted-write case: one fetch of the answer ``[1]`` into the folder of the first argument that ends before the file system write
    # its third argument names.
    s3_store.load_routes = collection_layout.load_routes
    stop_before_write(Path(sys.argv[1]), sys.argv[2], answer_of(b"[1]", sys.argv[2]), int(sys.argv[3]))
