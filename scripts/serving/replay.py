"""Replay a fixed list of hospital-windows against the model API and report the split and the prediction comparison.

A replay sends known requests, not live traffic. It shows that the split is deterministic and close to its share and how the two models' predictions
differ on the same inputs. It cannot show how the canary behaves under real use. The key is never printed or written, and a request timeout covers the
whole HTTP exchange.

``automatic`` is the canary proof. The canary phase of the promote job (``scripts.training.aws_run``) runs it by itself after a canary deployment and judges
its report. It waits until the API serves the canary of the research run, sends each chosen row once at a fixed pace below the API's rate limit and stops at
the first fault. A stopped replay is a report with the reason in ``stopped``, never an error.

``run`` and the command line are a local diagnostic, and no promotion reads their report. The key comes from the environment variable ``MODEL_API_KEY``. A
rate limit answer is waited out, and the whole replay has a deadline that clamps every wait and every request timeout. A result that arrives after the
deadline is refused.

    MODEL_API_KEY=... python -m scripts.serving.replay --url http://127.0.0.1:8000 --hai-type HAI_1 --corpus hospital_windows.csv --output report.json

The corpus is a text file with one ``ccn,window_year`` line for each hospital-window.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import http.client
import json
import math
import os
import re
import socket
import sys
import threading
import time
import urllib.parse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from scripts.serving import canary as canary_split
from scripts.serving import compare

MAX_CORPUS = 20_000
MAX_RETRIES = 5
REQUEST_SECONDS = 5.0
DEFAULT_WAIT_SECONDS = 1.0
LINE = re.compile(r"([A-Za-z0-9]{6}),([0-9]{4})")
ROW_KEY = re.compile(r"([A-Za-z0-9]{6}):([0-9]{4})")
MODEL_API_PORT = 8000
AUTOMATIC_ROWS = 600
PACE_SECONDS = 1.1  # one request each 1.1 s stays below the API's 60 requests a minute
AUTOMATIC_SECONDS = 1500.0
SERVED_SECONDS = 600.0  # how long the replay waits for the API to serve the canary
HEALTH_SECONDS = 5.0
PROBE_SECONDS = 35.0  # longer than the 30 s after which a request makes the API read its deployment again
PROBE = ("000000", 1990)  # a hospital-window that no store holds: the answer is 404 and leaves no prediction row
TRANSPORT_ERRORS = (OSError, http.client.HTTPException, ValueError, RecursionError)  # RecursionError: JSON nested too deeply to read
SCHEMA = 2  # the form of the automatic report, the only one that a promotion reads
OTHER = "other"  # what the automatic report holds in place of a version or a deployment that is not one of its own
LARGEST = 1e300  # a larger number is no prediction: the sum of a full corpus of them would pass the range of a float
Send = Callable[[dict[str, Any], float], tuple[int, dict[str, str], dict[str, Any]]]
Health = Callable[[float], dict[str, Any]]


class ReplayDeadline(RuntimeError):
    """The replay did not finish within its deadline."""


def parse_corpus(text: str) -> list[tuple[str, int]]:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines or len(lines) > MAX_CORPUS:
        raise ValueError(f"the corpus must hold 1 to {MAX_CORPUS} lines")
    found = []
    for number, line in enumerate(lines, start=1):
        match = LINE.fullmatch(line)
        if match is None:
            raise ValueError(f"corpus line {number} is not 'ccn,window_year'")
        found.append((match.group(1), int(match.group(2))))
    return found


def run(
    send: Send, corpus: Sequence[tuple[str, int]], hai_type: str, *, clock: Callable[[], float], sleep: Callable[[float], None], deadline_seconds: float
) -> dict[str, Any]:
    """Send every hospital-window once, waiting out rate limit answers, and return the status counts, the split and the comparison.

    Each request keeps every attempt's status and time (``attempts``) and its total time from the first send to the last answer, waits included
    (``elapsed_seconds``). ``statuses`` counts the last answer of each request and ``attempt_statuses`` every attempt. An answered request is a row; a
    request whose last answer is not 200 is listed under ``unanswered`` with its attempts.
    """
    deadline = clock() + deadline_seconds

    def remaining() -> float:
        left = deadline - clock()
        if left <= 0:
            raise ReplayDeadline(f"the replay did not finish within {deadline_seconds:g} s")
        return left

    statuses: Counter[str] = Counter()
    attempt_statuses: Counter[str] = Counter()
    rows: list[dict[str, Any]] = []
    unanswered: list[dict[str, Any]] = []
    for ccn, year in corpus:
        payload = {"hai_type": hai_type, "ccn": ccn, "window_year": year}
        attempts: list[dict[str, Any]] = []
        first = clock()
        for attempt in range(MAX_RETRIES + 1):
            started = clock()
            status, headers, body = send(payload, min(REQUEST_SECONDS, remaining()))
            attempts.append({"status": status, "seconds": clock() - started})
            attempt_statuses[str(status)] += 1
            if clock() > deadline:
                raise ReplayDeadline(f"the replay did not finish within {deadline_seconds:g} s")
            if status != 429 or attempt == MAX_RETRIES:
                break
            sleep(min(retry_after(headers), remaining()))
        elapsed = clock() - first
        if status == 200 and not answers(body):
            raise ValueError("a 200 answer holds no side, no version or no finite prediction")
        statuses[str(status)] += 1
        if status == 200:
            rows.append(answered_row(ccn, year, body, attempts, elapsed))
        else:
            unanswered.append({"ccn": ccn, "window_year": year, "attempts": attempts, "elapsed_seconds": elapsed})
    return summary(hai_type, statuses, attempt_statuses, rows, unanswered)


def answered_row(ccn: str, year: int, body: Mapping[str, Any], attempts: list[dict[str, Any]], elapsed: float) -> dict[str, Any]:
    """The report row of a request whose last answer is 200."""
    return {
        "ccn": ccn,
        "window_year": year,
        "served_by": body["served_by"],
        "prediction": body["prediction"],
        "model_version": body["model_version"],
        "fallback": body.get("fallback"),
        "attempts": attempts,
        "elapsed_seconds": elapsed,
    }


def summary(
    hai_type: str, statuses: Counter[str], attempt_statuses: Counter[str], rows: list[dict[str, Any]], unanswered: list[dict[str, Any]]
) -> dict[str, Any]:
    """The part of the report that both replays share: the requests sent, their statuses, the split, the comparison and the rows."""
    return {
        "hai_type": hai_type,
        "requests": len(rows) + len(unanswered),
        "statuses": dict(statuses),
        "attempt_statuses": dict(attempt_statuses),
        "unanswered": unanswered,
        "served_by": dict(Counter(row["served_by"] for row in rows)),
        "model_versions": dict(Counter(row["model_version"] for row in rows)),
        "comparison": compare.compare(rows),
        "rows": rows,
    }


def automatic_corpus(offline: Mapping[str, float], research_run: str, hai_type: str, deployment_id: str) -> list[tuple[str, int]]:
    """The rows of the automatic replay: the first ``AUTOMATIC_ROWS`` offline rows in the order of the SHA-256 of ``<research run>|<type>|<row key>``,
    with the row of the lowest bucket in the deployment's split moved to the end.

    That row belongs to the canary whenever any row does, so the canary's answer to it shows that the canary was live for every request before it. The
    order depends on nothing else, so a retry sends the same rows. A row key of another form than ``<CCN>:<year>`` raises ``ValueError``."""
    parsed = {}
    for key in offline:
        match = ROW_KEY.fullmatch(key)
        if match is None:
            raise ValueError("an offline row key is not '<CCN>:<year>'")
        parsed[key] = (match.group(1), int(match.group(2)))
    order = sorted(parsed, key=lambda key: hashlib.sha256(f"{research_run}|{hai_type}|{key}".encode()).hexdigest())
    chosen = [parsed[key] for key in order[:AUTOMATIC_ROWS]]
    if chosen:
        chosen.append(chosen.pop(min(range(len(chosen)), key=lambda index: canary_split.bucket(deployment_id, hai_type, *chosen[index]))))
    return chosen


def number(value: Any) -> float:
    """The value as a float, or NaN when it is no number of at most ``LARGEST`` in size, so that every comparison with it is false.

    The size is compared before the conversion, because a whole number beyond a float raises ``OverflowError`` in it."""
    return float(value) if isinstance(value, int | float) and not isinstance(value, bool) and abs(value) <= LARGEST else math.nan


def same(found: Any, expected: Any) -> bool:
    """Equal in value and in type at every depth, so that 2.0 or true is not a 2."""
    if type(found) is not type(expected):
        return False
    if isinstance(expected, dict):
        return found.keys() == expected.keys() and all(same(found[name], value) for name, value in expected.items())
    if isinstance(expected, list):
        return len(found) == len(expected) and all(same(value, wanted) for value, wanted in zip(found, expected, strict=True))
    return bool(found == expected)


def answers(body: Any) -> bool:
    """True when a 200 answer holds a side, a version and a finite prediction."""
    return (
        isinstance(body, dict)
        and body.get("served_by") in ("stable", "canary")
        and isinstance(body.get("model_version"), str)
        and not math.isnan(number(body.get("prediction")))
    )


def answer_fault(body: Any, sent: Mapping[str, Any]) -> str | None:
    """Why the automatic replay cannot use a 200 answer, or None: ``AnswerInvalid`` when it lacks what the judgment reads, ``AnswerDiffers`` when it names
    another type, hospital or year than the request."""
    if not answers(body) or not isinstance(body.get("fallback"), bool):
        return "AnswerInvalid"
    return None if all(same(body.get(name), value) for name, value in sent.items()) else "AnswerDiffers"


def automatic_row(sent: Mapping[str, Any], body: Mapping[str, Any], seconds: float) -> dict[str, Any]:
    """The row of a request that the automatic replay sent once and that ``body`` answered (``answer_fault`` found nothing) after ``seconds``."""
    row = answered_row(sent["ccn"], sent["window_year"], body, [{"status": 200, "seconds": seconds}], seconds)
    return {"hai_type": sent["hai_type"], **row, "prediction": number(body["prediction"])}


def whole_row(row: Any, sent: Mapping[str, Any]) -> bool:
    """True when a stored row is exactly one that ``automatic_row`` writes for the request."""
    return answer_fault(row, sent) is None and number(row.get("elapsed_seconds")) >= 0 and same(row, automatic_row(sent, row, row["elapsed_seconds"]))


def served(health: Health, hai_type: str, timeout: float) -> dict[str, Any]:
    """What /v1/health reports for the type, or an empty record when it does not answer or answers another form."""
    try:
        body = health(timeout)
    except TRANSPORT_ERRORS:
        return {}
    found = body.get(hai_type) if isinstance(body, dict) else None
    return found if isinstance(found, dict) else {}


def automatic(
    send: Send,
    health: Health,
    *,
    research_run: str,
    hai_type: str,
    candidate_version: str,
    stable_version: str,
    deployment_id: str,
    offline: Mapping[str, float],
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> dict[str, Any]:
    """Replay the offline rows of a challenger against its canary and return the report; ``stopped`` names why it ended early, or is None.

    The replay first waits until the API serves ``deployment_id`` with both versions loaded. The API reads its deployment only when a request arrives, so a
    probe for a hospital-window that no store holds goes first and again every ``PROBE_SECONDS``. After ``SERVED_SECONDS`` the replay stops as
    ``canary_not_served``. It then sends each row once, ``PACE_SECONDS`` apart. The first request without a usable 200 answer to it stops the replay as
    ``request_failed``: the error is kept as status 0 with its type, never its text (``answer_fault`` names the answers that are refused). An answer from the
    wrong side or version stops nothing: its row says so and the judgment holds the canary. The report holds no text of the API: a version or a deployment
    that is not one of the replay's own is kept as ``other``. The last answer must arrive within ``AUTOMATIC_SECONDS`` (``deadline``). A deployment that is
    another one afterwards, or that cannot be read, ends it as ``deployment_changed``. With no offline row no request is sent and only the deployment is read.
    """
    corpus = automatic_corpus(offline, research_run, hai_type, deployment_id)
    stopped: str | None = None
    probe: dict[str, Any] = {"attempts": 0, "last_status": None, "waited_seconds": 0.0}
    statuses: Counter[str] = Counter()
    rows: list[dict[str, Any]] = []
    unanswered: list[dict[str, Any]] = []
    after: str | None = None

    def exchange(ccn: str, year: int, timeout: float) -> tuple[dict[str, Any], dict[str, Any]]:
        """Send one request and return its attempt and its body; an answer that cannot be used is status 0 with the error type."""
        started, payload = clock(), {"hai_type": hai_type, "ccn": ccn, "window_year": year}
        try:
            status, _, body = send(payload, timeout)
        except TRANSPORT_ERRORS as error:
            return {"status": 0, "seconds": clock() - started, "error": type(error).__name__}, {}
        fault = answer_fault(body, payload) if status == 200 else None
        if fault is not None:
            return {"status": 0, "seconds": clock() - started, "error": fault}, {}
        return {"status": status, "seconds": clock() - started}, body

    def canary_served() -> bool:
        began = next_probe = clock()
        end = began + SERVED_SECONDS
        wanted = {"deployment_id": deployment_id, "stable": stable_version, "candidate": candidate_version}
        while clock() < end:
            if clock() >= next_probe:
                next_probe = clock() + PROBE_SECONDS
                attempt, _ = exchange(*PROBE, min(REQUEST_SECONDS, end - clock()))
                probe["attempts"] += 1
                probe["last_status"] = attempt["status"]
            left = end - clock()
            found = served(health, hai_type, min(REQUEST_SECONDS, left)) if left > 0 else {}
            probe["waited_seconds"] = clock() - began
            if wanted.items() <= found.items() and clock() <= end:
                return True
            sleep(max(0.0, min(HEALTH_SECONDS, end - clock())))
        probe["waited_seconds"] = clock() - began
        return False

    if corpus and not canary_served():
        stopped = "canary_not_served"
    else:
        deadline = clock() + AUTOMATIC_SECONDS
        for ccn, year in corpus:
            started = clock()
            if started >= deadline:
                stopped = "deadline"
                break
            attempt, body = exchange(ccn, year, min(REQUEST_SECONDS, deadline - started))
            late = clock() > deadline
            statuses[str(attempt["status"])] += 1
            if attempt["status"] == 200:
                version = body["model_version"] if body["model_version"] in (candidate_version, stable_version) else OTHER
                sent = {"hai_type": hai_type, "ccn": ccn, "window_year": year}
                rows.append(automatic_row(sent, {**body, "model_version": version}, attempt["seconds"]))
            else:
                unanswered.append({"ccn": ccn, "window_year": year, "attempts": [attempt], "elapsed_seconds": attempt["seconds"]})
            if late:
                stopped = "deadline"
                break
            if attempt["status"] != 200:
                stopped = "request_failed"
                break
            sleep(max(0.0, min(started + PACE_SECONDS, deadline) - clock()))
        named = served(health, hai_type, REQUEST_SECONDS).get("deployment_id")
        after = None if named is None else deployment_id if same(named, deployment_id) else OTHER
        if stopped is None and after != deployment_id:
            stopped = "deployment_changed"
    return {
        "schema": SCHEMA,
        "research_run": research_run,
        "candidate_version": candidate_version,
        "stable_version": stable_version,
        "deployment_id": deployment_id,
        "deployment_id_after": after,
        "corpus": {"offline_rows": len(offline), "selected": len(corpus), "order": "sha256(<research run>|<type>|<row key>), lowest bucket last"},
        "pace_seconds": PACE_SECONDS,
        "probe": probe,
        "stopped": stopped,
        **summary(hai_type, statuses, statuses, rows, unanswered),
    }


def retry_after(headers: dict[str, str]) -> float:
    """The seconds the server asks for, or a short default when the header is absent, negative, not a number or not finite."""
    try:
        seconds = float(headers.get("Retry-After", DEFAULT_WAIT_SECONDS))
    except ValueError:
        return DEFAULT_WAIT_SECONDS
    return seconds if math.isfinite(seconds) and seconds >= 0 else DEFAULT_WAIT_SECONDS


def http_exchange(url: str) -> Callable[..., tuple[int, dict[str, str], Any]]:
    """One bounded request to the API at ``url``. The body is parsed as JSON, and an empty body is an empty object."""
    parts = urllib.parse.urlsplit(url)
    if parts.scheme != "http" or not parts.hostname:
        raise ValueError("the URL must be an http address of the model API")

    def exchange(method: str, path: str, timeout: float, **request: Any) -> tuple[int, dict[str, str], Any]:
        """One deadline covers connection, headers and body. A worker thread does the exchange and the caller stops waiting at the deadline."""
        connection = http.client.HTTPConnection(parts.hostname or "", parts.port or 80, timeout=timeout)
        box: dict[str, Any] = {}

        def work() -> None:
            try:
                connection.request(method, path, **request)
                response = connection.getresponse()
                box["result"] = response.status, dict(response.getheaders()), json.loads(response.read() or b"{}")
            except TRANSPORT_ERRORS as error:
                box["error"] = error

        worker = threading.Thread(target=work, daemon=True)
        worker.start()
        worker.join(timeout)
        if worker.is_alive():
            sock = connection.sock
            if sock is not None:
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)
            connection.close()
            raise TimeoutError(f"the request did not finish within {timeout:g} s")
        connection.close()
        if "error" in box:
            raise box["error"]
        result: tuple[int, dict[str, str], Any] = box["result"]
        return result

    return exchange


def http_send(url: str, key: str) -> Send:
    """Send one prediction request with the key."""
    exchange = http_exchange(url)
    headers = {"Content-Type": "application/json", "X-API-Key": key}

    def send(payload: dict[str, Any], timeout: float) -> tuple[int, dict[str, str], dict[str, Any]]:
        return exchange("POST", "/v1/predict", timeout, body=json.dumps(payload), headers=headers)

    return send


def http_health(url: str) -> Health:
    """Read /v1/health, which needs no key. Its body is used whatever the status: 503 only says that one of the served types has no stable model."""
    exchange = http_exchange(url)

    def health(timeout: float) -> dict[str, Any]:
        body: dict[str, Any] = exchange("GET", "/v1/health", timeout)[2]
        return body

    return health


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--hai-type", required=True)
    parser.add_argument("--corpus", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--deadline-seconds", type=float, default=900.0)
    args = parser.parse_args()
    key = os.environ.get("MODEL_API_KEY", "")
    if not key:
        sys.stderr.write("MODEL_API_KEY is not set\n")
        return 2
    try:
        corpus = parse_corpus(args.corpus.read_text())
        report = run(http_send(args.url, key), corpus, args.hai_type, clock=time.monotonic, sleep=time.sleep, deadline_seconds=args.deadline_seconds)
    except (*TRANSPORT_ERRORS, ReplayDeadline) as error:
        sys.stderr.write(f"replay stopped: {type(error).__name__}: {error}\n")
        return 1
    args.output.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n")
    sys.stdout.write(
        json.dumps(
            {"requests": report["requests"], "statuses": report["statuses"], "served_by": report["served_by"], "comparison": report["comparison"]["status"]}
        )
        + "\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
