"""End-to-end cases of the Streamlit client layer: the real client over real HTTP on the loopback address against the stand-in API.

The stand-in plays each answer the model API documents (200, 401, 404, 413, 422, 429, 503 with Retry-After) and the failures a network adds (a stalled
answer, a dripped answer, a closed port, a hostile body). The page itself runs in ``app_cases``. These cases prove the client and the words of the page, not
the real API, the real Streamlit server or a browser.
"""

from __future__ import annotations

import http.client
import json
import logging
import pickle
import re
import socket
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from typing import Any
from unittest import mock

from scripts.features.feast_harness import Checker
from scripts.streamlit_app import client, stand_in_api, view
from scripts.streamlit_app.stand_in_api import KEY, Behavior, StandInApi

CCN, YEAR = "010001", 2024
FORBIDDEN_WORDS = ("accurate", "accuracy", "reliable", "outperform", "validated", "auc", "rmse", "precision", "recall", "improve")


class LogCapture(logging.Handler):
    """Collect every log line of every logger while a case runs."""

    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))

    def __enter__(self) -> LogCapture:
        self.previous = logging.getLogger().level
        logging.getLogger().setLevel(logging.DEBUG)
        logging.getLogger().addHandler(self)
        return self

    def __exit__(self, *exc: object) -> None:
        logging.getLogger().removeHandler(self)
        logging.getLogger().setLevel(self.previous)


def settings_for(api: StandInApi, **overrides: str) -> client.Settings:
    env = {"MODEL_API_URL": api.url, "MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "2"} | overrides
    return client.load_settings(env)


def ask(api: StandInApi, **overrides: str) -> client.Prediction | client.Failure:
    return client.predict(settings_for(api, **overrides), "HAI_1", CCN, YEAR)


def answer(**changes: Any) -> dict[str, Any]:
    return stand_in_api.good_answer({"hai_type": "HAI_1", "ccn": CCN, "window_year": YEAR}, stand_in_api.SENT) | changes


def case_ok(c: Checker) -> None:
    with StandInApi() as api:
        out = ask(api)
        seen = api.seen[0] if api.seen else None
    c.check("a good answer is a prediction", isinstance(out, client.Prediction))
    if not isinstance(out, client.Prediction) or seen is None:
        return
    c.check("the prediction value is the one the API gave", out.value == 1.25)
    c.check("the model version is the one the API returned", out.model_version == stand_in_api.MODEL_VERSION)
    c.check("the page can say which model answered", out.served_by == "stable" and out.fallback is False)
    c.check("one POST to the predict route", len(api.seen) == 1 and seen.method == "POST" and seen.path == "/v1/predict")
    c.check("the key travels in the key header", seen.headers.get("x-api-key") == KEY)
    c.check("the body holds exactly the three fields", json.loads(seen.body) == {"hai_type": "HAI_1", "ccn": CCN, "window_year": YEAR})
    c.check("a request id is sent and comes back", seen.headers.get("x-request-id") == out.request_id and len(out.request_id) >= 16)
    lines = view.prediction_lines(out)
    c.check("the page shows the model version", f"Model version: {stand_in_api.MODEL_VERSION}" in lines)
    c.check("the page shows the prediction", any("1.25" in line for line in lines))


STATUS_TABLE: list[tuple[str, int, dict[str, str], str, float | None]] = [
    ("413", 413, {}, "too_large", None),
    ("429 with Retry-After", 429, {"Retry-After": "7"}, "rate_limited", 7.0),
    ("429 without Retry-After", 429, {}, "rate_limited", None),
    ("503 with Retry-After", 503, {"Retry-After": "10"}, "unavailable", 10.0),
    ("503 without Retry-After", 503, {}, "unavailable", None),
    ("404", 404, {}, "not_found", None),
    ("422", 422, {}, "invalid_request", None),
    ("400", 400, {}, "invalid_request", None),
    ("408", 408, {}, "unexpected_status", None),
    ("500", 500, {}, "unexpected_status", None),
    ("redirect", 302, {"Location": "http://127.0.0.1:1/elsewhere"}, "unexpected_status", None),
]


def case_statuses(c: Checker) -> None:
    for name, status, headers, kind, wait in STATUS_TABLE:
        with StandInApi() as api:
            api.script(Behavior(status=status, headers=headers, body={"error": "x"}))
            out = ask(api)
            requests = len(api.seen)
        c.check(f"{name}: a failure of kind {kind}", isinstance(out, client.Failure) and out.kind == kind)
        if not isinstance(out, client.Failure):
            continue
        c.check(f"{name}: the status is kept", out.status == status)
        c.check(f"{name}: the wait is {wait}", out.retry_after == wait)
        c.check(f"{name}: one request only, nothing followed or retried", requests == 1)
        shown = view.notice(out)
        c.check(f"{name}: a visible notice with a title and text", shown.level in ("error", "warning") and bool(shown.title) and bool(shown.text))
        if kind == "unexpected_status":
            c.check(f"{name}: the notice names the status", str(status) in shown.text)
        if kind == "unavailable":
            c.check(f"{name}: the notice says that the type may have no deployed model yet", "no deployed model yet" in shown.text)
        if wait is not None:
            c.check(f"{name}: the notice names the wait", f"{wait:g} seconds" in shown.text)
        if kind in ("rate_limited", "unavailable") and wait is None:
            c.check(f"{name}: a missing header still gives a retry hint", "later" in shown.text.lower())
    with StandInApi() as api:
        out = ask(api, MODEL_API_KEY="sk-test-another-key")
        refusal = view.notice(out) if isinstance(out, client.Failure) else None
    c.check("a refused key is an unauthorized failure", isinstance(out, client.Failure) and out.kind == "unauthorized" and out.status == 401)
    c.check("the 401 notice is an error that points at the app's key", refusal is not None and refusal.level == "error" and "key" in refusal.text.lower())


# A wait over the longest one is cut to it, so the page gives that as a lower limit.
HINTS = {
    "0": "Try again in 0 seconds.",
    "1": "Try again in 1 second.",
    "7": "Try again in 7 seconds.",
    "3599": "Try again in 3599 seconds.",
    "3600": "Try again in at least 3600 seconds.",
    "99999": "Try again in at least 3600 seconds.",
}


def case_retry_after(c: Checker) -> None:
    table = [
        ("7", 7.0),
        ("0", 0.0),
        ("1", 1.0),
        ("3599", 3599.0),
        ("3600", 3600.0),
        ("99999", client.MAX_WAIT_SECONDS),
        *((text, None) for text in ("2.5", "0.9999999999999999999", "1e-999", "1e1", "1_0", "+7", "9" * 10, "9" * 5000)),
        ("-5", None),
        ("nan", None),
        ("inf", None),
        ("abc", None),
        ("", None),
        ("Wed, 21 Oct 2026 07:28:00 GMT", None),
    ]
    for value, wait in table:
        with StandInApi() as api:
            api.script(Behavior(status=429, headers={"Retry-After": value}, body={"error": "rate"}))
            out = ask(api)
        c.check(f"Retry-After {value[:30]!r} gives {wait}", isinstance(out, client.Failure) and out.retry_after == wait)
        hint = HINTS.get(value, "Try again later.")
        c.check(
            f"Retry-After {value[:30]!r}: the notice says {hint}",
            isinstance(out, client.Failure) and f"request rate. {hint} Request id" in view.notice(out).text,
        )


@contextmanager
def watched_worker() -> Iterator[threading.Event]:
    """An event that is set when the real worker of the next call has ended."""
    ended = threading.Event()
    real = client.exchange

    def watched(*arguments: Any, **route: Any) -> None:
        try:
            real(*arguments, **route)
        finally:
            ended.set()

    with mock.patch.object(client, "exchange", watched):
        yield ended


def timed(c: Checker, name: str, behavior: Behavior, deadline: str, limit: float) -> None:
    with StandInApi() as api, watched_worker() as ended:
        api.script(behavior)
        started = time.monotonic()
        out = ask(api, MODEL_API_DEADLINE_SECONDS=deadline)
        elapsed = time.monotonic() - started
        c.check(f"{name}: the worker has ended while the server still holds the connection", ended.wait(1.0))
    c.check(f"{name}: a timeout failure", isinstance(out, client.Failure) and out.kind == "timeout")
    c.check(f"{name}: back inside {limit} seconds (took {elapsed:.2f})", elapsed < limit)
    if isinstance(out, client.Failure):
        c.check(f"{name}: the notice says the API did not answer", "did not answer" in view.notice(out).text.lower())


def case_deadlines(c: Checker) -> None:
    timed(c, "a late answer", Behavior(delay=4.0, body=answer()), "0.6", 2.5)
    timed(c, "an API that never answers", Behavior(hang=True), "0.6", 2.5)
    timed(c, "an answer dripped one byte at a time", Behavior(drip=0.1, body=answer()), "0.8", 2.5)
    timed(c, "a body dripped after its whole head", Behavior(drip=0.05, head_first=True, body=answer()), "0.8", 2.5)
    port = stand_in_api.closed_port()
    started = time.monotonic()
    out = client.predict(client.load_settings({"MODEL_API_URL": f"http://127.0.0.1:{port}", "MODEL_API_KEY": KEY}), "HAI_1", CCN, YEAR)
    c.check("a closed port is an unreachable failure", isinstance(out, client.Failure) and out.kind == "unreachable")
    c.check("a closed port answers at once", time.monotonic() - started < 3.0)
    if isinstance(out, client.Failure):
        c.check("the unreachable notice is visible", view.notice(out).level == "error")


def case_timeout_not_masked(c: Checker) -> None:
    """At the deadline the caller reports a timeout, even when the abandoned worker records a socket error before the caller reads its result."""
    error_set = threading.Event()
    stalls: list[str] = []

    def late_exchange(connection: http.client.HTTPConnection, payload: bytes, headers: dict[str, str], abandoned: threading.Event, box: dict[str, Any]) -> None:
        if not abandoned.wait(5):
            stalls.append("the caller never abandoned the worker")
            return
        box["error_at"] = time.monotonic()
        box["error"] = ConnectionResetError("closed at the deadline")
        error_set.set()

    original_close = http.client.HTTPConnection.close

    def close_after_error(self: http.client.HTTPConnection) -> None:
        if not error_set.wait(5):
            stalls.append("the worker never recorded its error")
        original_close(self)

    settings = client.load_settings({"MODEL_API_URL": "http://127.0.0.1:9", "MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "0.6"})
    with mock.patch.object(client, "exchange", late_exchange), mock.patch.object(http.client.HTTPConnection, "close", close_after_error):
        out = client.predict(settings, "HAI_1", CCN, YEAR)
    c.check(f"the late error was injected in the intended order ({'; '.join(stalls) or 'yes'})", not stalls)
    c.check("a socket error after the deadline still reports a timeout", isinstance(out, client.Failure) and out.kind == "timeout")


def case_early_error_kept(c: Checker) -> None:
    """A failure the real worker recorded before the deadline keeps its own kind, even when the worker is still alive at the deadline."""
    released = threading.Event()
    stalls: list[str] = []
    real_exchange = client.exchange

    def refuse(self: http.client.HTTPConnection) -> None:
        raise ConnectionRefusedError("refused before the deadline")

    def real_then_stalled(
        connection: http.client.HTTPConnection, payload: bytes, headers: dict[str, str], abandoned: threading.Event, box: dict[str, Any]
    ) -> None:
        real_exchange(connection, payload, headers, abandoned, box)
        if not released.wait(5):
            stalls.append("the worker was not held past the deadline")

    settings = client.load_settings({"MODEL_API_URL": "http://127.0.0.1:9", "MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "0.6"})
    with mock.patch.object(client, "exchange", real_then_stalled), mock.patch.object(http.client.HTTPConnection, "connect", refuse):
        out = client.predict(settings, "HAI_1", CCN, YEAR)
    released.set()
    c.check(f"the worker was held past the deadline ({'; '.join(stalls) or 'yes'})", not stalls)
    c.check("an error recorded before the deadline stays unreachable", isinstance(out, client.Failure) and out.kind == "unreachable")


def with_prediction(text: str) -> bytes:
    """A good answer whose prediction is the number ``text``, as it is written."""
    return json.dumps(answer(prediction="@")).replace('"@"', text).encode()


UNUSABLE_NUMBERS = ("1e999", "1e+309", "-1.8e+308", "Infinity", "1e-9999999999", "1e+999999999", "0." + "0" * 5000 + "1", "1" + "0" * 400)
ROUNDED = " (rounded to three decimals)"
ABOVE, BELOW = "above 0, under 0.001", "under 0, above -0.001"
# The number of an answer and the text that the page shows: the number to three decimals with words that say so, or its bounds when it would read as zero.
SHOWN_NUMBERS = (
    ("1.25", "1.250" + ROUNDED),
    ("-0.25", "-0.250" + ROUNDED),
    ("0", "0.000" + ROUNDED),
    ("0.0", "0.000" + ROUNDED),
    ("-0.0", "0.000" + ROUNDED),
    ("0.0004", ABOVE),
    ("0.0005", ABOVE),
    ("0.00050001", "0.001" + ROUNDED),
    ("-0.0004", BELOW),
    ("-0.0005", BELOW),
    ("-0.00050001", "-0.001" + ROUNDED),
    ("0.9995", "1.000" + ROUNDED),
    ("0.123456789", "0.123" + ROUNDED),
    ("1e-05", ABOVE),
    ("-1e-05", BELOW),
    ("5e-324", ABOVE),
    ("0.00012345678901234567", ABOVE),
    ("-1.7976931348623157e+308", "-17976931348623157" + "0" * 292 + ".000" + ROUNDED),
    ("9007199254740993", "9007199254740993.000" + ROUNDED),
    ("1e+23", "1" + "0" * 23 + ".000" + ROUNDED),
    ("1.7976931348623157e+308", "17976931348623157" + "0" * 292 + ".000" + ROUNDED),
)


def case_numbers(c: Checker) -> None:
    for text, shown in SHOWN_NUMBERS:
        with StandInApi() as api:
            api.script(Behavior(body=with_prediction(text)))
            out = ask(api)
        c.check(f"the prediction {text} reads {shown[:60]}", isinstance(out, client.Prediction) and view.value_text(out) == shown)
        line = f"Predicted standardized infection ratio: {shown}"
        c.check(f"the prediction {text}: its line has the same words", isinstance(out, client.Prediction) and view.prediction_lines(out)[0] == line)


def case_bad_answers(c: Checker) -> None:
    big = json.dumps(answer(extra="x" * 200_000)).encode()
    table: list[tuple[str, bytes | dict[str, Any]]] = [
        ("not JSON", b"not json"),
        ("a JSON list", b"[1, 2]"),
        ("a missing field", {key: value for key, value in answer().items() if key != "model_version"}),
        ("NaN", json.dumps(answer(prediction=float("nan"))).encode()),
        *((f"the prediction {text[:20]} of {len(text)} characters", with_prediction(text)) for text in UNUSABLE_NUMBERS),
        ("a text number", answer(prediction="1.2")),
        ("a boolean number", answer(prediction=True)),
        ("another hospital", answer(ccn="999999")),
        ("another HAI type", answer(hai_type="HAI_2")),
        ("another year", answer(window_year=YEAR - 1)),
        ("a year that is no whole number", answer(window_year=float(YEAR))),
        ("a canary answer that fell back from the canary", answer(served_by="canary", fallback=True)),
        ("a model version with a line break", answer(model_version="7\n# injected")),
        ("an empty model version", answer(model_version="")),
        ("an unknown served_by", answer(served_by="other")),
        ("a text fallback", answer(fallback="no")),
        ("an oversized body", big),
    ]
    for name, body in table:
        with StandInApi() as api:
            api.script(Behavior(body=body))
            out = ask(api)
        c.check(f"{name}: refused as a bad answer, nothing is shown as a prediction", isinstance(out, client.Failure) and out.kind == "bad_answer")
        if isinstance(out, client.Failure):
            c.check(f"{name}: the notice is visible", view.notice(out).level == "error")


def case_key_stays_private(c: Checker) -> None:
    hostile = Behavior(status=500, body={"error": f"your key was {KEY}"}, headers={"X-Echo": KEY})
    shown: list[str] = []
    with LogCapture() as logs, StandInApi() as api:
        settings = settings_for(api)
        outcomes = [ask(api)]
        for status in (401, 413, 429, 503, 404, 422):
            api.script(Behavior(status=status, headers={"Retry-After": "3"}, body={"error": KEY}))
            outcomes.append(ask(api))
        api.script(hostile)
        outcomes.append(ask(api))
        api.script(Behavior(body=b"junk" + KEY.encode()))
        outcomes.append(ask(api))
        api.script(Behavior(hang=True))
        outcomes.append(ask(api, MODEL_API_DEADLINE_SECONDS="0.5"))
        for outcome in outcomes:
            shown += [repr(outcome), str(outcome)]
            if isinstance(outcome, client.Failure):
                page = view.notice(outcome)
                shown += [page.title, page.text, repr(page)]
            else:
                shown += view.prediction_lines(outcome)
        shown += [repr(settings), str(settings), str(settings.api_key), repr(settings.api_key), f"{settings.api_key}", f"{settings!r}"]
    c.check("the sweep covered ten outcomes", len(outcomes) == 10)
    c.check("the client logged its calls", bool(logs.lines))
    c.check("no outcome, notice or settings text holds the key", not any(KEY in text for text in shown))
    c.check("no log line holds the key", not any(KEY in line for line in logs.lines))
    c.check("no log line holds the key header name", not any("x-api-key" in line.lower() for line in logs.lines))
    try:
        pickle.dumps(settings.api_key)
        stored = True
    except TypeError:
        stored = False
    c.check("the credential cannot be pickled, so it cannot enter a session store", not stored)
    bad = KEY + "\nX-Evil: 1"
    try:
        client.load_settings({"MODEL_API_KEY": bad})
        message = None
    except client.ConfigError as error:
        message = str(error)
    c.check("a key with a line break is refused without printing it", message is not None and KEY not in message and "X-Evil" not in message)


ECHO_FIELDS = ("request_id", "model_version", "features_as_of", "feature_schema_sha256", "served_by", "hai_type", "ccn")
LONG_HEX = "0123456789abcdef" * 3


def case_key_echo(c: Checker) -> None:
    """A 200 answer that carries the key back is refused, so the key never reaches a page element. The sweep covers valid-looking answers too."""
    shown: list[str] = []
    for name in ECHO_FIELDS:
        with StandInApi() as api:
            api.script(Behavior(body=answer(**{name: KEY})))
            out = ask(api)
        c.check(f"the key in {name} of a 200 answer is refused", isinstance(out, client.Failure) and out.kind == "bad_answer")
        shown += [repr(out)] + ([view.notice(out).title, view.notice(out).text] if isinstance(out, client.Failure) else view.prediction_lines(out))
    body = answer(feature_schema_sha256=LONG_HEX + "0" * 16)
    with StandInApi(key=LONG_HEX) as api:
        api.script(Behavior(body=body))
        out = client.predict(client.load_settings({"MODEL_API_URL": api.url, "MODEL_API_KEY": LONG_HEX}), "HAI_1", CCN, YEAR)
    c.check(
        "a key inside a well-formed schema hash is refused, not shown by its first 12 characters", isinstance(out, client.Failure) and out.kind == "bad_answer"
    )
    shown += [repr(out)] + ([view.notice(out).text] if isinstance(out, client.Failure) else view.prediction_lines(out))
    with StandInApi(key="7") as api:
        out = client.predict(client.load_settings({"MODEL_API_URL": api.url, "MODEL_API_KEY": "7"}), "HAI_1", CCN, YEAR)
    c.check("a key that a displayed field contains is refused even when the field is well formed", isinstance(out, client.Failure) and out.kind == "bad_answer")
    c.check("nothing shown holds a key", not any(KEY in text or LONG_HEX in text for text in shown))
    with StandInApi() as api:
        api.script(Behavior(body=answer(request_id="someone-elses-request")))
        out = ask(api)
    c.check("a response request id other than the one sent is refused", isinstance(out, client.Failure) and out.kind == "bad_answer")


BAD_FORMATS: list[tuple[str, dict[str, Any]]] = [
    ("a model version with a letter", {"model_version": "v7"}),
    ("a model version of zero", {"model_version": "0"}),
    ("a model version with a leading zero", {"model_version": "07"}),
    ("a dotted model version", {"model_version": "7.1"}),
    ("a model version over 19 digits", {"model_version": "1" * 20}),
    ("a date in words", {"features_as_of": "yesterday"}),
    ("a date that does not exist", {"features_as_of": "2026-13-45"}),
    ("a date with a time", {"features_as_of": "2026-10-01T00:00:00"}),
    ("an upper case schema hash", {"feature_schema_sha256": "AB" * 32}),
    ("a short schema hash", {"feature_schema_sha256": "ab" * 31}),
    ("a request id with a space", {"request_id": "a b"}),
]


def case_formats_and_overflow(c: Checker) -> None:
    """Metadata must have the formats the API writes, and a number that cannot become a float is an unusable answer, not a crash."""
    for name, change in BAD_FORMATS:
        with StandInApi() as api:
            api.script(Behavior(body=answer(**change)))
            out = ask(api)
        c.check(f"{name} is a bad answer", isinstance(out, client.Failure) and out.kind == "bad_answer")
    plain = json.dumps(answer(prediction=0))
    huge = (("a huge integer", 10**400), ("a huge negative integer", -(10**400)))
    bodies = [(name, json.dumps(answer(prediction=value)).encode()) for name, value in huge]
    bodies.append(("an integer over the digit limit", plain.replace('"prediction": 0', '"prediction": 1' + "0" * 5000).encode()))
    for name, raw in bodies:
        with StandInApi() as api:
            api.script(Behavior(body=raw))
            crashed = False
            try:
                huge_out = ask(api)
            except OverflowError:
                crashed = True
        c.check(f"{name} is a bad answer and does not crash", not crashed and isinstance(huge_out, client.Failure) and huge_out.kind == "bad_answer")
    with StandInApi() as api:
        good = ask(api)
    c.check("the API's own formats are accepted", isinstance(good, client.Prediction) and good.model_version == "7" and good.features_as_of == "2026-10-01")


def case_resolution_deadline(c: Checker) -> None:
    """One absolute deadline covers name resolution and connection setup, not only the exchange after the socket exists."""
    real = socket.getaddrinfo

    def slow(*arguments: Any, **options: Any) -> Any:
        time.sleep(0.5)
        return real(*arguments, **options)

    with StandInApi() as api:
        url = f"http://localhost:{api.port}"
        settings = client.load_settings({"MODEL_API_URL": url, "MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "0.1"})
        with mock.patch("socket.getaddrinfo", slow):
            started = time.monotonic()
            out = client.predict(settings, "HAI_1", CCN, YEAR)
            elapsed = time.monotonic() - started
        control = client.predict(client.load_settings({"MODEL_API_URL": url, "MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "5"}), "HAI_1", CCN, YEAR)
    c.check("a slow name lookup ends in a timeout failure", isinstance(out, client.Failure) and out.kind == "timeout")
    c.check(f"and the call returns near the deadline, not after the lookup (took {elapsed:.2f} s)", elapsed < 0.35)
    c.check("the same address answers when the lookup is not slow", isinstance(control, client.Prediction))


SETTINGS_REFUSED: list[tuple[str, dict[str, str]]] = [
    ("no key", {}),
    ("an empty key", {"MODEL_API_KEY": ""}),
    ("a key with a space", {"MODEL_API_KEY": "a b"}),
    ("a key with a tab", {"MODEL_API_KEY": "a\tb"}),
    ("a key over 256 characters", {"MODEL_API_KEY": "k" * 257}),
    ("a plain http address that is not loopback", {"MODEL_API_KEY": KEY, "MODEL_API_URL": "http://api.example.test:8000"}),
    ("an address with a login", {"MODEL_API_KEY": KEY, "MODEL_API_URL": "http://user:pw@127.0.0.1:8000"}),
    ("an ftp address", {"MODEL_API_KEY": KEY, "MODEL_API_URL": "ftp://127.0.0.1:8000"}),
    ("an address with a path", {"MODEL_API_KEY": KEY, "MODEL_API_URL": "http://127.0.0.1:8000/v1"}),
    ("an address with a query", {"MODEL_API_KEY": KEY, "MODEL_API_URL": "http://127.0.0.1:8000/?a=1"}),
    ("a zero deadline", {"MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "0"}),
    ("a deadline over the cap", {"MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "1000"}),
    ("a text deadline", {"MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "soon"}),
    ("a NaN deadline", {"MODEL_API_KEY": KEY, "MODEL_API_DEADLINE_SECONDS": "nan"}),
    ("an unknown HAI type", {"MODEL_API_KEY": KEY, "STREAMLIT_HAI_TYPES": "HAI_9"}),
    ("a repeated HAI type", {"MODEL_API_KEY": KEY, "STREAMLIT_HAI_TYPES": "HAI_1,HAI_1"}),
    ("an empty HAI list", {"MODEL_API_KEY": KEY, "STREAMLIT_HAI_TYPES": ""}),
]


def case_settings(c: Checker) -> None:
    default = client.load_settings({"MODEL_API_KEY": KEY})
    c.check("the default address is the host loopback of the API", default.api_url == "http://127.0.0.1:8000")
    c.check("the default deadline is 30 seconds", default.deadline_seconds == 30.0)
    c.check("the default HAI types are HAI_1", default.hai_types == ("HAI_1",))
    for name, env in SETTINGS_REFUSED:
        try:
            client.load_settings(env)
            refused, message = False, ""
        except client.ConfigError as error:
            refused, message = True, str(error)
        c.check(f"{name} is refused", refused)
        c.check(f"{name}: the refusal does not print the key", KEY not in message)
    accepted = [
        ("https://api.example.test:8443", "https"),
        ("http://localhost:8000", "http"),
        ("http://[::1]:8000", "http"),
        ("http://127.0.0.1:8000/", "http"),
    ]
    for url, scheme in accepted:
        try:
            result = client.load_settings({"MODEL_API_KEY": KEY, "MODEL_API_URL": url})
            ok = result.api_url.startswith(scheme)
        except client.ConfigError:
            ok = False
        c.check(f"{url} is accepted", ok)
    many = client.load_settings({"MODEL_API_KEY": KEY, "STREAMLIT_HAI_TYPES": "HAI_1,HAI_3"})
    c.check("several HAI types are listed in order", many.hai_types == ("HAI_1", "HAI_3"))


def case_words(c: Checker) -> None:
    limits = " ".join(view.LIMITS).lower()
    for phrase in ("portfolio demonstration", "public data", "not clinical guidance", "not a clinical validation"):
        c.check(f"the page says {phrase!r}", phrase in limits)
    failures = [client.Failure(kind=kind, status=500, retry_after=5.0, request_id="r", deadline_seconds=30.0) for kind in KINDS]
    texts = [limits] + [f"{view.notice(failure).title} {view.notice(failure).text}".lower() for failure in failures]
    texts += [line.lower() for line in view.prediction_lines(sample_prediction())]
    texts += [view.INTRO.lower()]
    for word in FORBIDDEN_WORDS:
        c.check(f"no page text claims {word!r}", not any(re.search(rf"\b{word}\b", text) for text in texts))
    for kind in ("timeout", "unreachable", "unexpected_status"):
        text = view.notice(client.Failure(kind, 500, None, "r", 30.0)).text
        c.check(f"{kind}: the notice claims nothing about what the API did", "The page shows no prediction." in text and "Nothing was predicted" not in text)
    for deadline, words in ((30.0, "30 seconds"), (1.0, "1 second"), (0.6, "0.6 seconds"), (12.3456789, "12.3456789 seconds")):
        text = view.notice(client.Failure("timeout", None, None, "r", deadline)).text
        c.check(f"a deadline of {deadline} is shown whole", f"did not answer within {words}." in text)
    broken = view.notice(client.Failure("unreachable", None, None, "r", 30.0))
    c.check(
        "the notice of a failed connection fits a refused and a broken one",
        broken.title == "No usable connection to the API" and "gave no usable answer" in broken.text,
    )
    hashed = "Feature schema hash (first 12 characters): abababababab"
    c.check("the page says that it shows a part of the schema hash", hashed in view.prediction_lines(sample_prediction()))
    c.check("every failure kind has its own notice", len({view.notice(failure).title for failure in failures}) == len(KINDS))
    c.check("the page says it does not show model performance", "does not show how well the model performs" in view.INTRO)
    table = [
        (CCN, YEAR, False),
        ("AB12CD", 1990, False),
        ("12345", YEAR, True),
        ("1234567", YEAR, True),
        ("01 001", YEAR, True),
        ("0100é1", YEAR, True),
        (CCN, 1989, True),
        (CCN, 2101, True),
    ]
    for ccn, year, problem in table:
        c.check(f"input {ccn!r} {year}: {'a problem' if problem else 'accepted'}", (view.input_problem(ccn, year) is not None) == problem)


KINDS = (
    "unauthorized",
    "too_large",
    "rate_limited",
    "unavailable",
    "timeout",
    "unreachable",
    "not_found",
    "invalid_request",
    "bad_answer",
    "unexpected_status",
)


def sample_prediction() -> client.Prediction:
    return client.Prediction(
        request_id="r1",
        hai_type="HAI_1",
        ccn=CCN,
        window_year=YEAR,
        value=Decimal("1.25"),
        model_version="7",
        served_by="stable",
        fallback=False,
        features_as_of="2026-10-01",
        feature_schema_sha256="ab" * 32,
    )


CASES: dict[str, tuple[Callable[[Checker], None], str]] = {
    "client_ok": (case_ok, "api"),
    "client_statuses": (case_statuses, "api rate-limit unavailable"),
    "client_retry_after": (case_retry_after, "api rate-limit"),
    "client_deadlines": (case_deadlines, "timeout network"),
    "client_timeout_not_masked": (case_timeout_not_masked, "timeout network"),
    "client_early_error_kept": (case_early_error_kept, "timeout network"),
    "client_numbers": (case_numbers, "api boundary"),
    "client_bad_answers": (case_bad_answers, "api malformed"),
    "client_key_stays_private": (case_key_stays_private, "secret logging"),
    "client_key_echo": (case_key_echo, "secret malformed"),
    "client_formats_and_overflow": (case_formats_and_overflow, "malformed"),
    "client_resolution_deadline": (case_resolution_deadline, "timeout network"),
    "client_settings": (case_settings, "configuration secret"),
    "page_words": (case_words, "claims"),
}
