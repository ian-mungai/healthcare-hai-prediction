"""End-to-end cases of the operational state on the Streamlit page: the real reader over real HTTP against a stand-in for Prometheus.

The stand-in answers as the query API documents (a matrix of samples with their times) and plays the failures a network adds. It is not Prometheus: it does not
evaluate the query. A read on the host is the one real proof of the query.
"""

from __future__ import annotations

import json
import re
import time
import urllib.parse
from collections.abc import Callable, Collection, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from scripts import metrics_push
from scripts.features.feast_harness import Checker
from scripts.streamlit_app import ops, stand_in_api, view
from scripts.streamlit_app.client_cases import watched_worker
from scripts.streamlit_app.stand_in_api import KEY, Behavior, StandInApi

ROOT = Path(__file__).resolve().parents[2]
GROUPS = ("Services", "Running jobs", "Last job results", "Free disk", "Alerts")
SERVICES, RUNNING, RESULTS, DISK, ALERTS = GROUPS
Rows = dict[str, dict[str, ops.Row]]

# The cause of each unknown row, written by hand: a case names the one that follows from what it changes.
NOT_USABLE = "the answer of Prometheus could not be used"
NO_ANSWER = "the connection to Prometheus failed or gave no usable answer"
TWICE = "the answer of Prometheus has one series twice"
NOT_POSSIBLE = "a number is not possible"
OFF_SERVICE = "a sample of the service is not from the 70 seconds before the read time"
OFF_JOB = "a sample of the job is not from the 70 seconds before the read time"
OFF_COUNT = "a sample of the count is not from the 70 seconds before the read time"
NO_TASKS = "a task count of the service is missing"
NO_PROBE = "the health probe results are not those expected of the service"
NO_SIZE = "a sample of the volume is missing or not from the 70 seconds before the read time"


def wrong_name(metric: str) -> str:
    return f"the labels of a series are not a known set ({metric})"


def wrong_number(metric: str) -> str:
    return f"{NOT_POSSIBLE} ({metric})"


def no_scrape(job: str) -> str:
    return f"the last scrape of {job} is missing or not from the 70 seconds before the read time"


def no_read(source: str) -> str:
    return f"the sample with the last read of {source} by host_state_exporter is missing or not from the 70 seconds before the read time"


def old_read(source: str) -> str:
    return f"the last successful read of {source} that host_state_exporter reported is over 280 seconds old"


@dataclass(frozen=True)
class Item:
    """One series of the scripted answer. ``age`` is the age of its last sample. ``since`` makes the value a Unix time that many seconds ago, ``after`` one that
    many seconds after its sample, and ``text`` is the value as it is written."""

    name: str
    labels: tuple[tuple[str, str], ...]
    value: float = 0.0
    since: float | None = None
    age: float = 5.0
    after: str | None = None
    text: str | None = None

    def series(self, now: float) -> dict[str, Any]:
        at = now - self.age
        text = repr(self.value if self.since is None else now - self.since)
        if self.after is not None:
            text = str(Decimal(repr(at)) + Decimal(self.after))
        # Prometheus writes a time at a full second without decimals.
        times = [int(moment) if moment.is_integer() else moment for moment in (at - 30, at)]
        return {"metric": {"__name__": self.name, **dict(self.labels)}, "values": [[times[0], "0"], [times[1], self.text or text]]}


def item(name: str, value: float = 0.0, since: float | None = None, **labels: str) -> Item:
    return Item(name, tuple(labels.items()), value, since)


# The source labels that Prometheus adds to a scraped series, written by hand. The case ops_repository compares them with monitoring/prometheus/prometheus.yml.
SCRAPES = {
    "prometheus": "127.0.0.1:9090",
    "statsd_exporter": "127.0.0.1:9102",
    "hai_api": "127.0.0.1:8000",
    "pushgateway": "127.0.0.1:9091",
    "host_state_exporter": "127.0.0.1:9103",
    "polaris": "127.0.0.1:8182",
    "openmetadata": "127.0.0.1:8586",
    "grafana": "127.0.0.1:3001",
    "mlflow": "127.0.0.1:9103",
    "redis_exporter": "127.0.0.1:9121",
    "postgres_exporter": "127.0.0.1:9187",
    "node_exporter": "127.0.0.1:9100",
}


def scraped(source: str, name: str, value: float = 0.0, since: float | None = None, /, **labels: str) -> Item:
    return Item(name, (("job", source), ("instance", SCRAPES[source]), *labels.items()), value, since)


def exported(name: str, value: float = 0.0, since: float | None = None, /, **labels: str) -> Item:
    return scraped(ops.EXPORTER, name, value, since, **labels)


def alert(count: float, state: str, org: str = "1") -> Item:
    """Grafana 13.2.5 gives the count the labels org and state (pkg/services/ngalert/metrics/multi_org_alertmanager.go)."""
    return scraped(ops.GRAFANA, ops.ALERTS, count, org=org, state=state)


def service(name: str, running: float, desired: float, probe: float | None = None) -> list[Item]:
    found = [exported(ops.RUNNING, running, service=name), exported(ops.DESIRED, desired, service=name)]
    return found + ([] if probe is None else [exported(ops.PROBE_UP, probe, probe=name, service=name)])


def beat(since: float, **labels: str) -> Item:
    return Item(ops.HEARTBEAT, (*labels.items(), ("outcome", "running")), since=since)


def finish(outcome: str, since: float, **labels: str) -> Item:
    """A pushed series keeps the labels of its group and has no instance: the gateway sends that label empty, and Prometheus drops an empty label."""
    return Item(ops.FINISH, (("outcome", outcome), *labels.items()), since=since)


UPS = [scraped(source, ops.UP, float(source != "hai_api")) for source in SCRAPES]
READS = [exported(ops.READ_AT, 0, 100, source=source) for source in ops.READ_SOURCES]
DISKS = [exported(name, value, volume=volume) for volume in ops.VOLUMES for name, value in ((ops.DISK_FREE, 25e9), (ops.DISK_TOTAL, 100e9))]
FULL: list[Item] = [
    *UPS,
    *READS,
    *DISKS,
    *service("polaris", 1, 1, 1),
    *service("postgres", 1, 1),
    beat(20, job="train", phase="train", model_set="m2"),
    finish("succeeded", 4000, job="train", phase="train", model_set="m2"),
    finish("succeeded", 3000, job="gold", phase="publish"),
    *(alert(count, state) for count, state in ((2, "active"), (0, "suppressed"), (0, "unprocessed"))),
]


def matrix(items: list[Item], at: float | None = None) -> bytes:
    now = time.time() if at is None else at
    return json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [entry.series(now) for entry in items]}}).encode()


def by_name(reading: ops.Reading) -> Rows:
    return {title: {row.name: row for row in rows} for title, rows in reading.groups.items()}


@contextmanager
def asking(at: float | None = None) -> Iterator[Callable[[list[Item]], Rows]]:
    """What the page reads from each scripted answer, now or with the clock of the reader stopped at ``at``. One stand-in serves all of them, because its stop
    is the slowest part."""
    clock = time if at is None else SimpleNamespace(time=lambda: at, gmtime=time.gmtime, strftime=time.strftime)
    with StandInApi(key=None) as api, mock.patch.object(ops, "time", clock):

        def answered(items: list[Item]) -> Rows:
            api.script(Behavior(body=matrix(items, at)))
            return by_name(ops.read({ops.URL_VARIABLE: api.url}))

        yield answered


def ask(items: list[Item]) -> Rows:
    with asking() as answered:
        return answered(items)


def state(rows: Rows, title: str, name: str) -> str:
    row = rows.get(title, {}).get(name)
    return "no row" if row is None else row.state


def detail(rows: Rows, title: str, name: str) -> str:
    row = rows.get(title, {}).get(name)
    return "" if row is None else row.detail


def without(*gone: Callable[[Item], bool]) -> list[Item]:
    return [entry for entry in FULL if not any(match(entry) for match in gone)]


def changed(match: Callable[[Item], bool], **change: Any) -> list[Item]:
    return [replace(entry, **change) if match(entry) else entry for entry in FULL]


def relabeled(match: Callable[[Item], bool], label: str, value: str | None) -> list[Item]:
    """The full answer with one label of the first matching series set to ``value``, or without it."""
    first = next(filter(match, FULL))
    return [
        replace(
            entry,
            labels=tuple((dict(entry.labels) | {label: value}).items()) if value is not None else tuple(pair for pair in entry.labels if pair[0] != label),
        )
        if entry is first
        else entry
        for entry in FULL
    ]


def named(name: str, **labels: str) -> Callable[[Item], bool]:
    return lambda entry: entry.name == name and labels.items() <= dict(entry.labels).items()


TRAIN, GOLD = "train", "gold"
TRAIN_RUN = "train, train, Elastic Net (m2)"


def case_values(c: Checker) -> None:
    with StandInApi(key=None) as api:
        api.script(Behavior(body=matrix(FULL)))
        reading = ops.read({ops.URL_VARIABLE: api.url, "MODEL_API_KEY": KEY})
        seen = list(api.seen)
    rows = by_name(reading)
    c.check("the reading has the five groups in order", tuple(reading.groups) == GROUPS)
    c.check("the read time is now", abs(time.time() - float(reading.at)) < 10)
    c.check("one GET of the query route", len(seen) == 1 and seen[0].method == "GET" and seen[0].path.startswith("/api/v1/query?"))
    if len(seen) == 1:
        asked = urllib.parse.parse_qs(urllib.parse.urlsplit(seen[0].path).query)
        c.check("the query names every metric and a range of the scrape age", asked["query"] == [f'{{__name__=~"{"|".join(ops.METRICS)}"}}[70s]'])
        c.check("the query has its own time limit under the deadline", asked["timeout"] == ["4s"])
        c.check("the query is evaluated at the read time", asked["time"] == [f"{reading.at:.3f}"])
        c.check("the model API key is not sent", KEY not in repr(seen[0]) and "x-api-key" not in seen[0].headers)
    c.check("a service with its tasks and a passing probe is up", state(rows, SERVICES, "polaris") == "up")
    c.check(
        "a service that has no probe is up by its tasks and says so",
        state(rows, SERVICES, "postgres") == "up" and "no health probe" in detail(rows, SERVICES, "postgres"),
    )
    c.check(
        "exactly the running job is listed, with its phase and model name", {name: row.state for name, row in rows[RUNNING].items()} == {TRAIN_RUN: "running"}
    )
    c.check("the seconds since the heartbeat are shown", detail(rows, RUNNING, TRAIN_RUN).startswith(("19 s", "20 s", "21 s", "22 s")))
    c.check("the last results are per job", {name: row.state for name, row in rows.get(RESULTS, {}).items()} == {GOLD: "succeeded", TRAIN: "succeeded"})
    c.check("a result carries its UTC time", detail(rows, RESULTS, GOLD).startswith(time.strftime("%Y-%m-%d %H:", time.gmtime(time.time() - 3000))))
    c.check("the free share of each volume is shown", {name: row.state for name, row in rows.get(DISK, {}).items()} == dict.fromkeys(ops.VOLUMES, "25% free"))
    c.check(
        "the alerts are counted by the states received",
        {name: row.state for name, row in rows.get(ALERTS, {}).items()} == {"active": "2", "suppressed": "0", "unprocessed": "0"},
    )


def all_unknown(rows: Rows, cause: str) -> bool:
    found = [row for group in rows.values() for row in group.values()]
    return set(rows) == set(GROUPS) and all(rows.values()) and all((row.state, row.detail) == (ops.UNKNOWN, cause) for row in found)


def body(**change: Any) -> bytes:
    return json.dumps(json.loads(matrix(FULL)) | change).encode()


def with_last(**change: Any) -> bytes:
    """The full answer with parts of its last series changed."""
    document = json.loads(matrix(FULL))
    document["data"]["result"][-1] |= change
    return json.dumps(document).encode()


def with_sample(*pair: Any) -> bytes:
    return with_last(values=[list(pair)])


def with_time(text: str) -> bytes:
    """The full answer whose last sample has the time ``text``, as it is written."""
    return with_sample("@", "1").replace(b'"@"', text.encode())


NOW = time.time()
# Texts that Prometheus never writes, each cheap to send and some costly to work out.
ENDLESS = {
    "an exponent of ten digits": "1e+9999999999",
    "a negative exponent of ten digits": "1e-9999999999",
    "an exponent of nine digits": "1e+999999999",
    "100,000 digits": "1" * 100_000,
    "100,000 zeros": "0" * 100_000,
    "one with 100,000 decimals": "1." + "0" * 100_000,
}
UNUSABLE: list[tuple[str, bytes]] = [
    ("bad JSON", b"not json"),
    ("a JSON list", b"[1]"),
    ("the status error", body(status="error")),
    ("no data", body(data=None)),
    ("a vector instead of a matrix", body(data={"resultType": "vector", "result": []})),
    ("a result that is no list", body(data={"resultType": "matrix", "result": {}})),
    ("a series that is no object", body(data={"resultType": "matrix", "result": ["x"]})),
    ("a series with no name", body(data={"resultType": "matrix", "result": [{"metric": {}, "values": [[1, "1"]]}]})),
    ("a series with no samples", with_last(values=[])),
    ("a sample that is no pair", with_sample(1)),
    ("a value that is no number", with_sample(1, "x")),
    ("a value that is not finite", with_sample(1, "NaN")),
    ("an infinite value", with_sample(1, "+Inf")),
    ("a value over the greatest number", with_sample(NOW, "1e999")),
    ("a value that is true", with_sample(NOW, True)),
    ("a value that is a JSON number", with_sample(NOW, 1)),
    *((f"the value {text!r}", with_sample(NOW, text)) for text in (" 1", "1_0", "\u0661", "0x1", "")),
    ("a time that is true", with_sample(True, "1")),
    ("a time that is a text", with_sample(str(NOW), "1")),
    *((f"a value of {name}", with_sample(NOW, text)) for name, text in ENDLESS.items()),
    *((f"the time {text}", with_time(text)) for text in ("NaN", "Infinity", "-Infinity", "1e999", "1e9", "-1", "1767200000000")),
    *((f"a time of {digits} digits", with_time("1" * digits)) for digits in (100, 400, 5000)),
    ("a label that is no text", with_last(metric={"__name__": ops.UP, "job": 1, "instance": "x"})),
    ("a label that is empty", with_last(metric={"__name__": ops.UP, "job": "", "instance": "x"})),
    ("a metric that the query does not ask", with_last(metric={"__name__": "other", "job": "x", "instance": "x"})),
    ("an answer over 1 MiB", matrix(FULL) + b" " * ops.MAX_ANSWER_BYTES),
]


def case_unreadable(c: Checker) -> None:
    for name, raw in UNUSABLE:
        with StandInApi(key=None) as api:
            api.script(Behavior(body=raw))
            started = time.monotonic()
            c.check(f"{name}: every row is unknown", all_unknown(by_name(ops.read({ops.URL_VARIABLE: api.url})), NOT_USABLE))
            c.check(f"{name}: read in under 3 seconds", time.monotonic() - started < 3)
    for status in (302, 400, 500, 503):
        with StandInApi(key=None) as api:
            api.script(Behavior(status=status, headers={"Location": "/elsewhere"}, body=matrix(FULL)))
            c.check(
                f"status {status}: every row is unknown",
                all_unknown(by_name(ops.read({ops.URL_VARIABLE: api.url})), f"Prometheus answered with status {status}"),
            )
            c.check(f"status {status}: one request only", len(api.seen) == 1)
    for metric in ops.METRICS:
        entry = next(filter(named(metric), FULL))
        other = replace(entry, age=6.0, value=entry.value + 1, since=entry.since and entry.since + 1, labels=entry.labels[::-1])
        for name, twin in (("the same sample", entry), ("another sample and its labels in reverse", other)):
            c.check(f"{metric} twice, with {name}: every row is unknown", all_unknown(ask([*FULL, twin]), TWICE))
    closed = f"http://127.0.0.1:{stand_in_api.closed_port()}"
    c.check("a closed port: every row is unknown", all_unknown(by_name(ops.read({ops.URL_VARIABLE: closed})), NO_ANSWER))
    with StandInApi(key=None) as api:
        api.script(Behavior(headers={"Transfer-Encoding": "chunked"}, body=matrix(FULL)))
        c.check("an answer that breaks off: every row is unknown", all_unknown(by_name(ops.read({ops.URL_VARIABLE: api.url})), NO_ANSWER))
    c.check("no address: every row is unknown", all_unknown(by_name(ops.read({})), "the address of Prometheus is not configured"))
    for url in ("http://10.0.0.1:9090", "https://127.0.0.1:9090", "http://127.0.0.1:99999", "http://127.0.0.1:9090/x", "http://u:p@127.0.0.1:9090"):
        rows = by_name(ops.read({ops.URL_VARIABLE: url}))
        c.check(f"the address {url} is refused unread", all_unknown(rows, "PROMETHEUS_URL is not in its one allowed form: http, 127.0.0.1 and a port"))


def case_deadline(c: Checker) -> None:
    c.check("the deadline is 5 seconds", ops.DEADLINE_SECONDS == 5.0)
    for name, behavior in (
        ("no answer", Behavior(hang=True)),
        ("a body dripped after its whole head", Behavior(drip=0.05, head_first=True, body=matrix(FULL))),
    ):
        with StandInApi(key=None) as api, watched_worker() as ended:
            api.script(behavior)
            started = time.monotonic()
            rows = by_name(ops.read({ops.URL_VARIABLE: api.url}))
            elapsed = time.monotonic() - started
            c.check(f"{name}: the worker has ended while the server still holds the connection", ended.wait(1.0))
        c.check(f"{name}: every row is unknown", all_unknown(rows, "Prometheus did not answer within 5 seconds"))
        c.check(f"{name}: back at the deadline (took {elapsed:.2f} s)", elapsed < 6.5)


ALL = "all"
AGED = {"age": 71.0}
# Each row removes, ages or breaks one input of the full answer and names the group and the rows that must then read unknown, and their cause.
FRESHNESS: list[tuple[str, list[Item], str, tuple[str, ...], str]] = [
    *(
        (f"{change} of {job}", items, title, (ALL,) if title != DISK else ops.VOLUMES, cause)
        for job, titles in ((ops.EXPORTER, (SERVICES, DISK)), (ops.PUSHGATEWAY, (RUNNING, RESULTS)), (ops.GRAFANA, (ALERTS,)))
        for title in titles
        for change, items, cause in (
            ("no scrape", without(named(ops.UP, job=job)), no_scrape(job)),
            ("an old scrape", changed(named(ops.UP, job=job), **AGED), no_scrape(job)),
            ("a failed scrape", changed(named(ops.UP, job=job), value=0.0), f"the last scrape of {job} failed"),
        )
    ),
    *(
        (f"{change} of {source}", items, title, names, cause)
        for source, title, names in (("services", SERVICES, (ALL,)), ("probes", SERVICES, (ALL,)), ("disk", DISK, ops.VOLUMES))
        for change, items, cause in (
            ("no exporter read", without(named(ops.READ_AT, source=source)), no_read(source)),
            ("an exporter read of 285 s ago", changed(named(ops.READ_AT, source=source), since=285.0), old_read(source)),
            ("an old sample of the exporter read", changed(named(ops.READ_AT, source=source), **AGED), no_read(source)),
        )
    ),
    *(
        (f"{change} {metric}", items, SERVICES, ("polaris",), cause)
        for metric, missing in ((ops.RUNNING, NO_TASKS), (ops.DESIRED, NO_TASKS), (ops.PROBE_UP, NO_PROBE))
        for change, items, cause in (
            ("no", without(named(metric, service="polaris")), missing),
            ("an old", changed(named(metric, service="polaris"), **AGED), OFF_SERVICE),
        )
    ),
    ("no service at all", without(lambda entry: "service" in dict(entry.labels)), SERVICES, (ALL,), "no service is reported"),
    ("an old heartbeat sample", changed(named(ops.HEARTBEAT), age=71.0, since=80.0), RUNNING, (TRAIN_RUN,), OFF_JOB),
    ("an old finish sample of the running job", changed(named(ops.FINISH, job=TRAIN), **AGED), RUNNING, (TRAIN_RUN,), OFF_JOB),
    ("an old finish sample", changed(named(ops.FINISH, job=GOLD), **AGED), RESULTS, (GOLD,), OFF_JOB),
    ("no finished job", without(named(ops.FINISH)), RESULTS, (ALL,), "no finished job is recorded"),
    *(
        (f"{change} {metric}", items, DISK, ("scratch",), NO_SIZE)
        for metric in (ops.DISK_FREE, ops.DISK_TOTAL)
        for change, items in (
            ("no", without(named(metric, volume="scratch"))),
            ("an old", changed(named(metric, volume="scratch"), **AGED)),
        )
    ),
    ("a volume of no size", changed(lambda entry: ("volume", "scratch") in entry.labels, value=0.0), DISK, ("scratch",), NOT_POSSIBLE),
    ("no alert count", without(named(ops.ALERTS)), ALERTS, (ALL,), "no alert count is reported"),
    ("an old alert count", changed(named(ops.ALERTS, state="active"), **AGED), ALERTS, ("active",), OFF_COUNT),
    ("more free bytes than the volume has", changed(named(ops.DISK_FREE, volume="scratch"), value=150e9), DISK, ("scratch",), NOT_POSSIBLE),
    ("one free byte more than the volume has", changed(named(ops.DISK_FREE, volume="scratch"), text="100000000001"), DISK, ("scratch",), NOT_POSSIBLE),
]
# The groups that read each metric.
READERS = {
    ops.READ_AT: (SERVICES, DISK),
    **dict.fromkeys((ops.PROBE_UP, ops.RUNNING, ops.DESIRED), (SERVICES,)),
    ops.HEARTBEAT: (RUNNING,),
    ops.FINISH: (RUNNING, RESULTS),
    **dict.fromkeys((ops.DISK_FREE, ops.DISK_TOTAL), (DISK,)),
    ops.ALERTS: (ALERTS,),
}
UP_READERS = {ops.EXPORTER: (SERVICES, DISK), ops.PUSHGATEWAY: (RUNNING, RESULTS), ops.GRAFANA: (ALERTS,)}
Misfit = tuple[str, list[Item], tuple[str, ...], str]
Changes = list[tuple[str, dict[str, Any]]]


def with_labels(entry: Item, **labels: str | None) -> Item:
    """The series with some labels set, or without those given as None."""
    return replace(entry, labels=tuple((key, value) for key, value in (dict(entry.labels) | labels).items() if value is not None))


def instead(entry: Item, other: Item) -> list[Item]:
    return [other if found is entry else found for found in FULL]


def label_misfits(entry: Item, groups: tuple[str, ...]) -> list[Misfit]:
    """One label more, each label less or with another word, a wrong source and a second source, for one series of the full answer."""
    labels, name = dict(entry.labels), f"{entry.name} of {dict(entry.labels)['job']}"
    pushed, up = "instance" not in labels, entry.name == ops.UP
    other = ops.GRAFANA if labels["job"] != ops.GRAFANA else ops.EXPORTER
    extra, elsewhere = with_labels(entry, zone="a"), with_labels(entry, instance="127.0.0.1:1")
    found: list[tuple[str, list[Item], tuple[str, ...]]] = [
        (f"one label more on {name}", instead(entry, extra), groups),
        (f"{name} once more with one label more", [*FULL, extra], groups),
        (f"{name} from another instance", instead(entry, elsewhere), groups),
        (f"{name} from a second instance too", [*FULL, elsewhere], groups),
    ]
    if not up:
        source = with_labels(entry, job=other, instance=SCRAPES[other])
        found += [(f"{name} from {other}", instead(entry, source), groups), (f"{name} from {other} too", [*FULL, source], groups)]
    for label in labels:
        # Without its model a run of the train job is one that the writer sends too, and a series of up without its job can be that of any source.
        if not (pushed and label == "model_set"):
            found.append((f"{name} without {label}", instead(entry, with_labels(entry, **{label: None})), GROUPS if up and label == "job" else groups))
        if label not in ("org", "instance") and not up:
            found.append((f"{name} with another {label}", instead(entry, with_labels(entry, **{label: "other"})), groups))
    return [(*case, wrong_name(entry.name)) for case in found]


def first(name: str, **labels: str) -> Item:
    return next(filter(named(name, **labels), FULL))


def value_misfits() -> list[Misfit]:
    """Values that no program sends. An event 4 seconds after its own sample is not later than the read, so only its sample can tell."""
    texts: tuple[str, ...] = (
        "-1",
        "0.5",
        "1e-999",
        "-1e-999",
        "0.9999999999999999999",
        "1.0000000000000000001",
        "9007199254740993",
        "9007199254740992.5",
        "1e+308",
        "1e+999",
    )
    texts += ("100000000000000000000", "0.0000012345678901234567", "2.2250738585072014e-308")  # the longest forms of Prometheus
    wrong: Changes = [(text, {"text": text}) for text in texts]
    late: Changes = [
        ("a time after its sample", {"since": 1.0}),
        ("a time in the future", {"since": -60.0}),
        ("a time 10 attoseconds over 3 ms after its sample", {"after": "0.00300000000000001"}),
        *((f"the time {text}", {"text": text}) for text in ("1e+300", "1e+999", "0", "-0", "-1e-999")),
    ]
    flags = [*wrong, ("2", {"text": "2"})]
    kinds: dict[str, Changes] = {
        ops.READ_AT: late,
        ops.HEARTBEAT: late,
        ops.FINISH: late,
        ops.PROBE_UP: flags,
    }
    found = [
        (f"{text} as the value of {metric}", instead(first(metric), replace(first(metric), **change)), groups, wrong_number(metric))
        for metric, groups in READERS.items()
        for text, change in kinds.get(metric, wrong)
    ]
    return found + [
        (
            f"{text} as the value of up of {source}",
            instead(first(ops.UP, job=source), replace(first(ops.UP, job=source), **change)),
            groups,
            wrong_number(ops.UP),
        )
        for source, groups in UP_READERS.items()
        for text, change in flags
    ]


# Keys that no run of the writer has together: only train, drift and features tasks have a model, only promote, serve and drift tasks an infection type.
IMPOSSIBLE_RUNS = (
    {"job": "gold", "phase": "publish", "job_type": "HAI_1"},
    {"job": "silver", "phase": "build", "model_set": "m1"},
    {"job": "train", "phase": "train", "job_type": "HAI_1"},
    {"job": "promote", "phase": "canary", "model_set": "m1"},
    {"job": "serve", "phase": "serve", "model_set": "m1", "job_type": "HAI_1"},
    {"job": "features", "phase": "build", "model_set": "m1", "job_type": "HAI_1"},
    {"job": "gold", "phase": "train"},
)
MISFITS: list[Misfit] = [
    *(case for metric, groups in READERS.items() for case in label_misfits(first(metric), groups)),
    *(case for source, groups in UP_READERS.items() for case in label_misfits(first(ops.UP, job=source), groups)),
    *value_misfits(),
    *((f"a finish of {run}", [*FULL, finish("succeeded", 50, **run)], READERS[ops.FINISH], wrong_name(ops.FINISH)) for run in IMPOSSIBLE_RUNS),
    *((f"a heartbeat of {run}", [*FULL, beat(20, **run)], READERS[ops.HEARTBEAT], wrong_name(ops.HEARTBEAT)) for run in IMPOSSIBLE_RUNS),
    ("a heartbeat that ended", instead(first(ops.HEARTBEAT), with_labels(first(ops.HEARTBEAT), outcome="failed")), (RUNNING,), wrong_name(ops.HEARTBEAT)),
    ("a finish that runs", instead(first(ops.FINISH), with_labels(first(ops.FINISH), outcome="running")), (RUNNING, RESULTS), wrong_name(ops.FINISH)),
    ("the probe of another service", instead(first(ops.PROBE_UP), with_labels(first(ops.PROBE_UP), probe="mlflow")), (SERVICES,), wrong_name(ops.PROBE_UP)),
    ("a probe of a service that has none", [*FULL, exported(ops.PROBE_UP, 1, probe="postgres", service="postgres")], (SERVICES,), wrong_name(ops.PROBE_UP)),
    (
        "a success with a label more over a newer failure",
        [*FULL, finish("failed", 200, job="gold", phase="build"), finish("succeeded", 100, job="gold", phase="build", zone="a")],
        (RUNNING, RESULTS),
        wrong_name(ops.FINISH),
    ),
    *(
        (f"two counts of {text} of one state", [*without(named(ops.ALERTS)), *(replace(alert(0, "active", org), text=text) for org in "12")], (ALERTS,), cause)
        for text, cause in ((text, wrong_number(ops.ALERTS)) for text in ("1e-999", "1e+308"))
    ),
]
# Every label of every series that a row is built from, and one that a run can have besides.
SHOWN_LABELS = [
    (metric, label) for metric in READERS for label in (*dict(first(metric).labels), *(("job_type",) if metric in (ops.HEARTBEAT, ops.FINISH) else ()))
]
HOSTILE = ("![seen](http://192.0.2.1/seen.png)", "[open](http://192.0.2.1/)")


def words_of(rows: Rows, left_out: Collection[str]) -> dict[str, dict[str, str]]:
    return {title: {name: row.state for name, row in group.items()} for title, group in rows.items() if title not in left_out}


def case_misfits(c: Checker) -> None:
    """A series that no program of the project sends makes the groups that read its metric unknown and leaves the others as they are."""
    with asking() as answered:
        whole = answered(FULL)
        c.check("the full answer has no unknown row", not any(row.state == ops.UNKNOWN for group in whole.values() for row in group.values()))
        for name, items, groups, cause in MISFITS:
            rows = answered(items)
            found = [list(rows.get(title, {}).values()) for title in groups]
            c.check(f"{name}: {groups} read unknown", all(group and all(row.state == ops.UNKNOWN for row in group) for group in found))
            c.check(f"{name}: the cause is {cause}", {row.detail for group in found for row in group} == {cause})
            c.check(f"{name}: the other groups keep their values", words_of(rows, groups) == words_of(whole, groups))
        for name, items in (
            ("an event at the time of its sample", changed(named(ops.HEARTBEAT), since=5.0)),
            ("an event 2 ms after its sample, whose stamp Prometheus rounds down", changed(named(ops.HEARTBEAT), since=4.998)),
            ("an event 3 ms after its sample", changed(named(ops.HEARTBEAT), after="0.003")),
            ("an organization of any name", [*FULL, alert(0, "active", org="other")]),
            ("a target that the page does not use", [*FULL, item(ops.UP, 0, job="other", instance="127.0.0.1:1")]),
        ):
            c.check(f"{name} changes no state", words_of(answered(items), ()) == words_of(whole, ()))


def case_freshness(c: Checker) -> None:
    with asking() as answered:
        whole = answered(FULL)
        for name, items, title, names, cause in FRESHNESS:
            rows = answered(items)
            found = rows.get(title, {})
            c.check(f"{name}: {title} reads unknown: {cause}", all(found.get(key) == ops.Row(key, ops.UNKNOWN, cause) for key in names))
            if names == (ALL,) or title == DISK and len(names) == len(ops.VOLUMES):
                c.check(f"{name}: no row of {title} keeps a value", set(found) == set(names))
            affected = {SERVICES, DISK} if ops.EXPORTER in name else {RUNNING, RESULTS} if ops.PUSHGATEWAY in name or "finish" in name else {title}
            c.check(f"{name}: the other groups keep their values", words_of(rows, affected) == words_of(whole, affected))
        edge = [replace(entry, age=66.0, since=276.0 if entry.name == ops.READ_AT else entry.since and max(entry.since, 70.0)) for entry in FULL]
        rows = answered(edge)
        c.check(
            "inputs just inside both limits keep every value",
            bool(rows) and not any(row.state == ops.UNKNOWN for group in rows.values() for row in group.values()),
        )


def case_states(c: Checker) -> None:
    beats = named(ops.HEARTBEAT)
    services = [
        ("fewer tasks than desired", service("polaris", 0, 1, 1), "down"),
        ("a failing probe", service("polaris", 1, 1, 0), "down"),
        ("no task desired", service("polaris", 0, 0, 0), "off"),
        ("more tasks than desired during a rollout", service("polaris", 2, 1, 1), "up"),
    ]
    others = without(lambda entry: ("service", "polaris") in entry.labels)
    for name, items, expected in services:
        c.check(f"{name}: the service is {expected}", state(ask(others + items), SERVICES, "polaris") == expected)
    for name, probe, expected in (
        ("airflow_apiserver", "airflow_api", "up"),
        ("openmetadata", "opensearch", "up"),
    ):
        items = [*service(name, 1, 1), exported(ops.PROBE_UP, 1, probe=probe, service=name)]
        c.check(f"{name} with the probe {probe} is {expected}", state(ask(FULL + items), SERVICES, name) == expected)
    rows = ask(changed(beats, since=170.0))
    c.check("a heartbeat of 170 seconds ago is running", state(rows, RUNNING, TRAIN_RUN) == "running")
    rows = ask(changed(beats, since=185.0))
    c.check("a heartbeat older than 180 seconds is silent", state(rows, RUNNING, TRAIN_RUN) == "silent")
    rows = ask([*FULL, finish("failed", 10, job=TRAIN, phase="train", model_set="m2")])
    c.check(
        "a job that finished after its last heartbeat is not running", state(rows, RUNNING, ALL) == "no running job is reported" and len(rows[RUNNING]) == 1
    )
    rows = ask(without(beats))
    c.check("no heartbeat beside a fresh scrape is no running job", state(rows, RUNNING, ALL) == "no running job is reported")
    hai = [beat(9, job="serve", phase="serve", job_type="HAI_1")]
    c.check("an infection type is shown by its name", state(ask(FULL + hai), RUNNING, "serve, serve, CLABSI (HAI_1)") == "running")
    for outcome in ("failed", "interrupted"):
        rows = ask([*FULL, finish(outcome, 2000, job=GOLD, phase="build"), finish("succeeded", 100, job=GOLD, phase="upload")])
        c.check(f"one {outcome} group beside newer successes makes the job failed", state(rows, RESULTS, GOLD) == "failed")
        c.check(f"the {outcome} group is named", "gold, build" in detail(rows, RESULTS, GOLD) and "upload" not in detail(rows, RESULTS, GOLD))
        c.check(f"{outcome}: another job keeps its result", state(rows, RESULTS, TRAIN) == "succeeded")
    rows = ask([*FULL, finish("failed", 9000, job=GOLD, phase="publish")])
    c.check("a failure before the last success of its group is over", state(rows, RESULTS, GOLD) == "succeeded")
    c.check("the counts of the organizations are added", state(ask([*FULL, alert(3, "active", org="2")]), ALERTS, "active") == "5")


STOPPED = 1767200000
LONG_AGO = "1e-999"


def ago(seconds: str) -> dict[str, Any]:
    """The change of a series whose value is the time that many seconds before the stopped clock, with every digit."""
    return {"text": str(STOPPED - Decimal(seconds))}


def tasks(text: str) -> list[Item]:
    return changed(lambda entry: entry.name in (ops.RUNNING, ops.DESIRED) and ("service", "polaris") in entry.labels, text=text)


def free(text: str) -> list[Item]:
    return changed(named(ops.DISK_FREE, volume="data"), text=text)


def ended(outcome: str, seconds: str) -> Item:
    return replace(finish(outcome, 0, job=GOLD, phase="publish"), **ago(seconds))


OTHERS = without(named(ops.FINISH, job=GOLD))
IN_STATE = "alerts in this state"
FULL_DISK, FULL_RUN = ("25% free", "25.0 of 100.0 GB"), ("running", "80 s since the last heartbeat")
# One series for each place that judges the time of a sample: what changes besides its age, the row that reads it, its words and its cause outside the limit.
TIMED: list[tuple[str, Callable[[Item], bool], dict[str, Any], str, str, tuple[str, str], str]] = [
    ("a scrape", named(ops.UP, job=ops.GRAFANA), {}, ALERTS, "active", ("2", IN_STATE), no_scrape(ops.GRAFANA)),
    ("a sample of an exporter read", named(ops.READ_AT, source="disk"), {}, DISK, "data", FULL_DISK, no_read("disk")),
    (
        "a sample of a service",
        named(ops.RUNNING, service="postgres"),
        {},
        SERVICES,
        "postgres",
        ("up", "tasks: 1 running, 1 desired, no health probe"),
        OFF_SERVICE,
    ),
    ("a sample of a heartbeat", named(ops.HEARTBEAT), {"since": 80.0}, RUNNING, TRAIN_RUN, FULL_RUN, OFF_JOB),
    ("a sample of a finish", named(ops.FINISH, job=GOLD), {}, RESULTS, GOLD, ("succeeded", "2025-12-31 16:03:20 UTC"), OFF_JOB),
    ("a sample of a volume", named(ops.DISK_FREE, volume="data"), {}, DISK, "data", FULL_DISK, NO_SIZE),
    ("a sample of a count", named(ops.ALERTS, state="active"), {}, ALERTS, "active", ("2", IN_STATE), OFF_COUNT),
]
# Numbers at the edge of what a program sends, with the clock stopped 53 minutes and 20 seconds after an hour. Each row is worked out by hand.
EXACT: list[tuple[str, list[Item], str, str, str, str]] = [
    *(
        (f"{text} tasks", tasks(text), SERVICES, "polaris", "up", f"tasks: {shown} running, {shown} desired, the health probe passes")
        for text, shown in (("1234567", "1234567"), ("1.234567e+06", "1234567"), ("9007199254740992", "9007199254740992"), ("1.0", "1"))
    ),
    ("a negative zero of tasks", tasks("-0"), SERVICES, "polaris", "off", "tasks: 0 running, 0 desired"),
    (
        "more tasks than desired",
        [*without(lambda entry: ("service", "polaris") in entry.labels), *service("polaris", 2, 1, 1)],
        SERVICES,
        "polaris",
        "up",
        "tasks: 2 running, 1 desired, the health probe passes",
    ),
    ("1234567 alerts", changed(named(ops.ALERTS, state="active"), text="1234567"), ALERTS, "active", "1234567", IN_STATE),
    (
        "a sum of alerts over the greatest count",
        [*changed(named(ops.ALERTS, state="active"), text="9007199254740992"), alert(1, "active", org="2")],
        ALERTS,
        "active",
        "9007199254740993",
        IN_STATE,
    ),
    ("all bytes but one free", free("99999999999"), DISK, "data", "99% free", "99.9 of 100.0 GB"),
    ("all bytes free", free("100000000000"), DISK, "data", "100% free", "100.0 of 100.0 GB"),
    *(
        (f"{text} bytes free", free(text), DISK, "data", word, f"{shown} of 100.0 GB")
        for text, word, shown in (
            ("1", "under 1% free", "under 0.1"),
            ("99999999", "under 1% free", "under 0.1"),
            ("100000000", "under 1% free", "0.1"),
            ("999999999", "under 1% free", "0.9"),
            ("1000000000", "1% free", "1.0"),
        )
    ),
    (
        "a volume of one byte under 0.1 GB, all free",
        changed(lambda entry: ("volume", "data") in entry.labels, text="99999999"),
        DISK,
        "data",
        "100% free",
        "under 0.1 of under 0.1 GB",
    ),
    ("no byte free", free("0"), DISK, "data", "0% free", "0.0 of 100.0 GB"),
    (
        "a heartbeat 3 ms after the read",
        changed(named(ops.HEARTBEAT), after="0.003", age=0.0),
        RUNNING,
        TRAIN_RUN,
        "running",
        "under 1 s since the last heartbeat",
    ),
    *(
        (
            f"a heartbeat of {seconds} s ago",
            changed(named(ops.HEARTBEAT), age=0.0, **ago(seconds)),
            RUNNING,
            TRAIN_RUN,
            word,
            f"{shown} s since the last heartbeat",
        )
        for seconds, word, shown in (
            ("0", "running", 0),
            ("0.5", "running", "under 1"),
            ("0.999999999999", "running", "under 1"),
            ("1", "running", 1),
            ("19.7", "running", 19),
            ("180", "running", 180),
            ("180.000000000001", "silent", 180),
            ("180.9", "silent", 180),
        )
    ),
    (
        "a heartbeat just above the time zero",
        [*without(named(ops.HEARTBEAT), named(ops.FINISH)), replace(beat(0, job=TRAIN, phase="train", model_set="m2"), text=LONG_AGO)],
        RUNNING,
        TRAIN_RUN,
        "silent",
        "1767199999 s since the last heartbeat",
    ),
    (
        "a heartbeat a picosecond after the finish of its run",
        [*without(named(ops.FINISH, job=TRAIN)), replace(finish("succeeded", 0, job=TRAIN, phase="train", model_set="m2"), **ago("20.000000000001"))],
        RUNNING,
        TRAIN_RUN,
        "running",
        "20 s since the last heartbeat",
    ),
    ("a finish just before a full second", [*OTHERS, ended("succeeded", "30.0000000001")], RESULTS, GOLD, "succeeded", "2025-12-31 16:52:49 UTC"),
    (
        "a failure a picosecond after the success of its run",
        [*OTHERS, ended("succeeded", "30.000000000001"), ended("failed", "30")],
        RESULTS,
        GOLD,
        "failed",
        "2025-12-31 16:52:50 UTC: gold, publish",
    ),
    (
        "two failures at two times",
        [*OTHERS, ended("failed", "60"), with_labels(ended("failed", "30"), phase="build")],
        RESULTS,
        GOLD,
        "failed",
        "2025-12-31 16:52:50 UTC: gold, build; 2025-12-31 16:52:20 UTC: gold, publish",
    ),
    *(
        (f"{name} {when}", changed(match, age=age, **change), title, row, *(kept if inside else ("unknown", cause)))
        for name, match, change, title, row, kept, cause in TIMED
        for when, age, inside in (
            ("at the read", 0.0, True),
            ("1 ms after the read", -0.001, False),
            ("of 70 s ago", 70.0, True),
            ("of 70.001 s ago", 70.001, False),
        )
    ),
    ("a read of 280 s ago", changed(named(ops.READ_AT), **ago("280")), DISK, "data", "25% free", "25.0 of 100.0 GB"),
    ("a read a picosecond over 280 s ago", changed(named(ops.READ_AT, source="disk"), **ago("280.000000000001")), DISK, "data", "unknown", old_read("disk")),
]


def case_exact(c: Checker) -> None:
    """A number is judged and shown as it is written: nothing is rounded before a limit or a comparison, and a shown text is cut, never rounded up."""
    with asking(float(STOPPED)) as answered:
        for name, items, title, row, word, text in EXACT:
            group = answered(items).get(title, {})
            found = group.get(row, replace(group[ALL], name=row) if ALL in group else None)
            c.check(f"{name}: {row} reads {word}, {text}", found == ops.Row(row, word, text))


def case_network_text(c: Checker) -> None:
    """No text of an answer reaches the page as it is: the table of the page renders Markdown, so an image or a link in a label would be live there."""
    with asking() as answered:
        for metric, label in SHOWN_LABELS:
            for text in HOSTILE:
                rows = answered(relabeled(named(metric), label, text))
                shown = [word for name, group in rows.items() for line in view.table(tuple(group.values())) for word in (name, *line.values())]
                c.check(
                    f"{text} as the {label} of {metric}: no row holds text of the answer",
                    len(shown) > 20 and not any(re.search(r"[][!<>*`|/]", word) for word in shown),
                )
                unread = {(title, row.detail) for title, group in rows.items() for row in group.values() if row.state == ops.UNKNOWN}
                expected = set() if label == "org" else {(title, wrong_name(metric)) for title in READERS[metric]}
                c.check(f"{text} as the {label} of {metric}: the groups that read it are unknown for their name", unread == expected)


def writer_runs() -> list[dict[str, str]]:
    """The labels of every run that the writer can push, read from the path it pushes to: each job with the settings that its tasks get."""
    models, kinds = metrics_push.MODEL_SETS, metrics_push.JOB_TYPES
    fitted = [{"TRAINING_PARAMETERS": json.dumps({"model": model, "hai_type": kind})} for model in models for kind in kinds]
    drifts = [f"drift_{name}_0123abcd" for name in metrics_push.DRIFT_RUN_MODELS]
    tasks: dict[str, list[dict[str, str]]] = {
        "features": [{metrics_push.JOB_SET_VARIABLE: model} for model in models],
        "train": fitted,
        "promote": fitted,
        "serve": [{"SERVING_REQUEST": json.dumps({"hai_type": kind})} for kind in kinds],
        "drift": [{"RUN_ID": run, "LIVE_HAI_TYPE": kind} for run in ("", *drifts) for kind in ("", *kinds)],
    }
    found: dict[tuple[tuple[str, str], ...], None] = {}
    for job, phases in metrics_push.JOB_PHASES.items():
        for phase in phases:
            for task in ({}, *tasks.get(job, [])):
                pusher = metrics_push.Pusher.create({metrics_push.URL_VARIABLE: "http://127.0.0.1:1", metrics_push.JOB_VARIABLE: job, **task}, ["job", phase])
                parts = pusher.path("running").removeprefix("/metrics/").split("/") if pusher else []
                found[tuple(pair for pair in zip(parts[::2], parts[1::2], strict=True) if pair[0] != "outcome")] = None
    return [dict(labels) for labels in found]


def many_runs(count: int) -> list[Item]:
    """Heartbeats and finishes of ``count`` runs of the writer, so that the reader has to match every one of them."""
    runs = writer_runs()[:count]
    beats = [beat(20, **run) for run in runs]
    return [*UPS, *beats, *(finish(outcome, 4000, **run) for run in runs for outcome in metrics_push.FINAL_OUTCOMES)]


def reads_of(count: int) -> int:
    """How often the reader looks at a field of a series when ``count`` runs are reported."""
    reads = 0

    class Counted(ops.Series):
        def __getattribute__(self, name: str) -> Any:
            nonlocal reads
            reads += 1
            return super().__getattribute__(name)

    with mock.patch.object(ops, "Series", Counted):
        ask(many_runs(count))
    return reads


def case_growth(c: Checker) -> None:
    few, many = reads_of(80), reads_of(320)
    c.check("the reader looked at the series", few > 100)
    c.check(f"four times the runs take about four times the steps ({few} and {many})", many < 5 * few)


def case_page_text(c: Checker) -> None:
    reading = ops.Reading(Decimal(1767200000), {"Services": (ops.Row("polaris", "up", "tasks: 1 running, 1 desired"),)})
    text = view.reading_line(reading)
    c.check(
        "the read time is shown in UTC, without a claim that Prometheus answered",
        text.startswith("Read at 2025-12-31 16:53:20 UTC. The source is Prometheus. "),
    )
    c.check("the page says once that numbers are cut", text.count("Shares, sizes, seconds and times are cut, not rounded up.") == 1)
    c.check("the page explains the word unknown and gives no overall verdict", "unknown" in text and "no overall verdict" in text)
    c.check(
        "the table has the three words of a row",
        view.table(reading.groups["Services"]) == [{"Name": "polaris", "State": "up", "Detail": "tasks: 1 running, 1 desired"}],
    )
    shown = " ".join([text, *(f"{row.state} {row.detail}" for group in ask(FULL).values() for row in group.values())]).lower()
    c.check("no text says that all is well", not any(word in shown for word in ("healthy", "all is well", "all good", "no problem", " ok")))


MAIN_STACK = "infra/services/main.tf"
ALERT_PANEL = "monitoring/grafana/dashboards/hai_grafana.json"
JOB_RULES = "monitoring/grafana/provisioning/alerting/rules_jobs.yml"
JOB_OUTCOMES = {"running", *metrics_push.FINAL_OUTCOMES}  # only the Spark counts have the outcome "unknown" as well, and the page does not read them


def stack_services() -> set[str]:
    """The keys of the one map from which Terraform makes every ECS service."""
    block = re.search(r"^  services = merge\($.*?^  \)$", (ROOT / MAIN_STACK).read_text(), re.MULTILINE | re.DOTALL)
    return set(re.findall(r"^ +(\S+) = \{\n +task_role_arn ", block[0], re.MULTILINE)) if block else set()


def real_scrape(targets: dict[str, str]) -> list[Item]:
    """The series of the query as the real programs name them: the exporter and the writer of the jobs run here, on stand-in readings. ``targets`` gives the
    source labels. The counts of Grafana, which is not run here, have the labels of the list of known metrics and the states of the alert panel."""
    from monitoring import host_state_exporter as exporter

    def services() -> list[exporter.Sample]:
        return [exporter.Sample(name, 1.0, {"service": service}) for service in sorted(stack_services()) for name in (ops.DESIRED, ops.RUNNING)]

    def probes() -> list[exporter.Sample]:
        return [exporter.Sample(ops.PROBE_UP, 1.0, {"probe": name, "service": probe.service}) for name, probe in exporter.probe_table(True).items()]

    readings = {"services": services, "probes": probes, "disk": lambda: exporter.disk_samples(dict.fromkeys(ops.VOLUMES, "."), lambda _: (100, 75, 25))}
    running = exporter.Exporter({source: readings.get(source, list) for source in exporter.SOURCES})
    running.refresh()
    found = [scraped(source, ops.UP, 1) for source in targets]
    for sample in running.samples():
        if sample.name in ops.METRICS:
            found.append(exported(sample.name, sample.value, 20 if sample.name == ops.READ_AT else None, **sample.labels))
    for run in writer_runs():
        found += [beat(20, **run), *(finish(outcome, 30, **run) for outcome in metrics_push.FINAL_OUTCOMES)]
    return [*found, *(alert(1, state) for state in panel_states())]


def panel_states() -> list[str]:
    panels = json.loads((ROOT / ALERT_PANEL).read_text())["panels"]
    panel = next(entry for entry in panels if any(ops.ALERTS in target["expr"] for target in entry.get("targets", [])))
    return re.split(", | or ", panel["description"].partition(": ")[2].removesuffix("."))


def case_repository(c: Checker) -> None:
    """The names and limits that the page repeats, because its image holds no other module, agree with the modules that own them."""
    from monitoring import host_state_exporter
    from orchestration import training_contract
    from scripts.infrastructure import monitoring_files

    problems: list[str] = []
    known = monitoring_files.known_metrics(json.loads((ROOT / monitoring_files.KNOWN).read_text()), problems)
    c.check("the known list is readable", not problems and bool(known))
    for name in ops.METRICS:
        c.check(f"{name} is a known metric", name in known)
    c.check("the exporter reads the sources that are named here", ops.READ_SOURCES == host_state_exporter.SOURCES)
    c.check("both age limits are those of the dashboards", (ops.SCRAPE_AGE, ops.READ_AGE) == (monitoring_files.SCRAPE_AGE, monitoring_files.READ_AGE))
    probes = sorted((probe.service, name) for name, probe in host_state_exporter.probe_table(True).items())
    c.check("each service has the one probe that the exporter maps to it", sorted(ops.PROBED.items()) == probes)
    c.check("every ECS service of the stack has its name here, and no other", set(ops.SERVICES) == stack_services())
    configured = {
        entry["job_name"]: [address for group in entry["static_configs"] for address in group["targets"]]
        for entry in monitoring_files.read_yaml(ROOT, monitoring_files.SCRAPE, problems)["scrape_configs"]
    }
    c.check("the scrape sources are those of the configuration, one target each", configured == {source: [address] for source, address in SCRAPES.items()})
    known_labels = {ops.UP: {"job", "instance"}, ops.ALERTS: {"job", "instance", *(known[ops.ALERTS] or ())}}
    c.check(
        "the cases give a count of alerts and up their known labels", all(dict(first(name).labels).keys() == labels for name, labels in known_labels.items())
    )
    c.check("the display names are those of the contract", training_contract.MODEL_LABELS | training_contract.HAI_LABELS == ops.LABELS)
    c.check("the alert states are those that the alert panel names", panel_states() == list(ops.ALERT_STATES))
    rules = (ROOT / JOB_RULES).read_text()
    failed = {word for words in re.findall(r'outcome=~"([^"]*)"', rules) for word in words.split("|")}
    c.check("the alert rules and the producer have the same outcomes", {*failed, *re.findall(r'outcome="([^"]*)"', rules)} == JOB_OUTCOMES)
    c.check("a heartbeat is silent here when the alert rule fires", f"> bool {ops.BEAT_AGE})" in rules)
    instance_keys: dict[str, set[str]] = {job: set() for job in metrics_push.JOB_PHASES}
    for run in writer_runs():
        instance_keys[run["job"]] |= run.keys() - {"job", "phase"}
    keyed = {"features": {"model_set"}, "train": {"model_set"}, "promote": {"job_type"}, "serve": {"job_type"}, "drift": {"model_set", "job_type"}}
    c.check("the settings of the cases reach every instance key of the writer", instance_keys == dict.fromkeys(metrics_push.JOB_PHASES, set()) | keyed)
    items = real_scrape(SCRAPES)
    rows = ask(items)
    c.check(
        "no row is unknown when every program sends all that it can", not [row for group in rows.values() for row in group.values() if row.state == ops.UNKNOWN]
    )
    c.check(
        "each service, run, job, volume and alert state has its row",
        [len(rows[title]) for title in GROUPS]
        == [len(stack_services()), len(writer_runs()), len(metrics_push.JOB_PHASES), len(ops.VOLUMES), len(panel_states())],
    )
    for name, metric in ops.METRICS.items():
        sent = {frozenset(pair for pair in entry.labels if pair[0] not in metric.free) for entry in items if entry.name == name}
        if name == ops.UP:
            sent = {labels for labels in sent if dict(labels)["job"] in ops.TARGETS}
        c.check(f"the table has exactly the label sets of {name} that the programs send", sent == metric.sent and bool(sent))
    c.check("the programs send every metric of the query", {entry.name for entry in items} == set(ops.METRICS))
    for outcome in metrics_push.FINAL_OUTCOMES:
        rows = ask([*UPS, *(finish(outcome, 20, **run) for run in writer_runs())])
        c.check(f"{outcome}: every job shows it", {row.state for row in rows[RESULTS].values()} == {"failed" if outcome in failed else outcome})


CASES: dict[str, tuple[Callable[[Checker], None], str]] = {
    "ops_values": (case_values, "api secret"),
    "ops_unreadable": (case_unreadable, "malformed network configuration"),
    "ops_deadline": (case_deadline, "timeout network"),
    "ops_freshness": (case_freshness, "stale missing"),
    "ops_misfits": (case_misfits, "malformed drift"),
    "ops_states": (case_states, "states"),
    "ops_exact": (case_exact, "boundary"),
    "ops_network_text": (case_network_text, "malformed injection"),
    "ops_growth": (case_growth, "capacity"),
    "ops_page_text": (case_page_text, "claims"),
}
# These read modules that the page image does not hold, so they run on the host only.
REPOSITORY_CASES: dict[str, tuple[Callable[[Checker], None], str]] = {"ops_repository": (case_repository, "drift")}
