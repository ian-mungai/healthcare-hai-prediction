"""The operational state that the Streamlit page lists: services, running jobs, last job results, free disk and alert counts.

``read`` sends one query to Prometheus on the host loopback address and returns rows of words. ``METRICS`` describes every series that the project's programs
send. A series that differs makes the groups that read its metric unknown. A value shows only while its own sample, the scrape that brought it and, for the
host state exporter, the read behind it are recent. Anything missing, old, impossible or unreadable is the word ``unknown`` with its cause, and nothing here
gives an overall verdict. A row shows known words and numbers only, never text of the answer, because the table of the page renders Markdown. The module and
the one it imports use the standard library only. infra/services/streamlit.tf sets ``PROMETHEUS_URL``.
"""

from __future__ import annotations

import contextlib
import http.client
import json
import logging
import re
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, localcontext

from scripts import metrics_push
from scripts.streamlit_app import client

LOG = logging.getLogger("streamlit_app.ops")

URL_VARIABLE = "PROMETHEUS_URL"
URL_PATTERN = re.compile(r"http://127\.0\.0\.1:([0-9]{1,5})")
DEADLINE_SECONDS, QUERY_TIMEOUT = 5.0, "4s"
MAX_ANSWER_BYTES = 1024 * 1024
REFRESH_SECONDS = 60
# A scrape is written every 30 seconds and the exporter reads its sources every 120: the same limits as on the dashboards. A job beats every 30 seconds.
SCRAPE_AGE, READ_AGE, BEAT_AGE = 70, 280, 180

# Prometheus moves the stamp of a scrape back by up to 2 ms (ScrapeTimestampTolerance) and cuts it to the millisecond.
STAMP_SECONDS = Decimal("0.003")
SAMPLE_TIME = re.compile(r"[0-9]{1,10}(\.[0-9]{1,9})?")
# The programs send 64-bit floats, which hold every whole number up to this one.
GREATEST_COUNT = 2**53
# A possible time has up to 10 whole digits and, in the form of client.NUMBER_PATTERN, up to 1,021 decimals: with these digits no sum or difference is rounded.
DIGITS = 1100

GROUPS = ("Services", "Running jobs", "Last job results", "Free disk", "Alerts")
SERVICE_STATE, RUNNING_JOBS, JOB_RESULTS, FREE_DISK, ALERT_COUNTS = GROUPS
EXPORTER, PUSHGATEWAY, GRAFANA = "host_state_exporter", "pushgateway", "grafana"
UP = "up"
READ_AT = "host_state_exporter_source_last_success_timestamp_seconds"
PROBE_UP = "hai_service_probe_up"
RUNNING, DESIRED = "hai_service_tasks_running", "hai_service_tasks_desired"
HEARTBEAT, FINISH = "hai_job_heartbeat_timestamp_seconds", "hai_job_finish_timestamp_seconds"
DISK_FREE, DISK_TOTAL = "hai_host_disk_free_bytes", "hai_host_disk_total_bytes"
ALERTS = "grafana_alerting_alertmanager_alerts"

# The scrape targets that the page needs with the groups that read them, the sources of the exporter, the services that it probes with the name of the one
# probe of each, every other ECS service, the states of the alert panel and the display names: copies, because the page image does not hold their owners. The
# case ops_repository compares them.
TARGETS = {
    EXPORTER: ("127.0.0.1:9103", (SERVICE_STATE, FREE_DISK)),
    PUSHGATEWAY: ("127.0.0.1:9091", (RUNNING_JOBS, JOB_RESULTS)),
    GRAFANA: ("127.0.0.1:3001", (ALERT_COUNTS,)),
}
READ_SOURCES = ("host", "services", "probes", "disk", "openmetadata", "opensearch", "bootstrap", "airflow")
PROBED = {name: name for name in ("polaris", "mlflow", "airflow_scheduler", "model_api", "streamlit", "evidently_ui")} | {
    "airflow_apiserver": "airflow_api",
    "openmetadata": "opensearch",
}
SERVICES = (*PROBED, "postgres", "redis", "airflow_dag_processor", "airflow_triggerer", "postgres_backup", "monitoring", "prometheus_history")
ALERT_STATES = ("active", "suppressed", "unprocessed")
VOLUMES = ("data", "scratch", "root")
LABELS = {
    "m1": "OLS baseline",
    "m2": "Elastic Net",
    "m3": "Mixed effects",
    "m4": "Gradient boosting",
    "m5": "Spatial",
    "m6": "Fixed effects",
    "HAI_1": "CLABSI",
    "HAI_2": "CAUTI",
    "HAI_3": "SSI colon",
    "HAI_4": "SSI hysterectomy",
    "HAI_5": "MRSA",
    "HAI_6": "C. difficile",
}
ALL, UNKNOWN = "all", "unknown"
WINDOW = f"from the {SCRAPE_AGE} seconds before the read time"
JOB_CAUSE = f"a sample of the job is not {WINDOW}"
NAME_CAUSE = "the labels of a series are not a known set"
NUMBER_CAUSE = "a number is not possible"
ANSWER_CAUSE = "the answer of Prometheus could not be used"
RUN_LABELS = ("job", "phase", "model_set", "job_type")

Number = int | Decimal
Run = tuple[str, ...]
Labels = frozenset[tuple[str, str]]


@dataclass(frozen=True)
class Row:
    name: str
    state: str
    detail: str


@dataclass(frozen=True)
class Reading:
    at: Decimal
    groups: dict[str, tuple[Row, ...]]


@dataclass(frozen=True)
class Series:
    """The last sample of one series."""

    name: str
    labels: dict[str, str]
    at: Decimal
    value: Number


@dataclass(frozen=True)
class Metric:
    """The groups that read a metric, the label sets that its program sends, the reader of its number and the labels whose text belongs to a vendor.
    The reader gets the exact number and the time of its sample and returns None for a number that is not possible."""

    groups: tuple[str, ...]
    sent: frozenset[Labels]
    number: Callable[[Decimal, Decimal], Number | None]
    free: frozenset[str] = frozenset()


def as_time(number: Decimal, at: Decimal) -> Decimal | None:
    return number if 0 < number <= at + STAMP_SECONDS else None


def as_count(number: Decimal, at: Decimal) -> int | None:
    return int(number) if 0 <= number <= GREATEST_COUNT and number == int(number) else None


def as_flag(number: Decimal, at: Decimal) -> int | None:
    return int(number) if number in (0, 1) else None


def scraped(job: str, *own: Mapping[str, str]) -> frozenset[Labels]:
    """The label sets of a scraped metric: its own labels and those of its one source."""
    return frozenset(frozenset({**labels, "job": job, "instance": TARGETS[job][0]}.items()) for labels in own)


def writer_runs() -> set[Run]:
    """Every job, phase, model and infection type that scripts/metrics_push.py pushes together, as its own functions answer for each setting that they read."""
    settings: list[dict[str, str]] = [{}, *({metrics_push.JOB_SET_VARIABLE: model} for model in metrics_push.MODEL_SETS)]
    for variable, field_name, key in metrics_push.INSTANCE_PARAMETERS.values():
        settings += [{variable: json.dumps({field_name: value})} for value in metrics_push.INSTANCE_VALUES[key]]
    for model in ("", *metrics_push.DRIFT_RUN_MODELS):
        settings += [{"RUN_ID": f"drift_{model}_00000000", "LIVE_HAI_TYPE": kind} for kind in ("", *metrics_push.JOB_TYPES)]
    runs: set[Run] = set()
    for job, phases in metrics_push.JOB_PHASES.items():
        for environ in settings:
            with contextlib.suppress(ValueError):
                keys = metrics_push.instance_of(job, environ)
                runs |= {(job, phase, *(keys.get(label, "") for label in RUN_LABELS[2:])) for phase in phases}
    return runs


def pushed(outcomes: Sequence[str]) -> frozenset[Labels]:
    """The label sets of a pushed metric. Prometheus keeps the labels of the push and adds no instance, because the Pushgateway sends an empty one."""
    return frozenset(
        frozenset({("outcome", outcome), *(pair for pair in zip(RUN_LABELS, run, strict=True) if pair[1])}) for run in writer_runs() for outcome in outcomes
    )


TASKS = Metric((SERVICE_STATE,), scraped(EXPORTER, *({"service": name} for name in SERVICES)), as_count)
DISK = Metric((FREE_DISK,), scraped(EXPORTER, *({"volume": name} for name in VOLUMES)), as_count)
METRICS = {
    UP: Metric(GROUPS, frozenset().union(*(scraped(job, {}) for job in TARGETS)), as_flag),
    READ_AT: Metric(TARGETS[EXPORTER][1], scraped(EXPORTER, *({"source": name} for name in READ_SOURCES)), as_time),
    PROBE_UP: Metric((SERVICE_STATE,), scraped(EXPORTER, *({"service": name, "probe": probe} for name, probe in PROBED.items())), as_flag),
    RUNNING: TASKS,
    DESIRED: TASKS,
    HEARTBEAT: Metric((RUNNING_JOBS,), pushed(metrics_push.OUTCOMES[:1]), as_time),
    FINISH: Metric((RUNNING_JOBS, JOB_RESULTS), pushed(metrics_push.FINAL_OUTCOMES), as_time),
    DISK_FREE: DISK,
    DISK_TOTAL: DISK,
    ALERTS: Metric((ALERT_COUNTS,), scraped(GRAFANA, *({"state": state} for state in ALERT_STATES)), as_count, free=frozenset({"org"})),
}


def misfit(name: str, labels: dict[str, str], number: Number | None) -> tuple[tuple[str, ...], str]:
    """The groups that cannot be shown because the series is not one that its program sends, and the cause. The state of a scrape target that the page does not
    use belongs to no group."""
    metric = METRICS[name]
    known = metric.free <= labels.keys() and frozenset(pair for pair in labels.items() if pair[0] not in metric.free) in metric.sent
    if known and number is not None:
        return (), ""
    groups = TARGETS.get(labels["job"], ("", ()))[1] if name == UP and "job" in labels else metric.groups
    return groups, f"{NUMBER_CAUSE if known else NAME_CAUSE} ({name})"


def unknown(cause: str, names: Sequence[str] = (ALL,)) -> tuple[Row, ...]:
    return tuple(Row(name, UNKNOWN, cause) for name in names)


def unread(title: str, cause: str) -> tuple[Row, ...]:
    """The rows of a whole group that cannot be shown."""
    return unknown(cause, VOLUMES if title == FREE_DISK else (ALL,))


def outside_window(items: Sequence[Series], now: Decimal) -> bool:
    """Whether a sample is older than the limit or later than the read."""
    return any(not 0 <= now - item.at <= SCRAPE_AGE for item in items)


def grouped[Key](found: Sequence[Series], names: Sequence[str], key_of: Callable[[Series], Key]) -> dict[Key, list[Series]]:
    groups: dict[Key, list[Series]] = {}
    for item in found:
        if item.name in names:
            groups.setdefault(key_of(item), []).append(item)
    return groups


def run_of(item: Series) -> Run:
    """The job, phase, model and infection type of a job metric. The last two are empty for a job that has none."""
    return tuple(item.labels.get(label, "") for label in RUN_LABELS)


def run_name(run: Run) -> str:
    return ", ".join(f"{LABELS[part]} ({part})" if part in LABELS else part for part in run if part)


def scrape_problem(found: Sequence[Series], now: Decimal, job: str) -> str:
    """Why the values that Prometheus scrapes from ``job`` cannot be shown, or an empty text."""
    ups = [item for item in found if item.name == UP and item.labels.get("job") == job]
    if not ups or outside_window(ups, now):
        return f"the last scrape of {job} is missing or not {WINDOW}"
    return "" if all(item.value == 1 for item in ups) else f"the last scrape of {job} failed"


def exporter_problem(found: Sequence[Series], now: Decimal, *sources: str) -> str:
    """Why the values that the exporter read from ``sources`` cannot be shown, or an empty text. The exporter can answer a scrape long after its last read."""
    problem = scrape_problem(found, now, EXPORTER)
    if problem:
        return problem
    for source in sources:
        reads = [item for item in found if item.name == READ_AT and item.labels.get("source") == source]
        if not reads or outside_window(reads, now):
            return f"the sample with the last read of {source} by {EXPORTER} is missing or not {WINDOW}"
        if any(now - item.value > READ_AGE for item in reads):
            return f"the last successful read of {source} that {EXPORTER} reported is over {READ_AGE} seconds old"
    return ""


def service_row(name: str, items: Sequence[Series], now: Decimal) -> Row:
    values = {item.name: item.value for item in items}
    if outside_window(items, now):
        return Row(name, UNKNOWN, f"a sample of the service is not {WINDOW}")
    if not {DESIRED, RUNNING} <= values.keys():
        return Row(name, UNKNOWN, "a task count of the service is missing")
    if name in PROBED and PROBE_UP not in values:
        return Row(name, UNKNOWN, "the health probe results are not those expected of the service")
    desired, running, probe = values[DESIRED], values[RUNNING], values.get(PROBE_UP)
    tasks = f"tasks: {running} running, {desired} desired"
    if desired == 0:
        return Row(name, "off", tasks)
    if running < desired:
        return Row(name, "down", tasks)
    if probe == 0:
        return Row(name, "down", f"{tasks}, the health probe fails")
    return Row(name, "up", f"{tasks}, no health probe" if probe is None else f"{tasks}, the health probe passes")


def services(found: Sequence[Series], now: Decimal) -> tuple[Row, ...]:
    problem = exporter_problem(found, now, "services", "probes")
    if problem:
        return unknown(problem)
    groups = grouped(found, (RUNNING, DESIRED, PROBE_UP), lambda item: item.labels["service"])
    return tuple(service_row(name, items, now) for name, items in sorted(groups.items())) or unknown("no service is reported")


def jobs(found: Sequence[Series], now: Decimal) -> tuple[tuple[Row, ...], tuple[Row, ...]]:
    """The running jobs and the last results. Both read the same finishes."""
    problem = scrape_problem(found, now, PUSHGATEWAY)
    if problem:
        return unknown(problem), unknown(problem)
    ends = grouped(found, (FINISH,), run_of)
    return running_jobs(found, ends, now), last_results(ends, now) or unknown("no finished job is recorded")


def running_jobs(found: Sequence[Series], ends: Mapping[Run, Sequence[Series]], now: Decimal) -> tuple[Row, ...]:
    """The jobs whose latest heartbeat is newer than their latest finish. A heartbeat that stopped reads silent, as the JobVanished alert has it."""
    rows: list[Row] = []
    for run, items in sorted(grouped(found, (HEARTBEAT,), run_of).items()):
        finished = ends.get(run, [])
        beat = max(item.value for item in items)
        age = now - beat
        if outside_window([*items, *finished], now):
            rows += unknown(JOB_CAUSE, (run_name(run),))
        elif beat > max((item.value for item in finished), default=0):
            rows.append(Row(run_name(run), "running" if age <= BEAT_AGE else "silent", f"{int(age) or ('under 1' if age else 0)} s since the last heartbeat"))
    return tuple(rows) or (Row(ALL, "no running job is reported", ""),)


def result_row(job: str, runs: Mapping[Run, Sequence[Series]], now: Decimal) -> Row:
    """Failed when the last failure of any phase, model or infection type of the job is newer than its last success, as the JobFailed alert has it."""
    if any(outside_window(items, now) for items in runs.values()):
        return Row(job, UNKNOWN, JOB_CAUSE)
    passed: dict[Run, Number] = {}
    failed: dict[Run, Number] = {}
    for run, items in runs.items():
        for item in items:
            times = passed if item.labels["outcome"] == "succeeded" else failed
            times[run] = max(item.value, times.get(run, 0))
    open_failures = {run_name(run): at for run, at in failed.items() if at > passed.get(run, 0)}
    if open_failures:
        return Row(job, "failed", "; ".join(f"{utc(at)}: {name}" for name, at in sorted(open_failures.items())))
    return Row(job, "succeeded", utc(max(passed.values())))


def last_results(ends: Mapping[Run, Sequence[Series]], now: Decimal) -> tuple[Row, ...]:
    runs_of: dict[str, dict[Run, Sequence[Series]]] = {}
    for run, items in ends.items():
        runs_of.setdefault(run[0], {})[run] = items
    return tuple(result_row(job, runs, now) for job, runs in sorted(runs_of.items()))


def gigabytes(count: Number) -> str:
    return "under 0.1" if 0 < count < 10**8 else f"{count // 10**8 / 10:.1f}"


def disk_row(volume: str, items: Sequence[Series], now: Decimal) -> Row:
    values = {item.name: item.value for item in items}
    if len(values) != 2 or outside_window(items, now):
        return Row(volume, UNKNOWN, f"a sample of the volume is missing or not {WINDOW}")
    free, total = values[DISK_FREE], values[DISK_TOTAL]
    if not free <= total or not total:
        return Row(volume, UNKNOWN, NUMBER_CAUSE)
    share = "under 1" if 0 < 100 * free < total else 100 * free // total
    return Row(volume, f"{share}% free", f"{gigabytes(free)} of {gigabytes(total)} GB")


def free_disk(found: Sequence[Series], now: Decimal) -> tuple[Row, ...]:
    problem = exporter_problem(found, now, "disk")
    if problem:
        return unread(FREE_DISK, problem)
    groups = grouped(found, (DISK_FREE, DISK_TOTAL), lambda item: item.labels["volume"])
    return tuple(disk_row(volume, groups.get(volume, []), now) for volume in VOLUMES)


def alert_row(state: str, items: Sequence[Series], now: Decimal) -> Row:
    if outside_window(items, now):
        return Row(state, UNKNOWN, f"a sample of the count is not {WINDOW}")
    return Row(state, f"{sum(item.value for item in items)}", "alerts in this state")


def alerts(found: Sequence[Series], now: Decimal) -> tuple[Row, ...]:
    problem = scrape_problem(found, now, GRAFANA)
    if problem:
        return unknown(problem)
    groups = grouped(found, (ALERTS,), lambda item: item.labels["state"])
    return tuple(alert_row(state, items, now) for state, items in sorted(groups.items())) or unknown("no alert count is reported")


def utc(at: Number) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(int(at)))


Answer = tuple[list[Series], dict[str, str]]


def sample_time(text: str) -> Decimal:
    """The time of a sample, the only JSON number of a matrix answer, with every digit."""
    if not SAMPLE_TIME.fullmatch(text):
        raise ValueError("not a time that Prometheus writes")
    return Decimal(text)


def read_series(raw: bytes) -> Answer | str:
    """The last sample of each series in a matrix answer that fits its entry of ``METRICS``, and the cause for each group that has one that does not. A cause
    alone when a part of the answer is not in the documented form, a metric was not asked or one series is there twice."""
    if len(raw) > MAX_ANSWER_BYTES:
        return ANSWER_CAUSE
    found: list[Series] = []
    seen: set[tuple[str, Labels]] = set()
    broken: dict[str, str] = {}
    try:
        document = json.loads(raw, parse_float=sample_time, parse_int=sample_time, parse_constant=client.refuse_constant)
        if document["status"] != "success" or document["data"]["resultType"] != "matrix" or not isinstance(document["data"]["result"], list):
            return ANSWER_CAUSE
        for entry in document["data"]["result"]:
            labels, (at, value) = dict(entry["metric"].items()), entry["values"][-1]
            name = labels.pop("__name__")
            if not isinstance(at, Decimal) or not isinstance(value, str) or not all(isinstance(text, str) and text for text in labels.values()):
                return ANSWER_CAUSE
            if (name, frozenset(labels.items())) in seen:
                return "the answer of Prometheus has one series twice"
            seen.add((name, frozenset(labels.items())))
            number = METRICS[name].number(client.exact_number(value), at)
            groups, cause = misfit(name, labels, number)
            broken = dict.fromkeys(groups, cause) | broken
            if number is not None and not cause:
                found.append(Series(name, labels, at, number))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, RecursionError):
        return ANSWER_CAUSE
    return found, broken


def ask_prometheus(address: str, now: Decimal) -> Answer | str:
    """The series of the one query, or the cause in words when there is no usable answer."""
    if not address:
        return "the address of Prometheus is not configured"
    match = URL_PATTERN.fullmatch(address)
    if match is None or int(match[1]) > 65535:
        return f"{URL_VARIABLE} is not in its one allowed form: http, 127.0.0.1 and a port"
    query = urllib.parse.urlencode({"query": f'{{__name__=~"{"|".join(METRICS)}"}}[{SCRAPE_AGE}s]', "time": f"{now:.3f}", "timeout": QUERY_TIMEOUT})
    connection = http.client.HTTPConnection("127.0.0.1", int(match[1]), timeout=DEADLINE_SECONDS)
    reply = client.ask_within(connection, b"", {}, DEADLINE_SECONDS, method="GET", path=f"/api/v1/query?{query}", limit=MAX_ANSWER_BYTES)
    if reply.kind == "timeout":
        return f"Prometheus did not answer within {DEADLINE_SECONDS:g} seconds"
    if reply.kind:
        return "the connection to Prometheus failed or gave no usable answer"
    if reply.status != 200:
        return f"Prometheus answered with status {reply.status}"
    return read_series(reply.raw)


def read(env: Mapping[str, str]) -> Reading:
    """Read the state once, within one deadline. Every outcome returns a row for each group: values, or the word unknown with its cause."""
    started = time.time()
    now = Decimal(f"{started:.3f}")
    with localcontext(prec=DIGITS):
        answer = ask_prometheus(env.get(URL_VARIABLE, "").strip(), now)
        found, broken = ([], dict.fromkeys(GROUPS, answer)) if isinstance(answer, str) else answer
        LOG.info("Prometheus read finished: outcome=%s ms=%d", "; ".join(sorted(set(broken.values()))) or "answer", (time.time() - started) * 1000)
        groups = dict(zip(GROUPS, (services(found, now), *jobs(found, now), free_disk(found, now), alerts(found, now)), strict=True))
    return Reading(now, groups | {title: unread(title, cause) for title, cause in broken.items()})
