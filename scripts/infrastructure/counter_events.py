"""The records of the events of each counter, and the queries of the alert rules and dashboard targets that add them up.

``rate`` and ``increase`` need two samples of a series in the window. A first sample, a series that returns after a restart and a step across the start of the
window all read as "nothing happened". So Prometheus writes each new event down when it first sees it: ``fold`` builds one recording rule for each counter of
``COUNTERS``, and ``monitoring/prometheus/counter_events.yml`` holds the text of ``rule_file``. A failed scrape, a restart or the edge of a window cannot take
a written event away, so a count of a window is the plain sum of its records.

A rule reads two neighboring answered scrapes of a target. ``up`` proves that a scrape answered, and an answered scrape without the series proves a count of
zero. The events are the difference. They are the whole new count when it is lower than the old one or when the process started after the earlier scrape.
Each rule writes three kinds of rows, which the label ``fold`` tells apart:

- ``events``: the new events. The row is zero without a new event, and there is no row when nothing proves how old the count is.
- ``value``: the count of the last answered scrape. ``at``: the time of that scrape. The rule reads its own two rows of the last day.

Limits of the records:

1. MLflow has no start time. After a restart that no answered scrape shows, a count at or above the old one reads as the difference. So a burst right after the
   start of a session can be missed when the count was as high within the day before.
2. Events after the last answered scrape of a process that ends are lost, up to 30 seconds of them.
3. An event is counted when a scrape proves it, so an event in an outage counts at the recovery. At the first start of the records, the counts of processes
   younger than a day count once.
4. Nothing counts before Prometheus has the rule file, or after an outage of Prometheus of more than a day when the process kept running or has no start time.
5. When Prometheus misses the evaluations of a whole scrape interval, two scrapes count as one step. A failure that appears and disappears between two
   evaluations is not recorded.

Limits of the coverage:

6. Two finishes of one pushed group between two scrapes count as one run.
7. The queries of ``STOCK`` keep ``rate`` and ``increase``, so the first event of a new label set is not in them. They are the queries of graphs. After a
   scrape fails, a graph can draw an old value of them for as long as their window reads: up to six hours in the two duration panels of the overview, five
   minutes in the other panels with a fixed window, and the interval of Grafana elsewhere, which is two minutes or more.

The rule of every panel: a recorded failure above zero shows while its window holds it, and a healthy event and a zero only while the source is proven alive.

A failure shows for that time also while the scrape fails or the records have stopped. A zero, a success and a success rate are claims
that all is well, so they need a fresh record (``while_fresh``). When the records stop, a panel without a failure is blank 71 seconds after the last recorded
scrape. An attempt to send a notification shows like a failure, because it means that an alert changed and not that all is well. The message of
``CounterEventsNotRecorded`` leaves Grafana within 7 minutes and 40 seconds of that scrape: 70 seconds, one evaluation, five minutes pending and the group wait.

A panel that shows one number (a stat, a gauge, a bar gauge or a table) reads as the present state, so ``targets`` and ``levels`` build the query of each one.
A count of recorded failures follows the rule above. Every other number is a healthy event, a zero or a level. A level is the last word of its source, and it
can be wrong now, also when it is above zero. So the query of each of these numbers ends with the proof that its source lives:

- The newest scrape of the job answered (``answered_scrape``). The number is blank at the first failed scrape, and 71 seconds after the last answered one when
  Prometheus writes no scrape at all.
- The StatsD exporter answers with the last value that Airflow sent, so a number of Airflow also needs a new heartbeat of the scheduler in the last two minutes
  (``scheduler_lives``).
- The DAG processor counts the files that fail to import, and it sends no sign of life that the mapping keeps. So that number also needs a running task of
  the processor's ECS service (``processor_runs``). ECS counts a task, not the work of the processor: one that hangs counts as running until its container
  check has failed (``HUNG`` seconds at most, ``HUNG_AT_START`` for one that hangs while it starts) and ECS has stopped the task, and one that ECS starts
  again inside its task counts as running all the time. After a new start the number is the last one of the old processor until the new one reports.
- The host state exporter drops the series of a source when a read of it fails, so one failed read blanks the numbers of that source until the next read that
  succeeds. A blank number is true. While the exporter answers with reads that it no longer repeats, a number needs a read of its source that succeeded in
  the last ``READ_FRESH`` seconds (``read_lately``).
- ``NO_SIGN_OF_LIFE`` names the panels whose source gives no sign of life, each with the reason. Their descriptions say so.

``monitoring_files`` holds the test of these proofs: a table, written by hand, of the sources whose stop must blank each such panel, and a promtool file,
built from the dashboards, that stops each source alone and compares what goes blank with that table. It also compares the whole query of each such panel
with ``monitoring/grafana/number_panel_queries.yml``, which a person writes by hand: write a changed query there too, after reading it.

``scripts/infrastructure/monitoring_files.py`` compares the rule file, each rule and each target with the text that this module builds. The promtool fixtures
evaluate them. ``python -m scripts.infrastructure.counter_events`` prints the rule file.
"""

from __future__ import annotations

import sys

INTERVAL = "$__rate_interval"
RECORD, MEMORY = "hai:counter:fold", "1d"
# The evaluation interval of the records, and the scrape interval and timeout of their jobs. The first and the last add up to no more than the second, so
# every answered scrape is the newest one at an evaluation.
TIMING = ("15s", "30s", "10s")
EVALUATION, SCRAPES, TIMEOUT = (int(time.removesuffix("s")) for time in TIMING)
# The greatest age of the last recorded scrape in seconds while all is well. The next scrape starts after the interval and ends within its timeout, and the
# evaluation that records it can be one late.
FRESH = SCRAPES + TIMEOUT + 2 * EVALUATION
STATSD, API, PUSHED, HOST, EXPORTER = "statsd_exporter", "hai_api", "pushgateway", "node_exporter", "host_state_exporter"
# The seconds that the host state exporter waits after a round of reads, and the greatest age of the last read of a source that succeeded while its numbers
# show: two waits, a scrape interval and a scrape timeout. A number stays visible while that read is at most this old. Two reads that succeed further
# apart blank the numbers until the second one arrives, and a read that fails blanks them at once, whatever the age.
READS = 120
READ_FRESH = 2 * READS + SCRAPES + TIMEOUT
# The ECS service of the DAG processor, and its container health check in infra/services/airflow.tf: the seconds between two checks, the seconds that one
# check may take, the failed checks in a row that make the container unhealthy, and the seconds after a start in which a failed check does not count.
PROCESSOR, PROCESSOR_CHECK = "airflow_dag_processor", (30, 20, 10, 90)
# The greatest number of seconds that a DAG processor that hangs still counts as running, and the same for one that hangs while it starts.
HUNG = PROCESSOR_CHECK[2] * (PROCESSOR_CHECK[0] + PROCESSOR_CHECK[1])
HUNG_AT_START = HUNG + PROCESSOR_CHECK[3]
# The scheduler of Airflow sends a heartbeat every few seconds. A window of this many seconds holds four scrapes of it.
BEATS, BEAT_SECONDS = "airflow_scheduler_heartbeat_total", 120
# The jobs that expose process_start_time_seconds. The registry of MLflow holds the counters of its request exporter only.
STARTED = (STATSD, API, "grafana", "polaris")
CATALOG, FEATURES = "hai_openmetadata.json", "hai_feature_store.json"
GRAFANA, JOBS, OVERVIEW, INFRASTRUCTURE = "hai_grafana.json", "hai_jobs.json", "hai_overview.json", "hai_infrastructure.json"
CAPACITY, HOST_SERVICES = "hai_host_capacity.json", "hai_services.json"
RUNS, TASKS, REQUESTS = "airflow_dagrun_duration_seconds_count", "airflow_task_instance_finished_total", "hai_api_requests_total"
LINEAGE, LAUNCHES, REFUSED_LAUNCHES = "hai_lineage_events_total", "hai_launch_outcomes_total", "hai_launch_refusals_total"
REFUSALS, EXCEPTIONS = "hai_api_feature_refusals_total", "mlflow_http_request_exceptions_total"
FAILED_NOTICES, FAILED_EVALUATIONS = "grafana_alerting_notifications_failed_total", "grafana_alerting_rule_evaluation_failures_total"
NOTICES, MISSED_EVALUATIONS = "grafana_alerting_notifications_total", "grafana_alerting_schedule_rule_evaluations_missed_total"
QUERIES = "grafana_datasource_request_total"
SERVICES = {"mlflow": "mlflow_http_request_total", "polaris": "http_server_requests_seconds_count"}
# Every counter whose events are recorded, with its scrape job.
COUNTERS = {
    **dict.fromkeys((RUNS, TASKS, LINEAGE, LAUNCHES, REFUSED_LAUNCHES), STATSD),
    **dict.fromkeys((REQUESTS, REFUSALS), API),
    **dict.fromkeys((FAILED_EVALUATIONS, MISSED_EVALUATIONS, NOTICES, FAILED_NOTICES, QUERIES), "grafana"),
    **{name: job for job, name in SERVICES.items()},
    EXCEPTIONS: "mlflow",
}
SERVER_ERRORS, CLIENT_ERRORS = ',status=~"5.."', ',status=~"4.."'
# The matchers that leave out the healthy events of each counter that a panel splits by outcome.
NOT_HEALTHY = {
    RUNS: ',state!="success"',
    TASKS: ',state!~"success|skipped"',
    LINEAGE: ',result!="sent"',
    LAUNCHES: ',outcome!="succeeded"',
    QUERIES: ',code!~"[123].."',
    **dict.fromkeys(SERVICES.values(), ',status!~"[123].."'),
}
Key = tuple[str, str, str]

KERNEL = "The kernel counter exists from boot at zero."
LEVEL = "The query shows the level of the traffic and not its failures."
LATENCY = "The quantile reads the times of the requests and counts none of them."
# The panels that show one number whose source gives no sign of life, each with the reason. The description of such a panel holds ``UNPROVEN`` and the reason.
UNPROVEN = "Nothing proves that the source of this number still runs"
RELOAD = "the reload task ends after its push, and the Pushgateway keeps the result until the next reload replaces it."
NO_SIGN_OF_LIFE = {
    (OVERVIEW, "Scrape targets up"): "Prometheus writes it itself at every scrape, and no query answers when Prometheus has stopped.",
    (FEATURES, "Result of the reload at host start, by feature set"): RELOAD,
    (FEATURES, "Reason a reload was skipped, by feature set"): RELOAD,
}
# The only queries that may take a rate, an increase or a number of changes of a counter outside this module, each with its reason.
STOCK = {
    "(sum(increase(airflow_scheduler_heartbeat_total[10m])) == bool 0) or absent(airflow_scheduler_heartbeat_total)": "The rule alerts on silence.",
    "max(increase(node_vmstat_oom_kill[1h]) > bool 0)": KERNEL,
    'sum by (method) (rate(mlflow_http_request_total{job="mlflow"}[$__rate_interval]))': LEVEL,
    'sum(rate(mlflow_http_request_duration_seconds_sum{job="mlflow"}[$__rate_interval]))'
    ' / sum(rate(mlflow_http_request_duration_seconds_count{job="mlflow"}[$__rate_interval]))': LEVEL,
    "sum(rate(airflow_scheduler_heartbeat_total[5m])) * 60": LEVEL,
    "sum by (route) (rate(hai_api_requests_total[5m]))": LEVEL,
    'rate(statsd_exporter_events_actions_total{action="drop"}[5m])': LEVEL,
    'topk(10, sum by (method, uri) (rate(http_server_requests_seconds_count{job="polaris"}[$__rate_interval])))': LEVEL,
    'topk(10, sum by (method, uri) (rate(http_server_requests_seconds_sum{job="polaris"}[$__rate_interval]))'
    ' / sum by (method, uri) (rate(http_server_requests_seconds_count{job="polaris"}[$__rate_interval])))': LEVEL,
    **dict.fromkeys(
        (
            'histogram_quantile(0.95, sum by (le) (rate(grafana_alerting_rule_evaluation_duration_seconds_bucket{job="grafana"}[$__rate_interval])))',
            'histogram_quantile(0.95, sum by (le) (rate(grafana_alerting_notification_latency_seconds_bucket{job="grafana"}[$__rate_interval])))',
            'histogram_quantile(0.95, sum by (le) (rate(grafana_datasource_request_duration_seconds_bucket{job="grafana"}[$__rate_interval])))',
            'histogram_quantile(0.95, sum by (le, method) (rate(mlflow_http_request_duration_seconds_bucket{job="mlflow"}[$__rate_interval])))',
            'histogram_quantile(0.95, sum by (le, dag_id) (rate(airflow_dagrun_duration_seconds_bucket{state="success"}[6h])))',
            "histogram_quantile(0.95, sum by (le, dag_id, task_id) (rate(airflow_task_duration_seconds_bucket[6h])))",
            "histogram_quantile(0.95, sum by (le, route) (rate(hai_api_request_duration_seconds_bucket[5m])))",
            'topk(10, histogram_quantile(0.95, sum by (le, method, uri) (rate(http_server_requests_seconds_bucket{job="polaris"}[$__rate_interval]))))',
            "max(histogram_quantile(0.95, sum by (instance, le) (rate(hai_api_request_duration_seconds_bucket[5m]))) > bool 1)",
            'max(histogram_quantile(0.95, sum by (instance, le) (rate(mlflow_http_request_duration_seconds_bucket{job="mlflow"}[10m]))) > bool 5)',
        ),
        LATENCY,
    ),
}


def answered_scrape(job: str) -> str:
    """The time of the last scrape of each target of a job when it answered."""
    up = f'up{{job="{job}"}}'
    return f"(timestamp({up}) and {up} == 1)"


def fold(name: str, job: str) -> str:
    """The recording rule query of one counter: its new events, its last count and the time of the last answered scrape."""
    counter, answered = f'{name}{{job="{job}"}}', answered_scrape(job)
    # A new Prometheus writes no end marker for an older series, so a value of the last five minutes can be older than the last scrape.
    now = f"({counter} and timestamp({counter}) >= on (job, instance) group_left () {answered})"

    def kept(part: str) -> str:
        return f'max without (counter, fold) (last_over_time({RECORD}{{counter="{name}",job="{job}",fold="{part}"}}[{MEMORY}]))'

    value, at, zero = kept("value"), kept("at"), f"{now} * 0"
    before = [f"{value} <= {now}", f"{zero} and on (job, instance) {at}"]
    if job in STARTED:
        start = f'process_start_time_seconds{{job="{job}"}}'
        began = f"({start} and timestamp({start}) >= on (job, instance) group_left () {answered})"
        restarted = f"{began} > on (job, instance) {at} or {began} > time() - {MEMORY} unless on (job, instance) {at}"
        before.insert(0, f"{zero} and on (job, instance) ({restarted})")
    parts = {
        "events": f"{now} - ({' or '.join(before)})",
        "value": f"{now} or ({value} > 0) * 0 and on (job, instance) {answered} unless {now}",
        "at": answered,
    }
    return " or ".join(f'label_replace({query}, "fold", "{part}", "", "")' for part, query in parts.items())


def rule_file() -> str:
    """The text of the one rule file of Prometheus."""
    lines = [
        "# The records of the events of each counter. scripts/infrastructure/counter_events.py builds this file and says what a row means. Change it there,",
        "# then write the file again: python -m scripts.infrastructure.counter_events > monitoring/prometheus/counter_events.yml",
        "# Grafana evaluates every alert rule, so this file holds recording rules only.",
        "groups:",
        "- name: hai_counter_events",
        f"  interval: {TIMING[0]}",
        "  rules:",
    ]
    for name, job in COUNTERS.items():
        lines += [f"  - record: {RECORD}", f"    expr: '{fold(name, job)}'", f"    labels: {{counter: {name}}}"]
    return "\n".join(lines) + "\n"


def events(name: str, window: str, matchers: str = "") -> str:
    """The events of each series of a counter in the window. ``matchers`` select series and start with a comma."""
    return f'sum_over_time({RECORD}{{counter="{name}",fold="events"{matchers}}}[{window}])'


def recorded_scrape(matchers: str) -> str:
    """The time of the last answered scrape, as the records of the selected counters hold it."""
    return f'{RECORD}{{{matchers},fold="at"}}'


def fresh(answered: str) -> str:
    """The targets whose last answered scrape is young enough. A row can outlive its rule by minutes, so its value is judged and not its presence."""
    return f"time() - {answered} <= {FRESH}"


def while_fresh(value: str, answered: str, *more: str) -> str:
    """A value that a panel shows only with a fresh scrape and ``more``. The gate belongs to the last part of an ``or``."""
    return " and on () ".join((value, f"({fresh(answered)})", *more))


def scheduler_lives() -> str:
    """The proof that Airflow still sends to the StatsD exporter: the heartbeat of its scheduler changed in the window."""
    return f"(changes({BEATS}[{BEAT_SECONDS}s]) > 0)"


def read_lately(source: str) -> str:
    """The proof that the host state exporter still reads a source: the last read that succeeded is young enough."""
    return f'(time() - host_state_exporter_source_last_success_timestamp_seconds{{source="{source}"}} <= {READ_FRESH})'


def processor_runs() -> str:
    """The proof that the DAG processor of Airflow runs: ECS counts a running task of its service, in a read of the host state exporter that is young enough."""
    running = f'(hai_service_tasks_running{{service="{PROCESSOR}"}} > 0)'
    return " and on () ".join((running, f"({fresh(answered_scrape(EXPORTER))})", read_lately("services")))


def level(value: str, job: str, *more: str) -> str:
    """The present state of a scrape job for a panel that shows one number. It shows only while the newest scrape of the job answered, and with ``more``. A
    ``value`` with an ``or`` needs its own parentheses."""
    return while_fresh(value, answered_scrape(job), *more)


def proven(failures: str, count: str, answered: str, *more: str) -> str:
    """A count for a panel. A recorded failure shows while its window holds it. ``count`` holds the zeros and healthy events too and shows only while fresh."""
    return while_fresh(f"{failures} > 0 or {count}", answered, *more)


def summed(by: str, value: str) -> str:
    return f"sum by ({by}) ({value})" if by else f"sum({value})"


def counted(name: str, window: str, by: str, matchers: str = "", unit: str = "") -> str:
    """A count without a zero for a missing series. In the first window of a new target it holds the events since the records know the target. ``matchers``
    select failures only."""
    failures, count = (f"{summed(by, events(name, window, chosen))}{unit}" for chosen in (matchers or NOT_HEALTHY.get(name, ""), matchers))
    return proven(failures, count, recorded_scrape(f'counter="{name}"'))


def per_second(name: str, by: str = "", matchers: str = "") -> str:
    """The failures of each group per second, for a graph."""
    return f"{summed(by, events(name, INTERVAL, matchers))} / {INTERVAL}"


def shown(value: str, name: str) -> str:
    """A rate for a graph with a zero when it has no series. The zero needs an answered scrape before the window too, so the first window of a new target shows
    its events and no zero."""
    at = recorded_scrape(f'counter="{name}"')
    return proven(value, f"({value} or on () vector(0))", at, f"last_over_time({at}[{MEMORY}] offset {INTERVAL})")


def share(part: str, whole: str) -> str:
    """The share of two sums: zero when only the part has no event, and blank when the whole has none."""
    return f"({part} or on () vector(0)) / ({whole} > 0)"


def share_now(name: str, matchers: str, window: str) -> str:
    """The share of some events of a counter in all of its events for a graph. In the first window of a new target it is the share of the recorded events, and a
    zero is true for them, because the whole is above zero."""
    failed = share(summed("", events(name, window, matchers)), summed("", events(name, window)))
    return proven(failed, failed, recorded_scrape(f'counter="{name}"'))


def finished(window: str) -> str:
    """The number of finished runs. A finish time is no count: each new time is one run, and the first one counts when it lies in the window."""

    def runs(matchers: str) -> str:
        finish = f"hai_job_finish_timestamp_seconds{matchers}[{window}]"
        return f"sum by (job, outcome) (changes({finish}) + (min_over_time({finish}) > bool (time() - {window})))"

    return proven(runs('{outcome!="succeeded"}'), runs(""), answered_scrape(PUSHED))


def not_recorded() -> str:
    """One for each job with a target that answers its scrapes while fewer counters have a fresh row than the job has counters."""

    def missing(job: str) -> str:
        up, wanted = f'up{{job="{job}"}}', list(COUNTERS.values()).count(job)
        rows = f"count by (job, instance) ({fresh(recorded_scrape(f'job="{job}"'))})"
        return f"({up} == 1) * {wanted} > bool on (job, instance) ({rows} or {up} * 0)"

    return f"max by (job) ({' or '.join(missing(job) for job in dict.fromkeys(COUNTERS.values()))})"


def rules() -> dict[str, str]:
    """The query of every alert rule that reads the records, by its title."""

    def by_instance(name: str, window: str, matchers: str = "") -> str:
        return summed("instance", events(name, window, matchers))

    def failed(name: str, by: str) -> str:
        return f"max by ({by}) ({events(name, '1h', ',state="failed"')} > bool 0)"

    return {
        "AirflowDagRunFailed": failed(RUNS, "dag_id"),
        "AirflowTaskFailed": failed(TASKS, "dag_id, task_id"),
        "LineageDeliveryFailing": f"max({by_instance(LINEAGE, '15m', ',result!="sent"')} > bool 0)",
        "GrafanaRuleEvaluationFailing": f"max({by_instance(FAILED_EVALUATIONS, '10m')} > bool 0)",
        "GrafanaNotificationsFailing": f"max({by_instance(FAILED_NOTICES, '15m')} > bool 0)",
        "PolarisServerErrors": f"max({by_instance(SERVICES['polaris'], '10m', SERVER_ERRORS)} > bool 3)",
        "MlflowServerErrors": f"max({by_instance(SERVICES['mlflow'], '10m', SERVER_ERRORS)} > bool 3)",
        "ApiErrorRateHigh": f"max({by_instance(REQUESTS, '5m', SERVER_ERRORS)} / {by_instance(REQUESTS, '5m')} > bool 0.05)",
        "CounterEventsNotRecorded": not_recorded(),
    }


def targets() -> dict[Key, str]:
    """Every dashboard target that shows events by their outcome: (file, panel title, ref ID) to query."""
    found: dict[Key, str] = {}
    for title, name, by in (
        ("Rule evaluation failures per second", FAILED_EVALUATIONS, ""),
        ("Missed evaluations per second, by reason", MISSED_EVALUATIONS, "reason"),
        ("Notifications per second, by integration", NOTICES, "integration"),
        ("Failed notifications per second, by integration", FAILED_NOTICES, "integration"),
    ):
        found[(GRAFANA, title, "A")] = shown(per_second(name, by), name)
    found[(GRAFANA, "Data source requests per second, by status code", "A")] = counted(QUERIES, INTERVAL, "code", unit=f" / {INTERVAL}")
    for job, name in SERVICES.items():
        file = f"hai_{job}.json"
        found[(file, "Server error ratio (5xx)", "A")] = share_now(name, SERVER_ERRORS, INTERVAL)
        for ref, matchers in (("A", CLIENT_ERRORS), ("B", SERVER_ERRORS)):
            found[(file, "Client errors (4xx) and server errors (5xx) per second", ref)] = shown(per_second(name, matchers=matchers), name)
        found[(file, "Requests per second by status", "A")] = counted(name, INTERVAL, "status", unit=f" / {INTERVAL}")
    for title, name, matchers in (
        ("Unhandled exceptions per second", EXCEPTIONS, ""),
        ("Unauthorized requests (401) per second", SERVICES["mlflow"], ',status="401"'),
    ):
        found[("hai_mlflow.json", title, "A")] = shown(per_second(name, matchers=matchers), name)
    found[(OVERVIEW, "API server error share", "A")] = share_now(REQUESTS, SERVER_ERRORS, "5m")
    succeeded, every = (summed("", events(RUNS, "24h", matchers)) for matchers in (',state="success"', ""))
    found[(OVERVIEW, "DAG run success rate, last 24 hours", "A")] = while_fresh(
        share(succeeded, every), recorded_scrape(f'counter="{RUNS}"'), scheduler_lives()
    )
    for file, title, name, window, by, matchers in (
        (FEATURES, "Features refusals in the last hour, by reason", REFUSALS, "1h", "reason", ""),
        (OVERVIEW, "DAG runs finished per hour, by DAG and state", RUNS, "1h", "dag_id, state", ""),
        (OVERVIEW, "Tasks finished per hour, by state", TASKS, "1h", "state", ""),
        (CATALOG, "Lineage events in the last hour, by result", LINEAGE, "1h", "result", ""),
        (CATALOG, "Lineage events not delivered in the last 15 minutes", LINEAGE, "15m", "", ',result!="sent"'),
        (JOBS, "Launches ended in the last 24 hours, by family and outcome", LAUNCHES, "24h", "family, outcome", ""),
        (JOBS, "Launch calls refused in the last 24 hours, by family and kind", REFUSED_LAUNCHES, "24h", "family, refusal", ""),
        (JOBS, "Launches that did not succeed in the last 24 hours", LAUNCHES, "24h", "family", ',outcome!="succeeded"'),
    ):
        found[(file, title, "A")] = counted(name, window, by, matchers)
    found[(JOBS, "Runs finished in the last 24 hours, by job and outcome", "A")] = finished("24h")
    kills = "increase(node_vmstat_oom_kill[1h])"
    found[(INFRASTRUCTURE, "Kernel OOM kills in the last hour", "A")] = proven(kills, kills, answered_scrape(HOST))
    return found


def levels() -> dict[Key, str]:
    """Every other dashboard target of a panel that shows one number: (file, panel title, ref ID) to query."""
    heap, requests = 'job="polaris",area="heap"', "http_server_requests_seconds"
    limited = f"jvm_memory_max_bytes{{{heap}}} > 0"
    found = {
        (GRAFANA, "Rule evaluations per second"): level(f'sum(rate(grafana_alerting_rule_evaluations_total{{job="grafana"}}[{INTERVAL}]))', "grafana"),
        (GRAFANA, "Alert rules scheduled"): level('grafana_alerting_schedule_alert_rules{job="grafana"}', "grafana"),
        (GRAFANA, "Scheduler behind by"): level('grafana_alerting_scheduler_behind_seconds{job="grafana"}', "grafana"),
        (GRAFANA, "Data source requests in flight"): level('sum(grafana_datasource_request_in_flight{job="grafana"})', "grafana"),
        ("hai_mlflow.json", "Request rate"): level(f'sum(rate(mlflow_http_request_total{{job="mlflow"}}[{INTERVAL}]))', "mlflow"),
        ("hai_mlflow.json", "Latency, 95th percentile"): level(
            f'histogram_quantile(0.95, sum by (le) (rate(mlflow_http_request_duration_seconds_bucket{{job="mlflow"}}[{INTERVAL}])))', "mlflow"
        ),
        ("hai_polaris.json", "Request rate"): level(f'sum(rate({requests}_count{{job="polaris"}}[{INTERVAL}]))', "polaris"),
        ("hai_polaris.json", "Requests in flight"): level('sum(http_server_active_requests{job="polaris"})', "polaris"),
        ("hai_polaris.json", "Mean latency"): level(
            f'sum(rate({requests}_sum{{job="polaris"}}[{INTERVAL}])) / sum(rate({requests}_count{{job="polaris"}}[{INTERVAL}]))', "polaris"
        ),
        ("hai_polaris.json", "Latency, 95th percentile"): level(
            f'histogram_quantile(0.95, sum by (le) (rate({requests}_bucket{{job="polaris"}}[{INTERVAL}])))', "polaris"
        ),
        ("hai_polaris.json", "Heap used"): level(f"sum(jvm_memory_used_bytes{{{heap}}})", "polaris"),
        # A pool without a maximum reports -1. It is in neither sum, so the share is the share of the pools that have a maximum.
        ("hai_polaris.json", "Heap used share of the maximum"): level(f"sum(jvm_memory_used_bytes{{{heap}}} and {limited}) / sum({limited})", "polaris"),
        (FEATURES, "Result of the reload at host start, by feature set"): level("max by (feature_set, result) (hai_online_reload_result)", PUSHED),
        (FEATURES, "Reason a reload was skipped, by feature set"): level("max by (feature_set, reason) (hai_online_reload_skip_reason)", PUSHED),
        (CAPACITY, "Active container instances"): level("hai_host_instances", EXPORTER, read_lately("host")),
        (CATALOG, "OpenMetadata healthy"): level("hai_openmetadata_healthy", EXPORTER, read_lately("openmetadata")),
        (OVERVIEW, "DAG files that fail to import"): level("sum(airflow_dag_processing_import_errors)", STATSD, scheduler_lives(), processor_runs()),
        (OVERVIEW, "Scrape targets up"): "up",
        (HOST_SERVICES, "Scratch folder on its own volume"): level("hai_host_scratch_separate_volume", EXPORTER, read_lately("disk")),
        (HOST_SERVICES, "Streamlit and Evidently UI"): level(
            '(hai_service_probe_up{probe=~"streamlit|evidently_ui"} or hai_service_probe_disabled{probe="evidently_ui"} * 2)', EXPORTER, read_lately("probes")
        ),
        (HOST_SERVICES, "OpenSearch cluster status"): level("hai_opensearch_cluster_status", EXPORTER, read_lately("opensearch")),
        (HOST_SERVICES, "Last exit code, by one-shot task"): level("hai_bootstrap_task_last_exit_code", EXPORTER, read_lately("bootstrap")),
    }
    return {(file, title, "A"): query for (file, title), query in found.items()}


if __name__ == "__main__":
    sys.stdout.write(rule_file())
