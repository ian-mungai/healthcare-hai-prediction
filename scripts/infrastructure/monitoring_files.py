"""Check the tracked monitoring files offline: they parse, they agree with each other and with the Terraform task, and they name only metrics that exist.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.monitoring_files``. The check reads these files and nothing else:

- ``monitoring/statsd/mapping.yml``: the Prometheus metrics Airflow's StatsD events become.
- ``monitoring/known_metrics.json``: the other metrics a dashboard or alert may name, and the contract the model API has to meet.
- ``monitoring/prometheus/prometheus.yml``: the scrape jobs and the name of the one rule file.
- ``monitoring/prometheus/counter_events.yml``: the recording rules that ``counter_events`` builds. The alert rules are Grafana-managed.
- ``monitoring/grafana/provisioning/alerting/``: the alert rules (``rules_*.yml``), the one Amazon SNS contact point and the notification policy.
- ``monitoring/grafana/provisioning/**`` and ``monitoring/grafana/dashboards/*.json``: the data source and the dashboards.
- ``monitoring/grafana/number_panel_queries.yml``: the whole query of each dashboard panel that shows one number, written by hand.
- ``infra/services/monitoring.tf``: the ports and the folders the task mounts.
- ``infra/services/polaris.tf``: the setting that makes Polaris publish latency buckets.
- ``monitoring/promtool/``: the promtool rule files and fixtures of the alert rules. This check ties them to the Grafana rules.
  Native ``promtool test rules`` runs them.

``STOPPED_BY`` names by hand the form of each panel that shows one number and the sources whose stop must blank it, and ``number_panel_queries.yml`` its
whole query. The check compares the panel with both, the query character by character. A person changes that list by hand after reading the new query, and
no command writes it, so the same mistake in ``counter_events``, the dashboard and the list passes. The stop test is no tracked file: ``stop_tests`` builds
a promtool file that stops each source alone and compares what goes blank with that table. Build it outside the repository and run promtool on it right away:

    scratch=$(mktemp -d)
    .venv/bin/python -m scripts.infrastructure.monitoring_files --stop-tests "$scratch" && promtool test rules "$scratch/dashboard_stops_test.yml"

The build runs this check first and writes nothing when the check finds a problem, so promtool then has no file and fails.

A metric is real when the mapping produces it, a known list names it or the API contract lists it. The check reads label matchers too, so a label typo fails.
It does not run PromQL and it does not prove that Airflow sends an event the mapping lists: that needs a running scheduler.
"""

from __future__ import annotations

import importlib
import json
import re
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from scripts.infrastructure import counter_events, newest_group, promql_subset

yaml = importlib.import_module("yaml")

ROOT = Path(__file__).resolve().parents[2]
MONITORING = "monitoring"
TERRAFORM = "infra/services/monitoring.tf"
KNOWN = f"{MONITORING}/known_metrics.json"
MAPPING = f"{MONITORING}/statsd/mapping.yml"
SCRAPE = f"{MONITORING}/prometheus/prometheus.yml"
RECORDS = f"{MONITORING}/prometheus/counter_events.yml"
LOADED_RECORDS = "/etc/prometheus/counter_events.yml"
ALERTING = f"{MONITORING}/grafana/provisioning/alerting"
CONTACT = f"{ALERTING}/contact_points.yml"
POLICIES = f"{ALERTING}/policies.yml"
TEMPLATES = f"{ALERTING}/templates.yml"
TEMPLATE_GROUP = "hai_sns"
TEMPLATE_PARTS = (
    "hai.sns.subject",
    "hai.sns.message",
    "hai.model_name",
    "hai.hai_name",
    "hai.model_short",
    "hai.hai_short",
    "hai.alert",
    "hai.time",
    "hai.which",
    "hai.job_phase",
    "hai.subject_target",
    "hai.line",
    "hai.sentences",
    "hai.safe13",
    "hai.safe17",
    "hai.safe22",
    "hai.safe24",
    "hai.safe32",
    "hai.mid10",
    "hai.mid14",
    "hai.mid20",
    "hai.dag",
)
NOTICE_ANNOTATIONS = ("headline", "recovered", "resolved_affects", "resolved_next", "affects", "next_step", "dashboard")
HEADLINE_LIMIT = 32
CONTACT_NAME = "hai_sns"
TOPIC_REFERENCE = "${ALERTS_TOPIC_ARN}"
STATIC_CREDENTIALS = ("access_key", "secret_key", "profile", "role_arn")
STATES = ("OK", "Alerting", "NoData", "Error")
# The rule on a paused DAG tells its recovery only from a value that says so: without a value or with a failed query it stays as it was.
KEEPS_LAST_STATE = "AirflowScheduledDagPaused"
DATASOURCE = f"{MONITORING}/grafana/provisioning/datasources/prometheus.yml"
PROVIDER = f"{MONITORING}/grafana/provisioning/dashboards/dashboards.yml"
DASHBOARDS = f"{MONITORING}/grafana/dashboards"
QUERIES = f"{MONITORING}/grafana/number_panel_queries.yml"
REQUIRED_JOBS = (
    "prometheus",
    "statsd_exporter",
    "hai_api",
    "pushgateway",
    "host_state_exporter",
    "polaris",
    "openmetadata",
    "grafana",
    "mlflow",
    "redis_exporter",
    "postgres_exporter",
    "node_exporter",
)
EXPECTED_TARGETS = {
    "prometheus": ["127.0.0.1:9090"],
    "statsd_exporter": ["127.0.0.1:9102"],
    "hai_api": ["127.0.0.1:8000"],
    "pushgateway": ["127.0.0.1:9091"],
    "host_state_exporter": ["127.0.0.1:9103"],
    "polaris": ["127.0.0.1:8182"],
    "openmetadata": ["127.0.0.1:8586"],
    "grafana": ["127.0.0.1:3001"],
    "mlflow": ["127.0.0.1:9103"],
    "redis_exporter": ["127.0.0.1:9121"],
    "postgres_exporter": ["127.0.0.1:9187"],
    "node_exporter": ["127.0.0.1:9100"],
}
EXPECTED_PATHS = {"polaris": "/q/metrics", "openmetadata": "/prometheus", "mlflow": "/mlflow_metrics"}
SERVICE_RULES = f"{ALERTING}/rules_service_metrics.yml"
PROMTOOL_RULES = f"{MONITORING}/promtool/service_alerts.yml"
PROMTOOL_TESTS = f"{MONITORING}/promtool/service_alerts_test.yml"
# The time lines of the server errors of a service. The Polaris rule has the test of each name, and the MLflow rule has its own with the prefix mlflow_.
SERVER_ERROR_TIME_LINES = (
    "first_four_5xx_at_once",
    "first_three_5xx_at_once",
    "old_5xx_and_a_restart",
    "four_5xx_after_a_restart_at_the_same_count",
    "lower_count_after_a_restart_at_the_start_of_the_window",
)
PROMTOOL_SCENARIOS = (
    "first_failure",
    "later_failure",
    "restart_after_a_gap",
    "short_restart_same_labels",
    "restart_without_failure",
    "offset_hits_stale_marker",
    "second_integration_first_failure",
    "all_undefined_heap_maxima",
    "a_heap_pool_without_a_maximum_is_in_neither_sum",
    "three_observed_5xx",
    "api_serves_the_version_from_before_a_rollback",
    "api_has_no_loaded_stable_model",
    "one_api_copy_of_two_serves_an_older_version",
    "api_differs_after_a_later_failed_promotion",
    "api_candidate_is_not_compared",
    "one_instance_of_two_is_slow_or_full",
    *(f"{prefix}{name}" for prefix in ("", "mlflow_") for name in SERVER_ERROR_TIME_LINES),
    "four_5xx_after_a_restart_between_two_scrapes",
    "four_5xx_at_the_first_scrape_of_a_young_process",
    "first_rule_evaluation_failure",
)
# The second pair of promtool files holds chosen rules of the other rule files. These titles must be there, because only promtool shows what their queries do.
RULE_ALERTS = f"{MONITORING}/promtool/rule_alerts.yml"
RULE_ALERT_TESTS = f"{MONITORING}/promtool/rule_alerts_test.yml"
# The time lines of records that stop. promtool cannot stop a loaded rule file, so the input series of this file hold the records.
RECORD_TESTS = f"{MONITORING}/promtool/counter_records_test.yml"
RECORD_SCENARIOS = (
    "the_records_of_one_counter_stop",
    "every_record_stops",
    "recorded_failures_show_after_every_record_stops",
    "a_normal_start_and_one_late_evaluation_raise_no_warning",
    "the_records_never_start",
    "the_records_stop_with_their_target",
)
# A stat shows one number for each series, which reads as the present state. It is the only kind of panel that may do so.
ROW, GRAPH, NUMBER = "row", "timeseries", "stat"
# The test of the panels that show one number. Everything from here to STOP_SERIES is written by hand and not built from counter_events, so a query that
# reads the sign of life of the wrong source disagrees with it. First the sources that can stop alone: a program that Prometheus scrapes, with the scrape
# jobs that fail with it (the host state exporter relays the scrape of MLflow), the two programs of Airflow that send to the StatsD exporter, one read of
# the host state exporter, which then drops the series of that read, and all of its reads, which it then goes on answering with.
STOP_TESTS = "dashboard_stops_test.yml"
SCRAPED = {
    "grafana": ("grafana",),
    "mlflow": ("mlflow",),
    "polaris": ("polaris",),
    "pushgateway": ("pushgateway",),
    "statsd_exporter": ("statsd_exporter",),
    "host_state_exporter": ("host_state_exporter", "mlflow"),
}
SCHEDULER, PROCESSOR, EVERY_READ = "scheduler", "dag_processor", "every read"
READS = ("host", "services", "probes", "disk", "openmetadata", "opensearch", "bootstrap")
# The whole form of a panel that shows one number beside its ID, title, text, place and query. Another type, option, default, override or key of the panel
# or of its one query can hide the number, show another one or show it for another time, and nothing here judges what a new key does.
SOURCE, PLACE = {"type": "prometheus", "uid": "hai_prometheus"}, ("id", "title", "description", "gridPos")


def stat(unit: str, legend: str = "", steps: tuple[str | float, ...] = (), texts: str = "") -> dict[str, Any]:
    """The form of one such panel, a stat. ``steps`` are the colours of the number, each before the value from which the next one holds, and only a panel
    with steps has options. ``texts`` are the words that stand for the values 0, 1 and so on."""
    paint = [{"color": color, "value": value} for color, value in zip(steps[::2], (None, *steps[1::2]), strict=False)]
    words = [{"type": "value", "options": {str(value): {"text": text, "index": value}}} for value, text in enumerate(texts.split())]
    defaults = {"unit": unit, **({"thresholds": {"mode": "absolute", "steps": paint}} if steps else {}), **({"mappings": words} if texts else {})}
    options = {"options": {"colorMode": "value", "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}}} if steps else {}
    query = {"refId": "A", "datasource": SOURCE, "instant": True, "range": False, "legendFormat": legend}
    return {"type": NUMBER, "datasource": SOURCE, "targets": [query], "fieldConfig": {"defaults": defaults, "overrides": []}} | options


# The whole form of a dashboard that holds such a panel, beside its uid, title, description, tags and panels: it shows now and reads again every minute.
FRAME = {"schemaVersion": 39, "version": 1, "editable": False, "refresh": "1m", "timezone": "utc", "templating": {"list": []}, "annotations": {"list": []}}
FRAMES = [FRAME | {"time": {"from": start, "to": "now"}} for start in ("now-6h", "now-24h")]
# Each panel that shows one number, by dashboard file and panel ID: its title, its form and the sources whose stop must blank it. The stop of any other
# source must leave the number. Who makes each value: Grafana, MLflow and Polaris their own; the scheduler of Airflow the finished DAG runs; the DAG
# processor the files that fail to import, which also wait for the scheduler by an earlier decision; one read of the host state exporter each of its
# numbers. A reload task has ended when its result shows, and Prometheus writes ``up`` itself, so the stop of what made those three numbers blanks nothing.
EXPORTER = "host_state_exporter"
AIRFLOW, MLFLOW, A_READ = ("statsd_exporter", SCHEDULER), ("mlflow", EXPORTER), {read: (EXPORTER, EVERY_READ, f"read of {read}") for read in READS}
STOPPED_BY: dict[tuple[str, int], tuple[str, dict[str, Any], tuple[str, ...]]] = {
    ("hai_grafana.json", 2): ("Rule evaluations per second", stat("ops"), ("grafana",)),
    ("hai_grafana.json", 3): ("Rule evaluation failures per second", stat("ops"), ("grafana",)),
    ("hai_grafana.json", 4): ("Alert rules scheduled", stat("short"), ("grafana",)),
    ("hai_grafana.json", 5): ("Scheduler behind by", stat("s"), ("grafana",)),
    ("hai_grafana.json", 16): ("Data source requests in flight", stat("short"), ("grafana",)),
    ("hai_mlflow.json", 2): ("Request rate", stat("reqps"), MLFLOW),
    ("hai_mlflow.json", 3): ("Server error ratio (5xx)", stat("percentunit"), MLFLOW),
    ("hai_mlflow.json", 4): ("Unhandled exceptions per second", stat("reqps"), MLFLOW),
    ("hai_mlflow.json", 5): ("Unauthorized requests (401) per second", stat("reqps"), MLFLOW),
    ("hai_mlflow.json", 10): ("Latency, 95th percentile", stat("s"), MLFLOW),
    ("hai_polaris.json", 2): ("Request rate", stat("reqps"), ("polaris",)),
    ("hai_polaris.json", 3): ("Server error ratio (5xx)", stat("percentunit"), ("polaris",)),
    ("hai_polaris.json", 4): ("Requests in flight", stat("short"), ("polaris",)),
    ("hai_polaris.json", 9): ("Mean latency", stat("s"), ("polaris",)),
    ("hai_polaris.json", 10): ("Latency, 95th percentile", stat("s"), ("polaris",)),
    ("hai_polaris.json", 15): ("Heap used", stat("bytes"), ("polaris",)),
    ("hai_polaris.json", 16): ("Heap used share of the maximum", stat("percentunit"), ("polaris",)),
    ("hai_overview.json", 2): ("DAG run success rate, last 24 hours", stat("percentunit", "", ("red", 0.8, "orange", 0.95, "green")), AIRFLOW),
    ("hai_overview.json", 6): ("DAG files that fail to import", stat("short", "", ("green", 1, "red")), (*AIRFLOW, PROCESSOR, *A_READ["services"])),
    ("hai_overview.json", 16): ("Scrape targets up", stat("short", "{{job}}", ("red", 1, "green")), ()),
    ("hai_feature_store.json", 14): ("Result of the reload at host start, by feature set", stat("short", "{{feature_set}} {{result}}"), ("pushgateway",)),
    ("hai_feature_store.json", 15): ("Reason a reload was skipped, by feature set", stat("short", "{{feature_set}} {{reason}}"), ("pushgateway",)),
    ("hai_host_capacity.json", 7): ("Active container instances", stat("short"), A_READ["host"]),
    ("hai_openmetadata.json", 2): ("OpenMetadata healthy", stat("short"), A_READ["openmetadata"]),
    ("hai_services.json", 11): ("Scratch folder on its own volume", stat("short"), A_READ["disk"]),
    ("hai_services.json", 13): ("Streamlit and Evidently UI", stat("short", "{{probe}}", texts="down up disabled"), A_READ["probes"]),
    ("hai_services.json", 14): ("OpenSearch cluster status", stat("short", texts="green yellow red"), A_READ["opensearch"]),
    ("hai_services.json", 16): ("Last exit code, by one-shot task", stat("short", "{{task}}"), A_READ["bootstrap"]),
}
# The scrapes of the test come every 30 seconds for ten minutes. A source stops after its scrape at LAST seconds, and its last read before that is at READ_AT.
LAST, READ_AT, LATE = 300, 240, 599
# The limits of counter_events, written here by hand: the greatest age in seconds of the last answered scrape, of the last heartbeat of the scheduler and of
# the last read that succeeded while a number shows.
SCRAPE_AGE, BEAT_AGE, READ_AGE = 70, 120, 280
# How a series moves: it lives; it ends with the scrapes of its job, which fail or are no longer written; it holds its last value, as a program that the
# exporter no longer hears from leaves it; the host state exporter drops it after a read that failed and keeps the time of the last good read; a level
# reads zero. ONCE is one read that fails at 360 seconds before the next one succeeds at 480. SLOW is a round of reads that takes as long as the wait: the
# read after the one at -10 seconds succeeds at 230, and the scrape that brings it is written 40 seconds later, an interval and a timeout.
LIVES, FAILS, ENDS, HOLDS, DROPPED, ZERO, ONCE, SLOW = "lives", "fails", "ends", "holds", "dropped", "zero", "once", "slow"
RISES, LEVEL, READ = "rises", "level", "read"
VALUES = {
    RISES: {LIVES: "0+30x20", ENDS: "0+30x10", HOLDS: "0+30x10 300+0x9"},
    LEVEL: {LIVES: "1+0x20", ENDS: "1+0x10", HOLDS: "1+0x20", DROPPED: "1+0x10 stale", ZERO: "1+0x10 0+0x9", ONCE: "1+0x11 stale _ _ _ 1+0x4", SLOW: "1+0x20"},
    READ: {
        LIVES: "0+0x3 120+0x3 240+0x3 360+0x3 480+0x3 600",
        ENDS: "0+0x3 120+0x3 240+0x2",
        HOLDS: "0+0x3 120+0x3 240+0x12",
        DROPPED: "0+0x3 120+0x3 240+0x12",
        ZERO: "0+0x3 120+0x3 240+0x3 360+0x3 480+0x3 600",
        ONCE: "0+0x3 120+0x3 240+0x7 480+0x3 600",
        SLOW: "-10+0x8 230+0x11",
    },
}
# One healthy scrape of each job, by the part of it that one source makes: no failure, and requests that succeed. A pushed series keeps the job that pushed it.
STOP_SERIES: dict[str, dict[str, dict[str, str]]] = {
    "grafana": {
        "grafana": {
            'grafana_alerting_rule_evaluations_total{job="grafana",instance="a",org="1"}': RISES,
            'grafana_alerting_rule_evaluation_failures_total{job="grafana",instance="a",org="1"}': LEVEL,
            'grafana_alerting_schedule_alert_rules{job="grafana",instance="a"}': LEVEL,
            'grafana_alerting_scheduler_behind_seconds{job="grafana",instance="a"}': LEVEL,
            'grafana_datasource_request_in_flight{job="grafana",instance="a",datasource="prometheus"}': LEVEL,
        }
    },
    "mlflow": {
        "mlflow": {
            'mlflow_http_request_total{job="mlflow",instance="a",method="GET",status="200"}': RISES,
            'mlflow_http_request_exceptions_total{job="mlflow",instance="a",method="GET",status="500"}': LEVEL,
            'mlflow_http_request_duration_seconds_bucket{job="mlflow",instance="a",method="GET",status="200",le="1"}': RISES,
            'mlflow_http_request_duration_seconds_bucket{job="mlflow",instance="a",method="GET",status="200",le="+Inf"}': RISES,
        }
    },
    "polaris": {
        "polaris": {
            'http_server_requests_seconds_count{job="polaris",instance="a",status="200"}': RISES,
            'http_server_requests_seconds_sum{job="polaris",instance="a",status="200"}': RISES,
            'http_server_requests_seconds_bucket{job="polaris",instance="a",status="200",le="1"}': RISES,
            'http_server_requests_seconds_bucket{job="polaris",instance="a",status="200",le="+Inf"}': RISES,
            'http_server_active_requests{job="polaris",instance="a"}': LEVEL,
            'jvm_memory_used_bytes{job="polaris",instance="a",area="heap",id="old"}': LEVEL,
            'jvm_memory_max_bytes{job="polaris",instance="a",area="heap",id="old"}': LEVEL,
        }
    },
    "pushgateway": {
        "pushgateway": {
            'hai_online_reload_result{job="features",phase="reload",outcome="succeeded",feature_set="m1",result="loaded"}': LEVEL,
            'hai_online_reload_skip_reason{job="features",phase="reload",outcome="succeeded",feature_set="m2",reason="no_load_evidence"}': LEVEL,
        }
    },
    "statsd_exporter": {
        SCHEDULER: {
            'airflow_dagrun_duration_seconds_count{job="statsd_exporter",instance="a",dag_id="d",state="success"}': RISES,
            'airflow_scheduler_heartbeat_total{job="statsd_exporter",instance="a"}': RISES,
        },
        PROCESSOR: {'airflow_dag_processing_import_errors{job="statsd_exporter",instance="a"}': LEVEL},
    },
    EXPORTER: {
        f"read of {read}": {
            **dict.fromkeys(series, LEVEL),
            f'host_state_exporter_source_last_success_timestamp_seconds{{job="host_state_exporter",instance="a",source="{read}"}}': READ,
        }
        for read, series in {
            "host": ('hai_host_instances{job="host_state_exporter",instance="a"}',),
            "services": ('hai_service_tasks_running{job="host_state_exporter",instance="a",service="airflow_dag_processor"}',),
            "probes": (
                'hai_service_probe_up{job="host_state_exporter",instance="a",probe="streamlit",service="streamlit"}',
                'hai_service_probe_disabled{job="host_state_exporter",instance="a",probe="evidently_ui",service="evidently_ui"}',
            ),
            "disk": ('hai_host_scratch_separate_volume{job="host_state_exporter",instance="a"}',),
            "openmetadata": ('hai_openmetadata_healthy{job="host_state_exporter",instance="a"}',),
            "opensearch": ('hai_opensearch_cluster_status{job="host_state_exporter",instance="a"}',),
            "bootstrap": ('hai_bootstrap_task_last_exit_code{job="host_state_exporter",instance="a",task="code_fetch"}',),
        }.items()
    },
}
RULE_ALERT_TITLES = (
    "AirflowTaskFailed",
    "AirflowDagRunFailed",
    "AirflowScheduledDagPaused",
    "LineageDeliveryFailing",
    "RootDiskLow",
    "PublisherFilesMissingAfterRetry",
    "BronzeStageSkippedTables",
    "PromotionRolledBack",
    "DriftTriggered",
    "CounterEventsNotRecorded",
    "SparkTasksFailed",
)
# The time lines of a failure counter. The task and DAG run rules share the test of each name, and the lineage rule has its own with the prefix lineage_.
FAILURE_TIME_LINES = (
    "first_failure",
    "second_failure",
    "first_failure_and_a_restart_within_a_minute",
    "old_failure_and_a_restart",
    "restart_and_a_new_failure_at_the_same_count",
    "first_failure_long_after_a_restart_with_a_lower_count",
    "old_failure_and_a_gap_of_ten_minutes",
    "old_failure_and_a_gap_of_three_hours",
    "failure_during_a_gap_of_three_hours",
    "failure_during_a_missed_scrape",
    "first_failure_during_a_missed_scrape",
    "missed_scrapes_at_the_start_of_the_window",
    "old_failure_and_a_restart_of_exporter_and_prometheus",
    "no_failure_ever",
    "failure_seen_once_before_a_gap_of_an_hour",
    "failure_seen_once_before_a_gap_of_four_hours",
    "failure_right_after_a_restart_before_a_gap_of_an_hour",
    "failure_during_a_gap_of_four_hours_right_after_a_restart",
    "failure_seen_between_two_minutes_before_a_gap_of_four_hours",
    "failure_between_two_restarts_at_the_same_count",
    "first_failure_and_a_restart_in_the_first_hour_of_prometheus",
    "failed_scrapes_after_a_restart_and_a_failure_at_the_same_count",
    "restart_and_a_failure_at_the_same_count_in_a_gap_of_four_hours",
    "failed_scrape_after_a_restart_at_the_same_count",
    "second_restart_without_the_counter_after_a_failed_scrape",
)
RULE_ALERT_SCENARIOS = (
    *(f"{prefix}{name}" for prefix in ("", "lineage_") for name in FAILURE_TIME_LINES),
    "alert_labels_name_what_failed",
    "one_exporter_of_two_reports_the_failure",
    "setup_task_that_never_ran",
    "one_scheduled_dag_of_two_is_paused",
    "every_scheduled_dag_is_on",
    "only_dags_without_a_schedule",
    "one_model_api_of_two_fails",
    "problem_of_an_older_run_stays_silent",
    "drift_of_two_models_names_each_model",
    "first_server_error_of_the_model_api",
    "one_server_error_of_the_model_api_in_a_hundred_requests",
    "old_server_errors_and_a_restart_of_the_model_api",
    "every_counter_of_an_answering_target_is_recorded",
    "failed_spark_task_of_the_newest_load",
    "unknown_spark_outcome_raises_no_failure",
)
POLARIS_TERRAFORM = "infra/services/polaris.tf"
POLARIS_BUCKET = "http_server_requests_seconds_bucket"
POLARIS_SETTING = "POLARIS_METRICS_HTTP_SERVER_REQUESTS_HISTOGRAM_SLOS"
POLARIS_SETTING_VALUE = re.compile(rf'name\s*=\s*"{POLARIS_SETTING}",\s*value\s*=\s*"([^"]*)"')
DURATION_LIST = re.compile(r"[0-9]+(?:ms|s)(?:,[0-9]+(?:ms|s))*")
PORT_FILES = ("infra/services/monitoring.tf", "infra/services/polaris.tf", "infra/services/openmetadata.tf")
TERRAFORM_JOBS = (
    "prometheus",
    "statsd_exporter",
    "pushgateway",
    "host_state_exporter",
    "polaris",
    "openmetadata",
    "grafana",
    "redis_exporter",
    "postgres_exporter",
    "node_exporter",
)
OVERVIEW = "hai_overview"
PUSH_GROUPING = ("job", "phase", "outcome", "model_set", "job_type")
SCHEDULER_ALERT = "AirflowSchedulerSilent"
SCHEDULER_BEATS = "airflow_scheduler_heartbeat_total"
SCHEDULER_ABSENT = f"absent({SCHEDULER_BEATS})"
JOB_KEYS = "job, phase, model_set, job_type"
FINISHED = "hai_job_finish_timestamp_seconds"
STARTED = 'hai_job_start_timestamp_seconds{outcome="running"}'


def of_the_newest_run(clock: str) -> str:
    """The end of a query that reads the group of the newest run of each job only."""
    return f"and on ({JOB_KEYS}, outcome) ({clock} == on ({JOB_KEYS}) group_left () max by ({JOB_KEYS}) ({clock}))"


# The only shapes that the query of an alert rule can have (``promql_subset.has_shape``), each with the reason why a healthy copy of a task cannot hide a
# failed one. A copy is an instance of a scraped metric or a job of a pushed one. A shape that holds for some metrics only names them.
REVIEWED_SHAPES = {
    "SCRAPED COMPARE bool NUMBER": "Each series is its own alert.",
    "max BY (SCRAPED COMPARE bool NUMBER)": "Each series is compared before the maximum.",
    "max BY (SCRAPED COMPARE bool OTHER)": "Each series is compared with its own limit before the maximum.",
    "max BY (SCRAPED / OTHER COMPARE bool NUMBER)": "Each series has its own ratio, compared before the maximum.",
    "max BY (increase(SCRAPED[WINDOW]) COMPARE bool NUMBER)": "Each series is compared before the maximum.",
    "max(histogram_quantile(NUMBER, sum by (instance, le) (rate(SCRAPED[WINDOW]))) > bool NUMBER)": "Each instance has its own quantile.",
    "max(sum by (instance) (SCRAPED and OTHER > 0) / sum by (instance) (OTHER > 0) > bool NUMBER)": (
        "Each instance has its own ratio, and a series without a limit is in neither sum."
    ),
    "max by (service) (sum by (instance, service) (SCRAPED) > bool NUMBER)": "Each instance has its own sum for each service.",
    "max by (service) ((hai_service_probe_up == bool 0) * on (instance, service) group_left () (hai_service_tasks_desired > bool 0))": (
        "Each probe is compared, and the instance and the service select its number of wanted tasks."
    ),
    f"(sum(increase({SCHEDULER_BEATS}[10m])) == bool 0) or {SCHEDULER_ABSENT}": (
        "The alert means that no scheduler sends a heartbeat, so every instance must be silent."
    ),
    "(hai_host_memory_remaining_mib < bool hai_host_job_cap_mib)"
    ' * on () ((count(hai_job_heartbeat_timestamp_seconds{outcome="running"} > (time() - 180)) or vector(0)) == bool 0)': (
        "The host has one exporter. The alert means that no job runs, so every heartbeat must be old."
    ),
    "max BY (PUSHED) > bool NUMBER": "The largest result is above the limit when one result is.",
    f"max BY (PUSHED {of_the_newest_run(FINISHED)}) > bool NUMBER": "Only a newer run of the same job replaces a result.",
    f"max BY (PUSHED * on ({JOB_KEYS}, outcome) group_left () ((time() - push_time_seconds) < bool NUMBER))": (
        "Each push has its own age, compared before the maximum, and only a newer push of the same job replaces it."
    ),
    f"(hai_drift_triggered == bool 1) {of_the_newest_run(FINISHED)}": "Each model is its own alert, and only a newer run of the same job replaces it.",
    f"(max by ({JOB_KEYS}, outcome) (PUSHED) > bool 0) {of_the_newest_run(FINISHED)}": "Each job is its own alert, and only its newer run replaces it.",
    f"(max by ({JOB_KEYS}, outcome, kind) (PUSHED) > bool 0) {of_the_newest_run(FINISHED)}": "Each job is its own alert, and only its newer run replaces it.",
    f"(max by ({JOB_KEYS}, outcome) (hai_spark_tasks_failed) > bool 0) {of_the_newest_run('hai_spark_poll_timestamp_seconds')}": (
        "Each job is its own alert, and only its newer run replaces it."
    ),
    f'max by ({JOB_KEYS}) ({FINISHED}{{outcome=~"failed|interrupted"}}) > bool on ({JOB_KEYS})'
    f' (max by ({JOB_KEYS}) ({FINISHED}{{outcome="succeeded"}}) or on ({JOB_KEYS})'
    f' max by ({JOB_KEYS}) ({FINISHED}{{outcome=~"failed|interrupted"}}) * 0)': "Each job is compared with its own last success.",
    f'(time() - hai_job_heartbeat_timestamp_seconds{{outcome="running"}} > bool 180) * on ({JOB_KEYS})'
    f" ({STARTED} > bool on ({JOB_KEYS}) (max by ({JOB_KEYS}) ({FINISHED}) or on ({JOB_KEYS}) {STARTED} * 0))": (
        "Each job is compared with its own heartbeat, start and finish."
    ),
    f"(max by ({JOB_KEYS}) (hai_job_peak_memory_bytes or hai_job_memory_peak_bytes) / scalar(hai_host_job_cap_mib * 1048576)) > bool NUMBER": (
        "Each job has its own ratio, and the host has one exporter."
    ),
    "max BY (sum_over_time(SCRAPED[WINDOW]) > bool NUMBER)": "Each series has its own count of events, compared before the maximum.",
    "max(sum by (instance) (sum_over_time(SCRAPED[WINDOW])) > bool NUMBER)": "Each instance has its own count of events.",
    "max(sum by (instance) (sum_over_time(SCRAPED[WINDOW])) / sum by (instance) (sum_over_time(OTHER[WINDOW])) > bool NUMBER)": (
        "Each instance has its own share of events."
    ),
    counter_events.not_recorded(): "Each target is compared with its own number of records before the maximum of its job.",
    'max by (hai_type) (hai_api_served_version{role="stable"} != bool on (hai_type) group_left ()'
    f" {newest_group.current('hai_type', 'hai_promotion_version', carriers=True)})": (
        "Each copy of the API is compared with the one promoted version of its type before the maximum."
    ),
}
# The steps after the query of a rule: the last value of each series, then the comparison of each series with zero.
REVIEWED_STEPS: list[dict[str, Any]] = [
    {"refId": "B", "type": "reduce", "expression": "A", "reducer": "last", "settings": {"mode": "dropNN"}},
    {"refId": "C", "type": "threshold", "expression": "B", "conditions": [{"evaluator": {"params": [0], "type": "gt"}}]},
]
REQUIRED_ROWS = {"DAG": 3, "Jobs": 2, "API": 3}  # the rows of the overview dashboard only
SEVERITIES = ("critical", "warning")
METRIC_NAME = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
DURATION = re.compile(r"^[0-9]+[smh]$")
HISTOGRAM_SUFFIXES = ("_bucket", "_sum", "_count")
# The function, aggregation and operator words of PromQL that appear in the tracked expressions and could be read as metric names.
PROMQL_WORDS = frozenset(
    {
        "sum",
        "min",
        "max",
        "avg",
        "count",
        "group",
        "stddev",
        "stdvar",
        "topk",
        "bottomk",
        "quantile",
        "count_values",
        "rate",
        "irate",
        "increase",
        "delta",
        "idelta",
        "deriv",
        "predict_linear",
        "histogram_quantile",
        "histogram_fraction",
        "label_replace",
        "label_join",
        "vector",
        "scalar",
        "time",
        "timestamp",
        "absent",
        "absent_over_time",
        "abs",
        "ceil",
        "floor",
        "round",
        "clamp",
        "clamp_min",
        "clamp_max",
        "exp",
        "ln",
        "log2",
        "log10",
        "sqrt",
        "avg_over_time",
        "min_over_time",
        "max_over_time",
        "sum_over_time",
        "count_over_time",
        "quantile_over_time",
        "last_over_time",
        "present_over_time",
        "changes",
        "resets",
        "sort",
        "sort_desc",
        "by",
        "without",
        "on",
        "ignoring",
        "group_left",
        "group_right",
        "and",
        "or",
        "unless",
        "bool",
        "offset",
        "inf",
        "nan",
    }
)
SELECTOR = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)\s*\{([^}]*)\}")
MATCHER = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=~|!~|!=|=)\s*"(?:[^"\\]|\\.)*"')
BY_CLAUSE = re.compile(r"\bby\s*\(([^)]*)\)")
QUOTED = re.compile(r'"(?:[^"\\]|\\.)*"')
ZERO_FILL = re.compile(r"\bor\s+(?:on\s*\(\s*\)\s*)?\(?(?:vector\(\s*0\s*\)|sum\(up\b)")
# A function that reads the steps of a counter, and the records of these steps.
COUNTED = re.compile(rf"\b(?:rate|irate|increase|delta|idelta|changes|resets)\s*\(|{counter_events.RECORD}")
LIMITER = re.compile(r"\b(?:topk|bottomk)\s*\(")
# A JVM pool without a maximum reports -1, so a query may read the maximum only after it filters to the pools that have one.
UNGUARDED_MAXIMUM = re.compile(r"jvm_memory_max_bytes\s*\{[^}]*\}(?!\s*>\s*0(?![0-9.]))")
# Labels whose value count the metric's source does not bound by itself: a query may group by one only inside topk or bottomk, which limits the series drawn.
OPEN_LABELS = frozenset({"uri", "path", "url", "rule_group", "folder_uid", "realm_id", "principal", "pid"})
GROUPING = re.compile(r"\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)")
IDENTIFIER = re.compile(r"(?<![0-9A-Za-z_:.])[a-zA-Z_:][a-zA-Z0-9_:]*(?![a-zA-Z0-9_:])")
HOST_PORT = re.compile(r"hostPort\s*=\s*([0-9]+)")
PORT_ASSIGN = re.compile(r"\b[a-z_]*port\s*=\s*([0-9]{2,5})\b")
MOUNT_FOLDER = re.compile(r'"\$\{local\.code_path\}/(monitoring/[A-Za-z0-9_/]+)"')
CONTAINER_PATH = re.compile(r'sourceVolume\s*=\s*"(code_monitoring_[a-z_]+)",\s*containerPath\s*=\s*"([^"]+)"')
VOLUME_FOLDER = re.compile(r'(code_monitoring_[a-z_]+)\s*=\s*"\$\{local\.code_path\}/(monitoring/[A-Za-z0-9_/]+)"')


def read_text(root: Path, relative: str, problems: list[str]) -> str | None:
    """The text of a tracked file, or None with a problem when it is missing."""
    path = root / relative
    if not path.is_file():
        problems.append(f"{relative} does not exist")
        return None
    return path.read_text(encoding="utf-8")


def read_yaml(root: Path, relative: str, problems: list[str]) -> Any:
    """A YAML file parsed, or None with a problem when it is missing or invalid."""
    text = read_text(root, relative, problems)
    if text is None:
        return None
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        problems.append(f"{relative} is not valid YAML")
        return None


def read_json(root: Path, relative: str, problems: list[str]) -> Any:
    """A JSON file parsed, or None with a problem when it is missing or invalid."""
    text = read_text(root, relative, problems)
    if text is None:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        problems.append(f"{relative} is not valid JSON")
        return None


def with_recorded(metrics: dict[str, set[str] | None]) -> dict[str, set[str] | None]:
    """The metrics and the series that ``counter_events`` records, which carries the labels of every counter."""
    labels = {"counter", "fold"}.union(*(metrics.get(name) or () for name in counter_events.COUNTERS))
    return {**metrics, counter_events.RECORD: labels}


def mapping_metrics(document: Any, problems: list[str]) -> dict[str, set[str] | None]:
    """The metric names the StatsD mapping produces, each with its label names. Histogram names also yield their bucket, sum and count series."""
    metrics: dict[str, set[str] | None] = {}
    rules = document.get("mappings") if isinstance(document, dict) else None
    if not isinstance(rules, list) or not rules:
        problems.append(f"{MAPPING} needs a mappings list")
        return metrics
    last = rules[-1]
    if not (isinstance(last, dict) and last.get("action") == "drop" and last.get("match_type") == "regex" and last.get("match") == "."):
        problems.append(
            f'{MAPPING} must end with a rule that drops every other event (match ".", match_type regex, action drop), or the series count is unbounded'
        )
    for rule in rules[:-1]:
        if not isinstance(rule, dict) or not isinstance(rule.get("match"), str) or not isinstance(rule.get("name"), str):
            problems.append(f"{MAPPING} has a rule without a match and a name")
            continue
        name, kind = rule["name"], rule.get("match_metric_type", "timer")
        labels = rule.get("labels") or {}
        if not METRIC_NAME.match(name):
            problems.append(f"{MAPPING}: {name} is not a valid Prometheus metric name")
        if kind == "counter" and not name.endswith("_total"):
            problems.append(f"{MAPPING}: counter {name} must end in _total")
        if kind not in ("counter", "gauge", "timer"):
            problems.append(f"{MAPPING}: {name} has the unknown type {kind}")
        wildcards = rule["match"].count("*")
        for label, value in labels.items():
            for reference in re.findall(r"\$([0-9]+)", str(value)):
                if int(reference) < 1 or int(reference) > wildcards:
                    problems.append(f"{MAPPING}: {name} label {label} uses ${reference} but the match has {wildcards} wildcards")
        names = [name] if kind != "timer" else [f"{name}{suffix}" for suffix in HISTOGRAM_SUFFIXES]
        for produced in names:
            label_names = set(labels) | ({"le"} if produced.endswith("_bucket") else set())
            if produced in metrics and metrics[produced] != label_names:
                problems.append(f"{MAPPING}: {name} is mapped with different label sets, which Prometheus refuses")
            metrics[produced] = label_names
    return metrics


def known_metrics(document: Any, problems: list[str]) -> dict[str, set[str] | None]:
    """The metrics of the known list: a source that lists names has any label set (None), one that lists specs has typed metrics with labels."""
    metrics: dict[str, set[str] | None] = {}
    if not isinstance(document, dict):
        problems.append(f"{KNOWN} must be an object")
        return metrics
    for entry in document.values():
        listed = entry.get("metrics") if isinstance(entry, dict) else None
        if isinstance(listed, list):
            for name in listed:
                metrics[name] = None
        elif isinstance(listed, dict):
            for name, spec in listed.items():
                labels = set(spec.get("labels", []))
                if spec.get("type") == "histogram":
                    for suffix in HISTOGRAM_SUFFIXES:
                        metrics[f"{name}{suffix}"] = labels | ({"le"} if suffix == "_bucket" else set())
                else:
                    metrics[name] = labels
    return metrics


def pushed_metrics(document: Any) -> frozenset[str]:
    """The metrics that the jobs push. Prometheus keeps the labels they were pushed with and adds none of the scrape."""
    entry = document.get("pushgateway") if isinstance(document, dict) else None
    return frozenset(entry.get("metrics", {})) if isinstance(entry, dict) else frozenset()


def alert_labels(expression: str, metrics: dict[str, set[str] | None], pushed: frozenset[str]) -> frozenset[str]:
    """The labels that an alert of a query can carry."""
    return promql_subset.result_labels(expression, live_labels(metrics, pushed))


def live_labels(metrics: dict[str, set[str] | None], pushed: frozenset[str]) -> Callable[[str], frozenset[str]]:
    """The labels of a metric in Prometheus. A scraped metric has the labels of the scrape (``job`` and ``instance``) beside its own."""
    return lambda name: frozenset(metrics.get(name) or ()) | (frozenset() if name in pushed else frozenset({"job", "instance"}))


def catalog_problems(document: Any) -> list[str]:
    """Problems where the known list and the code that emits the metrics disagree: the push catalog of the jobs and the catalog of the host state exporter."""
    from monitoring import host_state_exporter
    from scripts import metrics_push

    problems: list[str] = []
    if not isinstance(document, dict):
        return problems
    wanted = {
        "pushgateway": {
            name: set(PUSH_GROUPING) | set(metrics_push.GROUP_LABELS.get(name, ())) | set(labels) for name, (_, labels) in metrics_push.CATALOG.items()
        },
        "host_state_exporter": {name: set(labels) for name, (_, labels, _) in host_state_exporter.CATALOG.items()},
    }
    sources = {"pushgateway": "scripts/metrics_push.py", "host_state_exporter": "monitoring/host_state_exporter.py"}
    for source, expected in wanted.items():
        listed = document.get(source, {}).get("metrics") if isinstance(document.get(source), dict) else None
        found = {name: set(spec.get("labels", [])) for name, spec in listed.items()} if isinstance(listed, dict) else {}
        for name in sorted(set(expected) - set(found)):
            problems.append(f"{KNOWN}: {source} lacks {name}, which {sources[source]} emits")
        for name in sorted(set(found) - set(expected)):
            problems.append(f"{KNOWN}: {source} lists {name}, which {sources[source]} does not emit")
        for name in sorted(set(expected) & set(found)):
            if expected[name] != found[name]:
                problems.append(f"{KNOWN}: {source} gives {name} the labels {sorted(found[name])}, but {sources[source]} emits {sorted(expected[name])}")
    return problems


def limiter_spans(text: str) -> list[tuple[int, int]]:
    """The character ranges of every topk and bottomk call in an expression whose quoted strings are blanked."""
    spans: list[tuple[int, int]] = []
    for call in LIMITER.finditer(text):
        depth = 0
        for position in range(call.end() - 1, len(text)):
            depth += {"(": 1, ")": -1}.get(text[position], 0)
            if depth == 0:
                spans.append((call.start(), position))
                break
    return spans


def expression_problems(where: str, expression: str, metrics: dict[str, set[str] | None], jobs: set[str]) -> list[str]:
    """Problems with one PromQL expression: a metric that nothing produces, a label it lacks, a job nobody scrapes or an open label outside topk."""
    problems: list[str] = []
    try:
        promql_subset.validate(expression)
    except promql_subset.Unsupported as error:
        problems.append(f"{where}: not a valid PromQL query ({error}): {expression}")
    masked = QUOTED.sub(lambda found: '"' + " " * (len(found.group(0)) - 2) + '"', expression)
    spans = limiter_spans(masked)
    for clause in BY_CLAUSE.finditer(masked):
        limited = any(start < clause.start() < end for start, end in spans)
        for label in (part.strip() for part in clause.group(1).split(",")):
            if label in OPEN_LABELS and not limited:
                problems.append(f"{where}: groups by {label} without topk, so the number of series has no bound")
    for unguarded in UNGUARDED_MAXIMUM.finditer(masked):
        problems.append(f"{where}: jvm_memory_max_bytes is -1 when a pool has no maximum, so read it as {expression[unguarded.start() : unguarded.end()]} > 0")
    for name, body in SELECTOR.findall(expression):
        recorded = re.search(r'\bcounter="([^"]*)"', body) if name == counter_events.RECORD else None
        if recorded and recorded.group(1) not in counter_events.COUNTERS:
            problems.append(f"{where}: {recorded.group(1)} is not a recorded counter")
        for label, in_job in ((m.group(1), m.group(0)) for m in MATCHER.finditer(body)):
            if label == "job":
                value = re.search(r'"([^"]*)"', in_job)
                if value and value.group(1) not in jobs:
                    problems.append(f"{where}: the job {value.group(1)} is not a scrape job or a pushed job family")
                continue
            allowed = metrics.get(name, set())
            if name == counter_events.RECORD:
                allowed = {"counter", "fold"} | (metrics.get(recorded.group(1)) or set() if recorded else set())
            if allowed is not None and label not in allowed and name in metrics:
                problems.append(f"{where}: {name} has no label {label}")
    for token in metric_names(expression):
        if token not in metrics:
            problems.append(f"{where}: {token} is not a metric that the mapping, the known list or the API contract produces")
    return problems


def metric_names(expression: str) -> list[str]:
    """The words of a query that are no function, operator, label or text: the metrics that it reads."""
    stripped = SELECTOR.sub(lambda match: match.group(1), expression)
    stripped = promql_subset.VARIABLE.sub("", re.sub(r"\[[^\]]*\]", "", stripped))
    stripped = re.sub(r'"(?:[^"\\]|\\.)*"', "", stripped)
    stripped = GROUPING.sub("", stripped)
    names: list[str] = []
    for token in IDENTIFIER.findall(stripped):
        end = stripped.find(token)
        followed_by_call = stripped[end + len(token) :].lstrip().startswith("(")
        if token not in PROMQL_WORDS and not followed_by_call:
            names.append(token)
    return names


def counter_problems(where: str, expression: str, built: str | None, *refused: re.Pattern[str]) -> list[str]:
    """Problems with a query on the events of a counter. A rate or an increase misses the first event of a new or restarted counter, so ``counter_events``
    builds the query, and only the queries of its ``STOCK`` may have a form of ``refused``."""
    if built is not None:
        return [] if expression == built else [f"{where} is not the query that counter_events builds, so it can miss a failure or show an old number: {built}"]
    if expression in counter_events.STOCK or not any(form.search(expression) for form in refused):
        return []
    return [f"{where} reads a counter outside counter_events, so it can miss the first event; build its query there or add it to STOCK with the reason"]


def scrape_job_problems(where: str, expression: str, metrics: dict[str, set[str] | None], pushed: frozenset[str]) -> list[str]:
    """Problems with a rule whose alert keeps the scrape job of an exporter: the email then names the exporter and not what failed. A rule that names its job
    in a matcher is about that job."""
    own = {name: (labels or set()) - {"job"} if name in pushed else labels for name, labels in metrics.items()}
    try:
        kept = "job" in alert_labels(expression, own, pushed)
    except promql_subset.Unsupported:
        return []
    if not kept or re.search(r'\bjob="', QUOTED.sub('""', expression)):
        return []
    return [
        f"{where}: the alert keeps the label job of the exporter that Prometheus scrapes, and the email names it; aggregate it away, as max by (source) does"
    ]


def shape_problems(where: str, expression: str, pushed: frozenset[str]) -> list[str]:
    """Problems with a rule whose query has none of ``REVIEWED_SHAPES``. The check does not try to understand another form: a set operation, a matching or an
    aggregation in it can let a healthy copy of a task hide a failed one."""
    try:
        if any(promql_subset.has_shape(expression, shape, pushed) for shape in REVIEWED_SHAPES):
            return []
    except promql_subset.Unsupported:
        return []
    return [
        f"{where}: the query has none of the reviewed shapes, so a healthy copy of a task could hide a failed one; "
        f"write it in a shape of REVIEWED_SHAPES or have its new shape reviewed: {expression}"
    ]


def step_problems(
    where: str,
    rule: dict[str, Any],
    datasource_uid: str,
    metrics: dict[str, set[str] | None],
    jobs: set[str],
    pushed: frozenset[str] = frozenset(),
) -> list[str]:
    """Problems with the query and expression steps of one Grafana-managed rule: the condition, the data source and every PromQL expression."""
    problems: list[str] = []
    steps = [step for step in rule.get("data", []) if isinstance(step, dict)]
    refs = {str(step.get("refId")) for step in steps}
    if str(rule.get("condition")) not in refs:
        problems.append(f"{where}: condition {rule.get('condition')} is not a step of the rule")
    queries = 0
    for step in steps:
        raw_model = step.get("model")
        model: dict[str, Any] = raw_model if isinstance(raw_model, dict) else {}
        if step.get("datasourceUid") == "__expr__":
            if str(model.get("expression", "")) not in refs:
                problems.append(f"{where}: step {step.get('refId')} reads {model.get('expression')}, which is not a step of the rule")
            continue
        queries += 1
        if step.get("datasourceUid") != datasource_uid:
            problems.append(
                f"{where}: step {step.get('refId')} uses the data source {step.get('datasourceUid')}, which is not provisioned (only {datasource_uid} is)"
            )
        expression = model.get("expr")
        if not isinstance(expression, str) or not expression.strip():
            problems.append(f"{where}: step {step.get('refId')} has no expression")
        else:
            problems.extend(expression_problems(where, expression, metrics, jobs))
            problems.extend(counter_problems(where, expression, counter_events.rules().get(str(rule.get("title"))), COUNTED))
            problems.extend(scrape_job_problems(where, expression, metrics, pushed))
            problems.extend(shape_problems(where, expression, pushed))
    if queries == 0:
        problems.append(f"{where}: has no query")
    if [step.get("model") for step in steps[1:]] != REVIEWED_STEPS or rule.get("condition") != REVIEWED_STEPS[-1]["refId"]:
        problems.append(f"{where}: the steps after the query are not the reviewed ones, which compare the last value of each series with zero")
    return problems


def alert_problems(
    root: Path,
    metrics: dict[str, set[str] | None],
    jobs: set[str],
    datasource_uid: str,
    receivers: set[str],
    pushed: frozenset[str] = frozenset(),
) -> list[str]:
    """Problems with the Grafana-managed alert rule files: identity, steps, severity, summary, duration, pause state and routing."""
    problems: list[str] = []
    titles: set[str] = set()
    uids: set[str] = set()
    total = 0
    folder = root / ALERTING
    for path in sorted(folder.glob("rules_*.yml")) if folder.is_dir() else []:
        relative = path.relative_to(root).as_posix()
        document = read_yaml(root, relative, problems)
        groups = document.get("groups") if isinstance(document, dict) else None
        if not isinstance(groups, list) or not groups:
            problems.append(f"{relative} needs a groups list")
            continue
        for group in groups:
            if not DURATION.match(str(group.get("interval", ""))):
                problems.append(f"{relative}: group {group.get('name')} needs an interval of whole seconds, minutes or hours")
            for rule in group.get("rules", []):
                total += 1
                name = str(rule.get("title", ""))
                where = f"{relative}: {name}"
                if not name:
                    problems.append(f"{relative} has a rule without a title")
                    continue
                if name in titles:
                    problems.append(f"{relative}: {name} is defined twice")
                titles.add(name)
                uid = str(rule.get("uid", ""))
                if not uid:
                    problems.append(f"{where} has no uid")
                elif uid in uids:
                    problems.append(f"{where}: uid {uid} is used twice")
                uids.add(uid)
                problems.extend(step_problems(where, rule, datasource_uid, metrics, jobs, pushed))
                if rule.get("labels", {}).get("severity") not in SEVERITIES:
                    problems.append(f"{where} needs a severity label of {' or '.join(SEVERITIES)}")
                if not str(rule.get("annotations", {}).get("summary", "")).strip():
                    problems.append(f"{where} has no summary")
                problems.extend(notice_annotation_problems(where, rule.get("annotations", {}), dashboard_titles(root)))
                if "for" in rule and not DURATION.match(str(rule["for"])):
                    problems.append(f"{where} has the duration {rule['for']}, which is not a whole number of seconds, minutes or hours")
                allowed = ("KeepLast",) if name == KEEPS_LAST_STATE else STATES
                for state in ("noDataState", "execErrState"):
                    if rule.get(state) not in allowed:
                        problems.append(f"{where}: {state} must be {'one of ' if len(allowed) > 1 else ''}{', '.join(allowed)}")
                if rule.get("isPaused"):
                    problems.append(f"{where} is paused, so it never alerts")
                routed = (rule.get("notification_settings") or {}).get("receiver")
                if routed is not None and routed not in receivers:
                    problems.append(f"{where} routes to {routed}, which is not the SNS contact point")
                if name == SCHEDULER_ALERT and SCHEDULER_ABSENT not in json.dumps(rule):
                    problems.append(f"{where}: {SCHEDULER_ALERT} must also fire when no heartbeat series exists")
    if total == 0:
        problems.append(f"{ALERTING} holds no alert rule")
    return problems


def dashboard_titles(root: Path) -> set[str]:
    """The titles of the tracked dashboards, which the dashboard annotation of a rule names."""
    folder = root / DASHBOARDS
    titles: set[str] = set()
    for path in sorted(folder.glob("*.json")) if folder.is_dir() else []:
        try:
            titles.add(str(json.loads(path.read_text(encoding="utf-8")).get("title")))
        except (OSError, ValueError, AttributeError):
            continue
    return titles


def notice_annotation_problems(where: str, annotations: Any, titles: set[str]) -> list[str]:
    """Problems with the annotations that the alert email reads: each is text, the headline fits a subject and the dashboard exists."""
    problems: list[str] = []
    annotations = annotations if isinstance(annotations, dict) else {}
    for key in NOTICE_ANNOTATIONS:
        if not str(annotations.get(key, "")).strip():
            problems.append(f"{where} has no {key} annotation, which the alert email reads")
    if len(str(annotations.get("headline", ""))) > HEADLINE_LIMIT:
        problems.append(f"{where}: the headline is longer than {HEADLINE_LIMIT} characters, and an SNS subject holds 100")
    dashboard = str(annotations.get("dashboard", "")).strip()
    if dashboard and titles and dashboard not in titles:
        problems.append(f"{where}: the dashboard annotation names {dashboard!r}, which is no dashboard title")
    for key, value in annotations.items():
        if "$" in str(value) or "{{" in str(value):
            problems.append(f"{where}: the {key} annotation holds a template or a variable, and the alert email shows it as written")
    return problems


def template_problems(root: Path, contact: Any) -> list[str]:
    """Problems with the notification template group: the file parses, it defines every part, the contact point calls the subject and the message, every
    annotation it reads is one the rules must hold, and its names of models and infection types are the names of the contract."""
    problems: list[str] = []
    document = read_yaml(root, TEMPLATES, problems)
    if document is None:
        return problems
    entries = document.get("templates") if isinstance(document, dict) else None
    if not isinstance(entries, list) or len(entries) != 1 or entries[0].get("name") != TEMPLATE_GROUP or not str(entries[0].get("template", "")).strip():
        return [*problems, f"{TEMPLATES} must provision exactly one template group named {TEMPLATE_GROUP}"]
    text = str(entries[0]["template"])
    if text.count("{{") != text.count("}}"):
        problems.append(f"{TEMPLATES}: the template has an unclosed action")
    defined = set(re.findall(r'\{\{\s*define\s+"([^"]+)"', text))
    for part in TEMPLATE_PARTS:
        if part not in defined:
            problems.append(f"{TEMPLATES} does not define {part}")
    for call in set(re.findall(r'\{\{-?\s*template\s+"([^"]+)"', text)) - defined:
        problems.append(f"{TEMPLATES} calls {call}, which it does not define")
    read = set(re.findall(r"\.(?:Common)?Annotations\.([a-z_]+)", text))
    for key in sorted(read - {"summary", *NOTICE_ANNOTATIONS}):
        problems.append(f"{TEMPLATES} reads the annotation {key}, which no rule is required to hold")
    for key in sorted(set(NOTICE_ANNOTATIONS) - read):
        problems.append(f"{TEMPLATES} does not read the annotation {key}, which every rule must hold")
    settings = {}
    points = contact.get("contactPoints") if isinstance(contact, dict) else None
    if isinstance(points, list) and points and points[0].get("receivers"):
        settings = points[0]["receivers"][0].get("settings", {})
    for field, part in (("subject", "hai.sns.subject"), ("message", "hai.sns.message")):
        if f'template "{part}"' not in str(settings.get(field, "")):
            problems.append(f"{CONTACT}: the {field} must call the template {part} of {TEMPLATES}")
    from orchestration import training_contract

    for part, labels in (("hai.model_name", training_contract.MODEL_LABELS), ("hai.hai_name", training_contract.HAI_LABELS)):
        found = dict(re.findall(r'\{\{ (?:else )?if eq \. "([^"]+)" \}\}(.+?) \(\1\)', text.split(f'define "{part}"', 1)[-1].split("{{- end }}", 1)[0]))
        if found != dict(labels):
            problems.append(f"{TEMPLATES}: {part} names {found}, but the contract names {dict(labels)}")
    for part, labels in (("hai.model_short", training_contract.MODEL_LABELS), ("hai.hai_short", training_contract.HAI_LABELS)):
        body = text.split(f'define "{part}"', 1)[-1].split("{{- end }}", 1)[0]
        found = dict(re.findall(r'\{\{ (?:else )?if eq \. "([^"]+)" \}\}(.+?) \(\1\)', body))
        if set(found) != set(labels) or any(not labels[key].startswith(name) for key, name in found.items()):
            problems.append(f"{TEMPLATES}: {part} must give each key a short name that starts the contract name, but it names {found}")
    return problems


def contact_point_problems(contact: Any, policies: Any) -> tuple[list[str], set[str]]:
    """Problems with the contact point and the policy tree, and the receiver names that are valid."""
    problems: list[str] = []
    points = contact.get("contactPoints") if isinstance(contact, dict) else None
    receivers: set[str] = set()
    if not isinstance(points, list) or len(points) != 1 or len(points[0].get("receivers", [])) != 1:
        problems.append(f"{CONTACT} must provision exactly one contact point with one integration")
    else:
        name, integration = points[0].get("name"), points[0]["receivers"][0]
        receivers.add(str(name))
        settings = integration.get("settings") if isinstance(integration.get("settings"), dict) else {}
        if name != CONTACT_NAME:
            problems.append(f"{CONTACT}: the contact point must be named {CONTACT_NAME}")
        if integration.get("type") != "sns":
            problems.append(f"{CONTACT}: the integration must be of type sns")
        if settings.get("topic_arn") != TOPIC_REFERENCE:
            problems.append(f"{CONTACT}: topic_arn must be {TOPIC_REFERENCE}, so the ARN comes from Terraform and is never typed here")
        if not str(settings.get("subject", "")).strip():
            problems.append(f"{CONTACT} needs a subject, because SNS refuses an empty one")
        raw_sigv4 = settings.get("sigv4")
        sigv4: dict[str, Any] = raw_sigv4 if isinstance(raw_sigv4, dict) else {}
        for field in STATIC_CREDENTIALS:
            if field in sigv4:
                problems.append(f"{CONTACT}: sigv4 sets {field}, but the contact point must use the task role through the default credential chain")
    tree = policies.get("policies") if isinstance(policies, dict) else None
    if not isinstance(tree, list) or len(tree) != 1:
        problems.append(f"{POLICIES} must provision exactly one policy tree")
        return problems, receivers

    def walk(node: dict[str, Any], default: bool) -> None:
        if node.get("receiver") not in receivers:
            problems.append(
                f"{POLICIES}: the {'default receiver' if default else 'route'} routes to {node.get('receiver')}, which is not the SNS contact point"
            )
        for child in node.get("routes", []):
            walk(child, False)

    walk(tree[0], True)
    return problems, receivers


def panels_of(dashboard: Any) -> list[tuple[str | None, Any]]:
    """Every panel of a dashboard at any depth, each with the title of its row. The panels of a collapsed row lie inside the row. A row has its own title.
    Nothing else reads the panel lists of a dashboard."""
    found: list[tuple[str | None, Any]] = []

    def walk(panels: Any, row: str | None) -> None:
        for panel in panels if isinstance(panels, list) else []:
            if isinstance(panel, dict) and panel.get("type") == ROW:
                row = str(panel.get("title", ""))
            found.append((row, panel))
            walk(panel.get("panels") if isinstance(panel, dict) else None, row)

    walk(dashboard.get("panels") if isinstance(dashboard, dict) else None, None)
    return found


Numbers = dict[tuple[str, Any], tuple[str, dict[str, str]]]


def number_panels(name: str, dashboard: Any) -> Numbers:
    """Every panel of the dashboard file ``name`` that shows one number, by file and panel ID: its title and the query of each of its targets."""
    return {
        (name, panel.get("id")): (str(panel.get("title", "")), {str(target.get("refId")): str(target.get("expr")) for target in panel.get("targets", [])})
        for _, panel in panels_of(dashboard)
        if isinstance(panel, dict) and panel.get("type") == NUMBER
    }


def number_problems(where: str, name: str, panel: dict[str, Any]) -> list[str]:
    """Problems with the kind of a panel. A panel that shows one number reads as the present state, so it has the whole form of its row of ``STOPPED_BY``
    and a written size inside the 24 columns, and its description names a source without a sign of life. The check knows a graph without a number in
    its legend and refuses every other kind."""
    kind = panel.get("type")
    if kind != NUMBER:
        if kind != GRAPH:
            return [f"{where} has the type {kind}, which the check does not know, so nothing says whether it shows an old value as the present state"]
        if ((panel.get("options") or {}).get("legend") or {}).get("calcs"):
            return [f"{where} is a graph with a number in its legend, which reads as the present state; show the number in a stat panel"]
        return []
    problems: list[str] = []
    _, form, _ = next((row for key, row in STOPPED_BY.items() if key == (name, panel.get("id"))), ("", {}, ()))
    shown = {key: value for key, value in panel.items() if key not in PLACE}
    shown["targets"] = [{key: target[key] for key in target if key != "expr"} for target in panel.get("targets", [])]
    if form and shown != form:
        differs = sorted(shown.keys() ^ form.keys() | {key for key in shown.keys() & form.keys() if shown[key] != form[key]})
        problems.append(f"{where} differs in {', '.join(differs)} from the form of its row of STOPPED_BY, so it can hide its number or show another one")
    place: dict[str, Any] = panel["gridPos"] if isinstance(panel.get("gridPos"), dict) else {}
    if place.get("h") not in (4, 8) or place.get("w") not in (6, 8, 12) or place.get("x") not in range(25 - place["w"]):
        problems.append(f"{where} shows one number, so its gridPos must be 4 or 8 high, 6, 8 or 12 wide and inside the 24 columns, or the page hides it")
    reason, description = counter_events.NO_SIGN_OF_LIFE.get((name, str(panel.get("title", "")))), str(panel.get("description"))
    if reason and f"{counter_events.UNPROVEN}: {reason}" not in description:
        problems.append(f"{where}: NO_SIGN_OF_LIFE of counter_events names the panel, so its description must hold '{counter_events.UNPROVEN}: {reason}'")
    if not reason and counter_events.UNPROVEN in description:
        problems.append(f"{where}: the description says '{counter_events.UNPROVEN}', but NO_SIGN_OF_LIFE of counter_events does not name the panel")
    return problems


def dashboard_problems(relative: str, dashboard: Any, datasource_uid: str, metrics: dict[str, set[str] | None], jobs: set[str]) -> list[str]:
    """Problems with one dashboard file: panels at any depth, data source, the DAG, Jobs and API rows and every expression."""
    problems: list[str] = []
    if not isinstance(dashboard, dict) or not isinstance(dashboard.get("panels"), list) or not dashboard.get("uid") or not dashboard.get("title"):
        return [f"{relative} needs a uid, a title and a panels list"]
    per_row: dict[str, int] = {}
    ids: set[Any] = set()
    name = file_name(relative)
    built = counter_events.targets() | counter_events.levels()
    panels = panels_of(dashboard)
    titles = [str(panel.get("title", "")) for _, panel in panels if isinstance(panel, dict) and panel.get("type") != ROW]
    numbers = bool(number_panels(name, dashboard))
    if numbers and {key: value for key, value in dashboard.items() if key not in ("uid", "title", "description", "tags", "panels")} not in FRAMES:
        problems.append(
            f"{relative} holds a panel that shows one number, so its other keys must be a form of FRAMES, or it can show the number of another time"
        )
    for row, panel in panels:
        if not isinstance(panel, dict):
            problems.append(f"{relative} has a panel that is no object")
            continue
        title = str(panel.get("title", ""))
        where = f"{relative}: panel {title}"
        if panel.get("id") in ids:
            problems.append(f"{relative}: panel id {panel.get('id')} is used twice")
        ids.add(panel.get("id"))
        for key in ("repeat", "libraryPanel"):
            if key in panel:
                problems.append(f"{where} sets {key}, so Grafana draws panels that this file does not hold and the check cannot read")
        if panel.get("type") == ROW:
            per_row.setdefault(title, 0)
            if numbers and {key: value for key, value in panel.items() if key not in PLACE} != {"type": ROW, "collapsed": False, "panels": []}:
                problems.append(f"{relative}: row {title} must be open with its panels after it, or it hides a panel that shows one number")
            continue
        if not title:
            problems.append(f"{relative} has a panel without a title")
        problems.extend(number_problems(where, name, panel))
        if panel.get("type") == NUMBER and titles.count(title) > 1:
            problems.append(f"{where} shows one number and shares its title with another panel, so one built query and one proof would stand for both")
        if row is None:
            problems.append(f"{where} lies above the first row")
        else:
            per_row[row] += 1
        sources = [panel.get("datasource", {})] + [target.get("datasource", {}) for target in panel.get("targets", [])]
        for source in sources:
            if source.get("uid") != datasource_uid:
                problems.append(f"{where} uses the data source {source.get('uid')}, which is not provisioned (only {datasource_uid} is)")
        if not panel.get("targets"):
            problems.append(f"{where} has no query")
        for target in panel.get("targets", []):
            expression = target.get("expr")
            if not isinstance(expression, str) or not expression.strip():
                problems.append(f"{where} has no expression")
                continue
            problems.extend(expression_problems(where, expression, metrics, jobs))
            query = built.get((name, title, str(target.get("refId"))))
            if query is None and panel.get("type") == NUMBER:
                problems.append(
                    f"{where} shows one number, and counter_events builds no query for it, so nothing proves that it is blank after its source stops; "
                    "build its query in levels with the proof that its source lives"
                )
            else:
                problems.extend(counter_problems(where, expression, query, COUNTED, ZERO_FILL))
    for row, minimum in REQUIRED_ROWS.items() if dashboard.get("uid") == OVERVIEW else []:
        if row not in per_row:
            problems.append(f"{relative} has no row {row}")
        elif per_row[row] < minimum:
            problems.append(f"{relative}: row {row} has {per_row[row]} panels, and the dashboard needs at least {minimum}")
    return problems


Evaluations = list[tuple[int, bool | None, bool]]
Stop = tuple[str, str | None, dict[str, str], Evaluations]


def stops() -> list[Stop]:
    """Every scenario of the stop test, written by hand: its name, the source that stops alone, how the series of a scrape job or of a part of one move, and
    the evaluations. An evaluation holds the second, the panels (True: the ones that the stop must blank, False: the others, None: all) and whether they show.
    A number is blank at the first failed scrape or read, and otherwise one second after the limit of its sign of life."""
    fresh, beats, old = SCRAPE_AGE, BEAT_AGE, READ_AT + READ_AGE
    at_once: Evaluations = [(LAST + 29, True, True), (LAST + 30, True, False), (LATE, False, True)]
    found: list[Stop] = [("every_source_lives", None, {}, [(LAST, None, True), (LATE, None, True)])]
    for program, jobs in SCRAPED.items():
        found.append((f"{program}_stops_and_its_scrape_fails", program, dict.fromkeys(jobs, FAILS), at_once))
        after: Evaluations = [(LAST + fresh, True, True), (LAST + fresh + 1, True, False), (LATE, False, True)]
        found.append((f"the_scrapes_of_{program}_end", program, dict.fromkeys(jobs, ENDS), after))
    found.append(("the_scheduler_stops", SCHEDULER, {SCHEDULER: HOLDS}, [(LAST + beats, True, False), (LATE, False, True)]))
    found.append(("the_dag_processor_stops", PROCESSOR, {"read of services": ZERO}, at_once))
    for read in READS:
        found.append((f"the_read_of_{read}_fails", f"read of {read}", {f"read of {read}": DROPPED}, at_once))
    every = {f"read of {read}": HOLDS for read in READS}
    found.append(("the_exporter_answers_and_reads_no_more", EVERY_READ, every, [(old, True, True), (old + 1, True, False), (LATE, False, True)]))
    once: Evaluations = [(359, True, True), (360, True, False), (479, True, False), (480, True, True), (LATE, False, True)]
    found.append(("one_read_of_host_fails_and_the_next_one_succeeds", "read of host", {"read of host": ONCE}, once))
    slow = {f"read of {read}": SLOW for read in READS}
    found.append(("one_round_of_reads_takes_as_long_as_the_wait", None, slow, [(269, None, True), (270, None, True)]))
    return found


def stop_problems(numbers: Numbers, written: dict[tuple[str, str], str]) -> list[str]:
    """Problems that leave a panel that shows one number without a proof: ``STOPPED_BY`` and the dashboards name the same panels by dashboard and panel ID, a
    row names sources that a scenario stops, each query is the one of ``written``, the list of ``QUERIES``, and the lists name such panels only."""
    problems: list[str] = []
    stopped = {source for _, source, _, _ in stops()}
    for (name, number), (title, queries) in numbers.items():
        if STOPPED_BY.get((name, number), ("",))[0] != title:
            problems.append(
                f"{DASHBOARDS}/{name}: panel {title} (id {number}) shows one number, and STOPPED_BY of monitoring_files has no row for it, so nothing "
                "tests that it is blank after its source stops; write the row by hand: its form and the sources whose stop must blank it"
            )
        query, wanted = "\n".join(queries.values()), written.get((name, title), "")
        if query != wanted:
            at = next((place for place, (one, other) in enumerate(zip(query, wanted, strict=False)) if one != other), min(len(query), len(wanted)))
            problems.append(
                f"{DASHBOARDS}/{name}: panel {title} has another query than {QUERIES} holds for it. A person changes that list by hand after reading the "
                f"query, and no command does. From character {at + 1} the panel has '{query[at:][:60]}' and the list has '{wanted[at:][:60]}'"
            )
    for (name, number), (title, _, sources) in STOPPED_BY.items():
        if (name, number) not in numbers:
            problems.append(f"STOPPED_BY of monitoring_files names {name}: {title} (id {number}), which is no panel that shows one number")
        for source in sources:
            if source not in stopped:
                problems.append(f"STOPPED_BY of monitoring_files names the source {source} for {name}: {title}, and no scenario of stops stops it")
    shown = {(name, title) for (name, _), (title, _) in numbers.items()}
    for kind, panels in (
        (f"{QUERIES} holds a query for", written),
        ("NO_SIGN_OF_LIFE of counter_events names", counter_events.NO_SIGN_OF_LIFE),
        ("levels of counter_events builds a query for", counter_events.levels()),
    ):
        for name, title in dict.fromkeys(key[:2] for key in panels):
            if (name, title) not in shown:
                problems.append(f"{kind} {name}: {title}, which is no panel that shows one number")
    return problems


def stop_tests(numbers: Numbers) -> str:
    """The text of the promtool file of the stop test. Each scenario of ``stops`` stops one source and reads every query of every panel of ``numbers``: a
    panel whose row of ``STOPPED_BY`` names the source is blank at the stated second, and every other panel shows. An evaluation counts the series of a
    query: one means that the panel shows a value, and no sample means that it is blank. No stop blanks the scrape targets, so the test compares every
    series of that panel at the first scrape after the stop: each job with 1, and with 0 for a failed scrape. The file loads the records from its own folder."""
    tests = []
    for scenario, source, moves, evaluations in stops():
        series = []
        for job, parts in STOP_SERIES.items():
            ended = moves.get(job)
            series.append({"series": f'up{{job="{job}",instance="a"}}', "values": {FAILS: "1+0x10 0+0x9", ENDS: "1+0x10"}.get(str(ended), "1+0x20")})
            for part, scrape in parts.items():
                series.extend({"series": text, "values": VALUES[kind][ENDS if ended else moves.get(part, LIVES)]} for text, kind in scrape.items())
        reads: list[dict[str, Any]] = []
        for seconds, blanked, shows in evaluations:
            for key, (_, queries) in numbers.items():
                if blanked is None or blanked == (source in STOPPED_BY[key][2]):
                    reads.extend(
                        {
                            "expr": f"count({query.replace(counter_events.INTERVAL, '2m')}) > bool 0",
                            "eval_time": f"{seconds}s",
                            "exp_samples": [{"labels": "{}", "value": 1}] if shows else [],
                        }
                        for query in queries.values()
                    )
        jobs = [{"labels": f'up{{job="{job}",instance="a"}}', "value": int(moves.get(job) != FAILS)} for job in STOP_SERIES]
        reads.extend({"expr": query, "eval_time": f"{LAST + 30}s", "exp_samples": jobs} for query in numbers[("hai_overview.json", 16)][1].values())
        tests.append({"name": scenario, "interval": "30s", "input_series": series, "promql_expr_test": reads})
    document = {"rule_files": [file_name(RECORDS)], "evaluation_interval": counter_events.TIMING[0], "tests": tests}
    return str(yaml.safe_dump(document, sort_keys=False, width=1000000))


def terraform_problems(root: Path, scrape: Any, datasource: Any, provider: Any) -> list[str]:
    """Problems where the files disagree with the Terraform task: ports, mounted folders and the container paths the configuration names."""
    problems: list[str] = []
    text = read_text(root, TERRAFORM, problems)
    if text is None:
        return problems
    ports = {int(port) for port in HOST_PORT.findall(text)}
    for extra in PORT_FILES[1:]:
        more = read_text(root, extra, problems) or ""
        ports |= {int(port) for port in HOST_PORT.findall(more)} | {int(port) for port in PORT_ASSIGN.findall(more)}
    for variable in ("ALERTS_TOPIC_ARN", "AWS_REGION"):
        if f'name = "{variable}"' not in text:
            problems.append(f"{TERRAFORM}: the Grafana container must set {variable}, which {CONTACT} reads")
    for folder in sorted(set(MOUNT_FOLDER.findall(text))):
        if not (root / folder).is_dir():
            problems.append(f"{TERRAFORM} mounts {folder}, which does not exist")
    mounted = dict(CONTAINER_PATH.findall(text))
    folders = dict(VOLUME_FOLDER.findall(text))
    prometheus_path = mounted.get("code_monitoring_prometheus")
    for entry in (scrape or {}).get("rule_files", []):
        if prometheus_path is None or not str(entry).startswith(prometheus_path + "/"):
            problems.append(f"{SCRAPE}: the rule file {entry} is not inside the folder the task mounts for Prometheus")
        elif not (root / folders.get("code_monitoring_prometheus", "monitoring/prometheus") / str(entry)[len(prometheus_path) + 1 :]).is_file():
            problems.append(f"{SCRAPE}: the rule file {entry} does not exist in {folders.get('code_monitoring_prometheus')}")
    for job in (scrape or {}).get("scrape_configs", []):
        if job.get("job_name") in TERRAFORM_JOBS:
            for config in job.get("static_configs", []):
                for target in config.get("targets", []):
                    port = int(str(target).rsplit(":", maxsplit=1)[1])
                    if port not in ports:
                        problems.append(f"{SCRAPE}: job {job['job_name']} scrapes port {port}, which {TERRAFORM} does not publish")
    for source in (datasource or {}).get("datasources", []):
        found = re.search(r":([0-9]+)$", str(source.get("url", "")))
        if found is None or int(found.group(1)) not in ports:
            problems.append(f"{DATASOURCE}: the URL {source.get('url')} does not name a port that {TERRAFORM} publishes")
    dashboards_path = mounted.get("code_monitoring_grafana_dashboards")
    for entry in (provider or {}).get("providers", []):
        if entry.get("options", {}).get("path") != dashboards_path:
            problems.append(
                f"{PROVIDER}: the dashboard path {entry.get('options', {}).get('path')} is not the container path {dashboards_path} that {TERRAFORM} mounts"
            )
    return problems


def polaris_histogram_problems(root: Path, metrics: dict[str, set[str] | None]) -> list[str]:
    """Problems where the Polaris task and the known list disagree about the latency bucket, which Polaris publishes only when the task sets the SLO list."""
    problems: list[str] = []
    text = read_text(root, POLARIS_TERRAFORM, problems)
    if text is None:
        return problems
    found = POLARIS_SETTING_VALUE.search(text)
    listed = POLARIS_BUCKET in metrics
    if found is None and listed:
        problems.append(f"{KNOWN}: lists {POLARIS_BUCKET}, but {POLARIS_TERRAFORM} does not set {POLARIS_SETTING}, so Polaris publishes no such series")
    if found is not None and not listed:
        problems.append(f"{KNOWN}: polaris lacks the bucket {POLARIS_BUCKET}, which the {POLARIS_SETTING} setting in {POLARIS_TERRAFORM} makes Polaris publish")
    if found is not None and not DURATION_LIST.fullmatch(found.group(1)):
        problems.append(f"{POLARIS_TERRAFORM}: {POLARIS_SETTING} is not a list of durations in ms or s that Quarkus reads, for example 10ms,50ms,1s")
    return problems


def queries_of(paths: list[str], root: Path, problems: list[str]) -> dict[str, tuple[str, str]]:
    """The query and the severity of every Grafana rule in ``paths``, by rule title."""
    found: dict[str, tuple[str, str]] = {}
    for path in paths:
        for group in (read_yaml(root, path, problems) or {}).get("groups", []):
            for rule in group.get("rules", []):
                expression = next(
                    (str(step["model"]["expr"]) for step in rule.get("data", []) if isinstance(step.get("model"), dict) and step["model"].get("expr")), ""
                )
                found[str(rule.get("title"))] = (expression, str(rule.get("labels", {}).get("severity")))
    return found


def promtool_problems(root: Path) -> list[str]:
    """Problems where the promtool fixtures and the Grafana rules disagree. Native promtool decides what a query does."""
    problems = scenario_problems(root)
    service = queries_of([SERVICE_RULES], root, problems)
    others = sorted(path.relative_to(root).as_posix() for path in (root / ALERTING).glob("rules_*.yml") if path.relative_to(root).as_posix() != SERVICE_RULES)
    problems.extend(promtool_pair_problems(root, service, tuple(service), PROMTOOL_RULES, PROMTOOL_TESTS, PROMTOOL_SCENARIOS))
    stopped = read_yaml(root, RECORD_TESTS, problems) or {}
    problems.extend(test_file_problems(RECORD_TESTS, stopped, [file_name(RULE_ALERTS)], RECORD_SCENARIOS))
    problems.extend(
        promtool_pair_problems(
            root, queries_of(others, root, problems), RULE_ALERT_TITLES, RULE_ALERTS, RULE_ALERT_TESTS, RULE_ALERT_SCENARIOS, stopped.get("tests") or []
        )
    )
    return problems


def scenario_problems(root: Path) -> list[str]:
    """Problems with the scenarios of every promtool test file. promtool passes a file without a scenario, a scenario without an evaluation and an evaluation
    of an alert that no loaded rule defines, so nothing would judge them."""
    problems: list[str] = []
    alerts = {
        file_name(path): {str(rule.get("alert")) for group in (read_yaml(root, path, []) or {}).get("groups", []) for rule in group.get("rules", [])}
        for path in (PROMTOOL_RULES, RULE_ALERTS)
    }
    for path in sorted((root / PROMTOOL_RULES).parent.rglob("*.y*ml")):
        relative = path.relative_to(root).as_posix()
        if relative in (PROMTOOL_RULES, RULE_ALERTS):
            continue
        document = read_yaml(root, relative, problems) or {}
        defined = set().union(*(alerts.get(file_name(str(entry)), set()) for entry in document.get("rule_files") or []))
        tests = document.get("tests") or []
        if not tests:
            problems.append(f"{relative} holds no scenario, and promtool passes it")
        names = [test.get("name") for test in tests]
        for name in dict.fromkeys(names):
            if not name or names.count(name) > 1:
                problems.append(f"{relative}: a scenario needs a name of its own, not {name}")
        for test in tests:
            evaluations = [test[kind] for kind in ("alert_rule_test", "promql_expr_test") if kind in test]
            if not evaluations or not all(evaluations):
                problems.append(f"{relative}: the scenario {test.get('name')} evaluates nothing, or one of its lists is empty")
            for title in dict.fromkeys(str(evaluation.get("alertname")) for evaluation in test.get("alert_rule_test") or []):
                if title not in defined:
                    problems.append(f"{relative}: {test.get('name')} names the alert {title}, which no rule of its rule files defines")
    return problems


def file_name(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def test_file_problems(cases: str, tests: Any, rules: list[str], scenarios: tuple[str, ...]) -> list[str]:
    """Problems with the header and the required scenarios of one promtool test file. promtool evaluates the records at the interval of the file."""
    problems = [] if tests.get("rule_files") == rules else [f"{cases}: rule_files must name {' and '.join(rules)} only"]
    if tests.get("evaluation_interval") != counter_events.TIMING[0]:
        problems.append(f"{cases}: evaluation_interval must be {counter_events.TIMING[0]}, the interval of the records")
    names = {str(test.get("name")) for test in tests.get("tests") or []}
    return problems + [f"{cases} lacks the scenario {scenario}" for scenario in scenarios if scenario not in names]


def promtool_pair_problems(
    root: Path,
    grafana: dict[str, tuple[str, str]],
    required: tuple[str, ...],
    rules: str,
    cases: str,
    scenarios: tuple[str, ...],
    more: Sequence[dict[str, Any]] = (),
) -> list[str]:
    """Problems of one promtool rule file and its test file. Each rule equals its Grafana rule, and each required rule or scenario exists. ``more`` holds the
    tests of another file on the same rules."""
    problems: list[str] = []
    fixtures = read_yaml(root, rules, problems)
    tests = read_yaml(root, cases, problems)
    if fixtures is None or tests is None:
        return problems
    found: dict[str, tuple[str, str]] = {}
    for group in fixtures.get("groups", []):
        for rule in group.get("rules", []):
            title = str(rule.get("alert"))
            if title in found:
                problems.append(f"{rules}: {title} is defined twice")
            found[title] = (str(rule.get("expr")), str(rule.get("labels", {}).get("severity")))
    for title in required:
        if title not in found:
            problems.append(f"{rules}: {title} has no promtool rule")
    for title, query in found.items():
        if title not in grafana:
            problems.append(f"{rules}: {title} has no Grafana rule")
        elif query != (f"({grafana[title][0]}) > 0", grafana[title][1]):
            problems.append(f"{rules}: the query or severity of {title} differs from the Grafana rule")
    problems.extend(test_file_problems(cases, tests, [f"../prometheus/{file_name(RECORDS)}", file_name(rules)], scenarios))
    wanted = dict.fromkeys([*required, *found])
    fires = dict.fromkeys(wanted, False)
    silent = dict.fromkeys(wanted, False)
    for test in [*(tests.get("tests") or []), *more]:
        for evaluation in test.get("alert_rule_test") or []:
            title = str(evaluation.get("alertname"))
            if title in wanted:
                (fires if evaluation.get("exp_alerts") else silent)[title] = True
    for title in wanted:
        if not fires[title]:
            problems.append(f"{cases}: {title} has no promtool evaluation that fires")
        if not silent[title]:
            problems.append(f"{cases}: {title} has no promtool evaluation that stays silent")
    return problems


def record_problems(root: Path, scrape: dict[str, Any], metrics: dict[str, set[str] | None], jobs: set[str]) -> list[str]:
    """Problems with the records of the counters: Prometheus loads one rule file, the file is the text that ``counter_events`` builds, it holds recording rules
    only, and its interval and the scrapes of its jobs have the times that the rules were built for."""
    problems: list[str] = []
    if scrape.get("rule_files") != [LOADED_RECORDS]:
        problems.append(f"{SCRAPE}: rule_files must name {LOADED_RECORDS} only")
    if scrape.get("alerting"):
        problems.append(f"{SCRAPE}: alerting must not be set, because Grafana evaluates the alert rules")
    for path in sorted((root / SCRAPE).parent.rglob("*.y*ml")):
        relative = path.relative_to(root).as_posix()
        if relative not in (SCRAPE, RECORDS):
            problems.append(f"{relative} must not exist: Prometheus has one rule file, and the alert rules are Grafana-managed ({ALERTING})")
    text, document = read_text(root, RECORDS, problems), read_yaml(root, RECORDS, [])
    if text is None:
        return problems
    if text != counter_events.rule_file():
        problems.append(f"{RECORDS} is not the text that counter_events builds; write it again: python -m scripts.infrastructure.counter_events > {RECORDS}")
    groups = document.get("groups") if isinstance(document, dict) else None
    evaluation, *scrape_times = counter_events.TIMING
    for group in groups or []:
        if group.get("interval") != evaluation:
            problems.append(f"{RECORDS}: the interval of {group.get('name')} is {group.get('interval')}, but the records need {evaluation}")
        for rule in group.get("rules", []):
            if "record" not in rule:
                problems.append(f"{RECORDS} holds the rule {rule.get('alert')}, which is no recording rule; Grafana evaluates every alert rule")
                continue
            problems.extend(expression_problems(f"{RECORDS}: {(rule.get('labels') or {}).get('counter')}", str(rule.get("expr")), metrics, jobs))
    for job in scrape.get("scrape_configs", []):
        times = [job.get(key, (scrape.get("global") or {}).get(key)) for key in ("scrape_interval", "scrape_timeout")]
        if job.get("job_name") in (*counter_events.COUNTERS.values(), counter_events.PUSHED, counter_events.HOST) and times != scrape_times:
            problems.append(
                f"{SCRAPE}: job {job['job_name']} has the scrape interval and timeout {times}, but its counts need {scrape_times}; "
                "the evaluation interval and the timeout may add up to no more than the scrape interval"
            )
    return problems


def check(root: Path = ROOT) -> list[str]:
    """Every problem of the monitoring files under ``root``, as text lines; an empty list means they are valid."""
    problems: list[str] = []
    mapping = read_yaml(root, MAPPING, problems)
    known = read_json(root, KNOWN, problems)
    scrape = read_yaml(root, SCRAPE, problems)
    datasource = read_yaml(root, DATASOURCE, problems)
    provider = read_yaml(root, PROVIDER, problems)
    metrics = with_recorded({**known_metrics(known, problems), **(mapping_metrics(mapping, problems) if mapping is not None else {})})
    problems.extend(catalog_problems(known))
    problems.extend(polaris_histogram_problems(root, metrics))
    problems.extend(promtool_problems(root))
    from scripts import metrics_push

    jobs = {str(job.get("job_name")) for job in (scrape or {}).get("scrape_configs", [])} | set(metrics_push.JOB_PHASES)
    scraped = {str(job.get("job_name")) for job in (scrape or {}).get("scrape_configs", [])}
    for required in REQUIRED_JOBS:
        if scrape is not None and required not in scraped:
            problems.append(f"{SCRAPE} has no scrape job {required}")
    for job in (scrape or {}).get("scrape_configs", []):
        expected = EXPECTED_TARGETS.get(str(job.get("job_name")))
        targets = [str(target) for config in job.get("static_configs", []) for target in config.get("targets", [])]
        if expected is not None and targets != expected:
            problems.append(f"{SCRAPE}: job {job['job_name']} must scrape {', '.join(expected)}, not {targets}")
        wanted_path = EXPECTED_PATHS.get(str(job.get("job_name")))
        if wanted_path is not None and job.get("metrics_path") != wanted_path:
            problems.append(f"{SCRAPE}: job {job['job_name']} must use the path {wanted_path}, not {job.get('metrics_path', '/metrics')}")
        if job.get("job_name") == "redis_exporter" and not any(
            item.get("action") == "drop" and "redis_db_keys" in str(item.get("regex")) for item in job.get("metric_relabel_configs", [])
        ):
            problems.append(f"{SCRAPE}: the job redis_exporter must drop redis_db_keys of the databases that hold no data (0 and 3 to 15)")
        if job.get("job_name") == "pushgateway" and job.get("honor_labels") is not True:
            problems.append(f"{SCRAPE}: the job pushgateway must set honor_labels: true, or the pushed job, phase and outcome labels are renamed")
    datasources = (datasource or {}).get("datasources", [])
    uids = [str(source.get("uid")) for source in datasources]
    if datasource is not None and len(uids) != 1:
        problems.append(f"{DATASOURCE} must provision exactly one data source")
    if scrape is not None:
        problems.extend(record_problems(root, scrape, metrics, jobs))
    contact = read_yaml(root, CONTACT, problems)
    policies = read_yaml(root, POLICIES, problems)
    contact_problems, receivers = contact_point_problems(contact, policies) if contact is not None and policies is not None else ([], set())
    problems.extend(contact_problems)
    problems.extend(template_problems(root, contact) if contact is not None else [])
    if uids:
        problems.extend(alert_problems(root, metrics, jobs, uids[0], receivers, pushed_metrics(known)))
    folder = root / DASHBOARDS
    files = sorted(folder.glob("*.json")) if folder.is_dir() else []
    if not files:
        problems.append(f"{DASHBOARDS} holds no dashboard")
    seen_uids: dict[str, str] = {}
    numbers: Numbers = {}
    for path in files:
        relative = path.relative_to(root).as_posix()
        dashboard = read_json(root, relative, problems)
        numbers |= number_panels(path.name, dashboard)
        if dashboard is not None and uids:
            problems.extend(dashboard_problems(relative, dashboard, uids[0], metrics, jobs))
        uid = str(dashboard.get("uid")) if isinstance(dashboard, dict) else ""
        if uid and uid in seen_uids:
            problems.append(f"{relative}: uid {uid} is used by two dashboards ({seen_uids[uid]} and {relative})")
        seen_uids.setdefault(uid, relative)
    listed = read_yaml(root, QUERIES, problems)
    files_listed = listed.items() if isinstance(listed, dict) else ()
    written = {(str(name), str(title)): str(query) for name, titles in files_listed if isinstance(titles, dict) for title, query in titles.items()}
    problems.extend(stop_problems(numbers, written))
    problems.extend(terraform_problems(root, scrape, datasource, provider))
    return problems


def main(arguments: Sequence[str] | None = None, root: Path = ROOT) -> int:
    """Print every problem and return 1, or print that the files are valid and return 0. With ``--stop-tests`` and a folder outside the repository, also
    write the promtool file of the stop test and the records that it loads into that folder. Nothing is written when the check finds a problem."""
    words = sys.argv[1:] if arguments is None else list(arguments)
    folder = Path(words[1]).resolve() if len(words) == 2 and words[0] == "--stop-tests" else None
    if words and (folder is None or folder.is_relative_to(root.resolve())):
        sys.stderr.write("usage: python -m scripts.infrastructure.monitoring_files [--stop-tests FOLDER], with a folder outside the repository\n")
        return 2
    problems = check(root)
    sys.stdout.write("\n".join(problems or ["The monitoring files are valid."]) + "\n")
    if folder is not None and not problems:
        numbers: Numbers = {}
        for path in sorted((root / DASHBOARDS).glob("*.json")):
            numbers |= number_panels(path.name, json.loads(path.read_text(encoding="utf-8")))
        folder.mkdir(parents=True, exist_ok=True)
        (folder / file_name(RECORDS)).write_text(counter_events.rule_file(), encoding="utf-8")
        (folder / STOP_TESTS).write_text(stop_tests(numbers), encoding="utf-8")
        sys.stdout.write(f"{folder / STOP_TESTS}\n")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
