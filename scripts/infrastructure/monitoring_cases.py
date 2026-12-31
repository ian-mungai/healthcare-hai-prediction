"""Cases for the monitoring file check: the committed files pass, and each planted defect in a copy of them is reported with its own message.

Every case copies the tracked monitoring folder and the Terraform file that mounts it into a scratch tree, changes one thing and runs the real check.
A case returns named checks. No Docker, AWS or network is used.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import tempfile
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.infrastructure import counter_events, monitoring_files, promql_subset
from scripts.infrastructure.host_state_exporter_cases import CASES as EXPORTER_CASES
from scripts.infrastructure.host_state_policy_cases import CASES as HOST_POLICY_CASES
from scripts.infrastructure.job_identity_cases import CASES as JOB_IDENTITY_CASES
from scripts.infrastructure.layer_publish_cases import CASES as PUBLISH_CASES
from scripts.infrastructure.metrics_push_cases import CASES as PUSH_CASES
from scripts.infrastructure.monitoring_gap_cases import CASES as GAP_CASES
from scripts.infrastructure.monitoring_panel_cases import CASES as PANEL_CASES
from scripts.infrastructure.postgres_activity_cases import CASES as POSTGRES_CASES
from scripts.infrastructure.postgres_metric_cases import CASES as PG_METRIC_CASES
from scripts.infrastructure.probe_service_cases import CASES as PROBE_CASES
from scripts.infrastructure.publisher_metrics_cases import CASES as PUBLISHER_CASES
from scripts.infrastructure.redis_acl_cases import CASES as REDIS_CASES
from scripts.infrastructure.spark_progress_cases import CASES as SPARK_CASES

REPO_ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = "monitoring/grafana/dashboards/hai_overview.json"
RECORDS = "monitoring/prometheus/counter_events.yml"
ALERTING = "monitoring/grafana/provisioning/alerting"
RULES_AIRFLOW = f"{ALERTING}/rules_airflow.yml"
RULES_API = f"{ALERTING}/rules_api.yml"
RULES_HOST = f"{ALERTING}/rules_host.yml"
RULES_SERVICES = f"{ALERTING}/rules_services.yml"
GRAFANA_DASHBOARD = "monitoring/grafana/dashboards/hai_grafana.json"
CONTACT = f"{ALERTING}/contact_points.yml"
POLICIES = f"{ALERTING}/policies.yml"
RULES_JOBS = f"{ALERTING}/rules_jobs.yml"
RULES_SPARK = f"{ALERTING}/rules_spark.yml"
KNOWN = "monitoring/known_metrics.json"
SCRAPE = "monitoring/prometheus/prometheus.yml"
MAPPING = "monitoring/statsd/mapping.yml"
DATASOURCE = "monitoring/grafana/provisioning/datasources/prometheus.yml"
TERRAFORM = "infra/services/monitoring.tf"
TEMPLATES = f"{ALERTING}/templates.yml"
Plant = Callable[[Path], object]


def scratch_copy(root: Path, destination: Path) -> Path:
    """A copy of the monitoring folder and its Terraform file below ``destination``."""
    shutil.copytree(root / "monitoring", destination / "monitoring")
    (destination / "infra/services").mkdir(parents=True)
    for relative in (TERRAFORM, "infra/services/polaris.tf", "infra/services/openmetadata.tf"):
        shutil.copy2(root / relative, destination / relative)
    return destination


def edit(tree: Path, relative: str, old: str, new: str) -> None:
    """Replace ``old`` with ``new`` in one file; refuse a plant that changed nothing, so a case cannot pass for the wrong reason."""
    path = tree / relative
    text = path.read_text(encoding="utf-8")
    if old not in text:
        raise AssertionError(f"the plant text is not in {relative}")
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


def rewrite_query(tree: Path, relative: str, title: str, query: str) -> None:
    """Give one rule another query; refuse a plant that changed nothing."""
    path = tree / relative
    document = monitoring_files.yaml.safe_load(path.read_text(encoding="utf-8"))
    model = next(rule["data"][0]["model"] for group in document["groups"] for rule in group["rules"] if rule["title"] == title)
    if model["expr"] == query:
        raise AssertionError(f"the plant is already the query of {title}")
    model["expr"] = query
    path.write_text(monitoring_files.yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def change_panel(tree: Path, name: str, title: str, change: Callable[[dict[str, Any]], object]) -> None:
    """Change the panel with this title in one dashboard of the scratch tree, at any depth; refuse a plant that changed nothing."""
    path = tree / monitoring_files.DASHBOARDS / name
    document = json.loads(path.read_text(encoding="utf-8"))
    before = json.dumps(document)
    change(next(panel for _, panel in monitoring_files.panels_of(document) if panel.get("title") == title))
    if json.dumps(document) == before:
        raise AssertionError(f"the plant changed nothing in {name}")
    path.write_text(json.dumps(document), encoding="utf-8")


def planted_problems(root: Path, plant: Plant) -> list[str]:
    """The problems that the check reports for a scratch copy with one planted defect."""
    with tempfile.TemporaryDirectory(prefix="monitoring_case_") as scratch:
        planted = scratch_copy(root, Path(scratch) / "planted")
        plant(planted)
        return monitoring_files.check(planted)


def reported(root: Path, plant: Plant, expected: str) -> dict[str, bool]:
    """Plant one defect in a scratch copy: the check must report a problem with ``expected`` in it, and the unplanted copy must still pass."""
    with tempfile.TemporaryDirectory(prefix="monitoring_case_") as scratch:
        clean = scratch_copy(root, Path(scratch) / "clean")
        planted = scratch_copy(root, Path(scratch) / "planted")
        plant(planted)
        problems = monitoring_files.check(planted)
        return {
            "the unplanted copy passes": monitoring_files.check(clean) == [],
            f"the planted copy reports: {expected}": any(expected in problem for problem in problems),
        }


def committed_files_pass(root: Path) -> dict[str, bool]:
    """The tracked files satisfy every rule."""
    return {"the tracked monitoring files have no problem": monitoring_files.check(root) == []}


def dashboard_metric_typo(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, DASHBOARD, "airflow_dagrun_duration_seconds_count", "airflow_dagrun_duration_secs_count"),
        "airflow_dagrun_duration_secs_count is not a recorded counter",
    )


def alert_metric_no_one_emits(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_AIRFLOW, "max(airflow_dag_processing_import_errors ", "max(airflow_dag_import_failures "),
        "airflow_dag_import_failures",
    )


def dashboard_label_not_on_metric(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, DASHBOARD, 'fold=\\"events\\",state=\\"success\\"', 'fold=\\"events\\",status=\\"success\\"'),
        "label status",
    )


def api_metric_missing_from_the_contract(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, "monitoring/known_metrics.json", '"hai_api_requests_total"', '"hai_api_request_count"'), "hai_api_requests_total"
    )


def dashboard_is_not_json(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, DASHBOARD, '"title": "HAI overview",', '"title": "HAI overview" "x",'), "hai_overview.json is not valid JSON")


def dashboard_uses_an_unprovisioned_datasource(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        path = tree / DASHBOARD
        path.write_text(path.read_text(encoding="utf-8").replace('"uid": "hai_prometheus"', '"uid": "other_source"'), encoding="utf-8")

    return reported(root, plant, "other_source")


def dashboard_lacks_the_api_row(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        path = tree / DASHBOARD
        document = json.loads(path.read_text(encoding="utf-8"))
        document["panels"] = [panel for panel in document["panels"] if panel["type"] != "row" or panel["title"] != "API"]
        path.write_text(json.dumps(document), encoding="utf-8")

    return reported(root, plant, "row API")


def panel_without_an_expression(root: Path) -> dict[str, bool]:
    plant = partial(change_panel, name="hai_overview.json", title="DAG files that fail to import", change=lambda panel: panel["targets"][0].update(expr=""))
    return reported(root, plant, "has no expression")


def alert_without_summary(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_AIRFLOW, "summary: The Airflow scheduler sent no heartbeat for 10 minutes.", "description: x"),
        "AirflowSchedulerSilent has no summary",
    )


def duplicate_alert_name(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, RULES_AIRFLOW, "title: AirflowTaskFailed", "title: AirflowDagRunFailed"), "AirflowDagRunFailed is defined twice"
    )


def duplicate_alert_uid(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, RULES_AIRFLOW, "uid: airflow_task_failed", "uid: airflow_dag_run_failed"), "uid airflow_dag_run_failed is used twice"
    )


def alert_for_a_job_nobody_scrapes(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "job_name: statsd_exporter", "job_name: statsd"), "statsd_exporter")


LOADED = "  - /etc/prometheus/counter_events.yml\n"
ONE_RULE_FILE = "rule_files must name /etc/prometheus/counter_events.yml only"


def prometheus_has_a_second_rule_file(root: Path) -> dict[str, bool]:
    other = "monitoring/prometheus/alerts.yml"
    checks = reported(root, lambda tree: (tree / other).write_text("groups: []\n", encoding="utf-8"), f"{other} must not exist")
    for name, new in (("a second file", f"{LOADED}  - /etc/prometheus/alerts.yml\n"), ("a pattern", LOADED.replace("counter_events", "*"))):
        plant = partial(edit, relative=SCRAPE, old=LOADED, new=new)
        checks |= {f"{name}: {text}": ok for text, ok in reported(root, plant, ONE_RULE_FILE).items()}
    return checks


def prometheus_does_not_load_the_records(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, f"rule_files:\n{LOADED}", ""), ONE_RULE_FILE)


def prometheus_evaluates_an_alert_rule(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        with (tree / RECORDS).open("a", encoding="utf-8") as text:
            text.write("  - alert: TargetDown\n    expr: 'up == 0'\n")

    return reported(root, plant, "holds the rule TargetDown, which is no recording rule")


def prometheus_sends_alerts(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "scrape_configs:", "alerting: {alertmanagers: []}\n\nscrape_configs:"), "alerting must not be set")


def record_rules_differ_from_the_built_text(root: Path) -> dict[str, bool]:
    """One changed character of the file is a problem, also in a query that is still valid."""
    not_built = f"{RECORDS} is not the text that counter_events builds"
    checks: dict[str, bool] = {}
    for name, old, new in (("another memory", "[1d]", "[5m]"), ("another record", "record: hai:counter:fold", "record: hai:counter:folds")):
        plant = partial(edit, relative=RECORDS, old=old, new=new)
        checks |= {f"{name}: {text}": ok for text, ok in reported(root, plant, not_built).items()}
    return checks


def record_times_differ_from_the_scrapes(root: Path) -> dict[str, bool]:
    """The records hold for one evaluation interval, scrape interval and scrape timeout, so a change of one in the configuration is a problem."""
    evaluation, interval, timeout = (int(text.removesuffix("s")) for text in counter_events.TIMING)
    checks = {"each answered scrape is the newest one at an evaluation": evaluation + timeout <= interval}
    job, pushed = "  - job_name: statsd_exporter\n", "  - job_name: pushgateway\n"
    plants = (
        ("the evaluation interval", RECORDS, "interval: 15s", "interval: 30s", "but the records need 15s"),
        ("the scrape interval of every job", SCRAPE, "scrape_interval: 30s", "scrape_interval: 20s", "job grafana has the scrape interval and timeout"),
        ("the scrape timeout of every job", SCRAPE, "scrape_timeout: 10s", "scrape_timeout: 20s", "job polaris has the scrape interval and timeout"),
        ("the scrape interval of one job", SCRAPE, job, f"{job}    scrape_interval: 15s\n", "job statsd_exporter has the scrape interval and timeout"),
        ("the scrape interval of the pushed runs", SCRAPE, pushed, f"{pushed}    scrape_interval: 1m\n", "job pushgateway has the scrape interval and timeout"),
        ("the scrape timeout of one job", SCRAPE, job, f"{job}    scrape_timeout: 25s\n", "job statsd_exporter has the scrape interval and timeout"),
    )
    for name, relative, old, new, expected in plants:
        plant = partial(edit, relative=relative, old=old, new=new)
        checks |= {f"{name}: {text}": ok for text, ok in reported(root, plant, expected).items()}
    return checks


def scrape_port_differs_from_terraform(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "127.0.0.1:9102", "127.0.0.1:9103"), "9103")


def datasource_port_differs_from_terraform(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, DATASOURCE, "http://127.0.0.1:9090", "http://127.0.0.1:9099"), "9099")


def mapping_without_the_drop_rule(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, MAPPING, "action: drop", "action: map"), "drop")


def mapping_uses_a_missing_wildcard(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, MAPPING, 'dag_id: "$1"\n      state: "success"', 'dag_id: "$2"\n      state: "success"'), "$2")


def counter_without_total_suffix(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, MAPPING, "airflow_scheduler_heartbeat_total", "airflow_scheduler_heartbeat"), "airflow_scheduler_heartbeat")


def mapping_is_not_yaml(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, MAPPING, "mappings:", "mappings: ["), "mapping.yml is not valid YAML")


def mounted_folder_missing(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: shutil.rmtree(tree / "monitoring/statsd"), "monitoring/statsd")


def scrape_job_without_targets(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, 'targets: ["127.0.0.1:9102"]', "targets: []"), "job statsd_exporter must scrape 127.0.0.1:9102")


def scrape_job_with_another_target(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, SCRAPE, 'targets: ["127.0.0.1:8000"]', 'targets: ["127.0.0.1:8001"]'), "job hai_api must scrape 127.0.0.1:8000"
    )


def scheduler_alert_misses_a_silent_start(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_AIRFLOW, " or absent(airflow_scheduler_heartbeat_total)", ""),
        "AirflowSchedulerSilent must also fire when no heartbeat series exists",
    )


def rule_label_not_on_metric(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(
            tree, RULES_AIRFLOW, 'airflow_task_instance_finished_total",fold="events",state=', 'airflow_task_instance_finished_total",fold="events",status='
        ),
        "label status",
    )


def rule_keeps_the_scrape_job(root: Path) -> dict[str, bool]:
    """A rule on an exporter's metric that keeps the scrape labels names the exporter in the email, not the failed source."""
    old = "'host_state_exporter_source_up == bool 0'"
    return reported(root, lambda tree: edit(tree, RULES_HOST, "'max by (source) (host_state_exporter_source_up == bool 0)'", old), "keeps the label job")


NOT_BUILT = "is not the query that counter_events builds"
OUTSIDE = "outside counter_events"


def rule_misses_the_first_event_of_a_mapped_counter(root: Path) -> dict[str, bool]:
    failed = 'airflow_task_instance_finished_total{state="failed"}'
    old = f"sum by (dag_id, task_id) (increase({failed}[1h])) > bool 0"
    return reported(root, lambda tree: rewrite_query(tree, RULES_AIRFLOW, "AirflowTaskFailed", old), NOT_BUILT)


def rule_misses_the_first_event_of_a_mapped_timer(root: Path) -> dict[str, bool]:
    failed = 'airflow_dagrun_duration_seconds_count{state="failed"}'
    old = f"sum by (dag_id) (increase({failed}[1h])) > bool 0"
    return reported(root, lambda tree: rewrite_query(tree, RULES_AIRFLOW, "AirflowDagRunFailed", old), NOT_BUILT)


def rule_reads_the_silence_of_a_counter_beside_its_increase(root: Path) -> dict[str, bool]:
    """Only the rule on the silence of a counter has no first event to miss. A term that reads ``absent`` and adds nothing does not make it one."""
    failed = 'airflow_task_instance_finished_total{state="failed"}'
    old = f"sum by (dag_id, task_id) (increase({failed}[1h])) > bool 0 or absent(airflow_task_instance_finished_total) * 0"
    return reported(root, lambda tree: rewrite_query(tree, RULES_AIRFLOW, "AirflowTaskFailed", old), NOT_BUILT)


NO_REVIEWED_SHAPE = "has none of the reviewed shapes"
EXIT_CODE = "hai_bootstrap_task_last_exit_code"
FINISHED = "hai_job_finish_timestamp_seconds"


def refused_queries(root: Path, relative: str, queries: tuple[tuple[str, str], ...]) -> dict[str, bool]:
    """Plant each query in its rule: the check must refuse it and name the rule."""
    checks: dict[str, bool] = {}
    for title, query in queries:
        plant = partial(rewrite_query, relative=relative, title=title, query=query)
        checks |= {f"{query}: {name}": ok for name, ok in reported(root, plant, f"{title}: the query {NO_REVIEWED_SHAPE}").items()}
    return checks


def rule_hides_one_failed_instance(root: Path) -> dict[str, bool]:
    queries = (
        ("BootstrapTaskFailed", f"max by (task) ({EXIT_CODE}) != bool 0"),
        ("BootstrapTaskFailed", f"max by (task) ({EXIT_CODE} >= -1) != bool 0"),
        ("BootstrapTaskFailed", f"max by (task) ({EXIT_CODE} != 0)"),
        ("BootstrapTaskFailed", f"min by (task) ({EXIT_CODE} != bool 0)"),
        ("BootstrapTaskFailed", f"max by (task) ({EXIT_CODE} == bool 0) == bool 0"),
        ("BootstrapTaskFailed", f'max by (task) ({EXIT_CODE}{{instance="127.0.0.1:9103"}} != bool 0)'),
        ("DataDiskLow", 'max(hai_host_disk_free_bytes{volume="data"}) / max(hai_host_disk_total_bytes{volume="data"}) < bool 0.10'),
        ("ServiceTasksRestarting", 'sum by (service) (hai_service_tasks_stopped_recent{stop_code!="UserInitiated"}) > bool 2'),
    )
    return refused_queries(root, RULES_SERVICES, queries)


def rule_joins_two_copies_of_a_task(root: Path) -> dict[str, bool]:
    """A set operation or a matching that drops the instance lets a healthy copy remove the failed one before the maximum."""
    failed, healthy = f"({EXIT_CODE} != bool 0)", f"({EXIT_CODE} == 0)"
    queries = (
        f"max by (task) ({failed} unless on (task) {healthy})",
        f"max by (task) ({failed} unless ignoring (instance) {healthy})",
        f"max by (task) ({failed} and on (task) ({EXIT_CODE} > 0))",
        f"max by (task) (({EXIT_CODE} == bool 1) or on (task) {failed})",
        f"max by (task) ({failed} * on (task) group_left () max by (task) {failed})",
        f"{failed} unless on (task) {healthy}",
    )
    return refused_queries(root, RULES_SERVICES, tuple(("BootstrapTaskFailed", query) for query in queries))


def rule_joins_two_copies_of_a_pushed_result(root: Path) -> dict[str, bool]:
    """The copies of a pushed metric are the jobs, so the same rule holds for them."""
    reload = "hai_online_reload_result"
    queries = (
        ("OnlineReloadFailed", f'max by (feature_set) ({reload}{{result="failed"}}) == bool 0'),
        ("OnlineReloadFailed", f'min by (feature_set) ({reload}{{result="failed"}}) > bool 0'),
        ("OnlineReloadFailed", f'max by (feature_set) ({reload}{{result="failed"}} unless on (feature_set) {reload}{{result="loaded"}}) > bool 0'),
        ("JobFailed", f'max by (job) ({FINISHED}{{outcome="failed"}}) > bool on (job) max by (job) ({FINISHED}{{outcome="succeeded"}})'),
    )
    return refused_queries(root, RULES_JOBS, queries)


def rule_judges_the_copies_in_another_step(root: Path) -> dict[str, bool]:
    """The steps after the query judge each series alone. A step that reads all the series together lets one copy hide another."""

    def classic(tree: Path) -> None:
        path = tree / RULES_SERVICES
        document = monitoring_files.yaml.safe_load(path.read_text(encoding="utf-8"))
        rule = next(rule for group in document["groups"] for rule in group["rules"] if rule["title"] == "BootstrapTaskFailed")
        condition = {"evaluator": {"params": [0.9], "type": "gt"}, "query": {"params": ["A"]}, "reducer": {"type": "avg"}}
        rule["data"][2]["model"] = {"refId": "C", "type": "classic_conditions", "expression": "B", "conditions": [condition]}
        path.write_text(monitoring_files.yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

    return reported(root, classic, "BootstrapTaskFailed: the steps after the query are not the reviewed ones")


def rule_counts_events_outside_the_module(root: Path) -> dict[str, bool]:
    """A new rule may not take an increase of a counter, also in a shape that another rule has."""
    checks: dict[str, bool] = {}
    for query in (
        'max(increase(hai_api_requests_total{status=~"5.."}[1h]) > bool 0)',
        "max(sum by (instance) (rate(hai_api_feature_refusals_total[5m])) > bool 0)",
        "max(changes(process_start_time_seconds[1h]) > bool 0)",
        "max(resets (hai_api_requests_total[1h]) > bool 0)",
        "max(delta(hai_api_requests_total[1h]) > bool 0)",
        "max(rate(hai_api_request_duration_seconds_bucket[1h]) > bool 0)",
        'max(hai:counter:fold{counter="hai_api_requests_total",fold="events"} > bool 0)',
        'max(sum_over_time(hai:counter:fold{counter="hai_api_requests_total"}[1h]) > bool 0)',
    ):
        plant = partial(rewrite_query, relative=RULES_SERVICES, title="BootstrapTaskFailed", query=query)
        checks |= {f"{query}: {name}": ok for name, ok in reported(root, plant, f"BootstrapTaskFailed reads a counter {OUTSIDE}").items()}
    return checks


def every_stock_query_is_tracked(root: Path) -> dict[str, bool]:
    """The list of queries that may keep ``rate`` holds tracked queries and no other."""
    paths = [path.relative_to(root).as_posix() for path in (root / ALERTING).glob("rules_*.yml")]
    tracked = {query for query, _ in monitoring_files.queries_of(paths, root, []).values()}
    for path in (root / monitoring_files.DASHBOARDS).glob("*.json"):
        panels = monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8")))
        tracked |= {str(target.get("expr")) for _, panel in panels for target in panel.get("targets", [])}
    return {query: query in tracked and bool(reason.strip()) for query, reason in counter_events.STOCK.items()}


def scheduler_rule_takes_another_window(root: Path) -> dict[str, bool]:
    """A shape that holds for one metric names it, so a change of that rule is judged again."""
    other = "(sum(increase(airflow_scheduler_heartbeat_total[20m])) == bool 0) or absent(airflow_scheduler_heartbeat_total)"
    return refused_queries(root, RULES_AIRFLOW, (("AirflowSchedulerSilent", other),))


def every_reviewed_shape_is_the_shape_of_a_rule(root: Path) -> dict[str, bool]:
    """The list holds the shapes of the present rules and no other."""
    paths = [path.relative_to(root).as_posix() for path in (root / ALERTING).glob("rules_*.yml")]
    queries = [query for query, _ in monitoring_files.queries_of(paths, root, []).values()]
    pushed = monitoring_files.pushed_metrics(json.loads((root / KNOWN).read_text(encoding="utf-8")))
    return {shape: any(promql_subset.has_shape(query, shape, pushed) for query in queries) for shape in monitoring_files.REVIEWED_SHAPES}


WRITTEN = "from the form of its row of STOPPED_BY"
# The number of texts that panel_descriptions_say_how_old_a_value_can_be reads in the panel descriptions.
PANEL_TEXTS = 60
FAILED_NOTICES = 'hai:counter:fold{counter=\\"grafana_alerting_notifications_failed_total\\",fold=\\"'
RECORDED_NOW = f' and on () (time() - {FAILED_NOTICES}at\\"}} <= {counter_events.FRESH})'


def planted_panels(root: Path, relative: str, plants: tuple[tuple[str, str, str], ...]) -> dict[str, bool]:
    """Plant each named change of a dashboard: the check must report the panel."""
    checks: dict[str, bool] = {}
    for name, old, new in plants:
        plant = partial(edit, relative=relative, old=old, new=new)
        checks |= {f"{name}: {text}": ok for text, ok in reported(root, plant, NOT_BUILT).items()}
    return checks


def panel_shows_a_value_while_the_scrape_is_down(root: Path) -> dict[str, bool]:
    plants = (
        ("no gate", RECORDED_NOW, ""),
        ("the gate of another counter", RECORDED_NOW, RECORDED_NOW.replace("notifications_failed", "notifications")),
        ("a row of any age", RECORDED_NOW, f' and on () max({FAILED_NOTICES}at\\"}})'),
        ("the gate of the scrape alone", RECORDED_NOW, ' and on () (max(up{job=\\"grafana\\"}) == 1)'),
    )
    return planted_panels(root, GRAFANA_DASHBOARD, plants)


def panel_adds_an_unnamed_zero_line(root: Path) -> dict[str, bool]:
    return planted_panels(root, GRAFANA_DASHBOARD, (("a zero beside the groups", "or on () vector(0)", "or vector(0)"),))


def panel_shows_zero_after_the_first_event_of_a_counter(root: Path) -> dict[str, bool]:
    """A rate alone reads a new or a restarted counter as nothing happened. A sum of other rows adds counts and times to the events."""
    events = f'sum_over_time({FAILED_NOTICES}events\\"}}[$__rate_interval])'
    raw = 'increase(grafana_alerting_notifications_failed_total{job=\\"grafana\\"}[$__rate_interval])'
    plants = (
        ("a rate alone", events, raw),
        ("the events of another counter", events, events.replace("_failed", "")),
        ("the rows of every kind", events, events.replace(',fold=\\"events\\"', "")),
    )
    return planted_panels(root, GRAFANA_DASHBOARD, plants)


def new_panel_adds_counters_without_a_judgment(root: Path) -> dict[str, bool]:
    """A panel outside the tables of ``counter_events`` may not take a rate of a counter, read its records or fill a missing series with zero."""
    checks: dict[str, bool] = {}
    for query in (
        'sum(rate(hai_api_requests_total{status=~"5.."}[5m]))',
        "sum by (status) (rate(hai_api_requests_total[5m]))",
        "sum(increase(hai_launch_refusals_total[24h]))",
        "sum by (method) (rate(hai_api_requests_total[5m]))",
        "irate(hai_api_requests_total[5m])",
        'sum(rate(hai_api_request_duration_seconds_bucket{le="+Inf"}[5m]))',
        "sum(rate(hai_api_request_duration_seconds_sum[5m]))",
        'sum(sum_over_time(hai:counter:fold{counter="hai_api_requests_total",fold="events"}[5m]))',
        "sum(up) or vector(0)",
    ):

        def plant(tree: Path, query: str = query) -> None:
            change_panel(tree, "hai_overview.json", "API requests per second, by route", lambda panel: panel["targets"][0].update(expr=query))

        checks |= {f"{query}: {name}": ok for name, ok in reported(root, plant, OUTSIDE).items()}
    return checks


def stat_shows_an_old_value(root: Path) -> dict[str, bool]:
    """A panel that shows one number keeps its last value for the time range of the dashboard after its scrape stops when its query is a range, so the
    written form of such a panel has one instant query."""
    checks: dict[str, bool] = {}
    ranged: dict[str, bool | None] = {"instant": False, "range": True}
    plants: tuple[tuple[str, str, dict[str, bool | None]], ...] = (
        ("hai_mlflow.json", "Server error ratio (5xx)", ranged),
        ("hai_mlflow.json", "Latency, 95th percentile", {"instant": None}),
        ("hai_openmetadata.json", "OpenMetadata healthy", ranged),
        ("hai_overview.json", "Scrape targets up", {"range": True}),
        ("hai_services.json", "OpenSearch cluster status", {"range": None}),
        ("hai_feature_store.json", "Result of the reload at host start, by feature set", ranged),
    )
    for name, title, change in plants:

        def plant(tree: Path, name: str = name, title: str = title, change: dict[str, bool | None] = change, second: bool = False) -> None:
            def queries(panel: dict[str, Any]) -> None:
                targets = panel["targets"]
                targets[:] = [*targets, {**targets[0], "refId": "Z", **change}] if second else [{**targets[0], **change}]

            change_panel(tree, name, title, queries)

        expected = f"panel {title} differs in targets {WRITTEN}"
        for kind, planted in (("its query", plant), ("a second query", partial(plant, second=True))):
            checks |= {f"{title}, {kind} with {change}: {text}": ok for text, ok in reported(root, planted, expected).items()}
    return checks


def panel_descriptions_say_how_old_a_value_can_be(root: Path) -> dict[str, bool]:
    """A panel on the records and a panel that shows one number say when they are blank. A panel with a window of hours names the hours that an old value can
    show. A number of Airflow names the heartbeat, a number of the host state exporter names a failed read and the age of its last good read, the number of
    the DAG processor names how long a hung one counts as running, and a panel of ``NO_SIGN_OF_LIFE`` says that nothing proves its source."""
    hung = f"{counter_events.HUNG} seconds at most and {counter_events.HUNG_AT_START} for one that hangs while it starts"
    built, checks = counter_events.targets() | counter_events.levels(), {}
    for path in sorted((root / monitoring_files.DASHBOARDS).glob("*.json")):
        for _, panel in monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8"))):
            text, title = str(panel.get("description")), str(panel.get("title"))
            for target in panel.get("targets", []):
                query = built.get((path.name, title, str(target.get("refId"))), "")
                if "up{job=" in query or counter_events.RECORD in query:
                    checks[f"{path.name}: {title} says when it is blank"] = "blank while the scrape fails" in text
                if counter_events.BEATS in query:
                    checks[f"{path.name}: {title} names the heartbeat"] = "no heartbeat for two minutes" in text
                if "hai_service_tasks_running" in query:
                    checks[f"{path.name}: {title} names the limit of a hung DAG processor"] = "no running task of the DAG processor" in text and hung in text
                elif "last_success_timestamp" in query:
                    checks[f"{path.name}: {title} names a failed read and the age of the last good read"] = (
                        "after a read of the exporter that failed until the next read succeeds" in text
                        and f"succeeded is older than {counter_events.READ_FRESH} seconds" in text
                    )
                if (path.name, title) in counter_events.NO_SIGN_OF_LIFE:
                    checks[f"{path.name}: {title} says that nothing proves its source"] = counter_events.UNPROVEN in text
                if target["expr"] in counter_events.STOCK and "[6h]" in target["expr"]:
                    checks[f"{path.name}: {title} names its six hours"] = "up to six hours after the scrape fails" in text
    limits = (counter_events.FRESH, counter_events.BEAT_SECONDS, counter_events.READ_FRESH)
    return checks | {"every panel was read": len(checks) == PANEL_TEXTS, "the limits are the ones that the descriptions name": limits == (70, 120, 280)}


GRAFANA_NAME, SCHEDULED, OVERVIEW_NAME, TARGETS_UP = "hai_grafana.json", "Alert rules scheduled", "hai_overview.json", "Scrape targets up"
UNPROVEN_NUMBER = 'grafana_alerting_schedule_alert_rules{job="grafana"}'
NO_BUILT_QUERY = "shows one number, and counter_events builds no query for it"
NEW_NUMBER = "Rules now"


def expected_problems(root: Path, plants: dict[str, tuple[Plant, str]]) -> dict[str, bool]:
    """Plant each named defect in a scratch copy: the check must report a problem with the wanted text in it. The tracked files must pass."""
    checks = {"the tracked files pass": monitoring_files.check(root) == []}
    for name, (plant, expected) in plants.items():
        checks[f"{name}: the check reports: {expected}"] = any(expected in problem for problem in planted_problems(root, plant))
    return checks


def collapse(tree: Path, name: str, title: str, twice: bool = False) -> None:
    """Fold the row of one panel, as Grafana saves a collapsed row: its panels lie inside the row and no longer in the list of the dashboard. With ``twice``,
    they lie one row deeper."""
    path = tree / monitoring_files.DASHBOARDS / name
    document = json.loads(path.read_text(encoding="utf-8"))
    panels = document["panels"]
    at = next(index for index, panel in enumerate(panels) if panel.get("title") == title)
    first = max(index for index in range(at) if panels[index]["type"] == monitoring_files.ROW)
    last = next((index for index in range(at, len(panels)) if panels[index]["type"] == monitoring_files.ROW), len(panels))
    inside = panels[first + 1 : last]
    panels[first] |= {"collapsed": True, "panels": [{"id": 9001, "type": monitoring_files.ROW, "title": "Inner", "panels": inside}] if twice else inside}
    del panels[first + 1 : last]
    path.write_text(json.dumps(document), encoding="utf-8")


def add_number_panel(tree: Path, kind: str, query: str | None, **more: object) -> None:
    """Put a new panel of one kind with one query after an existing panel that shows one number. Without a query, it keeps the query of that panel."""
    path = tree / monitoring_files.DASHBOARDS / GRAFANA_NAME
    document = json.loads(path.read_text(encoding="utf-8"))
    panels = document["panels"]
    at = next(index for index, panel in enumerate(panels) if panel.get("title") == SCHEDULED)
    new = json.loads(json.dumps(panels[at])) | {"id": 9000, "title": NEW_NUMBER, "type": kind} | more
    new["targets"][0]["expr"] = query or new["targets"][0]["expr"]
    panels.insert(at + 1, new)
    path.write_text(json.dumps(document), encoding="utf-8")


def number_panel_in_a_collapsed_row_is_checked(root: Path) -> dict[str, bool]:
    """Grafana keeps the panels of a collapsed row inside the row. The check reads them at every depth like the panels of an open row, and it refuses the
    row, which hides the number until a reader opens it. Each plant changes the panel first and folds its row afterwards, so the plant does not need the
    walker that it tests."""
    changes: dict[str, tuple[Callable[[dict[str, Any]], object], str]] = {
        "no other defect": (lambda panel: panel.update(description="Folded."), f"row Alert rule evaluation {CLOSED_ROW}"),
        "a range query": (lambda panel: panel["targets"][0].update(instant=False, range=True), f"panel {SCHEDULED} differs in targets {WRITTEN}"),
        "a query without the proof of life": (lambda panel: panel["targets"][0].update(expr=UNPROVEN_NUMBER), f"panel {SCHEDULED} {NOT_BUILT}"),
        "a metric that no one emits": (lambda panel: panel["targets"][0].update(expr="grafana_alerting_no_such_gauge"), "grafana_alerting_no_such_gauge"),
        "an id that another panel has": (lambda panel: panel.update(id=2), "panel id 2 is used twice"),
    }
    plants: dict[str, tuple[Plant, str]] = {}
    for depth, twice in (("in a collapsed row", False), ("two rows deep", True)):
        fold = partial(collapse, name=GRAFANA_NAME, title=SCHEDULED, twice=twice)
        for name, (change, expected) in changes.items():

            def plant(tree: Path, fold: Plant = fold, change: Callable[[dict[str, Any]], object] = change) -> None:
                change_panel(tree, GRAFANA_NAME, SCHEDULED, change)
                fold(tree)

            plants[f"{name} {depth}"] = (plant, expected)
    return expected_problems(root, plants)


def new_number_panel_without_a_built_query_is_reported(root: Path) -> dict[str, bool]:
    """A new panel that shows one number has no query of ``counter_events``, so nothing proves that it is blank after its source stops. The check names it,
    also when it copies the query of another panel. A stat is the only kind that may show one number: the check does not know the other kinds."""
    plants: dict[str, tuple[Plant, str]] = {}
    for kind in ("stat", "gauge", "bargauge", "table"):
        expected = f"panel {NEW_NUMBER} {NO_BUILT_QUERY}" if kind == "stat" else f"panel {NEW_NUMBER} has the type {kind}, which the check does not know"
        for name, query in (
            ("without a proof of life", UNPROVEN_NUMBER),
            ("with the query of another panel", counter_events.levels()[(GRAFANA_NAME, SCHEDULED, "A")]),
        ):
            plants[f"a new {kind} {name}"] = (partial(add_number_panel, kind=kind, query=query), expected)
    return expected_problems(root, plants)


def number_panel_loses_its_proof_of_life(root: Path) -> dict[str, bool]:
    """Each proof of life is a part of the built query of a panel that shows one number: the answered scrape, the heartbeat of the scheduler, the running task
    of the DAG processor and the age of the last read of the host state exporter. A query without one, or with the proof of another source, is not the built
    query."""
    task, errors = f'hai_service_tasks_running{{service="{counter_events.PROCESSOR}"}}', "DAG files that fail to import"
    scrape = f" and on () ({counter_events.fresh(counter_events.answered_scrape('grafana'))})"
    beats, read = f" and on () {counter_events.scheduler_lives()}", f" and on () {counter_events.read_lately('host')}"
    capacity, instances = "hai_host_capacity.json", "Active container instances"
    plants: dict[str, tuple[str, str, str, str]] = {
        "no answered scrape": (GRAFANA_NAME, SCHEDULED, scrape, ""),
        "the scrape of another job": (GRAFANA_NAME, SCHEDULED, 'up{job="grafana"}) and up{job="grafana"}', 'up{job="mlflow"}) and up{job="mlflow"}'),
        "a scrape of any age": (GRAFANA_NAME, SCHEDULED, f"<= {counter_events.FRESH})", "<= 86400)"),
        "a scrape that failed": (GRAFANA_NAME, SCHEDULED, ' and up{job="grafana"} == 1', ""),
        "no heartbeat for the import errors": (OVERVIEW_NAME, "DAG files that fail to import", beats, ""),
        "no heartbeat for the success rate": (OVERVIEW_NAME, "DAG run success rate, last 24 hours", beats, ""),
        "a heartbeat of any age": (OVERVIEW_NAME, "DAG files that fail to import", f"[{counter_events.BEAT_SECONDS}s]", "[1d]"),
        "no running task of the DAG processor": (OVERVIEW_NAME, errors, f" and on () ({task} > 0)", ""),
        "a running task of the scheduler": (OVERVIEW_NAME, errors, task, task.replace("dag_processor", "scheduler")),
        "any number of tasks of the DAG processor": (OVERVIEW_NAME, errors, f"({task} > 0)", f"({task} >= 0)"),
        "no read of the services": (OVERVIEW_NAME, errors, f" and on () {counter_events.read_lately('services')}", ""),
        "the task count of a failed scrape": (
            OVERVIEW_NAME,
            errors,
            f" and on () ({counter_events.fresh(counter_events.answered_scrape('host_state_exporter'))})",
            "",
        ),
        "no read of the source": (capacity, instances, read, ""),
        "the read of another source": (capacity, instances, 'source="host"', 'source="disk"'),
        "a read of any age": (capacity, instances, f"<= {counter_events.READ_FRESH})", "<= 86400)"),
    }

    def plant(tree: Path, name: str, title: str, old: str, new: str) -> None:
        change_panel(tree, name, title, lambda panel: panel["targets"][0].update(expr=panel["targets"][0]["expr"].replace(old, new)))

    return expected_problems(
        root, {key: (partial(plant, name=name, title=title, old=old, new=new), f"panel {title} {NOT_BUILT}") for key, (name, title, old, new) in plants.items()}
    )


NO_ROW = "shows one number, and STOPPED_BY of monitoring_files has no row for it"
# Written by hand: the number of queries that each scenario of the stop test wants blank at one of its evaluations.
BLANK = {
    "every_source_lives": 0,
    "grafana_stops_and_its_scrape_fails": 5,
    "the_scrapes_of_grafana_end": 5,
    "mlflow_stops_and_its_scrape_fails": 5,
    "the_scrapes_of_mlflow_end": 5,
    "polaris_stops_and_its_scrape_fails": 7,
    "the_scrapes_of_polaris_end": 7,
    "pushgateway_stops_and_its_scrape_fails": 2,
    "the_scrapes_of_pushgateway_end": 2,
    "statsd_exporter_stops_and_its_scrape_fails": 2,
    "the_scrapes_of_statsd_exporter_end": 2,
    "host_state_exporter_stops_and_its_scrape_fails": 12,
    "the_scrapes_of_host_state_exporter_end": 12,
    "the_scheduler_stops": 2,
    "the_dag_processor_stops": 1,
    "the_read_of_host_fails": 1,
    "the_read_of_services_fails": 1,
    "the_read_of_probes_fails": 1,
    "the_read_of_disk_fails": 1,
    "the_read_of_openmetadata_fails": 1,
    "the_read_of_opensearch_fails": 1,
    "the_read_of_bootstrap_fails": 1,
    "the_exporter_answers_and_reads_no_more": 7,
    "one_read_of_host_fails_and_the_next_one_succeeds": 1,
    "one_round_of_reads_takes_as_long_as_the_wait": 0,
}


def every_number(root: Path) -> monitoring_files.Numbers:
    numbers: monitoring_files.Numbers = {}
    for path in sorted((root / monitoring_files.DASHBOARDS).glob("*.json")):
        numbers |= monitoring_files.number_panels(path.name, json.loads(path.read_text(encoding="utf-8")))
    return numbers


def number_panel_without_a_row_is_named(root: Path) -> dict[str, bool]:
    """``STOPPED_BY`` names by hand the sources whose stop must blank each panel that shows one number, by dashboard and panel ID. The check names a panel
    without a row and a row without a panel: a new panel, a copy of a panel with another ID, also in a collapsed row with a time shift, and a panel that
    takes another ID, another title or another kind. Two panels that exchange their titles or their IDs, as two rows of the table would, have no row."""
    row = f"STOPPED_BY of monitoring_files names {GRAFANA_NAME}: {SCHEDULED} (id 4), which is no panel that shows one number"
    shared = f"panel {SCHEDULED} shows one number and shares its title with another panel"

    def folded_copy(tree: Path) -> None:
        add_number_panel(tree, "stat", None, title=SCHEDULED, timeShift="1h")
        collapse(tree, GRAFANA_NAME, "Scheduler behind by")

    plants: dict[str, tuple[Plant, str]] = {
        "a new panel": (partial(add_number_panel, kind="stat", query=None), f"panel {NEW_NUMBER} (id 9000) {NO_ROW}"),
        "a copy with another ID": (partial(add_number_panel, kind="stat", query=None, title=SCHEDULED), f"panel {SCHEDULED} (id 9000) {NO_ROW}"),
        "a copy with another ID has the title of its original": (partial(add_number_panel, kind="stat", query=None, title=SCHEDULED), shared),
        "a shifted copy in a collapsed row has no row": (folded_copy, f"panel {SCHEDULED} (id 9000) {NO_ROW}"),
        "a shifted copy in a collapsed row has the title of its original": (folded_copy, shared),
        "a panel with another ID has no row": (partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=lambda panel: panel.update(id=9000)), NO_ROW),
        "a panel with another ID leaves its row": (partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=lambda panel: panel.update(id=9000)), row),
        "a panel with another title": (
            partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=lambda panel: panel.update(title="Rules")),
            f"panel Rules (id 4) {NO_ROW}",
        ),
        "a number that becomes a graph": (
            partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=lambda panel: panel.update(type=monitoring_files.GRAPH)),
            row,
        ),
        "two panels exchange their titles": (partial(exchange, key="title"), f"panel {STATUS} (id 13) {NO_ROW}"),
        "two panels exchange their IDs": (partial(exchange, key="id"), f"panel {STATUS} (id 13) {NO_ROW}"),
    }
    return expected_problems(root, plants) | {
        "the table has a row for each of the 28 panels that show one number": set(monitoring_files.STOPPED_BY) == set(every_number(root))
        and len(monitoring_files.STOPPED_BY) == 28,
    }


def stop_test_stops_each_source_alone(root: Path) -> dict[str, bool]:
    """The built promtool file has one scenario for each source that can stop. Each one moves the series of that source only, reads every query of every
    panel that shows one number, and wants blank the number of queries that ``BLANK`` counts by hand. It also compares every series of the scrape targets."""
    document = monitoring_files.yaml.safe_load(monitoring_files.stop_tests(every_number(root)))
    tests = {test["name"]: test for test in document["tests"]}
    living = {series["series"]: series["values"] for series in tests["every_source_lives"]["input_series"]}

    def moved(name: str) -> set[str]:
        return {series["series"].split("{")[0] for series in tests[name]["input_series"] if series["values"] != living[series["series"]]}

    def blank(name: str) -> set[str]:
        return {read["expr"] for read in tests[name]["promql_expr_test"] if read["exp_samples"] == []}

    read_time, errors = "host_state_exporter_source_last_success_timestamp_seconds", "airflow_dag_processing_import_errors"
    jobs = ("grafana", "mlflow", "polaris", "pushgateway", "statsd_exporter", "host_state_exporter")
    checks = {
        "30 seconds after the stop of MLflow, the scrape targets are the six jobs, with 0 for the failed scrape of MLflow": [
            (read["eval_time"], read["exp_samples"]) for read in tests["mlflow_stops_and_its_scrape_fails"]["promql_expr_test"] if read["expr"] == "up"
        ]
        == [("330s", [{"labels": f'up{{job="{job}",instance="a"}}', "value": value} for job, value in zip(jobs, (1, 0, 1, 1, 1, 1), strict=True)])],
        "the file has the scenarios that the hand count names": len(document["tests"]) == len(tests) and set(tests) == set(BLANK),
        "the file loads the records from its own folder at their interval": (document["rule_files"], document["evaluation_interval"])
        == (["counter_events.yml"], "15s"),
        "the stop of the DAG processor moves its task count alone": moved("the_dag_processor_stops") == {"hai_service_tasks_running"},
        "the stop of the DAG processor blanks the import errors alone": [errors in query for query in blank("the_dag_processor_stops")] == [True],
        "the stop of the scheduler moves what the scheduler sends": moved("the_scheduler_stops")
        == {"airflow_scheduler_heartbeat_total", "airflow_dagrun_duration_seconds_count"},
        "a failed read of the disk moves its series and no read time": moved("the_read_of_disk_fails") == {"hai_host_scratch_separate_volume", read_time},
        "the stop of the host state exporter fails its scrape and the relayed scrape of MLflow": {
            series["series"] for series in tests["host_state_exporter_stops_and_its_scrape_fails"]["input_series"] if series["values"] == "1+0x10 0+0x9"
        }
        == {'up{job="host_state_exporter",instance="a"}', 'up{job="mlflow",instance="a"}'},
        "an exporter that reads no more moves the read times alone": moved("the_exporter_answers_and_reads_no_more") == {read_time},
        "one failed read of host moves its series and its read time": moved("one_read_of_host_fails_and_the_next_one_succeeds")
        == {"hai_host_instances", read_time},
        "a slow round of reads moves the read times alone": moved("one_round_of_reads_takes_as_long_as_the_wait") == {read_time},
    }
    for name, count in BLANK.items():
        reads = tests.get(name, {}).get("promql_expr_test", [])
        checks[f"{name} reads each of the 28 queries"] = len({read["expr"] for read in reads if read["expr"] != "up"}) == 28
        checks[f"{name} wants {count} queries blank"] = name in tests and len(blank(name)) == count
    return checks


def stop_test_is_built_outside_the_repository(root: Path) -> dict[str, bool]:
    """``--stop-tests`` writes the promtool file and the records that it loads into a folder outside the repository. It writes nothing when the check finds
    a problem or when the folder lies in the repository, and it returns an error then, so a command that runs promtool next fails."""

    def build(tree: Path, folder: Path) -> tuple[int, list[str]]:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            status = monitoring_files.main(["--stop-tests", str(folder)], tree)
        return status, sorted(path.name for path in folder.glob("*")) if folder.is_dir() else []

    with tempfile.TemporaryDirectory(prefix="monitoring_case_") as scratch:
        planted = scratch_copy(root, Path(scratch) / "planted")
        change_panel(planted, GRAFANA_NAME, SCHEDULED, lambda panel: panel["targets"][0].update(hide=True))
        good, bad, inside = build(root, Path(scratch) / "good"), build(planted, Path(scratch) / "bad"), build(planted, planted / "monitoring" / "built")
        text = (Path(scratch) / "good" / monitoring_files.STOP_TESTS).read_text(encoding="utf-8") if good[1] else ""
        records = (Path(scratch) / "good" / "counter_events.yml").read_text(encoding="utf-8") if good[1] else ""
    return {
        "the tracked files give the test file and its records": good == (0, ["counter_events.yml", monitoring_files.STOP_TESTS]),
        "the test file is the built text": text == monitoring_files.stop_tests(every_number(root)),
        "the records are the tracked records": records == (root / RECORDS).read_text(encoding="utf-8"),
        "a problem of the check ends the build with an error and without a file": bad == (1, []),
        "a folder in the repository is refused without a file": inside == (2, []),
    }


def dag_processor_limit_is_the_one_of_its_container_check(root: Path) -> dict[str, bool]:
    """The number of import errors needs a running task of the ECS service of the DAG processor. The limit that its text names is the one that the container
    health check of that service gives: a hung processor fails ten checks in a row, each up to 20 seconds long and 30 seconds after the last."""
    services = (root / "infra/services/main.tf").read_text(encoding="utf-8")
    airflow = (root / "infra/services/airflow.tf").read_text(encoding="utf-8")
    block = airflow.split(f'name              = "{counter_events.PROCESSOR}"', 1)[-1].split("restartPolicy", 1)[0]
    found = tuple(int(value) for key in ("interval", "timeout", "retries", "startPeriod") for value in re.findall(rf"\b{key}\s*=\s*([0-9]+)", block))
    return {
        "the processor is an ECS service of its own": len(re.findall(rf"^\s+{counter_events.PROCESSOR} = \{{$", services, re.MULTILINE)) == 1,
        "its container has one health check with the times that counter_events names": found == counter_events.PROCESSOR_CHECK,
        "the check runs the job check of the DAG processor": "airflow jobs check --job-type DagProcessorJob --local" in block,
        "the times are the ones of the tracked file": found == (30, 20, 10, 90),
        "a hung processor counts as running for 500 seconds at most, and 590 at a start": (counter_events.HUNG, counter_events.HUNG_AT_START) == (500, 590),
    }


def panel_that_the_check_cannot_judge_is_refused(root: Path) -> dict[str, bool]:
    """A repeated panel and a library panel draw panels that the file does not hold. A kind that the check does not know and a graph with a number in its
    legend can show a state that no query proves."""
    graph, copies = "Alerts by state", "so Grafana draws panels that this file does not hold"
    changes: dict[str, tuple[str, Callable[[dict[str, Any]], object], str]] = {
        "a repeated panel": (SCHEDULED, lambda panel: panel.update(repeat="job"), f"panel {SCHEDULED} sets repeat, {copies}"),
        "a repeated row": ("Data source", lambda panel: panel.update(repeat="job"), f"panel Data source sets repeat, {copies}"),
        "a library panel": (graph, lambda panel: panel.update(libraryPanel={"uid": "shared", "name": "shared"}), f"panel {graph} sets libraryPanel, {copies}"),
        "a kind that the check does not know": (graph, lambda panel: panel.update(type="piechart"), f"panel {graph} has the type piechart"),
        "a graph with a number in its legend": (
            graph,
            lambda panel: panel.setdefault("options", {}).update(legend={"calcs": ["lastNotNull"], "displayMode": "table"}),
            f"panel {graph} is a graph with a number in its legend",
        ),
    }
    return expected_problems(
        root, {name: (partial(change_panel, name=GRAFANA_NAME, title=title, change=change), expected) for name, (title, change, expected) in changes.items()}
    )


FAILURES, IMPORTS, PROBES, STATUS = (
    "Rule evaluation failures per second",
    "DAG files that fail to import",
    "Streamlit and Evidently UI",
    "OpenSearch cluster status",
)
SERVICES_NAME, MLFLOW_NAME = "hai_services.json", "hai_mlflow.json"
CLOSED_ROW = "must be open with its panels after it"


def exchange(tree: Path, key: str) -> None:
    """Exchange one key of the probes panel and the OpenSearch panel."""
    path = tree / monitoring_files.DASHBOARDS / SERVICES_NAME
    document = json.loads(path.read_text(encoding="utf-8"))
    first, second = (next(panel for _, panel in monitoring_files.panels_of(document) if panel.get("title") == title) for title in (PROBES, STATUS))
    first[key], second[key] = second[key], first[key]
    path.write_text(json.dumps(document), encoding="utf-8")


def number_panel_differs_from_its_written_form(root: Path) -> dict[str, bool]:
    """``STOPPED_BY`` writes by hand the whole form of each panel that shows one number: a stat with its unit, its colours, its texts for values, its options
    and one instant query with its legend. The check names the part of a panel that differs, so a display without the number, a text for a missing value,
    another unit, colour or text and a hidden, shifted, cached or second query are refused, with every key that the form does not hold. A size that the
    check does not name, a place outside the 24 columns, a row that is not open and a dashboard that is no form of ``FRAMES`` hide the number or show
    another time."""
    override = {"matcher": {"id": "byName", "options": "A"}, "properties": [{"id": "noValue", "value": "0"}]}
    special = [{"type": "special", "options": {"match": "null", "result": {"text": "OK"}}}]
    steps = {"mode": "absolute", "steps": [{"color": "transparent", "value": None}]}

    def texts(panel: dict[str, Any]) -> None:
        first, _, last = panel["fieldConfig"]["defaults"]["mappings"]
        first["options"]["0"]["text"], last["options"]["2"]["text"] = "red", "green"

    def target(**more: Any) -> Callable[[dict[str, Any]], object]:
        return lambda panel: panel["targets"][0].update(more)

    def defaults(**more: Any) -> Callable[[dict[str, Any]], object]:
        return lambda panel: panel["fieldConfig"]["defaults"].update(more)

    def options(**more: Any) -> Callable[[dict[str, Any]], object]:
        return lambda panel: panel.setdefault("options", {}).update(more)

    def keys(**more: Any) -> Callable[[dict[str, Any]], object]:
        return lambda panel: panel.update(more)

    def size(**more: int) -> Callable[[dict[str, Any]], object]:
        return lambda panel: panel["gridPos"].update(more)

    parts: dict[str, tuple[str, str, Callable[[dict[str, Any]], object], str]] = {
        "a display without the number": (GRAFANA_NAME, FAILURES, options(textMode="none", graphMode="none", colorMode="none"), "options"),
        "a number without its colour": (OVERVIEW_NAME, IMPORTS, options(colorMode="none"), "options"),
        "a display of the name alone": (OVERVIEW_NAME, IMPORTS, options(textMode="name"), "options"),
        "a display of chosen fields": (OVERVIEW_NAME, IMPORTS, lambda panel: panel["options"]["reduceOptions"].update(fields="/^no_such$/"), "options"),
        "the first value in place of the last": (OVERVIEW_NAME, IMPORTS, lambda panel: panel["options"]["reduceOptions"].update(calcs=["first"]), "options"),
        "empty options": (GRAFANA_NAME, SCHEDULED, options(), "options"),
        "no options of a panel with colours": (OVERVIEW_NAME, IMPORTS, lambda panel: panel.pop("options"), "options"),
        "no data source": (GRAFANA_NAME, SCHEDULED, lambda panel: panel.pop("datasource"), "datasource"),
        "a text for a missing value": (GRAFANA_NAME, SCHEDULED, defaults(noValue="0"), "fieldConfig"),
        "a text for a missing value of one series": (GRAFANA_NAME, SCHEDULED, lambda panel: panel["fieldConfig"].update(overrides=[override]), "fieldConfig"),
        "a mapping of a missing value": (GRAFANA_NAME, SCHEDULED, defaults(mappings=special), "fieldConfig"),
        "a text for a value of a panel without texts": (
            GRAFANA_NAME,
            SCHEDULED,
            defaults(mappings=[{"type": "value", "options": {"0": {"text": "all is well", "index": 0}}}]),
            "fieldConfig",
        ),
        "two texts for values exchanged": (SERVICES_NAME, STATUS, texts, "fieldConfig"),
        "another unit": (GRAFANA_NAME, SCHEDULED, defaults(unit="percentunit"), "fieldConfig"),
        "no decimals": (MLFLOW_NAME, "Server error ratio (5xx)", defaults(decimals=0), "fieldConfig"),
        "a colour that hides the number": (OVERVIEW_NAME, IMPORTS, defaults(thresholds=steps), "fieldConfig"),
        "colours for a panel without colours": (GRAFANA_NAME, SCHEDULED, defaults(thresholds=steps), "fieldConfig"),
        "a fixed colour": (GRAFANA_NAME, SCHEDULED, defaults(color={"mode": "fixed", "fixedColor": "transparent"}), "fieldConfig"),
        "a hidden query": (GRAFANA_NAME, SCHEDULED, target(hide=True), "targets"),
        "a query with the key that hides it": (GRAFANA_NAME, SCHEDULED, target(hide=False), "targets"),
        "a time shift of one query": (GRAFANA_NAME, SCHEDULED, target(timeShift="1h"), "targets"),
        "the data of another panel": (GRAFANA_NAME, SCHEDULED, target(panelId=2), "targets"),
        "another legend": (SERVICES_NAME, PROBES, target(legendFormat="streamlit"), "targets"),
        "a query with another refId": (GRAFANA_NAME, SCHEDULED, target(refId="B"), "targets"),
        "two queries with one refId": (GRAFANA_NAME, SCHEDULED, lambda panel: panel["targets"].append(dict(panel["targets"][0])), "targets"),
        "no query": (GRAFANA_NAME, SCHEDULED, lambda panel: panel["targets"].clear(), "targets"),
        "a mixed data source": (GRAFANA_NAME, SCHEDULED, lambda panel: panel.update(datasource={"type": "datasource", "uid": "-- Mixed --"}), "datasource"),
    }
    more_keys: tuple[tuple[str, dict[str, Any]], ...] = (
        ("a time shift", {"timeShift": "1h"}),
        ("a relative time", {"timeFrom": "now-1d"}),
        ("a hidden time override", {"hideTimeOverride": True}),
        ("a transformation", {"transformations": [{"id": "reduce", "options": {"reducers": ["first"]}}]}),
        ("a cache", {"cacheTimeout": "3600"}),
        ("a key without a value", {"cacheTimeout": None}),
        ("a longest step", {"interval": "1d"}),
        ("a panel without a frame", {"transparent": True}),
    )
    for name, more in more_keys:
        parts[name] = (GRAFANA_NAME, SCHEDULED, keys(**more), next(iter(more)))
    plants: dict[str, tuple[Plant, str]] = {
        name: (partial(change_panel, name=file, title=title, change=change), f"panel {title} differs in {part} {WRITTEN}")
        for name, (file, title, change, part) in parts.items()
    }
    place = f"panel {SCHEDULED} shows one number, so its gridPos"
    places: tuple[tuple[str, dict[str, int]], ...] = (
        ("no width", {"w": 0}),
        ("no height", {"h": 0}),
        ("a height of one row", {"h": 1}),
        ("a place right of the last column", {"x": 24}),
        ("a place that ends right of the last column", {"x": 19}),
        ("a place left of the first column", {"x": -6}),
    )
    for name, spot in places:
        plants[name] = (partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=size(**spot)), place)
    plants["no place"] = (partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=lambda panel: panel.pop("gridPos")), place)
    row = partial(change_panel, name=GRAFANA_NAME, title="Alert rule evaluation")
    plants |= {
        "a closed row": (partial(row, change=lambda panel: panel.update(collapsed=True)), f"row Alert rule evaluation {CLOSED_ROW}"),
        "a row without the key that opens it": (partial(row, change=lambda panel: panel.pop("collapsed")), f"row Alert rule evaluation {CLOSED_ROW}"),
        "another data source of one query": (
            partial(change_panel, name=GRAFANA_NAME, title=SCHEDULED, change=target(datasource={"type": "datasource", "uid": "-- Mixed --"})),
            f"panel {SCHEDULED} uses the data source -- Mixed --",
        ),
    }
    frame, relative = "must be a form of FRAMES", f"{monitoring_files.DASHBOARDS}/{GRAFANA_NAME}"
    for name, old, new in (
        ("a time range that ends in the past", '"to": "now"', '"to": "now-1h"'),
        ("a time range of a year", '"from": "now-6h"', '"from": "now-1y"'),
        ("a now that is delayed", '"timezone": "utc"', '"timezone": "utc", "timepicker": {"nowDelay": "1h"}'),
        ("a page that never reads again", '"refresh": "1m"', '"refresh": ""'),
        ("a page that reads once a day", '"refresh": "1m"', '"refresh": "1d"'),
        ("a variable", '"templating": {\n    "list": []', '"templating": {\n    "list": [{"name": "job", "type": "custom", "query": "grafana"}]'),
        ("a key that the form does not hold", '"timezone": "utc"', '"timezone": "utc", "liveNow": true'),
    ):
        plants[name] = (partial(edit, relative=relative, old=old, new=new), frame)
    return expected_problems(root, plants)


QUERIES = "monitoring/grafana/number_panel_queries.yml"
NOT_WRITTEN = f"has another query than {QUERIES} holds for it. A person changes that list by hand after reading the query, and no command does. From character"


def number_panel_query_differs_from_the_written_one(root: Path) -> dict[str, bool]:
    """``number_panel_queries.yml`` holds by hand the whole query of each panel that shows one number, and the check compares the query of the panel with
    it, character by character. So it refuses a wrong query that ``counter_events`` builds too, here in each of the 28 panels, and names the panel and the
    first place that differs. It also names a list with one more space, a panel without an entry and an entry without a panel."""
    levels, listed = counter_events.levels(), partial(edit, relative=QUERIES)
    every = {(name, title): query["A"] for (name, _), (title, query) in every_number(root).items()}
    wrong = {query: f"({query}) * 0" for query in every.values()} | {"up": 'up{job!="mlflow"}'}

    def plant(tree: Path) -> None:
        for name, title in every:
            change_panel(tree, name, title, lambda panel: panel["targets"][0].update(expr=wrong[panel["targets"][0]["expr"]]))

    with mock.patch.object(counter_events, "levels", lambda: levels | {(name, title, "A"): wrong[query] for (name, title), query in every.items()}):
        problems = planted_problems(root, plant)
    plants: dict[str, tuple[Plant, str]] = {
        "one more space in the list": (partial(listed, old="    up\n", new="    up \n"), f"panel {TARGETS_UP} {NOT_WRITTEN} 3 the panel has ''"),
        "a panel without an entry": (partial(listed, old=f"  {TARGETS_UP}:", new="  Targets:"), f"panel {TARGETS_UP} {NOT_WRITTEN} 1 the panel has 'up'"),
        "an entry without a panel": (partial(listed, old=f"  {TARGETS_UP}:", new="  Targets:"), f"{QUERIES} holds a query for {OVERVIEW_NAME}: Targets,"),
    }
    return expected_problems(root, plants) | {
        "a wrong query in the builder and the dashboard of each of the 28 panels: the list alone refuses each one": [NOT_WRITTEN in text for text in problems]
        == [True] * 28,
        "one job left out of the scrape targets is named with its place": f"{monitoring_files.DASHBOARDS}/{OVERVIEW_NAME}: panel {TARGETS_UP} {NOT_WRITTEN} "
        "3 the panel has '{job!=\"mlflow\"}' and the list has ''" in problems,
    }


def source_without_a_sign_of_life_is_listed(root: Path) -> dict[str, bool]:
    """The description of a panel says that nothing proves its source exactly when ``NO_SIGN_OF_LIFE`` names the panel with that reason. The list and
    ``levels`` name panels that show one number and no other."""
    listed, sentence = f"{OVERVIEW_NAME}: {TARGETS_UP}", f"{counter_events.UNPROVEN}: no reason."
    changes: dict[str, tuple[str, str, Callable[[dict[str, Any]], object], str]] = {
        "the description drops the sentence": (
            OVERVIEW_NAME,
            TARGETS_UP,
            lambda panel: panel.update(description="One per job."),
            f"panel {TARGETS_UP}: NO_SIGN_OF_LIFE of counter_events names the panel, so its description must hold",
        ),
        "the description gives another reason": (
            OVERVIEW_NAME,
            TARGETS_UP,
            lambda panel: panel.update(description=sentence),
            f"panel {TARGETS_UP}: NO_SIGN_OF_LIFE of counter_events names the panel, so its description must hold",
        ),
        "another panel takes the sentence": (
            GRAFANA_NAME,
            SCHEDULED,
            lambda panel: panel.update(description=sentence),
            f"panel {SCHEDULED}: the description says '{counter_events.UNPROVEN}', but NO_SIGN_OF_LIFE of counter_events does not name the panel",
        ),
        "the listed panel has another title": (
            OVERVIEW_NAME,
            TARGETS_UP,
            lambda panel: panel.update(title="Targets up"),
            f"NO_SIGN_OF_LIFE of counter_events names {listed}, which is no panel that shows one number",
        ),
        "a number of levels becomes a graph": (
            GRAFANA_NAME,
            SCHEDULED,
            lambda panel: panel.update(type=monitoring_files.GRAPH),
            f"levels of counter_events builds a query for {GRAFANA_NAME}: {SCHEDULED}, which is no panel that shows one number",
        ),
    }
    return expected_problems(
        root, {key: (partial(change_panel, name=name, title=title, change=change), expected) for key, (name, title, change, expected) in changes.items()}
    )


def rule_severity_is_unknown(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_AIRFLOW, "severity: critical", "severity: page"), "AirflowSchedulerSilent needs a severity")


def rule_condition_names_a_missing_step(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_AIRFLOW, "condition: C", "condition: Z"), "condition Z is not a step")


def rule_reads_an_unprovisioned_datasource(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_AIRFLOW, "datasourceUid: hai_prometheus", "datasourceUid: other"), "uses the data source other")


def rule_is_paused(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_AIRFLOW, "execErrState: Error", "execErrState: Error\n        isPaused: true"), "is paused")


def paused_dag_rule_clears_on_a_missing_value(root: Path) -> dict[str, bool]:
    """Without a value or with a failed query the alert on a paused DAG must stay as it was: any other setting tells a recovery that nobody saw."""
    checks: dict[str, bool] = {}
    for state, other in (("noDataState", "OK"), ("execErrState", "Error")):
        found = reported(root, partial(edit, relative=RULES_AIRFLOW, old=f"{state}: KeepLast", new=f"{state}: {other}"), f"{state} must be KeepLast")
        checks |= {f"{state} {other}: {name}": value for name, value in found.items()}
    return checks


def another_rule_keeps_its_last_state(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_AIRFLOW, "noDataState: OK", "noDataState: KeepLast"),
        "AirflowSchedulerSilent: noDataState must be one of OK, Alerting, NoData, Error",
    )


def rule_duration_is_not_valid(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_AIRFLOW, "for: 10m", "for: 10 minutes"), "10 minutes")


def rule_names_another_receiver(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_API, "severity: critical", "severity: critical\n        notification_settings:\n          receiver: other"),
        "routes to other",
    )


def rule_file_has_no_rules(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        for path in (tree / ALERTING).glob("rules_*.yml"):
            path.unlink()

    return reported(root, plant, "holds no alert rule")


def contact_point_has_a_literal_topic(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, CONTACT, "topic_arn: ${ALERTS_TOPIC_ARN}", "topic_arn: arn:aws:sns:us-west-2:111111111111:example_alerts"),
        "topic_arn must be ${ALERTS_TOPIC_ARN}",
    )


def contact_point_has_a_static_key(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, CONTACT, "          sigv4:\n", "          sigv4:\n            access_key: x\n"), "access_key")


def contact_point_is_not_sns(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, CONTACT, "type: sns", "type: email"), "must be of type sns")


def contact_point_has_no_subject(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, CONTACT, "          subject: '{{ template \"hai.sns.subject\" . }}'\n", ""), "needs a subject")


def rule_has_no_next_step(root: Path) -> dict[str, bool]:
    note = "          next_step: 'Open Airflow and find the failed run of this job. Read its task log. Fix the cause and rerun the failed task.'\n"
    return reported(root, lambda tree: edit(tree, RULES_JOBS, note, ""), "has no next_step annotation")


def rule_names_a_dashboard_that_does_not_exist(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, RULES_JOBS, "          dashboard: 'HAI host jobs'\n", "          dashboard: 'HAI nothing'\n"), "is no dashboard title"
    )


def rule_has_a_headline_too_long_for_a_subject(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_JOBS, "          headline: 'Host job failed'\n", f"          headline: '{'Host job failed ' * 5}'\n"),
        "headline is longer",
    )


def rule_annotation_holds_a_variable(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_JOBS, "          headline: 'Host job failed'\n", "          headline: '{{ $labels.job }} failed'\n"),
        "template or a variable",
    )


def template_file_is_missing(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: (tree / TEMPLATES).unlink(), f"{TEMPLATES} does not exist")


def template_part_is_not_defined(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, TEMPLATES, '{{ define "hai.time" -}}', '{{ define "hai.clock" -}}'), "does not define hai.time")


def contact_point_message_skips_the_template(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, CONTACT, '{{ template "hai.sns.message" . }}', '{{ template "sns.default.message" . }}'),
        "message must call the template hai.sns.message",
    )


def template_reads_an_annotation_no_rule_holds(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, TEMPLATES, ".Annotations.affects", ".Annotations.impact"), "reads the annotation impact")


def template_names_differ_from_the_contract(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, TEMPLATES, "Elastic Net (m2)", "Elastic Nets (m2)"), "hai.model_name names")


def template_calls_a_part_it_does_not_define(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, TEMPLATES, 'template "hai.which" .', 'template "hai.where" .'), "calls hai.where")


def contact_point_file_is_missing(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: (tree / CONTACT).unlink(), f"{CONTACT} does not exist")


def policy_default_receiver_is_another(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, POLICIES, "receiver: hai_sns", "receiver: other"), "default receiver")


def policy_has_a_route_to_another_receiver(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, POLICIES, "    group_by:", "    routes:\n      - receiver: other\n    group_by:"), "routes to other")


def grafana_environment_lacks_the_topic_arn(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, TERRAFORM, '{ name = "ALERTS_TOPIC_ARN", value = var.alerts_topic_arn },', ""), "ALERTS_TOPIC_ARN")


def dropped_panel_reads_the_unmapped_counter(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, DASHBOARD, 'statsd_exporter_events_actions_total{action=\\"drop\\"}', "statsd_exporter_events_unmapped_total"),
        "statsd_exporter_events_unmapped_total",
    )


def pushgateway_scrape_drops_the_pushed_labels(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "honor_labels: true", "honor_labels: false"), "pushgateway must set honor_labels")


def pushgateway_scrape_port_differs_from_terraform(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "127.0.0.1:9091", "127.0.0.1:9092"), "job pushgateway must scrape 127.0.0.1:9091")


def host_state_exporter_scrape_is_missing(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "job_name: host_state_exporter", "job_name: host_state"), "no scrape job host_state_exporter")


def known_list_lacks_a_pushed_metric(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, KNOWN, '"hai_job_duration_seconds": ', '"hai_job_duration_secs": '), "hai_job_duration_seconds")


def known_list_gives_a_pushed_metric_another_label_set(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(
            tree,
            KNOWN,
            '"hai_drift_share": {"type": "gauge", "labels": ["job", "phase", "outcome", "model_set", "job_type", "hai_type"]}',
            '"hai_drift_share": {"type": "gauge", "labels": ["job", "phase", "outcome", "model_set", "job_type"]}',
        ),
        "hai_drift_share",
    )


def known_list_lacks_a_host_state_metric(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, KNOWN, '"hai_host_memory_remaining_mib"', '"hai_host_memory_free_mib"'), "hai_host_memory_remaining_mib")


def job_rule_names_a_family_nobody_pushes(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_JOBS, 'up{job="pushgateway"}', 'up{job="pushgateways"}'), "pushgateways")


def job_rule_uses_a_label_the_pushed_metric_lacks(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_JOBS, 'hai_job_finish_timestamp_seconds{outcome="succeeded"}', 'hai_job_finish_timestamp_seconds{result="succeeded"}'),
        "label result",
    )


def spark_rule_reads_a_metric_nobody_pushes(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES_SPARK, "hai_spark_tasks_failed", "hai_spark_task_failures"), "hai_spark_task_failures")


def new_dashboard_without_a_row_is_reported(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        path = tree / "monitoring/grafana/dashboards/hai_jobs.json"
        document = json.loads(path.read_text(encoding="utf-8"))
        document["panels"] = [panel for panel in document["panels"] if panel.get("type") != "row"]
        path.write_text(json.dumps(document), encoding="utf-8")

    return reported(root, plant, "lies above the first row")


def dashboard_uid_is_used_twice(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        for name, other in (("hai_drift", "hai_jobs"),):
            path = tree / f"monitoring/grafana/dashboards/{name}.json"
            document = json.loads(path.read_text(encoding="utf-8"))
            document["uid"] = other
            path.write_text(json.dumps(document), encoding="utf-8")

    return reported(root, plant, "uid hai_jobs is used by two dashboards")


def polaris_scrape_port_differs(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "127.0.0.1:8182", "127.0.0.1:8183"), "job polaris must scrape 127.0.0.1:8182")


def polaris_scrape_path_is_wrong(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "metrics_path: /q/metrics", "metrics_path: /metrics"), "job polaris must use the path /q/metrics")


def openmetadata_scrape_path_is_wrong(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, SCRAPE, "metrics_path: /prometheus", "metrics_path: /metrics"), "job openmetadata must use the path /prometheus"
    )


def mlflow_scrape_skips_the_relay(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, SCRAPE, "metrics_path: /mlflow_metrics", "metrics_path: /metrics"), "job mlflow must use the path /mlflow_metrics"
    )


def redis_exporter_keeps_every_db_series(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "action: drop", "action: keep"), "redis_exporter must drop")


def node_exporter_scrape_port_differs(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "127.0.0.1:9100", "127.0.0.1:9101"), "job node_exporter must scrape 127.0.0.1:9100")


def exporter_scrape_job_is_missing(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, SCRAPE, "job_name: postgres_exporter", "job_name: pg"), "no scrape job postgres_exporter")


def known_list_lacks_redis_up(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, KNOWN, '"redis_up"', '"redis_status"'), "redis_up")


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "committed_files_pass": committed_files_pass,
    "dashboard_metric_typo": dashboard_metric_typo,
    "alert_metric_no_one_emits": alert_metric_no_one_emits,
    "dashboard_label_not_on_metric": dashboard_label_not_on_metric,
    "api_metric_missing_from_the_contract": api_metric_missing_from_the_contract,
    "dashboard_is_not_json": dashboard_is_not_json,
    "dashboard_uses_an_unprovisioned_datasource": dashboard_uses_an_unprovisioned_datasource,
    "dashboard_lacks_the_api_row": dashboard_lacks_the_api_row,
    "panel_without_an_expression": panel_without_an_expression,
    "alert_without_summary": alert_without_summary,
    "duplicate_alert_name": duplicate_alert_name,
    "duplicate_alert_uid": duplicate_alert_uid,
    "alert_for_a_job_nobody_scrapes": alert_for_a_job_nobody_scrapes,
    "prometheus_has_a_second_rule_file": prometheus_has_a_second_rule_file,
    "prometheus_does_not_load_the_records": prometheus_does_not_load_the_records,
    "prometheus_evaluates_an_alert_rule": prometheus_evaluates_an_alert_rule,
    "prometheus_sends_alerts": prometheus_sends_alerts,
    "record_rules_differ_from_the_built_text": record_rules_differ_from_the_built_text,
    "record_times_differ_from_the_scrapes": record_times_differ_from_the_scrapes,
    "scrape_port_differs_from_terraform": scrape_port_differs_from_terraform,
    "datasource_port_differs_from_terraform": datasource_port_differs_from_terraform,
    "mapping_without_the_drop_rule": mapping_without_the_drop_rule,
    "mapping_uses_a_missing_wildcard": mapping_uses_a_missing_wildcard,
    "counter_without_total_suffix": counter_without_total_suffix,
    "mapping_is_not_yaml": mapping_is_not_yaml,
    "mounted_folder_missing": mounted_folder_missing,
    "scrape_job_without_targets": scrape_job_without_targets,
    "scrape_job_with_another_target": scrape_job_with_another_target,
    "scheduler_alert_misses_a_silent_start": scheduler_alert_misses_a_silent_start,
    "rule_label_not_on_metric": rule_label_not_on_metric,
    "rule_keeps_the_scrape_job": rule_keeps_the_scrape_job,
    "rule_misses_the_first_event_of_a_mapped_counter": rule_misses_the_first_event_of_a_mapped_counter,
    "rule_misses_the_first_event_of_a_mapped_timer": rule_misses_the_first_event_of_a_mapped_timer,
    "rule_reads_the_silence_of_a_counter_beside_its_increase": rule_reads_the_silence_of_a_counter_beside_its_increase,
    "rule_hides_one_failed_instance": rule_hides_one_failed_instance,
    "rule_joins_two_copies_of_a_task": rule_joins_two_copies_of_a_task,
    "rule_joins_two_copies_of_a_pushed_result": rule_joins_two_copies_of_a_pushed_result,
    "rule_judges_the_copies_in_another_step": rule_judges_the_copies_in_another_step,
    "rule_counts_events_outside_the_module": rule_counts_events_outside_the_module,
    "rule_and_panel_every_stock_query_is_tracked": every_stock_query_is_tracked,
    "rule_of_the_scheduler_takes_another_window": scheduler_rule_takes_another_window,
    "rule_every_reviewed_shape_is_used": every_reviewed_shape_is_the_shape_of_a_rule,
    "panel_shows_a_value_while_the_scrape_is_down": panel_shows_a_value_while_the_scrape_is_down,
    "panel_adds_an_unnamed_zero_line": panel_adds_an_unnamed_zero_line,
    "panel_shows_zero_after_the_first_event_of_a_counter": panel_shows_zero_after_the_first_event_of_a_counter,
    "panel_outside_the_table_adds_counters": new_panel_adds_counters_without_a_judgment,
    "panel_stat_shows_an_old_value": stat_shows_an_old_value,
    "panel_descriptions_say_how_old_a_value_can_be": panel_descriptions_say_how_old_a_value_can_be,
    "panel_number_in_a_collapsed_row_is_checked": number_panel_in_a_collapsed_row_is_checked,
    "panel_new_number_without_a_built_query_is_reported": new_number_panel_without_a_built_query_is_reported,
    "panel_number_loses_its_proof_of_life": number_panel_loses_its_proof_of_life,
    "panel_number_without_a_row_is_named": number_panel_without_a_row_is_named,
    "panel_stop_test_stops_each_source_alone": stop_test_stops_each_source_alone,
    "panel_stop_test_is_built_outside_the_repository": stop_test_is_built_outside_the_repository,
    "panel_dag_processor_limit_is_the_one_of_its_container_check": dag_processor_limit_is_the_one_of_its_container_check,
    "panel_that_the_check_cannot_judge_is_refused": panel_that_the_check_cannot_judge_is_refused,
    "panel_number_differs_from_its_written_form": number_panel_differs_from_its_written_form,
    "panel_number_query_differs_from_the_written_one": number_panel_query_differs_from_the_written_one,
    "panel_source_without_a_sign_of_life_is_listed": source_without_a_sign_of_life_is_listed,
    "rule_severity_is_unknown": rule_severity_is_unknown,
    "rule_condition_names_a_missing_step": rule_condition_names_a_missing_step,
    "rule_reads_an_unprovisioned_datasource": rule_reads_an_unprovisioned_datasource,
    "rule_is_paused": rule_is_paused,
    "paused_dag_rule_clears_on_a_missing_value": paused_dag_rule_clears_on_a_missing_value,
    "another_rule_keeps_its_last_state": another_rule_keeps_its_last_state,
    "rule_duration_is_not_valid": rule_duration_is_not_valid,
    "rule_names_another_receiver": rule_names_another_receiver,
    "rule_file_has_no_rules": rule_file_has_no_rules,
    "contact_point_has_a_literal_topic": contact_point_has_a_literal_topic,
    "contact_point_has_a_static_key": contact_point_has_a_static_key,
    "contact_point_is_not_sns": contact_point_is_not_sns,
    "contact_point_has_no_subject": contact_point_has_no_subject,
    "contact_point_file_is_missing": contact_point_file_is_missing,
    "rule_has_no_next_step": rule_has_no_next_step,
    "rule_names_a_dashboard_that_does_not_exist": rule_names_a_dashboard_that_does_not_exist,
    "rule_has_a_headline_too_long_for_a_subject": rule_has_a_headline_too_long_for_a_subject,
    "rule_annotation_holds_a_variable": rule_annotation_holds_a_variable,
    "template_file_is_missing": template_file_is_missing,
    "template_part_is_not_defined": template_part_is_not_defined,
    "contact_point_message_skips_the_template": contact_point_message_skips_the_template,
    "template_reads_an_annotation_no_rule_holds": template_reads_an_annotation_no_rule_holds,
    "template_names_differ_from_the_contract": template_names_differ_from_the_contract,
    "template_calls_a_part_it_does_not_define": template_calls_a_part_it_does_not_define,
    "policy_default_receiver_is_another": policy_default_receiver_is_another,
    "policy_has_a_route_to_another_receiver": policy_has_a_route_to_another_receiver,
    "grafana_environment_lacks_the_topic_arn": grafana_environment_lacks_the_topic_arn,
    "dropped_panel_reads_the_unmapped_counter": dropped_panel_reads_the_unmapped_counter,
    "pushgateway_scrape_drops_the_pushed_labels": pushgateway_scrape_drops_the_pushed_labels,
    "pushgateway_scrape_port_differs_from_terraform": pushgateway_scrape_port_differs_from_terraform,
    "host_state_exporter_scrape_is_missing": host_state_exporter_scrape_is_missing,
    "known_list_lacks_a_pushed_metric": known_list_lacks_a_pushed_metric,
    "known_list_gives_a_pushed_metric_another_label_set": known_list_gives_a_pushed_metric_another_label_set,
    "known_list_lacks_a_host_state_metric": known_list_lacks_a_host_state_metric,
    "job_rule_names_a_family_nobody_pushes": job_rule_names_a_family_nobody_pushes,
    "job_rule_uses_a_label_the_pushed_metric_lacks": job_rule_uses_a_label_the_pushed_metric_lacks,
    "spark_rule_reads_a_metric_nobody_pushes": spark_rule_reads_a_metric_nobody_pushes,
    "polaris_scrape_port_differs": polaris_scrape_port_differs,
    "polaris_scrape_path_is_wrong": polaris_scrape_path_is_wrong,
    "openmetadata_scrape_path_is_wrong": openmetadata_scrape_path_is_wrong,
    "mlflow_scrape_skips_the_relay": mlflow_scrape_skips_the_relay,
    "redis_exporter_keeps_every_db_series": redis_exporter_keeps_every_db_series,
    "node_exporter_scrape_port_differs": node_exporter_scrape_port_differs,
    "exporter_scrape_job_is_missing": exporter_scrape_job_is_missing,
    "known_list_lacks_redis_up": known_list_lacks_redis_up,
    "new_dashboard_without_a_row_is_reported": new_dashboard_without_a_row_is_reported,
    "dashboard_uid_is_used_twice": dashboard_uid_is_used_twice,
}

CASES |= PANEL_CASES
CASES |= PUSH_CASES
CASES |= EXPORTER_CASES
CASES |= SPARK_CASES
CASES |= PUBLISHER_CASES
CASES |= PUBLISH_CASES
CASES |= REDIS_CASES
CASES |= POSTGRES_CASES
CASES |= HOST_POLICY_CASES
CASES |= JOB_IDENTITY_CASES
CASES |= PROBE_CASES
CASES |= PG_METRIC_CASES
CASES |= GAP_CASES
