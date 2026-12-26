"""Cases for the promtool fixtures of the alert rules and for the PromQL shape check.

Native ``promtool test rules`` is the authority for what a rule query does. The fixtures under ``monitoring/promtool/`` hold the input series and the
alerts that each rule must and must not raise, and the lead runs them in the pinned Prometheus image as a heavy run. These cases need no Docker.
They show that the fixtures stay tied to the tracked rules (the same query, every rule, a firing and a silent evaluation each and the named boundary
scenarios) and that a query with an invalid function call or argument is reported by the shape check. No Python code here claims what a query returns.
"""

from __future__ import annotations

import importlib
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.infrastructure import counter_events, monitoring_files, promql_subset
from scripts.infrastructure.monitoring_cases import RULES_AIRFLOW, edit, reported

yaml = importlib.import_module("yaml")
RULES = "monitoring/grafana/provisioning/alerting/rules_service_metrics.yml"
PROMTOOL_RULES = monitoring_files.PROMTOOL_RULES
PROMTOOL_TESTS = monitoring_files.PROMTOOL_TESTS
RULE_ALERTS = "monitoring/promtool/rule_alerts.yml"
RULE_ALERT_TESTS = "monitoring/promtool/rule_alerts_test.yml"
RECORD_TESTS = monitoring_files.RECORD_TESTS
RECORDS = "../prometheus/counter_events.yml"
PANEL_TESTS = "monitoring/promtool/dashboard_scrape_health_test.yml"
NEWEST_TESTS = "monitoring/promtool/dashboard_newest_run_test.yml"
Plant = Callable[[Path], None]


def plant_tests(change: Callable[[dict[str, Any]], None], name: str = PROMTOOL_TESTS) -> Plant:
    """Change a parsed promtool file of the scratch tree and write it back."""

    def plant(tree: Path) -> None:
        path = tree / name
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        change(document)
        path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

    return plant


def committed_fixtures_are_tied_to_the_rules(root: Path) -> dict[str, bool]:
    """The tracked fixtures pass the monitoring file check, which compares them with the Grafana rules."""
    problems = [problem for problem in monitoring_files.check(root) if "promtool" in problem]
    rules = yaml.safe_load((root / RULES).read_text(encoding="utf-8"))["groups"][0]["rules"]
    fixture_rules = yaml.safe_load((root / PROMTOOL_RULES).read_text(encoding="utf-8"))["groups"][0]["rules"]
    tests = yaml.safe_load((root / PROMTOOL_TESTS).read_text(encoding="utf-8"))["tests"]
    names = {str(test.get("name")) for test in tests}
    return {
        "the monitoring file check reports no promtool problem": problems == [],
        "every Grafana rule has its promtool rule": {rule["title"] for rule in rules} == {rule["alert"] for rule in fixture_rules},
        "every promtool rule query is the Grafana query wrapped in a comparison with zero": all(
            fixture["expr"] == f"({rule['data'][0]['model']['expr']}) > 0" for rule, fixture in zip(rules, fixture_rules, strict=True)
        ),
        "the named boundary scenarios exist": set(monitoring_files.PROMTOOL_SCENARIOS) <= names,
        "the test file loads the records and the rule file next to it": yaml.safe_load((root / PROMTOOL_TESTS).read_text(encoding="utf-8"))["rule_files"]
        == [RECORDS, "service_alerts.yml"],
    }


def promtool_rule_query_differs_from_the_grafana_rule(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, PROMTOOL_RULES, "> bool 60", "> bool 600"), "differs from the Grafana rule")


def grafana_rule_changes_without_its_promtool_rule(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES, "> bool 60", "> bool 90"), "differs from the Grafana rule")


def promtool_rule_is_missing(root: Path) -> dict[str, bool]:
    def plant(tree: Path) -> None:
        path = tree / PROMTOOL_RULES
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        document["groups"][0]["rules"] = document["groups"][0]["rules"][:-1]
        path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

    return reported(root, plant, "has no promtool rule")


def promtool_scenario_is_dropped(root: Path) -> dict[str, bool]:
    def drop(document: dict[str, Any]) -> None:
        document["tests"] = [test for test in document["tests"] if test.get("name") != "three_observed_5xx"]

    return reported(root, plant_tests(drop), "lacks the scenario three_observed_5xx")


def promtool_rule_never_stays_silent(root: Path) -> dict[str, bool]:
    def drop(document: dict[str, Any]) -> None:
        for test in document["tests"]:
            for evaluation in test.get("alert_rule_test", []):
                if evaluation["alertname"] == "GrafanaSchedulerBehind" and not evaluation.get("exp_alerts"):
                    evaluation["exp_alerts"] = [{"exp_labels": {"severity": "warning", "job": "grafana"}}]

    return reported(root, plant_tests(drop), "GrafanaSchedulerBehind has no promtool evaluation that stays silent")


def promtool_rule_never_fires(root: Path) -> dict[str, bool]:
    def drop(document: dict[str, Any]) -> None:
        for test in document["tests"]:
            for evaluation in test.get("alert_rule_test", []):
                if evaluation["alertname"] == "GrafanaSchedulerBehind":
                    evaluation.pop("exp_alerts", None)

    return reported(root, plant_tests(drop), "GrafanaSchedulerBehind has no promtool evaluation that fires")


def promtool_test_names_another_rule_file(root: Path) -> dict[str, bool]:
    def rename(document: dict[str, Any]) -> None:
        document["rule_files"][-1] = "other_alerts.yml"

    return reported(root, plant_tests(rename), f"rule_files must name {RECORDS} and service_alerts.yml only")


def promtool_test_evaluates_the_records_at_another_interval(root: Path) -> dict[str, bool]:
    def slow(document: dict[str, Any]) -> None:
        document["evaluation_interval"] = "1m"

    return reported(root, plant_tests(slow, RULE_ALERT_TESTS), "evaluation_interval must be 15s")


def stopped_records_have_no_scenario(root: Path) -> dict[str, bool]:
    """The rule on the records needs a time line where they stop and one where they do not."""

    def drop(document: dict[str, Any]) -> None:
        document["tests"] = [test for test in document["tests"] if test["name"] != "every_record_stops"]

    def never_fires(document: dict[str, Any]) -> None:
        for test in document["tests"]:
            for evaluation in test.get("alert_rule_test", []):
                evaluation.pop("exp_alerts", None)

    def loaded(document: dict[str, Any]) -> None:
        document["rule_files"].insert(0, RECORDS)

    checks = reported(root, plant_tests(drop, RECORD_TESTS), "lacks the scenario every_record_stops")
    for change, expected in (
        (never_fires, "CounterEventsNotRecorded has no promtool evaluation that fires"),
        (loaded, f"{RECORD_TESTS}: rule_files must name rule_alerts.yml only"),
    ):
        checks |= {f"{expected}: {text}": ok for text, ok in reported(root, plant_tests(change, RECORD_TESTS), expected).items()}
    return checks


def a_stop_of_the_records_shows_in_the_named_times(root: Path) -> dict[str, bool]:
    """The fixture evaluates the two sides of the freshness limit. The configured times give the 460 seconds in which the warning leaves Grafana."""
    folder = root / monitoring_files.ALERTING
    group = yaml.safe_load((folder / "rules_monitoring.yml").read_text(encoding="utf-8"))["groups"][0]
    policy = yaml.safe_load((folder / "policies.yml").read_text(encoding="utf-8"))["policies"][0]
    rule = next(rule for rule in group["rules"] if rule["title"] == "CounterEventsNotRecorded")
    tests = yaml.safe_load((root / RECORD_TESTS).read_text(encoding="utf-8"))["tests"]
    steps = [
        step for test in tests if test["name"] == "every_record_stops" for step in test["promql_expr_test"] if step["expr"] == counter_events.not_recorded()
    ]
    judged = {step["eval_time"]: {sample["value"] for sample in step["exp_samples"]} for step in steps}
    return {
        "a row is fresh for 70 seconds": counter_events.FRESH == 70,
        "the warning reads zero at 70 seconds and one at 71": judged == {"11m10s": {0}, "11m11s": {1}},
        "the warning leaves within 460 seconds": (group["interval"], rule["for"], policy["group_wait"]) == ("1m", "5m", "30s"),
        "the warning names an incomplete count": all("incomplete or missing" in rule["annotations"][part] for part in ("summary", "affects")),
    }


def a_scenario_evaluates_nothing(root: Path) -> dict[str, bool]:
    """promtool passes a test without an evaluation, so the check refuses each one in every fixture file, also one that no list requires."""
    checks: dict[str, bool] = {}
    keys = ("alert_rule_test", "promql_expr_test")
    for file, name, left in (
        (PROMTOOL_TESTS, "six_observed_5xx", []),
        (PROMTOOL_TESTS, "three_observed_5xx", []),
        (RULE_ALERT_TESTS, "alert_labels_name_what_failed", None),
        (RECORD_TESTS, "every_record_stops", []),
        (PANEL_TESTS, "shares_are_blank_without_a_request", []),
        (NEWEST_TESTS, "models_owner_notice_reads_the_newest_group", None),
    ):

        def empty(document: dict[str, Any], name: str = name, left: list[Any] | None = left) -> None:
            test = next(test for test in document["tests"] if test["name"] == name)
            test.update(dict.fromkeys((key for key in keys if key in test), left))

        def bare(document: dict[str, Any], name: str = name) -> None:
            document["tests"] = [{key: value for key, value in test.items() if test["name"] != name or key not in keys} for test in document["tests"]]

        for kind, change in (("an empty list", empty), ("no list", bare)):
            found = reported(root, plant_tests(change, file), f"{file}: the scenario {name} evaluates nothing")
            checks |= {f"{name} with {kind}: {text}": ok for text, ok in found.items()}
    return checks


def one_of_two_lists_is_empty(root: Path) -> dict[str, bool]:
    def empty(document: dict[str, Any]) -> None:
        next(test for test in document["tests"] if test["name"] == "every_record_stops")["promql_expr_test"] = []

    return reported(root, plant_tests(empty, RECORD_TESTS), f"{RECORD_TESTS}: the scenario every_record_stops evaluates nothing")


def an_evaluation_names_an_alert_without_a_rule(root: Path) -> dict[str, bool]:
    """promtool reads an alert that no loaded rule defines as silent."""

    def rename(document: dict[str, Any]) -> None:
        next(test for test in document["tests"] if test["name"] == "six_observed_5xx")["alert_rule_test"].append({"eval_time": "1m", "alertname": "Misspelled"})

    def other_file(document: dict[str, Any]) -> None:
        document["tests"][0]["alert_rule_test"] = [{"eval_time": "1m", "alertname": "PolarisServerErrors"}]

    checks = reported(root, plant_tests(rename), "six_observed_5xx names the alert Misspelled, which no rule of its rule files defines")
    found = reported(root, plant_tests(other_file, PANEL_TESTS), "names the alert PolarisServerErrors, which no rule of its rule files defines")
    return checks | {f"a file that loads no alert rule: {text}": ok for text, ok in found.items()}


def a_fixture_file_or_scenario_escapes_the_check(root: Path) -> dict[str, bool]:
    """A file without a scenario, a scenario behind another one of its name and a rule behind another one of its name are never judged."""

    def none(document: dict[str, Any]) -> None:
        document["tests"] = []

    def twice(document: dict[str, Any]) -> None:
        document["tests"].insert(0, dict(document["tests"][0]))

    def unnamed(document: dict[str, Any]) -> None:
        document["tests"][0].pop("name")

    def second_rule(document: dict[str, Any]) -> None:
        rules = document["groups"][0]["rules"]
        rules.insert(0, {**rules[0], "expr": "vector(1)"})

    def new_file(tree: Path) -> None:
        (tree / "monitoring/promtool/new_test.yml").write_text("tests:\n- name: nothing\n", encoding="utf-8")

    checks: dict[str, bool] = {}
    for name, plant, expected in (
        ("no scenario", plant_tests(none, NEWEST_TESTS), f"{NEWEST_TESTS} holds no scenario"),
        ("one name for two", plant_tests(twice, PANEL_TESTS), f"{PANEL_TESTS}: a scenario needs a name of its own"),
        ("no name", plant_tests(unnamed, RECORD_TESTS), f"{RECORD_TESTS}: a scenario needs a name of its own"),
        ("two rules of one name", plant_tests(second_rule, PROMTOOL_RULES), "is defined twice"),
        ("a new file", new_file, "monitoring/promtool/new_test.yml: the scenario nothing evaluates nothing"),
    ):
        checks |= {f"{name}: {text}": ok for text, ok in reported(root, plant, expected).items()}
    return checks


def rule_fixture_differs_from_its_grafana_rule(root: Path) -> dict[str, bool]:
    return reported(
        root, lambda tree: edit(tree, RULE_ALERTS, 'volume="root"} < bool 0.15', 'volume="root"} < bool 0.25'), "of RootDiskLow differs from the Grafana rule"
    )


def grafana_rule_changes_without_its_rule_fixture(root: Path) -> dict[str, bool]:
    return reported(
        root,
        lambda tree: edit(tree, RULES_AIRFLOW, "import_errors > bool 0", "import_errors > bool 1"),
        "of AirflowDagImportErrors differs from the Grafana rule",
    )


def rule_fixture_lacks_a_first_event_rule(root: Path) -> dict[str, bool]:
    def drop(document: dict[str, Any]) -> None:
        document["groups"][0]["rules"] = [rule for rule in document["groups"][0]["rules"] if rule["alert"] != "AirflowTaskFailed"]

    return reported(root, plant_tests(drop, RULE_ALERTS), "AirflowTaskFailed has no promtool rule")


def rule_fixture_lacks_a_scenario(root: Path) -> dict[str, bool]:
    def drop(document: dict[str, Any]) -> None:
        document["tests"] = [test for test in document["tests"] if test["name"] != "old_failure_and_a_gap_of_three_hours"]

    return reported(root, plant_tests(drop, RULE_ALERT_TESTS), "lacks the scenario old_failure_and_a_gap_of_three_hours")


# Grafana replaces its interval variable with four scrape intervals at the least.
PANEL_INTERVAL = (counter_events.INTERVAL, "2m")
COUNTER = re.compile(r'\bcounter="([^"]+)"')
SUCCESS_RATE = (counter_events.OVERVIEW, "DAG run success rate, last 24 hours", "A")
FINISHED_RUNS = (counter_events.JOBS, "Runs finished in the last 24 hours, by job and outcome", "A")
KERNEL_KILLS = (counter_events.INFRASTRUCTURE, "Kernel OOM kills in the last hour", "A")


def rules_hold_the_built_queries(root: Path) -> dict[str, bool]:
    """Each rule on the events of a counter has the query that ``counter_events`` builds, and so has its promtool rule."""
    paths = [path.relative_to(root).as_posix() for path in (root / monitoring_files.ALERTING).glob("rules_*.yml")]
    found = monitoring_files.queries_of(paths, root, [])
    documents = [yaml.safe_load((root / name).read_text(encoding="utf-8")) for name in (PROMTOOL_RULES, RULE_ALERTS)]
    mirrors = {rule["alert"]: rule["expr"] for document in documents for group in document["groups"] for rule in group["rules"]}
    built = counter_events.rules()
    checks = {"nine rules read the records": len(built) == 9}
    return checks | {f"{title} has the built query": found[title][0] == query and mirrors[title] == f"({query}) > 0" for title, query in built.items()}


def panel_fixture_evaluates_the_dashboard_targets(root: Path) -> dict[str, bool]:
    """The dashboards hold every target that ``counter_events`` builds, and the promtool file evaluates each one in the states that ``rate`` misreads."""
    built = counter_events.targets()
    tracked = {
        (path.name, str(panel.get("title")), str(target.get("refId"))): str(target.get("expr"))
        for path in (root / monitoring_files.DASHBOARDS).glob("*.json")
        for _, panel in monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8")))
        for target in panel.get("targets", [])
    }
    query = {key: expression.replace(*PANEL_INTERVAL) for key, expression in built.items()}
    share, runs, kills = query[SUCCESS_RATE], query[FINISHED_RUNS], query[KERNEL_KILLS]
    gated = set(query.values()) - {runs, kills}
    recorded = gated - {share}
    filled = {expression for expression in recorded if "vector(0)" in expression}
    graphs = {query[key] for key in built if counter_events.INTERVAL in built[key]} | filled
    long = recorded - graphs
    shares = {expression for expression in filled if "/ (sum(" in expression}
    statuses = {expression for expression in graphs if "by (status)" in expression}
    outcomes = {expression for expression in recorded if re.search(r"by \([a-z_, ]*\b(?:status|code|state|result|outcome)\)", expression)}
    started = {name for name, job in counter_events.COUNTERS.items() if job in counter_events.STARTED}
    restarted = {expression for expression in graphs if set(COUNTER.findall(expression)) <= started}
    document, stopped = (yaml.safe_load((root / name).read_text(encoding="utf-8")) for name in (PANEL_TESTS, RECORD_TESTS))
    tests = {test["name"]: test.get("promql_expr_test", []) for test in [*document["tests"], *stopped["tests"]]}
    read = {name for expression in [*built.values(), *counter_events.rules().values()] for name in COUNTER.findall(expression)}

    def evaluated(name: str, shows: Callable[[list[float]], bool], at: str = "") -> set[str]:
        """The targets whose wanted values in a test have a property, at one time or at any. A blank panel has no value."""
        steps = [step for step in tests[name] if step["expr"] in query.values() and at in ("", step["eval_time"])]
        return {step["expr"] for step in steps if shows([sample["value"] for sample in step.get("exp_samples", [])])}

    def event(values: list[float]) -> bool:
        return any(value > 0 for value in values)

    def events_only(values: list[float]) -> bool:
        return bool(values) and min(values) > 0

    def zero(values: list[float]) -> bool:
        return values == [0]

    def blank(values: list[float]) -> bool:
        return not values

    steps = [step for test in document["tests"] for step in test["promql_expr_test"]]
    elsewhere = {step["expr"] for test in stopped["tests"] for step in test.get("promql_expr_test", [])} - {counter_events.not_recorded()}
    stop, failures = "every_record_stops", "recorded_failures_show_after_every_record_stops"
    down, first = "graphs_show_a_steady_rate_and_recorded_events_only_while_the_scrape_is_down", "the_first_window_of_a_new_target_shows_its_failures"
    raw = "a_zero_of_a_count_without_records_needs_an_answered_scrape"
    return {
        "the table is complete": [len(found) for found in (built, recorded, graphs, filled, long, shares, statuses, outcomes)] == [27, 24, 16, 13, 8, 3, 2, 7],
        "each panel reads the records of one counter, its gate included": all(len(set(COUNTER.findall(expression))) == 1 for expression in gated),
        "every recorded counter is read and every read counter is recorded": read == set(counter_events.COUNTERS),
        "the test file loads the records at their interval": (document["rule_files"], document["evaluation_interval"]) == ([RECORDS], counter_events.TIMING[0]),
        "a panel shows its value for 70 seconds after the last record": evaluated(stop, bool, "11m10s") == gated,
        "a healthy event shows for 70 seconds after the last record": evaluated(stop, event, "11m10s") == outcomes | {share},
        "a panel shows no zero and no healthy event after 71 seconds": evaluated(stop, blank, "11m11s") == gated,
        "a panel shows a recorded failure after the records stop": evaluated(failures, events_only, "11m11s") == recorded,
        "the success rate of failed runs is zero for 70 seconds and then blank": (evaluated(failures, zero, "11m10s"), evaluated(failures, blank, "11m11s"))
        == ({share}, {share}),
        "a graph shows a failure in the first window of a target": all(evaluated(first, events_only, at) == graphs for at in ("30s", "1m45s")),
        "a graph shows a recorded event while its scrape is down": evaluated(down, events_only, "21m") == graphs,
        "a graph has no zero before its first window": evaluated("graphs_are_blank_before_the_first_window_has_a_scrape_at_its_start", blank) == filled,
        "a share is blank without a request": evaluated("shares_are_blank_without_a_request", blank) & filled == shares,
        "an old count is zero": evaluated("an_old_count_reads_as_zero", zero) == graphs - statuses,
        "a failed scrape adds no event": evaluated("a_failed_scrape_at_the_start_of_the_window_adds_no_event", zero) == filled - shares,
        "a count without records shows no zero while its scrape is down": (evaluated(raw, blank), evaluated(raw, events_only, "10m30s")) == ({kills}, {runs}),
        "a kernel kill shows while its scrape is down": evaluated("a_kernel_kill_shows_while_the_scrape_is_down", events_only) == {kills},
        "a graph shows a failure in an outage longer than its window": bool(
            evaluated("a_graph_shows_a_failure_in_an_outage_longer_than_its_window", event) & graphs
        ),
        "a graph and a count show a first failure after a failed scrape at the start of the window": len(
            evaluated("a_first_failure_after_a_failed_scrape_at_the_start_of_the_window_counts", event)
        )
        == 2,
        "events before and after a restart add up": bool(evaluated("events_before_and_after_a_restart_in_one_window_add_up", event) & long),
        "the dashboards hold every target of the table": all(tracked.get(key) == expression for key, expression in built.items()),
        "each evaluated expression is a target": {step["expr"] for step in steps} == set(query.values()) and elsewhere == gated,
        "a graph is blank while its scrape is down": evaluated(down, blank, "26m") == graphs,
        "a graph without an event is blank while its scrape is down": evaluated("graphs_show_a_true_zero_without_a_failing_series", blank, "21m") == filled,
        "a graph shows zero without an event": evaluated("graphs_show_a_true_zero_without_a_failing_series", zero) == filled,
        "a graph shows a first failure beside an older counter": evaluated("a_first_failure_beside_an_older_counter_counts", event) == graphs,
        "a graph shows a counter with one sample": evaluated("a_counter_seen_once_counts", event) == graphs,
        "a graph shows a return with the old count": evaluated("a_counter_that_returns_with_its_old_count_counts", event) == graphs,
        "a start time shows a short restart": evaluated("a_restart_between_two_scrapes_counts_with_a_start_time", event) == restarted,
        "a count shows a first failure": evaluated("a_first_failure_counts_as_one_event", event) == long,
        "a count shows the first count of a young process": evaluated("the_first_count_of_a_young_process_counts_once", event) == long,
        "a count shows no old failure": evaluated("an_old_failure_does_not_count_after_an_outage", zero) == long,
        "a count shows a failure in an outage": evaluated("a_failure_during_an_outage_longer_than_the_window_counts", event) == long,
        "a count shows a return with the old count": evaluated("a_failure_after_a_restart_at_the_same_count_counts", event) == long,
        "the success rate counts a failure after a restart": evaluated("a_failed_run_after_a_restart_lowers_the_success_rate", event) == {share},
        "a finish time is one run": evaluated("a_finish_time_counts_when_it_lies_in_the_window", event) == {runs},
    }


def notification_rule_has_an_invalid_function_call(root: Path) -> dict[str, bool]:
    return reported(root, lambda tree: edit(tree, RULES, 'fold="events"}[15m])', 'fold="events"}[15m], 99)'), "not a valid PromQL query")


def known_list_lacks_the_process_start_time(root: Path) -> dict[str, bool]:
    listed = json.loads((root / "monitoring/known_metrics.json").read_text(encoding="utf-8"))

    def plant(tree: Path) -> None:
        for _list in counter_events.STARTED:
            edit(tree, "monitoring/known_metrics.json", '"process_start_time_seconds"', '"process_start_seconds"')

    checks = {f"{job} exposes its start time": "process_start_time_seconds" in listed[job]["metrics"] for job in counter_events.STARTED}
    return checks | reported(root, plant, "process_start_time_seconds")


def tracked_queries(root: Path) -> list[str]:
    found: list[str] = []
    for path in sorted((root / "monitoring/grafana/dashboards").glob("*.json")):
        panels = monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8")))
        found += [str(target["expr"]) for _, panel in panels for target in panel.get("targets", []) if target.get("expr")]
    for path in sorted((root / "monitoring/grafana/provisioning/alerting").glob("rules_*.yml")):
        for group in yaml.safe_load(path.read_text(encoding="utf-8"))["groups"]:
            found += [str(step["model"]["expr"]) for rule in group["rules"] for step in rule["data"] if step["model"].get("expr")]
    return found


def rejected(text: str, reason: str) -> bool:
    """True when the shape check refuses the text and its message holds the reason."""
    try:
        promql_subset.validate(text)
    except promql_subset.Unsupported as error:
        return reason in str(error)
    return False


def valid(text: str) -> bool:
    try:
        promql_subset.validate(text)
    except promql_subset.Unsupported:
        return False
    return True


def accepted(text: str, kind: str) -> bool:
    try:
        return promql_subset.validate(text) == kind
    except promql_subset.Unsupported:
        return False


def shape_check_reads_the_tracked_queries(root: Path) -> dict[str, bool]:
    found = tracked_queries(root)
    return {
        "every tracked dashboard and rule query has a valid shape": all(valid(query) for query in found),
        "the tracked queries are many": len(found) > 150,
    }


def shape_check_accepts_the_forms_the_rules_use(root: Path) -> dict[str, bool]:
    return {
        "a comparison with bool over an aggregation of an increase": accepted('sum(increase(x{a="b"}[15m])) > bool 0', "vector"),
        "unless with an offset": accepted("x unless x offset 15m", "vector"),
        "a quantile over a sum by le": accepted("histogram_quantile(0.95, sum by (le) (rate(b[5m])))", "vector"),
        "topk over a grouped sum": accepted("topk(10, sum by (a) (x))", "vector"),
        "vector matching with on": accepted("(x > 0) and on (instance) (time() - y < 900)", "vector"),
        "a function over a window with an offset": accepted("last_over_time(x:y:z[1d] offset 1h)", "vector"),
        "a vector filled with or": accepted("(sum(x) > bool 0) or vector(0)", "vector"),
        "a number": accepted("0.95", "scalar"),
        "a duration as a number": accepted("sum(increase(x[2m])) / 2m", "vector") and accepted("time() - $__rate_interval", "scalar"),
        "a new label from a fixed text": accepted('max without (part) (label_replace(x, "part", "a", "", "") or y)', "vector"),
        "a sum over time": accepted("timestamp(x) >= on (b) group_left () sum_over_time(up[1h])", "vector"),
    }


def shape_check_rejects_invalid_calls(root: Path) -> dict[str, bool]:
    return {
        "increase with an extra argument": rejected("increase(x[15m], 99)", "takes 1 argument"),
        "increase of an instant vector": rejected("increase(x)", "needs a range vector"),
        "sum with two arguments": rejected("sum(x, y)", "takes 1 argument"),
        "topk with one argument": rejected("topk(x)", "takes 2 arguments"),
        "a quantile whose first argument is a vector": rejected("histogram_quantile(x, y)", "needs a number"),
        "a range vector in an operator": rejected("x[5m] + 1", "range vector"),
        "a function that the check does not know": rejected('label_join(x, "a", "b", "c")', "is not supported"),
        "label_replace without its texts": rejected('label_replace(x, "a")', "takes 5 arguments"),
        "label_replace with a number for a text": rejected('label_replace(x, 1, "b", "c", "d")', "needs a text"),
        "a text in an operator": rejected('x == "a"', "a text cannot be an operand"),
        "a text as the query": rejected('"a"', "ends in a text"),
        "a text with a sign": rejected('-"a"', "a text cannot take a sign"),
        "a comparison of two numbers without bool": rejected("1 > 2", "needs bool"),
        "a set operator with a number": rejected("rate(x[5m]) or 1", "set operators need vectors"),
        "an aggregation without its argument": rejected("sum by (a)", "expected"),
        "two arguments with no comma between them": rejected("topk(5 x)", "between call arguments"),
        "a trailing comma after the last argument": rejected("topk(5, x,)", "between call arguments"),
        "an empty argument between two commas": rejected("topk(5,, x)", "between call arguments"),
        "a call that opens with a comma": rejected("sum(, x)", "between call arguments"),
        "a query that ends in a range vector": rejected("x[5m]", "range vector"),
        "a subquery": rejected("x[5m:1m]", "expected") and rejected("sum_over_time((x)[1h:5m])", "found ["),
    }


def shape_check_follows_the_labels_of_a_result(root: Path) -> dict[str, bool]:
    metrics = {"a": frozenset({"job", "instance", "source"}), "b": frozenset({"job", "instance", "service", "probe"}), "le": frozenset({"le", "job"})}

    def labels(text: str) -> set[str]:
        return set(promql_subset.result_labels(text, lambda name: metrics.get(name, frozenset())))

    return {
        "a comparison with a number keeps every label": labels("a == bool 0") == {"job", "instance", "source"},
        "by keeps the named labels that exist": labels("max by (source, other) (a) == bool 0") == {"source"},
        "without drops the named labels": labels("sum without (job) (a)") == {"instance", "source"},
        "an aggregation with no grouping keeps none": labels("sum(increase(a[1h])) > bool 0") == set(),
        "topk keeps every label": labels("topk(5, a)") == {"job", "instance", "source"},
        "one-to-one matching on labels keeps only those": labels("a * on (job) b") == {"job"} and labels("a * on () b") == set(),
        "one-to-one matching ignoring labels drops those": labels("a / ignoring (source) b") == {"job", "instance"},
        "group_left keeps the left side and what it gains": labels("a * on (job) group_left (probe) b") == {"job", "instance", "source", "probe"},
        "group_right keeps the right side": labels("a * on (job) group_right () b") == {"job", "instance", "service", "probe"},
        "and and unless keep the left side": labels("a and on (job) b") == labels("a unless b") == {"job", "instance", "source"},
        "or keeps both sides": labels("sum by (source) (a) or max by (service) (b)") == {"source", "service"},
        "label_replace adds its label": labels('label_replace(a, "part", "x", "", "")') == {"job", "instance", "source", "part"},
        "without drops the added label": labels('max without (part) (label_replace(a, "part", "x", "", ""))') == {"job", "instance", "source"},
        "a quantile drops le": labels("histogram_quantile(0.95, le)") == {"job"},
        "absent, vector and scalar keep none": labels("absent(a) or vector(1)") == set() and labels("sum(a) / scalar(b)") == set(),
    }


def shape_check_compares_a_query_with_a_shape(root: Path) -> dict[str, bool]:
    pushed = frozenset({"p", "q"})

    def fits(text: str, shape: str) -> bool:
        return promql_subset.has_shape(text, shape, pushed)

    judged = "max BY (SCRAPED COMPARE bool NUMBER)"
    ratio = "max(SCRAPED / OTHER < bool NUMBER)"
    repeated = "max(SCRAPED unless SCRAPED offset WINDOW)"
    return {
        "a metric, a comparison and a number": fits("max(a == bool 0)", judged) and fits('max(a{b="c",d!="e"} >= bool 0.5)', judged),
        "a by clause or none": fits("max by (b, c) (a > bool 1)", judged),
        "spaces do not matter": fits("max  by(b)( a>bool 1 )", judged),
        "a without clause is no by clause": not fits("max without (b) (a > bool 1)", judged),
        "a clause after the argument": not fits("max(a > bool 1) by (b)", judged),
        "another aggregation": not fits("min(a > bool 1)", judged),
        "a comparison that filters": not fits("max(a > 1)", judged),
        "a sign": not fits("max(a > bool -1)", judged),
        "an offset": not fits("max(a offset 5m > bool 1)", judged),
        "a metric in the place of the number": not fits("max(a > bool c)", judged),
        "a set operation inside": not fits("max((a > bool 1) unless on (b) (a == 0))", judged),
        "a set operation at the end": not fits("max(a > bool 1) or c", judged),
        "a text that ends early": not fits("max(a)", judged),
        "a matcher on the instance": not fits('max(a{instance="b"} > bool 1)', judged) and not fits('max(a{b="c",instance!="d"} > bool 1)', judged),
        "a pushed metric is not a scraped one": not fits("max(p > bool 1)", judged) and fits("max(p) > bool 1", "max(PUSHED) > bool NUMBER"),
        "a scraped metric is not a pushed one": not fits("max(a) > bool 1", "max(PUSHED) > bool NUMBER"),
        "two words can stand for two metrics": fits("max(a / c < bool 1)", ratio),
        "a word that occurs twice stands for one text": fits("max(a unless a offset 5m)", repeated) and not fits("max(a unless c offset 5m)", repeated),
        "the matchers belong to the text": not fits('max(a{b="c"} unless a offset 5m)', repeated),
        "a window is a duration": fits("rate(a[5m])", "rate(SCRAPED[WINDOW])") and not fits("a > 5", "SCRAPED > WINDOW"),
        "another metric than the named one": not fits("max(a) > bool 1", "max(c) > bool 1"),
        "a query that is not valid is refused": rejected("max(a", "expected"),
    }


def shape_module_evaluates_nothing(root: Path) -> dict[str, bool]:
    """The module checks syntax and shape only, so no Python code in it claims what Prometheus returns."""
    return {f"the module has no {name}": not hasattr(promql_subset, name) for name in ("Engine", "Series", "fires", "evaluate", "increase", "quantile")}


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "service_alert_fixtures_are_tied_to_the_rules": committed_fixtures_are_tied_to_the_rules,
    "service_alert_promtool_rule_query_differs_from_the_grafana_rule": promtool_rule_query_differs_from_the_grafana_rule,
    "service_alert_grafana_rule_changes_without_its_promtool_rule": grafana_rule_changes_without_its_promtool_rule,
    "service_alert_promtool_rule_is_missing": promtool_rule_is_missing,
    "service_alert_promtool_scenario_is_dropped": promtool_scenario_is_dropped,
    "service_alert_promtool_rule_never_stays_silent": promtool_rule_never_stays_silent,
    "service_alert_promtool_rule_never_fires": promtool_rule_never_fires,
    "service_alert_promtool_test_names_another_rule_file": promtool_test_names_another_rule_file,
    "service_alert_promtool_test_evaluates_the_records_at_another_interval": promtool_test_evaluates_the_records_at_another_interval,
    "service_alert_stopped_records_have_no_scenario": stopped_records_have_no_scenario,
    "service_alert_a_stop_of_the_records_shows_in_the_named_times": a_stop_of_the_records_shows_in_the_named_times,
    "service_alert_a_scenario_evaluates_nothing": a_scenario_evaluates_nothing,
    "service_alert_one_of_two_lists_is_empty": one_of_two_lists_is_empty,
    "service_alert_an_evaluation_names_an_alert_without_a_rule": an_evaluation_names_an_alert_without_a_rule,
    "service_alert_a_fixture_file_or_scenario_escapes_the_check": a_fixture_file_or_scenario_escapes_the_check,
    "service_alert_rule_fixture_differs_from_its_grafana_rule": rule_fixture_differs_from_its_grafana_rule,
    "service_alert_grafana_rule_changes_without_its_rule_fixture": grafana_rule_changes_without_its_rule_fixture,
    "service_alert_rule_fixture_lacks_a_first_event_rule": rule_fixture_lacks_a_first_event_rule,
    "service_alert_rule_fixture_lacks_a_scenario": rule_fixture_lacks_a_scenario,
    "service_alert_notification_rule_has_an_invalid_function_call": notification_rule_has_an_invalid_function_call,
    "service_alert_known_list_lacks_the_process_start_time": known_list_lacks_the_process_start_time,
    "service_shape_check_reads_the_tracked_queries": shape_check_reads_the_tracked_queries,
    "service_shape_check_accepts_the_forms_the_rules_use": shape_check_accepts_the_forms_the_rules_use,
    "service_shape_check_rejects_invalid_calls": shape_check_rejects_invalid_calls,
    "service_shape_check_follows_the_labels_of_a_result": shape_check_follows_the_labels_of_a_result,
    "service_shape_check_compares_a_query_with_a_shape": shape_check_compares_a_query_with_a_shape,
    "service_alert_rules_hold_the_built_queries": rules_hold_the_built_queries,
    "service_panel_fixture_evaluates_the_dashboard_targets": panel_fixture_evaluates_the_dashboard_targets,
    "service_shape_module_evaluates_nothing": shape_module_evaluates_nothing,
}
