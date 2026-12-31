"""Cases for the grouping identity of the job metrics.

The six model sets run as the features family and the train, promote and serve tasks run once per model or HAI type, so each instance pushes under its own
grouping key: ``model_set`` (m1 to m6) or ``job_type`` (a HAI type). A query that aggregates job series by ``job`` and ``phase`` alone would merge the instances
again: a later success of one would hide the failure of another. Every alert expression and dashboard expression that groups or matches by ``job`` and ``phase``
must keep both keys. A planted copy of an old expression must be found, so the case can fail.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from scripts.infrastructure import monitoring_files, newest_group

ALERTS = "monitoring/grafana/provisioning/alerting"
DASHBOARDS = "monitoring/grafana/dashboards"
GROUPING = re.compile(r"\b(?:by|on|ignoring|without)\s*\(([^)]*)\)")


def expressions(root: Path) -> list[tuple[str, str]]:
    """Every PromQL expression of the alert rules and the dashboards, with where it is."""
    found: list[tuple[str, str]] = []
    for path in sorted((root / ALERTS).glob("rules_*.yml")):
        document = monitoring_files.yaml.safe_load(path.read_text(encoding="utf-8"))
        for group in document.get("groups", []):
            for rule in group.get("rules", []):
                for step in rule.get("data", []):
                    expr = step.get("model", {}).get("expr")
                    if isinstance(expr, str):
                        found.append((f"{path.name} {rule.get('title')}", expr))
    for path in sorted((root / DASHBOARDS).glob("*.json")):
        for _, panel in monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8"))):
            for target in panel.get("targets", []):
                if isinstance(target.get("expr"), str):
                    found.append((f"{path.name} {panel.get('title')}", target["expr"]))
    return found


def drops_the_model_set(expr: str) -> bool:
    """True when the expression groups or matches by job and phase and one of those lists lacks ``model_set`` or ``job_type``."""
    for names in GROUPING.findall(expr):
        words = {word.strip() for word in names.split(",")}
        if {"job", "phase"} <= words and not {"model_set", "job_type"} <= words:
            return True
    return False


def every_job_and_phase_grouping_keeps_the_model_set(root: Path) -> dict[str, bool]:
    found = expressions(root)
    broken = [where for where, expr in found if drops_the_model_set(expr)]
    jobs = [where for where, expr in found if "hai_job_" in expr]
    return {
        "the alert rules and dashboards were read": len(found) > 40 and bool(jobs),
        "no expression groups or matches by job and phase without the model set": broken == [],
    }


def the_old_expressions_are_found_by_the_check(root: Path) -> dict[str, bool]:
    old: list[str] = [
        'max by (job, phase) (hai_job_finish_timestamp_seconds{outcome="succeeded"})',
        "a > bool on (job, phase) (b)",
    ]
    fixed: list[Any] = [
        'max by (job, phase, model_set, job_type) (hai_job_finish_timestamp_seconds{outcome="succeeded"})',
        "sum by (job, outcome) (changes(hai_job_finish_timestamp_seconds[24h]))",
    ]
    return {
        "a grouping by job and phase alone is found": all(drops_the_model_set(expr) for expr in old),
        "a grouping that keeps the model set, or has no phase, is not": not any(drops_the_model_set(expr) for expr in fixed),
    }


NEWEST = {
    "hai_spark_tasks_failed": "hai_spark_poll_timestamp_seconds",
    "hai_spark_tasks_completed": "hai_spark_poll_timestamp_seconds",
    "hai_spark_jobs_completed": "hai_spark_poll_timestamp_seconds",
    "hai_spark_jobs_failed": "hai_spark_poll_timestamp_seconds",
    "hai_dbt_tests": "hai_job_finish_timestamp_seconds",
    "hai_dbt_models": "hai_job_finish_timestamp_seconds",
    "hai_quality_checks_failed": "hai_job_finish_timestamp_seconds",
    "hai_quality_checks_run": "hai_job_finish_timestamp_seconds",
    "hai_quality_checks_warned": "hai_job_finish_timestamp_seconds",
    "hai_drift_triggered": "hai_job_finish_timestamp_seconds",
    "hai_drift_share": "hai_job_finish_timestamp_seconds",
    "hai_drift_features_drifted": "hai_job_finish_timestamp_seconds",
    "hai_drift_current_rows": "hai_job_finish_timestamp_seconds",
    "hai_drift_status": "hai_job_finish_timestamp_seconds",
    "hai_drift_unmonitored": "hai_job_finish_timestamp_seconds",
}


# The results that the alert rules read by the finish time. The dashboards read them in their own forms (``newest_group``).
RULE_NEWEST = {
    "hai_publisher_files_missing": "hai_job_finish_timestamp_seconds",
    "hai_bronze_stage_skipped_tables": "hai_job_finish_timestamp_seconds",
}


def reads_every_run(expr: str, results: Mapping[str, str] = NEWEST) -> bool:
    """True when the expression reads a result of a finished run (not the running group) without selecting the newest run by its timestamp."""
    for metric, stamp in results.items():
        if re.search(rf"\b{metric}\b", expr) and 'outcome="running"' not in expr and not re.search(rf"max by \([^)]*\) \({stamp}", expr):
            return True
    return False


def failure_and_latest_run_expressions_read_only_the_newest_run(root: Path) -> dict[str, bool]:
    """A failed run's group stays in the Pushgateway until a later run of the same job replaces it, and the groups of the outcomes are separate, so a
    failure followed by a success leaves the old failure in place. Each rule and panel that reads these results keeps only the
    group with the newest poll or finish time of its job, phase and instance."""
    found = expressions(root)
    broken = [where for where, expr in found if reads_every_run(expr)]
    reads = [where for where, expr in found if any(metric in expr for metric in NEWEST)]
    rules = [(where, expr) for where, expr in found if where.startswith("rules_") and any(metric in expr for metric in RULE_NEWEST)]
    return {
        "the rules and panels that read these results were found": len(reads) >= 12,
        "every one of them selects the newest run": broken == [],
        "the rules on missing files and skipped tables select it too": len(rules) == len(RULE_NEWEST)
        and not any(reads_every_run(expr, RULE_NEWEST) for _, expr in rules),
        "an expression with no selection is found by the check": reads_every_run('max(hai_spark_tasks_failed{outcome!="running"})'),
        "an expression with the selection is not": not reads_every_run(
            "x and on (job) (hai_spark_poll_timestamp_seconds == on (job) group_left () max by (job) (hai_spark_poll_timestamp_seconds)) or "
            "hai_spark_tasks_failed"
        ),
    }


def the_drift_panels_name_the_model(root: Path) -> dict[str, bool]:
    """Each model has its own drift group, so a panel that groups by HAI type alone shows the maximum of the six models under one name."""
    found = {title: value for (file, title, _), value in dashboard_targets(root).items() if file == "hai_drift.json"}
    return {
        "the drift dashboard has its panels": len(found) >= 7,
        **{
            f"{title}: groups by the model, names it and reads the scheduled checks only": "max by (model_set" in expr
            and "{{model_set}}" in legend
            and 'job_type=""' in expr
            for title, (expr, legend) in found.items()
        },
    }


FIXTURE = "monitoring/promtool/dashboard_newest_run_test.yml"
# The metrics that the dashboards read from the newest group of a job. The alert rules that read some of them are in ``RULE_NEWEST``.
PUSHED_RESULTS = (
    "hai_feature_set_online_mode",
    "hai_feature_release_result",
    "hai_training_holdout_rmse",
    "hai_training_selected",
    "hai_training_challenger_registered",
    "hai_research_candidate_rmse",
    "hai_research_challenger",
    "hai_research_production_version",
    "hai_canary_result",
    "hai_promotion_executed",
    "hai_promotion_version",
    "hai_promotion_notice",
)
# Each fixture test names the dashboard targets whose expressions it evaluates, in order: the file, the panel title and the target.
FEATURE, MODELS = newest_group.FEATURE, newest_group.MODELS
HOLDOUT, SELECTED, REGISTERED = (
    "Holdout RMSE, by HAI type, model and slot",
    "Selected slot, by HAI type and model",
    "Challenger registered by the fit",
)
VERSION, CANARY, EXECUTED, NOTICE = (
    "Production version at research, by HAI type",
    "Canary decision, by HAI type",
    "Executed promotions and rollbacks, by HAI type",
    "Owner notice verdict, by HAI type",
)
JOBS, SPARK_TASKS, SPARK_JOBS, SPARK_NOW = (
    "hai_jobs.json",
    "Spark tasks completed and failed in the latest bronze load",
    "Spark jobs completed and failed in the latest bronze load",
    "Spark tasks and stages running now",
)
FIXTURE_TARGETS = {
    "feature_store_online_mode_reads_the_newest_group_that_reports_it": [(FEATURE, "Online mode of the latest publish, by feature set", "A")],
    "models_holdout_rmse_reads_one_group_and_breaks_no_tie_by_guessing": [(MODELS, HOLDOUT, "A")],
    "models_selected_slot_is_blank_when_the_newest_group_has_none": [(MODELS, SELECTED, "A")],
    "models_challenger_registered_reads_the_newest_group_only": [(MODELS, REGISTERED, "A")],
    "models_production_version_is_blank_when_the_newest_group_has_none": [(MODELS, VERSION, "A")],
    "models_refused_canary_shows_the_attempt_and_labels_the_older_decision": [(MODELS, CANARY, ref) for ref in "ACD"],
    "models_failed_promotion_attempt_labels_the_older_action_and_version": [(MODELS, EXECUTED, ref) for ref in "ABCDE"],
    "models_owner_notice_reads_the_newest_group": [(MODELS, NOTICE, ref) for ref in "ACD"],
    "feature_store_host_start_reload_keeps_each_set_when_another_set_fails": [(FEATURE, "Result of the reload at host start, by feature set", "A")],
    "jobs_spark_tasks_are_blank_when_the_newest_outcome_is_unknown": [(JOBS, SPARK_TASKS, ref) for ref in "AB"],
    "jobs_spark_jobs_of_a_load_after_an_unknown_outcome_show": [(JOBS, SPARK_JOBS, ref) for ref in "AB"],
    "jobs_spark_running_group_shows_only_while_its_poll_is_the_newest": [(JOBS, SPARK_NOW, ref) for ref in "AB"],
}


def dashboard_targets(root: Path) -> dict[tuple[str, str, str], tuple[str, str]]:
    """Every dashboard target as (file, panel title, ref ID) to (expression, legend)."""
    found = {}
    for path in sorted((root / DASHBOARDS).glob("*.json")):
        for _, panel in monitoring_files.panels_of(json.loads(path.read_text(encoding="utf-8"))):
            for target in panel.get("targets", []):
                found[(path.name, str(panel.get("title")), str(target.get("refId")))] = (str(target.get("expr")), str(target.get("legendFormat")))
    return found


def result_panels_read_one_newest_group(found: dict[tuple[str, str, str], tuple[str, str]]) -> list[str]:
    """The problems of the targets that read a pushed result: each must be exactly the expression and legend that ``newest_group`` builds, and no other
    target may read one of these metrics or the shared feast group for a reload."""
    expected = newest_group.targets()
    problems = [f"{key}: is not the expected target" for key, value in expected.items() if found.get(key) != value]
    for key, (expr, _) in found.items():
        if key not in expected and any(re.search(rf"\b{metric}\b", expr) for metric in (*PUSHED_RESULTS, "hai_feature_reload_result")):
            problems.append(f"{key}: reads a pushed result outside the expected targets")
    return problems


def dashboard_result_panels_keep_the_newest_reporting_group(root: Path) -> dict[str, bool]:
    found = dashboard_targets(root)
    parent = dict(found)
    parent[(MODELS, REGISTERED, "A")] = (found[(MODELS, REGISTERED, "A")][0].replace("== on", "!= on", 1), "{{hai_type}} {{model}}")
    parent[(MODELS, NOTICE, "A")] = ("max by (hai_type, verdict) (hai_promotion_notice)", "{{hai_type}} {{verdict}}")
    return {
        "the expected targets were found": len(newest_group.targets()) == 19 and all(key in found for key in newest_group.targets()),
        "every target that reads a pushed result is the expected expression and legend": result_panels_read_one_newest_group(found) == [],
        "an inverted comparison in one target is found": any("Challenger registered" in problem for problem in result_panels_read_one_newest_group(parent)),
        "the parent expression of the owner notice is found": any("Owner notice" in problem for problem in result_panels_read_one_newest_group(parent)),
        "the panel of the promoted version also shows the versions that the API serves": found.get((MODELS, EXECUTED, "F"))
        == ("max by (hai_type, role) (hai_api_served_version)", "API {{role}} {{hai_type}} version"),
        "a retained result is labelled last reported": all(
            legend.startswith("last reported ") for key, (_, legend) in found.items() if key[0] == MODELS and key[2] in ("D", "E")
        ),
    }


def each_promtool_test_evaluates_its_own_dashboard_targets(root: Path) -> dict[str, bool]:
    """Each test of the fixture is bound by name to its dashboard targets and evaluates exactly their expressions, in order. No expression is evaluated twice
    and a test that is bound to nothing is found. Every target of the owner-facing result panels is evaluated by a test."""
    document = monitoring_files.yaml.safe_load((root / FIXTURE).read_text(encoding="utf-8"))
    targets = dashboard_targets(root)
    problems = []
    seen: list[str] = []
    for test in document["tests"]:
        steps = [step["expr"] for step in test["promql_expr_test"]]
        bound = FIXTURE_TARGETS.get(test["name"])
        if bound is None or any(key not in targets for key in bound):
            problems.append(f"{test['name']}: not bound to dashboard targets")
        elif steps != [targets[key][0] for key in bound]:
            problems.append(f"{test['name']}: does not evaluate the expressions of {bound}")
        seen.extend(steps)
    evaluated = {key for keys in FIXTURE_TARGETS.values() for key in keys}
    return {
        "every test is bound to dashboard targets and evaluates their expressions": problems == [],
        "no expression is evaluated twice": len(seen) == len(set(seen)),
        "every bound test is in the fixture": set(FIXTURE_TARGETS) == {test["name"] for test in document["tests"]},
        "the challenger, notice, canary and executed targets are evaluated": {
            (MODELS, REGISTERED, "A"),
            (MODELS, NOTICE, "A"),
            (MODELS, CANARY, "A"),
            (MODELS, EXECUTED, "A"),
        }
        <= evaluated,
    }


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "jobs_failure_and_latest_run_expressions_read_only_the_newest_run": failure_and_latest_run_expressions_read_only_the_newest_run,
    "jobs_dashboard_result_panels_keep_the_newest_reporting_group": dashboard_result_panels_keep_the_newest_reporting_group,
    "jobs_each_promtool_test_evaluates_its_own_dashboard_targets": each_promtool_test_evaluates_its_own_dashboard_targets,
    "jobs_every_job_and_phase_grouping_keeps_the_model_set": every_job_and_phase_grouping_keeps_the_model_set,
    "jobs_the_drift_panels_name_the_model": the_drift_panels_name_the_model,
    "jobs_the_old_expressions_are_found_by_the_check": the_old_expressions_are_found_by_the_check,
}
