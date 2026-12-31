"""Synthetic E2E cases for the research action: the tests that need two models and the one challenger of a type, driven through the job entry point."""

from __future__ import annotations

import contextlib
import io
import json
import runpy
import shutil
import sys
from collections.abc import Callable
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from orchestration import training_contract
from scripts import metrics_push
from scripts.infrastructure.metrics_push_cases import StandIn
from scripts.training import aws_run_cases, job, job_inputs, promote_receipt, research_tests, run_tracking
from scripts.training import research as research_action
from scripts.training.job_action_cases import (
    BACKEND_DETAIL,
    BASE_RUN,
    BUNDLE,
    HAI_TYPE,
    LABEL,
    FileTracking,
    Fixture,
    Mapped,
    MlflowException,
    judged,
    promoted,
    require,
    run_promotion,
    standins,
    tracking_client_errors,
)
from scripts.training.job_cases import arguments_for, call, failure_of, listing, prepare
from scripts.training.models.common import Deadline, DeadlineExceeded, seed_for
from scripts.training.presigned_probe import ProbingClient

RESEARCH_RUN = "research_1234abcd"
RUNS = {model: training_contract.trained_run_id(BASE_RUN, model) for model in training_contract.PROMOTION_MODELS}
OTHER_RUNS = {"m3": "training_mixed_effects_1234abc3", "m6": training_contract.trained_run_id(BASE_RUN, "m6")}
LATER = "training_elastic_net_1234abc1"  # a training run of m2 on the base that readiness did not approve
NAME = f"hai_model_{HAI_TYPE}"
PARAMETERS = {"base_run": BASE_RUN, "population": "primary", "hai_types": [HAI_TYPE], "mlflow": "local"}


def finished_models(
    folder: Path,
    models: tuple[str, ...] = ("m1", "m2", "m4"),
    tracking: FileTracking | None = None,
    runs: dict[str, str] = RUNS,
    **options: dict[str, Any],
) -> tuple[FileTracking, dict[str, Fixture]]:
    """Run log_run and the promotion check of each model into one shared tracking store, the way separate model runs leave it."""
    tracking = tracking if tracking is not None else FileTracking(folder / "tracking")
    fixtures: dict[str, Fixture] = {}
    for position, model in enumerate(models):
        fixture = promoted(folder / model, run=runs[model], model=model, tracking=tracking, **options.get(model, {}))
        fixture.candidate = Mapped({row["spine_key"]: row[LABEL] + 0.01 * position for row in fixture.rows})
        code, _, error = run_promotion(fixture)
        require(code == 0, f"the promotion check of {model} failed: {error}")
        fixtures[model] = fixture
    return tracking, fixtures


def research(folder: Path, anchor: Fixture, opening: Callable[[str], Any] | None = None, run: str = RESEARCH_RUN, **changes: Any) -> tuple[int, str, str, Path]:
    """Run the research action on the shared store through the job entry point and return its result and output folder.

    ``opening`` replaces the store stand-in's ``open_store`` inside the run, so a case can drive the real ``run_tracking.open_store``.
    """
    work = prepare(folder, run_id=run)
    (work / "training_parameters.json").write_text(json.dumps(PARAMETERS | changes) + "\n")
    arguments = arguments_for("research", work)
    arguments[arguments.index("--run") + 1] = run
    with standins(anchor), contextlib.ExitStack() as stack:
        if opening is not None:
            stack.enter_context(mock.patch.object(run_tracking, "open_store", opening))
        code, out, error = call(arguments)
    return code, out, error, work / "out"


def parent_of(tracking: FileTracking, model: str) -> dict[str, Any]:
    """Return the parent run a model logged."""
    return next(run for run in tracking.parents().values() if run["tags"]["model"] == model)


def fresh_hospitals(rows: list[dict[str, Any]]) -> None:
    """Five hospitals appear only in the newest window, so they are holdout hospitals that the fixed-effects model never saw."""
    rows[:] = [row for row in rows if int(row["ccn"]) - 990000 >= 5 or row["window_year"] == 2023]


def research_cases(cases: Any, folder: Path) -> None:
    """The research action compares two models, chooses one challenger per type and refuses by name when the models are not all there."""

    def compares_and_chooses() -> None:
        tracking, fixtures = finished_models(folder / "all")
        code, out, error, output = research(folder / "all_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["base_run"] == BASE_RUN and document["runs"] == RUNS, f"runs: {document['runs']}")
        require(
            document["seen_only_comparison"]["status"] == "not_run" and document["seen_only_comparison"]["reason_code"] == "m6_missing",
            "no m6 run, no comparison",
        )
        require(document["rq1"]["joint_process"]["status"] == "fitted" and "p_value" in document["rq1"]["joint_process"], f"rq1: {document['rq1']}")
        require(
            document["rq1"]["process_vs_intercept_cmi"]["status"] == "fitted" and "rmse_improvement" in document["rq1"]["process_vs_intercept_cmi"],
            f"rq1 baseline: {document['rq1']}",
        )
        rq4 = document["rq4"]
        require(rq4["status"] == "fitted" and rq4["extra_degrees_of_freedom"] > 0 and 0 <= rq4["f_p_value"] <= 1 and len(rq4["interval"]) == 2, f"rq4: {rq4}")
        by_model = {item["model"]: item for item in document["promotion"]["candidates"]}
        require(set(by_model) == {"m1", "m2", "m4"}, f"candidates: {sorted(by_model)}")
        require(by_model["m1"]["verdict"] == "pass_baseline" and by_model["m1"]["eligible"], f"m1 has no baseline: {by_model['m1']}")
        eligible = [item for item in by_model.values() if item["eligible"]]
        require(len(eligible) == 3, f"m1, m2 and m4 pass the baseline: {by_model}")
        best = min(eligible, key=lambda item: item["rmse"])
        require(document["promotion"]["challenger"]["model"] == best["model"], f"challenger: {document['promotion']['challenger']}, best {best}")
        offline = document["promotion"]["challenger_predictions"]
        require(offline and all(key.count(":") == 1 for key in offline), f"the record holds no offline predictions of the challenger: {offline}")
        aliases = tracking.models[NAME]["aliases"]
        require(aliases == {"challenger": best["version"]}, f"aliases: {aliases}")
        logged = [run for run in tracking.active().values() if run["tags"].get("step_key") == "research"]
        require(
            len(logged) == 1 and logged[0]["tags"]["base_run"] == BASE_RUN and "rq4.f_statistic" in logged[0]["metrics"],
            "the research run is missing or incomplete",
        )

    def records_the_seen_only_comparison_of_the_six_models() -> None:
        tracking, fixtures = finished_models(folder / "seen", m1={"adjust": fresh_hospitals}, m2={"adjust": fresh_hospitals}, m4={"adjust": fresh_hospitals})
        for model, run in OTHER_RUNS.items():
            promoted(folder / f"seen_{model}", run=run, model=model, tracking=tracking, adjust=fresh_hospitals)
        code, _, error, output = research(folder / "seen_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["runs"] == RUNS and set(item["model"] for item in document["promotion"]["candidates"]) == {"m1", "m2", "m4"}, "promotion changed")
        record = document["seen_only_comparison"]
        require(record["status"] == "fitted" and record["comparison_runs"] == {**RUNS, **OTHER_RUNS}, f"the comparison: {record}")
        require(
            (record["holdout_rows"], record["seen_rows"], record["unseen_rows"], record["seen_hospitals"], record["unseen_hospitals"]) == (48, 43, 5, 43, 5),
            f"the m6 counts: {record}",
        )
        models = record["models"]
        for model in ("m1", "m2", "m3", "m4", "m6"):
            require(models[model]["status"] == "fitted" and models[model]["seen_rows"] == 43, f"{model}: {models[model]}")
        require(
            models["m1"]["all_rows"] == 48 and "all_rmse" in models["m1"] and "seen_r2" in models["m1"],
            f"m1 lacks the all-row score beside the seen-only one: {models['m1']}",
        )
        require(models["m5"]["status"] == "not_run" and models["m5"]["reason_code"] == "run_missing", f"m5 has no run: {models['m5']}")
        logged = next(run for run in tracking.active().values() if run["tags"].get("step_key") == "research")
        require(
            "seen_only.models.m1.seen_rmse" in logged["metrics"] and "seen_only.unseen_rows" in logged["metrics"], f"metrics: {sorted(logged['metrics'])[:8]}"
        )
        again = research(folder / "seen_again", fixtures["m2"])
        require(
            again[0] == 0 and (again[3] / f"research_{HAI_TYPE}.json").read_bytes() == (output / f"research_{HAI_TYPE}.json").read_bytes(),
            "a rerun gave another record",
        )

    def six_models(name: str, **changes: Any) -> tuple[FileTracking, dict[str, Fixture]]:
        """m1 to m4 and m6 on a holdout with five hospitals that m6 never saw; ``changes`` replaces the row change of a named model."""
        options = {model: {"adjust": changes.get(model, fresh_hospitals)} for model in ("m1", "m2", "m4")}
        tracking, fixtures = finished_models(folder / name, m1=options["m1"], m2=options["m2"], m4=options["m4"])
        for model, run in OTHER_RUNS.items():
            promoted(folder / f"{name}_{model}", run=run, model=model, tracking=tracking, adjust=changes.get(model, fresh_hospitals))
        return tracking, fixtures

    def run_of(tracking: FileTracking, model: str) -> str:
        return next(run_id for run_id, run in tracking.parents().items() if run["tags"]["model"] == model)

    def refuses_a_legacy_m6_run_without_its_holdout_scope() -> None:
        tracking, fixtures = six_models("legacy_m6")
        tags = tracking.runs[run_of(tracking, "m6")]["tags"]
        for run, scope in (("research_1234abe4", None), ("research_1234abe5", "all_rows")):
            tags.pop("holdout_scope", None)
            if scope is not None:
                tags["holdout_scope"] = scope
            code, _, error, output = research(folder / f"legacy_m6_{run}", fixtures["m2"], run=run)
            require(code == 0, f"a legacy m6 run stopped the research: {error}")
            document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
            record = document["seen_only_comparison"]
            require(
                record["status"] == "not_run" and record["reason_code"] == "m6_scope_missing" and "seen_rows" not in record,
                f"an m6 run with holdout_scope {scope} was read as seen hospitals only: {record}",
            )
            require(record["comparison_runs"]["m6"] == OTHER_RUNS["m6"] and document["runs"] == RUNS, f"the runs it read: {record['comparison_runs']}")

    def reports_a_model_without_a_seen_row_as_not_comparable() -> None:
        def no_ownership(rows: list[dict[str, Any]]) -> None:
            fresh_hospitals(rows)
            for row in rows:
                if row["ccn"] == "990010" and row["window_year"] == 2023:
                    row["control_type_code"] = None

        _, fixtures = six_models("unowned", m3=no_ownership)
        code, _, error, output = research(folder / "unowned_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        record = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["seen_only_comparison"]
        require(record["status"] == "fitted" and record["seen_rows"] == 43, f"the comparison: {record}")
        models = record["models"]
        require(
            models["m3"]["status"] == "not_comparable" and models["m3"]["reason_code"] == "seen_rows_missing" and models["m3"]["missing_seen_rows"] == 1,
            f"m3 without a prediction for one m6 seen row: {models['m3']}",
        )
        require("seen_rmse" not in models["m3"], f"m3 was scored on fewer seen rows: {models['m3']}")
        for model in ("m1", "m2", "m4", "m6"):
            require(models[model]["status"] == "fitted" and models[model]["seen_rows"] == 43, f"{model}: {models[model]}")

    def names_a_table_the_tracking_server_cannot_send_without_its_detail() -> None:
        tracking, fixtures = six_models("unsent")
        original = tracking.download_artifacts
        targets = (
            (run_of(tracking, "m3"), research_action.HOLDOUT),
            (run_of(tracking, "m1"), research_action.SIDE),
            (run_of(tracking, "m2"), research_action.HOLDOUT),
            (run_of(tracking, "m6"), research_action.HOLDOUT),
        )

        def failing(target: tuple[str, str]) -> Callable[..., str]:
            def download(run_id: str, path: str, dst_path: str | None = None) -> str:
                if (run_id, path) == target:
                    raise MlflowException(BACKEND_DETAIL)
                return original(run_id, path, dst_path)

            return download

        results = []
        for run, target in zip(("research_1234abe6", "research_1234abe7", "research_1234abe8", "research_1234abe9"), targets, strict=True):
            with tracking_client_errors(), mock.patch.object(tracking, "download_artifacts", side_effect=failing(target)):
                results.append(research(folder / f"unsent_{run}", fixtures["m2"], run=run))
        code, _, error, output = results[0]
        require(code == 0, f"an optional table the server could not send stopped the research: {error}")
        text = (output / f"research_{HAI_TYPE}.json").read_text()
        entry = json.loads(text)["seen_only_comparison"]["models"]["m3"]
        require(entry["status"] == "not_run" and entry["reason_code"] == "table_unreadable" and "MlflowException" in entry["reason"], f"m3: {entry}")
        require(BACKEND_DETAIL not in text + error, "the record or the diagnostic repeats the tracking server's detail")
        code, _, error, output = results[3]
        require(code == 0, f"an m6 table the server could not send stopped the research: {error}")
        text = (output / f"research_{HAI_TYPE}.json").read_text()
        record = json.loads(text)["seen_only_comparison"]
        require(
            record["status"] == "not_run" and record["reason_code"] == "m6_unreadable" and "MlflowException" in record["reason"],
            f"an unreadable m6 table: {record}",
        )
        require("m6" in record["comparison_runs"] and "models" not in record, f"the unreadable m6 run is not named or a model was scored: {record}")
        require(BACKEND_DETAIL not in text + error, "the record or the diagnostic repeats the tracking server's detail for m6")
        for (code, _, error, output), name in zip(results[1:3], ("research_side_missing", "research_holdouts_differ"), strict=True):
            require(code == job.EXIT_FAILED and failure_of(error) == name and "MlflowException" in error, f"a required file: {code} {error}")
            require(BACKEND_DETAIL not in error and listing(output) == [], f"a required file's failure repeats the detail or wrote output: {error}")

    def records_a_labeled_regularized_rq4_beside_the_planned_one() -> None:
        tracking, fixtures = finished_models(folder / "regularized")
        first = research(folder / "regularized_research", fixtures["m2"])
        require(first[0] == 0, f"research failed: {first[2]}")
        document = json.loads((first[3] / f"research_{HAI_TYPE}.json").read_text())
        planned, regularized = document["rq4"], document["rq4_regularized"]
        planned_fields = ["bootstrap", "extra_degrees_of_freedom", "f_p_value", "f_statistic", "full_rmse", "holdout_rows", "interval"]
        planned_fields += ["likelihood_ratio", "likelihood_ratio_p_value", "reduced_rmse", "rmse_improvement", "status", "training_rows"]
        planned_fields += ["main_test", "improvement_p_value", "clustered_status", "clustered_reason", "clustered_reason_code"]
        require(sorted(planned) == sorted(planned_fields), f"the planned RQ4 result changed its fields: {sorted(planned)}")
        fit = {model: fixtures[model].folder / "in/fit" / BUNDLE for model in ("m1", "m2")}
        reduced_side = json.loads((fit["m1"] / "rq4_side.json").read_text())["rq4_reduced"]
        full_side = json.loads((fit["m2"] / "rq4_side.json").read_text())["rq4_full"]
        config = job_inputs.config_of(job_inputs.ROOT)
        settings = {"draws": planned["bootstrap"]["draws"], "confidence_level": planned["bootstrap"]["confidence_level"]}
        seed = seed_for(config["master_seed"], HAI_TYPE, "nested_bootstrap")
        with standins(fixtures["m2"]):
            again = research_tests.rq4_compare(reduced_side, full_side, settings, seed, Deadline.after(60))
        require(planned == again, f"the planned RQ4 result is not the unregularized comparison of the two sides: {planned} and {again}")
        require(regularized["status"] == "fitted" and regularized["comparison"] == "regularized_nested", f"rq4_regularized: {regularized}")
        require(
            regularized["reduced_model"] == "elastic_net_cms_only" and regularized["full_model"] == "elastic_net_all_sources",
            f"the regularized result is not labeled: {regularized}",
        )
        result = json.loads((fit["m2"] / "result.json").read_text())
        require(regularized["full_rmse"] == result["holdout_metrics"]["m2_elastic_net"]["rmse"], "the regularized full side is not the m2 Elastic Net")
        require(
            regularized["rmse_improvement"] == regularized["reduced_rmse"] - regularized["full_rmse"] and len(regularized["interval"]) == 2,
            f"improvement and interval: {regularized}",
        )
        require(regularized["bootstrap"] == planned["bootstrap"], "the regularized bootstrap uses other draws, confidence level or seed")
        require(
            regularized["holdout_rows"] == planned["holdout_rows"] and regularized["training_rows"] == planned["training_rows"],
            "other rows than the planned test",
        )
        require(
            regularized["reduced_selected"].keys() == {"alpha", "l1_ratio"} == regularized["full_selected"].keys() and regularized["tuning_grid"],
            f"each side's tuning is missing: {regularized}",
        )
        logged = [run for run in tracking.active().values() if run["tags"].get("step_key") == "research"]
        metrics = logged[0]["metrics"]
        require(
            "rq4_regularized.rmse_improvement" in metrics and "rq4.rmse_improvement" in metrics and "rq4_regularized.full_selected.alpha" in metrics,
            f"the research run does not hold both labeled results: {sorted(name for name in metrics if name.startswith('rq4'))}",
        )
        second = research(folder / "regularized_again", fixtures["m2"])
        require(second[0] == 0, f"the rerun failed: {second[2]}")
        require(
            (second[3] / f"research_{HAI_TYPE}.json").read_bytes() == (first[3] / f"research_{HAI_TYPE}.json").read_bytes(),
            "a rerun gave another record",
        )

    def refuses_a_regularized_side_with_another_grid() -> None:
        tracking, fixtures = finished_models(folder / "grid")
        run_id = next(run_id for run_id, run in tracking.parents().items() if run["tags"]["model"] == "m2")
        side = tracking.root / run_id / "bundle/rq4_side.json"
        document = json.loads(side.read_text())
        document["rq4_regularized_reduced"]["tuning_grid"] = {"alpha": [0.5], "l1_ratio": [0.5]}
        side.write_text(json.dumps(document))
        code, _, error, output = research(folder / "grid_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_rows_differ" and "tuning grid" in error, f"{code} {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def refuses_a_side_file_with_a_repeated_key() -> None:
        tracking, fixtures = finished_models(folder / "repeated_side")
        run_id = next(run_id for run_id, run in tracking.parents().items() if run["tags"]["model"] == "m2")
        side = tracking.root / run_id / "bundle/rq4_side.json"
        name, value = next(iter(json.loads(side.read_text()).items()))
        side.write_text(side.read_text().rstrip().removesuffix("}") + f",{json.dumps(name)}:{json.dumps(value)}}}\n")
        code, _, error, output = research(folder / "repeated_side_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_side_missing", f"{code} {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def strip_regularized_sides(tracking: FileTracking, *names: str) -> None:
        """Drop the named sides from the m2 run's side file, the way a run finished before the regularized sides existed leaves it."""
        run_id = next(run_id for run_id, run in tracking.parents().items() if run["tags"]["model"] == "m2")
        side = tracking.root / run_id / "bundle/rq4_side.json"
        document = json.loads(side.read_text())
        for name in names:
            del document[name]
        side.write_text(json.dumps(document))

    def records_a_legacy_run_without_regularized_sides_as_not_run() -> None:
        tracking, fixtures = finished_models(folder / "legacy")
        planned = json.loads((research(folder / "legacy_planned", fixtures["m2"])[3] / f"research_{HAI_TYPE}.json").read_text())["rq4"]
        strip_regularized_sides(tracking, "rq4_regularized_reduced", "rq4_regularized_full")
        first = research(folder / "legacy_research", fixtures["m2"], run="research_1234abe0")
        require(first[0] == 0, f"a legacy m2 run stopped the research: {first[2]}")
        document = json.loads((first[3] / f"research_{HAI_TYPE}.json").read_text())
        require(document["rq4"] == planned, "the planned RQ4 result changed for a legacy run")
        record = document["rq4_regularized"]
        require(record["status"] == "not_run" and "regularized" in record["reason"], f"the legacy run's regularized result reads {record}")
        second = research(folder / "legacy_again", fixtures["m2"], run="research_1234abe0")
        require(
            second[0] == 0 and (second[3] / f"research_{HAI_TYPE}.json").read_bytes() == (first[3] / f"research_{HAI_TYPE}.json").read_bytes(),
            "a rerun differs",
        )

    def records_the_main_test_of_rq1_and_rq4() -> None:
        """RQ1 names the clustered bootstrap test and RQ4 the held-out one, with their numbers. An older m1 run keeps the classic one and says so."""
        tracking, fixtures = finished_models(folder / "clustered", m1={"hospitals": 60}, m2={"hospitals": 60}, m4={"hospitals": 60})
        code, _, error, output = research(folder / "clustered_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        joint, planned = document["rq1"]["joint_process"], document["rq4"]
        require(joint["main_test"] == "hospital_wild_cluster_bootstrap" and joint["clustered_status"] == "fitted", f"rq1: {joint}")
        require(0 < joint["clustered_p_value"] <= 1 and "p_value" in joint and joint["clusters"] == 60, f"rq1: {joint}")
        require(joint["clustered_p_value"] == (1 + joint["clustered_bootstrap_exceeding"]) / (1 + joint["clustered_bootstrap_draws"]), f"rq1: {joint}")
        require(joint["clustered_p_value_method"] == "wild_cluster_bootstrap_null_imposed", f"rq1: {joint}")
        require(planned["main_test"] == "holdout_rmse_hospital_bootstrap" and 0 < planned["improvement_p_value"] <= 1, f"rq4: {planned}")
        require(planned["clustered_status"] == "not_given" and "f_p_value" in planned and "clustered_p_value" not in planned, f"rq4: {planned}")
        logged = next(run for run in tracking.active().values() if run["tags"].get("step_key") == "research")["metrics"]
        require(
            {"rq1.joint_process.clustered_p_value", "rq4.improvement_p_value"} <= set(logged), f"the research run lacks the main p-values: {sorted(logged)}"
        )
        for run in tracking.active().values():
            if run["tags"].get("step_key") == "rq1_joint":
                for held in (run["params"], run["metrics"]):
                    for key in [key for key in held if ".cluster" in key or key.endswith(".main_test")]:
                        del held[key]
        code, _, error, output = research(folder / "clustered_legacy", fixtures["m2"], run="research_1234abe2")
        require(code == 0, f"model runs from before the clustered test stopped the research: {error}")
        older = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        joint = older["rq1"]["joint_process"]
        require("p_value" in joint and "clustered_p_value" not in joint, f"older rq1: {joint}")
        require(joint["main_test"] == "hospital_wild_cluster_bootstrap" and joint["clustered_status"] == "not_run", f"older rq1: {joint}")
        require(bool(joint["clustered_reason"]) and older["rq4"] == planned, f"older rq1 gives no reason or rq4 changed: {older}")

    def records_the_joint_h3_test() -> None:
        """RQ3 holds the joint test through PSI-90 as its answer and the one through PSI-13 as exploratory, or the reason that the model run holds none."""
        tracking, fixtures = finished_models(folder / "joint_h3")
        code, _, error, output = research(folder / "joint_h3_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require("rq3" in document, f"the research record leaves out RQ3: {sorted(document)}")
        source = json.loads((fixtures["m2"].folder / f"in/mediation/mediation_{HAI_TYPE}.json").read_text())
        logged = next(run for run in tracking.active().values() if run["tags"].get("step_key") == "research")["metrics"]
        for test in ("joint", "joint_exploratory"):
            record, expected = document["rq3"][test], source[test]
            require(set(record) == set(expected), f"{test}: other fields: {sorted(set(record) ^ set(expected))}")
            require(record["status"] == "fitted" and record["left_out"] == list(expected["left_out"]), f"{test}: {record}")
            for key in set(expected) - {"left_out"}:
                require(record[key] == expected[key], f"{test}: another {key}: {record[key]}, expected {expected[key]}")
            require(logged[f"rq3.{test}.p_value"][-1] == expected["p_value"], f"{test}: the research run lacks the p-value: {sorted(logged)}")
        answer, exploratory = document["rq3"]["joint"], document["rq3"]["joint_exploratory"]
        require((answer["hypothesis"], answer["mediator"], answer["exploratory"]) == ("H3", "PSI_90", False), f"the answer of RQ3: {answer}")
        require("hypothesis" not in exploratory and exploratory["exploratory"] is True, f"the exploratory test of RQ3: {exploratory}")
        run_id, child = next((run_id, run) for run_id, run in tracking.active().items() if run["tags"].get("step_key") == "rq3_mediation")
        names = [f"exposure_{index:02d}: does not vary in the mediation sample" for index in range(12)]
        child["params"] |= {"rq3_mediation.joint.left_out_count": "12"} | {
            f"rq3_mediation.joint.left_out.{index}": json.dumps([name]) for index, name in enumerate(names)
        }
        code, _, error, output = research(folder / "joint_h3_long", fixtures["m2"], run="research_1234abf1")
        long = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["rq3"]["joint"]
        require(code == 0 and long["left_out"] == names, f"a list in many parameters changed: {error} {long}")
        for held in (child["params"], child["metrics"]):
            for key in [key for key in held if key.startswith("rq3_mediation.joint")]:
                del held[key]
        code, _, error, output = research(folder / "joint_h3_legacy", fixtures["m2"], run="research_1234abf2")
        require(code == 0, f"a mediation run from before the joint tests stopped the research: {error}")
        older = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["rq3"]
        for test, record in older.items():
            require(record["status"] == "not_run" and record["reason_code"] == "joint_test_missing" and record["reason"], f"older {test}: {record}")
        child["tags"]["step_key"] = "another_step"
        code, _, error, output = research(folder / "joint_h3_absent", fixtures["m2"], run="research_1234abf3")
        require(code == 0, f"a model run without a mediation run stopped the research: {error}")
        absent = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["rq3"]
        for test, record in absent.items():
            require(record["status"] == "missing" and record["reason_code"] == "mediation_run_missing" and record["reason"], f"absent {test}: {record}")

    def refuses_a_partial_regularized_pair() -> None:
        for kept, lost in (("rq4_regularized_reduced", "rq4_regularized_full"), ("rq4_regularized_full", "rq4_regularized_reduced")):
            tracking, fixtures = finished_models(folder / f"partial_{lost}")
            strip_regularized_sides(tracking, lost)
            code, _, error, output = research(folder / f"partial_{lost}_research", fixtures["m2"])
            require(code == job.EXIT_FAILED and failure_of(error) == "research_side_missing" and lost in error, f"{kept} alone: {code} {error}")
            require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def refuses_other_hospital_ids_on_the_same_keys() -> None:
        tracking, fixtures = finished_models(folder / "hospitals")
        run_id = next(run_id for run_id, run in tracking.parents().items() if run["tags"]["model"] == "m2")
        side = tracking.root / run_id / "bundle/rq4_side.json"
        document = json.loads(side.read_text())
        for row in document["rq4_regularized_reduced"]["holdout"]:
            row["ccn"] = "000000"
        side.write_text(json.dumps(document))
        code, _, error, output = research(folder / "hospitals_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_rows_differ" and "hospital IDs" in error, f"{code} {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def gives_the_regularized_bootstrap_its_own_allowance_and_names_an_expiry() -> None:
        _, fixtures = finished_models(folder / "budget")
        seen: list[Deadline] = []
        planned, regularized = research_tests.rq4_compare, research_tests.rq4_regularized_compare

        def planned_call(*args: Any) -> Any:
            seen.append(args[4])
            return planned(*args)

        def regularized_call(*args: Any) -> Any:
            seen.append(args[4])
            return regularized(*args)

        with mock.patch.object(research_tests, "rq4_compare", planned_call), mock.patch.object(research_tests, "rq4_regularized_compare", regularized_call):
            code, _, error, _ = research(folder / "budget_research", fixtures["m2"])
        require(code == 0 and len(seen) == 2 and seen[0] is not seen[1], f"the two bootstraps share one deadline: {code} {error} {seen}")
        expired = mock.Mock(side_effect=DeadlineExceeded("operation deadline expired"))
        with mock.patch.object(research_tests, "rq4_regularized_compare", expired):
            code, _, error, output = research(folder / "expiry_research", fixtures["m2"], run="research_1234abe1")
        require(code == job.EXIT_DEADLINE and failure_of(error) == "deadline", f"an expired regularized bootstrap reads {code} {error}")
        require(listing(output) == [], f"an expired research wrote output: {listing(output)}")

    def keeps_the_whole_clipping_record() -> None:
        tracking, fixtures = finished_models(folder / "clipping")
        code, _, error, output = research(folder / "clipping_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        record = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["rq1"]["process_vs_intercept_cmi"]
        fit = json.loads((fixtures["m2"].folder / "in/fit" / BUNDLE / "result.json").read_text())["test_statistics"]["process_vs_intercept_cmi"]
        clipping = record.get("cmi_clipping")
        require(isinstance(clipping, dict) and clipping == fit["cmi_clipping"], f"the research record holds {clipping}, the fit wrote {fit['cmi_clipping']}")
        require(clipping["both_sides"] is True and clipping["learned_on"] == "training_rows", f"the record lost its flag or its source: {clipping}")
        require(isinstance(clipping["lower"], float) and isinstance(clipping["upper"], float), f"the record lost its bounds: {clipping}")

    def keeps_the_clipping_record_of_a_refused_comparison() -> None:
        from scripts.training.models import suite
        from scripts.training.models.common import ModelError

        with mock.patch.object(suite, "process_cmi_references", side_effect=ModelError("no process measure to compare")):
            tracking, fixtures = finished_models(folder / "refused")
        code, _, error, output = research(folder / "refused_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        record = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["rq1"]["process_vs_intercept_cmi"]
        clipping = record.get("cmi_clipping")
        require(record["status"] == "not_estimable", f"the refused comparison reads {record}")
        require(isinstance(clipping, dict) and clipping["both_sides"] is False and clipping["lower"] is None, f"the refusal lost its clipping record: {record}")
        require("no process measure to compare" in clipping["reason"], f"the refusal does not say why: {clipping}")

    def never_moves_production() -> None:
        tracking, fixtures = finished_models(folder / "production")
        tracking.models[NAME]["aliases"]["production"] = "1"
        code, _, error, output = research(folder / "production_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        require(tracking.models[NAME]["aliases"]["production"] == "1", "research moved the production alias")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["promotion"]["production_version"] == "1", f"the record does not name the Production version: {document['promotion']}")

    def records_the_features_runs_the_models_trained_on_and_no_production() -> None:
        """The record names, for each model, the features run its training run read (the tag of its parent run, not a run derived from the base run), and
        records that no Production model exists (``production_version`` is None, present in the record) so the promotion chain can tell a first champion."""
        tracking, fixtures = finished_models(folder / "identity_runs")
        real = {model: f"features_{training_contract.MODEL_NAMES[model]}_1234abc{position}" for position, model in enumerate(("m1", "m2", "m4"), start=1)}
        for model, run in real.items():
            parent_of(tracking, model)["tags"]["features_run_id"] = run
        code, _, error, output = research(folder / "identity_runs_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["features_runs"] == real, f"the record's features runs: {document['features_runs']}, not {real}")
        require("production_version" in document["promotion"] and document["promotion"]["production_version"] is None, f"{document['promotion']}")

    def refuses_a_missing_model() -> None:
        tracking, fixtures = finished_models(folder / "missing", models=("m1", "m2"))
        code, _, error, output = research(folder / "missing_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_models_missing" and "m4" in error, f"{code} {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def refuses_runs_of_another_base() -> None:
        tracking, fixtures = finished_models(folder / "other_base", m4={"base_run": "features_9999abcd"})
        code, _, error, _ = research(folder / "other_base_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_models_missing" and "m4" in error, f"{code} {error}")
        require(not tracking.models[NAME]["aliases"], "a challenger was chosen across two bases")

    def refuses_other_windows() -> None:
        tracking, fixtures = finished_models(folder / "windows", m1={"years": range(2018, 2023)})
        code, _, error, _ = research(folder / "windows_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_rows_differ", f"{code} {error}")
        require(not tracking.models[NAME]["aliases"], "a challenger was chosen from runs on other windows")

    def refuses_an_unfinished_run() -> None:
        tracking, fixtures = finished_models(folder / "unfinished")
        run = parent_of(tracking, "m4")
        del run["tags"]["bundle_sha256"]
        code, _, error, _ = research(folder / "unfinished_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_models_missing" and "m4" in error, f"{code} {error}")

    def retry_changes_nothing() -> None:
        tracking, fixtures = finished_models(folder / "retry")
        first = research(folder / "retry_research", fixtures["m2"])
        require(first[0] == 0, f"research failed: {first[2]}")
        runs, aliases = len(tracking.active()), dict(tracking.models[NAME]["aliases"])
        require(research(folder / "retry_again", fixtures["m2"])[0] == 0, "the retry in a new task failed")
        require(len(tracking.active()) == runs and tracking.models[NAME]["aliases"] == aliases, "a retry added a run or moved an alias")

    def chooses_only_among_versions_judged_against_production() -> None:
        """A verdict against another version, or against the baseline while production names a version, makes no challenger, however good its error is. A
        version with no whole result makes none either."""
        tracking, fixtures = finished_models(folder / "judged")
        versions = {item["tags"]["model"]: item for item in tracking.models[NAME]["versions"]}
        tracking.create_model_version(NAME, "runs:/old/model", run_id="old", tags={})
        old = tracking.models[NAME]["versions"][-1]["version"]
        tracking.set_registered_model_alias(NAME, "production", old)
        versions["m2"]["tags"].update(judged("pass", old))
        versions["m4"]["tags"].update(judged("pass", "77"))
        code, _, error, output = research(folder / "judged_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        promotion = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["promotion"]
        require({item["model"]: item["eligible"] for item in promotion["candidates"]} == {"m1": False, "m2": True, "m4": False}, f"{promotion['candidates']}")
        require({item["model"]: item["champion"] for item in promotion["candidates"]} == {"m1": "none", "m2": old, "m4": "77"}, f"{promotion['candidates']}")
        require(promotion["challenger"]["model"] == "m2" and promotion["production_version"] == old, f"challenger: {promotion['challenger']}")
        for name, production, tags in (
            ("unjudged", None, {"promotion_verdict": "pass", "promotion_result": "{"}),
            ("pass_with_no_champion", None, judged("pass", "none")),
            ("pass_baseline_with_a_champion", "1", judged("pass_baseline", "1")),
        ):
            tracking, fixtures = finished_models(folder / name)
            if production is not None:
                tracking.set_registered_model_alias(NAME, "production", production)
            for item in tracking.models[NAME]["versions"]:
                item["tags"].update(tags)
            code, _, error, output = research(folder / f"{name}_research", fixtures["m2"])
            require(code == 0, f"{name}: research failed: {error}")
            promotion = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["promotion"]
            require(not any(item["eligible"] for item in promotion["candidates"]), f"{name}: a version is eligible: {promotion['candidates']}")
            require(promotion["challenger"] is None and "challenger" not in tracking.models[NAME]["aliases"], f"{name}: a version was chosen: {promotion}")

    def sets_no_challenger_when_none_passes() -> None:
        tracking, fixtures = finished_models(folder / "none")
        for version in tracking.models[NAME]["versions"]:
            version["tags"].update(judged("fail:minimum_improvement", "none"))
        code, _, error, output = research(folder / "none_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["promotion"]["challenger"] is None and not tracking.models[NAME]["aliases"], f"challenger: {document['promotion']['challenger']}")

    def newer_run_of_another_id_does_not_count(types: tuple[str, ...]) -> None:
        """Research takes the runs that readiness approved, whatever ran after them. The newer run of m2 covers the first type only."""
        name = f"newer_{len(types)}"
        options: dict[str, Any] = {model: {"hai_types": types} for model in RUNS}
        tracking, fixtures = finished_models(folder / name, **options)
        finished_models(folder / f"{name}_m2", models=("m2",), tracking=tracking, runs={"m2": LATER})
        code, _, error, output = research(folder / f"{name}_research", fixtures["m2"], hai_types=list(types))
        require(code == 0, f"research of {types} failed: {error}")
        for hai_type in types:
            document = json.loads((output / f"research_{hai_type}.json").read_text())
            require(document["runs"] == RUNS, f"{hai_type} of {types}: research took {document['runs']}, not the approved runs {RUNS}")

    def names_the_approved_run_that_is_missing() -> None:
        tracking, fixtures = finished_models(folder / "unapproved", runs={**RUNS, "m2": LATER})
        code, _, error, output = research(folder / "unapproved_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_models_missing" and RUNS["m2"] in error, f"{code} {error}")
        require(RUNS["m1"] not in error and RUNS["m4"] not in error, f"the refusal names a run that finished: {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a refused research wrote output or an alias")

    def a_later_base_attempt_takes_its_own_runs() -> None:
        base = f"{BASE_RUN}_2"
        runs = {model: training_contract.trained_run_id(base, model) for model in RUNS}
        tracking, _ = finished_models(folder / "base_first")
        options: dict[str, Any] = {model: {"base_run": base} for model in RUNS}
        _, fixtures = finished_models(folder / "base_second", tracking=tracking, runs=runs, **options)
        code, _, error, output = research(folder / "base_second_research", fixtures["m2"], base_run=base)
        require(code == 0, f"research of base attempt 2 failed: {error}")
        document = json.loads((output / f"research_{HAI_TYPE}.json").read_text())
        require(document["runs"] == runs, f"base attempt 2 took {document['runs']}, not {runs}")

    def only_the_models_outside_readiness_take_their_newest_run() -> None:
        tracking, fixtures = six_models("newest")
        newest = "training_mixed_effects_1234abc4"
        for model, run in (("m3", newest), ("m6", "training_fixed_effects_1234abc6")):
            promoted(folder / f"newest_later_{model}", run=run, model=model, tracking=tracking, adjust=fresh_hospitals)
        code, _, error, output = research(folder / "newest_research", fixtures["m2"])
        require(code == 0, f"research failed: {error}")
        record = json.loads((output / f"research_{HAI_TYPE}.json").read_text())["seen_only_comparison"]
        require(record["comparison_runs"] == {**RUNS, **OTHER_RUNS, "m3": newest}, f"the comparison read {record['comparison_runs']}")

    def refuses_other_holdout_rows_at_the_same_count() -> None:
        tracking, fixtures = finished_models(folder / "identity", m4={"years": range(2018, 2023)})
        code, _, error, output = research(folder / "identity_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_holdouts_differ", f"m4 scored other hospital-windows: {code} {error}")
        require(listing(output) == [] and not tracking.models[NAME]["aliases"], "a challenger was chosen from runs on other holdout rows")

    def refuses_other_holdout_outcomes() -> None:
        def shifted(rows: list[dict[str, Any]]) -> None:
            newest = max(row["window_year"] for row in rows)
            for row in rows:
                if row["window_year"] == newest:
                    row[LABEL] = row[LABEL] + 0.5

        tracking, fixtures = finished_models(folder / "outcomes", m4={"adjust": shifted})
        code, _, error, _ = research(folder / "outcomes_research", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "research_holdouts_differ", f"m4 scored other outcomes on the same keys: {code} {error}")
        require(not tracking.models[NAME]["aliases"], "a challenger was chosen from runs with other holdout outcomes")

    def recorded_research_keeps_the_runs_its_record_names() -> None:
        """A record written before research took the approved runs only can name another run of m2. A retry keeps it, though the approved run finished later."""
        recorded = {**RUNS, "m2": LATER}
        tracking, fixtures = finished_models(folder / "freeze", runs=recorded)
        with mock.patch.object(training_contract, "trained_run_id", side_effect=lambda base, model: {**recorded, **OTHER_RUNS}[model]):
            first = research(folder / "freeze_first", fixtures["m2"])
        require(first[0] == 0, f"research failed: {first[2]}")
        before = dict(tracking.models[NAME]["aliases"])
        finished_models(folder / "freeze_later", models=("m2",), tracking=tracking)
        for parent in tracking.parents().values():
            if parent["tags"].get("run_id") == RUNS["m2"]:
                parent["metrics"]["comparison_rmse.m2_elastic_net"] = [0.0]
        second = research(folder / "freeze_second", fixtures["m2"])
        require(second[0] == 0, f"the retry of a recorded research failed: {second[2]}")
        document = json.loads((second[3] / f"research_{HAI_TYPE}.json").read_text())
        require(document["runs"] == recorded, f"the retry did not keep the runs of the record: {document['runs']}")
        require(tracking.models[NAME]["aliases"] == before, f"the retry moved the alias: {before} to {tracking.models[NAME]['aliases']}")

    def later_run_of_m3_cannot_change_a_recorded_seen_only_comparison() -> None:
        tracking, fixtures = six_models("seen_freeze")
        first = research(folder / "seen_freeze_first", fixtures["m2"])
        require(first[0] == 0, f"research failed: {first[2]}")
        promoted(folder / "seen_freeze_later", run="training_mixed_effects_1234abc4", model="m3", tracking=tracking)
        second = research(folder / "seen_freeze_second", fixtures["m2"])
        require(second[0] == 0, f"the retry of a recorded research failed: {second[2]}")
        record = json.loads((second[3] / f"research_{HAI_TYPE}.json").read_text())["seen_only_comparison"]
        require(record["comparison_runs"] == {**RUNS, **OTHER_RUNS}, f"the retry did not keep the runs of the record: {record['comparison_runs']}")

    def changed_record_is_refused_before_any_alias_write() -> None:
        tracking, fixtures = finished_models(folder / "changed")
        require(research(folder / "changed_first", fixtures["m2"])[0] == 0, "research failed")
        before = dict(tracking.models[NAME]["aliases"])
        challenger = next(item for item in tracking.models[NAME]["versions"] if item["version"] == before["challenger"])
        challenger["tags"].update(judged("fail:minimum_improvement", "none"))
        code, _, error, _ = research(folder / "changed_second", fixtures["m2"])
        require(code == job.EXIT_FAILED and failure_of(error) == "mlflow_bundle_conflict", f"a changed record was accepted: {code} {error}")
        require(tracking.models[NAME]["aliases"] == before, f"the refused retry moved the alias: {before} to {tracking.models[NAME]['aliases']}")

    def reads_run_artifacts_through_the_tracking_server() -> None:
        tracking, fixtures = finished_models(folder / "proxied")
        client = ProbingClient(tracking)
        library = SimpleNamespace(import_module=lambda name: SimpleNamespace(MlflowClient=lambda tracking_uri: client))
        with mock.patch.object(run_tracking, "importlib", library):
            code, _, error, output = research(folder / "proxied_research", fixtures["m2"], opening=run_tracking.open_store)
        require(code == 0 and client.direct_reads == 0, f"research read an artifact over the presigned path ({client.direct_reads} reads): {code} {error}")
        require((output / f"research_{HAI_TYPE}.json").is_file(), "the research wrote no record")

    def records_the_research_attempt() -> None:
        tracking, fixtures = finished_models(folder / "attempt")
        first = research(folder / "attempt_first", fixtures["m2"])
        require(first[0] == 0, f"research failed: {first[2]}")
        require("research_attempt" not in json.loads((first[3] / f"research_{HAI_TYPE}.json").read_text()), "the first attempt names an attempt in its record")
        later = training_contract.research_run_id(BASE_RUN, 2)
        second = research(folder / "attempt_second", fixtures["m2"], run=later, research_attempt=2)
        require(second[0] == 0, f"the second attempt failed: {second[2]}")
        records = [item for item in tracking.active().values() if item["tags"].get("step_key") == "research"]
        require({item["tags"]["run_id"] for item in records} == {RESEARCH_RUN, later}, f"the research runs: {[item['tags']['run_id'] for item in records]}")
        require(
            json.loads((second[3] / f"research_{HAI_TYPE}.json").read_text()).get("research_attempt") == 2, "the record of attempt 2 does not name its attempt"
        )
        refused = research(folder / "attempt_spelled_out", fixtures["m2"], research_attempt=1)
        require(refused[0] == job.EXIT_FAILED and failure_of(refused[2]) == "parameters", f"attempt 1 spelled out was accepted: {refused[0]} {refused[2]}")

    def phase_publishes_each_record_once() -> None:
        tracking, fixtures = finished_models(folder / "phase")
        bucket = aws_run_cases.ListingBucket(aws_run_cases.BUCKET, "research/")
        work = folder / "phase_work"
        work.mkdir(parents=True)
        _, sha = aws_run_cases.code_archive(work)

        def phase() -> tuple[int, str, str]:
            with (
                standins(fixtures["m2"]),
                mock.patch.object(promote_receipt, "s3_client", return_value=bucket),
                aws_run_cases.environment(CODE_SHA256=sha, TRAINING_PARAMETERS=json.dumps(PARAMETERS | {"mlflow": "aws"})),
            ):
                return aws_run_cases.call("research", "--run", RESEARCH_RUN, "--mode", "real", "--work", str(work))

        code, _, error = phase()
        require(code == 0, f"the research phase failed: {error}")
        key = f"research/{RESEARCH_RUN}/research_{HAI_TYPE}.json"
        stored = bucket.objects.get(key)
        require(stored is not None and json.loads(stored)["promotion"]["challenger"] is not None, f"stored records: {sorted(bucket.objects)}")
        again = phase()
        require(again[0] == 0 and bucket.objects[key] == stored, f"a rerun changed the record: {again[2]}")
        bucket.objects[key] = b"another record\n"
        shutil.rmtree(work / "in/research")
        (work / "in").mkdir(exist_ok=True)
        conflict = phase()
        require(conflict[0] != 0 and "record_conflict" in conflict[2], f"another stored record was accepted: {conflict}")
        require(len(tracking.parents()) == 3, "the phase changed the model runs")

    def command_pushes_its_results() -> None:
        _, fixtures = finished_models(folder / "pushed")
        bucket = aws_run_cases.ListingBucket(aws_run_cases.BUCKET, "research/")
        work = folder / "pushed_work"
        work.mkdir(parents=True)
        _, sha = aws_run_cases.code_archive(work)
        output, code = io.StringIO(), None
        with StandIn() as gateway, contextlib.ExitStack() as stack:
            stack.enter_context(standins(fixtures["m2"]))
            stack.enter_context(mock.patch.object(promote_receipt, "s3_client", return_value=bucket))
            settings = {metrics_push.URL_VARIABLE: gateway.url, metrics_push.JOB_VARIABLE: "train"}
            stack.enter_context(aws_run_cases.environment(CODE_SHA256=sha, TRAINING_PARAMETERS=json.dumps(PARAMETERS | {"mlflow": "aws"}), **settings))
            stack.enter_context(mock.patch.object(sys, "argv", ["aws_run.py", "research", "--run", RESEARCH_RUN, "--mode", "real", "--work", str(work)]))
            stack.enter_context(contextlib.redirect_stdout(output))
            stack.enter_context(contextlib.redirect_stderr(output))
            try:
                runpy.run_module("scripts.training.aws_run", run_name="__main__")
            except SystemExit as stop:
                code = stop.code
        require(code == 0, f"the research command failed: {code} {output.getvalue()}")
        group = ("train", "research", "succeeded")
        require(set(gateway.groups) == {group}, f"the pushed groups: {sorted(gateway.groups)}")
        promotion = json.loads(bucket.objects[f"research/{RESEARCH_RUN}/research_{HAI_TYPE}.json"])["promotion"]
        kind = f'hai_type="{HAI_TYPE}"'
        wanted = {("hai_research_candidate_rmse", f'{{{kind},model="{item["model"]}"}}'): item["rmse"] for item in promotion["candidates"]}
        wanted |= {
            ("hai_research_eligible_candidates", f"{{{kind}}}"): sum(item["eligible"] for item in promotion["candidates"]),
            ("hai_research_challenger", f"{{{kind}}}"): 1,
            ("hai_research_challenger_model", f'{{{kind},model="{promotion["challenger"]["model"]}"}}'): 1,
        }
        pushed = {(name, labels): gateway.value(group, name, labels) for name, labels in wanted}
        require(len(wanted) == 6 and pushed == wanted, f"the pushed research results: {pushed}, not {wanted}")

    cases.check("research_command_pushes_its_results_to_the_metrics_gateway", command_pushes_its_results)
    cases.check("research_compares_two_models_and_chooses_one_challenger_per_type", compares_and_chooses)
    cases.check("research_reads_run_artifacts_through_the_tracking_server", reads_run_artifacts_through_the_tracking_server)
    cases.check("research_records_the_seen_only_comparison_of_the_six_models", records_the_seen_only_comparison_of_the_six_models)
    cases.check("research_retry_keeps_the_seen_only_runs_of_its_record", later_run_of_m3_cannot_change_a_recorded_seen_only_comparison)
    cases.check("research_refuses_a_legacy_m6_run_without_its_holdout_scope", refuses_a_legacy_m6_run_without_its_holdout_scope)
    cases.check("research_reports_a_model_without_a_seen_row_as_not_comparable", reports_a_model_without_a_seen_row_as_not_comparable)
    cases.check("research_names_a_table_the_tracking_server_cannot_send_without_its_detail", names_a_table_the_tracking_server_cannot_send_without_its_detail)
    cases.check("research_records_a_labeled_regularized_rq4_beside_the_planned_one", records_a_labeled_regularized_rq4_beside_the_planned_one)
    cases.check("research_refuses_a_regularized_side_with_another_grid", refuses_a_regularized_side_with_another_grid)
    cases.check("research_refuses_a_side_file_with_a_repeated_key", refuses_a_side_file_with_a_repeated_key)
    cases.check("research_records_a_legacy_run_without_regularized_sides_as_not_run", records_a_legacy_run_without_regularized_sides_as_not_run)
    cases.check("research_records_the_main_test_of_rq1_and_rq4", records_the_main_test_of_rq1_and_rq4)
    cases.check("research_records_the_joint_h3_test", records_the_joint_h3_test)
    cases.check("research_refuses_a_partial_regularized_pair", refuses_a_partial_regularized_pair)
    cases.check("research_refuses_other_hospital_ids_on_the_same_keys", refuses_other_hospital_ids_on_the_same_keys)
    cases.check(
        "research_gives_the_regularized_bootstrap_its_own_allowance_and_names_an_expiry", gives_the_regularized_bootstrap_its_own_allowance_and_names_an_expiry
    )
    cases.check("research_keeps_the_whole_clipping_record", keeps_the_whole_clipping_record)
    cases.check("research_keeps_the_clipping_record_of_a_refused_comparison", keeps_the_clipping_record_of_a_refused_comparison)
    cases.check("research_records_a_later_attempt_and_refuses_attempt_one_spelled_out", records_the_research_attempt)
    cases.check("research_phase_stores_each_record_once_and_refuses_another_record", phase_publishes_each_record_once)
    cases.check("research_never_moves_the_production_alias_and_records_its_version", never_moves_production)
    cases.check("research_records_the_features_runs_and_no_production", records_the_features_runs_the_models_trained_on_and_no_production)
    cases.check("research_refuses_when_a_model_has_no_finished_run", refuses_a_missing_model)
    cases.check("research_refuses_runs_of_another_base_run", refuses_runs_of_another_base)
    cases.check("research_refuses_runs_on_other_holdout_windows", refuses_other_windows)
    cases.check("research_refuses_a_run_without_its_completion_mark", refuses_an_unfinished_run)
    cases.check("research_refuses_holdouts_with_other_rows_at_the_same_count", refuses_other_holdout_rows_at_the_same_count)
    cases.check("research_refuses_holdouts_with_other_outcomes", refuses_other_holdout_outcomes)
    cases.check("research_retry_keeps_the_runs_of_its_record_when_a_later_run_exists", recorded_research_keeps_the_runs_its_record_names)
    cases.check("research_refuses_a_changed_record_before_any_alias_write", changed_record_is_refused_before_any_alias_write)
    cases.check("research_retry_adds_no_run_and_moves_no_alias", retry_changes_nothing)
    cases.check("research_sets_no_challenger_when_no_version_passed", sets_no_challenger_when_none_passes)
    cases.check("research_chooses_only_among_versions_judged_against_production", chooses_only_among_versions_judged_against_production)
    cases.check("research_ignores_a_newer_run_with_another_run_id", partial(newer_run_of_another_id_does_not_count, (HAI_TYPE,)))
    cases.check("research_ignores_a_newer_run_that_covers_one_of_two_types", partial(newer_run_of_another_id_does_not_count, (HAI_TYPE, "HAI_2")))
    cases.check("research_names_the_approved_run_that_is_missing", names_the_approved_run_that_is_missing)
    cases.check("research_of_a_later_base_attempt_takes_its_own_runs", a_later_base_attempt_takes_its_own_runs)
    cases.check("research_takes_the_newest_run_only_of_models_outside_readiness", only_the_models_outside_readiness_take_their_newest_run)
