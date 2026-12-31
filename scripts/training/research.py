"""The research action: the tests that need two models and the choice of one challenger per type, from the finished runs of one base publication.

The action reads MLflow only. For each requested type it needs the finished runs of m1, m2 and m4 that research readiness approved: the training run of each
model on the ``base_run`` (``training_contract.trained_run_id``) with the requested population. A run of a model with another run ID never counts, however new
it is. The action refuses by name when a run is missing (``research_models_missing``, which names the run it expected) or changed
(``research_holdouts_differ``, ``research_rows_differ``). It then

- assembles RQ1 from the joint test that the m1 run logged and the Elastic Net comparison that the m2 run logged,
- names the main test of RQ1 and RQ4 (``main_test``), beside the classic ones: the hospital-clustered test with its bootstrap p-value for RQ1 and the holdout
  RMSE difference with its hospital bootstrap p-value (``improvement_p_value``) for RQ4. An m1 run that finished before the clustered test existed holds
  none, and its ``clustered_status`` is ``not_run`` with the reason,
- assembles RQ3 from the joint mediation tests that the m2 run logged: ``joint`` is the test through PSI-90, which decides H3, and ``joint_exploratory`` is the
  one through PSI-13, which decides nothing. A run without a mediation run, or with one from before the joint tests, is named with the reason,
- runs RQ4 on the reduced fit of the m1 run and the full fit of the m2 run (``research_tests.rq4_compare``), and, labeled ``rq4_regularized`` beside it,
  the regularized RQ4 on the two Elastic Net sides that the m2 run holds (``research_tests.rq4_regularized_compare``),
  A run of m2 that finished before the regularized sides existed holds none of them: its ``rq4_regularized`` is recorded as ``not_run`` with the reason, and a
  side file with only one of the two refuses with ``research_side_missing`` naming the missing side. Each comparison has its own bootstrap allowance, and an
  expired allowance is the named ``deadline`` failure,
- reads the verdict that each promotion-eligible run gave its own version under the owner's promotion rule and sets the ``challenger`` alias on the
  eligible version with the lowest holdout RMSE, one challenger per type.

The record also names what the promotion chain cannot read from MLflow: ``features_runs`` (the features run each chosen model run trained on, from its parent
run's ``features_run_id`` tag, which is not derived from the base run) and ``promotion.production_version`` (the version the ``production`` alias names,
or None when the registered model has no Production version, which makes the challenger the first champion).

The record also holds ``seen_only_comparison`` (``research_tests.seen_only_comparison``). It reads the finished runs of m1 to m6 on the base run, for this
comparison only (the promotion choice reads m1, m2 and m4), and scores each on the holdout rows where the m6 fixed-effects run predicted (the hospitals it
saw in training), beside its all-row scores. The m6 run is the approved one too, and m3 and m5, which readiness does not wait for, count with their newest
finished run. Every model is scored on exactly those rows: one without a prediction for any of them is ``not_comparable``.
An m6 run without the ``holdout_scope`` tag of seen hospitals (a run from before the tag) is ``m6_scope_missing``, and nothing is scored; an m6 table that
cannot be read is ``m6_unreadable``, named by its error type only. A model with no finished run, an unreadable table or other rows is named in it and never
stops the research.

A research run that is a later attempt of the base (``research_attempt``, 2 or more, which the first attempt leaves out) names its attempt in the record.

Each run's holdout table (``holdout_predictions.parquet``) must hold the same hospital-windows with the same observed outcomes, or the action refuses with
``research_holdouts_differ``. The record is logged before the ``challenger`` alias moves, and a research run that has a complete record keeps the runs that
record names. It never moves the ``production`` alias.

The record of each type is ``research_<type>.json``, and a ``research`` run of the type's experiment holds its numbers.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from orchestration import training_contract
from scripts import model_code
from scripts.training import dvc_baseline, job_actions, job_inputs, promotion, registry, research_tests, run_tracking, training_metrics
from scripts.training.job_failure import EXIT_DEADLINE, JobFailure
from scripts.training.models.common import MODEL_SLOT, Deadline, DeadlineExceeded, ModelError, seed_for

NEEDED = training_contract.PROMOTION_MODELS
COMPARED = training_contract.MODELS
STEP = "research"
SIDE = "bundle/rq4_side.json"
HOLDOUT = "bundle/holdout_predictions.parquet"
SCOPE_TAG = "holdout_scope"
SEEN_SCOPE = "seen_hospitals_only"
REGULARIZED = ("rq4_regularized_reduced", "rq4_regularized_full")


def parameters_of(path: Path) -> dict[str, Any]:
    """Return the validated parameters of a research run."""
    raw = job_inputs.read_json(path, "parameters")
    try:
        return training_contract.parameters_for("research_dag", raw, training_contract.JOB_LANES)
    except (ValueError, TypeError) as error:
        raise JobFailure("parameters", str(error)) from None


def names_for(hai_type: str) -> str:
    """Return the record name of a type."""
    return f"research_{hai_type}.json"


def frozen_runs(store: Any, experiment_id: str, run: str) -> dict[str, str] | None:
    """Return the training runs a complete research record of this research run selected, or None when the run has no complete record yet."""
    found = store.search_runs([experiment_id], f"tags.{run_tracking.RUN_TAG} = '{run}' and tags.{run_tracking.STEP_TAG} = '{STEP}'", max_results=2)
    for item in found:
        if run_tracking.COMPLETE_TAG in item.data.tags and "selected_runs" in item.data.params:
            selected: dict[str, str] = json.loads(item.data.params["selected_runs"])
            return {**json.loads(item.data.params.get("comparison_runs", "{}")), **selected}
    return None


def approved_runs(base_run: str) -> dict[str, str]:
    """Return the training run of each model that research readiness approves on the base run (``promotion_chain.trained_claims`` reads the same run IDs)."""
    return {model: training_contract.trained_run_id(base_run, model) for model in training_contract.RESEARCH_MODELS}


def chosen_parents(
    store: Any, experiment_id: str, parameters: Mapping[str, Any], models: tuple[str, ...], frozen: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """Return the finished parent run of each of ``models`` that has one on the base run.

    A model that readiness waits for counts only with its approved run (``approved_runs``). Of two runs of another model (m3 or m5) the one that started
    later counts, by the start time the tracking server recorded: a run ID has no time.

    A research run that already has a complete record keeps the runs that record names (``frozen``), so a retry after a later model run reproduces its record.
    """
    approved = approved_runs(str(parameters["base_run"]))
    found = store.search_runs([experiment_id], f"tags.base_run = '{parameters['base_run']}' and tags.step_key = '{run_tracking.PARENT_STEP}'", max_results=1000)
    chosen: dict[str, Any] = {}
    for item in found:
        tags = item.data.tags
        model = tags.get("model")
        if model not in models or run_tracking.COMPLETE_TAG not in tags or tags.get("population") != parameters["population"]:
            continue
        run = tags.get("run_id")
        if run != (approved.get(model, run) if frozen is None else frozen.get(model)):
            continue
        if model not in chosen or (item.info.start_time, tags["run_id"]) > (chosen[model].info.start_time, chosen[model].data.tags["run_id"]):
            chosen[model] = item
    return chosen


def parents_of(store: Any, experiment_id: str, hai_type: str, parameters: Mapping[str, Any], frozen: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Return the finished parent run of each needed model on the base run, or refuse by name, with the run it expected, when one is missing."""
    chosen = chosen_parents(store, experiment_id, parameters, NEEDED, frozen)
    expected = approved_runs(str(parameters["base_run"])) if frozen is None else frozen
    missing = [f"{model} (training run {expected.get(model)})" for model in NEEDED if model not in chosen]
    if missing:
        raise JobFailure(
            "research_models_missing",
            f"{hai_type} has no finished {parameters['population']} run of {', '.join(missing)} on the base run {parameters['base_run']}",
        )
    return chosen


def child_result(store: Any, experiment_id: str, parent: Any, step: str, prefix: str) -> dict[str, Any]:
    """Return the status, the numbers and the JSON records (such as the CMI clipping record) of one test a run logged as a child, or a missing result."""
    run = parent.data.tags["run_id"]
    children = store.search_runs([experiment_id], f"tags.run_id = '{run}' and tags.step_key = '{step}'", max_results=2)
    if len(children) != 1:
        return {"status": "missing", "reason": f"the run {run} logged {len(children)} {step} runs"}
    data = children[0].data
    return {
        "status": data.params.get("status", "unknown"),
        **{key.removeprefix(prefix): value for key, value in sorted(data.metrics.items()) if key.startswith(prefix)},
        **{key.removeprefix(prefix): record_of(value) for key, value in sorted(data.params.items()) if key.startswith(prefix)},
    }


def joint_mediation(store: Any, experiment_id: str, parent: Any, test: str) -> dict[str, Any]:
    """Return one joint mediation test (``job_actions.JOINT_TESTS``) of a run from its mediation child, or why the record holds none."""
    prefix = f"rq3_mediation.{test}."
    found = child_result(store, experiment_id, parent, "rq3_mediation", prefix)
    if found["status"] == "missing":
        return {**found, "reason_code": "mediation_run_missing"}
    if "exploratory" not in found:
        reason = f"the run {parent.data.tags['run_id']} holds no {test} mediation test, so it finished before the test was added"
        return {"status": "not_run", "reason": reason, "reason_code": "joint_test_missing"}
    for name in ("left_out", "significant_effects"):
        chunks = {key: found.pop(key) for key in list(found) if key.startswith(f"{name}.")}
        if found.pop(f"{name}_count", None) is not None:
            found[name] = [item for key in sorted(chunks, key=lambda key: int(key.rpartition(".")[2])) for item in chunks[key]]
    return found


def record_of(text: str) -> Any:
    """Read a record that a child run logged as a JSON parameter; text that is not JSON stays as it is."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def read_holdout(store: Any, parent: Any, build: Callable[[list[Any]], Any]) -> Any:
    """Read the holdout table of a run and return what ``build`` makes of its rows; a table that cannot be read or built from is the named failure."""
    unreadable: tuple[type[Exception], ...] = (OSError, ValueError, KeyError, TypeError, job_inputs.InputError, *dvc_baseline.tracking_client_errors())
    with tempfile.TemporaryDirectory(prefix="research_") as scratch:
        try:
            path = Path(store.download_artifacts(parent.info.run_id, HOLDOUT, scratch))
            return build(job_inputs.read_rows(path))
        except unreadable as error:
            raise JobFailure(
                "research_holdouts_differ", f"the run {parent.data.tags['run_id']} has no readable holdout table: {type(error).__name__}"
            ) from None


def holdout_of(store: Any, parent: Any, model: str) -> tuple[tuple[tuple[str, float], ...], dict[str, float]]:
    """Return the identity of a run's holdout, its sorted (key, outcome) pairs, and the offline predictions of the model's candidate for those rows."""
    column = f"predicted_{MODEL_SLOT[model]}"

    def build(rows: list[Any]) -> tuple[tuple[tuple[str, float], ...], dict[str, float]]:
        pairs = tuple(sorted((str(row["spine_key"]), float(row["observed_sir"])) for row in rows))
        return pairs, {str(row["spine_key"]): float(row[column]) for row in rows if row.get(column) is not None}

    pairs, predictions = read_holdout(store, parent, build)
    return pairs, predictions


def seen_only_of(store: Any, experiment_id: str, parameters: Mapping[str, Any], frozen: Mapping[str, str] | None) -> dict[str, Any]:
    """Score the finished runs of m1 to m6 on the holdout rows that the m6 run predicted, with the runs it read; this never stops the research.

    Only an m6 run tagged with the seen scope says by its table which rows are seen; an m6 run without that tag is ``m6_scope_missing`` and nothing is scored.
    """
    parents = chosen_parents(store, experiment_id, parameters, COMPARED, frozen)
    runs = {model: parent.data.tags["run_id"] for model, parent in sorted(parents.items())}
    panel = parents.get(research_tests.SEEN_ONLY_MODEL)
    if panel is not None and panel.data.tags.get(SCOPE_TAG) != SEEN_SCOPE:
        reason = f"the m6 run does not tag its holdout {SCOPE_TAG}={SEEN_SCOPE}, so its table cannot say which rows are of hospitals it saw"
        return {"status": "not_run", "reason": reason, "reason_code": "m6_scope_missing", "comparison_runs": runs}
    holdouts: dict[str, dict[str, tuple[float, float | None]]] = {}
    absent = {model: ("no finished run of this model on the base run", "run_missing") for model in COMPARED if model not in parents}
    for model, parent in parents.items():
        column = f"predicted_{MODEL_SLOT[model]}"

        def build(rows: list[Any], column: str = column) -> dict[str, tuple[float, float | None]]:
            return {
                str(row["spine_key"]): (float(row["observed_sir"]), None if row.get(column) is None or math.isnan(float(row[column])) else float(row[column]))
                for row in rows
            }

        try:
            holdouts[model] = read_holdout(store, parent, build)
        except JobFailure as failure:
            absent[model] = (failure.detail, "table_unreadable")
    try:
        record = research_tests.seen_only_comparison(holdouts, absent)
    except ModelError as error:
        record = {"status": "not_run", "reason": str(error), "reason_code": "scores_invalid"}
    return {**record, "comparison_runs": runs}


def side_file(store: Any, parent: Any) -> Mapping[str, Any]:
    """Download the RQ4 side file of a run and return its sides by name. A file with a repeated key is unreadable, so no value in it hides another."""
    unreadable: tuple[type[Exception], ...] = (OSError, ValueError, *dvc_baseline.tracking_client_errors())
    with tempfile.TemporaryDirectory(prefix="research_") as scratch:
        try:
            body = Path(store.download_artifacts(parent.info.run_id, SIDE, scratch)).read_bytes()
            document: Mapping[str, Any] = json.loads(body, object_pairs_hook=model_code.distinct_pairs)
        except unreadable as error:
            raise JobFailure("research_side_missing", f"the run {parent.data.tags['run_id']} has no readable RQ4 side file: {type(error).__name__}") from None
    return document


def side_in(document: Mapping[str, Any], parent: Any, name: str) -> Mapping[str, Any]:
    """Return the side a run's side file holds under ``name``, or refuse by name when it holds none."""
    if name not in document:
        raise JobFailure("research_side_missing", f"the RQ4 side file of the run {parent.data.tags['run_id']} holds no {name}")
    side: Mapping[str, Any] = document[name]
    return side


def side_of(store: Any, parent: Any, name: str) -> Mapping[str, Any]:
    """Download the RQ4 side file of a run and return the side it holds under ``name``."""
    return side_in(side_file(store, parent), parent, name)


def bounded(comparison: Callable[[], dict[str, Any]]) -> dict[str, Any]:
    """Run one RQ4 comparison: an expired allowance is the named ``deadline`` failure and a refusal of the rows is ``research_rows_differ``."""
    try:
        return comparison()
    except DeadlineExceeded:
        raise JobFailure("deadline", "research used its model budget", EXIT_DEADLINE) from None
    except ModelError as error:
        raise JobFailure("research_rows_differ", str(error)) from None


def candidate_of(store: Any, name: str, model: str, parent: Any, production: str | None) -> dict[str, Any]:
    """Describe the version a model's run registered: the verdict of its promotion check, the version it was judged against (``champion``), its holdout RMSE
    and the MLflow run it came from. It is eligible only when it passed against the version that production names now (``production``)."""
    versions = [item for item in registry.versions_of(store, name) if item.run_id == parent.info.run_id]
    rmse = parent.data.metrics.get(f"comparison_rmse.{MODEL_SLOT[model]}")
    if len(versions) != 1:
        missing = {"version": None, "verdict": "missing_version", "champion": None}
        return {"model": model, **missing, "rmse": rmse, "eligible": False, "source_run": parent.info.run_id}
    verdict, champion = registry.result_of(versions[0]) or ("none", None)
    return {
        "model": model,
        "version": str(versions[0].version),
        "source_run": parent.info.run_id,
        "verdict": verdict,
        "champion": champion,
        "rmse": rmse,
        "eligible": verdict in promotion.REFERENCES.values() and champion == (production or registry.NO_CHAMPION) and rmse is not None,
    }


def research_type(store: Any, parameters: Mapping[str, Any], hai_type: str, run: str) -> bytes:
    """Run the cross-model tests of one type and set its one challenger; return the record of the type."""
    contract = job_inputs.read_json(job_inputs.ROOT / "data_contracts/training/model_contract.json", "model_contract")
    found = store.get_experiment_by_name(contract["experiments"][hai_type])
    if found is None:
        raise JobFailure("research_models_missing", f"the experiment of {hai_type} does not exist, so no model has run")
    experiment_id = str(found.experiment_id)
    frozen = frozen_runs(store, experiment_id, run)
    parents = parents_of(store, experiment_id, hai_type, parameters, frozen)
    config = job_inputs.config_of(job_inputs.ROOT)
    rq1 = {
        "joint_process": child_result(store, experiment_id, parents["m1"], "rq1_joint", "rq1_joint.joint_process."),
        "process_vs_intercept_cmi": child_result(store, experiment_id, parents["m2"], "rq1_joint", "rq1_joint.process_vs_intercept_cmi."),
    }
    if rq1["joint_process"]["status"] == "fitted":
        rq1["joint_process"] |= research_tests.clustered_fields(rq1["joint_process"])
    rq3 = {test: joint_mediation(store, experiment_id, parents["m2"], test) for test in job_actions.JOINT_TESTS}
    allowance = float(config["budgets"]["bootstrap_seconds"])
    seed = seed_for(config["master_seed"], hai_type, "nested_bootstrap")
    settings = config["bootstrap"]["nested_comparison"]
    reduced, full = side_of(store, parents["m1"], "rq4_reduced"), side_of(store, parents["m2"], "rq4_full")
    rq4 = bounded(lambda: research_tests.rq4_compare(reduced, full, settings, seed, Deadline.after(allowance)))
    held = side_file(store, parents["m2"])
    if not any(name in held for name in REGULARIZED):
        rq4_regularized: dict[str, Any] = {"status": "not_run", "reason": "the m2 run holds no regularized RQ4 sides, so it finished before they were added"}
    else:
        regularized = {name: side_in(held, parents["m2"], f"rq4_regularized_{name}") for name in ("reduced", "full")}
        rq4_regularized = bounded(
            lambda: research_tests.rq4_regularized_compare(regularized["reduced"], regularized["full"], settings, seed, Deadline.after(allowance))
        )
    name = contract["registered_models"][hai_type]
    champion = registry.champion(store, name)
    production = None if champion is None else str(champion.version)
    candidates = [candidate_of(store, name, model, parents[model], production) for model in NEEDED]
    if len({parents[model].data.metrics.get("comparison_holdout_rows") for model in NEEDED}) != 1:
        raise JobFailure("research_holdouts_differ", f"the {hai_type} runs of {', '.join(NEEDED)} scored holdouts of other sizes")
    holdouts = {model: holdout_of(store, parents[model], model) for model in NEEDED}
    seen_only = seen_only_of(store, experiment_id, parameters, frozen)
    if len({pairs for pairs, _ in holdouts.values()}) != 1:
        raise JobFailure("research_holdouts_differ", f"the {hai_type} runs of {', '.join(NEEDED)} scored other hospital-windows or other observed outcomes")
    eligible = sorted((item for item in candidates if item["eligible"]), key=lambda item: (item["rmse"], NEEDED.index(item["model"])))
    winner = eligible[0] if eligible else None
    document = {
        "schema": 1,
        "hai_type": hai_type,
        "base_run": parameters["base_run"],
        "population": parameters["population"],
        "runs": {model: parents[model].data.tags["run_id"] for model in NEEDED},
        "features_runs": {model: parents[model].data.tags["features_run_id"] for model in NEEDED},
        "rq1": rq1,
        "rq3": rq3,
        "rq4": rq4,
        "rq4_regularized": rq4_regularized,
        "seen_only_comparison": seen_only,
        "promotion": {
            "registered_model": name,
            "production_version": production,
            "candidates": candidates,
            "challenger": None if winner is None else {key: winner[key] for key in ("model", "version", "verdict", "source_run")},
            "challenger_predictions": None if winner is None else holdouts[winner["model"]][1],
        },
    }
    if "research_attempt" in parameters:
        document["research_attempt"] = parameters["research_attempt"]
    training_metrics.research_record(document)
    body = job_actions.text(document)
    digest = hashlib.sha256(body).hexdigest()
    numbers = (
        run_tracking.numbers("rq1", rq1)
        | run_tracking.numbers("rq3", rq3)
        | run_tracking.numbers("rq4", rq4)
        | run_tracking.numbers("rq4_regularized", rq4_regularized)
        | run_tracking.numbers("promotion", {item["model"]: item["rmse"] for item in candidates})
        | run_tracking.numbers("seen_only", {key: value for key, value in seen_only.items() if key != "comparison_runs"})
    )
    tags = {"run_id": run, "step_key": STEP, "hai_type": hai_type, "base_run": parameters["base_run"], "population": parameters["population"]}
    with tempfile.TemporaryDirectory(prefix="research_") as scratch:
        path = Path(scratch) / names_for(hai_type)
        path.write_bytes(body)
        params = {
            "challenger": json.dumps(document["promotion"]["challenger"], sort_keys=True),
            "selected_runs": json.dumps(document["runs"], sort_keys=True),
            "comparison_runs": json.dumps(seen_only["comparison_runs"], sort_keys=True),
        }
        spec = run_tracking.RunSpec(STEP, tags, params, numbers, [(path, "research")])
        # The record is logged, and an existing record of this run checked against it, before the alias moves.
        run_tracking.log_child(store, contract["experiments"][hai_type], None, spec, run, digest)
    if winner is not None:
        store.set_registered_model_alias(name, registry.CHALLENGER_ALIAS, winner["version"])
    return body


def run(context: Any, record: Mapping[str, Any]) -> None:
    """Run the research of every requested type against the tracking URI the job is given."""
    with job_actions.guarded("research"):
        parameters = parameters_of(context.parameters)
        allowed = {names_for(hai_type) for hai_type in parameters["hai_types"]}

        def plan() -> dict[str, bytes]:
            uri = os.environ.get("MLFLOW_TRACKING_URI", "")
            if not uri:
                raise JobFailure("mlflow_uri_missing", "MLFLOW_TRACKING_URI is not set")
            outputs: dict[str, bytes] = {}
            try:
                store = run_tracking.open_store(uri)
                for hai_type in parameters["hai_types"]:
                    outputs[names_for(hai_type)] = research_type(store, parameters, hai_type, context.run)
            except (JobFailure, ImportError):
                raise
            except run_tracking.TrackingError as error:
                raise JobFailure(error.name, error.detail) from None
            except Exception as error:
                raise JobFailure("mlflow_failed", f"{type(error).__name__}: {error}") from None
            return outputs

        job_actions.run_step(context, record, STEP, allowed.__contains__, plan)
