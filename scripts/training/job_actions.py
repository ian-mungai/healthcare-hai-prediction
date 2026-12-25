"""The data actions of the training job: fit, mediation and HAC validation. Each writes write-once outputs with a completion record."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any

from orchestration import training_contract
from scripts.training import dvc_baseline, job_inputs, run_tracking, step_records, targets, training_metrics
from scripts.training.job_failure import EXIT_DEADLINE, JobFailure
from scripts.training.job_inputs import InputError

HAC_SECONDS = 600.0
HAC_MAPPING = "config/training/hac_year_mapping.json"
DVC_CONFIG = "[core]\n    analytics = false\n    autostage = false\n    no_scm = true\n"
DVC_DEADLINES = dvc_baseline.Deadlines(add=240, push=480)
Plan = Callable[[], dict[str, bytes]]


def text(document: Mapping[str, Any]) -> bytes:
    """Return the canonical bytes of a JSON output."""
    return (json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


@contextlib.contextmanager
def guarded(action: str) -> Iterator[None]:
    """Turn an input, model or dependency failure into the action's named failure."""
    from scripts.training.models.common import DeadlineExceeded, ModelError

    try:
        yield
    except InputError as error:
        raise JobFailure(error.name, error.detail) from None
    except DeadlineExceeded:
        raise JobFailure("deadline", f"{action} used its model budget", EXIT_DEADLINE) from None
    except ModelError as error:
        raise JobFailure(f"{action}_refused", str(error)) from None
    except ImportError as error:
        raise JobFailure("dependency_missing", f"{error.name}: {error}") from None


def write_atomic(folder: Path, name: str, data: bytes) -> None:
    """Write one output beside its final name, flush it and rename it, so a crash never leaves a half file under the final name."""
    target = folder / name
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f".{target.name}.partial")
    with partial.open("wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(partial, target)


def run_step(
    context: Any, record: Mapping[str, Any], step: str, allowed: Callable[[str], bool], plan: Plan, report: Callable[[], Mapping[str, Any]] | None = None
) -> None:
    """Resume a completed step unchanged, or run the plan, write its outputs and the completion record, and print the outputs.

    ``report`` adds facts of the written outputs to the printed summary, for a resumed step as well.
    """
    folder, digest = context.run_dir, str(record["code_digest"])
    if not folder.is_dir():
        raise JobFailure("run_dir", "the run folder does not exist")
    try:
        completed = (folder / f"{step}.done.json").exists()
        done = step_records.verify_done(folder, step, digest) if completed else {}
        if not completed:
            for leftover in folder.rglob(".*.partial"):
                leftover.unlink()
            present = {path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file()}
            foreign = sorted(name for name in present if not allowed(name))
            if foreign:
                raise JobFailure("run_dir_not_clean", f"the run folder holds files this step does not write: {foreign[0]}")
            for stale in present:
                (folder / stale).unlink()
    except ValueError as error:
        raise JobFailure("done_conflict", str(error)) from None
    except OSError as error:
        raise JobFailure("run_dir", str(error)) from None
    if completed:
        summary = {"action": step, "resumed": True, "outputs": sorted(done["outputs"])}
    else:
        outputs = plan()
        try:
            for name, data in outputs.items():
                write_atomic(folder, name, data)
            step_records.write_done(folder, step, digest, outputs)
        except ValueError as error:
            raise JobFailure("done_conflict", str(error)) from None
        except OSError as error:
            raise JobFailure("run_dir", str(error)) from None
        summary = {"action": step, "resumed": False, "outputs": sorted(outputs)}
    sys.stdout.write(json.dumps({**summary, **(report() if report is not None else {})}, sort_keys=True) + "\n")


def model_statuses(folder: Path, hai_types: Sequence[str], model: str) -> dict[str, dict[str, Any]]:
    """Return the status and reason of the run's own model slot in each type's written result."""
    from scripts.training import bundle

    slot = training_contract.MODEL_LISTS[model][0]
    found = {}
    for hai_type in hai_types:
        status = job_inputs.read_json(folder / bundle.prefix(hai_type) / "result.json", "fit_changed")["statuses"][slot]
        found[hai_type] = {"status": status["status"], "reason": status["reason"]}
    return found


def training_outcome(folder: Path, hai_types: Sequence[str], model: str) -> tuple[list[str], dict[str, dict[str, Any]]]:
    """Read the saved fit results and return the requested types that were fitted and, for every other type, its status and reason.

    A run that fitted none of its types has no model to show for it. This reads only what the fit saved, so the caller runs it after the bundles, the MLflow
    runs and the completion records are written, and a failure never loses them.
    """
    statuses = model_statuses(folder, hai_types, model)
    fitted = [hai_type for hai_type, found in statuses.items() if found["status"] == "fitted"]
    return fitted, {hai_type: found for hai_type, found in statuses.items() if found["status"] != "fitted"}


def accept_training(context: Any, record: Mapping[str, Any]) -> None:
    """Judge the training run by its saved model statuses, once its model's last data action has finished and saved everything it saves.

    Only that last action judges: ``log_run``, or ``promotion_check`` for the promotion models (the handlers of both call this). The AWS
    runner and the local fixture lane both run the actions one by one, so both reach one decision for every model. A run that fitted none of its requested
    types fails with ``nothing_fitted`` and names each type's status and reason. A run that fitted at least one type passes, and standard error names the
    others with their reasons.
    """
    parameters = job_inputs.parameters_of(context.parameters)
    model, hai_types = parameters["model"], parameters["hai_types"]
    if context.action != training_contract.train_steps(model)[-1]:
        return
    try:
        fitted, unfitted = training_outcome(verified_step(job_inputs.input_root(context.parameters), "fit", record), hai_types, model)
    except InputError as error:
        raise JobFailure(error.name, error.detail) from None
    named = "; ".join(f"{hai_type}: {found['status']}: {found['reason']}" for hai_type, found in unfitted.items())
    if not fitted:
        raise JobFailure("nothing_fitted", f"model {model} was fitted for none of {', '.join(hai_types)} ({named})")
    if unfitted:
        sys.stderr.write(f"model {model} was fitted for {', '.join(fitted)} and not for: {named}\n")


def check_targets(root: Path) -> None:
    """Check the target and earlier-outcome lists against the gold control bridge, as the guard does."""
    try:
        problems = targets.check(root / "config/training/targets.json", root / "dbt/seeds/gold/hai_outcome_measures_bridge.csv")
    except OSError as error:
        raise JobFailure("targets_refused", f"cannot read the target lists or the bridge: {type(error).__name__}") from None
    if problems:
        raise JobFailure("targets_refused", "; ".join(problems))


def fit_type(
    context: Any,
    record: Mapping[str, Any],
    config: Mapping[str, Any],
    hai_type: str,
    mapping: Mapping[int, int],
    periods: Mapping[int, tuple[int, int]],
    model: str,
) -> dict[str, bytes]:
    """Fit the run's model on one type's verified extract and return the files of its bundle and of its validation-only predictions."""
    from scripts.training import bundle, hac_validation
    from scripts.training.models import suite
    from scripts.training.models.common import Deadline

    started = time.monotonic()
    extract = job_inputs.input_root(context.parameters) / "extract"
    manifest, rows = job_inputs.extract_of(extract, hai_type, context.run)
    plan = hac_validation.plan_validation(Counter(row["window_year"] for row in rows), mapping, periods)
    adjacency = job_inputs.auxiliary_of(extract, manifest, job_inputs.ADJACENCY)
    request = job_inputs.model_request(hai_type, rows, adjacency, config, float(config["budgets"]["fit_seconds"]), job_inputs.ROOT, model)
    contract = job_inputs.read_json(job_inputs.ROOT / "data_contracts/training/model_contract.json", "model_contract")
    inputs = {
        "hashes": {"extract_sha256": manifest["sha256"], "manifest_sha256": step_records.file_sha256(extract / f"manifest_{hai_type}.json")},
        "records": {
            "snapshot_set": manifest["snapshot_set"],
            "auxiliary_files": {
                name: {"sha256": entry["sha256"], "row_count": entry["row_count"]} for name, entry in sorted(manifest["auxiliary_files"].items())
            },
        },
    }
    fitted = suite.fit_model(request, model)
    files = bundle.build(fitted, hai_type, inputs, record, context.run, contract, job_inputs.ROOT, started)
    refit = replace(request, deadline=Deadline.after(float(config["budgets"]["fit_seconds"])))
    # The run's own fitted slot, not the all-row selection: the fixed-effects model is never selected there, because it scores only the hospitals it saw.
    return files | {validation_name(hai_type): text(validation_predictions(refit, fitted.fitted_slot(), plan, hai_type))}


def validation_name(hai_type: str) -> str:
    """Return the name of a type's validation-only prediction file, which sits outside the bundle."""
    return f"hac_predictions_{hai_type}.json"


def validation_predictions(request: Any, chosen: str | None, plan: Any, hai_type: str) -> dict[str, Any]:
    """Refit the selected specification on the windows through the plan's cut and return its predictions for the windows of the flag's period.

    This file is validation only: no bundle, registry candidate, research test or promotion check reads it.
    """
    from scripts.training.models import suite

    document: dict[str, Any] = {"hai_type": hai_type, "model": chosen, "plan": plan.record()}
    if chosen is None:
        return document | {"status": "not_run", "reason": "the fit selected no model", "predictions": []}
    result = suite.fit_validation(request, chosen, plan.training_last_year, plan.windows)
    training, holdout = suite.validation_split(request.data, plan.training_last_year, plan.windows)
    predictions = {holdout.keys[position]: value for position, value in zip(result.holdout_positions, result.predictions, strict=True)}
    return document | {
        "status": result.status,
        "reason": result.reason,
        "training_rows": len(training.rows),
        "training_hospitals": len({row["ccn"] for row in training.rows}),
        "refit_parameters": result.details.get("selected_parameters", {}),
        "predictions": [{"spine_key": key, "predicted": predictions[key]} for key in sorted(predictions)],
    }


def fit_allowed(hai_types: list[str]) -> Callable[[str], bool]:
    """Return the test for the names a fit may write: any file under a requested type's bundle folder, and its validation-only predictions."""
    from scripts.training import bundle

    prefixes = tuple(bundle.prefix(hai_type) + "/" for hai_type in hai_types)
    validation = {validation_name(hai_type) for hai_type in hai_types}
    return lambda name: name.startswith(prefixes) or name in validation


def run_fit(context: Any, record: Mapping[str, Any]) -> None:
    """Fit the run's model and the validation-only refit for every requested type from the mounted extract, after the target-list check."""
    with guarded("fit"):
        parameters = job_inputs.parameters_of(context.parameters)

        def plan() -> dict[str, bytes]:
            check_targets(job_inputs.ROOT)
            config = job_inputs.config_of(job_inputs.ROOT)
            mapping, periods = year_mapping(job_inputs.ROOT), hac_periods(job_inputs.ROOT)
            outputs: dict[str, bytes] = {}
            for hai_type in parameters["hai_types"]:
                outputs |= fit_type(context, record, config, hai_type, mapping, periods, parameters["model"])
            return outputs

        def report() -> dict[str, Any]:
            statuses = model_statuses(context.run_dir, parameters["hai_types"], parameters["model"])
            for hai_type, found in statuses.items():
                if found["status"] != "fitted":
                    sys.stderr.write(f"model {parameters['model']} of {hai_type} was not fitted: {found['status']}: {found['reason']}\n")
            return {"model_status": statuses}

        run_step(context, record, "fit", fit_allowed(parameters["hai_types"]), plan, report)


def mediation_type(context: Any, config: Mapping[str, Any], hai_type: str, model: str) -> dict[str, bytes]:
    """Estimate the PSI-90 and PSI-13 mediation of one type from its verified extract and mediator table."""
    from scripts.training import mediation

    extract = job_inputs.input_root(context.parameters) / "extract"
    manifest, rows = job_inputs.extract_of(extract, hai_type, context.run)
    mediators = job_inputs.auxiliary_of(extract, manifest, "mediator.parquet")
    budget = 2 * float(config["budgets"]["bootstrap_seconds"])
    request = job_inputs.model_request(hai_type, rows, (), config, budget, job_inputs.ROOT, model)
    result = mediation.analyze_mediation(request.data, mediators, request.process_references, (request.cmi_reference,), config, request.deadline)
    return {f"mediation_{hai_type}.json": text(result)}


def run_mediation(context: Any, record: Mapping[str, Any]) -> None:
    """Run the separate associational mediation analyses for every requested type."""
    with guarded("mediation"):
        parameters = job_inputs.parameters_of(context.parameters)
        if parameters["model"] not in training_contract.MEDIATION_MODELS:
            raise JobFailure("mediation_not_applicable", f"the mediation belongs to {', '.join(training_contract.MEDIATION_MODELS)}, not {parameters['model']}")
        names = {f"mediation_{hai_type}.json" for hai_type in parameters["hai_types"]}

        def plan() -> dict[str, bytes]:
            config = job_inputs.config_of(job_inputs.ROOT)
            outputs: dict[str, bytes] = {}
            for hai_type in parameters["hai_types"]:
                outputs |= mediation_type(context, config, hai_type, parameters["model"])
            return outputs

        run_step(context, record, "mediation", names.__contains__, plan)


def year_mapping(root: Path) -> dict[int, int]:
    """Return the reviewed outcome-year to HAC program-year map committed with the code; no offset is inferred."""
    path = root / HAC_MAPPING
    if not path.is_file():
        raise InputError("hac_year_mapping_missing", f"{HAC_MAPPING} is not in the code snapshot; the reviewed year map must be committed")
    document = job_inputs.read_json(path, "hac_year_mapping")
    try:
        return {int(year): int(program) for year, program in document["mapping"].items()}
    except (KeyError, AttributeError, TypeError, ValueError):
        raise InputError("hac_year_mapping", f"{HAC_MAPPING} needs a mapping object of whole years") from None


def hac_periods(root: Path) -> dict[int, tuple[int, int]]:
    """Return the first and last calendar year of the HAI performance period of each HAC program year, from the reviewed year map file."""
    document = job_inputs.read_json(root / HAC_MAPPING, "hac_year_mapping")
    try:
        found = {}
        for program, period in document["nhsn_periods"].items():
            start, end = date.fromisoformat(period["start"]), date.fromisoformat(period["end"])
            if (start.month, start.day, end.month, end.day) != (1, 1, 12, 31) or end < start:
                raise ValueError
            found[int(program)] = (start.year, end.year)
        return found
    except (KeyError, AttributeError, TypeError, ValueError):
        raise InputError("hac_year_mapping", f"{HAC_MAPPING} needs nhsn_periods that run from January 1 to December 31 of whole years") from None


def hac_type(context: Any, record: Mapping[str, Any], hai_type: str) -> dict[str, bytes]:
    """Compare one type's validation-only predictions with its HAC flags; the flag table is checked against the hash the fit recorded."""
    from scripts.training import bundle, hac_validation
    from scripts.training.models.common import Deadline

    inputs = job_inputs.input_root(context.parameters)
    fit_folder = verified_step(inputs, "fit", record)
    refit = job_inputs.read_json(fit_folder / validation_name(hai_type), "fit_changed")
    plan = hac_validation.HacPlan.from_record(refit["plan"])
    recorded = job_inputs.read_json(fit_folder / bundle.prefix(hai_type) / "provenance.json", "fit_changed")["inputs"]["auxiliary_files"]["hac.parquet"]
    flags = job_inputs.table_of(inputs / "extract", {"file": "hac.parquet", **recorded})
    if refit["status"] == "fitted":
        result = hac_validation.validate_hac(refit["predictions"], flags, plan, Deadline.after(HAC_SECONDS))
    else:
        result = {
            "status": "not_run",
            "reason": f"the refit through window {plan.training_last_year} ended {refit['status']}: {refit['reason']}",
            "matched_hospitals": 0,
        }
        result |= {"outcome_year": plan.outcome_year, "program_year": plan.program_year, "training_last_year": plan.training_last_year}
    document = {"hai_type": hai_type, "model": refit["model"], "validation_only": True, **result}
    return {f"hac_{hai_type}.json": text(document)}


def run_hac_validate(context: Any, record: Mapping[str, Any]) -> None:
    """Validate every requested type's validation-only predictions against the HAC Reduction Program flags."""
    with guarded("hac_validate"):
        parameters = job_inputs.parameters_of(context.parameters)
        names = {f"hac_{hai_type}.json" for hai_type in parameters["hai_types"]}

        def plan() -> dict[str, bytes]:
            outputs: dict[str, bytes] = {}
            for hai_type in parameters["hai_types"]:
                outputs |= hac_type(context, record, hai_type)
            return outputs

        run_step(context, record, "hac_validate", names.__contains__, plan)


def verified_step(inputs: Path, step: str, record: Mapping[str, Any]) -> Path:
    """Require a mounted earlier step to match its completion record and return its folder."""
    try:
        step_records.verify_done(inputs / step, step, str(record["code_digest"]))
    except (ValueError, OSError) as error:
        raise JobFailure(f"{step}_changed", f"the mounted {step} outputs differ from their completion record: {error}") from None
    return inputs / step


def bundle_files(folder: Path, hai_type: str) -> Path:
    """Return the mounted bundle folder of a type."""
    from scripts.training import bundle

    return folder / bundle.prefix(hai_type)


def run_tags(
    context: Any, record: Mapping[str, Any], config: Mapping[str, Any], parameters: Mapping[str, Any], manifest: Mapping[str, Any], digests: Mapping[str, str]
) -> dict[str, str]:
    """Return the required run tags of the model contract, all but the completion mark, which the logger writes last."""
    from scripts.training import guards

    hai_type = manifest["hai_type"]
    try:
        guard = guards.check(job_inputs.ROOT, git_commit=str(record["git_commit"]))
    except guards.GuardError as error:
        raise JobFailure("guard_refused", str(error)) from None
    listed = job_inputs.read_json(job_inputs.ROOT / "config/training/targets.json", "targets_refused")["target_candidates"]
    image = os.environ.get("TRAINING_IMAGE_DIGEST", "unrecorded")
    key = {
        "targets_sha256": guard["targets_sha256"],
        "training_config_sha256": guard["training_config_sha256"],
        "code_digest": str(record["code_digest"]),
        "features_run_id": manifest["publication_run_id"],
        "features_snapshot_set_sha256": manifest["features_snapshot_set_sha256"],
        "feature_schema_sha256": manifest["feature_schema_sha256"],
        "training_image_digest": image,
        "master_seed": config["master_seed"],
        "population": manifest["population"],
        "hai_types": parameters["hai_types"],
        "model": parameters["model"],
        "base_run": manifest["base_run"],
    }
    return {
        "run_id": context.run,
        "step_key": run_tracking.PARENT_STEP,
        "hai_type": hai_type,
        "model": parameters["model"],
        "base_run": manifest["base_run"],
        "target_control": next(entry["control"] for entry in listed if entry["hai_type"] == hai_type),
        "population": manifest["population"],
        "targets_sha256": guard["targets_sha256"],
        "training_config_sha256": guard["training_config_sha256"],
        "code_digest": str(record["code_digest"]),
        "git_commit": str(record["git_commit"]),
        "git_dirty": "true" if record.get("git_dirty") else "false",
        "image_digest": image,
        "master_seed": str(config["master_seed"]),
        "features_run_id": manifest["publication_run_id"],
        "features_snapshot_set_sha256": manifest["features_snapshot_set_sha256"],
        "feature_schema_sha256": manifest["feature_schema_sha256"],
        "feature_set": manifest["feature_set"],
        "feature_set_schema_sha256": manifest["feature_set_schema_sha256"],
        "gold_run_id": manifest["gold_run_id"],
        "dvc_md5": digests["dvc_md5"],
        "extract_sha256": manifest["sha256"],
        "manifest_sha256": digests["manifest_sha256"],
        "newest_window": str(manifest["newest_window_year"]),
        "feature_list_sha256": manifest["feature_list_sha256"],
        "training_key": hashlib.sha256(text(key)).hexdigest(),
        "reproducibility_sha256": digests["reproducibility_sha256"],
    }


CLIPPING = "cmi_clipping"
# The text of a test record that names the main test, the source of its p-value and why the clustered test has none. Metrics hold numbers only.
MAIN_TEST_TEXT = (
    "main_test",
    "clustered_status",
    "clustered_reason",
    "clustered_reason_code",
    "clustered_covariance",
    "clustered_p_value_method",
    "clustered_bootstrap_weights",
    "reference_distribution",
)
# The joint tests of a mediation result: the one that decides H3 and the exploratory one, with the text that each gives its child run.
JOINT_TESTS = ("joint", "joint_exploratory")
JOINT_TEST_TEXT = ("status", "reason_code", "hypothesis", "mediator", "family", "largest_effect")
REASON_TAG = "not_estimable_reason"
MAX_REASON_CHARACTERS = 1000


def child_spec(
    context: Any, manifest: Mapping[str, Any], step: str, result: Mapping[str, Any], artifacts: list[tuple[Path, str]] | None = None
) -> run_tracking.RunSpec:
    """Describe one child run: a model slot, a research question or a validation.

    Its parameters are the status, the reason when the result has one and, for each test of the result that holds a ``cmi_clipping`` record, that record as one
    JSON parameter named ``<step>.<test>.cmi_clipping``. Its metrics are every other finite number of the result, without the ``details`` entry and without the
    bounds of the clipping record, which the JSON parameter holds. A test record that is not estimable also gives its reason as the parameter
    ``<step>.<test>.reason`` and, when it carries a fixed ``reason_code``, that code as the tag ``not_estimable_reason`` (a tag per test when several do).
    A slot result that is not estimable gives its own ``reason_code`` as that tag. The ``MAIN_TEST_TEXT`` fields of a test record are parameters
    ``<step>.<test>.<field>``.
    """
    tags = {"run_id": context.run, "step_key": step, "hai_type": manifest["hai_type"], "population": manifest["population"]}
    params = {"status": str(result.get("status", "fitted"))} | ({"reason": str(result["reason"])} if result.get("reason") else {})
    # The CMI clipping record of an RQ1 result is kept whole, as a JSON parameter, so that the research action reads the flag, the source and the reason too.
    kept = {name: item[CLIPPING] for name, item in result.items() if isinstance(item, Mapping) and CLIPPING in item}
    params |= {f"{step}.{name}.{CLIPPING}": json.dumps(record, sort_keys=True) for name, record in kept.items()}
    params |= {f"{step}.{name}.{key}": str(item[key]) for name, item in result.items() if isinstance(item, Mapping) for key in MAIN_TEST_TEXT if key in item}
    # The reason of every test record that did not fit is kept as a parameter, and a record that carries a fixed ``reason_code`` also names it in a tag.
    codes = {}
    own_code = str(result.get("reason_code", ""))
    for name, item in result.items():
        if isinstance(item, Mapping) and item.get("status") == "not_estimable" and item.get("reason"):
            params[f"{step}.{name}.reason"] = str(item["reason"])[:MAX_REASON_CHARACTERS]
            if item.get("reason_code"):
                codes[name] = str(item["reason_code"])
    if own_code:
        tags[REASON_TAG] = own_code
    elif codes:
        tags |= {REASON_TAG: next(iter(codes.values()))} if len(codes) == 1 else {f"{REASON_TAG}.{name}": code for name, code in codes.items()}
    body = {key: ({k: v for k, v in value.items() if k != CLIPPING} if key in kept else value) for key, value in result.items() if key != "details"}
    return run_tracking.RunSpec(step, tags, params, run_tracking.numbers(step, body), artifacts or ())


RESEARCH = {
    "rq1_joint": ("joint_process", "process_vs_intercept_cmi"),
    "rq5_moran": ("spatial",),
    "rq6_mundlak": ("hospital_effects",),
}


def run_plan(context: Any, record: Mapping[str, Any], config: Mapping[str, Any], parameters: Mapping[str, Any], hai_type: str) -> run_tracking.TypePlan:
    """Check every mounted output of one type against its completion records and the extract it came from, then describe its MLflow runs."""
    from scripts.training import bundle
    from scripts.training.models.common import SLOTS
    from scripts.training.models.suite import NOT_IN_RUN

    inputs = job_inputs.input_root(context.parameters)
    manifest = job_inputs.manifest_of(inputs / "extract", hai_type, context.run)
    job_inputs.table_of(inputs / "extract", manifest, read=False)
    model = parameters["model"]
    folders = {
        step: verified_step(inputs, step, record)
        for step in ("version_extract", "fit", "mediation", "hac_validate")
        if step in training_contract.train_steps(model)
    }
    base = bundle_files(folders["fit"], hai_type)
    result = job_inputs.read_json(base / "result.json", "fit_changed")
    if result["input_hashes"]["extract_sha256"] != manifest["sha256"]:
        raise JobFailure("fit_inputs_differ", f"the fit of {hai_type} read another extract than the one mounted")
    baseline = job_inputs.read_json(folders["version_extract"] / f"baseline_{hai_type}.json", "version_extract_changed")
    metafile = folders["version_extract"] / baseline["metafile"]
    hac_path = folders["hac_validate"] / f"hac_{hai_type}.json"
    hac_result = job_inputs.read_json(hac_path, "hac_validate_changed")
    done = step_records.verify_done(folders["fit"], "fit", str(record["code_digest"]))
    manifest_hash = step_records.file_sha256(inputs / "extract" / f"manifest_{hai_type}.json")
    digests = {
        "dvc_md5": dvc_baseline.metafile_md5(metafile),
        "manifest_sha256": manifest_hash,
        "reproducibility_sha256": step_records.file_sha256(base / "result.json"),
    }
    bundle_hash = bundle.sha256_of(done["outputs"], hai_type)
    chosen, candidate = result["selection"]["selected"], result["selection"]["registry_candidate"]
    own = result["statuses"][training_contract.MODEL_LISTS[model][0]]
    training_metrics.fit_selection(parameters["model"], hai_type, result["selection"])
    params = {
        "hai_type": hai_type,
        "population": manifest["population"],
        "features_run": parameters["features_run"],
        "trigger": parameters["trigger"],
        "selected_model": chosen or "none",
        "registry_candidate": candidate or "none",
        "model": parameters["model"],
        "model_status": own["status"],
        **({"model_reason": own["reason"]} if own["reason"] else {}),
        **{f"seed.{purpose}": seed for purpose, seed in result["seeds"].items()},
    }
    metrics: dict[str, float] = run_tracking.numbers("counts", result["counts"]) | run_tracking.numbers(
        "comparison_rmse", result["selection"]["comparison_rmse"]
    )
    metrics |= run_tracking.numbers("comparison_holdout_rows", result["selection"]["comparison_holdout_rows"])
    metrics |= run_tracking.numbers("seen_only_comparison_rmse", result["selection"].get("seen_only_rmse", {}))
    parent_files = [(base / name, "bundle") for name in ("result.json", "provenance.json", "holdout_predictions.parquet", "feature_list.json", "shap.json")]
    parent_files.append((inputs / "extract" / f"manifest_{hai_type}.json", "extract"))
    parent_files += [(base / name, "bundle") for name in ("rq4_side.json", "self_check.json") if (base / name).is_file()]
    model = base / "model"
    tags = run_tags(context, record, config, parameters, manifest, digests)
    own_scope = result["fitted_parameters"][training_contract.MODEL_LISTS[parameters["model"]][0]].get("holdout_scope")
    if own_scope:
        tags["holdout_scope"] = own_scope
    if own.get("reason_code"):
        tags[REASON_TAG] = str(own["reason_code"])
    parent = run_tracking.RunSpec(
        run_tracking.PARENT_STEP, tags, {key: str(value) for key, value in params.items()}, metrics, parent_files, [(model, "model")] if model.is_dir() else []
    )
    children = []
    for slot in (slot for slot in SLOTS if result["statuses"][slot]["reason"] != NOT_IN_RUN):
        details = {key: value for key, value in result["fitted_parameters"][slot].items() if isinstance(value, int | float) and not isinstance(value, bool)}
        slot_result = {**result["statuses"][slot], "metrics": result["holdout_metrics"][slot], "details": details, **details}
        spec = child_spec(context, manifest, slot, slot_result)
        found = result["fitted_parameters"][slot]
        extra = {"selected_parameters": json.dumps(found.get("selected_parameters", {}), sort_keys=True)}
        # Metrics hold numbers only, so a boundary fit of the mixed model is named in the parameters of its child run.
        if found.get("boundary"):
            extra |= {"boundary": "true", "boundary_reason": str(found["boundary_reason"])}
        scope = {"holdout_scope": found["holdout_scope"]} if found.get("holdout_scope") else {}
        children.append(run_tracking.RunSpec(spec.step_key, {**spec.tags, **scope}, {**spec.params, **extra}, spec.metrics))
    for step, names in RESEARCH.items():
        if not any(name in result["test_statistics"] for name in names):
            continue
        merged = {name: result["test_statistics"][name] for name in names if name in result["test_statistics"]}
        statuses = {str(item.get("status", "")) for item in merged.values() if isinstance(item, Mapping)}
        children.append(child_spec(context, manifest, step, {"status": ",".join(sorted(statuses)) or "none", **merged}))
    if "mediation" in folders:
        mediation_path = folders["mediation"] / f"mediation_{hai_type}.json"
        mediation_result = job_inputs.read_json(mediation_path, "mediation_changed")
        joint_tests = {name: mediation_result[name] for name in JOINT_TESTS}
        spec = child_spec(
            context, manifest, "rq3_mediation", {"status": "fitted", **mediation_result["mediators"], **joint_tests}, [(mediation_path, "result")]
        )
        # Metrics hold numbers only, so the exposures a mediator dropped as over half missing are named in the parameters of the child run.
        # A parameter holds at most 6,000 characters, so the list is a count and bounded JSON chunks; the result artifact keeps the whole list.
        named: dict[str, str] = {}
        for name, item in mediation_result["mediators"].items():
            if "dropped_exposures" in item:
                named |= list_parameters(f"rq3_mediation.{name}.dropped_exposures", item["dropped_exposures"])
        # The text of the joint tests and the effects that they name are parameters too, because the research action reads them from this child run.
        for name, joint in joint_tests.items():
            named |= {f"rq3_mediation.{name}.{key}": str(joint[key]) for key in JOINT_TEST_TEXT if key in joint}
            named[f"rq3_mediation.{name}.exploratory"] = json.dumps(joint["exploratory"])
            named |= list_parameters(f"rq3_mediation.{name}.left_out", [f"{effect}: {reason}" for effect, reason in joint["left_out"].items()])
            if "significant_effects" in joint:
                named |= list_parameters(f"rq3_mediation.{name}.significant_effects", joint["significant_effects"])
        children.append(replace(spec, params={**spec.params, **named}))
    children.append(child_spec(context, manifest, "hac_validation", hac_result, [(hac_path, "result")]))
    snapshots = {table: str(snapshot) for table, snapshot in manifest["snapshot_set"].items()}
    experiment = job_inputs.read_json(job_inputs.ROOT / "data_contracts/training/model_contract.json", "model_contract")["experiments"][hai_type]
    return run_tracking.TypePlan(hai_type, experiment, bundle_hash, parent, children, metafile, Path(baseline["matrix_path"]), snapshots)


MAX_PARAMETER_CHARACTERS = 5000  # under the 6,000-character MLflow parameter limit, which counts the whole value


def list_parameters(prefix: str, names: Sequence[str]) -> dict[str, str]:
    """Return the count and the in-order JSON list chunks of a list of names, each chunk a valid list under the parameter limit."""
    chunks: list[list[str]] = []
    for name in names:
        if not chunks or len(json.dumps([*chunks[-1], name])) > MAX_PARAMETER_CHARACTERS:
            chunks.append([])
        chunks[-1].append(name)
    return {f"{prefix}_count": str(len(names)), **{f"{prefix}.{index}": json.dumps(chunk) for index, chunk in enumerate(chunks)}}


def run_log_run(context: Any, record: Mapping[str, Any]) -> None:
    """Log one MLflow run per requested type to the tracking URI the job is given, after checking every mounted output."""
    with guarded("log_run"):
        parameters = job_inputs.parameters_of(context.parameters)

        def plan() -> dict[str, bytes]:
            uri = os.environ.get("MLFLOW_TRACKING_URI", "")
            if not uri:
                raise JobFailure("mlflow_uri_missing", "MLFLOW_TRACKING_URI is not set")
            config = job_inputs.config_of(job_inputs.ROOT)
            plans = [run_plan(context, record, config, parameters, hai_type) for hai_type in parameters["hai_types"]]
            try:
                runs = run_tracking.log_all(run_tracking.open_store(uri), plans, context.run)
            except (JobFailure, ImportError):
                raise
            except run_tracking.TrackingError as error:
                raise JobFailure(error.name, error.detail) from None
            except Exception as error:
                raise JobFailure("mlflow_failed", f"{type(error).__name__}: {error}") from None
            return {"log_run.json": text({"runs": runs})}

        run_step(context, record, "log_run", {"log_run.json"}.__contains__, plan)


def version_names(hai_types: list[str]) -> set[str]:
    """Return every output name version_extract writes for the run's types."""
    return {name for hai_type in hai_types for name in (f"baseline_{hai_type}.json", f"extract_{hai_type}.parquet.dvc")}


def run_version_extract(context: Any, record: Mapping[str, Any]) -> None:
    """Version each exported matrix with DVC in a scratch project, push it to the run's remote and record its metafile and path."""
    with guarded("version_extract"):
        parameters = job_inputs.parameters_of(context.parameters)

        def plan() -> dict[str, bytes]:
            remote = os.environ.get("DVC_REMOTE_URL", "")
            if not remote:
                raise JobFailure("dvc_remote_missing", "DVC_REMOTE_URL is not set")
            extract = job_inputs.input_root(context.parameters) / "extract"
            manifests = {hai_type: job_inputs.manifest_of(extract, hai_type, context.run) for hai_type in parameters["hai_types"]}
            for manifest in manifests.values():
                job_inputs.table_of(extract, manifest, read=False)
            outputs: dict[str, bytes] = {}
            with tempfile.TemporaryDirectory(prefix="dvc_version_") as scratch:
                project = Path(scratch)
                try:
                    (project / ".dvc").mkdir()
                    (project / ".dvc/config").write_text(DVC_CONFIG)
                    dvc_baseline.configure_remote(project, remote)
                    for hai_type, manifest in manifests.items():
                        matrix = project / "data/training" / context.run / manifest["file"]
                        matrix.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copyfile(extract / manifest["file"], matrix)
                        relative, metafile = dvc_baseline.add_and_push(matrix, project=project, deadlines=DVC_DEADLINES)
                        content = metafile.read_bytes()
                        outputs[metafile.name] = content
                        baseline = {
                            "hai_type": hai_type,
                            "matrix_path": relative.as_posix(),
                            "metafile": metafile.name,
                            "metafile_sha256": hashlib.sha256(content).hexdigest(),
                        }
                        outputs[f"baseline_{hai_type}.json"] = text(baseline)
                except dvc_baseline.BaselineError as error:
                    raise JobFailure("dvc_failed", str(error)) from None
            return outputs

        run_step(context, record, "version_extract", version_names(parameters["hai_types"]).__contains__, plan)
