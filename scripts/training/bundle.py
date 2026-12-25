"""Build the per-type fit bundle that ``data_contracts/training/bundle.json`` describes, as in-memory files.

``result.json`` holds only the reproducible result of the suite; run-specific facts (run ID, timings, try) live in ``provenance.json``. Native library
calls (Parquet, the MLflow model format) sit behind two functions so that host checks can replace them.
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import tempfile
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from scripts import model_code
from scripts.training.job_failure import JobFailure
from scripts.training.models.common import SLOTS, Feature
from scripts.training.models.preprocessing import missing
from scripts.training.models.suite import OWNERSHIP_GROUP, ModelSuite

PARQUET_TYPES = {"varchar": "string", "double": "float64"}
SAFE_MODULES = ("builtins", "collections", "numpy", "sklearn")
SELF_CHECK_ROWS = 8
SELF_CHECK_LEADING_ROWS = 6
# The longest category text of a saved row. The serving loader refuses a longer text cell (``mlflow_loader.MAX_TEXT``), so the writer refuses it first.
MAX_CATEGORY_TEXT = 256


def prefix(hai_type: str) -> str:
    """Return the bundle folder of a type, relative to the fit output folder."""
    return f"bundles/bundle_{hai_type}"


def canonical(document: Mapping[str, Any]) -> bytes:
    """Return the canonical bytes of a JSON document: sorted keys, fixed separators, finite numbers."""
    return (json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def write_table(path: Path, rows: Sequence[Mapping[str, Any]], columns: Mapping[str, str]) -> None:
    """Write a typed Parquet table with the training image's pyarrow."""
    arrow = importlib.import_module("pyarrow")
    parquet = importlib.import_module("pyarrow.parquet")
    schema = arrow.schema([(name, getattr(arrow, PARQUET_TYPES[columns[name]])()) for name in sorted(columns)])
    parquet.write_table(arrow.Table.from_pylist([dict(row) for row in rows], schema=schema), path, compression="zstd", version="2.6", use_dictionary=False)


def pipeline_types(pipeline: Any) -> set[str]:
    """Return the ``module.name`` of every class an object graph holds, as the skops loader sees them."""
    found: set[str] = set()
    pending, visited = [pipeline], set()
    while pending:
        item = pending.pop()
        if id(item) in visited:
            continue
        visited.add(id(item))
        kind = type(item)
        found.add(f"{kind.__module__}.{kind.__qualname__}")
        if kind.__module__ == "numpy" or hasattr(item, "dtype"):
            continue
        if isinstance(item, Mapping):
            pending.extend([*item.keys(), *item.values()])
        elif isinstance(item, tuple | list | set | frozenset):
            pending.extend(item)
        elif hasattr(item, "__dict__"):
            # skops saves what __getstate__ returns, not __dict__: XGBoost's Booster swaps its ctypes handle for raw bytes there.
            state = item.__getstate__()
            pending.extend(state.values() if isinstance(state, Mapping) else state if isinstance(state, tuple | list) else [state])
    return found


def check_trusted(pipeline: Any, trusted: Sequence[str]) -> None:
    """Refuse a candidate that holds a class outside the library defaults and the contract's trust list, before the save would fail on it."""
    untrusted = sorted(name for name in pipeline_types(pipeline) if not name.startswith(SAFE_MODULES) and name not in set(trusted))
    if untrusted:
        raise JobFailure("untrusted_model_type", f"the candidate holds classes that are not on the model contract's trusted types: {', '.join(untrusted)}")


def save_model(pipeline: Any, folder: Path, features: Sequence[Feature], contract: Mapping[str, Any]) -> None:
    """Save the registry candidate with ``mlflow.sklearn.save_model`` in the serialization format of the model contract, with a bare-column signature.

    The saved model carries no code: every reader loads ``model.skops`` as data with the model code it already holds (the model API image and the job's code
    root), and a copy of the code would be uploaded file by file with every candidate.
    """
    types = importlib.import_module("mlflow.types.schema")
    signature = importlib.import_module("mlflow.models.signature").ModelSignature(
        inputs=types.Schema([types.ColSpec("string" if feature.kind == "category" else "double", feature.name) for feature in features])
    )
    serialization = contract["serialization"]
    importlib.import_module("mlflow.sklearn").save_model(
        pipeline,
        str(folder),
        serialization_format=serialization["format"],
        skops_trusted_types=list(serialization["trusted_types"]),
        signature=signature,
    )


def holdout_table(suite: ModelSuite) -> tuple[list[dict[str, Any]], dict[str, str]]:
    """Return one row per holdout hospital-window, sorted by key, with the observed SIR and each slot's prediction (null where it made none)."""
    _, holdout = suite.request.data.split()
    predicted = {
        slot: dict(zip(result.holdout_positions, result.predictions, strict=True)) for slot, result in suite.slots.items() if result.status == "fitted"
    }
    rows = [
        {"spine_key": holdout.keys[index], "observed_sir": float(holdout.y[index])}
        | {f"predicted_{slot}": predicted.get(slot, {}).get(index) for slot in SLOTS}
        for index in sorted(range(len(holdout.rows)), key=lambda index: holdout.keys[index])
    ]
    columns = {"spine_key": "varchar", "observed_sir": "double"} | {f"predicted_{slot}": "double" for slot in SLOTS}
    return rows, columns


def self_check_cell(feature: Feature, value: Any) -> float | str | None:
    """Return one saved cell: null for a missing value, a number as a float and a category as its text, as the serving wrapper reads them.

    A category text over ``MAX_CATEGORY_TEXT`` characters stops the fit by name, so that no bundle is published that the serving loader would refuse. It is
    never truncated, because a cut category is another category.
    """
    if missing(value):
        return None
    if feature.kind == "number":
        return float(value)
    text = str(value)
    if len(text) > MAX_CATEGORY_TEXT:
        raise JobFailure(
            "self_check_category_too_long",
            f"{feature.reference} holds a category of {len(text)} characters, and the self-check saves at most {MAX_CATEGORY_TEXT} so that serving can read it",
        )
    return text


def self_check_document(suite: ModelSuite, features: Sequence[Feature]) -> dict[str, Any]:
    """Return ``self_check.json``: feature values of a few holdout rows and the candidate's own holdout predictions for them.

    The rows are the first six by key plus the two others with the most missing predictors (ties by key), or every predicted row when there are fewer than
    eight. It saves no key, identifier, year or label, so a row cannot be traced to a hospital.
    """
    candidate = suite.candidate
    if candidate is None:
        raise ValueError("a self-check needs a registry candidate")
    result = suite.slots[candidate]
    holdout = suite.request.data.split()[1]
    predicted = dict(zip(result.holdout_positions, result.predictions, strict=True))
    ordered = sorted(predicted, key=lambda index: holdout.keys[index])
    leading = ordered[:SELF_CHECK_LEADING_ROWS]
    gaps = {index: sum(missing(holdout.rows[index][feature.name]) for feature in features) for index in ordered[SELF_CHECK_LEADING_ROWS:]}
    extra = sorted(gaps, key=lambda index: (-gaps[index], holdout.keys[index]))[: SELF_CHECK_ROWS - SELF_CHECK_LEADING_ROWS]
    chosen = sorted([*leading, *extra], key=lambda index: holdout.keys[index])
    return {
        "schema": 1,
        "slot": candidate,
        "references": [feature.reference for feature in features],
        "rows": [[self_check_cell(feature, holdout.rows[index][feature.name]) for feature in features] for index in chosen],
        "predictions": [float(predicted[index]) for index in chosen],
    }


def resolved_versions(contract: Mapping[str, Any]) -> dict[str, str | None]:
    """Return the installed version of each package the model contract requires, or null for one the image does not carry as a Python package."""
    found: dict[str, str | None] = {}
    for name in contract["resolved_versions_required"]:
        try:
            found[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            found[name] = None
    return found


def feature_list_document(suite: ModelSuite) -> dict[str, Any]:
    """Return ``feature_list.json``.

    ``slot``, ``references`` and ``columns`` keep their registry meaning: the registry candidate and its whole reviewed list, which serving and the promotion
    check read. They are empty for a model that cannot be registered. ``fitted_slot``, ``kept_references`` and ``kept_columns`` describe the model this run
    fitted, registrable or not: its slot (None when the run fitted none) and the sources of its final fitted design, in list order. A source counts when a
    value, category or shared missing indicator column of it survives the selector, the constant check and the dependent-column removal. The ownership column
    of the mixed model is added, because that model groups its rows by it instead of entering it in the fixed part. The ownership class
    and the cost report's type of control are not added, because that model never reads them. The drift baseline monitors exactly the kept columns.
    """
    candidate = suite.candidate
    registry = suite.request.features_for(candidate) if candidate is not None else ()
    document: dict[str, Any] = {"slot": candidate, "references": [feature.reference for feature in registry], "columns": [feature.name for feature in registry]}
    fitted = suite.fitted_slot()
    kept: list[Feature] = []
    if fitted is not None:
        details = suite.slots[fitted].details
        used, excluded = set(details["used_references"]), set(details.get("excluded_fixed_references", ()))
        kept = [
            feature
            for feature in suite.request.features_for(fitted)
            if feature.reference in used or (feature.name == OWNERSHIP_GROUP and feature.reference in excluded)
        ]
    return document | {"fitted_slot": fitted, "kept_references": [feature.reference for feature in kept], "kept_columns": [feature.name for feature in kept]}


def build(
    suite: ModelSuite,
    hai_type: str,
    inputs: Mapping[str, Any],
    record: Mapping[str, Any],
    run: str,
    contract: Mapping[str, Any],
    code_root: Path,
    started: float,
) -> dict[str, bytes]:
    """Return every file of one type's bundle, keyed by its path relative to the fit output folder."""
    base = prefix(hai_type)
    result = suite.to_result()
    result["input_hashes"] = {**result["input_hashes"], **inputs["hashes"]}
    files = {f"{base}/result.json": canonical(result)}
    files[f"{base}/provenance.json"] = canonical(
        {
            "run_id": run,
            "timings": {"fit_seconds": round(time.monotonic() - started, 3)},
            "try": None,
            "git_commit": record["git_commit"],
            "git_dirty": record.get("git_dirty"),
            "code_digest": record["code_digest"],
            "resolved_versions": resolved_versions(contract),
            "model_code_closure_sha256": model_code.closure_digest(code_root),
            "inputs": inputs["records"],
        }
    )
    rows, columns = holdout_table(suite)
    candidate = suite.candidate
    features = suite.request.features_for(candidate) if candidate is not None else ()
    files[f"{base}/feature_list.json"] = canonical(feature_list_document(suite))
    with tempfile.TemporaryDirectory(prefix="bundle_") as scratch:
        table = Path(scratch) / "holdout_predictions.parquet"
        write_table(table, rows, columns)
        files[f"{base}/holdout_predictions.parquet"] = table.read_bytes()
        if candidate is not None:
            model = Path(scratch) / "model"
            check_trusted(suite.slots[candidate].pipeline, contract["serialization"]["trusted_types"])
            files[f"{base}/self_check.json"] = canonical(self_check_document(suite, features))
            save_model(suite.slots[candidate].pipeline, model, features, contract)
            for path in sorted(model.rglob("*")):
                if path.is_file():
                    files[f"{base}/model/{path.relative_to(model).as_posix()}"] = path.read_bytes()
    files[f"{base}/shap.json"] = canonical(dict(suite.shap))
    if suite.sides:
        files[f"{base}/rq4_side.json"] = canonical(dict(suite.sides))
    return files


IDENTITY_FILES = ("result.json", "holdout_predictions.parquet", "feature_list.json", "shap.json", "rq4_side.json")


def sha256_of(files: Mapping[str, str], hai_type: str) -> str:
    """Return the bundle hash of a type from the SHA-256 of its identity files, as the fit completion record lists them.

    The hash is the mark that a later task compares to resume the run it already logged. It covers only the files that the seeds fix: the result, the
    holdout predictions, the feature list and the SHAP values. ``provenance.json`` holds the elapsed fit time and the saved model holds a creation time and a
    model ID, so a refit of the same inputs writes other bytes there. The fit completion record still lists and verifies every file of one task.
    """
    base = prefix(hai_type) + "/"
    chosen = {name.removeprefix(base): digest for name, digest in sorted(files.items()) if name.startswith(base) and name.removeprefix(base) in IDENTITY_FILES}
    return hashlib.sha256(json.dumps(chosen, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
