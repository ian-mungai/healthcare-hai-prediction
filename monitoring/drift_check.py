"""Compare the current feature windows with the Production model's baseline and write one drift record.

``python -m monitoring.drift_check --reference-matrix P --reference-manifest P --current-matrix P --current-manifest P --features P --run-id ID --out DIR``
reads two Parquet matrices (the Production run's DVC baseline and the latest features), the manifests that name their HAI type and population, and the
JSON list of the model's feature columns. The current rows are those of a window year after the baseline's ``newest_window_year`` whose hospital (the CCN in
``spine_key``) is in the baseline. A model learns only from hospitals with a published result, so a comparison with every hospital would report the difference
between two groups of hospitals as drift. The record counts the hospitals that were left out. The check refuses mixed HAI types and mixed populations, skips
(and never triggers) for a population that is not monitored, with no newer window or with too few current rows of the baseline's hospitals, and otherwise
runs Evidently's dataset drift report on the compared features. A listed feature with no value in any reference row is not compared: the model cannot have
learned it (training drops a feature that is missing in more than half the rows), so the record names it under ``excluded_features`` with the reason
``all_missing_in_reference``. A number that is not finite (NaN or infinity) is no value. A feature that has reference values and none in the current window is
refused by name (``feature_all_missing``), and a list with nothing left to compare is refused (``no_comparable_feature``). ``feature_count``, ``drifted_count``
and ``drift_share`` count the compared features only.

A feature drifted when its test rejects and the size of its change reaches the configured size (``monitoring.evidently_report``).
Retraining is triggered when the share of drifted features reaches the configured share. The record ``drift_<HAI type>.json`` in ``--out`` is written
atomically and holds no clock value, so a rerun on the same inputs writes the same bytes. It is schema version 3,
which holds the size of each change and the count of the hospitals left out. Stored records of version 2 lack both and those of version 1 also lack
``excluded_features``: they are only read, never written.

Exit codes: 0 record written (checked or skipped), 2 an input is refused (the message names the failure and the column or file), 3 a package is missing.
Run it from the repository root as a module, in an environment with DuckDB and, for a real report, Evidently.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import signal
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from duckdb import DuckDBPyRelation
from jsonschema import Draft202012Validator

from monitoring import drift_config, evidently_report
from orchestration.training_contract import MODELS

ROOT = Path(__file__).resolve().parents[1]
RECORD_SCHEMA = ROOT / "data_contracts/monitoring/drift_record.schema.json"
NUMERIC_TYPES = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL")
CATEGORICAL_TYPES = ("VARCHAR", "BOOLEAN")
ALL_MISSING_IN_REFERENCE = "all_missing_in_reference"
YEAR = "window_year"
SPINE_KEY = "spine_key"  # <CCN>:<window year>
HAI_TYPES = tuple(f"HAI_{index}" for index in range(1, 7))
# The refusals that come from the data of one infection type. The drift task (monitoring.aws_run) writes them as that type's record and goes on. Any other
# refusal is a fault of the task and ends its phase. The first group says that the Production baseline is absent or damaged (one that could not be read is a
# fault, monitoring.baseline), the second comes from the comparison.
BASELINE_REFUSALS = ("artifact_invalid", "artifact_missing", "baseline_unloadable", "manifest_invalid")
CHECK_REFUSALS = (
    "column_missing",
    "deadline",
    "feature_all_missing",
    "feature_missing",
    "feature_type_differs",
    "features_invalid",
    "matrix_unreadable",
    "no_comparable_feature",
    "report_failed",
)
POPULATIONS = ("primary", "sensitivity")
SHA256 = re.compile(r"[a-f0-9]{64}")


@dataclass(frozen=True)
class ManifestRule:
    """What one field of a stored manifest must be, in words for the refusal and as the test of the whole value."""

    text: str
    holds: Callable[[Any], bool]


# The manifest fields that the drift loop reads, each with the values of the extract contract that name something to compare. Every reader of a stored
# manifest takes them through ``require_manifest``. The other fields were checked by the training job, and a Production model can be older than a later change
# of them.
MANIFEST_RULES = {
    "feature_list_sha256": ManifestRule("64 lowercase hexadecimal characters", lambda value: isinstance(value, str) and SHA256.fullmatch(value) is not None),
    "hai_type": ManifestRule(f"one of {', '.join(HAI_TYPES)}", lambda value: value in HAI_TYPES),
    "model": ManifestRule(f"one of {', '.join(MODELS)}", lambda value: value in tuple(MODELS)),
    "newest_window_year": ManifestRule("a whole number from 1000 to 2999", lambda value: type(value) is int and 1000 <= value <= 2999),
    "population": ManifestRule(f"one of {', '.join(POPULATIONS)}", lambda value: value in POPULATIONS),
}
CURRENT_FIELDS = ("hai_type", "population")
REFERENCE_FIELDS = (*CURRENT_FIELDS, "newest_window_year")


class CheckError(Exception):
    """An input is refused; the name is the failure, the detail says which file or column. ``production`` is the model of the Production version whose
    baseline was refused, once its manifest named one."""

    def __init__(self, name: str, detail: str, code: int = 2) -> None:
        super().__init__(f"{name}: {detail}")
        self.name, self.detail, self.code = name, detail, code
        self.production: str | None = None


@contextlib.contextmanager
def deadline(seconds: int) -> Iterator[None]:
    """End the enclosed work with a CheckError named ``deadline`` after ``seconds`` seconds, also when it waits in a blocking read."""

    def expired(_signal: int, _frame: Any) -> None:
        raise CheckError("deadline", f"the work ran longer than {seconds} seconds")

    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_json(path: Path, what: str) -> Any:
    try:
        return json.loads(path.read_bytes())
    except (OSError, ValueError) as error:
        raise CheckError(f"{what}_unreadable", f"{path}: {error}") from None


def require_manifest(manifest: Any, fields: Iterable[str], where: str) -> dict[str, Any]:
    """Return the manifest when each of its ``fields`` holds to its rule. The refusal names the field and the rule, never the value."""
    if not isinstance(manifest, dict):
        raise CheckError("manifest_invalid", f"{where} must hold a JSON object")
    problems = [f"{name} must be {MANIFEST_RULES[name].text}" for name in sorted(fields) if not MANIFEST_RULES[name].holds(manifest.get(name))]
    if problems:
        raise CheckError("manifest_invalid", f"{where} breaks its contract: {'; '.join(problems)}")
    return manifest


def read_manifest(path: Path, what: str, fields: Iterable[str]) -> dict[str, Any]:
    return require_manifest(read_json(path, what), fields, str(path))


def read_features(path: Path) -> list[str]:
    features = read_json(path, "features")
    if not isinstance(features, list) or not features:
        raise CheckError("features_empty", f"{path} must list at least one feature column")
    if any(not isinstance(name, str) or not name for name in features) or len(set(features)) != len(features):
        raise CheckError("features_invalid", f"{path} must list distinct column names")
    return features


def open_matrix(path: Path, what: str) -> DuckDBPyRelation:
    if not path.is_file():
        raise CheckError(f"{what}_matrix_missing", str(path))
    try:
        return duckdb.read_parquet(str(path))
    except duckdb.Error as error:
        raise CheckError("matrix_unreadable", f"the {what} matrix {path}: {error}") from None


def kind_of(column_type: Any) -> str | None:
    text = str(column_type).upper()
    if text.startswith(NUMERIC_TYPES):
        return "numerical"
    return "categorical" if text.startswith(CATEGORICAL_TYPES) else None


def require_columns(reference: DuckDBPyRelation, current: DuckDBPyRelation, features: list[str]) -> None:
    """Refuse a listed feature that is not a column of both matrices."""
    for side, matrix in (("reference", reference), ("current", current)):
        for name in features:
            if name not in matrix.columns:
                raise CheckError("feature_missing", f"{name} is not a column of the {side} matrix")


def feature_kinds(reference: DuckDBPyRelation, current: DuckDBPyRelation, features: list[str]) -> dict[str, str]:
    """Name each feature's kind and refuse a feature of another type or of an uncovered type. The columns must be there (``require_columns``)."""
    types = {"reference": dict(zip(reference.columns, reference.types, strict=True)), "current": dict(zip(current.columns, current.types, strict=True))}
    kinds: dict[str, str] = {}
    for name in features:
        kind = kind_of(types["reference"][name])
        if kind is None or kind != kind_of(types["current"][name]):
            raise CheckError(
                "feature_type_differs", f"{name} is {types['reference'][name]} in the reference and {types['current'][name]} in the current matrix"
            )
        kinds[name] = kind
    return kinds


def count_of(rows: DuckDBPyRelation) -> int:
    counted = rows.aggregate("count(*)").fetchone()
    return int(counted[0]) if counted else 0


def window_of(matrix: DuckDBPyRelation, newest: int | None) -> tuple[DuckDBPyRelation, int, list[int]]:
    """Return the rows after the baseline's newest window year (all rows when it is None), their count and their window years."""
    if YEAR not in matrix.columns:
        raise CheckError("column_missing", f"{YEAR} is not a column of the matrix")
    rows = matrix if newest is None else matrix.filter(f"{YEAR} > {int(newest)}")
    count = count_of(rows)
    years = [int(row[0]) for row in rows.project(YEAR).distinct().order(YEAR).fetchall()] if count else []
    return rows, count, years


def hospitals_of(rows: DuckDBPyRelation, name: str) -> DuckDBPyRelation:
    """The distinct hospitals (CCN) of the rows as one column ``ccn`` of a relation called ``name``."""
    if SPINE_KEY not in rows.columns:
        raise CheckError("column_missing", f"{SPINE_KEY} is not a column of the matrix")
    return rows.project(f"split_part({SPINE_KEY}, ':', 1) AS ccn").distinct().set_alias(name)


def rows_of_reference_hospitals(reference: DuckDBPyRelation, window: DuckDBPyRelation) -> tuple[DuckDBPyRelation, int, int]:
    """Return the window's rows whose hospital is in the reference, their count and the count of the other hospitals."""
    known = hospitals_of(reference, "known")
    others = hospitals_of(window, "held").join(known, "held.ccn = known.ccn", how="anti")
    rows = window.set_alias("held").join(known, f"split_part(held.{SPINE_KEY}, ':', 1) = known.ccn", how="semi")
    return rows, count_of(rows), count_of(others)


def present_in(rows: DuckDBPyRelation, features: list[str]) -> dict[str, bool]:
    """Say for each feature whether any of the rows holds a value of it. A NaN or an infinity is no value: the drift tests drop both."""
    types = dict(zip(rows.columns, rows.types, strict=True))
    finite = {name: f" FILTER (isfinite({quote(name)}))" if str(types[name]) in ("FLOAT", "DOUBLE") else "" for name in features}
    counts = rows.aggregate(", ".join(f"count({quote(name)}){finite[name]}" for name in features)).fetchone()
    return {name: bool(present) for name, present in zip(features, counts or (), strict=True)}


def comparable_features(reference: DuckDBPyRelation, window: DuckDBPyRelation, features: list[str]) -> tuple[list[str], list[dict[str, str]]]:
    """Split the list into the features to compare and the excluded ones (with their reason), and refuse what cannot be judged.

    A feature with no value in any reference row is excluded. A feature with reference values and none in the current window is refused by name, and so is a
    list in which nothing is left to compare. The columns must be there (``require_columns``)."""
    in_reference = present_in(reference, features)
    compared = [name for name in features if in_reference[name]]
    excluded = [{"name": name, "reason": ALL_MISSING_IN_REFERENCE} for name in features if not in_reference[name]]
    if not compared:
        raise CheckError("no_comparable_feature", f"none of the {len(features)} listed features has a value in any reference row, so no test can compare one")
    in_window = present_in(window, compared)
    for name in compared:
        if not in_window[name]:
            raise CheckError("feature_all_missing", f"{name} has no value in any current row, so no test can compare it")
    return compared, excluded


def not_json(value: str) -> Any:
    raise ValueError(f"the record holds {value}, which is not JSON")


def parse_record(body: str | bytes) -> Any:
    """A drift record read as strict JSON: Python alone would also take NaN and Infinity."""
    return json.loads(body, parse_constant=not_json)


def write_record(out: Path, record: dict[str, Any]) -> Path:
    problems = [error.message for error in Draft202012Validator(json.loads(RECORD_SCHEMA.read_text())).iter_errors(record)]
    if problems:
        raise RuntimeError(f"the drift record breaks its schema: {problems[0]}")
    out.mkdir(parents=True, exist_ok=True)
    target = out / f"drift_{record['hai_type']}.json"
    handle, name = tempfile.mkstemp(dir=out, prefix=".drift_", suffix=".tmp")
    try:
        with os.fdopen(handle, "w") as stream:
            stream.write(json.dumps(record, indent=2, sort_keys=True, allow_nan=False) + "\n")
        os.replace(name, target)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    return target


def empty_record(run_id: str, hai_type: str, config_sha: str) -> dict[str, Any]:
    """The record of a type for which nothing was compared, before its status, its reason and its inputs are filled in."""
    return {
        "schema_version": 3,
        "kind": "drift_record",
        "run_id": run_id,
        "hai_type": hai_type,
        "population": None,
        "status": "skipped",
        "skip_reason": None,
        "config_sha256": config_sha,
        "evidently_version": None,
        "reference": None,
        "current": None,
        "features": [],
        "excluded_features": [],
        "feature_count": 0,
        "drifted_count": 0,
        "drift_share": None,
        "triggered": False,
    }


def refuse(out: Path, run_id: str, hai_type: str, reason: str, config_sha: str) -> Path:
    """Write the record of a type that cannot be judged, with the name of its refusal. It triggers nothing."""
    return write_record(out, empty_record(run_id, hai_type, config_sha) | {"status": "refused", "skip_reason": reason})


def build_record(arguments: argparse.Namespace, on_report: Callable[[Any], None] | None = None) -> dict[str, Any]:
    """Compare the two matrices and return the drift record. ``on_report`` gets Evidently's report when one is computed."""
    config, config_sha = drift_config.load(arguments.config)
    reference_manifest = read_manifest(arguments.reference_manifest, "reference_manifest", REFERENCE_FIELDS)
    current_manifest = read_manifest(arguments.current_manifest, "current_manifest", CURRENT_FIELDS)
    features = read_features(arguments.features)
    for key in ("hai_type", "population"):
        if reference_manifest[key] != current_manifest[key]:
            raise CheckError(f"{key}_mismatch", f"the reference is {reference_manifest[key]} and the current matrix is {current_manifest[key]}")
    newest = reference_manifest["newest_window_year"]
    reference, current = open_matrix(arguments.reference_matrix, "reference"), open_matrix(arguments.current_matrix, "current")
    _, reference_rows, _ = window_of(reference, None)
    window, window_rows, years = window_of(current, newest)
    window, current_rows, left_out = rows_of_reference_hospitals(reference, window)
    record = empty_record(arguments.run_id, reference_manifest["hai_type"], config_sha) | {
        "population": reference_manifest["population"],
        "reference": {"matrix_sha256": sha256_of(arguments.reference_matrix), "newest_window_year": newest, "rows": reference_rows},
        "current": {"matrix_sha256": sha256_of(arguments.current_matrix), "rows": current_rows, "hospitals_left_out": left_out, "window_years": years},
    }
    if record["population"] not in config["trigger_populations"]:
        record["skip_reason"] = "population_not_monitored"
    elif window_rows == 0:
        record["skip_reason"] = "no_new_window"
    elif current_rows < config["minimum_current_rows"]:
        record["skip_reason"] = "too_few_current_rows"
    if record["skip_reason"] is None:
        require_columns(reference, current, features)
        compared, excluded = comparable_features(reference, window, features)
        kinds = feature_kinds(reference, current, compared)
        try:
            evidently_report.ensure()
            frames = [rows.project(", ".join(quote(name) for name in compared)).df() for rows in (reference, window.order(SPINE_KEY))]
            version, found = evidently_report.run(
                frames[0],
                frames[1],
                [name for name in compared if kinds[name] == "numerical"],
                [name for name in compared if kinds[name] == "categorical"],
                config,
                on_report,
            )
        except evidently_report.DependencyMissing as error:
            raise CheckError("dependency_missing", f"the report needs Evidently and pandas: {error}", 3) from None
        except (ArithmeticError, LookupError, TypeError, ValueError) as error:
            raise CheckError("report_failed", f"Evidently could not compare the features: {type(error).__name__}: {error}") from error
        listed = [{"name": name, **found[name]} for name in compared]
        drifted = sum(item["drifted"] for item in listed)
        share = drifted / len(listed)
        record |= {
            "status": "checked",
            "evidently_version": version,
            "features": listed,
            "excluded_features": excluded,
            "feature_count": len(listed),
            "drifted_count": drifted,
            "drift_share": share,
            "triggered": share >= config["drift_share"],
        }
    return record


def run(arguments: argparse.Namespace) -> Path:
    """Write the record of one type and return its path. A matrix that DuckDB cannot read is refused by name."""
    try:
        record = build_record(arguments)
    except duckdb.Error as error:
        raise CheckError("matrix_unreadable", f"a matrix cannot be read: {error}") from None
    return write_record(arguments.out, record)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for option in ("reference-matrix", "reference-manifest", "current-matrix", "current-manifest", "features"):
        parser.add_argument(f"--{option}", type=Path, required=True)
    parser.add_argument("--run-id", required=True, help="the drift run id, for example drift_elastic_net_0a1b2c3d")
    parser.add_argument("--out", type=Path, required=True, help="the folder that receives drift_<HAI type>.json")
    parser.add_argument("--config", type=Path, default=drift_config.CONFIG)
    arguments = parser.parse_args(argv)
    try:
        config, _ = drift_config.load(arguments.config)
        with deadline(int(config["deadline_seconds"])):
            target = run(arguments)
    except (CheckError, drift_config.ConfigError) as error:
        sys.stderr.write(f"drift check failed: {error}\n")
        return error.code if isinstance(error, CheckError) else 2
    sys.stdout.write(f"drift record {target}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
