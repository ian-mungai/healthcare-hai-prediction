"""Fetch the Production model's drift baseline from MLflow and DVC.

``python -m monitoring.baseline --hai-type HAI_1 --tracking-uri URI --out DIR`` looks up the ``production`` alias of the type's registered model, reads the
source run's ``bundle/feature_list.json`` and ``extract/manifest_<type>.json`` artifacts, loads the run's training matrix with ``dvc_baseline.load`` and
writes the three inputs of ``monitoring.drift_check`` into ``DIR``: ``reference.parquet``, ``reference_manifest.json`` and ``features.json`` (the model's
matrix columns). The monitored columns are the ``kept_columns`` of the feature list, the features the fitted model uses, for a version that carries them. A
version trained before they were recorded (``columns`` only) is monitored on every listed column, and the drift check leaves out one that has no reference
value. Nothing is written when any step is refused, and a rerun writes the same bytes.

Exit codes: 0 written, 2 a refused input (the message names the failure), 3 a package is missing, 4 there is nothing to monitor (no Production model, or a
model without features). Run it from the repository root as a module, in an environment with MLflow and the pinned DVC.
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from monitoring import drift_config
from monitoring.drift_check import HAI_TYPES, POPULATIONS, CheckError, deadline
from scripts.command_flags import Once
from scripts.training import dvc_baseline, registry, run_tracking

ROOT = Path(__file__).resolve().parents[1]
MODEL_CONTRACT = ROOT / "data_contracts/training/model_contract.json"
NOTHING_TO_MONITOR = 4


@dataclass(frozen=True)
class Baseline:
    """What was fetched: the Production version's source run, the manifest of its matrix and the feature columns that the drift check monitors."""

    hai_type: str
    run_id: str
    version: str
    manifest: dict[str, Any]
    features: list[str]


def artifact(store: Any, run_id: str, path: str, scratch: Path) -> Any:
    """Download one JSON artifact of the run; any failure to find or read it is refused by its path and the error type, never the server's own text."""
    try:
        return json.loads(Path(store.download_artifacts(run_id, path, dst_path=str(scratch))).read_bytes())
    except Exception as error:
        raise CheckError("artifact_missing", f"{path} of run {run_id}: {type(error).__name__}") from None


def write_json(path: Path, document: Any) -> None:
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")


def fetch(
    store: Any,
    hai_type: str,
    out: Path,
    *,
    project: Path = ROOT,
    deadlines: dvc_baseline.Deadlines | None = None,
    model: str | None = None,
    feature_list_sha: str | None = None,
) -> Baseline:
    """Write the baseline inputs for ``hai_type`` into ``out`` and return what was fetched.

    With ``model`` the Production model must come from that model's run. With ``feature_list_sha`` it must have trained on that feature schema. Either mismatch
    leaves nothing to monitor and is named, so the drift gate can train.
    """
    if hai_type not in HAI_TYPES:
        raise CheckError("hai_type_invalid", f"{hai_type} is not one of {', '.join(HAI_TYPES)}")
    registered = json.loads(MODEL_CONTRACT.read_text())["registered_models"][hai_type]
    version = registry.champion(store, registered)
    if version is None:
        raise CheckError("no_production_model", f"{registered} has no version under the production alias", NOTHING_TO_MONITOR)
    run_id = str(version.run_id)
    with tempfile.TemporaryDirectory(prefix="baseline_") as temporary:
        scratch = Path(temporary)
        listing = artifact(store, run_id, "bundle/feature_list.json", scratch)
        columns, kept = listing.get("columns"), listing.get("kept_columns")
        manifest = artifact(store, run_id, f"extract/manifest_{hai_type}.json", scratch)
        if not isinstance(columns, list) or any(not isinstance(name, str) or not name for name in columns):
            raise CheckError("artifact_invalid", f"bundle/feature_list.json of run {run_id} must hold a list of column names")
        if not columns:
            raise CheckError("no_features", f"the production model of run {run_id} has no features", NOTHING_TO_MONITOR)
        if kept is not None:
            if (
                not isinstance(kept, list)
                or any(not isinstance(name, str) or not name for name in kept)
                or len(set(kept)) != len(kept)
                or not set(kept) <= set(columns)
            ):
                raise CheckError("artifact_invalid", f"kept_columns of bundle/feature_list.json of run {run_id} must be distinct names from its columns")
            if not kept:
                raise CheckError("no_features", f"the production model of run {run_id} kept no feature", NOTHING_TO_MONITOR)
            columns = kept
        if manifest.get("hai_type") != hai_type or manifest.get("population") not in POPULATIONS or not isinstance(manifest.get("newest_window_year"), int):
            raise CheckError("manifest_invalid", f"the extract manifest of run {run_id} must name {hai_type}, a population and an integer newest_window_year")
        if model is not None and manifest.get("model") != model:
            raise CheckError(
                "production_model_of_another_model", f"the production model of run {run_id} is {manifest.get('model')}, not {model}", NOTHING_TO_MONITOR
            )
        if feature_list_sha is not None and manifest.get("feature_list_sha256") != feature_list_sha:
            raise CheckError(
                "feature_schema_changed", f"the production model of run {run_id} trained on another feature schema than the {model} set", NOTHING_TO_MONITOR
            )
        try:
            matrix = dvc_baseline.load(dvc_baseline.Run(store, run_id), project=project, deadlines=deadlines)
        except dvc_baseline.BaselineError as error:
            raise CheckError("baseline_unloadable", str(error)) from None
        out.mkdir(parents=True, exist_ok=True)
        staged = Path(tempfile.mkdtemp(prefix=".baseline_", dir=out))
        try:
            shutil.copyfile(matrix, staged / "reference.parquet")
            write_json(staged / "reference_manifest.json", manifest)
            write_json(staged / "features.json", columns)
            for name in ("reference.parquet", "reference_manifest.json", "features.json"):
                os.replace(staged / name, out / name)
        finally:
            shutil.rmtree(staged, ignore_errors=True)
    return Baseline(hai_type, run_id, str(version.version), manifest, columns)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--hai-type", action=Once, required=True)
    parser.add_argument("--tracking-uri", required=True, help="the MLflow tracking and registry address")
    parser.add_argument("--out", type=Path, required=True, help="the folder that receives the three inputs of the drift check")
    parser.add_argument("--config", type=Path, default=drift_config.CONFIG)
    arguments = parser.parse_args(argv)
    try:
        config, _ = drift_config.load(arguments.config)
        run_tracking.keep_downloads_on_tracking_server()
        try:
            client = importlib.import_module("mlflow.tracking").MlflowClient(tracking_uri=arguments.tracking_uri, registry_uri=arguments.tracking_uri)
        except ImportError as error:
            raise CheckError("dependency_missing", f"the baseline reader needs the mlflow package: {error}", 3) from None
        with deadline(int(config["deadline_seconds"])):
            result = fetch(client, arguments.hai_type, arguments.out)
    except (CheckError, drift_config.ConfigError) as error:
        sys.stderr.write(f"baseline failed: {error}\n")
        return error.code if isinstance(error, CheckError) else 2
    sys.stdout.write(f"baseline {result.hai_type} run {result.run_id} version {result.version} in {arguments.out}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
