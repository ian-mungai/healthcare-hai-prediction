"""Log one finished training run per HAI type to MLflow, once: a parent run with its child runs, the DVC metafile and the snapshot tags.

The layout follows ``data_contracts/training/model_contract.json``: experiment ``hai_training_<type>``, a parent run ``<run_id>_<population>`` with the
required tags and a child run per model slot, research question and validation. A run is found by its ``run_id`` and ``step_key`` tags, never created twice.
The parent carries ``bundle_sha256`` last, as the completion mark. A parent that has it with the bundle's value is left as it is. A parent without it is an
interrupted attempt: the retry adopts it (a lost create response leaves such a run, found by its tags) and each child by its step key, logs only what is
missing and finishes them. No run is ever deleted. A parent with another bundle hash, or two parents of one key, fail. The client is any object with the
MLflow client calls used here (``MlflowClient`` has them).
"""

from __future__ import annotations

import importlib
import math
import os
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from scripts.training import dvc_baseline

RUN_TAG = "run_id"
STEP_TAG = "step_key"
PARENT_STEP = "parent"
PARENT_LINK = "mlflow.parentRunId"
PENDING = "pending_create."
ALL_RUNS = 3
COMPLETE_TAG = "bundle_sha256"
UNSAFE = re.compile(r"[^A-Za-z0-9_\-. /]")
NAME_LIMIT = 250
PROXY_DOWNLOADS = "MLFLOW_ENABLE_PROXY_MULTIPART_DOWNLOAD"


class TrackingError(Exception):
    """A tracking condition with its own failure name."""

    def __init__(self, name: str, detail: str) -> None:
        super().__init__(detail)
        self.name, self.detail = name, detail


class TrackingStore(Protocol):
    """The MLflow client calls this module makes."""

    def get_experiment_by_name(self, name: str) -> Any: ...

    def create_experiment(self, name: str) -> str: ...

    def get_experiment(self, experiment_id: str) -> Any: ...

    def set_experiment_tag(self, experiment_id: str, key: str, value: str) -> None: ...

    def delete_experiment_tag(self, experiment_id: str, key: str) -> None: ...

    def search_runs(self, experiment_ids: list[str], filter_string: str = "", run_view_type: int = 1, max_results: int = 1000) -> Sequence[Any]: ...

    def create_run(self, experiment_id: str, tags: dict[str, str] | None = None, run_name: str | None = None) -> Any: ...

    def log_param(self, run_id: str, key: str, value: Any) -> Any: ...

    def log_metric(self, run_id: str, key: str, value: float, timestamp: int | None = None, step: int | None = None) -> None: ...

    def set_tag(self, run_id: str, key: str, value: str) -> None: ...

    def log_artifact(self, run_id: str, local_path: str, artifact_path: str | None = None) -> None: ...

    def log_artifacts(self, run_id: str, local_dir: str, artifact_path: str | None = None) -> None: ...

    def set_terminated(self, run_id: str, status: str = "FINISHED") -> None: ...

    def get_run(self, run_id: str) -> Any: ...

    def download_artifacts(self, run_id: str, path: str, dst_path: str | None = None) -> str: ...

    def list_artifacts(self, run_id: str, path: str | None = None) -> Sequence[Any]: ...


@dataclass(frozen=True)
class RunSpec:
    """One run to log: its step key and tags, parameters, metrics, files and folders."""

    step_key: str
    tags: Mapping[str, str]
    params: Mapping[str, str]
    metrics: Mapping[str, float]
    artifacts: Sequence[tuple[Path, str]] = ()
    folders: Sequence[tuple[Path, str]] = ()


@dataclass(frozen=True)
class TypePlan:
    """Everything one HAI type records, built and checked before any tracking call."""

    hai_type: str
    experiment: str
    bundle_sha256: str
    parent: RunSpec
    children: Sequence[RunSpec]
    metafile: Path
    matrix_path: Path
    snapshots: Mapping[str, str]


def keep_downloads_on_tracking_server() -> None:
    """Make every run artifact download of this process go through the tracking server; call it before the MLflow client exists.

    A job reaches the tracking server only. The 3.18.0 client, with no setting, asks the server's ``/server-info``; the server advertises presigned downloads
    for an S3 artifact destination, and the client then reads each file straight from S3 and hides a failure of that read behind "Failed to download
    artifacts from path". Setting ``false`` before the client exists keeps every download on the tracking server. Every job that opens an MLflow client calls
    this one function (``open_store`` here and the drift task's and command's clients in ``monitoring``).
    """
    os.environ[PROXY_DOWNLOADS] = "false"


def open_store(uri: str) -> TrackingStore:
    """Open the MLflow client for the tracking URI the job is given; the training image carries the library."""
    keep_downloads_on_tracking_server()
    client: TrackingStore = importlib.import_module("mlflow.tracking").MlflowClient(tracking_uri=uri)
    return client


def metric_name(text: str) -> str:
    """Return a key MLflow accepts: letters, digits, underscore, dash, period, space and slash, at most 250 characters."""
    return UNSAFE.sub("_", text)[:NAME_LIMIT]


def numbers(prefix: str, value: Any) -> dict[str, float]:
    """Flatten every finite number under a nested result into metric names; text, booleans and missing values are skipped."""
    if isinstance(value, Mapping):
        found: dict[str, float] = {}
        for key, item in value.items():
            found |= numbers(f"{prefix}.{key}", item)
        return found
    if isinstance(value, list):
        found = {}
        for index, item in enumerate(value):
            found |= numbers(f"{prefix}.{index}", item)
        return found
    if isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value):
        return {metric_name(prefix): float(value)}
    return {}


def populate(store: TrackingStore, run_id: str, spec: RunSpec, kept: Any = None) -> None:
    """Log a spec's parameters, metrics, files and folders into a run; a run adopted from an earlier attempt gets only the parameters and metrics it lacks."""
    params = {} if kept is None else dict(kept.data.params)
    metrics = {} if kept is None else dict(kept.data.metrics)
    for key, value in spec.params.items():
        if params.get(key) != str(value):
            store.log_param(run_id, key, value)
    for key, number in spec.metrics.items():
        if key not in metrics:
            store.log_metric(run_id, key, number)
    for path, folder in spec.artifacts:
        store.log_artifact(run_id, str(path), folder)
    for path, folder in spec.folders:
        store.log_artifacts(run_id, str(path), folder)


def resolve_markers(store: TrackingStore, experiment_id: str, run: str) -> None:
    """Settle every pending marker of this training run: a marker whose create left a run is cleared, one whose create left nothing stops the step."""
    for key, value in sorted(dict(store.get_experiment(experiment_id).tags).items()):
        if not key.startswith(PENDING) or not value.startswith(f"{run}:"):
            continue
        identity = key.removeprefix(PENDING)
        if not store.search_runs([experiment_id], f"tags.create_identity = '{identity}'", run_view_type=ALL_RUNS, max_results=2):
            raise TrackingError("pending_create", f"an earlier create of {value} left no run (identity {identity}), so nothing was created")
        store.delete_experiment_tag(experiment_id, key)


def create_run_once(store: TrackingStore, experiment_id: str, run: str, step_key: str, tags: Mapping[str, str], name: str) -> str:
    """Send one create under a pending marker, so a lost response never leads to a blind second create; return the run ID."""
    identity = uuid.uuid4().hex
    store.set_experiment_tag(experiment_id, PENDING + identity, f"{run}:{step_key}")
    created = store.create_run(experiment_id, tags={**tags, "create_identity": identity}, run_name=name)
    store.delete_experiment_tag(experiment_id, PENDING + identity)
    return str(created.info.run_id)


def by_key(existing: Sequence[Any], hai_type: str, run: str) -> dict[str, Any]:
    """Return the runs of a training run by step key; a key held by two runs fails, because only one can be resumed."""
    found: dict[str, Any] = {}
    for item in existing:
        key = item.data.tags.get(STEP_TAG)
        if key in found:
            raise TrackingError("mlflow_duplicate_runs", f"two MLflow runs carry the key {key} of the training run {run} and type {hai_type}")
        found[str(key)] = item
    return found


def log_type(store: TrackingStore, plan: TypePlan, run: str) -> str:
    """Log one type's parent and child runs unless a complete parent exists; return the parent run ID."""
    found = store.get_experiment_by_name(plan.experiment)
    experiment_id = str(found.experiment_id) if found is not None else store.create_experiment(plan.experiment)
    resolve_markers(store, experiment_id, run)
    existing = list(store.search_runs([experiment_id], f"tags.{RUN_TAG} = '{run}'", max_results=1000))
    parents = [item for item in existing if item.data.tags.get(STEP_TAG) == PARENT_STEP]
    finished = [item for item in parents if COMPLETE_TAG in item.data.tags]
    if any(item.data.tags[COMPLETE_TAG] != plan.bundle_sha256 for item in finished):
        raise TrackingError("mlflow_bundle_conflict", f"a complete MLflow run of {run} and {plan.hai_type} carries another bundle hash")
    if len(finished) > 1:
        raise TrackingError("mlflow_duplicate_runs", f"{len(finished)} complete MLflow runs carry the training run {run} and type {plan.hai_type}")
    if finished:
        return str(finished[0].info.run_id)
    kept = by_key(existing, plan.hai_type, run)
    adopted = kept.pop(PARENT_STEP, None)
    parent_id = (
        str(adopted.info.run_id)
        if adopted is not None
        else create_run_once(store, experiment_id, run, plan.parent.step_key, plan.parent.tags, f"{run}_{plan.parent.tags['population']}")
    )
    populate(store, parent_id, plan.parent, adopted)
    for child in plan.children:
        before = kept.get(child.step_key)
        if before is not None and before.info.status == "FINISHED":
            continue
        child_id = (
            str(before.info.run_id)
            if before is not None
            else create_run_once(store, experiment_id, run, child.step_key, {**child.tags, PARENT_LINK: parent_id}, child.step_key)
        )
        populate(store, child_id, child, before)
        store.set_terminated(child_id, "FINISHED")
    dvc_baseline.log_baseline(plan.metafile, plan.matrix_path, dvc_baseline.Run(store, parent_id), plan.snapshots)
    store.set_terminated(parent_id, "FINISHED")
    store.set_tag(parent_id, COMPLETE_TAG, plan.bundle_sha256)
    return parent_id


def log_all(store: TrackingStore, plans: Sequence[TypePlan], run: str) -> dict[str, str]:
    """Log every type and return the parent run ID of each."""
    return {plan.hai_type: log_type(store, plan, run) for plan in plans}


def log_child(store: TrackingStore, experiment: str, parent_id: str | None, spec: RunSpec, run: str, bundle_sha256: str) -> str:
    """Log one more run once, as a child of a finished parent or alone: a complete run of the same key is kept, an incomplete one is adopted."""
    found = store.get_experiment_by_name(experiment)
    if found is None:
        raise TrackingError("mlflow_experiment_missing", f"the experiment {experiment} does not exist")
    experiment_id = str(found.experiment_id)
    resolve_markers(store, experiment_id, run)
    existing = list(store.search_runs([experiment_id], f"tags.{RUN_TAG} = '{run}' and tags.{STEP_TAG} = '{spec.step_key}'", max_results=1000))
    if any(COMPLETE_TAG in item.data.tags and item.data.tags[COMPLETE_TAG] != bundle_sha256 for item in existing):
        raise TrackingError("mlflow_bundle_conflict", f"a complete MLflow run of {run} and {spec.step_key} carries another bundle hash")
    complete = [item for item in existing if item.data.tags.get(COMPLETE_TAG) == bundle_sha256]
    if len(complete) > 1 or len(existing) > 1:
        raise TrackingError("mlflow_duplicate_runs", f"{len(existing)} MLflow runs carry the key {spec.step_key} of the training run {run}")
    if complete:
        return str(complete[0].info.run_id)
    kept = existing[0] if existing else None
    child_id = (
        str(kept.info.run_id)
        if kept is not None
        else create_run_once(store, experiment_id, run, spec.step_key, {**spec.tags, **({} if parent_id is None else {PARENT_LINK: parent_id})}, spec.step_key)
    )
    populate(store, child_id, spec, kept)
    store.set_terminated(child_id, "FINISHED")
    store.set_tag(child_id, COMPLETE_TAG, bundle_sha256)
    return child_id
