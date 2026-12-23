"""E2E cases for the drift task's phase runner (``monitoring.aws_run``) on synthetic fixtures: no real record, no AWS call.

The phases run on one shared workspace, as the containers of the task do. The baseline phase gets the DVC E2E's run store with a registry stand-in, the
current phase the training extract cases' synthetic feature reader, and the publish phase an in-memory S3 client. These are declared substitutions. The check
phase runs as the real command, since it reads only files. A check that needs Evidently reports blocked, never passed.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import io
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from monitoring import drift_cases, reader_cases
from monitoring.drift_check import HAI_TYPES, CheckError
from scripts import data_key
from scripts.infrastructure import startup_check
from scripts.process import run_command
from scripts.training import lane_b_cases
from scripts.training.presigned_probe import PROXY_SWITCH, ProbingClient

ROOT = Path(__file__).resolve().parents[1]
PYTHON = str(ROOT / ".venv/bin/python")
EVIDENTLY_PROGRAM = str(ROOT / ".tools/evidently/bin/python")
RUN = drift_cases.RUN_ID
# The task definition names the bucket and the data key together. The key is a synthetic ARN: no account and no key has these numbers.
BUCKET = "bucket-for-tests"
STAND_IN_DATA_KEY = "arn:aws:kms:us-west-2:" + "1" * 12 + ":key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
Problems = list[str]


class Missing(Exception):
    """What boto3 raises for an absent key."""

    response = {"Error": {"Code": "NoSuchKey"}}


class PreconditionFailed(Exception):
    """What boto3 raises for a conditional write onto a key that exists."""

    response = {"Error": {"Code": "PreconditionFailed"}}


class Interrupted(Exception):
    """A write that never reached the bucket, as a lost connection or a stopped task leaves it."""


class MemoryS3:
    """The S3 calls the task and the DAG make, on a dictionary. A put with ``IfNoneMatch="*"`` fails on a key that exists, as S3 does, and ``fail_on`` names
    keys whose put is interrupted before it writes."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.puts: list[str] = []
        self.conditions: list[str | None] = []
        self.fail_on: set[str] = set()

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        key = (arguments["Bucket"], arguments["Key"])
        if arguments["Key"] in self.fail_on:
            raise Interrupted(f"the put of {arguments['Key']} was interrupted")
        if arguments.get("IfNoneMatch") == "*" and key in self.objects:
            raise PreconditionFailed(f"{arguments['Key']} exists")
        self.objects[key] = bytes(arguments["Body"])
        self.puts.append(arguments["Key"])
        self.conditions.append(arguments.get("IfNoneMatch"))
        return {}

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        """The listing of a prefix with a delimiter: the keys that hold no delimiter after the prefix, and the first folder name of the others."""
        prefix, delimiter = arguments.get("Prefix", ""), arguments.get("Delimiter")
        keys = sorted(key for bucket, key in self.objects if bucket == arguments["Bucket"] and key.startswith(prefix))
        folders = sorted({prefix + key[len(prefix) :].split(delimiter, 1)[0] + delimiter for key in keys if delimiter and delimiter in key[len(prefix) :]})
        return {
            "Contents": [{"Key": key} for key in keys if not delimiter or delimiter not in key[len(prefix) :]],
            "CommonPrefixes": [{"Prefix": folder} for folder in folders],
            "IsTruncated": False,
        }

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        key = (arguments["Bucket"], arguments["Key"])
        if key not in self.objects:
            raise Missing(f"no object {key}")
        return {"Body": io.BytesIO(self.objects[key])}


def publish(s3: Any, work: Path, *live: str, run: str = RUN, key: str | None = STAND_IN_DATA_KEY) -> Any:
    """The publish phase as the task runs it, with the data key in its environment (``key`` None leaves it out). ``live`` names the type of a live
    run, which has a publish phase of its own."""
    with mock.patch.dict(os.environ):
        os.environ.pop(data_key.VARIABLE, None)
        if key is not None:
            os.environ[data_key.VARIABLE] = key
        phase = aws_run().publish_live_phase if live else aws_run().publish_phase
        return phase(s3, BUCKET, work, run, *live)


def aws_run() -> Any:
    return importlib.import_module("monitoring.aws_run")


def workspace_with_two_baselines(folder: Path) -> tuple[reader_cases.Baseline, Path]:
    """A baseline for HAI_1 only: the stand-in registry has no production alias for the other five types."""
    baseline = reader_cases.Baseline(folder, columns=["c001__score__number", "state_code"], manifest=reader_cases.manifest_document(newest_window_year=2024))
    return baseline, folder / "work"


def baseline_phase_fetches_the_monitorable_types(folder: Path) -> Problems:
    baseline, work = workspace_with_two_baselines(folder)
    done = aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    problems = []
    if done["monitored"] != ["HAI_1"] or sorted(done["unmonitored"]) != ["HAI_2", "HAI_3", "HAI_4", "HAI_5", "HAI_6"]:
        problems.append(f"monitored {done['monitored']}, unmonitored {sorted(done['unmonitored'])}")
    if set(done["unmonitored"].values()) != {"no_production_model"}:
        problems.append(f"the reasons are {done['unmonitored']}")
    files = sorted(path.name for path in (work / "drift" / RUN / "HAI_1").iterdir())
    if files != ["features.json", "reference.parquet", "reference_manifest.json"]:
        problems.append(f"HAI_1 holds {files}")
    return problems


def baseline_phase_resumes(folder: Path) -> Problems:
    baseline, work = workspace_with_two_baselines(folder)
    first = aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    baseline.store.aliases.clear()
    again = aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    return [] if again == first else ["a rerun in the same workspace asked the registry again and changed the result"]


def baseline_phase_with_nothing_to_monitor(folder: Path) -> Problems:
    baseline = reader_cases.Baseline(folder, alias=False)
    work = folder / "work"
    done = aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    return [] if done["monitored"] == [] and len(done["unmonitored"]) == len(HAI_TYPES) else [f"expected six unmonitored types, got {done}"]


def baseline_phase_fails_on_a_broken_type(folder: Path) -> Problems:
    """A type that has a Production model but a damaged run is a failure, not an unmonitored type, and leaves no done record."""
    baseline = reader_cases.Baseline(folder, artifacts=False)
    work = folder / "work"
    try:
        aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    except CheckError as error:
        return [] if "artifact_missing" in str(error) and not (work / "drift" / RUN / "baseline.done.json").exists() else [f"unexpected: {error}"]
    return ["a damaged Production run was recorded as unmonitored"]


def current_phase_reads_each_monitored_type(folder: Path) -> Problems:
    baseline, work = workspace_with_two_baselines(folder)
    aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    (folder / "feature").mkdir()
    current = reader_cases.Current(folder / "feature")
    done = aws_run().current_phase(current.root, current.reader, work, RUN, features_run="latest")
    manifest = json.loads((work / "drift" / RUN / "HAI_1" / "current_manifest.json").read_text())
    problems = [] if done["types"] == ["HAI_1"] else [f"the phase covered {done['types']}"]
    if (manifest["hai_type"], manifest["population"], manifest["row_count"]) != ("HAI_1", "primary", 4):
        problems.append(f"the current manifest is {manifest}")
    return problems


def run_check(work: Path, extra: list[str] | None = None, *, evidently: bool = False) -> tuple[int, str]:
    """Start the check phase as the real command, under the Evidently environment when the case needs the comparison to run."""
    done = run_command(
        EVIDENTLY_PROGRAM if evidently else PYTHON,
        ["-m", "monitoring.aws_run", "check", f"--run={RUN}", f"--work={work}", *(extra or [])],
        cwd=ROOT,
        timeout=300,
    )
    return done.returncode, done.stdout + done.stderr


def prepared_workspace(folder: Path, *, population: str = "primary", current_year: int = 2022, fixture: drift_cases.Fixture | None = None) -> Path:
    """A workspace as the baseline and current phases leave it, for HAI_1, written from the drift fixtures (or from ``fixture``)."""
    work = folder / "work"
    type_folder = work / "drift" / RUN / "HAI_1"
    type_folder.mkdir(parents=True)
    fixture = fixture or drift_cases.Fixture(population=population, current_population=population, current_year=current_year)
    paths = drift_cases.write_inputs(folder, fixture)
    for name, target in (
        ("reference-matrix", "reference.parquet"),
        ("reference-manifest", "reference_manifest.json"),
        ("current-matrix", "current.parquet"),
        ("current-manifest", "current_manifest.json"),
        ("features", "features.json"),
    ):
        (type_folder / target).write_bytes(paths[name].read_bytes())
    (work / "drift" / RUN / "baseline.done.json").write_text(json.dumps({"phase": "baseline", "run_id": RUN, "monitored": ["HAI_1"], "unmonitored": {}}) + "\n")
    return work


def check_phase_skips_without_a_new_window(folder: Path) -> Problems:
    work = prepared_workspace(folder, current_year=2021)
    code, text = run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    if code != 0 or not path.is_file():
        return [f"exit {code}, record present {path.is_file()}: {text[:300]}"]
    record = json.loads(path.read_text())
    return [] if (record["status"], record["skip_reason"], record["triggered"]) == ("skipped", "no_new_window", False) else [f"unexpected record {record}"]


def check_phase_skips_the_sensitivity_population(folder: Path) -> Problems:
    work = prepared_workspace(folder, population="sensitivity")
    code, text = run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    return [] if code == 0 and path.is_file() and json.loads(path.read_text())["skip_reason"] == "population_not_monitored" else [f"exit {code}: {text[:300]}"]


def check_phase_names_a_missing_phase(folder: Path) -> Problems:
    work = folder / "work"
    (work / "drift" / RUN).mkdir(parents=True)
    code, text = run_check(work)
    return [] if code == 2 and "baseline_missing" in text else [f"expected exit 2 naming baseline_missing, got {code}: {text[:300]}"]


def check_phase_checks_with_evidently(folder: Path) -> Problems:
    work = prepared_workspace(folder)
    code, text = run_check(work, evidently=drift_cases.need_evidently())
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    return [] if code == 0 and json.loads(path.read_text())["status"] == "checked" else [f"exit {code}: {text[:300]}"]


def check_phase_excludes_a_feature_and_the_gate_still_decides(folder: Path) -> Problems:
    """The scheduled gate on a baseline whose feature has no reference value: the record names the exclusion, the marker carries the record and the gate reads
    ``triggered`` as before (here a drifted compared feature trains the type)."""
    fixture = drift_cases.Fixture(null_in_reference=("f_num_d",), shifted=drift_cases.NUMERIC[:3], features=drift_cases.NUMERIC)
    work = prepared_workspace(folder, fixture=fixture)
    path = work / "drift" / RUN / "baseline.done.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | {"model": "m2"}) + "\n")
    code, text = run_check(work, evidently=drift_cases.need_evidently())
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    s3 = MemoryS3()
    publish(s3, work)
    record = json.loads(s3.objects[(BUCKET, f"drift/{RUN}/drift_HAI_1.json")])
    marker = json.loads(s3.objects[(BUCKET, f"drift/{RUN}/_complete.json")])
    problems = (
        []
        if record["excluded_features"] == [{"name": "f_num_d", "reason": "all_missing_in_reference"}]
        else [f"excluded_features {record['excluded_features']}"]
    )
    if (record["feature_count"], record["drifted_count"], record["triggered"]) != (3, 3, True):
        problems.append(f"the counts are {record['feature_count']} compared, {record['drifted_count']} drifted, triggered {record['triggered']}")
    if marker["gate"]["decisions"] != {"HAI_1": {"train": True, "reason": "drifted"}}:
        problems.append(f"the gate decision is {marker['gate']['decisions']}")
    return problems


def check_phase_without_evidently_names_it(folder: Path) -> Problems:
    work = prepared_workspace(folder)
    code, text = run_check(work)
    problems = [] if code == 3 else [f"expected exit 3, got {code}: {text[:300]}"]
    if "dependency_missing" not in text:
        problems.append(f"the message does not name the missing dependency: {text[:300]}")
    return problems


def publish_records(folder: Path, s3: MemoryS3, *, records: bool = True, gate_model: str | None = None) -> tuple[Path, Any]:
    work = prepared_workspace(folder, current_year=2021)
    if gate_model is not None:
        path = work / "drift" / RUN / "baseline.done.json"
        path.write_text(json.dumps(json.loads(path.read_text()) | {"model": gate_model}) + "\n")
    code, text = run_check(work)
    if code != 0:
        raise ValueError(f"the fixture check failed: {text[:300]}")
    if not records:
        for path in (work / "drift" / RUN / "records").glob("*.json"):
            path.rename(path.with_suffix(".moved"))
    return work, publish(s3, work)


def publish_writes_records_then_the_marker(folder: Path) -> Problems:
    s3 = MemoryS3()
    work, done = publish_records(folder, s3)
    record = (work / "drift" / RUN / "records" / "drift_HAI_1.json").read_bytes()
    marker = json.loads(s3.objects[(BUCKET, f"drift/{RUN}/_complete.json")])
    problems = []
    if s3.puts != [f"drift/{RUN}/drift_HAI_1.json", f"drift/{RUN}/_complete.json"]:
        problems.append(f"the writes were {s3.puts}; the marker must come last")
    if s3.objects[(BUCKET, f"drift/{RUN}/drift_HAI_1.json")] != record:
        problems.append("the uploaded record differs from the file")
    if marker != {"run_id": RUN, "monitored": ["HAI_1"], "unmonitored": {}, "files": {"drift_HAI_1.json": hashlib.sha256(record).hexdigest()}}:
        problems.append(f"the marker is {marker}")
    return problems or ([] if done["files"] == ["drift_HAI_1.json"] else [f"the phase reports {done}"])


def publish_without_the_data_key_is_refused(folder: Path) -> Problems:
    """The same publish in a task that names no data key: it is refused by name before any object is written, for the scheduled run and for a live run."""
    s3 = MemoryS3()
    work, _ = publish_records(folder, MemoryS3())
    live = work / "drift_live" / RUN
    live.mkdir(parents=True)
    for name in aws_run().live_names("HAI_1"):
        (live / name).write_text(json.dumps({"run_id": RUN}))
    problems = []
    for label, kind in (("scheduled", ()), ("live", ("HAI_1",))):
        try:
            publish(s3, work, *kind, key=None)
        except data_key.DataKeyError as error:
            problems += [] if data_key.VARIABLE in str(error) else [f"the {label} refusal does not name the variable: {error}"]
        else:
            problems.append(f"the {label} publish without the data key was not refused")
    return problems + ([f"a refused publish wrote {s3.puts}"] if s3.puts else [])


def publish_repeats_to_the_same_result(folder: Path) -> Problems:
    s3 = MemoryS3()
    work, _ = publish_records(folder, s3)
    first = dict(s3.objects)
    publish(s3, work)
    return [] if s3.objects == first and len(s3.objects) == 2 else ["a second publish changed or added objects"]


def publish_with_no_records_still_marks_the_run(folder: Path) -> Problems:
    s3 = MemoryS3()
    work = folder / "work"
    (work / "drift" / RUN).mkdir(parents=True)
    (work / "drift" / RUN / "baseline.done.json").write_text(
        json.dumps({"phase": "baseline", "run_id": RUN, "monitored": [], "unmonitored": {"HAI_1": "no_production_model"}}) + "\n"
    )
    publish(s3, work)
    marker = json.loads(s3.objects[(BUCKET, f"drift/{RUN}/_complete.json")])
    return (
        [] if marker["files"] == {} and marker["monitored"] == [] and marker["unmonitored"] == {"HAI_1": "no_production_model"} else [f"the marker is {marker}"]
    )


def publish_refuses_a_monitored_type_without_a_record(folder: Path) -> Problems:
    s3 = MemoryS3()
    try:
        publish_records(folder, s3, records=False)
    except CheckError as error:
        return [] if "record_missing" in str(error) and not s3.objects else [f"unexpected: {error}, objects {len(s3.objects)}"]
    return ["a monitored type without a record was published"]


def publish_refuses_a_record_of_another_run(folder: Path) -> Problems:
    s3 = MemoryS3()
    work = prepared_workspace(folder, current_year=2021)
    run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    path.write_text(path.read_text().replace(RUN, "drift_elastic_net_ffffffff"))
    try:
        publish(s3, work)
    except CheckError as error:
        return [] if "record_stale" in str(error) and not s3.objects else [f"unexpected: {error}, objects {len(s3.objects)}"]
    return ["a record of another run was published"]


def main_prepares_the_environment_of_the_dvc_and_mlflow_clients(folder: Path) -> Problems:
    """The phase command points DVC at the bucket's dvc/ prefix and turns telemetry off, as the training task does, unless the caller set a value."""
    work = prepared_workspace(folder, current_year=2021)
    with mock.patch.dict(os.environ, {"DATA_BUCKET_NAME": "bucket-for-tests"}, clear=False):
        for name in ("DVC_REMOTE_URL", "DVC_NO_ANALYTICS", "MLFLOW_HTTP_REQUEST_MAX_RETRIES"):
            os.environ.pop(name, None)
        aws_run().main(["check", f"--run={RUN}", f"--work={work}"])
        seen = {name: os.environ.get(name) for name in ("DVC_REMOTE_URL", "DVC_NO_ANALYTICS", "MLFLOW_HTTP_REQUEST_MAX_RETRIES")}
        os.environ["DVC_REMOTE_URL"] = "s3://another/dvc/"
        aws_run().main(["check", f"--run={RUN}", f"--work={work}"])
        kept = os.environ["DVC_REMOTE_URL"]
        for name in (
            "DVC_REMOTE_URL",
            "DVC_NO_ANALYTICS",
            "MLFLOW_HTTP_REQUEST_MAX_RETRIES",
            "MLFLOW_DISABLE_TELEMETRY",
            "DO_NOT_TRACK",
            "MLFLOW_HTTP_REQUEST_TIMEOUT",
        ):
            os.environ.pop(name, None)
    expected = {"DVC_REMOTE_URL": "s3://bucket-for-tests/dvc/", "DVC_NO_ANALYTICS": "1", "MLFLOW_HTTP_REQUEST_MAX_RETRIES": "0"}
    problems = [] if seen == expected else [f"the environment is {seen}"]
    return problems if kept == "s3://another/dvc/" else [*problems, "a caller's DVC remote was replaced"]


# The task variables mark an ECS task, so the phase derives engine limits first; these cases stub that step, which reads container memory that a Mac host lacks.
TASK_READER_VARIABLES = {
    "DATA_BUCKET_NAME": "bucket-for-tests",
    "POLARIS_URI": "http://10.0.1.20:8181/api/catalog",
    "POLARIS_CLIENT_ID": "reader-id",
    "POLARIS_CLIENT_SECRET": "reader-secret",
    "AWS_REGION": "us-west-2",
    "AWS_EXECUTION_ENV": "AWS_ECS_EC2",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "/v2/credentials/00000000-0000-0000-0000-000000000000",
}


def current_phase_prepares_the_aws_feature_reader(folder: Path) -> Problems:
    """The task definition sets none of the FEAST variables, so the phase must set them before it opens the reader, as the training extract does."""
    work = prepared_workspace(folder, current_year=2021)
    seen: dict[str, str] = {}

    def capture(stack: Any, root: Path, features_run: str) -> object:
        seen.update(os.environ)
        raise aws_run().CheckError("stop_here", "the environment was captured", 9)

    with (
        mock.patch.dict(os.environ, TASK_READER_VARIABLES, clear=True),
        mock.patch.object(importlib.import_module("scripts.lakehouse.task_capacity"), "apply", lambda: None),
        mock.patch.object(startup_check, "open_connection", lambda *_arguments: None),
        mock.patch.object(startup_check, "ISOLATED", False),
        mock.patch.object(importlib.import_module("monitoring.current_window"), "open_reader", capture),
    ):
        aws_run().main(["current", f"--run={RUN}", f"--work={work}"])
    expected = {
        "FEAST_PROFILE": "aws",
        "FEAST_NAMESPACE": "features",
        "FEAST_CATALOG_TYPE": "rest",
        "FEAST_REGISTRY_PATH": "s3://bucket-for-tests/lakehouse/feast/registry.pb",
    }
    problems = [f"{name} is {seen.get(name)!r}, expected {value!r}" for name, value in expected.items() if seen.get(name) != value]
    if not seen.get("FEAST_RUN_FOLDER"):
        problems.append("FEAST_RUN_FOLDER is not set")
    return problems


def current_phase_environment_selects_the_aws_branch_of_the_real_reader(folder: Path) -> Problems:
    """The real reader chooses its branch from the environment. With the phase's environment it must take the AWS branch and check the catalog address."""
    from scripts.features import feast_aws, publication_reads, training_extract

    work = prepared_workspace(folder, current_year=2021)
    visited: list[str] = []

    def check_endpoint(value: str) -> str:
        visited.append(value)
        return value

    def stop(stack: Any, root: Path, features_run: str) -> object:
        with (
            contextlib.ExitStack() as inner,
            mock.patch.object(feast_aws, "check_endpoint", check_endpoint),
            mock.patch.object(publication_reads, "polaris_token", side_effect=RuntimeError("token exchange reached")),
        ):
            try:
                inner.enter_context(training_extract.live_reader(root, os.environ, features_run))
            except RuntimeError as error:
                visited.append(str(error))
        raise aws_run().CheckError("stop_here", "the reader branch was observed", 9)

    with (
        mock.patch.dict(os.environ, TASK_READER_VARIABLES, clear=True),
        mock.patch.object(importlib.import_module("scripts.lakehouse.task_capacity"), "apply", lambda: None),
        mock.patch.object(startup_check, "open_connection", lambda *_arguments: None),
        mock.patch.object(startup_check, "ISOLATED", False),
        mock.patch.object(importlib.import_module("monitoring.current_window"), "open_reader", stop),
    ):
        aws_run().main(["current", f"--run={RUN}", f"--work={work}"])
    return [] if visited == [TASK_READER_VARIABLES["POLARIS_URI"], "token exchange reached"] else [f"the reader did not take the AWS branch: {visited}"]


class NewestPublicationReader:
    """The synthetic reader with a later publication committed after the requested model run: a request for the newest publication selects that one."""

    def __init__(self, reader: Any, newest: str) -> None:
        self.reader = reader
        self.newest = newest
        reader.published[newest] = {"snapshot_set": {"feature_matrix_m2": 11}, "base_run": lane_b_cases.BASE}
        reader.heads[newest] = dict(reader.published[newest]["snapshot_set"])

    def publication(self, run: str | None) -> Any:
        return self.reader.publication(self.newest if run is None else run)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.reader, name)


def current_cli_reads_the_model_run_it_is_given(folder: Path) -> Problems:
    """``current --features-run <model run>`` reads that run's publication, though a later publication is the newest: the run reaches ``current_window.build``
    and its manifest, and the reader is opened for it too."""
    baseline, work = workspace_with_two_baselines(folder)
    aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    (folder / "feature").mkdir()
    current = reader_cases.Current(folder / "feature")
    reader = NewestPublicationReader(current.reader, "drift_elastic_net_22222222")
    current_window = importlib.import_module("monitoring.current_window")
    opened: list[str] = []
    built: list[str] = []
    build = current_window.build

    def open_reader(stack: Any, root: Path, features_run: str) -> object:
        opened.append(features_run)
        return reader

    def spy(*arguments: Any, **keywords: Any) -> Path:
        built.append(keywords["features_run"])
        return build(*arguments, **keywords)

    problems: Problems = []
    with (
        mock.patch.dict(os.environ, TASK_READER_VARIABLES, clear=True),
        mock.patch.object(importlib.import_module("scripts.lakehouse.task_capacity"), "apply", lambda: None),
        mock.patch.object(startup_check, "open_connection", lambda *_arguments: None),
        mock.patch.object(startup_check, "ISOLATED", False),
        mock.patch.object(current_window, "open_reader", open_reader),
        mock.patch.object(current_window, "build", spy),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()) as errors,
    ):
        try:
            status = aws_run().main(["current", f"--run={RUN}", f"--work={work}", f"--root={current.root}", f"--features-run={lane_b_cases.PUBLICATION}"])
        except ValueError as error:
            status = 0
            problems.append(f"the command read another publication than the requested {lane_b_cases.PUBLICATION}: {error}")
    if status != 0:
        problems.append(f"the command exited {status}: {errors.getvalue()[:300]}")
    if opened != [lane_b_cases.PUBLICATION] or built != [lane_b_cases.PUBLICATION]:
        problems.append(f"the requested run {lane_b_cases.PUBLICATION} reached open_reader as {opened} and current_window.build as {built}")
    path = work / "drift" / RUN / "HAI_1" / "current_manifest.json"
    selected = json.loads(path.read_text()).get("publication_run_id") if path.is_file() else None
    return problems if selected == lane_b_cases.PUBLICATION else [*problems, f"the current manifest names the publication {selected}"]


def cli_names_missing_clients(phase: str, needle: str) -> Callable[[Path], Problems]:
    def case(folder: Path) -> Problems:
        work = folder / "work"
        (work / "drift" / RUN).mkdir(parents=True)
        (work / "drift" / RUN / "baseline.done.json").write_text(
            json.dumps({"phase": "baseline", "run_id": RUN, "monitored": ["HAI_1"], "unmonitored": {}}) + "\n"
        )
        done = run_command(PYTHON, ["-m", "monitoring.aws_run", phase, f"--run={RUN}", f"--work={work}"], cwd=ROOT, timeout=120)
        text = done.stdout + done.stderr
        problems = [] if done.returncode == 3 else [f"expected exit 3, got {done.returncode}: {text[:300]}"]
        if "dependency_missing" not in text or needle not in text.lower():
            problems.append(f"the message does not name {needle}: {text[:300]}")
        return problems

    return case


def publish_cli_refuses_a_bad_bucket_name(folder: Path) -> Problems:
    """The command refuses before it makes any client, so this case reaches no AWS service."""
    work = prepared_workspace(folder, current_year=2021)
    done = run_command(PYTHON, ["-m", "monitoring.aws_run", "publish", f"--run={RUN}", f"--work={work}", "--bucket=Not_A_Bucket"], cwd=ROOT, timeout=120)
    text = done.stdout + done.stderr
    return [] if done.returncode == 2 and "bucket_invalid" in text else [f"expected exit 2 naming bucket_invalid, got {done.returncode}: {text[:300]}"]


def presigned_modules(client: Any) -> dict[str, Any]:
    """The ``sys.modules`` entry that gives ``client`` for ``import_module("mlflow.tracking")``, as a job gets it over an S3 artifact server."""
    return {"mlflow.tracking": SimpleNamespace(MlflowClient=lambda **arguments: client)}


def baseline_phase_reads_artifacts_through_the_tracking_server(folder: Path) -> Problems:
    """The task's baseline phase opens its own MLflow client. A client with no download setting reads each artifact straight from S3 with a presigned URL,
    which the task cannot reach (the live failure ``artifact_missing: bundle/feature_list.json``), so every download must go through the tracking server."""
    baseline, work = workspace_with_two_baselines(folder)
    client = ProbingClient(baseline.store)
    module = aws_run()
    with mock.patch.dict(os.environ, {"MLFLOW_TRACKING_URI": "http://mlflow:5100"}), mock.patch.dict(sys.modules, presigned_modules(client)):
        os.environ.pop(PROXY_SWITCH, None)
        try:
            done = module.baseline_phase(module.open_store(), work, RUN, project=baseline.work.project)
        except CheckError as error:
            return [f"the baseline phase failed: {error}"]
    problems = [] if client.direct_reads == 0 else [f"{client.direct_reads} artifact downloads went to S3 with a presigned URL"]
    return problems + ([] if done["monitored"] == ["HAI_1"] else [f"the phase monitored {done['monitored']}"])


def baseline_cli_reads_artifacts_through_the_tracking_server(folder: Path) -> Problems:
    """The baseline command opens its own client too: it reads an artifact through the tracking server, never with a presigned URL."""
    module = importlib.import_module("monitoring.baseline")
    baseline = reader_cases.Baseline(folder)
    client = ProbingClient(baseline.store)
    scratch = folder / "scratch"
    scratch.mkdir()

    def fetch(store: Any, hai_type: str, out: Path, **options: Any) -> Any:
        store.download_artifacts("run1", "bundle/feature_list.json", str(scratch))
        return SimpleNamespace(hai_type=hai_type, run_id="run1", version="1")

    arguments = ["--hai-type", "HAI_1", "--tracking-uri", "http://mlflow:5100", "--out", str(folder / "out")]
    with mock.patch.dict(os.environ), mock.patch.dict(sys.modules, presigned_modules(client)), mock.patch.object(module, "fetch", fetch):
        os.environ.pop(PROXY_SWITCH, None)
        code = module.main(arguments)
    return [] if code == 0 and client.direct_reads == 0 else [f"exit {code}, {client.direct_reads} artifact downloads went to S3 with a presigned URL"]


def cases() -> list[tuple[str, Callable[[Path], Problems]]]:
    return [
        ("task_baseline_fetches_the_monitorable_types", baseline_phase_fetches_the_monitorable_types),
        ("task_baseline_resumes", baseline_phase_resumes),
        ("task_baseline_reads_artifacts_through_the_tracking_server", baseline_phase_reads_artifacts_through_the_tracking_server),
        ("task_baseline_cli_reads_artifacts_through_the_tracking_server", baseline_cli_reads_artifacts_through_the_tracking_server),
        ("task_baseline_fails_on_a_broken_type", baseline_phase_fails_on_a_broken_type),
        ("task_baseline_with_nothing_to_monitor", baseline_phase_with_nothing_to_monitor),
        ("task_current_reads_each_monitored_type", current_phase_reads_each_monitored_type),
        ("task_check_skips_without_a_new_window", check_phase_skips_without_a_new_window),
        ("task_check_skips_the_sensitivity_population", check_phase_skips_the_sensitivity_population),
        ("task_check_names_a_missing_phase", check_phase_names_a_missing_phase),
        ("task_check_without_evidently_names_it", check_phase_without_evidently_names_it),
        ("task_check_checks_with_evidently", check_phase_checks_with_evidently),
        ("task_check_excludes_a_feature_and_the_gate_still_decides", check_phase_excludes_a_feature_and_the_gate_still_decides),
        ("task_publish_writes_records_then_the_marker", publish_writes_records_then_the_marker),
        ("task_publish_without_the_data_key_is_refused", publish_without_the_data_key_is_refused),
        ("task_publish_repeats_to_the_same_result", publish_repeats_to_the_same_result),
        ("task_publish_with_no_records_still_marks_the_run", publish_with_no_records_still_marks_the_run),
        ("task_publish_refuses_a_monitored_type_without_a_record", publish_refuses_a_monitored_type_without_a_record),
        ("task_publish_refuses_a_record_of_another_run", publish_refuses_a_record_of_another_run),
        ("task_main_prepares_the_dvc_and_mlflow_environment", main_prepares_the_environment_of_the_dvc_and_mlflow_clients),
        ("task_current_phase_prepares_the_aws_feature_reader", current_phase_prepares_the_aws_feature_reader),
        ("task_current_phase_environment_selects_the_aws_reader_branch", current_phase_environment_selects_the_aws_branch_of_the_real_reader),
        ("task_current_cli_reads_the_model_run_it_is_given", current_cli_reads_the_model_run_it_is_given),
        ("task_baseline_cli_names_missing_mlflow", cli_names_missing_clients("baseline", "mlflow")),
        ("task_current_cli_names_the_feature_image", cli_names_missing_clients("current", "feature")),
        ("task_publish_cli_refuses_a_bad_bucket_name", publish_cli_refuses_a_bad_bucket_name),
    ]
