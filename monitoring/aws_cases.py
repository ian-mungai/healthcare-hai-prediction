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
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from monitoring import drift_cases, reader_cases
from monitoring.drift_check import HAI_TYPES, CheckError, parse_record
from scripts import data_key, metrics_push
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


def baseline_phase_refuses_a_broken_type(folder: Path) -> Problems:
    """A type that has a Production model but a damaged run is refused by name, never an unmonitored type (which would train), and the other types go on. A
    live run checks that one type only, so there the refusal fails the phase and leaves no done record."""
    baseline = reader_cases.Baseline(folder, artifacts=False)
    work = folder / "work"
    done = aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    problems = []
    if done["monitored"] != ["HAI_1"] or done.get("refused") != {"HAI_1": "artifact_missing"} or "HAI_1" in done["unmonitored"]:
        problems.append(f"the damaged run was recorded as {done}")
    if len(done["unmonitored"]) != len(HAI_TYPES) - 1:
        problems.append(f"the other types were not judged: {done['unmonitored']}")
    try:
        aws_run().baseline_phase(baseline.store, folder / "live", RUN, project=baseline.work.project, hai_types=("HAI_1",), record_versions=True)
    except CheckError as error:
        if "artifact_missing" not in str(error) or (folder / "live" / "drift" / RUN / "baseline.done.json").exists():
            problems.append(f"unexpected live refusal: {error}")
    else:
        problems.append("a live run went on without its baseline")
    return problems


def baseline_phase_fails_on_a_read_error(folder: Path) -> Problems:
    """The Production run holds its artifacts and the tracking server cannot send them. That says nothing about the type, so the phase fails by name and
    leaves no done record, and a later run reads the baseline again."""
    baseline, work = workspace_with_two_baselines(folder)
    store = reader_cases.FailingReads(baseline.store, downloads="extract/", listing=True)
    try:
        done = aws_run().baseline_phase(store, work, RUN, project=baseline.work.project)
    except CheckError as error:
        left = (work / "drift" / RUN / "baseline.done.json").exists()
        return [] if error.name == "baseline_unreadable" and not left else [f"the phase failed with {error}, done record left: {left}"]
    return [f"the phase went on as {done}"]


def a_run_that_refused_every_type_fails(folder: Path) -> Problems:
    """Every monitored type is refused and no type is due for training, so the run judged nothing: the publish phase keeps the records and fails with the
    reasons, and its marker names them and no record, so the DAG does not read it. A type that has no Production model trains by plan, so with one the run
    ends well."""
    fixtures = [of_type("HAI_1"), of_type("HAI_2", current_year=2022, null_in_current=("f_num_a",))]
    work = prepared_types(folder, fixtures, model="m2", production={"HAI_2": "m2"}, refused={"HAI_1": "artifact_missing"})
    code, text = run_check(work)
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    done = work / "drift" / RUN / "baseline.done.json"
    problems = a_refused_run_replaces_its_earlier_marker(work)
    for unmonitored in ({}, {"HAI_3": "no_production_model"}):
        done.write_text(json.dumps(json.loads(done.read_text()) | {"unmonitored": unmonitored}) + "\n")
        s3 = MemoryS3()
        failure = ""
        try:
            publish(s3, work)
        except CheckError as error:
            failure = str(error)
        problems += refused_record_problems(s3, "HAI_1", "artifact_missing") + refused_record_problems(s3, "HAI_2", "feature_all_missing")
        marker = json.loads(s3.objects.get((BUCKET, f"drift/{RUN}/_complete.json"), b"{}"))
        if unmonitored and (failure or "files" not in marker):
            problems.append(f"a run with a type to train failed: {failure}")
        if not unmonitored and ("files" in marker or not all(word in failure for word in ("every_type_refused", "artifact_missing", "feature_all_missing"))):
            problems.append(f"a run that judged nothing ended with marker {marker} and failure {failure!r}")
    return problems


def a_refused_run_replaces_its_earlier_marker(work: Path) -> Problems:
    """The same run ID was published before, with every type due for training: that marker names no record, so no hash shows that it is stale. The refused
    publication replaces it before anything else, also when its first record cannot be written."""
    problems = []
    for interrupted in (False, True):
        s3 = MemoryS3()
        earlier = {"run_id": RUN, "monitored": [], "unmonitored": dict.fromkeys(HAI_TYPES, "no_production_model"), "files": {}}
        s3.objects[(BUCKET, f"drift/{RUN}/_complete.json")] = json.dumps(earlier).encode()
        s3.fail_on = {f"drift/{RUN}/drift_HAI_1.json"} if interrupted else set()
        with contextlib.suppress(CheckError, Interrupted):
            publish(s3, work)
        left = published(s3, "_complete.json")
        if "files" in left or left.get("refused") != {"HAI_1": "artifact_missing", "HAI_2": "feature_all_missing"}:
            problems.append(f"the refused run (interrupted: {interrupted}) left the marker {left}")
    return problems


def an_unloadable_baseline_is_a_record_of_its_type(folder: Path) -> Problems:
    """HAI_2's Production run has no recorded matrix. The task still runs through its four phases: the marker holds a refused record of HAI_2 with the reason
    and HAI_1's own record, and the gate trains neither of them, while the types without a Production model train."""
    columns = ["c001__score__number", "state_code"]
    baseline = reader_cases.Baseline(folder, columns=columns, manifest=reader_cases.manifest_document(newest_window_year=2024, model="m2"))
    scratch = folder / "second_run"
    scratch.mkdir()
    (scratch / "feature_list.json").write_text(json.dumps(reader_cases.feature_document(columns)) + "\n")
    (scratch / "manifest_HAI_2.json").write_text(json.dumps({**baseline.manifest, "hai_type": "HAI_2"}) + "\n")
    baseline.work.store.log_artifact("run2", str(scratch / "feature_list.json"), "bundle")
    baseline.work.store.log_artifact("run2", str(scratch / "manifest_HAI_2.json"), "extract")
    baseline.store.aliases[("hai_model_HAI_2", "production")] = SimpleNamespace(run_id="run2", version="1")
    work = folder / "work"
    aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project, model="m2")
    (folder / "feature").mkdir()
    current = reader_cases.Current(folder / "feature")
    read = aws_run().current_phase(current.root, current.reader, work, RUN, features_run="latest")
    code, text = run_check(work)
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    s3 = MemoryS3()
    publish(s3, work)
    problems = [] if read["types"] == ["HAI_1"] else [f"the current phase read {read['types']}"]
    problems += refused_record_problems(s3, "HAI_2", "baseline_unloadable")
    decisions = published(s3, "_complete.json")["gate"]["decisions"]
    if decisions["HAI_1"] != {"train": False, "reason": "too_few_current_rows"} or decisions["HAI_2"] != {"train": False, "reason": "baseline_unloadable"}:
        problems.append(f"the gate decided {decisions}")
    return problems + ([] if decisions["HAI_3"] == {"train": True, "reason": "no_production_model"} else [f"the gate decided {decisions}"])


def a_damaged_manifest_refuses_its_type_and_stays_out_of_the_log(folder: Path) -> Problems:
    """The stored schema hash is the one of the drift run with a line break or a server's text after it. The type is refused and does not train as one of a
    changed schema, and the log names the field without the value."""
    sha = "a" * 64
    problems = []
    for name, held in (("line_break", f"{sha}\n"), ("detail", f"{sha} {reader_cases.BACKEND_DETAIL}")):
        (folder / name).mkdir()
        baseline = reader_cases.Baseline(folder / name, manifest=reader_cases.manifest_document(feature_list_sha256=held))
        log = io.StringIO()
        with contextlib.redirect_stderr(log):
            done = aws_run().baseline_phase(baseline.store, folder / name / "work", RUN, project=baseline.work.project, model="m2", feature_list_sha=sha)
        if done["refused"] != {"HAI_1": "manifest_invalid"} or "HAI_1" in done["unmonitored"]:
            problems.append(f"{name}: the phase refused {done['refused']} and left {done['unmonitored'].get('HAI_1')} unmonitored")
        text = log.getvalue()
        if "feature_list_sha256 must be" not in text or sha in text or reader_cases.BACKEND_DETAIL in text:
            problems.append(f"{name}: the log does not name the field alone: {text[:400]}")
    return problems


def the_current_phase_refuses_a_damaged_baseline_manifest(folder: Path) -> Problems:
    """The current phase takes the newest year of the baseline from its manifest. One that is no whole number would let every window through."""
    baseline, work = workspace_with_two_baselines(folder)
    aws_run().baseline_phase(baseline.store, work, RUN, project=baseline.work.project)
    (folder / "feature").mkdir()
    current = reader_cases.Current(folder / "feature")
    path = work / "drift" / RUN / "HAI_1" / "reference_manifest.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | {"newest_window_year": True}) + "\n")
    try:
        aws_run().current_phase(current.root, current.reader, work, RUN, features_run="latest")
    except importlib.import_module("monitoring.drift_check").CheckError as error:
        return [] if error.name == "manifest_invalid" and "newest_window_year must be" in str(error) else [f"the phase ended with {error}"]
    return ["a baseline manifest without a newest year was read"]


def published(s3: MemoryS3, name: str) -> dict[str, Any]:
    """An object that the publish phase of the run uploaded."""
    document: dict[str, Any] = parse_record(s3.objects[(BUCKET, f"drift/{RUN}/{name}")])
    return document


def refused_record_problems(s3: MemoryS3, hai_type: str, reason: str) -> Problems:
    """The published record of a refused type: its schema, its reason, no comparison and no trigger."""
    record = published(s3, f"drift_{hai_type}.json")
    problems = drift_cases.schema_problems(record)
    held = {name: record.get(name) for name in ("hai_type", "status", "skip_reason", "triggered", "feature_count", "drift_share", "reference", "current")}
    wanted = {
        "hai_type": hai_type,
        "status": "refused",
        "skip_reason": reason,
        "triggered": False,
        "feature_count": 0,
        "drift_share": None,
        "reference": None,
        "current": None,
    }
    return problems + ([] if held == wanted else [f"the record holds {held}, expected {wanted}"])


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
    return prepared_types(folder, [fixture or drift_cases.Fixture(population=population, current_population=population, current_year=current_year)])


def prepared_types(folder: Path, fixtures: list[drift_cases.Fixture], **done: Any) -> Path:
    """A workspace as the baseline and current phases leave it, with one monitored type for each fixture. ``done`` adds to the baseline phase's record."""
    work = folder / "work"
    for fixture in fixtures:
        type_folder = work / "drift" / RUN / fixture.hai_type
        type_folder.mkdir(parents=True)
        paths = drift_cases.write_inputs(folder, fixture)
        for name, target in (
            ("reference-matrix", "reference.parquet"),
            ("reference-manifest", "reference_manifest.json"),
            ("current-matrix", "current.parquet"),
            ("current-manifest", "current_manifest.json"),
            ("features", "features.json"),
        ):
            (type_folder / target).write_bytes(paths[name].read_bytes())
    document = {"phase": "baseline", "run_id": RUN, "monitored": [fixture.hai_type for fixture in fixtures], "unmonitored": {}, **done}
    (work / "drift" / RUN / "baseline.done.json").write_text(json.dumps(document) + "\n")
    return work


def of_type(hai_type: str, **changes: Any) -> drift_cases.Fixture:
    """A fixture of one type. Without changes its check needs no Evidently: there is no window after the baseline, so the check is skipped."""
    return drift_cases.Fixture(**{"hai_type": hai_type, "current_hai_type": hai_type, "current_year": 2021, **changes})


def config_with_deadline(folder: Path, seconds: int) -> Path:
    path = folder / "drift.json"
    path.write_text(json.dumps(json.loads((ROOT / "config/monitoring/drift.json").read_text()) | {"deadline_seconds": seconds}) + "\n")
    return path


def check_phase_refuses_one_type_and_goes_on(folder: Path) -> Problems:
    """A kept feature of HAI_1 has no value in its new window. The check records that type as refused with the reason and names the feature in its log, goes on
    to HAI_2, and the marker is published. The gate trains neither."""
    work = prepared_types(
        folder, [of_type("HAI_1", current_year=2022, null_in_current=("f_num_a",)), of_type("HAI_2")], model="m2", production={"HAI_1": "m2", "HAI_2": "m2"}
    )
    code, text = run_check(work)
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    first = {path.name: path.read_bytes() for path in (work / "drift" / RUN / "records").iterdir()}
    s3 = MemoryS3()
    publish(s3, work)
    problems = refused_record_problems(s3, "HAI_1", "feature_all_missing")
    problems += [] if "HAI_1" in text and "f_num_a" in text else [f"the log does not name the type and the feature: {text[:300]}"]
    gate = published(s3, "_complete.json")["gate"]
    wanted = {"HAI_1": {"train": False, "reason": "feature_all_missing"}, "HAI_2": {"train": False, "reason": "no_new_window"}}
    if gate["decisions"] != wanted or gate["train"]:
        problems.append(f"the gate decided {gate}")
    run_check(work)
    again = {path.name: path.read_bytes() for path in (work / "drift" / RUN / "records").iterdir()}
    return problems + ([] if again == first else ["a rerun of the check changed the records"])


def check_phase_fails_on_a_fault_of_the_task(folder: Path) -> Problems:
    """Inputs of two types in one folder are a fault of the task, not of the type's data: the phase fails by name and no record stands for the type."""
    work = prepared_types(folder, [of_type("HAI_1", current_hai_type="HAI_3"), of_type("HAI_2")])
    code, text = run_check(work)
    problems = [] if code == 2 and "hai_type_mismatch" in text else [f"expected exit 2 naming hai_type_mismatch, got {code}: {text[:300]}"]
    return problems + (["a fault of the task left a record of the type"] if (work / "drift" / RUN / "records" / "drift_HAI_1.json").exists() else [])


def check_phase_gives_each_type_its_own_deadline(folder: Path) -> Problems:
    """Six types that each take a third of the deadline take twice the deadline together. Each is within its own, so all six are recorded."""
    work = prepared_types(folder, [of_type(hai_type, reference_rows=150, current_rows=120) for hai_type in HAI_TYPES])
    drift_check = importlib.import_module("monitoring.drift_check")
    read = drift_check.read_features

    def slow(path: Path) -> list[str]:
        time.sleep(1)
        return list(read(path))

    errors = io.StringIO()
    with mock.patch.object(drift_check, "read_features", slow), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
        code = aws_run().main(["check", f"--run={RUN}", f"--work={work}", f"--config={config_with_deadline(folder, 3)}"])
    if code != 0:
        return [f"exit {code}: {errors.getvalue()[:300]}"]
    records = [parse_record(path.read_text()) for path in (work / "drift" / RUN / "records").iterdir()]
    found = sorted((record["hai_type"], record["skip_reason"]) for record in records)
    return [] if found == [(hai_type, "no_new_window") for hai_type in HAI_TYPES] else [f"the records are {found}"]


def check_phase_refuses_a_type_that_passes_its_deadline(folder: Path) -> Problems:
    """HAI_1's manifest never delivers (a named pipe). Its deadline ends its check and is its reason, and HAI_2 is checked."""
    work = prepared_types(folder, [of_type("HAI_1"), of_type("HAI_2")])
    stalled = work / "drift" / RUN / "HAI_1" / "reference_manifest.json"
    stalled.unlink()
    os.mkfifo(stalled)
    code, text = run_check(work, [f"--config={config_with_deadline(folder, 5)}"])
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    s3 = MemoryS3()
    publish(s3, work)
    other = published(s3, "drift_HAI_2.json")["skip_reason"]
    return refused_record_problems(s3, "HAI_1", "deadline") + ([] if other == "no_new_window" else [f"HAI_2 was recorded as {other}"])


def check_phase_refuses_a_type_whose_report_fails(folder: Path) -> Problems:
    """The report of HAI_1 ends in a ValueError, as Evidently's tests raise on values they cannot judge (a declared stand-in for the package). The type is
    refused as ``report_failed`` and HAI_2 goes on. The refused type pushes its status ``error`` and no comparison value: a zero would read as no drift."""
    work = prepared_types(folder, [of_type("HAI_1", current_year=2022), of_type("HAI_2")])
    report = importlib.import_module("monitoring.evidently_report")
    errors = io.StringIO()
    metrics_push.drain()
    with (
        mock.patch.object(report, "ensure", side_effect=ValueError("synthetic report failure")),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(errors),
    ):
        code = aws_run().main(["check", f"--run={RUN}", f"--work={work}"])
    samples = metrics_push.drain()
    if code != 0:
        return [f"exit {code}: {errors.getvalue()[:300]}"]
    s3 = MemoryS3()
    publish(s3, work)
    problems = refused_record_problems(s3, "HAI_1", "report_failed")
    problems += [f"the push would drop {sample.name}: {metrics_push.problem(sample)}" for sample in samples if metrics_push.problem(sample)]
    values = {
        hai_type: {(item.name, item.labels.get("status")): item.value for item in samples if item.labels["hai_type"] == hai_type} for hai_type in HAI_TYPES
    }
    if values["HAI_1"] != {("hai_drift_status", "error"): 1}:
        problems.append(f"the metrics of the refused type are {values['HAI_1']}")
    if values["HAI_2"].get(("hai_drift_status", "skipped")) != 1 or values["HAI_2"].get(("hai_drift_triggered", None)) != 0:
        problems.append(f"the metrics of the skipped type are {values['HAI_2']}")
    return problems


def check_phase_skips_without_a_new_window(folder: Path) -> Problems:
    work = prepared_workspace(folder, current_year=2021)
    code, text = run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    if code != 0 or not path.is_file():
        return [f"exit {code}, record present {path.is_file()}: {text[:300]}"]
    record = parse_record(path.read_text())
    return [] if (record["status"], record["skip_reason"], record["triggered"]) == ("skipped", "no_new_window", False) else [f"unexpected record {record}"]


def check_phase_skips_the_sensitivity_population(folder: Path) -> Problems:
    work = prepared_workspace(folder, population="sensitivity")
    code, text = run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    return (
        [] if code == 0 and path.is_file() and parse_record(path.read_text())["skip_reason"] == "population_not_monitored" else [f"exit {code}: {text[:300]}"]
    )


def check_phase_names_a_missing_phase(folder: Path) -> Problems:
    work = folder / "work"
    (work / "drift" / RUN).mkdir(parents=True)
    code, text = run_check(work)
    return [] if code == 2 and "baseline_missing" in text else [f"expected exit 2 naming baseline_missing, got {code}: {text[:300]}"]


def check_phase_checks_with_evidently(folder: Path) -> Problems:
    work = prepared_workspace(folder)
    code, text = run_check(work, evidently=drift_cases.need_evidently())
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    return [] if code == 0 and parse_record(path.read_text())["status"] == "checked" else [f"exit {code}: {text[:300]}"]


def check_phase_excludes_a_feature_and_the_gate_still_decides(folder: Path) -> Problems:
    """The scheduled gate on a baseline whose feature has no reference value: the record names the exclusion, the marker carries the record and the gate reads
    ``triggered`` as before (here a drifted compared feature trains the type)."""
    fixture = drift_cases.Fixture(null_in_reference=("f_num_d",), shifted=drift_cases.NUMERIC[:3], features=drift_cases.NUMERIC)
    work = prepared_workspace(folder, fixture=fixture)
    path = work / "drift" / RUN / "baseline.done.json"
    path.write_text(json.dumps(json.loads(path.read_text()) | {"model": "m2", "production": {"HAI_1": "m2"}}) + "\n")
    code, text = run_check(work, evidently=drift_cases.need_evidently())
    if code != 0:
        return [f"exit {code}: {text[:400]}"]
    s3 = MemoryS3()
    publish(s3, work)
    record = parse_record(s3.objects[(BUCKET, f"drift/{RUN}/drift_HAI_1.json")])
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
        path.write_text(json.dumps(json.loads(path.read_text()) | {"model": gate_model, "production": {"HAI_1": gate_model}}) + "\n")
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


def publish_refuses_a_record_that_is_not_json(folder: Path) -> Problems:
    """Python alone would take NaN and Infinity, and the published record would then stop every strict reader."""
    problems: Problems = []
    work = prepared_workspace(folder, current_year=2021)
    run_check(work)
    path = work / "drift" / RUN / "records" / "drift_HAI_1.json"
    good = path.read_text()
    for value in ("NaN", "Infinity", "-Infinity"):
        s3 = MemoryS3()
        path.write_text(good.replace('"triggered": false', f'"triggered": false, "note": {value}'))
        if value not in path.read_text():
            return ["the case changed nothing"]
        try:
            publish(s3, work)
        except ValueError as error:
            if f"the record holds {value}" not in str(error) or s3.objects:
                problems.append(f"{value}: unexpected {error}, objects {len(s3.objects)}")
        else:
            problems.append(f"a record that holds {value} was published")
    return problems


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
        ("task_baseline_refuses_a_broken_type", baseline_phase_refuses_a_broken_type),
        ("task_baseline_fails_on_a_read_error", baseline_phase_fails_on_a_read_error),
        ("task_a_run_that_refused_every_type_fails", a_run_that_refused_every_type_fails),
        ("task_a_damaged_manifest_refuses_its_type_and_stays_out_of_the_log", a_damaged_manifest_refuses_its_type_and_stays_out_of_the_log),
        ("task_an_unloadable_baseline_is_a_record_of_its_type", an_unloadable_baseline_is_a_record_of_its_type),
        ("task_check_refuses_one_type_and_goes_on", check_phase_refuses_one_type_and_goes_on),
        ("task_check_fails_on_a_fault_of_the_task", check_phase_fails_on_a_fault_of_the_task),
        ("task_check_gives_each_type_its_own_deadline", check_phase_gives_each_type_its_own_deadline),
        ("task_check_refuses_a_type_that_passes_its_deadline", check_phase_refuses_a_type_that_passes_its_deadline),
        ("task_check_refuses_a_type_whose_report_fails", check_phase_refuses_a_type_whose_report_fails),
        ("task_baseline_with_nothing_to_monitor", baseline_phase_with_nothing_to_monitor),
        ("task_current_refuses_a_damaged_baseline_manifest", the_current_phase_refuses_a_damaged_baseline_manifest),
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
        ("task_publish_refuses_a_record_that_is_not_json", publish_refuses_a_record_that_is_not_json),
        ("task_main_prepares_the_dvc_and_mlflow_environment", main_prepares_the_environment_of_the_dvc_and_mlflow_clients),
        ("task_current_phase_prepares_the_aws_feature_reader", current_phase_prepares_the_aws_feature_reader),
        ("task_current_phase_environment_selects_the_aws_reader_branch", current_phase_environment_selects_the_aws_branch_of_the_real_reader),
        ("task_current_cli_reads_the_model_run_it_is_given", current_cli_reads_the_model_run_it_is_given),
        ("task_baseline_cli_names_missing_mlflow", cli_names_missing_clients("baseline", "mlflow")),
        ("task_current_cli_names_the_feature_image", cli_names_missing_clients("current", "feature")),
        ("task_publish_cli_refuses_a_bad_bucket_name", publish_cli_refuses_a_bad_bucket_name),
    ]
