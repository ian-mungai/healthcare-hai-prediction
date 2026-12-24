"""E2E of the automatic layer acceptance report that the DAG writes: the before listing of the job task, the evidence task and the DAG wiring of both.

    .venv/bin/python -m scripts.lakehouse.run_layer_report_e2e --out <NEW_DIRECTORY>

The runs have the shapes of ``scripts.lakehouse.run_layer_acceptance_e2e`` (the records the layer driver writes, with the frozen contract tables).
They are served by stand-in S3, ECS and Auto Scaling clients, so every call of ``orchestration.layer_report`` and of ``orchestration.airflow_steps`` runs for
real against those answers. The publish contract is read from a staged ``code.tar.gz`` that holds the files of this checkout's revision, after the archive
passed its size limit and its ``code.sha256``. Every run, digest and instance ID here is SYNTHETIC. Nothing calls AWS or Docker.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
import shutil
import stat
import sys
import tarfile
import tempfile
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError, ReadTimeoutError

from orchestration import airflow_steps, layer_report, run_manifest
from orchestration.ecs_adapter import FamilyNames, end_reason
from orchestration.ecs_launch import LaunchUnavailable
from orchestration.ecs_launch_operator import JobFailed
from orchestration.interface import SubmissionRequest
from scripts.lakehouse import layer_acceptance as acceptance
from scripts.lakehouse import manifest_source
from scripts.lakehouse import run_layer_acceptance_e2e as fixtures

BUCKET = "example-project-data-dev"
CLUSTER = "example_project_cluster_dev"
FAMILY_NAMES = FamilyNames.deployment("example_project", "dev")
GROUP = "example_project_host_dev"
OTHER_INSTANCE = "i-0fedcba9876543210"
UNRESOLVED_INSTANCE = "i-0aaaabbbbccccdddd"
NAMES = fixtures.NAMES
ARCHIVE_PATHS = manifest_source.FILES


def build_archive(revision: str = fixtures.REVISION, extra: Callable[[tarfile.TarFile], None] | None = None) -> bytes:
    """A ``code.tar.gz`` as ``scripts.lakehouse.code_archive`` writes it for the files this suite needs: the commit ID is the global pax comment."""
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": revision}) as tar:
        texts = {path: fixtures.pins_code(False) if path == fixtures.PINS_FILE else fixtures.frozen_text(path) for path in ARCHIVE_PATHS}
        texts[run_manifest.MANIFEST_NAME] = manifest_source.from_texts(revision, texts).to_bytes().decode()
        for path, text in texts.items():
            body = text.encode()
            info = tarfile.TarInfo(path)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
        if extra:
            extra(tar)
    return stream.getvalue()


ARCHIVE = build_archive()
ARCHIVE_SHA256 = hashlib.sha256(ARCHIVE).hexdigest()


def expect(condition: bool) -> None:
    """A stand-in refuses a call that the real service would refuse."""
    if not condition:
        raise ValueError("the stand-in was called with arguments the service refuses")


class FakeS3:
    """Objects by key and the version listing of the lakehouse. A missing key answers NoSuchKey, as S3 does for a role that may list."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.entries: list[dict[str, Any]] = []
        self.reads: list[str] = []
        self.refuse: dict[str, Exception] = {}  # a key whose read fails with this error

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        self.reads.append(Key)
        if Key in self.refuse:
            raise self.refuse[Key]
        if Bucket != BUCKET or Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "absent"}}, "GetObject")
        data = self.objects[Key]
        return {"Body": io.BytesIO(data), "ContentLength": len(data), "ETag": '"e"'}

    def list_object_versions(self, **arguments: Any) -> dict[str, Any]:
        return fixtures.FakeBucket(self.entries).list_object_versions(**arguments)


class FakeEcs:
    def __init__(self, box: Box) -> None:
        self.box = box

    def describe_tasks(self, cluster: str, tasks: list[str]) -> dict[str, Any]:
        if self.box.ecs_forgets:
            return {"failures": [{"reason": "MISSING"}], "tasks": []}
        document = json.loads((self.box.current.root / "describe.json").read_text())
        return document if tasks == [document["tasks"][0]["taskArn"]] else {"failures": [{"reason": "MISSING"}], "tasks": []}

    def list_tasks(self, **arguments: Any) -> dict[str, Any]:
        expect(arguments["cluster"] == CLUSTER and arguments["desiredStatus"] == "RUNNING")
        expect(arguments["family"] == FAMILY_NAMES.of(self.box.current.spec.layer))
        return {"taskArns": [*json.loads((self.box.current.root / "running.json").read_text())["taskArns"], *self.box.later_tasks]}

    def list_container_instances(self, **arguments: Any) -> dict[str, Any]:
        expect(arguments["cluster"] == CLUSTER and arguments["status"] == "ACTIVE")
        names = [*self.box.host()["container_instances"], *([UNRESOLVED_INSTANCE] if self.box.unresolved else [])]
        return {"containerInstanceArns": [f"arn:ci/{name}" for name in names]}

    def describe_container_instances(self, cluster: str, containerInstances: list[str]) -> dict[str, Any]:
        """The service answers what it can: an instance it cannot describe is a failures entry (``unresolved == "failure"``) or is silently left out."""
        found = [arn for arn in containerInstances if not (self.box.unresolved and arn == f"arn:ci/{UNRESOLVED_INSTANCE}")]
        failures = (
            [{"arn": f"arn:ci/{UNRESOLVED_INSTANCE}", "reason": "MISSING"}] if self.box.unresolved == "failure" and len(found) < len(containerInstances) else []
        )
        return {
            "containerInstances": [{"containerInstanceArn": arn, "ec2InstanceId": arn.removeprefix("arn:ci/")} for arn in found],
            "failures": failures,
        }


class FakeAutoscaling:
    def __init__(self, box: Box) -> None:
        self.box = box

    def describe_auto_scaling_groups(self, AutoScalingGroupNames: list[str]) -> dict[str, Any]:
        host = self.box.host()
        found = [
            {
                "AutoScalingGroupName": GROUP,
                "DesiredCapacity": host["desired_capacity"],
                "Instances": [{"InstanceId": name, "LifecycleState": "InService"} for name in host["group_instances"]],
            }
        ]
        return {"AutoScalingGroups": found if AutoScalingGroupNames == [GROUP] else []}


class Box:
    """One sandbox: the stand-in AWS clients, the report folder and the run whose fixtures the clients answer from."""

    def __init__(self, work: Path, name: str) -> None:
        self.s3 = FakeS3()
        self.current: Any = None
        self.unresolved = ""
        self.later_tasks: list[str] = []
        self.ecs_forgets = False  # ECS describes a stopped task for about an hour only
        self.access = layer_report.ReportAccess(
            s3=self.s3,
            bucket=BUCKET,
            ecs=FakeEcs(self),
            autoscaling=FakeAutoscaling(self),
            cluster=CLUSTER,
            names=FAMILY_NAMES,
            host_group=GROUP,
            directory=work / name / "reports",
        )

    def host(self) -> dict[str, Any]:
        return dict(json.loads((self.current.root / "host.json").read_text()))


def spec(layer: str, run: str, tag: str, code: str = ARCHIVE_SHA256) -> fixtures.Spec:
    return replace(fixtures.spec(layer, run, tag), code=code)


def entries_of(document: dict[str, Any]) -> list[dict[str, Any]]:
    versions = [{"Key": i["key"], "VersionId": i["version"], "ETag": i["etag"], "Size": i["bytes"]} for i in document["versions"]]
    markers = [{"Key": i["key"], "VersionId": i["version"], "Marker": True} for i in document.get("deleted") or []]
    return sorted(versions + markers, key=lambda entry: entry["Key"])


def stage(box: Box, env: fixtures.Env, archive: bytes = ARCHIVE) -> None:
    """Put the objects of one run where the evidence task reads them."""
    run, layer = env.spec.run, env.spec.layer
    for path in env.evidence.rglob("*.json"):
        box.s3.objects[f"lakehouse/layer_runs/{layer}/{run}/{path.relative_to(env.evidence)}"] = path.read_bytes()
    box.s3.objects[f"lakehouse/run_stage/{run}/inputs/code.sha256"] = (env.spec.code_sha256 + "\n").encode()
    box.s3.objects[f"lakehouse/run_stage/{run}/inputs/code.tar.gz"] = archive
    for path in (env.root / "launch").rglob("*.json"):
        box.s3.objects[f"lakehouse/launch_records/{run}/{layer}/{path.relative_to(env.root / 'launch')}"] = path.read_bytes()


def bind_code(box: Box, env: fixtures.Env, binding: bytes | None = None) -> None:
    """Stage the code of ``env`` as a pipeline run does: only under the ingestion run that the job recorded (``env.spec.code_run_id``), with the binding
    ``code_run.json`` under the layer run (the record's own, or ``binding``)."""
    run, code_run = env.spec.run, env.spec.code_run_id
    for name in ("code.sha256", "code.tar.gz"):
        box.s3.objects[f"lakehouse/run_stage/{code_run}/inputs/{name}"] = box.s3.objects.pop(f"lakehouse/run_stage/{run}/inputs/{name}")
    box.s3.objects[f"lakehouse/run_stage/{run}/inputs/code_run.json"] = binding if binding is not None else json.dumps({"code_run": code_run}).encode()


def sandbox(work: Path, name: str) -> Box:
    return Box(work, name)


def make(
    work: Path,
    name: str,
    layer: str,
    producer: fixtures.Env | None = None,
    run: str | None = None,
    tag: str | None = None,
    code: str = ARCHIVE_SHA256,
    code_run: str = "",
) -> fixtures.Env:
    runs = {"silver": (fixtures.SILVER_RUN, "a"), "gold": (fixtures.GOLD_RUN, "c")}
    env = fixtures.Env(work / name, replace(spec(layer, run or runs[layer][0], tag or runs[layer][1], code), code_run=code_run), producer)
    fixtures.build_records(env)
    return env


def job_window(box: Box, env: fixtures.Env, waiting: tuple[dict[str, Any], ...] = (), running: tuple[dict[str, Any], ...] = ()) -> None:
    """The job task: other runs write while this run waits for the pool slot, the task saves the listing right before the launch, the job writes and the
    task saves the closing evidence right after the launch, while it still holds the slot."""
    box.current = env
    before = entries_of(json.loads((env.root / "before.json").read_text()))
    box.s3.entries = sorted([*before, *waiting], key=lambda entry: entry["Key"])
    layer_report.save_before_listing(box.access, env.spec.layer, env.spec.run)
    after = entries_of(json.loads((env.root / "after.json").read_text()))
    box.s3.entries = sorted([*after, *waiting, *running], key=lambda entry: entry["Key"])
    layer_report.save_closing_evidence(box.access, env.spec.layer, env.spec.run)


def attempt(function: Callable[[], Any]) -> tuple[str, Any]:
    try:
        return "ok", function()
    except layer_report.ReportFailed as failure:
        return "failed", failure
    except layer_report.ReportError as error:
        return "error", error


def accept(box: Box, env: fixtures.Env) -> tuple[str, Any]:
    box.current = env
    return attempt(lambda: layer_report.accept(box.access, env.spec.layer, env.spec.run))


def flow(box: Box, env: fixtures.Env, **window: Any) -> tuple[str, Any]:
    stage(box, env)
    job_window(box, env, **window)
    return accept(box, env)


def other_run_records(layer: str, claim: bool = True) -> tuple[dict[str, Any], ...]:
    """The keys that another run (the queued ingestion job) writes under its own prefixes: its launch records and its staged inputs. Without its claim
    record, its keys name no claimed run."""
    other = "silver_0badc0de"
    names = (
        f"launch_records/{other}/ingestion/claim.json",
        f"launch_records/{other}/ingestion/01/intent.json",
        f"launch_records/{other}/ingestion/01/started.json",
        f"run_stage/{other}/inputs/code.sha256",
        f"run_stage/{other}/inputs/code.tar.gz",
    )
    kept = names if claim else tuple(name for name in names if not name.endswith("/claim.json"))
    return tuple({"Key": f"lakehouse/{name}", "VersionId": f"o{index}", "ETag": '"o"', "Size": 9} for index, name in enumerate(kept))


def failed_names(result: tuple[str, Any]) -> list[str]:
    return sorted(result[1].failed) if result[0] == "failed" else []


def good_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    box = sandbox(work, "good")
    silver = make(work, "good_silver", "silver")
    kind, found = flow(box, silver)
    path = Path(found["report"]) if kind == "ok" else Path("missing")
    checks["silver: the evidence task writes a passed report"] = kind == "ok" and found["passed"] is True and path.is_file()
    document = json.loads(path.read_text()) if path.is_file() else {}
    checks["silver: the report passed every check and names the run"] = document.get("passed") is True and (document.get("layer"), document.get("run_id")) == (
        "silver",
        silver.spec.run,
    )
    checks["silver: the report folder is private (0700) and the report is private (0600)"] = (
        path.is_file() and stat.S_IMODE(path.stat().st_mode) == 0o600 and stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    )
    before = box.access.directory / "silver" / silver.spec.run / "before.json"
    checks["silver: the before listing is private (0600)"] = before.is_file() and stat.S_IMODE(before.stat().st_mode) == 0o600
    checks["silver: the report hashes the archive-checked contract inputs, the launch records and the staged digest"] = all(
        name in document.get("file_sha256", {})
        for name in ("code_digest", "launch/claim.json", "launch/01/started.json", "launch/01/end.json", "before", "after")
    )
    kind_again, again = accept(box, silver)
    checks["silver: a second evidence run returns the same passed report and writes nothing new"] = (
        kind_again == "ok" and again["report"] == found["report"] and path.read_bytes() == json.dumps(document, indent=2, sort_keys=True).encode() + b"\n"
    )
    gold = make(work, "good_gold", "gold", silver)
    kind, found = flow(box, gold)
    checks["gold: the evidence task reads the passed silver report and passes"] = kind == "ok" and found["passed"] is True
    return checks


CARRIED_LIST = {"layer_run.json", "silver_carry.json", "publish/backup.json", "publish/commit.json", "pins.json", "silver_snapshot.json"}


def downloaded(box: Box, env: fixtures.Env) -> set[str]:
    """The run records that the evidence task read by name below the run's prefix."""
    prefix = f"lakehouse/layer_runs/{env.spec.layer}/{env.spec.run}/"
    return {key.removeprefix(prefix) for key in box.s3.reads if key.startswith(prefix)}


def built_record(env: fixtures.Env) -> None:
    """The ``silver_carry.json`` that the pin of a built silver run writes."""
    item, folder = env.spec, env.evidence
    inputs = fixtures.silver_carry.Inputs(
        item.revision, fixtures.h(item.tag, "source"), fixtures.silver_carry.pins_digest((folder / "pins.json").read_bytes()), "real", "silver"
    )
    decision = fixtures.silver_carry.Built("no earlier committed silver run")
    fixtures.write(folder / fixtures.silver_carry.RECORD, fixtures.silver_carry.carry_record(item.run, decision, inputs))


def carried_report_cases(work: Path) -> dict[str, bool]:
    """The evidence task downloads a silver run's records by its shape, as ``layer_acceptance.evidence_names`` lists
    them. A carried run takes the carried list and passes; a built run with its record also takes the record; a run whose record is absent (NoSuchKey) or
    denied (AccessDenied) takes today's list; a read of the record that times out fails the task by name."""
    checks: dict[str, bool] = {}
    box = sandbox(work, "carried")
    source = make(work, "carried_source", "silver")
    built_record(source)
    box.s3.reads.clear()
    kind, found = flow(box, source)
    built_names = {*fixtures.acceptance.EVIDENCE_FILES, "silver_carry.json", "pins.json", "silver_snapshot.json"}
    checks["a built silver run with its record passes and its record is downloaded"] = kind == "ok" and downloaded(box, source) == built_names
    carried = make(work, "carried_run", "silver", run=fixtures.OTHER_SILVER_RUN, tag="b")
    fixtures.carry_shape(carried, source)
    box.s3.reads.clear()
    kind, found = flow(box, carried)
    checks["a carried silver run downloads the carried list and its report passes"] = kind == "ok" and found["passed"] is True
    checks["the carried download reads no file of a built run"] = downloaded(box, carried) == CARRIED_LIST
    for code in ("NoSuchKey", "AccessDenied"):
        other = sandbox(work, f"no_record_{code}")
        env = make(work, f"no_record_{code}_run", "silver")
        built_record(env)
        key = f"lakehouse/layer_runs/silver/{env.spec.run}/silver_carry.json"
        other.s3.refuse[key] = ClientError({"Error": {"Code": code, "Message": "stand-in"}}, "GetObject")
        kind, found = flow(other, env)
        today = {*fixtures.acceptance.EVIDENCE_FILES, "pins.json", "silver_snapshot.json"}
        checks[f"a silver run whose record answers {code} takes today's list and passes"] = (
            kind == "ok" and downloaded(other, env) - {"silver_carry.json"} == today
        )
    timed = sandbox(work, "timed_out_record")
    env = make(work, "timed_out_record_run", "silver")
    built_record(env)
    timed.s3.refuse[f"lakehouse/layer_runs/silver/{env.spec.run}/silver_carry.json"] = ReadTimeoutError(endpoint_url="https://s3.example")
    kind, found = flow(timed, env)
    checks["a read of the carry record that times out fails the task by name"] = kind == "error" and "silver_carry.json" in str(found)
    return checks


def end_record_cases(work: Path) -> dict[str, bool]:
    """The saved end record shows its failure once, as the one ``end_reason`` text: two end records with the same structured failure and other stored text
    give the same ``end.json`` bytes (the report hashes them), and an end record with no failure record keeps its stored reason."""
    checks: dict[str, bool] = {}
    failure = {"v": 1, "phase": "check", "codes": ["check_error"], "facts": {"exit_code": 1}, "container": "build", "source": "job"}

    def saved(name: str, change: Callable[[dict[str, Any]], object]) -> dict[str, Any]:
        env = make(work, name, "silver")
        fixtures.edit(env.root / "launch/01/end.json", change)
        box = sandbox(work, name)
        stage(box, env)
        target = work / f"{name}_target"
        target.mkdir()
        layer_report.launch_files(box.access, "silver", env.spec.run, target)
        path = target / "launch/01/end.json"
        return {"bytes": path.read_bytes(), "document": json.loads(path.read_text())}

    def failed(text: str) -> Callable[[dict[str, Any]], object]:
        return lambda d: d.update(outcome="failed", exit_code=1, reason=text, failure=failure)

    one, other = saved("end_text_one", failed("the first writer's own text")), saved("end_text_other", failed("another writer's text of the same failure"))
    checks["two end records of the same structured failure and other stored text save the same end.json bytes"] = one["bytes"] == other["bytes"]
    checks["the saved end record shows the failure's end_reason, not the stored text"] = one["document"]["reason"] == end_reason({"failure": failure}) and (
        "first writer" not in json.dumps(one["document"])
    )
    kept = saved("end_text_cancel", lambda d: d.update(outcome="cancelled", exit_code=143, reason="the operator cancelled"))
    checks["an end record with no failure record keeps its stored reason"] = (
        kept["document"]["reason"] == "the operator cancelled" and "failure" not in kept["document"]
    )
    return checks


def window_cases(work: Path) -> dict[str, bool]:
    """Other runs write launch records while this run waits for the pool slot: the listing is taken in the job task, after the wait."""
    checks: dict[str, bool] = {}
    for layer in ("silver", "gold"):
        box = sandbox(work, f"window_{layer}")
        producer = None
        if layer == "gold":
            producer = make(work, "window_gold_producer", "silver")
            flow(box, producer)
        env = make(work, f"window_{layer}_run", layer, producer)
        kind, found = flow(box, env, waiting=other_run_records(layer))
        checks[f"{layer}: another run's launch records written while this run waits do not count as this run's writes"] = (
            kind == "ok" and found["passed"] is True
        )
        late = "silver_0a0a0a0a" if layer == "silver" else "silver_0b0b0b0b"
        for label, claim in (("with its claim record", True), ("without its claim record", False)):
            other = make(work, f"window_{layer}_late_{int(claim)}", layer, producer, run=late)
            box2 = sandbox(work, f"window_late_{int(claim)}_{layer}")
            if producer is not None:
                flow(box2, producer)
            records = other_run_records(layer, claim)
            result = flow(box2, other, running=records)
            saved = box2.access.directory / layer / other.spec.run / "report.json"
            document = json.loads(saved.read_text()) if saved.is_file() else {}
            wanted = sorted(entry["Key"] for entry in records)
            listed = {"count": len(wanted), "keys": wanted}
            nothing = {"count": 0, "keys": []}
            if claim:
                checks[f"{layer}: another run's records written after the listing pass the write scope when its claim record is listed"] = (
                    result[0] == "ok" and result[1]["passed"] is True
                )
                checks[f"{layer}: the passed report lists them as another run's writes, with their count, and none as out of scope"] = (
                    document.get("other_runs_writes") == listed and document.get("out_of_scope") == nothing
                )
            else:
                checks[f"{layer}: another run's records written after the listing stay a failed write scope check {label}"] = result[0] == "failed" and NAMES[
                    "scope"
                ] in failed_names(result)
                checks[f"{layer}: the failed report lists every key outside the run's scope, with their count, and no other run's write"] = (
                    document.get("out_of_scope") == listed and document.get("other_runs_writes") == nothing
                )
        checks[f"{layer}: a passed report lists no key outside the run's scope"] = box.access.directory.joinpath(
            layer, env.spec.run, "report.json"
        ).is_file() and (
            json.loads(box.access.directory.joinpath(layer, env.spec.run, "report.json").read_text()).get("out_of_scope") == {"count": 0, "keys": []}
        )
    return checks


def later_job_cases(work: Path) -> dict[str, bool]:
    """The next queued job takes the released pool slot before the evidence task runs: its writes and its task are not this run's evidence."""
    checks: dict[str, bool] = {}
    for layer in ("silver", "gold"):
        box = sandbox(work, f"later_{layer}")
        producer = None
        if layer == "gold":
            producer = make(work, "later_gold_producer", "silver")
            flow(box, producer)
        env = make(work, f"later_{layer}_run", layer, producer)
        stage(box, env)
        job_window(box, env)
        box.s3.entries = sorted([*box.s3.entries, *other_run_records(layer)], key=lambda entry: entry["Key"])
        box.later_tasks.append(f"arn:aws:ecs:us-west-2:{fixtures.ACCOUNT}:task/x/9999")
        result = accept(box, env)
        checks[f"{layer}: a queued job that writes and runs after this job released the slot does not fail this run's evidence"] = (
            result[0] == "ok" and result[1]["passed"] is True
        )
    return checks


def description_cases(work: Path) -> dict[str, bool]:
    """The job task saves the description of its stopped task with the closing evidence, while the task is still described (ECS forgets a stopped task
    after about an hour). The evidence task reads the saved description and asks ECS nothing about the task."""
    checks: dict[str, bool] = {}
    for layer in ("silver", "gold"):
        box = sandbox(work, f"description_{layer}")
        producer = None
        if layer == "gold":
            producer = make(work, "description_gold_producer", "silver")
            flow(box, producer)
        env = make(work, f"description_{layer}_run", layer, producer)
        stage(box, env)
        job_window(box, env)
        closing = box.access.directory / layer / env.spec.run / "closing.json"
        saved = json.loads(closing.read_text()).get("task") if closing.is_file() else None
        expected = json.loads((env.root / "describe.json").read_text())["tasks"][0]["taskArn"]
        checks[f"{layer}: the closing evidence holds the description of the stopped task"] = (
            isinstance(saved, dict) and [item.get("taskArn") for item in saved.get("tasks", [])] == [expected] and saved.get("failures") == []
        )
        box.ecs_forgets = True
        result = accept(box, env)
        checks[f"{layer}: an evidence task that runs after ECS forgot the task still writes the passed report"] = (
            result[0] == "ok" and result[1]["passed"] is True
        )
        again = accept(box, env)
        checks[f"{layer}: a retry after ECS forgot the task returns the same passed report"] = again[0] == "ok" and again[1]["report"] == result[1]["report"]
    for label, change, word in (
        ("a description of another task", lambda d: d["task"]["tasks"][0].update(taskArn="arn:aws:ecs:us-west-2:111111111111:task/x/other"), "another task"),
        ("no task part", lambda d: d.pop("task"), "task description"),
        ("a task part that holds no task", lambda d: d["task"].update(tasks=[]), "task description"),
    ):
        box = sandbox(work, f"description_bad_{word.replace(' ', '_')}_{len(checks)}")
        env = make(work, f"description_bad_{len(checks)}", "silver")
        stage(box, env)
        job_window(box, env)
        fixtures.edit(box.access.directory / "silver" / env.spec.run / "closing.json", change)
        box.ecs_forgets = True
        result = accept(box, env)
        checks[f"silver: closing evidence with {label} fails the evidence task by name"] = result[0] == "error" and word in str(result[1])
    return checks


def set_override(env: fixtures.Env, value: str | None) -> None:
    """Change the CODE_RUN_ID override of every container in the saved task description, or remove it (``value`` None)."""
    path = env.root / "describe.json"
    document = json.loads(path.read_text())
    for item in document["tasks"][0]["overrides"]["containerOverrides"]:
        if "environment" in item:
            item["environment"] = [
                {**entry, "value": value} if entry["name"] == "CODE_RUN_ID" else entry
                for entry in item["environment"]
                if value or entry["name"] != "CODE_RUN_ID"
            ]
    path.write_text(json.dumps(document))


def malform_overrides(env: fixtures.Env, environment: object) -> None:
    """Replace the environment overrides of every container in the saved task description with ``environment``, a malformed value."""
    path = env.root / "describe.json"
    document = json.loads(path.read_text())
    for item in document["tasks"][0]["overrides"]["containerOverrides"]:
        item["environment"] = environment
    path.write_text(json.dumps(document))


def bound_code_cases(work: Path) -> dict[str, bool]:
    """A pipeline run stages code under its ingestion run only. The job records that code run in ``layer_run.json`` and in the CODE_RUN_ID override of its task.
    The evidence task reads the code of the recorded code run, never a binding read later. A run that recorded itself reads its own code. A record that is
    damaged, or that the task or the launch claim contradicts, fails by name and never falls back to another run's code."""
    checks: dict[str, bool] = {}
    code_run = "20261031T090000Z-5e1f0a2b"
    other_run = "20261031T090000Z-b1b1b1b1"
    for layer in ("silver", "gold"):
        box = sandbox(work, f"bound_{layer}")
        producer = None
        if layer == "gold":
            producer = make(work, "bound_gold_producer", "silver")
            flow(box, producer)
        env = make(work, f"bound_{layer}_run", layer, producer, code_run=code_run)
        stage(box, env)
        bind_code(box, env)
        job_window(box, env)
        result = accept(box, env)
        checks[f"{layer}: a run whose job recorded an ingestion run's code passes the evidence task with no code staged under its own run"] = (
            result[0] == "ok" and result[1]["passed"] is True
        )
        again = accept(box, env)
        checks[f"{layer}: a retry of a bound run returns the same passed report"] = again[0] == "ok" and again[1]["report"] == result[1]["report"]
    box = sandbox(work, "bound_none")
    env = make(work, "bound_none_run", "silver")
    result = flow(box, env)
    checks["silver: a hand-started run that recorded its own code run and staged its own code passes the evidence task"] = (
        result[0] == "ok" and result[1]["passed"] is True
    )
    for label, binding in (
        ("a later binding to another code run that holds no code", json.dumps({"code_run": other_run}).encode()),
        ("a later binding that is damaged", b"not json"),
    ):
        box = sandbox(work, f"bound_later_{len(checks)}")
        env = make(work, f"bound_later_{len(checks)}", "silver", code_run=code_run)
        stage(box, env)
        bind_code(box, env, binding)
        job_window(box, env)
        result = accept(box, env)
        checks[f"silver: {label} does not change the evidence: it follows the code run that the job recorded"] = (
            result[0] == "ok" and result[1]["passed"] is True
        )
    box = sandbox(work, "bound_standalone_then_pipeline")
    env = make(work, "bound_standalone_then_pipeline", "silver")
    stage(box, env)
    box.s3.objects[f"lakehouse/run_stage/{other_run}/inputs/code.sha256"] = b"0" * 64 + b"\n"
    box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code_run.json"] = json.dumps({"code_run": other_run}).encode()
    job_window(box, env)
    result = accept(box, env)
    checks["silver: a standalone run whose run ID is bound to another code run later reads its own recorded code, not the binding's"] = (
        result[0] == "ok" and result[1]["passed"] is True
    )
    contradictions = (
        ("a task override naming another code run than the record", lambda e: set_override(e, other_run), "CODE_RUN_ID"),
        ("a task description with no CODE_RUN_ID override", lambda e: set_override(e, None), "CODE_RUN_ID"),
        ("a record that names no code run", lambda e: fixtures.rewrite(e, "layer_run.json", lambda d: d.update(code_run="../other")), "recorded code run"),
        ("a record without a code run", lambda e: fixtures.rewrite(e, "layer_run.json", lambda d: d.pop("code_run")), "recorded code run"),
        ("environment overrides that are not a list", lambda e: malform_overrides(e, 1), "environment overrides"),
        ("a CODE_RUN_ID override that is not text", lambda e: malform_overrides(e, [{"name": "CODE_RUN_ID", "value": []}]), "CODE_RUN_ID"),
    )
    for label, change, word in contradictions:
        box = sandbox(work, f"bound_bad_{len(checks)}")
        env = make(work, f"bound_bad_{len(checks)}", "silver", code_run=code_run)
        change(env)
        stage(box, env)
        bind_code(box, env)
        job_window(box, env)
        result = accept(box, env)
        checks[f"silver: {label} fails the evidence task by name"] = result[0] == "error" and word in str(result[1])
    box = sandbox(work, "bound_claim_digest")
    env = make(work, "bound_claim_digest", "silver", code_run=code_run)
    claim = env.root / "launch" / "claim.json"
    document = json.loads(claim.read_text())
    document["bound"]["code_digest"] = "1" * 64
    claim.write_text(json.dumps(document))
    stage(box, env)
    bind_code(box, env)
    job_window(box, env)
    result = accept(box, env)
    checks["silver: a launch claim with another code digest than the recorded code run's fails the report's digest check"] = result[0] == "failed" and (
        fixtures.NAMES["digest"] in failed_names(result)
    )
    return checks


def listing_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    box = sandbox(work, "listing")
    env = make(work, "listing_run", "silver")
    other = make(work, "listing_other", "silver", run=fixtures.OTHER_SILVER_RUN, tag="b")
    stage(box, env)
    box.current = env
    box.s3.entries = entries_of(json.loads((env.root / "before.json").read_text()))
    first = layer_report.save_before_listing(box.access, "silver", env.spec.run)
    saved = first.read_bytes()
    document = json.loads(saved)
    checks["the listing file holds the run, the layer, every version and every delete marker"] = (
        (document.get("run_id"), document.get("layer")) == (env.spec.run, "silver")
        and len(document.get("versions", [])) == len([e for e in box.s3.entries if not e.get("Marker")])
        and len(document.get("deleted", [])) == len([e for e in box.s3.entries if e.get("Marker")])
    )
    box.s3.entries = box.s3.entries[:5]
    second = layer_report.save_before_listing(box.access, "silver", env.spec.run)
    checks["the listing is created once: a second save keeps the first file"] = second == first and first.read_bytes() == saved
    checks["the listing folder is private (0700)"] = stat.S_IMODE(first.parent.stat().st_mode) == 0o700
    # the evidence task refuses a missing file and names the cause
    box2 = sandbox(work, "listing_missing")
    stage(box2, env)
    box2.current = env
    result = accept(box2, env)
    checks["a missing before listing fails visibly and names the cause"] = (
        result[0] == "error" and "before listing" in str(result[1]) and "missing" in str(result[1])
    )
    # a file of another run under this run's name
    box3 = sandbox(work, "listing_wrong")
    stage(box3, env)
    box3.current = other
    box3.s3.entries = entries_of(json.loads((other.root / "before.json").read_text()))
    layer_report.save_before_listing(box3.access, "silver", other.spec.run)
    target = box3.access.directory / "silver" / env.spec.run
    target.mkdir(parents=True, mode=0o700)
    shutil.copyfile(box3.access.directory / "silver" / other.spec.run / "before.json", target / "before.json")
    os.chmod(target / "before.json", 0o600)
    result = accept(box3, env)
    checks["a before listing of another run fails visibly and names the cause"] = result[0] == "error" and "another run" in str(result[1])
    box4 = sandbox(work, "listing_corrupt")
    stage(box4, env)
    folder = box4.access.directory / "silver" / env.spec.run
    folder.mkdir(parents=True, mode=0o700)
    (folder / "before.json").write_text("{not json")
    os.chmod(folder / "before.json", 0o600)
    result = accept(box4, env)
    checks["a corrupt before listing fails visibly"] = result[0] == "error" and "before listing" in str(result[1])
    box5 = sandbox(work, "listing_open")
    stage(box5, env)
    folder = box5.access.directory / "silver" / env.spec.run
    folder.mkdir(parents=True, mode=0o700)
    (folder / "before.json").write_text(json.dumps({"run_id": env.spec.run, "layer": "silver", "versions": [], "deleted": []}))
    os.chmod(folder / "before.json", 0o644)
    result = accept(box5, env)
    checks["a before listing that others can read fails visibly"] = result[0] == "error" and "permissions" in str(result[1])
    box6 = sandbox(work, "listing_bound")
    box6.s3.entries = entries_of(json.loads((env.root / "before.json").read_text()))
    bounded = attempt(lambda: layer_report.save_before_listing(box6.access, "silver", env.spec.run, limit=1000))
    checks["a listing above the size bound fails visibly and leaves no file"] = (
        bounded[0] == "error" and "larger" in str(bounded[1]) and not (box6.access.directory / "silver" / env.spec.run / "before.json").exists()
    )
    box7 = sandbox(work, "listing_layer")
    refused = attempt(lambda: layer_report.save_before_listing(box7.access, "features", env.spec.run))
    checks["only silver and gold take a listing"] = refused[0] == "error"
    refused = attempt(lambda: layer_report.save_before_listing(box7.access, "silver", "not-a-run"))
    checks["a run ID of the wrong form is refused"] = refused[0] == "error"
    return checks


def cached_cases(work: Path) -> dict[str, bool]:
    """A retry of the evidence task with a report on disk reads every input the report binds again, through the functions of the first run: the stored
    report is returned only when each input is valid and has the digest that the report records. A cached pass is not a bypass."""
    checks: dict[str, bool] = {}

    def folder_of(box: Box, env: fixtures.Env) -> Path:
        return box.access.directory / env.spec.layer / env.spec.run

    def retry(number: int, change: Callable[[Box, fixtures.Env, fixtures.Env | None], None], layer: str = "silver") -> tuple[str, Any]:
        box = sandbox(work, f"cached_{number}")
        producer = None
        if layer == "gold":
            producer = make(work, f"cached_{number}_producer", "silver")
            flow(box, producer)
        env = make(work, f"cached_{number}_run", layer, producer)
        first = flow(box, env)
        if first[0] != "ok":
            return "first run failed", first[1]
        change(box, env, producer)
        return accept(box, env)

    def file(name: str) -> Callable[[Callable[[Path], None]], Callable[[Box, fixtures.Env, fixtures.Env | None], None]]:
        def wrap(action: Callable[[Path], None]) -> Callable[[Box, fixtures.Env, fixtures.Env | None], None]:
            return lambda box, env, producer: action(folder_of(box, env) / name)

        return wrap

    def damage(path: Path) -> None:
        path.unlink()
        path.write_text("{not json")
        os.chmod(path, 0o600)

    def edit_path(change: Callable[[Any], object]) -> Callable[[Path], None]:
        return lambda path: fixtures.edit(path, change)

    def listed(d: dict[str, Any]) -> object:
        return d["versions"].append({"key": "lakehouse/silver/extra.parquet", "version": "v9", "etag": '"e"', "bytes": 1})

    def object_edit(key: Callable[[fixtures.Env], str], change: Callable[[dict[str, Any]], object]) -> Callable[[Box, fixtures.Env, fixtures.Env | None], None]:
        def apply(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
            name = key(env)
            document = json.loads(box.s3.objects[name])
            change(document)
            box.s3.objects[name] = json.dumps(document).encode()

        return apply

    def swap_archive(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
        other = build_archive("1" * 40)
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.tar.gz"] = other

    def swap_archive_and_digest(box: Box, env: fixtures.Env, producer: fixtures.Env | None, commit: str = "1" * 40) -> None:
        other = build_archive(commit)
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.tar.gz"] = other
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.sha256"] = (hashlib.sha256(other).hexdigest() + "\n").encode()

    def same_commit_archive(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
        def extra(tar: tarfile.TarFile) -> None:
            info = tarfile.TarInfo("unrelated/note.txt")
            info.size = 4
            tar.addfile(info, io.BytesIO(b"note"))

        other = build_archive(extra=extra)
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.tar.gz"] = other
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.sha256"] = (hashlib.sha256(other).hexdigest() + "\n").encode()

    def swap_digest(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
        box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.sha256"] = ("e" * 64 + "\n").encode()

    def run_key(name: str) -> Callable[[fixtures.Env], str]:
        return lambda env: f"lakehouse/layer_runs/{env.spec.layer}/{env.spec.run}/{name}"

    def launch_key(name: str) -> Callable[[fixtures.Env], str]:
        return lambda env: f"lakehouse/launch_records/{env.spec.run}/{env.spec.layer}/{name}"

    def describe_edit(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
        fixtures.edit(folder_of(box, env) / "closing.json", lambda d: d["task"]["tasks"][0].update(lastStatus="DEPROVISIONING"))

    def silver_report(change: Callable[[Path], None]) -> Callable[[Box, fixtures.Env, fixtures.Env | None], None]:
        def apply(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
            change(box.access.directory / "silver" / env.source.spec.run / "report.json")

        return apply

    def touch_report(path: Path) -> None:
        document = json.loads(path.read_text())
        document["created_at"] = "2026-01-01T00:00:00Z"
        path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")

    mismatch = "does not match its inputs"
    table: list[tuple[str, str, Callable[[Box, fixtures.Env, fixtures.Env | None], None], str]] = [
        ("silver", "a before listing that is missing", file("before.json")(Path.unlink), "missing"),
        ("silver", "a before listing that is damaged", file("before.json")(damage), "damaged"),
        ("silver", "a before listing of another run", file("before.json")(edit_path(lambda d: d.update(run_id=fixtures.OTHER_SILVER_RUN))), "another run"),
        ("silver", "a before listing that others can read", file("before.json")(lambda path: os.chmod(path, 0o644)), "permissions"),
        ("silver", "a before listing with other content", file("before.json")(edit_path(listed)), mismatch),
        ("silver", "closing evidence that is missing", file("closing.json")(Path.unlink), "closing evidence is missing"),
        ("silver", "closing evidence that is damaged", file("closing.json")(damage), "closing evidence is damaged"),
        ("silver", "closing evidence of another run", file("closing.json")(edit_path(lambda d: d.update(run_id=fixtures.OTHER_SILVER_RUN))), "another run"),
        ("silver", "closing evidence that others can read", file("closing.json")(lambda path: os.chmod(path, 0o644)), "permissions"),
        (
            "silver",
            "closing evidence with a second instance in the host facts",
            file("closing.json")(edit_path(lambda d: d["host"]["container_instances"].append(OTHER_INSTANCE))),
            mismatch,
        ),
        ("silver", "closing evidence with another after listing", file("closing.json")(edit_path(lambda d: listed(d["after"]))), mismatch),
        (
            "silver",
            "closing evidence with another running task list",
            file("closing.json")(edit_path(lambda d: d["running"]["taskArns"].append("arn:x"))),
            mismatch,
        ),
        ("silver", "a staged code.sha256 that names another digest", swap_digest, "does not match its code.sha256"),
        ("silver", "a staged archive that does not match code.sha256", swap_archive, "does not match its code.sha256"),
        ("silver", "a staged archive of another commit and its digest", swap_archive_and_digest, "revision of the run"),
        ("silver", "a staged archive of the same commit with other bytes and its digest", same_commit_archive, mismatch),
        ("silver", "a launch claim record with other content", object_edit(launch_key("claim.json"), lambda d: d.update(at="2026-10-31T10:00:01Z")), mismatch),
        (
            "silver",
            "a started record with other content",
            object_edit(launch_key("01/started.json"), lambda d: d.update(job_started_at="2026-10-31T10:01:01Z")),
            mismatch,
        ),
        ("silver", "an end record with other content", object_edit(launch_key("01/end.json"), lambda d: d.update(at="2026-10-31T10:09:00Z")), mismatch),
        ("silver", "a task description with another status", describe_edit, mismatch),
        ("silver", "a run record with other content", object_edit(run_key("layer_run.json"), lambda d: d.update(source_sha256="f" * 64)), mismatch),
        (
            "gold",
            "a silver snapshot record with other content",
            object_edit(lambda env: "lakehouse/layer_runs/silver/" + env.source.spec.run + "/silver_snapshot.json", lambda d: d.update(note="x")),
            mismatch,
        ),
        ("gold", "a silver report with other content", silver_report(touch_report), mismatch),
        ("gold", "a silver report that is missing", silver_report(Path.unlink), "silver report"),
    ]
    for number, (layer, label, change, word) in enumerate(table):
        result = retry(number, change, layer)
        checks[f"{layer}: a retry with a passed report and {label} fails visibly"] = result[0] == "error" and word in str(result[1])
    unknown = "SYNTHETIC_STORED_FIELD_DO_NOT_ECHO"

    def stored_unknown(box: Box, env: fixtures.Env, producer: fixtures.Env | None) -> None:
        fixtures.edit(box.access.directory / "silver" / env.spec.run / "report.json", lambda d: d["file_sha256"].update({unknown: "0" * 64}))

    result = retry(92, stored_unknown)
    checks["silver: a retry with a stored report that has an unknown digest field fails visibly and echoes no stored field name"] = (
        result[0] == "error" and mismatch in str(result[1]) and "1 other field" in str(result[1]) and unknown not in str(result[1])
    )
    for layer in ("silver", "gold"):
        result = retry(90 if layer == "silver" else 91, lambda box, env, producer: None, layer)
        checks[f"{layer}: a retry with a passed report and every input unchanged returns the passed report"] = result[0] == "ok" and result[1]["passed"] is True
    return checks


def archive_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}

    def run_with(archive: bytes, label: str, digest: str | None = None, limit: int | None = None, bound: bool = False) -> tuple[str, Any]:
        box = sandbox(work, f"archive_{label}")
        env = make(work, f"archive_{label}_run", "silver", code=hashlib.sha256(archive).hexdigest() if bound else ARCHIVE_SHA256)
        stage(box, env, archive)
        if digest is not None:
            box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.sha256"] = (digest + "\n").encode()
        job_window(box, env)
        if limit is not None:
            return attempt(lambda: layer_report.accept(box.access, "silver", env.spec.run, archive_limit=limit))
        return accept(box, env)

    checks["an archive that does not match code.sha256 is refused"] = (lambda r: r[0] == "error" and "code.sha256" in str(r[1]))(
        run_with(ARCHIVE, "digest", digest="f" * 64)
    )
    checks["an archive above the size limit is refused"] = (lambda r: r[0] == "error" and "larger" in str(r[1]))(run_with(ARCHIVE, "large", limit=100))
    checks["an archive of another commit than the run's revision is refused"] = (lambda r: r[0] == "error" and "revision" in str(r[1]))(
        run_with(other_commit := build_archive("1" * 40), "commit", digest=hashlib.sha256(other_commit).hexdigest())
    )

    def without(path: str) -> bytes:
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": fixtures.REVISION}) as tar:
            for name in ARCHIVE_PATHS:
                if name != path:
                    body = fixtures.frozen_text(name).encode()
                    info = tarfile.TarInfo(name)
                    info.size = len(body)
                    tar.addfile(info, io.BytesIO(body))
        return stream.getvalue()

    missing = without(acceptance.CONTRACT["silver"])
    checks["an archive without the publish contract is refused"] = (lambda r: r[0] in ("error", "failed"))(
        run_with(missing, "missing", digest=hashlib.sha256(missing).hexdigest())
    )

    def linked() -> bytes:
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": fixtures.REVISION}) as tar:
            for name in ARCHIVE_PATHS:
                if name == acceptance.CONTRACT["silver"]:
                    info = tarfile.TarInfo(name)
                    info.type = tarfile.SYMTYPE
                    info.linkname = "/etc/hostname"
                    tar.addfile(info)
                else:
                    body = fixtures.frozen_text(name).encode()
                    info = tarfile.TarInfo(name)
                    info.size = len(body)
                    tar.addfile(info, io.BytesIO(body))
        return stream.getvalue()

    link = linked()
    checks["a contract that is a link in the archive is refused"] = (lambda r: r[0] in ("error", "failed"))(
        run_with(link, "link", digest=hashlib.sha256(link).hexdigest())
    )

    def oversized() -> bytes:
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.PAX_FORMAT, pax_headers={"comment": fixtures.REVISION}) as tar:
            for name in ARCHIVE_PATHS:
                body = fixtures.frozen_text(name).encode() + (b" " * (acceptance.MEMBER_LIMIT + 1) if name == acceptance.CONTRACT["silver"] else b"")
                info = tarfile.TarInfo(name)
                info.size = len(body)
                tar.addfile(info, io.BytesIO(body))
        return stream.getvalue()

    big = oversized()
    checks["a contract file above the member limit is refused"] = (lambda r: r[0] in ("error", "failed"))(
        run_with(big, "member", digest=hashlib.sha256(big).hexdigest())
    )

    def with_tail(size: int) -> bytes:
        def tail(tar: tarfile.TarFile) -> None:
            info = tarfile.TarInfo("unrelated/tail.bin")
            info.size = size
            tar.addfile(info, io.BytesIO(b"\0" * size))

        return build_archive(extra=tail)

    tail_archive = with_tail(600_000)
    with tarfile.open(fileobj=io.BytesIO(tail_archive), mode="r:gz") as tar:
        starts = [member.offset_data for member in tar if member.name == "unrelated/tail.bin"]
    bound = starts[0] + 1000  # the last member starts below the bound and ends far above it
    with mock.patch.object(acceptance, "UNPACKED_LIMIT", bound):
        crossing = run_with(tail_archive, "tail", bound=True)
    checks["an archive whose last member ends above the unpacked limit is refused"] = crossing[0] == "error" and "too large" in str(crossing[1])
    # Every expanded byte counts, the tar's end blocks and its record padding included, so the limit that reads the archive is its whole expanded size.
    expanded = len(gzip.decompress(tail_archive))
    with mock.patch.object(acceptance, "UNPACKED_LIMIT", expanded):
        inside = run_with(tail_archive, "tail_inside", bound=True)
    checks["an archive whose last member ends inside the unpacked limit is read"] = inside[0] == "ok" and expanded > starts[0] + 600_000
    with mock.patch.object(acceptance, "UNPACKED_LIMIT", expanded - 1):
        short = run_with(tail_archive, "tail_padding", bound=True)
    checks["an archive whose end blocks pass the unpacked limit is refused"] = short[0] == "error" and "too large" in str(short[1])
    box = sandbox(work, "archive_nothing_written")
    env = make(work, "archive_nothing_written_run", "silver")
    stage(box, env, ARCHIVE)
    box.s3.objects[f"lakehouse/run_stage/{env.spec.run}/inputs/code.sha256"] = b"f" * 64 + b"\n"
    job_window(box, env)
    accept(box, env)
    checks["a refused archive leaves no report and no extracted file"] = not (
        box.access.directory / "silver" / env.spec.run / "report.json"
    ).exists() and not any(path.suffix in (".gz", ".tar") for path in box.access.directory.rglob("*"))
    return checks


def host_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    plan: list[tuple[str, Callable[[dict[str, Any]], None], str]] = [
        ("a second container instance", lambda d: d["container_instances"].append(OTHER_INSTANCE), NAMES["host"]),
        ("a group desired capacity of two", lambda d: d.update(desired_capacity=2), NAMES["host"]),
        ("a container instance that is not the host", lambda d: d.update(container_instances=[OTHER_INSTANCE]), NAMES["host"]),
        ("no active container instance", lambda d: d.update(container_instances=[]), NAMES["host"]),
        ("a second group instance", lambda d: d["group_instances"].append(OTHER_INSTANCE), NAMES["host"]),
    ]
    for number, (label, change, name) in enumerate(plan):
        box = sandbox(work, f"host_{number}")
        env = make(work, f"host_{number}_run", "silver")
        fixtures.edit(env.root / "host.json", change)
        result = flow(box, env)
        checks[f"{label}: the report fails the host check and the evidence task fails"] = result[0] == "failed" and name in failed_names(result)

    def partial(mode: str) -> tuple[tuple[str, Any], tuple[str, Any]]:
        box = sandbox(work, f"host_partial_{mode}")
        env = make(work, f"host_partial_{mode}_run", "silver")
        box.unresolved = mode
        stage(box, env)
        return attempt(lambda: job_window(box, env)), accept(box, env)

    for label, mode in (("a failures entry", "failure"), ("a silently missing instance", "silent")):
        job, result = partial(mode)
        refusal = next((found for kind, found in (job, result) if kind == "error"), None)
        checks[f"a container instance that the description does not resolve ({label}) stops the host evidence and no report passes"] = (
            refusal is not None and "container instance" in str(refusal) and result[0] != "ok"
        )
    box = sandbox(work, "host_task")
    env = make(work, "host_task_run", "silver")
    fixtures.write(env.root / "running.json", {"taskArns": [f"arn:aws:ecs:us-west-2:{fixtures.ACCOUNT}:task/x/0123"]})
    result = flow(box, env)
    checks["a job task still running fails the running check"] = result[0] == "failed" and NAMES["running"] in failed_names(result)
    path = box.access.directory / "silver" / env.spec.run / "report.json"
    checks["a failed report is kept for the record and a second evidence run does not pass it"] = (
        path.is_file() and json.loads(path.read_text())["passed"] is False and accept(box, env)[0] == "failed"
    )
    checks["a failed report names its failed checks and echoes nothing from an input"] = "0123" not in str(result[1])
    return checks


def dependency_cases(work: Path) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    box = sandbox(work, "dependency_missing")
    silver = make(work, "dependency_missing_silver", "silver")
    gold = make(work, "dependency_missing_gold", "gold", silver)
    stage(box, silver)
    result = flow(box, gold)
    checks["a gold run without the silver report fails visibly and names the cause"] = result[0] == "error" and "silver report" in str(result[1])
    box = sandbox(work, "dependency_failed")
    silver = make(work, "dependency_failed_silver", "silver")
    fixtures.edit(silver.root / "host.json", lambda d: d.update(desired_capacity=3))
    failed = flow(box, silver)
    gold = make(work, "dependency_failed_gold", "gold", silver)
    fixtures.edit(silver.root / "host.json", lambda d: d.update(desired_capacity=1))
    result = flow(box, gold)
    checks["a gold run after a failed silver report fails the producer check"] = (
        failed[0] == "failed" and result[0] == "failed" and NAMES["passed"] in failed_names(result)
    )
    box = sandbox(work, "dependency_other_run")
    silver = make(work, "dependency_other_silver", "silver")
    flow(box, silver)
    other = make(work, "dependency_other_other", "silver", run=fixtures.OTHER_SILVER_RUN, tag="b")
    gold = make(work, "dependency_other_gold", "gold", other)
    fixtures.edit(gold.evidence / "silver_pins.json", lambda d: d.update(source_run_id=silver.spec.run))
    result = flow(box, gold)
    checks["a gold pin that names a silver run whose report is for another input fails"] = result[0] in ("failed", "error")
    return checks


def wiring_cases(work: Path) -> dict[str, bool]:
    """``job_step`` takes the listing after the gates and right before the launch, ``preflight_step`` takes none and ``evidence_step`` writes the report."""
    checks: dict[str, bool] = {}
    box = sandbox(work, "wiring")
    env = make(work, "wiring_run", "silver")
    stage(box, env)
    box.current = env
    store = airflow_steps.S3LaunchStore(box.s3, BUCKET, airflow_steps.launch_record_prefix())
    found = SimpleNamespace(preflight=SimpleNamespace(store=store), report=box.access)
    request = SubmissionRequest("pin_bronze", env.spec.run, "real", 1, "silver_transform_dag", "job", "manual__x")
    order: list[str] = []
    listing = box.access.directory / "silver" / env.spec.run / "before.json"

    def launched(*_: Any) -> None:
        order.append("launch")
        checks["job_step: the listing exists when the launch starts"] = listing.is_file()
        box.s3.entries = entries_of(json.loads((env.root / "after.json").read_text()))

    def gates(*_: Any) -> Any:
        order.append("gates")
        checks["job_step: the gates run before the listing exists"] = not listing.is_file()
        return SimpleNamespace(job="silver")

    box.s3.entries = entries_of(json.loads((env.root / "before.json").read_text()))
    with (
        mock.patch.object(airflow_steps, "services", lambda: found),
        mock.patch.object(airflow_steps, "job_spec", gates),
        mock.patch.object(airflow_steps, "launch", launched),
    ):
        named = airflow_steps.preflight_step(request, {}, {})
        pre = named == "silver" and not listing.is_file()
        order.clear()
        outcome = airflow_steps.job_step(request, {}, {})
        done = airflow_steps.evidence_step(request, {}, {})
    checks["preflight_step takes no listing (it runs before the pool slot)"] = pre
    checks["job_step: the order is the gates, the listing and then the launch"] = order == ["gates", "launch"] and outcome == "succeeded"
    closing = box.access.directory / "silver" / env.spec.run / "closing.json"
    checks["job_step: the closing evidence is saved right after the launch, private, before the task ends"] = (
        closing.is_file() and stat.S_IMODE(closing.stat().st_mode) == 0o600
    )
    checks["evidence_step: the launch records and the report pass and the step returns the report"] = (
        done.get("job") == "silver" and done.get("passed") is True and Path(done["report"]).is_file()
    )
    box2 = sandbox(work, "wiring_failed")
    env2 = make(work, "wiring_failed_run", "silver")
    fixtures.edit(env2.root / "launch/01/end.json", lambda d: d.update(outcome="failed", exit_code=1))
    stage(box2, env2)
    job_window(box2, env2)
    found2 = SimpleNamespace(
        preflight=SimpleNamespace(store=airflow_steps.S3LaunchStore(box2.s3, BUCKET, airflow_steps.launch_record_prefix())), report=box2.access
    )
    with mock.patch.object(airflow_steps, "services", lambda: found2):
        try:
            airflow_steps.evidence_step(request, {}, {})
            refused = False
        except airflow_steps.LaunchRefused:
            refused = True
    checks["evidence_step: a launch that did not succeed is refused before any report"] = (
        refused and not (box2.access.directory / "silver" / env2.spec.run / "report.json").exists()
    )
    box3 = sandbox(work, "wiring_features")
    found3 = SimpleNamespace(preflight=SimpleNamespace(store=None), report=box3.access)
    with mock.patch.object(airflow_steps, "services", lambda: found3), mock.patch.object(airflow_steps, "job_of", lambda template: "train"):
        try:
            outcome3 = airflow_steps.evidence_step(request, {}, {})
        except Exception:
            outcome3 = {}
    checks["evidence_step: a job that is not silver or gold takes no report"] = outcome3 == {} or "report" not in outcome3
    return checks


def failed_launch_cases(work: Path) -> dict[str, bool]:
    """A launch that ends in a terminal failure still saves the closing evidence of the stopped task before the failure goes on, because ECS describes a stopped
    task for about an hour only and a retry adopts the same failure. The failure itself is never replaced. A task that is unresolved (no end record) or that ECS
    still describes as running is never recorded as stopped."""
    checks: dict[str, bool] = {}

    def rig(name: str, outcome: str | None = None) -> tuple[Box, fixtures.Env, SubmissionRequest]:
        box = sandbox(work, name)
        env = make(work, f"{name}_run", "silver")
        if outcome:
            fixtures.edit(env.root / "launch/01/end.json", lambda d: d.update(outcome=outcome, exit_code=1))
        stage(box, env)
        box.current = env
        request = SubmissionRequest("pin_bronze", env.spec.run, "real", 1, "silver_transform_dag", "job", "manual__x")
        return box, env, request

    def job_step(box: Box, env: fixtures.Env, request: SubmissionRequest, error: Exception | None) -> BaseException | None:
        """Run ``job_step`` over a launch that raises ``error`` (or returns), and return what ``job_step`` raised."""
        found = SimpleNamespace(preflight=SimpleNamespace(store=None), report=box.access)

        def launched(*_: Any) -> None:
            box.s3.entries = entries_of(json.loads((env.root / "after.json").read_text()))
            if error is not None:
                raise error

        box.s3.entries = entries_of(json.loads((env.root / "before.json").read_text()))
        with (
            mock.patch.object(airflow_steps, "services", lambda: found),
            mock.patch.object(airflow_steps, "job_spec", lambda *_: SimpleNamespace(job="silver")),
            mock.patch.object(airflow_steps, "launch", launched),
        ):
            try:
                airflow_steps.job_step(request, {}, {})
            except Exception as caught:
                return caught
        return None

    def saved(box: Box, env: fixtures.Env) -> dict[str, Any] | None:
        path = box.access.directory / "silver" / env.spec.run / "closing.json"
        return json.loads(path.read_text()) if path.is_file() else None

    def described(document: dict[str, Any] | None, env: fixtures.Env) -> bool:
        wanted = json.loads((env.root / "describe.json").read_text())["tasks"][0]["taskArn"]
        task = (document or {}).get("task") or {}
        return [item.get("taskArn") for item in task.get("tasks", [])] == [wanted] and task["tasks"][0].get("lastStatus") == "STOPPED"

    for label, outcome in (("an initial failure", "failed"), ("a timeout", "timeout")):
        box, env, request = rig(f"failed_{outcome}", outcome)
        failure = JobFailed(f"silver attempt 1 ended {outcome} (exit 1): stand-in")
        raised = job_step(box, env, request, failure)
        checks[f"{label}: job_step raises the same failure and keeps the failed outcome"] = raised is failure
        checks[f"{label}: the closing evidence holds the description of the stopped task"] = described(saved(box, env), env)
        checks[f"{label}: the closing evidence is private (0600)"] = (
            box.access.directory / "silver" / env.spec.run / "closing.json"
        ).is_file() and stat.S_IMODE((box.access.directory / "silver" / env.spec.run / "closing.json").stat().st_mode) == 0o600
    box, env, request = rig("failed_reattached")
    run_key = f"lakehouse/launch_records/{env.spec.run}/silver/01/end.json"
    box.s3.objects.pop(run_key)
    unresolved = LaunchUnavailable("the task is not resolved yet")
    raised = job_step(box, env, request, unresolved)
    checks["an unresolved task (no end record): the failure goes on and no closing evidence is saved"] = raised is unresolved and saved(box, env) is None
    fixtures.edit(env.root / "launch/01/end.json", lambda d: d.update(outcome="failed", exit_code=1))
    box.s3.objects[run_key] = (env.root / "launch/01/end.json").read_bytes()
    adopted = JobFailed("silver attempt 2 ended failed (exit 1) in an earlier attempt, nothing was launched, start a new run to try again: stand-in")
    raised = job_step(box, env, request, adopted)
    checks["a reattached failure: job_step raises the adopted failure again"] = raised is adopted
    checks["a reattached failure: the closing evidence of the earlier stop is saved by the retry"] = described(saved(box, env), env)
    box, env, request = rig("failed_running", "failed")
    fixtures.edit(env.root / "describe.json", lambda d: d["tasks"][0].update(lastStatus="RUNNING"))
    failure = JobFailed("silver attempt 1 ended failed (exit 1): stand-in")
    raised = job_step(box, env, request, failure)
    checks["a task ECS still describes as running is not recorded as stopped, and the failure goes on"] = raised is failure and saved(box, env) is None

    class Runaway(Exception):
        """The stand-in stops an endless walk that no deadline stopped, so the check fails instead of hanging."""

    class EndlessEcs(FakeEcs):
        """Every page of the active container instances names another page, and each request takes 100 seconds on the clock the report reads."""

        def __init__(self, box: Box, clock: list[float], requests: list[float]) -> None:
            super().__init__(box)
            self.clock, self.requests = clock, requests

        def list_container_instances(self, **arguments: Any) -> dict[str, Any]:
            self.requests.append(self.clock[0])
            if len(self.requests) > 30:
                raise Runaway
            self.clock[0] += 100.0
            return {"containerInstanceArns": [], "nextToken": f"page{len(self.requests)}"}

    def endless(name: str, outcome: str | None) -> tuple[Box, fixtures.Env, SubmissionRequest, list[float], Any]:
        box, env, request = rig(name, outcome)
        clock: list[float] = [0.0]
        requests: list[float] = []
        box.access = replace(box.access, ecs=EndlessEcs(box, clock, requests))
        return box, env, request, requests, mock.patch.object(layer_report, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    box, env, request, requests, fake_time = endless("endless_save", None)
    box.s3.entries = entries_of(json.loads((env.root / "after.json").read_text()))
    with fake_time:
        try:
            result = attempt(lambda: layer_report.save_closing_evidence(box.access, "silver", env.spec.run))
        except Runaway:
            result = ("runaway", None)
    checks["the host facts of a closing save stop at the 720 second deadline when every page names another page"] = (
        result[0] == "error" and "deadline" in str(result[1]) and len(requests) <= 9 and max(requests, default=0.0) <= 720.0
    )
    checks["a closing save that hit its deadline leaves no closing evidence"] = saved(box, env) is None
    box, env, request, requests, fake_time = endless("endless_failure", "failed")
    failure = JobFailed("silver attempt 1 ended failed (exit 1): stand-in")
    with fake_time:
        raised = job_step(box, env, request, failure)
    checks["a failed launch whose host facts never end: the same failure goes on within the short budget of the helper"] = (
        raised is failure and len(requests) <= 4
    )
    checks["a failed launch whose host facts never end: the failure carries a note that no evidence was saved"] = raised is failure and any(
        "closing evidence was not saved" in note for note in getattr(failure, "__notes__", [])
    )
    checks["a failed launch whose host facts never end: no closing evidence is saved"] = saved(box, env) is None
    for label, launch_outcome in (("a failed launch", "failed"), ("a launch that succeeded", None)):
        box, env, request = rig(f"disk_full_{launch_outcome}", launch_outcome)
        launch_failure = JobFailed("silver attempt 1 ended failed (exit 1): stand-in") if launch_outcome else None
        box.s3.entries = entries_of(json.loads((env.root / "before.json").read_text()))
        layer_report.save_before_listing(box.access, "silver", env.spec.run)  # kept by job_step, so only the closing write meets the full disk
        with mock.patch.object(layer_report, "write_private", mock.Mock(side_effect=OSError(28, "No space left on device"))):
            raised = job_step(box, env, request, launch_failure)
        if launch_outcome:
            checks[f"{label}: a full disk while writing the closing evidence keeps the failure and notes it"] = raised is launch_failure and any(
                "closing evidence was not saved" in note for note in getattr(launch_failure, "__notes__", [])
            )
        else:
            checks[f"{label}: a full disk while writing the closing evidence fails the step by name, not with a raw OSError"] = isinstance(
                raised, airflow_steps.LaunchRefused
            )
    doc = layer_report.save_closing_evidence.__doc__ or ""
    checks["save_closing_evidence documents that a retry that saves late takes the listing at retry time"] = "retry time" in " ".join(doc.split())
    return checks


def static_cases() -> dict[str, bool]:
    steps = (Path(airflow_steps.__file__)).read_text()
    return {
        "the pool slot job task is the one that takes the listing": "save_before_listing" in steps and "def preflight_step" in steps,
        "the report folder default is a writable container path, never the job scratch": str(layer_report.DEFAULT_DIRECTORY).startswith("/opt/airflow/")
        and "job_scratch" not in str(layer_report.DEFAULT_DIRECTORY),
    }


def group(name: str, function: Callable[..., dict[str, bool]], *arguments: Any) -> dict[str, bool]:
    try:
        return function(*arguments)
    except Exception as error:  # a crash is one failed check, not a lost report
        return {f"{name}: crashed with {type(error).__name__}: {str(error)[:200]}": False}


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="a new directory for the report")
    args = parser.parse_args()
    out = args.out.expanduser().absolute()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    work = Path(tempfile.mkdtemp(prefix="SYNTHETIC_layer_report_", dir=out))
    results: dict[str, dict[str, bool]] = {"static": static_cases()}
    try:
        for name, function in (
            ("good", good_cases),
            ("carried", carried_report_cases),
            ("end_record", end_record_cases),
            ("window", window_cases),
            ("later", later_job_cases),
            ("description", description_cases),
            ("bound_code", bound_code_cases),
            ("listing", listing_cases),
            ("cached", cached_cases),
            ("archive", archive_cases),
            ("host", host_cases),
            ("dependency", dependency_cases),
            ("wiring", wiring_cases),
            ("failed_launch", failed_launch_cases),
        ):
            results[name] = group(name, function, work)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    passed = all(all(checks.values()) for checks in results.values())
    (out / "report.json").write_text(json.dumps({"passed": passed, "results": results}, indent=2, sort_keys=True) + "\n")
    for name, checks in results.items():
        for check, ok in checks.items():
            sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
    total = sum(len(checks) for checks in results.values())
    sys.stdout.write(f"layer report E2E: {sum(ok for checks in results.values() for ok in checks.values())} of {total} checks passed\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
