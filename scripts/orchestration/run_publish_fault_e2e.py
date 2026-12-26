"""E2E of the stateless live publish fault verifier on stand-ins: the three read-only commands over each state that the operator's commands and other actors
can leave, and over every field of every input that the verifier parses.

    .venv/bin/python -m scripts.orchestration.run_publish_fault_e2e --out <NEW_DIRECTORY>

Nothing here touches AWS, Airflow or a host. The stand-in world (``World``) plays the gold publish of ``scripts/lakehouse/layer_run.py`` step by step in
simulated time: the publish lease object (the key, the document and the expiry rule of ``layer_run.publish_lease``), one run branch and one merge snapshot
for each table (``gold_publish.publish_candidates``), the commit that moves ``main`` and writes the ``publish_runs`` row and the committed recovery snapshot
(the form of ``gold_publish.committed_document``) and the lease release. A task that ECS stops (``scripts.orchestration.ecs_fake.FakeEcs``) stops the world's
job at that step and leaves the lease held, as a killed driver does.
The operator's commands are the only actors that change the world: each case runs the commands that ``plan`` printed (the two ``trigger_dag`` commands in this
process against a stand-in Airflow API over the world, the ``aws ecs stop-task`` command as a StopTask call on the stand-in ECS) and then the tool's ``check``
and ``verdict``. The tool reaches the world only through guarded stand-in clients that serve read calls and raise ``Mutation`` on any other call, and every
command is proven to leave the world exactly as it was (``fingerprint``) and to write no file but the one baseline.
The Iceberg metadata, manifest lists and manifests that the world writes into a fake bucket are real Avro and JSON, read by the tool's own readers. The fake
bucket is versioned as the project bucket is: every put adds a version stamped with the world's clock, which the version listing of the lease key and each
HeadObject answer show. Each snapshot keeps the time of its commit, a stopped task carries its stop time, a start's conf is kept with its run, a change of the
DAG's pause state adds an audit log row, and publish_runs takes one appended file per run whose run_id bounds name that run.
Every run ID, task ARN, bucket and cluster below is SYNTHETIC. The cases write ``cases.json`` into ``--out``."""

from __future__ import annotations

import argparse
import ast
import base64
import contextlib
import copy
import email.message
import email.utils
import hashlib
import importlib.util
import io
import json
import math
import os
import re
import shlex
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple
from unittest import mock

import fastavro
from botocore.exceptions import ClientError
from botocore.response import StreamingBody

from orchestration.ecs_adapter import EcsAdapter, FamilyNames
from scripts.lakehouse import publish_fault_test as pf
from scripts.orchestration import airflow_api, ecs_fake, trigger_dag
from scripts.orchestration.airflow_api import AirflowApi, AirflowApiError
from scripts.orchestration.ecs_fake import CLUSTER, REGION, FakeEcs
from scripts.process import CompletedProcess

BUCKET = "synthetic-bucket"
ACCOUNT = "111111111111"
FAMILY = "hai_job_gold_host_dev"
TABLES = ("dim_a", "dim_b", "fct_c", "bridge_d")
RUNS_TABLE = "publish_runs"
X, Y, SILVER = "gold_0a1b2c3d", "gold_1b2c3d4e", "silver_2c3d4e5f"
OTHER = "gold_3d4e5f60"
BASE_RUN = "gold_4e5f6071"  # the publish that the world holds before any run starts
START = 1_800_000_000.0
STEP_SECONDS = 30.0  # simulated seconds that one step of the world's job takes
DEADLINE = 21600  # the gold job's deadline: ecs_broker_jobs.json
GRACE = 60 + 120  # layer_run.STEP_GRACE_SECONDS + LEASE_STOP_MARGIN_SECONDS
LEASE_KEY = "lakehouse/publish_locks/gold.json"
DEPLOYMENT = pf.Deployment("stand-in-profile", REGION, BUCKET, "gold", TABLES, RUNS_TABLE, FamilyNames.deployment("hai", "dev"))
ECS_READS = frozenset({"list_tasks", "describe_tasks"})
S3_READS = frozenset({"get_object", "head_object", "list_object_versions"})
API_READS = frozenset({"dag", "runs", "events", "newest_event_id", "window_start", "clock_readings"})
EVENT_BASE = 1_000  # the audit log of Airflow holds this many rows before the test: the stand-in numbers its own rows after them
TRAIL_READS = frozenset({"lookup_events"})
STS_READS = frozenset({"get_caller_identity"})
OPERATOR = f"arn:aws:sts::{ACCOUNT}:assumed-role/operator-role/operator"  # the identity of the project profile: the operator who runs the stop
OTHER_CALLER = f"arn:aws:sts::{ACCOUNT}:assumed-role/other-role/someone"
POINTS = ("lease_held", "first_branch", "last_branch", "backup_written")
BASE_LEASE_TOKEN = "b" * 32  # the token that the publish of BASE_RUN left in the released lease
OTHER_TOKEN = "publish_fault_test:" + "0" * 32  # the token of an earlier test run
MAIN = "main"


def meta_name(table: str, version: int) -> str:
    return f"{version:05d}-{uuid.uuid5(uuid.NAMESPACE_DNS, table)}.metadata.json"


def table_uuid(table: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, table))


WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_TRUNC
FILE_EVENTS = frozenset({"os.mkdir", "os.rename", "os.remove", "os.rmdir", "os.chmod", "os.truncate", "shutil.copyfile", "shutil.move", "shutil.rmtree"})
AUDITING: list[list[str]] = []  # the bench that is running a command of the tool collects every file it opened for writing, created, renamed or removed


def baseline_only(bench: Bench) -> bool:
    """Whether every file that the tool's commands opened for writing, created, renamed or removed is the bench's baseline, once. The create names the
    baseline relative to its folder's descriptor, so the audit event holds its name alone, and the folder holds the baseline alone."""
    return [Path(item).name for item in bench.written] == [bench.baseline.name] and [path.name for path in bench.baseline.parent.iterdir()] == [
        bench.baseline.name
    ]


def audit(event: str, arguments: tuple[Any, ...]) -> None:
    if not AUDITING:
        return
    if event == "open" and isinstance(arguments[0], str | Path) and isinstance(arguments[2], int) and arguments[2] & WRITE_FLAGS:
        AUDITING[-1].append(str(arguments[0]))
    elif event in FILE_EVENTS:
        AUDITING[-1] += [str(item) for item in arguments[:2] if isinstance(item, str | Path)]


sys.addaudithook(audit)


class Untouched(AssertionError):
    """A port was called that the case said must stay unused."""


LIST_SCHEMA = {
    "type": "record",
    "name": "manifest_file",
    "fields": [
        {"name": "manifest_path", "type": "string"},
        {"name": "manifest_length", "type": "long"},
        {"name": "partition_spec_id", "type": "int"},
        {"name": "content", "type": "int"},
        {"name": "sequence_number", "type": "long"},
        {"name": "min_sequence_number", "type": "long"},
        {"name": "added_snapshot_id", "type": "long"},
        {"name": "added_data_files_count", "type": "int"},
        {"name": "existing_data_files_count", "type": "int"},
        {"name": "deleted_data_files_count", "type": "int"},
        {"name": "added_rows_count", "type": "long"},
        {"name": "existing_rows_count", "type": "long"},
        {"name": "deleted_rows_count", "type": "long"},
        {
            "name": "partitions",
            "type": ["null", {"type": "array", "items": {"type": "record", "name": "field_summary", "fields": [{"name": "contains_null", "type": "boolean"}]}}],
        },
    ],
}
BOUND = {"type": "record", "name": "k126_v127", "fields": [{"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}
ENTRY_SCHEMA = {
    "type": "record",
    "name": "manifest_entry",
    "fields": [
        {"name": "status", "type": "int"},
        {"name": "snapshot_id", "type": ["null", "long"]},
        {"name": "sequence_number", "type": ["null", "long"]},
        {"name": "file_sequence_number", "type": ["null", "long"]},
        {
            "name": "data_file",
            "type": {
                "type": "record",
                "name": "data_file",
                "fields": [
                    {"name": "content", "type": "int"},
                    {"name": "file_path", "type": "string"},
                    {"name": "file_format", "type": "string"},
                    {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}},
                    {"name": "record_count", "type": "long"},
                    {"name": "file_size_in_bytes", "type": "long"},
                    {"name": "lower_bounds", "type": ["null", {"type": "array", "items": BOUND}]},
                    {"name": "upper_bounds", "type": ["null", {"type": "array", "items": "k126_v127"}]},
                ],
            },
        },
    ],
}


def avro_bytes(schema: dict[str, Any], records: list[dict[str, Any]]) -> bytes:
    """One Avro container file, as the manifest lists and manifests of the world."""
    out = io.BytesIO()
    fastavro.writer(out, fastavro.parse_schema(schema), records)
    return out.getvalue()


def utc(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, UTC)


class FakeBucket:
    """The S3 calls the tool makes: get (of the current or a named version), head and the version listing of a versioned bucket. Every put adds a version
    stamped with the world's clock (``history``, oldest first); ``delete`` adds a delete marker. Every read is logged so a case can prove which keys the
    tool read. A case that pops ``objects`` directly removes an object without a trace, as no S3 call can."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.reads: list[str] = []
        self.on_head: Callable[[str], None] | None = None  # a case's record of each existence read
        self.head_answers: dict[str, dict[str, Any]] = {}  # a case's answer to the HeadObject call of a key, whether an object holds it or not
        self.clock: Callable[[], float] = lambda: START
        self.skew: Callable[[str], float] = lambda key: 0.0  # seconds that the clock that stamps this key's versions runs ahead of ``clock``
        self.history: dict[str, list[tuple[str, float, bytes | None]]] = {}  # key -> (version ID, modified, body, or None for a delete marker)
        self.made = 0

    @staticmethod
    def s3_utc(seconds: float) -> datetime:
        """S3 LastModified is reported in whole seconds (truncated)."""
        return utc(float(math.floor(seconds)))

    def put(self, key: str, body: bytes | str | dict[str, Any]) -> None:
        data = json.dumps(body).encode() if isinstance(body, dict) else body.encode() if isinstance(body, str) else body
        self.objects[key] = data
        self.made += 1
        self.history.setdefault(key, []).append((f"version{self.made:07d}", self.clock() + self.skew(key), data))

    def set_fixture(self, key: str, body: bytes | str | dict[str, Any]) -> None:
        """Replace an existing fixture object in place without adding an S3 version."""
        data = json.dumps(body).encode() if isinstance(body, dict) else body.encode() if isinstance(body, str) else body
        self.objects[key] = data
        rows = self.history.get(key)
        if rows:
            version, modified, _ = rows[-1]
            rows[-1] = (version, modified, data)
        else:
            self.made += 1
            self.history[key] = [(f"version{self.made:07d}", self.clock() + self.skew(key), data)]

    def delete(self, key: str) -> None:
        self.objects.pop(key, None)
        self.made += 1
        self.history.setdefault(key, []).append((f"version{self.made:07d}", self.clock() + self.skew(key), None))

    def current(self, key: str) -> tuple[str, float]:
        """The version ID and the modification time of the object as it is now (an object set without a put reads as made now)."""
        found = self.history.get(key) or []
        if found and found[-1][2] is not None and found[-1][2] == self.objects.get(key):
            return found[-1][0], found[-1][1]
        return "null", self.clock() + self.skew(key)

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        key = arguments["Key"]
        self.reads.append(key)
        version = arguments.get("VersionId")
        if version is not None:
            found = next((item for item in self.history.get(key, []) if item[0] == version), None)
            if found is None or found[2] is None:
                raise ClientError({"Error": {"Code": "NoSuchVersion", "Message": "stand-in"}}, "GetObject")
            return {"Body": io.BytesIO(found[2]), "VersionId": version, "ContentLength": len(found[2]), "LastModified": self.s3_utc(found[1])}
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "stand-in"}}, "GetObject")
        version, modified = self.current(key)
        return {"Body": io.BytesIO(self.objects[key]), "VersionId": version, "ContentLength": len(self.objects[key]), "LastModified": self.s3_utc(modified)}

    def head_object(self, **arguments: Any) -> dict[str, Any]:
        if self.on_head is not None:
            self.on_head(arguments["Key"])
        key = arguments["Key"]
        if key in self.head_answers:
            return self.head_answers[key]
        if key not in self.objects:
            raise ClientError({"Error": {"Code": "404", "Message": "stand-in"}}, "HeadObject")
        version, modified = self.current(key)
        return {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "AcceptRanges": "bytes",
            "LastModified": self.s3_utc(modified),
            "ContentLength": len(self.objects[key]),
            "ETag": '"' + hashlib.md5(self.objects[key], usedforsecurity=False).hexdigest() + '"',
            "VersionId": version,
            "ContentType": "binary/octet-stream",
            "ServerSideEncryption": "AES256",
            "Metadata": {},
        }

    def list_object_versions(self, **arguments: Any) -> dict[str, Any]:
        """The versions and delete markers of the keys under the prefix, each key's newest first, in pages of ``MaxKeys`` entries."""
        prefix = arguments["Prefix"]
        rows = [
            (key, version, modified, body is None, position == len(items) - 1)
            for key in sorted(key for key in self.history if key.startswith(prefix))
            for items in [self.history[key]]
            for position, (version, modified, body) in reversed(list(enumerate(items)))
        ]
        marker = (arguments.get("KeyMarker"), arguments.get("VersionIdMarker"))
        if marker[0]:
            rows = rows[next(index for index, row in enumerate(rows) if row[:2] == marker) + 1 :]
        size = int(arguments.get("MaxKeys", 1000))
        page, rest = rows[:size], rows[size:]
        reply: dict[str, Any] = {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "IsTruncated": bool(rest),
            "KeyMarker": marker[0] or "",
            "VersionIdMarker": marker[1] or "",
            "Name": BUCKET,
            "Prefix": prefix,
            "MaxKeys": size,
            "EncodingType": "url",
        }
        versions = [
            {
                "ETag": '"stand-in"',
                "Size": len(self.history[key][[item[0] for item in self.history[key]].index(version)][2] or b""),
                "StorageClass": "STANDARD",
                "Key": key,
                "VersionId": version,
                "IsLatest": latest,
                "LastModified": self.s3_utc(modified),
            }
            for key, version, modified, deleted, latest in page
            if not deleted
        ]
        markers = [
            {"Key": key, "VersionId": version, "IsLatest": latest, "LastModified": self.s3_utc(modified)}
            for key, version, modified, deleted, latest in page
            if deleted
        ]
        if versions:
            reply["Versions"] = versions
        if markers:
            reply["DeleteMarkers"] = markers
        if rest:
            reply["NextKeyMarker"], reply["NextVersionIdMarker"] = page[-1][0], page[-1][1]
        return reply


@dataclass
class Snapshot:
    snapshot_id: int
    parent: int | None
    files: int
    records: int
    claimed: int = 0  # data files that the summary claims beyond the files the manifest lists
    claimed_records: int = 0  # rows that the summary claims beyond the rows the manifests count
    stamp: float = 0.0  # when the commit that made it happened (its timestamp-ms)
    run: str = ""  # publish_runs only: the run whose row the snapshot's own data file holds


@dataclass
class Table:
    """One Iceberg table of the world: its snapshots, its refs and the data files that exist for it."""

    name: str
    snapshots: list[Snapshot] = field(default_factory=list)
    refs: dict[str, int] = field(default_factory=dict)
    deleted: list[str] = field(default_factory=list)  # keys, relative to the table folder, that every manifest lists as a DELETED entry and no object holds
    version: int = 0
    pointer: int = 0  # the metadata file the catalog names as current: the last one that a commit wrote
    log: list[str] = field(default_factory=list)
    catalog_copy: dict[str, Any] = field(default_factory=dict)

    @property
    def append(self) -> bool:
        """publish_runs takes one appended file for each run's row (a MERGE that inserts only): every snapshot keeps the files of its parents."""
        return self.name == RUNS_TABLE


@dataclass
class Job:
    run: str
    arn: str
    started: float
    step: int = 0
    state: str = "running"  # running, stopped or done
    token: str = ""
    expires: float = 0.0


class FakeTrail:
    """CloudTrail's management event history: every StopTask call that reached the stand-in ECS, as LookupEvents answers it (the EventName lookup
    attribute, a time window and pages of ``MaxResults``). Each event carries its CloudTrail record as a JSON text, stamped to the second."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def add(self, when: float, caller: str, arguments: dict[str, Any], error: str | None = None, task: dict[str, Any] | None = None) -> None:
        """One StopTask call. ``task`` is the task that ECS answered with (StopTask returns the stopped task), which the record keeps as its response."""
        number = len(self.events) + 1
        stamp = utc(float(int(when)))
        record: dict[str, Any] = {
            "eventVersion": "1.11",
            "userIdentity": {"type": "AssumedRole", "arn": caller, "accountId": ACCOUNT},
            "eventTime": stamp.isoformat().replace("+00:00", "Z"),
            "eventSource": "ecs.amazonaws.com",
            "eventName": "StopTask",
            "awsRegion": REGION,
            "sourceIPAddress": "192.0.2.10",
            "userAgent": "aws-cli/2 stand-in",
            "requestParameters": {key: arguments[key] for key in ("cluster", "task", "reason") if key in arguments},
            "responseElements": None if error is not None or task is None else {"task": answered(task)},
            "requestID": f"request-{number}",
            "eventID": f"event-{number}",
            "readOnly": False,
            "eventType": "AwsApiCall",
            "managementEvent": True,
            "recipientAccountId": ACCOUNT,
            "eventCategory": "Management",
        }
        if error is not None:
            record |= {"errorCode": error, "errorMessage": "stand-in"}
        self.events.append(
            {
                "EventId": f"event-{number}",
                "EventName": "StopTask",
                "ReadOnly": "false",
                "AccessKeyId": "ASIASTANDIN",
                "EventTime": stamp,
                "EventSource": "ecs.amazonaws.com",
                "Username": caller.rsplit("/", 1)[-1],
                "Resources": [],
                "CloudTrailEvent": json.dumps(record),
            }
        )

    def lookup_events(self, **arguments: Any) -> dict[str, Any]:
        wanted = {item["AttributeKey"]: item["AttributeValue"] for item in arguments.get("LookupAttributes", [])}
        start, end = arguments.get("StartTime"), arguments.get("EndTime")
        found = [
            event
            for event in reversed(self.events)  # newest first, as CloudTrail lists them
            if all(event.get(key) == value for key, value in wanted.items())
            and (start is None or event["EventTime"] >= start)
            and (end is None or event["EventTime"] <= end)
        ]
        first = int(arguments.get("NextToken") or 0)
        size = int(arguments.get("MaxResults", 50))
        reply: dict[str, Any] = {"Events": [dict(event) for event in found[first : first + size]], "ResponseMetadata": {"HTTPStatusCode": 200}}
        if first + size < len(found):
            reply["NextToken"] = str(first + size)
        return reply


def answered(task: dict[str, Any]) -> dict[str, Any]:
    """The task as a StopTask answer that CloudTrail keeps (times as texts): the members of the ECS Task shape that the stand-in holds."""
    kept = ("taskArn", "taskDefinitionArn", "startedBy", "overrides", "lastStatus", "desiredStatus", "containers")
    found: dict[str, Any] = json.loads(json.dumps({name: task[name] for name in kept if name in task}, default=str))
    return found


class FakeSts:
    """The caller identity of the project profile."""

    def get_caller_identity(self, **_: Any) -> dict[str, Any]:
        return {"UserId": "AROASTANDIN:operator", "Account": ACCOUNT, "Arn": OPERATOR, "ResponseMetadata": {"HTTPStatusCode": 200}}


class FaultEcs(FakeEcs):
    """``FakeEcs`` whose task that StopTask stopped shows the request's reason exactly in ``stoppedReason``, as ECS does. ``hidden`` names the fields that every
    description of such a task leaves out once a stop of it was asked."""

    def __init__(self) -> None:
        super().__init__()
        self.hidden: set[str] = set()
        self.record: Callable[[dict[str, Any]], None] | None = None  # CloudTrail's record of each StopTask call

    def stop_task(self, **arguments: Any) -> dict[str, Any]:
        task = self.tasks.get(arguments["task"])
        if task is not None and task["lastStatus"] != "STOPPED":
            task.setdefault("asked", arguments.get("reason", ""))
        if self.record is not None:
            self.record(arguments)
        return super().stop_task(**arguments)

    def describe_tasks(self, **arguments: Any) -> dict[str, Any]:
        reply = super().describe_tasks(**arguments)
        reply["tasks"] = [
            {key: value for key, value in task.items() if key != "asked" and ("asked" not in task or key not in self.hidden)}
            for task in reply.get("tasks") or []
        ]
        return reply

    def _finish(self, task: dict[str, Any], exits: Any, reason: str, code: str = "EssentialContainerExited") -> None:
        super()._finish(task, exits, task.get("asked", reason) if code == "UserInitiated" else reason, code)
        if self.clock is not None:
            task["stoppingAt"] = task["stoppedAt"] = task["executionStoppedAt"] = utc(self.clock())


class World:
    """The gold publish of one or two runs, in simulated time, over a fake bucket and a fake ECS."""

    def __init__(self) -> None:
        self.now = START
        self.s3_skew = 0.0  # seconds that S3's object clock runs ahead of the world's
        self.lease_skew = 0.0  # additional seconds on the lease key (for cases that offset only the lease against the world)
        self.job_skew = 0.0  # seconds that the job's clock (snapshot timestamp-ms) runs ahead of the world's
        self.bucket = FakeBucket()
        self.bucket.clock = lambda: self.now
        self.bucket.skew = lambda key: self.s3_skew + (self.lease_skew if key == LEASE_KEY else 0.0)
        self.trail = FakeTrail()
        self.caller = OPERATOR  # who calls StopTask: the operator, unless a case names another caller
        self.ecs = FaultEcs()
        self.ecs.hold = True
        self.ecs.clock = lambda: self.now + self.s3_skew + self.lease_skew
        self.ecs.call_hook = self._ecs_call
        self.ecs.record = lambda arguments: self.trail.add(
            self.now + self.s3_skew + self.lease_skew, self.caller, arguments, task=self.ecs.tasks.get(arguments["task"])
        )
        self.tables = {name: Table(name) for name in (*TABLES, RUNS_TABLE)}
        self.jobs: dict[str, Job] = {}
        self.counter = 100
        self.starts: list[str] = []
        self.notes: dict[str, str] = {}  # run -> the note that its start stored on the Airflow run (a marker, or none)
        self.dag_active = True  # whether the gold DAG reads active
        self.skew = 0.0  # seconds that the Airflow server's clock runs ahead of the world's clock (negative: behind): its audit rows are stamped with it
        self.aws_skew = 0.0  # seconds that the clock of the AWS services runs ahead of the world's clock: the Date header of each AWS reply holds it
        self.local = 0.0  # seconds that this machine's wall clock (the verifier's, the launcher's) runs ahead of the world's clock
        self.extra_runs: dict[str, tuple[str, str | None]] = {}  # runs of the DAG that no job backs: run -> (state, note)
        self.run_updated: dict[str, float] = {}  # run -> the Airflow server's time (epoch) of its insert or last update: a run with none is always listed
        self.confs: dict[str, dict[str, Any]] = {}  # run -> the conf that its start submitted
        self.events: list[dict[str, Any]] = []  # the audit log rows of Airflow that record a change of a pause state
        self.queued: dict[str, str] = {}  # runs that a trigger created while the DAG read paused: run -> note; they start when the DAG resumes
        self.later: list[tuple[float, Callable[[], object]]] = []  # what happens at a later time of the world
        self.ledger: dict[str, dict[str, int]] = {}
        self.load_wrap: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None  # a case's change to the catalog's answer for one table
        self.sets: dict[str, dict[str, int]] = {}
        self.plant: set[str] = set()
        self.on_stop: Callable[[], None] | None = None
        self.on_start: Callable[[Job], object] | None = None  # a case's change to a job that has just started
        self.after_step: Callable[[Job], None] | None = None  # a case's change to a job after each of its steps
        for table in self.tables.values():
            self.snapshot(table, files=1, records=1 if table.name == RUNS_TABLE else 10, main=True).run = BASE_RUN
        self.ledger[BASE_RUN] = {name: self.tables[name].refs[MAIN] for name in TABLES}
        self.bucket.put(LEASE_KEY, {"token": BASE_LEASE_TOKEN, "expires_at": 0, "released": True})
        self.write_all()
        self.now -= 600
        self.set_paused(False)  # the operator's activation, ten minutes before the plan
        self.now += 600

    def set_paused(self, paused: bool, event: str = "patch_dag", dag: str | None = pf.DAG) -> None:
        """A change of the DAG's pause state through the Airflow API, as its audit log records it (a ``patch_dags`` row names no DAG)."""
        self.dag_active = not paused
        extra = json.dumps({"is_paused": paused, "method": "PATCH"})
        when = utc(self.now + self.skew).isoformat().replace("+00:00", "Z")
        self.events.append({"event_log_id": EVENT_BASE + len(self.events) + 1, "when": when, "event": event, "dag_id": dag, "extra": extra})

    # -- the clock and the steps
    def sleep(self, seconds: float) -> None:
        """Simulated time passes in steps; each step lets every running job do one piece of its publish."""
        remaining = seconds
        while remaining > 0:
            slice_ = min(remaining, STEP_SECONDS)
            self.now += slice_
            remaining -= slice_
            for item in [item for item in self.later if item[0] <= self.now]:
                self.later.remove(item)
                item[1]()
            for job in list(self.jobs.values()):
                self.freeze_if_stopped(job)
                if job.state == "running":
                    self.advance(job)
                    if self.after_step is not None:
                        self.after_step(job)

    @property
    def stop_calls(self) -> list[str]:
        """The run of each task that StopTask was called for."""
        by_arn = {job.arn: job.run for job in self.jobs.values()}
        return [by_arn[arguments["task"]] for operation, arguments in self.ecs.calls if operation == "stop_task"]

    def freeze_if_stopped(self, job: Job) -> None:
        task = self.ecs.tasks.get(job.arn)
        if job.state == "running" and task is not None and task["lastStatus"] == "STOPPED":
            job.state = "stopped"

    def _ecs_call(self, operation: str) -> None:
        if operation == "stop_task" and self.on_stop is not None:
            hook, self.on_stop = self.on_stop, None
            hook()

    def resume(self) -> None:
        """The DAG reads active again (an unpause that the audit log records): every run that was queued while it was paused starts."""
        self.set_paused(False)
        for run, note in list(self.queued.items()):
            self.start(run)
            self.notes[run] = note
        self.queued.clear()

    def lease(self) -> dict[str, Any] | None:
        raw = self.bucket.objects.get(LEASE_KEY)
        return None if raw is None else json.loads(raw)

    def write_lease(self, job: Job, *, released: bool = False) -> None:
        document = (
            {"token": job.token, "expires_at": 0, "released": True}
            if released
            else {
                "run_id": job.run,
                "layer": "gold",
                "namespace": "gold",
                "token": job.token,
                "expires_at": job.expires,
                "expires_utc": datetime.fromtimestamp(job.expires, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        )
        self.bucket.put(LEASE_KEY, document)

    def advance(self, job: Job) -> None:
        """One step of a publish: wait for the lease, take it, branch each table, back up, commit with the recovery snapshot, release."""
        sequence = ["lease", *[f"branch:{name}" for name in TABLES], "reconcile", "backup", "commit", "release", "end"]
        step = sequence[job.step]
        first = TABLES[0]
        rerun = job.run == Y
        if step == "commit" and "stall_rerun" in self.plant and rerun:
            return  # the rerun never reaches its commit
        if step == "lease":
            held = self.lease()
            if held is not None and held.get("expires_at", 0) > self.now and held.get("token") != job.token:
                return
            job.token = hashlib.sha256(job.run.encode()).hexdigest()[:32]
            job.expires = max(job.started + DEADLINE + GRACE, self.now + 3600)  # a rerun that started late has its deadline hours ahead
            self.write_lease(job)
        elif step.startswith("branch:"):
            table = self.tables[step.split(":")[1]]
            branch = f"publish_{job.run}"
            added = 1 + (1 if "extra_snapshot" in self.plant and rerun and table.name == first else 0)
            table.refs[branch] = table.refs[MAIN]
            reuse = ("reuse_x" in self.plant or "reuse_x_kept" in self.plant) and rerun and table.name == first
            reused = table.refs.get(f"publish_{X}") if reuse else None
            if reused is not None:  # the rerun publishes the snapshot of the interrupted run as its own (and drops that run's branch unless it is kept)
                table.refs[branch] = reused
                if "reuse_x_kept" not in self.plant:
                    del table.refs[f"publish_{X}"]
                added = 0
            for _ in range(added):
                files = 2 if "two_files" in self.plant and rerun and table.name == first else 1
                snapshot = self.snapshot(table, files=files, records=10, parent=table.refs[branch])
                if "count_mismatch" in self.plant and rerun and table.name == first:
                    snapshot.claimed = 1
                if "records_mismatch" in self.plant and rerun and table.name == first:
                    snapshot.claimed_records = 1
                table.refs[branch] = snapshot.snapshot_id
            if "branch_snapshot" in self.plant and rerun and table.name == first:
                table.refs["scratch"] = self.snapshot(table, files=1, records=10, parent=table.refs[MAIN]).snapshot_id  # a snapshot on a branch of no test
            if "deleted_entry" in self.plant and rerun and table.name == first:
                table.deleted.append("data/compacted-0.parquet")  # a data file that a compaction removed: its manifest entry is DELETED
            self.write(table)
        elif step == "backup":
            self.bucket.put(f"lakehouse/catalog_backups/catalog_backup_{job.run}.json", self.backup_document(job.run))
        elif step == "commit":
            self.commit(job)
            if "missing_file" in self.plant and rerun:
                main = self.tables[first].refs[MAIN]
                self.bucket.objects.pop(f"lakehouse/gold/{first}/data/s{main}-0.parquet")
        elif step == "release":
            if "bare_release" in self.plant and rerun:
                self.bucket.put(LEASE_KEY, {"released": True})
            elif "keep_lease" not in self.plant or not rerun:
                self.write_lease(job, released=True)
        elif step == "end":
            job.state = "done"
            if job.arn in self.ecs.tasks:
                self.ecs.finish(job.arn)
            return
        job.step += 1

    def commit(self, job: Job) -> None:
        """Move main of every table to the run's branch and add the publish_runs row. A planted second publish adds a second row."""
        branch = f"publish_{job.run}"
        for name in TABLES:
            table = self.tables[name]
            table.refs[MAIN] = table.refs.pop(branch)
            self.write(table)
        runs = self.tables[RUNS_TABLE]
        rows = 2 if "double_publish" in self.plant and job.run == Y else 1
        for _ in range(rows):
            step = 3 if "double_rows" in self.plant and job.run == Y else 1
            snapshot = self.snapshot(runs, files=1, records=runs.snapshots[-1].records + step, parent=runs.refs[MAIN])
            snapshot.run = X if "row_names_x" in self.plant and job.run == Y else job.run
            runs.refs[MAIN] = snapshot.snapshot_id
        self.write(runs)
        heads = {name: self.tables[name].refs[MAIN] for name in TABLES}
        self.sets[job.run] = heads
        self.ledger[job.run] = {**heads, TABLES[0]: heads[TABLES[0]] + 1000} if "ledger_wrong" in self.plant and job.run == Y else dict(heads)
        if "ledger_names_x" in self.plant and job.run == Y:
            self.ledger[X] = dict(heads)
        self.bucket.put(f"lakehouse/catalog_backups/catalog_committed_{job.run}.json", self.committed_document(job, heads))

    def backup_document(self, run: str) -> dict[str, Any]:
        """The catalog backup that ``gold_publish.catalog_backup`` writes before the commit: each table's metadata file, refs and snapshots."""
        tables = {
            name: {
                "metadata_file": self.entry(name, 0)["metadata_file"],
                "refs": dict(sorted(table.refs.items())),
                "snapshots": sorted([item.snapshot_id, item.parent, "append"] for item in table.snapshots),
            }
            for name, table in sorted(self.tables.items())
        }
        return {"schema": 1, "run_id": run, "namespace": "gold", "tables": tables}

    def entry(self, name: str, main: int) -> dict[str, Any]:
        return {"metadata_file": f"s3://{BUCKET}/lakehouse/gold/{name}/metadata/{meta_name(name, self.tables[name].pointer)}", "main_snapshot_id": main}

    def committed_document(self, job: Job, heads: dict[str, int]) -> dict[str, Any]:
        """The post-commit recovery snapshot as ``gold_publish.committed_document`` writes it; a planted fault changes one field of the rerun's."""
        runs = self.tables[RUNS_TABLE]
        document: dict[str, Any] = {
            "schema": 2,
            "kind": "committed",
            "run_id": job.run,
            "namespace": "gold",
            "mode": "real",
            "runs_table": RUNS_TABLE,
            "snapshot_set": dict(sorted(heads.items())),
            "publish_run": {
                "sealed_sha256": "e" * 64,
                "export_manifest_sha256": "f" * 64,
                "backup_sha256": hashlib.sha256(self.bucket.objects[f"lakehouse/catalog_backups/catalog_backup_{job.run}.json"]).hexdigest(),
            },
            "tables": {
                **{name: self.entry(name, main) for name, main in sorted(heads.items())},
                RUNS_TABLE: self.entry(RUNS_TABLE, runs.refs[MAIN]) | {"runs": self.ledger},
            },
        }
        if job.run == Y:
            document |= self.committed_plants()
            first = TABLES[0]
            if "committed_old_head" in self.plant:  # consistent with itself, and holds the head that the table had before the rerun
                old = self.tables[first].snapshots[0].snapshot_id
                document["snapshot_set"] = {**document["snapshot_set"], first: old}
                document["tables"][first] = {**document["tables"][first], "main_snapshot_id": old}
            if "committed_missing_metadata" in self.plant:
                document["tables"][first] = {
                    **document["tables"][first],
                    "metadata_file": f"s3://{BUCKET}/lakehouse/gold/{first}/metadata/{meta_name(first, 99)}",
                }
            if "committed_tables_list" in self.plant:
                document["tables"] = [first]
            if "committed_older_metadata" in self.plant:  # an existing file of the same table that holds an older head than the snapshot claims
                document["tables"][first] = {
                    **document["tables"][first],
                    "metadata_file": f"s3://{BUCKET}/lakehouse/gold/{first}/metadata/{meta_name(first, 0)}",
                }
            if "committed_other_table_metadata" in self.plant:  # the current file of another table
                other = TABLES[1]
                document["tables"][first] = {
                    **document["tables"][first],
                    "metadata_file": f"s3://{BUCKET}/lakehouse/gold/{other}/metadata/{meta_name(other, self.tables[other].pointer)}",
                }
            if "committed_digest" in self.plant:
                document["publish_run"] = {**document["publish_run"], "backup_sha256": "not-a-digest"}
        return document

    def committed_plants(self) -> dict[str, Any]:
        """The fields that a planted fault changes in the recovery snapshot of the rerun."""
        changes: dict[str, Any] = {}
        if "committed_schema_99" in self.plant:
            changes["schema"] = 99
        if "committed_precommit" in self.plant:
            changes["kind"] = "precommit"
        if "committed_other_run" in self.plant:
            changes["run_id"] = OTHER
        if "committed_foreign_namespace" in self.plant:
            changes["namespace"] = "Not A Namespace"
        return changes

    # -- the tables
    def snapshot(self, table: Table, *, files: int, records: int, parent: int | None = None, main: bool = False) -> Snapshot:
        self.counter += 1
        snapshot = Snapshot(self.counter, parent, files, records, stamp=self.now + self.job_skew)
        table.snapshots.append(snapshot)
        if main:
            table.refs[MAIN] = snapshot.snapshot_id
        return snapshot

    def ref_id(self, table: Table, snapshot_id: int) -> int | str:
        """A planted fault writes the ref ids of the first table as texts from the commit of the rerun on."""
        return str(snapshot_id) if "text_ids" in self.plant and table.name == TABLES[0] and table.version >= 3 else snapshot_id

    def total_records(self, table: Table, snapshot: Snapshot) -> str:
        """A planted fault writes a row count that is no number into the publish_runs snapshot that the commit of the rerun made."""
        many = "records_text" in self.plant and table.name == RUNS_TABLE and table.version >= 1 and snapshot is table.snapshots[-1]
        return "many" if many else str(snapshot.records + snapshot.claimed_records)

    def write_all(self) -> None:
        for table in self.tables.values():
            self.write(table)

    def lineage(self, table: Table, snapshot: Snapshot) -> list[Snapshot]:
        """The snapshot and its ancestors, newest first."""
        by_id = {item.snapshot_id: item for item in table.snapshots}
        found = [snapshot]
        while found[-1].parent is not None and found[-1].parent in by_id:
            found.append(by_id[found[-1].parent])
        return found

    def own_records(self, table: Table, snapshot: Snapshot) -> int:
        """The rows of the snapshot's own data files: all of its rows, or for an appended table the rows it added to its parent's."""
        if not table.append or snapshot.parent is None:
            return snapshot.records
        parent = next(item for item in table.snapshots if item.snapshot_id == snapshot.parent)
        return snapshot.records - parent.records

    def write(self, table: Table) -> None:
        """Write the next Iceberg metadata file of the table, its data file objects (once each), its manifests and its manifest lists. A snapshot's manifest
        lists its own data files; its manifest list names its own manifest, and for an appended table those of its ancestors too."""
        base = f"lakehouse/gold/{table.name}"
        if table.version:
            table.log.append(f"s3://{BUCKET}/{base}/metadata/{meta_name(table.name, table.version - 1)}")
        columns = [("run_id", "string"), ("snapshot_set", "string")] if table.append else [("k", "long")]
        document = {
            "format-version": 2,
            "table-uuid": table_uuid(table.name),
            "location": f"s3://{BUCKET}/{base}",
            "last-sequence-number": len(table.snapshots),
            "last-updated-ms": int((self.now + self.job_skew) * 1000),
            "last-column-id": len(columns),
            "schemas": [
                {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [{"id": index, "name": name, "required": False, "type": kind} for index, (name, kind) in enumerate(columns, 1)],
                }
            ],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
            "properties": {"write.format.default": "parquet"},
            "current-snapshot-id": table.refs.get(MAIN),
            "refs": {name: {"snapshot-id": self.ref_id(table, snapshot_id), "type": "branch"} for name, snapshot_id in table.refs.items()},
            "snapshots": [
                {
                    "snapshot-id": snapshot.snapshot_id,
                    **({"parent-snapshot-id": snapshot.parent} if snapshot.parent is not None else {}),
                    "sequence-number": position,
                    "timestamp-ms": int(snapshot.stamp * 1000),
                    "manifest-list": f"s3://{BUCKET}/{base}/metadata/snap-{snapshot.snapshot_id}-1.avro",
                    "summary": {
                        "operation": "append",
                        "added-data-files": str(snapshot.files),
                        "total-data-files": str(
                            sum(item.files for item in self.lineage(table, snapshot)) if table.append else snapshot.files + snapshot.claimed
                        ),
                        "total-records": self.total_records(table, snapshot),
                        **({"deleted-data-files": str(len(table.deleted))} if table.deleted else {}),
                    },
                    "schema-id": 0,
                }
                for position, snapshot in enumerate(table.snapshots, 1)
            ],
            "snapshot-log": [{"timestamp-ms": int(snapshot.stamp * 1000), "snapshot-id": snapshot.snapshot_id} for snapshot in table.snapshots],
            "metadata-log": [{"timestamp-ms": 1, "metadata-file": item} for item in table.log],
        }
        self.bucket.put(f"{base}/metadata/{meta_name(table.name, table.version)}", document)
        table.catalog_copy = json.loads(json.dumps(document))  # the catalog holds its own copy of the metadata that the commit registered
        table.pointer = table.version
        listed: dict[int, dict[str, Any]] = {}
        for position, snapshot in enumerate(table.snapshots, 1):
            manifest = f"{base}/metadata/{snapshot.snapshot_id}-m0.avro"
            names = [f"{base}/data/s{snapshot.snapshot_id}-{index}.parquet" for index in range(snapshot.files)]
            share, extra = divmod(self.own_records(table, snapshot), snapshot.files)
            bound = [{"key": 1, "value": snapshot.run.encode()}] if table.append else None
            entries = [
                {
                    "status": 1,
                    "snapshot_id": snapshot.snapshot_id,
                    "sequence_number": position,
                    "file_sequence_number": position,
                    "data_file": {
                        "content": 0,
                        "file_path": f"s3://{BUCKET}/{name}",
                        "file_format": "PARQUET",
                        "partition": {},
                        "record_count": share + (extra if index == 0 else 0),
                        "file_size_in_bytes": 4,
                        "lower_bounds": bound,
                        "upper_bounds": bound,
                    },
                }
                for index, name in enumerate(names)
            ]
            entries += [
                {
                    "status": 2,
                    "snapshot_id": snapshot.snapshot_id,
                    "sequence_number": position,
                    "file_sequence_number": position,
                    "data_file": {
                        "content": 0,
                        "file_path": f"s3://{BUCKET}/{base}/{key}",
                        "file_format": "PARQUET",
                        "partition": {},
                        "record_count": 5,
                        "file_size_in_bytes": 4,
                        "lower_bounds": None,
                        "upper_bounds": None,
                    },
                }
                for key in table.deleted
            ]
            if manifest not in self.bucket.objects:
                body = avro_bytes(ENTRY_SCHEMA, entries)
                self.bucket.put(manifest, body)
            else:
                body = self.bucket.objects[manifest]
            listed[snapshot.snapshot_id] = {
                "manifest_path": f"s3://{BUCKET}/{manifest}",
                "manifest_length": len(body),
                "partition_spec_id": 0,
                "content": 0,
                "sequence_number": position,
                "min_sequence_number": position,
                "added_snapshot_id": snapshot.snapshot_id,
                "added_data_files_count": snapshot.files,
                "existing_data_files_count": 0,
                "deleted_data_files_count": len(table.deleted),
                "added_rows_count": self.own_records(table, snapshot),
                "existing_rows_count": 0,
                "deleted_rows_count": 0,
                "partitions": None,
            }
            for name in names:
                if name not in self.bucket.objects:
                    self.bucket.put(name, "data")
        for snapshot in table.snapshots:
            list_key = f"{base}/metadata/snap-{snapshot.snapshot_id}-1.avro"
            if list_key not in self.bucket.objects:
                carried = self.lineage(table, snapshot) if table.append else [snapshot]
                self.bucket.put(list_key, avro_bytes(LIST_SCHEMA, [listed[item.snapshot_id] for item in carried]))
        table.version += 1

    # -- the ports
    def load(self, namespace: str, name: str, budget: pf.Budget) -> dict[str, Any]:
        """The catalog's answer to loading a table: the metadata file that the last commit wrote, never a file that a failed write left."""
        key = f"lakehouse/{namespace}/{name}/metadata/{meta_name(name, self.tables[name].pointer)}"
        answer = {"metadata-location": f"s3://{BUCKET}/{key}", "metadata": json.loads(json.dumps(self.tables[name].catalog_copy)), "config": {}}
        return answer if self.load_wrap is None else self.load_wrap(name, answer)

    def start(self, run: str) -> Job:
        digest = hashlib.sha256(run.encode()).hexdigest()[:32]
        arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{digest}"
        self.ecs.tasks[arn] = {
            "taskArn": arn,
            "taskDefinitionArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{FAMILY}:1",
            "startedBy": EcsAdapter.identity(f"{run}:gold:1"),
            "lastStatus": "RUNNING",
            "desiredStatus": "RUNNING",
            "containers": [{"name": "publish", "lastStatus": "RUNNING"}, {"name": "guard", "lastStatus": "RUNNING"}],
            "overrides": {"containerOverrides": [{"name": "publish", "environment": [{"name": "RUN_ID", "value": run}]}]},
            "polls": 0,
            "request": {"taskDefinition": FAMILY},
        }
        job = Job(run, arn, self.now)
        self.jobs[run] = job
        self.starts.append(run)
        if self.on_start is not None:
            self.on_start(job)
        return job

    def committed(self, run: str) -> bool:
        return f"lakehouse/catalog_backups/catalog_committed_{run}.json" in self.bucket.objects


def http_date(seconds: float) -> str:
    """A time as an HTTP Date header holds it: whole seconds, the weekday, GMT."""
    return email.utils.formatdate(float(int(seconds)), usegmt=True)


def written_utc(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class WorldApi:
    """The Airflow API that ``trigger_dag`` calls, over the world. ``refuse_trigger`` answers a trigger with a server error and creates no run; ``lose_answer``
    creates the run and answers with a server error; a run in ``taken`` is made by another actor just before the request, which then meets HTTP 409."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.refuse_trigger = self.lose_answer = False
        self.taken: set[str] = set()
        self.calls: list[str] = []
        self.before_post: Callable[[], None] | None = None  # a case's change at the moment of the POST, after trigger_dag read the pause state
        self.windows: list[
            tuple[str, str | int | None]
        ] = []  # each listing read and the window start (runs) or audit row ID (audit filters) it asked for (None: none)
        self.no_date = False  # the server's replies hold no usable Date header
        self.first_reply = 0.0  # the server's time (epoch) of the first reply of the running command
        self.replied = False
        self.readings: list[dict[str, Any]] = []  # each reply of the running command: the Date header's text (None: none usable) and this machine's wall time
        self.date_text: Callable[[int], str | None] | None = None  # a case's own Date header of the reply with this number (from 0): None gives no usable one

    @property
    def skew(self) -> float:
        """Seconds that the Airflow server's clock runs ahead of the world's clock (negative: behind), as the world's audit rows are stamped."""
        return self.world.skew

    @skew.setter
    def skew(self, seconds: float) -> None:
        self.world.skew = seconds

    def server_now(self) -> float:
        return self.world.now + self.skew

    def begin_command(self) -> None:
        self.replied = False
        self.readings = []

    def reply(self) -> None:
        """The server answers: its Date header of the command's first reply, a whole second as HTTP gives it."""
        if not self.replied:
            self.replied = True
            self.first_reply = float(int(self.server_now()))
        text = http_date(self.server_now()) if self.date_text is None else self.date_text(len(self.readings))
        self.readings.append({"date": None if self.no_date else text, "local": self.world.now + self.world.local})

    def clock_readings(self) -> list[dict[str, Any]]:
        """Each reply of the running command with its Date header (``AirflowApi.clock_readings``)."""
        return [dict(item) for item in self.readings]

    def window_start(self) -> str | None:
        """The window start that the command's first reply gives (``AirflowApi.window_start``): the server's Date less one second, or None with no Date."""
        return None if self.no_date or not self.replied else written_utc(self.first_reply - 1.0)

    def dag(self, dag_id: str) -> dict[str, Any]:
        self.reply()
        return {"dag_id": dag_id, "is_paused": not self.world.dag_active}

    def unpause(self, dag_id: str) -> None:
        self.calls.append("unpause")
        self.world.set_paused(False)

    def pause(self, dag_id: str) -> None:
        self.calls.append("pause")
        self.world.set_paused(True)

    def trigger(self, dag_id: str, dag_run_id: str, conf: dict[str, Any], note: str | None = None) -> dict[str, Any]:
        self.calls.append("trigger")
        if self.refuse_trigger:
            raise AirflowApiError(f"POST /dags/{dag_id}/dagRuns: status 500: stand-in")
        if dag_run_id in self.taken or dag_run_id in self.world.jobs:
            if dag_run_id not in self.world.jobs:
                self.world.start(dag_run_id)
            raise AirflowApiError(f"POST /dags/{dag_id}/dagRuns: status 409: stand-in")
        if self.before_post is not None:
            hook, self.before_post = self.before_post, None
            hook()
        self.world.confs[dag_run_id] = dict(conf)
        if not self.world.dag_active:  # Airflow accepts the run of a paused DAG and leaves it queued
            self.world.queued[dag_run_id] = note or ""
            return {"dag_run_id": dag_run_id, "state": "queued"}
        self.world.start(dag_run_id)
        self.world.notes[dag_run_id] = note or ""
        if self.lose_answer:
            raise AirflowApiError(f"POST /dags/{dag_id}/dagRuns: status 500: stand-in")
        return {"dag_run_id": dag_run_id, "state": "queued"}

    def state(self, run: str) -> str:
        job = self.world.jobs[run]
        task = self.world.ecs.tasks.get(job.arn)
        stopped = job.state == "running" and task is not None and task["lastStatus"] == "STOPPED"
        return "failed" if stopped else {"running": "running", "stopped": "failed", "done": "success"}[job.state]

    def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        if dag_run_id not in self.world.jobs:
            raise AirflowApiError(f"GET /dags/{dag_id}/dagRuns/{dag_run_id}: status 404: not found")
        return {"dag_run_id": dag_run_id, "state": self.state(dag_run_id), "note": self.world.notes.get(dag_run_id)}

    def runs(self, dag_id: str, states: tuple[str, ...] = (), since: str | None = None) -> list[dict[str, Any]]:
        self.reply()
        self.windows.append(("runs", since))
        confs = self.world.confs
        listed = [
            {"dag_id": dag_id, "dag_run_id": run, "state": self.state(run), "note": self.world.notes.get(run), "conf": confs.get(run)}
            for run in self.world.jobs
        ]
        waiting = [{"dag_id": dag_id, "dag_run_id": run, "state": "queued", "note": note, "conf": confs.get(run)} for run, note in self.world.queued.items()]
        updated = self.world.run_updated
        floor = None if since is None else datetime.strptime(since, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC).timestamp()
        extra = (
            {"dag_id": dag_id, "dag_run_id": run, "state": state, "note": note, "conf": confs.get(run)}
            for run, (state, note) in self.world.extra_runs.items()
            if floor is None or run not in updated or updated[run] >= floor  # updated_at_gte: inclusive, on the server's own time
        )
        return [*listed, *waiting, *extra]

    def events(self, pattern: str, after_id: int = 0) -> list[dict[str, Any]]:
        """The rows whose event holds ``pattern`` and whose ID is above ``after_id``, newest first: the rows of the newest page that reach back to it."""
        self.reply()
        self.windows.append((f"events {pattern}", after_id))
        rows = [row for row in self.world.events if pattern.lower() in str(row["event"]).lower() and row["event_log_id"] > after_id]
        return sorted(rows, key=lambda row: -row["event_log_id"])

    def newest_event_id(self) -> int:
        """The ID of the newest audit log row, of any event: the rows before the test and the stand-in's own."""
        self.reply()
        self.windows.append(("newest", None))
        return max([EVENT_BASE, *(row["event_log_id"] for row in self.world.events)])

    def task_states(self, dag_id: str, dag_run_id: str) -> dict[str, str | None]:
        return {}


class Mutation(AssertionError):
    """A stand-in client was asked for a call that changes something."""


class Guard:
    """A stand-in client that serves the named read calls and raises ``Mutation`` for every other call. ``bench`` records what it served and refused, and
    ``bench.broken`` makes a read fail for the arguments that its predicate accepts (an unreadable object) and ``bench.denied`` makes it answer AccessDenied."""

    def __init__(self, inner: Any, reads: frozenset[str], bench: Bench) -> None:
        self.__dict__.update(inner=inner, reads=reads, bench=bench)

    def __getattr__(self, name: str) -> Any:
        guard = self.__dict__
        if name.startswith("__"):
            raise AttributeError(name)
        bench: Bench = guard["bench"]
        if name not in guard["reads"]:
            bench.refused.append(name)
            raise Mutation(name)
        bench.served.add(name)
        target = getattr(guard["inner"], name)

        def call(*arguments: Any, **keywords: Any) -> Any:
            bench.keys.append((name, str(keywords.get("Key") or keywords.get("Prefix") or "")))
            bench.probe(name)
            predicate = bench.broken.get(name)
            if predicate is not None and predicate(arguments, keywords):
                raise RuntimeError("the object cannot be read")
            refusal = bench.denied.get(name)
            if refusal is not None and refusal(arguments, keywords):
                raise ClientError(bench.stamped({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, error=True), name)
            try:
                answer = target(*arguments, **keywords)
            except ClientError as error:  # botocore gives an error reply its headers too (ResponseMetadata.HTTPHeaders): the AWS clock's Date
                raise ClientError(bench.stamped(error.response, error=True), error.operation_name) from None
            result = bench.stamped(answer)
            hook = bench.tamper.get(name)
            return result if hook is None else hook(result, keywords)

        return call


class FakeSession:
    """The boto3 session of the live wiring, over the world: an ECS client and an S3 client that only read. ``events`` records each handler that the
    wiring registers by its event name."""

    def __init__(self, bench: Bench) -> None:
        self.bench = bench
        self.handlers: list[tuple[str, Callable[..., Any]]] = []
        self.events = SimpleNamespace(register=lambda name, handler: self.handlers.append((name, handler)))

    def client(self, name: str, **_: Any) -> Any:
        if name == "ecs":
            return Guard(self.bench.world.ecs, ECS_READS, self.bench)
        if name == "s3":
            return Guard(self.bench.world.bucket, S3_READS, self.bench)
        if name == "cloudtrail":
            return Guard(self.bench.world.trail, TRAIL_READS, self.bench)
        if name == "sts":
            return Guard(FakeSts(), STS_READS, self.bench)
        raise Mutation(f"client {name}")


def fingerprint(world: World) -> str:
    """A hash of everything the world holds (bucket, tasks, Airflow runs, DAG state, jobs): a tool command that changed anything changes it."""
    tasks = {arn: {key: value for key, value in task.items() if key != "polls"} for arn, task in world.ecs.tasks.items()}
    state = {
        "objects": {key: base64.b64encode(value).decode() for key, value in sorted(world.bucket.objects.items())},
        "tasks": tasks,
        "stops": [call for call in world.ecs.calls if call[0] not in ("list_tasks", "describe_tasks")],
        "notes": world.notes,
        "confs": world.confs,
        "trail": [event["CloudTrailEvent"] for event in world.trail.events],
        "events": world.events,
        "extra": world.extra_runs,
        "queued": world.queued,
        "active": world.dag_active,
        "jobs": {run: (job.step, job.state) for run, job in world.jobs.items()},
        "starts": world.starts,
        "now": world.now,
    }
    return hashlib.sha256(json.dumps(state, sort_keys=True, default=str).encode()).hexdigest()


class Result(NamedTuple):
    code: int
    text: str
    doc: dict[str, Any]

    @property
    def word(self) -> str:
        """``holds``, ``not yet``, ``unexpected`` or ``unproven`` for a check, ``pass``, ``fail`` or ``unproven`` for the verdict, ``planned``, ``refused``."""
        return str(self.doc.get("verdict") or self.doc.get("status") or "")

    @property
    def reasons(self) -> str:
        parts = [*self.doc.get("fails", []), *self.doc.get("unproven", []), *self.doc.get("reasons", []), str(self.doc.get("reason", ""))]
        return " | ".join(str(item) for item in parts)

    def checks(self) -> dict[str, bool | None]:
        found: dict[str, bool | None] = self.doc.get("checks", {})
        return found


class Folders:
    """One new folder for each bench, under the run's output folder."""

    def __init__(self) -> None:
        self.root = Path()
        self.count = 0

    def next(self) -> Path:
        self.count += 1
        folder = self.root / f"bench_{self.count:03d}"
        folder.mkdir(parents=True)
        return folder


FOLDERS = Folders()


class Bench:
    """One world with its stand-in Airflow API, the guarded clients and a folder for the baseline. ``tool`` runs one command of the verifier, ``operator`` runs
    one of the commands that ``plan`` printed. Every tool command is checked to leave the world unchanged and to write nothing but the baseline."""

    def __init__(self, plant: set[str] | None = None, tweak: Callable[[World], None] | None = None) -> None:
        self.world = World()
        self.world.plant = plant or set()
        if tweak is not None:
            tweak(self.world)
        self.api = WorldApi(self.world)
        self.refused: list[str] = []
        self.invocations: list[list[str]] = []
        self.served: set[str] = set()
        self.broken: dict[str, Callable[[tuple[Any, ...], dict[str, Any]], bool]] = {}
        self.denied: dict[str, Callable[[tuple[Any, ...], dict[str, Any]], bool]] = {}
        self.tamper: dict[str, Callable[..., Any]] = {}  # a case's change to the answer of a read, by the name of the call
        self.keys: list[tuple[str, str]] = []  # (call, object key) of each S3 call
        self.unchanged = True
        self.written: list[str] = []  # every file that a command of the tool opened for writing, created, renamed or removed
        self.folder = FOLDERS.next()
        self.baseline = self.folder / "baseline.json"
        self.setup_error = ""  # when set, building the tool's context refuses with this text, as an unreachable Polaris does
        self.stall: dict[str, float] = {}  # a read that takes this many simulated seconds, by the name of the call
        self.on_probe: Callable[[str], None] | None = None  # a case's change at the start of each read
        self.aws_date: Callable[[int], str | None] | None = None  # a case's own Date header of the AWS reply with this number (None: no header)
        self.error_date: Callable[[float], str | None] | None = (
            None  # a case's own Date header of an AWS error reply, from the AWS clock's time (None: no header)
        )
        self.aws_replies = 0
        self.stop_command = ""
        self.plan_doc: dict[str, Any] = {}

    def stamped(self, reply: Any, error: bool = False) -> Any:
        """An AWS reply with the Date header that botocore gives it (``ResponseMetadata.HTTPHeaders``): the AWS clock's time, a whole second. ``aws_date`` is a
        case's own header text for the reply with the given number (None leaves the reply without one), and ``error_date`` one for an error reply."""
        if not isinstance(reply, dict):
            return reply
        number = self.aws_replies
        self.aws_replies += 1
        aws_time = self.world.now + self.world.aws_skew
        text = http_date(aws_time) if self.aws_date is None else self.aws_date(number)
        if error and self.error_date is not None:
            text = self.error_date(aws_time)
        meta = {**reply.get("ResponseMetadata", {}), "HTTPHeaders": {} if text is None else {"date": text}}
        return {**reply, "ResponseMetadata": meta}

    def probe(self, name: str) -> None:
        self.world.now += self.stall.get(name, 0.0)
        if self.on_probe is not None:
            self.on_probe(name)

    def load(self, namespace: str, name: str, budget: pf.Budget) -> dict[str, Any]:
        self.probe("load")
        answer = self.world.load(namespace, name, budget)
        hook = self.tamper.get("load")
        return answer if hook is None else hook(name, answer)

    def build(self, target: pf.Target) -> pf.Context:
        if self.setup_error:
            raise pf.Refused(self.setup_error)
        clock = pf.Clock(lambda: self.world.now, self.wall)
        return pf.Context(pf.build_ports(FakeSession(self), self.load, self.launch, clock), clock, DEPLOYMENT)

    def wall(self) -> float:
        """This machine's wall clock: the world's, ahead by ``world.local``."""
        return self.world.now + self.world.local

    def launch(self, arguments: list[str], seconds: float) -> CompletedProcess[str]:
        """The launcher of the tool: ``trigger_dag.main`` in this process, against the stand-in API behind a guard that serves the two reads only."""
        self.probe("airflow")
        self.api.begin_command()
        self.invocations.append(list(arguments))
        out, err = io.StringIO(), io.StringIO()
        guarded = Guard(self.api, API_READS, self)
        with (
            mock.patch.object(trigger_dag, "read_token_secret", lambda deadline: "SYNTHETIC-secret"),
            mock.patch.object(trigger_dag, "AirflowApi", lambda port, secret, deadline=None: guarded),
            contextlib.redirect_stdout(out),
            contextlib.redirect_stderr(err),
        ):
            try:
                code = trigger_dag.main(list(arguments))
            except Mutation:
                raise
            except Exception:
                code = 1
        done = CompletedProcess([sys.executable, "-m", "scripts.orchestration.trigger_dag", *arguments], code, out.getvalue(), err.getvalue())
        hook = self.tamper.get("airflow")
        return done if hook is None else hook(done)

    def tool(self, *argv: str) -> Result:
        before = fingerprint(self.world)
        self.aws_replies = 0
        out, err = io.StringIO(), io.StringIO()
        written: list[str] = []
        AUDITING.append(written)
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = pf.main(list(argv), build=self.build, ignored=lambda path: True)
            except SystemExit as stopped:
                code = stopped.code if isinstance(stopped.code, int) else 2
            finally:
                AUDITING.pop()
        self.written += written
        self.unchanged = self.unchanged and fingerprint(self.world) == before
        try:
            doc = json.loads(out.getvalue())
        except ValueError:
            doc = {}
        return Result(code, out.getvalue() + err.getvalue(), doc if isinstance(doc, dict) else {})

    def plan(self, **changes: str) -> Result:
        values = {"run": X, "rerun-run": Y, "silver-run": SILVER, "cluster": CLUSTER} | changes
        arguments = [item for name, value in values.items() for item in (f"--{name}", value)]
        result = self.tool("plan", *arguments, "--baseline", str(self.baseline))
        if result.word == "planned":
            self.plan_doc = result.doc
        return result

    def check(self, step: str) -> Result:
        result = self.tool("check", step, "--baseline", str(self.baseline))
        if result.doc.get("record", {}).get("stop_command"):
            self.stop_command = result.doc["record"]["stop_command"]
        return result

    def verdict(self) -> Result:
        return self.tool("verdict", "--baseline", str(self.baseline))

    def begin(self) -> Result:
        """The operator's start, the wait until the run holds the publish lease and check start."""
        self.start()
        advance_to(self.world, "lease_held")
        return self.check("start")

    def token(self) -> str:
        return str(self.plan_doc["token"])

    def command(self, step: str) -> str:
        return str(next(item["command"] for item in self.plan_doc["steps"] if item["step"] == step))

    def operator(self, command: str) -> int:
        """Run one printed command as the operator does."""
        words = shlex.split(command)
        if words[:3] == ["aws", "ecs", "stop-task"]:
            flags = dict(zip(words[3::2], words[4::2], strict=True))
            self.world.now += 5.0  # the operator types the command a few seconds after the check printed it
            self.world.ecs.stop_task(cluster=flags["--cluster"], task=flags["--task"], reason=flags["--reason"])
            return 0

        def outlasted(*_: Any) -> None:
            raise trigger_dag.TriggerError("the run did not end within the wait")

        if words[:3] != [".venv/bin/python", "-m", "scripts.orchestration.trigger_dag"]:
            raise Untouched(f"a printed command that is not a reviewed command line: {command}")
        with (
            mock.patch.object(trigger_dag, "read_token_secret", lambda deadline: "SYNTHETIC-secret"),
            mock.patch.object(trigger_dag, "AirflowApi", lambda port, secret, deadline=None: self.api),
            mock.patch.object(trigger_dag, "wait_for_end", outlasted),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            return trigger_dag.main(words[3:])

    def start(self) -> int:
        return self.operator(self.command("start"))

    def stop(self) -> int:
        return self.operator(self.stop_command)

    def rerun(self) -> int:
        return self.operator(self.command("rerun"))


def phase_of(world: World, run: str = X) -> str:
    """The publish phase of the run as the objects show it (one of ``POINTS``), or empty outside the publish."""
    lease = world.lease()
    if lease is None or lease.get("run_id") != run or lease.get("released") or world.committed(run):
        return ""
    if f"lakehouse/catalog_backups/catalog_backup_{run}.json" in world.bucket.objects:
        return "backup_written"
    branches = sum(1 for name in TABLES if f"publish_{run}" in world.tables[name].refs)
    return "lease_held" if branches == 0 else "last_branch" if branches == len(TABLES) else "first_branch"


def advance_to(world: World, point: str, run: str = X) -> None:
    for _ in range(400):
        if phase_of(world, run) == point:
            return
        world.sleep(STEP_SECONDS)
    raise AssertionError(f"the run never reached {point}")


def settle(world: World, run: str = Y) -> None:
    """Let the world run until the job of the run is done (the rerun waits for the stale lease first)."""
    for _ in range(int((DEADLINE + 7200) / STEP_SECONDS)):
        job = world.jobs.get(run)
        if job is not None and job.state != "running":
            return
        world.sleep(STEP_SECONDS)


def lease_held_by(world: World, run: str) -> bool:
    lease = world.lease()
    return lease is not None and lease.get("run_id") == run and not lease.get("released")


def until_lease(world: World, run: str) -> None:
    """Let the world run until the run holds the publish lease (the rerun waits for the stale lease of the interrupted run first)."""
    for _ in range(int((DEADLINE + 7200) / STEP_SECONDS)):
        if lease_held_by(world, run):
            return
        world.sleep(STEP_SECONDS)
    raise AssertionError(f"the run {run} never took the publish lease")


def walk(bench: Bench, point: str = "first_branch", *, until: str = "verdict", after: dict[str, Callable[[World], None]] | None = None) -> dict[str, Result]:
    """The operator's three commands with a check after each, then the verdict. ``until`` stops the walk after that result, and ``after`` changes the world
    right after a named result (``plan``, ``start``, ``stop``, ``rerun``)."""
    hooks = after or {}

    def then(name: str) -> None:
        if name in hooks:
            hooks[name](bench.world)

    seen: dict[str, Result] = {"plan": bench.plan() if not bench.plan_doc else Result(0, "", {})}
    then("plan")
    seen["start"] = bench.begin()
    if until == "start":
        return seen
    then("start")
    advance_to(bench.world, point)
    bench.stop()
    seen["stop"] = bench.check("stop")
    if until == "stop":
        return seen
    then("stop")
    bench.rerun()
    until_lease(bench.world, Y)
    settle(bench.world)
    seen["rerun"] = bench.check("rerun")
    then("rerun")
    if until == "rerun":
        return seen
    seen["verdict"] = bench.verdict()
    return seen


Check = dict[str, bool]


def clean(result: Result, expected: str = "pass") -> bool:
    return result.word == expected and (expected != "pass" or all(value is True for value in result.checks().values()))


def interrupted(bench: Bench) -> None:
    """The interrupted run X, stopped by the operator inside its publish, and the rerun Y published: the end state of a good test."""
    walk(bench, until="rerun")


FINDINGS = {
    "r1_foreign_stop_ages_out": "round 1: a foreign stop disappeared once the task aged out; a baseline task stopped by a foreign reason passed",
    "r1_pause_before_post": "round 1: a pause between the active read and the POST of a start passed",
    "r1_stop_command_early": "round 1: check start printed the stop command before the publish began",
    "r1_polaris_refusal": "round 1: a Polaris refusal in verdict saved no verdict",
    "r1_inherited_checks": "round 1: a missing file, a foreign pending upload, a bare release record and an extra branch snapshot were accepted",
    "r1_orphans_gate": "round 1: young orphan files gated the verdict",
    "r1_static_scan": "round 1: the static scan missed a replaced production launcher",
    "r2_erased_pause_stop": "round 2: a later read or second verdict erased an observed pause or foreign stop; an aged-out stop with an empty phase passed",
    "r2_foreign_snapshot_excused": "round 2: a foreign snapshot present at check stop was excused as the interrupted run's",
    "r2_malformed_recovery": "round 2: a malformed recovery record and a SHA-256 that disagreed passed",
    "r2_baseline_release": "round 2: the baseline release record certified the rerun's release",
    "r2_deleted_entry": "round 2: a DELETED manifest entry failed the file check; an optional listing made the verdict unproven",
    "r3_erased_by_failed_read": "round 3: later reads erased adverse evidence when another port's read failed",
    "r3_journal_integrity": "round 3: journal integrity was checked too late (overlapping commands, a missing final newline, a removed row)",
    "r3_old_recovery": "round 3: a recovery record pointing to an old head, an absent metadata file and a backup record without schema or digests passed",
    "r3_expired_lease": "round 3: an expired lease observation certified the rerun's release",
    "r3_inventory_deadline": "round 3: an optional listing used the required read deadline",
    "r4_interrupted_verdict": "round 4: an interrupted verdict's journaled failure was ignored by the next verdict",
    "r4_lost_facts": "round 4: a described foreign task, a stopped run's success and later catalog tables were lost when another read failed",
    "r4_older_metadata": "round 4: a recovery record naming an older metadata file passed",
    "r4_misc": "round 4: the runs listing's pause was discarded; a malformed Avro aborted; a silver lease or an infinite expiry certified the release",
    "r5_extra_snapshot_lost": "round 5: a verified extra snapshot was lost when the manifest read after it failed",
    "r5_conflicting_head": "round 5: recovery metadata with a current snapshot that conflicts with its main ref passed",
    "r5_strand_empty_huge": "round 5: two interrupted verdicts stranded the journal; an empty fact payload passed; a huge integer expiry crashed the verdict",
    "r5_temp_file": "round 5: an interrupted receipt replacement left a temporary file",
    "r5_split_listing": "round 5: a split run listing and a truncated historical Avro",
    "r6_malformed_main": "round 6: a malformed main reference fell back to the current ID and passed",
    "r6_cleanup_deletes": "round 6: temporary-file cleanup deleted an unrelated file and broke a concurrent plan",
    "r6_array_object_values": "round 6: journal validation crashed on array or object values",
    "r6_cut_manifest_list": "round 6: a manifest list cut after its header passed with files present",
    "r6_older_main_agree": "round 6: the catalog and the file agreed on an older main ref",
    "r6_symlink": "round 6: a symlinked journal wrote outside the results folder",
    "r6_second_verdict_pass": "round 6: an interrupted second verdict left a saved pass",
    "r6_damaged_avro": "round 6: a damaged Avro block or a truncated listing aborted the verdict",
    "class2_missing_token": "design 3, class 2: a listing without its continuation token raised KeyError (no S3 prefix is listed now; the ECS listings remain)",
    "r6_old_receipt": "round 6: receipts of an earlier tree were refused without replan guidance",
    "r7_stop_before_lease": "round 7: a stop before the interrupted run took its lease passed",
    "r7_pause_cleared": "round 7: a pause seen at a check and cleared before the verdict passed",
    "r7_reused_snapshot": "round 7: a rerun that published the interrupted run's own snapshot after dropping its branch passed",
    "r7_retried_missing_file": "round 7: a verdict retried after a transient missing file passed",
    "r7_missing_records": "round 7: a missing or ambiguous timing or ownership record (lease history, stop time, audit log, rerun task) must give unproven",
    "r7_recovery_entry": "round 7: a recovery metadata file pointing to a missing manifest passed",
    "r7_backup_digest": "round 7: a backup digest that does not match the stored backup passed",
    "r7_ledger_row": "round 7: a publish_runs file naming the interrupted run in place of the rerun passed",
    "r7_repeated_path": "round 7: a manifest that repeats a live path in place of a missing file passed",
    "r7_zero_file": "round 7: a zero-file main passed after its manifest list was cut to the header",
    "r7_listing_document": "round 7: a run listing of another DAG, or two JSON documents, passed",
    "r7_silver_pin": "round 7: a rerun submitted with another silver pin held and passed",
    "r7_stop_command": "round 7: check start printed the stop command while a catalog read failed",
    "r7_symlink_parent": "round 7: plan followed a symlinked parent folder of the baseline",
    "r7_head_response": "round 7: an empty HeadObject answer counted a missing file as present",
    "r7_fifo": "round 7: a FIFO given as the baseline hung the verdict",
    "r7_retention": "round 7: ECS lists a stopped task one hour and the rerun waits hours, so a live verdict never saw the stop (now read from CloudTrail)",
    "r7_fixture_mode": "round 7: a recovery record in fixture mode passed a live verdict",
    "r8_stop_bound": "round 8: a stop recorded on another task passed once ECS stopped listing the interrupted run's task",
    "r8_lease_record": "round 8: a lease version of another layer or namespace, or expired when it was taken, certified the publish's ownership",
    "r8_backup_record": "round 8: a backup that is no backup document of the rerun passed because its SHA-256 matched the recovery record",
    "r8_pause_events": "round 8: a bulk pause and resume (bulk_dags) escaped the pause check; every pause and resume event name is a closed list",
    "r8_snapshot_ids": "round 8: valid 19-digit Iceberg snapshot IDs made plan refuse; the full positive Java long range is accepted",
    "r8_closed_inputs": "round 8: a fixture-mode run conf and a CloudTrail event ID that its record disagrees with passed; unknown keys reached diagnostics",
    "r9_stop_every_record": "round 9: a second StopTask call of the interrupted run's task dropped out of the verdict once ECS stopped listing the task",
    "r9_backup_rows": "round 9: backup snapshot rows of any order and type, a lineage without its main and a main without a metadata file passed",
    "r9_unrelated_stop": "round 9: a StopTask call of another cluster or task whose answer has no startedBy made a clean test unprovable",
    "r9_pause_regex": "round 9: a CLI pause and resume by a DAG regex that matches the test DAG was dropped by --runs and passed",
    "r10_stop_selection": "round 10: a StopTask record of a second task of the run, malformed or asking for a third task, left before judgment and passed",
    "r10_stop_cluster": "round 10: a StopTask record of the run's task or token that names another cluster, or none, was left out before judgment and passed",
    "r10_snapshot_bounds": "round 10: a backup row whose snapshot or parent ID is outside the signed 64-bit positive range (2**63, 0, -1) passed",
    "r11_decision_table": "round 11: StopTask records were judged by pairwise filters; each now falls in one class of a closed table, fixed verdict order",
    "r11_stop_identity": "round 11: a second record whose run, launcher or answered task contradicts the run's identity passed once ECS dropped the task",
    "r11_stop_cluster": "round 11: the cluster was compared by name (another account's same-name ARN, a malformed suffix, an omitted default cluster passed)",
    "r11_fail_first": "round 11: a foreign ServerException record turned a proved fail (the token on another task) into unproven",
    "r11_task_form": "round 11: a refused call naming task a pulled an unrelated stop into judgment by a substring match",
    "r12_values_kept": "round 12: two RUN_ID overrides naming different runs collapsed to an empty run and a second stop of the run passed as foreign",
    "r12_whole_cluster": "round 12: the answer's clusterArn in another account, the record's region and account and the definition's account were not compared",
    "r12_per_record": "round 12: one StopTask record without its request's task discarded the whole read and turned a proved fail into unproven",
    "r12_agreement_table": "round 12: no table named every identity-bearing path of a StopTask record, so a path could be left out of the comparison",
    "r12_mutation_sweep": "round 12: a conflicting value in one identity-bearing source, or in two, of the genuine stop must never pass",
    "r13_listing_table": "round 13: the ECS listing was compared by task ARN, definition, a collapsed RUN_ID and startedBy; its clusterArn and group were not",
    "r13_arn_kind": "round 13: an ARN of another resource type (an IAM role as clusterArn, a cluster as a container's taskArn) or a null ARN passed",
    "r13_sibling_form": "round 13: a sibling record with a date that does not exist or JSON nested too deep turned a proved fail into unproven",
    "r13_zone_region": "round 13: the task's availabilityZone, which names its region, was left out of the agreement table",
    "r13_listing_schema": "round 13: no check covered the ECS listing's members or the resource type that each ARN path of the table reads",
    "r14_description_rows": "round 14: a second ECS description of one task ARN replaced the first, so a conflicting first description was dropped",
    "r14_resource_type": "round 14: a resource list's declared type (AWS::ECS::Cluster for a task ARN) was outside the agreement table and not compared",
    "r14_event_rows": "round 14: a sibling event reusing the genuine stop's event ID discarded the whole read and turned a proved fail into unproven",
    "r14_run_carriers": "round 14: a RUN_ID in the init container's override, which the task definition does not give RUN_ID, established the run",
    "r13_kind_sweep": "round 13: an ARN of a wrong resource type at one identity-bearing place, or at two, of the genuine stop must never pass",
    "r15_snapshot_take": "round 15: a second ECS description with another stop time hid the proved fail of a branch snapshot made before the lease take",
    "r15_strict_decoder": "round 15: duplicate Avro bound keys, duplicate column names and a catalog answer naming refs.main twice were read last-wins",
    "r15_duplicate_sweep": "round 15: every JSON document the verifier reads must refuse a key named twice and name the path of the object",
    "r15_lease_rows": "round 15: a fresh lease version holding the baseline's bytes ended the history walk and hid an earlier foreign take",
    "r15_fail_first": "round 15: a malformed sibling in CloudTrail, ECS or the lease history turned a fail that valid rows proved into unproven",
    "r15_sibling_sweep": "round 15: a malformed sibling in any source must never turn a fail that another source proves into unproven",
    "r16_raw_schema": "round 16: botocore dropped an unknown member of a raw ECS or CloudTrail answer before the closed schema was checked",
    "r16_partial_ecs": "round 16: a sibling ECS failure (MISSING, a key named twice, an unread page) turned a proved wrong stop into unproven",
    "r16_lease_identity": "round 16: a repeated version ID in the lease's listing ended the history walk and hid a foreign lease write",
    "r16_partial_lease": "round 16: an unread lease version erased a readable foreign write or two readable rerun takes",
    "r16_trail_pages": "round 16: a malformed second CloudTrail page erased an early stop that a whole first page proved",
    "r16_table_reads": "round 16 class search: one manifest or one data file read that failed erased a fail that the other manifests and files proved",
    "r16_run_listing": "round 16 class search: one run or audit row of the run listing not of its form erased a fail that the other rows proved",
    "r17_sdk_times": "round 17: the raw validator took a time that botocore refuses, so a sibling's time erased a fail that the answer's other items proved",
    "r17_unread_stop": "round 17: with an earlier CloudTrail item unread, a later stop of the run's task that is not this test's read as a proved fail",
    "r17_step_take": "round 17: check stop read an unread lease take as a stop before the take (unexpected, not unproven)",
    "r17_counts": "round 17: an unread manifest hid counts that the readable manifests already put above the summary's totals",
    "r17_codes": "round 17: diagnostics copied an error code that the service answered, not one of a closed set",
    "r17_upstream_rows": "round 17: a run row without its state at the Airflow API made the run listing unread and hid a readable audit pause",
    "d5_register_probes": "design 5: the round-6 register's High, Medium and older probes give unproven with the fault suspected, never pass or fail",
    "d5_completeness": "design 5: a record of any kind read unread, malformed, duplicate or missing must make the verdict unproven, never pass or fail",
    "d5r2_bound_replies": "design 5 round 2: a reply of another identity than its request, a short or long read or a repeated row passed or failed",
    "d5r2_register": "design 5 round 1 review: a later audit filter erased a readable pause; gaps beside a fail gave fail; a received table key was printed",
    "d5r3_bindings": "design 5 round 2 review: a reply judged by fewer members than identify it (markers, prefix, size, version, path, filter, task) passed",
    "d5r3_later_pages": "design 5 round 2 review: a later malformed or misbound page erased the faults that the earlier pages showed",
    "d5r3_task_facts": "design 5 round 2 review: a missing stop time, an unknown task status or two descriptions apart gave fail, unexpected or holds",
    "d5r4_ecs_identity": "design 5 round 3 review: an ECS description whose cluster or task-definition ARN named another region or account held or passed",
    "d5r4_s3_pages": "design 5 round 3 review: a terminal lease version page with an unasked delimiter, prefixes or continuation markers passed",
    "d5r4_kept_faults": "design 5 round 3 review: an unread baseline lease version on a later page dropped the earlier page's suspected lease fault",
    "d5r4_dag_reply": "design 5 round 3 review: a malformed HTTP 200 DAG reply suppressed every audit log read and the suspected pause",
    "d5r5_page_limits": "design 5 round 4 review: a page that held more rows than its request's limit (1,001 under MaxKeys 1000, 101 under limit 100) passed",
    "d5r5_plan_caller": "design 5 round 4 review: plan wrote its baseline and printed the start with a caller ARN of no caller form or of another account",
    "d5r5_enums": "design 5 round 4 review: an ECS desiredStatus or an Airflow run state outside its closed set gave pass, holds or unexpected",
    "d5r6_plan_caller": "design 5 round 5 review: plan wrote its baseline with an IAM policy, an STS resource or an assumed role with no session",
    "d5r6_task_fields": "design 5 round 5 review: desiredStatus PENDING on a stopped task passed, and plan wrote its baseline beside an unknown one",
    "d6_one_page": "design 6: a paged listing was followed by its cursor, whose conventions cannot be tested offline; one page per read, a next page unproven",
    "d6_page_rows": "design 5 round 6 review: a sibling key's two latest versions passed, and its rows out of order were taken as S3's order",
    "d6_task_instances": "design 5 round 6 review: a blank task ID and an unknown task instance state were read as data",
    "d6_raw_audit_identity": "design 5 round 6 review: an audit row's identity was checked only after the event filter dropped non-pause rows",
    "d6_window": "design 6 round 1: the run listing and the audit log were read without the run's window, so a busy DAG filled the one page",
    "d6r2_continuation": "design 6 round 2 review: an Airflow reply naming another page (next_cursor) and a truncated S3 page with the baseline on it passed",
    "d6r2_server_anchor": "design 6 round 2 review: the run window opened from the local clock less an assumed skew, so a run on a slow Airflow clock hid",
    "d6r2_latest_markers": "design 6 round 2 review: a sibling version flagged latest passed beside a newer sibling delete marker flagged not latest",
    "d6r2_audit_identity": "design 6 round 2 review: one audit row ID answered as different rows by two filters passed, the non-pause row dropped first",
    "d6r2b_server_audit": "design 6 round 2 completion: Airflow audit times were compared with the local baseline time, so an earlier pause row was missed",
    "d6r3_clock_offset": "design 6 round 2 review: a step of the Airflow server's, AWS's or this machine's clock moved a record across a window bound: pass",
    "d6r3_cloudtrail_window": "design 6 round 2 review: CloudTrail's StartTime came from this machine's clock, so a clock 20 s ahead hid a stop",
    "d6r3_lease_clock": "design 6 round 2 review: a lease's expiry was compared with this machine's clock, so a lease past or near its expiry was misjudged",
    "d6r3b_audit_id": "design 6 round 3 review: a restored backward step of the Airflow clock hid a pause (audit rows stamped before the window): pass",
    "d6r4_lease_age": "design 6 round 3 review: a lease's expiry (the job's clock) was judged on S3's Date: a stop command printed for an expired lease",
    "d6r5_lease_clock": "design 6 round 4 review: the lease history set a lease's expiry (the job's clock) against S3's LastModified: start held, stop failed",
    "d6r5_lease_gap": "design 6 round 4 review: a lease read with no LastModified was no gap: a fault beside it made check start unexpected, not unproven",
    "d6r5_limit_text": "design 6 round 4 review: known_limits had the lease bounds off by one and said ingestion_retry never leads to the gold DAG",
    "d6r4_absence_clock": "design 6 round 3 review: a 404 that proved a record absent skipped the clock rule, so a Date 20 s behind passed",
    "d6r3_window_echo": "design 6 round 2 review: a window that the run listing reported differently from the baseline's anchor (null, older, later) passed",
    "d6r3_audit_types": "design 6 round 2 review: one audit row answered as 1 by one filter and true by another passed, the JSON types ignored",
    "d6r3_date_parser": "design 6 round 2 review: a Date header with a weekday that conflicts with its date, or in year 0001, was read as a time",
    "d6r2_plan_window": "design 6 round 2 review: plan read every historical audit row and refused past 100, though none was in its window",
    "r17_sibling_sweep": "round 17: each fault of a source beside every unread, malformed or NoSuchVersion sibling of every item kind (design 5: suspect)",
    "d6r6_same_clock": "design 6 round 6: job-clock snapshot stamps were compared with S3 LastModified, failing clean runs and passing skewed faults",
    "d6r6_version_history": "design 6 round 6: replaced or put-back data files, manifests and manifest lists were judged by timestamp or unchecked",
    "d6r6_snapshot_times": "design 6 round 6: snapshot_times compared job-clock stamps instead of the first metadata file's S3 LastModified",
    "d6r7_metadata_log_continuity": "design 6 round 7 review: a gap or tampering in metadata-log allowed a later metadata file to pass as first holder",
    "d6r7_branch_stop_band": "design 6 round 7 review: branch stop bound compared S3 against ECS without 2*CLOCK_ALLOWANCE+ONE_SECOND band or y_take bound",
    "d6r8_metadata_history_versions": "design 6 round 8 review: consistent altered metadata histories passed without version and monotonic time checks",
    "d6r8_branch_take_second": "design 6 round 8 review: a branch snapshot in the rerun's lease-take S3 second failed instead of being unproven",
}
FINDING_CASES: dict[str, list[str]] = {name: [] for name in FINDINGS}


def tie(finding: str, label: str, ok: bool, checks: Check) -> None:
    """Record one state case under the finding it answers."""
    FINDING_CASES[finding].append(label)
    checks[label] = ok


def finished(
    plant: set[str] | None = None,
    tweak: Callable[[World], None] | None = None,
    point: str = "first_branch",
    after: dict[str, Callable[[World], None]] | None = None,
) -> tuple[Bench, dict[str, Result]]:
    """A full test on a world with a planted fault: the plan, the three steps with a check after each and the verdict."""
    bench = Bench(plant, tweak)
    return bench, walk(bench, point, after=after)


SUSPECTED = "suspected"  # design 5: a fault that the readable records show on an incomplete read: the verdict is unproven and the fault is only counted


def has(result: Result, word: str, *fragments: str) -> bool:
    """The verdict ``word`` with each fragment among its reasons. ``SUSPECTED`` is an unproven verdict that fails nothing and lists at least one suspected
    fault: the fragments then name the fail reason of the complete read, which an incomplete read shows only as its check and count, so they are not
    looked for (``check_is`` names the check)."""
    if word == SUSPECTED:
        return result.word == "unproven" and not result.doc.get("fails") and bool(result.doc.get("suspected"))
    return result.word == word and all(fragment in result.reasons for fragment in fragments)


def check_is(result: Result, check: str, word: str) -> bool:
    """The status of ``check`` that the verdict ``word`` gives it: for ``SUSPECTED``, unshown and listed among the suspected faults."""
    if word == SUSPECTED:
        return result.checks()[check] is None and check in (result.doc.get("suspected") or {})
    return result.checks()[check] is EXPECTED_CHECK[word]


def never_pass(result: Result) -> bool:
    """A verdict that is ``fail`` or ``unproven`` with a reason, as JSON."""
    return result.word in ("fail", "unproven") and bool(result.doc) and (bool(result.doc.get("fails")) or bool(result.doc.get("unproven")))


def good_runs() -> Check:
    """The operator's three commands at each interrupt point: every check holds, the verdict passes, nothing but the baseline was written."""
    checks: Check = {}
    for point in POINTS:
        bench, seen = finished(point=point)
        label = f"interrupted at {point}"
        checks[f"{label}: plan, check start, stop and rerun hold"] = (
            seen["plan"].word == "planned" and seen["start"].word == "holds" and seen["stop"].word == "holds" and seen["rerun"].word == "holds"
        )
        checks[f"{label}: the verdict passes with every check true"] = clean(seen["verdict"]) and set(seen["verdict"].checks()) == set(pf.CHECKS)
        checks[f"{label}: every command left the world unchanged"] = bench.unchanged and bench.refused == []
        checks[f"{label}: the only file written is the baseline, once"] = baseline_only(bench)
        checks[f"{label}: the exit codes are 0 for every holds and for the pass"] = (
            seen["start"].code == seen["stop"].code == seen["rerun"].code == seen["verdict"].code == 0
        )
    bench, seen = finished()
    checks["the stop command that check start printed names the exact task, the token as its reason, the profile and the region"] = (
        shlex.split(bench.stop_command)[:3] == ["aws", "ecs", "stop-task"]
        and bench.stop_command.count(bench.token()) == 1
        and list(bench.world.ecs.tasks)[0] in bench.stop_command
        and "stand-in-profile" in bench.stop_command
    )
    checks["the baseline file is private and holds the token"] = (
        bench.baseline.stat().st_mode & 0o777
    ) == 0o600 and bench.token() in bench.baseline.read_text()
    checks["the verdict is stable: a second verdict on the same state says the same"] = bench.verdict().doc == seen["verdict"].doc
    return checks


def steps() -> Check:
    """check start, stop and rerun in each state that the operator's commands and other actors can leave."""
    checks: Check = {}
    bench = Bench()
    bench.plan()
    first = bench.check("start")
    checks["check start before the run exists: not yet, no stop command"] = first.word == "not yet" and first.code == 3 and not first.doc["record"]
    bench.start()
    second = bench.check("start")
    tie(
        "r1_stop_command_early",
        "check start: the run started but no publish began: not yet, and no stop command is printed",
        second.word == "not yet" and not second.doc["record"] and "aws ecs stop-task" not in second.text,
        checks,
    )
    advance_to(bench.world, "lease_held")
    third = bench.check("start")
    checks["check start with the lease held by the run: holds and prints the stop command of the task"] = third.word == "holds" and bool(
        third.doc["record"]["stop_command"]
    )
    stopping = bench.check("stop")
    checks["check stop before the stop: not yet (the task still runs)"] = stopping.word == "not yet"
    advance_to(bench.world, "first_branch")
    bench.stop()
    checks["check stop after the operator's stop: holds"] = bench.check("stop").word == "holds"
    checks["check rerun before the rerun: not yet"] = bench.check("rerun").word == "not yet"
    bench.rerun()
    checks["check rerun while the rerun waits for the stale lease: not yet"] = bench.check("rerun").word == "not yet"
    until_lease(bench.world, Y)
    settle(bench.world)
    checks["check rerun after the rerun succeeded: holds"] = bench.check("rerun").word == "holds"

    paused = Bench()
    paused.plan()
    paused.world.dag_active = False
    checks["check start with the DAG paused: unexpected, naming the pause"] = (
        has(paused.check("start"), "unexpected", "paused") and paused.check("start").code == 4
    )

    late = Bench()
    late.plan()
    late.start()
    advance_to(late.world, "lease_held")
    late.check("start")
    for _ in range(12):
        late.world.sleep(STEP_SECONDS)
    late.stop()
    checks["check stop after the publish completed (the stop landed too late): unexpected"] = late.check("stop").word == "unexpected"

    foreign = Bench()
    foreign.plan()
    foreign.begin()
    foreign.world.ecs.stop_task(cluster=CLUSTER, task=next(iter(foreign.world.ecs.tasks)), reason="another actor")
    result = foreign.check("stop")
    tie(
        "r1_foreign_stop_ages_out",
        "check stop after another actor's stop (its reason is not the token): unexpected",
        has(result, "unexpected", "not stopped by this test's stop"),
        checks,
    )

    moved = Bench()
    moved.plan()
    moved.begin()
    moved.world.tables[TABLES[1]].refs["intruder"] = moved.world.snapshot(
        moved.world.tables[TABLES[1]], files=1, records=10, parent=moved.world.tables[TABLES[1]].refs[MAIN]
    ).snapshot_id
    moved.world.write(moved.world.tables[TABLES[1]])
    tie(
        "r2_foreign_snapshot_excused",
        "check start: a snapshot on a ref of no test is another writer's: unexpected, naming the table",
        has(moved.check("start"), "unexpected", TABLES[1]),
        checks,
    )
    own = Bench()
    own.plan()
    own.begin()
    table = own.world.tables[TABLES[0]]
    table.refs[f"publish_{X}"] = own.world.snapshot(table, files=1, records=10, parent=table.refs[MAIN]).snapshot_id
    own.world.write(table)
    checks["check start: a snapshot on the run's own publish branch is the run's, not another writer's"] = "no publish branch" not in own.check("start").reasons

    two = Bench()
    two.plan()
    two.begin()
    side = two.world.tables[TABLES[0]]
    first_snapshot = two.world.snapshot(side, files=1, records=10, parent=side.refs[MAIN])
    side.refs[f"publish_{X}"] = two.world.snapshot(side, files=1, records=10, parent=first_snapshot.snapshot_id).snapshot_id
    two.world.write(side)
    tie(
        "r2_foreign_snapshot_excused",
        "check start: two snapshots on the run's own branch: unexpected (a publish writes one for each table)",
        has(two.check("start"), "unexpected", "not one"),
        checks,
    )

    odd = Bench()
    odd.plan()
    odd.begin()
    odd.world.extra_runs[OTHER] = ("running", None)
    checks["check start with another run in the DAG: unexpected"] = has(odd.check("start"), "unexpected", "not one of the two named runs")
    return checks


def refusals() -> Check:
    """A plan that cannot start from the baseline, a wrong command line or a baseline path that is not usable: refused, and no file is written."""
    checks: Check = {}

    def start_other(world: World) -> None:
        world.start(Y)

    def branch_of_x(world: World) -> None:
        table = world.tables[TABLES[0]]
        table.refs[f"publish_{X}"] = table.refs[MAIN]
        world.write(table)

    cases: dict[str, tuple[Callable[[World], None], str]] = {
        "the DAG reads paused": (lambda w: setattr(w, "dag_active", False), "paused"),
        "the publish lease is held": (lambda w: w.write_lease(Job("gold_55555555", "arn", w.now, token="c" * 32, expires=w.now + 9999)), "lease is held"),
        "a named run exists": (lambda w: w.extra_runs.__setitem__(X, ("success", None)), f"run {X} exists"),
        "a task already runs a named run": (start_other, f"already runs {Y}"),
        "a table has the branch of a named run": (branch_of_x, "has the branch"),
        "the recovery record of a named run exists": (lambda w: w.bucket.put(f"lakehouse/catalog_backups/catalog_committed_{Y}.json", "{}"), "recovery record"),
    }
    for label, (tweak, reason) in cases.items():
        bench = Bench(tweak=tweak)
        result = bench.plan()
        checks[f"plan refuses when {label}, and writes no baseline"] = (
            has(result, "refused", reason) and result.code == 2 and not bench.baseline.exists() and bench.written == []
        )
    bench = Bench()
    bench.baseline.write_text("keep me")
    result = bench.plan()
    checks["plan refuses a baseline path that exists and leaves its bytes as they were"] = (
        result.word == "refused" and bench.baseline.read_text() == "keep me" and bench.written == []
    )
    bench = Bench()
    outside = bench.folder / "elsewhere.txt"
    outside.write_text("outside")
    bench.baseline.symlink_to(outside)
    tie(
        "r6_symlink",
        "plan through a symlink at the baseline path: refused, the target is untouched",
        bench.plan().word == "refused" and outside.read_text() == "outside" and bench.written == [],
        checks,
    )
    bench.baseline.unlink()
    bench.baseline.symlink_to(bench.folder / "dangling.txt")
    tie(
        "r6_symlink",
        "plan through a dangling symlink: refused, nothing is created behind it",
        bench.plan().word == "refused" and not (bench.folder / "dangling.txt").exists(),
        checks,
    )
    bench = Bench()
    bench.baseline = bench.folder / "missing" / "baseline.json"
    checks["plan refuses a folder that does not exist (it creates none)"] = bench.plan().word == "refused" and not bench.baseline.parent.exists()
    bench = Bench()
    with contextlib.redirect_stdout(io.StringIO()):
        refused = pf.main(
            ["plan", "--run", X, "--rerun-run", Y, "--silver-run", SILVER, "--cluster", CLUSTER, "--baseline", str(bench.folder / "n.json")],
            build=bench.build,
            ignored=lambda p: False,
        )
    checks["plan refuses a folder that Git does not ignore, and creates nothing"] = refused == 2 and not (bench.folder / "n.json").exists()
    for label, changes in {
        "a run ID that is not one": {"run": "gold_zz"},
        "a rerun ID that is not one": {"rerun-run": "latest"},
        "the same run twice": {"rerun-run": X},
        "a producer that is not a silver run": {"silver-run": Y},
        "a cluster that is not a name": {"cluster": "a b"},
    }.items():
        bench = Bench()
        checks[f"plan refuses {label} before it reads anything"] = (
            bench.plan(**changes).word == "refused" and bench.world.ecs.calls == [] and bench.written == []
        )
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        codes = []
        for argv in ([], ["stop"], ["plan"], ["check", "rollback", "--baseline", "x"], ["verdict"]):
            try:
                codes.append(pf.main(argv, build=lambda target: (_ for _ in ()).throw(Untouched("a port was built"))))
            except SystemExit as stop:
                codes.append(int(stop.code or 0))
    checks["no arguments, an unknown command, a missing option, an unknown step: exit 2 before a port is built"] = codes == [2] * 5
    return checks


PLANTS: list[tuple[str, set[str], str, str | None, str]] = [
    ("a second snapshot on a table's main", {"extra_snapshot"}, "fail", "one_publish", "not at most one"),
    ("two publish_runs rows", {"double_publish"}, "fail", "one_publish", "not one"),
    ("a publish_runs snapshot that adds three rows, not one", {"double_rows"}, "fail", "one_publish", "main holds 4 rows"),
    (
        "the rerun publishes the interrupted run's snapshot while that run's branch is kept",
        {"reuse_x_kept"},
        "fail",
        "no_extra_snapshot",
        "reachable from main",
    ),
    ("a snapshot on a branch of no test", {"branch_snapshot"}, "fail", "no_extra_snapshot", "branches that are not this test's"),
    ("a summary that counts one more data file than the manifests list", {"count_mismatch"}, "fail", "counts", "the manifests list"),
    ("a summary that counts one more row than the manifests count", {"records_mismatch"}, "fail", "counts", "the manifests count"),
    ("a DELETED manifest entry (a compacted file) is no live file", {"deleted_entry"}, "pass", None, ""),
    ("a live data file that no object holds", {"missing_file"}, "fail", "files_present", "no object holds"),
    ("a lease that the rerun keeps", {"keep_lease"}, "fail", "lease_released", "still held"),
    ("a bare release record", {"bare_release"}, "unproven", None, "lease: SchemaError"),
    ("a rerun that never commits", {"stall_rerun"}, "unproven", "lease_released", "has not ended"),
    ("a recovery snapshot that names the head before the rerun", {"committed_old_head"}, "fail", "recovery", "main is"),
    ("a recovery snapshot that names a metadata file that no object holds", {"committed_missing_metadata"}, "unproven", None, "recovery metadata"),
    ("a recovery snapshot whose tables are a list", {"committed_tables_list"}, "unproven", None, "recovery record.tables"),
    ("a recovery snapshot that names an older metadata file", {"committed_older_metadata"}, "fail", "recovery", "another head"),
    ("a recovery snapshot that names another table's metadata file", {"committed_other_table_metadata"}, "unproven", None, "recovery entry's metadata_file"),
    ("a recovery snapshot of schema 99", {"committed_schema_99"}, "unproven", None, "recovery record.schema"),
    ("a recovery snapshot that is a precommit one", {"committed_precommit"}, "unproven", None, "recovery record.kind"),
    ("a recovery snapshot of another run", {"committed_other_run"}, "unproven", None, "recovery record's run_id does not meet the run"),
    ("a recovery snapshot of a namespace that is no name", {"committed_foreign_namespace"}, "unproven", None, "recovery record.namespace"),
    ("a recovery snapshot with a backup digest that is no SHA-256", {"committed_digest"}, "unproven", None, "backup_sha256"),
    ("a ledger row that is not the rerun's snapshot set", {"ledger_wrong"}, "fail", "recovery", "ledger row"),
    ("a ledger that names the interrupted run", {"ledger_names_x"}, "fail", "recovery", "names the interrupted run"),
    ("ref IDs written as texts", {"text_ids"}, "unproven", None, "refs"),
    ("a row count that is no number", {"records_text"}, "unproven", None, "summary"),
]


def plants() -> Check:
    """Each fault that the publish or another writer can leave in the tables or the records: the verdict is never ``pass`` and names the check or the input."""
    checks: Check = {}
    for label, plant, word, check_name, fragment in PLANTS:
        bench, seen = finished(plant)
        result = seen["verdict"]
        ok = result.word == word and fragment in result.reasons and bench.unchanged
        if check_name is not None:
            ok = ok and result.checks().get(check_name) is (False if word == "fail" else None)
        if word == "pass":
            ok = clean(result)
        checks[f"{label}: {word}"] = ok
    return checks


def tampered(change: Callable[[Bench], object], plant: set[str] | None = None, point: str = "first_branch") -> Result:
    """A finished test, then a change to the world or to the answers of the reads, then the verdict."""
    bench = Bench(plant)
    walk(bench, point, until="rerun")
    change(bench)
    return bench.verdict()


def edit_object(bench: Bench, key: str, change: Callable[[Any], Any]) -> None:
    """Change the JSON document of an object in place: ``change`` mutates it and returns None, or returns the document to store."""
    document = json.loads(bench.world.bucket.objects[key])
    found = change(document)
    bench.world.bucket.set_fixture(key, document if found is None else found)


def current_file(bench: Bench, table: str = TABLES[0]) -> str:
    return f"lakehouse/gold/{table}/metadata/{meta_name(table, bench.world.tables[table].pointer)}"


def age_out_stops(bench: Bench) -> None:
    """ECS stops listing a stopped task an hour after it stopped."""
    bench.world.ecs.purge_after = 3600.0
    bench.world.sleep(7200)


def findings_state() -> Check:
    """The states that the earlier rounds found, each as a state case that gives ``fail`` or ``unproven``, never ``pass``."""
    checks: Check = {}
    first = TABLES[0]

    # round 1
    bench = Bench()
    bench.world.start(OTHER)  # a task of the baseline that no named run owns
    foreign_arn = next(iter(bench.world.ecs.tasks))
    bench.plan()
    bench.world.ecs.stop_task(cluster=CLUSTER, task=foreign_arn, reason="a user stopped it")
    bench.start()
    advance_to(bench.world, "first_branch")
    bench.world.ecs.stop_task(cluster=CLUSTER, task=bench.world.jobs[X].arn, reason=bench.token())
    bench.rerun()
    until_lease(bench.world, Y)
    settle(bench.world)
    tie(
        "r1_foreign_stop_ages_out",
        "a task of the baseline that a user stopped since: fail, naming it by what the test knows, never by its ARN",
        has(verdict := bench.verdict(), "fail", "a task of the baseline was stopped by a user since") and foreign_arn not in verdict.text,
        checks,
    )

    result = tampered(age_out_stops)
    tie(
        "r1_foreign_stop_ages_out",
        "the stopped task of the interrupted run left the ECS listing (ECS keeps it one hour): unproven, not pass",
        has(result, "unproven", "is not listed"),
        checks,
    )
    tie(
        "r2_erased_pause_stop",
        "a later verdict after the stop aged out never turns into a pass: unproven",
        result.word == "unproven" and not clean(result),
        checks,
    )

    bench, seen = finished(after={"stop": lambda w: setattr(w.ecs, "hidden", {"stoppedReason"})})
    tie(
        "r2_erased_pause_stop",
        "a stop whose reason ECS no longer shows: fail (its reason is not the token)",
        has(seen["verdict"], "fail", "not by this test's stop"),
        checks,
    )

    result = tampered(lambda b: setattr(b.world, "dag_active", False))
    tie(
        "r1_pause_before_post",
        "the DAG reads paused at the verdict: unproven, because a pause can leave a marked run queued",
        has(result, "unproven", "reads paused") and result.checks()["dag_active"] is None,
        checks,
    )

    def queue_behind_pause(b: Bench) -> None:
        b.world.queued[OTHER] = "x"
        b.world.dag_active = False

    result = tampered(queue_behind_pause)
    tie(
        "r1_pause_before_post",
        "a run queued behind a pause (not the named ones): fail for the unnamed run, never pass",
        never_pass(result) and not clean(result),
        checks,
    )
    bench = Bench()
    bench.setup_error = "Polaris refused the read-only principal (HTTP 401)"
    bench.plan()
    bench.setup_error = ""
    bench.plan_doc = {}
    bench.baseline.unlink(missing_ok=True)
    bench.plan()
    bench.setup_error = "Polaris refused the read-only principal (HTTP 401)"
    result = bench.verdict()
    tie(
        "r1_polaris_refusal",
        "a Polaris refusal in verdict: JSON unproven naming the setup, exit 5, nothing saved",
        has(result, "unproven", "setup: Refused") and result.code == 5,
        checks,
    )
    result = bench.check("start")
    tie("r1_polaris_refusal", "a Polaris refusal in check: JSON unproven, exit 5", has(result, "unproven", "setup: Refused") and result.code == 5, checks)

    result = tampered(lambda b: b.world.bucket.objects.pop(f"lakehouse/gold/{first}/data/s{b.world.tables[first].refs[MAIN]}-0.parquet"))
    tie(
        "r1_inherited_checks",
        "a data file that main lists and no object holds: fail",
        has(result, "fail", "no object holds") and result.checks()["files_present"] is False,
        checks,
    )
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, {"released": True}))
    tie(
        "r1_inherited_checks", "a bare release record {released: true}: unproven (schema), not a release", has(result, "unproven", "lease: SchemaError"), checks
    )
    result = tampered(lambda b: b.world.bucket.put(f"lakehouse/catalog_backups/catalog_committed_{Y}.json", {"run_id": OTHER, "state": "pending"}))
    tie(
        "r1_inherited_checks",
        "a foreign pending upload record where the recovery snapshot belongs: unproven (schema)",
        has(result, "unproven", "recovery record"),
        checks,
    )
    result = tampered(
        lambda b: edit_object(b, current_file(b), lambda d: d["refs"].update(scratch={"snapshot-id": d["snapshots"][0]["snapshot-id"], "type": "branch"}) or d)
    )
    tie("r1_inherited_checks", "an extra branch on a table: fail (a branch of no test)", never_pass(result) and not clean(result), checks)
    listed, _ = finished()
    listed_keys = {key for call, key in listed.keys if call == "list_object_versions"}
    expected_keys = expected_version_keys(listed)
    tie(
        "r1_orphans_gate",
        "orphan files are not read at all: no orphan check, no list_objects, and list_object_versions asks exactly the lease, live data-file, "
        "manifest, manifest-list and walked metadata keys of the fixture",
        "orphans" not in pf.CHECKS
        and [name for name in pf.S3_READS if name.startswith("list")] == ["list_object_versions"]
        and listed_keys == expected_keys
        and not any(call.startswith("list_objects") for call, _ in listed.keys),
        checks,
    )
    for kind, extra in (("parquet", f"lakehouse/gold/{first}/data/orphan.parquet"), ("avro", f"lakehouse/gold/{first}/metadata/orphan.avro")):
        tie(
            "r1_orphans_gate",
            f"an extra .{kind} version listing is not the expected key set, so the gate above fails on it",
            listed_keys | {extra} != expected_keys and extra not in expected_keys,
            checks,
        )

    # round 2
    def append_to_branch_of_x(b: Bench) -> None:
        table = b.world.tables[TABLES[0]]
        table.refs[f"publish_{X}"] = b.world.snapshot(table, files=1, records=10, parent=table.refs[f"publish_{X}"]).snapshot_id
        b.world.write(table)

    result = tampered(append_to_branch_of_x)
    tie(
        "r2_foreign_snapshot_excused",
        "a second snapshot on the interrupted run's own branch (another writer's) is not excused as the run's: fail",
        has(result, "fail", "holds 2 new snapshots") and result.checks()["no_extra_snapshot"] is False,
        checks,
    )
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, {"token": BASE_LEASE_TOKEN, "expires_at": 0, "released": True}))
    tie(
        "r2_baseline_release",
        "the baseline's own release record still on the lease: fail (nothing released it since)",
        has(result, "fail", "the baseline's") and result.checks()["lease_released"] is False,
        checks,
    )
    result = tampered(lambda b: setattr(b.world, "plant", {"deleted_entry"}), plant={"deleted_entry"})
    tie("r2_deleted_entry", "a DELETED manifest entry is not a live file: the file and count checks pass", clean(result), checks)
    result = tampered(lambda b: b.world.bucket.put(f"lakehouse/catalog_backups/catalog_committed_{Y}.json", "{not json"))
    tie("r2_malformed_recovery", "a recovery record that is not JSON: unproven", has(result, "unproven", "recovery record"), checks)
    result = tampered(
        lambda b: edit_object(b, f"lakehouse/catalog_backups/catalog_committed_{Y}.json", lambda d: d["publish_run"].update(backup_sha256="d" * 63))
    )
    tie("r2_malformed_recovery", "a SHA-256 in the recovery record that has 63 digits: unproven", has(result, "unproven", "backup_sha256"), checks)
    result = tampered(lambda b: edit_object(b, f"lakehouse/catalog_backups/catalog_committed_{Y}.json", lambda d: d.pop("publish_run") and d))
    tie(
        "r2_malformed_recovery",
        "a recovery record without its schema fields (publish_run): unproven, naming the missing key",
        has(result, "unproven", "missing key 'publish_run'"),
        checks,
    )

    # round 3
    result = tampered(
        lambda b: edit_object(
            b,
            f"lakehouse/catalog_backups/catalog_committed_{Y}.json",
            lambda d: d["tables"][first].update(metadata_file=d["tables"][first]["metadata_file"].replace("00003", "00099")),
        )
    )
    tie(
        "r3_old_recovery",
        "a recovery record naming a metadata file that no object holds: unproven, naming the input",
        has(result, "unproven", f"recovery metadata {first}"),
        checks,
    )
    bench, seen = finished({"committed_old_head"})
    tie(
        "r3_old_recovery",
        "a recovery record naming the head before the rerun: fail on the recovery check",
        has(seen["verdict"], "fail", "main is") and seen["verdict"].checks()["recovery"] is False,
        checks,
    )
    bench = Bench({"extra_snapshot"})
    walk(bench, until="rerun")
    bench.broken["get_object"] = lambda a, k: str(k.get("Key", "")) == current_file(bench)
    result = bench.verdict()
    tie(
        "r3_erased_by_failed_read",
        "an extra snapshot that the catalog shows and a metadata file that cannot be read: suspected on the snapshots, the agreement of the reads unproven",
        has(result, SUSPECTED) and check_is(result, "one_publish", SUSPECTED) and result.checks()["reads_agree"] is None,
        checks,
    )
    bench = Bench({"keep_lease"})
    walk(bench, until="rerun")
    bench.broken["describe_tasks"] = lambda a, k: True
    result = bench.verdict()
    tie(
        "r3_erased_by_failed_read",
        "the rerun keeps the lease while the task listing cannot be read: suspected (the lease), the task checks unproven",
        has(result, SUSPECTED) and check_is(result, "lease_released", SUSPECTED) and result.checks()["tasks_marked"] is None,
        checks,
    )
    bench = Bench({"extra_snapshot"})
    walk(bench, until="rerun")
    bench.broken["get_object"] = lambda a, k: str(k.get("Key", "")).endswith("-m0.avro")
    result = bench.verdict()
    tie(
        "r5_extra_snapshot_lost",
        "a verified extra snapshot and an unreadable manifest in one verdict: suspected on the snapshots, unproven on the manifests",
        has(result, SUSPECTED) and check_is(result, "one_publish", SUSPECTED) and result.checks()["counts"] is None,
        checks,
    )
    tie(
        "r3_inventory_deadline",
        "there is no optional inventory: the verdict has one bound for every read",
        not hasattr(pf, "INVENTORY_SECONDS") and not hasattr(pf, "orphans"),
        checks,
    )

    # round 3-4
    result = tampered(
        lambda b: b.world.bucket.put(
            LEASE_KEY,
            {
                "run_id": Y,
                "layer": "gold",
                "namespace": "gold",
                "token": "1" * 32,
                "expires_at": b.world.now - 10,
                "expires_utc": pf.lease_utc(b.world.now - 10),
            },
        )
    )
    tie("r3_expired_lease", "an expired held lease is no release: fail", has(result, "fail", "still held"), checks)
    result = tampered(
        lambda b: b.world.bucket.put(
            LEASE_KEY, {"run_id": Y, "layer": "silver", "namespace": "silver", "token": "1" * 32, "expires_at": 10**30, "expires_utc": "2027-01-01T00:00:00Z"}
        )
    )
    tie(
        "r4_misc",
        "a silver lease with a huge integer expiry: unproven (the expiry is out of range), never a gold release",
        has(result, "unproven", "lease: SchemaError"),
        checks,
    )
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, '{"token": "' + "1" * 32 + '", "expires_at": Infinity, "released": true}'))
    tie("r4_misc", "an infinite expiry in a release record: unproven", has(result, "unproven", "lease"), checks)
    tie(
        "r5_strand_empty_huge",
        "a huge integer expiry in a held lease: unproven, no crash",
        has(
            tampered(
                lambda b: b.world.bucket.put(
                    LEASE_KEY,
                    '{"run_id": "'
                    + Y
                    + '", "layer": "gold", "namespace": "gold", "token": "'
                    + "1" * 32
                    + '", "expires_at": 1'
                    + "0" * 400
                    + ', "expires_utc": "2027-01-01T00:00:00Z"}',
                )
            ),
            "unproven",
            "lease",
        ),
        checks,
    )
    bench = Bench({"stall_rerun"})
    walk(bench, until="rerun")
    result = bench.verdict()
    tie(
        "r4_misc",
        "the runs listing's pause and a run that has not ended are read from the listing itself: unproven while the rerun runs",
        result.word in ("unproven", "fail") and result.checks()["runs_settled"] is None,
        checks,
    )
    result = tampered(
        lambda b: setattr(b, "tamper", {"airflow": lambda done: CompletedProcess(done.args, 0, done.stdout.strip().splitlines()[-1] + "\nextra", "")})
    )
    tie(
        "r5_split_listing",
        "a run listing with a second line after the JSON: the last line is no JSON, unproven",
        has(result, "unproven", "run listing"),
        checks,
    )
    result = tampered(lambda b: setattr(b, "tamper", {"airflow": lambda done: CompletedProcess(done.args, 0, done.stdout.strip().splitlines()[-1][:-5], "")}))
    tie("r5_split_listing", "a run listing cut short: unproven", has(result, "unproven", "run listing"), checks)

    # recovery metadata, heads and the older main
    bench = Bench()
    walk(bench, until="rerun")
    table = bench.world.tables[first]
    older = table.snapshots[0].snapshot_id
    document = json.loads(bench.world.bucket.objects[current_file(bench)])
    document["current-snapshot-id"] = older
    bench.world.bucket.put(f"lakehouse/gold/{first}/metadata/{meta_name(first, 98)}", document)
    edit_object(
        bench,
        f"lakehouse/catalog_backups/catalog_committed_{Y}.json",
        lambda d: d["tables"][first].update(metadata_file=f"s3://{BUCKET}/lakehouse/gold/{first}/metadata/{meta_name(first, 98)}") or d,
    )
    result = bench.verdict()
    tie(
        "r5_conflicting_head",
        "recovery metadata whose current snapshot conflicts with its main ref: fail",
        has(result, "fail", "another head than the record"),
        checks,
    )
    bench = Bench()
    walk(bench, until="rerun")
    bench.tamper["load"] = lambda name, answer: {**answer, "metadata": {**answer["metadata"], "current-snapshot-id": older}} if name == first else answer
    result = bench.verdict()
    tie(
        "r5_conflicting_head",
        "the catalog's current snapshot is not its refs.main: fail on the agreement of the reads",
        has(result, "fail", "current-snapshot-id is not refs.main in the catalog"),
        checks,
    )

    def roll_back(b: Bench) -> None:
        t = b.world.tables[first]
        t.refs[MAIN] = t.snapshots[0].snapshot_id
        b.world.write(t)

    result = tampered(roll_back)
    tie(
        "r6_older_main_agree",
        "the catalog and the file both hold an older main: fail (the recovery record names the newer head, the publish moved no head)",
        result.word == "fail" and result.checks()["recovery"] is False,
        checks,
    )
    tie(
        "r4_older_metadata",
        "a recovery record naming an older metadata file: fail",
        has(finished({"committed_older_metadata"})[1]["verdict"], "fail", "another head"),
        checks,
    )
    return checks


def put_bytes(key: str, data: bytes | str, bench: Bench) -> None:
    bench.world.bucket.set_fixture(key, data)


def put_payload(key_of_bench: Callable[[Bench], str], data: bytes | str, bench: Bench) -> None:
    bench.world.bucket.set_fixture(key_of_bench(bench), data)


def manifest_keys(bench: Bench, table: str = TABLES[0]) -> tuple[str, str]:
    """The manifest list and the manifest that main of the table names."""
    main = bench.world.tables[table].refs[MAIN]
    base = f"lakehouse/gold/{table}/metadata"
    return f"{base}/snap-{main}-1.avro", f"{base}/{main}-m0.avro"


def damaged_inputs() -> Check:
    """Bytes that do not parse, parse to another type or to a value out of range: ``unproven`` or ``fail`` with the input named, never a crash or a pass."""
    checks: Check = {}
    first = TABLES[0]
    whole = Bench()
    walk(whole, until="rerun")
    listing_key, manifest_key = manifest_keys(whole)

    def meta_of(bench: Bench) -> str:
        return current_file(bench, first)

    result = tampered(lambda b: b.world.bucket.set_fixture(meta_of(b), b""))
    tie(
        "r5_strand_empty_huge",
        "an empty payload where the metadata file belongs: unproven, no pass",
        has(result, "unproven", f"metadata {first}") and result.code == 5,
        checks,
    )
    result = tampered(lambda b: b.world.bucket.put(f"lakehouse/catalog_backups/catalog_committed_{Y}.json", b""))
    tie("r5_strand_empty_huge", "an empty recovery record: unproven", has(result, "unproven", "recovery record"), checks)
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, b""))
    tie("r5_strand_empty_huge", "an empty lease object: unproven", has(result, "unproven", "lease"), checks)
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, "{}"))
    tie("r5_strand_empty_huge", "an empty lease object {}: unproven (missing keys)", has(result, "unproven", "lease: SchemaError"), checks)
    for label, payload in (("a JSON array []", "[]"), ("a JSON object {}", "{}"), ("a JSON null", "null"), ("a JSON string", '"x"'), ("a number", "7")):
        result = tampered(partial(put_payload, meta_of, payload))
        tie(
            "r6_array_object_values",
            f"{label} where the metadata file belongs: unproven with the field path, no TypeError",
            has(result, "unproven", f"metadata {first}: SchemaError") and result.code == 5,
            checks,
        )

    def patch(change: Callable[[dict[str, Any]], Any]) -> Result:
        def edited(document: dict[str, Any]) -> dict[str, Any]:
            change(document)
            return document

        return tampered(lambda b: edit_object(b, meta_of(b), edited))

    huge = patch(lambda d: d["snapshots"][-1].update({"snapshot-id": 10**40}))
    tie(
        "r5_strand_empty_huge",
        "a snapshot ID of 10**40 in the metadata file: unproven (out of range), no crash",
        has(huge, "unproven", f"metadata {first}: SchemaError") and huge.code == 5,
        checks,
    )
    result = patch(lambda d: d.update({"current-snapshot-id": True}))
    tie("r6_malformed_main", "a boolean as the current snapshot ID: unproven (a boolean is no integer)", has(result, "unproven", "current-snapshot-id"), checks)
    result = patch(lambda d: d["refs"].update(main={"snapshot-id": str(d["current-snapshot-id"]), "type": "branch"}))
    tie(
        "r6_malformed_main",
        "refs.main as a text while the current ID is right: unproven, it never falls back to the current ID",
        has(result, "unproven", "refs['main']['snapshot-id']") or has(result, "unproven", "SchemaError"),
        checks,
    )
    result = patch(lambda d: d["refs"].update(main="9"))
    tie("r6_malformed_main", "refs.main as a text instead of an object: unproven", has(result, "unproven", "SchemaError"), checks)
    result = patch(lambda d: d["refs"].pop("main"))
    tie(
        "r6_malformed_main",
        "no refs.main at all: unproven (the file has no main, so it is not read whole), never a pass on the current ID",
        has(result, "unproven", "names no main snapshot") and not result.doc.get("fails"),
        checks,
    )
    result = patch(lambda d: d["refs"]["main"].update({"snapshot-id": d["snapshots"][0]["snapshot-id"]}))
    tie(
        "r6_older_main_agree",
        "the metadata file's refs.main older than its current ID: fail",
        has(result, "fail", "current-snapshot-id is not refs.main"),
        checks,
    )
    result = patch(lambda d: d.update({"snapshots": {}}))
    tie("r6_array_object_values", "snapshots as an object {}: unproven", has(result, "unproven", "snapshots"), checks)
    result = patch(lambda d: d["snapshots"].append(d["snapshots"][-1]))
    checks["a snapshot listed twice: unproven (never a pass)"] = never_pass(result) and result.word != "pass"

    list_bytes = whole.world.bucket.objects[listing_key]
    manifest = whole.world.bucket.objects[manifest_key]
    for label, data in {
        "cut after 150 bytes": list_bytes[:150],
        "cut in its block": list_bytes[: len(list_bytes) - 20],
        "cut to one byte": list_bytes[:1],
        "empty": b"",
    }.items():
        result = tampered(partial(put_bytes, listing_key, data))
        tie("r6_damaged_avro", f"a manifest list {label}: never a pass", result.word in ("unproven", "fail") and result.code in (1, 5), checks)
    header_only = fastavro_header_only(list_bytes)
    result = tampered(lambda b: b.world.bucket.set_fixture(listing_key, header_only))
    tie(
        "r6_cut_manifest_list",
        "a manifest list cut right after its header (no manifest): unproven, the list cannot be told from one cut after its header",
        has(result, "unproven", "cannot be told from a list cut") and result.checks()["counts"] is None and not result.doc.get("fails"),
        checks,
    )
    for label, data in {"cut in its block": manifest[: len(manifest) - 15], "cut to the header": fastavro_header_only(manifest), "empty": b""}.items():
        result = tampered(partial(put_bytes, manifest_key, data))
        tie("r6_damaged_avro", f"a manifest {label}: never a pass", result.word in ("unproven", "fail"), checks)
    flipped = bytearray(manifest)
    flipped[len(flipped) // 2] ^= 0xFF
    result = tampered(lambda b: b.world.bucket.set_fixture(manifest_key, bytes(flipped)))
    tie(
        "r6_damaged_avro",
        "a manifest with a damaged block (one byte flipped): never a pass, no crash",
        result.word in ("unproven", "fail") and result.code in (1, 5),
        checks,
    )
    flipped = bytearray(list_bytes)
    flipped[len(flipped) // 2] ^= 0xFF
    result = tampered(lambda b: b.world.bucket.set_fixture(listing_key, bytes(flipped)))
    tie(
        "r6_damaged_avro", "a manifest list with a damaged block: never a pass, no crash", result.word in ("unproven", "fail") and result.code in (1, 5), checks
    )
    result = tampered(lambda b: b.world.bucket.set_fixture(f"lakehouse/gold/{first}/metadata/{b.world.tables[first].refs[MAIN]}-m0.avro", b"NOTAVRO"))
    tie(
        "r4_misc",
        "a historical manifest that is no Avro (a malformed one): unproven for the table, and the other tables still judged",
        result.word in ("unproven", "fail") and result.checks()["reads_agree"] is True,
        checks,
    )

    # locations, sizes, kinds and refusals of the object store
    bench = Bench()
    walk(bench, until="rerun")
    with mock.patch.object(pf, "MAX_OBJECT", 200):
        big = bench.verdict()
    checks["an object larger than the read bound: unproven, naming the failure"] = has(big, "unproven", f"metadata {first}: ValueError")
    bench.denied["head_object"] = lambda a, k: True
    result = bench.verdict()
    checks["a data file existence read that S3 refuses (AccessDenied, not a 404): unproven, never 'no object holds it'"] = (
        has(result, "unproven", "data files") and "no object holds" not in result.reasons and result.checks()["files_present"] is None
    )
    bench.denied.clear()
    other = TABLES[1]
    bench.tamper["load"] = lambda name, answer: {**answer, "metadata-location": f"s3://{BUCKET}/{current_file(bench, other)}"} if name == first else answer
    checks["a catalog answer that names another table's metadata file: unproven"] = has(
        bench.verdict(), "unproven", f"catalog {first}: Unshown: the catalog answer's"
    )
    bench.tamper["load"] = lambda name, answer: (
        {**answer, "metadata-location": answer["metadata-location"].replace(BUCKET, "other-bucket")} if name == first else answer
    )
    checks["a catalog answer that names an object of another bucket: unproven"] = has(
        bench.verdict(), "unproven", f"catalog {first}: Unshown: the catalog answer's"
    )
    bench.tamper.clear()
    bench.world.bucket.set_fixture(
        listing_key, avro_bytes(LIST_SCHEMA, [record | {"content": 1} for record in avro_records(bench.world.bucket.objects[listing_key])])
    )
    checks["a manifest list that names a delete manifest (content 1): unproven, the tool counts data files only"] = has(
        bench.verdict(), "unproven", f"manifests {first}: ValueError"
    )

    held = {"run_id": Y, "layer": "gold", "namespace": "gold", "token": "1" * 32, "expires_utc": "2027-01-01T00:00:00Z"}
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, json.dumps({**held, "expires_at": True})))
    tie(
        "r4_misc",
        "a boolean as the expiry of a held lease: unproven (a boolean is no number), never a held-or-released judgement",
        has(result, "unproven", "lease"),
        checks,
    )
    twin = Bench()
    walk(twin, until="rerun")
    twin_key = current_file(twin, first)
    text = twin.world.bucket.objects[twin_key].decode()
    twin.world.bucket.set_fixture(twin_key, text.replace('"format-version": 2', '"format-version": 2, "format-version": 2', 1))
    checks["an object with a duplicate key (the last would win): unproven, naming the failure"] = has(
        twin.verdict(), "unproven", f"metadata {first}: SchemaError: metadata {first}: a key is named twice"
    )

    def launcher_fails(b: Bench) -> None:
        b.tamper["airflow"] = lambda done: CompletedProcess(done.args, 1, done.stdout, "refused")

    checks["a launcher that exits with an error after printing a good listing: unproven"] = has(
        tampered(launcher_fails), "unproven", "run listing: RuntimeError"
    )
    result = patch(lambda d: d["refs"].update({"BAD KEY": d["refs"]["main"]}))
    checks["a ref name out of form in the metadata file (a map key): unproven"] = has(result, "unproven", f"metadata {first}: SchemaError", "key")
    result = tampered(lambda b: edit_object(b, f"lakehouse/catalog_backups/catalog_committed_{Y}.json", lambda d: d["snapshot_set"].update({"Bad Table": 1})))
    checks["a table name out of form in the recovery record's snapshot set: unproven"] = has(result, "unproven", "recovery record.snapshot_set", "key")

    def crash(scene: pf.Scene, judge: pf.Judge) -> None:
        raise RuntimeError("a rule bug")

    bench = Bench()
    walk(bench, until="rerun")
    with mock.patch.dict(pf.RULES, {"counts": crash}):
        result = bench.verdict()
    checks["a rule that raises is unproven with its type and name, and its check reads null, never true"] = (
        has(result, "unproven", "rule counts: RuntimeError") and result.checks()["counts"] is None and not clean(result)
    )

    def roll_file_back(document: dict[str, Any]) -> None:
        older = document["snapshots"][0]["snapshot-id"]
        document["current-snapshot-id"] = older
        document["refs"]["main"]["snapshot-id"] = older

    result = patch(roll_file_back)
    tie(
        "r6_older_main_agree",
        "the metadata file holds an older main (consistent in itself) than the catalog: fail on the agreement of the two reads",
        has(result, "fail", "the catalog and the metadata file it names differ in") and result.checks()["reads_agree"] is False,
        checks,
    )

    def no_main_anywhere(b: Bench) -> None:
        def drop(document: dict[str, Any]) -> dict[str, Any]:
            document["refs"].pop("main")
            return document

        edit_object(b, meta_of(b), drop)
        b.tamper["load"] = lambda name, answer: {**answer, "metadata": drop(answer["metadata"])} if name == first else answer

    result = tampered(no_main_anywhere)
    tie(
        "r6_malformed_main",
        "no refs.main in the catalog and in the file, current ID present: unproven (main is never taken from the current ID)",
        has(result, "unproven", "names no main snapshot") and not result.doc.get("fails"),
        checks,
    )

    def stale_length(b: Bench) -> None:
        records = avro_records(b.world.bucket.objects[listing_key])
        b.world.bucket.set_fixture(listing_key, avro_bytes(LIST_SCHEMA, [record | {"manifest_length": record["manifest_length"] + 1} for record in records]))

    result = tampered(stale_length)
    checks["a manifest of another size than its manifest list says: unproven, an unread manifest"] = (
        has(result, "unproven", "not the length that the manifest list declares") and result.checks()["counts"] is None and not result.doc.get("fails")
    )

    def orphan_root(b: Bench) -> None:
        table = b.world.tables[first]
        table.snapshots.append(Snapshot(9001, None, 1, 10))
        table.refs[MAIN] = 9001
        b.world.write(table)

    result = tampered(orphan_root)
    checks["a main whose history does not reach the baseline's main: fail on the history"] = result.checks()["history"] is False and result.word == "fail"

    def unreferenced(b: Bench) -> None:
        table = b.world.tables[first]
        b.world.snapshot(table, files=1, records=10, parent=table.refs[MAIN])
        b.world.write(table)

    result = tampered(unreferenced)
    checks["a new snapshot that no ref holds: fail (neither main nor a publish branch of this test holds it)"] = (
        has(result, "fail", "neither main nor a publish branch") and result.checks()["no_extra_snapshot"] is False
    )

    def rerun_failed(b: Bench) -> None:
        b.tamper["airflow"] = lambda done: CompletedProcess(done.args, 0, done.stdout.replace('"state": "success"', '"state": "failed"'), "")

    result = tampered(rerun_failed)
    checks["a rerun that the listing shows failed: fail"] = has(result, "fail", "the rerun did not succeed") and result.checks()["runs_settled"] is False

    def first_succeeded(b: Bench) -> None:
        b.tamper["airflow"] = lambda done: CompletedProcess(done.args, 0, done.stdout.replace('"state": "failed"', '"state": "success"'), "")

    result = tampered(first_succeeded)
    checks["an interrupted run that the listing shows as success: fail (the stop did not interrupt it)"] = has(result, "fail", "the stop did not interrupt it")

    def stray_task(b: Bench) -> None:
        job = b.world.start(OTHER)
        b.world.ecs.finish(job.arn)

    result = tampered(stray_task)
    checks["a task of the job for a run that is not one of the two: fail"] = (
        has(result, "fail", "not one of the two named runs") and result.checks()["tasks_marked"] is False
    )

    def foreign_writer(b: Bench) -> None:
        table = b.world.tables[TABLES[1]]
        table.refs[MAIN] = b.world.snapshot(table, files=1, records=10, parent=table.refs[MAIN]).snapshot_id
        b.world.write(table)

    stepping = Bench()
    stepping.plan()
    stepping.begin()
    foreign_writer(stepping)
    checks["check start after another writer moved a table's main: unexpected, naming the move"] = has(
        stepping.check("start"), "unexpected", "main moved from the baseline"
    )

    wrong_deployment = Bench()
    walk(wrong_deployment, until="rerun")
    document = json.loads(wrong_deployment.baseline.read_text())
    wrong_deployment.baseline.write_text(json.dumps({**document, "namespace": "silver"}))
    checks["a baseline of another deployment (namespace silver): unproven, nothing read"] = has(wrong_deployment.verdict(), "unproven", "setup: Refused")

    # a key outside the closed schema of each input
    result = patch(lambda d: d.update({"zz_extra": 1}))
    checks["a key outside the schema in the metadata file: unproven, naming the input and the path, never the key"] = (
        has(result, "unproven", f"metadata {first}: SchemaError", "a key outside the schema") and "zz_extra" not in result.text
    )
    result = tampered(lambda b: edit_object(b, f"lakehouse/catalog_backups/catalog_committed_{Y}.json", lambda d: d.update({"zz_extra": 1})))
    checks["a key outside the schema in the recovery record: unproven"] = has(result, "unproven", "recovery record", "a key outside the schema")
    result = tampered(lambda b: edit_object(b, LEASE_KEY, lambda d: d.update({"zz_extra": 1})))
    checks["a key outside the schema in the lease: unproven"] = has(result, "unproven", "lease", "no allowed form matches")

    def extra_in_answer(b: Bench) -> None:
        b.tamper["load"] = lambda name, answer: {**answer, "zz_extra": 1}

    result = tampered(extra_in_answer)
    checks["a key outside the schema in the catalog's answer: unproven"] = has(result, "unproven", "catalog", "a key outside the schema")
    result = tampered(
        lambda b: b.tamper.__setitem__(
            "airflow", lambda done: CompletedProcess(done.args, 0, json.dumps({**json.loads(done.stdout.strip().splitlines()[-1]), "zz_extra": 1}) + "\n", "")
        )
    )
    checks["a key outside the schema in the run listing: unproven"] = has(result, "unproven", "run listing", "a key outside the schema")
    bench = Bench()
    walk(bench, until="rerun")
    document = json.loads(bench.baseline.read_text())
    bench.baseline.write_text(json.dumps({**document, "zz_extra": 1}))
    checks["a key outside the schema in the baseline: unproven, for check and verdict"] = (
        has(bench.verdict(), "unproven", "baseline: SchemaError", "a key outside the schema") and bench.check("rerun").word == "unproven"
    )

    # listings of ECS
    bench = Bench()
    walk(bench, until="rerun")
    bench.tamper["list_tasks"] = lambda reply, kw: {key: value for key, value in reply.items() if key != "taskArns"}
    result = bench.verdict()
    tie("class2_missing_token", "an ECS task listing without its taskArns: unproven, no KeyError", has(result, "unproven", "task listing"), checks)
    bench.tamper["list_tasks"] = lambda reply, kw: {**reply, "nextToken": 7}
    tie("class2_missing_token", "an ECS listing whose continuation token is no text: unproven", has(bench.verdict(), "unproven", "task listing"), checks)
    bench.tamper["list_tasks"] = lambda reply, kw: {**reply, "nextToken": ""}
    result = bench.verdict()
    tie(
        "class2_missing_token",
        "an ECS listing whose continuation token is empty: unproven or complete, never a crash",
        result.word in ("pass", "unproven", "fail") and bool(result.doc),
        checks,
    )
    bench.tamper.clear()
    bench.tamper["describe_tasks"] = lambda reply, kw: {**reply, "tasks": reply["tasks"][:-1]}
    tie(
        "r4_lost_facts",
        "a described task list that leaves a listed task out: unproven (the task could not be described)",
        has(bench.verdict(), "unproven", "task list"),
        checks,
    )
    bench.tamper["describe_tasks"] = lambda reply, kw: {**reply, "failures": [{"arn": "x", "reason": "MISSING"}]}
    tie("r4_lost_facts", "a describe failure: unproven", has(bench.verdict(), "unproven", "task list"), checks)
    bench.tamper.clear()
    bench.broken["list_tasks"] = lambda a, k: k.get("desiredStatus") == "RUNNING"
    result = bench.verdict()
    tie(
        "r4_lost_facts",
        "the RUNNING listing fails while the STOPPED listing is read: unproven, and the stopped task is still judged",
        result.word == "unproven" and "task list RUNNING" in result.reasons,
        checks,
    )

    # run listing
    bench = Bench()
    walk(bench, until="rerun")
    bench.world.extra_runs[OTHER] = ("success", None)
    result = bench.verdict()
    tie("r4_lost_facts", "a run of the DAG that is not one of the two named: fail", has(result, "fail", "not one of the two named runs"), checks)
    bench.world.extra_runs[OTHER] = ("failed", OTHER_TOKEN)
    tie("r4_lost_facts", "a run that carries another test's token: fail", has(bench.verdict(), "fail", "not one of the two named runs"), checks)
    bench.world.extra_runs.clear()
    bench.world.notes[Y] = "someone else's note"
    tie("r4_lost_facts", "the rerun without this test's token as its note: fail", has(bench.verdict(), "fail", "does not carry this test's token"), checks)
    return checks


def committed_key(run: str = Y) -> str:
    return f"lakehouse/catalog_backups/catalog_committed_{run}.json"


def serve_listing_with(bench: Bench, change: Callable[[dict[str, Any]], object]) -> None:
    """Change the run listing that the tool's one Airflow command prints: ``change`` edits the parsed document in place."""

    def alter(done: CompletedProcess[str]) -> CompletedProcess[str]:
        listing = json.loads(done.stdout)
        change(listing)
        return CompletedProcess(done.args, done.returncode, json.dumps(listing) + "\n", done.stderr)

    bench.tamper["airflow"] = alter


def lease_listing(bench: Bench, change: Callable[[dict[str, Any]], object]) -> None:
    """Change the version listing of the lease key that S3 answers: ``change`` edits a copy of the reply in place."""

    def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        found = copy.deepcopy(reply)
        if keywords.get("Prefix") == LEASE_KEY:
            change(found)
        return found

    bench.tamper["list_object_versions"] = alter


def baseline_fifo(bench: Bench, *argv: str) -> Result | None:
    """A command over a FIFO at the baseline path, in a thread: None when it has not answered within five seconds."""
    path = bench.folder / "fifo"
    if not path.exists():
        os.mkfifo(path)
    found: list[Result] = []
    worker = threading.Thread(target=lambda: found.append(bench.tool(*argv, "--baseline", str(path))), daemon=True)
    worker.start()
    worker.join(5.0)
    if worker.is_alive():
        with contextlib.suppress(OSError):  # a writer that opens and closes the FIFO ends a read that blocks on it
            os.close(os.open(path, os.O_WRONLY | os.O_NONBLOCK))
        worker.join(5.0)
        return None
    return found[0] if found else None


def trail_reply(bench: Bench, change: Callable[[dict[str, Any], dict[str, Any]], object]) -> None:
    """Change CloudTrail's answer: ``change`` edits each event and its parsed record in place, and the record is written back into the event."""

    def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        found = copy.deepcopy(reply)
        for event in found.get("Events", []):
            record = json.loads(event["CloudTrailEvent"])
            change(event, record)
            event["CloudTrailEvent"] = json.dumps(record)
        return found

    bench.tamper["lookup_events"] = alter


def token_stop(bench: Bench, change: Callable[[dict[str, Any], dict[str, Any]], object]) -> None:
    """Change the CloudTrail event of the test's own StopTask call (the one whose reason is the token)."""

    def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
        if record["requestParameters"].get("reason") == bench.token():
            change(event, record)

    trail_reply(bench, edit)


def stop_at(seconds: float) -> Callable[[dict[str, Any], dict[str, Any]], None]:
    def change(event: dict[str, Any], record: dict[str, Any]) -> None:
        event["EventTime"] = utc(seconds)
        record["eventTime"] = utc(seconds).isoformat().replace("+00:00", "Z")

    return change


def in_turn[T](*changes: Callable[[T], object]) -> Callable[[T], None]:
    """One change that makes each of ``changes`` in turn."""

    def change(subject: T) -> None:
        for step in changes:
            step(subject)

    return change


def drop_task_of_x(bench: Bench) -> None:
    """ECS no longer lists the interrupted run's task (it keeps a stopped task one hour)."""
    bench.world.ecs.tasks.pop(bench.world.jobs[X].arn)


def retention() -> Check:
    """The stop of the interrupted run's task read from CloudTrail (LookupEvents keeps 90 days), with ECS as a second, agreeing read while it lists the task.
    No StopTask call of the test, more than one, a call that failed, a caller outside the test's operator or two reads that disagree give unproven."""
    checks: Check = {}
    result = tampered(drop_task_of_x)
    tie(
        "r7_retention",
        "the interrupted run's task left the ECS listing and CloudTrail holds the test's one StopTask call by the operator: pass",
        clean(result),
        checks,
    )
    result = tampered(in_turn(drop_task_of_x, lambda b: b.world.trail.events.clear()))
    tie(
        "r7_retention",
        "the task left the ECS listing and CloudTrail holds no StopTask call of it: unproven",
        has(result, "unproven", "no StopTask call") and result.checks()["stop_in_publish"] is None,
        checks,
    )
    result = tampered(lambda b: b.world.ecs.stop_task(cluster=CLUSTER, task=b.world.jobs[X].arn, reason=b.token()))
    tie("r7_retention", "two StopTask calls of the interrupted run's task: unproven", has(result, "unproven", "more than one StopTask call"), checks)
    result = tampered(in_turn(lambda b: b.world.ecs.stop_task(cluster=CLUSTER, task=b.world.jobs[X].arn, reason=b.token()), drop_task_of_x))
    tie(
        "r7_retention",
        "two StopTask calls with the token, the task gone from the ECS listing: unproven",
        has(result, "unproven", "more than one StopTask call"),
        checks,
    )
    bench, seen = finished(after={"start": lambda w: setattr(w, "caller", OTHER_CALLER)})
    tie(
        "r7_retention",
        "the StopTask call made by a caller that is not the test's operator: unproven",
        has(seen["verdict"], "unproven", "outside the test's operator") and seen["verdict"].checks()["stop_in_publish"] is None,
        checks,
    )
    result = tampered(lambda b: token_stop(b, lambda event, record: record.update(errorCode="AccessDenied", errorMessage="stand-in")))
    tie("r7_retention", "the test's StopTask call recorded as failed: unproven", has(result, "unproven", "failed"), checks)
    result = tampered(lambda b: token_stop(b, lambda event, record: event.update(EventTime=utc(START))))
    tie(
        "r7_retention",
        "the two reads of the StopTask event (its listed time and its record's time) disagree: unproven",
        has(result, "unproven", "disagree"),
        checks,
    )

    def late_in_ecs(b: Bench) -> None:
        def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            found = copy.deepcopy(reply)
            for task in found.get("tasks", []):
                if task["taskArn"] == b.world.jobs[X].arn:
                    task["stoppedAt"] = utc(task["stoppedAt"].timestamp() + 2000.0)
            return found

        b.tamper["describe_tasks"] = alter

    result = tampered(late_in_ecs)
    tie(
        "r7_retention",
        "ECS's stop time of the task and CloudTrail's StopTask time disagree: unproven",
        has(result, "unproven", "ECS stop time") and result.checks()["stop_in_publish"] is None,
        checks,
    )
    bench = Bench()
    walk(bench, until="rerun")
    bench.broken["lookup_events"] = lambda a, k: True
    result = bench.verdict()
    tie(
        "r7_retention",
        "CloudTrail cannot be read: unproven on the stop",
        has(result, "unproven", "stop calls") and result.checks()["stop_in_publish"] is None,
        checks,
    )
    bench = Bench()
    bench.plan()
    bench.begin()
    advance_to(bench.world, "first_branch")
    bench.world.ecs.stop_task(cluster=CLUSTER, task=bench.world.jobs[X].arn, reason="another actor")
    bench.rerun()
    until_lease(bench.world, Y)
    settle(bench.world)
    listed = bench.verdict()
    drop_task_of_x(bench)
    result = bench.verdict()
    tie(
        "r1_foreign_stop_ages_out",
        "a foreign stop of the interrupted run's task: fail while ECS lists it, and never a pass after ECS dropped it (CloudTrail holds no stop of the test)",
        has(listed, "fail", "this test's stop") and never_pass(result),
        checks,
    )

    def token_on_other_task(b: Bench) -> None:
        job = b.world.start(OTHER)
        b.world.ecs.stop_task(cluster=CLUSTER, task=job.arn, reason=b.token())

    result = tampered(token_on_other_task)
    tie(
        "r7_retention",
        "the test's token on a StopTask call of another task: fail",
        has(result, "fail", "stopped another task") and result.checks()["stop_in_publish"] is False,
        checks,
    )
    result = tampered(lambda b: token_stop(b, lambda event, record: record["requestParameters"].update(reason="another actor")))
    tie(
        "r7_retention",
        "CloudTrail records the stop of the interrupted run's task with another reason than the token: fail",
        has(result, "fail", "not this test's stop") and result.checks()["stop_in_publish"] is False,
        checks,
    )

    def listed_twice(b: Bench) -> None:
        b.tamper["lookup_events"] = lambda reply, keywords: {**reply, "Events": [*reply["Events"], *reply["Events"]]}

    result = tampered(listed_twice)
    tie("r7_retention", "CloudTrail lists one StopTask event twice: unproven", has(result, "unproven", "listed one StopTask event twice"), checks)

    def late_branch_snapshot(b: Bench) -> None:
        drop_task_of_x(b)
        held = b.world.tables[TABLES[0]].refs[f"publish_{X}"]
        call_at = b.world.trail.events[0]["EventTime"].timestamp()
        restamp_s3(b, first_holder_key(b, TABLES[0], held), call_at + pf.STOP_GRACE + pf.BAND + 10.0)

    result = tampered(late_branch_snapshot)
    tie(
        "r7_retention",
        "after ECS dropped the task, a snapshot on its branch made long after the StopTask call and its grace: fail on the snapshot times",
        has(result, "fail", "after its task stopped") and result.checks()["snapshot_times"] is False,
        checks,
    )
    result = tampered(lambda b: edit_object(b, committed_key(), lambda d: d.update(mode="fixture")))
    tie(
        "r7_fixture_mode",
        "a recovery record in fixture mode in a live verdict: unproven",
        has(result, "unproven", "not of mode real") and result.checks()["recovery"] is None,
        checks,
    )
    return checks


def round_seven() -> Check:
    """The findings of the review of the stateless verifier (round 7): timing and ownership from the durable records, the recovery evidence, the inventory,
    the run listing, the stop command and the baseline file. Each state gives ``fail`` or ``unproven``, never ``pass``."""
    checks: Check = {}
    first = TABLES[0]

    # item 1: a stop before the interrupted run took its lease
    early = Bench()
    early.plan()
    early.start()
    early.world.now += 5.0
    early.world.ecs.stop_task(cluster=CLUSTER, task=early.world.jobs[X].arn, reason=early.token())
    early_stop = early.check("stop")
    early.rerun()
    until_lease(early.world, Y)
    settle(early.world)
    result = early.verdict()
    tie(
        "r7_stop_before_lease",
        "the operator stops the task before its run took the publish lease: check stop unexpected, the verdict fails on the lease history",
        early_stop.word == "unexpected" and has(result, "fail", "never took the publish lease") and result.checks().get("lease_history") is False,
        checks,
    )

    def stopped_before_take(b: Bench) -> None:
        def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            found = copy.deepcopy(reply)
            for task in found.get("tasks", []):
                if task["taskArn"] == b.world.jobs[X].arn:
                    task["stoppedAt"] = utc(START + 1.0)
            return found

        b.tamper["describe_tasks"] = alter

    result = tampered(lambda b: token_stop(b, stop_at(START + 1.0)))
    tie(
        "r7_stop_before_lease",
        "the CloudTrail record says the StopTask call came before the run's lease version was written: fail on the stop",
        has(result, "fail", "before its run took the publish lease") and result.checks().get("stop_in_publish") is False,
        checks,
    )

    stepping = Bench()
    walk(stepping, until="stop")
    stopped_before_take(stepping)
    tie(
        "r7_stop_before_lease",
        "check stop when the ECS record says the task stopped before its run's lease version was written: unexpected",
        has(stepping.check("stop"), "unexpected", "before its run took the publish lease"),
        checks,
    )
    result = tampered(lambda b: b.world.bucket.put(committed_key(X), b.world.bucket.objects[committed_key()]))
    tie(
        "r7_stop_before_lease",
        "a recovery record of the interrupted run exists (its publish committed before the stop): fail on the stop",
        has(result, "fail", "the interrupted run wrote its recovery record") and result.checks().get("stop_in_publish") is False,
        checks,
    )

    def lease_of_x_released(b: Bench) -> None:
        job = b.world.jobs[X]
        b.world.later.clear()
        b.world.bucket.put(LEASE_KEY, {"token": job.token, "expires_at": 0, "released": True})
        b.world.write_lease(b.world.jobs[Y], released=True)

    result = tampered(lease_of_x_released)
    tie(
        "r7_stop_before_lease",
        "a release of the interrupted run's lease in the history (its publish ended): fail",
        has(result, "fail", "the interrupted run released") and result.checks().get("lease_history") is False,
        checks,
    )
    result = tampered(
        lambda b: b.world.bucket.put(
            LEASE_KEY,
            {"run_id": OTHER, "layer": "gold", "namespace": "gold", "token": "4" * 32, "expires_at": 4e9, "expires_utc": pf.lease_utc(4e9)},
        )
    )
    tie(
        "r7_stop_before_lease",
        "a lease write of a run that is not one of the two in the history: fail",
        has(result, "fail", "a lease write of no run of this test") and result.checks().get("lease_history") is False,
        checks,
    )

    # item 1: a pause seen and cleared
    bench, seen = finished(after={"start": lambda w: w.set_paused(True), "stop": lambda w: w.resume()})
    tie(
        "r7_pause_cleared",
        "the DAG paused after check start and unpaused before the rerun: check stop unexpected, the verdict fails on the audit log",
        seen["stop"].word == "unexpected" and has(seen["verdict"], "fail", "paused during the test") and seen["verdict"].checks().get("no_pause") is False,
        checks,
    )
    bench, seen = finished(after={"start": in_turn(lambda w: w.set_paused(True), World.resume)})
    tie(
        "r7_pause_cleared",
        "a pause and an unpause between check start and check stop (the DAG reads active again): check stop unexpected, the verdict fails",
        has(seen["stop"], "unexpected", "paused during the test") and has(seen["verdict"], "fail", "paused during the test"),
        checks,
    )
    result = tampered(lambda b: b.world.set_paused(False, "patch_dags", None))
    tie(
        "r7_pause_cleared",
        "a change of many DAGs' pause states (a row that names no DAG) in the test window: unproven",
        has(result, "unproven", "names no DAG") and result.checks().get("no_pause") is None,
        checks,
    )

    def unreadable_extra(b: Bench) -> None:
        b.world.set_paused(True)
        b.world.events[-1]["extra"] = "not json"
        b.world.dag_active = True

    result = tampered(unreadable_extra)
    tie("r7_pause_cleared", "a pause-state row of the DAG whose detail is no JSON: never a pass", never_pass(result), checks)

    # item 1: the rerun publishes the interrupted run's own snapshot after dropping its branch
    bench, seen = finished({"reuse_x"})
    tie(
        "r7_reused_snapshot",
        "the rerun publishes the snapshot that the interrupted run made, with that run's branch dropped: fail on the snapshot times",
        has(seen["verdict"], "fail", "outside the rerun's lease") and seen["verdict"].checks().get("snapshot_times") is False,
        checks,
    )

    def restamp_branch_of_x(b: Bench) -> None:
        held = b.world.tables[first].refs[f"publish_{X}"]
        x_stop = b.world.ecs.tasks[b.world.jobs[X].arn]["stoppedAt"].timestamp()
        restamp_s3(b, first_holder_key(b, first, held), x_stop + pf.BAND + 10.0)

    result = tampered(restamp_branch_of_x)
    tie(
        "r7_reused_snapshot",
        "a snapshot on the interrupted run's branch made after its task stopped (another writer's): fail on the snapshot times",
        has(result, "fail", "after its task stopped") and result.checks().get("snapshot_times") is False,
        checks,
    )

    # item 1: a verdict retried after a transient missing file
    bench, seen = finished()
    missing = f"lakehouse/gold/{first}/data/s{bench.world.tables[first].refs[MAIN]}-0.parquet"
    body = bench.world.bucket.objects.pop(missing)
    reader = bench.world.bucket.get_object
    second = current_file(bench, TABLES[1])

    def break_next(**arguments: Any) -> dict[str, Any]:
        if arguments["Key"] == second:
            raise KeyboardInterrupt
        return reader(**arguments)

    stopped = False
    with mock.patch.object(bench.world.bucket, "get_object", break_next):
        try:
            bench.verdict()
        except KeyboardInterrupt:
            stopped = True
    bench.world.now += 60.0
    bench.world.bucket.put(missing, body)
    result = bench.verdict()
    tie(
        "r7_retried_missing_file",
        "a verdict interrupted while a data file was missing, the file put back, the verdict again: fail (the file was written after its snapshot)",
        seen["verdict"].word == "pass"
        and stopped
        and has(result, "fail", "written after the snapshot that added")
        and result.checks()["files_present"] is False,
        checks,
    )

    # item 1: missing or ambiguous records give unproven
    bench = Bench()
    walk(bench, until="rerun")
    bench.broken["list_object_versions"] = lambda a, k: True
    result = bench.verdict()
    tie(
        "r7_missing_records",
        "the lease history cannot be read: unproven on the lease history, the stop and the snapshot times",
        has(result, "unproven", "lease history") and all(result.checks().get(name) is None for name in ("lease_history", "stop_in_publish", "snapshot_times")),
        checks,
    )
    bench.broken.clear()
    lease_listing(bench, lambda reply: reply.update(Versions=reply["Versions"][:2]))
    tie(
        "r7_missing_records",
        "a lease history that no longer holds the baseline's lease version: unproven",
        has(bench.verdict(), "unproven", "the baseline's lease version"),
        checks,
    )

    def swap_times(reply: dict[str, Any]) -> None:
        versions = reply["Versions"]
        versions[0]["LastModified"], versions[1]["LastModified"] = versions[1]["LastModified"], versions[0]["LastModified"]

    lease_listing(bench, swap_times)
    tie("r7_missing_records", "a lease history whose versions are out of time order: unproven", has(bench.verdict(), "unproven", "lease history"), checks)

    def two_latest(reply: dict[str, Any]) -> None:
        reply["Versions"][1]["IsLatest"] = True

    def swap_older(reply: dict[str, Any]) -> None:
        versions = reply["Versions"]
        versions[1]["LastModified"], versions[2]["LastModified"] = versions[2]["LastModified"], versions[1]["LastModified"]

    lease_listing(bench, swap_older)
    tie(
        "r7_missing_records",
        "a lease history whose two older versions are out of time order (the newest is still first): unproven, not reordered",
        has(bench.verdict(), "unproven", "newest first"),
        checks,
    )
    lease_listing(bench, two_latest)
    tie("r7_missing_records", "a lease history with two latest versions: unproven", has(bench.verdict(), "unproven", "lease history"), checks)
    bench.tamper.clear()
    bench.world.ecs.hidden = {"stoppedAt"}
    result = bench.verdict()
    tie(
        "r7_missing_records",
        "the stopped task of the interrupted run without its stop time: unproven on the stop",
        result.word == "unproven" and result.checks().get("stop_in_publish") is None and "stop time" in result.reasons,
        checks,
    )
    bench.world.ecs.hidden = set()
    serve_listing_with(bench, lambda listing: listing.pop("pause_events"))
    tie("r7_missing_records", "a run listing without its audit log rows: unproven", has(bench.verdict(), "unproven", "run listing"), checks)
    bench.tamper.clear()
    bench.world.ecs.tasks.pop(bench.world.jobs[Y].arn)
    result = bench.verdict()
    tie(
        "r7_missing_records",
        "the rerun's task is not listed at all: unproven, never a pass",
        has(result, "unproven", f"run {Y} is not listed") and result.checks()["tasks_marked"] is None,
        checks,
    )

    # item 2: the recovery evidence
    def recovery_head_missing_manifest(b: Bench) -> None:
        target = current_file(b, first)
        alternate = f"lakehouse/gold/{first}/metadata/bad.metadata.json"
        document = json.loads(b.world.bucket.objects[target])
        main = next(item for item in document["snapshots"] if item["snapshot-id"] == document["current-snapshot-id"])
        main["manifest-list"] = f"s3://{BUCKET}/lakehouse/gold/{first}/metadata/missing.avro"
        b.world.bucket.put(alternate, document)
        edit_object(b, committed_key(), lambda d: d["tables"][first].update(metadata_file=f"s3://{BUCKET}/{alternate}"))

    result = tampered(recovery_head_missing_manifest)
    tie(
        "r7_recovery_entry",
        "a recovery metadata file whose main entry names a manifest list that no object holds: fail (its entry is not the verified one)",
        has(result, "fail", "is not the verified entry") and result.checks()["recovery"] is False,
        checks,
    )
    result = tampered(lambda b: edit_object(b, committed_key(), lambda d: d["publish_run"].update(backup_sha256="0" * 64)))
    tie(
        "r7_backup_digest",
        "a well-formed backup digest that is not the SHA-256 of the stored backup: fail",
        has(result, "fail", "the stored backup") and result.checks()["recovery"] is False,
        checks,
    )
    result = tampered(lambda b: b.world.bucket.objects.pop(f"lakehouse/catalog_backups/catalog_backup_{Y}.json"))
    tie(
        "r7_backup_digest",
        "the stored backup of the rerun is absent: unproven",
        has(result, "unproven", "backup") and result.checks()["recovery"] is None,
        checks,
    )
    bench, seen = finished({"row_names_x"})
    tie(
        "r7_ledger_row",
        "the publish_runs file that the rerun's commit added names the interrupted run: fail on the ledger rows",
        has(seen["verdict"], "fail", "names another run than the rerun") and seen["verdict"].checks().get("ledger_rows") is False,
        checks,
    )
    bench, seen = finished({"double_rows"})
    tie(
        "r7_ledger_row",
        "the publish_runs file that the rerun's commit added holds three rows: fail on the ledger rows",
        seen["verdict"].word == "fail" and seen["verdict"].checks().get("ledger_rows") is False,
        checks,
    )

    def rewrite_runs_file(b: Bench) -> None:
        runs = b.world.tables[RUNS_TABLE]
        b.world.now += 60.0
        b.world.bucket.put(f"lakehouse/gold/{RUNS_TABLE}/data/s{runs.refs[MAIN]}-0.parquet", b"PAR1 a row of another run PAR1")

    result = tampered(rewrite_runs_file)
    tie(
        "r7_ledger_row",
        "the rerun's publish_runs data file replaced after the commit (other bytes): fail",
        result.word == "fail" and result.checks()["files_present"] is False,
        checks,
    )

    # item 3: the inventory
    def repeat_path(b: Bench) -> None:
        list_key, manifest_key = manifest_keys(b)
        schema, rows = avro_file(b.world.bucket.objects[manifest_key])
        target = str(rows[1]["data_file"]["file_path"]).split(f"s3://{BUCKET}/")[1]
        rows[1]["data_file"]["file_path"] = rows[0]["data_file"]["file_path"]
        body = avro_bytes(schema, rows)
        b.world.bucket.set_fixture(manifest_key, body)
        records = avro_records(b.world.bucket.objects[list_key])
        b.world.bucket.set_fixture(list_key, avro_bytes(LIST_SCHEMA, [record | {"manifest_length": len(body)} for record in records]))
        del b.world.bucket.objects[target]

    result = tampered(repeat_path, plant={"two_files"})
    tie(
        "r7_repeated_path",
        "a manifest that names one live data file twice, in place of a file no object holds: suspected on the counts (a duplicate entry)",
        has(result, SUSPECTED) and check_is(result, "counts", SUSPECTED) and "listed twice" in result.reasons,
        checks,
    )

    def empty_main(b: Bench) -> None:
        list_key, manifest_key = manifest_keys(b)
        schema, read = avro_file(b.world.bucket.objects[manifest_key])
        rows = [row | {"status": 2} for row in read]
        body = avro_bytes(schema, rows)
        b.world.bucket.set_fixture(manifest_key, body)
        listed = [
            record | {"manifest_length": len(body), "added_data_files_count": 0, "deleted_data_files_count": 1}
            for record in avro_records(b.world.bucket.objects[list_key])
        ]
        b.world.bucket.set_fixture(list_key, avro_bytes(LIST_SCHEMA, listed))
        key = current_file(b, first)
        document = json.loads(b.world.bucket.objects[key])
        main = next(item for item in document["snapshots"] if item["snapshot-id"] == document["current-snapshot-id"])
        main["summary"].update({"total-data-files": "0", "total-records": "0", "added-data-files": "0", "deleted-data-files": "1"})
        b.world.bucket.set_fixture(key, document)
        b.world.tables[first].catalog_copy = document

    control = tampered(empty_main)
    checks["a main that deleted its one data file (only a DELETED entry, totals 0, the summary's added and deleted counts agree): pass"] = clean(control)

    def cut_empty_main(b: Bench) -> None:
        empty_main(b)
        list_key, manifest_key = manifest_keys(b)
        b.world.bucket.set_fixture(list_key, fastavro_header_only(b.world.bucket.objects[list_key]))
        b.world.bucket.objects.pop(manifest_key)

    result = tampered(cut_empty_main)
    tie(
        "r7_zero_file",
        "that empty main with its manifest list cut to the header and its manifest removed: unproven (the list cannot be shown whole)",
        has(result, "unproven", "cannot be told from a list cut") and result.checks()["counts"] is None and not result.doc.get("fails"),
        checks,
    )

    def unaccounted_empty(b: Bench) -> None:
        cut_empty_main(b)
        key = current_file(b, first)
        document = json.loads(b.world.bucket.objects[key])
        main = next(item for item in document["snapshots"] if item["snapshot-id"] == document["current-snapshot-id"])
        for name in ("added-data-files", "deleted-data-files"):
            main["summary"].pop(name)
        b.world.bucket.set_fixture(key, document)
        b.world.tables[first].catalog_copy = document

    result = tampered(unaccounted_empty)
    tie(
        "r7_zero_file",
        "a zero-file main whose manifest list is empty and whose summary has no added or deleted count: unproven (the list cannot be shown complete)",
        has(result, "unproven", "cannot be told from a list cut") and result.checks()["counts"] is None,
        checks,
    )

    # item 4: the run listing
    result = tampered(lambda b: serve_listing_with(b, lambda listing: listing.update(dag="different_dag")))
    tie("r7_listing_document", "a run listing of another DAG: unproven", has(result, "unproven", "run listing"), checks)

    def two_documents(b: Bench) -> None:
        def alter(done: CompletedProcess[str]) -> CompletedProcess[str]:
            listing = json.loads(done.stdout)
            text = json.dumps(listing | {"active": False}) + "\n" + json.dumps(listing) + "\n"
            return CompletedProcess(done.args, done.returncode, text, done.stderr)

        b.tamper["airflow"] = alter

    result = tampered(two_documents)
    tie("r7_listing_document", "a run listing of two JSON documents (the last one good): unproven", has(result, "unproven", "run listing"), checks)
    other_pin = "silver_01020304"
    bench = Bench()
    bench.plan()
    bench.begin()
    advance_to(bench.world, "first_branch")
    bench.stop()
    bench.check("stop")
    bench.operator(bench.command("rerun").replace(SILVER, other_pin))
    until_lease(bench.world, Y)
    settle(bench.world)
    stepped, judged = bench.check("rerun"), bench.verdict()
    tie(
        "r7_silver_pin",
        "a rerun submitted with another silver pin than the baseline's: check rerun unexpected, the verdict fails on the runs",
        has(stepped, "unexpected", "silver") and has(judged, "fail", "silver") and judged.checks()["runs_settled"] is False,
        checks,
    )
    bench = Bench()
    bench.plan()
    bench.operator(bench.command("start").replace(SILVER, other_pin))
    advance_to(bench.world, "lease_held")
    tie(
        "r7_silver_pin", "an interrupted run started with another silver pin: check start unexpected", has(bench.check("start"), "unexpected", "silver"), checks
    )

    def no_conf(listing: dict[str, Any]) -> None:
        for item in listing["runs"]:
            if item["run_id"] == Y:
                item["conf"] = None

    result = tampered(lambda b: serve_listing_with(b, no_conf))
    tie(
        "r7_silver_pin",
        "a listed rerun whose submitted conf the listing does not show: unproven",
        has(result, "unproven", "conf") and result.checks()["runs_settled"] is None,
        checks,
    )

    # item 5: the stop command only when the start holds
    bench = Bench()
    bench.plan()
    bench.start()
    advance_to(bench.world, "lease_held")
    bench.tamper["load"] = lambda name, answer: (_ for _ in ()).throw(OSError("synthetic")) if name == first else answer
    result = bench.check("start")
    tie(
        "r7_stop_command",
        "check start while one catalog read fails: unproven, and no stop command is printed",
        result.word == "unproven" and result.doc.get("record") == {} and "aws ecs stop-task" not in result.text,
        checks,
    )

    bench = Bench()
    bench.plan()
    bench.start()
    advance_to(bench.world, "lease_held")
    bench.broken["list_object_versions"] = lambda a, k: True
    result = bench.check("start")
    tie(
        "r7_stop_command",
        "check start while the lease history cannot be read (every fact of the start holds): unproven, and no stop command is printed",
        result.word == "unproven" and result.doc.get("record") == {} and "aws ecs stop-task" not in result.text,
        checks,
    )

    # item 6: a symlinked parent folder
    bench = Bench()
    inside = bench.folder / "real"
    inside.mkdir()
    alias = bench.folder / "alias"
    alias.symlink_to(inside, target_is_directory=True)
    bench.baseline = alias / "baseline.json"
    result = bench.plan()
    tie(
        "r7_symlink_parent",
        "plan to a baseline whose parent folder is a symlink: refused, nothing is created behind the link",
        result.word == "refused" and not (inside / "baseline.json").exists() and list(inside.iterdir()) == [],
        checks,
    )

    # item 7: a HeadObject answer that is not a successful one
    def empty_head(b: Bench) -> None:
        main = b.world.tables[first].refs[MAIN]
        gone = f"lakehouse/gold/{first}/data/s{main}-0.parquet"
        del b.world.bucket.objects[gone]
        b.world.bucket.head_answers[gone] = {}

    result = tampered(empty_head)
    tie(
        "r7_head_response",
        "a HeadObject answer that is empty for a file that no object holds: unproven, never present",
        has(result, "unproven", f"data files {first}") and result.checks()["files_present"] is None,
        checks,
    )

    def short_head(b: Bench) -> None:
        def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            return reply | {"ContentLength": 3} if str(keywords.get("Key", "")).startswith(f"lakehouse/gold/{first}/data/") else reply

        b.tamper["head_object"] = alter

    result = tampered(short_head)
    tie(
        "r7_head_response",
        "a data file whose size is not the size its manifest entry records: fail",
        has(result, "fail", "another size") and result.checks()["files_present"] is False,
        checks,
    )

    # item 8: a FIFO as the baseline
    bench = Bench()
    judged_fifo, checked_fifo = baseline_fifo(bench, "verdict"), baseline_fifo(bench, "check", "start")
    tie(
        "r7_fifo",
        "a FIFO given as the baseline: verdict and check answer unproven at once, naming the baseline",
        judged_fifo is not None
        and has(judged_fifo, "unproven", "baseline")
        and judged_fifo.code == 5
        and checked_fifo is not None
        and checked_fifo.word == "unproven",
        checks,
    )
    return checks


def avro_file(body: bytes) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The writer schema and the records of an Avro file of the stand-in world, each record an object."""
    read = fastavro.reader(io.BytesIO(body))
    found = list(read)
    records = [record for record in found if isinstance(record, dict)]
    if len(records) != len(found) or not isinstance(read.writer_schema, dict):
        raise AssertionError("a stand-in Avro file holds a record or a schema that is not an object")
    return read.writer_schema, records


def avro_records(body: bytes) -> list[dict[str, Any]]:
    return avro_file(body)[1]


def fastavro_header_only(body: bytes) -> bytes:
    """An Avro file that holds its header and no block: its records are none."""
    out = io.BytesIO()
    reader = fastavro.reader(io.BytesIO(body))
    fastavro.writer(out, reader.writer_schema, [])
    return out.getvalue()


def no_state() -> Check:
    """No saved state between commands: an interrupted command leaves nothing behind, a second one is not affected by the first, and nothing but the one
    baseline is ever created, followed through a link or removed."""
    checks: Check = {}
    bench = Bench()
    bench.plan()
    folder = bench.folder
    bystander = folder / ".receipt.keepme"
    bystander.write_text("not the tool's")
    other = folder / "second.json"

    def snapshot_of_folder() -> dict[str, bytes]:
        return {path.name: path.read_bytes() for path in sorted(folder.iterdir())}

    before = snapshot_of_folder()
    bench.begin()
    bench.check("start")
    bench.verdict()
    tie(
        "r6_cleanup_deletes",
        "a file the tool did not create (named like a temporary copy) survives plan, check and verdict untouched",
        snapshot_of_folder() == before | {} or snapshot_of_folder() == before,
        checks,
    )
    second = Bench()
    second.baseline = other
    second.baseline = folder / "second.json"
    two = second.plan()
    tie(
        "r6_cleanup_deletes",
        "a second plan to another path in the same folder succeeds and removes nothing of the first",
        two.word == "planned" and (folder / "baseline.json").exists() and bystander.exists(),
        checks,
    )

    def die(arguments: Any, *rest: Any) -> Any:
        raise KeyboardInterrupt

    interrupted_bench = Bench()
    interrupted_bench.plan()
    interrupted_bench.begin()
    first = interrupted_bench.verdict()
    for call in ("get_object", "head_object"):
        done = Bench()
        done.plan()
        done.begin()
        done.on_probe = lambda name, call=call: die(None) if name == call else None
        with contextlib.suppress(KeyboardInterrupt):
            done.verdict()
        done.on_probe = None
        before_files = sorted(path.name for path in done.folder.iterdir())
        again = done.verdict()
        tie(
            "r4_interrupted_verdict",
            f"a verdict that died at its first {call} leaves nothing: the next verdict is the same as one that was never interrupted",
            sorted(path.name for path in done.folder.iterdir()) == before_files == ["baseline.json"] and again.doc == first.doc,
            checks,
        )
    twice = Bench()
    twice.plan()
    twice.begin()
    twice.on_probe = lambda name: die(None) if name == "load" else None
    for _ in range(2):
        with contextlib.suppress(KeyboardInterrupt):
            twice.verdict()
    twice.on_probe = None
    tie(
        "r5_strand_empty_huge",
        "two interrupted verdicts in a row strand nothing: the folder holds the baseline alone and a third verdict reads normally",
        [p.name for p in twice.folder.iterdir()] == ["baseline.json"] and twice.verdict().word in ("fail", "unproven", "pass"),
        checks,
    )
    walked, seen = finished()
    good = seen["verdict"]
    walked.on_probe = lambda name: die(None) if name == "describe_tasks" else None
    with contextlib.suppress(KeyboardInterrupt):
        walked.verdict()
    walked.on_probe = None
    tie(
        "r6_second_verdict_pass",
        "an interrupted second verdict leaves no saved pass or any other result: the folder holds the baseline alone",
        [p.name for p in walked.folder.iterdir()] == ["baseline.json"] and walked.verdict().doc == good.doc,
        checks,
    )
    tie(
        "r3_journal_integrity",
        "there is no journal, anchor, lock or receipt: every command's writes are empty, and the folder never holds more than the baseline",
        baseline_only(walked),
        checks,
    )
    built: list[str] = []
    garbage = Bench()
    garbage.baseline.write_text("{")

    def build(target: pf.Target) -> pf.Context:
        built.append("ports")
        raise Untouched("a port was built")

    with contextlib.redirect_stdout(io.StringIO()):
        code = pf.main(["verdict", "--baseline", str(garbage.baseline)], build=build)
    tie("r4_misc", "a baseline that is no JSON gives unproven before any port is built", code == 5 and built == [], checks)

    def write_dies(path: Path, document: Any) -> None:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(json.dumps(document, indent=2, sort_keys=True).encode()[:200])
            raise OSError("the disk is full")

    broken = Bench()
    with mock.patch.object(pf, "write_baseline", write_dies):
        result = broken.plan()
    tie(
        "r5_temp_file",
        "a write that dies half way leaves one partial baseline and no temporary file; plan reports refused",
        result.word == "refused" and [p.name for p in broken.folder.iterdir()] == ["baseline.json"],
        checks,
    )
    check = broken.check("start")
    verdict = broken.verdict()
    tie(
        "r5_temp_file",
        "every command reads the partial baseline as unproven, naming the baseline, with the way out: plan to a new path",
        check.word == "unproven" and verdict.word == "unproven" and "baseline: JSONDecodeError" in verdict.reasons and "plan" in json.dumps(verdict.doc),
        checks,
    )
    redo = broken.plan()
    tie(
        "r5_temp_file",
        "plan to the same path again is refused (the file exists) and the partial file stays as it is",
        redo.word == "refused" and broken.baseline.stat().st_size == 200,
        checks,
    )
    broken.baseline = broken.folder / "again.json"
    tie("r5_temp_file", "plan to a new path then works", broken.plan().word == "planned", checks)

    old = Bench()
    old.baseline.write_text(
        json.dumps({"token": OTHER_TOKEN, "target": {"run": X, "rerun": Y, "silver_run": SILVER, "cluster": CLUSTER}, "plan": {}, "baseline": {}, "log": {}})
    )
    result = old.verdict()
    tie(
        "r6_old_receipt",
        "a receipt of the earlier tree given as a baseline: unproven with the field path and the replan guidance",
        has(result, "unproven", "baseline: SchemaError") and "plan" in json.dumps(result.doc.get("next", "")),
        checks,
    )
    folder_given = Bench()
    result = folder_given.tool("verdict", "--baseline", str(folder_given.folder))
    tie("r6_old_receipt", "an earlier receipt folder given as the baseline: unproven, not a crash", result.word == "unproven" and result.code == 5, checks)
    return checks


def mutating_findings(source: str) -> list[str]:
    """What a read of the tool's source finds that could reach a state change or a write other than standard output and the one exclusive baseline."""
    tree = ast.parse(source)
    found: list[str] = []
    opens: list[str] = []
    fdopens: list[str] = []
    launches = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else ""
            owner = ast.unparse(node.func.value) if isinstance(node.func, ast.Attribute) else ""
            if name == "start" and owner.startswith("threading.Thread"):
                continue
            if name == "run_command":
                launches += 1
                if ast.dump(node) != LAUNCHER_CALL:
                    found.append("the process launcher call is not the production launcher's exact arguments")
            elif name == "open" and owner == "os":
                opens.append(ast.unparse(node.args[1]))
            elif name == "fdopen":
                fdopens.append(ast.unparse(node.args[1]) if len(node.args) > 1 else "")
            elif name == "open" and owner == "":
                found.append("call of the built-in open")
            elif ast.unparse(node) == STRICT_ANSWERS:
                continue
            elif name in MUTATING_CALLS or name in WRITE_CALLS:
                found.append(f"call of {name}")
        if isinstance(node, ast.Import):
            found += [f"import of {item.name}" for item in node.names if item.name in FORBIDDEN_MODULES]
        if isinstance(node, ast.ImportFrom) and node.module:
            if node.module in FORBIDDEN_MODULES:
                found.append(f"import from {node.module}")
            if node.module in IMPORTED_NAMES and not {item.name for item in node.names} <= IMPORTED_NAMES[node.module]:
                found.append(f"import of more than {sorted(IMPORTED_NAMES[node.module])} from {node.module}")
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "EcsAdapter" and node.attr != "identity":
            found.append(f"use of EcsAdapter.{node.attr}")
    if launches != 1:
        found.append(f"{launches} calls of the process launcher, not exactly one")
    if sorted(opens) != sorted(OPEN_FLAGS):
        found.append(f"os.open is called with {sorted(opens)}, not with exactly the read and the exclusive create")
    if sorted(fdopens) != ["'rb'", "'wb'"]:
        found.append(f"os.fdopen is called with {sorted(fdopens)}")
    for item in tree.body:
        if isinstance(item, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "RUNS_COMMAND" for target in item.targets):
            flags = [ast.unparse(element) for element in getattr(item.value, "elts", [])]
            if flags != ["'--dag'", "DAG", "'--runs'", "'--wait-seconds'", "'60'"]:
                found.append(f"the Airflow command is {flags}")
    verbs: list[tuple[str, str]] = []
    for function in [item for item in ast.walk(tree) if isinstance(item, ast.FunctionDef)]:
        verbs += [
            (function.name, str(item.value))
            for item in ast.walk(function)
            if isinstance(item, ast.Constant) and item.value in ("POST", "PATCH", "PUT", "DELETE")
        ]
    found += [f"HTTP verb {verb} in {where}" for where, verb in verbs if (where, verb) != ("polaris_loader", "POST")]
    if len([item for item in verbs if item == ("polaris_loader", "POST")]) != 1:
        found.append("the catalog token request is not exactly one POST")
    return found


STRICT_ANSWERS = "session.events.register(f'before-parse.{service}', strict_answer)"  # the one in-process handler the tool adds (strict_answers): no write
MUTATING_CALLS = frozenset(
    {
        "stop_task",
        "run_task",
        "start_task",
        "put_object",
        "delete_object",
        "delete_objects",
        "copy_object",
        "upload_file",
        "upload_fileobj",
        "create_multipart_upload",
        "trigger",
        "unpause",
        "pause",
        "mark_failed",
        "clear",
        "register",
        "ensure_namespace",
        "commit",
        "stop",
        "start",
        "rerun",
        "retry",
        "reconcile",
        "create_table",
        "drop_table",
        "update_table",
    }
)
WRITE_CALLS = frozenset(
    {
        "write_text",
        "write_bytes",
        "mkdir",
        "makedirs",
        "chmod",
        "chown",
        "truncate",
        "symlink",
        "link",
        "utime",
        "rename",
        "renames",
        "unlink",
        "remove",
        "rmdir",
        "removedirs",
        "rmtree",
        "mkstemp",
        "mkdtemp",
        "NamedTemporaryFile",
        "TemporaryFile",
        "copyfile",
        "copy",
        "copy2",
        "move",
        "system",
        "Popen",
        "flock",
        "lockf",
    }
)
FORBIDDEN_MODULES = frozenset({"subprocess", "requests", "urllib.request", "http.client", "socket", "shutil", "tempfile", "fcntl"})
IMPORTED_NAMES = {"orchestration.ecs_adapter": {"EcsAdapter", "FamilyNames"}, "scripts.process": {"CompletedProcess", "run_command"}}
OPEN_FLAGS = [
    "os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK",
    "os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW",
    "os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW",
]
LAUNCHER_CALL = ast.dump(
    ast.parse('run_command(sys.executable, ["-m", "scripts.orchestration.trigger_dag", *arguments], cwd=ROOT, timeout=seconds)', mode="eval").body
)
READ_COMMAND = [sys.executable, "-m", "scripts.orchestration.trigger_dag", "--dag", "gold_transform_dag", "--runs", "--wait-seconds", "60"]
STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")  # a UTC time to the second, as --since takes it


def strict_live_context(module: Any, folder: Path) -> list[str]:
    """Build ``module.live_context`` behind strict stand-ins (a session, a process launcher, a settings file and a Polaris wire that record every use) and use
    each port once. What the build or a use sent anywhere but the reads is a finding."""
    settings, contract = folder / "settings.json", folder / "contract.json"
    settings.write_text(
        json.dumps({"aws_profile": "stand-in-profile", "aws_region": REGION, "data_bucket_name": BUCKET, "project_name": "hai", "environment": "dev"})
    )
    contract.write_text(json.dumps({"publish": {"namespaces": {"real": "gold"}, "tables": {name: [] for name in TABLES}, "runs_table": RUNS_TABLE}}))
    bench = Bench()
    sessions: list[dict[str, Any]] = []
    launched: list[list[str]] = []
    wire: list[str] = []

    made: list[FakeSession] = []

    def session(**keywords: Any) -> FakeSession:
        sessions.append(keywords)
        made.append(FakeSession(bench))
        return made[-1]

    def launcher(executable: str, arguments: list[str], *, cwd: Path, timeout: float) -> CompletedProcess[str]:
        launched.append([executable, *arguments])
        return CompletedProcess([executable, *arguments], 0, json.dumps({"dag": "d", "active": True, "runs": []}), "")

    def fake_request(
        method: str,
        path: str,
        token: str | None = None,
        body: dict[str, Any] | None = None,
        form: dict[str, str] | None = None,
        *,
        decode: Callable[[str], Any] = json.loads,
    ) -> tuple[int, Any]:
        wire.append(method)
        return (200, {"access_token": "SYNTHETIC-token"}) if method == "POST" else (200, {"metadata-location": "s3://b/k", "metadata": {}})

    class Store:
        def find(self, name: str) -> str:
            return "SYNTHETIC"

    from scripts.infrastructure import secret_store
    from scripts.lakehouse import catalog

    problems: list[str] = []
    with (
        mock.patch.object(module, "SETTINGS_FILE", settings),
        mock.patch.object(module, "CONTRACT_FILE", contract),
        mock.patch.object(module, "run_command", launcher),
        mock.patch("boto3.Session", session),
        mock.patch.object(secret_store, "open_store", lambda root: Store()),
        mock.patch.object(catalog, "request", fake_request),
        mock.patch.dict("os.environ"),
    ):
        os.environ.pop("AWS_PROFILE", None)
        try:
            context = module.live_context(pf.make_target(run=X, rerun=Y, silver_run=SILVER, cluster=CLUSTER))
            budget = pf.Budget.of(pf.Clock(time.monotonic), "the strict build", 30.0)
            context.ports.launch(pf.RUNS_COMMAND, 30.0)
            context.ports.load("gold", "dim_a", budget)
            for client, call in ((context.ports.ecs, "stop_task"), (context.ports.s3, "put_object"), (context.ports.s3, "list_objects_v2")):
                try:
                    getattr(client, call)
                    problems.append(f"{call} reached a client of the live context")
                except module.ReadOnlyViolation:
                    pass
        except Exception as error:
            problems.append(f"the live context raised {type(error).__name__}")
    if launched != [READ_COMMAND]:
        problems.append("the process launcher was not called exactly once, with the read of the DAG's runs")
    if sessions != [{"profile_name": "stand-in-profile", "region_name": REGION}]:
        problems.append("the session is not the project profile and region alone")
    if wire != ["POST", "GET"]:
        problems.append("the catalog wire is not one token request and one read")
    if [sorted(name for name, handler in item.handlers if handler is pf.strict_answer) for item in made] != [["before-parse.cloudtrail", "before-parse.ecs"]]:
        problems.append("the session does not read every ECS and CloudTrail answer with the strict decoder")
    if bench.refused:
        problems.append(f"a call that is not a read was asked for: {sorted(bench.refused)}")
    return problems


def planted_module(source: str, folder: Path) -> Any:
    """The tool with a planted change, imported from a file of its own."""
    path = folder / "planted_publish_fault_test.py"
    path.write_text(source)
    spec = importlib.util.spec_from_file_location("planted_publish_fault_test", path)
    if spec is None or spec.loader is None:
        raise Untouched("the planted tool cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # the dataclasses of the module look their module up while it loads
    try:
        spec.loader.exec_module(module)
    finally:
        sys.modules.pop(spec.name, None)
    return module


def no_write_path() -> Check:
    """The tool writes nothing but standard output and the one exclusive baseline, and reaches no mutating AWS, Airflow or catalog call: a static read of its
    source, a wrapper and guards that raise on any such call, every command run over those guards and an audit of every file it opened."""
    checks: Check = {}
    source = Path(pf.__file__).read_text()
    checks["the source of the tool has no call, import or HTTP verb that writes or changes something but the one exclusive baseline"] = (
        mutating_findings(source) == []
    )
    planted = {
        "a stop call": source + "\n\ndef planted(client):\n    client.stop_task(task='x')\n",
        "a put to S3": source + "\n\ndef planted(client):\n    client.put_object(Key='x')\n",
        "a trigger call": source + "\n\ndef planted(api):\n    api.trigger('d', 'r', {})\n",
        "an import of subprocess": "import subprocess\n" + source,
        "an import of tempfile": "import tempfile\n" + source,
        "a second call of the process launcher": source + "\n\ndef planted():\n    run_command('git', ['push'])\n",
        "a built-in open": source + "\n\ndef planted():\n    open('x', 'w')\n",
        "a write_text": source + "\n\ndef planted(path):\n    path.write_text('x')\n",
        "a rename": source + "\n\ndef planted(path):\n    os.rename(path, path)\n",
        "an unlink": source + "\n\ndef planted(path):\n    os.unlink(path)\n",
        "a second os.open for writing": source + "\n\ndef planted(path):\n    os.open(path, os.O_WRONLY | os.O_CREAT)\n",
        "an exclusive create that follows symlinks": source.replace(
            "os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW", "os.O_WRONLY | os.O_CREAT | os.O_EXCL", 1
        ),
        "a trigger_dag start in the Airflow command": source.replace('"--runs"', '"--require-active"', 1),
        "a use of the adapter's stop": source + "\n\ndef planted(adapter):\n    EcsAdapter.stop(adapter, 'a', 'b')\n",
        "a PATCH request": source + "\n\ndef planted(request):\n    request('PATCH', '/x')\n",
        "a replaced production launcher (an ECS service update in its arguments)": source.replace(
            '["-m", "scripts.orchestration.trigger_dag", *arguments]', '["ecs", "update-service", "--service", "x", *arguments]'
        ),
        "a replaced launcher module": source.replace('"scripts.orchestration.trigger_dag", *arguments', '"scripts.orchestration.stop_everything", *arguments'),
    }
    for label, text in planted.items():
        tie("r1_static_scan", f"the static check finds {label} planted in the source", bool(mutating_findings(text)), checks)
    checks["the guards of the runner serve exactly what the tool declares it reads"] = (pf.ECS_READS, pf.S3_READS, pf.TRAIL_READS, pf.STS_READS) == (
        ECS_READS,
        S3_READS,
        TRAIL_READS,
        STS_READS,
    )

    bench = Bench()
    raised = {"ecs": 0, "s3": 0}
    for kind, client, reads, writes in (
        ("ecs", bench.world.ecs, pf.ECS_READS, ["stop_task", "run_task", "start_task", "update_service"]),
        ("s3", bench.world.bucket, pf.S3_READS, ["put_object", "delete_object", "copy_object", "upload_file", "list_objects_v2"]),
    ):
        wrapped = pf.ReadOnly(client, reads)
        for method in writes:
            try:
                getattr(wrapped, method)
            except pf.ReadOnlyViolation:
                raised[kind] += 1
        for method in reads:
            getattr(wrapped, method)
    checks["the tool's wrapper raises on every mutating method of ECS and S3 and serves its reads"] = raised == {"ecs": 4, "s3": 5}
    guards = {"ecs": 0, "s3": 0, "api": 0}
    stand_ins: list[tuple[str, Any, frozenset[str], list[str]]] = [
        ("ecs", bench.world.ecs, ECS_READS, ["stop_task", "run_task"]),
        ("s3", bench.world.bucket, S3_READS, ["put_object", "delete_object"]),
        ("api", bench.api, API_READS, ["trigger", "unpause", "pause"]),
    ]
    for kind, client, reads, calls in stand_ins:
        for method in calls:
            try:
                getattr(Guard(client, reads, bench), method)
            except Mutation:
                guards[kind] += 1
    checks["the stand-in clients raise Mutation on every mutating method"] = guards == {"ecs": 2, "s3": 2, "api": 3}
    bench.refused.clear()

    walked = Bench()
    walk(walked)
    walked.check("start")
    checks["every command path (plan, each check, the verdict) ran over the guards and asked for no write"] = walked.refused == [] and walked.unchanged
    windowed = [arguments for arguments in walked.invocations if arguments != pf.RUNS_COMMAND]
    checks["the only command the tool ran is the read of the DAG's runs, whole for plan and in its window for each check and the verdict, many times"] = (
        bool(walked.invocations)
        and walked.invocations[0] == pf.RUNS_COMMAND
        and bool(windowed)
        and all(
            arguments[:-4] == pf.RUNS_COMMAND
            and arguments[-4] == "--since"
            and STAMP.fullmatch(arguments[-3]) is not None
            and arguments[-2] == "--after-id"
            and arguments[-1].isdigit()
            for arguments in windowed
        )
    )
    checks["the calls the guards served are reads and the tool used each kind"] = (
        walked.served <= ECS_READS | S3_READS | API_READS | TRAIL_READS | STS_READS
        and {
            "list_tasks",
            "describe_tasks",
            "get_object",
            "head_object",
            "list_object_versions",
            "runs",
            "events",
            "lookup_events",
            "get_caller_identity",
        }
        <= walked.served
    )
    checks["every file that the tool opened for writing, created, renamed or removed is the baseline, once"] = baseline_only(walked)
    checks["the operator's commands, not the tool, made every change of the world"] = len(
        [call for call in walked.world.ecs.calls if call[0] == "stop_task"]
    ) == 1 and walked.api.calls == ["trigger", "trigger"]
    folder = FOLDERS.next()
    checks["the live context, built behind strict stand-ins, reaches only the project profile, the read of the DAG's runs and one token request with reads"] = (
        strict_live_context(pf, folder) == []
    )
    launcher = "a replaced production launcher (an ECS service update in its arguments)"
    findings = strict_live_context(planted_module(planted[launcher], FOLDERS.next()), FOLDERS.next())
    tie(
        "r1_static_scan",
        "the strict stand-ins find the replaced production launcher that a scan of the source misses: the launcher was not called with the read",
        any("process launcher" in item for item in findings),
        checks,
    )
    return checks


def bounded_calls() -> Check:
    """Each live read runs under the bound of its wait: a read that outlasts it is abandoned, and its late answer is never taken."""
    checks: Check = {}
    real = pf.Clock(time.monotonic)
    slow = pf.Budget.of(real, "the slow read", 0.2)

    def late() -> str:
        time.sleep(0.6)
        return "late"

    started = time.monotonic()
    expired = False
    with contextlib.suppress(pf.WaitExpired):
        slow.call(late)
        expired = True
    checks["a read that outlasts its bound raises at the bound, not when the read ends"] = not expired and time.monotonic() - started < 0.5
    checks["a read that is quick returns its answer"] = pf.Budget.of(real, "quick", 5.0).call(lambda: "fast") == "fast"
    called: list[str] = []
    with contextlib.suppress(pf.WaitExpired):
        pf.Budget.of(real, "spent", -1.0).call(lambda: called.append("ran"))
    checks["no read starts after the bound"] = called == []
    probe = Bench()
    context = probe.build(pf.make_target(run=X, rerun=Y, silver_run=SILVER, cluster=CLUSTER))
    spent_reads = pf.Reads(context, pf.Budget.of(real, "spent", -1.0), CLUSTER)
    expired_read = False
    with contextlib.suppress(pf.WaitExpired):
        spent_reads.fetch(LEASE_KEY)
        expired_read = True
    checks["an object read after the bound is not started: the object read itself runs under the bound"] = not expired_read and probe.world.bucket.reads == []
    bench = Bench()
    walk(bench, until="rerun")
    bench.stall["get_object"] = 4000.0
    result = bench.verdict()
    tie(
        "r3_inventory_deadline",
        "reads that outlast the one bound give unproven for what they could not read, in one verdict",
        result.word in ("unproven", "fail") and "WaitExpired" in result.reasons,
        checks,
    )
    return checks


# -- the mutation run: every field of every closed schema ------------------------------------------------------------------------------------------------------
WRONG: dict[type, list[Any]] = {
    int: ["7", True],
    float: ["7", True],
    str: [7, []],
    bool: [1, "true"],
    type(None): ["x"],
    dict: [[], "x"],
    list: [{}, "x"],
    datetime: ["2026-12-09T10:00:00Z", 1_800_000_000],
    bytes: ["x", 7],
}
BELOW_LIMIT = 3  # the elements of a list or entries of a map that are mutated, besides the first: a mutation of one is a mutation of its form


@dataclass
class Node:
    path: tuple[Any, ...]
    schema: pf.Schema
    value: Any
    parent: pf.Schema | None
    declared: pf.Schema | None = None  # the form before a Maybe or an Either was opened: a value it accepts is no out-of-range mutation


def outside(schema: pf.Schema | None, value: Any) -> bool:
    try:
        pf.check(value, schema or pf.Free(), "")
    except pf.SchemaError:
        return True
    return schema is None


def open_form(schema: pf.Schema, value: Any) -> pf.Schema:
    """The form of a value that a ``Maybe`` or an ``Either`` leaves: the one it matches."""
    if isinstance(schema, pf.Maybe):
        return schema if value is None else open_form(schema.inner, value)
    if isinstance(schema, pf.Either):
        for option in schema.options:
            try:
                pf.check(value, option, "")
                return open_form(option, value)
            except pf.SchemaError:
                continue
    return schema


def nodes(value: Any, schema: pf.Schema, path: tuple[Any, ...] = (), parent: pf.Schema | None = None) -> Iterator[Node]:
    """Every node of a document that its schema types: the value at each path with the form that the schema gives it."""
    form = open_form(schema, value)
    yield Node(path, form, value, parent, schema)
    if isinstance(form, pf.Seq):
        for position, item in enumerate(value[: BELOW_LIMIT + 1]):
            yield from nodes(item, form.item, (*path, position), form)
    elif isinstance(form, pf.Table):
        for name, item in list(value.items())[: BELOW_LIMIT + 1]:
            yield from nodes(item, (form.per_key or {}).get(name, form.value), (*path, name), form)
    elif isinstance(form, pf.Rec):
        for name, item in value.items():
            yield from nodes(item, form.fields[name], (*path, name), form)


def put_at(root: Any, path: tuple[Any, ...], value: Any) -> Any:
    if not path:
        return value
    holder = root
    for step in path[:-1]:
        holder = holder[step]
    holder[path[-1]] = value
    return root


def drop_at(root: Any, path: tuple[Any, ...]) -> Any:
    holder = root
    for step in path[:-1]:
        holder = holder[step]
    del holder[path[-1]]
    return root


def wrong_for(schema: pf.Schema) -> Any:
    """A value that the form does not allow, or None for a form that allows every value."""
    match schema:
        case pf.Int() | pf.Num():
            return "x"
        case pf.Text() | pf.Stamp() | pf.Bytes():
            return 7
        case pf.Seq():
            return {}
        case pf.Table() | pf.Rec():
            return []
        case pf.Maybe(inner):
            return wrong_for(inner)
        case pf.Is(value):
            return not value if isinstance(value, bool) else "x"
    return None


def replacing(path: tuple[Any, ...], value: Any) -> Callable[[Any], Any]:
    return lambda root: put_at(root, path, value)


def changes(node: Node) -> Iterator[tuple[str, str, Callable[[Any], Any]]]:
    """The mutations of one node: (kind, label, function from a copy of the document to the mutated document)."""
    where = ".".join(str(step) for step in node.path) or "(root)"
    form = node.schema
    if not isinstance(form, pf.Free):
        value = node.value
        for wrong in WRONG[type(value)]:
            yield "wrong type", f"{where} as {type(wrong).__name__}", replacing(node.path, wrong)
        if isinstance(form, pf.Int):
            for bad in (form.lo - 1, form.hi + 1, 10**40):
                yield "out of range", f"{where} = {str(bad)[:12]}", replacing(node.path, bad)
        if isinstance(form, pf.Num):
            for bad_number in (form.lo - 1, form.hi * 10, float("inf")):
                yield "out of range", f"{where} = {bad_number}", replacing(node.path, bad_number)
        if isinstance(form, pf.Text):
            for bad_text in ("x" * (form.limit + 1), *([] if form.empty else [""]), *([] if form.form is None else ["\x00 bad form"])):
                yield "out of range", f"{where} as a text out of form", replacing(node.path, bad_text)
            if form.most is not None:
                yield "out of range", f"{where} as a number past its bound", replacing(node.path, str(form.most + 1))
        if isinstance(form, pf.Is):
            other = (not value) if isinstance(value, bool) else value + 1 if isinstance(value, int) else f"{value}x"
            if outside(node.declared, other):  # a flag's other value is inside its declared form (either boolean): it is no out-of-range value
                yield "out of range", f"{where} as another fixed value", replacing(node.path, other)
    if isinstance(form, pf.Rec):
        yield "extra", f"{where} with an extra key", lambda root: put_at(root, (*node.path, "zz_extra"), 1)
        for name in sorted(set(form.fields) - set(node.value)):  # an optional field that the good sample leaves out: its type is checked when it is present
            wrong = wrong_for(form.fields[name])
            if wrong is not None:
                yield "wrong type", f"{where}.{name} present with a wrong type", replacing((*node.path, name), wrong)
    if isinstance(form, pf.Table) and form.key.form is not None:
        yield "extra", f"{where} with a key out of form", lambda root: put_at(root, (*node.path, "ZZ BAD KEY"), 1)
    if isinstance(form, pf.Table) and form.key.most is not None:
        past = str(form.key.most + 1)
        yield "extra", f"{where} with a key past its bound", lambda root: put_at(root, (*node.path, past), 1)
    if isinstance(node.parent, pf.Rec) and node.path and node.path[-1] in node.parent.fields:
        optional = node.path[-1] in node.parent.optional
        yield ("missing optional" if optional else "missing"), f"{where} missing", lambda root: drop_at(root, node.path)


def truncations(raw: bytes, *, binary: bool) -> Iterator[tuple[str, bytes]]:
    """The bytes of an input cut at several places. A text that ends in whitespace is cut inside its document: the whitespace carries nothing."""
    size = len(raw) if binary else len(raw.rstrip())
    for cut in sorted({0, 1, size // 3, size // 2, size - 2, size - 1}):
        yield f"cut to {cut} of {size} bytes", raw[:cut]


REAL_READER = fastavro.reader


@dataclass
class Source:
    """One input of the verdict: its closed schema, a good sample, the way to put a mutated document in the stand-in world and the way to put it back. A source
    whose bytes can be cut has ``raw`` (the good bytes) and ``put_raw``; an Avro one also has the ``reader`` that serves the mutated records."""

    name: str
    schema: pf.Schema
    sample: Any
    put: Callable[[Any], object]
    undo: Callable[[], object]
    raw: bytes | None = None
    put_raw: Callable[[bytes], object] | None = None
    avro: bool = False
    check_too: bool = False
    reader: Callable[[Any], Any] = REAL_READER


def json_bytes(value: Any) -> bytes:
    return json.dumps(value).encode()


def object_source(bench: Bench, name: str, schema: pf.Schema, key: str, sample: Any | None = None) -> Source:
    """An input that is one JSON object of the bucket. A mutation of the lease is put as a new version, any other replaces the object in place (a second
    version of a metadata file is itself unproven, so it would hide what the mutation shows); the undo restores the object and its version history, so a
    later mutation meets the good world again (a put back would add a version that the lease history reads)."""
    bucket = bench.world.bucket
    write = bucket.put if key == LEASE_KEY else bucket.set_fixture
    original = bucket.objects[key]
    versions = list(bucket.history.get(key, []))

    def restore() -> None:
        bucket.objects[key] = original
        bucket.history[key] = list(versions)

    return Source(
        name,
        schema,
        json.loads(original) if sample is None else sample,
        lambda value: write(key, json_bytes(value)),
        restore,
        original,
        lambda raw: write(key, raw),
    )


def avro_source(bench: Bench, name: str, schema: pf.Schema, key: str) -> Source:
    """An input that is one Avro file of the bucket: a field of a record is mutated after the file is decoded, and the bytes are cut as bytes."""
    bucket = bench.world.bucket
    original = bucket.objects[key]
    records = avro_records(original)
    patched: dict[str, Any] = {}

    def serve(stream: Any) -> Any:
        body = stream.getvalue()
        return iter(patched["records"]) if body == original and "records" in patched else REAL_READER(io.BytesIO(body))

    versions = list(bucket.history.get(key, []))

    def restore() -> None:
        patched.clear()
        bucket.objects[key] = original
        bucket.history[key] = list(versions)

    return Source(
        name,
        pf.Seq(schema),
        copy.deepcopy(records),
        lambda value: patched.__setitem__("records", value),
        restore,
        original,
        lambda raw: bucket.set_fixture(key, raw),
        avro=True,
        reader=serve,
    )


def mutation_sources(bench: Bench) -> list[Source]:
    """Every input of the verdict, from a finished good test: the baseline, the catalog's answer, the metadata file, the manifest list and the manifest (of
    a table and of publish_runs), the run listing with its audit log rows, both ECS replies, the lease in both of its forms, the lease's version listing, a
    data file's HeadObject answer, the recovery record, CloudTrail's StopTask events, one event's CloudTrail record and the task that it answers."""
    world = bench.world
    first = TABLES[0]
    base_bytes = bench.baseline.read_bytes()
    sources = [
        Source(
            "baseline",
            pf.BASELINE,
            json.loads(base_bytes),
            lambda value: bench.baseline.write_bytes(json_bytes(value)),
            lambda: bench.baseline.write_bytes(base_bytes),
            base_bytes,
            bench.baseline.write_bytes,
            check_too=True,
        )
    ]
    for name in (first, RUNS_TABLE):
        answer = world.load("gold", name, pf.Budget.of(pf.Clock(time.monotonic), "sample", 5.0))

        def serve_answer(value: Any, name: str = name) -> None:
            bench.tamper["load"] = lambda table, original: value if table == name else original

        sources.append(
            Source(f"catalog {name}", pf.CATALOG, json.loads(json.dumps(answer)), serve_answer, lambda: bench.tamper.pop("load", None), check_too=True)
        )
        sources.append(object_source(bench, f"metadata file {name}", pf.METADATA, current_file(bench, name)))
    for name in (first, RUNS_TABLE):
        listing_key, manifest_key = manifest_keys(bench, name)
        sources.append(avro_source(bench, f"manifest list {name}", pf.MANIFEST_FILE, listing_key))
        sources.append(avro_source(bench, f"manifest {name}", pf.MANIFEST_ENTRY, manifest_key))
    line = bench.launch(pf.RUNS_COMMAND, 30.0).stdout.strip().splitlines()[-1]

    def serve_listing(value: Any) -> None:
        bench.tamper["airflow"] = lambda finished: CompletedProcess(finished.args, 0, json.dumps(value) + "\n", "")

    def serve_listing_bytes(raw: bytes) -> None:
        bench.tamper["airflow"] = lambda finished: CompletedProcess(finished.args, 0, raw.decode(errors="replace"), "")

    sources.append(
        Source(
            "run listing",
            pf.RUN_LISTING,
            json.loads(line),
            serve_listing,
            lambda: bench.tamper.pop("airflow", None),
            line.encode(),
            serve_listing_bytes,
            check_too=True,
        )
    )
    listed = world.ecs.list_tasks(cluster=CLUSTER, family=FAMILY, desiredStatus="STOPPED")
    described = world.ecs.describe_tasks(cluster=CLUSTER, tasks=listed["taskArns"])

    def serve_list(value: Any) -> None:
        bench.tamper["list_tasks"] = lambda reply, keywords: value if keywords.get("desiredStatus") == "STOPPED" else reply

    def serve_page(value: Any) -> None:
        bench.tamper["describe_tasks"] = lambda reply, keywords: value

    sources.append(
        Source("task listing", pf.TASK_LIST, json.loads(json.dumps(listed)), serve_list, lambda: bench.tamper.pop("list_tasks", None), check_too=True)
    )
    sources.append(
        Source(
            "task descriptions",
            pf.TASK_PAGE,
            copy.deepcopy(described),
            serve_page,
            lambda: bench.tamper.pop("describe_tasks", None),
            check_too=True,
        )
    )
    released = object_source(bench, "lease (released)", pf.LEASE, LEASE_KEY)
    expiry = world.now + 100.0
    held = {"run_id": Y, "layer": "gold", "namespace": "gold", "token": "2" * 32, "expires_at": expiry, "expires_utc": pf.lease_utc(expiry)}
    sources += [released, object_source(bench, "lease (held)", pf.LEASE, LEASE_KEY, held)]
    sources[-1].raw = json_bytes(held)
    sources.append(object_source(bench, "recovery record", pf.RECOVERY, f"lakehouse/catalog_backups/catalog_committed_{Y}.json"))
    sources.append(object_source(bench, "backup", pf.BACKUP, pf.BACKUP_KEY.format(run=Y)))
    history = world.bucket.list_object_versions(Bucket=BUCKET, Prefix=LEASE_KEY)

    def serve_history(value: Any) -> None:
        bench.tamper["list_object_versions"] = lambda reply, keywords: value if keywords.get("Prefix") == LEASE_KEY else reply

    sources.append(
        Source("lease history", pf.VERSIONS, copy.deepcopy(history), serve_history, lambda: bench.tamper.pop("list_object_versions", None), check_too=True)
    )
    data_key = f"lakehouse/gold/{RUNS_TABLE}/data/s{world.tables[RUNS_TABLE].refs[MAIN]}-0.parquet"
    head = world.bucket.head_object(Bucket=BUCKET, Key=data_key)

    def serve_head(value: Any) -> None:
        bench.tamper["head_object"] = lambda reply, keywords: value if keywords.get("Key") == data_key else reply

    sources.append(Source("data file head", pf.HEAD_ANSWER, copy.deepcopy(head), serve_head, lambda: bench.tamper.pop("head_object", None)))
    calls = world.trail.lookup_events(LookupAttributes=[{"AttributeKey": "EventName", "AttributeValue": "StopTask"}])

    def serve_calls(value: Any) -> None:
        bench.tamper["lookup_events"] = lambda reply, keywords: value

    events = pf.rec({"Events": pf.Seq(pf.TRAIL_EVENT)}, {"NextToken": pf.Text(), "ResponseMetadata": pf.Free()})  # the page with each event's own form
    sources.append(Source("stop calls", events, copy.deepcopy(calls), serve_calls, lambda: bench.tamper.pop("lookup_events", None)))
    record_text = calls["Events"][0]["CloudTrailEvent"]

    def serve_record_text(text: str) -> None:
        bench.tamper["lookup_events"] = lambda reply, keywords: {**reply, "Events": [{**reply["Events"][0], "CloudTrailEvent": text}, *reply["Events"][1:]]}

    sources.append(
        Source(
            "stop record",
            pf.STOP_RECORD,
            json.loads(record_text),
            lambda value: serve_record_text(json.dumps(value)),
            lambda: bench.tamper.pop("lookup_events", None),
            record_text.encode(),
            lambda raw: serve_record_text(raw.decode(errors="replace")),
        )
    )
    record = json.loads(record_text)

    def serve_stop_answer(value: Any) -> None:
        serve_record_text(json.dumps({**record, "responseElements": value}))

    sources.append(Source("stop answer", pf.STOP_ANSWER, record["responseElements"], serve_stop_answer, lambda: bench.tamper.pop("lookup_events", None)))
    return sources


@dataclass
class Tally:
    total: int = 0
    passes: int = 0
    crashes: int = 0
    equal: int = 0
    by_kind: dict[str, int] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


def mutation_run(limit: int | None = None) -> tuple[Check, dict[str, Any]]:
    """Every field of every closed schema, mutated one at a time in the stand-in world of a good test (wrong type, missing, extra, out of range) and every
    input's bytes cut at several places: the verdict is never ``pass`` (a removed optional field may leave the good verdict as it was) and never crashes."""
    bench = Bench()
    walk(bench, until="rerun")
    good = bench.verdict()
    sources = mutation_sources(bench)
    tallies: dict[str, Tally] = {}
    checks: Check = {"the verdict of the unmutated good world passes (the baseline of the mutation run)": clean(good)}
    for source in sources:
        tally = tallies.setdefault(source.name, Tally())
        try:
            pf.check(source.sample, source.schema, source.name)
            checks[f"the good sample of {source.name} is inside its schema"] = True
        except pf.SchemaError as error:
            checks[f"the good sample of {source.name} is inside its schema"] = False
            tally.problems.append(str(error))
            continue

        def one(kind: str, label: str, document: Any = None, raw: bytes | None = None, source: Source = source, tally: Tally = tally) -> None:
            tally.total += 1
            tally.by_kind[kind] = tally.by_kind.get(kind, 0) + 1
            if raw is not None and source.put_raw is not None:
                source.put_raw(raw)
            else:
                source.put(document)
            try:
                with mock.patch.object(fastavro, "reader", source.reader):
                    result = bench.verdict()
                    stepped = bench.check("rerun") if source.check_too else None
            except Exception as error:
                tally.crashes += 1
                tally.problems.append(f"{kind}: {label}: crashed with {type(error).__name__}")
                return
            finally:
                source.undo()
            optional = kind == "missing optional"
            if result.word == "pass":
                if optional and clean(result):
                    tally.equal += 1
                else:
                    tally.passes += 1
                    tally.problems.append(f"{kind}: {label}: pass")
            elif not result.doc or result.code not in (1, 5):
                tally.crashes += 1
                tally.problems.append(f"{kind}: {label}: no verdict document")
            if stepped is not None and stepped.word == "holds" and not optional:
                tally.passes += 1
                tally.problems.append(f"{kind}: {label}: check rerun holds")

        count = 0
        for node in nodes(source.sample, source.schema):
            for kind, label, change in changes(node):
                if limit is not None and count >= limit:
                    break
                count += 1
                one(kind, label, change(copy.deepcopy(source.sample)))
        if source.raw is not None and source.put_raw is not None:
            for label, raw in truncations(source.raw, binary=source.avro):
                one("truncated bytes", label, raw=raw)
            if source.avro:
                one("truncated bytes", "cut after the header", raw=fastavro_header_only(source.raw))
    total = sum(item.total for item in tallies.values())
    passes = sum(item.passes for item in tallies.values())
    crashes = sum(item.crashes for item in tallies.values())
    checks[f"the mutation run made {total} mutations over {len(tallies)} inputs"] = total > 0
    checks["no mutation gave a pass (an optional field removed may leave the good pass as it was)"] = passes == 0
    checks["no mutation crashed a command or left it without a verdict document"] = crashes == 0
    for name, item in tallies.items():
        for problem in item.problems[:5]:
            checks[f"{name}: {problem}"] = False
    detail = {
        name: {
            "mutations": item.total,
            "kinds": dict(sorted(item.by_kind.items())),
            "passes": item.passes,
            "crashes": item.crashes,
            "optional_left_good": item.equal,
        }
        for name, item in tallies.items()
    }
    return checks, detail


MARKER = "QXMARKERQX"  # a synthetic value that no diagnostic may print


def silent(result: Result) -> bool:
    """The verdict's whole output, as printed, holds no trace of the marker."""
    return MARKER not in result.text and MARKER not in json.dumps(result.doc)


def put_backup(bench: Bench, document: Any) -> None:
    """Replace the rerun's stored backup and give the recovery record its SHA-256, so only the backup's contents differ."""
    body = document if isinstance(document, bytes) else json.dumps(document).encode()
    bench.world.bucket.put(pf.BACKUP_KEY.format(run=Y), body)
    edit_object(bench, committed_key(), lambda doc: doc["publish_run"].update(backup_sha256=hashlib.sha256(body).hexdigest()))


def edit_backup(bench: Bench, change: Callable[[dict[str, Any]], object]) -> None:
    document = json.loads(bench.world.bucket.objects[pf.BACKUP_KEY.format(run=Y)])
    change(document)
    put_backup(bench, document)


def held_version(bench: Bench, **changes: Any) -> None:
    """The rerun's held lease version in the lease history holds changed fields (the version's own bytes, so the listing names their size; the current
    object stays as written)."""
    rows = bench.world.bucket.history[LEASE_KEY]
    at = next(position for position, (_, _, body) in enumerate(rows) if body is not None and json.loads(body).get("run_id") == Y)
    version, modified, body = rows[at]
    rows[at] = (version, modified, json.dumps({**json.loads(body or b"{}"), **changes}).encode())


def wide_ids(world: World) -> None:
    """Snapshot IDs of 19 digits, as Iceberg's Java writer makes them (a positive long)."""
    gap = 1_000_000_000_000_000_000
    for table in world.tables.values():
        table.snapshots[0].snapshot_id += gap
        table.refs[MAIN] += gap
    world.ledger[BASE_RUN] = {name: world.tables[name].refs[MAIN] for name in TABLES}
    world.counter += gap
    world.write_all()


def round_eight() -> Check:
    """The findings of the second review of design 3: every piece of evidence is parsed whole and bound to the interrupted run's identity before it counts."""
    checks: Check = {}

    # item 1: the stop is bound to the interrupted run's task by the record of the call itself
    foreign = Bench()
    foreign.plan()
    foreign.begin()
    advance_to(foreign.world, "first_branch")
    other_task = foreign.world.jobs[X].arn.rsplit("/", 1)[0] + "/" + "f" * 32
    foreign.world.ecs.stop_task(cluster=CLUSTER, task=foreign.world.jobs[X].arn, reason="foreign stop")
    foreign.world.trail.add(foreign.world.now, OPERATOR, {"cluster": CLUSTER, "task": other_task, "reason": foreign.token()})
    foreign.rerun()
    until_lease(foreign.world, Y)
    settle(foreign.world)
    drop_task_of_x(foreign)
    result = foreign.verdict()
    tie(
        "r8_stop_bound",
        "a foreign stop of the interrupted run's task and the token on a call of another task that holds no answer, after ECS dropped the task: unproven "
        "(the unread call may be the test's own earlier stop)",
        has(result, "unproven", "not bound to a task") and result.checks()["stop_in_publish"] is None,
        checks,
    )

    def token_on_other_dropped(b: Bench) -> None:
        job = b.world.start(OTHER)
        b.world.ecs.stop_task(cluster=CLUSTER, task=job.arn, reason=b.token())
        drop_task_of_x(b)
        b.world.ecs.tasks.pop(job.arn)

    result = tampered(token_on_other_dropped)
    tie(
        "r8_stop_bound",
        "the token on a StopTask call whose record names another run's task, after ECS dropped both tasks: fail",
        has(result, "fail", "stopped another task") and result.checks()["stop_in_publish"] is False,
        checks,
    )
    result = tampered(in_turn(drop_task_of_x, lambda b: token_stop(b, lambda event, record: record.update(responseElements=None))))
    tie(
        "r8_stop_bound",
        "the test's StopTask record holds no stopped task, after ECS dropped the task: unproven (no record binds the call to the run)",
        has(result, "unproven", "bound") and result.checks()["stop_in_publish"] is None,
        checks,
    )

    def other_run(event: dict[str, Any], record: dict[str, Any]) -> None:
        record["responseElements"]["task"]["overrides"]["containerOverrides"][0]["environment"][0].update(value=OTHER)

    result = tampered(in_turn(drop_task_of_x, lambda b: token_stop(b, other_run)))
    tie(
        "r8_stop_bound",
        "the test's StopTask record names a task of another run, after ECS dropped the task: never a pass",
        never_pass(result) and result.checks()["stop_in_publish"] is not True,
        checks,
    )
    other_arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{'e' * 32}"
    result = tampered(in_turn(drop_task_of_x, lambda b: token_stop(b, lambda event, record: record["responseElements"]["task"].update(taskArn=other_arn))))
    tie(
        "r8_stop_bound",
        "the test's StopTask record answers another task ARN than its request names, after ECS dropped the task: unproven",
        has(result, "unproven", "bound") and result.checks()["stop_in_publish"] is None,
        checks,
    )
    result = tampered(lambda b: token_stop(b, lambda event, record: record["responseElements"]["task"].update(startedBy="someone-else")))
    tie(
        "r8_stop_bound",
        "the test's StopTask record names a task that the launcher did not start, while ECS lists the task: never a pass",
        never_pass(result) and result.checks()["stop_in_publish"] is not True,
        checks,
    )

    # item 2: each lease version is the whole lease record of this layer and namespace (its expiry is set against no clock: design 6 round 5)
    for label, fields, expected in (
        ("a lease version of another layer and namespace", {"layer": "silver", "namespace": "silver"}, "fail"),
        ("a lease version whose expiry time and its text disagree", {"expires_utc": "2001-01-01T00:00:00Z"}, "fail"),
    ):
        result = tampered(partial(lambda b, changes: held_version(b, **changes), changes=fields))
        tie("r8_lease_record", f"{label}: {expected} on the lease history", has(result, expected) and result.checks()["lease_history"] is False, checks)
    result = tampered(lambda b: b.world.bucket.put(LEASE_KEY, json.dumps({**json.loads(b.world.bucket.objects[LEASE_KEY]), "token": "c" * 32})))
    tie("r8_lease_record", "a release record whose token no held version of this test took: fail", has(result, "fail") and never_pass(result), checks)

    # item 3: the backup is parsed as the backup document of the rerun
    result = tampered(lambda b: put_backup(b, {"wrong": True}))
    tie(
        "r8_backup_record",
        "a backup that is no backup document, with a matching SHA-256: unproven",
        has(result, "unproven", "backup") and result.checks()["recovery"] is None,
        checks,
    )
    result = tampered(lambda b: put_backup(b, b"not json"))
    tie("r8_backup_record", "a backup that does not parse, with a matching SHA-256: unproven", has(result, "unproven", "backup"), checks)
    result = tampered(lambda b: edit_backup(b, lambda d: d.update(run_id=X)))
    tie(
        "r8_backup_record",
        "a well-formed backup of the interrupted run, with a matching SHA-256: unproven, the backup read names another run",
        has(result, "unproven", "stored backup's run_id does not meet the run") and not result.doc.get("fails"),
        checks,
    )
    result = tampered(lambda b: edit_backup(b, lambda d: d["tables"][TABLES[0]]["refs"].update(main=OTHER_MAIN)))
    tie(
        "r8_backup_record",
        "a backup whose main of a table is not the baseline's, with a matching SHA-256: fail on the recovery",
        has(result, "fail", "backup") and result.checks()["recovery"] is False,
        checks,
    )
    result = tampered(lambda b: edit_backup(b, lambda d: d["tables"].pop(TABLES[1])))
    tie("r8_backup_record", "a backup that leaves out a table of the layer: fail on the recovery", has(result, "fail", "backup"), checks)
    result = tampered(lambda b: edit_backup(b, lambda d: d.update(namespace="silver")))
    tie("r8_backup_record", "a backup of another namespace: fail on the recovery", has(result, "fail", "backup"), checks)

    # item 4: every Airflow event that sets a DAG's pause state, by its closed name
    def pause_pair(event: str, dag: str | None) -> Callable[[World], None]:
        return in_turn(lambda world: world.set_paused(True, event, dag), lambda world: world.set_paused(False, event, dag))

    tie(
        "r8_pause_events",
        "the verifier's closed list of pause and resume events is trigger_dag's",
        pf.PAUSE_EVENTS == trigger_dag.PAUSE_EVENTS,
        checks,
    )
    for event, dag, expected in (
        ("patch_dag", pf.DAG, "fail"),
        ("patch_dags", None, "unproven"),
        ("bulk_dags", None, "unproven"),
        ("cli_dag_pause", pf.DAG, "fail"),
    ):
        _, seen = finished(after={"rerun": pause_pair(event, dag)})
        result = seen["verdict"]
        tie(
            "r8_pause_events",
            f"a {event} pause and resume during the test: {expected} on no_pause",
            result.word == expected and result.checks()["no_pause"] is (False if expected == "fail" else None),
            checks,
        )
    _, seen = finished(after={"rerun": in_turn(lambda world: world.set_paused(False, "cli_dag_unpause", pf.DAG))})
    tie("r8_pause_events", "a cli_dag_unpause of the active DAG alone: pass", clean(seen["verdict"]), checks)
    result = tampered(lambda b: serve_listing_with(b, lambda listing: listing["pause_events"].append({**PAUSE_ROW, "event": "patch_dag_run"})))
    tie("r8_pause_events", "an audit row of an event outside the closed list in the listing: unproven", has(result, "unproven", "run listing"), checks)

    # item 5: snapshot IDs of the full positive Java long range
    wide = Bench(tweak=wide_ids)
    planned = wide.plan()
    seen = walk(wide) if planned.word == "planned" else {}
    tie(
        "r8_snapshot_ids",
        "19-digit snapshot IDs: plan, every check and the verdict pass",
        planned.word == "planned" and all(seen[step].word == "holds" for step in pf.STEPS) and clean(seen["verdict"]),
        checks,
    )
    for label, value in (("2**63, one past the long range", 2**63), ("0, below the positive range", 0)):

        def too_wide(b: Bench, value: int = value) -> None:
            b.tamper["load"] = lambda table, answer: (
                {**answer, "metadata": {**answer["metadata"], "current-snapshot-id": value}} if table == TABLES[0] else answer
            )

        result = tampered(too_wide)
        tie("r8_snapshot_ids", f"a snapshot ID of {label}: unproven with the field path", has(result, "unproven", "current-snapshot-id"), checks)

    bench = Bench()
    walk(bench, until="rerun")
    document = json.loads(bench.baseline.read_text())
    document["tables"][TABLES[0]]["parents"][str(2**63)] = None
    bench.baseline.write_text(json.dumps(document))
    tie(
        "r8_snapshot_ids",
        "a baseline that names a snapshot ID past the long range as a known snapshot: unproven, the bound of a number text",
        has(bench.verdict(), "unproven", "baseline: SchemaError", "number out of range"),
        checks,
    )

    # item 6: closed inputs and diagnostics without values
    result = tampered(lambda b: b.world.confs[Y].update(mode="fixture"))
    tie(
        "r8_closed_inputs",
        "the rerun submitted in fixture mode: fail on the runs",
        has(result, "fail", "conf") and result.checks()["runs_settled"] is False,
        checks,
    )
    result = tampered(lambda b: b.world.confs[Y].update(extra_key="x"))
    tie("r8_closed_inputs", "the rerun's conf with a key the test does not send: fail on the runs", has(result, "fail", "conf"), checks)
    result = tampered(lambda b: token_stop(b, lambda event, record: event.update(EventId="different-synthetic-event-id")))
    tie(
        "r8_closed_inputs",
        "a CloudTrail event whose listed ID differs from its record's eventID: unproven (the record is one unparsed row)",
        has(result, "unproven", "eventID disagree") and result.checks()["stop_in_publish"] is None,
        checks,
    )
    for label, change in (
        ("an unknown key in the recovery record", lambda b: edit_object(b, committed_key(), lambda d: d.update({MARKER: 1}))),
        ("an unknown recovery mode", lambda b: edit_object(b, committed_key(), lambda d: d.update(mode=MARKER))),
        ("an unknown key in a metadata file's properties", lambda b: edit_object(b, current_file(b), lambda d: d["properties"].update({MARKER: 1}))),
        ("an unknown key in the backup", lambda b: edit_backup(b, lambda d: d.update({MARKER: 1}))),
        ("a branch of another writer", lambda b: foreign_branch(b)),
        ("a task of another run", lambda b: b.world.ecs.finish(b.world.start(MARKER).arn)),
    ):
        result = tampered(change)
        tie("r8_closed_inputs", f"{label}: never a pass, and no diagnostic prints its name or value", never_pass(result) and silent(result), checks)
    return checks


def second_stop(error: str | None, task: Callable[[Bench], str] = lambda b: b.world.jobs[X].arn) -> Callable[[Bench], None]:
    """Another StopTask call that names the interrupted run's task, after the test: failed with ``error``, or (None) a success whose record holds no answer."""

    def change(bench: Bench) -> None:
        bench.world.trail.add(bench.world.now, OPERATOR, {"cluster": CLUSTER, "task": task(bench), "reason": "second synthetic stop"}, error=error)

    return change


def both_ages(change: Callable[[Bench], object]) -> tuple[Result, Result]:
    """The verdict after ``change`` while ECS lists the interrupted run's task, and after ECS dropped it."""
    return tampered(change), tampered(in_turn(change, drop_task_of_x))


def unrelated_stop(cluster: str, run: str = OTHER) -> Callable[[Bench], None]:
    """A successful StopTask call of a task that is not the test's, in ``cluster``, whose answered task carries no startedBy (ECS's own example) and names
    ``run`` as its RUN_ID: another run by default, or the interrupted run, which makes it a task of the run."""

    def change(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{cluster}/{'d' * 32}"
        task.update(taskArn=arn, overrides={"containerOverrides": [{"name": "publish", "environment": [{"name": "RUN_ID", "value": run}]}]})
        task.pop("startedBy")
        bench.world.trail.add(bench.world.now, OPERATOR, {"cluster": cluster, "task": arn}, task=task)

    return change


def round_nine() -> Check:
    """The findings of the third review of design 3: every record in the evidence window is judged, filters narrow only by identity after parsing, and the
    backup's rows are parsed with the producer's own row type."""
    checks: Check = {}

    # item 1: every StopTask record that names the interrupted run's task is judged, whether or not ECS still lists the task
    for error, expected in (("ClientException", "pass"), ("ServerException", "unproven"), ("SyntheticUnlistedError", "unproven"), (None, "unproven")):
        listed, aged = both_ages(second_stop(error))
        kind = f"a failed one ({error})" if error else "a successful one whose record holds no answer"
        tie(
            "r9_stop_every_record",
            f"a second StopTask call of the interrupted run's task, {kind}, while ECS lists the task and after ECS dropped it: {expected} both times",
            all(clean(result) if expected == "pass" else has(result, expected) and result.checks()["stop_in_publish"] is None for result in (listed, aged)),
            checks,
        )
    listed, aged = both_ages(second_stop("ServerException", lambda b: b.world.jobs[X].arn.rsplit("/", 1)[1]))
    tie(
        "r9_stop_every_record",
        "a second, failed StopTask call (ServerException) that names the interrupted run's task by its ID alone, both ECS states: unproven both times",
        all(has(result, "unproven") and result.checks()["stop_in_publish"] is None for result in (listed, aged)),
        checks,
    )

    def refused_with_answer(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        second_stop("ClientException")(bench)
        record = json.loads(bench.world.trail.events[-1]["CloudTrailEvent"])
        bench.world.trail.events[-1]["CloudTrailEvent"] = json.dumps({**record, "responseElements": {"task": task}})

    listed, aged = both_ages(refused_with_answer)
    tie(
        "r9_stop_every_record",
        "a second StopTask call of the interrupted run's task refused (ClientException) yet carrying the answered task, both ECS states: unproven both times",
        all(has(result, "unproven") and result.checks()["stop_in_publish"] is None for result in (listed, aged)),
        checks,
    )

    def answers_x(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        other = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{'c' * 32}"
        bench.world.trail.add(bench.world.now, OPERATOR, {"cluster": CLUSTER, "task": other, "reason": "second synthetic stop"}, task=task)

    listed, aged = both_ages(answers_x)
    tie(
        "r9_stop_every_record",
        "another StopTask call whose request names another task and whose record answers the interrupted run's task, both ECS states: unproven both times",
        all(has(result, "unproven") and result.checks()["stop_in_publish"] is None for result in (listed, aged)),
        checks,
    )
    result = tampered(in_turn(drop_task_of_x, lambda b: token_stop(b, lambda event, record: record.update(errorCode="ServerException"))))
    tie(
        "r9_stop_every_record",
        "the test's own StopTask record carries an error code and its answer, after ECS dropped the task: never a pass",
        never_pass(result) and result.checks()["stop_in_publish"] is not True,
        checks,
    )

    # item 2: each backup row is the producer's row (gold_publish.SnapshotRow), and the backup's lineage holds its main and the baseline's snapshots
    def backup_table(**fields: Any) -> Callable[[Bench], None]:
        return lambda b: edit_backup(b, lambda d: d["tables"][TABLES[0]].update(fields))

    def rows(change: Callable[[list[Any], int], list[Any]]) -> Callable[[Bench], None]:
        """Change the first table's backup rows: ``change`` takes the rows and the backup's main and returns the new rows."""

        def edit(document: dict[str, Any]) -> None:
            entry = document["tables"][TABLES[0]]
            entry["snapshots"] = change(entry["snapshots"], entry["refs"]["main"])

        return lambda b: edit_backup(b, edit)

    for label, change, expected in (
        ("a lineage of one empty row", backup_table(snapshots=[[]]), "unproven"),
        ("a lineage row of three texts", backup_table(snapshots=[["x", "y", "z"]]), "unproven"),
        ("lineage rows in another order of fields", rows(lambda found, _: [[row[2], row[0], row[1]] for row in found]), "unproven"),
        ("lineage rows of four fields", rows(lambda found, _: [[*row, "extra"] for row in found]), "unproven"),
        ("a lineage row whose snapshot ID is a boolean", rows(lambda found, _: [[True, *row[1:]] for row in found[:1]] + found[1:]), "unproven"),
        ("a lineage without the baseline's snapshots or its main", backup_table(snapshots=[[1, None, "append"]]), "fail"),
        ("a lineage that leaves out its main", rows(lambda found, main: [row for row in found if row[0] != main]), "fail"),
        ("a lineage that gives a baseline snapshot another parent", rows(lambda found, _: [[row[0], row[1] or 7, row[2]] for row in found]), "fail"),
        ("a backup with no metadata file for a table that has a main", backup_table(metadata_file=None), "fail"),
    ):
        result = tampered(change)
        tie(
            "r9_backup_rows",
            f"{label}, with a matching SHA-256: {expected} on the recovery",
            has(result, expected, "backup") and result.checks()["recovery"] is (False if expected == "fail" else None),
            checks,
        )
    wrong: dict[int, tuple[Any, ...]] = {0: (None, "1", True, 1.5, [], {}), 1: ("1", True, 1.5, [], {}), 2: (None, 1, True, [], {})}  # outside each type

    def swap(at: int, value: Any) -> Callable[[list[Any], int], list[Any]]:
        return lambda found, _: [[*row[:at], value, *row[at + 1 :]] for row in found]

    unproven = [has(tampered(rows(swap(at, value))), "unproven", "snapshot row") for at, values in wrong.items() for value in values]
    tie(
        "r9_backup_rows", f"each field of every backup row given a value outside its type ({len(unproven)} rows): unproven on the backup", all(unproven), checks
    )

    # item 3: a StopTask call of another cluster or another task is left out by its identity before any of its fields is required
    for label, cluster in (("another cluster", "synthetic_other_cluster"), ("the test's cluster", CLUSTER)):
        result = tampered(unrelated_stop(cluster))
        tie("r9_unrelated_stop", f"a clean test and a StopTask call of another task in {label}, its answer without startedBy: pass", clean(result), checks)
    result = tampered(in_turn(unrelated_stop("synthetic_other_cluster"), drop_task_of_x))
    tie("r9_unrelated_stop", "the same call of another cluster after ECS dropped the interrupted run's task: pass", clean(result), checks)
    result = tampered(lambda b: token_stop(b, lambda event, record: record["responseElements"]["task"].pop("startedBy")))
    tie(
        "r9_unrelated_stop",
        "the test's own StopTask answer without startedBy: unproven on the stop",
        has(result, "unproven") and result.checks()["stop_in_publish"] is None,
        checks,
    )

    # item 4: every pause event whose DAG filter can match the test DAG is judged, not only exact DAG IDs
    def pause_pair(event: str, dag: str) -> Callable[[World], None]:
        return in_turn(lambda world: world.set_paused(True, event, dag), lambda world: world.set_paused(False, event, dag))

    for label, event, dag, expected in (
        ("a CLI pause and resume by the regex ^gold_.*", "cli_dag_pause", "^gold_.*", "unproven"),
        ("a CLI pause and resume by a regex that is not valid", "cli_dag_pause", "gold_(", "unproven"),
        ("a CLI pause and resume by the regex ^silver_.*, a filter the verifier does not evaluate", "cli_dag_pause", "^silver_.*", "unproven"),
        ("a CLI pause and resume by the plain ID gold_transform, a part of the DAG's ID", "cli_dag_pause", "gold_transform", "unproven"),
        ("a CLI pause and resume of another DAG by its plain ID", "cli_dag_pause", "silver_transform_dag", "pass"),
        ("an API pause and resume of another DAG by its ID", "patch_dag", "silver_transform_dag", "pass"),
        ("an API bulk pause and resume that names another DAG", "patch_dags", "silver_transform_dag", "unproven"),
    ):
        _, seen = finished(after={"rerun": pause_pair(event, dag)})
        result = seen["verdict"]
        tie(
            "r9_pause_regex",
            f"{label}, read through --runs: {expected}",
            clean(result) if expected == "pass" else has(result, expected) and result.checks()["no_pause"] is None,
            checks,
        )
    return checks


def run_task_stop(
    status: Any = "RUNNING",
    request: str | None = None,
    cluster: str | None = CLUSTER,
    task_cluster: str = CLUSTER,
    reason: str = "synthetic stop of another attempt",
) -> Callable[[Bench], None]:
    """A successful StopTask call whose record answers a second task of the interrupted run: started by the launcher for the run's last attempt, with
    ``status`` as its lastStatus, its ARN in ``task_cluster``. The request names ``request`` (the answered task by default) in ``cluster`` (None omits it)."""

    def change(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        task.update(
            taskArn=f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{task_cluster}/{'c' * 32}",
            startedBy=EcsAdapter.identity(f"{X}:{pf.LAYER}:{pf.ATTEMPTS[-1]}"),
            lastStatus=status,
        )
        asked = {"task": request or task["taskArn"], "reason": reason} | ({} if cluster is None else {"cluster": cluster})
        bench.world.trail.add(bench.world.now, OPERATOR, asked, task=task)

    return change


def foreign_request(cluster: str | None, answer_x: bool = True) -> Callable[[Bench], None]:
    """A successful StopTask call whose request names ``cluster`` (None omits it): its answer is the interrupted run's task (``answer_x``), or a task in
    that cluster that carries the run's identity and the test's token as its reason."""

    def change(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        reason = "second synthetic stop"
        if not answer_x:
            task["taskArn"] = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{cluster}/{'d' * 32}"
            reason = bench.token()
        asked = {"task": task["taskArn"], "reason": reason} | ({} if cluster is None else {"cluster": cluster})
        bench.world.trail.add(bench.world.now, OPERATOR, asked, task=task)

    return change


def extra_backup_row(snapshot: int, parent: int | None) -> Callable[[Bench], None]:
    return lambda b: edit_backup(b, lambda d: d["tables"][TABLES[0]]["snapshots"].append([snapshot, parent, "append"]))


def round_ten() -> Check:
    """The findings of the fourth review of design 3: no StopTask record that names, answers or asks for a task of the run, in any cluster, leaves before
    judgment, and a backup row's IDs are bounded as Iceberg emits them (a positive signed 64-bit long)."""
    checks: Check = {}

    def unproven_both(change: Callable[[Bench], object]) -> bool:
        return all(has(result, "unproven") and result.checks()["stop_in_publish"] is None for result in both_ages(change))

    # item 1: a record of a second task of the run is judged whatever its other fields hold and whatever task its request names
    for label, change in (
        ("a well-formed answer of a second task of the run", run_task_stop()),
        ("an answer of a second task of the run whose lastStatus is the number 27", run_task_stop(27)),
        ("an answer of a second task of the run whose lastStatus is an object", run_task_stop({"value": "STOPPED"})),
        ("a well-formed answer of a second task of the run for a request that names a third task", run_task_stop(request="d" * 32)),
        ("a malformed answer of a second task of the run for a request that names a third task", run_task_stop(27, request="d" * 32)),
    ):
        tie(
            "r10_stop_selection",
            f"{label}, while ECS lists the interrupted run's task and after ECS dropped it: unproven both times",
            unproven_both(change),
            checks,
        )

    # item 2: a record that names or answers a task of the run, or carries the token, is judged in any cluster; its cluster must be the test's
    other = "synthetic_other_cluster"
    for label, change in (
        ("a request in another cluster whose answer is the interrupted run's task", foreign_request(other)),
        ("a request without a cluster whose answer is the interrupted run's task", foreign_request(None)),
        ("a request with the test's token for a task of another cluster that carries the run's identity", foreign_request(other, answer_x=False)),
        ("a malformed answer of a second task of the run in another cluster", run_task_stop(27, cluster=other, task_cluster=other)),
        ("a well-formed answer of a second task of the run in another cluster", run_task_stop(cluster=other, task_cluster=other)),
    ):
        tie("r10_stop_cluster", f"{label}, both ECS states: unproven both times", unproven_both(change), checks)

    def own_stop_cluster(cluster: str | None) -> Callable[[Bench], None]:
        """The test's own StopTask record with its request in ``cluster``, or (None) without a cluster."""

        def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
            record["requestParameters"].pop("cluster")
            record["requestParameters"].update({} if cluster is None else {"cluster": cluster})

        return lambda b: token_stop(b, edit)

    for label, cluster in (("in another cluster", other), ("without a cluster (the test's stop always names one)", None)):
        listed, aged = both_ages(own_stop_cluster(cluster))
        tie(
            "r10_stop_cluster",
            f"the test's own StopTask record with its request {label}, both ECS states: unproven on the cluster both times",
            all(has(result, "unproven", "cluster") and result.checks()["stop_in_publish"] is None for result in (listed, aged)),
            checks,
        )
    for cluster in (other, CLUSTER):
        result = tampered(unrelated_stop(cluster))
        tie(
            "r10_stop_cluster",
            f"a clean test and a StopTask call of another task in {cluster}, its answer without startedBy: still a pass",
            clean(result),
            checks,
        )
        tie(
            "r10_stop_cluster",
            f"a StopTask call in {cluster} whose answer without startedBy names the interrupted run as its RUN_ID, both ECS states: unproven both times",
            unproven_both(unrelated_stop(cluster, X)),
            checks,
        )

    # item 3: each backup row's snapshot and parent IDs are positive signed 64-bit longs, as Iceberg writes them
    for snapshot, parent in ((2**63, None), (0, None), (-1, None), (2**63 - 1, 2**63), (2**63 - 1, 0), (2**63 - 1, -1)):
        result = tampered(extra_backup_row(snapshot, parent))
        tie(
            "r10_snapshot_bounds",
            f"an added backup row with snapshot ID {snapshot} and parent {parent}, with a matching SHA-256: unproven on the backup",
            has(result, "unproven", "snapshot row") and result.checks()["recovery"] is None,
            checks,
        )
    for snapshot, parent in ((2**63 - 1, None), (1, 2**63 - 1)):
        result = tampered(extra_backup_row(snapshot, parent))
        tie("r10_snapshot_bounds", f"an added backup row with snapshot ID {snapshot} and parent {parent}, the long range's ends: a pass", clean(result), checks)
    return checks


BY_TEST = "<the reason of the test>"  # a reason that stop_record replaces with the bench's token
KEEP = "<as the interrupted run's task>"  # a run or launcher that stop_record leaves as the interrupted run's task carries it


def launch_of(run: str) -> str:
    """The launcher's startedBy for the last attempt of ``run``."""
    return EcsAdapter.identity(f"{run}:{pf.LAYER}:{pf.ATTEMPTS[-1]}")


def stop_record(
    task_id: str = "c" * 32,
    *,
    run: str = OTHER,
    launcher: str | None = "",
    reason: str = "synthetic stop of another task",
    cluster: str | None = CLUSTER,
    arn_account: str = ACCOUNT,
    arn_cluster: str = CLUSTER,
    request: str | None = None,
    error: str | None = None,
    answer: bool = True,
) -> Callable[[Bench], None]:
    """One more StopTask record. Its answer is a task ``task_id`` in ``arn_cluster`` of ``arn_account`` whose RUN_ID is ``run`` and whose startedBy is the
    launcher's identity of ``launcher`` (empty: of ``run``; None: no startedBy); KEEP leaves either as the interrupted run's task has it. The request names
    ``request`` (the answer's ARN by default) in ``cluster`` (None omits it) with ``reason`` (BY_TEST: the test's token). A record with ``error`` or without
    ``answer`` holds no answered task."""

    def change(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        arn = f"arn:aws:ecs:{REGION}:{arn_account}:task/{arn_cluster}/{task_id}"
        task.update(taskArn=arn)
        if run != KEEP:
            task.update(overrides={"containerOverrides": [{"name": "publish", "environment": [{"name": "RUN_ID", "value": run}]}]})
        if launcher != KEEP:
            task.pop("startedBy")
            task.update({} if launcher is None else {"startedBy": launch_of(X if run == KEEP and not launcher else launcher or run)})
        asked = {"task": request or arn, "reason": bench.token() if reason == BY_TEST else reason} | ({} if cluster is None else {"cluster": cluster})
        bench.world.trail.add(bench.world.now, OPERATOR, asked, error=error, task=task if answer else None)

    return change


def x_record(**changes: Any) -> Callable[[Bench], None]:
    """One more StopTask record of the interrupted run's own task: ``stop_record`` with X's task ID, run and launcher unless ``changes`` name others."""
    return lambda b: stop_record(**{"task_id": b.world.jobs[X].arn.rsplit("/", 1)[1], "run": KEEP, "launcher": KEEP} | changes)(b)


def own_cluster(cluster: str | None) -> Callable[[Bench], None]:
    """The test's own StopTask record with its request's cluster set to ``cluster``, or (None) without a cluster."""

    def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
        record["requestParameters"].pop("cluster")
        record["requestParameters"].update({} if cluster is None else {"cluster": cluster})

    return lambda b: token_stop(b, edit)


def answered_with(error: str) -> Callable[[Bench], None]:
    """A StopTask record of the interrupted run's task that failed with ``error`` yet keeps the answered task."""

    def change(bench: Bench) -> None:
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        x_record(error=error, answer=False)(bench)
        record = json.loads(bench.world.trail.events[-1]["CloudTrailEvent"])
        bench.world.trail.events[-1]["CloudTrailEvent"] = json.dumps({**record, "responseElements": {"task": task}})

    return change


EXPECTED_CHECK = {"pass": True, "fail": False, "unproven": None}


def round_eleven() -> Check:
    """The fifth review of design 3: one closed decision table over every StopTask record in the window. Each record is parsed with full identity and put
    in exactly one class (own stop, foreign refused, foreign success, foreign success of the run's task, unparsed, contradiction); any unparsed or
    contradiction record makes the verdict unproven, with the faults the other records show suspected, a fail needs a complete read, and a pass needs
    exactly one own stop. Every row runs while ECS lists the
    interrupted run's task and after ECS dropped it, and both must agree: the listing never changes a class."""
    checks: Check = {}
    other = "synthetic_other_cluster"
    foreign_account = "222222222222"
    full = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"

    def row(finding: str, label: str, change: Callable[[Bench], object], word: str, fragment: str = "") -> None:
        results = both_ages(change)
        ok = all(has(result, word, fragment) and check_is(result, "stop_in_publish", word) for result in results)
        tie(finding, f"{label}, while ECS lists the interrupted run's task and after ECS dropped it: {word} both times", ok, checks)

    table = "r11_decision_table"
    # class: own stop (this run's task, the test's cluster, the token, a sound answer)
    row(table, "own stop: the clean test", lambda b: None, "pass")
    row(table, "own stop: the request names the test's cluster by its full ARN", own_cluster(full), "pass")
    # class: foreign refused (an error code of STOP_REFUSALS and no answer)
    row(
        table,
        "foreign refused: ClientException in another cluster naming the run's task ARN",
        x_record(cluster=other, error="ClientException", answer=False),
        "pass",
    )
    row(table, "foreign refused: AccessDeniedException naming the run's task", x_record(error="AccessDeniedException", answer=False), "pass")
    row(
        table,
        "foreign refused: ClientException with the token and a whole unrelated task ID",
        stop_record("e" * 32, reason=BY_TEST, error="ClientException"),
        "pass",
    )
    # class: foreign success (another run's task, every identity it claims consistent)
    row(table, "foreign success: another run's task in the test's cluster", stop_record(), "pass")
    row(table, "foreign success: another run's task in another cluster, no startedBy", stop_record(launcher=None, cluster=other, arn_cluster=other), "pass")
    row(table, "foreign success with the token: another run's task", stop_record(reason=BY_TEST), "fail", "stopped another task")
    # class: foreign success of the run's task (every bind holds, not the token)
    row(
        table,
        "the run's task stopped with another reason and no own stop",
        lambda b: token_stop(b, lambda e, r: r["requestParameters"].update(reason="x")),
        "fail",
    )
    row(table, "own stop and a second stop of the run's task with another reason", x_record(reason="second synthetic stop"), "unproven", "more than one")
    row(table, "two own stops of the run's task", x_record(reason=BY_TEST), "unproven", "more than one")
    row(table, "no own stop at all", lambda b: b.world.trail.events.clear(), "unproven", "no StopTask call")
    # class: unparsed
    row(table, "unparsed: the own stop names no cluster", own_cluster(None), "unproven", "cluster")
    row(
        table,
        "unparsed: the own stop's cluster is a malformed text ending in the cluster's name",
        own_cluster(f"not-a-cluster-arn/{CLUSTER}"),
        "unproven",
        "cluster",
    )
    row(
        table,
        "unparsed: a refused call whose task is not a task ID or ARN",
        stop_record(request="a", reason=BY_TEST, error="ClientException"),
        "unproven",
        "whole task ID",
    )
    row(table, "unparsed: a successful call that holds no answer", x_record(answer=False), "unproven", "bound")
    row(table, "unparsed: ServerException naming the run's task", x_record(error="ServerException", answer=False), "unproven", "failed")
    row(table, "unparsed: AccessDenied (not ECS's code) naming the run's task", x_record(error="AccessDenied", answer=False), "unproven", "failed")
    # class: contradiction
    row(table, "contradiction: a failed call that keeps an answered task", answered_with("ClientException"), "unproven", "failed")
    row(table, "contradiction: the request names another task than the answer", x_record(request="c" * 32), "unproven")
    row(table, "contradiction: the answer's ARN is in another account than the request", stop_record(arn_account=foreign_account), "unproven")
    row(
        table,
        "contradiction: two records answer one task ID with different runs",
        in_turn(stop_record(), stop_record(run=BASE_RUN, reason="another synthetic stop")),
        "unproven",
    )
    # an unparsed or contradiction record beside a fault: unproven with the fault suspected; a pass only with exactly one own stop
    row(
        table,
        "order: a foreign token stop and an unparsed record",
        in_turn(stop_record(reason=BY_TEST), x_record(error="ServerException", answer=False)),
        SUSPECTED,
    )
    row(
        table,
        "order: the run's task stopped by another call, no own stop, and a contradiction",
        in_turn(lambda b: token_stop(b, lambda e, r: r["requestParameters"].update(reason="x")), answered_with("ClientException")),
        SUSPECTED,
    )

    # the ECS listing adds evidence and changes no class: while ECS lists a stopped task of the run, the own stop must answer it
    def substitute(event: dict[str, Any], record: dict[str, Any]) -> None:
        task = record["responseElements"]["task"]
        task["taskArn"] = task["taskArn"].rsplit("/", 1)[0] + "/" + "c" * 32
        record["requestParameters"]["task"] = task["taskArn"]

    listed, aged = both_ages(lambda b: token_stop(b, substitute))
    tie(
        table,
        "the own stop answers another task of the run than the one ECS lists as stopped: unproven while listed, a pass (its own class) after ECS dropped it",
        has(listed, "unproven", "does not answer") and listed.checks()["stop_in_publish"] is None and clean(aged),
        checks,
    )

    # finding 1: a second record of the run's task, or a second task, whose identity contradicts the run's
    h1 = "r11_stop_identity"
    row(h1, "the same ARN answered again with another run's RUN_ID and launcher identity", x_record(run=OTHER, reason="second synthetic stop"), "unproven")
    row(h1, "a second task with the run's RUN_ID and another run's launcher identity", stop_record(run=X, launcher=OTHER), "unproven")
    row(h1, "a second task with the run's launcher identity and another run's RUN_ID", stop_record(launcher=X), "unproven")
    row(h1, "the same ARN answered again with the run's RUN_ID and no startedBy", x_record(launcher=None, reason="second synthetic stop"), "unproven")
    # finding 2: the cluster is compared by its full ARN, and a record must name one
    h2 = "r11_stop_cluster"
    row(
        h2,
        "the own stop names a same-name cluster in another account",
        own_cluster(f"arn:aws:ecs:{REGION}:{foreign_account}:cluster/{CLUSTER}"),
        "unproven",
        "cluster",
    )
    row(
        h2,
        "the own stop names a same-name cluster in another region",
        own_cluster(f"arn:aws:ecs:other-region:{ACCOUNT}:cluster/{CLUSTER}"),
        "unproven",
        "cluster",
    )
    row(
        h2,
        "the own stop names a same-name cluster in another partition",
        own_cluster(f"arn:aws-cn:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"),
        "unproven",
        "cluster",
    )
    row(
        h2,
        "the own stop names a cluster ARN with a malformed suffix match",
        own_cluster(f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/x/{CLUSTER}"),
        "unproven",
        "cluster",
    )

    def moved(region: str, account: str) -> Callable[[Bench], None]:
        """The test's own StopTask record with every source of it (request, answer, caller and the record's region and account) in a cluster of the test's
        name in ``region`` and ``account``: the sources agree with each other, not with the test."""

        def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
            text = json.dumps(record).replace(REGION, region).replace(ACCOUNT, account)
            record.clear()
            record.update(json.loads(text))
            record["requestParameters"].update(cluster=f"arn:aws:ecs:{region}:{account}:cluster/{CLUSTER}")

        return lambda b: token_stop(b, edit)

    for where, region, account in (("another account", REGION, foreign_account), ("another region", "other-region", ACCOUNT)):
        row(h2, f"the own stop's request and answer agree on a same-name cluster in {where}", moved(region, account), "unproven", "fails a bind")
    with mock.patch.object(sys.modules[__name__], "CLUSTER", "default"), mock.patch("scripts.orchestration.ecs_fake.CLUSTER", "default"):
        plan = Bench().plan()
        tie(h2, "a test planned for the cluster named default: planned", plan.word == "planned", checks)
        row(h2, "the cluster named default and the own stop without a cluster", own_cluster(None), "unproven", "cluster")
        row(h2, "the cluster named default and the own stop naming it", lambda b: None, "pass")
    # finding 3: a fault beside a foreign record whose outcome is unknown is suspected, never hidden
    m1 = "r11_fail_first"
    row(m1, "the token on another run's task", stop_record(reason=BY_TEST), "fail", "stopped another task")
    row(
        m1,
        "the token on another run's task and a foreign-cluster ServerException naming the run's task",
        in_turn(stop_record(reason=BY_TEST), x_record(cluster=other, error="ServerException", answer=False)),
        SUSPECTED,
    )
    # finding 4: a request's task is a whole task ID or ARN, never a substring
    m2 = "r11_task_form"
    unrelated = unrelated_stop(other)
    row(
        m2,
        "a refused token call naming task a, and an unrelated stop",
        in_turn(stop_record(request="a", reason=BY_TEST, error="ClientException"), unrelated),
        "unproven",
        "whole task ID",
    )
    row(
        m2,
        "a refused token call naming a whole unrelated task ID, and an unrelated stop",
        in_turn(stop_record("e" * 32, reason=BY_TEST, error="ClientException"), unrelated),
        "pass",
    )
    row(m2, "a request naming a task ID of 31 hex digits", x_record(request="c" * 31), "unproven", "whole task ID")
    row(
        m2,
        "a request naming a task ARN without its cluster",
        lambda b: x_record(request=f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{'c' * 32}")(b),
        "unproven",
        "whole task ID",
    )
    return checks


FOREIGN_ACCOUNT = "222222222222"
OTHER_FAMILY = "hai_job_silver_host_dev"
# The identity values of the genuine stop and a conflicting value for each, by the identity field they belong to. ``conflicting`` finds them in a source's
# value by their text, so it does not depend on how the verifier parses a source.
CONFLICTS = {
    "partition": ("arn:aws:", "arn:aws-cn:"),
    "region": (REGION, "other-region"),
    "account": (ACCOUNT, FOREIGN_ACCOUNT),
    "cluster": (CLUSTER, "other_cluster"),
    "family": (FAMILY, OTHER_FAMILY),
    "run": (X, OTHER),
}


def task_id_of(bench: Bench) -> str:
    return bench.world.jobs[X].arn.rsplit("/", 1)[1]


def enrich(event: dict[str, Any], record: dict[str, Any]) -> None:
    """Give the genuine stop every optional identity-bearing member that a live StopTask record or answer may carry, each agreeing with the stop."""
    task = record["responseElements"]["task"]
    arn = task["taskArn"]
    task_id = arn.rsplit("/", 1)[1]
    task.update(
        clusterArn=f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}",
        group=f"family:{FAMILY}",
        containerInstanceArn=f"arn:aws:ecs:{REGION}:{ACCOUNT}:container-instance/{CLUSTER}/{'a' * 32}",
        tags=[{"key": "aws:ecs:clusterName", "value": CLUSTER}, {"key": "Project", "value": "healthcare_hai_prediction"}],
    )
    task["containers"] = [
        {**container, "taskArn": arn, "containerArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:container/{CLUSTER}/{task_id}/{uuid.UUID(int=number)}"}
        for number, container in enumerate(task["containers"])
    ]
    task["overrides"]["containerOverrides"].append({"name": "fetch", "environment": [{"name": "RUN_ID", "value": X}]})
    task["overrides"].update(taskRoleArn=f"arn:aws:iam::{ACCOUNT}:role/task_role", executionRoleArn=f"arn:aws:iam::{ACCOUNT}:role/execution_role")
    record["resources"] = [{"ARN": arn, "accountId": ACCOUNT}]
    record["userIdentity"]["sessionContext"] = {"sessionIssuer": {"type": "Role", "arn": f"arn:aws:iam::{ACCOUNT}:role/operator-role", "accountId": ACCOUNT}}
    event["Resources"] = [{"ResourceType": "AWS::ECS::Task", "ResourceName": arn}]


def located(root: Any, path: str) -> list[tuple[Any, ...]]:
    """The concrete places in ``root`` of an agreement path (``a.b[].c``): each one a tuple of keys and list positions. A member that is absent has none."""
    places: list[tuple[Any, ...]] = [()]
    for segment in path.split("."):
        name, many = segment.removesuffix("[]"), segment.endswith("[]")
        found: list[tuple[Any, ...]] = []
        for place in places:
            value = value_at(root, place)
            if isinstance(value, dict) and name in value:
                inner = value[name]
                if many and isinstance(inner, list):
                    found += [(*place, name, position) for position in range(len(inner))]
                elif not many:
                    found.append((*place, name))
        places = found
    return places


def value_at(root: Any, place: tuple[Any, ...]) -> Any:
    for key in place:
        root = root[key]
    return root


def conflicting(value: Any, task_id: str, launcher: str) -> list[tuple[str, Any]]:
    """Every value that differs from ``value`` in one identity field: each identity value found in it replaced by a conflicting one."""
    raw = json.dumps(value)
    pairs = [*CONFLICTS.items(), ("task", (task_id, "f" * 32)), ("launcher", (launcher, launch_of(OTHER)))]
    return [(name, json.loads(raw.replace(old, new))) for name, (old, new) in pairs if old in raw]


@dataclass(frozen=True)
class Variant:
    """One change of the genuine stop: a source (its root and place) set to a value that conflicts in one identity field."""

    label: str
    root: str
    place: tuple[Any, ...]
    value: Any


def variants(enriched: bool) -> list[Variant]:
    """Every single-field conflict of every identity-bearing place of the genuine stop (``enriched``: with every optional member that carries identity). The
    places are the agreement table's paths; the task-definition revision is left out: its one source is the definition ARN, and any revision of the job's
    family is the job's (r12_mutation_sweep's revision rows)."""
    bench = Bench()
    walk(bench, until="rerun")
    event = next(item for item in bench.world.trail.events if json.loads(item["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token())
    record = json.loads(event["CloudTrailEvent"])
    event = {key: value for key, value in event.items() if key != "CloudTrailEvent"}
    if enriched:
        enrich(event, record)
    roots = {"event": event, "record": record}
    launcher = record["responseElements"]["task"]["startedBy"]
    found: list[Variant] = []
    for path, _ in pf.AGREEMENT:
        root, _, rest = path.partition(".")
        for place in located(roots[root], rest):
            for name, value in conflicting(value_at(roots[root], place), task_id_of(bench), launcher):
                found.append(Variant(f"{root}{list(place)} {name}", root, place, value))
    return found


def applying(changes: list[Variant], enriched: bool) -> Callable[[Bench], None]:
    """The genuine stop (enriched or not) with each of ``changes`` made to it."""

    def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
        if enriched:
            enrich(event, record)
        for change in changes:
            target = event if change.root == "event" else record
            *parents, last = change.place
            value_at(target, tuple(parents))[last] = copy.deepcopy(change.value)

    return lambda b: token_stop(b, edit)


def schema_paths(schema: pf.Schema, prefix: str) -> Iterator[str]:
    """Every member path of a closed schema, written as the agreement table writes them (``[]`` for the items of a list, ``*`` for any key of a map)."""
    match schema:
        case pf.Rec(fields):
            for name, item in fields.items():
                yield f"{prefix}.{name}"
                yield from schema_paths(item, f"{prefix}.{name}")
        case pf.Seq(item):
            yield from schema_paths(item, f"{prefix}[]")
        case pf.Table(_, item, _, per_key):
            for name, value in (per_key or {}).items():
                yield f"{prefix}.{name}"
                yield from schema_paths(value, f"{prefix}.{name}")
            yield f"{prefix}.*"
            yield from schema_paths(item, f"{prefix}.*")
        case pf.Maybe(inner):
            yield from schema_paths(inner, prefix)
        case pf.Either(options):
            for option in options:
                yield from schema_paths(option, prefix)


def record_paths() -> list[str]:
    """Every member path of a StopTask event and its record, the answer included (the record keeps it as ``responseElements``)."""
    found = [*schema_paths(pf.TRAIL_EVENT, "event"), *schema_paths(pf.STOP_RECORD, "record"), *schema_paths(pf.STOP_ANSWER, "record.responseElements")]
    return sorted(set(found) - {"event.CloudTrailEvent"})


def covers(short: str, long: str) -> bool:
    """Whether the path ``short`` is ``long`` or holds it (``*`` matches any key)."""
    left, right = short.replace("[]", ".[]").split("."), long.replace("[]", ".[]").split(".")
    return len(left) <= len(right) and all(a == b or "*" in (a, b) for a, b in zip(left, right, strict=False))


def leaves(value: Any, path: str) -> Iterator[tuple[str, str]]:
    if isinstance(value, dict):
        for name, item in value.items():
            yield from leaves(item, f"{path}.{name}")
    elif isinstance(value, list):
        for item in value:
            yield from leaves(item, f"{path}[]")
    elif isinstance(value, str):
        yield path, value


BROKEN_RECORDS: dict[str, Callable[[dict[str, Any]], object]] = {
    "the request names no task": lambda record: record["requestParameters"].pop("task"),
    "the record's eventID is another event's": lambda record: record.update(eventID="event-other"),
    "the record's time is another time": lambda record: record.update(eventTime="2001-01-01T00:00:00Z"),
    "the answer is not of the answer's form": lambda record: record.update(responseElements={"task": {"taskArn": 7}}),
    "the request names no cluster": lambda record: record["requestParameters"].pop("cluster"),
    "a source of identity is not of its form": lambda record: record["responseElements"]["task"].update(clusterArn="not an arn"),
}
BROKEN_EVENTS: dict[str, Callable[[dict[str, Any]], object]] = {
    "the record is not JSON": lambda event: event.update(CloudTrailEvent="{not json"),
    "the record is cut": lambda event: event.update(CloudTrailEvent=event["CloudTrailEvent"][:40]),
    "the outer event has no time": lambda event: event.pop("EventTime"),
    "the outer event is empty": lambda event: event.clear(),
}
MALFORMED = [*BROKEN_RECORDS, *BROKEN_EVENTS]
DEEP = 20_000  # levels of JSON nesting, beyond what Python's parser reads


def record_text(change: Callable[[str], str]) -> Callable[[dict[str, Any]], None]:
    """Change the text of an event's CloudTrail record (a change that ``json.dumps`` cannot write)."""
    return lambda event: event.update(CloudTrailEvent=change(event["CloudTrailEvent"]))


def record_time(stamp: str) -> Callable[[dict[str, Any]], None]:
    return record_text(lambda text: json.dumps({**json.loads(text), "eventTime": stamp}))


# Breaks of a sibling record that pass the record's form checks by pattern but not its parse: a date or hour that does not exist and nesting too deep.
FORM_BREAKS: dict[str, Callable[[dict[str, Any]], object]] = {
    "the record's time is a date that does not exist (Feb 30)": record_time("2026-02-30T12:00:00Z"),
    "the record's time is an hour that does not exist (25)": record_time("2026-12-10T25:00:00Z"),
    "the whole record nests deeper than the parser reads": lambda event: event.update(CloudTrailEvent="[" * DEEP + "0" + "]" * DEEP),
    "a member of the record nests deeper than the parser reads": record_text(
        lambda text: text[:-1] + ', "additionalEventData": ' + "[" * DEEP + "]" * DEEP + "}"
    ),
}


def malformed_sibling(kind: str) -> Callable[[Bench], None]:
    """One more StopTask event, of another run's task, broken as ``kind`` names."""

    def change(bench: Bench) -> None:
        stop_record("9" * 32)(bench)
        broken, earlier = bench.world.trail.events[-1]["EventId"], bench.tamper.get("lookup_events")

        def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            found = copy.deepcopy(reply if earlier is None else earlier(reply, keywords))
            for event in found.get("Events", []):
                if event.get("EventId") != broken:
                    continue
                if kind in BROKEN_RECORDS:
                    record = json.loads(event["CloudTrailEvent"])
                    BROKEN_RECORDS[kind](record)
                    event["CloudTrailEvent"] = json.dumps(record)
                else:
                    {**BROKEN_EVENTS, **FORM_BREAKS}[kind](event)
            return found

        bench.tamper["lookup_events"] = alter

    return change


def edit_task(change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """Change the task that the test's own StopTask record answers."""
    return lambda b: token_stop(b, lambda _event, record: change(record["responseElements"]["task"]))


def edit_record(change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """Change the test's own StopTask record."""
    return lambda b: token_stop(b, lambda _event, record: change(record))


def round_twelve() -> Check:
    """The sixth review of design 3, closed by design 4: each StopTask record is typed evidence whose identity fields keep the values of every source; one
    agreement table names every identity-bearing path of the record; a record that does not parse is one unparsed row and never discards the read."""
    checks: Check = {}

    def row(finding: str, label: str, change: Callable[[Bench], object], word: str, fragment: str = "") -> None:
        results = both_ages(change)
        ok = all(has(result, word, fragment) and check_is(result, "stop_in_publish", word) for result in results)
        tie(finding, f"{label}, while ECS lists the interrupted run's task and after ECS dropped it: {word} both times", ok, checks)

    def second_task(publish: str, fetch: str) -> Callable[[Bench], None]:
        def change(bench: Bench) -> None:
            task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
            task.pop("startedBy")
            task["taskArn"] = task["taskArn"].rsplit("/", 1)[0] + "/" + "c" * 32
            task["overrides"]["containerOverrides"] = [
                {"name": "publish", "environment": [{"name": "RUN_ID", "value": publish}]},
                {"name": "fetch", "environment": [{"name": "RUN_ID", "value": fetch}]},
            ]
            bench.world.trail.add(bench.world.now, OPERATOR, {"cluster": CLUSTER, "task": task["taskArn"]}, task=task)

        return change

    h1 = "r12_values_kept"
    row(h1, "a second task whose publish override names the run and whose fetch override another run, no startedBy", second_task(X, OTHER), "unproven")
    row(h1, "a second task whose publish override names another run and whose fetch override the run, no startedBy", second_task(OTHER, X), "unproven")
    row(h1, "a second task whose two overrides name the run, no startedBy", second_task(X, X), "unproven")
    row(h1, "a second task whose two overrides name two other runs", second_task(OTHER, BASE_RUN), "unproven")
    row(h1, "a second task whose two overrides name one other run", second_task(OTHER, OTHER), "pass")

    def fetch(value: str) -> Callable[[Bench], None]:
        return edit_task(lambda t: t["overrides"]["containerOverrides"].append({"name": "fetch", "environment": [{"name": "RUN_ID", "value": value}]}))

    row(h1, "the own stop's fetch override names another run", fetch(OTHER), "unproven", "disagree")
    row(h1, "the own stop's fetch override names an empty run", fetch(""), "unproven", "disagree")
    row(h1, "the own stop's fetch override names the run", fetch(X), "pass")
    row(h1, "the own stop's startedBy is empty", edit_task(lambda t: t.update(startedBy="")), "unproven", "fails a bind")
    row(h1, "the own stop's answer has no startedBy", edit_task(lambda t: t.pop("startedBy")), "unproven", "fails a bind")
    row(h1, "the own stop has no RUN_ID in any override", edit_task(lambda t: t["overrides"].update(containerOverrides=[])), "unproven", "fails a bind")

    def bare_again(bench: Bench) -> None:
        """A second record of the interrupted run's own task whose answer names no RUN_ID and no startedBy (absent, never a match)."""
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        task.pop("startedBy")
        task["overrides"]["containerOverrides"] = []
        bench.world.trail.add(bench.world.now, OPERATOR, {"cluster": CLUSTER, "task": task["taskArn"], "reason": "second synthetic stop"}, task=task)

    row(h1, "the own stop and a second record of its task whose answer names no RUN_ID and no startedBy", bare_again, "unproven", "one task ID")

    h2 = "r12_whole_cluster"

    def cluster_arn(account: str) -> Callable[[Bench], None]:
        return edit_task(lambda t: t.update(clusterArn=f"arn:aws:ecs:{REGION}:{account}:cluster/{CLUSTER}"))

    row(h2, "the own stop's answer names the test's cluster ARN", cluster_arn(ACCOUNT), "pass")
    row(h2, "the own stop's answer names a same-name cluster ARN in another account", cluster_arn(FOREIGN_ACCOUNT), "unproven", "cluster")
    row(
        h2,
        "the own stop's request names the full cluster ARN and the record's region and account are others",
        lambda b: token_stop(
            b,
            lambda e, r: (
                r["requestParameters"].update(cluster=f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"),
                r.update(awsRegion="other-region", recipientAccountId=FOREIGN_ACCOUNT),
            ),
        ),
        "unproven",
        "cluster",
    )
    row(
        h2,
        "the own stop's task definition is in another account",
        edit_task(lambda t: t.update(taskDefinitionArn=t["taskDefinitionArn"].replace(ACCOUNT, FOREIGN_ACCOUNT))),
        "unproven",
        "cluster",
    )
    row(h2, "the own stop enriched with every optional identity member, all agreeing", lambda b: token_stop(b, enrich), "pass")

    m1 = "r12_per_record"
    wrong_token = stop_record(reason=BY_TEST)
    run_task = edit_record(lambda r: r["requestParameters"].update(reason="another reason"))
    for kind in MALFORMED:
        row(
            m1,
            f"the token on another run's task and a sibling event where {kind}",
            in_turn(wrong_token, malformed_sibling(kind)),
            SUSPECTED,
        )
        row(
            m1,
            f"the run's task stopped without the token and a sibling event where {kind} (it may be the test's own earlier stop)",
            in_turn(run_task, malformed_sibling(kind)),
            "unproven",
        )
        row(m1, f"a clean test and a sibling event where {kind}", malformed_sibling(kind), "unproven")
    clean_pair = both_ages(lambda b: None)
    tie(m1, "a clean test with no sibling: pass both times (the control of the sibling rows)", all(clean(result) for result in clean_pair), checks)

    table = "r12_agreement_table"
    paths = record_paths()
    agreement = [path for path, _ in pf.AGREEMENT]
    outside = pf.OUTSIDE_AGREEMENT
    unclassified = [path for path in paths if path not in outside and not any(covers(item, path) or covers(path, item) for item in agreement)]
    tie(
        table,
        f"every member path of a StopTask event, record and answer is in the agreement table or named outside it with a reason: {unclassified}",
        not unclassified and bool(agreement),
        checks,
    )
    tie(table, "no path is both in the agreement table and outside it", not set(agreement) & set(outside) and all(outside.values()), checks)
    tie(table, "every path named outside the table is a member path of the record", set(outside) <= set(paths), checks)
    bench = Bench()
    walk(bench, until="rerun")
    event = dict(next(item for item in bench.world.trail.events if bench.token() in item["CloudTrailEvent"]))
    record = json.loads(event.pop("CloudTrailEvent"))
    enrich(event, record)
    launcher = record["responseElements"]["task"]["startedBy"]
    identity = [old for old, _ in CONFLICTS.values() if old != "arn:aws:"] + [task_id_of(bench), launcher]
    carriers = sorted(
        {path for root, value in (("event", event), ("record", record)) for path, text in leaves(value, root) if any(item in text for item in identity)}
    )
    loose = [path for path in carriers if not any(covers(item, path) for item in agreement)]
    tie(
        table,
        f"every member of the enriched genuine stop that holds an identity value is read by the agreement table: {loose}",
        not loose and bool(carriers),
        checks,
    )

    sweep = "r12_mutation_sweep"
    for enriched in (False, True):
        singles = variants(enriched)
        passed = [item.label for item in singles for result in both_ages(applying([item], enriched)) if result.word == "pass"]
        tie(
            sweep,
            f"{'enriched' if enriched else 'plain'} genuine stop: {len(singles)} single-field conflicts, none passes in either ECS state: {passed}",
            not passed and bool(singles),
            checks,
        )
    singles = variants(True)
    pairs = [(first, second) for index, first in enumerate(singles) for second in singles[index + 1 :] if first.place != second.place]
    passed = [f"{a.label} + {b.label}" for a, b in pairs if tampered(in_turn(applying([a, b], True), drop_task_of_x)).word == "pass"]
    tie(
        sweep,
        f"enriched genuine stop: {len(pairs)} pairs of conflicts at two places, none passes after ECS dropped the task: {passed[:5]}",
        not passed and bool(pairs),
        checks,
    )
    revision = edit_task(lambda t: t.update(taskDefinitionArn=t["taskDefinitionArn"].rsplit(":", 1)[0] + ":2"))
    listed, aged = both_ages(revision)
    tie(
        sweep,
        "another revision of the job's family in the own stop: unproven while ECS lists the task with its revision, a pass after ECS dropped it (one source)",
        has(listed, "unproven", "does not answer") and clean(aged),
        checks,
    )
    return checks


ANSWER = "record.responseElements.task"
ECS_KINDS = frozenset({"task", "cluster", "task-definition", "container-instance", "container"})
CALLER_KINDS = frozenset({"assumed-role", "federated-user", "user", "root"})
# The resource types an ARN at each agreement path may name (the ECS API reference's Task, Container and TaskOverride shapes; CloudTrail's userIdentity and
# resources). A path that is not named here reads no ARN.
ARN_KINDS: dict[str, frozenset[str]] = {
    "event.Resources[].ResourceName": ECS_KINDS,
    "record.userIdentity.arn": CALLER_KINDS,
    "record.userIdentity.sessionContext.sessionIssuer.arn": frozenset({"role", "user"}),
    "record.resources[].ARN": ECS_KINDS,
    "record.requestParameters.cluster": frozenset({"cluster"}),
    "record.requestParameters.task": frozenset({"task"}),
    f"{ANSWER}.taskArn": frozenset({"task"}),
    f"{ANSWER}.clusterArn": frozenset({"cluster"}),
    f"{ANSWER}.taskDefinitionArn": frozenset({"task-definition"}),
    f"{ANSWER}.containerInstanceArn": frozenset({"container-instance"}),
    f"{ANSWER}.containers[].taskArn": frozenset({"task"}),
    f"{ANSWER}.containers[].containerArn": frozenset({"container"}),
    f"{ANSWER}.overrides.taskRoleArn": frozenset({"role"}),
    f"{ANSWER}.overrides.executionRoleArn": frozenset({"role"}),
}


def arn_samples(task_id: str) -> dict[str, str]:
    """One ARN of each resource type, all in the test's partition, region, account and cluster and of the genuine task, so only the type differs; and ARNs
    of types that no identity path reads."""
    ecs = f"arn:aws:ecs:{REGION}:{ACCOUNT}"
    return {
        "task": f"{ecs}:task/{CLUSTER}/{task_id}",
        "cluster": f"{ecs}:cluster/{CLUSTER}",
        "task-definition": f"{ecs}:task-definition/{FAMILY}:1",
        "container-instance": f"{ecs}:container-instance/{CLUSTER}/{'a' * 32}",
        "container": f"{ecs}:container/{CLUSTER}/{task_id}/{uuid.UUID(int=7)}",
        "role": f"arn:aws:iam::{ACCOUNT}:role/operator-role",
        "user": f"arn:aws:iam::{ACCOUNT}:user/operator",
        "root": f"arn:aws:iam::{ACCOUNT}:root",
        "assumed-role": OPERATOR,
        "federated-user": f"arn:aws:sts::{ACCOUNT}:federated-user/operator",
        "ecs service": f"{ecs}:service/{CLUSTER}/{CLUSTER}",
        "ecs capacity provider": f"{ecs}:capacity-provider/{CLUSTER}",
        "iam policy": f"arn:aws:iam::{ACCOUNT}:policy/{CLUSTER}",
        "iam instance profile": f"arn:aws:iam::{ACCOUNT}:instance-profile/{CLUSTER}",
        "s3 bucket": f"arn:aws:s3:::{BUCKET}",
    }


def wrong_kinds(enriched: bool, first_only: bool = False) -> list[Variant]:
    """Every ARN-valued place of the genuine stop (``enriched``: with every optional member) set to an ARN of each resource type its path does not allow,
    each agreeing with the stop in every identity field (``first_only``: one such type per place)."""
    bench = Bench()
    walk(bench, until="rerun")
    event = next(item for item in bench.world.trail.events if json.loads(item["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token())
    record = json.loads(event["CloudTrailEvent"])
    event = {key: value for key, value in event.items() if key != "CloudTrailEvent"}
    if enriched:
        enrich(event, record)
    roots, samples = {"event": event, "record": record}, arn_samples(task_id_of(bench))
    found: list[Variant] = []
    for path, _ in pf.AGREEMENT:
        root, _, rest = path.partition(".")
        for place in located(roots[root], rest):
            if not str(value_at(roots[root], place)).startswith("arn:"):
                continue
            wrong = [(kind, arn) for kind, arn in samples.items() if kind not in ARN_KINDS[path]]
            found += [Variant(f"{root}{list(place)} as {kind}", root, place, arn) for kind, arn in (wrong[:1] if first_only else wrong)]
    return found


def listing(change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """Change the interrupted run's task as ECS's DescribeTasks lists it; the CloudTrail record is left as it is."""

    def edit(bench: Bench) -> None:
        earlier = bench.tamper.get("describe_tasks")

        def alter(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            found = copy.deepcopy(reply if earlier is None else earlier(reply, keywords))
            for task in found.get("tasks") or []:
                if task.get("taskArn") == bench.world.jobs[X].arn:
                    change(task)
            return found

        bench.tamper["describe_tasks"] = alter

    return edit


def enrich_task(task: dict[str, Any]) -> None:
    """Every optional identity-bearing member of a task (as ECS lists it or StopTask answers with it), each agreeing with the genuine stop."""
    event: dict[str, Any] = {}
    record = {"responseElements": {"task": task}, "userIdentity": {}}
    task.setdefault("containers", [])
    task.setdefault("overrides", {"containerOverrides": []})
    enrich(event, record)


@contextlib.contextmanager
def region_named(region: str) -> Iterator[None]:
    """The stand-in world in ``region``: the stand-in region has no availability zone of a region's form."""
    with mock.patch.dict(globals(), REGION=region, DEPLOYMENT=replace(DEPLOYMENT, region=region)), mock.patch.object(ecs_fake, "REGION", region):
        yield


def round_thirteen() -> Check:
    """The first review of design 4: the ECS listing goes through the agreement table; each ARN path requires its resource type; a sibling record whose
    time or nesting does not parse is one unparsed row; the availability zone's region is a source of the region."""
    checks: Check = {}

    def row(finding: str, label: str, change: Callable[[Bench], object], listed: str, aged: str, fragment: str = "") -> None:
        results = both_ages(change)
        ok = all(
            clean(result) if word == "pass" else has(result, word, fragment) and check_is(result, "stop_in_publish", word)
            for result, word in zip(results, (listed, aged), strict=True)
        )
        tie(finding, f"{label}: {listed} while ECS lists the interrupted run's task, {aged} after ECS dropped it", ok, checks)

    cluster_arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"
    foreign_cluster = f"arn:aws:ecs:{REGION}:{FOREIGN_ACCOUNT}:cluster/{CLUSTER}"
    role = f"arn:aws:iam::{ACCOUNT}:role/operator-role"
    answer_cluster = edit_task(lambda t: t.update(clusterArn=cluster_arn))

    h1 = "r13_listing_table"
    row(
        h1,
        "the answer and the ECS listing name the test's cluster ARN",
        in_turn(answer_cluster, listing(lambda t: t.update(clusterArn=cluster_arn))),
        "pass",
        "pass",
    )
    row(
        h1,
        "the answer and the ECS listing carry every optional identity member, all agreeing",
        in_turn(lambda b: token_stop(b, enrich), listing(enrich_task)),
        "pass",
        "pass",
    )
    listed, aged = both_ages(in_turn(answer_cluster, listing(lambda t: t.update(clusterArn=foreign_cluster))))
    ok = has(listed, "unproven", "task description's clusterArn") and not listed.doc.get("fails") and clean(aged)
    tie(
        h1,
        "the listing's clusterArn is a same-name cluster in another account, the answer's the test's: unproven (an unread description, never fail) while "
        "ECS lists the interrupted run's task, pass after ECS dropped it",
        ok,
        checks,
    )
    for label, change in (
        ("the listing's group names another family", listing(lambda t: t.update(group=f"family:{OTHER_FAMILY}"))),
        (
            "the listing's container instance is in another account",
            listing(lambda t: t.update(containerInstanceArn=f"arn:aws:ecs:{REGION}:{FOREIGN_ACCOUNT}:container-instance/{CLUSTER}/{'a' * 32}")),
        ),
        ("the listing's cluster tag names another cluster", listing(lambda t: t.update(tags=[{"key": "aws:ecs:clusterName", "value": "other_cluster"}]))),
        (
            "the listing's container names a task in another account",
            listing(lambda t: t["containers"][0].update(taskArn=t["taskArn"].replace(ACCOUNT, FOREIGN_ACCOUNT))),
        ),
    ):
        run = in_turn(answer_cluster, change) if "answer's" in label else change
        row(h1, label, run, "unproven", "pass", "does not answer")

    def overridden(overrides: list[dict[str, Any]]) -> Callable[[Bench], None]:
        return listing(lambda t: t["overrides"].update(containerOverrides=overrides))

    for label, overrides in (
        (
            "the listing's fetch override names another run",
            [{"name": "publish", "environment": [{"name": "RUN_ID", "value": X}]}, {"name": "fetch", "environment": [{"name": "RUN_ID", "value": OTHER}]}],
        ),
        ("the listing's publish override names another run", [{"name": "publish", "environment": [{"name": "RUN_ID", "value": OTHER}]}]),
    ):
        listed, aged = both_ages(overridden(overrides))
        tie(
            h1,
            f"{label}: fail while ECS lists the task (its run is no test run), pass after ECS dropped it",
            has(listed, "fail", "runs no single run") and clean(aged),
            checks,
        )
    for label, value in (("the listing's clusterArn is not an ARN", "not an arn"), ("the listing's clusterArn is an IAM role ARN", role)):
        listed, aged = both_ages(listing(partial(lambda task, arn: task.update(clusterArn=arn), arn=value)))
        ok = has(listed, "unproven", "task description's clusterArn") and not listed.doc.get("fails") and clean(aged)
        tie(h1, f"{label}: unproven (an unread description, never fail) while ECS lists the interrupted run's task, pass after ECS dropped it", ok, checks)

    h2 = "r13_arn_kind"
    row(h2, "the answer's clusterArn is the cluster's ARN (control)", answer_cluster, "pass", "pass")
    for label, change in (
        ("the answer's clusterArn is an IAM role ARN of the account", edit_task(lambda t: t.update(clusterArn=role))),
        ("the answer's clusterArn is the stopped task's own ARN", edit_task(lambda t: t.update(clusterArn=t["taskArn"]))),
        ("a container's taskArn in the answer is the cluster's ARN", edit_task(lambda t: t["containers"][0].update(taskArn=cluster_arn))),
        ("the answer's containerInstanceArn is the cluster's ARN", edit_task(lambda t: t.update(containerInstanceArn=cluster_arn))),
        ("a container's containerArn in the answer is the task's ARN", edit_task(lambda t: t["containers"][0].update(containerArn=t["taskArn"]))),
        ("the answer's taskRoleArn is the cluster's ARN", edit_task(lambda t: t["overrides"].update(taskRoleArn=cluster_arn))),
        (
            "the answer's executionRoleArn is an IAM user ARN",
            edit_task(lambda t: t["overrides"].update(executionRoleArn=f"arn:aws:iam::{ACCOUNT}:user/operator")),
        ),
        ("the record's resources name an IAM role ARN", edit_record(lambda r: r.update(resources=[{"ARN": role, "accountId": ACCOUNT}]))),
        (
            "the event's resources name an IAM role ARN",
            lambda b: token_stop(b, lambda e, _r: e.update(Resources=[{"ResourceType": "AWS::IAM::Role", "ResourceName": role}])),
        ),
        (
            "the session issuer is the cluster's ARN",
            edit_record(lambda r: r["userIdentity"].update(sessionContext={"sessionIssuer": {"type": "Role", "arn": cluster_arn, "accountId": ACCOUNT}})),
        ),
    ):
        row(h2, label, change, "unproven", "unproven", "ARN that is no")
    row(h2, "the answer's clusterArn is null", edit_task(lambda t: t.update(clusterArn=None)), "unproven", "unproven", "null")
    row(h2, "a container's taskArn in the answer is null", edit_task(lambda t: t["containers"][0].update(taskArn=None)), "unproven", "unproven", "null")
    row(h2, "the request's cluster is an IAM role ARN", own_cluster(role), "unproven", "unproven", "cluster")

    m1 = "r13_sibling_form"
    wrong_token = stop_record(reason=BY_TEST)
    run_task = edit_record(lambda r: r["requestParameters"].update(reason="another reason"))
    for kind in FORM_BREAKS:
        row(
            m1,
            f"the token on another run's task and a sibling where {kind}",
            in_turn(wrong_token, malformed_sibling(kind)),
            SUSPECTED,
            SUSPECTED,
        )
        row(
            m1,
            f"the run's task stopped without the token and a sibling where {kind} (it may be the test's own earlier stop)",
            in_turn(run_task, malformed_sibling(kind)),
            "unproven",
            "unproven",
            "is not of its form",
        )
        row(m1, f"a clean test and a sibling where {kind}", malformed_sibling(kind), "unproven", "unproven", "is not of its form")

    m2 = "r13_zone_region"
    with region_named("us-east-1"):
        row(m2, "a clean test in us-east-1 (the control of the zone rows)", lambda b: None, "pass", "pass")
        row(m2, "the answer's zone us-east-1a", edit_task(lambda t: t.update(availabilityZone="us-east-1a")), "pass", "pass")
        row(m2, "the answer's Local Zone us-east-1-bos-1a", edit_task(lambda t: t.update(availabilityZone="us-east-1-bos-1a")), "pass", "pass")
        row(m2, "the answer's zone us-west-2a", edit_task(lambda t: t.update(availabilityZone="us-west-2a")), "unproven", "unproven", "region")
        row(
            m2, "the answer's Local Zone us-west-2-lax-1a", edit_task(lambda t: t.update(availabilityZone="us-west-2-lax-1a")), "unproven", "unproven", "region"
        )
        row(m2, "the answer's zone is not of a zone's form", edit_task(lambda t: t.update(availabilityZone="nowhere")), "unproven", "unproven", "zone")
        row(m2, "the listing's zone us-west-2a", listing(lambda t: t.update(availabilityZone="us-west-2a")), "unproven", "pass", "does not answer")
        both = in_turn(edit_task(lambda t: t.update(availabilityZone="us-east-1b")), listing(lambda t: t.update(availabilityZone="us-east-1b")))
        row(m2, "the answer and the listing name zone us-east-1b", both, "pass", "pass")

    schema = "r13_listing_schema"
    agreement = [path for path, _ in pf.AGREEMENT]
    members = sorted(set(schema_paths(pf.TASK, ANSWER)))
    loose = [path for path in members if path not in pf.OUTSIDE_AGREEMENT and not any(covers(item, path) or covers(path, item) for item in agreement)]
    tie(schema, f"every member path of a task as ECS lists it is in the agreement table or named outside it: {loose}", not loose and bool(members), checks)
    tie(schema, "a task as ECS lists it and as StopTask answers with it have the same members", set(pf.TASK.fields) == set(pf.STOPPED_TASK.fields), checks)
    answer_rows = [(f"{ANSWER}.{path}", read) for path, read in pf.LISTING]
    tie(
        schema,
        "the listing's table is the agreement table's rows of the answered task",
        answer_rows == [r for r in pf.AGREEMENT if r[0].startswith(f"{ANSWER}.")],
        checks,
    )
    tie(
        schema,
        "the availability zone is in the agreement table",
        f"{ANSWER}.availabilityZone" in agreement and f"{ANSWER}.availabilityZone" not in pf.OUTSIDE_AGREEMENT,
        checks,
    )
    samples = arn_samples("c" * 32)
    for path, read in pf.AGREEMENT:
        taken = sorted(kind for kind, arn in samples.items() if reads_arn(read, arn))
        tie(
            schema,
            f"{path} gives identity from an ARN only of the types {sorted(ARN_KINDS.get(path, ()))}: {taken}",
            taken == sorted(ARN_KINDS.get(path, ())),
            checks,
        )
    tie(schema, "every path that the ARN rule names is in the agreement table", set(ARN_KINDS) <= set(agreement), checks)

    sweep = "r13_kind_sweep"
    for enriched in (False, True):
        singles = wrong_kinds(enriched)
        passed = [item.label for item in singles for result in both_ages(applying([item], enriched)) if result.word == "pass"]
        tie(
            sweep,
            f"{'enriched' if enriched else 'plain'} genuine stop: {len(singles)} wrong-type ARNs, none passes in either ECS state: {passed}",
            not passed and bool(singles),
            checks,
        )
    firsts = wrong_kinds(True, first_only=True)
    pairs = [(a, b) for index, a in enumerate(firsts) for b in firsts[index + 1 :]]
    passed = [f"{a.label} + {b.label}" for a, b in pairs if tampered(in_turn(applying([a, b], True), drop_task_of_x)).word == "pass"]
    tie(
        sweep,
        f"enriched genuine stop: {len(pairs)} pairs of wrong-type ARNs at two places, none passes after ECS dropped the task: {passed[:5]}",
        not passed and bool(pairs),
        checks,
    )
    return checks


def layer_run_carriers(text: str) -> frozenset[str]:
    """The gold job's containers that infra/jobs/layers.tf gives the RUN_ID runtime variable: the one ``gold = { ... }`` block of name lists that names
    RUN_ID."""
    blocks = re.findall(r"^\s*gold\s*=\s*\{\n(.*?)^\s*\}", text, re.M | re.S)
    lists = [dict(re.findall(r"^\s*([a-z_]+)\s*=\s*\[([^\]]*)\]", block, re.M)) for block in blocks]
    named = [items for items in lists if any('"RUN_ID"' in names for names in items.values())]
    if len(named) != 1:
        return frozenset()
    return frozenset(name for name, names in named[0].items() if '"RUN_ID"' in names)


def two_descriptions(other: str | None, first: bool) -> Callable[[Bench], None]:
    """The interrupted run's task named by both task listings and described twice: one description names ``other`` as its clusterArn (the first when
    ``first``), the other the test's cluster."""

    def change(bench: Bench) -> None:
        arn, cluster = bench.world.jobs[X].arn, f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"
        seen: list[Any] = []

        def list_tasks(reply: dict[str, Any], args: dict[str, Any]) -> dict[str, Any]:
            changed = copy.deepcopy(reply)
            if args["desiredStatus"] == "RUNNING":
                changed["taskArns"].append(arn)
            return changed

        def describe_tasks(reply: dict[str, Any], _args: dict[str, Any]) -> dict[str, Any]:
            changed = copy.deepcopy(reply)
            for task in changed["tasks"]:
                if task["taskArn"] == arn:
                    task["clusterArn"] = other if (not seen) == first else cluster
                    seen.append(task["clusterArn"])
            return changed

        edit_task(lambda t: t.update(clusterArn=cluster))(bench)
        bench.tamper.update(list_tasks=list_tasks, describe_tasks=describe_tasks)

    return change


def declared_type(outer: bool, name: str) -> Callable[[Bench], None]:
    """The genuine stop with one resource entry, its task ARN declared as ``name`` (``outer``: the event's Resources, else the record's resources)."""

    def edit(event: dict[str, Any], record: dict[str, Any]) -> None:
        arn = record["responseElements"]["task"]["taskArn"]
        if outer:
            event["Resources"] = [{"ResourceType": name, "ResourceName": arn}]
        else:
            record["resources"] = [{"type": name, "ARN": arn, "accountId": ACCOUNT}]

    return lambda b: token_stop(b, edit)


def twin_event(reuse: bool, prepend: bool, body: Callable[[str], str]) -> Callable[[Bench], None]:
    """A second event beside the genuine stop, its record ``body`` of the genuine one, listed first (``prepend``) or last, under the genuine stop's event
    ID (``reuse``) or a fresh one."""

    def change(bench: Bench) -> None:
        genuine_arn = bench.world.jobs[X].arn

        def edit(reply: dict[str, Any], _args: dict[str, Any]) -> dict[str, Any]:
            changed = copy.deepcopy(reply)
            genuine = next(item for item in changed["Events"] if json.loads(item["CloudTrailEvent"])["requestParameters"]["task"] == genuine_arn)
            twin = {**genuine, "CloudTrailEvent": body(genuine["CloudTrailEvent"])}
            if not reuse:
                twin["EventId"] = "synthetic-distinct-event"
            changed["Events"].insert(0 if prepend else len(changed["Events"]), twin)
            return changed

        bench.tamper["lookup_events"] = edit

    return change


def other_reason(raw: str) -> str:
    record = json.loads(raw)
    record["requestParameters"]["reason"] = "another synthetic reason"
    return json.dumps(record)


def run_in(names: tuple[str, ...]) -> Callable[[Bench], None]:
    """The answer and the ECS listing with one RUN_ID override, of the interrupted run, in each container of ``names``."""

    def edit(task: dict[str, Any]) -> None:
        task["overrides"]["containerOverrides"] = [{"name": name, "environment": [{"name": "RUN_ID", "value": X}]} for name in names]

    return in_turn(edit_task(edit), listing(edit))


def round_fourteen() -> Check:
    """The second review of design 4: no evidence is keyed by a value that a record supplies. Every ECS description and every StopTask event is its own row;
    a resource list's declared type is compared with its ARN; RUN_ID is read only from the containers that the task definition gives it."""
    checks: Check = {}

    def row(finding: str, label: str, change: Callable[[Bench], object], listed: str, aged: str, fragment: str = "") -> None:
        results = both_ages(change)
        ok = all(
            clean(result) if word == "pass" else has(result, word, fragment) and check_is(result, "stop_in_publish", word)
            for result, word in zip(results, (listed, aged), strict=True)
        )
        tie(finding, f"{label}: {listed} while ECS lists the interrupted run's task, {aged} after ECS dropped it", ok, checks)

    h1 = "r14_description_rows"
    cluster = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"
    others = {
        "the test's cluster": cluster,
        "a same-name cluster of another account": f"arn:aws:ecs:{REGION}:{FOREIGN_ACCOUNT}:cluster/{CLUSTER}",
        "an IAM role": f"arn:aws:iam::{ACCOUNT}:role/synthetic",
        "null": None,
    }
    for name, other in others.items():
        for first in (True, False):
            bench = Bench()
            walk(bench, until="rerun")
            two_descriptions(other, first)(bench)
            result = bench.verdict()
            want = "pass" if other == cluster else "unproven"
            ok = clean(result) if want == "pass" else has(result, want) and not result.doc.get("fails") and result.checks()["stop_in_publish"] is not False
            order = "first" if first else "second"
            tie(h1, f"both task listings describe the interrupted run's task, the {order} with {name} as clusterArn: {want}", ok, checks)

    def start_unrelated(world: World) -> None:
        world.start(OTHER)

    for conflict in (False, True):
        bench = Bench(tweak=start_unrelated)
        described: list[str] = []

        def both_lists(reply: dict[str, Any], args: dict[str, Any], bench: Bench = bench) -> dict[str, Any]:
            changed = copy.deepcopy(reply)
            if args["desiredStatus"] == "STOPPED":
                changed["taskArns"].append(bench.world.jobs[OTHER].arn)
            return changed

        def second_apart(
            reply: dict[str, Any], _args: dict[str, Any], bench: Bench = bench, conflict: bool = conflict, described: list[str] = described
        ) -> dict[str, Any]:
            changed = copy.deepcopy(reply)
            for task in changed["tasks"]:
                if task["taskArn"] == bench.world.jobs[OTHER].arn:
                    if conflict and described:
                        task["clusterArn"] = others["a same-name cluster of another account"]
                    described.append(task["taskArn"])
            return changed

        bench.tamper.update(list_tasks=both_lists, describe_tasks=second_apart)
        result = bench.plan()
        ok = len(described) == 2 and (has(result, "refused", "task description's clusterArn") and not bench.baseline.exists() if conflict else result.code == 0)
        state = "the second with another account's cluster: refused (its description is unread), no baseline" if conflict else "alike: planned"
        tie(h1, f"both task listings describe an unrelated task at the baseline, {state}", ok, checks)

    m1 = "r14_resource_type"
    for outer, where in ((True, "the event's Resources"), (False, "the record's resources")):
        row(m1, f"{where} declare the task ARN as AWS::ECS::Task", declared_type(outer, "AWS::ECS::Task"), "pass", "pass")
        row(m1, f"{where} declare the task ARN as AWS::ECS::Cluster", declared_type(outer, "AWS::ECS::Cluster"), "unproven", "unproven", "type")
        row(m1, f"{where} declare the task ARN as AWS::IAM::Role", declared_type(outer, "AWS::IAM::Role"), "unproven", "unproven", "type")
    samples = {kind: arn for kind, arn in arn_samples("c" * 32).items() if kind in pf.ECS_KINDS}
    for kind_name, kind in pf.RESOURCE_TYPES.items():
        read = pf.declared("ResourceType", "ResourceName")
        taken = sorted(arn_kind for arn_kind, arn in samples.items() if accepts(read, {"ResourceType": kind_name, "ResourceName": arn}))
        tie(m1, f"declared type {kind_name} is accepted only for an ARN of kind {kind}: {taken}", taken == [kind], checks)

    m2 = "r14_event_rows"
    wrong = stop_record(reason=BY_TEST)
    for prepend in (True, False):
        place = "first" if prepend else "last"
        row(
            m2,
            f"a proved fail and a malformed twin listed {place} under a fresh ID",
            in_turn(wrong, twin_event(False, prepend, lambda _r: "{")),
            SUSPECTED,
            SUSPECTED,
        )
        row(
            m2,
            f"a proved fail and a malformed twin listed {place} under the genuine stop's ID",
            in_turn(wrong, twin_event(True, prepend, lambda _r: "{")),
            SUSPECTED,
            SUSPECTED,
        )
        row(
            m2,
            f"a proved fail and a twin of another reason listed {place} under the genuine stop's ID",
            in_turn(wrong, twin_event(True, prepend, other_reason)),
            SUSPECTED,
            SUSPECTED,
        )
        row(
            m2, f"a twin of another reason listed {place} under the genuine stop's ID", twin_event(True, prepend, other_reason), "unproven", "unproven", "twice"
        )
        row(m2, f"an identical twin listed {place} under the genuine stop's ID", twin_event(True, prepend, lambda raw: raw), "unproven", "unproven", "twice")

    m3 = "r14_run_carriers"
    layers = Path(__file__).resolve().parents[2] / "infra" / "jobs" / "layers.tf"
    carriers = layer_run_carriers(layers.read_text()) if layers.is_file() else frozenset()
    tie(m3, f"RUN_CARRIERS is the gold containers that infra/jobs/layers.tf gives RUN_ID: {sorted(carriers)}", carriers == pf.RUN_CARRIERS, checks)
    tie(m3, "init carries no RUN_ID in infra/jobs/layers.tf", bool(carriers) and "init" not in carriers, checks)
    row(m3, "RUN_ID only in the publish container's override", run_in(("publish",)), "pass", "pass")
    row(m3, "RUN_ID only in the fetch container's override", run_in(("fetch",)), "pass", "pass")
    alone = both_ages(run_in(("init",)))  # the listed task then names no run, so tasks_marked fails, as with no RUN_ID at all
    tie(
        m3,
        "RUN_ID only in the init container's override: the stop is unproven while ECS lists the task and after it dropped it, never pass",
        all(result.word != "pass" and result.checks()["stop_in_publish"] is None and has(result, result.word, "container init") for result in alone),
        checks,
    )
    row(m3, "RUN_ID in the init and publish containers' overrides", run_in(("init", "publish")), "unproven", "unproven", "init")
    return checks


def chained(bench: Bench, call: str, change: Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]]) -> None:
    """Add ``change`` to the answer of ``call`` after the case's earlier change to it: both apply, in turn, to a copy of the answer."""
    earlier = bench.tamper.get(call)
    bench.tamper[call] = lambda reply, keywords: change(copy.deepcopy(reply if earlier is None else earlier(reply, keywords)), keywords)


def next_page_named(source: str, desired: str | None = None) -> Callable[[Bench], None]:
    """The first reply of ``source`` (``list_tasks`` of ``desired``, or ``lookup_events``) names a next page, and the page asked with it holds nothing more:
    the listing is whole on its first page, but the reply does not show it."""
    key = {"list_tasks": "nextToken", "lookup_events": "NextToken"}[source]

    def apply(bench: Bench) -> None:
        def change(reply: dict[str, Any], asked: dict[str, Any]) -> dict[str, Any]:
            if source == "list_tasks" and asked["desiredStatus"] != desired:
                return reply
            return {**reply, key: PAST_END} if not asked.get(key) else {**reply, {"list_tasks": "taskArns", "lookup_events": "Events"}[source]: []}

        chained(bench, source, change)

    return apply


DOUBLED = "doubled-key-sentinel"


def doubled(document: Any, path: tuple[Any, ...] = ()) -> str:
    """The JSON text of ``document`` with the first key of the object at ``path`` written twice, with the same value both times."""
    copied = copy.deepcopy(document)
    target = value_at(copied, path)
    name, value = next(iter(target.items()))
    text = "{" + json.dumps(name) + ": " + json.dumps(value) + ", " + json.dumps(target)[1:]
    if not path:
        return text
    value_at(copied, path[:-1])[path[-1]] = DOUBLED
    whole = json.dumps(copied)
    if whole.count(json.dumps(DOUBLED)) != 1:
        raise AssertionError("the sentinel of a doubled key is not in the document once")
    return whole.replace(json.dumps(DOUBLED), text)


def lease_rows(bench: Bench) -> list[tuple[str, float, bytes | None]]:
    return bench.world.bucket.history[LEASE_KEY]


def first_take(bench: Bench, run: str) -> int:
    """The position in the lease history of the first version that ``run`` holds."""
    return next(i for i, row in enumerate(lease_rows(bench)) if row[2] is not None and json.loads(row[2]).get("run_id") == run)


def lease_version_at(position: Callable[[Bench], int], label: str, body: Callable[[Bench], bytes], before: float = 1.0) -> Callable[[Bench], None]:
    """A version of the lease key with ``body``, put just before the version at ``position`` (``before`` seconds earlier)."""

    def change(bench: Bench) -> None:
        rows, at = lease_rows(bench), position(bench)
        rows.insert(at, (label, rows[at][1] - before, body(bench)))

    return change


def foreign_take(bench: Bench) -> None:
    """A held lease version of a run that is not the test's, after the plan and before the interrupted run's first take."""
    rows, at = lease_rows(bench), first_take(bench, X)
    foreign = dict(json.loads(rows[at][2] or b"{}"), run_id=OTHER, token="4" * 32)
    rows.insert(at, ("synthetic-foreign-take", rows[at][1] - 2, json.dumps(foreign).encode()))


def baseline_bytes_again(bench: Bench) -> None:
    """A fresh lease version (its own version ID) whose bytes are the baseline's lease version's, before the interrupted run's first take."""
    rows, at = lease_rows(bench), first_take(bench, X)
    body = json.dumps(json.loads(bench.baseline.read_text())["lease"]).encode()
    rows.insert(at, ("synthetic-copied-baseline", rows[at][1] - 1, body))


def second_take_of_x(bench: Bench) -> None:
    """A second held version of the interrupted run with another token and a valid expiry, just before the rerun's first take."""
    rows, at = lease_rows(bench), first_take(bench, Y)
    expiry = rows[at][1] + 60
    second = dict(json.loads(rows[first_take(bench, X)][2] or b"{}"), token="4" * 32, expires_at=expiry, expires_utc=pf.lease_utc(expiry))
    rows.insert(at, ("synthetic-second-take", rows[at][1] - 2, json.dumps(second).encode()))


def bad_version(bench: Bench) -> None:
    """A lease version that is not JSON, between the rerun's take and its release (after every take that a proof places)."""
    rows = lease_rows(bench)
    rows.insert(len(rows) - 1, ("synthetic-bad-version", (rows[-2][1] + rows[-1][1]) / 2, b"{"))


def rewritten_base_version(bench: Bench) -> None:
    """The version that the baseline names holds another valid lease (another token) under the same version ID."""
    version = json.loads(bench.baseline.read_text())["lease_version"]
    rows = lease_rows(bench)
    at = next(i for i, row in enumerate(rows) if row[0] == version)
    rows[at] = (version, rows[at][1], json.dumps(dict(json.loads(rows[at][2] or b"{}"), token="5" * 32)).encode())


def unread_take_of_x(bench: Bench) -> None:
    """The interrupted run's take, the same version, its bytes not JSON: the rerun's take after it cannot be shown out of order."""
    rows, at = lease_rows(bench), first_take(bench, X)
    rows[at] = (rows[at][0], rows[at][1], b"{")


def main_before_unread_take(bench: Bench) -> None:
    """A version that is not JSON just before the rerun's take, and the rerun's snapshot on main of the first table stamped between the two: an earlier
    take by the rerun may be in the unread version."""
    take = lease_rows(bench)[first_take(bench, Y)][1]
    lease_version_at(lambda b: first_take(b, Y), "synthetic-bad-version", lambda b: b"{")(bench)
    table = bench.world.tables[TABLES[0]]
    restamp_s3(bench, first_holder_key(bench, TABLES[0], table.refs[MAIN]), take - 1.0)


def early_stop(bench: Bench) -> None:
    """The test's own StopTask call recorded one second after the world began: before the interrupted run took the lease."""
    token_stop(bench, stop_at(START + 1.0))


def sibling_event(reuse: bool, prepend: bool) -> Callable[[Bench], None]:
    """A StopTask event whose record is not JSON, beside the genuine stop, listed first (``prepend``) or last, under the genuine stop's event ID (``reuse``)
    or a fresh one; it is added to the case's earlier change of CloudTrail's answer."""

    def change(bench: Bench) -> None:
        genuine_arn = bench.world.jobs[X].arn

        def edit(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            genuine = next(item for item in reply["Events"] if json.loads(item["CloudTrailEvent"])["requestParameters"]["task"] == genuine_arn)
            twin = {**genuine, "CloudTrailEvent": "{", "EventId": genuine["EventId"] if reuse else "synthetic-distinct-event"}
            reply["Events"].insert(0 if prepend else len(reply["Events"]), twin)
            return reply

        chained(bench, "lookup_events", edit)

    return change


def described(change: Callable[[dict[str, Any], str], object]) -> Callable[[Bench], None]:
    """Change each task description of the STOPPED listing's answer (the one that describes the interrupted run's task): ``change(task, x_arn)``."""

    def apply(bench: Bench) -> None:
        arn = bench.world.jobs[X].arn

        def edit(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            if any(task.get("taskArn") == arn for task in reply["tasks"]):
                for task in reply["tasks"]:
                    change(task, arn)
            return reply

        chained(bench, "describe_tasks", edit)

    return apply


wrong_code = described(lambda task, arn: task.update(stopCode="EssentialContainerExited") if task["taskArn"] == arn else None)
bad_description = described(lambda task, arn: task.pop("lastStatus", None) if task["taskArn"] != arn else None)


def write_bounds(bench: Bench, lower: list[dict[str, Any]], upper: list[dict[str, Any]], table: str = RUNS_TABLE) -> None:
    """The run_id bounds of the one data file that main of ``table`` added, written as Iceberg writes an int-keyed map to Avro (a list of key and value)."""
    bucket = bench.world.bucket
    list_key, entry_key = manifest_keys(bench, table)
    _, rows = avro_file(bucket.objects[entry_key])
    rows[0]["data_file"]["lower_bounds"], rows[0]["data_file"]["upper_bounds"] = lower, upper
    body = avro_bytes(ENTRY_SCHEMA, rows)
    bucket.set_fixture(entry_key, body)
    _, manifests = avro_file(bucket.objects[list_key])
    next(item for item in manifests if item["manifest_path"].endswith(entry_key))["manifest_length"] = len(body)
    bucket.set_fixture(list_key, avro_bytes(LIST_SCHEMA, manifests))


def bound(run: str, key: int = 1) -> dict[str, Any]:
    return {"key": key, "value": run.encode()}


def wrong_ledger(bench: Bench) -> None:
    write_bounds(bench, [bound(X)], [bound(X)])


def bad_metadata(bench: Bench) -> None:
    bench.world.bucket.set_fixture(current_file(bench, TABLES[1]), b"{")


def bad_manifest(bench: Bench) -> None:
    bench.world.bucket.set_fixture(manifest_keys(bench, TABLES[1])[1], b"not avro")


def bad_catalog(bench: Bench) -> None:
    bench.tamper["load"] = lambda table, answer: {key: value for key, value in answer.items() if key != "metadata"} if table == TABLES[1] else answer


def branch_before_take(twice: bool, first_stop: str) -> Callable[[Bench], None]:
    """A snapshot on the interrupted run's branch made two seconds before its run took the lease; with ``twice`` ECS describes its stopped task twice,
    the first description's stop time as found, missing or one second later."""

    def change(bench: Bench) -> None:
        table = bench.world.tables[TABLES[0]]
        branch = table.refs[f"publish_{X}"]
        take = lease_rows(bench)[first_take(bench, X)][1]
        restamp_s3(bench, first_holder_key(bench, TABLES[0], branch), take - 2.0)
        if not twice:
            return
        two_descriptions(f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}", True)(bench)
        seen: list[Any] = []
        arn = bench.world.jobs[X].arn

        def first_time(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            for task in reply["tasks"]:
                if task["taskArn"] == arn and not seen and first_stop == "missing":
                    del task["stoppedAt"]
                elif task["taskArn"] == arn and not seen and first_stop == "different":
                    task["stoppedAt"] = utc(task["stoppedAt"].timestamp() + 1)
                if task["taskArn"] == arn:
                    seen.append(task.get("stoppedAt"))
            return reply

        chained(bench, "describe_tasks", first_time)

    return change


def duplicate_column(first: bool) -> Callable[[Bench], None]:
    """A second top-level run_id declaration in publish_runs' metadata file, field ID 3, before or after the first: the bounds of field 1 name the
    interrupted run, those of field 3 the rerun."""

    def change(bench: Bench) -> None:
        write_bounds(bench, [bound(X), bound(Y, 3)], [bound(X), bound(Y, 3)])
        key = current_file(bench, RUNS_TABLE)
        document = json.loads(bench.world.bucket.objects[key])
        fields = document["schemas"][0]["fields"]
        fields.insert(0 if first else len(fields), {**fields[0], "id": 3})
        document["last-column-id"] = max(3, document.get("last-column-id", 0))
        bench.world.bucket.set_fixture(key, document)

    return change


def renumbered_column(bench: Bench) -> None:
    """publish_runs' metadata file gives run_id another field ID than the catalog's copy of the same schema (both valid on their own)."""
    key = current_file(bench, RUNS_TABLE)
    document = json.loads(bench.world.bucket.objects[key])
    column = next(item for item in document["schemas"][0]["fields"] if item["name"] == "run_id")
    column["id"] = 1000
    bench.world.bucket.set_fixture(key, document)


def through_polaris(bench: Bench, raw: Callable[[str, dict[str, Any]], str]) -> Result:
    """The verdict with the catalog read through the production Polaris loader and ``catalog.request``, over a stand-in HTTP connection that answers the
    token request, then each table's answer as the world holds it, as the bytes that ``raw`` writes."""
    from scripts.infrastructure import secret_store
    from scripts.lakehouse import catalog

    class Wire:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            self.path = ""

        def request(self, method: str, path: str, **_kwargs: Any) -> None:
            self.path = path

        def getresponse(self) -> SimpleNamespace:
            if self.path.endswith("/tokens"):
                body = b'{"access_token": "synthetic"}'
            else:
                table = self.path.rsplit("/", 1)[1]
                answer = bench.world.load(DEPLOYMENT.namespace, table, pf.Budget.of(pf.Clock(time.monotonic), "stand-in catalog", 5.0))
                body = raw(table, json.loads(json.dumps(answer))).encode()
            return SimpleNamespace(status=200, read=lambda: body)

        def close(self) -> None:
            pass

    store = SimpleNamespace(find=lambda name: "synthetic")
    with (
        mock.patch.object(secret_store, "open_store", lambda root: store),
        mock.patch.object(catalog.http.client, "HTTPConnection", Wire),
        mock.patch.object(bench, "load", pf.polaris_loader("synthetic")),
    ):
        return bench.verdict()


def doubled_answer(name: str, path: tuple[Any, ...]) -> Callable[[str, dict[str, Any]], str]:
    return lambda table, answer: doubled(answer, path) if table == name else json.dumps(answer)


def put_text(key: str, text: Callable[[Any], str]) -> Callable[[Bench], None]:
    """Replace an object's bytes without a new version: ``text`` of its JSON document."""

    def change(bench: Bench) -> None:
        bucket = bench.world.bucket
        bucket.objects[key] = text(json.loads(bucket.objects[key])).encode()

    return change


def doubled_record(path: tuple[Any, ...]) -> Callable[[Bench], None]:
    def change(bench: Bench) -> None:
        def edit(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            for event in reply["Events"]:
                record = json.loads(event["CloudTrailEvent"])
                if record["requestParameters"].get("reason") == bench.token():
                    event["CloudTrailEvent"] = doubled(record, path)
            return reply

        chained(bench, "lookup_events", edit)

    return change


def doubled_listing(path: tuple[Any, ...]) -> Callable[[Bench], None]:
    def change(bench: Bench) -> None:
        bench.tamper["airflow"] = lambda done: CompletedProcess(done.args, done.returncode, doubled(json.loads(done.stdout), path) + "\n", done.stderr)

    return change


def doubled_baseline(path: tuple[Any, ...]) -> Callable[[Bench], None]:
    def change(bench: Bench) -> None:
        bench.baseline.write_text(doubled(json.loads(bench.baseline.read_text()), path))

    return change


def doubled_version(bench: Bench) -> None:
    """The interrupted run's take, the same version, its bytes with a key written twice."""
    rows, at = lease_rows(bench), first_take(bench, X)
    rows[at] = (rows[at][0], rows[at][1], doubled(json.loads(rows[at][2] or b"{}")).encode())


def doubled_extra(bench: Bench) -> None:
    """An audit log row of a DAG pause change in the test window whose extra names is_paused twice."""
    row = {**PAUSE_ROW, "when": "2099-01-01T00:00:00Z", "event": "patch_dag", "extra": '{"is_paused": false, "is_paused": false}'}
    serve_listing_with(bench, lambda listing: listing["pause_events"].append(row))


class RawBody:
    """The raw stream of an HTTP answer that ``before-send`` returns to botocore in place of the network."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    def stream(self, **_: Any) -> Iterator[bytes]:
        yield self.body


def botocore_answer(service: str, call: str, arguments: dict[str, Any], body: bytes) -> str:
    """A real botocore client of ``service`` with the verifier's strict answers, its one ``call`` answered with ``body`` and no network: ``parsed``, or the
    type and text of what it raised."""
    import boto3
    from botocore import UNSIGNED
    from botocore.awsrequest import AWSResponse, HTTPHeaders
    from botocore.config import Config

    try:
        with mock.patch.dict("os.environ"):
            os.environ.pop("AWS_PROFILE", None)
            session: Any = boto3.Session(region_name=REGION)
            pf.strict_answers(session)
            client = session.client(service, config=Config(signature_version=UNSIGNED))
        client.meta.events.register("before-send", lambda request, **_: AWSResponse(request.url, 200, HTTPHeaders(), RawBody(body)))
        getattr(client, call)(**arguments)
    except Exception as error:
        return f"{type(error).__name__}: {error}"
    return "parsed"


def airflow_answer(body: bytes) -> str:
    """The Airflow API client's read of one answer with ``body``, over a stand-in connection: ``parsed``, or the type and text of what it raised."""
    from scripts.orchestration import airflow_api

    class Wire:
        sock = None

        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def connect(self) -> None:
            pass

        def request(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def getresponse(self) -> SimpleNamespace:
            return SimpleNamespace(status=200, read=lambda: body, headers=http_headers())

        def close(self) -> None:
            pass

    with mock.patch.object(airflow_api.http.client, "HTTPConnection", Wire):
        try:
            airflow_api.AirflowApi(8080, "SYNTHETIC-secret").request("GET", "/dags/gold_transform_dag/dagRuns")
        except Exception as error:
            return f"{type(error).__name__}: {error}"
    return "parsed"


def settings_read(text: str, folder: Path) -> str:
    """What ``live_context`` makes of a deployment settings file with ``text``: the type and text of what it raised, before any client is made."""
    path = folder / "settings_doubled.json"
    path.write_text(text)
    with mock.patch.object(pf, "SETTINGS_FILE", path), mock.patch("boto3.Session", lambda **_: (_ for _ in ()).throw(Untouched("a session was made"))):
        try:
            pf.live_context(pf.make_target(run=X, rerun=Y, silver_run=SILVER, cluster=CLUSTER))
        except Exception as error:
            return f"{type(error).__name__}: {error}"
    return "read"


def round_fifteen() -> Check:
    """The third review of design 4: one strict decoder for every document the verifier reads refuses a key named twice with its path; every lease version
    is its own row, found by its version ID, never by its bytes; one verdict order over all sources, in which a fail that valid rows prove wins over a
    malformed, duplicate or conflicting sibling in any source."""
    checks: Check = {}

    d1 = "r15_snapshot_take"
    for twice, first_stop in ((False, "as found"), (True, "as found"), (True, "missing"), (True, "different")):
        result = tampered(branch_before_take(twice, first_stop))
        apart = twice and first_stop != "as found"  # two descriptions of one task that disagree are a duplicate record: the read is incomplete
        word = SUSPECTED if apart else "fail"
        ok = has(result, word, "before its run took the lease") and check_is(result, "snapshot_times", word)
        described_as = f"twice, the first stop time {first_stop}" if twice else "once"
        tie(d1, f"a branch snapshot before the lease take, ECS describing the stopped task {described_as}: {word}", ok, checks)

    decoder = "r15_strict_decoder"
    x, y, other = bound(X), bound(Y), bound(Y, 3)
    for label, low, high, word, fragment in (
        ("both bounds name the interrupted run", [x], [x], "fail", "names another run than the rerun"),
        ("the lower bound names field 1 twice", [x, y], [x], "unproven", "lower_bounds: two items share one key"),
        ("both bounds name field 1 twice, the rerun last", [x, y], [x, y], "unproven", "lower_bounds: two items share one key"),
        ("both bounds name field 1 twice, the rerun first", [y, x], [y, x], "unproven", "lower_bounds: two items share one key"),
        ("field 1 names the interrupted run, field 3 the rerun", [x, other], [x, other], "fail", "names another run than the rerun"),
    ):
        result = tampered(partial(write_bounds, lower=low, upper=high))
        tie(decoder, f"publish_runs' manifest: {label}: {word}", has(result, word, fragment) and check_is(result, "ledger_rows", word), checks)
    for column_first in (True, False):
        result = tampered(duplicate_column(column_first))
        ok = has(result, SUSPECTED) and check_is(result, "ledger_rows", SUSPECTED) and "fields: two items share one name" in result.reasons
        tie(
            decoder,
            f"publish_runs' metadata file declares run_id twice, field 3 {'first' if column_first else 'last'}: the catalog's schema shows a suspected fault",
            ok,
            checks,
        )
    result = tampered(renumbered_column)
    tie(decoder, "the catalog and the metadata file give run_id different field IDs: fail, differ in columns", has(result, "fail", "differ in columns"), checks)
    bench = Bench()
    walk(bench, until="rerun")
    meta_key, name = current_file(bench), TABLES[0]
    put_text(meta_key, lambda document: doubled(document, ("refs",)))(bench)
    result = bench.verdict()
    tie(
        decoder,
        "refs names main twice in the raw S3 metadata file: unproven with its path",
        has(result, "unproven", f"metadata {name}.refs: a key is named twice"),
        checks,
    )
    for path in ((), ("metadata",), ("metadata", "refs")):
        bench = Bench()
        walk(bench, until="rerun")
        result = through_polaris(bench, doubled_answer(name, path))
        where = "".join(f".{step}" for step in path)
        ok = has(result, "unproven", f"catalog {name}: SchemaError: catalog answer{where}: a key is named twice")
        tie(decoder, f"the Polaris answer through catalog.request names a key twice at {where or 'its root'}: unproven with its path", ok, checks)
    bench = Bench()
    walk(bench, until="rerun")
    tie(decoder, "the Polaris answer through catalog.request, each key once: pass", clean(through_polaris(bench, doubled_answer("", ()))), checks)
    ecs_body = json.dumps({"tasks": [], "failures": []}).encode()
    for service, call, arguments, body in (
        ("ecs", "describe_tasks", {"cluster": CLUSTER, "tasks": ["synthetic"]}, ecs_body),
        ("cloudtrail", "lookup_events", {"MaxResults": 1}, json.dumps({"Events": []}).encode()),
    ):
        tie(
            decoder,
            f"a {service} answer with each key once parses through the strict botocore parser",
            botocore_answer(service, call, arguments, body) == "parsed",
            checks,
        )
        found = botocore_answer(service, call, arguments, doubled(json.loads(body)).encode())
        tie(
            decoder,
            f"a {service} answer that names a key twice is refused with its path: {found}",
            found.startswith("SchemaError") and "named twice" in found,
            checks,
        )

    source = Path(pf.__file__).read_text()
    hook = 'session.events.register(f"before-parse.{service}", strict_answer)'
    others = {"another event": hook.replace("before-parse", "before-send"), "another handler": hook.replace("strict_answer)", "print)")}
    tie(
        decoder,
        "the write guard finds nothing in the tool, which adds the strict handler once",
        not mutating_findings(source) and source.count(hook) == 1,
        checks,
    )
    for label, changed in others.items():
        tie(decoder, f"the write guard finds a register call with {label}", "call of register" in mutating_findings(source.replace(hook, changed)), checks)

    runs = {"dag_runs": [{"dag_run_id": X, "state": "failed"}], "total_entries": 1}
    tie(decoder, "an Airflow API answer with each key once is read", airflow_answer(json.dumps(runs).encode()) == "parsed", checks)
    found = airflow_answer(doubled(runs, ("dag_runs", 0)).encode())
    tie(decoder, f"an Airflow API answer that names a key twice is refused: {found}", found.startswith("AirflowApiError") and "named twice" in found, checks)
    settings = {"aws_profile": "stand-in-profile", "aws_region": REGION, "data_bucket_name": BUCKET, "project_name": "hai", "environment": "dev"}
    found = settings_read(doubled(settings), FOLDERS.next())
    tie(decoder, f"a deployment settings file that names a key twice is refused before any client: {found}", "settings: a key is named twice" in found, checks)

    sweep = "r15_duplicate_sweep"
    documents: dict[str, tuple[Callable[[Bench], None], str]] = {
        "the stop record, at its root": (doubled_record(()), "stop record: a key is named twice"),
        "the stop record, in requestParameters": (doubled_record(("requestParameters",)), "stop record.requestParameters: a key is named twice"),
        "the current lease": (put_text(LEASE_KEY, doubled), "lease: SchemaError: lease: a key is named twice"),
        "a lease version": (doubled_version, "lease version: a key is named twice"),
        "the metadata file, at its root": (lambda b: put_text(current_file(b), doubled)(b), f"metadata {TABLES[0]}: a key is named twice"),
        "the recovery record, at its root": (put_text(committed_key(), doubled), "recovery record: a key is named twice"),
        "the recovery record, in tables": (put_text(committed_key(), lambda d: doubled(d, ("tables",))), "recovery record.tables: a key is named twice"),
        "the backup, at its root": (put_text(pf.BACKUP_KEY.format(run=Y), doubled), "backup: a key is named twice"),
        "the backup, in tables": (put_text(pf.BACKUP_KEY.format(run=Y), lambda d: doubled(d, ("tables",))), "backup.tables: a key is named twice"),
        "the run listing, at its root": (doubled_listing(()), "run listing: a key is named twice"),
        "the run listing, in a run": (doubled_listing(("runs", 0)), "run listing.runs[0]: a key is named twice"),
        "the baseline, at its root": (doubled_baseline(()), "baseline: SchemaError: baseline: a key"),
        "the baseline, in target": (doubled_baseline(("target",)), "baseline.target: a key"),
        "an audit log row's extra": (doubled_extra, "audit log extra: a key is named twice"),
    }
    for label, (change, fragment) in documents.items():
        result = tampered(change)
        tie(sweep, f"{label} names a key twice: never pass, refused with its path", never_pass(result) and fragment in result.reasons, checks)

    rows = "r15_lease_rows"
    result = tampered(rewritten_base_version)
    ok = has(result, "unproven", "the baseline's lease version does not hold the baseline's lease") and not result.doc.get("fails")
    ok = ok and result.checks()["lease_history"] is not False
    tie(rows, "the version the baseline names holds another lease: unproven (a gap of the history, its window kept), never fail", ok, checks)
    result = tampered(unread_take_of_x)
    ok = has(result, SUSPECTED) and check_is(result, "lease_history", SUSPECTED) and "lease versions in the test window were not read whole" in result.reasons
    tie(rows, "the interrupted run's take is not JSON: unproven, the order fault of the readable versions only suspected", ok, checks)
    tie(rows, "... and the stop is not placed before a take that may be in the unread version", result.checks()["stop_in_publish"] is None, checks)
    result = tampered(main_before_unread_take)
    ok = has(result, SUSPECTED) and check_is(result, "snapshot_times", SUSPECTED)
    tie(rows, "a main snapshot before the rerun's readable take, an unread version before both: snapshot times suspected, never a fail", ok, checks)
    for label, changes, word, fragment in (
        ("a foreign take before the interrupted run's first take", [foreign_take], "fail", "a lease write of no run of this test"),
        ("a foreign take, then a fresh version with the baseline's bytes", [foreign_take, baseline_bytes_again], "fail", "a lease write of no run"),
        ("a fresh version with the baseline's bytes before the interrupted run's take", [baseline_bytes_again], "fail", "a lease write of no run"),
    ):
        result = tampered(in_turn(*changes))
        tie(rows, f"{label}: {word}", has(result, word, fragment) and result.checks()["lease_history"] is False, checks)

    fail_first = "r15_fail_first"
    for reuse in (False, True):
        for prepend in (False, True):
            for age, result in zip(("listed", "aged"), both_ages(in_turn(early_stop, sibling_event(reuse, prepend))), strict=True):
                ok = has(result, SUSPECTED) and check_is(result, "stop_in_publish", SUSPECTED)
                tie(
                    fail_first,
                    f"an early own stop, a sibling event not JSON ({'reused' if reuse else 'fresh'} ID, {'first' if prepend else 'last'}, {age}): suspected",
                    ok,
                    checks,
                )
    result = tampered(in_turn(wrong_code, bad_description))
    tie(
        fail_first,
        "ECS shows a wrong stop code while a sibling description has no lastStatus: suspected",
        has(result, SUSPECTED, "lastStatus") and check_is(result, "tasks_marked", SUSPECTED) and "lastStatus" in result.reasons,
        checks,
    )
    result = tampered(in_turn(second_take_of_x, lease_version_at(lambda b: first_take(b, Y), "synthetic-bad-version", lambda b: b"{")))
    ok = has(result, SUSPECTED) and check_is(result, "lease_history", SUSPECTED)
    tie(fail_first, "a second take of the interrupted run and a lease version that is not JSON: suspected", ok, checks)

    matrix = "r15_sibling_sweep"
    fails: dict[str, tuple[Callable[[Bench], None], str, str]] = {
        "an own stop before the interrupted run's take (CloudTrail)": (early_stop, "before its run took the publish lease", "stop_in_publish"),
        "a stop code of the interrupted run's task that is not the test's (ECS)": (wrong_code, "not by this test's stop", "tasks_marked"),
        "a foreign lease take (lease history)": (foreign_take, "a lease write of no run of this test", "lease_history"),
        "a ledger row naming the interrupted run (manifest of publish_runs)": (wrong_ledger, "names another run than the rerun", "ledger_rows"),
    }
    siblings: dict[str, Callable[[Bench], None]] = {
        "a CloudTrail event that is not JSON": sibling_event(False, False),
        "an ECS description without lastStatus": bad_description,
        "a lease version that is not JSON": bad_version,
        f"a metadata file of {TABLES[1]} that is not JSON": bad_metadata,
        f"a manifest of {TABLES[1]} that is not Avro": bad_manifest,
        f"a catalog answer of {TABLES[1]} without its metadata": bad_catalog,
    }
    for label, (change, fragment, _) in fails.items():
        tie(matrix, f"{label} alone: fail", has(tampered(change), "fail", fragment), checks)
    for label, sibling in siblings.items():
        result = tampered(sibling)
        tie(matrix, f"{label} alone: unproven", has(result, "unproven"), checks)
        for proof, (change, _, check) in fails.items():
            result = tampered(in_turn(change, sibling))
            tie(matrix, f"{proof} with {label}: suspected", has(result, SUSPECTED) and check_is(result, check, SUSPECTED), checks)
    return checks


def sdk_client(service: str) -> Any:
    """A real botocore client of ``service`` with the verifier's strict answers: no network, no credentials, one attempt."""
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    with mock.patch.dict("os.environ"):
        os.environ.pop("AWS_PROFILE", None)
        session: Any = boto3.Session(region_name=REGION)
        pf.strict_answers(session)
        return session.client(service, config=Config(signature_version=UNSIGNED, retries={"total_max_attempts": 1}))


def wire_json(document: Any) -> bytes:
    """An answer as AWS's JSON protocol sends it (a time as epoch seconds)."""
    return json.dumps(document, default=lambda when: when.timestamp()).encode()


Raw = Callable[[Bench, dict[str, Any], dict[str, Any]], bytes]


def as_sent(_bench: Bench, document: dict[str, Any], _keywords: dict[str, Any]) -> bytes:
    return wire_json(document)


def through_sdk(service: str, call: str, raw: Raw = as_sent) -> Callable[[Bench], None]:
    """Serve the case's answer of ``call`` (after its earlier changes) as the raw JSON that ``raw`` writes, through a real botocore client with the
    verifier's strict answers: the verifier reads what botocore parses, or what the client raised."""
    from botocore.awsrequest import AWSResponse, HTTPHeaders

    def apply(bench: Bench) -> None:
        client = sdk_client(service)
        bodies: list[bytes] = []

        def reply_headers() -> HTTPHeaders:
            """The headers of an AWS reply: its one Date header, the AWS clock's time (the answer's ``ResponseMetadata`` keeps it)."""
            headers = HTTPHeaders()
            headers["Date"] = http_date(bench.world.now + bench.world.aws_skew)
            return headers

        client.meta.events.register("before-send", lambda request, **_: AWSResponse(request.url, 200, reply_headers(), RawBody(bodies[-1])))

        def serve(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            bodies.append(raw(bench, {key: value for key, value in reply.items() if key != "ResponseMetadata"}, keywords))
            parsed: dict[str, Any] = getattr(client, call)(**keywords)
            return parsed

        chained(bench, call, serve)

    return apply


def all_through_sdk(bench: Bench) -> None:
    """Every ECS and CloudTrail read of the verifier through a real botocore client, each answer unchanged."""
    for service, call in (("ecs", "list_tasks"), ("ecs", "describe_tasks"), ("cloudtrail", "lookup_events")):
        through_sdk(service, call)(bench)


UNKNOWN = "synthetic_unknown_member"


def x_described(bench: Bench, keywords: dict[str, Any]) -> bool:
    return bench.world.jobs[X].arn in keywords.get("tasks", [])


def raw_task(of_x: bool, change: Callable[[dict[str, Any], int], str | None]) -> Raw:
    """The raw DescribeTasks answer that describes the interrupted run's task, ``change`` applied to the description of that task (``of_x``) or of its
    sibling: ``change(document, position)`` edits the document in place, or returns the whole raw text."""

    def raw(bench: Bench, document: dict[str, Any], keywords: dict[str, Any]) -> bytes:
        if not x_described(bench, keywords):
            return wire_json(document)
        plain = json.loads(wire_json(document))
        arn = bench.world.jobs[X].arn
        position = next(i for i, task in enumerate(plain["tasks"]) if (task["taskArn"] == arn) == of_x)
        text = change(plain, position)
        return text.encode() if text is not None else wire_json(plain)

    return raw


def unknown_member(document: dict[str, Any], position: int) -> None:
    document["tasks"][position][UNKNOWN] = "QX"


def key_twice(document: dict[str, Any], position: int) -> str:
    return doubled(document, ("tasks", position))


def x_raw(edit: Callable[[dict[str, Any]], object]) -> Raw:
    """The raw answer that describes the interrupted run's task, ``edit`` applied to the whole document."""

    def raw(bench: Bench, document: dict[str, Any], keywords: dict[str, Any]) -> bytes:
        plain = json.loads(wire_json(document))
        if x_described(bench, keywords):
            edit(plain)
        return wire_json(plain)

    return raw


def stopped_raw(edit: Callable[[dict[str, Any]], object]) -> Raw:
    """The raw ListTasks answer of the STOPPED listing, ``edit`` applied."""

    def raw(_bench: Bench, document: dict[str, Any], keywords: dict[str, Any]) -> bytes:
        plain = json.loads(wire_json(document))
        if keywords.get("desiredStatus") == "STOPPED":
            edit(plain)
        return wire_json(plain)

    return raw


def sibling_missing(bench: Bench) -> None:
    """ECS answers the sibling of the interrupted run's task as a failure (MISSING) in the reply that describes both: it aged out between the list and the
    describe."""
    x_arn, y_arn = (bench.world.jobs[run].arn for run in (X, Y))

    def edit(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        if x_arn in keywords["tasks"] and y_arn in keywords["tasks"]:
            reply["tasks"] = [task for task in reply["tasks"] if task["taskArn"] != y_arn]
            reply["failures"].append({"arn": y_arn, "reason": "MISSING"})
        return reply

    chained(bench, "describe_tasks", edit)


def described_twice(of_x: bool) -> Callable[[Bench], None]:
    """The reply that describes the interrupted run's task names one task (that one, or its sibling) twice: one key of the listing repeated."""

    def apply(bench: Bench) -> None:
        arn = bench.world.jobs[X].arn

        def edit(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            if arn in keywords["tasks"]:
                reply["tasks"].append(copy.deepcopy(next(task for task in reply["tasks"] if (task["taskArn"] == arn) == of_x)))
            return reply

        chained(bench, "describe_tasks", edit)

    return apply


PAST_END = "1000"  # a next-page token past the stand-in's last item: the stand-in answers it with an empty page


def raising(error: Exception) -> Callable[..., dict[str, Any]]:
    def second(*_: Any) -> dict[str, Any]:
        raise error

    return second


def own_event_twice(bench: Bench) -> None:
    """CloudTrail's one page lists the test's own StopTask event twice."""

    def twice(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
        own = [event for event in reply["Events"] if json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token()]
        return {**reply, "Events": [*reply["Events"], *copy.deepcopy(own)]}

    chained(bench, "lookup_events", twice)


def own_stop_past_page(bench: Bench) -> None:
    """CloudTrail's one page leaves out the test's own StopTask event and names a next page (where it may be)."""

    def missing(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
        rest = [event for event in reply["Events"] if json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") != bench.token()]
        return {**reply, "Events": rest, "NextToken": PAST_END}

    chained(bench, "lookup_events", missing)


def no_such_version(position: Callable[[Bench], int], code: str = "NoSuchVersion") -> Callable[[Bench], None]:
    """S3 answers the read of the lease version at ``position`` (in the world's history, oldest first) with ``code``: the version is listed and unread."""

    def apply(bench: Bench) -> None:
        version = lease_rows(bench)[position(bench)][0]
        original = bench.world.bucket.get_object

        def get_object(**arguments: Any) -> dict[str, Any]:
            if arguments["Key"] == LEASE_KEY and arguments.get("VersionId") == version:
                raise ClientError({"Error": {"Code": code, "Message": "stand-in"}}, "GetObject")
            return original(**arguments)

        vars(bench.world.bucket)["get_object"] = get_object  # the instance's read of the bucket, in place of its class's

    return apply


def reuse_version_id(row: Callable[[Bench], int], source: Callable[[Bench], int]) -> Callable[[Bench], None]:
    """The lease history row at ``row`` listed under the version ID of the row at ``source``: one version ID twice in the listing."""

    def apply(bench: Bench) -> None:
        rows = lease_rows(bench)
        at = row(bench)
        rows[at] = (rows[source(bench)][0], *rows[at][1:])

    return apply


def row_named(label: str) -> Callable[[Bench], int]:
    return lambda bench: next(i for i, row in enumerate(lease_rows(bench)) if row[0] == label)


def before_newest(bench: Bench) -> int:
    """The position of the lease version before the newest: a version of the rerun's publish."""
    return len(lease_rows(bench)) - 2


def two_rerun_takes(bench: Bench) -> None:
    """A second held version of the rerun, another token and a valid expiry, just after its first take."""
    rows = lease_rows(bench)
    at = first_take(bench, Y)
    stamp = rows[at][1] + 1
    second = dict(json.loads(rows[at][2] or b"{}"), token="4" * 32, expires_at=stamp + 60, expires_utc=pf.lease_utc(stamp + 60))
    rows.insert(at + 1, ("synthetic-second-y", stamp, json.dumps(second).encode()))


def not_this_test(bench: Bench) -> None:
    """The test's own StopTask call carries another reason: a stop of the run's task that is not this test's, and no own stop."""
    token_stop(bench, lambda _event, record: record["requestParameters"].update(reason="synthetic other reason"))


def event_member(own: bool) -> Raw:
    """The raw LookupEvents answer with an unknown member in the test's own StopTask event (``own``) or in a sibling event of another task."""

    def raw(bench: Bench, document: dict[str, Any], _keywords: dict[str, Any]) -> bytes:
        plain = json.loads(wire_json(document))
        for event in plain.get("Events", []):
            if (json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token()) == own:
                event[UNKNOWN] = "QX"
                break
        return wire_json(plain)

    return raw


def foreign_sibling_event(bench: Bench) -> None:
    """A StopTask call of a task of another run, by another caller, in the test window: a sibling event of the test's own stop."""
    unrelated_stop(CLUSTER)(bench)


def ancestor_manifest(bench: Bench) -> str:
    """The key of a manifest that the publish_runs manifest list of main names besides main's own: the manifest of an earlier publish."""
    listed, own = manifest_keys(bench, RUNS_TABLE)
    paths = [str(entry["manifest_path"]).removeprefix(f"s3://{BUCKET}/") for entry in avro_records(bench.world.bucket.objects[listed])]
    return next(path for path in paths if path != own)


def bad_ancestor_manifest(bench: Bench) -> None:
    """A manifest of publish_runs that is not Avro: a sibling of the manifest that holds the rerun's row."""
    bench.world.bucket.set_fixture(ancestor_manifest(bench), b"not avro")


def runs_data_key(bench: Bench) -> str:
    return f"lakehouse/gold/{RUNS_TABLE}/data/s{bench.world.tables[RUNS_TABLE].refs[MAIN]}-0.parquet"


def rerun_row_gone(bench: Bench) -> None:
    """The data file that holds the rerun's publish_runs row is gone: no object holds a file that main lists."""
    bench.world.bucket.objects.pop(runs_data_key(bench))


def other_head_refused(bench: Bench) -> None:
    """S3 refuses the HeadObject read of every data file but the rerun's publish_runs file: siblings of that file that are not read."""
    key = runs_data_key(bench)
    bench.denied["head_object"] = lambda _arguments, keywords: "/data/" in str(keywords.get("Key")) and keywords.get("Key") != key


def extra_run(bench: Bench) -> None:
    """A run of the DAG that is not one of the two named runs, listed since the baseline."""
    serve_listing_with(bench, lambda listing: listing["runs"].append({"run_id": OTHER, "state": "success", "note": None, "conf": None}))


def pause_listed(bench: Bench) -> None:
    """An audit log row of a CLI pause of the DAG in the test window."""
    serve_listing_with(bench, lambda listing: listing["pause_events"].append({**PAUSE_ROW, "event": "cli_dag_pause"}))


def listing_change(change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """``change`` applied to the run listing, after the case's earlier change of it."""

    def apply(bench: Bench) -> None:
        earlier = bench.tamper.get("airflow")
        serve_listing_with(bench, change)
        later = bench.tamper["airflow"]
        if earlier is not None:
            bench.tamper["airflow"] = lambda done: later(earlier(done))

    return apply


def run_row(run: str, change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """``change`` applied to the run listing's row of ``run``."""
    return listing_change(lambda listing: change(next(item for item in listing["runs"] if item["run_id"] == run)))


def run_twice(run: str) -> Callable[[Bench], None]:
    """The run listing names ``run`` in two rows: one key of the listing repeated."""
    return listing_change(lambda listing: listing["runs"].append(copy.deepcopy(next(item for item in listing["runs"] if item["run_id"] == run))))


def doubled_runs_row(bench: Bench) -> None:
    """The interrupted run's row of the run listing names its first key twice in the raw text (after the case's earlier changes of the listing)."""
    earlier = bench.tamper.get("airflow")

    def alter(done: CompletedProcess[str]) -> CompletedProcess[str]:
        done = done if earlier is None else earlier(done)
        listing = json.loads(done.stdout)
        position = next(i for i, item in enumerate(listing["runs"]) if item["run_id"] == X)
        return CompletedProcess(done.args, done.returncode, doubled(listing, ("runs", position)) + "\n", done.stderr)

    bench.tamper["airflow"] = alter


def round_sixteen() -> Check:
    """The fourth review of design 4: identity is checked, never assumed (a repeated version ID, task ARN, event or page token), and the closed schema
    holds on the raw JSON before botocore parses it (an unknown member is never dropped). Every case with an unread, malformed, missing or duplicate
    record expects unproven with its fault suspected (``SUSPECTED``, design 5)."""
    checks: Check = {}

    def case(finding: str, label: str, change: Callable[[Bench], object], word: str, check: str, *fragments: str) -> None:
        result = tampered(change)
        if word == "never pass":
            ok = never_pass(result) and result.checks()[check] is not True and all(fragment in result.reasons for fragment in fragments)
        else:
            ok = has(result, word, *fragments) and check_is(result, check, word)
        tie(finding, f"{label}: {word}", ok, checks)

    sdk = "r16_raw_schema"
    case(sdk, "every ECS and CloudTrail answer through real botocore, unchanged", all_through_sdk, "pass", "tasks_marked")
    case(
        sdk,
        "an unknown member in the interrupted run's description through real botocore (the register's probe)",
        through_sdk("ecs", "describe_tasks", raw_task(True, unknown_member)),
        "unproven",
        "tasks_marked",
        "outside the schema",
    )
    case(
        sdk,
        "a wrong stop code with an unknown member in that same description through real botocore: the fail needs the unread item",
        in_turn(wrong_code, through_sdk("ecs", "describe_tasks", raw_task(True, unknown_member))),
        "never pass",
        "tasks_marked",
        "outside the schema",
    )
    case(
        sdk,
        "a wrong stop code, an unknown member in the sibling description through real botocore",
        in_turn(wrong_code, through_sdk("ecs", "describe_tasks", raw_task(False, unknown_member))),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "outside the schema",
    )
    case(
        sdk,
        "an unknown member at the root of the DescribeTasks answer through real botocore",
        through_sdk("ecs", "describe_tasks", x_raw(lambda d: d.update({UNKNOWN: 1}))),
        "never pass",
        "tasks_marked",
        "outside the schema",
    )
    case(
        sdk,
        "an unknown member in a failure entry of DescribeTasks, beside a wrong stop code, through real botocore",
        in_turn(wrong_code, sibling_missing, through_sdk("ecs", "describe_tasks", x_raw(lambda d: d["failures"][0].update({UNKNOWN: 1})))),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "outside the schema",
    )
    case(
        sdk,
        "an unknown member at the root of the STOPPED ListTasks answer through real botocore",
        through_sdk("ecs", "list_tasks", stopped_raw(lambda d: d.update({UNKNOWN: 1}))),
        "never pass",
        "tasks_marked",
        "outside the schema",
    )
    case(
        sdk,
        "an unknown member in the test's own StopTask event through real botocore",
        through_sdk("cloudtrail", "lookup_events", event_member(True)),
        "never pass",
        "stop_in_publish",
        "outside the schema",
    )
    case(
        sdk,
        "an early own stop, an unknown member in a sibling event through real botocore",
        in_turn(early_stop, foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", event_member(False))),
        SUSPECTED,
        "stop_in_publish",
        "before its run took the publish lease",
        "outside the schema",
    )
    for service, call, arguments, body in (
        ("ecs", "list_tasks", {"cluster": CLUSTER}, {"taskArns": []}),
        ("ecs", "describe_tasks", {"cluster": CLUSTER, "tasks": ["synthetic"]}, {"tasks": [], "failures": []}),
        ("cloudtrail", "lookup_events", {"MaxResults": 1}, {"Events": []}),
    ):
        found = botocore_answer(service, call, arguments, json.dumps({**body, UNKNOWN: 1}).encode())
        tie(
            sdk,
            f"a {service} {call} answer with an unknown member at its root is refused before botocore drops it: {found}",
            found.startswith("SchemaError") and "outside the schema" in found,
            checks,
        )

    ecs = "r16_partial_ecs"
    case(
        ecs,
        "a wrong stop code, the sibling answered MISSING in failures (the register's probe)",
        in_turn(wrong_code, sibling_missing),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "as a failure",
    )
    case(
        ecs,
        "a wrong stop code, a key named twice in the sibling's raw JSON through real botocore (the register's probe)",
        in_turn(wrong_code, through_sdk("ecs", "describe_tasks", raw_task(False, key_twice))),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "named twice",
    )
    case(
        ecs,
        "a wrong stop code, a key named twice in that same description through real botocore: the fail needs the unread item",
        in_turn(wrong_code, through_sdk("ecs", "describe_tasks", raw_task(True, key_twice))),
        "never pass",
        "tasks_marked",
        "named twice",
    )
    case(
        ecs,
        "a wrong stop code, the reply describes the sibling twice",
        in_turn(wrong_code, described_twice(False)),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "twice",
    )
    case(
        ecs,
        "a wrong stop code, the reply describes the interrupted run's task twice: that object is refused",
        in_turn(wrong_code, described_twice(True)),
        "never pass",
        "tasks_marked",
        "twice",
    )
    case(ecs, "the reply describes the interrupted run's task twice", described_twice(True), "never pass", "tasks_marked", "twice")

    lease = "r16_lease_identity"
    rows_of_h1 = in_turn(foreign_take, baseline_bytes_again, reuse_version_id(row_named("synthetic-copied-baseline"), lambda b: 0))
    case(
        lease,
        "a foreign take, then a version with the baseline's bytes listed under the baseline's version ID (the register's probe)",
        rows_of_h1,
        "unproven",
        "lease_history",
        "names one version ID twice",
    )
    case(
        lease,
        "a foreign take listed under the version ID of the interrupted run's take",
        in_turn(foreign_take, reuse_version_id(row_named("synthetic-foreign-take"), lambda b: first_take(b, X))),
        "unproven",
        "lease_history",
        "names one version ID twice",
    )
    case(
        lease,
        "the rerun's release listed under the version ID of the rerun's take",
        reuse_version_id(lambda b: len(lease_rows(b)) - 1, lambda b: first_take(b, Y)),
        "unproven",
        "lease_history",
        "names one version ID twice",
    )

    partial_lease = "r16_partial_lease"
    case(
        partial_lease,
        "a foreign take, another listed version answers NoSuchVersion (the register's probe)",
        in_turn(foreign_take, no_such_version(before_newest)),
        SUSPECTED,
        "lease_history",
        "a lease write of no run of this test",
        "NoSuchVersion",
    )
    case(
        partial_lease,
        "a foreign take, another listed version answers AccessDenied",
        in_turn(foreign_take, no_such_version(before_newest, "AccessDenied")),
        SUSPECTED,
        "lease_history",
        "a lease write of no run of this test",
        "AccessDenied",
    )
    case(
        partial_lease,
        "the foreign take itself answers NoSuchVersion: the fail needs the unread item",
        in_turn(foreign_take, no_such_version(row_named("synthetic-foreign-take"))),
        "unproven",
        "lease_history",
        "NoSuchVersion",
    )
    case(partial_lease, "two distinct rerun takes", two_rerun_takes, "fail", "lease_history", "out of the order")
    case(
        partial_lease,
        "two distinct rerun takes after an unread take of the interrupted run (the register's probe)",
        in_turn(two_rerun_takes, unread_take_of_x),
        SUSPECTED,
        "lease_history",
        "out of the order",
    )
    case(
        partial_lease,
        "two distinct rerun takes after a take of the interrupted run that answers NoSuchVersion",
        in_turn(two_rerun_takes, no_such_version(lambda b: first_take(b, X))),
        SUSPECTED,
        "lease_history",
        "out of the order",
    )
    case(
        partial_lease,
        "one rerun take after a take of the interrupted run that answers NoSuchVersion: unproven",
        no_such_version(lambda b: first_take(b, X)),
        "unproven",
        "lease_history",
        "NoSuchVersion",
    )

    pages = "r16_trail_pages"
    case(pages, "a stop of the run's task that is not this test's, no own stop", not_this_test, "fail", "stop_in_publish", "not this test's stop")
    case(
        pages,
        "a stop of the run's task that is not this test's, CloudTrail's reply names a next page: that page may hold the test's own earlier stop",
        in_turn(not_this_test, next_page_named("lookup_events")),
        "unproven",
        "stop_in_publish",
        "name a next page",
    )
    case(
        pages,
        "an early own stop whose own event is not of its form through real botocore: the fail needs the unread item",
        in_turn(early_stop, through_sdk("cloudtrail", "lookup_events", event_member(True))),
        "never pass",
        "stop_in_publish",
        "outside the schema",
    )
    runs = "r16_run_listing"
    no_state = run_row(X, lambda item: item.pop("state"))
    case(runs, "a run of the DAG that is not one of the two named runs", extra_run, "fail", "runs_settled", "not one of the two named runs")
    case(
        runs,
        "a run that is not one of the two named runs, the interrupted run's row without its state",
        in_turn(extra_run, no_state),
        SUSPECTED,
        "runs_settled",
        "not one of the two named runs",
        "run listing.runs",
    )
    case(
        runs,
        "a pause of the DAG in the test window, the interrupted run's row without its state",
        in_turn(pause_listed, no_state),
        SUSPECTED,
        "no_pause",
        "was paused during the test",
    )
    case(
        runs,
        "a run that is not one of the two named runs, a key named twice in the interrupted run's row",
        in_turn(extra_run, doubled_runs_row),
        SUSPECTED,
        "runs_settled",
        "not one of the two named runs",
        "a key is named twice",
    )
    case(
        runs,
        "the rerun's row without its state: the fail of a missing rerun needs that row",
        run_row(Y, lambda item: item.pop("state")),
        "unproven",
        "runs_settled",
        "run listing.runs",
    )
    case(runs, "the rerun listed twice: that run is refused", run_twice(Y), "unproven", "runs_settled", "twice")
    case(
        runs,
        "a run that is not one of the two named runs, the rerun listed twice",
        in_turn(extra_run, run_twice(Y)),
        SUSPECTED,
        "runs_settled",
        "not one of the two named runs",
        "twice",
    )

    table = "r16_table_reads"
    case(table, "the rerun's ledger row names the interrupted run", wrong_ledger, "fail", "ledger_rows", "names another run than the rerun")
    case(
        table,
        "the rerun's ledger row names the interrupted run, an earlier manifest of publish_runs is not Avro",
        in_turn(wrong_ledger, bad_ancestor_manifest),
        SUSPECTED,
        "ledger_rows",
        "names another run than the rerun",
        "manifests publish_runs",
    )
    case(
        table,
        "the rerun's publish_runs file is gone, an earlier manifest of publish_runs is not Avro",
        in_turn(rerun_row_gone, bad_ancestor_manifest),
        SUSPECTED,
        "files_present",
        "no object holds",
        "manifests publish_runs",
    )
    case(
        table,
        "the rerun's publish_runs file is gone, S3 refuses the HeadObject read of every other data file",
        in_turn(rerun_row_gone, other_head_refused),
        SUSPECTED,
        "files_present",
        "no object holds",
        "AccessDenied",
    )
    case(table, "S3 refuses the HeadObject read of every data file but one", other_head_refused, "unproven", "files_present", "AccessDenied")
    case(
        table,
        "an earlier manifest of publish_runs is not Avro: the counts need it, so they stay unproven",
        bad_ancestor_manifest,
        "unproven",
        "counts",
        "manifests publish_runs",
    )
    return checks


RECEIVED_MARKER = "SyntheticProtectedErrorValue"  # a received value that no diagnostic may copy
REFUSED_TIMES = ("not-a-timestamp", "1e400")  # texts that botocore's timestamp parser refuses (a ValueError and a RuntimeError)


def sibling_time(text: str) -> Callable[[dict[str, Any], int], None]:
    """The described task's stoppedAt written as ``text`` in the raw answer."""

    def change(document: dict[str, Any], position: int) -> None:
        document["tasks"][position]["stoppedAt"] = text

    return change


def trail_sibling_time(text: str | None) -> Raw:
    """The raw LookupEvents answer with ``text`` as the EventTime of every event whose reason is not the test's token (None: the same time as ISO text)."""

    def raw(bench: Bench, document: dict[str, Any], _keywords: dict[str, Any]) -> bytes:
        plain = json.loads(wire_json(document))
        for event in plain.get("Events", []):
            if json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") != bench.token():
                event["EventTime"] = datetime.fromtimestamp(event["EventTime"], UTC).isoformat() if text is None else text
        return wire_json(plain)

    return raw


def later_foreign_stop(bench: Bench) -> None:
    """ECS no longer lists the interrupted run's task. CloudTrail's one page holds a later successful StopTask call of that task with another reason in
    place of the test's own earlier stop, and names a next page (which may hold that stop)."""
    drop_task_of_x(bench)

    def split(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
        real = next(event for event in reply["Events"] if json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token())
        other = copy.deepcopy(real)
        other["EventId"] = "synthetic-later-foreign"
        record = json.loads(other["CloudTrailEvent"])
        record["eventID"] = other["EventId"]
        record["requestParameters"]["reason"] = "synthetic repeated stop"
        stop_at(real["EventTime"].timestamp() + 2)(other, record)
        other["CloudTrailEvent"] = json.dumps(record)
        return {**reply, "Events": [other], "NextToken": PAST_END}

    chained(bench, "lookup_events", split)


def own_event(bench: Bench) -> dict[str, Any]:
    """The world's CloudTrail event of the test's own StopTask call."""
    return next(event for event in bench.world.trail.events if json.loads(event["CloudTrailEvent"])["requestParameters"].get("reason") == bench.token())


def own_stop_reworded(bench: Bench) -> None:
    """The world's record of the test's own StopTask call names another reason: a stop of the run's task that is not this test's, and no own stop."""
    event = own_event(bench)
    record = json.loads(event["CloudTrailEvent"])
    record["requestParameters"]["reason"] = "synthetic other reason"
    event["CloudTrailEvent"] = json.dumps(record)


def token_contradiction(offset: float) -> Callable[[Bench], None]:
    """A failed StopTask call of the interrupted run's task with the token that still keeps an answered task (a contradiction), ``offset`` seconds after
    the stop of that task that is not this test's."""

    def change(bench: Bench) -> None:
        stopped = next(event for event in bench.world.trail.events if "synthetic other reason" in event["CloudTrailEvent"])
        saved, bench.world.now = bench.world.now, stopped["EventTime"].timestamp() + offset
        task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
        x_record(error="ClientException", answer=False, reason=BY_TEST)(bench)
        record = json.loads(bench.world.trail.events[-1]["CloudTrailEvent"])
        bench.world.trail.events[-1]["CloudTrailEvent"] = json.dumps({**record, "responseElements": {"task": task}})
        bench.world.now = saved

    return change


def summary_totals(*totals: str) -> Callable[[Bench], None]:
    """The summary of the first table's main counts zero for each of ``totals`` (total-data-files, total-records), in the metadata file and in the
    catalog's answer."""

    def apply(bench: Bench) -> None:
        def edit(document: dict[str, Any]) -> None:
            main = document["current-snapshot-id"]
            next(item for item in document["snapshots"] if item["snapshot-id"] == main)["summary"].update(dict.fromkeys(totals, "0"))

        edit_object(bench, current_file(bench, TABLES[0]), edit)

        def catalog(name: str, answer: dict[str, Any]) -> dict[str, Any]:
            if name == TABLES[0]:
                answer = copy.deepcopy(answer)
                edit(answer["metadata"])
            return answer

        bench.tamper["load"] = catalog

    return apply


small_summary = summary_totals("total-data-files", "total-records")


def unread_other_manifest(bench: Bench) -> None:
    """The first table's manifest list names one more manifest, which records no added or deleted file and is not Avro."""
    listed, _ = manifest_keys(bench)
    schema, rows = avro_file(bench.world.bucket.objects[listed])
    path = f"lakehouse/gold/{TABLES[0]}/metadata/synthetic-unread.avro"
    extra = {**rows[0], "manifest_path": f"s3://{BUCKET}/{path}", "added_data_files_count": 0, "deleted_data_files_count": 0}
    bench.world.bucket.set_fixture(path, b"not avro")
    bench.world.bucket.set_fixture(listed, avro_bytes(schema, [*rows, extra]))


def head_failure(code: str) -> Callable[[Bench], None]:
    """S3 answers the HeadObject read of the rerun's publish_runs data file with the error ``code``."""

    def apply(bench: Bench) -> None:
        target = runs_data_key(bench)
        original = bench.world.bucket.head_object

        def head(**arguments: Any) -> dict[str, Any]:
            if arguments["Key"] == target:
                raise ClientError({"Error": {"Code": code, "Message": "stand-in"}}, "HeadObject")
            return original(**arguments)

        vars(bench.world.bucket)["head_object"] = head

    return apply


def api_runs(change: Callable[[list[dict[str, Any]]], object]) -> Callable[[Bench], None]:
    """``change`` applied to the rows that the Airflow API answers the run listing with, before ``trigger_dag`` reads them."""

    def apply(bench: Bench) -> None:
        def edit(reply: list[dict[str, Any]]) -> list[dict[str, Any]]:
            change(reply)
            return reply

        chained_rows(bench, "runs", edit)

    return apply


def chained_rows(bench: Bench, call: str, change: Callable[[list[dict[str, Any]]], list[dict[str, Any]]]) -> None:
    """Add ``change`` to the rows that the Airflow API answers ``call`` with, after the case's earlier change to them, on a copy of the rows."""
    earlier = bench.tamper.get(call)
    bench.tamper[call] = lambda reply, keywords: change(copy.deepcopy(reply if earlier is None else earlier(reply, keywords)))


def api_row_without(run: str, key: str) -> Callable[[Bench], None]:
    """The Airflow API answers the row of ``run`` without its ``key``."""
    return api_runs(lambda rows: next(row for row in rows if row["dag_run_id"] == run).pop(key))


def api_event_without_id(bench: Bench) -> None:
    """The Airflow API's audit log answers one more pause row that names no event_log_id."""

    chained_rows(
        bench, "events", lambda reply: [*reply, {"when": "2099-01-01T00:00:00Z", "event": "patch_dag", "dag_id": "synthetic_other_dag", "extra": None}]
    )


def paused_and_resumed(bench: Bench) -> None:
    """The DAG was paused and unpaused through the API in the test window (two audit log rows)."""
    bench.world.set_paused(True)
    bench.world.set_paused(False)


def step_after(change: Callable[[Bench], object]) -> Result:
    """The operator's start and stop, then ``change``, then check stop."""
    bench = Bench()
    walk(bench, until="stop")
    change(bench)
    return bench.check("stop")


# The proved fails of the sweep, one of each source: (label, change, check, reason fragment).
SWEEP_FAILS: tuple[tuple[str, Callable[[Bench], object], str, str], ...] = (
    ("a wrong stop code (ECS description)", wrong_code, "tasks_marked", "not by this test's stop"),
    ("an early own stop (CloudTrail event)", early_stop, "stop_in_publish", "before its run took the publish lease"),
    ("the token on another run's task (CloudTrail event)", stop_record(reason=BY_TEST), "stop_in_publish", "stopped another task"),
    ("a foreign lease take (lease version)", foreign_take, "lease_history", "a lease write of no run of this test"),
    ("counts above the summary's totals (manifest)", small_summary, "counts", "the summary counts"),
    ("the ledger row of another run (manifest)", wrong_ledger, "ledger_rows", "names another run than the rerun"),
    ("a data file that no object holds (data-file read)", rerun_row_gone, "files_present", "no object holds"),
    ("a run that is not the test's (run row)", extra_run, "runs_settled", "not one of the two named runs"),
    ("a pause of the DAG (audit log row)", pause_listed, "no_pause", "was paused during the test"),
)
# The siblings of the sweep: an unread, malformed or NoSuchVersion item of every item kind beside the item that proves the fail.
SWEEP_SIBLINGS: tuple[tuple[str, Callable[[Bench], object]], ...] = (
    *(
        (
            f"a sibling ECS description whose stoppedAt is {text!r}, which botocore refuses",
            through_sdk("ecs", "describe_tasks", raw_task(False, sibling_time(text))),
        )
        for text in REFUSED_TIMES
    ),
    ("a sibling ECS description with a member outside its form", through_sdk("ecs", "describe_tasks", raw_task(False, unknown_member))),
    ("a sibling ECS description that names a key twice", through_sdk("ecs", "describe_tasks", raw_task(False, key_twice))),
    ("a sibling ECS task answered MISSING", sibling_missing),
    ("a STOPPED task listing whose reply names a next page", next_page_named("list_tasks", "STOPPED")),
    *(
        (
            f"a sibling CloudTrail event whose EventTime is {text!r}, which botocore refuses",
            in_turn(foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", trail_sibling_time(text))),
        )
        for text in REFUSED_TIMES
    ),
    (
        "a sibling CloudTrail event with a member outside its form",
        in_turn(foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", event_member(False))),
    ),
    ("a CloudTrail reply that names a next page", next_page_named("lookup_events")),
    ("a lease version that answers NoSuchVersion", no_such_version(before_newest)),
    ("a lease version that answers an unknown error code", no_such_version(before_newest, RECEIVED_MARKER)),
    ("a lease version that is not JSON", bad_version),
    ("an unread sibling manifest of the first table", unread_other_manifest),
    ("an earlier publish_runs manifest that is not Avro", bad_ancestor_manifest),
    ("S3 refuses the HeadObject read of every other data file", other_head_refused),
    ("the interrupted run's row without its state at the Airflow API", api_row_without(X, "state")),
    ("the interrupted run's row naming a key twice", doubled_runs_row),
    ("an audit log row without its ID at the Airflow API", api_event_without_id),
)


def round_seventeen() -> Check:
    """The fifth review of design 4: each item is parsed by its consumer's parser (botocore's timestamp rules), and diagnostics name only known codes and
    categories. Each register reproduction runs through the path the register used, then the sweep of every fault beside every unread, malformed and
    NoSuchVersion sibling of every item kind: every case with an unread, malformed, missing or duplicate record expects unproven with its fault suspected
    (``SUSPECTED``, design 5)."""
    checks: Check = {}

    def case(finding: str, label: str, change: Callable[[Bench], object], word: str, check: str, *fragments: str, absent: str = "") -> None:
        result = tampered(change)
        ok = has(result, word, *fragments) and check_is(result, check, word) and (not absent or absent not in result.text)
        tie(finding, f"{label}: {word}", ok, checks)

    sdk = "r17_sdk_times"
    for text in REFUSED_TIMES:
        case(
            sdk,
            f"a wrong stop code, the sibling description's stoppedAt {text!r} through real botocore (the register's probe)",
            in_turn(wrong_code, through_sdk("ecs", "describe_tasks", raw_task(False, sibling_time(text)))),
            SUSPECTED,
            "tasks_marked",
            "not by this test's stop",
            "botocore parses",
        )
        case(
            sdk,
            f"the interrupted run's own stoppedAt {text!r} through real botocore: that description is unread",
            through_sdk("ecs", "describe_tasks", raw_task(True, sibling_time(text))),
            "unproven",
            "tasks_marked",
            "botocore parses",
        )
        case(
            sdk,
            f"an early own stop, a sibling event's EventTime {text!r} through real botocore (the register's probe)",
            in_turn(early_stop, foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", trail_sibling_time(text))),
            SUSPECTED,
            "stop_in_publish",
            "before its run took the publish lease",
            "botocore parses",
        )
    case(sdk, "every ECS and CloudTrail answer through real botocore, unchanged", all_through_sdk, "pass", "tasks_marked")
    case(
        sdk,
        "a sibling event's EventTime as ISO text that botocore reads, through real botocore",
        in_turn(foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", trail_sibling_time(None))),
        "pass",
        "stop_in_publish",
    )
    for service, call, arguments, body in (
        (
            "ecs",
            "describe_tasks",
            {"cluster": CLUSTER, "tasks": ["synthetic"]},
            {
                "tasks": [
                    {
                        "taskArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{'c' * 32}",
                        "lastStatus": "STOPPED",
                        "desiredStatus": "STOPPED",
                        "stoppedAt": "not-a-timestamp",
                    }
                ],
                "failures": [],
            },
        ),
        (
            "cloudtrail",
            "lookup_events",
            {"MaxResults": 1},
            {"Events": [{"EventId": "x", "EventName": "StopTask", "EventTime": "1e400", "CloudTrailEvent": "{}"}]},
        ),
    ):
        found = botocore_answer(service, call, arguments, json.dumps(body).encode())
        tie(sdk, f"a {service} {call} item with a time botocore refuses is marked, never raised for the answer: {found}", found == "parsed", checks)

    unread = "r17_unread_stop"
    case(
        unread,
        "a later stop of the run's task by another reason, CloudTrail's reply names a next page (the register's probe, A1)",
        later_foreign_stop,
        "unproven",
        "stop_in_publish",
        "name a next page",
    )
    case(
        unread,
        "a stop of the run's task that is not this test's, a complete window, no own stop",
        not_this_test,
        "fail",
        "stop_in_publish",
        "not this test's stop",
    )
    for label, sibling in (
        ("CloudTrail's reply names a next page", next_page_named("lookup_events")),
        ("a sibling event outside its form", in_turn(foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", event_member(False)))),
    ):
        case(
            unread,
            f"a stop of the run's task that is not this test's, no own stop, {label}: it may be the own earlier stop",
            in_turn(not_this_test, sibling),
            "unproven",
            "stop_in_publish",
        )

    for offset, word, fragment in ((-30.0, "unproven", "an answered task"), (30.0, SUSPECTED, "not this test's stop")):
        case(
            unread,
            f"a stop of the run's task that is not this test's, a contradicting record with the token {'before' if offset < 0 else 'after'} it",
            in_turn(own_stop_reworded, token_contradiction(offset)),
            word,
            "stop_in_publish",
            fragment,
        )

    step = "r17_step_take"
    for label, change in (
        ("the interrupted run's take answers NoSuchVersion (the register's probe)", no_such_version(lambda b: first_take(b, X))),
        ("the interrupted run's take is not JSON", unread_take_of_x),
    ):
        result = step_after(change)
        tie(step, f"check stop, {label}: unproven", result.word == "unproven", checks)
    control = step_after(lambda _b: None)
    tie(step, "check stop with every lease version read: holds", control.word == "holds", checks)

    counts = "r17_counts"
    case(counts, "counts above the totals, every manifest read (the register's control)", small_summary, "fail", "counts", "the summary counts")
    case(counts, "an unread sibling manifest alone: the counts need it", unread_other_manifest, "unproven", "counts", "manifests dim_a")
    for total, fragment in (("total-records", "rows and the manifests count"), ("total-data-files", "data files and the manifests list")):
        case(
            counts,
            f"only {total} below what the readable manifests count, an unread sibling manifest",
            in_turn(summary_totals(total), unread_other_manifest),
            SUSPECTED,
            "counts",
            fragment,
            "manifests dim_a",
        )
    case(
        counts,
        "counts above the totals, an unread sibling manifest (the register's probe)",
        in_turn(small_summary, unread_other_manifest),
        SUSPECTED,
        "counts",
        "the summary counts",
        "manifests dim_a",
    )

    codes = "r17_codes"
    case(
        codes,
        "a lease version read answers an unknown error code (the register's probe)",
        no_such_version(lambda b: first_take(b, X), RECEIVED_MARKER),
        "unproven",
        "lease_history",
        "another error code",
        absent=RECEIVED_MARKER,
    )
    case(
        codes,
        "a HeadObject read answers an unknown error code (the register's probe)",
        head_failure(RECEIVED_MARKER),
        "unproven",
        "files_present",
        absent=RECEIVED_MARKER,
    )
    case(codes, "a HeadObject read answers AccessDenied, a known code", head_failure("AccessDenied"), "unproven", "files_present", "AccessDenied")
    case(
        codes,
        "a stop code outside ECS's stop codes on the interrupted run's task: a malformed record, so suspected, never fail",
        described(lambda task, arn: task.update(stopCode=RECEIVED_MARKER) if task["taskArn"] == arn else None),
        SUSPECTED,
        "tasks_marked",
        "not by this test's stop",
        "no ECS stop code",
        absent=RECEIVED_MARKER,
    )
    case(
        codes,
        "the interrupted run's state outside Airflow's run states",
        run_row(X, lambda item: item.update(state="synthetic_secret_state")),
        "unproven",
        "runs_settled",
        absent="synthetic_secret_state",
    )

    upstream = "r17_upstream_rows"
    case(
        upstream,
        "a pause of the DAG in the test window at the Airflow API (the register's control)",
        paused_and_resumed,
        "fail",
        "no_pause",
        "was paused during the test",
    )
    case(
        upstream,
        "a pause of the DAG, the interrupted run's row without its state at the Airflow API (the register's probe)",
        in_turn(paused_and_resumed, api_row_without(X, "state")),
        SUSPECTED,
        "no_pause",
        "was paused during the test",
    )
    case(
        upstream,
        "a pause of the DAG, an audit log row without its ID at the Airflow API",
        in_turn(paused_and_resumed, api_event_without_id),
        SUSPECTED,
        "no_pause",
        "was paused during the test",
    )
    case(
        upstream,
        "the rerun's row without its state at the Airflow API: that row is unread",
        api_row_without(Y, "state"),
        "unproven",
        "runs_settled",
        "run listing",
    )

    sweep = "r17_sibling_sweep"
    for label, fault, check, fragment in SWEEP_FAILS:
        for sibling_label, beside in SWEEP_SIBLINGS:
            case(sweep, f"{label}, {sibling_label}", in_turn(fault, beside), SUSPECTED, check, fragment, absent=RECEIVED_MARKER)
    return checks


def api_paged(call: str, edit: Callable[[list[Any]], tuple[list[Any], int]]) -> Callable[[Bench], None]:
    """The Airflow API's own paged reader (``AirflowApi.pages``) over the stand-in's rows of ``call`` (``runs`` or ``events``), as ``edit`` changes them to
    the rows of every page and the total that the pages answer."""
    key = {"runs": "dag_runs", "events": "event_logs"}[call]

    def apply(bench: Bench) -> None:
        original = getattr(bench.api, call)

        def read(*arguments: Any, **window: Any) -> list[Any]:
            rows, total = edit(copy.deepcopy(original(*arguments, **window)))
            with mock.patch.object(AirflowApi, "request", side_effect=lambda *_a, **_k: {key: copy.deepcopy(rows), "total_entries": total}):
                found: list[Any] = getattr(AirflowApi(8080, "synthetic"), call)(*arguments, **window)
            return found

        setattr(bench.api, call, read)

    return apply


def audit_row(row: dict[str, Any]) -> Callable[[Bench], None]:
    """The Airflow API's audit log answers one more row, as given."""
    return lambda bench: chained_rows(bench, "events", lambda reply: [*reply, row])


def audit_twice(bench: Bench) -> None:
    """Two audit log rows that share one event_log_id with different content."""
    rows = [
        {"event_log_id": 9_998, "when": "2099-01-01T00:00:00Z", "event": "patch_dag", "dag_id": "synthetic_other_dag", "extra": extra} for extra in ("{}", None)
    ]
    chained_rows(bench, "events", lambda reply: [*reply, *rows])


def object_unread(key: Callable[[Bench], str]) -> Callable[[Bench], None]:
    """A GetObject read of the current object at ``key`` fails (a read of a named version still succeeds)."""

    def apply(bench: Bench) -> None:
        name = key(bench)
        bench.broken["get_object"] = lambda _a, k: k.get("Key") == name and "VersionId" not in k

    return apply


def object_body(key: Callable[[Bench], str], body: bytes) -> Callable[[Bench], None]:
    return lambda bench: bench.world.bucket.put(key(bench), body)


def object_doubled(key: Callable[[Bench], str]) -> Callable[[Bench], None]:
    return lambda bench: put_text(key(bench), doubled)(bench)


def object_gone(key: Callable[[Bench], str]) -> Callable[[Bench], None]:
    return lambda bench: bench.world.bucket.delete(key(bench))


def manifest_listed_twice(bench: Bench) -> None:
    """The second table's manifest list names its manifest twice."""
    listed, _ = manifest_keys(bench, TABLES[1])
    schema, rows = avro_file(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(listed, avro_bytes(schema, [*rows, rows[0]]))


def data_file_twice(bench: Bench) -> None:
    """The second table's manifest names its first live data file twice (two entries, the manifest list's length kept true)."""
    listed, manifest = manifest_keys(bench, TABLES[1])
    schema, rows = avro_file(bench.world.bucket.objects[manifest])
    body = avro_bytes(schema, [*rows, rows[0]])
    bench.world.bucket.set_fixture(manifest, body)
    entries = avro_records(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(listed, avro_bytes(LIST_SCHEMA, [entry | {"manifest_length": len(body)} for entry in entries]))


def head_unshaped(bench: Bench) -> None:
    """S3 answers the HeadObject read of the second table's data files without its size: an answer not of its form."""
    prefix = f"lakehouse/gold/{TABLES[1]}/data/"
    bench.tamper["head_object"] = lambda reply, keywords: (
        {k: v for k, v in reply.items() if k != "ContentLength"} if str(keywords.get("Key", "")).startswith(prefix) else reply
    )


def catalog_unread(bench: Bench) -> None:
    """The catalog's answer for the second table fails."""

    def load(name: str, answer: dict[str, Any]) -> dict[str, Any]:
        if name == TABLES[1]:
            raise RuntimeError("the catalog answer cannot be read")
        return answer

    bench.tamper["load"] = load


LEASE = pf.LEASE_KEY.format(namespace=DEPLOYMENT.namespace)
OTHER_OBJECT = "synthetic/unasked"  # an object of the fixture bucket that no read of the test asks for
# Design 5: every record kind the verdict needs, each read unread, malformed, duplicate and missing. (kind, variant, change); a variant a kind cannot have
# is named in SWEEP_ABSENT with the reason.
RECORD_VARIANTS: tuple[tuple[str, str, Callable[[Bench], object]], ...] = (
    ("run row", "unread", api_row_without(X, "state")),
    ("run row", "malformed", doubled_runs_row),
    ("run row", "duplicate", api_paged("runs", lambda rows: ([*rows, rows[0]], len(rows) + 1))),
    ("run row", "missing", api_paged("runs", lambda rows: (rows, len(rows) + 1))),
    ("audit log row", "unread", api_event_without_id),
    ("audit log row", "malformed", audit_row({"event_log_id": 9_997, "when": "2099-01-01T00:00:00Z", "dag_id": pf.DAG, "extra": '{"is_paused": true}'})),
    ("audit log row", "duplicate", audit_twice),
    ("audit log row", "missing", api_paged("events", lambda rows: (rows, len(rows) + 1))),
    ("ECS task", "unread", next_page_named("list_tasks", "STOPPED")),
    ("ECS task", "malformed", through_sdk("ecs", "describe_tasks", raw_task(False, unknown_member))),
    ("ECS task", "duplicate", described_twice(False)),
    ("ECS task", "missing", sibling_missing),
    ("CloudTrail event", "unread", next_page_named("lookup_events")),
    ("CloudTrail event", "malformed", in_turn(foreign_sibling_event, through_sdk("cloudtrail", "lookup_events", event_member(False)))),
    ("CloudTrail event", "duplicate", own_event_twice),
    ("CloudTrail event", "missing", own_stop_past_page),
    ("lease version", "unread", no_such_version(before_newest, "AccessDenied")),
    ("lease version", "malformed", bad_version),
    ("lease version", "duplicate", reuse_version_id(before_newest, lambda b: first_take(b, X))),
    ("lease version", "missing", no_such_version(before_newest)),
    ("lease object", "unread", object_unread(lambda _b: LEASE)),
    ("lease object", "malformed", object_body(lambda _b: LEASE, b"{")),
    ("lease object", "duplicate", object_doubled(lambda _b: LEASE)),
    ("lease object", "missing", object_gone(lambda _b: LEASE)),
    ("catalog answer", "unread", catalog_unread),
    ("catalog answer", "malformed", bad_catalog),
    ("metadata file", "unread", object_unread(lambda b: current_file(b, TABLES[1]))),
    ("metadata file", "malformed", bad_metadata),
    ("metadata file", "duplicate", object_doubled(lambda b: current_file(b, TABLES[1]))),
    ("metadata file", "missing", object_gone(lambda b: current_file(b, TABLES[1]))),
    ("manifest", "unread", object_unread(lambda b: manifest_keys(b, TABLES[1])[1])),
    ("manifest", "malformed", bad_manifest),
    ("manifest", "duplicate", manifest_listed_twice),
    ("manifest", "missing", object_gone(lambda b: manifest_keys(b, TABLES[1])[1])),
    ("data-file read", "unread", head_failure("AccessDenied")),
    ("data-file read", "malformed", head_unshaped),
    ("data-file read", "duplicate", data_file_twice),
    ("recovery record", "unread", object_unread(lambda _b: committed_key())),
    ("recovery record", "malformed", object_body(lambda _b: committed_key(), b"{")),
    ("recovery record", "duplicate", object_doubled(lambda _b: committed_key())),
    ("recovery record", "missing", object_gone(lambda _b: committed_key())),
    ("stored backup", "unread", object_unread(lambda _b: pf.BACKUP_KEY.format(run=Y))),
    ("stored backup", "malformed", object_body(lambda _b: pf.BACKUP_KEY.format(run=Y), b"{")),
    ("stored backup", "duplicate", object_doubled(lambda _b: pf.BACKUP_KEY.format(run=Y))),
    ("stored backup", "missing", object_gone(lambda _b: pf.BACKUP_KEY.format(run=Y))),
)
SWEEP_ABSENT = {
    ("catalog answer", "duplicate"): "the catalog port answers a parsed object, so no key can be named twice after it (its request decoder is catalog.py's)",
    ("catalog answer", "missing"): "a catalog that holds no such table answers an error, which is the unread variant",
    ("data-file read", "missing"): "an absent data file is the fault files_present judges from a whole HeadObject answer, not an unread record",
}


def late_stop(bench: Bench) -> None:
    """The test's stop, in CloudTrail and in ECS, 10 seconds after the rerun took the lease."""
    stamp = lease_rows(bench)[first_take(bench, Y)][1] + 10
    token_stop(bench, stop_at(stamp))
    bench.world.ecs.tasks[bench.world.jobs[X].arn]["stoppedAt"] = datetime.fromtimestamp(stamp, UTC)


unread_before_y = lease_version_at(lambda b: first_take(b, Y), "synthetic-unread-version", lambda _b: b"{")


def wrong_bucket_file_sibling(bench: Bench) -> None:
    """The first table's manifest list names one more manifest, readable Avro, whose data file is in another bucket."""
    listed, manifest = manifest_keys(bench)
    schema, rows = avro_file(bench.world.bucket.objects[listed])
    path = f"lakehouse/gold/{TABLES[0]}/metadata/synthetic-other-bucket-entry.avro"
    manifest_schema, items = avro_file(bench.world.bucket.objects[manifest])
    items[0]["data_file"]["file_path"] = "s3://another-synthetic-bucket/rows.parquet"
    body = avro_bytes(manifest_schema, items)
    bench.world.bucket.put(path, body)
    extra = {**rows[0], "manifest_path": f"s3://{BUCKET}/{path}", "manifest_length": len(body), "added_data_files_count": 0, "deleted_data_files_count": 0}
    bench.world.bucket.set_fixture(listed, avro_bytes(schema, [*rows, extra]))


def received_file_name(bench: Bench) -> None:
    """The first table's manifest names a data file, with a received name, that no object holds (the manifest list's length kept true)."""
    listed, manifest = manifest_keys(bench)
    schema, rows = avro_file(bench.world.bucket.objects[manifest])
    rows[0]["data_file"]["file_path"] = f"s3://{BUCKET}/lakehouse/gold/{TABLES[0]}/data/{RECEIVED_MARKER}.parquet"
    body = avro_bytes(schema, rows)
    bench.world.bucket.set_fixture(manifest, body)
    entries = avro_records(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(
        listed, avro_bytes(LIST_SCHEMA, [entry | {"manifest_length": len(body)} if entry["manifest_path"].endswith(manifest) else entry for entry in entries])
    )


def received_run_twice(bench: Bench) -> None:
    """The run listing's output names a run with a received ID twice."""

    def edit(done: CompletedProcess[str]) -> CompletedProcess[str]:
        value = json.loads(done.stdout)
        row = {**value["runs"][0], "run_id": "gold_5ec2e7ed"}
        value["runs"] += [row, row]
        return CompletedProcess(done.args, done.returncode, json.dumps(value), done.stderr)

    bench.tamper["airflow"] = edit


SUSPECT_LINE = re.compile(r"suspected ([a-z_]+): [0-9]+ faults that the records read whole show")


def suspect_lines_closed(result: Result) -> bool:
    """Every suspected line names a check and a count, nothing else, and the suspected counts name checks only."""
    lines = [line for line in result.doc.get("unproven", []) if line.startswith("suspected")]
    found = result.doc.get("suspected") or {}
    return all((match := SUSPECT_LINE.fullmatch(line)) is not None and match.group(1) in pf.CHECKS for line in lines) and all(
        name in pf.CHECKS and type(count) is int for name, count in found.items()
    )


def object_reply(wanted: Callable[[Bench, dict[str, Any]], bool], edit: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    """``edit`` applied to S3's answer to each GetObject read that ``wanted`` names, after the case's earlier change to that answer."""

    def apply(bench: Bench) -> None:
        earlier = bench.tamper.get("get_object")

        def modify(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            found = reply if earlier is None else earlier(reply, keywords)
            if wanted(bench, keywords):
                edit(found)
            return found

        bench.tamper["get_object"] = modify

    return apply


def x_take(bench: Bench, keywords: dict[str, Any]) -> bool:
    """The read of the lease version that the interrupted run's take wrote (a GetObject of a named version)."""
    return keywords.get("VersionId") == lease_rows(bench)[first_take(bench, X)][0]


def current_lease(_bench: Bench, keywords: dict[str, Any]) -> bool:
    return keywords.get("Key") == LEASE and "VersionId" not in keywords


def current_recovery(_bench: Bench, keywords: dict[str, Any]) -> bool:
    return keywords.get("Key") == committed_key() and "VersionId" not in keywords


def other_version(reply: dict[str, Any]) -> None:
    reply["VersionId"] = "synthetic-other-version"


def short_body(reply: dict[str, Any]) -> None:
    """A stream ten bytes shorter than the length that the answer declares (botocore's own StreamingBody)."""
    received = reply["Body"].read()
    reply["ContentLength"] = len(received) + 10
    reply["Body"] = StreamingBody(io.BytesIO(received), len(received) + 10)


def long_body(reply: dict[str, Any]) -> None:
    """A stream that holds more bytes than the length that the answer declares."""
    received = reply["Body"].read()
    reply["ContentLength"] = len(received) - 1
    reply["Body"] = io.BytesIO(received)


def version_page(change: Callable[[dict[str, Any]], object]) -> Callable[[Bench], None]:
    return lambda bench: lease_listing(bench, change)


def served(rows: list[Any], total: int) -> Callable[..., dict[str, Any]]:
    """The Airflow API's answer to the one page request: the rows up to the request's limit, and ``total``."""

    def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
        query = dict(part.split("=", 1) for part in path.partition("?")[2].split("&"))
        return {"event_logs": copy.deepcopy(rows[: int(query["limit"])]), "total_entries": total}

    return answer


def audit_filter(edit: Callable[[str, list[Any]], tuple[list[Any], int]]) -> Callable[[Bench], None]:
    """The Airflow API's own reader of each audit log filter, over the stand-in's rows as ``edit(filter, rows)`` changes them to the page's rows and the
    total that the page answers."""

    call = "events"

    def apply(bench: Bench) -> None:
        original = bench.api.events

        def read(pattern: str, **window: Any) -> list[Any]:
            rows, total = edit(pattern, copy.deepcopy(original(pattern, **window)))
            with mock.patch.object(AirflowApi, "request", side_effect=served(rows, total)):
                found: list[Any] = AirflowApi(8080, "synthetic").events(pattern, **window)
            return found

        setattr(bench.api, call, read)

    return apply


RESUME_ROW = {"event_log_id": 90_001, "when": "2099-01-01T00:00:00Z", "event": "patch_dag", "dag_id": pf.DAG, "extra": '{"is_paused": false}'}


def resume_twice(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    """The patch_dag filter answers one resume row twice, alike, and counts both."""
    found = [*rows, RESUME_ROW, RESUME_ROW] if pattern == "patch_dag" else rows
    return found, len(found)


def row_of_other_filter(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    """The cli_dag_pause filter answers a patch_dag row, an event it does not name."""
    found = [*rows, {**RESUME_ROW, "dag_id": "synthetic_other_dag"}] if pattern == "cli_dag_pause" else rows
    return found, len(found)


def later_filter_short(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    """The patch_dags filter counts one more row than its pages hold."""
    return rows, len(rows) + (pattern == "patch_dags")


def run_of_other_dag(bench: Bench) -> None:
    """The DAG run listing answers one more row, of another DAG."""
    chained_rows(bench, "runs", lambda rows: [*rows, {**rows[0], "dag_run_id": OTHER, "dag_id": "synthetic_other_dag"}])


def described_unasked(bench: Bench) -> None:
    """The reply that describes the interrupted run's task also describes a task that it was not asked for."""
    arn = bench.world.jobs[X].arn

    def edit(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        if arn in keywords["tasks"]:
            task = copy.deepcopy(next(task for task in reply["tasks"] if task["taskArn"] == arn))
            reply["tasks"].append({**task, "taskArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{'e' * 32}"})
        return reply

    chained(bench, "describe_tasks", edit)


def trail_event_before_window(bench: Bench) -> None:
    """CloudTrail answers one more StopTask event, of another task, from a day before the StartTime that the lookup asks for."""
    early = FakeTrail()
    task = answered(bench.world.ecs.tasks[bench.world.jobs[X].arn])
    arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{'d' * 32}"
    task.update(taskArn=arn, overrides={"containerOverrides": [{"name": "publish", "environment": [{"name": "RUN_ID", "value": OTHER}]}]})
    task.pop("startedBy")
    early.add(START - 86_400, OPERATOR, {"cluster": CLUSTER, "task": arn}, task=task)
    record = json.loads(early.events[0]["CloudTrailEvent"]) | {"eventID": "event-early"}
    event = early.events[0] | {"EventId": "event-early", "CloudTrailEvent": json.dumps(record)}
    chained(
        bench, "lookup_events", lambda reply, keywords: reply if keywords.get("NextToken") else {**reply, "Events": [*reply["Events"], copy.deepcopy(event)]}
    )


def dag_of_other_id(bench: Bench) -> None:
    """The Airflow API answers the read of the DAG's pause state with the record of another DAG."""
    chained(bench, "dag", lambda reply, _keywords: {**reply, "dag_id": "synthetic_other_dag"})


def catalog_of(table: str, answer_with: str) -> Callable[[Bench], None]:
    """The catalog answers the load of ``table`` with the answer of ``answer_with``."""

    def apply(bench: Bench) -> None:
        def load(name: str, answer: dict[str, Any]) -> dict[str, Any]:
            budget = pf.Budget.of(pf.Clock(time.monotonic), "a stand-in catalog load", 30.0)
            return copy.deepcopy(bench.world.load(DEPLOYMENT.namespace, answer_with, budget)) if name == table else answer

        bench.tamper["load"] = load

    return apply


def catalog_without_main(bench: Bench) -> None:
    """The catalog's answer for the first table holds no refs.main; the metadata file that it names keeps it."""

    def load(name: str, answer: dict[str, Any]) -> dict[str, Any]:
        if name == TABLES[0]:
            answer = copy.deepcopy(answer)
            answer["metadata"]["refs"].pop("main")
        return answer

    bench.tamper["load"] = load


def document_of_run(key: Callable[[Bench], str], run: str) -> Callable[[Bench], None]:
    """The document at ``key`` names ``run`` as its run, every other member kept."""
    return lambda bench: edit_object(bench, key(bench), lambda document: document.update(run_id=run))


def cut_after_header(index: int) -> Callable[[Bench], None]:
    """The first table's manifest list (0) or manifest (1) holds its Avro header and no block."""

    def apply(bench: Bench) -> None:
        key = manifest_keys(bench)[index]
        bench.world.bucket.set_fixture(key, fastavro_header_only(bench.world.bucket.objects[key]))

    return apply


# Design 5 round 2: every reply that the verifier reads, bound to its request and its declared length. (reply, variant, change, the step checks that read
# it and that the change applies to)
BOTH = ("start", "stop")
REPLY_VARIANTS: tuple[tuple[str, str, Callable[[Bench], object], tuple[str, ...]], ...] = (
    ("S3 object of a named version", "wrong identity", object_reply(x_take, other_version), BOTH),
    ("S3 object of a named version", "short read", object_reply(x_take, short_body), BOTH),
    ("S3 object of a named version", "long read", object_reply(x_take, long_body), BOTH),
    ("S3 current object", "short read", object_reply(current_lease, short_body), BOTH),
    ("S3 current object", "wrong identity", document_of_run(lambda _b: committed_key(), OTHER), ()),
    ("S3 current object", "long read", object_reply(current_recovery, long_body), ()),
    ("S3 version listing", "wrong identity", version_page(lambda page: page.update(Name="synthetic-other-bucket")), BOTH),
    ("S3 version listing", "short read", version_page(lambda page: page.update(IsTruncated=True)), BOTH),
    ("S3 version listing", "repeated row", reuse_version_id(before_newest, lambda b: first_take(b, X)), ("stop",)),
    ("Avro manifest list", "short read", cut_after_header(0), ()),
    ("Avro manifest list", "repeated row", manifest_listed_twice, ()),
    ("Avro manifest", "short read", cut_after_header(1), ()),
    ("Avro manifest", "repeated row", data_file_twice, ()),
    ("stored backup", "wrong identity", document_of_run(lambda _b: pf.BACKUP_KEY.format(run=Y), OTHER), ()),
    ("Airflow run listing", "wrong identity", run_of_other_dag, BOTH),
    ("Airflow DAG read", "wrong identity", dag_of_other_id, BOTH),
    ("Airflow run listing", "short read", api_paged("runs", lambda rows: (rows, len(rows) + 1)), BOTH),
    ("Airflow run listing", "repeated row", api_paged("runs", lambda rows: ([*rows, rows[0]], len(rows) + 1)), BOTH),
    ("Airflow audit filter", "wrong identity", audit_filter(row_of_other_filter), BOTH),
    ("Airflow audit filter", "short read", audit_filter(later_filter_short), BOTH),
    ("Airflow audit filter", "repeated row", audit_filter(resume_twice), BOTH),
    ("ECS description", "wrong identity", described_unasked, BOTH),
    ("ECS task listing", "short read", next_page_named("list_tasks", "STOPPED"), BOTH),
    ("ECS description", "repeated row", described_twice(True), BOTH),
    ("CloudTrail event", "wrong identity", trail_event_before_window, ()),
    ("CloudTrail event", "short read", next_page_named("lookup_events"), ()),
    ("CloudTrail event", "repeated row", own_event_twice, ()),
    ("catalog answer", "wrong identity", catalog_of(TABLES[1], TABLES[0]), BOTH),
    ("catalog answer", "short read", catalog_without_main, BOTH),
)
REPLY_ABSENT = {
    ("S3 object of a named version", "repeated row"): "one GetObject answer is one record: a key named twice in it is the duplicate variant of RECORD_VARIANTS",
    ("S3 current object", "repeated row"): "one GetObject answer is one record: a key named twice in it is the duplicate variant of RECORD_VARIANTS",
    ("S3 version listing", "long read"): "a version listing declares no length: its pages end where IsTruncated says (the short read)",
    (
        "Avro manifest list",
        "wrong identity",
    ): "a manifest list is read at the path that main's snapshot names: its entries are bound by path (the repeated row)",
    ("Avro manifest", "wrong identity"): "a manifest is read at the path and length that its list entry names: a cut or a longer file is the short read",
    ("stored backup", "short read"): "a stored backup is one GetObject answer: its length is bound by the S3 current object reads",
    ("stored backup", "repeated row"): "a key named twice in the stored backup is the duplicate variant of RECORD_VARIANTS",
    (
        "ECS description",
        "short read",
    ): "a DescribeTasks answer declares no length: a listed task it does not describe is the missing variant of RECORD_VARIANTS",
    ("ECS task listing", "wrong identity"): "a ListTasks answer echoes no request member: its ARNs are bound by the DescribeTasks answer (wrong identity)",
    ("ECS task listing", "repeated row"): "a task ARN listed twice is the duplicate variant of RECORD_VARIANTS",
    (
        "Airflow DAG read",
        "short read",
    ): "a DAG read is one object that declares no length: a missing pause state is an unread pause state already (pause_state)",
    ("Airflow DAG read", "repeated row"): "a DAG read is one object: no row can repeat in it",
    ("catalog answer", "repeated row"): "the catalog port answers one parsed object: no row can repeat after it (its raw decoder refuses a key named twice)",
}


RECEIVED_TABLE = "synthetic_received_marker"  # a received recovery-table key that no diagnostic may print


def unknown_recovery_table(bench: Bench) -> None:
    """The rerun's recovery record names one more table, a copy of a valid entry under a received key."""
    edit_object(bench, committed_key(), lambda document: document["tables"].update({RECEIVED_TABLE: copy.deepcopy(document["tables"][TABLES[0]])}))


def unknown_recovery_table_unreadable(bench: Bench) -> None:
    """The rerun's recovery record names one more table under a received key, whose entry names a metadata file that no object holds."""
    missing = f"s3://{BUCKET}/lakehouse/gold/{TABLES[0]}/metadata/synthetic-missing.metadata.json"

    def add(document: dict[str, Any]) -> None:
        document["tables"][RECEIVED_TABLE] = copy.deepcopy(document["tables"][TABLES[0]]) | {"metadata_file": missing}

    edit_object(bench, committed_key(), add)


def list_lengths_off(bench: Bench) -> None:
    """The first table's manifest list declares each manifest one byte longer than it is: no manifest of it is read whole."""
    listed, _ = manifest_keys(bench)
    records = avro_records(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(listed, avro_bytes(LIST_SCHEMA, [record | {"manifest_length": record["manifest_length"] + 1} for record in records]))


def list_without_added_count(bench: Bench) -> None:
    """The first table's manifest list is written without the added file count (a manifest that main added records none)."""
    listed, _ = manifest_keys(bench)
    schema, rows = avro_file(bench.world.bucket.objects[listed])
    schema["fields"] = [item for item in schema["fields"] if item["name"] != "added_data_files_count"]
    bench.world.bucket.set_fixture(listed, avro_bytes(schema, [{key: value for key, value in row.items() if key != "added_data_files_count"} for row in rows]))


def summary_without_totals(bench: Bench) -> None:
    """The first table's main holds no total-data-files and no total-records in its summary, in the metadata file and in the catalog's copy."""
    key = current_file(bench, TABLES[0])
    document = json.loads(bench.world.bucket.objects[key])
    main = next(item for item in document["snapshots"] if item["snapshot-id"] == document["current-snapshot-id"])
    for name in ("total-data-files", "total-records"):
        main["summary"].pop(name)
    bench.world.bucket.set_fixture(key, document)
    bench.world.tables[TABLES[0]].catalog_copy = document


def manifest_file_gone(bench: Bench) -> None:
    """The first live data file of the first table's main manifest is deleted."""
    _, manifest = manifest_keys(bench)
    rows = avro_records(bench.world.bucket.objects[manifest])
    bench.world.bucket.delete(rows[0]["data_file"]["file_path"].removeprefix(f"s3://{BUCKET}/"))


def single_resume(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    found = [*rows, RESUME_ROW] if pattern == "patch_dag" else rows
    return found, len(found)


def plural_row_before_window(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    """One patch_dags row before the baseline's stamp and after the Airflow window's start (the server's first reply, a second before the baseline here),
    which both the patch_dag and the patch_dags filters hold (a filter matches a part of a name). It is in the test window, so its effect is not shown."""
    when = datetime.fromtimestamp(START - 0.5, UTC).strftime("%Y-%m-%dT%H:%M:%S.500000Z")
    row = {"event_log_id": 90_002, "when": when, "event": "patch_dags", "dag_id": "synthetic_other_dag", "extra": None}
    found = [*rows, row] if pattern in ("patch_dag", "patch_dags") else rows
    return found, len(found)


def malformed_resume(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
    found = [*rows, {**RESUME_ROW, "extra": "{"}] if pattern == "patch_dag" else rows
    return found, len(found)


def without_rerun(rows: list[dict[str, Any]]) -> None:
    rows[:] = [row for row in rows if row["dag_run_id"] != Y]


def round_one_register() -> Check:
    """The probes of the round-1 review of design 5, each with its design-5 expectation."""
    checks: Check = {}
    finding = "d5r2_register"
    conf_unread = api_row_without(Y, "conf")
    for label, change, word, check, hidden in (
        ("one resume row (control)", audit_filter(single_resume), "pass", "no_pause", ""),
        (
            "a patch_dags row inside the Airflow window, before the baseline's stamp, that two filters hold alike",
            audit_filter(plural_row_before_window),
            "unproven",
            "no_pause",
            "",
        ),
        ("an audit row whose extra is not JSON", audit_filter(malformed_resume), "unproven", "no_pause", ""),
        ("an audit row whose extra is not JSON, a foreign run", in_turn(audit_filter(malformed_resume), extra_run), SUSPECTED, "runs_settled", ""),
        ("the rerun listed without its conf", conf_unread, "unproven", "runs_settled", ""),
        ("the rerun listed without its conf, a foreign run", in_turn(conf_unread, extra_run), SUSPECTED, "runs_settled", ""),
        ("the settled rerun absent from a whole listing (control)", api_runs(without_rerun), "fail", "runs_settled", ""),
        ("an intact pause and resume (control)", paused_and_resumed, "fail", "no_pause", ""),
        ("an intact pause and resume, a later audit filter short", in_turn(paused_and_resumed, audit_filter(later_filter_short)), SUSPECTED, "no_pause", ""),
        ("an unknown recovery table key, every record read", unknown_recovery_table, "fail", "recovery", RECEIVED_TABLE),
        ("an unknown recovery table key, the rerun's conf unread", in_turn(unknown_recovery_table, conf_unread), SUSPECTED, "recovery", RECEIVED_TABLE),
        ("an unknown recovery table key, a lease version unread", in_turn(unknown_recovery_table, bad_version), SUSPECTED, "recovery", RECEIVED_TABLE),
        ("an unknown recovery table key whose metadata file no object holds", unknown_recovery_table_unreadable, "fail", "recovery", RECEIVED_TABLE),
    ):
        result = tampered(change)
        ok = has(result, word) and (word == "unproven" or check_is(result, check, word)) and not (hidden and hidden in result.text)
        tie(finding, f"{label}: {word}", ok and suspect_lines_closed(result) and (word == "pass" or not (word != "fail" and result.doc.get("fails"))), checks)
    result = tampered(in_turn(list_lengths_off, manifest_file_gone))
    ok = result.word == "unproven" and not result.doc.get("fails") and "files_present" not in (result.doc.get("suspected") or {})
    tie(finding, "a data file missing from a manifest not read whole (another length than its list declares): unproven, never suspected", ok, checks)
    result = tampered(in_turn(list_without_added_count, extra_run))
    ok = has(result, SUSPECTED) and check_is(result, "runs_settled", SUSPECTED) and "records no file count" in result.reasons
    tie(finding, "a manifest that main added without its file count, a foreign run: unproven, runs_settled suspected, never fail", ok, checks)
    result = tampered(in_turn(summary_without_totals, extra_run))
    ok = has(result, SUSPECTED) and check_is(result, "runs_settled", SUSPECTED) and "the summary of main has no total" in result.reasons
    tie(finding, "main's summary without its totals, a foreign run: unproven, runs_settled suspected, never fail", ok, checks)
    return checks


def step_check(step: str, change: Callable[[Bench], object]) -> Result:
    """The operator's steps up to ``step``, then ``change``, then that step's check again."""
    bench = Bench()
    walk(bench, until=step)
    change(bench)
    return bench.check(step)


def reply_sweep() -> Check:
    """Design 5 round 2: each reply the verifier reads is bound to its request (version ID, bucket, key, run, DAG, filter, page, StartTime, table) and to
    its declared length; a reply of another identity, a short or long read or a repeated row is an unread or duplicate record. On a passing and on a failing
    run the verdict is unproven, with the faults that the readable records show suspected; each step check that reads the reply is unproven on the same
    read, never unexpected, with its faults counted."""
    checks: Check = {}
    finding = "d5r2_bound_replies"
    tie(
        finding,
        "the run listing's reader takes exactly the unread reasons that its producer names",
        tuple(trigger_dag.unread_reasons()) == pf.LISTING_UNREAD,
        checks,
    )
    for reply in sorted({name for name, _, _, _ in REPLY_VARIANTS}):
        listed = {variant for named, variant, _, _ in REPLY_VARIANTS if named == reply} | {variant for named, variant in REPLY_ABSENT if named == reply}
        tie(
            finding,
            f"{reply}: a wrong identity, a short read and a repeated row are each swept or named absent",
            {"wrong identity", "short read", "repeated row"} <= listed,
            checks,
        )
    for reply, variant, change, steps in REPLY_VARIANTS:
        result = tampered(change)
        ok = result.word == "unproven" and not result.doc.get("fails") and RECEIVED_MARKER not in result.text
        tie(finding, f"{reply}, {variant}, on an otherwise passing run: unproven, never pass or fail", ok, checks)
        fault, check = (foreign_take, "lease_history") if reply.startswith("Airflow") else (extra_run, "runs_settled")
        result = tampered(in_turn(fault, change))
        ok = has(result, SUSPECTED) and check_is(result, check, SUSPECTED) and suspect_lines_closed(result)
        tie(finding, f"{reply}, {variant}, on an otherwise failing run ({check}): unproven, {check} suspected", ok, checks)
        for step in steps:
            result = step_check(step, in_turn(extra_run, change))
            ok = result.word == "unproven" and (result.doc.get("suspected") or {}).get("unexpected", 0) >= 1
            tie(finding, f"{reply}, {variant}, check {step} beside a foreign run: unproven, never unexpected, its faults counted", ok, checks)
    return checks | round_one_register() | crashed_rule()


def crashed_rule() -> Check:
    """A rule that raises leaves its check unjudged: a gap of the verdict, so a fault beside it on an otherwise complete read is only suspected."""

    def crash(scene: pf.Scene, judge: pf.Judge) -> None:
        raise RuntimeError("a rule bug")

    checks: Check = {}
    bench = Bench()
    walk(bench, until="rerun")
    extra_run(bench)
    with mock.patch.dict(pf.RULES, {"counts": crash}):
        result = bench.verdict()
    ok = has(result, SUSPECTED) and check_is(result, "runs_settled", SUSPECTED) and "rule counts: RuntimeError" in result.reasons
    tie("d5r2_bound_replies", "a rule that raises beside a foreign run on an otherwise complete read: unproven, runs_settled suspected, never fail", ok, checks)
    return checks


def elsewhere(bench: Bench, key: str) -> str:
    """A copy of the object at ``key`` under the same table path of the fixture namespace (gold_e2e): its location, as an s3 URL."""
    moved = key.replace("lakehouse/gold/", "lakehouse/gold_e2e/", 1)
    bench.world.bucket.put(moved, bench.world.bucket.objects[key])
    return f"s3://{BUCKET}/{moved}"


def in_other_namespace(text: str) -> str:
    return text.replace("/gold/", "/gold_e2e/", 1)


def catalog_edit(change: Callable[[Bench, dict[str, Any]], object]) -> Callable[[Bench], None]:
    """``change`` applied to a copy of the catalog's answer for the first table."""

    def apply(bench: Bench) -> None:
        def load(name: str, answer: dict[str, Any]) -> dict[str, Any]:
            if name != TABLES[0]:
                return answer
            found = copy.deepcopy(answer)
            change(bench, found)
            return found

        bench.tamper["load"] = load

    return apply


def other_namespace_answer(_bench: Bench, answer: dict[str, Any]) -> None:
    """The catalog answers the first table with its table and metadata locations in the fixture namespace (gold_e2e), the same table name."""
    answer["metadata-location"] = in_other_namespace(answer["metadata-location"])
    answer["metadata"]["location"] = in_other_namespace(answer["metadata"]["location"])


def metadata_elsewhere(bench: Bench, answer: dict[str, Any]) -> None:
    """The catalog names a copy of the first table's metadata file in the fixture namespace; the table location stays the requested one."""
    answer["metadata-location"] = elsewhere(bench, current_file(bench))


def file_location_elsewhere(bench: Bench) -> None:
    """The first table's metadata file names its table location in the fixture namespace (the catalog's copy keeps the requested one)."""
    edit_object(bench, current_file(bench), lambda document: document.update(location=in_other_namespace(document["location"])))


def recovery_file_elsewhere(bench: Bench) -> None:
    """The recovery record names, for the first table, a copy of its metadata file in the fixture namespace."""

    def change(document: dict[str, Any]) -> None:
        entry = document["tables"][TABLES[0]]
        entry["metadata_file"] = elsewhere(bench, entry["metadata_file"].removeprefix(f"s3://{BUCKET}/"))

    edit_object(bench, committed_key(), change)


def metadata_log_elsewhere(bench: Bench) -> None:
    """The first table's metadata file names a copy of its previous metadata file in the fixture namespace in metadata-log."""
    key = current_file(bench)
    document = json.loads(bench.world.bucket.objects[key])
    last = document["metadata-log"][-1]
    last["metadata-file"] = elsewhere(bench, last["metadata-file"].removeprefix(f"s3://{BUCKET}/"))
    bench.world.bucket.set_fixture(key, document)
    bench.world.tables[TABLES[0]].catalog_copy = document


def manifest_list_elsewhere(bench: Bench) -> None:
    """Main of the first table names a copy of its manifest list in the fixture namespace, in the metadata file and in the catalog's copy."""
    key = current_file(bench)
    document = json.loads(bench.world.bucket.objects[key])
    main = next(item for item in document["snapshots"] if item["snapshot-id"] == document["current-snapshot-id"])
    main["manifest-list"] = elsewhere(bench, main["manifest-list"].removeprefix(f"s3://{BUCKET}/"))
    bench.world.bucket.set_fixture(key, document)
    bench.world.tables[TABLES[0]].catalog_copy = document


def manifest_elsewhere(bench: Bench) -> None:
    """The first table's manifest list names a copy of its manifest in the fixture namespace (same length)."""
    listed, manifest = manifest_keys(bench)
    moved = elsewhere(bench, manifest)
    entries = avro_records(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(
        listed, avro_bytes(LIST_SCHEMA, [entry | {"manifest_path": moved} if entry["manifest_path"].endswith(manifest) else entry for entry in entries])
    )


def data_file_elsewhere(bench: Bench) -> None:
    """The first table's manifest names a copy of a live data file in the fixture namespace (the manifest list's length kept true)."""
    listed, manifest = manifest_keys(bench)
    schema, rows = avro_file(bench.world.bucket.objects[manifest])
    rows[0]["data_file"]["file_path"] = elsewhere(bench, rows[0]["data_file"]["file_path"].removeprefix(f"s3://{BUCKET}/"))
    body = avro_bytes(schema, rows)
    bench.world.bucket.set_fixture(manifest, body)
    entries = avro_records(bench.world.bucket.objects[listed])
    bench.world.bucket.set_fixture(
        listed, avro_bytes(LIST_SCHEMA, [entry | {"manifest_length": len(body)} if entry["manifest_path"].endswith(manifest) else entry for entry in entries])
    )


def task_of_run_x(change: Callable[[dict[str, Any]], object], run: str = X) -> Callable[[Bench], None]:
    """``change`` applied to every description of the task of ``run`` (the interrupted run's by default)."""

    def apply(bench: Bench) -> None:
        arn = bench.world.jobs[run].arn

        def edit(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            for task in reply["tasks"]:
                if task["taskArn"] == arn:
                    change(task)
            return reply

        chained(bench, "describe_tasks", edit)

    return apply


def twin_listed(rename: Callable[[str], str], run: str = X) -> Callable[[Bench], None]:
    """The listing that names the task of ``run`` (the interrupted run's by default) also names ``rename`` of its ARN, and the describe call describes
    that ARN as asked (a copy of the task's own description under the other ARN)."""

    def apply(bench: Bench) -> None:
        arn = bench.world.jobs[run].arn
        other = rename(arn)

        def listed(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
            return {**reply, "taskArns": [*reply["taskArns"], other]} if arn in reply["taskArns"] else reply

        def described(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
            if other not in keywords["tasks"]:
                return reply
            twin = copy.deepcopy(next(task for task in reply["tasks"] if task["taskArn"] == arn))
            failures = [item for item in reply.get("failures", []) if item.get("arn") != other]
            return {**reply, "tasks": [*reply["tasks"], {**twin, "taskArn": other}], "failures": failures}

        chained(bench, "list_tasks", listed)
        chained(bench, "describe_tasks", described)

    return apply


def described_in_other_cluster(bench: Bench) -> None:
    """The listing that names the interrupted run's task also names a task ARN of another cluster, and the describe call describes it as asked."""
    twin_listed(lambda arn: arn.replace(f"task/{CLUSTER}/", "task/synthetic_other_cluster/"))(bench)


ARN_PARTS = {"partition": 1, "service": 2, "region": 3, "account": 4}  # the colon-separated parts of an ARN before its resource
ELSEWHERE = {"partition": "aws-cn", "service": "batch", "region": "other-region", "account": FOREIGN_ACCOUNT}


def arn_with(arn: str, part: str) -> str:
    """``arn`` with one part (``ARN_PARTS``) replaced by another value (``ELSEWHERE``), every other part and the resource kept."""
    pieces = arn.split(":", 5)
    pieces[ARN_PARTS[part]] = ELSEWHERE[part]
    return ":".join(pieces)


def arn_elsewhere(member: str, part: str, run: str = X) -> Callable[[Bench], None]:
    """A description of the task of ``run`` whose ``member`` ARN differs from the one asked for in ``part`` alone: a twin task ARN that the listing
    names and the describe call describes, or the task's own cluster or task-definition ARN (the cluster ARN written whole when the stand-in leaves it
    out)."""
    if member == "taskArn":
        return twin_listed(lambda arn: arn_with(arn, part), run)
    whole = {"clusterArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"}
    return task_of_run_x(lambda task: task.update({member: arn_with(task.get(member) or whole[member], part)}), run)


ARN_MEMBERS = ("taskArn", "clusterArn", "taskDefinitionArn")


def http_headers() -> email.message.Message:
    """The headers of an Airflow reply: the one Date header that uvicorn sends."""
    headers = email.message.Message()
    headers["Date"] = "Wed, 09 Dec 2026 10:00:00 GMT"
    return headers


def http_answer(raw: bytes) -> SimpleNamespace:
    """An HTTP connection whose one answer is status 200 with the body ``raw``."""
    return SimpleNamespace(
        connect=lambda: None,
        request=lambda *_a, **_k: None,
        close=lambda: None,
        sock=None,
        getresponse=lambda: SimpleNamespace(status=200, read=lambda: raw, headers=http_headers()),
    )


def dag_answer(raw: bytes, audits: list[str]) -> Callable[[Bench], None]:
    """The DAG read answers HTTP 200 with the body ``raw`` through the real API client; each audit log filter read is added to ``audits``."""

    def apply(bench: Bench) -> None:
        original = bench.api.events

        def events(pattern: str, **window: Any) -> list[dict[str, Any]]:
            audits.append(pattern)
            return list(original(pattern, **window))

        def dag(dag_id: str) -> dict[str, Any] | None:
            with mock.patch.object(airflow_api.http.client, "HTTPConnection", return_value=http_answer(raw)):
                return AirflowApi(8080, "synthetic").dag(dag_id)

        for name, read in (("dag", dag), ("events", events)):
            setattr(bench.api, name, read)

    return apply


DAG_BODIES = {  # an HTTP 200 answer of the DAG read that is no DAG record
    "truncated JSON": b"{",
    "a JSON array": b"[]",
    "a JSON string": b'"synthetic"',
    "a JSON number": b"7",
    "JSON true": b"true",
    "bytes that are not UTF-8": b"\xff\xfe",
    "arrays nested deeper than the decoder reads": b"[" * 200_000,
}


def foreign_takes(count: int) -> Callable[[Bench], None]:
    """``count`` held lease versions of a run that is not the test's, after the plan and before the interrupted run's first take (a millisecond apart, so
    every one of them is newer than the baseline's version)."""

    def apply(bench: Bench) -> None:
        rows, at = lease_rows(bench), first_take(bench, X)
        foreign = dict(json.loads(rows[at][2] or b"{}"), run_id=OTHER, token="4" * 32)
        for number in range(count):
            rows.insert(at, (f"synthetic-foreign-take-{number}", rows[at][1] - 0.001, json.dumps(foreign).encode()))

    return apply


def stream_longer(reply: dict[str, Any]) -> None:
    """A stream one byte longer than the length that the answer declares, the declared length kept (so it still agrees with the listed size)."""
    received = reply["Body"].read()
    reply["Body"] = io.BytesIO(received + b" ")


def table_location_elsewhere(_bench: Bench, answer: dict[str, Any]) -> None:
    """The catalog answers the first table with its table location in the fixture namespace; the metadata location stays the requested table's."""
    answer["metadata"]["location"] = in_other_namespace(answer["metadata"]["location"])


def without_base_version(bench: Bench) -> None:
    """A whole version listing of the lease that leaves out the baseline's lease version (every other row kept)."""
    base = json.loads(bench.baseline.read_text())["lease_version"]
    lease_listing(bench, lambda page: page.update(Versions=[row for row in page.get("Versions", []) if row["VersionId"] != base]))


def size_off(page: dict[str, Any]) -> None:
    """The newest listed lease version's size is one byte more than the object holds."""
    page["Versions"][0]["Size"] += 1


def unrelated_audit_row(name: str, event: str = "synthetic_unrelated_event") -> Callable[[Bench], None]:
    """The audit log filter ``name`` answers one more row, of ``event``, in the test window."""

    def edit(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
        found = [*rows, {**RESUME_ROW, "event_log_id": 90_100, "event": event}] if pattern == name else rows
        return found, len(found)

    return audit_filter(edit)


def foreign_run_row(rows: list[Any]) -> list[Any]:
    return [*rows, {**rows[0], "dag_run_id": OTHER, "note": None, "conf": None}]


# Design 5 round 3: one case per member of each reply's binding table (pf.BINDINGS, trigger_dag.BINDINGS): (reply, member, a disagreeing value, the step
# checks that read the reply). The list is written by hand, never derived from the tables, so a member dropped from a table leaves its case failing.
BINDING_CASES: tuple[tuple[str, str, Callable[[Bench], object], tuple[str, ...]], ...] = (
    ("version page", "Name", version_page(lambda page: page.update(Name="synthetic-other-bucket")), BOTH),
    ("version page", "Prefix", version_page(lambda page: page.update(Prefix=LEASE + ".synthetic")), BOTH),
    ("version page", "KeyMarker", version_page(lambda page: page.update(KeyMarker=OTHER_OBJECT)), BOTH),
    ("version page", "VersionIdMarker", version_page(lambda page: page.update(VersionIdMarker="synthetic-unasked")), BOTH),
    ("version page", "MaxKeys", version_page(lambda page: page.update(MaxKeys=999)), BOTH),
    ("version page", "EncodingType", version_page(lambda page: page.pop("EncodingType", None)), BOTH),
    ("version page", "EncodingType", version_page(lambda page: page.update(EncodingType="synthetic")), BOTH),
    ("version page", "Delimiter", version_page(lambda page: page.update(Delimiter="/")), BOTH),
    ("version page", "CommonPrefixes", version_page(lambda page: page.update(CommonPrefixes=[{"Prefix": LEASE + "/"}])), BOTH),
    ("version page", "RequestCharged", version_page(lambda page: page.update(RequestCharged="requester")), BOTH),
    ("version page", "NextKeyMarker", version_page(lambda page: page.update(NextKeyMarker=LEASE)), BOTH),
    ("version page", "NextVersionIdMarker", version_page(lambda page: page.update(NextVersionIdMarker="synthetic-version")), BOTH),
    ("version row", "Key", version_page(lambda page: page["Versions"].append({**page["Versions"][0], "Key": OTHER_OBJECT, "VersionId": "s-x"})), BOTH),
    ("object", "ContentLength", object_reply(current_recovery, long_body), ()),
    ("named version", "VersionId", object_reply(x_take, other_version), BOTH),
    ("named version", "ContentLength", object_reply(x_take, long_body), BOTH),
    ("named version", "ContentLength", object_reply(x_take, stream_longer), BOTH),
    ("lease version", "ContentLength", version_page(size_off), BOTH),
    ("lease version", "ContentLength", version_page(lambda page: page["Versions"][0].pop("Size")), BOTH),
    ("current lease", "VersionId", object_reply(current_lease, other_version), BOTH),
    ("current lease", "VersionId", object_reply(current_lease, lambda reply: reply.pop("VersionId")), BOTH),
    ("catalog answer", "metadata.location", catalog_edit(other_namespace_answer), BOTH),
    ("catalog answer", "metadata.location", catalog_of(TABLES[1], TABLES[0]), BOTH),
    ("catalog answer", "metadata.location", catalog_edit(table_location_elsewhere), BOTH),
    ("catalog answer", "metadata-location", catalog_edit(metadata_elsewhere), BOTH),
    ("metadata file", "location", file_location_elsewhere, ()),
    ("recovery entry", "metadata_file", recovery_file_elsewhere, ()),
    ("metadata log", "metadata-file", metadata_log_elsewhere, ()),
    ("manifest list", "manifest-list", manifest_list_elsewhere, ()),
    ("manifest entry", "manifest_path", manifest_elsewhere, ()),
    ("data file", "file_path", data_file_elsewhere, ()),
    ("recovery record", "run_id", document_of_run(lambda _b: committed_key(), OTHER), ()),
    ("stored backup", "run_id", document_of_run(lambda _b: pf.BACKUP_KEY.format(run=Y), OTHER), ()),
    ("task description", "taskArn", described_unasked, BOTH),
    ("task description", "taskArn", described_in_other_cluster, BOTH),
    ("task description", "clusterArn", task_of_run_x(lambda task: task.update(clusterArn=f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/synthetic_other")), BOTH),
    (
        "task description",
        "taskDefinitionArn",
        task_of_run_x(lambda task: task.update(taskDefinitionArn=task["taskDefinitionArn"].replace(FAMILY, "x_other"))),
        BOTH,
    ),
    *(("task description", member, arn_elsewhere(member, part), BOTH) for member in ARN_MEMBERS for part in ARN_PARTS),
    ("trail event", "EventTime", trail_event_before_window, ()),
    ("DAG record", "dag_id", dag_of_other_id, BOTH),
    ("DAG run row", "dag_id", run_of_other_dag, BOTH),
    *(("audit row", "event", unrelated_audit_row(name), BOTH) for name in pf.PAUSE_EVENTS),
)
AIRFLOW_REPLIES = frozenset({"DAG record", "DAG run row", "audit row"})


def lease_pages(
    first: Callable[[Bench, Rows], Rows], marker: Callable[[Rows], dict[str, str]], second: Callable[[Bench, Rows, Rows], Rows]
) -> Callable[[Bench], None]:
    """The version listing under the lease key in two pages over the stand-in's whole listing ``rows`` (versions only, in S3's order): page 1 holds
    ``first(rows)`` and names ``marker(page 1)`` as its next markers; page 2, asked with any markers (echoed), holds ``second(rows, page 1)``."""

    def apply(bench: Bench) -> None:
        original = bench.world.bucket.list_object_versions

        def pages(**asked: Any) -> dict[str, Any]:
            whole = original(Bucket=asked["Bucket"], Prefix=asked["Prefix"])
            if asked["Prefix"] != LEASE:
                return whole
            if whole.get("DeleteMarkers"):
                raise RuntimeError("the fixture splits a listing of versions only")
            rows = whole["Versions"]
            if "KeyMarker" not in asked:
                head = first(bench, rows)
                return dict(whole, Versions=head, IsTruncated=True, **marker(head))
            later = second(bench, rows, first(bench, rows))
            return dict(whole, Versions=later, KeyMarker=asked["KeyMarker"], VersionIdMarker=asked["VersionIdMarker"])

        vars(bench.world.bucket)["list_object_versions"] = pages  # the stand-in's own listing answers the whole listing that the pages split

    return apply


def last_row(page: Rows) -> dict[str, str]:
    """The next markers that S3 names: the key and version ID of the page's last row."""
    return {"NextKeyMarker": page[-1]["Key"], "NextVersionIdMarker": page[-1]["VersionId"]}


def airflow_split(call: str, extra: Callable[[list[Any]], list[Any]] = lambda rows: rows) -> Callable[[Bench], None]:
    """The Airflow API's own reader of ``call`` (``runs``, or ``events`` for the patch_dag filter) over the rows ``extra`` makes, served by offset and limit:
    the limit is one row fewer than the rows, so the first reply names a total past its rows (a next page) and a second request would read the last row."""
    key = {"runs": "dag_runs", "events": "event_logs"}[call]

    def apply(bench: Bench) -> None:
        original = getattr(bench.api, call)

        def read(*arguments: Any, **window: Any) -> list[Any]:
            if call == "events" and arguments[0] != "patch_dag":
                return list(original(*arguments, **window))
            rows = extra(copy.deepcopy(original(*arguments, **window)))
            if len(rows) < 2:
                raise AssertionError("the fixture splits a listing of two rows or more")

            def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
                query = dict(part.split("=", 1) for part in path.partition("?")[2].split("&"))
                start, size = int(query.get("offset", "0")), int(query["limit"])
                return {key: copy.deepcopy(rows[start : start + size]), "total_entries": len(rows)}

            with mock.patch.object(airflow_api, "PAGE_SIZE", len(rows) - 1), mock.patch.object(AirflowApi, "request", side_effect=answer):
                found: list[Any] = getattr(AirflowApi(8080, "synthetic"), call)(*arguments, **window)
            return found

        setattr(bench.api, call, read)

    return apply


def run_past_page(rows: list[Any]) -> list[Any]:
    """``rows`` and one more run row after them, which the split puts on the next page (never read)."""
    return [*rows, {**rows[0], "dag_run_id": "synthetic_unread_run"}]


OBSERVERS = [{**RESUME_ROW, "event_log_id": 99_130 + number, "event": "patch_dag_observer"} for number in range(2)]  # rows of no pause event
# A reply that names a next page beside a readable fault, for every pager: (pager, the reply alone, the fault on its page with that reply, the check of that
# fault, the step checks that read the pager). The next page is never read.
NEXT_PAGES: tuple[tuple[str, Callable[[Bench], object], Callable[[Bench], object], str, tuple[str, ...]], ...] = (
    (
        "S3 version listing",
        lease_pages(lambda b, rows: rows[: base_at(b, rows)], last_row, lambda _b, rows, page: rows[len(page) :]),
        in_turn(foreign_take, lease_pages(lambda b, rows: rows[: base_at(b, rows)], last_row, lambda _b, rows, page: rows[len(page) :])),
        "lease_history",
        ("stop",),
    ),
    (
        "Airflow run listing",
        airflow_split("runs", run_past_page),
        airflow_split("runs", lambda rows: run_past_page(foreign_run_row(rows))),
        "runs_settled",
        BOTH,
    ),
    (
        "Airflow audit log",
        airflow_split("events", lambda _rows: [RESUME_ROW, *OBSERVERS]),
        in_turn(paused_and_resumed, airflow_split("events", lambda rows: [*(row for row in rows if '"is_paused": true' in row["extra"]), *OBSERVERS])),
        "no_pause",
        BOTH,
    ),
    ("ECS task listing", next_page_named("list_tasks", "STOPPED"), in_turn(wrong_code, next_page_named("list_tasks", "STOPPED")), "tasks_marked", ("stop",)),
    ("CloudTrail events", next_page_named("lookup_events"), in_turn(stop_record(reason=BY_TEST), next_page_named("lookup_events")), "stop_in_publish", ()),
)
STOP_TIME_GONE = task_of_run_x(lambda task: task.pop("stoppedAt", None))
UNKNOWN_STATUS = task_of_run_x(lambda task: task.update(lastStatus="SYNTHETIC_STATE"))
UNKNOWN_STOP_CODE = task_of_run_x(lambda task: task.update(stopCode="SYNTHETIC_CODE"))


def described_apart_stops(bench: Bench) -> None:
    """The RUNNING listing also names the interrupted run's stopped task, and its first description gives a stop one second later than the second."""
    arn = bench.world.jobs[X].arn
    seen: list[str] = []

    def listed(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        return {**reply, "taskArns": [*reply["taskArns"], arn]} if keywords["desiredStatus"] == "RUNNING" else reply

    def described(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
        for task in reply["tasks"]:
            if task["taskArn"] == arn and "stoppedAt" in task:
                if not seen:
                    task["stoppedAt"] = utc(task["stoppedAt"].timestamp() + 1)
                seen.append(arn)
        return reply

    chained(bench, "list_tasks", listed)
    chained(bench, "describe_tasks", described)


def binding_sweep() -> Check:
    """Design 5 round 3: every member of every reply's binding table, one disagreeing value each; a non-matching row for every filter; a reply that names a
    next page beside a readable fault for every pager; the task facts every step needs. On a passing run the verdict is unproven, never pass or fail; on a
    failing run the fault that the readable records show is suspected; each step check on the incomplete read is unproven, never unexpected, with its
    faults counted."""
    checks: Check = {}
    finding = "d5r3_bindings"
    swept = {(reply, member) for reply, member, _, _ in BINDING_CASES}
    tables = {
        *((kind, item.member) for kind, items in getattr(pf, "BINDINGS", {}).items() for item in items),
        *((kind, member) for kind, items in getattr(trigger_dag, "BINDINGS", {}).items() for member, _, _ in items),
    }
    tie(finding, "every reply type of both binding tables has a table, and each member a case of its own", bool(tables) and tables <= swept, checks)
    for number, (reply, member, change, steps) in enumerate(BINDING_CASES, 1):
        label = f"binding case {number}, {reply} {member}"
        result = tampered(change)
        ok = result.word == "unproven" and not result.doc.get("fails") and RECEIVED_MARKER not in result.text
        tie(finding, f"{label}, a disagreeing value on an otherwise passing run: unproven, never pass or fail", ok, checks)
        fault, check = (foreign_take, "lease_history") if reply in AIRFLOW_REPLIES else (extra_run, "runs_settled")
        result = tampered(in_turn(fault, change))
        ok = has(result, SUSPECTED) and check_is(result, check, SUSPECTED) and suspect_lines_closed(result)
        tie(finding, f"{label}, on an otherwise failing run ({check}): unproven, {check} suspected", ok, checks)
        for step in steps:
            result = step_check(step, in_turn(extra_run, change))
            ok = result.word == "unproven" and (result.doc.get("suspected") or {}).get("unexpected", 0) >= 1
            tie(finding, f"{label}, check {step} beside a foreign run: unproven, never unexpected, its faults counted", ok, checks)
    for name in pf.PAUSE_EVENTS:
        result = tampered(unrelated_audit_row(name, f"synthetic_{name}_observer"))
        tie(
            finding,
            f"audit filter {name}: a row outside the closed list whose event holds the filter is no pause row (control): pass",
            result.word == "pass",
            checks,
        )
    sibling = version_page(lambda page: page["Versions"].append({**page["Versions"][0], "Key": LEASE + ".other", "VersionId": "synthetic-neighbor"}))
    tie(finding, "a lease version listing row of a sibling key inside the prefix (control): pass", tampered(sibling).word == "pass", checks)
    tie(
        finding,
        "a lease version listing row of a sibling key inside the prefix (control): check start holds",
        step_check("start", sibling).word == "holds",
        checks,
    )
    later = "d5r3_later_pages"
    for pager, alone, after_fault, check, steps in NEXT_PAGES:
        result = tampered(alone)
        tie(
            later,
            f"{pager}: a reply that names a next page on an otherwise passing run: unproven, nothing suspected (the page's rows kept)",
            result.word == "unproven" and not result.doc.get("fails") and not result.doc.get("suspected"),
            checks,
        )
        result = tampered(after_fault)
        ok = has(result, SUSPECTED) and check_is(result, check, SUSPECTED) and suspect_lines_closed(result)
        tie(later, f"{pager}: a fault on a page that names a next page: unproven, {check} suspected", ok, checks)
        for step in steps:
            result = step_check(step, after_fault)
            ok = result.word == "unproven" and (result.doc.get("suspected") or {}).get("unexpected", 0) >= 1
            tie(later, f"{pager}: a fault on a page that names a next page, check {step}: unproven, never unexpected, its fault counted", ok, checks)
    result = tampered(without_base_version)
    tie(
        later,
        "a whole lease version listing without the baseline's version: unproven, never pass or fail",
        result.word == "unproven" and not result.doc.get("fails"),
        checks,
    )
    result = tampered(in_turn(without_base_version, extra_run))
    tie(
        later,
        "a whole lease version listing without the baseline's version, a foreign run: runs_settled suspected",
        check_is(result, "runs_settled", SUSPECTED),
        checks,
    )
    tasks = "d5r3_task_facts"
    for label, change, steps in (
        ("the interrupted run's stopped task without its stop time", STOP_TIME_GONE, ("stop",)),
        ("the interrupted run's task in a status that is no ECS task status", UNKNOWN_STATUS, BOTH),
        ("the interrupted run's stopped task with a stop code that is no ECS stop code", UNKNOWN_STOP_CODE, ("stop",)),
        ("two descriptions of the interrupted run's stopped task one second apart", described_apart_stops, ("stop",)),
    ):
        result = tampered(in_turn(change, extra_run))
        tie(
            tasks,
            f"{label}, a foreign run: unproven, runs_settled suspected, never fail",
            has(result, SUSPECTED) and check_is(result, "runs_settled", SUSPECTED),
            checks,
        )
        for step in steps:
            result = step_check(step, change)
            tie(tasks, f"{label}: check {step} unproven, never holds", result.word == "unproven", checks)
            result = step_check(step, in_turn(change, extra_run))
            ok = result.word == "unproven" and (result.doc.get("suspected") or {}).get("unexpected", 0) >= 1
            tie(tasks, f"{label}, a foreign run: check {step} unproven, never unexpected, its faults counted", ok, checks)
    return checks


def round_four_sweep() -> Check:
    """Design 5 round 4: whole-ARN identity of every ECS binding (each part alone differs: the check is unproven, never holds), the S3 page members the
    request did not send and the continuation markers of a terminal page, the faults of a lease page kept beside more versions than the bound or no latest
    entry, and every malformed HTTP 200 DAG reply as one gap with every audit log filter still read."""
    checks: Check = {}
    ecs = "d5r4_ecs_identity"
    for member in ARN_MEMBERS:
        for part in ARN_PARTS:
            for step in BOTH:
                result = step_check(step, arn_elsewhere(member, part))
                tie(ecs, f"{member} with another {part} alone: check {step} unproven, never holds", result.word == "unproven", checks)
            result = tampered(arn_elsewhere(member, part, Y))
            ok = result.word == "unproven" and not result.doc.get("fails")
            tie(ecs, f"{member} of the rerun's task with another {part} alone: unproven, never pass or fail", ok, checks)
    same = task_of_run_x(lambda task: task.update(clusterArn=f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"))
    tie(ecs, "clusterArn of the cluster asked, written whole (control): pass", tampered(same).word == "pass", checks)
    tie(ecs, "clusterArn of the cluster asked, written whole (control): check start holds", step_check("start", same).word == "holds", checks)
    pages = "d5r4_s3_pages"
    both = version_page(lambda page: page.update(NextKeyMarker=LEASE, NextVersionIdMarker="synthetic-version"))
    result = tampered(both)
    tie(
        pages,
        "a terminal lease page with both continuation markers: unproven, never pass or fail",
        result.word == "unproven" and not result.doc.get("fails"),
        checks,
    )
    tie(pages, "a terminal lease page with both continuation markers: check start unproven", step_check("start", both).word == "unproven", checks)
    empty = version_page(lambda page: page.update(Delimiter="", CommonPrefixes=[]))
    tie(pages, "an empty Delimiter and empty CommonPrefixes (control): pass", tampered(empty).word == "pass", checks)
    tie(pages, "an empty Delimiter and empty CommonPrefixes (control): check start holds", step_check("start", empty).word == "holds", checks)
    kept = "d5r4_kept_faults"
    for how, change, alone in (
        ("more lease versions since the baseline than the bound, the newest foreign takes", foreign_takes(pf.MAX_LEASE_VERSIONS + 1), None),
        (
            "a foreign take on a whole listing that names no latest entry",
            in_turn(foreign_take, version_page(lambda page: [row.update(IsLatest=False) for row in page["Versions"]])),
            version_page(lambda page: [row.update(IsLatest=False) for row in page["Versions"]]),
        ),
    ):
        result = tampered(change)
        ok = has(result, SUSPECTED) and check_is(result, "lease_history", SUSPECTED) and suspect_lines_closed(result)
        tie(kept, f"{how}: unproven, lease_history suspected (the rows read are kept)", ok, checks)
        if alone is not None:
            result = tampered(alone)
            tie(kept, f"{how}, without the take: unproven, never pass or fail", result.word == "unproven" and not result.doc.get("fails"), checks)
    result = tampered(foreign_takes(3))
    tie(kept, "three foreign takes within the bound, every version read (control): fail", has(result, "fail", "a lease write of no run of this test"), checks)
    reply = "d5r4_dag_reply"
    for how, raw in DAG_BODIES.items():
        audits: list[str] = []
        result = tampered(in_turn(paused_and_resumed, dag_answer(raw, audits)))
        ok = has(result, SUSPECTED) and check_is(result, "no_pause", SUSPECTED) and set(audits) == set(pf.PAUSE_EVENTS)
        tie(reply, f"the DAG read answers {how}, a pause and resume: unproven, no_pause suspected, every audit filter read", ok, checks)
        audits = []
        result = tampered(dag_answer(raw, audits))
        ok = result.word == "unproven" and not result.doc.get("fails") and set(audits) == set(pf.PAUSE_EVENTS)
        tie(reply, f"the DAG read answers {how}: unproven, never pass or fail, every audit filter read", ok, checks)
        for step in BOTH:
            tie(reply, f"the DAG read answers {how}: check {step} unproven", step_check(step, dag_answer(raw, [])).word == "unproven", checks)
    audits = []
    result = tampered(in_turn(paused_and_resumed, dag_answer(json.dumps({"dag_id": pf.DAG, "is_paused": False}).encode(), audits)))
    tie(reply, "the DAG read answers its record through the real client, a pause and resume (control): fail", has(result, "fail"), checks)
    return checks


# Design 5 round 5: every pager's page limit, every plan input and every enum field of a reply.
SIBLING = LEASE + ".synthetic"  # a sibling key under the lease key's prefix: S3 lists it after every version of the lease key
S3_LIMIT = 1000  # the MaxKeys that the verifier's listing asks (S3's default)
Rows = list[dict[str, Any]]


def base_at(bench: Bench, rows: Rows) -> int:
    base = json.loads(bench.baseline.read_text())["lease_version"]
    return next(position for position, row in enumerate(rows) if row["VersionId"] == base)


def named(key: str, version: Callable[[Rows], str] = lambda page: page[-1]["VersionId"]) -> Callable[[Rows], dict[str, str]]:
    return lambda page: {"NextKeyMarker": key, "NextVersionIdMarker": version(page)}


def padded(rows: Rows, count: int) -> Rows:
    """``rows`` with sibling-key rows after them, ``count`` rows in all (rows of other keys under the prefix, which the verifier does not read)."""
    filler = [
        {**rows[0], "Key": f"{SIBLING}_{number:04}", "VersionId": f"synthetic-page-filler-{number}", "IsLatest": True}
        for number in range(max(0, count - len(rows)))
    ]
    return [*rows, *filler]


def one_lease_page(count: int) -> Callable[[Bench], None]:
    """The lease listing's one page padded with sibling-key rows to ``count`` rows (MaxKeys is 1000)."""
    return version_page(lambda page: page.update(Versions=padded(page["Versions"], count)))


def task_arn(number: int) -> str:
    return f"arn:aws:ecs:{REGION}:{ACCOUNT}:task/{CLUSTER}/{number:032x}"


def long_task_first_page(bench: Bench) -> None:
    """The STOPPED listing's first page holds its tasks and more ARNs, 101 in all."""

    def edit(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        if keywords.get("desiredStatus") != "STOPPED":
            return reply
        listed = reply["taskArns"]
        return {**reply, "taskArns": [*listed, *(task_arn(number) for number in range(1, 102 - len(listed)))]}

    chained(bench, "list_tasks", edit)


def long_trail_first_page(bench: Bench) -> None:
    """CloudTrail's one page holds 51 events, one more than the MaxResults asked: the page's events and copies of them."""

    def edit(reply: dict[str, Any], _keywords: dict[str, Any]) -> dict[str, Any]:
        events = reply["Events"]
        if not events:
            raise RuntimeError("the fixture copies the page's events, and the page holds none")
        return {**reply, "Events": [copy.deepcopy(events[number % len(events)]) for number in range(51)]}

    chained(bench, "lookup_events", edit)


def airflow_one_page(call: str, size: Callable[[int], int]) -> Callable[[Bench], None]:
    """The Airflow API's own paged reader of ``call`` (``runs``, or ``events`` for the patch_dag filter with two rows of no pause event added): one page of
    every row and the total, asked with the limit ``size(rows)``."""
    key = {"runs": "dag_runs", "events": "event_logs"}[call]

    def apply(bench: Bench) -> None:
        original = getattr(bench.api, call)

        def read(*arguments: Any, **window: Any) -> list[Any]:
            rows = copy.deepcopy(original(*arguments, **window))
            if call == "events":
                if arguments[0] != "patch_dag":
                    return rows
                rows = [*rows, *copy.deepcopy(OBSERVERS)]
            page = {key: rows, "total_entries": len(rows)}
            with mock.patch.object(airflow_api, "PAGE_SIZE", size(len(rows))), mock.patch.object(AirflowApi, "request", side_effect=lambda *_a, **_k: page):
                found: list[Any] = getattr(AirflowApi(8080, "synthetic"), call)(*arguments, **window)
            return found

        setattr(bench.api, call, read)

    return apply


def run_state_of(run: str, state: str) -> Callable[[Bench], None]:
    """The run listing names ``run`` in ``state``."""
    return run_row(run, lambda row: row.update(state=state))


def desired_status(value: str) -> Callable[[Bench], None]:
    """The interrupted run's task described with the desired status ``value``."""
    return task_of_run_x(lambda task: task.update(desiredStatus=value))


UNKNOWN_DESIRED = desired_status("SYNTHETIC_STATUS")
CALLERS = {  # the GetCallerIdentity answers that plan refuses: an ARN that is no caller ARN, or an Account that the ARN does not name
    "an ARN that is no ARN": {"Arn": "SYNTHETIC_CALLER"},
    "an ARN of another service": {"Arn": f"arn:aws:ecs::{ACCOUNT}:user/synthetic"},
    "an ARN that names a region": {"Arn": f"arn:aws:sts:{REGION}:{ACCOUNT}:assumed-role/operator-role/operator"},
    "an ARN whose account is not 12 digits": {"Arn": "arn:aws:sts::11111111111:assumed-role/operator-role/operator"},
    "an ARN with no resource": {"Arn": f"arn:aws:sts::{ACCOUNT}:"},
    "an Account that the ARN does not name": {"Account": FOREIGN_ACCOUNT},
    "an Account that is no account": {"Account": "SYNTHETIC_ACCOUNT"},
    "an ARN of another account than the Account": {"Arn": f"arn:aws:sts::{FOREIGN_ACCOUNT}:assumed-role/operator-role/operator"},
}


def caller_answer(fields: dict[str, str]) -> Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]]:
    """The GetCallerIdentity answer with ``fields`` in place of its own."""
    return lambda answer, _asked: answer | fields


def refused_whole(bench: Bench, result: Result) -> bool:
    """A plan refused with no baseline written and no command printed."""
    return result.word == "refused" and not bench.baseline.exists() and "steps" not in result.doc and "stop-task" not in result.text and not bench.written


def round_five_sweep() -> Check:
    """Design 5 round 5: no page holds more rows than its request's limit (its cursor cases went with the cursor code in design 6); plan refuses a
    caller identity that is no caller ARN or whose Account it does not name, before it writes or prints; an enum field of a reply outside its closed set is
    a gap."""
    checks: Check = {}
    limits = "d5r5_page_limits"
    for label, change, word in (
        ("a lease listing page of 1,000 rows (control)", one_lease_page(S3_LIMIT), "pass"),
        ("a lease listing page of 1,001 rows under MaxKeys 1,000", one_lease_page(S3_LIMIT + 1), "unproven"),
        ("an audit page of the limit's rows (control)", airflow_one_page("events", lambda rows: rows), "pass"),
        ("an audit page of one row more than its limit", airflow_one_page("events", lambda rows: rows - 1), "unproven"),
        ("a run listing page of the limit's rows (control)", airflow_one_page("runs", lambda rows: rows), "pass"),
        ("a run listing page of one row more than its limit", airflow_one_page("runs", lambda rows: rows - 1), "unproven"),
    ):
        result = tampered(change)
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(limits, f"{label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)
    for label, change, says in (
        ("an ECS listing page of 101 task ARNs", long_task_first_page, "more task ARNs than its limit"),
        ("a CloudTrail page of 51 events under MaxResults 50", long_trail_first_page, "more events than its MaxResults"),
    ):
        result = tampered(change)
        tie(limits, f"{label}: unproven, the page named as over its limit", result.word == "unproven" and says in result.reasons, checks)
    caller = "d5r5_plan_caller"
    bench = Bench()
    result = bench.plan()
    tie(caller, "the project profile's caller identity (control): planned, the baseline written", result.word == "planned" and bench.baseline.is_file(), checks)
    for label, fields in CALLERS.items():
        bench = Bench()
        bench.tamper["get_caller_identity"] = caller_answer(fields)
        result = bench.plan()
        ok = refused_whole(bench, result) and all(value not in result.text for value in fields.values())
        tie(caller, f"plan with {label}: refused, no baseline written, no command printed, the received value not named", ok, checks)
    for region in ("us west 2", ""):
        bench = Bench()
        vars(bench)["build"] = lambda target, bench=bench, region=region: replace(Bench.build(bench, target), deployment=replace(DEPLOYMENT, region=region))
        result = bench.plan()
        tie(
            caller,
            f"plan with the deployment region {region!r}, which is no region name: refused, no baseline written, no command printed",
            refused_whole(bench, result),
            checks,
        )
    enums = "d5r5_enums"
    for label, change, steps in (
        ("the interrupted run's task with a desiredStatus that is no ECS desired status", UNKNOWN_DESIRED, BOTH),
        ("the interrupted run in a state that is no Airflow run state", run_state_of(X, "synthetic_state"), BOTH),
        ("the rerun in a state that is no Airflow run state", run_state_of(Y, "synthetic_state"), ()),
    ):
        result = tampered(change)
        tie(enums, f"{label}: unproven, never pass or fail", result.word == "unproven" and not result.doc.get("fails"), checks)
        result = tampered(in_turn(extra_run, change))
        tie(enums, f"{label}, a foreign run: unproven, runs_settled suspected", has(result, SUSPECTED) and check_is(result, "runs_settled", SUSPECTED), checks)
        for step in steps:
            result = step_check(step, change)
            tie(enums, f"{label}: check {step} unproven, never holds or unexpected", result.word == "unproven", checks)
    result = tampered(desired_status("STOPPED"))  # a stopped task wants STOPPED: ECS never sets PENDING (botocore's ecs model, ListTasks desiredStatus)
    tie(enums, "the interrupted run's task with desiredStatus STOPPED (control): pass", result.word == "pass", checks)
    return checks


def s3_split(
    first: Callable[[Bench, Rows], dict[str, Any]],
    cursor: Callable[[dict[str, Any]], dict[str, str]],
    later: Callable[[Bench, Rows, dict[str, Any]], dict[str, Any]],
) -> Callable[[Bench], None]:
    """The version listing under the lease key in two pages over the stand-in's versions ``rows`` (S3's order): page 1 holds the members that ``first``
    makes (``Versions`` and ``DeleteMarkers``) and names ``cursor(page 1)`` as its next markers; every later request, asked with any markers (echoed), is
    answered with the members that ``later`` makes, which may name next markers of their own."""

    def apply(bench: Bench) -> None:
        original = bench.world.bucket.list_object_versions

        def pages(**asked: Any) -> dict[str, Any]:
            whole = original(Bucket=asked["Bucket"], Prefix=asked["Prefix"])
            if asked["Prefix"] != LEASE:
                return whole
            if whole.get("DeleteMarkers"):
                raise RuntimeError("the fixture splits a listing of versions only")
            rows = whole["Versions"]
            head = {"Versions": [], **first(bench, copy.deepcopy(rows))}
            if "KeyMarker" not in asked:
                return {**whole, **head, "IsTruncated": True, **cursor(head)}
            tail = {"Versions": [], **later(bench, copy.deepcopy(rows), head)}
            return {**whole, "IsTruncated": False, **tail, "KeyMarker": asked["KeyMarker"], "VersionIdMarker": asked["VersionIdMarker"]}

        vars(bench.world.bucket)["list_object_versions"] = pages

    return apply


def sibling(row: dict[str, Any], number: int, seconds: float, *, latest: bool = False) -> dict[str, Any]:
    """A version of the sibling key under the lease key's prefix, made from a lease row, ``seconds`` after that row's time."""
    return {
        **row,
        "Key": SIBLING,
        "VersionId": f"synthetic-sibling-{number}",
        "IsLatest": latest,
        "LastModified": utc(row["LastModified"].timestamp() + seconds),
    }


def sibling_marker(row: dict[str, Any], seconds: float) -> dict[str, Any]:
    """A delete marker of the sibling key, ``seconds`` after the time of the lease row ``row``."""
    return {"Key": SIBLING, "VersionId": "synthetic-sibling-marker", "IsLatest": False, "LastModified": utc(row["LastModified"].timestamp() + seconds)}


def at(position: int) -> Callable[[dict[str, Any]], dict[str, str]]:
    """The next markers that name the row at ``position`` of page 1's versions."""
    return lambda page: {"NextKeyMarker": page["Versions"][position]["Key"], "NextVersionIdMarker": page["Versions"][position]["VersionId"]}


def sibling_after(seconds: float) -> Callable[[Bench, Rows, dict[str, Any]], dict[str, Any]]:
    """Page 2: one new version of the sibling key, ``seconds`` after page 1's last row (negative: older, so S3 lists it after)."""
    return lambda _b, _rows, page: {
        "Versions": [{**sibling(page["Versions"][-1], 9, 0.0), "LastModified": utc(page["Versions"][-1]["LastModified"].timestamp() + seconds)}]
    }


def with_marker(seconds: float) -> Callable[[Bench, Rows], dict[str, Any]]:
    """Page 1: every lease row and one version of the sibling key, then a delete marker of that key ``seconds`` after the version (negative: older)."""

    def first(_bench: Bench, rows: Rows) -> dict[str, Any]:
        version = sibling(rows[-1], 0, 0.0, latest=seconds < 0)
        return {"Versions": [*rows, version], "DeleteMarkers": [{**sibling_marker(version, seconds), "IsLatest": seconds > 0}]}

    return first


def other_task_planned(change: Callable[[dict[str, Any]], object]) -> tuple[Bench, Result]:
    """plan on a world where an unrelated task of the job runs, its description changed by ``change``."""

    def start_other(world: World) -> None:
        world.start(OTHER)

    bench = Bench(tweak=start_other)
    arn = bench.world.jobs[OTHER].arn

    def edit(reply: dict[str, Any], _asked: dict[str, Any]) -> dict[str, Any]:
        for task in reply["tasks"]:
            if task["taskArn"] == arn:
                change(task)
        return reply

    bench.tamper["describe_tasks"] = edit
    return bench, bench.plan()


CALLER_FORMS = {  # GetCallerIdentity Arn values of the closed caller grammar (the IAM user guide: IAM identifiers; botocore's iam and sts models)
    "an IAM user": (f"arn:aws:iam::{ACCOUNT}:user/operator", True),
    "an IAM user with a path": (f"arn:aws:iam::{ACCOUNT}:user/division/team/operator", True),
    "an IAM role": (f"arn:aws:iam::{ACCOUNT}:role/operator-role", True),
    "the account root": (f"arn:aws:iam::{ACCOUNT}:root", True),
    "an assumed role with its session": (OPERATOR, True),
    "a federated user": (f"arn:aws:sts::{ACCOUNT}:federated-user/operator", True),
    "an IAM policy, which is no caller": (f"arn:aws:iam::{ACCOUNT}:policy/synthetic", False),
    "an STS resource that is no caller": (f"arn:aws:sts::{ACCOUNT}:bucket/synthetic", False),
    "an assumed role without a session": (f"arn:aws:sts::{ACCOUNT}:assumed-role/synthetic", False),
    "an assumed role with an empty session": (f"arn:aws:sts::{ACCOUNT}:assumed-role/synthetic/", False),
    "an assumed role with a path in its session": (f"arn:aws:sts::{ACCOUNT}:assumed-role/synthetic/one/two", False),
    "an IAM user with no name": (f"arn:aws:iam::{ACCOUNT}:user/", False),
    "an IAM role with no name after its path": (f"arn:aws:iam::{ACCOUNT}:role/team/", False),
    "a federated user with no name": (f"arn:aws:sts::{ACCOUNT}:federated-user/", False),
    "the account root with a resource after it": (f"arn:aws:iam::{ACCOUNT}:root/synthetic", False),
    "an assumed role under IAM": (f"arn:aws:iam::{ACCOUNT}:assumed-role/synthetic/operator", False),
    "an IAM user under STS": (f"arn:aws:sts::{ACCOUNT}:user/operator", False),
    "a name with a character outside IAM's names": (f"arn:aws:iam::{ACCOUNT}:user/synthetic*", False),
}


def round_six_sweep() -> Check:
    """Design 5 round 6: plan refuses every caller ARN outside the closed caller grammar, and every unrelated task with a field outside its closed set,
    before any write or printed command; a task's desiredStatus is RUNNING or STOPPED, and a STOPPED task wants STOPPED. (Its pager cases went with the
    cursor code in design 6.)"""
    checks: Check = {}
    caller = "d5r6_plan_caller"
    for label, (arn, valid) in CALLER_FORMS.items():
        bench = Bench()
        bench.tamper["get_caller_identity"] = caller_answer({"Arn": arn})
        result = bench.plan()
        ok = (result.word == "planned" and bench.baseline.is_file()) if valid else (refused_whole(bench, result) and arn not in result.text)
        tie(
            caller,
            f"plan with {label}: " + ("planned (control)" if valid else "refused, no baseline written, no command printed, the ARN not named"),
            ok,
            checks,
        )
    bench = Bench()
    vars(bench)["build"] = lambda target, bench=bench: replace(Bench.build(bench, target), deployment=replace(DEPLOYMENT, region="-"))
    tie(caller, "plan with the deployment region '-': refused, no baseline written, no command printed", refused_whole(bench, bench.plan()), checks)
    desired = "d5r6_task_fields"
    for value, word in (("STOPPED", "pass"), ("PENDING", "unproven"), ("RUNNING", "unproven"), ("SYNTHETIC_STATUS", "unproven")):
        result = tampered(desired_status(value))
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        note = " (control)" if word == "pass" else ", never pass or fail"
        tie(desired, f"the interrupted run's stopped task with desiredStatus {value}: {word}{note}", ok, checks)
    for value in ("PENDING", "RUNNING"):
        result = step_check("stop", desired_status(value))
        tie(desired, f"the interrupted run's stopped task with desiredStatus {value}: check stop unproven", result.word == "unproven", checks)
    result = step_check("start", desired_status("PENDING"))
    tie(desired, "the interrupted run's running task with desiredStatus PENDING: check start unproven", result.word == "unproven", checks)
    bench, result = other_task_planned(lambda _task: None)
    tie(desired, "plan with an unrelated running task (control): planned", result.word == "planned" and bench.baseline.is_file(), checks)
    for label, change in (
        ("desiredStatus PENDING", lambda task: task.update(desiredStatus="PENDING")),
        ("a desiredStatus outside its set", lambda task: task.update(desiredStatus="SYNTHETIC_STATUS")),
        ("a lastStatus outside its set", lambda task: task.update(lastStatus="SYNTHETIC_STATUS")),
        ("a stopCode outside its set", lambda task: task.update(stopCode="SYNTHETIC_CODE")),
        ("lastStatus STOPPED with desiredStatus RUNNING", lambda task: task.update(lastStatus="STOPPED", stoppedAt=task.get("startedAt", utc(START)))),
        ("lastStatus STOPPED without its stop time", lambda task: task.update(lastStatus="STOPPED", desiredStatus="STOPPED")),
    ):
        bench, result = other_task_planned(change)
        tie(desired, f"plan with an unrelated task of {label}: refused, no baseline written, no command printed", refused_whole(bench, result), checks)
    for label, edit in (
        ("an operator outside the caller grammar", lambda doc: doc.update(operator=f"arn:aws:iam::{ACCOUNT}:policy/synthetic")),
        (
            "a task status outside its set",
            lambda doc: doc["tasks"].update({task_arn(1): {"status": "SYNTHETIC_STATUS", "code": "", "reason_digest": "0" * 64}}),
        ),
        (
            "a stop code outside its set",
            lambda doc: doc["tasks"].update({task_arn(1): {"status": "STOPPED", "code": "SYNTHETIC_CODE", "reason_digest": "0" * 64}}),
        ),
    ):

        def rewrite(bench: Bench, edit: Callable[[dict[str, Any]], object] = edit) -> None:
            document = json.loads(bench.baseline.read_text())
            edit(document)
            bench.baseline.write_text(json.dumps(document))

        result = tampered(rewrite)
        ok = result.word == "unproven" and "baseline: SchemaError" in result.reasons
        tie(desired, f"a baseline with {label}: unproven, the baseline refused by its schema", ok, checks)
    return checks


def sibling_rows(
    *rows: Callable[[dict[str, Any]], dict[str, Any]], markers: tuple[Callable[[dict[str, Any]], dict[str, Any]], ...] = ()
) -> Callable[[Bench], None]:
    """The lease listing's one terminal page with rows of the sibling key added after the lease key's rows, each made from the page's last lease row."""

    def change(page: dict[str, Any]) -> None:
        last = page["Versions"][-1]
        page["Versions"] = [*page["Versions"], *(make(last) for make in rows)]
        if markers:
            page["DeleteMarkers"] = [*page.get("DeleteMarkers", []), *(make(last) for make in markers)]

    return version_page(change)


def lease_after_sibling(page: dict[str, Any]) -> None:
    """The page's delete markers list a delete marker of the sibling key, then one of the lease key older than the baseline: the lease key's row after
    another key's."""
    oldest = page["Versions"][-1]
    page["DeleteMarkers"] = [
        {**sibling_marker(oldest, 0.0), "IsLatest": True},
        {"Key": LEASE, "VersionId": "synthetic-old-lease-marker", "IsLatest": False, "LastModified": utc(oldest["LastModified"].timestamp() - 3600)},
    ]
    page["Versions"] = [*page["Versions"], sibling(oldest, 0, -10.0)]


def counted_markers(bench: Bench, asked: list[str]) -> None:
    """Record in ``asked`` the KeyMarker of every version listing request that names one (a request for a next page)."""
    listing = bench.world.bucket.list_object_versions

    def counted(**arguments: Any) -> dict[str, Any]:
        if arguments.get("KeyMarker"):
            asked.append(arguments["KeyMarker"])
        found: dict[str, Any] = listing(**arguments)
        return found

    vars(bench.world.bucket)["list_object_versions"] = counted


def audit_page(extra: Callable[[list[Any]], list[Any]]) -> Callable[[Bench], None]:
    """The Airflow API's own reader of the patch_dag audit log filter over one page of the rows ``extra`` makes, its total their count."""

    def apply(bench: Bench) -> None:
        original = bench.api.events

        def read(pattern: str, **window: Any) -> list[Any]:
            if pattern != "patch_dag":
                return list(original(pattern, **window))
            rows = extra(copy.deepcopy(original(pattern, **window)))
            with mock.patch.object(AirflowApi, "request", side_effect=lambda *_a, **_k: {"event_logs": copy.deepcopy(rows), "total_entries": len(rows)}):
                return AirflowApi(8080, "synthetic").events(pattern, **window)

        vars(bench.api)["events"] = read

    return apply


def task_instances(rows: list[Any]) -> bool:
    """Whether ``AirflowApi.task_states`` refuses an answer of ``rows`` (its total the row count, each row of the DAG and run that is read) with its own error;
    any other error is no refusal."""
    answer = [{"dag_id": pf.DAG, "dag_run_id": "synthetic_run", "map_index": -1, **row} if isinstance(row, dict) else row for row in rows]
    with mock.patch.object(AirflowApi, "request", return_value={"task_instances": answer, "total_entries": len(answer)}):
        try:
            AirflowApi(8080, "synthetic").task_states(pf.DAG, "synthetic_run")
        except AirflowApiError:
            return True
        except (TypeError, KeyError, AttributeError):
            return False
    return False


def design_six_sweep() -> Check:
    """Design 6: one page per read, never a cursor. A reply that names a next page (S3, ECS STOPPED and RUNNING, CloudTrail, the Airflow run listing and
    audit log) gives unproven, never pass or fail, and its next page is never asked; the lease history needs every row from the newest down to the
    baseline's lease version on the first page; a row of the lease key after another key's row is unproven; every key on the page has one latest row, its
    first; a task instance's ID and state are closed sets; the audit log's row identity is checked on the raw rows, before the event filter."""
    checks: Check = {}
    one_page = "d6_one_page"
    for label, change in (
        (
            "the S3 version listing's first page ends before the baseline's lease version, the rest on page 2",
            lease_pages(lambda b, rows: rows[: base_at(b, rows)], last_row, lambda _b, rows, page: rows[len(page) :]),
        ),
        ("the ECS STOPPED listing's reply names a next page, which holds nothing more", next_page_named("list_tasks", "STOPPED")),
        ("the ECS RUNNING listing's reply names a next page, which holds nothing more", next_page_named("list_tasks", "RUNNING")),
        ("CloudTrail's reply names a next page, which holds nothing more", next_page_named("lookup_events")),
        ("the run listing's reply names a total past its rows, the last run on page 2", airflow_split("runs")),
        ("the audit log's reply names a total past its rows, a non-pause row on page 2", airflow_split("events", lambda rows: [*rows, *OBSERVERS])),
    ):
        result = tampered(change)
        ok = result.word == "unproven" and not result.doc.get("fails")
        tie(one_page, f"{label}: unproven, never pass or fail", ok, checks)
    result = tampered(next_page_named("lookup_events"))
    tie(one_page, "CloudTrail's reply names a next page: stop_in_publish is never true", result.checks().get("stop_in_publish") is not True, checks)
    result = step_check("stop", next_page_named("list_tasks", "STOPPED"))
    tie(one_page, "the ECS STOPPED listing's reply names a next page: check stop unproven", result.word == "unproven", checks)
    result = tampered(in_turn(wrong_code, next_page_named("list_tasks", "STOPPED")))
    ok = has(result, SUSPECTED) and check_is(result, "tasks_marked", SUSPECTED) and suspect_lines_closed(result)
    tie(one_page, "a wrong stop code, then the ECS STOPPED reply names a next page: unproven, tasks_marked suspected", ok, checks)
    bench = Bench()
    walk(bench, "first_branch", until="rerun")
    lease_pages(lambda b, rows: rows[: base_at(b, rows)], last_row, lambda _b, rows, page: rows[len(page) :])(bench)
    asked: list[str] = []
    counted_markers(bench, asked)
    result = bench.verdict()
    ok = result.word == "unproven" and not asked
    tie(one_page, "the S3 first page ends before the baseline's lease version: the next page is never asked", ok, checks)
    for label, change in (
        ("the run listing on one page of its total (control)", airflow_one_page("runs", lambda count: count)),
        ("the audit log on one page of its total, two non-pause rows (control)", airflow_one_page("events", lambda count: count)),
    ):
        tie(one_page, f"{label}: pass", tampered(change).word == "pass", checks)
    rows = "d6_page_rows"
    for label, change, word in (
        (
            "a sibling key with two latest versions on the page",
            sibling_rows(lambda r: sibling(r, 1, -5.0, latest=True), lambda r: sibling(r, 2, -15.0, latest=True)),
            "unproven",
        ),
        ("a sibling key with no latest row on the page", sibling_rows(lambda r: sibling(r, 1, -5.0), lambda r: sibling(r, 2, -15.0)), "unproven"),
        (
            "a sibling key whose latest version is not its first",
            sibling_rows(lambda r: sibling(r, 1, -5.0), lambda r: sibling(r, 2, -15.0, latest=True)),
            "unproven",
        ),
        ("a sibling key's versions listed oldest first", sibling_rows(lambda r: sibling(r, 1, -15.0, latest=True), lambda r: sibling(r, 2, -5.0)), "unproven"),
        (
            "a sibling key with a latest version and a latest delete marker",
            sibling_rows(lambda r: sibling(r, 1, -5.0, latest=True), markers=(lambda r: {**sibling_marker(r, -15.0), "IsLatest": True},)),
            "unproven",
        ),
        ("a delete marker of the lease key listed after a sibling key's delete marker", version_page(lease_after_sibling), "unproven"),
        (
            "a sibling key's version listed before the lease key's rows",
            version_page(lambda page: page.update(Versions=[sibling(page["Versions"][0], 0, 0.0, latest=True), *page["Versions"]])),
            "unproven",
        ),
        ("a truncated page that names no next markers", version_page(lambda page: page.update(IsTruncated=True)), "unproven"),
        (
            "a sibling key's older version listed twice on the page",
            sibling_rows(lambda r: sibling(r, 1, -5.0, latest=True), lambda r: sibling(r, 2, -15.0), lambda r: sibling(r, 2, -15.0)),
            "unproven",
        ),
        (
            "a sibling key with one latest version, its first (control)",
            sibling_rows(lambda r: sibling(r, 1, -5.0, latest=True), lambda r: sibling(r, 2, -15.0)),
            "pass",
        ),
        (
            "a sibling key's version and latest delete marker in one second on a terminal page (control)",
            sibling_rows(lambda r: sibling(r, 1, 0.0), markers=(lambda r: {**sibling_marker(r, 0.0), "IsLatest": True},)),
            "pass",
        ),
    ):
        result = tampered(change)
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(rows, f"{label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)
    instances = "d6_task_instances"
    for label, answer, refused in (
        (
            "task IDs and states of their sets, None among them (control)",
            [{"task_id": "group.one", "state": None}, {"task_id": "two", "state": "up_for_retry"}],
            False,
        ),
        ("a blank task ID", [{"task_id": "", "state": "success"}], True),
        ("a task ID outside Airflow's key form", [{"task_id": "one two", "state": "success"}], True),
        ("a task ID that is no text", [{"task_id": 7, "state": "success"}], True),
        ("a state outside Airflow's task instance states", [{"task_id": "one", "state": "malformed"}], True),
        ("a state that is no text", [{"task_id": "one", "state": 1}], True),
        ("a row that is no object", ["one"], True),
    ):
        tie(instances, f"a task instance answer of {label}: " + ("refused" if refused else "read"), task_instances(answer) is refused, checks)
    audit = "d6_raw_audit_identity"
    other = OBSERVERS[0]
    for label, extra, word in (
        ("a non-pause row twice in one filter's answer, beside the pause rows", lambda rows: [*rows, other, copy.deepcopy(other)], "unproven"),
        ("a non-pause row and a pause row of one row ID", lambda rows: [*rows, other, {**RESUME_ROW, "event_log_id": other["event_log_id"]}], "unproven"),
        ("a non-pause row once beside the pause rows (control)", lambda rows: [*rows, other], "pass"),
    ):
        result = tampered(audit_page(extra))
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(audit, f"{label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)
    window_sweep(checks)
    return checks


def airflow_envelope(call: str, **members: Any) -> Callable[[Bench], None]:
    """The Airflow API's own reader of ``call`` (``runs``, or ``events`` for the patch_dag filter) over one reply of the stand-in's rows, their count as the
    total and the ``members`` beside them."""
    key = {"runs": "dag_runs", "events": "event_logs"}[call]

    def apply(bench: Bench) -> None:
        original = getattr(bench.api, call)

        def read(*arguments: Any, **window: Any) -> list[Any]:
            rows = copy.deepcopy(original(*arguments, **window))
            if call == "events" and arguments[0] != "patch_dag":
                return list(rows)
            page = {key: rows, "total_entries": len(rows), **members}
            with mock.patch.object(AirflowApi, "request", side_effect=lambda *_a, **_k: copy.deepcopy(page)):
                found: list[Any] = getattr(AirflowApi(8080, "synthetic"), call)(*arguments, **window)
            return found

        setattr(bench.api, call, read)

    return apply


def old_audit_log(count: int) -> Callable[[Bench], None]:
    """``count`` rows of the patch_dag audit filter from before the plan (IDs 1 to ``count``, below the plan's last row, times from the year 2000),
    answered as Airflow's ``order_by=-event_log_id`` answers them: the newest first, on one page of the request's limit, the total the rows that match.
    Read through the Airflow API's own reader."""

    def apply(bench: Bench) -> None:
        original = bench.api.events

        def read(pattern: str, **window: Any) -> list[Any]:
            held = copy.deepcopy(original(pattern))
            if pattern == "patch_dag":
                held += [{**RESUME_ROW, "event_log_id": 1 + number, "when": "2000-01-01T00:00:00Z"} for number in range(count)]

            def answer(_method: str, path: str, *_: Any, **__: Any) -> dict[str, Any]:
                query = dict(part.split("=", 1) for part in path.partition("?")[2].split("&"))
                rows = sorted(held, key=lambda row: -row["event_log_id"])
                return {"event_logs": copy.deepcopy(rows[: int(query["limit"])]), "total_entries": len(rows)}

            with mock.patch.object(AirflowApi, "request", side_effect=answer):
                found: list[Any] = AirflowApi(8080, "synthetic").events(pattern, **window)
            return found

        vars(bench.api)["events"] = read

    return apply


def cross_filter_rows(conflict: bool) -> Callable[[Bench], None]:
    """Two audit filters that answer one row ID: a non-pause row of the patch_dag filter and an unpause row of the cli_dag_unpause filter (the same ID when
    ``conflict``, distinct otherwise)."""

    def edit(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
        if pattern == "patch_dag":
            rows.append({**RESUME_ROW, "event_log_id": 145, "event": "patch_dag_observer"})
        elif pattern == "cli_dag_unpause":
            rows.append({**RESUME_ROW, "event_log_id": 145 if conflict else 146, "event": "cli_dag_unpause", "extra": None})
        return rows, len(rows)

    return audit_filter(edit)


def slow_plan(skew: float, with_run: bool = True) -> Bench:
    """A test whose Airflow clock runs ``skew`` seconds ahead of the world's, and whose plan reads take 800 s after its run listing; with ``with_run``, an
    unrelated run is changed on the server at the moment that plan's next read starts, so no listing of plan holds it."""
    bench = Bench()
    bench.api.skew = skew
    made: list[bool] = []

    def slow(name: str) -> None:
        if name == "list_tasks" and not made:
            made.append(True)
            if with_run:
                bench.world.extra_runs[OTHER] = ("failed", None)
                bench.world.run_updated[OTHER] = bench.api.server_now()
            bench.world.sleep(800.0)

    bench.on_probe = slow
    return bench


def unchecked_walk(bench: Bench) -> None:
    """The operator's commands with no check between them (a check of the first step may refuse a world that the verdict must still judge)."""
    bench.start()
    advance_to(bench.world, "first_branch")
    bench.operator(f"aws ecs stop-task --cluster {CLUSTER} --task {bench.world.jobs[X].arn} --reason {bench.token()}")
    bench.rerun()
    until_lease(bench.world, Y)
    settle(bench.world)


def design_six_round_two_sweep() -> Check:
    """Design 6 round 2: a reply that names another page by any signal is unproven (the Airflow members of its model, a total that is not the row count, an
    S3 page that is truncated whatever it holds, an ECS or CloudTrail token); the Airflow window opens at the server's own time (the first reply's Date, less
    one second) and never from the local clock; plan reads the audit log in that window; the latest row of an S3 key is its newest row across versions and
    delete markers; an audit row ID is one row across every filter."""
    checks: Check = {}
    pages = "d6r2_continuation"
    offset = {"total_entries_limit": None, "next_cursor": None, "previous_cursor": None}
    for call, label, members, word in (
        ("runs", "the offset mode's cursor members all null (control)", offset, "pass"),
        ("runs", "a next_cursor, the total as many as the rows", {"next_cursor": "synthetic"}, "unproven"),
        ("runs", "a next_cursor and a capped total", {"next_cursor": "synthetic", "total_entries_limit": 2}, "unproven"),
        ("runs", "a total_entries_limit alone", {"total_entries_limit": 2}, "unproven"),
        ("runs", "a previous_cursor", {"previous_cursor": "synthetic"}, "unproven"),
        ("runs", "a next link", {"next": "/api/v2/next"}, "unproven"),
        ("events", "a next_cursor", {"next_cursor": "synthetic"}, "unproven"),
        ("events", "a next link", {"next": "/api/v2/next"}, "unproven"),
    ):
        result = tampered(airflow_envelope(call, **members))
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(pages, f"the {call} reply with {label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)
    result = step_check("rerun", airflow_envelope("runs", next_cursor="synthetic", total_entries_limit=2))
    tie(pages, "the run listing names a next_cursor and a capped total: check rerun unproven, never holds", result.word == "unproven", checks)
    bench = Bench()
    walk(bench, "first_branch", until="rerun")
    s3_split(lambda _b, rows: {"Versions": rows}, at(-1), sibling_after(-10.0))(bench)
    asked: list[str] = []
    counted_markers(bench, asked)
    result = bench.verdict()
    tie(
        pages,
        "the S3 first page holds every lease row and names both next markers: unproven, the next page never asked",
        result.word == "unproven" and not asked,
        checks,
    )
    for label, change in (
        (
            "the S3 first page ends on the baseline's lease version and names both next markers",
            lease_pages(lambda b, rows: rows[: base_at(b, rows) + 1], last_row, lambda _b, rows, page: rows[len(page) :]),
        ),
        (
            "the S3 first page holds 1,000 rows, the baseline's lease version among them, and names both next markers",
            s3_split(
                lambda _b, rows: {
                    "Versions": [*rows, *(sibling(rows[-1], number, -number - 1.0, latest=number == 0) for number in range(S3_LIMIT - len(rows)))]
                },
                at(-1),
                sibling_after(-2000.0),
            ),
        ),
        ("a version page that names NextKeyMarker and no truncation", version_page(lambda page: page.update(NextKeyMarker="synthetic"))),
        ("a version page that names NextVersionIdMarker and no truncation", version_page(lambda page: page.update(NextVersionIdMarker="synthetic"))),
        (
            "a version page that names both next markers and no truncation",
            version_page(lambda page: page.update(NextKeyMarker="synthetic", NextVersionIdMarker="synthetic")),
        ),
        (
            "a truncated version page that names both next markers and holds every lease row",
            version_page(
                lambda page: page.update(IsTruncated=True, NextKeyMarker=page["Versions"][-1]["Key"], NextVersionIdMarker=page["Versions"][-1]["VersionId"])
            ),
        ),
    ):
        result = tampered(change)
        tie(pages, f"{label}: unproven, never pass or fail", result.word == "unproven" and not result.doc.get("fails"), checks)
    for label, source, desired in (
        ("the ECS RUNNING listing", "list_tasks", "RUNNING"),
        ("the ECS STOPPED listing", "list_tasks", "STOPPED"),
        ("CloudTrail's StopTask lookup", "lookup_events", None),
    ):
        result = tampered(next_page_named(source, desired))
        tie(pages, f"{label} names a next token: unproven, never pass or fail", result.word == "unproven" and not result.doc.get("fails"), checks)

    anchor = "d6r2_server_anchor"
    for skew in (-3000.0, -303.0, 0.0, 303.0, 3000.0):
        bench = slow_plan(skew)
        bench.plan()
        started = bench.begin()
        ok = started.word == "unexpected" and "not one of the two named runs" in started.reasons
        tie(
            anchor, f"a run changed 800 s before the baseline's stamp, the Airflow clock {skew:+.0f} s from the local clock: check start unexpected", ok, checks
        )
        bench = slow_plan(skew)
        bench.plan()
        unchecked_walk(bench)
        result = bench.verdict()
        ok = has(result, "fail", "not one of the two named runs") and check_is(result, "runs_settled", "fail")
        tie(anchor, f"the same run, the Airflow clock {skew:+.0f} s from the local clock: the verdict fails runs_settled", ok, checks)
    bench = Bench()
    bench.api.no_date = True
    result = bench.plan()
    ok = result.word == "refused" and "Date" in result.reasons and not bench.baseline.exists()
    tie(anchor, "plan, the first Airflow reply holding no usable Date: refused, naming the server's time, and no baseline written", ok, checks)
    bench = Bench()
    walk(bench)
    base = json.loads(bench.baseline.read_text())
    runs_asked = [since for read, since in bench.api.windows if read == "runs"]
    audit_asked = {since for read, since in bench.api.windows if read.startswith("events")}
    window, last = base.get("airflow_window"), base.get("airflow_audit_id")
    ok = isinstance(window, str) and runs_asked[0] is None and all(since == window for since in runs_asked[1:])
    ok = ok and type(last) is int and audit_asked == {last} and [read for read, _since in bench.api.windows].count("newest") == 1
    ok = ok and {read for read, _since in bench.api.windows} == {"runs", "newest", *(f"events {name}" for name in pf.PAUSE_EVENTS)}
    tie(
        anchor,
        "plan stores the server's window start and the audit log's newest row ID in the baseline; check and verdict ask the runs for the window and every "
        "audit filter for the ID; plan asks the runs for no window and reads the newest ID once",
        ok,
        checks,
    )

    server_audit = "d6r2b_server_audit"
    for skew in (-3000.0, -303.0, 0.0, 303.0, 3000.0):
        bench = slow_plan(skew, False)
        bench.plan()
        paused_and_resumed(bench)
        unchecked_walk(bench)
        result = bench.verdict()
        ok = has(result, "fail", "paused during the test") and check_is(result, "no_pause", "fail")
        tie(
            server_audit, f"a pause 800 s after the window opened, the Airflow clock {skew:+.0f} s from the local clock: the verdict fails no_pause", ok, checks
        )
    bench = slow_plan(-3000.0, False)
    bench.plan()
    paused_and_resumed(bench)
    started = bench.begin()
    ok = started.word == "unexpected" and "paused during the test" in started.reasons
    tie(server_audit, "the same pause on a clock 3,000 s behind: check start unexpected", ok, checks)
    bench = slow_plan(-3000.0, False)
    bench.plan()
    result = bench.verdict()
    tie(server_audit, "a test with no pause on a clock 3,000 s behind: no_pause is not a fail (control)", result.checks()["no_pause"] is not False, checks)

    plan_window = "d6r2_plan_window"
    for count, word in ((100, "planned"), (101, "planned"), (1_000, "planned")):
        bench = Bench()
        old_audit_log(count)(bench)
        result = bench.plan()
        tie(
            plan_window,
            f"plan with {count} audit rows from before its last row on the patch_dag filter: {word}, the baseline written",
            result.word == word and bench.baseline.exists(),
            checks,
        )
    bench = Bench()
    old_audit_log(101)(bench)
    seen = walk(bench) if bench.plan().word == "planned" else {}
    ok = bool(seen) and seen["rerun"].word == "holds" and seen["verdict"].word == "pass"
    tie(plan_window, "a whole test with 101 audit rows from before the plan's last row: every check holds and the verdict passes", ok, checks)

    latest = "d6r2_latest_markers"
    for label, change, word in (
        (
            "a sibling version flagged latest and a sibling delete marker 4 s newer flagged not latest",
            sibling_rows(lambda r: sibling(r, 1, -5.0, latest=True), markers=(lambda r: sibling_marker(r, -1.0),)),
            "unproven",
        ),
        (
            "a sibling delete marker flagged latest and a sibling version 4 s newer flagged not latest",
            sibling_rows(lambda r: sibling(r, 1, -1.0), markers=(lambda r: {**sibling_marker(r, -5.0), "IsLatest": True},)),
            "unproven",
        ),
        (
            "a sibling version flagged latest and a sibling delete marker 4 s older flagged not latest (control)",
            sibling_rows(lambda r: sibling(r, 1, -1.0, latest=True), markers=(lambda r: sibling_marker(r, -5.0),)),
            "pass",
        ),
        (
            "a sibling delete marker flagged latest and a sibling version 4 s older flagged not latest (control)",
            sibling_rows(lambda r: sibling(r, 1, -5.0), markers=(lambda r: {**sibling_marker(r, -1.0), "IsLatest": True},)),
            "pass",
        ),
        (
            "a sibling version flagged latest and a sibling delete marker of its own second flagged not latest (control)",
            sibling_rows(lambda r: sibling(r, 1, 0.0, latest=True), markers=(lambda r: sibling_marker(r, 0.0),)),
            "pass",
        ),
    ):
        result = tampered(change)
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(latest, f"{label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)

    identity = "d6r2_audit_identity"
    for label, change, word in (
        ("a non-pause row of the patch_dag filter and an unpause row of the cli_dag_unpause filter under one ID", cross_filter_rows(True), "unproven"),
        ("the same two rows under distinct IDs (control)", cross_filter_rows(False), "pass"),
    ):
        result = tampered(change)
        ok = result.word == word and (word != "unproven" or not result.doc.get("fails"))
        tie(identity, f"{label}: {word}" + (", never pass or fail" if word == "unproven" else ""), ok, checks)
    return checks


CLOCK_STEPS = (-10.0, 10.0, -3.0, 3.0)  # steps of a clock, in seconds, that exceed the 2 s that the whole-second Date header and its rounding allow
CLOCK_JITTER = (-1.5, 1.5)  # steps within that allowance


def clock_bench(local: float = 0.0, skew: float = 0.0, aws: float = 0.0) -> Bench:
    """A test whose machine clock runs ``local`` seconds, the Airflow server's ``skew`` and the AWS services' ``aws`` ahead of the world's, from the start."""
    bench = Bench()
    bench.world.local, bench.api.skew, bench.world.aws_skew = local, skew, aws
    return bench


def unproven_by(result: Result, *fragments: str) -> bool:
    """An unproven result that fails nothing and names each fragment."""
    return result.word == "unproven" and not result.doc.get("fails") and all(fragment in result.reasons for fragment in fragments)


def foreign_stop(bench: Bench, when: float) -> None:
    """A StopTask call of another task, of another run, that carries the test's token, in CloudTrail at ``when`` (the task as the run X's, re-identified)."""
    own = bench.world.ecs.tasks[bench.world.jobs[X].arn]
    other = answered(own)
    other["taskArn"] = own["taskArn"].rsplit("/", 1)[0] + "/" + "d" * 32
    other.pop("startedBy", None)
    other["overrides"] = {"containerOverrides": [{"name": "publish", "environment": [{"name": "RUN_ID", "value": OTHER}]}]}
    bench.world.trail.add(when, OPERATOR, {"cluster": CLUSTER, "task": other["taskArn"], "reason": bench.token()}, task=other)


def echoing(echo: Any, *, drop: bool = False) -> Callable[[Bench], None]:
    """The run listing's producer reports ``echo`` as the window it read (or none at all with ``drop``), whatever it was asked."""

    def apply(bench: Bench) -> None:
        def changed(done: CompletedProcess[str]) -> CompletedProcess[str]:
            doc = json.loads(done.stdout)
            if drop:
                doc.pop("window_start")
            else:
                doc["window_start"] = echo
            return CompletedProcess(done.args, done.returncode, json.dumps(doc), done.stderr)

        bench.tamper["airflow"] = changed

    return apply


def type_twin(second: Any) -> Callable[[Bench], None]:
    """An audit row that the patch_dag filter answers with ``try_number`` 1 and the patch_dags filter with ``second`` (the same ID and event otherwise),
    read through the Airflow API's own reader."""

    def apply(bench: Bench) -> None:
        original = bench.api.events
        row = {"event_log_id": 300, "when": utc(bench.world.now).isoformat(), "event": "patch_dags_observer", "dag_id": pf.DAG, "extra": None}

        def events(pattern: str, **window: Any) -> list[Any]:
            rows = original(pattern, **window)
            if pattern in ("patch_dag", "patch_dags"):
                rows = [*rows, {**row, "try_number": 1 if pattern == "patch_dag" else second}]
            with mock.patch.object(AirflowApi, "request", return_value={"event_logs": rows, "total_entries": len(rows)}):
                found: list[Any] = AirflowApi(8080, "synthetic").events(pattern, **window)
            return found

        vars(bench.api)["events"] = events

    return apply


def design_six_round_three_sweep() -> Check:
    """Design 6 round 3: no clock is trusted. The Airflow server's and the AWS services' Date headers are read on every reply and compared with this machine's
    wall clock; an offset that moved more than 2 s from the plan's, or a server time earlier than an earlier reply's, makes the result unproven. CloudTrail's
    window and a lease's expiry are judged on the AWS server's time, never this machine's. A window that the listing reports must be the one asked for, an
    audit row's identity keeps its JSON types, and a Date header is read only in the one form that formats back to its text."""
    checks: Check = {}

    offset = "d6r3_clock_offset"
    for label, local, skew, aws in (
        ("aligned clocks (control)", 0.0, 0.0, 0.0),
        ("this machine's clock 20 s ahead from the start", 20.0, 0.0, 0.0),
        ("the Airflow server 303 s behind and AWS 45 s ahead from the start", 0.0, -303.0, 45.0),
        ("all three clocks apart from the start", -3000.0, 303.0, 17.0),
    ):
        bench = clock_bench(local, skew, aws)
        seen = walk(bench)
        ok = seen["plan"].word == "planned" and all(seen[step].word == "holds" for step in STEPS_CHECKED) and seen["verdict"].word == "pass"
        tie(offset, f"a whole test with {label}: every check holds and the verdict passes", ok, checks)
    for step in CLOCK_STEPS:
        bench = Bench()
        bench.plan()
        bench.world.sleep(2)
        bench.api.skew = step
        paused_and_resumed(bench)
        bench.world.extra_runs[OTHER] = ("failed", None)
        bench.world.run_updated[OTHER] = bench.api.server_now()
        unchecked_walk(bench)
        tie(
            offset,
            f"the Airflow server's clock {step:+.0f} s from the plan on, a pause and a foreign run recorded: the verdict is unproven",
            unproven_by(bench.verdict(), "Airflow"),
            checks,
        )
        tie(offset, f"the same step ({step:+.0f} s): check rerun is unproven", unproven_by(bench.check("rerun"), "Airflow"), checks)
    for step in CLOCK_JITTER:
        bench = Bench()
        bench.plan()
        bench.api.skew = step
        unchecked_walk(bench)
        tie(
            offset,
            f"the Airflow server's clock {step:+.1f} s from the plan on, within the 2 s allowance (control): the verdict passes",
            bench.verdict().word == "pass",
            checks,
        )
    for step in (*CLOCK_STEPS, 20.0, -20.0):
        bench = Bench()
        bench.plan()
        bench.world.aws_skew = step
        unchecked_walk(bench)
        result = bench.verdict()
        tie(offset, f"the AWS services' clock {step:+.0f} s from the plan on: the verdict is unproven", unproven_by(result, "AWS"), checks)
    bench = Bench()
    bench.plan()
    bench.world.aws_skew = 10.0
    tie(offset, "the AWS services' clock 10 s ahead: check start is unproven", unproven_by(bench.check("start"), "AWS"), checks)
    for step in CLOCK_JITTER:
        bench = Bench()
        bench.plan()
        bench.world.aws_skew = step
        unchecked_walk(bench)
        tie(
            offset,
            f"the AWS services' clock {step:+.1f} s from the plan on, within the allowance (control): the verdict passes",
            bench.verdict().word == "pass",
            checks,
        )
    for step in (20.0, -20.0):
        bench = Bench()
        bench.plan()
        bench.world.local = step
        unchecked_walk(bench)
        result = bench.verdict()
        tie(
            offset,
            f"this machine's clock {step:+.0f} s from the plan on: the verdict is unproven for both services",
            unproven_by(result, "Airflow", "AWS"),
            checks,
        )
        bench = Bench()
        bench.plan()
        bench.world.local = step
        tie(
            offset, f"this machine's clock {step:+.0f} s from the plan on: check start is unproven", unproven_by(bench.check("start"), "Airflow", "AWS"), checks
        )
    bench = Bench()
    bench.plan()
    bench.world.now -= 10.0
    tie(
        offset,
        "every clock 10 s back at once after the plan: check start is unproven, the server time earlier than the plan's",
        unproven_by(bench.check("start"), "earlier"),
        checks,
    )
    bench = Bench()
    bench.plan()
    bench.aws_date = lambda number: http_date(bench.world.now - number)
    tie(offset, "AWS replies whose Date goes back 1 s with each reply: check start is unproven", unproven_by(bench.check("start"), "AWS", "earlier"), checks)
    bench = Bench()
    bench.plan()

    def descending(done: CompletedProcess[str]) -> CompletedProcess[str]:
        doc = json.loads(done.stdout)
        doc["clock"] = [{**item, "date": http_date(bench.world.now - number)} for number, item in enumerate(doc["clock"])]
        return CompletedProcess(done.args, done.returncode, json.dumps(doc), done.stderr)

    bench.tamper["airflow"] = descending
    tie(
        offset,
        "Airflow replies whose Date goes back 1 s with each reply: check start is unproven",
        unproven_by(bench.check("start"), "Airflow", "earlier"),
        checks,
    )
    for label, text in (
        ("no Date header", None),
        ("a Date that is no HTTP date", "yesterday"),
        ("a Date with the wrong weekday", "Mon, 09 Dec 2026 10:00:00 GMT"),
    ):
        bench = Bench()
        bench.aws_date = lambda number, text=text: text
        result = bench.plan()
        tie(
            offset,
            f"plan, an AWS reply with {label}: refused, no baseline written",
            result.word == "refused" and "Date" in result.reasons and not bench.baseline.exists(),
            checks,
        )
        bench = Bench()
        bench.plan()
        bench.aws_date = lambda number, text=text: text
        tie(offset, f"check start, an AWS reply with {label}: unproven", unproven_by(bench.check("start"), "Date"), checks)
        bench = Bench()
        bench.plan()
        bench.aws_date = lambda number, text=text, world=bench.world: text if number == 3 else http_date(world.now)
        tie(offset, f"verdict, one later AWS reply with {label}: unproven", unproven_by(bench.verdict(), "Date"), checks)
    bench = Bench()
    bench.plan()
    bench.api.no_date = True
    tie(offset, "check start, the Airflow replies with no usable Date: unproven", unproven_by(bench.check("start"), "Date"), checks)

    trail = "d6r3_cloudtrail_window"
    for local, word in ((0.0, "fail"), (20.0, "fail"), (-20.0, "fail"), (3000.0, "fail"), (-3000.0, "fail")):
        bench = clock_bench(local)
        bench.plan()
        bench.world.sleep(30)
        unchecked_walk(bench)
        foreign_stop(bench, START + 4)
        result = bench.verdict()
        ok = result.word == word and check_is(result, "stop_in_publish", "fail")
        tie(
            trail,
            f"a foreign StopTask with the test's token 4 s after the plan, this machine's clock {local:+.0f} s from the world's: fails stop_in_publish",
            ok,
            checks,
        )
    for local in (0.0, -20.0, 20.0, -3000.0):
        bench = clock_bench(local)
        bench.plan()
        unchecked_walk(bench)
        foreign_stop(bench, START - 10)
        result = bench.verdict()
        tie(
            trail,
            f"a foreign StopTask 10 s before the plan, this machine's clock {local:+.0f} s from the world's: out of the window, the verdict passes",
            result.word == "pass",
            checks,
        )

    lease = "d6r3_lease_clock"
    for local in (0.0, 10.0, -10.0):  # this machine's clock is never read for a lease: its offset moves no decision
        for age, word in ((0.0, "refused"), (1000.0, "refused"), (21785.0, "planned")):
            bench = aged_lease_world(age, 0.0, local)
            result = bench.plan()
            ok = result.word == word and (word == "planned") == bench.baseline.exists()
            tie(lease, f"plan, a foreign lease {age:g} s old, this machine's clock {local:+.0f} s ahead: {word}", ok, checks)
        for age, word in ((0.0, "holds"), (1000.0, "not yet")):
            result = start_at_age(age, 0.0, local)
            ok = result.word == word and bool(result.doc.get("record")) == (word == "holds")
            tie(
                lease,
                f"check start, the lease {age:g} s old, this machine's clock {local:+.0f} s ahead: {word}"
                + (", the stop command printed" if word == "holds" else ", no stop command"),
                ok,
                checks,
            )

    echo = "d6r3_window_echo"
    for label, change in (
        ("null", echoing(None)),
        ("an older window", echoing("2020-01-01T00:00:00Z")),
        ("a later window", echoing("2099-01-01T00:00:00Z")),
        ("no window member", echoing(None, drop=True)),
    ):
        result = tampered(change)
        tie(echo, f"the run listing echoes {label} for the baseline's window: the verdict is unproven, never pass or fail", unproven_by(result), checks)
        bench = Bench()
        walk(bench, "first_branch", until="rerun")
        label_change = change
        label_change(bench)
        tie(echo, f"the same echo ({label}): check rerun is unproven", unproven_by(bench.check("rerun")), checks)
    bench = Bench()
    walk(bench, "first_branch", until="rerun")
    echoing(json.loads(bench.baseline.read_text())["airflow_window"])(bench)
    tie(echo, "the run listing echoes the baseline's own window (control): the verdict passes", bench.verdict().word == "pass", checks)
    for move in (False, True):
        bench = Bench()
        bench.plan()
        bench.world.sleep(2)
        paused_and_resumed(bench)
        bench.world.extra_runs[OTHER] = ("failed", None)
        bench.world.run_updated[OTHER] = bench.api.server_now()
        bench.world.sleep(5)
        later = written_utc(bench.world.now)
        unchecked_walk(bench)
        launched = bench.launch

        def launch(
            arguments: list[str], seconds: float, moved: bool = move, bench: Bench = bench, later: str = later, launched: Any = launched
        ) -> CompletedProcess[str]:
            if moved and "--since" in arguments:
                arguments = [*arguments]
                arguments[arguments.index("--since") + 1] = later
            return launched(arguments, seconds)

        vars(bench)["launch"] = launch
        result = bench.verdict()
        if move:
            tie(echo, "the launcher queries a later window than the baseline's and echoes it honestly: the verdict is unproven", unproven_by(result), checks)
        else:
            tie(
                echo,
                "the launcher queries the baseline's window (control): the verdict fails no_pause",
                result.word == "fail" and check_is(result, "no_pause", "fail"),
                checks,
            )

    types = "d6r3_audit_types"
    for label, second, word in (
        ("1 beside 1 (control)", 1, "pass"),
        ("1 beside true", True, "unproven"),
        ("1 beside 1.0", 1.0, "unproven"),
        ("1 beside 2", 2, "unproven"),
        ("1 beside null", None, "unproven"),
    ):
        bench = Bench()
        walk(bench, "first_branch", until="rerun")
        type_twin(second)(bench)
        result = bench.verdict()
        tie(
            types,
            f"one audit row ID answered with try_number {label} by two filters: {word}",
            result.word == word and (word != "unproven" or not result.doc.get("fails")),
            checks,
        )

    parser = "d6r3_date_parser"
    for label, dates, window in (
        ("a header that formats back to its text", ["Wed, 09 Dec 2026 10:00:00 GMT"], "2026-12-09T09:59:59Z"),
        ("a leap day of a leap year", ["Tue, 29 Feb 2028 00:00:00 GMT"], "2028-02-28T23:59:59Z"),
        ("a weekday that conflicts with the date", ["Mon, 09 Dec 2026 10:00:00 GMT"], None),
        ("year 0001", ["Mon, 01 Jan 0001 00:00:00 GMT"], None),
        ("a two-digit year", ["Wed, 09 Dec 26 10:00:00 GMT"], None),
        ("a year before 1970", ["Wed, 31 Dec 1969 23:59:59 GMT"], None),
        ("a day that is no date", ["Sat, 31 Feb 2026 10:00:00 GMT"], None),
        ("a leap day of no leap year", ["Mon, 29 Feb 2027 00:00:00 GMT"], None),
        ("second 60", ["Wed, 09 Dec 2026 10:00:60 GMT"], None),
        ("hour 24", ["Wed, 09 Dec 2026 24:00:00 GMT"], None),
        ("a lowercase weekday", ["wed, 09 Dec 2026 10:00:00 GMT"], None),
        ("a one-digit day", ["Wed, 9 Dec 2026 10:00:00 GMT"], None),
        ("a zone of UTC", ["Wed, 09 Dec 2026 10:00:00 UTC"], None),
        ("a numeric zone", ["Wed, 09 Dec 2026 10:00:00 +0000"], None),
        ("a trailing space", ["Wed, 09 Dec 2026 10:00:00 GMT "], None),
        ("a trailing line break", ["Wed, 09 Dec 2026 10:00:00 GMT\n"], None),
        ("Arabic-Indic digits", ["Wed, 09 Dec 2026 \u0661\u0660:00:00 GMT"], None),
        ("two Date headers", ["Wed, 09 Dec 2026 10:00:00 GMT", "Wed, 09 Dec 2026 10:00:00 GMT"], None),
        ("no Date header", [], None),
    ):
        tie(
            parser,
            f"a reply with {label}: " + ("the window opens a second before it" if window else "no window"),
            airflow_api.window_of(dates) == window,
            checks,
        )
    return checks


STEPS_CHECKED = ("start", "stop", "rerun")


def window_sweep(checks: Check) -> None:
    """Design 6: the audit log is placed by its row ID. A pause row at or below the plan's last row that a filter answers anyway is no row of the test,
    whatever its time; a pause row above it counts as a pause, whatever its time (before the window, or before the baseline's own stamp, which plan's reads
    took time to reach). The baseline's ID is ``design_six_round_three_b_sweep``."""
    window = "d6_window"
    before = {**RESUME_ROW, "event_log_id": 500, "when": "2099-01-01T00:00:00Z", "extra": '{"is_paused": true}'}
    result = tampered(audit_page(lambda rows: [*rows, before]))
    ok = result.word == "pass" and not result.doc.get("fails")
    tie(
        window,
        "a pause row at or below the plan's last row ID that the patch_dag filter answers anyway, stamped inside the test: not a row of the test",
        ok,
        checks,
    )
    old = {**RESUME_ROW, "event_log_id": 90_101, "when": "2000-01-01T00:00:00Z", "extra": '{"is_paused": true}'}
    result = tampered(audit_page(lambda rows: [*rows, old]))
    ok = has(result, "fail", "paused during the test") and check_is(result, "no_pause", "fail")
    tie(window, "a pause row above the plan's last row ID stamped in the year 2000: the verdict fails no_pause", ok, checks)

    def lead_pause(bench: Bench) -> None:
        stamped = datetime.strptime(json.loads(bench.baseline.read_text())["time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        row = {**RESUME_ROW, "event_log_id": 90_102, "when": (stamped - timedelta(seconds=300)).strftime("%Y-%m-%dT%H:%M:%SZ"), "extra": '{"is_paused": true}'}
        audit_page(lambda rows: [*rows, row])(bench)

    bench = slow_plan(0.0, False)
    walk(bench, "first_branch", until="rerun")
    lead_pause(bench)
    result = bench.verdict()
    ok = has(result, "fail", "paused during the test") and check_is(result, "no_pause", "fail")
    tie(window, "a pause row inside the window, before the baseline's stamp: the verdict fails no_pause", ok, checks)


def audit_id_of(bench: Bench) -> int:
    """The audit log's row ID after which the baseline reads its rows."""
    return int(json.loads(bench.baseline.read_text())["airflow_audit_id"])


def audit_echo(echo: Any, *, drop: bool = False, extra: list[dict[str, Any]] | None = None) -> Callable[[Bench], None]:
    """The run listing's producer reports ``echo`` as the audit log's last row ID it read after (or none at all with ``drop``), and with ``extra`` prints
    those pause rows besides, whatever it was asked."""

    def apply(bench: Bench) -> None:
        def changed(done: CompletedProcess[str]) -> CompletedProcess[str]:
            doc = json.loads(done.stdout)
            if drop:
                doc.pop("audit_id")
            else:
                doc["audit_id"] = echo
            doc["pause_events"] = [*doc["pause_events"], *(extra or [])]
            return CompletedProcess(done.args, done.returncode, json.dumps(doc), done.stderr)

        bench.tamper["airflow"] = changed

    return apply


def observers(first: int, last: int) -> list[dict[str, Any]]:
    """Rows of an event that is no pause event (``patch_dag_observer``, held by the patch_dag filter), newest first, from the ID ``first`` down to ``last``."""
    return [{**RESUME_ROW, "event": "patch_dag_observer", "event_log_id": number} for number in range(first, last - 1, -1)]


def reach_page(kind: str) -> Callable[[Bench], None]:
    """The patch_dag filter's page, through the Airflow API's own reader, of 100 rows of no pause event beside a total of 150 (or 100 for ``whole``): the
    oldest row is the baseline's last row (``reaches``), the row above it (``short``), the rows are out of order (``unordered``), two rows share an ID
    (``twice``), a row in the middle names no ID (``no_id``), or the page names every row of the filter (``whole``)."""

    def change(bench: Bench) -> None:
        last = audit_id_of(bench)

        def edit(pattern: str, rows: list[Any]) -> tuple[list[Any], int]:
            if pattern != "patch_dag":
                return rows, len(rows)
            page = observers(last + 100, last + 1) if kind in ("short", "whole") else observers(last + 99, last)
            if kind == "unordered":
                page[10], page[11] = page[11], page[10]
            if kind == "twice":
                page[11] = {**page[10]}
            if kind == "no_id":
                page[50] = {key: value for key, value in page[50].items() if key != "event_log_id"}
            return [*rows, *page], len(rows) + (100 if kind == "whole" else 150)

        audit_filter(edit)(bench)

    return change


def design_six_round_three_b_sweep() -> Check:
    """Design 6 round 3 completion step 3b: the audit log is placed by its own row ID, never by a time. Plan keeps the ID of the audit log's newest row;
    check and verdict judge every audit row above it as a row of the test, whatever its time, and a page that does not reach that ID, is not in order by ID
    or holds a row with no ID is unproven. Runs have no row ID in the API's reply, so their window stays the server's time (``known_limits``)."""
    checks: Check = {}
    finding = "d6r3b_audit_id"

    for step in (-10.0, -400.0, -3000.0):
        bench = Bench()
        bench.plan()
        bench.world.sleep(2)
        bench.api.skew = step
        paused_and_resumed(bench)
        bench.api.skew = 0.0
        unchecked_walk(bench)
        result = bench.verdict()
        ok = has(result, "fail", "paused during the test") and check_is(result, "no_pause", "fail")
        tie(
            finding,
            f"a pause and resume during a {step:+.0f} s step of the Airflow clock that is undone before the verdict: the verdict fails no_pause",
            ok,
            checks,
        )
        tie(finding, f"the same test ({step:+.0f} s): check rerun is unexpected", bench.check("rerun").word == "unexpected", checks)
    bench = Bench()
    bench.plan()
    bench.world.sleep(2)
    bench.api.skew = -400.0
    bench.world.set_paused(False)
    bench.api.skew = 0.0
    unchecked_walk(bench)
    tie(
        finding,
        "a resume alone during an undone -400 s step (control): the verdict is not a fail of no_pause",
        bench.verdict().checks()["no_pause"] is not False,
        checks,
    )

    gap = Bench()
    gap.plan()
    last = audit_id_of(gap)
    gap.world.events.append(
        {"event_log_id": last + 250, "when": "2000-01-01T00:00:00Z", "event": "patch_dag", "dag_id": pf.DAG, "extra": '{"is_paused": true}'}
    )
    unchecked_walk(gap)
    result = gap.verdict()
    ok = has(result, "fail", "paused during the test") and check_is(result, "no_pause", "fail")
    tie(
        finding,
        "a pause row 250 IDs after the plan's last row (the IDs between it and the plan's are not rows), stamped in 2000: the verdict fails no_pause",
        ok,
        checks,
    )
    bench = Bench()
    bench.plan()
    last = audit_id_of(bench)
    bench.world.events.append(
        {"event_log_id": last + 900, "when": "2000-01-01T00:00:00Z", "event": "patch_dag", "dag_id": pf.DAG, "extra": '{"is_paused": false}'}
    )
    unchecked_walk(bench)
    tie(finding, "a resume row 900 IDs after the plan's last row, stamped in 2000 (control): the verdict passes", bench.verdict().word == "pass", checks)
    bench = Bench()
    bench.plan()
    last = audit_id_of(bench)
    bench.world.events.append({"event_log_id": last, "when": "2099-01-01T00:00:00Z", "event": "patch_dag", "dag_id": pf.DAG, "extra": '{"is_paused": true}'})
    unchecked_walk(bench)
    tie(finding, "a pause row of the plan's last ID itself, stamped in 2099: not a row of the test, the verdict passes", bench.verdict().word == "pass", checks)

    for kind, word, why in (
        ("reaches", "pass", "100 rows on the page of 150, the oldest the plan's last row (control)"),
        ("whole", "pass", "the page holds every row of its filter and no row reaches the plan's last row (control)"),
        ("short", "unproven", "100 rows on the page of 150, the oldest one above the plan's last row"),
        ("unordered", "unproven", "100 rows on the page of 150 whose IDs are not in order, the oldest the plan's last row"),
        ("twice", "unproven", "100 rows on the page of 150 of which two share one ID, the oldest the plan's last row"),
        ("no_id", "unproven", "100 rows on the page of 150, one row in the middle names no ID, the oldest the plan's last row"),
    ):
        result = tampered(reach_page(kind))
        ok = result.word == "pass" if word == "pass" else unproven_by(result)
        tie(finding, f"the patch_dag filter answers {why}: {word}", ok, checks)

    bench = Bench()
    bench.plan()
    last = audit_id_of(bench)
    walked = walk(bench)
    tie(
        finding,
        "the baseline's audit row ID is the ID that the world's newest row had at the plan",
        last == EVENT_BASE + 1 and walked["verdict"].word == "pass",
        checks,
    )
    for label, change in (
        ("another ID than the one it was asked for", audit_echo(EVENT_BASE + 2)),
        ("an ID of 0", audit_echo(0)),
        ("a text for an ID", audit_echo("1001")),
        ("no ID member", audit_echo(None, drop=True)),
        ("a bool for an ID", audit_echo(True)),
    ):
        result = tampered(change)
        tie(finding, f"the listing reports {label}: unproven", unproven_by(result), checks)
    result = tampered(audit_echo(EVENT_BASE + 1))
    tie(finding, "the listing reports the ID it was asked for (control): the verdict passes", result.word == "pass", checks)
    for label, row_id in (("at the plan's last row", EVENT_BASE + 1), ("below the plan's last row", 5)):
        printed = {"id": row_id, "when": "2099-01-01T00:00:00Z", "event": "patch_dag", "dag_id": "synthetic_other_dag", "extra": None}
        result = tampered(audit_echo(EVENT_BASE + 1, extra=[printed]))
        tie(finding, f"the listing prints a row {label}: unproven, never pass", unproven_by(result), checks)

    bench = Bench()

    def newest_unread(*_: Any, **__: Any) -> int:
        raise AirflowApiError("GET /eventLogs: stand-in")

    vars(bench.api)["newest_event_id"] = newest_unread
    result = bench.plan()
    tie(
        finding,
        "plan whose newest audit row cannot be read: no baseline is written",
        result.word in ("refused", "unproven") and not bench.baseline.exists(),
        checks,
    )
    return checks


def design_five_sweep() -> Check:
    """Design 5 (fail closed): one completeness rule. Every record kind the verdict needs, read unread, malformed, duplicate or missing, on an otherwise
    passing run and on an otherwise failing run: the verdict is unproven, never pass and never fail; on the failing run the fault that the readable records
    show is listed as suspected by its check and count, with no received value."""
    checks: Check = {}
    finding = "d5_completeness"
    kinds = {kind for kind, _, _ in RECORD_VARIANTS}
    for kind in sorted(kinds):
        listed = {variant for named, variant, _ in RECORD_VARIANTS if named == kind}
        absent = {variant for named, variant in SWEEP_ABSENT if named == kind}
        tie(
            finding,
            f"{kind}: every variant is swept or named absent with its reason",
            listed | absent == {"unread", "malformed", "duplicate", "missing"},
            checks,
        )
    for kind, variant, change in RECORD_VARIANTS:
        result = tampered(change)
        ok = result.word == "unproven" and not result.doc.get("fails") and RECEIVED_MARKER not in result.text
        tie(finding, f"{kind}, {variant}, on an otherwise passing run: unproven, never pass or fail", ok, checks)
        fault, check = (foreign_take, "lease_history") if kind in ("run row", "audit log row") else (extra_run, "runs_settled")
        result = tampered(in_turn(fault, change))
        ok = has(result, SUSPECTED) and check_is(result, check, SUSPECTED) and RECEIVED_MARKER not in result.text and suspect_lines_closed(result)
        tie(finding, f"{kind}, {variant}, on an otherwise failing run ({check}): unproven, {check} suspected", ok, checks)

    probes = "d5_register_probes"
    for label, change, word, check, hidden in (
        ("the test's stop after the rerun's take, every record read (control)", late_stop, "fail", "stop_in_publish", ""),
        (
            "the test's stop after the rerun's take, an unread lease version before that take (round-6 Medium)",
            in_turn(late_stop, unread_before_y),
            SUSPECTED,
            "stop_in_publish",
            "",
        ),
        ("a pause and resume, every audit row whole (control)", paused_and_resumed, "fail", "no_pause", ""),
        (
            "a pause and resume whose audit rows lack their ID and event at the API's paged reader (round-6 High)",
            in_turn(
                paused_and_resumed,
                api_paged("events", lambda rows: ([{k: v for k, v in row.items() if k in ("dag_id", "when", "extra")} for row in rows], len(rows))),
            ),
            "unproven",
            "no_pause",
            "",
        ),
        ("summary totals below the manifests, every manifest read (control)", summary_totals("total-data-files"), "fail", "counts", ""),
        (
            "summary totals below the manifests, a sibling manifest whose data file is in another bucket",
            in_turn(summary_totals("total-data-files"), wrong_bucket_file_sibling),
            SUSPECTED,
            "counts",
            "",
        ),
        (
            "a pause and resume, a run row that is not an object at the API's paged reader",
            in_turn(paused_and_resumed, api_paged("runs", lambda rows: ([*rows, None], len(rows) + 1))),
            SUSPECTED,
            "no_pause",
            "",
        ),
        (
            "a pause and resume, a repeated run row at the API's paged reader",
            in_turn(paused_and_resumed, api_paged("runs", lambda rows: ([*rows, rows[0]], len(rows) + 1))),
            SUSPECTED,
            "no_pause",
            "",
        ),
        ("a data file with a received name that no object holds, every record read", received_file_name, "fail", "files_present", RECEIVED_MARKER),
        (
            "a data file with a received name that no object holds, an unread lease version",
            in_turn(received_file_name, unread_before_y),
            SUSPECTED,
            "files_present",
            RECEIVED_MARKER,
        ),
        ("a run with a received ID listed twice", received_run_twice, "unproven", "runs_settled", "gold_5ec2e7ed"),
    ):
        result = tampered(change)
        ok = (
            has(result, word)
            and (word == "unproven" or check_is(result, check, word))
            and not (hidden and hidden in result.text)
            and suspect_lines_closed(result)
        )
        tie(probes, f"{label}: {word}", ok and (word != "unproven" or not result.doc.get("fails")), checks)
    result = tampered(manifest_listed_twice)
    ok = has(result, "unproven", "a manifest is listed twice in the manifest list") and not result.doc.get("fails")
    tie(finding, "a manifest listed twice in its manifest list is a duplicate record: neither entry is read, never pass or fail", ok, checks)
    return checks | reply_sweep() | binding_sweep() | round_four_sweep() | round_five_sweep() | round_six_sweep()


def accepts(read: Callable[[Any], list[pf.Seen]], value: Any) -> bool:
    try:
        read(value)
    except pf.Unshaped:
        return False
    return True


def reads_arn(read: Callable[[Any], list[pf.Seen]], arn: str) -> bool:
    """Whether a source's parser takes ``arn`` as an ARN: it gives the ARN's partition."""
    try:
        return any(field == "partition" for field, _ in read(arn))
    except pf.Unshaped:
        return False


OTHER_MAIN = 999_999


PAUSE_ROW = {"id": 900, "when": "2099-01-01T00:00:00Z", "dag_id": pf.DAG, "extra": None}


def foreign_branch(bench: Bench) -> None:
    table = bench.world.tables[TABLES[1]]
    table.refs[MARKER] = table.refs[MAIN]
    bench.world.write(table)


LEASE_REPLAY_AGES = (0.0, 1.0, 100.0, 175.0)  # seconds of S3 time between the lease's write (LastModified) and a read of it (Date) that show it held
LEASE_EDGE_AGES = (176.0, 177.0, 1000.0, 21700.0, 21784.0)  # the ages that show it neither held nor expired
LEASE_EXPIRED_AGES = (21785.0, 21786.0, 30000.0)  # the ages after the longest lease that the job writes, its margin included


KNOWN_RACES = (
    (1, "the audit ID orders allocation and can hide a pause that takes effect after plan"),
    (2, "a full audit page can bypass the ID boundary check"),
    (3, "the CloudTrail event cutoff can still exclude a foreign stop"),
)


def s3_bench(local: float = 0.0, aws: float = 0.0) -> Bench:
    """A test whose AWS services' clock runs ``aws`` seconds ahead of the world's from the start, S3 stamping the lease's versions with it (the version of the
    baseline included), this machine's clock ``local`` ahead."""
    bench = clock_bench(local, 0.0, aws)
    bench.world.lease_skew = aws
    restamp(bench, aws)
    return bench


def aged_lease_world(age: float, aws: float = 0.0, local: float = 0.0) -> Bench:
    """A test whose lease is held by another run, written ``age`` seconds before the world's time on the AWS clock (``aws`` seconds ahead of the world's),
    with the job's own duration (the deadline, the step grace and the stop margin)."""
    bench = s3_bench(local, aws)
    bench.world.now -= age
    expiry = bench.world.now + DEADLINE + GRACE
    bench.world.bucket.put(
        LEASE_KEY, {"run_id": OTHER, "layer": "gold", "namespace": "gold", "token": "8" * 32, "expires_at": expiry, "expires_utc": pf.lease_utc(expiry)}
    )
    bench.world.now += age
    return bench


def restamp(bench: Bench, aws: float) -> None:
    """Every version of the lease, written before the AWS clock took its offset, as S3 stamps it: with the AWS clock."""
    rows = bench.world.bucket.history[LEASE_KEY]
    bench.world.bucket.history[LEASE_KEY] = [(version, modified + aws, body) for version, modified, body in rows]


def start_at_age(age: float, aws: float = 0.0, local: float = 0.0) -> Result:
    """Check start with the interrupted run's lease written ``age`` seconds ago by S3's clock (its LastModified against the Date of the read), the AWS
    clock ``aws`` seconds ahead of the world's and this machine's ``local``."""
    bench = s3_bench(local, aws)
    bench.plan()
    bench.start()
    until_lease(bench.world, X)
    bench.world.now = bench.world.bucket.history[LEASE_KEY][-1][1] - aws + age
    return bench.check("start")


def drop_lease_time(bench: Bench) -> None:
    """The GetObject answer of the current lease has no LastModified."""

    def drop(reply: dict[str, Any], keywords: dict[str, Any]) -> dict[str, Any]:
        return (
            {key: value for key, value in reply.items() if key != "LastModified"} if keywords.get("Key") == LEASE_KEY and "VersionId" not in keywords else reply
        )

    chained(bench, "get_object", drop)


def design_six_round_four_sweep() -> Check:
    """Design 6 round 4. The lease's expiry is written with the job's clock and the lease records no write time or length, so the verifier never compares
    it with S3's: it judges the lease by its age on S3's one clock (the reply's Date less the object's LastModified) against the shortest and the longest
    lease that the job writes. A lease younger than the shortest by a margin is held, one older than the longest by the margin is expired, any other is
    neither (not yet, refused). An error reply that proves a record absent is a reply read like any other: its Date is read strictly, its offset and its
    order are checked, and one without a usable Date proves nothing."""
    checks: Check = {}
    lease = "d6r4_lease_age"
    shortest, longest, margin = getattr(pf, "LEASE_MIN_SECONDS", None), getattr(pf, "LEASE_MAX_SECONDS", None), getattr(pf, "LEASE_MARGIN_SECONDS", None)
    tie(
        lease,
        "the shortest and the longest lease are the job's own (step grace and stop margin; with the gold deadline), the margin two allowances",
        (shortest, longest, margin) == (GRACE, DEADLINE + GRACE, 2 * pf.CLOCK_ALLOWANCE),
        checks,
    )
    root = Path(__file__).resolve().parents[2]
    source = (root / "scripts/lakehouse/layer_run.py").read_text()
    grace, stop = re.search(r"^STEP_GRACE_SECONDS = (\d+)", source, re.M), re.search(r"^LEASE_STOP_MARGIN_SECONDS = ([\d.]+)", source, re.M)
    deadline = json.loads((root / "config/orchestration/ecs_broker_jobs.json").read_text())["jobs"]["gold"]["deadline_seconds"]
    tie(
        lease,
        "the harness's lease length is layer_run's: STEP_GRACE_SECONDS and LEASE_STOP_MARGIN_SECONDS, and the gold job's deadline in ecs_broker_jobs.json",
        grace is not None and stop is not None and float(grace.group(1)) + float(stop.group(1)) == GRACE == shortest and deadline == DEADLINE,
        checks,
    )
    named = {name: [label for label in known_limits() if label.startswith(f"foreign actor race {number}, {name}")] for number, name in KNOWN_RACES}
    tie(
        lease,
        "known_limits names the three foreign-actor races of the round 3 register, each with the condition that the attended run has no other actor",
        all(len(texts) == 1 for texts in named.values())
        and all("no other actor on Airflow or the Gold job during the test" in texts[0] and "ingestion_retry" in texts[0] for texts in named.values()),
        checks,
    )
    for aws in (0.0, -10.0, 10.0, -3600.0, 3600.0):  # the reviewer's replay: S3's clock against the job's (the world's), from a few seconds to hours
        for past in (5.0, 1.0, 0.0, -1.0, -3.0):
            bench = s3_bench(0.0, aws)
            bench.plan()
            bench.start()
            until_lease(bench.world, X)
            held = bench.world.lease()
            if held is None:
                raise Untouched("the interrupted run holds no lease")
            bench.world.now = held["expires_at"] + past
            result = bench.check("start")
            tie(
                lease,
                f"check start, the lease {past:g} s past its expiry on the job's clock, S3's clock {aws:+.0f} s from it: not yet, no stop command",
                result.word == "not yet" and not result.doc.get("record"),
                checks,
            )
    for aws in (0.0, -10.0, 10.0):
        for local in (0.0, -10.0, 10.0):
            for age in LEASE_REPLAY_AGES:
                result = start_at_age(age, aws, local)
                tie(
                    lease,
                    f"check start, the lease {age:g} s old, the AWS clock {aws:+.0f} s, this machine's {local:+.0f} s: holds, the stop command printed",
                    result.word == "holds" and bool(result.doc.get("record", {}).get("stop_command")),
                    checks,
                )
    for aws in (0.0, -10.0, 10.0):
        for age in (*LEASE_EDGE_AGES, *LEASE_EXPIRED_AGES):
            result = start_at_age(age, aws)
            tie(
                lease,
                f"check start, the lease {age:g} s old, the AWS clock {aws:+.0f} s: not yet, no stop command (not shown held)",
                result.word == "not yet" and not result.doc.get("record"),
                checks,
            )
    for aws in (0.0, -10.0, 10.0):
        for age in (*LEASE_REPLAY_AGES, *LEASE_EDGE_AGES):
            for local in (0.0, 10.0):
                bench = aged_lease_world(age, aws, local)
                result = bench.plan()
                tie(
                    lease,
                    f"plan, a foreign lease {age:g} s old, the AWS clock {aws:+.0f} s: refused and no baseline written",
                    result.word == "refused" and not bench.baseline.exists(),
                    checks,
                )
        for age in LEASE_EXPIRED_AGES:
            bench = aged_lease_world(age, aws)
            result = bench.plan()
            tie(
                lease, f"plan, a foreign lease {age:g} s old, the AWS clock {aws:+.0f} s: planned", result.word == "planned" and bench.baseline.exists(), checks
            )
    for aws in (10.0, -10.0):  # the reviewer's second replay: a foreign holder with 5 s left on its own clock
        bench = s3_bench(0.0, aws)
        expiry = bench.world.now + 5
        bench.world.bucket.put(
            LEASE_KEY, {"run_id": OTHER, "layer": "gold", "namespace": "gold", "token": "8" * 32, "expires_at": expiry, "expires_utc": pf.lease_utc(expiry)}
        )
        result = bench.plan()
        tie(
            lease,
            f"plan, a foreign holder with 5 s left on its own clock, the AWS clock {aws:+.0f} s: refused and no baseline written",
            result.word == "refused" and not bench.baseline.exists(),
            checks,
        )
    for lag, word in ((0.0, "holds"), (3.0, "holds"), (4.0, "holds"), (5.0, "not yet"), (10.0, "not yet")):
        bench = s3_bench()
        bench.plan()
        bench.start()
        until_lease(bench.world, X)
        row = bench.world.bucket.history[LEASE_KEY][-1]
        bench.world.bucket.history[LEASE_KEY][-1] = (
            row[0],
            bench.world.now + lag,
            row[2],
        )  # written after the Date of the next read: a clock of S3's that disagrees with itself
        result = bench.check("start")
        tie(
            lease,
            f"check start, the lease's LastModified {lag:g} s after the Date of the reply that returned it: {word}"
            + (", no stop command" if word == "not yet" else ""),
            result.word == word and bool(result.doc.get("record")) == (word == "holds"),
            checks,
        )
    bench = s3_bench()
    bench.plan()
    bench.start()
    until_lease(bench.world, X)
    drop_lease_time(bench)
    result = bench.check("start")
    tie(
        lease,
        "check start, the lease answer has no LastModified: unproven, no stop command",
        result.word == "unproven" and not result.doc.get("record"),
        checks,
    )
    bench = aged_lease_world(1000.0)
    drop_lease_time(bench)
    result = bench.plan()
    tie(
        lease,
        "plan, a foreign lease whose answer has no LastModified: refused and no baseline written",
        result.word == "refused" and not bench.baseline.exists(),
        checks,
    )
    bench = Bench()
    drop_lease_time(bench)
    tie(lease, "plan, the baseline's released lease whose answer has no LastModified (control): planned", bench.plan().word == "planned", checks)

    absence = "d6r4_absence_clock"

    def errors(text: Callable[[float], str | None]) -> Callable[[Bench], None]:
        def apply(bench: Bench) -> None:
            bench.error_date = text

        return apply

    def behind(seconds: float) -> Callable[[float], str | None]:
        return lambda aws: http_date(aws + seconds)

    for label, text, word in (
        ("20 s behind", behind(-20.0), "unproven"),
        ("20 s ahead", behind(20.0), "unproven"),
        ("3 s ahead", behind(3.0), "unproven"),
        ("3 s behind", behind(-3.0), "unproven"),
        ("no Date header", lambda aws: None, "unproven"),
        ("an unreadable Date header", lambda aws: "yesterday", "unproven"),
        ("a Date header in the wrong form", lambda aws: http_date(aws).replace("GMT", "UTC"), "unproven"),
        ("the AWS time (control)", behind(0.0), "pass"),
    ):
        bench = Bench()
        bench.plan()
        errors(text)(bench)
        unchecked_walk(bench)
        result = bench.verdict()
        ok = result.word == word and (word == "pass" or (not result.doc.get("fails") and "clock" in result.reasons))
        tie(absence, f"the verdict, the 404 that shows a record absent with a Date {label}: {word}", ok, checks)
    bench = Bench()
    bench.plan()
    bench.world.sleep(5)
    errors(behind(-2.0))(bench)
    unchecked_walk(bench)
    result = bench.verdict()
    tie(
        absence,
        "the verdict, a 404 whose Date is 2 s behind the replies before it (an order the clock never takes back): unproven",
        unproven_by(result, "earlier"),
        checks,
    )
    for label, text in (("20 s behind", behind(-20.0)), ("no Date header", lambda aws: None)):
        bench = Bench()
        errors(text)(bench)
        result = bench.plan()
        tie(
            absence,
            f"plan, the 404 of a record that the plan reads absent with a Date {label}: refused and no baseline written",
            result.word == "refused" and not bench.baseline.exists(),
            checks,
        )
    bench = Bench()
    bench.plan()
    bench.world.sleep(2)
    unchecked_walk(bench)
    bench.error_date = behind(-20.0)
    bench.broken = {}
    head_failure("404")(bench)
    result = bench.verdict()
    tie(absence, "the verdict, the 404 that shows the rerun's data file gone, with a Date 20 s behind: unproven, never fail", unproven_by(result), checks)
    bench = Bench()
    bench.plan()
    unchecked_walk(bench)
    head_failure("404")(bench)
    result = bench.verdict()
    tie(
        absence,
        "the verdict, the 404 that shows the rerun's data file gone, with the AWS time (control): fail",
        result.word == "fail" and check_is(result, "files_present", "fail"),
        checks,
    )
    return checks


def retimed_lease(bench: Bench, left: float) -> None:
    """The current lease of the interrupted run, as the job wrote it with ``left`` seconds to its expiry on the job's own clock (its text agreeing)."""
    rows = bench.world.bucket.history[LEASE_KEY]
    version, modified, raw = rows[-1]
    expiry = bench.world.now + left
    document = {**json.loads(raw or b"{}"), "expires_at": expiry, "expires_utc": pf.lease_utc(expiry)}
    body = json.dumps(document).encode()
    bench.world.bucket.objects[LEASE_KEY] = body
    rows[-1] = (version, modified, body)
    bench.world.jobs[X].expires = expiry


def lease_flow(aws: float, left: float | None) -> tuple[Result, Result, Result]:
    """The operator's walk with S3's clock ``aws`` seconds ahead of the job's and the lease's expiry ``left`` seconds ahead of the job's own clock when it was
    written (None: as the job writes it): check start, check stop and the verdict."""
    bench = s3_bench(0.0, aws)
    if bench.plan().word != "planned":
        raise Untouched("the plan was refused")
    bench.start()
    until_lease(bench.world, X)
    if left is not None:
        retimed_lease(bench, left)
    started = bench.check("start")
    bench.stop()
    stopped = bench.check("stop")
    bench.rerun()
    until_lease(bench.world, Y)
    settle(bench.world)
    return started, stopped, bench.verdict()


def expiry_reads(source: str) -> list[int]:
    """The line of every read of a lease's ``expires_at`` in ``source`` (a subscript, a ``get`` or an attribute) that is not an argument of ``lease_utc``, the
    one read that checks the expiry's own text: a comparison or a sum with it would set the job's clock against another clock."""
    tree = ast.parse(source)
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}

    def reads(node: ast.AST) -> bool:
        if isinstance(node, ast.Subscript):
            return isinstance(node.slice, ast.Constant) and node.slice.value == "expires_at"
        if isinstance(node, ast.Call):
            return (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "get"
                and bool(node.args)
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "expires_at"
            )
        return isinstance(node, ast.Attribute) and node.attr == "expires_at"

    def inside_text_check(node: ast.AST) -> bool:
        above = parents.get(node)
        while above is not None:
            if isinstance(above, ast.Call) and isinstance(above.func, ast.Name) and above.func.id == "lease_utc":
                return True
            above = parents.get(above)
        return False

    return [node.lineno for node in ast.walk(tree) if isinstance(node, ast.expr) and reads(node) and not inside_text_check(node)]


def design_six_round_five_sweep() -> Check:
    """Design 6 round 5. A lease's expiry is the job's clock and the lease records no write time or length, so no read of it is set against any other clock:
    the lease history takes a version as held when it is a whole lease of this layer and namespace (its expiry text is its expiry), and check start, check
    stop and the verdict agree whatever S3's clock reads. A lease read with no LastModified is a gap of the record, so a fault beside it never makes the
    check unexpected. known_limits states the lease bounds as the code has them and the scheduled DAGs that lead to the gold DAG."""
    checks: Check = {}
    clock = "d6r5_lease_clock"
    for aws in (
        0.0,
        500.0,
        -500.0,
        22000.0,
        -22000.0,
    ):  # the reviewer's replay: S3's clock far from the job's, the lease short or full or already past its expiry
        for left in (None, 380.0, 1.0, -100.0):
            started, stopped, verdict = lease_flow(aws, left)
            span = "as the job writes it" if left is None else f"{left:g} s left on the job's own clock"
            unjudged = {name for name, value in verdict.checks().items() if value is not True}
            tie(
                clock,
                f"S3's clock {aws:+.0f} s from the job's, the lease {span}: check start holds and prints the stop, check stop holds, the lease history holds"
                + (", the verdict passes" if aws == 0 else " (the verdict's only fault is the snapshot times, which are the job's clock: a recorded limit)"),
                started.word == "holds"
                and bool(started.doc.get("record", {}).get("stop_command"))
                and stopped.word == "holds"
                and verdict.checks()["lease_history"] is True
                and (verdict.word == "pass" if aws == 0 else unjudged <= {"snapshot_times"}),
                checks,
            )
    for fields, label in (
        ({"expires_at": 1.0, "expires_utc": "1970-01-01T00:00:01Z"}, "a held lease version whose expiry is long before its write"),
        ({"expires_at": 4e9, "expires_utc": pf.lease_utc(4e9)}, "a held lease version whose expiry is far after its write"),
    ):
        result = tampered(partial(lambda b, changes: held_version(b, **changes), changes=fields))
        tie(
            clock,
            f"{label} (the job's clock is set against no other): the lease history holds and the verdict passes",
            result.word == "pass" and result.checks()["lease_history"] is True,
            checks,
        )
    result = tampered(lambda b: held_version(b, expires_utc="2001-01-01T00:00:00Z"))
    tie(
        clock,
        "a held lease version whose expiry time and its text disagree: fail on the lease history",
        has(result, "fail") and result.checks()["lease_history"] is False,
        checks,
    )
    root = Path(__file__).resolve().parents[2]
    source = (root / "scripts/lakehouse/publish_fault_test.py").read_text()
    tie(
        clock,
        "the verifier reads a lease's expires_at only as an argument of lease_utc (its text check): in no comparison and no sum",
        expiry_reads(source) == [],
        checks,
    )
    tie(
        clock,
        "the reader finds a comparison of expires_at with a modification time and a read through get (control for the scan above)",
        len(expiry_reads('def f(doc, written):\n    return doc["expires_at"] > written\n')) == 1
        and len(expiry_reads('def f(doc):\n    return doc.get("expires_at", 0) - 1\n')) == 1
        and expiry_reads('def f(doc):\n    return doc["expires_utc"] == lease_utc(doc["expires_at"])\n') == [],
        checks,
    )

    gap = "d6r5_lease_gap"

    def no_time(bench: Bench) -> None:
        bench.plan()
        bench.start()
        until_lease(bench.world, X)
        bench.check("start")  # the operator's stop command, which the later fault cases run
        drop_lease_time(bench)

    def beside_fault(label: str, change: Callable[[Bench], object]) -> None:
        bench = s3_bench()
        no_time(bench)
        change(bench)
        result = bench.check("start")
        reasons = result.doc.get("reasons", [])
        tie(
            gap,
            f"check start, the lease answer has no LastModified{label}: unproven, no stop command, the lease's gap named",
            result.word == "unproven"
            and not result.doc.get("record")
            and bool(reasons)
            and reasons[0] == pf.LEASE_UNREAD
            and reasons.count(pf.LEASE_UNREAD) == 1,
            checks,
        )

    beside_fault(" and nothing else is wrong", lambda bench: None)
    beside_fault(" and the rerun is already started", lambda bench: bench.rerun())
    beside_fault(" and the task of the run has already stopped", lambda bench: bench.stop())
    bench = s3_bench()
    bench.plan()
    bench.start()
    until_lease(bench.world, X)
    result = bench.check("start")
    tie(
        gap,
        "check start, the lease answer has its LastModified (control): holds, the stop command printed",
        result.word == "holds" and bool(result.doc.get("record")),
        checks,
    )

    text = "d6r5_limit_text"
    low, high = pf.LEASE_MIN_SECONDS - pf.LEASE_MARGIN_SECONDS, pf.LEASE_MAX_SECONDS + pf.LEASE_MARGIN_SECONDS
    held = {"run_id": X}
    for age, expected in (
        (low - 0.1, "held"),
        (low, "edge"),
        (low + 1.0, "edge"),
        (high - 1.0, "edge"),
        (high, "edge"),
        (high + 0.1, "expired"),
        (-4.0, "held"),
        (-4.1, "edge"),
    ):
        tie(
            text,
            f"a lease {age:g} s old on S3's clock is {expected} (the bounds known_limits states: {low:,.0f} s to {high:,.0f} s both neither held nor expired)",
            pf.lease_state(held, 1_000_000.0, 1_000_000.0 - age) == expected,
            checks,
        )
    limits = known_limits()
    bounds = [label for label in limits if label.startswith("the clocks of ECS, S3 and CloudTrail are one service here")]
    tie(
        text,
        "known_limits states the lease bounds as lease_state has them: held below the shortest less the margin, neither from it to the longest plus the margin "
        "(both included) and expired above that",
        len(bounds) == 1
        and f"younger than {low:,.0f} s is held" in bounds[0]
        and f"from {low:,.0f} s to {high:,.0f} s (both included) is neither held nor expired" in bounds[0]
        and f"older than {high:,.0f} s is expired" in bounds[0]
        and f"{LEASE_EDGE_AGES[0]:,.0f}" == f"{low:,.0f}"
        and f"{LEASE_EDGE_AGES[-1]:,.0f}" == f"{high:,.0f}"
        and "older than 176 s and younger than 21,785 s" not in bounds[0],
        checks,
    )
    dags = {name: (root / "dags" / f"{name}.py").read_text() for name in ("ingestion_retry_dag", "pipeline_dag")}
    chain = (
        "start_pipeline" in dags["ingestion_retry_dag"]
        and "pipeline_dag" in dags["ingestion_retry_dag"]
        and re.search(r'\("gold", "gold_transform_dag", ', dags["pipeline_dag"]) is not None
    )
    tie(
        text,
        "the DAG files hold the chain that known_limits names: ingestion_retry_dag starts pipeline_dag, whose stages end in gold_transform_dag",
        chain,
        checks,
    )
    for number, name in KNOWN_RACES:
        race = [label for label in limits if label.startswith(f"foreign actor race {number}, {name}")]
        tie(
            text,
            f"known_limits, foreign actor race {number}: the scheduled ingestion and ingestion_retry DAGs can lead to gold_transform_dag runs (ingestion_retry "
            "through pipeline_dag), the attended run must not overlap any scheduled ingestion, ingestion_retry or pipeline run",
            len(race) == 1
            and all(
                words in race[0]
                for words in (
                    "can lead to gold_transform_dag runs",
                    "ingestion_retry_dag's last retry day starts pipeline_dag",
                    "must not overlap any scheduled ingestion, ingestion_retry or pipeline run",
                    "no other actor on Airflow or the Gold job during the test",
                )
            )
            and "neither the gold DAG nor its job" not in race[0],
            checks,
        )
    return checks


def s3_clock_bench(s3_skew: float = 0.0, job_skew: float = 0.0) -> Bench:
    """A bench whose S3/AWS service clock runs ``s3_skew`` s ahead of world.now and whose job clock (snapshot timestamp-ms) runs ``job_skew`` s ahead."""
    bench = clock_bench(0.0, 0.0, s3_skew)
    bench.world.s3_skew = s3_skew
    bench.world.job_skew = job_skew
    rows = bench.world.bucket.history[LEASE_KEY]
    bench.world.bucket.history[LEASE_KEY] = [(v, m + s3_skew, b) for v, m, b in rows]
    for tbl in (*TABLES, RUNS_TABLE):
        for key, hist in list(bench.world.bucket.history.items()):
            if key.startswith(f"lakehouse/gold/{tbl}/"):
                bench.world.bucket.history[key] = [(v, m + s3_skew, b) for v, m, b in hist]
    return bench


def first_holder_key(bench: Bench, table_name: str, snapshot_id: int) -> str:
    """The key of the first metadata file in ``table_name``'s history that holds ``snapshot_id``."""
    table = bench.world.tables[table_name]
    base = f"lakehouse/gold/{table_name}"
    for version in range(table.version):
        key = f"{base}/metadata/{meta_name(table_name, version)}"
        doc = json.loads(bench.world.bucket.objects[key])
        if any(item["snapshot-id"] == snapshot_id for item in doc["snapshots"]):
            return key
    raise Untouched(f"snapshot {snapshot_id} not found in metadata history of {table_name}")


def walked_metadata_keys(bench: Bench) -> set[str]:
    """The metadata files that placing the test's snapshots must read: for each table with a snapshot that the baseline does not hold, from the current file
    back to the file before the first one that holds any such snapshot."""
    base = json.loads(bench.baseline.read_text())
    found: set[str] = set()
    for name, table in bench.world.tables.items():
        shot = base["runs_table"] if name == base["runs_name"] else base["tables"][name]
        new = [item.snapshot_id for item in table.snapshots if str(item.snapshot_id) not in shot["parents"]]
        if not new:
            continue
        keys = [f"lakehouse/gold/{name}/metadata/{meta_name(name, version)}" for version in range(table.version)]
        first = min(keys.index(first_holder_key(bench, name, snapshot_id)) for snapshot_id in new)
        found |= set(keys[first - 1 :])
    return found


def expected_version_keys(bench: Bench) -> set[str]:
    """The keys whose version history a clean verdict reads, from the fixture: the lease, the data files that main holds, the manifest list and the
    manifests of each snapshot that the baseline does not hold, and the walked metadata files."""
    base = json.loads(bench.baseline.read_text())
    keys = {LEASE_KEY} | walked_metadata_keys(bench)
    for name, table in bench.world.tables.items():
        shot = base["runs_table"] if name == base["runs_name"] else base["tables"][name]
        folder = f"lakehouse/gold/{name}"
        by_id = {item.snapshot_id: item for item in table.snapshots}
        carried = {item.snapshot_id: bench.world.lineage(table, item) if table.append else [item] for item in table.snapshots}
        live = carried[by_id[table.refs[MAIN]].snapshot_id]
        keys |= {f"{folder}/data/s{item.snapshot_id}-{index}.parquet" for item in live for index in range(item.files)}
        for snapshot_id in (item for item in by_id if str(item) not in shot["parents"]):
            keys.add(f"{folder}/metadata/snap-{snapshot_id}-1.avro")
            keys |= {f"{folder}/metadata/{item.snapshot_id}-m0.avro" for item in carried[snapshot_id]}
    return keys


def current_data_file(bench: Bench, table: str = TABLES[0]) -> str:
    return f"lakehouse/gold/{table}/data/s{bench.world.tables[table].refs[MAIN]}-0.parquet"


def restamp_s3(bench: Bench, key: str, when: float) -> None:
    """Set the S3 modification time of the current version of ``key`` to ``when`` (S3 clock seconds)."""
    rows = bench.world.bucket.history[key]
    version, _mod, body = rows[-1]
    rows[-1] = (version, when, body)


def design_six_round_six_sweep() -> Check:
    """Design 6 round 6: version history for files/manifests, late upload and snapshot_times on S3's clock."""
    checks: Check = {}
    same = "d6r6_same_clock"
    vh = "d6r6_version_history"
    st = "d6r6_snapshot_times"

    # Case 1: Clean run, file and manifest in the same S3 second, snapshot stamp 0.76 s before the file's time -> pass.
    b1 = s3_clock_bench(s3_skew=0.0, job_skew=-0.76)
    seen1 = walk(b1)
    tie(
        same,
        "case 1: clean run, file and manifest in the same S3 second, snapshot stamp 0.76 s before file S3 time: pass",
        seen1["plan"].word == "planned" and all(seen1[s].word == "holds" for s in STEPS_CHECKED) and clean(seen1["verdict"]),
        checks,
    )

    # Case 2: The four archived skew probes (job clock -30, -40, +60, +30 s): never pass when faults, pass when clean.
    # Probe A (replaced data file, -30 s S3 skew / +30 s job skew ahead, and also -30 s job skew)
    for label, s3_sk, job_sk in (("AWS/S3 skew -30 s", -30.0, 0.0), ("job skew -30 s", 0.0, -30.0)):
        probe_a = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        probe_a.plan()
        probe_a.start()
        until_lease(probe_a.world, X)
        probe_a.check("start")
        advance_to(probe_a.world, "first_branch")
        probe_a.world.now += 40.0
        probe_a.stop()
        probe_a.rerun()
        until_lease(probe_a.world, Y)
        settle(probe_a.world)
        rows = probe_a.world.bucket.history[LEASE_KEY]
        v, m, raw = rows[-1]
        rows[-1] = (v, m + 45.0, raw)
        t = probe_a.world.tables[RUNS_TABLE]
        head = t.refs[MAIN]
        target_key = f"lakehouse/gold/{RUNS_TABLE}/data/s{head}-0.parquet"
        body = probe_a.world.bucket.objects[target_key]
        probe_a.world.now += 10.0
        probe_a.world.bucket.put(target_key, body)
        ra = probe_a.verdict()
        tie(
            vh,
            f"case 2 probe A (replaced data file, {label}): never pass, fail files_present",
            never_pass(ra) and ra.word == "fail" and check_is(ra, "files_present", "fail"),
            checks,
        )
        probe_a_clean = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        tie(same, f"case 2 probe A clean ({label}): pass", clean(walk(probe_a_clean)["verdict"]), checks)

    # Probe B (reuse_x, -40 s S3 skew / -40 s job skew)
    for label, s3_sk, job_sk in (("AWS/S3 skew -40 s", -40.0, 0.0), ("job skew -40 s", 0.0, -40.0)):
        bb = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        bb.world.plant = {"reuse_x"}
        bb.plan()
        bb.start()
        until_lease(bb.world, X)
        bb.check("start")
        advance_to(bb.world, "first_branch")
        retimed_lease(bb, 15.0)
        bb.stop()
        bb.rerun()
        until_lease(bb.world, Y)
        settle(bb.world)
        rows = bb.world.bucket.history[LEASE_KEY]
        v, m, raw = rows[-1]
        rows[-1] = (v, m + 40.0, raw)
        rb = bb.verdict()
        tie(
            st,
            f"case 2 probe B (reuse_x, {label}): never pass, fail snapshot_times",
            never_pass(rb) and rb.word == "fail" and check_is(rb, "snapshot_times", "fail"),
            checks,
        )
        bb_clean = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        tie(same, f"case 2 probe B clean ({label}): pass", clean(walk(bb_clean)["verdict"]), checks)

    # Probe C (commit after release, +60 s S3 skew / +60 s job skew)
    for label, s3_sk, job_sk in (("AWS/S3 skew +60 s", 60.0, 0.0), ("job skew +60 s", 0.0, 60.0)):
        bc = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        bc.plan()
        bc.start()
        until_lease(bc.world, X)
        bc.check("start")
        bc.world.now += 70.0
        advance_to(bc.world, "first_branch")
        bc.stop()
        bc.rerun()
        until_lease(bc.world, Y)
        bc.world.now += 80.0
        settle(bc.world)
        rows = bc.world.bucket.history[LEASE_KEY]
        v, m, raw = rows[-1]
        rows[-1] = (v, m - 40.0, raw)
        rc = bc.verdict()
        tie(
            st,
            f"case 2 probe C (commit after release, {label}): never pass, fail snapshot_times",
            never_pass(rc) and rc.word == "fail" and check_is(rc, "snapshot_times", "fail"),
            checks,
        )
        bc_clean = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        tie(same, f"case 2 probe C clean ({label}): pass", clean(walk(bc_clean)["verdict"]), checks)

    # Probe D (branch after stop, +30 s S3 skew and -30 s job skew so job stamp lies between take and stop)
    for label, s3_sk, job_sk in (("AWS/S3 skew +30 s, job skew -30 s", 30.0, -30.0), ("job skew +30 s", 0.0, 30.0)):
        bd = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        bd.plan()
        bd.start()
        until_lease(bd.world, X)
        bd.check("start")
        bd.world.now += 70.0
        advance_to(bd.world, "first_branch")
        bd.world.now += 40.0
        bd.stop()
        x_stop_s3 = bd.world.ecs.tasks[bd.world.jobs[X].arn]["stoppedAt"].timestamp()
        t = bd.world.tables[TABLES[0]]
        held = t.refs[f"publish_{X}"]
        holder = first_holder_key(bd, TABLES[0], held)
        restamp_s3(bd, holder, x_stop_s3 + 10.0)
        bd.rerun()
        until_lease(bd.world, Y)
        settle(bd.world)
        rd = bd.verdict()
        tie(
            st,
            f"case 2 probe D (branch after stop, {label}): never pass, fail snapshot_times",
            has(rd, "fail", "after its task stopped") and check_is(rd, "snapshot_times", "fail"),
            checks,
        )
        bd_clean = s3_clock_bench(s3_skew=s3_sk, job_skew=job_sk)
        tie(same, f"case 2 probe D clean ({label}): pass", clean(walk(bd_clean)["verdict"]), checks)

    # Case 3: First upload +1, +250, +999 ms after its manifest in the same S3 second -> pass (accepted limit); >= 1 s after -> fail files_present.
    for offset_ms in (1, 250, 999):
        b3 = s3_clock_bench(s3_skew=0.0, job_skew=-0.76)
        walk(b3, until="rerun")
        _, manifest_key = manifest_keys(b3, TABLES[0])
        data_key = current_data_file(b3, TABLES[0])
        m_lm = float(int(b3.world.bucket.history[manifest_key][-1][1]))
        restamp_s3(b3, manifest_key, m_lm)
        restamp_s3(b3, data_key, m_lm + offset_ms / 1000.0)
        r3 = b3.verdict()
        tie(
            same,
            f"case 3: accepted limit (first upload +{offset_ms} ms after manifest in the same S3 second is not detected): pass",
            clean(r3),
            checks,
        )
    for offset_ms in (1000, 1500):
        b3f = s3_clock_bench(s3_skew=0.0, job_skew=2.0)  # job clock +2 s ahead so old job-clock rule would falsely pass +1000 ms
        walk(b3f, until="rerun")
        _, manifest_key = manifest_keys(b3f, TABLES[0])
        data_key = current_data_file(b3f, TABLES[0])
        m_lm = float(int(b3f.world.bucket.history[manifest_key][-1][1]))
        restamp_s3(b3f, manifest_key, m_lm)
        restamp_s3(b3f, data_key, m_lm + offset_ms / 1000.0)
        r3f = b3f.verdict()
        tie(
            same,
            f"case 3: first upload +{offset_ms} ms (at least 1 s after manifest second): fail files_present",
            has(r3f, "fail", "written after the snapshot that added") and check_is(r3f, "files_present", "fail"),
            checks,
        )

    # Case 4: Replaced file (2 versions), file put back after delete marker, incomplete/error listing, multi-page listing.
    def replace_same_second(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        _, manifest_key = manifest_keys(bench, TABLES[0])
        m_lm = float(int(bench.world.bucket.history[manifest_key][-1][1]))
        bench.world.bucket.put(key, bench.world.bucket.objects[key])
        restamp_s3(bench, key, m_lm)

    r4_rep = tampered(replace_same_second)
    tie(
        vh,
        "case 4: a replaced data file (two versions, same bytes and same S3 second): fail files_present",
        has(r4_rep, "fail", "written after the snapshot that added") and check_is(r4_rep, "files_present", "fail"),
        checks,
    )

    def put_back_after_marker(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        _, manifest_key = manifest_keys(bench, TABLES[0])
        m_lm = float(int(bench.world.bucket.history[manifest_key][-1][1]))
        body = bench.world.bucket.objects[key]
        bench.world.bucket.delete(key)
        restamp_s3(bench, key, m_lm)
        bench.world.bucket.put(key, body)
        restamp_s3(bench, key, m_lm)

    r4_del = tampered(put_back_after_marker)
    tie(
        vh,
        "case 4: a data file put back after a delete marker (same bytes and same S3 second): fail files_present",
        has(r4_del, "fail", "written after the snapshot that added") and check_is(r4_del, "files_present", "fail"),
        checks,
    )

    def one_version_and_marker(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        _, manifest_key = manifest_keys(bench, TABLES[0])
        m_lm = float(int(bench.world.bucket.history[manifest_key][-1][1]))
        bench.world.bucket.history[key].insert(0, ("version-marker-0", m_lm, None))

    r4_one_dm = tampered(one_version_and_marker)
    tie(
        vh,
        "case 4: a data file with one version and a delete marker (same S3 second): fail files_present",
        has(r4_one_dm, "fail", "written after the snapshot that added") and check_is(r4_one_dm, "files_present", "fail"),
        checks,
    )

    def data_listing_error(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        bench.denied["list_object_versions"] = lambda _a, kw: kw.get("Prefix") == key

    r4_err = tampered(data_listing_error)
    tie(
        vh,
        "case 4: data file version listing answers AccessDenied: unproven",
        unproven_by(r4_err, "data files") and r4_err.checks()["files_present"] is None,
        checks,
    )

    def data_listing_truncated(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        bench.tamper["list_object_versions"] = lambda reply, kw: {**reply, "IsTruncated": True} if kw.get("Prefix") == key else reply

    r4_trunc = tampered(data_listing_truncated)
    tie(
        vh,
        "case 4: data file version listing cannot be completed (truncated without markers): unproven",
        unproven_by(r4_trunc, "data files") and r4_trunc.checks()["files_present"] is None,
        checks,
    )

    def split_version_pages(bench: Bench, key: str) -> None:
        original = bench.world.bucket.list_object_versions

        def paged(**kw: Any) -> dict[str, Any]:
            whole = original(Bucket=kw["Bucket"], Prefix=kw["Prefix"])
            if kw.get("Prefix") != key:
                return whole
            rows = whole.get("Versions", [])
            if "KeyMarker" not in kw:
                head = rows[:1]
                last = head[-1]
                return {
                    **whole,
                    "Versions": head,
                    "IsTruncated": True,
                    "NextKeyMarker": last["Key"],
                    "NextVersionIdMarker": last["VersionId"],
                }
            return {
                **whole,
                "Versions": rows[1:],
                "IsTruncated": False,
                "KeyMarker": kw["KeyMarker"],
                "VersionIdMarker": kw["VersionIdMarker"],
            }

        vars(bench.world.bucket)["list_object_versions"] = paged

    def data_listing_multipage_replaced(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        _, manifest_key = manifest_keys(bench, TABLES[0])
        m_lm = float(int(bench.world.bucket.history[manifest_key][-1][1]))
        bench.world.bucket.put(key, bench.world.bucket.objects[key])
        restamp_s3(bench, key, m_lm)
        split_version_pages(bench, key)

    r4_mp_fail = tampered(data_listing_multipage_replaced)
    tie(
        vh,
        "case 4: replaced data file split across 2 list_object_versions pages: fail files_present",
        has(r4_mp_fail, "fail", "written after the snapshot that added") and check_is(r4_mp_fail, "files_present", "fail"),
        checks,
    )

    def data_listing_multipage_clean(bench: Bench) -> None:
        key = current_data_file(bench, TABLES[0])
        bench.world.bucket.put(key + ".sibling", b"other")

        split_version_pages(bench, key)

    r4_mp_ok = tampered(data_listing_multipage_clean)
    tie(
        vh,
        "case 4: clean data file with a sibling key across 2 list_object_versions pages: pass",
        clean(r4_mp_ok),
        checks,
    )

    # Case 5: Manifest or manifest list of a new snapshot with two versions -> fail files_present naming the manifest.
    for label, pick in (
        ("main manifest", lambda b: manifest_keys(b, TABLES[0])[1]),
        ("main manifest list", lambda b: manifest_keys(b, TABLES[0])[0]),
        (
            "interrupted branch manifest list",
            lambda b: f"lakehouse/gold/{TABLES[0]}/metadata/snap-{b.world.tables[TABLES[0]].refs[f'publish_{X}']}-1.avro",
        ),
        ("interrupted branch manifest", lambda b: f"lakehouse/gold/{TABLES[0]}/metadata/{b.world.tables[TABLES[0]].refs[f'publish_{X}']}-m0.avro"),
    ):

        def two_versions_meta(bench: Bench, selector: Callable[[Bench], str] = pick) -> None:
            k = selector(bench)
            bench.world.bucket.put(k, bench.world.bucket.objects[k])

        r5 = tampered(two_versions_meta)
        tie(
            vh,
            f"case 5: {label} of a new snapshot with two versions: fail files_present",
            r5.word == "fail" and check_is(r5, "files_present", "fail") and "manifest" in r5.reasons,
            checks,
        )

    def manifest_listing_error(bench: Bench) -> None:
        _, mk = manifest_keys(bench, TABLES[0])
        bench.denied["list_object_versions"] = lambda _a, kw: kw.get("Prefix") == mk

    r5_err = tampered(manifest_listing_error)
    tie(
        vh,
        "case 5: manifest version listing fails: unproven",
        unproven_by(r5_err) and r5_err.checks()["files_present"] is None,
        checks,
    )

    # Case 6: snapshot_times: before take's second -> fail; >= 1 s after release -> fail; same second as release -> pass; budget exhausted -> unproven.
    def snap_before_take(bench: Bench) -> None:
        t = bench.world.tables[TABLES[0]]
        take = lease_rows(bench)[first_take(bench, Y)][1]
        holder = first_holder_key(bench, TABLES[0], t.refs[MAIN])
        restamp_s3(bench, holder, take - 1.0)

    r6_before = tampered(snap_before_take)
    tie(
        st,
        "case 6: snapshot whose first metadata file is before the take's second: fail snapshot_times",
        has(r6_before, "fail", "outside the rerun's lease") and check_is(r6_before, "snapshot_times", "fail"),
        checks,
    )

    def snap_after_release(bench: Bench) -> None:
        t = bench.world.tables[RUNS_TABLE]
        rows = lease_rows(bench)
        rel = rows[-1][1]
        holder = first_holder_key(bench, RUNS_TABLE, t.refs[MAIN])
        restamp_s3(bench, holder, rel + 1.0)

    r6_after = tampered(snap_after_release)
    tie(
        st,
        "case 6: snapshot whose first metadata file is 1 s after release: fail snapshot_times",
        has(r6_after, "fail", "outside the rerun's lease") and check_is(r6_after, "snapshot_times", "fail"),
        checks,
    )

    def snap_same_release_second(bench: Bench) -> None:
        t = bench.world.tables[RUNS_TABLE]
        rows = lease_rows(bench)
        rel = rows[-1][1]
        holder = first_holder_key(bench, RUNS_TABLE, t.refs[MAIN])
        restamp_s3(bench, holder, float(int(rel)))

    r6_same = tampered(snap_same_release_second)
    tie(
        st,
        "case 6: snapshot whose first metadata file is in the same second as release: pass (no finding)",
        clean(r6_same),
        checks,
    )

    def metadata_log_budget_exhausted(bench: Bench) -> None:
        log_key = f"lakehouse/gold/{TABLES[0]}/metadata/{meta_name(TABLES[0], 0)}"
        original = bench.world.bucket.get_object

        def slow_get(**kw: Any) -> dict[str, Any]:
            if kw.get("Key") == log_key:
                bench.world.now += pf.READ_SECONDS + 1.0
            return original(**kw)

        vars(bench.world.bucket)["get_object"] = slow_get

    r6_budget = tampered(metadata_log_budget_exhausted)
    tie(
        st,
        "case 6: metadata-log cannot be walked within budget: unproven",
        unproven_by(r6_budget) and r6_budget.checks()["snapshot_times"] is None,
        checks,
    )

    def metadata_log_missing(bench: Bench) -> None:
        log_key = f"lakehouse/gold/{TABLES[0]}/metadata/{meta_name(TABLES[0], 0)}"
        bench.world.bucket.objects.pop(log_key)

    r6_miss = tampered(metadata_log_missing)
    tie(
        st,
        "case 6: metadata-log file missing (unreadable): unproven",
        unproven_by(r6_miss) and r6_miss.checks()["snapshot_times"] is None,
        checks,
    )

    return checks


def design_six_round_seven_sweep() -> Check:
    """Design 6 round 7: metadata-log continuity proof, 2 * CLOCK_ALLOWANCE + ONE_SECOND branch stop band, y_take bound and archived probe D control."""
    checks: Check = {}
    cont = "d6r7_metadata_log_continuity"
    band_key = "d6r7_branch_stop_band"

    # 1. Reviewer reproduction: first holder before rerun take; complete log fails, removing first holder from current log is unproven (not pass).
    for remove_first in (False, True):
        br = s3_clock_bench()
        br.world.plant = {"reuse_x"}
        br.plan()
        br.start()
        until_lease(br.world, X)
        br.check("start")
        advance_to(br.world, "first_branch")
        br.world.now += 15.0
        br.stop()
        br.rerun()
        until_lease(br.world, Y)
        settle(br.world)
        if remove_first:
            tbl = br.world.tables[TABLES[0]]
            holder_key = first_holder_key(br, TABLES[0], tbl.refs[MAIN])
            holder_uri = f"s3://{BUCKET}/{holder_key}"
            cur_key = current_file(br, TABLES[0])
            doc = json.loads(br.world.bucket.objects[cur_key])
            doc["metadata-log"] = [item for item in doc["metadata-log"] if item["metadata-file"] != holder_uri]
            br.world.bucket.set_fixture(cur_key, doc)
            tbl.catalog_copy = doc
        rr = br.verdict()
        if remove_first:
            tie(
                cont,
                "reviewer reproduction: first holder before y_take removed from current metadata-log: unproven (not pass)",
                unproven_by(rr, "metadata-log is not a continuous history") and rr.checks()["snapshot_times"] is None,
                checks,
            )
        else:
            tie(
                cont,
                "reviewer reproduction control: complete metadata-log places first holder before y_take: fail snapshot_times",
                has(rr, "fail", "outside the rerun's lease") and check_is(rr, "snapshot_times", "fail"),
                checks,
            )

    # 2. Entry file whose own metadata-log has an extra, missing, reordered or differently stamped entry, or no metadata-log when i > 0: unproven.
    def edit_entry_log(index: int, mutate: Callable[[dict[str, Any]], None]) -> Result:
        be = s3_clock_bench()
        walk(be, until="rerun")
        cur_doc = json.loads(be.world.bucket.objects[current_file(be, TABLES[0])])
        entry_key = cur_doc["metadata-log"][index]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        entry_doc = json.loads(be.world.bucket.objects[entry_key])
        mutate(entry_doc)
        be.world.bucket.set_fixture(entry_key, entry_doc)
        return be.verdict()

    for label, idx, mut in (
        ("extra entry", 2, lambda d: d["metadata-log"].append(dict(d["metadata-log"][0]))),
        ("missing entry", 2, lambda d: d["metadata-log"].pop()),
        ("reordered entries", 2, lambda d: d["metadata-log"].reverse()),
        ("changed timestamp-ms", 2, lambda d: d["metadata-log"][0].update({"timestamp-ms": 2})),
        ("missing metadata-log when i > 0", 2, lambda d: d.pop("metadata-log")),
        (
            "non-empty metadata-log when i == 0",
            0,
            lambda d: d["metadata-log"].append(
                {"timestamp-ms": 1, "metadata-file": f"s3://{BUCKET}/lakehouse/gold/{TABLES[0]}/metadata/{meta_name(TABLES[0], 0)}"}
            ),
        ),
    ):
        res = edit_entry_log(idx, mut)
        tie(
            cont,
            f"metadata-log continuity ({label}): unproven",
            unproven_by(res, "metadata-log is not a continuous history") and res.checks()["snapshot_times"] is None,
            checks,
        )

    # Control: entry i == 0 without metadata-log is continuous with L[:0] and still places snapshot.
    br0 = s3_clock_bench()
    br0.world.plant = {"reuse_x"}
    br0.plan()
    br0.start()
    until_lease(br0.world, X)
    br0.check("start")
    advance_to(br0.world, "first_branch")
    br0.world.now += 15.0
    br0.stop()
    br0.rerun()
    until_lease(br0.world, Y)
    settle(br0.world)
    v0_key = json.loads(br0.world.bucket.objects[current_file(br0, TABLES[0])])["metadata-log"][0]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
    v0_doc = json.loads(br0.world.bucket.objects[v0_key])
    v0_doc.pop("metadata-log", None)
    br0.world.bucket.set_fixture(v0_key, v0_doc)
    r_v0 = br0.verdict()
    tie(
        cont,
        "metadata-log continuity control (i == 0 without metadata-log matches L[:0]): places snapshot and fails reuse_x",
        has(r_v0, "fail", "outside the rerun's lease") and check_is(r_v0, "snapshot_times", "fail"),
        checks,
    )

    # 3. Branch snapshot S3 time 1, 3, 5 s after stop -> miss, miss, fail; 1, 3, 5 s before stop -> miss, miss, pass (BAND = 5).
    tie(
        band_key,
        "BAND equals 2 * CLOCK_ALLOWANCE + ONE_SECOND (5.0 s)",
        getattr(pf, "BAND", None) == 2 * pf.CLOCK_ALLOWANCE + pf.ONE_SECOND == 5.0,
        checks,
    )

    def branch_offset(delta: float) -> Result:
        bb = s3_clock_bench()
        walk(bb, until="rerun")
        x_stop = bb.world.ecs.tasks[bb.world.jobs[X].arn]["stoppedAt"].timestamp()
        held = bb.world.tables[TABLES[0]].refs[f"publish_{X}"]
        holder = first_holder_key(bb, TABLES[0], held)
        restamp_s3(bb, holder, x_stop + delta)
        return bb.verdict()

    for delta in (1.0, 3.0):
        rm = branch_offset(delta)
        tie(
            band_key,
            f"branch snapshot +{delta:g} s after stop (within BAND): unproven (miss)",
            unproven_by(rm, "within the clock allowance") and rm.checks()["snapshot_times"] is None,
            checks,
        )
    rf = branch_offset(5.0)
    tie(
        band_key,
        "branch snapshot +5 s after stop (at BAND): fail snapshot_times",
        has(rf, "fail", "after its task stopped") and check_is(rf, "snapshot_times", "fail"),
        checks,
    )
    for delta in (-1.0, -3.0):
        rm = branch_offset(delta)
        tie(
            band_key,
            f"branch snapshot {delta:g} s before stop (within BAND): unproven (miss)",
            unproven_by(rm, "within the clock allowance") and rm.checks()["snapshot_times"] is None,
            checks,
        )
    rp = branch_offset(-5.0)
    tie(
        band_key,
        "branch snapshot -5 s before stop (outside BAND): pass",
        clean(rp),
        checks,
    )

    # 4. Branch snapshot in rerun lease take second -> unproven (round 8); >= 1 s after rerun lease take -> fail, even before CloudTrail + STOP_GRACE.
    for offset in (0.0, 2.0):
        bt = s3_clock_bench()
        bt.plan()
        bt.start()
        until_lease(bt.world, X)
        bt.check("start")
        advance_to(bt.world, "first_branch")
        retimed_lease(bt, 10.0)
        bt.world.now += 15.0
        bt.stop()
        bt.rerun()
        until_lease(bt.world, Y)
        settle(bt.world)
        drop_task_of_x(bt)
        y_take = lease_rows(bt)[first_take(bt, Y)][1]
        held = bt.world.tables[TABLES[0]].refs[f"publish_{X}"]
        holder = first_holder_key(bt, TABLES[0], held)
        restamp_s3(bt, holder, y_take + offset)
        rt = bt.verdict()
        if offset == 0.0:
            tie(
                band_key,
                "branch snapshot at y_take +0 s (same S3 second, changed in round 8): unproven (miss)",
                unproven_by(rt, "the branch snapshot and the rerun's lease take fall in the same S3 second") and rt.checks()["snapshot_times"] is None,
                checks,
            )
        else:
            tie(
                band_key,
                f"branch snapshot at y_take +{offset:g} s (before CloudTrail+STOP_GRACE): fail snapshot_times",
                has(rt, "fail", "after the rerun took the lease") and check_is(rt, "snapshot_times", "fail"),
                checks,
            )

    # 5. Archived probe D (skews only job clock) kept as clean-run control, plus restamped S3 version of probe D fails.
    for s3_sk in (0.0, 30.0):
        bd_ctrl = s3_clock_bench(s3_skew=s3_sk, job_skew=0.0)
        bd_ctrl.plan()
        bd_ctrl.start()
        until_lease(bd_ctrl.world, X)
        bd_ctrl.check("start")
        advance_to(bd_ctrl.world, "first_branch")
        bd_ctrl.world.now += 40.0
        bd_ctrl.stop()
        x_stop_real = bd_ctrl.world.ecs.tasks[bd_ctrl.world.jobs[X].arn]["stoppedAt"].timestamp() - s3_sk
        tbl = bd_ctrl.world.tables[TABLES[0]]
        held = tbl.refs[f"publish_{X}"]
        next(s for s in tbl.snapshots if s.snapshot_id == held).stamp = x_stop_real + 10.0
        bd_ctrl.world.write(tbl)
        bd_ctrl.rerun()
        until_lease(bd_ctrl.world, Y)
        settle(bd_ctrl.world)
        rd_ctrl = bd_ctrl.verdict()
        tie(
            band_key,
            f"archived probe D clean-run control (AWS/S3 skew {s3_sk:+g} s, job clock only skewed): pass",
            clean(rd_ctrl),
            checks,
        )
        holder = first_holder_key(bd_ctrl, TABLES[0], held)
        x_stop_s3 = bd_ctrl.world.ecs.tasks[bd_ctrl.world.jobs[X].arn]["stoppedAt"].timestamp()
        restamp_s3(bd_ctrl, holder, x_stop_s3 + 10.0)
        restamp_s3(bd_ctrl, f"lakehouse/gold/{TABLES[0]}/metadata/{meta_name(TABLES[0], 2)}", x_stop_s3 + 10.0)
        rd_s3 = bd_ctrl.verdict()
        tie(
            band_key,
            f"restamped S3 probe D fault (AWS/S3 skew {s3_sk:+g} s, +10 s after stop): fail snapshot_times",
            has(rd_s3, "fail", "after its task stopped") and check_is(rd_s3, "snapshot_times", "fail"),
            checks,
        )

    # 6. known_limits documents the BAND clock assumption.
    limits = known_limits()
    band_limit = [k for k in limits if "BAND" in k or "measured allowance" in k or "CLOCK_ALLOWANCE between the event and the read" in k]
    tie(
        band_key,
        "known_limits documents that the branch stop band assumes each service clock stayed within the measured allowance",
        len(band_limit) == 1 and "stayed within" in band_limit[0] and "CLOCK_ALLOWANCE" in band_limit[0],
        checks,
    )

    return checks


def design_six_round_eight_sweep() -> Check:
    """Design 6 round 8: metadata history S3 version checks, non-decreasing metadata S3 times, and branch snapshot in y_take second."""
    checks: Check = {}
    vh = "d6r8_metadata_history_versions"
    yt = "d6r8_branch_take_second"
    rewritten_msg = "a metadata file of the history was rewritten or its history is unread"

    def reused_snapshot_bench() -> Bench:
        """A settled test whose rerun reuses the interrupted run's branch snapshot, on S3's clock."""
        bench = s3_clock_bench()
        bench.world.plant = {"reuse_x"}
        bench.plan()
        bench.start()
        until_lease(bench.world, X)
        bench.check("start")
        advance_to(bench.world, "first_branch")
        bench.world.now += 15.0
        bench.stop()
        bench.rerun()
        until_lease(bench.world, Y)
        settle(bench.world)
        return bench

    # 1. Reviewer consistent omission: first holder removed from current log and every remaining entry log, with rewritten files given a 2nd S3 version.
    br = reused_snapshot_bench()
    tbl = br.world.tables[TABLES[0]]
    holder_key = first_holder_key(br, TABLES[0], tbl.refs[MAIN])
    holder_uri = f"s3://{BUCKET}/{holder_key}"
    cur_key = current_file(br, TABLES[0])
    cur_doc = json.loads(br.world.bucket.objects[cur_key])
    remaining_uris = [item["metadata-file"] for item in cur_doc["metadata-log"] if item["metadata-file"] != holder_uri]
    for uri in remaining_uris:
        ekey = uri.removeprefix(f"s3://{BUCKET}/")
        edoc = json.loads(br.world.bucket.objects[ekey])
        filtered = [item for item in edoc.get("metadata-log", []) if item["metadata-file"] != holder_uri]
        if len(filtered) != len(edoc.get("metadata-log", [])):
            edoc["metadata-log"] = filtered
            br.world.now += 1.0
            br.world.bucket.put(ekey, edoc)
    cur_doc["metadata-log"] = [item for item in cur_doc["metadata-log"] if item["metadata-file"] != holder_uri]
    br.world.now += 1.0
    br.world.bucket.put(cur_key, cur_doc)
    tbl.catalog_copy = cur_doc
    rr = br.verdict()
    tie(
        vh,
        "reviewer consistent omission (holder removed from current and remaining logs, rewritten files have 2nd version): unproven, not pass",
        never_pass(rr) and unproven_by(rr, rewritten_msg) and rr.checks()["snapshot_times"] is None,
        checks,
    )

    # 2. Holder content altered with its prefix kept (second S3 version): unproven; current file alone with 2nd version: unproven.
    bh = reused_snapshot_bench()
    htbl = bh.world.tables[TABLES[0]]
    hkey = first_holder_key(bh, TABLES[0], htbl.refs[MAIN])
    hdoc = json.loads(bh.world.bucket.objects[hkey])
    hdoc["snapshots"] = [item for item in hdoc["snapshots"] if item["snapshot-id"] != htbl.refs[MAIN]]
    old_h_lm = bh.world.bucket.history[hkey][-1][1]
    bh.world.bucket.put(hkey, hdoc)
    restamp_s3(bh, hkey, old_h_lm)
    rh = bh.verdict()
    tie(
        vh,
        "holder content altered with metadata-log prefix kept (2nd S3 version): unproven",
        never_pass(rh) and unproven_by(rh, rewritten_msg) and rh.checks()["snapshot_times"] is None,
        checks,
    )

    def current_two_versions(bench: Bench) -> None:
        ck = current_file(bench, TABLES[0])
        bench.world.bucket.put(ck, bench.world.bucket.objects[ck])

    rc_v2 = tampered(current_two_versions)
    tie(
        vh,
        "current metadata file with a second S3 version: unproven",
        unproven_by(rc_v2, rewritten_msg) and rc_v2.checks()["snapshot_times"] is None,
        checks,
    )

    # 3. Metadata file with a delete marker, and with an incomplete version listing (current and entry); multi-page complete listing passes.
    def add_meta_marker(pick: Callable[[Bench], str]) -> Result:
        def mutate(bench: Bench) -> None:
            key = pick(bench)
            m_lm = float(int(bench.world.bucket.history[key][-1][1]))
            bench.world.bucket.history[key].insert(0, ("version-marker-0", m_lm, None))

        return tampered(mutate)

    def entry_one_key(bench: Bench) -> str:
        cur_d = json.loads(bench.world.bucket.objects[current_file(bench, TABLES[0])])
        return cur_d["metadata-log"][-1]["metadata-file"].removeprefix(f"s3://{BUCKET}/")

    for target_label, picker in (("current metadata file", lambda b: current_file(b, TABLES[0])), ("metadata-log entry file", entry_one_key)):
        rdm = add_meta_marker(picker)
        tie(
            vh,
            f"{target_label} with a delete marker: unproven",
            unproven_by(rdm, rewritten_msg) and rdm.checks()["snapshot_times"] is None,
            checks,
        )

        def err_listing(bench: Bench, p: Callable[[Bench], str] = picker) -> None:
            k = p(bench)
            bench.denied["list_object_versions"] = lambda _a, kw: kw.get("Prefix") == k

        rerr = tampered(err_listing)
        tie(
            vh,
            f"{target_label} version listing answers AccessDenied: unproven",
            unproven_by(rerr, rewritten_msg) and rerr.checks()["snapshot_times"] is None,
            checks,
        )

        def trunc_listing(bench: Bench, p: Callable[[Bench], str] = picker) -> None:
            k = p(bench)
            bench.tamper["list_object_versions"] = lambda reply, kw: {**reply, "IsTruncated": True} if kw.get("Prefix") == k else reply

        rtrunc = tampered(trunc_listing)
        tie(
            vh,
            f"{target_label} version listing incomplete (truncated without markers): unproven",
            unproven_by(rtrunc, rewritten_msg) and rtrunc.checks()["snapshot_times"] is None,
            checks,
        )

    def split_meta_listing(bench: Bench) -> None:
        ck = current_file(bench, TABLES[0])
        bench.world.bucket.put(ck + ".sibling", b"other")
        original = bench.world.bucket.list_object_versions

        def paged(**kw: Any) -> dict[str, Any]:
            whole = original(Bucket=kw["Bucket"], Prefix=kw["Prefix"])
            if kw.get("Prefix") != ck:
                return whole
            rows = whole.get("Versions", [])
            if "KeyMarker" not in kw:
                head = rows[:1]
                last = head[-1]
                return {**whole, "Versions": head, "IsTruncated": True, "NextKeyMarker": last["Key"], "NextVersionIdMarker": last["VersionId"]}
            return {**whole, "Versions": rows[1:], "IsTruncated": False, "KeyMarker": kw["KeyMarker"], "VersionIdMarker": kw["VersionIdMarker"]}

        vars(bench.world.bucket)["list_object_versions"] = paged

    rmp_ok = tampered(split_meta_listing)
    tie(vh, "current metadata file with sibling key across 2 list_object_versions pages: pass", clean(rmp_ok), checks)

    # 4. Chain whose S3 times decrease: unproven; equal S3 times along the chain (non-decreasing control): pass.
    def decrease_head(bench: Bench) -> None:
        ck = current_file(bench, TABLES[0])
        c_lm = float(int(bench.world.bucket.history[ck][-1][1]))
        ek = entry_one_key(bench)
        restamp_s3(bench, ek, c_lm + 1.0)

    r_dec_head = tampered(decrease_head)
    tie(
        vh,
        "metadata-log S3 times decrease from L[-1] to current: unproven",
        unproven_by(r_dec_head, rewritten_msg) and r_dec_head.checks()["snapshot_times"] is None,
        checks,
    )

    def decrease_tail(bench: Bench) -> None:
        cur_d = json.loads(bench.world.bucket.objects[current_file(bench, TABLES[0])])
        k0 = cur_d["metadata-log"][0]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        k1 = cur_d["metadata-log"][1]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        k1_lm = float(int(bench.world.bucket.history[k1][-1][1]))
        restamp_s3(bench, k0, k1_lm + 1.0)

    r_dec_tail = tampered(decrease_tail)
    tie(
        vh,
        "metadata-log S3 times decrease from L[0] to L[1]: unproven",
        unproven_by(r_dec_tail, rewritten_msg) and r_dec_tail.checks()["snapshot_times"] is None,
        checks,
    )

    def equal_chain_times(bench: Bench) -> None:
        cur_d = json.loads(bench.world.bucket.objects[current_file(bench, TABLES[0])])
        ck = current_file(bench, TABLES[0])
        c_lm = float(int(bench.world.bucket.history[ck][-1][1]))
        ek = cur_d["metadata-log"][-1]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        restamp_s3(bench, ek, c_lm)
        k0 = cur_d["metadata-log"][0]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        k1 = cur_d["metadata-log"][1]["metadata-file"].removeprefix(f"s3://{BUCKET}/")
        k1_lm = float(int(bench.world.bucket.history[k1][-1][1]))
        restamp_s3(bench, k0, k1_lm)

    r_eq = tampered(equal_chain_times)
    tie(vh, "metadata-log S3 times equal (non-decreasing control): pass", clean(r_eq), checks)

    # 5. Branch snapshot in the take's second -> miss; one second after -> fail; one second before -> pass (no failure from this rule).
    def branch_at_take(offset: float) -> Result:
        bt = s3_clock_bench()
        bt.plan()
        bt.start()
        until_lease(bt.world, X)
        bt.check("start")
        advance_to(bt.world, "first_branch")
        retimed_lease(bt, 10.0)
        bt.world.now += 15.0
        bt.stop()
        bt.rerun()
        until_lease(bt.world, Y)
        settle(bt.world)
        drop_task_of_x(bt)
        y_take = float(int(lease_rows(bt)[first_take(bt, Y)][1]))
        held = bt.world.tables[TABLES[0]].refs[f"publish_{X}"]
        holder = first_holder_key(bt, TABLES[0], held)
        restamp_s3(bt, holder, y_take + offset)
        return bt.verdict()

    for same_off in (0.0, 0.5):
        rm_same = branch_at_take(same_off)
        tie(
            yt,
            f"branch snapshot in rerun lease-take second (+{same_off:g} s): unproven (miss)",
            unproven_by(rm_same, "the branch snapshot and the rerun's lease take fall in the same S3 second") and rm_same.checks()["snapshot_times"] is None,
            checks,
        )
    rf_after = branch_at_take(1.0)
    tie(
        yt,
        "branch snapshot one second after rerun lease-take (+1 s): fail snapshot_times",
        has(rf_after, "fail", "after the rerun took the lease") and check_is(rf_after, "snapshot_times", "fail"),
        checks,
    )
    rp_before = branch_at_take(-1.0)
    tie(
        yt,
        "branch snapshot one second before rerun lease-take (-1 s): pass (no failure from this rule)",
        clean(rp_before),
        checks,
    )

    # 6. The accepted limit: case 1's omission, written under fresh keys (one version each, at the originals' S3 times) with the catalog pointed at it.
    bf = reused_snapshot_bench()
    ftbl = bf.world.tables[TABLES[0]]
    dropped = f"s3://{BUCKET}/{first_holder_key(bf, TABLES[0], ftbl.refs[MAIN])}"
    old_current = current_file(bf, TABLES[0])
    current_doc = json.loads(bf.world.bucket.objects[old_current])
    kept = [item["metadata-file"] for item in current_doc["metadata-log"] if item["metadata-file"] != dropped]
    fresh = {uri: uri.replace(".metadata.json", "-forged.metadata.json") for uri in [*kept, f"s3://{BUCKET}/{old_current}"]}
    for uri, forged_uri in fresh.items():
        old_key = uri.removeprefix(f"s3://{BUCKET}/")
        document = json.loads(bf.world.bucket.objects[old_key])
        if "metadata-log" in document:
            document["metadata-log"] = [
                {**item, "metadata-file": fresh[item["metadata-file"]]} for item in document["metadata-log"] if item["metadata-file"] in fresh
            ]
        forged_key = forged_uri.removeprefix(f"s3://{BUCKET}/")
        bf.world.bucket.put(forged_key, document)
        restamp_s3(bf, forged_key, bf.world.bucket.history[old_key][-1][1])
    ftbl.catalog_copy = document
    forged_current = fresh[f"s3://{BUCKET}/{old_current}"]
    bf.tamper["load"] = lambda name, answer: {**answer, "metadata-location": forged_current} if name == TABLES[0] else answer
    rf = bf.verdict()
    tie(
        vh,
        "accepted limit, a forged metadata history under fresh keys with the catalog pointed at it (case 1's omission): pass",
        clean(rf)
        and ("list_object_versions", forged_current.removeprefix(f"s3://{BUCKET}/")) in bf.keys
        and ("list_object_versions", dropped.removeprefix(f"s3://{BUCKET}/")) not in bf.keys,
        checks,
    )

    # 7. Clean run control and the accepted limit in known_limits.
    b_clean = s3_clock_bench()
    tie(vh, "clean run with single-version metadata files and non-decreasing S3 times: pass", clean(walk(b_clean)["verdict"]), checks)
    forged = [k for k in known_limits() if "forged metadata history" in k and "fresh keys" in k and "permanently deleted" in k]
    tie(vh, "known_limits documents the accepted forged metadata history limit", len(forged) == 1, checks)

    return checks


def known_limits() -> dict[str, str]:
    """What the verdict says in the states that a stateless verifier cannot see (recorded, not judged: they are the limits that the report names), and the
    limits that no stand-in state shows."""
    aged = tampered(age_out_stops)
    undone = Bench()
    undone.plan()
    undone.world.sleep(2)
    undone.api.skew = -10.0
    undone.world.extra_runs[OTHER] = ("failed", None)
    undone.world.run_updated[OTHER] = undone.api.server_now()
    undone.api.skew = 0.0
    unchecked_walk(undone)
    recorded = "recorded, not judged"
    low, high = pf.LEASE_MIN_SECONDS - pf.LEASE_MARGIN_SECONDS, pf.LEASE_MAX_SECONDS + pf.LEASE_MARGIN_SECONDS  # the code's closed bounds of the band
    schedules = (
        "The scheduled DAGs, ingestion and ingestion_retry, are monthly and are set only by the schedule environment, and each can lead to "
        "gold_transform_dag runs (ingestion_retry_dag's last retry day starts pipeline_dag from its bronze stage, which chains through silver_transform_dag "
        "to gold_transform_dag): the attended run must not overlap any scheduled ingestion, ingestion_retry or pipeline run"
    )
    return {
        "a step of the Airflow server's clock (10 s back) that is undone before the verdict, a foreign run that starts no job recorded during it, with no "
        "check between: no read shows the step (the offset is the plan's again), and the run's update stamped during it lies before the run window. A DAG "
        "run has an integer ID that the listing can order by (dagrun.py:273, dag_run.py:551) but no reply shows it (DAGRunResponse, "
        "datamodels/dag_run.py:163-188, holds no id) and no filter takes it, so a run's ID cannot be compared with the plan's and the run window stays "
        "on the server's time. A foreign run that starts a job is still seen by ECS (a task of a run that is not one of the two named runs) and by the "
        "lease history. A pause during the same step is found by its audit row ID": f"verdict {undone.verdict().word}",
        "the audit log's row ID is the database's own insert order (models/log.py:67, an integer primary key): a row whose ID is below the plan's last row "
        "but that became visible after the plan read (a transaction that took its ID earlier and committed later) is not read, and a row with no time is "
        "never listed by Airflow (event_logs.py:220)": recorded,
        "the clocks of ECS, S3 and CloudTrail are one service here (AWS): snapshot_times uses the S3 LastModified of the first metadata file in "
        "metadata-log holding each new snapshot, and data-file recency uses S3 LastModified against the listing manifest's LastModified. A lease's "
        "expiry is never compared with any clock the verifier reads: the lease is judged by its age on S3's clock (the reply's Date less its LastModified) "
        f"against the shortest and longest lease the job writes: a lease younger than {low:,.0f} s is held, one from {low:,.0f} s to {high:,.0f} s (both "
        f"included) is neither held nor expired, as is one modified more than {pf.LEASE_MARGIN_SECONDS:g} s after the reply's Date, and one older than "
        f"{high:,.0f} s is expired, so check start prints no stop command for the middle band (it must read the lease less than {low:,.0f} s after its "
        "write)": recorded,
        "foreign actor race 1, the audit ID orders allocation and can hide a pause that takes effect after plan (a pending PATCH allocates its log ID, a "
        "different transaction commits a higher ID, the plan's first audit read saves that higher ID, the pending log commits and the PATCH pauses the DAG, "
        "and a later resume has an ID above the anchor: the pause is discarded as below the anchor). Condition of the verifier's result: the attended run has "
        f"no other actor on Airflow or the Gold job during the test. {schedules} (owner decision, Dec 11 2026; no machinery is built for this race)": recorded,
        "foreign actor race 2, a full audit page can bypass the ID boundary check (Airflow counts the matching rows, then fetches the page: a harmless "
        "newer row committed between the two queries displaces a pause from the newest 100 rows, and the count equals the page length). Condition: the "
        f"attended run has no other actor on Airflow or the Gold job during the test. {schedules} (owner decision, Dec 11 2026; no machinery is built for "
        "this race)": recorded,
        "foreign actor race 3, the CloudTrail event cutoff can still exclude a foreign stop (the cutoff is the first AWS reply's Date less one second, and "
        "the event time comes from the event producer's own clock: a producer behind that cutoff hides a foreign StopTask that carries the test token). "
        "Condition: the attended run has no other actor on Airflow or the Gold job during the test, so no foreign StopTask exists to hide. "
        f"{schedules} (owner decision, Dec 11 2026; no machinery is built for this race)": recorded,
        "a reply's wall-clock reading is taken when the call returns: a reply that is slow to finish adds its delay to its offset, so a slow read gives "
        "unproven, never pass": recorded,
        "a verdict more than an hour after the rerun ended (ECS no longer lists the rerun's task)": f"verdict {aged.word}",
        "publish_runs: the added row's snapshot_set column is not read from the data file; the recovery record's ledger carries it": recorded,
        "a first and only upload of a data file in the same S3 second as its listing manifest, or earlier, is not detected (accepted limit)": recorded,
        "a data file deleted and restored by removing its delete marker leaves its first version current, with no trace the verifier reads": recorded,
        "a deliberately forged metadata history made by someone with S3 and catalog write access during the test (a copy under fresh keys with the catalog "
        "pointed at it, or a rewrite whose earlier versions were permanently deleted) is not detected (accepted limit)": recorded,
        "a pause by an Airflow event outside the closed list PAUSE_EVENTS (Airflow 3.4.1's routes and CLI commands that set is_paused) is not seen": recorded,
        "a StopTask record without its answered task in responseElements makes the verdict unproven, whether or not ECS still lists the task": recorded,
        "snapshot_times compares an interrupted-branch snapshot's S3 LastModified against ECS stoppedAt (or CloudTrail StopTask plus STOP_GRACE) "
        f"with a {pf.BAND:g} s band (2 * CLOCK_ALLOWANCE + ONE_SECOND): this assumes each AWS service's clock stayed within the plan's measured "
        "CLOCK_ALLOWANCE between the event and the read": recorded,
        "a failed StopTask call is explained only by a code of STOP_REFUSALS (ECS API reference); the live failed calls' codes are unrecorded": recorded,
        "every StopTask record of the account and region in the window is classified: an unrelated unparsed record makes the verdict unproven": recorded,
        "a record's partition, region and account come from every source that names them (its ARNs, its caller, awsRegion and recipientAccountId); "
        "a record that names none for one of them is unparsed": recorded,
        "the task-definition revision has one source in a StopTask record (taskDefinitionArn): after ECS dropped the task, any revision of the job's "
        "family is the job's": recorded,
        "an availabilityZone outside the availability zone (us-east-1a) and Local Zone (us-west-2-lax-1a) forms, such as a Wavelength Zone, makes its "
        "record unparsed and, in the ECS listing, the stop unproven": recorded,
        "a resource list (the event's Resources, the record's resources) is read for the ECS task, cluster, task definition, container instance and "
        "container ARN forms only, each with its declared type (AWS::ECS::Task, ::Cluster, ::TaskDefinition, ::ContainerInstance, ::Container); any "
        "other entry, such as an ECS service ARN or an ARN of another service, makes the record unparsed and the stop unproven": recorded,
        "a CloudTrail resource type name outside those five (taken from the stand-in's AWS::ECS::Task and the AWS::<service>::<resource> form, not "
        "from an observed live StopTask record) makes the record unparsed": recorded,
    }


def finding_table() -> Check:
    """Every finding of the six earlier rounds has at least one state case, and every one of them held."""
    return {f"finding {name} has state cases": bool(cases) for name, cases in FINDING_CASES.items()}


GROUPS: list[tuple[str, Callable[[], Check]]] = [
    ("good runs", good_runs),
    ("steps", steps),
    ("refusals", refusals),
    ("plants", plants),
    ("findings", findings_state),
    ("damaged inputs", damaged_inputs),
    ("round 7", round_seven),
    ("retention", retention),
    ("round 8", round_eight),
    ("round 9", round_nine),
    ("round 10", round_ten),
    ("round 11", round_eleven),
    ("round 12", round_twelve),
    ("round 13", round_thirteen),
    ("round 14", round_fourteen),
    ("round 15", round_fifteen),
    ("round 16", round_sixteen),
    ("round 17", round_seventeen),
    ("design 5 sweep", design_five_sweep),
    ("design 6 sweep", design_six_sweep),
    ("design 6 round 2 sweep", design_six_round_two_sweep),
    ("design 6 round 3 sweep", design_six_round_three_sweep),
    ("design 6 round 3b sweep", design_six_round_three_b_sweep),
    ("design 6 round 4 sweep", design_six_round_four_sweep),
    ("design 6 round 5 sweep", design_six_round_five_sweep),
    ("design 6 round 6 sweep", design_six_round_six_sweep),
    ("design 6 round 7 sweep", design_six_round_seven_sweep),
    ("design 6 round 8 sweep", design_six_round_eight_sweep),
    ("no saved state", no_state),
    ("no write path", no_write_path),
    ("bounded reads", bounded_calls),
]


def main(argv: list[str] | None = None) -> int:
    cli = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    cli.add_argument("--out", type=Path, required=True, help="a new folder for the benches and cases.json")
    cli.add_argument("--mutation-limit", type=int, default=None, help="at most this many mutations of each input (a quick run); every one by default")
    arguments = cli.parse_args(argv)
    arguments.out.mkdir(parents=True, exist_ok=False)
    FOLDERS.root = arguments.out / "benches"
    FOLDERS.root.mkdir()
    results: dict[str, Check] = {}
    for label, group in GROUPS:
        results[label] = group()
    mutation_checks, detail = mutation_run(arguments.mutation_limit)
    results["mutation run"] = mutation_checks
    results["finding table"] = finding_table()
    limits = known_limits()
    failed = [(label, name) for label, group in results.items() for name, ok in group.items() if not ok]
    counts = {label: [sum(group.values()), len(group)] for label, group in results.items()}
    (arguments.out / "cases.json").write_text(
        json.dumps(
            {
                "run_type": "E2E with fakes",
                "substitutions": ["ECS", "gold publish job", "S3 bucket", "CloudTrail", "STS", "Parameter Store", "Airflow API", "Polaris catalog", "clock"],
                "live_acceptance": False,
                "results": results,
                "counts": counts,
                "findings": FINDING_CASES,
                "finding_descriptions": FINDINGS,
                "mutation_detail": detail,
                "known_limits": limits,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    for label, (passed, total) in counts.items():
        sys.stdout.write(f"{label}: {passed}/{total}\n")
    for label, name in failed:
        sys.stdout.write(f"FAILED {label}: {name}\n")
    for label, outcome in limits.items():
        sys.stdout.write(f"LIMIT {label}: {outcome}\n")
    sys.stdout.write(f"total: {sum(passed for passed, _ in counts.values())}/{sum(total for _, total in counts.values())}\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
