"""Live fault test of the gold layer publish, as a stateless read-only verifier: the operator interrupts one publish on the host and reruns it, and this tool
reads the table catalog, the table metadata files, the manifests, the DAG's runs and audit log, the job's tasks, CloudTrail's StopTask calls and the publish
lease's version history, and
says whether the published tables match the saved recovery record (``pass``, ``fail`` or ``unproven``). It sends no stop, no start, no rerun, no pause and no
write to AWS, Airflow, Polaris or a table.

    .venv/bin/python -m scripts.lakehouse.publish_fault_test plan --run <gold run> --rerun-run <gold run> --silver-run <silver run>
        --cluster <ECS cluster> --baseline <file>
    .venv/bin/python -m scripts.lakehouse.publish_fault_test check <start|stop|rerun> --baseline <file>
    .venv/bin/python -m scripts.lakehouse.publish_fault_test verdict --baseline <file>

**No saved state.** ``plan`` reads the baseline (the snapshots of the layer's tables, the publish lease, the job's ECS tasks, the DAG's runs, its pause state)
and writes it once to the named file, created exclusively and never followed through a symlink (``O_CREAT | O_EXCL | O_NOFOLLOW``), relative to its folder
opened without following a link (``O_DIRECTORY | O_NOFOLLOW``). A baseline is read without blocking and only from a regular file (a FIFO is refused at once).
Nothing changes that file afterwards, and nothing else is written: ``check`` and ``verdict`` read the baseline, read the world afresh and print one JSON
document to standard output. A write that dies half way leaves a file that no command can read as a baseline (the schema fails): every command then gives
``unproven`` and the operator plans again to a new path. Every verdict is computed from one fresh read of everything, so no earlier command can change what a
later one says.

**Closed inputs.** Every input is parsed, then checked by one generic validator (``check``) against one closed schema: the baseline, the catalog response, the
table metadata file, the manifest list, the manifest, the run listing (the whole output is one document), the task listing, the publish lease, its version
listing, a data file's HeadObject answer and the recovery record. Every JSON document is read by one strict decoder (``decoded``): the catalog's answers
through ``catalog.request``, ECS and CloudTrail answers before botocore parses them (``strict_answers``), the CloudTrail records, the S3 objects, the run
listing, the audit log's extra, the baseline and the deployment's settings; it refuses an object that names a key twice and gives the path of that object.
A map written as a list of items (a manifest's column bounds by field ID, a schema's columns, the snapshots, the schemas) refuses two items with one key. A
schema names every key that may appear, the exact type of every value (a boolean is no integer), the range of every integer and the form of every string. A
key outside it, a missing key, a value of another type or range, a key named twice, bytes that do not parse and a file cut anywhere give ``unproven`` with
the input and the field path. A field that the tool does not use is typed too (``Free`` marks the few that are not looked into). botocore keeps only the
members of its service model, so an ECS or CloudTrail answer's raw JSON is checked against the tool's own closed form of that call before botocore parses
it (``RAW_ANSWERS``): an outer object not of its form fails the call, and each item (a task ARN, a description, a failure entry, an event) that names a
member outside its form, names a key twice, is not of its form or that botocore's own parser refuses (``sdk_items``: a time that its timestamp parser
cannot read) is marked and read as unparsed, never dropped unseen and never failing its siblings. The run listing is read the same
way: its outer object must be whole, and each run row and audit log row is read on its own.

**Bound replies.** Every reply is bound to its request, and to the other read it must agree with, by one declarative table (``BINDINGS``: the version
listing's bucket, prefix and paging markers and each row's key, each GetObject answer's declared length and version ID, each listed lease version's size,
the current lease's version ID against the latest listed one, the full warehouse path of the requested namespace and table for the catalog answer, the
metadata files, the recovery entries, the manifest list, the manifests and the data files, the run of a recovery record and a backup, each ECS
description's task, cluster and family, each CloudTrail event's time against the lookup's StartTime), checked by one function (``unbound``); the run
listing's producer binds the DAG record, each run row and each audit row to the DAG and filter it asked for the same way (``trigger_dag.BINDINGS``). A
reply that disagrees is an unread record, never a fault, and no reader drops a row unrecorded. **One page per read, never a cursor (except exact-key
version checks):** every prefix listing is one request whose filter is narrow enough for one page, and no continuation token or marker is ever followed;
an exact-key ``list_object_versions`` check of a live data file, a new snapshot's manifest or manifest list, or a metadata file read by ``snapshot_times``
pages to completion to inspect every version and delete marker of that key. A reply that names a next page by any signal (ECS'
nextToken, CloudTrail's NextToken, an S3 version page that is truncated or names a next marker whatever it holds, an Airflow cursor, capped total, total that
is not its row count or member of no listing model) leaves its listing unread, and the rows of the page it holds still show suspected faults; the lease
version listing needs every row of the lease key from the newest down to the baseline's lease version on its first page (S3 lists the key's own versions
first, newest first, and a sibling key's after them). The Airflow run listing is read in a window that opens at the Airflow server's own time, never this
machine's clock: plan takes the Date header of the first reply of its run read (refused when it is absent or no GMT HTTP date), less one second, and keeps it
in the baseline as ``airflow_window``; its run read has none, so a named run that exists is always seen. The audit log is placed by its own row ID, never by a
time: plan reads the ID of the audit log's newest row first of all and keeps it in the baseline as ``airflow_audit_id``; check and verdict read each filter's
newest page and judge every row above that ID as a row of the test, whatever its time (a clock that stepped back and was restored leaves no row out), and a
page whose oldest row is still above that ID, or that is not in order by ID, is not read whole. No page holds more rows than its request's limit (MaxKeys,
ListTasks' 100, MaxResults, the Airflow limit), no row is read twice in its page by its identity (S3 key and version ID, task ARN, event ID, run ID, audit row
ID, task ID), and a version page lists its keys in order, each key's rows newest first, the lease key's before any other key's, and one latest row per key,
its first and the newest of its key across its versions and delete markers.
Every enum member that a rule reads is checked against its closed set
(an ECS task's lastStatus, desiredStatus (RUNNING or STOPPED, and STOPPED for a stopped task) and stopCode, an Airflow run's state, an
audit row's event): an unknown value is an unread record, and plan refuses one in any task it reads before it writes or prints.

**No clock is trusted: clock agreement is measured, and a step makes the result unproven.** Every Airflow reply (``trigger_dag --runs`` prints each reply's
Date header and this machine's wall clock when it came: ``clock``) and every AWS reply, an error reply included (the ECS, S3, CloudTrail and STS clients note
``ResponseMetadata. HTTPHeaders['date']``, AWS being one service) is read with the strict Date parser (``date_header.http_date``: the one IMF-fixdate form
that formats back to its text, a year of 1970 or later). ``plan`` keeps in the baseline, for each service, its first reply's Date and this machine's wall
clock then (``clock``). Every reply of ``plan``, ``check`` and ``verdict`` has an offset (its server time less this machine's wall clock at the reply) that
must stay within ``CLOCK_ALLOWANCE`` (2 s: a whole second on each side) of the plan's offset for its service, and a server time that is never earlier than
the plan's first reply of the service or any earlier reply of the command (``clock_gaps``, ``Reads.measure``). A reply with no usable Date, an offset that
moved or a server time that went back is a named reason (no value) and makes the command ``unproven`` (``plan`` refuses). CloudTrail's StartTime and the
EventTime bind are the plan's first AWS reply's server time less one second (``Scene.since``); the Airflow run window is the plan's first Airflow reply's
server time less one second; a lease's expiry is never compared with any clock the verifier reads: the Gold job writes it with its own clock and the lease
records no write time or length. ``lease_state`` judges the lease by its age on S3's one clock (the Date of the reply that returned it less the object's
LastModified) against the shortest and the longest lease that the job writes (``LEASE_MIN_SECONDS``, ``LEASE_MAX_SECONDS``): younger than the shortest by a
margin is held, older than the longest by the margin is expired, and every age between (or a LastModified later than the Date) is neither (``plan`` refuses,
``check start`` is ``not yet`` and prints no stop command; a missing Date or LastModified is unproven). An S3 404 that shows a record absent is a reply of
this rule too: its Date is noted like any reply's and is read strictly, and a 404 with no usable Date proves no absence (unproven).
The window that the run listing reports (``window_start``) must equal the one the command asked for (plan: the first reply's server time
less one second). A step of a clock that is undone before the next read is invisible to that read: only the checks that the operator runs between the steps
can see it, so each step is checked.

**One failure path.** Every read, every validator and every rule runs through ``Reads.guard``: any exception becomes ``unproven`` with its type and the input
name. There are no per-type catches (the one read of a missing object, which is a finding and not a failure, is the exception that proves the rule: it turns an
S3 404 to "absent"; any other HeadObject answer must be a successful one, with its size, time and ETag). A new error type cannot crash a command or produce a
pass.

**A pass needs agreeing evidence.** A table passes only when two independent reads agree: its current snapshot ID equals ``refs.main`` in the catalog
response and in the metadata file that the catalog names; the files and rows counted by walking the manifest list and the manifests of that snapshot equal its
summary's counts (and each manifest's size equals what the manifest list says, no live path is listed twice, and the manifests that main itself added hold
the files its summary says it added and deleted, so a manifest list cut short is not taken for an empty table); every live data file exists with the size
its entry records, holds exactly one S3 version and no delete marker in its complete ``list_object_versions`` history with that version's size equal to
the entry's recorded size, and its S3 ``LastModified`` is not at least one second after the S3 ``LastModified`` of the manifest that lists it (no
job-clock snapshot timestamp is used there); every manifest list and manifest of every new snapshot (on ``main`` and the test's publish branches)
likewise holds exactly one S3 version and no delete marker. The recovery record of
the rerun (the committed snapshot that the publish writes) and the metadata files it names must name the same heads as the catalog with the same snapshot
entry as the verified one, its backup digest must be the SHA-256 of the stored backup, that backup, parsed whole with the producer's snapshot row
(``gold_publish.SnapshotRow``), must be the rerun's backup of every table of the layer in this namespace with each main at the baseline's, a metadata file
and a lineage that holds each baseline snapshot with its parent, and its ledger must name the rerun and not the interrupted run. A missing fact is
``unproven``, never ``pass``.

**Timing and ownership from durable records, read afresh by each command and never saved by the tool.** The lease object's S3 version history (the bucket is
versioned) since the baseline's lease version (found by the version ID that ``plan`` keeps, never by its bytes) shows when the interrupted run took the
lease, when the rerun took it and released it, and any other write. The walk is anchored on the one position of the baseline's version ID: a listing
that names one version ID twice is unshown, as identities are checked and never assumed. Each version is its own row, and one whose read fails (an absent
version, a refusal) or that is not of its form is an unread row that leaves unshown only what it may hide: a write that no content of the unread rows can
make valid (a second take of the rerun) is a fail. Each held version must be a whole lease of this layer and namespace whose expiry text is its
expiry; its expiry is read as nothing else (never against its write time or any clock). The stop is CloudTrail's record of the one StopTask call of the
interrupted run's task in the test window (LookupEvents keeps 90 days), made by the test's operator
(the caller identity of the project profile, which ``plan`` reads and keeps in the baseline, refusing an Arn that is no caller ARN of the answer's
Account before it writes or prints anything) with the token as its reason. The call is bound to that task only
by the task that its own record answers (StopTask returns the stopped task: its ARN, the ``RUN_ID`` of its overrides, the launcher's ``startedBy`` and the
job's task definition), and the record's event ID must be the listed event's. Each StopTask event in the window is one typed row: ``AGREEMENT`` names every
identity-bearing path of the event, its record and its answer, and each identity field (partition, region, account, cluster, task, family, revision,
run, launcher) keeps the set of values that every source gives it (``OUTSIDE_AGREEMENT`` names every other path and why). A source that the record does not
hold is absent, never a value that matches. An event that does not parse (its outer event, its record, its ID or time, a source not of its form, no
cluster, or no partition, region or account) is one unparsed row; only a failed read of the listing itself leaves the calls unread. Each row falls in
exactly one class of a closed table: own stop (the run's task with every bind held, the test's whole cluster, the token), foreign refused (an error code
of ``STOP_REFUSALS`` and no answer), foreign success (a task that names neither the run's ID nor a launcher identity of the run), foreign success of the
run's task (every bind held, no token), unparsed (a row that did not parse, a success without an answer of the StopTask answer's form, another error
code) or contradiction (sources that disagree in any identity field, a failed call with an answer, a task that names the run but fails a bind, or two
records of one task ID whose identity fields differ). The verdict order is fixed: the token on a foreign success gives ``fail``; a stop of the run's task
without an own stop gives ``fail`` only when no row could be the test's own earlier stop (an unparsed row, a page not read or a contradicting row with the
token from before that stop), as a later stop proves no interruption; then any unparsed or contradicting row gives ``unproven``; then exactly one own stop
and no other stop of the run's task, by the test's operator, is the call. The ECS listing changes no class: while ECS still lists a stopped task of the run
(one hour), its whole identity must be the one the call answers, and its stop time and reason are a second read that must agree. The call must fall after
the run took the lease and before the rerun took it, and that run wrote no recovery record.
Two reads that disagree give ``unproven``. Each new snapshot's time in ``snapshot_times`` is the S3 ``LastModified`` of the first metadata
file in the table's ``metadata-log`` that holds it (walked back from the current metadata file within the read budget, proving continuity at each step
``L[i]`` by requiring its own ``metadata-log`` to equal ``L[:i]`` in URIs and ``timestamp-ms`` values and to be present when ``i > 0``, verifying every
read metadata file via exact-key ``list_object_versions`` for a complete listing with one version and no delete marker, and requiring S3 ``LastModified``
values along the chain to be non-decreasing from older to newer): each new snapshot on main must fall on or after the second of the rerun's lease take
and before one second after its release, and each snapshot on the interrupted run's branch on or after its run's lease take, before the rerun's lease take
second (same S3 clock: falling in the take's second is unproven, failing only from one second after the take) and before its task stopped (after ECS
dropped the task: the StopTask call and the 120 s of ECS's largest stop timeout) by ``BAND`` (``2 * CLOCK_ALLOWANCE + ONE_SECOND``; within ``BAND`` is
unproven).
The publish_runs data file added since the baseline must be one file of one row whose run_id bounds (the column's minimum and maximum that the
writer records in the manifest) name the rerun. The submitted conf of both runs is the whole conf of the test's start: its run ID, mode ``real`` and the
baseline's silver run. Airflow's audit log rows of the closed list of events that set a pause state (``PAUSE_EVENTS``: ``patch_dag``, ``patch_dags``,
``bulk_dags``, ``cli_dag_pause`` and ``cli_dag_unpause``, whatever DAG they name) after the plan's audit row ID show a pause that was cleared since. A row
that names no DAG, or a DAG filter that may match the DAG (a CLI DAG ID that is a regex or a part of the DAG's ID, a bulk change), is a row whose effect
is not shown.

``check <step>`` reads the objects of one step after the operator ran it and prints ``holds``, ``not yet``, ``unexpected`` or ``unproven``:

    start    exactly one new run, the named one, with the token as its note and running, one RUNNING task of the job for it, the publish lease held by that
             run, no table head moved and no snapshot but those of its own publish branch (holds: the stop command for that task's ARN is printed)
    stop     that task STOPPED with stop code UserInitiated and the token as its stopped reason, its run failed, the lease still held by the run, no head moved
             (the stop landed inside the publish), the lease history shows the run took the lease before the stop, and the rerun not started
    rerun    exactly one new run besides the first, the rerun, with the token as its note and success, the first run failed

Every step is ``unexpected`` when a named run was submitted with another conf than the test's start, or the audit log shows a pause of the DAG since the
baseline, and ``unproven`` when a fact it needs cannot be read. A step is ``unexpected`` only on a complete read of its records (the completeness rule
below, at the step's level); on an incomplete read it is ``unproven`` and its faults are only counted as suspected. The stop command is printed only when
check start holds.

``verdict`` is ``pass`` only when every record it needs was read in full and validated and every check below is true. One completeness rule
(``record_gaps``) covers every record: the run listing and each row, every ECS page (one per listing), ARN and description, the lease object, its version
listing and every version in the test window, each table's catalog answer, metadata file, manifest list, manifest and data-file read, the recovery record
and the metadata files it names, the stored backup, the interrupted run's recovery record, CloudTrail's one page and every StopTask record. One unread,
malformed, missing or duplicate record makes the verdict ``unproven``, never ``pass`` and never ``fail``; the faults that the readable records show are
then listed as suspected, by check and count, with no received value. ``fail`` is given only on a complete read, when a check finds a fault:
reads_agree, counts, files_present, history, one_publish, no_extra_snapshot, recovery, lease_released, lease_history, stop_in_publish, snapshot_times,
ledger_rows, runs_settled, tasks_marked, dag_active, no_pause. A task of the baseline that a user stopped since, an extra run, an extra task, a stop whose
reason is not the token, a stop before the interrupted run took its lease, a second snapshot on a table's main, a branch of this test that holds more than one
new snapshot, a snapshot that no branch of this test holds, a snapshot made outside its run's lease, a lease write of no run of this test, a pause in the audit
log, another conf or a rerun that failed gives ``fail``. A DAG that reads paused, a run that has not ended, a stopped task that left the ECS listing (ECS
keeps a stopped task one hour), a lease history that does not reach the baseline's lease and an audit log row whose effect is not shown give ``unproven``.

The reads run under one bound on the monotonic clock. The ECS, S3, CloudTrail and STS clients are wrapped to serve reads only (``ReadOnly``); the project
profile needs ``ecs:ListTasks``, ``ecs:DescribeTasks``, ``s3:GetObject``, ``s3:GetObjectVersion``, ``s3:ListBucketVersions`` and
``cloudtrail:LookupEvents`` (``sts:GetCallerIdentity`` needs no permission). Airflow is read through one command
of the project, ``trigger_dag --runs``. The catalog reads need Polaris on the loopback port 8181 of the machine that runs the tool and the stored credentials of
the read-only principal; the token request to Polaris is the only POST.

**Limits of a stateless verifier.** Nothing remembers what an earlier command saw. The rerun's own task is read from ECS, which lists a stopped task one
hour: a verdict more than an hour after the rerun ended is ``unproven``. A first and only upload of a data file in the same S3 second as its listing
manifest, or earlier, is not detected (accepted limit). A data file deleted and then restored by removing its delete marker leaves its first version
current and no trace that the tool reads. A ``metadata-log`` that is not a continuous history, has a rewritten or recreated metadata file (or incomplete
version listing), has decreasing S3 ``LastModified`` times from older to newer, or cannot be walked to a file lacking the snapshot within the read
budget gives ``unproven``. A deliberately forged metadata history made by someone with S3 and catalog write access during the test (a copy under fresh keys
with the catalog pointed at it, or a rewrite whose earlier versions were permanently deleted) is not detected (accepted limit): each file of it has one
version, so reads cannot tell it from the history the publish wrote. Ordering an interrupted-branch snapshot's S3 time against ECS ``stoppedAt`` (or
CloudTrail plus ``STOP_GRACE``) with ``BAND``
assumes each AWS service's clock stayed within the plan's measured ``CLOCK_ALLOWANCE`` between the event and the read. The publish_runs row's snapshot_set
column is not read from the data file (no Parquet reader runs in
memory here, and the column's bounds are truncated); the recovery record's ledger carries it. A pause by an event outside ``PAUSE_EVENTS`` (Airflow 3.4.1's
routes and CLI commands that set ``is_paused``) is not seen. A recovery record of another mode than ``real`` (a fixture publish) gives ``unproven``: a live
verdict judges a real publish only. A StopTask record without the answered task in its ``responseElements`` binds no task, so the verdict is ``unproven``
whether or not ECS still lists the task (the owner's read-only CloudTrail lookup found it in every successful call and in no failed one).

Exit status: ``check`` 0 holds, 3 not yet, 4 unexpected, 5 unproven. ``verdict`` 0 pass, 1 fail, 5 unproven. 2 refused or a wrong command line."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import os
import re
import secrets
import shlex
import stat
import sys
import threading
import time
import urllib.parse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future
from concurrent.futures import wait as wait_for
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from itertools import combinations, pairwise
from pathlib import Path
from typing import Any

import fastavro
from botocore import parsers
from botocore.exceptions import ClientError

from orchestration.ecs_adapter import HOST_SUFFIX, EcsAdapter
from scripts.lakehouse import layer_acceptance
from scripts.lakehouse.date_header import HTTP_DATE, http_date
from scripts.lakehouse.gold_publish import SNAPSHOT_IDS, SnapshotRow
from scripts.process import CompletedProcess, run_command

ROOT = Path(__file__).resolve().parents[2]
LAYER = "gold"
DAG = "gold_transform_dag"
STEPS = ("start", "stop", "rerun")
BRANCH_PREFIX = "publish_"  # the branch prefix of the gold publish contract (gold_publish.branch_name)
SETTINGS_FILE = ROOT / "infra/deployment.auto.tfvars.json"
CONTRACT_FILE = ROOT / "data_contracts/lakehouse/gold_contract.json"
LEASE_KEY = "lakehouse/publish_locks/{namespace}.json"
COMMITTED_KEY = "lakehouse/catalog_backups/catalog_committed_{run}.json"  # gold_publish.committed_name in the folder of the backups
BACKUP_KEY = "lakehouse/catalog_backups/catalog_backup_{run}.json"  # gold_publish.backup_name: its SHA-256 is the recovery record's backup_sha256
MANIFEST_DELETED = 2  # the status of a manifest entry whose data file the snapshot no longer holds (the Iceberg manifest entry status DELETED)
S3_PAGE = 1000  # the page size of a version listing that names no MaxKeys (the S3 API reference: ListObjectVersions, max-keys)
ECS_PAGE = 100  # the most task ARNs of one ListTasks page asked without maxResults (botocore's ecs service model: ListTasks, maxResults)
TRAIL_PAGE_SIZE = 50  # the MaxResults of each LookupEvents page (botocore's cloudtrail service model: LookupEvents, MaxResults 1 to 50)
MAX_LEASE_VERSIONS = 64  # lease versions read back from the newest to the baseline's
MAX_VERSION_PAGES = 100  # bound on exact-key list_object_versions pagination
DESCRIBE_BATCH = 100
ATTEMPTS = range(1, 100)  # the launch attempts the launcher accepts (orchestration.ecs_launch: 1 to 99)
READ_SECONDS = 900.0  # the bound of one command's reads
MAX_OBJECT = 64 * 1024 * 1024  # the largest object that a read takes
MAX_BASELINE = 4 * 1024 * 1024
MAX_CLOCK_READINGS = 1000  # the replies of one ``trigger_dag --runs`` command that its listing may hold (it makes fewer than 20)
ECS_READS = frozenset({"list_tasks", "describe_tasks"})
S3_READS = frozenset({"get_object", "head_object", "list_object_versions"})
TRAIL_READS = frozenset({"lookup_events"})
STS_READS = frozenset({"get_caller_identity"})
STOP_GRACE = 120.0  # seconds a stopped task may still run after its StopTask call: the largest stopTimeout that ECS accepts
STOP_AGREE = 900.0  # seconds between the StopTask call (CloudTrail) and the task's stop (ECS) within which the two reads agree
CHECK_EXIT = {"holds": 0, "not yet": 3, "unexpected": 4, "unproven": 5}
VERDICT_EXIT = {"pass": 0, "fail": 1, "unproven": 5}
REFUSED = 2
RUNS_COMMAND = ["--dag", DAG, "--runs", "--wait-seconds", "60"]
ACTIVATE_COMMAND = f".venv/bin/python -m scripts.orchestration.trigger_dag --dag {DAG} --activate --wait-seconds 60"
PRECONDITION = (
    "the catalog reads need Polaris on 127.0.0.1:8181 of this machine (an owner-opened tunnel to the AWS host, or a local catalog) "
    "and the stored read-only principal"
)
CHECKS = (
    "reads_agree",
    "counts",
    "files_present",
    "history",
    "one_publish",
    "no_extra_snapshot",
    "recovery",
    "lease_released",
    "lease_history",
    "stop_in_publish",
    "snapshot_times",
    "ledger_rows",
    "runs_settled",
    "tasks_marked",
    "dag_active",
    "no_pause",
)
ONE_SECOND = 1.0  # S3 keeps a modification time to the second: a time within a second of one is not ordered by it
CLOCK_ALLOWANCE = 2.0  # seconds: a Date header has whole seconds on the server's side and this machine's read of it one more, so two offsets within this agree
BAND = 2 * CLOCK_ALLOWANCE + ONE_SECOND  # two AWS service clocks may differ by 2 * CLOCK_ALLOWANCE, plus one second of S3 truncation
# A lease's expiry is written with the job's own clock and the lease records no write time or length, so the verifier never compares it with S3's clock. It
# judges the lease by its age on S3's one clock (the Date of the reply that returned it less the object's LastModified) against the shortest and the longest
# lease that the job writes (layer_run.publish_lease: the task's time left, which is positive, plus STEP_GRACE_SECONDS and LEASE_STOP_MARGIN_SECONDS). The age
# is the job's own elapsed time whatever the job's clock reads, so no clock offset enters the judgment.
LEASE_MIN_SECONDS = 180.0  # STEP_GRACE_SECONDS (60) + LEASE_STOP_MARGIN_SECONDS (120): a lease of a task with no time left is never written
LEASE_MAX_SECONDS = 21780.0  # the gold job's deadline (config/orchestration/ecs_broker_jobs.json, 21600) + the 180 s
LEASE_MARGIN_SECONDS = 2 * CLOCK_ALLOWANCE  # the age is read from two whole-second times of two S3 replies: a margin only ever moves a lease to "neither"
LEASE_EDGE = (
    f"its age on S3's clock lies between {LEASE_MIN_SECONDS - LEASE_MARGIN_SECONDS:g} s and {LEASE_MAX_SECONDS + LEASE_MARGIN_SECONDS:g} s, "
    "so the job's own clock, which wrote its expiry, may read it expired or held"
)
LEASE_UNREAD = "the AWS server's time or the modification time of the lease read was not read, so the lease's age cannot be judged"
INT64 = 2**63 - 1
MAX_TEXT = 4096
MAX_ITEMS = 100_000
# The closed caller grammar: the ARNs that GetCallerIdentity answers for a caller (the IAM user guide: IAM identifiers, IAM ARNs). Names follow the pinned
# botocore models: iam userNameType and roleNameType ([\w+=,.@-], 1 to 64), iam pathType (/ or /<printable ASCII>/), sts roleSessionNameType ([\w+=,.@-],
# 2 to 64) and sts userNameType for a federated user ([\w+=,.@-], 2 to 32). An assumed role's ARN names the role without its path. Every part is non-empty.
IAM_NAME = r"[A-Za-z0-9_+=,.@-]"
IAM_PRINCIPAL = rf"(?:root|(?:user|role)/(?:[\x21-\x7e]{{1,510}}/)?{IAM_NAME}{{1,64}})"
STS_PRINCIPAL = rf"(?:assumed-role/{IAM_NAME}{{1,64}}/{IAM_NAME}{{2,64}}|federated-user/{IAM_NAME}{{2,32}})"
IAM_CALLER = re.compile(rf"arn:(aws[a-z-]*):iam::([0-9]{{12}}):{IAM_PRINCIPAL}")
STS_CALLER = re.compile(rf"arn:(aws[a-z-]*):sts::([0-9]{{12}}):{STS_PRINCIPAL}")
FORM = {
    "run": re.compile(r"gold_[a-f0-9]{8}"),
    "silver": re.compile(r"silver_[a-f0-9]{8}"),
    "cluster": re.compile(r"[A-Za-z0-9_-]{1,255}"),
    "token": re.compile(r"publish_fault_test:[0-9a-f]{32}"),
    "hex32": re.compile(r"[0-9a-f]{32}"),
    "region": re.compile(r"(?=[a-z0-9-]{3,64}\Z)[a-z0-9]+(?:-[a-z0-9]+)+"),  # hyphen-separated lowercase parts, none empty (us-west-2, us-gov-west-1)
    "account": re.compile(r"[0-9]{12}"),
    "cluster_arn": re.compile(r"arn:(aws[a-z-]*):ecs:([a-z0-9-]{1,64}):([0-9]{12}):cluster/([A-Za-z0-9_-]{1,255})"),
    "task_arn": re.compile(r"arn:(aws[a-z-]*):ecs:([a-z0-9-]{1,64}):([0-9]{12}):task/([A-Za-z0-9_-]{1,255})/([0-9a-f]{32})"),
    "caller_arn": re.compile(f"(?:{IAM_CALLER.pattern})|(?:{STS_CALLER.pattern})"),  # the closed caller grammar (``caller_parts``)
    "hex64": re.compile(r"[0-9a-f]{64}"),
    "ident": re.compile(r"[a-z][a-z0-9_]{0,62}"),
    "uuid": re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"),
    "digits": re.compile(r"[0-9]{1,19}"),
    "snapshot_id": re.compile(r"[1-9][0-9]{0,18}"),
    "stamp": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z"),
    "http_date": HTTP_DATE,  # the form of a Date header; ``http_date`` then reads it (a weekday or a date that is no date is refused)
    "when": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})"),
    "uri": re.compile(r"s3a?://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/[\x21-\x7e]{1,1024}"),
    "arn": re.compile(r"arn:aws[a-z-]*:ecs:[a-z0-9-]+:[0-9]{12}:task/[A-Za-z0-9_/-]{1,255}"),
    "definition": re.compile(r"arn:aws[a-z-]*:ecs:[a-z0-9-]+:[0-9]{12}:task-definition/[A-Za-z0-9_-]{1,255}:[1-9][0-9]*"),
    "airflow": re.compile(r"[A-Za-z0-9_:.+-]{1,250}"),
    "state": re.compile(r"[a-z_]{1,30}"),
    "ref": re.compile(r"[A-Za-z0-9_.-]{1,255}"),
    "ref_type": re.compile(r"branch|tag"),
}


class Refused(Exception):
    """The command line, the baseline or a precondition is not one the test can use."""


class WaitExpired(Exception):
    def __init__(self, what: str, seconds: float) -> None:
        super().__init__(f"the wait for {what} ended at {seconds:g} s")


class ReadOnlyViolation(Exception):
    """A client of the tool was asked for a call that is not a read."""


class SchemaError(Exception):
    """An input is outside its closed schema; the message holds the field path and the rule, never the value."""


class Unshown(ValueError):
    """A fact that the reads cannot show (an incomplete or ambiguous record); the message is fixed text and names no value."""


@dataclass(frozen=True)
class Reading:
    """One reply's Date header (its text, None when the reply had no usable one) and this machine's wall clock (epoch seconds) when the reply came."""

    date: str | None
    local: float

    @property
    def server(self) -> float | None:
        """The server's time of the reply in epoch seconds (a whole second), or None when its Date header is no header of the one form ``http_date`` reads."""
        moment = http_date(self.date)
        return None if moment is None else moment.timestamp()


class Trace:
    """Every reply of the AWS clients of one command, as a ``Reading``: AWS is one service here, and the replies of its services must agree on one clock. An
    error reply counts as much as a successful one (``ReadOnly`` notes the headers that botocore keeps in the error's response): an S3 404 is the evidence of
    an absent record, so its Date is read by the same rule."""

    def __init__(self, wall: Callable[[], float]) -> None:
        self.wall = wall
        self.readings: list[Reading] = []

    def note(self, reply: Any) -> None:
        self.readings.append(reading_of(reply, self.wall()))


def reading_of(reply: Any, local: float) -> Reading:
    """The reading of one AWS reply: botocore keeps the HTTP headers of every reply in ``ResponseMetadata.HTTPHeaders`` (names in lower case)."""
    meta = reply.get("ResponseMetadata") if isinstance(reply, Mapping) else None
    headers = meta.get("HTTPHeaders") if isinstance(meta, Mapping) else None
    date = headers.get("date") if isinstance(headers, Mapping) else None
    return Reading(date if isinstance(date, str) else None, local)


class ReadOnly:
    """A client that serves the named read calls and raises ``ReadOnlyViolation`` for every other attribute: no stop, put, trigger or pause reaches the wire.
    With a ``trace`` each read, successful or answered with an error, is noted in it."""

    __slots__ = ("_client", "_reads", "_trace")

    def __init__(self, client: Any, reads: frozenset[str], trace: Trace | None = None) -> None:
        self._client, self._reads, self._trace = client, reads, trace

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_") or name not in self._reads:
            raise ReadOnlyViolation(f"{name} is not a read call")
        call = getattr(self._client, name)
        trace = self._trace
        if trace is None:
            return call

        def traced(*arguments: Any, **keywords: Any) -> Any:
            try:
                reply = call(*arguments, **keywords)
            except ClientError as error:
                trace.note(error.response)
                raise
            trace.note(reply)
            return reply

        return traced


# -- the closed schemas and the one validator -------------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Free:
    """A field that must be present and that the tool does not look into."""


@dataclass(frozen=True)
class Int:
    lo: int = 0
    hi: int = INT64


@dataclass(frozen=True)
class Num:
    lo: float = 0
    hi: float = 4e9


@dataclass(frozen=True)
class Text:
    """A string of an allowed form and length; ``most`` bounds the number that a string of digits names."""

    form: re.Pattern[str] | None = None
    empty: bool = False
    limit: int = MAX_TEXT
    most: int | None = None


@dataclass(frozen=True)
class Stamp:
    """A time as the AWS SDK parses it: a datetime with its zone."""


@dataclass(frozen=True)
class Bytes:
    limit: int = MAX_TEXT


@dataclass(frozen=True)
class Is:
    value: Any


@dataclass(frozen=True)
class Maybe:
    inner: Schema


@dataclass(frozen=True)
class Seq:
    """A list of one form of item; ``unique`` names the members whose value no two items share (the keys of a map written as a list of items)."""

    item: Schema
    limit: int = MAX_ITEMS
    unique: tuple[str, ...] = ()


@dataclass(frozen=True)
class Table:
    """A map from texts to one form of value; ``per_key`` gives the form of named keys instead."""

    key: Text
    value: Schema
    limit: int = MAX_ITEMS
    per_key: Mapping[str, Schema] | None = None


@dataclass(frozen=True)
class Rec:
    """An object with exactly these keys; the ``optional`` ones may be absent."""

    fields: Mapping[str, Schema]
    optional: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Either:
    options: tuple[Schema, ...]


Schema = Free | Int | Num | Text | Stamp | Bytes | Is | Maybe | Seq | Table | Rec | Either


def check(value: Any, schema: Schema, path: str) -> None:
    """Raise ``SchemaError`` unless ``value`` is exactly what ``schema`` allows. Exact types: ``type(value) is``, so a boolean is no integer."""
    match schema:
        case Free():
            return
        case Int(lo, hi):
            if type(value) is not int:
                raise SchemaError(f"{path}: not an integer")
            if not lo <= value <= hi:
                raise SchemaError(f"{path}: integer out of range")
        case Num(lo, hi):
            if type(value) not in (int, float):
                raise SchemaError(f"{path}: not a number")
            if not lo <= value <= hi:
                raise SchemaError(f"{path}: number out of range")
        case Text(form, empty, limit, most):
            if type(value) is not str:
                raise SchemaError(f"{path}: not a text")
            if len(value) > limit or (not value and not empty) or (form is not None and form.fullmatch(value) is None):
                raise SchemaError(f"{path}: text out of form")
            if most is not None and int(value) > most:
                raise SchemaError(f"{path}: number out of range")
        case Stamp():
            if type(value) is not datetime or value.tzinfo is None:
                raise SchemaError(f"{path}: not a time with its zone")
        case Bytes(limit):
            if type(value) is not bytes or len(value) > limit:
                raise SchemaError(f"{path}: not bytes of an allowed length")
        case Is(constant):
            if type(value) is not type(constant) or value != constant:
                raise SchemaError(f"{path}: not the fixed value")
        case Maybe(inner):
            if value is not None:
                check(value, inner, path)
        case Seq(item, limit, unique):
            if type(value) is not list or len(value) > limit:
                raise SchemaError(f"{path}: not a list of an allowed length")
            for position, element in enumerate(value):
                check(element, item, f"{path}[{position}]")
            for member in unique:
                values = [element[member] for element in value]
                if len(set(values)) != len(values):
                    raise SchemaError(f"{path}: two items share one {member}")
        case Table(key, item, limit, per_key):
            if type(value) is not dict or len(value) > limit:
                raise SchemaError(f"{path}: not a map of an allowed size")
            named = per_key or {}
            for position, (name, element) in enumerate(value.items()):
                check(name, key, f"{path} key {position}")
                check(element, named.get(name, item), f"{path}[{name!r}]" if name in named else f"{path}[entry {position}]")
        case Rec(fields, optional):
            if type(value) is not dict:
                raise SchemaError(f"{path}: not an object")
            if any(type(name) is not str for name in value):
                raise SchemaError(f"{path}: a key is not a text")
            if set(value) - set(fields):
                raise SchemaError(f"{path}: a key outside the schema")
            missing = [name for name in fields if name not in value and name not in optional]
            if missing:
                raise SchemaError(f"{path}: missing key {missing[0]!r}")
            for name, element in value.items():
                check(element, fields[name], f"{path}.{name}")
        case Either(options):
            errors: list[str] = []
            for option in options:
                try:
                    check(value, option, path)
                    return
                except SchemaError as error:
                    errors.append(str(error))
            raise SchemaError(f"{path}: no allowed form matches ({errors[0]})")


def text(name: str, *, empty: bool = False) -> Text:
    return Text(FORM[name], empty)


def rec(required: Mapping[str, Schema], optional: Mapping[str, Schema] | None = None) -> Rec:
    return Rec({**required, **(optional or {})}, frozenset(optional or {}))


FLAG = Either((Is(True), Is(False)))
STAMP = Stamp()
SNAPSHOT = Int(SNAPSHOT_IDS.start, SNAPSHOT_IDS.stop - 1)  # Iceberg's snapshot ID, the range of gold_publish.SnapshotRow
HEAD = Either((Is(-1), SNAPSHOT))  # a current snapshot ID: -1 names no snapshot
DIGITS = Text(FORM["digits"], most=INT64)
COUNT = Int(0, INT64)
SMALL = Int(0, 2**31)
URI = text("uri")
STRINGS = Table(Text(), Text(empty=True))
LEASE = Either(
    (
        rec({"run_id": text("run"), "layer": Text(), "namespace": text("ident"), "token": text("hex32"), "expires_at": Num(), "expires_utc": text("stamp")}),
        rec({"token": text("hex32"), "expires_at": Is(0), "released": Is(True)}),
    )
)
REF = rec({"snapshot-id": SNAPSHOT, "type": text("ref_type")}, {"max-ref-age-ms": COUNT, "max-snapshot-age-ms": COUNT, "min-snapshots-to-keep": SMALL})
SUMMARY = Table(
    Text(),
    Text(empty=True),
    per_key={name: DIGITS for name in ("total-records", "total-data-files", "added-data-files", "deleted-data-files")},
)
FIELD = rec({"id": SMALL, "name": Text(), "required": FLAG, "type": Free()}, {"doc": Text(empty=True), "initial-default": Free(), "write-default": Free()})
TABLE_SCHEMA = rec({"type": Is("struct"), "schema-id": SMALL, "fields": Seq(FIELD, unique=("name", "id"))}, {"identifier-field-ids": Seq(SMALL)})
SNAPSHOT_ENTRY = rec(
    {"snapshot-id": SNAPSHOT, "sequence-number": COUNT, "timestamp-ms": COUNT, "manifest-list": URI, "summary": SUMMARY},
    {"parent-snapshot-id": Maybe(SNAPSHOT), "schema-id": SMALL, "first-row-id": COUNT, "added-rows": COUNT},
)
METADATA = rec(
    {
        "format-version": Int(1, 3),
        "table-uuid": text("uuid"),
        "location": URI,
        "last-sequence-number": COUNT,
        "current-snapshot-id": HEAD,
        "refs": Table(text("ref"), REF),
        "snapshots": Seq(SNAPSHOT_ENTRY, unique=("snapshot-id",)),
    },
    {
        "last-updated-ms": COUNT,
        "last-column-id": SMALL,
        "schema": Free(),
        "schemas": Seq(TABLE_SCHEMA, unique=("schema-id",)),
        "current-schema-id": SMALL,
        "partition-spec": Free(),
        "partition-specs": Seq(Free()),
        "default-spec-id": SMALL,
        "last-partition-id": SMALL,
        "sort-orders": Seq(Free()),
        "default-sort-order-id": SMALL,
        "properties": STRINGS,
        "snapshot-log": Seq(rec({"timestamp-ms": COUNT, "snapshot-id": SNAPSHOT})),
        "metadata-log": Seq(rec({"timestamp-ms": COUNT, "metadata-file": URI})),
        "statistics": Seq(Free()),
        "partition-statistics": Seq(Free()),
        "next-row-id": COUNT,
        "encryption-keys": Seq(Free()),
    },
)
CATALOG = rec({"metadata-location": URI, "metadata": METADATA}, {"config": STRINGS, "storage-credentials": Seq(Free())})
MANIFEST_FILE = rec(
    {"manifest_path": URI, "manifest_length": COUNT},
    {
        "partition_spec_id": SMALL,
        "content": Int(0, 1),
        "sequence_number": COUNT,
        "min_sequence_number": COUNT,
        "added_snapshot_id": Maybe(SNAPSHOT),
        "added_data_files_count": Maybe(COUNT),
        "existing_data_files_count": Maybe(COUNT),
        "deleted_data_files_count": Maybe(COUNT),
        "added_files_count": Maybe(COUNT),
        "existing_files_count": Maybe(COUNT),
        "deleted_files_count": Maybe(COUNT),
        "added_rows_count": Maybe(COUNT),
        "existing_rows_count": Maybe(COUNT),
        "deleted_rows_count": Maybe(COUNT),
        "partitions": Maybe(Seq(Free())),
        "key_metadata": Maybe(Free()),
        "first_row_id": Maybe(COUNT),
    },
)
BOUNDS = Maybe(Seq(rec({"key": SMALL, "value": Bytes()}), unique=("key",)))  # a column's bound by its field ID, as Iceberg writes a map with int keys to Avro
DATA_FILE = rec(
    {"file_path": URI, "record_count": COUNT},
    {
        "content": Int(0, 2),
        "file_format": Text(),
        "partition": Free(),
        "file_size_in_bytes": COUNT,
        "block_size_in_bytes": COUNT,
        "column_sizes": Maybe(Free()),
        "value_counts": Maybe(Free()),
        "null_value_counts": Maybe(Free()),
        "nan_value_counts": Maybe(Free()),
        "distinct_counts": Maybe(Free()),
        "lower_bounds": BOUNDS,
        "upper_bounds": BOUNDS,
        "key_metadata": Maybe(Free()),
        "split_offsets": Maybe(Free()),
        "equality_ids": Maybe(Free()),
        "sort_order_id": Maybe(SMALL),
        "first_row_id": Maybe(COUNT),
        "referenced_data_file": Maybe(Text()),
        "content_offset": Maybe(COUNT),
        "content_size_in_bytes": Maybe(COUNT),
    },
)
MANIFEST_ENTRY = rec(
    {"status": Int(0, 2), "data_file": DATA_FILE}, {"snapshot_id": Maybe(SNAPSHOT), "sequence_number": Maybe(COUNT), "file_sequence_number": Maybe(COUNT)}
)
PAUSE_EVENTS = ("patch_dag", "patch_dags", "bulk_dags", "cli_dag_pause", "cli_dag_unpause")  # Airflow 3.4.1, as trigger_dag.PAUSE_EVENTS
CLI_PAUSE = {"cli_dag_pause": True, "cli_dag_unpause": False}  # the CLI commands' effect, named by the event
CONF = Maybe(Table(Text(), Free(), per_key={"run_id": text("airflow"), "silver_snapshot_run": text("silver"), "mode": Text()}))
PAUSE_EVENT = rec(
    {"id": COUNT, "when": text("when"), "event": Either(tuple(Is(name) for name in PAUSE_EVENTS)), "dag_id": Maybe(Text()), "extra": Maybe(Text(empty=True))}
)
TERMINAL = ("success", "failed")
LIVE = ("queued", "running")
RUN_STATES = (*LIVE, *TERMINAL)  # the states of an Airflow DAG run (Airflow's DagRunState)
RUN_ROW = rec({"run_id": text("airflow"), "state": Either(tuple(Is(state) for state in RUN_STATES)), "note": Maybe(Text(empty=True)), "conf": CONF})
CLOCK_READING = rec({"date": Maybe(Text()), "local": Num()})  # one Airflow reply: its Date header's text and this machine's wall clock when it came
RUN_LISTING = rec(
    {
        "dag": Is(DAG),
        "active": Maybe(FLAG),
        "window_start": Maybe(text("stamp")),
        "audit_id": COUNT,
        "runs": Seq(RUN_ROW),
        "pause_events": Seq(PAUSE_EVENT),
        "clock": Seq(CLOCK_READING, limit=MAX_CLOCK_READINGS),
    }
)  # the listing with each row's own form
LISTING_ROWS: dict[str, Schema] = {"runs": RUN_ROW, "pause_events": PAUSE_EVENT}
LISTING_UNREAD = (  # what the run listing's producer could not read (as trigger_dag.unread_reasons): each a gap of the listing
    "the DAG run listing was not read whole",
    "the DAG run listing answered a run of another DAG",
    "the pause state of the DAG was not read",
    *(f"the audit log filter {name} was not read whole" for name in PAUSE_EVENTS),
    *(f"the audit log filter {name} answered a row of an event it does not name" for name in PAUSE_EVENTS),
    *(f"the audit log filter {name} answered one row ID twice" for name in PAUSE_EVENTS),
    "the audit log filters answered one row ID as different rows",
)
RUN_LISTING_SHELL = rec(  # each row is read on its own
    {
        "dag": Is(DAG),
        "active": Maybe(FLAG),
        "window_start": Maybe(text("stamp")),
        "audit_id": COUNT,
        "runs": Seq(Free()),
        "pause_events": Seq(Free()),
        "clock": Seq(CLOCK_READING, limit=MAX_CLOCK_READINGS),
    },
    {"unread": Seq(Either(tuple(Is(why) for why in LISTING_UNREAD)))},
)
TASK_FIELDS = (  # the members of the ECS Task shape that the tool does not look into (botocore's ecs service model), each typed only as present
    "attachments",
    "attributes",
    "availabilityZone",
    "capacityProviderName",
    "clusterArn",
    "connectivity",
    "containerInstanceArn",
    "containers",
    "cpu",
    "enableExecuteCommand",
    "ephemeralStorage",
    "fargateEphemeralStorage",
    "group",
    "healthStatus",
    "inferenceAccelerators",
    "launchType",
    "memory",
    "platformFamily",
    "platformVersion",
    "tags",
    "version",
)
TASK_TIMES = ("connectivityAt", "createdAt", "executionStoppedAt", "pullStartedAt", "pullStoppedAt", "startedAt", "stoppedAt", "stoppingAt")
OVERRIDE = rec(
    {"name": Text()},
    {
        "environment": Seq(rec({"name": Text(), "value": Text(empty=True)})),
        "command": Seq(Text(empty=True)),
        "cpu": SMALL,
        "memory": SMALL,
        "memoryReservation": SMALL,
        "resourceRequirements": Seq(Free()),
    },
)
OVERRIDES = rec(
    {"containerOverrides": Seq(OVERRIDE)},
    {
        "cpu": Text(),
        "memory": Text(),
        "executionRoleArn": Text(),
        "taskRoleArn": Text(),
        "inferenceAcceleratorOverrides": Seq(Free()),
        "ephemeralStorage": Free(),
    },
)
TASK = rec(
    {"taskArn": text("arn"), "lastStatus": Text(), "desiredStatus": Text()},
    {
        "startedBy": Text(empty=True),
        "stopCode": Text(),
        "stoppedReason": Text(empty=True),
        "taskDefinitionArn": text("definition"),
        "overrides": OVERRIDES,
        **{name: Free() for name in TASK_FIELDS},
        **{name: STAMP for name in TASK_TIMES},
    },
)
STOPPED_TASK = rec(  # the task that StopTask answers with, as CloudTrail keeps it in the call's responseElements (its times are texts there)
    {"taskArn": text("arn"), "taskDefinitionArn": text("definition"), "overrides": OVERRIDES},
    {
        "startedBy": Text(empty=True),
        "lastStatus": Text(),
        "desiredStatus": Text(),
        "stopCode": Text(),
        "stoppedReason": Text(empty=True),
        **{name: Free() for name in TASK_FIELDS},
        **{name: Free() for name in TASK_TIMES},
    },
)
RAW_UNPARSED = "raw_unparsed"  # the member that the strict answer hook adds to a parsed answer: each item of the raw JSON that is not of its form
MARKS = Seq(rec({"member": Text(), "at": COUNT, "why": Text()}))
TASK_LIST = rec({"taskArns": Seq(text("arn"))}, {"nextToken": Text(), "ResponseMetadata": Free()})  # the listing with each ARN's own form
FAILURE = rec({}, {"arn": Text(), "reason": Text(), "detail": Text(empty=True)})
FAILURES = Seq(FAILURE)
TASK_PAGE = rec({"tasks": Seq(TASK), "failures": FAILURES}, {"ResponseMetadata": Free()})  # the answer with each description's own form
TASK_LIST_SHELL = rec({"taskArns": Seq(Free())}, {"nextToken": Text(), "ResponseMetadata": Free(), RAW_UNPARSED: MARKS})  # each ARN is read on its own
TASK_REPLY = rec({"tasks": Seq(Free()), "failures": Seq(Free())}, {"ResponseMetadata": Free(), RAW_UNPARSED: MARKS})  # each item is read on its own
HEAD_ANSWER = rec(  # the HeadObject answer (botocore's s3 service model): a successful one has the size, the modification time and the ETag
    {"ContentLength": COUNT, "LastModified": STAMP, "ETag": Text()},
    {
        **{
            name: Text(empty=True)
            for name in (
                "AcceptRanges",
                "Expiration",
                "Restore",
                "ArchiveStatus",
                "ChecksumCRC32",
                "ChecksumCRC32C",
                "ChecksumSHA1",
                "ChecksumSHA256",
                "VersionId",
                "CacheControl",
                "ContentDisposition",
                "ContentEncoding",
                "ContentLanguage",
                "ContentType",
                "WebsiteRedirectLocation",
                "ServerSideEncryption",
                "SSECustomerAlgorithm",
                "SSECustomerKeyMD5",
                "SSEKMSKeyId",
                "StorageClass",
                "RequestCharged",
                "ReplicationStatus",
                "ObjectLockMode",
                "ObjectLockLegalHoldStatus",
            )
        },
        "DeleteMarker": Is(False),
        "MissingMeta": SMALL,
        "Expires": STAMP,
        "Metadata": STRINGS,
        "BucketKeyEnabled": FLAG,
        "PartsCount": SMALL,
        "ObjectLockRetainUntilDate": STAMP,
        "ResponseMetadata": Free(),
    },
)
VERSION_ENTRY = rec(
    {"Key": Text(), "VersionId": Text(), "IsLatest": FLAG, "LastModified": STAMP},
    {"ETag": Text(), "ChecksumAlgorithm": Seq(Text()), "Size": COUNT, "StorageClass": Text(), "Owner": Free(), "RestoreStatus": Free()},
)
MARKER_ENTRY = rec({"Key": Text(), "VersionId": Text(), "IsLatest": FLAG, "LastModified": STAMP}, {"Owner": Free()})
VERSIONS = rec(  # the ListObjectVersions answer (botocore's s3 service model)
    {"IsTruncated": FLAG, "Name": Text(), "Prefix": Text(), "MaxKeys": SMALL},
    {
        "Versions": Seq(VERSION_ENTRY),
        "DeleteMarkers": Seq(MARKER_ENTRY),
        "KeyMarker": Text(empty=True),
        "VersionIdMarker": Text(empty=True),
        "NextKeyMarker": Text(),
        "NextVersionIdMarker": Text(),
        "Delimiter": Text(empty=True),
        "CommonPrefixes": Seq(Free()),
        "EncodingType": Text(),
        "RequestCharged": Text(),
        "ResponseMetadata": Free(),
    },
)
TRAIL_EVENT = rec(  # one event of LookupEvents (botocore's cloudtrail service model)
    {"EventId": Text(), "EventName": Is("StopTask"), "EventTime": STAMP, "CloudTrailEvent": Text(limit=MAX_OBJECT)},
    {
        "ReadOnly": Text(),
        "AccessKeyId": Text(empty=True),
        "EventSource": Text(),
        "Username": Text(empty=True),
        "Resources": Seq(rec({}, {"ResourceType": Text(), "ResourceName": Text()})),
    },
)
TRAIL_PAGE = rec({"Events": Seq(Free())}, {"NextToken": Text(), "ResponseMetadata": Free(), RAW_UNPARSED: MARKS})  # each event is read on its own (stop_row)
STOP_RECORD = rec(  # the CloudTrail record of a StopTask call (the record contents of the CloudTrail user guide; ECS's StopTask request)
    {
        "eventTime": text("when"),
        "eventSource": Is("ecs.amazonaws.com"),
        "eventName": Is("StopTask"),
        "userIdentity": Table(Text(), Free(), per_key={"arn": Text()}),
        "requestParameters": rec({"task": Text()}, {"cluster": Text(), "reason": Text(empty=True)}),
        "eventID": Text(),
    },
    {
        **{
            name: Free()
            for name in (
                "eventVersion",
                "awsRegion",
                "sourceIPAddress",
                "userAgent",
                "additionalEventData",
                "requestID",
                "eventType",
                "apiVersion",
                "managementEvent",
                "readOnly",
                "resources",
                "recipientAccountId",
                "serviceEventDetails",
                "sharedEventID",
                "vpcEndpointId",
                "vpcEndpointAccountId",
                "eventCategory",
                "addendum",
                "sessionCredentialFromConsole",
                "tlsDetails",
                "edgeDeviceDetails",
                "eventContext",
            )
        },
        "errorCode": Text(),
        "errorMessage": Text(empty=True),
        "responseElements": Maybe(Free()),  # parsed as STOP_ANSWER for every successful call (stop_row)
    },
)
STOP_ANSWER = rec({"task": STOPPED_TASK})
# The error codes of a StopTask call that ECS refused before it acted (the ECS API reference: StopTask errors and common errors of status 4xx). A failed
# call with another code, such as ServerException, InternalFailure or ServiceUnavailable, may have stopped the task.
STOP_REFUSALS = frozenset(
    {
        "AccessDeniedException",
        "ClientException",
        "ClusterNotFoundException",
        "InvalidParameterException",
        "ExpiredTokenException",
        "IncompleteSignature",
        "MalformedHttpRequestException",
        "NotAuthorized",
        "OptInRequired",
        "RequestEntityTooLargeException",
        "ThrottlingException",
        "UnknownOperationException",
        "UnrecognizedClientException",
        "ValidationError",
    }
)
# The error codes that a diagnostic names (S3's and CloudTrail's error responses and the common AWS errors); any other code is named a category only.
KNOWN_CODES = STOP_REFUSALS | frozenset(
    {
        "400",
        "403",
        "404",
        "500",
        "503",
        "AccessDenied",
        "ExpiredToken",
        "InternalError",
        "InvalidArgument",
        "InvalidObjectState",
        "InvalidRequest",
        "InvalidTimeRangeException",
        "InvalidToken",
        "NoSuchBucket",
        "NoSuchKey",
        "NoSuchVersion",
        "NotFound",
        "OperationNotPermittedException",
        "RequestTimeout",
        "ServiceUnavailable",
        "SlowDown",
        "Throttling",
    }
)
STOP_CODES = frozenset(  # the stop codes of an ECS task (the ECS API reference: Task, stopCode)
    {"TaskFailedToStart", "EssentialContainerExited", "UserInitiated", "ServiceSchedulerInitiated", "SpotInterruption", "TerminationNotice"}
)
TASK_STATUSES = frozenset(  # the lifecycle states of an ECS task (the ECS developer guide: task lifecycle)
    {"PROVISIONING", "PENDING", "ACTIVATING", "RUNNING", "DEACTIVATING", "STOPPING", "DEPROVISIONING", "STOPPED", "DELETED"}
)
# The desired states of an ECS task: the pinned botocore ecs model's DesiredStatus enum without PENDING, which its ListTasks desiredStatus documentation
# says ECS never sets ("only a task's lastStatus may have a value of PENDING").
DESIRED_STATUSES = frozenset({"RUNNING", "STOPPED"})
CALLER = rec({"UserId": Text(), "Account": Text(), "Arn": Text()}, {"ResponseMetadata": Free()})  # the GetCallerIdentity answer
SHOT = rec({"main": SNAPSHOT, "parents": Table(Text(FORM["snapshot_id"], most=INT64), Maybe(SNAPSHOT)), "refs": Table(text("ref"), SNAPSHOT), "records": COUNT})
ANCHOR = rec({"date": text("http_date"), "local": Num()})  # a service's first reply of the plan: its Date header and this machine's wall clock when it came
BASELINE = rec(
    {
        "schema": Is(5),
        "token": text("token"),
        "time": text("stamp"),
        "airflow_window": text("stamp"),
        "airflow_audit_id": COUNT,
        "clock": rec({"airflow": ANCHOR, "aws": ANCHOR}),
        "target": rec({"run": text("run"), "rerun": text("run"), "silver_run": text("silver"), "cluster": text("cluster")}),
        "namespace": text("ident"),
        "family": text("cluster"),
        "tables": Table(text("ident"), SHOT, limit=64),
        "runs_table": SHOT,
        "runs_name": text("ident"),
        "lease": LEASE,
        "lease_version": Text(),
        "tasks": Table(
            text("arn"),
            rec(
                {
                    "status": Either(tuple(Is(status) for status in sorted(TASK_STATUSES))),
                    "code": Either((Is(""), *(Is(code) for code in sorted(STOP_CODES)))),
                    "reason_digest": text("hex64"),
                }
            ),
        ),
        "runs": Table(text("airflow"), rec({"state": text("state"), "note": Text(empty=True)})),
        "active": Is(True),
        "operator": text("caller_arn"),
    }
)
BACKUP = rec(  # gold_publish.catalog_backup: the catalog state of each table of the layer before the commit (schema gold_publish.SCHEMA)
    {
        "schema": Is(1),
        "run_id": text("run"),
        "namespace": text("ident"),
        "tables": Table(
            text("ident"),
            rec({"metadata_file": Maybe(URI), "refs": Table(text("ref"), SNAPSHOT), "snapshots": Seq(Free())}),  # each row is a gold_publish.SnapshotRow
            limit=64,
        ),
    }
)
RECOVERY = rec(
    {
        "schema": Is(2),
        "kind": Is("committed"),
        "run_id": text("run"),
        "namespace": text("ident"),
        "mode": Text(),
        "runs_table": text("ident"),
        "snapshot_set": Table(text("ident"), SNAPSHOT, limit=64),
        "publish_run": rec({"sealed_sha256": text("hex64"), "export_manifest_sha256": text("hex64"), "backup_sha256": text("hex64")}),
        "tables": Table(
            text("ident"),
            rec({"metadata_file": URI, "main_snapshot_id": SNAPSHOT}, {"runs": Table(text("run"), Table(text("ident"), SNAPSHOT, limit=64))}),
            limit=64,
        ),
    }
)


def wire_form(schema: Schema) -> Schema:
    """The form of ``schema`` in the raw JSON of an AWS answer, before botocore parses it: a time is epoch seconds (AWS's JSON protocol) or a text that
    botocore also reads as a time; every other form is the same."""
    match schema:
        case Stamp():
            return Either((Num(), Text()))
        case Maybe(inner):
            return Maybe(wire_form(inner))
        case Seq(item, limit, unique):
            return Seq(wire_form(item), limit, unique)
        case Table(key, value, limit, per_key):
            return Table(key, wire_form(value), limit, None if per_key is None else {name: wire_form(form) for name, form in per_key.items()})
        case Rec(fields, optional):
            return Rec({name: wire_form(form) for name, form in fields.items()}, optional)
        case Either(options):
            return Either(tuple(wire_form(option) for option in options))
    return schema


# The raw answers of the calls the verifier makes through botocore, by operation: the closed form of the answer's outer object (each member that holds
# items is a list of anything there) and the closed form of each item of those members. An item is judged on its own (``strict_answer``).
RAW_ANSWERS: dict[str, tuple[Rec, dict[str, Schema]]] = {
    "ListTasks": (rec({"taskArns": Seq(Free())}, {"nextToken": Text()}), {"taskArns": text("arn")}),
    "DescribeTasks": (rec({"tasks": Seq(Free()), "failures": Seq(Free())}), {"tasks": wire_form(TASK), "failures": FAILURE}),
    "LookupEvents": (rec({"Events": Seq(Free())}, {"NextToken": Text()}), {"Events": wire_form(TRAIL_EVENT)}),
}


class NamedTwice(ValueError):
    """A JSON object names one key twice."""


class Doubled(dict[str, Any]):
    """A JSON object that names a key twice, as the second reading of a refused document marks it to find its path."""


def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise NamedTwice("a key is named twice")
    return found


def marked_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    return Doubled(pairs) if len(dict(pairs)) != len(pairs) else dict(pairs)


def twice_at(value: Any, schema: Schema, path: str) -> str | None:
    """The path of the first object that names a key twice, named as ``check`` names a path: a key of a closed record by its name, an entry of a map by its
    position (a map's key is a value of the document, never shown)."""
    if isinstance(value, Doubled):
        return path
    if isinstance(value, list):
        inner = schema.item if isinstance(schema, Seq) else Free()
        return next((found for position, item in enumerate(value) if (found := twice_at(item, inner, f"{path}[{position}]")) is not None), None)
    if not isinstance(value, dict):
        return None
    schema = schema.inner if isinstance(schema, Maybe) else schema
    for position, (name, item) in enumerate(value.items()):
        if isinstance(schema, Rec) and name in schema.fields:
            found = twice_at(item, schema.fields[name], f"{path}.{name}")
        elif isinstance(schema, Table) and name in (schema.per_key or {}):
            found = twice_at(item, (schema.per_key or {})[name], f"{path}[{name!r}]")
        else:
            found = twice_at(item, schema.value if isinstance(schema, Table) else Free(), f"{path}[entry {position}]")
        if found is not None:
            return found
    return None


def decoded(body: bytes | str, schema: Schema, name: str) -> Any:
    """The one decoder of every JSON document the tool reads: the JSON that ``body`` holds, checked against its closed schema. A key named twice in any
    object raises ``SchemaError`` with the path of that object; an empty or cut payload or one nested deeper than the parser reads raises ``ValueError``.
    A NaN or an infinity is a float that every numeric form's range refuses."""
    try:
        try:
            value = json.loads(body, object_pairs_hook=unique_pairs)
        except NamedTwice:
            where = twice_at(json.loads(body, object_pairs_hook=marked_pairs), schema, name)
            raise SchemaError(f"{where or name}: a key is named twice") from None
    except RecursionError:
        raise ValueError("the document is nested deeper than the parser reads") from None
    check(value, schema, name)
    return value


def validated(value: Any, schema: Schema, name: str) -> Any:
    check(value, schema, name)
    return value


# -- the world the tool reads ------------------------------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Target:
    run: str
    rerun: str
    silver_run: str
    cluster: str


def make_target(*, run: str, rerun: str, silver_run: str, cluster: str) -> Target:
    """The target of this test, or ``Refused``. Every named value is checked before anything is read."""
    if not FORM["run"].fullmatch(run) or not FORM["run"].fullmatch(rerun):
        raise Refused("the run and the rerun must be gold run IDs such as gold_0a1b2c3d")
    if run == rerun:
        raise Refused("the run and its rerun must be two different runs")
    if not FORM["silver"].fullmatch(silver_run):
        raise Refused("the silver run must be a silver run ID such as silver_0a1b2c3d")
    if not FORM["cluster"].fullmatch(cluster):
        raise Refused("the cluster is not a cluster name")
    return Target(run, rerun, silver_run, cluster)


@dataclass(frozen=True)
class Deployment:
    """What the settings file and the gold contract say: the project profile and region, the bucket, the namespace, the tables and the job family."""

    profile: str
    region: str
    bucket: str
    namespace: str
    tables: Sequence[str]
    runs_table: str
    family_prefix: str

    @property
    def family(self) -> str:
        return f"{self.family_prefix}{LAYER}{HOST_SUFFIX}"


@dataclass(frozen=True)
class Clock:
    """``now`` is the monotonic clock of every bound. ``wall`` is the epoch clock of the lease expiry and the baseline stamp (``now`` when unset)."""

    now: Callable[[], float]
    wall: Callable[[], float] | None = None

    def epoch(self) -> float:
        return (self.wall or self.now)()


@dataclass(frozen=True)
class Budget:
    """One bound on the monotonic clock. Every read under it checks it first, so no read starts after the bound."""

    clock: Clock
    what: str
    seconds: float
    end: float

    @classmethod
    def of(cls, clock: Clock, what: str, seconds: float) -> Budget:
        return cls(clock, what, seconds, clock.now() + seconds)

    def remaining(self) -> float:
        return self.end - self.clock.now()

    def call[T](self, work: Callable[..., T], *arguments: Any, **keywords: Any) -> T:
        """Run one read in a daemon worker thread and wait for it until the bound. A read that is still running at the bound is abandoned: its answer, when it
        comes, is dropped. A read that raises raises here."""
        if self.remaining() <= 0:
            raise WaitExpired(self.what, self.seconds)
        future: Future[T] = Future()

        def target() -> None:
            try:
                future.set_result(work(*arguments, **keywords))
            except BaseException as error:
                future.set_exception(error)

        threading.Thread(target=target, daemon=True).start()
        done, _ = wait_for([future], timeout=self.remaining())
        if not done:
            raise WaitExpired(self.what, self.seconds)
        return future.result()


Loader = Callable[[str, str, Budget], Mapping[str, Any]]  # (namespace, table, budget) -> the catalog's answer to loading the table
Launcher = Callable[[list[str], float], CompletedProcess[str]]


@dataclass(frozen=True)
class Ports:
    ecs: Any
    s3: Any
    load: Loader
    launch: Launcher
    trail: Any = None
    sts: Any = None
    trace: Trace | None = None


@dataclass(frozen=True)
class Context:
    ports: Ports
    clock: Clock
    deployment: Deployment


def build_ports(session: Any, load: Loader, launch: Launcher, clock: Clock) -> Ports:
    """The ports of the tool over a boto3 session: the ECS, S3, CloudTrail and STS clients are wrapped to serve reads only, and every reply they read is
    noted with this machine's wall clock (``Trace``)."""
    trace = Trace(clock.epoch)
    return Ports(
        ReadOnly(session.client("ecs"), ECS_READS, trace),
        ReadOnly(session.client("s3"), S3_READS, trace),
        load,
        launch,
        ReadOnly(session.client("cloudtrail"), TRAIL_READS, trace),
        ReadOnly(session.client("sts"), STS_READS, trace),
        trace,
    )


def read_answer(s3: Any, bucket: str, key: str, version: str | None = None) -> tuple[Mapping[str, Any], bytes]:
    """One object's GetObject answer and its bytes (of the named version, or the current one), at most ``MAX_OBJECT`` of them: a larger object raises.
    The answer is bound to its request and to its declared length (``BINDINGS``: ``object``, ``named version``); one that disagrees raises (an unread
    record)."""
    named = {} if version is None else {"VersionId": version}
    answer = s3.get_object(Bucket=bucket, Key=key, **named)
    body = bytes(answer["Body"].read(MAX_OBJECT + 1))
    if len(body) > MAX_OBJECT:
        raise ValueError("an object is larger than the bound")
    bound("object" if version is None else "named version", answer, {"length": len(body), "version": version})
    return answer, body


def read_object(s3: Any, bucket: str, key: str, version: str | None = None) -> bytes:
    return read_answer(s3, bucket, key, version)[1]


def version_named(answer: Mapping[str, Any]) -> str | None:
    """The version ID that a GetObject answer names, or None when it names none."""
    found = answer.get("VersionId")
    return found if isinstance(found, str) and found else None


def modified_of(answer: Mapping[str, Any]) -> float | None:
    """The modification time that a GetObject answer names (S3's own clock, a whole second), or None when it names no datetime with a zone."""
    found = answer.get("LastModified")
    return found.timestamp() if isinstance(found, datetime) and found.tzinfo is not None else None


def key_of(bucket: str, location: str) -> str:
    """The object key of a location in the project bucket."""
    parts = urllib.parse.urlsplit(location)
    if parts.scheme not in ("s3", "s3a") or parts.netloc != bucket or not parts.path.strip("/") or parts.query or parts.fragment:
        raise ValueError("a location is not an object of the project bucket")
    return parts.path.lstrip("/")


def describe(error: Exception) -> str:
    """The type of an error and, for a schema error, its field path: never a value, a key or an account."""
    return f"{type(error).__name__}: {error}" if isinstance(error, SchemaError | Unshown) else type(error).__name__


@dataclass(frozen=True)
class Snap:
    """One snapshot entry: its parent, its manifest list, its summary, its time (milliseconds) and its sequence number."""

    parent: int | None
    listed: str
    summary: Mapping[str, str]
    stamp: int
    sequence: int


@dataclass(frozen=True)
class Meta:
    """The facts of one table metadata document (the catalog's copy or the file's), after the schema accepted it."""

    uuid: str
    location: str
    current: int
    refs: Mapping[str, int]
    snaps: Mapping[int, Snap]
    sequence: int
    columns: Mapping[str, int]  # the field ID of each top-level column of the current schema
    metadata_log: tuple[tuple[int, str], ...] | None = None

    @property
    def main(self) -> int | None:
        return self.refs.get("main")

    @property
    def parents(self) -> dict[int, int | None]:
        return {snapshot: item.parent for snapshot, item in self.snaps.items()}

    def lineage(self, head: int | None) -> list[int]:
        """The snapshots from ``head`` back along the parents; a snapshot that is not listed or a cycle ends the walk."""
        found: list[int] = []
        while head is not None and head in self.snaps and head not in found:
            found.append(head)
            head = self.snaps[head].parent
        return found

    def count(self, name: str) -> int | None:
        """A total of the summary of main (``total-records``, ``total-data-files``), or None when main or the total is absent."""
        item = self.snaps.get(self.main) if self.main is not None else None
        found = None if item is None else item.summary.get(name)
        return None if found is None else int(found)


def meta_of(document: Mapping[str, Any]) -> Meta:
    snaps: dict[int, Snap] = {}
    for item in document["snapshots"]:
        snaps[item["snapshot-id"]] = Snap(item.get("parent-snapshot-id"), item["manifest-list"], item["summary"], item["timestamp-ms"], item["sequence-number"])
    refs = {name: ref["snapshot-id"] for name, ref in document["refs"].items()}
    current = [schema for schema in document.get("schemas", []) if schema["schema-id"] == document.get("current-schema-id")]
    columns = {field["name"]: field["id"] for field in current[0]["fields"]} if len(current) == 1 else {}
    raw_log = document.get("metadata-log")
    log = None if raw_log is None else tuple((item["timestamp-ms"], item["metadata-file"]) for item in raw_log)
    return Meta(document["table-uuid"], document["location"], document["current-snapshot-id"], refs, snaps, document["last-sequence-number"], columns, log)


def whole_meta(meta: Meta) -> Meta:
    """``meta`` when its refs name a main snapshot that it lists: a table's metadata without one is not whole (an unread record), never a fault."""
    if meta.main is None or meta.main not in meta.snaps:
        raise Unshown("a table's metadata names no main snapshot that it lists")
    return meta


def differences(left: Meta, right: Meta) -> list[str]:
    return [name for name in ("uuid", "location", "current", "refs", "snaps", "sequence", "columns") if getattr(left, name) != getattr(right, name)]


@dataclass(frozen=True)
class Live:
    """One data file that main lists (an entry that is not DELETED): its key, rows, recorded size, the snapshot that added it, its column bounds and its
    listing manifest's key."""

    key: str
    records: int
    size: int | None
    added: int | None
    lower: Mapping[int, bytes]
    upper: Mapping[int, bytes]
    manifest: str


@dataclass(frozen=True)
class Walk:
    """What the manifest list and the manifests of main show: the live data files, their row count, the live keys listed more than once and the data files
    that the manifests main itself added record as added and as deleted (None when an entry gives no count). ``unread`` says
    why each manifest that was not read whole was not (one of another length than its list declares included): the files and rows of the manifests read
    whole are judged by the rules, and any unread manifest makes the read incomplete (``record_gaps``), so a fault they show is only suspected."""

    files: tuple[Live, ...]
    records: int
    repeated: tuple[str, ...]
    own_added: int | None
    own_deleted: int | None
    unread: tuple[str, ...] = ()


@dataclass(frozen=True)
class Task:
    """One task of the job's family as ECS shows it. ``run`` is the ``RUN_ID`` of its container override, or empty when it names none or several. ``seen``
    is every identity value that a source of the listed task gives through the agreement table (``LISTING``), or the reason a source is not of its form."""

    arn: str
    run: str
    started_by: str
    status: str
    desired: str
    definition: str
    code: str
    reason: str
    stopped_at: float | None = None
    seen: tuple[Seen, ...] | str = ()


# The containers of the gold job's task definition that carry RUN_ID: every phase that infra/jobs/layers.tf gives the RUN_ID runtime variable (its init
# step has none). A RUN_ID in any other container's override is not the run's (carried_run); run_publish_fault_e2e pins this set to layers.tf.
RUN_CARRIERS = frozenset({"fetch", "pin", "build", "validate", "export", "publish", "upload", "maintain"})


def run_of(item: Mapping[str, Any]) -> str:
    """The ``RUN_ID`` of the overrides of a task's RUN_ID carriers (``RUN_CARRIERS``), or empty when they name none or several."""
    runs = {
        entry["value"]
        for override in (item.get("overrides") or {}).get("containerOverrides", [])
        if override.get("name") in RUN_CARRIERS
        for entry in override.get("environment", [])
        if entry["name"] == "RUN_ID"
    }
    return next(iter(runs)) if len(runs) == 1 else ""


def task_of(item: Mapping[str, Any]) -> Task:
    return Task(
        item["taskArn"],
        run_of(item),
        item.get("startedBy", ""),
        item["lastStatus"],
        item["desiredStatus"],
        item.get("taskDefinitionArn", ""),
        item.get("stopCode", ""),
        item.get("stoppedReason", ""),
        item["stoppedAt"].timestamp() if "stoppedAt" in item else None,
        listed_sources(item),
    )


@dataclass(frozen=True)
class Run:
    state: str
    note: str
    conf: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class Event:
    """One audit log row of Airflow that can record a change of a pause state."""

    id: int
    when: str
    event: str
    dag: str | None
    extra: str | None


@dataclass(frozen=True)
class Listing:
    """The DAG's runs and audit log rows read whole, and why each row that was not read whole was not: the rows read whole are judged by the rules, and any
    unread row makes the read incomplete (``record_gaps``), so a fault they show is only suspected."""

    runs: Mapping[str, Run]
    active: bool | None  # None: the pause state was not read (an unread record of the listing)
    events: tuple[Event, ...] = ()
    unread: tuple[str, ...] = ()
    window: str | None = None  # the window of the run read (``trigger_dag``'s ``window_start``): the Airflow server's own time, or None when it gave none
    audit_id: int = 0  # the audit log's row ID after which its rows were read (``trigger_dag``'s ``audit_id``): plan's is the ID of the newest row it saw
    clock: tuple[Reading, ...] = ()  # each Airflow reply of the read: its Date header and this machine's wall clock when it came


@dataclass(frozen=True)
class Cluster:
    """An ECS cluster by its full identity: the partition, region and account of its ARN and its name."""

    partition: str
    region: str
    account: str
    name: str


# The classes of a StopTask record in the test window. Every record falls in exactly one.
OWN = "own stop"  # a sound answer of the run's task, every bind of the run held, in the test's cluster, with the token
REFUSED_CALL = "foreign refused"  # an error code of STOP_REFUSALS and no answer: ECS refused it before it acted
FOREIGN = "foreign success"  # a sound answer of a task that carries neither the run's RUN_ID nor a launcher identity of the run
RUN_TASK = "foreign success of the run's task"  # a sound answer of the run's task, every bind held, in the test's cluster, without the token
UNPARSED = "unparsed"  # a request or answer that is not whole in its form, or a failed call whose outcome is not known
CONTRADICTION = "contradiction"  # a record whose request and answer disagree, that names the run but fails a bind, or that another record contradicts


class Unshaped(ValueError):
    """A source of a StopTask record that is not of its form: the record is unparsed, with this reason."""


IDENTITY = ("partition", "region", "account", "cluster", "task", "family", "revision", "run", "launcher")  # the identity fields of a stopped task
ARN = re.compile(r"arn:(aws[a-z-]*):([a-z0-9-]{1,64}):([a-z0-9-]{0,64}):([0-9]{12}|):([\x21-\x7e]{1,2048})")
# The ECS resource types whose ARN names identity fields beyond its partition, region and account (the ECS developer guide: Amazon Resource Names, the long
# form), and the IAM and STS principal types (the IAM user guide: IAM ARNs), which name their partition and account.
ECS_KINDS = {
    "task": (re.compile(r"task/([A-Za-z0-9_-]{1,255})/([0-9a-f]{32})"), ("cluster", "task")),
    "cluster": (re.compile(r"cluster/([A-Za-z0-9_-]{1,255})"), ("cluster",)),
    "task-definition": (re.compile(r"task-definition/([A-Za-z0-9_-]{1,255}):([1-9][0-9]{0,9})"), ("family", "revision")),
    "container-instance": (re.compile(r"container-instance/([A-Za-z0-9_-]{1,255})/[0-9a-f]{32}"), ("cluster",)),
    "container": (
        re.compile(r"container/([A-Za-z0-9_-]{1,255})/([0-9a-f]{32})/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"),
        ("cluster", "task"),
    ),
}
PRINCIPAL_KINDS = {  # the closed caller grammar (IAM_CALLER, STS_CALLER), kind by kind
    "role": ("iam", re.compile(rf"role/(?:[\x21-\x7e]{{1,510}}/)?{IAM_NAME}{{1,64}}")),
    "user": ("iam", re.compile(rf"user/(?:[\x21-\x7e]{{1,510}}/)?{IAM_NAME}{{1,64}}")),
    "root": ("iam", re.compile(r"root")),
    "assumed-role": ("sts", re.compile(rf"assumed-role/{IAM_NAME}{{1,64}}/{IAM_NAME}{{2,64}}")),
    "federated-user": ("sts", re.compile(rf"federated-user/{IAM_NAME}{{2,32}}")),
}
Seen = tuple[str, str]  # one identity field and one value that a source gives it


def arn_of(*kinds: str) -> Callable[[Any], list[Seen]]:
    """A parser of an ARN that must name one of ``kinds``: its partition, region and account, and for an ECS resource its cluster, task, family and
    revision. An ARN of any other type is not of the path's form, so it never gives the fields it shares with the path's type."""

    def read(value: Any) -> list[Seen]:
        found = ARN.fullmatch(value) if isinstance(value, str) else None
        if found is None:
            raise Unshaped("names an ARN that is not of an ARN's form")
        partition, service, region, account, resource = found.groups()
        seen = [("partition", partition), *([("region", region)] if region else []), *([("account", account)] if account else [])]
        for kind in kinds:
            if kind in ECS_KINDS and service == "ecs" and region and account and (whole := ECS_KINDS[kind][0].fullmatch(resource)):
                return seen + list(zip(ECS_KINDS[kind][1], whole.groups(), strict=True))
            if kind in PRINCIPAL_KINDS and service == PRINCIPAL_KINDS[kind][0] and not region and account and PRINCIPAL_KINDS[kind][1].fullmatch(resource):
                return seen
        raise Unshaped(f"names an ARN that is no {' or '.join(kinds)} ARN")

    return read


def cluster_named(value: Any) -> list[Seen]:
    if isinstance(value, str) and FORM["cluster"].fullmatch(value):
        return [("cluster", value)]
    if isinstance(value, str) and FORM["cluster_arn"].fullmatch(value):
        return arn_of("cluster")(value)
    raise Unshaped("names a cluster that is neither a cluster name nor a whole cluster ARN")


def task_named(value: Any) -> list[Seen]:
    if isinstance(value, str) and FORM["hex32"].fullmatch(value):
        return [("task", value)]
    if isinstance(value, str) and FORM["task_arn"].fullmatch(value):
        return arn_of("task")(value)
    raise Unshaped("names a task that is neither a whole task ID nor a whole task ARN")


# The CloudTrail resource type of each ECS resource kind that a resource list may name (AWS::<service>::<resource>, the CloudTrail record contents'
# resources[].type and LookupEvents' ResourceType). A type outside this map is not of the list's form.
RESOURCE_TYPES = {
    "AWS::ECS::Task": "task",
    "AWS::ECS::Cluster": "cluster",
    "AWS::ECS::TaskDefinition": "task-definition",
    "AWS::ECS::ContainerInstance": "container-instance",
    "AWS::ECS::Container": "container",
}


def resource_kind(value: str) -> str | None:
    """The ECS resource kind that a resource list's name gives: a whole task ID is a task; an ECS ARN is the one kind whose form its resource matches."""
    if FORM["hex32"].fullmatch(value):
        return "task"
    found = ARN.fullmatch(value)
    if found is None or found.group(2) != "ecs":
        return None
    return next((kind for kind, (form, _) in ECS_KINDS.items() if form.fullmatch(found.group(5))), None)


def declared(kind_key: str, name_key: str) -> Callable[[Any], list[Seen]]:
    """A parser of one entry of a resource list: a declared type must be one of ``RESOURCE_TYPES`` and name the kind of the entry's own ARN or ID. It
    gives no identity value itself (the name's row does); a type that contradicts its name makes the record unparsed."""

    def read(value: Any) -> list[Seen]:
        if not isinstance(value, dict):
            raise Unshaped("holds a resource entry that is not an object")
        if kind_key not in value:
            return []
        kind, name = value[kind_key], value.get(name_key)
        if not isinstance(kind, str) or kind not in RESOURCE_TYPES:
            raise Unshaped(f"declares a resource type that is no ECS resource type ({' or '.join(RESOURCE_TYPES)})")
        if not isinstance(name, str) or resource_kind(name) != RESOURCE_TYPES[kind]:
            raise Unshaped(f"declares type {kind} for a resource whose name is not of that type")
        return []

    return read


def carried_run(value: Any) -> list[Seen]:
    """The RUN_ID of one container override: only a container that the job's task definition gives RUN_ID (``RUN_CARRIERS``) carries the run. A RUN_ID in
    another container's override (such as init) is not of the override's form."""
    if not isinstance(value, dict) or not isinstance(value.get("name"), str):
        raise Unshaped("holds a container override that names no container")
    environment = value.get("environment", [])
    if not isinstance(environment, list):
        raise Unshaped(f"holds the environment of container {value['name']} as no list")
    runs = [seen for entry in environment for seen in named_entry("RUN_ID", "run")(entry)]
    if runs and value["name"] not in RUN_CARRIERS:
        raise Unshaped(f"gives RUN_ID to container {value['name']}, which the job's task definition does not give RUN_ID")
    return runs


def resource_named(value: Any) -> list[Seen]:
    """A resource that CloudTrail's event index names: a whole task ID or the ARN of an ECS resource."""
    return [("task", value)] if isinstance(value, str) and FORM["hex32"].fullmatch(value) else arn_of(*ECS_KINDS)(value)


ZONES = (  # an availability zone (us-east-1a) and a Local Zone (us-west-2-lax-1a) both begin with their region (the EC2 user guide: Regions and Zones)
    re.compile(r"([a-z]{2}(?:-[a-z]+)+-[0-9]{1,2})[a-z]"),
    re.compile(r"([a-z]{2}(?:-[a-z]+)+-[0-9]{1,2})-[a-z]{3}-[0-9]{1,2}[a-z]"),
)


def zone_region(value: Any) -> list[Seen]:
    """The region that an availability zone or a Local Zone names."""
    for form in ZONES:
        if isinstance(value, str) and (whole := form.fullmatch(value)):
            return [("region", whole.group(1))]
    raise Unshaped("names a zone that is neither an availability zone nor a Local Zone of a region")


def scalar(field: str, form: re.Pattern[str]) -> Callable[[Any], list[Seen]]:
    def read(value: Any) -> list[Seen]:
        if not isinstance(value, str) or not form.fullmatch(value):
            raise Unshaped(f"gives its {field} in no {field}'s form")
        return [(field, value)]

    return read


def launcher_of(value: Any) -> list[Seen]:
    if not isinstance(value, str):
        raise Unshaped("gives its startedBy as no text")
    return [("launcher", value)]


def group_family(value: Any) -> list[Seen]:
    """A task's group names its task definition's family as ``family:<family>`` when RunTask set no other group; a service's or a caller's group names
    none."""
    if not isinstance(value, str):
        raise Unshaped("gives its group as no text")
    return [("family", value.removeprefix("family:"))] if value.startswith("family:") else []


def named_entry(name: str, field: str, key: str = "name", item: str = "value") -> Callable[[Any], list[Seen]]:
    """The value of the entry ``name`` of a list of name and value pairs (an environment variable, a tag) as ``field``; any other entry names none."""

    def read(value: Any) -> list[Seen]:
        if not isinstance(value, dict) or not isinstance(value.get(key), str) or not isinstance(value.get(item), str):
            raise Unshaped(f"holds an entry that is not a {key} and {item} pair of texts")
        return [(field, value[item])] if value[key] == name else []

    return read


# Every identity-bearing path of a StopTask event (``event``: LookupEvents' event) and of its CloudTrail record (``record``, its answer as
# ``responseElements``), with the parser that gives the identity fields its value names; an ARN's parser names the resource types its path holds. ``[]``
# reads every item of a list. A path that the record does not hold gives no value: a missing source is absent, never a value that matches; a null is not of
# its form. OUTSIDE_AGREEMENT names every other member path and why it is not identity.
AGREEMENT: tuple[tuple[str, Callable[[Any], list[Seen]]], ...] = (
    ("event.Resources[].ResourceName", resource_named),
    ("event.Resources[]", declared("ResourceType", "ResourceName")),
    ("record.userIdentity.arn", arn_of("assumed-role", "federated-user", "user", "root")),
    ("record.userIdentity.accountId", scalar("account", FORM["account"])),
    ("record.userIdentity.sessionContext.sessionIssuer.arn", arn_of("role", "user")),
    ("record.userIdentity.sessionContext.sessionIssuer.accountId", scalar("account", FORM["account"])),
    ("record.awsRegion", scalar("region", FORM["region"])),
    ("record.recipientAccountId", scalar("account", FORM["account"])),
    ("record.resources[].ARN", arn_of(*ECS_KINDS)),
    ("record.resources[]", declared("type", "ARN")),
    ("record.resources[].accountId", scalar("account", FORM["account"])),
    ("record.requestParameters.cluster", cluster_named),
    ("record.requestParameters.task", task_named),
    ("record.responseElements.task.taskArn", arn_of("task")),
    ("record.responseElements.task.clusterArn", arn_of("cluster")),
    ("record.responseElements.task.taskDefinitionArn", arn_of("task-definition")),
    ("record.responseElements.task.containerInstanceArn", arn_of("container-instance")),
    ("record.responseElements.task.containers[].taskArn", arn_of("task")),
    ("record.responseElements.task.containers[].containerArn", arn_of("container")),
    ("record.responseElements.task.startedBy", launcher_of),
    ("record.responseElements.task.group", group_family),
    ("record.responseElements.task.tags[]", named_entry("aws:ecs:clusterName", "cluster", "key")),
    ("record.responseElements.task.overrides.containerOverrides[]", carried_run),
    ("record.responseElements.task.overrides.taskRoleArn", arn_of("role")),
    ("record.responseElements.task.overrides.executionRoleArn", arn_of("role")),
    ("record.responseElements.task.availabilityZone", zone_region),
)
ANSWERED = "record.responseElements.task."
# The rows of the answered task, read from a task as ECS's DescribeTasks lists it (the same Task shape, ``TASK``), so the listing and the answer go through
# one table.
LISTING = tuple((path.removeprefix(ANSWERED), read) for path, read in AGREEMENT if path.startswith(ANSWERED))
NOT_TASK = "describes the call, not the stopped task"
NOT_IDENTITY = "a property of the task that names no field of its identity"
OUTSIDE_AGREEMENT = {
    "event.AccessKeyId": "the caller's key, not the task's identity",
    "event.EventId": "the event's own ID, checked against the record's eventID",
    "event.EventName": NOT_TASK,
    "event.EventSource": NOT_TASK,
    "event.EventTime": "the call's time, checked against the record's eventTime",
    "event.ReadOnly": NOT_TASK,
    "event.Username": "the caller's name, not the task's identity: the caller is compared with the test's operator",
    "record.eventTime": "the call's time, checked against the event's time",
    "record.eventSource": NOT_TASK,
    "record.eventName": NOT_TASK,
    "record.eventID": "the record's own ID, checked against the event's ID",
    "record.eventVersion": NOT_TASK,
    "record.sourceIPAddress": NOT_TASK,
    "record.userAgent": NOT_TASK,
    "record.additionalEventData": NOT_TASK,
    "record.requestID": NOT_TASK,
    "record.eventType": NOT_TASK,
    "record.apiVersion": NOT_TASK,
    "record.managementEvent": NOT_TASK,
    "record.readOnly": NOT_TASK,
    "record.serviceEventDetails": NOT_TASK,
    "record.sharedEventID": NOT_TASK,
    "record.vpcEndpointId": NOT_TASK,
    "record.vpcEndpointAccountId": "the owner of the VPC endpoint that carried the call, which may be another account than the task's",
    "record.eventCategory": NOT_TASK,
    "record.addendum": NOT_TASK,
    "record.sessionCredentialFromConsole": NOT_TASK,
    "record.tlsDetails": NOT_TASK,
    "record.edgeDeviceDetails": NOT_TASK,
    "record.eventContext": NOT_TASK,
    "record.errorCode": "the call's outcome, read as the call's class",
    "record.errorMessage": NOT_TASK,
    "record.requestParameters.reason": "the stop's reason, compared with the test's token",
    "record.responseElements.task.lastStatus": NOT_IDENTITY,
    "record.responseElements.task.desiredStatus": NOT_IDENTITY,
    "record.responseElements.task.stopCode": NOT_IDENTITY,
    "record.responseElements.task.stoppedReason": NOT_IDENTITY,
    "record.responseElements.task.attachments": "the task's network attachments: interface, subnet and address details",
    "record.responseElements.task.attributes": "the placement attributes of the host that ran the task",
    "record.responseElements.task.capacityProviderName": NOT_IDENTITY,
    "record.responseElements.task.connectivity": NOT_IDENTITY,
    "record.responseElements.task.cpu": NOT_IDENTITY,
    "record.responseElements.task.enableExecuteCommand": NOT_IDENTITY,
    "record.responseElements.task.ephemeralStorage": NOT_IDENTITY,
    "record.responseElements.task.fargateEphemeralStorage": NOT_IDENTITY,
    "record.responseElements.task.healthStatus": NOT_IDENTITY,
    "record.responseElements.task.inferenceAccelerators": NOT_IDENTITY,
    "record.responseElements.task.launchType": NOT_IDENTITY,
    "record.responseElements.task.memory": NOT_IDENTITY,
    "record.responseElements.task.platformFamily": NOT_IDENTITY,
    "record.responseElements.task.platformVersion": NOT_IDENTITY,
    "record.responseElements.task.version": "the task's change counter",
    **{f"record.responseElements.task.{name}": "a time of the task" for name in TASK_TIMES},
    **{
        f"record.responseElements.task.overrides.containerOverrides[].{name}": "a resource override of a container"
        for name in ("command", "cpu", "memory", "memoryReservation", "resourceRequirements")
    },
    **{
        f"record.responseElements.task.overrides.{name}": "a resource override of the task"
        for name in ("cpu", "memory", "inferenceAcceleratorOverrides", "ephemeralStorage")
    },
}


@dataclass(frozen=True)
class StopCall:
    """One StopTask call that CloudTrail recorded and that parsed whole: its time (to the second), its caller, the reason its request named, its error code
    (None for a call that succeeded), whether its record holds an answer and every identity value that a source of the record gives, by field and path."""

    at: float
    caller: str
    reason: str
    error: str | None
    answered: bool
    seen: tuple[tuple[str, str, str], ...]  # (identity field, source path, value)

    def values(self, field: str) -> frozenset[str]:
        return frozenset(value for name, _, value in self.seen if name == field)

    def one(self, field: str) -> str | None:
        """The field's value when exactly one is given, else None (absent, or sources that disagree)."""
        found = self.values(field)
        return next(iter(found)) if len(found) == 1 else None


def located(root: Any, path: str) -> list[tuple[str, Any]]:
    """The values at an agreement path, each with its concrete path. An absent member gives none; a null or a member that is not the object or list that the
    path walks through is not of its form."""
    found: list[tuple[str, Any]] = [("", root)]
    for segment in path.split("."):
        name, many = segment.removesuffix("[]"), segment.endswith("[]")
        deeper: list[tuple[str, Any]] = []
        for where, value in found:
            if not isinstance(value, dict):
                raise Unshaped(f"holds {where or 'its record'} as no object")
            if name not in value:
                continue
            inner = value[name]
            if inner is None:
                raise Unshaped(f"holds {where}.{name} as null")
            if many and not isinstance(inner, list):
                raise Unshaped(f"holds {where}.{name} as no list")
            deeper += [(f"{where}.{name}[{position}]", item) for position, item in enumerate(inner)] if many else [(f"{where}.{name}", inner)]
        found = deeper
    return found


def stop_row(event: Any) -> StopCall | str:
    """One StopTask event of LookupEvents as typed evidence, or the reason it is unparsed. Its outer event and its record are checked against their closed
    schemas and against each other (ID and time); every path of AGREEMENT gives the identity values its source names. A successful call's answer must be
    of the StopTask answer's form; a failed call's answer is not read."""
    try:
        check(event, TRAIL_EVENT, "stop event")
        record = decoded(event["CloudTrailEvent"], STOP_RECORD, "stop record")
        when = datetime.fromisoformat(record["eventTime"])
    except (SchemaError, ValueError) as error:
        return f"a StopTask event or its record is not of its form ({describe(error)})"
    if record["eventID"] != event["EventId"]:
        return "the listed ID of a StopTask event and its record's eventID disagree"
    if int(when.timestamp()) != int(event["EventTime"].timestamp()):
        return "the listed time of a StopTask event and its record's time disagree"
    asked, failure, answer = record["requestParameters"], record.get("errorCode"), record.get("responseElements")
    if "cluster" not in asked:
        return "a StopTask record names no cluster"
    if failure is None:
        try:
            check(answer, STOP_ANSWER, "stop record.responseElements")
        except SchemaError:
            return "a successful StopTask record is not bound to a task by an answer of the StopTask answer's form"
    roots = {
        "event": {key: value for key, value in event.items() if key != "CloudTrailEvent"},
        "record": record if failure is None else {key: value for key, value in record.items() if key != "responseElements"},
    }
    seen: list[tuple[str, str, str]] = []
    for path, read in AGREEMENT:
        root, _, rest = path.partition(".")
        try:
            seen += [(field, f"{root}{where}", value) for where, item in located(roots[root], rest) for field, value in read(item)]
        except Unshaped as why:
            return f"a StopTask record's {path} {why}"
    if missing := [name for name in ("partition", "region", "account", "cluster", "task") if not any(field == name for field, _, _ in seen)]:
        return f"a StopTask record names its task or cluster without its {', '.join(missing)}"
    caller = str(record["userIdentity"].get("arn", ""))
    return StopCall(event["EventTime"].timestamp(), caller, asked.get("reason", ""), failure, answer is not None, tuple(sorted(seen)))


def event_id(event: Any) -> str | None:
    """The ID that LookupEvents lists an event under, or None when it lists none as text."""
    named = event.get("EventId") if isinstance(event, dict) else None
    return named if isinstance(named, str) else None


def shared_id(one: Any, other: Any) -> str:
    """The unparsed row of two events that CloudTrail lists under one event ID: both stay rows of their own."""
    return f"CloudTrail listed one StopTask event twice ({'the same content' if one == other else 'with different content'} under one event ID)"


@dataclass(frozen=True)
class Judged:
    """One StopTask event in its class, with the reason of an unparsed or contradicting one and the call of one that parsed whole."""

    call: StopCall | None
    kind: str
    why: str


@dataclass(frozen=True)
class LeaseVersion:
    """One version of the lease object (its modification time, in seconds): its document, or none for a delete marker or for a version whose document is
    not of its form (``unread`` says why)."""

    modified: float
    doc: Mapping[str, Any] | None
    unread: str = ""


@dataclass(frozen=True)
class History:
    """The versions of the lease object written after the baseline's lease version, each its own row, oldest first, the newest document of the key and the
    version ID that the listing names latest (None when the page was not read). The rows of a page that does not reach the baseline's version are kept,
    and each gap is an unproven reason of the read (``Reads.history``)."""

    window: tuple[LeaseVersion, ...]
    newest: Mapping[str, Any] | None
    latest: str | None = None


@dataclass(frozen=True)
class Presence:
    """The HeadObject and complete ListObjectVersions reads of a table's live data files and new snapshots' manifests/manifest lists: missing files,
    size mismatches, replaced/put-back/late files, replaced/put-back manifests, and unread files or manifests."""

    absent: tuple[str, ...]
    other: tuple[str, ...]
    later: tuple[str, ...]
    unread: tuple[str, ...] = ()
    meta_later: tuple[str, ...] = ()
    meta_unread: tuple[str, ...] = ()


@dataclass
class TableRead:
    """The reads of one table, each None when it did not complete (the guard recorded why)."""

    name: str
    cat: Meta | None = None
    file: Meta | None = None
    walk: Walk | None = None
    presence: Presence | None = None
    snap_times: dict[int, float] = field(default_factory=dict)
    snap_unread: dict[int, str] = field(default_factory=dict)

    def views(self) -> list[Meta]:
        return [meta for meta in (self.cat, self.file) if meta is not None]


@dataclass
class Recovery:
    document: dict[str, Any]
    files: dict[str, Meta | None]


def whole_items(answer: Mapping[str, Any], member: str, form: Schema, name: str) -> tuple[list[Any], list[str]]:
    """The items of one member of a parsed answer that are whole, and why each other one is not: an item that its raw JSON marked (``strict_answer``)
    or that is not of its form once parsed. Each item is judged on its own: one that is not whole never decides another."""
    marked = {mark["at"]: mark["why"] for mark in answer.get(RAW_UNPARSED, []) if mark["member"] == member}
    whole: list[Any] = []
    why: list[str] = [f"{name}: the raw answer marks an item that the parsed answer does not hold" for at in marked if at >= len(answer[member])]
    for position, item in enumerate(answer[member]):
        try:
            if position in marked:
                raise SchemaError(marked[position])
            check(item, form, f"{name}.{member}[{position}]")
        except SchemaError as error:
            why.append(f"{name}: {describe(error)}")
            continue
        whole.append(item)
    return whole, why


def aws_code(error: Exception) -> str:
    """The error's type and, for an AWS answer, its error code when it is one of ``KNOWN_CODES`` (``another error code`` otherwise): never a value that
    the answer carries."""
    if not isinstance(error, ClientError):
        return describe(error)
    return f"{describe(error)} ({known(error.response.get('Error', {}).get('Code'), KNOWN_CODES, 'another error code')})"


def known(value: Any, allowed: frozenset[str] | tuple[str, ...], other: str) -> str:
    """``value`` when it is one of the closed set ``allowed``, else the category ``other``: a diagnostic names only known values."""
    return value if isinstance(value, str) and value in allowed else other


# -- what each reply must echo or agree with -------------------------------------------------------------------------------------------------------------
WAREHOUSE = "lakehouse/{namespace}/{table}"  # a table's folder: the launcher's write prefix lakehouse/<namespace>/ and Polaris's <base>/<namespace>/<table>


@dataclass(frozen=True)
class Bind:
    """One member of a reply that must echo its request or agree with another read: the member (a dotted path for a nested one), the name of the value it
    must meet and how (``RELATIONS``)."""

    member: str
    asked: str
    how: str = "equals"


def place(value: Any) -> str | None:
    """``<bucket>/<key>`` of an s3 or s3a location, or None when the value is no such location."""
    if not isinstance(value, str):
        return None
    parts = urllib.parse.urlsplit(value)
    if parts.scheme not in ("s3", "s3a") or not parts.netloc or parts.query or parts.fragment:
        return None
    return f"{parts.netloc}/{parts.path.strip('/')}"


def caller_parts(value: Any) -> tuple[str, str] | None:
    """The partition and account of a caller ARN of the closed caller grammar (``IAM_CALLER``, ``STS_CALLER``), or None for any other value."""
    for form in (IAM_CALLER, STS_CALLER):
        if isinstance(value, str) and (found := form.fullmatch(value)):
            return found.group(1), found.group(2)
    return None


def operator_cluster(operator: Any, region: str, name: str) -> Cluster | None:
    """The test's cluster by its full identity: the partition and account of the operator's ARN, the deployment's region and the cluster's name, or None
    when the operator's identity is no caller ARN."""
    parts = caller_parts(operator)
    return None if parts is None else Cluster(parts[0], region, parts[1], name)


def ecs_arns(home: Cluster | None, family: str) -> dict[str, str | None]:
    """The whole ARNs that a description of a task in the test's cluster must name, each with the cluster's partition, region and account: the start of
    its task ARN (the task ID follows), its cluster ARN and the start of its task-definition ARN (the revision follows). None each when the cluster has no
    full identity, so no description meets them."""
    if home is None:
        return {"task": None, "cluster": None, "definition": None}
    base = f"arn:{home.partition}:ecs:{home.region}:{home.account}:"
    return {"task": f"{base}task/{home.name}/", "cluster": f"{base}cluster/{home.name}", "definition": f"{base}task-definition/{family}:"}


def follows(got: Any, start: str, rest: re.Pattern[str]) -> bool:
    """Whether ``got`` is ``start`` followed by a whole ``rest``."""
    return isinstance(got, str) and got.startswith(start) and rest.fullmatch(got[len(start) :]) is not None


REVISION = re.compile(r"[1-9][0-9]*")


RELATIONS: dict[str, Callable[[Any, Any], bool]] = {
    "equals": lambda got, want: got == want,
    "echoes": lambda got, want: (got if got is not None else "") == want,  # S3 echoes a request member that was not sent as empty, or leaves it out
    "starts with": lambda got, want: isinstance(got, str) and got.startswith(want),
    "is at": lambda got, want: place(got) == want,
    "lies under": lambda got, want: (found := place(got)) is not None and found.startswith(want + "/"),
    "is one of": lambda got, want: got in want,
    "is a task ID after": lambda got, want: follows(got, want, FORM["hex32"]),  # the whole task ARN: partition, service, region, account, cluster, ID
    "is absent or equals": lambda got, want: got is None or got == want,
    "is a revision after": lambda got, want: follows(got, want, REVISION),
    "is absent or empty": lambda got, _want: got is None or got in ("", []),
    "is absent unless truncated": lambda got, want: want is True or got is None,
    "is not before": lambda got, want: isinstance(got, datetime) and got.timestamp() >= int(want),
}
BINDINGS: dict[str, tuple[Bind, ...]] = {  # every reply type the verifier reads, with every member that must echo its request or agree with another read
    "version page": (
        Bind("Name", "bucket"),
        Bind("Prefix", "key"),
        Bind("KeyMarker", "key_marker", "echoes"),
        Bind("VersionIdMarker", "version_marker", "echoes"),
        Bind("MaxKeys", "max_keys"),  # not sent: S3's default page size
        Bind("EncodingType", "encoding"),  # botocore sends url (and decodes the keys only when the answer echoes it)
        Bind("Delimiter", "unsent", "is absent or empty"),  # not sent: no key is rolled up
        Bind("CommonPrefixes", "unsent", "is absent or empty"),
        Bind("RequestCharged", "unsent", "is absent or empty"),  # no RequestPayer sent
        Bind("NextKeyMarker", "truncated", "is absent unless truncated"),  # a terminal page names no next page
        Bind("NextVersionIdMarker", "truncated", "is absent unless truncated"),
    ),
    "version row": (Bind("Key", "key", "starts with"),),  # a row of a sibling key under the prefix is another key's, not the lease's
    "object": (Bind("ContentLength", "length"),),
    "named version": (Bind("VersionId", "version"), Bind("ContentLength", "length")),
    "lease version": (Bind("ContentLength", "size"),),  # the size that the version listing names for that version
    "current lease": (Bind("VersionId", "latest"),),  # the version that the version listing names latest
    "catalog answer": (Bind("metadata.location", "table", "is at"), Bind("metadata-location", "metadata", "lies under")),
    "metadata file": (Bind("location", "table", "is at"),),
    "metadata log": (Bind("metadata-file", "metadata", "lies under"),),
    "recovery entry": (Bind("metadata_file", "metadata", "lies under"),),
    "manifest list": (Bind("manifest-list", "metadata", "lies under"),),
    "manifest entry": (Bind("manifest_path", "metadata", "lies under"),),
    "data file": (Bind("file_path", "table", "lies under"),),
    "recovery record": (Bind("run_id", "run"),),
    "stored backup": (Bind("run_id", "run"),),
    "task description": (
        Bind("taskArn", "batch", "is one of"),
        Bind("taskArn", "task", "is a task ID after"),
        Bind("clusterArn", "cluster", "is absent or equals"),
        Bind("taskDefinitionArn", "definition", "is a revision after"),
    ),
    "trail event": (Bind("EventTime", "since", "is not before"),),
}


def member_of(reply: Any, path: str) -> Any:
    """The member at a dotted ``path`` of a reply, or None when the reply holds none there."""
    for name in path.split("."):
        reply = reply.get(name) if isinstance(reply, Mapping) else None
    return reply


def unbound(kind: str, reply: Any, asked: Mapping[str, Any]) -> list[str]:
    """The one binding check: each member of one reply of ``kind`` (``BINDINGS``) that does not meet the request it answers or the read it must agree with,
    named by its kind, member and relation, never by a value. A request value that is not known meets nothing."""
    return [
        f"the {kind}'s {item.member} does not meet the {item.asked} ({item.how})"
        for item in BINDINGS[kind]
        if asked[item.asked] is None or not RELATIONS[item.how](member_of(reply, item.member), asked[item.asked])
    ]


def bound(kind: str, reply: Any, asked: Mapping[str, Any]) -> None:
    """Raise ``Unshown`` (an unread record) when one reply of ``kind`` does not meet its request (``unbound``)."""
    if found := unbound(kind, reply, asked):
        raise Unshown("; ".join(found))


@dataclass
class TaskRead:
    """The descriptions of one task listing that were read whole, and whether the whole listing was read: a listing not read whole makes the read
    incomplete (``record_gaps``), and the descriptions read whole then show only suspected faults."""

    tasks: list[Task]
    whole: bool


def ordered(entries: list[tuple[float, dict[str, Any], bool]]) -> list[tuple[float, dict[str, Any], bool]]:
    """The rows of a version listing, newest first, when they agree with each other: the versions newest first as listed, no delete marker within one
    second of a version, no version ID twice and at most one latest entry, the newest. Else ``Unshown``."""
    times = [stamp for stamp, _, deleted in entries if not deleted]
    if any(newer < older for newer, older in zip(times, times[1:], strict=False)):
        raise Unshown("the versions of the lease are not listed newest first")
    if any(abs(stamp - other) < ONE_SECOND for stamp, _, deleted in entries if deleted for other in times):
        raise Unshown("a delete marker of the lease and a version of it fall within one second")
    found = sorted(entries, key=lambda entry: -entry[0])
    latest = [entry[1]["IsLatest"] for entry in found].count(True)
    if latest > 1 or (latest == 1 and not found[0][1]["IsLatest"]):
        raise Unshown("the version listing of the lease has not one latest entry, the newest")
    if any(count > 1 for count in Counter(entry[1]["VersionId"] for entry in found).values()):
        raise Unshown("the version listing of the lease names one version ID twice")
    return found


def s3_names_next(page: Mapping[str, Any]) -> bool:
    """Whether a version listing's reply names another page: it is truncated or it names a next key or version marker."""
    return bool(page["IsTruncated"]) or "NextKeyMarker" in page or "NextVersionIdMarker" in page


def ecs_names_next(page: Mapping[str, Any]) -> bool:
    """Whether a task listing's reply names another page: it holds a nextToken."""
    return "nextToken" in page


def trail_names_next(page: Mapping[str, Any]) -> bool:
    """Whether a CloudTrail lookup's reply names another page: it holds a NextToken."""
    return "NextToken" in page


def page_order(page: Mapping[str, Any]) -> None:
    """Raise ``Unshown`` when one version page is not in S3's listed order: each of its lists (``Versions``, ``DeleteMarkers``) names its keys in order
    (the lease key is a prefix of every other key under it, so key order alone puts its rows before any other key's), each key's rows newest first (S3
    keeps a time to the second, so equal times are not out of order); across both lists, each key on the page has exactly one latest row, the first of
    its key in its list (the page is the listing's first, so every key on it starts on it), and it is not older than any other row of its key, version or
    delete marker (two rows of one second may each be the latest)."""
    latest: Counter[str] = Counter()
    for member in ("Versions", "DeleteMarkers"):
        items = page.get(member, [])
        if any(later["Key"] < earlier["Key"] for earlier, later in pairwise(items)):
            raise Unshown("a version page does not list its keys in order")
        if any(earlier["Key"] == later["Key"] and later["LastModified"] > earlier["LastModified"] for earlier, later in pairwise(items)):
            raise Unshown("a version page does not list a key's rows newest first")
        firsts = {item["Key"]: position for position, item in reversed(list(enumerate(items)))}
        if any(item["IsLatest"] and firsts[item["Key"]] != position for position, item in enumerate(items)):
            raise Unshown("a version page names a latest row that is not the first of its key")
        latest.update(item["Key"] for item in items if item["IsLatest"])
    rows = [item for member in ("Versions", "DeleteMarkers") for item in page.get(member, [])]
    keys = {item["Key"] for item in rows}
    if any(latest[name] != 1 for name in keys):
        raise Unshown("a key of the version page has not exactly one latest row")
    newest: dict[str, Any] = {}
    for item in rows:
        newest[item["Key"]] = max(newest.get(item["Key"], item["LastModified"]), item["LastModified"])
    if any(item["IsLatest"] and item["LastModified"] < newest[item["Key"]] for item in rows):
        raise Unshown("a version page names a latest row that is older than another row of its key, a version or a delete marker")


class Reads:
    """The fresh reads of one command. ``guard`` is the one failure path: any exception of a read, a validator or a rule becomes one ``unproven`` reason with
    its type and the input name, and the other reads go on."""

    def __init__(self, ctx: Context, budget: Budget, cluster: str, home: Cluster | None = None) -> None:
        self.ctx, self.budget, self.cluster, self.home = ctx, budget, cluster, home
        self.unproven: list[str] = []
        self.airflow: list[Reading] = []  # the Airflow replies of the run listing read
        self.bucket = ctx.deployment.bucket

    def guard[T](self, name: str, work: Callable[[], T]) -> T | None:
        try:
            return work()
        except Exception as error:
            self.unproven.append(f"{name}: {describe(error)}")
            return None

    def fetch(self, key: str, version: str | None = None) -> bytes:
        """The bytes of one object (of a named version), read under the bound. An absent object raises (a ``ClientError``)."""
        return self.budget.call(read_object, self.ctx.ports.s3, self.bucket, key, version)

    def head(self, key: str) -> dict[str, Any] | None:
        """The HeadObject answer of one object, checked against its closed schema, or None when S3 answers that it is absent: an answer of absence is a
        finding that the clock rule covers (``ReadOnly`` notes its reply, as every reply is), every other error and every answer that is not a successful
        one is a failed read."""
        try:
            reply = self.budget.call(self.ctx.ports.s3.head_object, Bucket=self.bucket, Key=key)
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return None  # its reply is noted in the trace like any reply: the clock rule reads its Date, offset and order, and a missing Date is unproven
            raise
        found: dict[str, Any] = validated(reply, HEAD_ANSWER, "head")
        return found

    def version_body(self, key: str, version: str, size: Any) -> bytes:
        """The bytes of one listed version of an object, its answer bound to the size that the version listing names for it (``lease version``)."""
        answer, body = self.budget.call(read_answer, self.ctx.ports.s3, self.bucket, key, version)
        bound("lease version", answer, {"size": size})
        return body

    def places(self, table: str) -> dict[str, str]:
        """Where a table of the deployment's namespace lives (``<bucket>/<key>``): its folder and its metadata folder."""
        folder = f"{self.bucket}/{WAREHOUSE.format(namespace=self.ctx.deployment.namespace, table=table)}"
        return {"table": folder, "metadata": folder + "/metadata"}

    def exists(self, key: str) -> bool:
        return self.head(key) is not None

    def document(self, key: str, schema: Schema, name: str) -> Any:
        return decoded(self.fetch(key), schema, name)

    def avro(self, key: str, schema: Schema, name: str) -> tuple[int, list[dict[str, Any]]]:
        body = self.fetch(key)
        found: list[dict[str, Any]] = []
        for record in fastavro.reader(io.BytesIO(body)):
            if not isinstance(record, dict):
                raise ValueError("an Avro record is not an object")
            found.append(record)
        for position, record in enumerate(found):
            check(record, schema, f"{name}[{position}]")
        return len(body), found

    def listing(self, base: Mapping[str, Any] | None = None) -> Listing | None:
        """The DAG's runs and pause events. With the baseline, only the runs changed in the window from its ``airflow_window`` and the audit rows whose ID is
        above its ``airflow_audit_id`` (``trigger_dag --runs --since --after-id``); with none (plan), every run, and the audit rows after the ID of the
        audit log's newest row, which the command reads first (``Listing.audit_id``)."""
        since = None if base is None else str(base["airflow_window"])
        after = None if base is None else int(base["airflow_audit_id"])

        def read() -> Listing:
            command = RUNS_COMMAND if base is None else [*RUNS_COMMAND, "--since", str(since), "--after-id", str(after)]
            done = self.budget.call(self.ctx.ports.launch, command, min(180.0, self.budget.remaining()))
            if done.returncode != 0:
                raise RuntimeError("the command that reads the runs exited with an error")
            found, marks = raw_marks(done.stdout.encode(), RUN_LISTING_SHELL, LISTING_ROWS, "run listing")  # one document: a second fails to parse
            clock = tuple(Reading(item["date"], float(item["local"])) for item in found["clock"])
            first = clock[0].server if clock else None
            asked = since if since is not None else None if first is None else utc_stamp(first - ONE_SECOND)
            if found["window_start"] != asked:  # the window the producer read must be the one asked for (plan: the first reply's server time less a second)
                raise Unshown("the run listing reports another window than the one it was asked for")
            if after is not None and found["audit_id"] != after:  # the audit log's last row ID that the producer read after must be the one asked for
                raise Unshown("the run listing reports another audit log row ID than the one it was asked for")
            self.airflow = list(clock)
            marked = {(mark["member"], mark["at"]) for mark in marks}
            rows = [item for position, item in enumerate(found["runs"]) if ("runs", position) not in marked]
            twice = {run for run, count in Counter(item["run_id"] for item in rows).items() if count > 1}
            audit = [item for position, item in enumerate(found["pause_events"]) if ("pause_events", position) not in marked]
            doubled = {key for key, count in Counter(item["id"] for item in audit).items() if count > 1}
            unread = [
                *found.get("unread", []),
                *(mark["why"] for mark in marks),
                *("a run is listed twice, so its rows are not read" for item in rows if item["run_id"] in twice),
                *("an audit log row ID is listed twice, so its rows are not read" for item in audit if item["id"] in doubled),
            ]
            runs = {item["run_id"]: Run(item["state"], item["note"] or "", item["conf"]) for item in rows if item["run_id"] not in twice}
            events = tuple(Event(item["id"], item["when"], item["event"], item["dag_id"], item["extra"]) for item in audit if item["id"] not in doubled)
            # a row at or below the plan's last row is no row of the test: a producer that prints one is not read
            if after is not None and any(item.id <= after for item in events):
                unread.append("an audit log row at or below the plan's last row ID was listed")
            self.unproven += [f"run listing: {why}" for why in unread]
            return Listing(runs, found["active"], events, tuple(unread), found["window_start"], found["audit_id"], clock)

        return self.guard("run listing", read)

    def measure(self, base: Mapping[str, Any] | None) -> list[str]:
        """The clock rule over every Airflow and AWS reply this command read (``clock_gaps``), against the plan's first reply of each service in ``base``, or,
        with none (the plan itself), against the command's own first reply of each. The reasons are added to the unproven ones and returned."""
        aws = [] if self.ctx.ports.trace is None else list(self.ctx.ports.trace.readings)
        found: list[str] = []
        for service, key, readings in (("Airflow", "airflow", self.airflow), ("AWS", "aws", aws)):
            anchor = None if base is None else anchor_of(base["clock"][key])
            found += [f"clock: {why}" for why in clock_gaps(service, readings, anchor, "since the plan" if base else "during the plan's reads")]
        self.unproven += found
        return found

    def tasks(self, desired: str) -> TaskRead:
        """Every task of the job's family that ECS lists as wanted ``desired`` on the listing's one page, each one described, and whether the listing was
        read whole. A page that names a next page, an ARN, a describe call or a description that was not read whole is recorded and leaves the listing not
        whole; the descriptions read whole still count. A task ARN that the listing names twice, or that one answer describes twice, is refused (its
        identity is not assumed)."""
        arns: list[str] = []
        whole = self.guard(f"task list {desired}", partial(self.task_arns, desired, arns)) is True
        repeated = {arn for arn, count in Counter(arns).items() if count > 1}
        self.unproven += [f"task list {desired}: ECS lists one task twice, so that task is not read" for _ in sorted(repeated)]
        listed = list(dict.fromkeys(arn for arn in arns if arn not in repeated))
        found: list[Task] = []
        for start in range(0, len(listed), DESCRIBE_BATCH):
            batch = listed[start : start + DESCRIBE_BATCH]
            reply = self.guard(f"task list {desired}", partial(self.describe_batch, batch))
            if reply is None:
                whole = False
                continue
            tasks, why = self.described(reply, batch)
            self.unproven += [f"task list {desired}: {reason}" for reason in why]
            whole = whole and not why
            found += tasks
        return TaskRead(found, whole and not repeated)

    def task_arns(self, desired: str, arns: list[str]) -> bool:
        """The ARNs of the one page of one task listing, each judged on its own, added to ``arns`` as they are read. The page is never followed by its
        next token: a reply that names one raises after its ARNs are added (the listing is not read whole, and the tasks it names are still described).
        True when every ARN of the page was whole."""
        page = validated(
            self.budget.call(self.ctx.ports.ecs.list_tasks, cluster=self.cluster, family=self.ctx.deployment.family, desiredStatus=desired),
            TASK_LIST_SHELL,
            f"task listing {desired}",
        )
        if len(page["taskArns"]) > ECS_PAGE:
            raise Unshown("the task listing page holds more task ARNs than its limit")
        listed, why = whole_items(page, "taskArns", text("arn"), f"task listing {desired}")
        self.unproven += [f"task list {desired}: {reason}" for reason in why]
        arns += listed
        if ecs_names_next(page):
            raise Unshown("the task listing names a next page, which is not read")
        return not why

    def describe_batch(self, batch: list[str]) -> dict[str, Any]:
        found: dict[str, Any] = validated(self.budget.call(self.ctx.ports.ecs.describe_tasks, cluster=self.cluster, tasks=batch), TASK_REPLY, "task list")
        return found

    def described(self, reply: Mapping[str, Any], batch: list[str]) -> tuple[list[Task], list[str]]:
        """The descriptions of one describe call read whole, and why the rest of the batch was not: a description or failure entry not of its form, a
        task that ECS answers as a failure, a task described twice (refused), a description of a task not asked for and a task not described whole."""
        whole, why = whole_items(reply, "tasks", TASK, "task list")
        failures, failure_why = whole_items(reply, "failures", FAILURE, "task list")
        why += failure_why
        why += [f"ECS answered a listed task as a failure (failures[{position}])" for position in range(len(failures))]
        asked = {"batch": batch, **ecs_arns(self.home, self.ctx.deployment.family)}
        apart = [unbound("task description", item, asked) for item in whole]
        why += [reason for found in apart for reason in found]
        items = [item for item, found in zip(whole, apart, strict=True) if not found]
        named = Counter(item["taskArn"] for item in items)
        twice = {arn for arn, count in named.items() if count > 1}
        why += ["ECS describes one task twice in one answer, so that task is not read" for _ in sorted(twice)]
        why += ["a listed task was not described whole" for arn in batch if arn not in named]
        return [task_of(item) for item in items if item["taskArn"] not in twice], why

    def lease(self) -> tuple[str | None, dict[str, Any], float | None, float | None] | None:
        """The lease object as it is now: the version ID that S3 answers with (None when it names none), its document, the AWS server's time of the reply
        that returned it (its Date header) and the object's modification time (S3's clock too); None each when the reply gave no usable one. The lease's age
        on S3's clock is what ``lease_state`` judges it by, never its expiry and never this machine's clock."""
        key = LEASE_KEY.format(namespace=self.ctx.deployment.namespace)

        def read() -> tuple[str | None, dict[str, Any], float | None, float | None]:
            answer, body = self.budget.call(read_answer, self.ctx.ports.s3, self.bucket, key)
            return version_named(answer), decoded(body, LEASE, "lease"), reading_of(answer, self.ctx.clock.epoch()).server, modified_of(answer)

        return self.guard("lease", read)

    def stop_calls(self, since: float) -> tuple[StopCall | str, ...] | None:
        """Every StopTask event on the one page of LookupEvents since the baseline, each as one typed row or the reason it is unparsed (``stop_row``; an
        event that its raw JSON marked is unparsed too). The page is never followed by its next token: a reply that names one adds one unparsed row for
        the events not read. No event is dropped or replaced by its ID: two events listed under one event ID, of the same or of different content, are
        each read and add one unparsed row (a contradiction: the read is incomplete); an event from before the lookup's StartTime answers another request
        and is unparsed. None when the page was not read (a failed call, a reply not of its form or of more events than its MaxResults)."""

        def read() -> tuple[StopCall | str, ...]:
            page = validated(
                self.budget.call(
                    self.ctx.ports.trail.lookup_events,
                    LookupAttributes=[{"AttributeKey": "EventName", "AttributeValue": "StopTask"}],
                    StartTime=datetime.fromtimestamp(since, UTC),
                    MaxResults=TRAIL_PAGE_SIZE,
                ),
                TRAIL_PAGE,
                "stop calls",
            )
            if len(page["Events"]) > TRAIL_PAGE_SIZE:
                raise Unshown("a page of CloudTrail's StopTask events holds more events than its MaxResults")
            marked = {mark["at"]: mark["why"] for mark in page.get(RAW_UNPARSED, []) if mark["member"] == "Events"}
            found: list[StopCall | str] = []
            for position, event in enumerate(page["Events"]):
                if position in marked:
                    found.append(f"a StopTask event is not of its form ({marked[position]})")
                elif unbound("trail event", event, {"since": since}):
                    found.append("CloudTrail answered a StopTask event from before the start time of the lookup")
                else:
                    found.append(stop_row(event))
            if trail_names_next(page):
                found.append("CloudTrail's StopTask events name a next page, which is not read")
            events = page["Events"]
            return (*found, *(shared_id(one, other) for one, other in combinations(events, 2) if event_id(one) == event_id(other) is not None))

        return self.guard("stop calls", read)

    def history(self, base_version: str, base: Mapping[str, Any]) -> History | None:
        """The versions of the lease object since the baseline's lease version: the first page of the key's version listing (``version_page``; S3
        lists the key's own versions first, newest first), then each version's document read back from the newest until the baseline's version, found
        by its version ID (never by its bytes: a later version may hold the same bytes) and checked to hold the baseline's lease. Every row from the
        newest down to the baseline's version must be on that page: a page that does not hold the baseline's version, that names a next page
        (``s3_names_next``) or that was not taken, is a gap that keeps the rows of the window it shows (every row of the key on the page is newer than
        a version the page does not reach). Each version is its own row; one whose read fails or whose document is not of its form is an unread row.
        Each other disagreement is a gap that keeps the rows of the window: a baseline's version that is not read whole or does not hold the
        baseline's lease, and more versions than the bound (the newest within the bound are kept). Only a whole listing that never names the
        baseline's version is unshown: no row of it can be placed after the baseline."""
        key = LEASE_KEY.format(namespace=self.ctx.deployment.namespace)

        def read() -> History:
            entries, gaps, complete = self.version_page(key)
            latest = next((item["VersionId"] for _, item, _ in entries if item["IsLatest"]), None)
            anchor = next((position for position, entry in enumerate(entries) if entry[1]["VersionId"] == base_version), None)
            if anchor is None and complete:
                raise Unshown("the lease history does not hold the baseline's lease version")
            if anchor is None and not gaps:
                gaps.append("the first page of the lease's version listing does not reach the baseline's lease version")
            if anchor is not None:
                gaps += self.anchor_gaps(key, entries[anchor], base)
            window = entries[: len(entries) if anchor is None else anchor]
            if len(window) > MAX_LEASE_VERSIONS:
                gaps.append("the lease has more versions since the baseline than the bound")
                window = window[:MAX_LEASE_VERSIONS]
            self.unproven += [f"lease history: {why}" for why in gaps]
            found = [
                LeaseVersion(stamp, None) if deleted else self.lease_row(key, stamp, item["VersionId"], item.get("Size")) for stamp, item, deleted in window
            ]
            return History(tuple(reversed(found)), found[0].doc if found else base, latest)

        return self.guard("lease history", read)

    def anchor_gaps(self, key: str, entry: tuple[float, dict[str, Any], bool], base: Mapping[str, Any]) -> list[str]:
        """Why the baseline's version, as the listing names it, does not show the baseline's lease: a delete marker, a read that fails (the listed size
        included) or another document. Each is a gap of the history, never a reason to drop the rows before it."""
        if entry[2]:
            return ["the baseline's lease version is listed as a delete marker"]
        try:
            held = decoded(self.version_body(key, entry[1]["VersionId"], entry[1].get("Size")), LEASE, "baseline lease version")
        except Exception as error:  # the one failure path of the baseline's version: any error is one gap, the window's rows stay read
            return [f"the baseline's lease version was not read whole ({describe(error)})"]
        return [] if held == base else ["the baseline's lease version does not hold the baseline's lease"]

    def version_page(self, key: str) -> tuple[list[tuple[float, dict[str, Any], bool]], list[str], bool]:
        """The rows of the lease key on the first page of its version listing, the only page read: each version and delete marker of the key with its time,
        the reason the page was not taken, and whether the page holds the listing to its end. The page is never followed by its next markers, which a
        truncated page must name. It holds at most MaxKeys rows, no row (by its key and version ID) twice and S3's listed order (``page_order``); its rows of
        the lease key agree with each other (``ordered``)."""
        asked = {"bucket": self.bucket, "key": key, "key_marker": "", "version_marker": "", "max_keys": S3_PAGE, "encoding": "url", "unsent": ""}
        try:  # the one failure path of the page: any fault leaves the listing unread
            page = validated(self.budget.call(self.ctx.ports.s3.list_object_versions, Bucket=self.bucket, Prefix=key), VERSIONS, "lease history")
            rows = [(item, False) for item in page.get("Versions", [])] + [(item, True) for item in page.get("DeleteMarkers", [])]
            if len(rows) + len(page.get("CommonPrefixes") or []) > S3_PAGE:
                raise Unshown("the version page holds more rows than its MaxKeys")
            named = [(item["Key"], item["VersionId"]) for item, _ in rows]
            if len(set(named)) < len(named):
                raise Unshown("the version page names one version ID twice under one key: a row is read twice")
            bound("version page", page, {**asked, "truncated": page["IsTruncated"]})
            if page["IsTruncated"] and ("NextKeyMarker" not in page or "NextVersionIdMarker" not in page):
                raise Unshown("a truncated version page names no next page")
            for item, _ in rows:
                bound("version row", item, {"key": key})
            page_order(page)
            entries = ordered([(item["LastModified"].timestamp(), item, deleted) for item, deleted in rows if item["Key"] == key])
        except Exception as error:
            return [], [f"the first page of the lease's version listing was not read whole ({describe(error)})"], False
        more = s3_names_next(page)
        return entries, ["the lease's version listing names a next page, which is not read"] if more else [], not more

    def lease_row(self, key: str, stamp: float, version: str, size: Any) -> LeaseVersion:
        """One version of the lease as a row: its document, or why it was not read whole: a read that fails (an absent version, a refusal, the bound, an
        answer that disagrees with the listed size) or a document that is not of its form. An unread row hides only what it may hold; the rows beside it
        are read on their own."""
        try:
            body = self.version_body(key, version, size)
        except Exception as error:  # the one failure path of a version read: any error makes this row unread, never the history
            return LeaseVersion(stamp, None, f"its read failed: {aws_code(error)}")
        try:
            return LeaseVersion(stamp, decoded(body, LEASE, "lease version"))
        except (SchemaError, ValueError) as error:
            return LeaseVersion(stamp, None, describe(error))

    def catalog(self, table: str) -> tuple[Meta, str] | None:
        """The catalog's answer for one table: its facts and the key of the metadata file that it names."""
        deployment = self.ctx.deployment

        def read() -> tuple[Meta, str]:
            answer = validated(self.budget.call(self.ctx.ports.load, deployment.namespace, table, self.budget), CATALOG, f"catalog {table}")
            meta = whole_meta(meta_of(answer["metadata"]))
            bound("catalog answer", answer, self.places(table))
            return meta, key_of(self.bucket, answer["metadata-location"])

        return self.guard(f"catalog {table}", read)

    def read_metadata_timed(self, name: str, key: str, table: str) -> tuple[Meta, float | None]:
        """One metadata file of ``table`` with its S3 LastModified (whole seconds, or None when absent), bound to the table's folder."""
        answer, body = self.budget.call(read_answer, self.ctx.ports.s3, self.bucket, key)
        document = decoded(body, METADATA, name)
        bound("metadata file", document, self.places(table))
        return whole_meta(meta_of(document)), modified_of(answer)

    def metadata(self, name: str, key: str, table: str) -> Meta | None:
        """One metadata file of ``table``, bound to the table's folder (``metadata file``)."""
        return self.guard(name, lambda: self.read_metadata_timed(name, key, table)[0])

    def object_versions(self, key: str, label: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Complete S3 version listing of exact ``key`` across all pages, validating each page and the combined key order."""
        versions: list[dict[str, Any]] = []
        markers: list[dict[str, Any]] = []
        seen: set[tuple[str, str]] = set()
        cursors: set[tuple[str, str]] = set()
        key_marker, version_marker = "", ""
        last_bound: dict[str, tuple[str, Any]] = {}
        for page_num in range(MAX_VERSION_PAGES):
            request: dict[str, Any] = {"Bucket": self.bucket, "Prefix": key}
            if page_num > 0:
                request |= {"KeyMarker": key_marker, "VersionIdMarker": version_marker}
            asked = {
                "bucket": self.bucket,
                "key": key,
                "key_marker": key_marker,
                "version_marker": version_marker,
                "max_keys": S3_PAGE,
                "encoding": "url",
                "unsent": "",
            }
            page = validated(self.budget.call(self.ctx.ports.s3.list_object_versions, **request), VERSIONS, label)
            rows = [(item, False) for item in page.get("Versions", [])] + [(item, True) for item in page.get("DeleteMarkers", [])]
            if len(rows) + len(page.get("CommonPrefixes") or []) > S3_PAGE:
                raise Unshown("the version page holds more rows than its MaxKeys")
            for item, _ in rows:
                pair = (item["Key"], item["VersionId"])
                if pair in seen:
                    raise Unshown("the version page names one version ID twice under one key: a row is read twice")
                seen.add(pair)
            bound("version page", page, {**asked, "truncated": page["IsTruncated"]})
            if page["IsTruncated"] and ("NextKeyMarker" not in page or "NextVersionIdMarker" not in page):
                raise Unshown("a truncated version page names no next page")
            for item, _ in rows:
                bound("version row", item, {"key": key})
            for member in ("Versions", "DeleteMarkers"):
                items = page.get(member, [])
                if not items:
                    continue
                if member in last_bound:
                    prev_key, prev_mod = last_bound[member]
                    first_key, first_mod = items[0]["Key"], items[0]["LastModified"]
                    if first_key < prev_key:
                        raise Unshown("a version page does not list its keys in order")
                    if first_key == prev_key and first_mod > prev_mod:
                        raise Unshown("a version page does not list a key's rows newest first")
                if any(later["Key"] < earlier["Key"] for earlier, later in pairwise(items)):
                    raise Unshown("a version page does not list its keys in order")
                if any(earlier["Key"] == later["Key"] and later["LastModified"] > earlier["LastModified"] for earlier, later in pairwise(items)):
                    raise Unshown("a version page does not list a key's rows newest first")
                last_bound[member] = (items[-1]["Key"], items[-1]["LastModified"])
            versions.extend(page.get("Versions", []))
            markers.extend(page.get("DeleteMarkers", []))
            if not s3_names_next(page):
                break
            if not rows:
                raise Unshown("a truncated version page holds no rows")
            key_marker, version_marker = page["NextKeyMarker"], page["NextVersionIdMarker"]
            if (key_marker, version_marker) in cursors:
                raise Unshown("the version listing repeats a page cursor")
            cursors.add((key_marker, version_marker))
        else:
            raise Unshown("the version listing exceeds the page bound")
        all_rows = [*versions, *markers]
        latest = Counter(item["Key"] for item in all_rows if item["IsLatest"])
        newest: dict[str, Any] = {}
        for item in all_rows:
            newest[item["Key"]] = max(newest.get(item["Key"], item["LastModified"]), item["LastModified"])
        if any(latest[name] != 1 for name in {item["Key"] for item in all_rows}):
            raise Unshown("a key of the version listing has not exactly one latest row")
        if any(item["IsLatest"] and item["LastModified"] < newest[item["Key"]] for item in all_rows):
            raise Unshown("a version listing names a latest row that is older than another row of its key, a version or a delete marker")
        for member_list in (versions, markers):
            firsts: dict[str, int] = {}
            for pos, item in enumerate(member_list):
                firsts.setdefault(item["Key"], pos)
            if any(item["IsLatest"] and firsts[item["Key"]] != pos for pos, item in enumerate(member_list)):
                raise Unshown("a version listing names a latest row that is not the first of its key")
        return [item for item in versions if item["Key"] == key], [item for item in markers if item["Key"] == key]

    def walk(self, table: str, meta: Meta) -> Walk | None:
        """The manifest list of main and each manifest it lists, each checked against its own schema."""

        def read() -> Walk:
            if meta.main is None or meta.main not in meta.snaps:
                raise ValueError("main names no snapshot")
            places = self.places(table)
            bound("manifest list", {"manifest-list": meta.snaps[meta.main].listed}, places)
            _, entries = self.avro(key_of(self.bucket, meta.snaps[meta.main].listed), MANIFEST_FILE, f"manifest list {table}")
            if not entries:
                raise Unshown("main's manifest list holds no manifest: it cannot be told from a list cut after its header")
            files: list[Live] = []
            records = 0
            unread: list[str] = []
            own: dict[str, int | None] = {"added": 0, "deleted": 0}
            listed = Counter(entry["manifest_path"] for entry in entries)
            for entry in entries:
                if entry.get("content", 0) != 0:
                    raise ValueError("a delete manifest is not supported")
                if entry.get("added_snapshot_id") == meta.main:
                    for kind in own:
                        count = entry.get(f"{kind}_files_count", entry.get(f"{kind}_data_files_count"))
                        own[kind] = None if count is None or own[kind] is None else own[kind] + count
                if listed[entry["manifest_path"]] > 1:  # a manifest listed twice is a duplicate record: neither entry is read
                    unread.append("a manifest is listed twice in the manifest list")
                    self.unproven.append(f"manifests {table}: a manifest is listed twice in the manifest list")
                    continue
                if apart := unbound("manifest entry", entry, places):
                    unread.append("a manifest lies outside the table's metadata folder")
                    self.unproven += [f"manifests {table}: {why}" for why in apart]
                    continue
                try:  # one manifest is one record: any fault while reading it, its entries included, leaves that manifest unread and its siblings read
                    size, live = self.manifest(table, entry)
                except Exception as error:
                    unread.append(describe(error))
                    self.unproven.append(f"manifests {table}: {describe(error)}")
                    continue
                if size != entry["manifest_length"]:
                    unread.append("a manifest is not the length that the manifest list declares")
                    self.unproven.append(f"manifests {table}: a manifest is not the length that the manifest list declares")
                    continue
                files += live
                records += sum(item.records for item in live)
            keys = [item.key for item in files]
            repeated = tuple(sorted({key.rsplit("/", 1)[-1] for key in keys if keys.count(key) > 1}))
            if None in own.values():
                unread.append("a manifest that main added records no file count")
                self.unproven.append(f"manifests {table}: a manifest that main added records no file count")
            return Walk(tuple(files), records, repeated, own["added"], own["deleted"], tuple(unread))

        return self.guard(f"manifests {table}", read)

    def manifest(self, table: str, entry: Mapping[str, Any]) -> tuple[int, list[Live]]:
        """One manifest of the list, read whole: its size and its live data files (an entry of status DELETED holds no live file)."""
        manifest_key = key_of(self.bucket, entry["manifest_path"])
        size, rows = self.avro(manifest_key, MANIFEST_ENTRY, f"manifest {table}")
        live: list[Live] = []
        places = self.places(table)
        for row in rows:
            bound("data file", row["data_file"], places)
            if row["status"] == MANIFEST_DELETED:
                continue
            data = row["data_file"]
            if data.get("content", 0) != 0:
                raise ValueError("a delete file is not supported")
            added = row.get("snapshot_id")
            live.append(
                Live(
                    key_of(self.bucket, data["file_path"]),
                    data["record_count"],
                    data.get("file_size_in_bytes"),
                    entry.get("added_snapshot_id") if added is None else added,
                    {item["key"]: item["value"] for item in data.get("lower_bounds") or []},
                    {item["key"]: item["value"] for item in data.get("upper_bounds") or []},
                    manifest_key,
                )
            )
        return size, live

    def new_snapshots_for(self, table: str, metas: Sequence[Meta], base: Mapping[str, Any] | None) -> list[int]:
        """The unique new snapshot IDs on main and the test's publish branches across ``metas``."""
        if base is None:
            return []
        shot = base["runs_table"] if table == base["runs_name"] else base["tables"][table]
        known = {int(snap) for snap in shot["parents"]}
        runs = (base["target"]["run"], base["target"]["rerun"])
        found: list[int] = []
        for meta in metas:
            for snap in meta.lineage(meta.main):
                if snap not in known and snap not in found:
                    found.append(snap)
            for run in runs:
                for snap in meta.lineage(meta.refs.get(BRANCH_PREFIX + run.lower())):
                    if snap not in known and snap not in found:
                        found.append(snap)
        return found

    def _check_single_meta_version(self, table: str, key: str, kind: str, checked: set[str], meta_later: list[str], meta_unread: list[str]) -> bool:
        """Check complete S3 version history for one manifest or manifest list key; return False if its listing failed or was empty."""
        if key in checked:
            return True
        checked.add(key)
        short = key.rsplit("/", 1)[-1]
        try:
            versions, markers = self.object_versions(key, f"{kind} {table}")
        except Exception as error:
            meta_unread.append(short)
            self.unproven.append(f"manifests {table}: {aws_code(error)}")
            return False
        if not versions and not markers:
            meta_unread.append(short)
            self.unproven.append(f"manifests {table}: the version listing holds no version for {kind}")
            return True
        if len(versions) > 1 or markers:
            meta_later.append(short)
        return True

    def check_meta_versions(self, table: str, metas: Sequence[Meta], base: Mapping[str, Any] | None) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Check complete S3 version history (exactly one version, no delete marker) for manifests and manifest lists of new snapshots."""
        if base is None:
            return (), ()
        places = self.places(table)
        meta_later: list[str] = []
        meta_unread: list[str] = []
        checked_lists: set[str] = set()
        checked_manifests: set[str] = set()
        for snap_id in self.new_snapshots_for(table, metas, base):
            for meta in metas:
                if snap_id not in meta.snaps:
                    continue
                listed_uri = meta.snaps[snap_id].listed
                if unbound("manifest list", {"manifest-list": listed_uri}, places):
                    list_name = listed_uri.rsplit("/", 1)[-1]
                    if list_name not in meta_unread:
                        meta_unread.append(list_name)
                    self.unproven.append(f"manifests {table}: a manifest list lies outside the table's metadata folder")
                    continue
                list_key = key_of(self.bucket, listed_uri)
                list_name = list_key.rsplit("/", 1)[-1]
                if not self._check_single_meta_version(table, list_key, "manifest list", checked_lists, meta_later, meta_unread):
                    continue
                try:
                    _, entries = self.avro(list_key, MANIFEST_FILE, f"manifest list {table}")
                except Exception as error:
                    if list_name not in meta_unread:
                        meta_unread.append(list_name)
                        self.unproven.append(f"manifests {table}: {describe(error)}")
                    continue
                for entry in entries:
                    if unbound("manifest entry", entry, places):
                        m_name = entry["manifest_path"].rsplit("/", 1)[-1]
                        if m_name not in meta_unread:
                            meta_unread.append(m_name)
                        self.unproven.append(f"manifests {table}: a manifest lies outside the table's metadata folder")
                        continue
                    self._check_single_meta_version(table, key_of(self.bucket, entry["manifest_path"]), "manifest", checked_manifests, meta_later, meta_unread)
        return tuple(meta_later), tuple(meta_unread)

    def presence(self, table: str, walk: Walk, metas: Sequence[Meta] = (), base: Mapping[str, Any] | None = None) -> Presence | None:
        """Each live data file's HeadObject and complete ListObjectVersions history, plus the version history of new snapshots' manifests and manifest
        lists. A file fails if absent, of another size, with more than one version or any delete marker, or with LastModified at least 1 s after its
        listing manifest's LastModified."""

        def read() -> Presence:
            absent: list[str] = []
            other: list[str] = []
            later: list[str] = []
            unread: list[str] = []
            manifest_heads: dict[str, tuple[dict[str, Any] | None, str | None]] = {}
            missing_manifests: set[str] = set()
            for item in walk.files:
                if item.size is None:
                    raise Unshown("a live data file's entry records no size")
                name = item.key.rsplit("/", 1)[-1]
                try:
                    found = self.head(item.key)
                except Exception as error:  # the failure path of one file's read: it is recorded and the other files are still read
                    unread.append(name)
                    self.unproven.append(f"data files {table}: {aws_code(error)}")
                    continue
                if found is None:
                    absent.append(name)
                    continue
                try:
                    versions, markers = self.object_versions(item.key, f"data files {table}")
                except Exception as error:
                    unread.append(name)
                    self.unproven.append(f"data files {table}: {aws_code(error)}")
                    continue
                if not versions and not markers:
                    unread.append(name)
                    self.unproven.append(f"data files {table}: the version listing holds no version for an existing data file")
                    continue
                if len(versions) > 1 or markers:
                    later.append(name)
                    if found["ContentLength"] != item.size:
                        other.append(name)
                    continue
                vsize = versions[0].get("Size")
                if vsize is None:
                    unread.append(name)
                    self.unproven.append(f"data files {table}: a listed data file version names no size")
                    continue
                if found["ContentLength"] != item.size or vsize != item.size:
                    other.append(name)
                if item.manifest not in manifest_heads:
                    try:
                        manifest_heads[item.manifest] = (self.head(item.manifest), None)
                    except Exception as error:
                        why = aws_code(error)
                        manifest_heads[item.manifest] = (None, why)
                        self.unproven.append(f"data files {table}: {why}")
                manifest_found, manifest_err = manifest_heads[item.manifest]
                if manifest_err is not None:
                    unread.append(name)
                    continue
                if manifest_found is None:
                    if item.manifest not in missing_manifests:
                        missing_manifests.add(item.manifest)
                        self.unproven.append(f"data files {table}: a listing manifest was not found on HeadObject")
                    unread.append(name)
                    continue
                if found["LastModified"].timestamp() >= manifest_found["LastModified"].timestamp() + ONE_SECOND:
                    later.append(name)
            meta_later, meta_unread = self.check_meta_versions(table, metas, base)
            return Presence(tuple(absent), tuple(other), tuple(later), tuple(unread), meta_later, meta_unread)

        return self.guard(f"data files {table}", read)

    def _metadata_version_gap(self, table: str, key: str) -> str | None:
        """Verify ``key`` has a complete exact-key S3 version listing with one version and no delete marker; return the unproven reason on failure."""
        base = f"table {table}: a metadata file of the history was rewritten or its history is unread"
        try:
            versions, markers = self.object_versions(key, f"metadata log {table}")
        except Exception as error:
            return f"{base} ({aws_code(error)})"
        if len(versions) != 1 or markers:
            return base
        return None

    def snapshot_times(
        self, table: str, read: TableRead, current_key: str | None, current_mod: float | None, base: Mapping[str, Any]
    ) -> tuple[dict[int, float], dict[int, str]]:
        """Walk ``table``'s metadata-log from the newest file back to find the S3 LastModified of the first metadata file holding each new snapshot."""
        needed = self.new_snapshots_for(table, read.views(), base)
        if not needed:
            return {}, {}
        snap_times: dict[int, float] = {}
        snap_unread: dict[int, str] = {}
        if read.file is None or current_key is None:
            why = f"table {table}: the metadata file was not read"
            return {}, {snap: why for snap in needed}
        unresolved: set[int] = set()
        for snap in needed:
            if snap not in read.file.snaps:
                snap_unread[snap] = f"table {table}: snapshot {snap} is not listed in the metadata file"
            else:
                unresolved.add(snap)
        if not unresolved:
            return snap_times, snap_unread

        def abort(why: str) -> None:
            nonlocal unresolved
            self.unproven.append(why)
            for snap in unresolved:
                snap_unread[snap] = why
            unresolved = set()  # rebound, not emptied in place: the write guard reads a ``clear`` call as Airflow's

        if (gap := self._metadata_version_gap(table, current_key)) is not None:
            abort(gap)
            return snap_times, snap_unread
        if not read.file.metadata_log:
            abort(f"table {table}: the metadata file has no metadata-log to place its snapshots")
            return snap_times, snap_unread
        log = read.file.metadata_log
        candidate: dict[int, tuple[str, float | None]] = {snap: (current_key, current_mod) for snap in unresolved}
        visited = {current_key}
        places = self.places(table)
        newer_mod = current_mod
        for i in range(len(log) - 1, -1, -1):
            _ts, uri = log[i]
            try:
                if unbound("metadata log", {"metadata-file": uri}, places):
                    raise Unshown("a metadata-log entry lies outside the table's metadata folder")
                entry_key = key_of(self.bucket, uri)
                if entry_key in visited:
                    raise Unshown("metadata-log repeats a metadata file")
                visited.add(entry_key)
                entry_meta, entry_mod = self.read_metadata_timed(f"metadata log {table}", entry_key, table)
            except Exception as error:
                abort(f"table {table}: metadata-log was not read whole ({aws_code(error)})")
                break
            if (gap := self._metadata_version_gap(table, entry_key)) is not None:
                abort(gap)
                break
            if (i > 0 and entry_meta.metadata_log is None) or (entry_meta.metadata_log or ()) != log[:i]:
                abort(f"table {table}: metadata-log is not a continuous history")
                break
            if entry_mod is None or newer_mod is None:
                abort(f"table {table}: a metadata file of the history has no S3 LastModified")
                break
            if entry_mod > newer_mod:
                abort(f"table {table}: a metadata file of the history was rewritten or its history is unread")
                break
            newer_mod = entry_mod
            for snap in list(unresolved):
                if snap not in entry_meta.snaps:
                    _holder_key, holder_mod = candidate[snap]
                    if holder_mod is None:
                        why = f"table {table}: the metadata file of snapshot {snap} has no S3 LastModified"
                        self.unproven.append(why)
                        snap_unread[snap] = why
                    else:
                        snap_times[snap] = holder_mod
                    unresolved.discard(snap)
                else:
                    candidate[snap] = (entry_key, entry_mod)
            if not unresolved:
                break
        for snap in unresolved:
            why = f"table {table}: metadata-log does not reach a file without snapshot {snap}"
            self.unproven.append(why)
            snap_unread[snap] = why
        return snap_times, snap_unread

    def table(self, name: str, level: int, base: Mapping[str, Any] | None = None) -> TableRead:
        """One table, each read on its own: level 1 is the catalog's answer, level 2 adds the metadata file that it names, level 3 adds the walk of main's
        manifests, the version/existence checks and metadata-log snapshot times."""
        read = TableRead(name)
        found = self.catalog(name)
        if found is None:
            return read
        read.cat = found[0]
        file_mod: float | None = None
        if level >= 2:
            timed = self.guard(f"metadata {name}", partial(self.read_metadata_timed, f"metadata {name}", found[1], name))
            if timed is not None:
                read.file, file_mod = timed
        view = read.file or read.cat
        if level >= 3:
            read.walk = self.walk(name, view)
            if read.walk is not None:
                read.presence = self.presence(name, read.walk, read.views(), base)
            if base is not None:
                read.snap_times, read.snap_unread = self.snapshot_times(name, read, found[1] if read.file is not None else None, file_mod, base)
        return read

    def backup(self, run: str) -> tuple[str, dict[str, Any]]:
        """The SHA-256 of the run's stored catalog backup and its document, parsed whole against the backup's closed schema."""
        body = self.fetch(BACKUP_KEY.format(run=run))
        document: dict[str, Any] = decoded(body, BACKUP, "backup")
        bound("stored backup", document, {"run": run})
        for entry in document["tables"].values():
            try:
                entry["snapshots"] = [SnapshotRow.of(row) for row in entry["snapshots"]]
            except ValueError:
                raise SchemaError("backup.tables: a table's snapshots row is not the producer's snapshot row") from None
        return hashlib.sha256(body).hexdigest(), document

    def recovery_key(self, table: str, entry: Mapping[str, Any]) -> str:
        """The key of the metadata file that a recovery record's entry names for ``table``, bound to that table's metadata folder (``recovery entry``)."""
        bound("recovery entry", entry, self.places(table))
        return key_of(self.bucket, entry["metadata_file"])

    def recovery(self, run: str) -> Recovery | None:
        """The committed recovery snapshot of ``run`` and each metadata file that it names for a table of the layer (a table key outside the layer's is
        judged by ``rule_recovery`` and never named)."""

        def read() -> dict[str, Any]:
            document: dict[str, Any] = self.document(COMMITTED_KEY.format(run=run), RECOVERY, "recovery record")
            bound("recovery record", document, {"run": run})
            return document

        found = self.guard("recovery record", read)
        if found is None:
            return None
        layer = {*self.ctx.deployment.tables, self.ctx.deployment.runs_table}
        files: dict[str, Meta | None] = {}
        for name, entry in found["tables"].items():
            if name not in layer:
                continue
            key = self.guard(f"recovery location {name}", partial(self.recovery_key, name, entry))
            files[name] = None if key is None else self.metadata(f"recovery metadata {name}", key, name)
        return Recovery(found, files)


def shot_of(meta: Meta) -> dict[str, Any]:
    """What the baseline keeps of one table: its main, every snapshot with its parent, its refs and its row count."""
    records = meta.count("total-records")
    if meta.main is None or meta.main != meta.current or records is None:
        raise ValueError("a table has no main snapshot that the current snapshot names, or main has no row count")
    return {
        "main": meta.main,
        "parents": {str(snapshot): parent for snapshot, parent in sorted(meta.parents.items())},
        "refs": dict(sorted(meta.refs.items())),
        "records": records,
    }


# -- what the reads show ----------------------------------------------------------------------------------------------------------------------------------
@dataclass
class Evidence:
    listing: Listing | None
    running: list[Task] | None
    stopped: list[Task] | None
    lease: dict[str, Any] | None
    tables: dict[str, TableRead]
    history: History | None = None
    recovery: Recovery | None = None
    backup: tuple[str, dict[str, Any]] | None = None  # the SHA-256 of the rerun's stored backup and its document
    x_committed: bool | None = None  # whether the interrupted run's recovery record exists
    stops: tuple[StopCall | str, ...] | None = None  # CloudTrail's StopTask events since the baseline: a parsed call or why it is unparsed
    partial: list[Task] = field(default_factory=list)  # the descriptions read whole of a task listing that was not read whole (running or stopped None)
    lease_version: str | None = None  # the version ID of the lease object as read (None when it was not read or S3 named none)
    lease_time: float | None = None  # the AWS server's time of the reply that returned the lease (its Date header)
    lease_modified: float | None = None  # the modification time of the lease object (S3's clock): the lease's age is the Date less this


def gather(reads: Reads, names: Sequence[str], level: int, base: Mapping[str, Any] | None = None) -> Evidence:
    """Every read of a command, each on its own whatever another one showed. The lease history is read when a baseline is given, and the lease object as
    read must be the version that the history names latest (``current lease``)."""
    listing = reads.listing(base)
    running, stopped, lease = reads.tasks("RUNNING"), reads.tasks("STOPPED"), reads.lease()
    history = None if base is None else reads.history(base["lease_version"], base["lease"])
    if lease is not None and history is not None:
        reads.unproven += [f"lease: {why}" for why in unbound("current lease", {"VersionId": lease[0]}, {"latest": history.latest})]
    tables = {name: reads.table(name, level, base) for name in names}
    return Evidence(
        listing,
        running.tasks if running.whole else None,
        stopped.tasks if stopped.whole else None,
        None if lease is None else lease[1],
        tables,
        history,
        lease_version=None if lease is None else lease[0],
        lease_time=None if lease is None else lease[2],
        lease_modified=None if lease is None else lease[3],
        partial=[task for read in (running, stopped) if not read.whole for task in read.tasks],
    )


@dataclass(frozen=True)
class Timeline:
    """What the readable lease versions show of the two runs: when each took the lease (the modification time of its held version) and when the rerun
    released it, ``foreign`` each other write, ``unread`` why each unread version was not read. A version that was not read makes the read incomplete
    (``record_gaps``), so the verdict is not given from this timeline alone."""

    x_take: float | None
    y_take: float | None
    y_release: float | None
    foreign: tuple[str, ...]
    unread: tuple[str, ...] = ()


def utc_stamp(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def lease_utc(seconds: float) -> str:
    return utc_stamp(seconds)  # object_lease.utc: the expiry as the lease writes it


def clock_gaps(service: str, readings: Sequence[Reading], anchor: Reading | None, when: str) -> list[str]:
    """Why the replies of one service (``Airflow`` or ``AWS``) do not show its clock steady against this machine's, or nothing when they do. No clock is
    trusted: the offset of each reply (its server time less this machine's wall clock at the reply) must stay within ``CLOCK_ALLOWANCE`` of the offset of
    the plan's first reply of the service (``anchor``; with none, the first reply is the anchor), and a server time must never be earlier than that of the
    plan's first reply or any earlier reply. A reply with no usable Date header (``http_date``) is a gap. Each reason is named once and holds no value."""
    gaps: list[str] = []
    base = None if anchor is None else anchor.server
    reference = None if anchor is None or base is None else base - anchor.local
    latest = base
    for reading in readings:
        server = reading.server
        if server is None:
            gaps.append(f"a {service} reply has no usable Date header (one HTTP date in GMT)")
            continue
        if reference is None:
            reference = server - reading.local
        elif abs(server - reading.local - reference) > CLOCK_ALLOWANCE:
            gaps.append(f"the {service} server's clock moved against this machine's by more than {CLOCK_ALLOWANCE:g} s {when}")
        if latest is not None and server < latest:
            gaps.append(f"a {service} reply's server time is earlier than an earlier reply's")
        latest = server if latest is None else max(latest, server)
    return list(dict.fromkeys(gaps))


def anchor_of(document: Mapping[str, Any]) -> Reading:
    return Reading(document["date"], float(document["local"]))


def reading_document(reading: Reading) -> dict[str, Any]:
    return {"date": reading.date, "local": reading.local}


def lease_state(lease: Mapping[str, Any], server: float | None, modified: float | None) -> str:
    """Whether a lease document holds the lease, judged by its age on S3's clock and never by its expiry: the AWS server's time of the reply that returned it
    less the object's modification time. ``released``; ``held`` when the age plus the margin is below the shortest lease that the job writes
    (``LEASE_MIN_SECONDS``), so the job's own clock cannot show it expired; ``expired`` when the age less the margin is above the longest
    (``LEASE_MAX_SECONDS``), so no lease the job writes can still run; ``edge`` for every age between them and for a modification time later than the
    reply's Date by more than the margin (neither held nor expired); ``unread`` when the reply gave no usable server time or modification time."""
    if "released" in lease:
        return "released"
    if server is None or modified is None:
        return "unread"
    age = server - modified
    if age < -LEASE_MARGIN_SECONDS:
        return "edge"
    if age + LEASE_MARGIN_SECONDS < LEASE_MIN_SECONDS:
        return "held"
    return "expired" if age - LEASE_MARGIN_SECONDS > LEASE_MAX_SECONDS else "edge"


def held_here(doc: Mapping[str, Any], namespace: str) -> bool:
    """Whether a held lease document is a whole lease of this layer and namespace whose expiry text is its expiry. The expiry is the job's own clock and is
    set against no other time here (the lease's timing is ``lease_state``'s, from S3's times alone)."""
    return (doc["layer"], doc["namespace"]) == (LAYER, namespace) and doc["expires_utc"] == lease_utc(doc["expires_at"])


def timeline_of(history: History, target: Target, namespace: str) -> Timeline:
    """The interrupted run takes the lease first, then the rerun takes it and releases it. Any other write in the test window is foreign, and so is a held
    version that is not a whole lease of this layer and namespace, and a take of a run out of this order. Only
    the readable versions are judged; an unread version is listed and makes the read incomplete."""
    take: dict[str, float] = {}
    tokens: dict[str, str] = {}
    release: float | None = None
    foreign: list[str] = []
    unread: list[str] = []
    for version in history.window:
        doc = version.doc
        if version.unread:
            unread.append(version.unread)
            continue
        if doc is None:
            foreign.append("a delete marker of the lease in the test window")
            continue
        if "released" in doc:
            owner = next((run for run, token in tokens.items() if token == doc["token"]), None)
            if owner == target.rerun and release is None:
                release = version.modified
            elif owner == target.run:
                foreign.append("the interrupted run released the publish lease: its publish ended")
            else:
                foreign.append("a lease write of no run of this test (a release of another holder)")
            continue
        run = doc["run_id"]
        if not held_here(doc, namespace):
            foreign.append("a lease write that is not a lease of this layer and namespace")
        elif (run == target.run and not take) or (run == target.rerun and run not in take and target.run in take):
            take[run], tokens[run] = version.modified, doc["token"]
        elif run in (target.run, target.rerun):
            foreign.append(f"a lease write of run {run} out of the order of this test")
        else:
            foreign.append("a lease write of no run of this test")
    return Timeline(take.get(target.run), take.get(target.rerun), release, tuple(foreign), tuple(unread))


@dataclass(frozen=True)
class Scene:
    """The baseline, the target, the deployment and what the reads showed: the one input of every rule."""

    base: Mapping[str, Any]
    target: Target
    dep: Deployment
    ev: Evidence

    @property
    def token(self) -> str:
        return str(self.base["token"])

    @property
    def rerun_live(self) -> bool:
        """Whether the rerun has not ended (or may not have: its row was not read whole): what its publish writes is not there yet, so its absence is
        not a failure."""
        listing = self.ev.listing
        item = listing.runs.get(self.target.rerun) if listing else None
        return (item is not None and item.state in LIVE) or (item is None and listing is not None and bool(listing.unread))

    @property
    def runs_name(self) -> str:
        return str(self.base["runs_name"])

    @property
    def since(self) -> float:
        """The AWS server's time of the plan's first AWS reply, less one second, in epoch seconds: the start of the test window for the records of AWS
        (CloudTrail), on AWS's own clock and never this machine's. The Airflow audit log is placed by its row IDs, not by a time."""
        server = anchor_of(self.base["clock"]["aws"]).server
        if server is None:
            raise Unshown("the baseline's first AWS reply has no usable server time")
        return server - ONE_SECOND

    @property
    def timeline(self) -> Timeline | None:
        return None if self.ev.history is None else timeline_of(self.ev.history, self.target, self.dep.namespace)

    def live(self, run: str) -> bool | None:
        """Whether the run has not ended, or None when the runs were not read."""
        if self.ev.listing is None:
            return None
        item = self.ev.listing.runs.get(run)
        if item is None and self.ev.listing.unread:
            return None
        return item is not None and item.state in LIVE

    def stop_call(self) -> tuple[StopCall | None, str, bool]:
        """The test's one StopTask call of the interrupted run's task, as CloudTrail recorded it, or None with the reason and whether it is a failure. Every
        record in the window is put in one class (``judged``); the ECS listing changes no class. The token on a foreign success, or a stop of the run's
        task that is not the test's with no own stop, is a fault. Otherwise exactly one own stop, and no other stop of the run's task, by the test's
        operator, is the call. An unparsed or contradicting record is judged by no rule here: it makes the read incomplete (``record_gaps``), so a fault
        found beside it is only suspected."""
        if self.ev.stops is None:
            return None, "CloudTrail's StopTask calls were not read", False
        test = self.cluster()
        if test is None:
            return None, "the operator's identity in the baseline names no partition or account, so the test's cluster has no full identity", False
        run = self.target.run
        judged = self.judged(test)
        own = [item.call for item in judged if item.kind == OWN and item.call is not None]
        others = [item.call for item in judged if item.kind == RUN_TASK and item.call is not None]
        if any(item.kind == FOREIGN and item.call is not None and item.call.reason == self.token for item in judged):
            return None, "this test's token stopped another task than the interrupted run's", True
        if others and not own:
            return None, f"the task of run {run} was stopped by a StopTask call that is not this test's stop", True
        if not own:
            return None, f"CloudTrail holds no StopTask call of the task of run {run} that succeeded in the test window", False
        if len(own) + len(others) > 1:
            return None, f"CloudTrail holds more than one StopTask call of the task of run {run} that succeeded", False
        if own[0].caller != self.base["operator"]:
            return None, "the StopTask call was made by a caller outside the test's operator", False
        return own[0], "", False

    def stop_gaps(self) -> list[str]:
        """Why each StopTask record that is not read whole or not validated was not: an unparsed record or a contradiction (``judged``)."""
        test = self.cluster()
        if self.ev.stops is None or test is None:
            return []
        return [item.why for item in self.judged(test) if item.kind in (UNPARSED, CONTRADICTION)]

    def cluster(self) -> Cluster | None:
        """The test's cluster by its full identity: the partition and account of the operator's ARN, the deployment's region and the target's name."""
        return operator_cluster(self.base["operator"], self.dep.region, self.target.cluster)

    def judged(self, test: Cluster) -> list[Judged]:
        """Every StopTask event in the window in its class (``classify``). Two sound answers of one task ID must give every identity field the same set of
        values: a field that one gives and the other does not, or gives another value, makes both contradictions."""
        found = [Judged(None, UNPARSED, call) if isinstance(call, str) else Judged(call, *self.classify(call, test)) for call in self.ev.stops or ()]
        answers: dict[str, set[tuple[frozenset[str], ...]]] = {}
        for item in found:
            if item.call is not None and item.kind in (OWN, RUN_TASK, FOREIGN):
                answers.setdefault(item.call.one("task") or "", set()).add(tuple(item.call.values(field) for field in IDENTITY))
        clash = {task for task, identities in answers.items() if len(identities) > 1}
        why = "two StopTask records answer one task ID with identities that disagree"
        return [
            Judged(item.call, CONTRADICTION, why)
            if item.call is not None and item.kind in (OWN, RUN_TASK, FOREIGN) and item.call.one("task") in clash
            else item
            for item in found
        ]

    def classify(self, call: StopCall, test: Cluster) -> tuple[str, str]:
        """The class of one StopTask record that parsed whole. A failed call is refused, unparsed or (with an answer) a contradiction. A successful call
        whose sources disagree in any identity field is a contradiction. One that names the run (a RUN_ID or a launcher identity of the run) must hold every
        bind: the run's RUN_ID, its launcher identity, the job's task definition family with a revision and the test's whole cluster."""
        if call.error is not None:
            if call.answered:
                return CONTRADICTION, "a failed StopTask record carries an answered task"
            if call.error in STOP_REFUSALS:
                return REFUSED_CALL, ""
            return UNPARSED, "a failed StopTask record has no error code that shows ECS refused it"
        if split := [field for field in IDENTITY if len(call.values(field)) > 1]:
            return CONTRADICTION, f"a StopTask record's sources disagree on its {', '.join(split)}, so it is not bound to one task in one cluster"
        run, identities = self.target.run, self.identities(self.target.run)
        if call.one("run") != run and call.one("launcher") not in identities:
            return FOREIGN, ""
        place = Cluster(*(call.one(field) or "" for field in ("partition", "region", "account", "cluster")))
        if (
            call.one("run") != run
            or call.one("launcher") not in identities
            or call.one("family") != self.dep.family
            or not call.one("revision")
            or place != test
        ):
            return CONTRADICTION, f"a StopTask record answers a task that names run {run} but fails a bind: its RUN_ID, launcher, definition or cluster"
        return (OWN if call.reason == self.token else RUN_TASK), ""

    def identities(self, run: str) -> set[str]:
        """The launcher's startedBy of each attempt of ``run``."""
        return {EcsAdapter.identity(f"{run}:{LAYER}:{attempt}") for attempt in ATTEMPTS}

    def launched(self, run: str, started_by: str) -> bool:
        """Whether a task of ``run`` was started by the launcher (its identity of one of the attempts). Its task definition is a revision of the job's in
        the test's cluster's partition, region and account: every description is bound to that whole ARN when it is read (``task description``)."""
        return bool(run) and started_by in self.identities(run)

    def own_tasks(self, run: str) -> list[Task]:
        """The tasks of the run that the baseline did not hold."""
        return [task for task in self.tasks() if task.run == run and task.arn not in self.base["tasks"]]

    def shot(self, name: str) -> Mapping[str, Any]:
        shot: Mapping[str, Any] = self.base["runs_table"] if name == self.runs_name else self.base["tables"][name]
        return shot

    def known(self, name: str) -> set[int]:
        return {int(snapshot) for snapshot in self.shot(name)["parents"]}

    def branch(self, run: str) -> str:
        return BRANCH_PREFIX + run.lower()

    def new_on(self, name: str, meta: Meta) -> list[int]:
        """The snapshots reachable from main that the baseline did not hold."""
        known = self.known(name)
        return [snapshot for snapshot in meta.lineage(meta.main) if snapshot not in known]

    def held_by_branches(self, name: str, meta: Meta, runs: Sequence[str]) -> set[int]:
        known = self.known(name)
        return {snapshot for run in runs for snapshot in meta.lineage(meta.refs.get(self.branch(run))) if snapshot not in known}

    def tasks(self) -> list[Task]:
        """Every description of both task listings read whole, each its own row (a task that both listings name gives two rows), ordered by task ARN: a
        listing that was not read whole still gives the descriptions it read whole (``partial``), whose faults are then only suspected."""
        return sorted([*(self.ev.running or []), *(self.ev.stopped or []), *self.ev.partial], key=lambda task: task.arn)

    def described_apart(self) -> list[str]:
        """The task ARNs that two descriptions name with different identity (every agreement-table value, RUN_ID, startedBy, definition) or, both stopped,
        with a different stop (time, code, reason). Each pair of rows is compared field by field; neither replaces the other."""
        apart = {
            one.arn
            for one, other in combinations(self.tasks(), 2)
            if one.arn == other.arn
            and (
                (one.seen, one.run, one.started_by, one.definition) != (other.seen, other.run, other.started_by, other.definition)
                or (one.status == other.status == "STOPPED" and (one.stopped_at, one.code, one.reason) != (other.stopped_at, other.code, other.reason))
            )
        }
        return sorted(apart)


def run_label(run: str, named: Sequence[str]) -> str:
    """A run that a lease names, by its ID when it is a run of the test, else as another run: a diagnostic names only known values."""
    return f"run {run}" if run in named else "another run"


def reason_digest(reason: str) -> str:
    return hashlib.sha256(reason.encode()).hexdigest()


def run_problems(s: Scene) -> list[str]:
    """What the DAG's runs show that is not this test's: a run that is not one of the two named, a named run whose note is not the token, a named run
    whose submitted conf is not the whole conf of the test's start (its run ID, mode real and the baseline's silver run)."""
    found: list[str] = []
    named = {s.target.run, s.target.rerun}
    for run, item in sorted((s.ev.listing.runs if s.ev.listing else {}).items()):
        if run in s.base["runs"]:
            continue
        if run not in named:
            found.append("a run that is not one of the two named runs is listed")
            continue
        if item.note != s.token:
            found.append(f"run {run} does not carry this test's token ({'its note is empty' if not item.note else 'its note is another text'})")
        if item.conf is not None and dict(item.conf) != {"run_id": run, "mode": "real", "silver_snapshot_run": s.target.silver_run}:
            found.append(f"run {run} was submitted with another conf than the test's start: its run ID, mode real and the baseline's silver run")
    return found


def pin_unshown(s: Scene) -> list[str]:
    """The named runs whose submitted conf the listing does not show: their silver pin cannot be checked."""
    runs = s.ev.listing.runs if s.ev.listing else {}
    return [f"run {run} is listed without its submitted conf" for run in (s.target.run, s.target.rerun) if run in runs and runs[run].conf is None]


PLAIN_DAG = re.compile(r"[A-Za-z0-9_-]+")  # a DAG ID with no character that a POSIX regex reads as more than itself


def pause_scope(item: Event) -> bool | None:
    """Whether an audit log row changes the pause state of ``DAG``: True when it names ``DAG``, False when it cannot (the API's ``patch_dag`` route names one
    DAG; a CLI command names one DAG or, with ``--treat-dag-id-as-regex``, a regex that the database searches each DAG ID for, so a plain ID that is not a part
    of ``DAG`` matches no other way), None when it names no DAG or a filter that may match it."""
    if item.dag == DAG:
        return True
    if item.dag is not None and (item.event == "patch_dag" or (item.event in CLI_PAUSE and PLAIN_DAG.fullmatch(item.dag) and item.dag not in DAG)):
        return False
    return None


def pause_findings(s: Scene) -> tuple[list[str], list[str]]:
    """The audit log rows after the plan's last row (``airflow_audit_id``; the listing holds no other, and a row at or below it is unread): a pause of the DAG
    (a failure), and a row whose effect on the DAG's pause state is not shown. A row is placed by its ID, never by its time, so the time it was stamped with
    (a clock that stepped back) leaves none out."""
    paused: list[str] = []
    unshown: list[str] = []
    for item in s.ev.listing.events if s.ev.listing else ():
        scope = pause_scope(item)
        if scope is False:
            continue
        if scope is None:
            unshown.append(f"an audit log row {item.event} in the test window names no DAG or a DAG filter that can match {DAG}: it may change its pause state")
            continue
        state = CLI_PAUSE.get(item.event)
        why = ""
        if item.event == "patch_dag":
            try:
                detail = decoded(item.extra or "", Free(), "audit log extra")
            except (SchemaError, ValueError) as error:
                detail, why = None, f" ({describe(error)})"
            state = detail.get("is_paused") if isinstance(detail, dict) else None
        if state is True:
            paused.append(f"DAG {DAG} was paused during the test: a pause can leave a marked run queued where no read sees it")
        elif state is not False:
            unshown.append(f"an audit log row {item.event} of DAG {DAG} in the test window: its effect on the pause state is not shown{why}")
    return paused, unshown


def task_label(s: Scene, task: Task) -> str:
    """A task named by what the test knows of it, never by its ARN (which names an account): a task of the baseline, of a named run or of neither."""
    if task.arn in s.base["tasks"]:
        return "a task of the baseline"
    return f"the task of run {task.run}" if task.run in (s.target.run, s.target.rerun) else "a task of no named run"


def task_problems(s: Scene) -> list[str]:
    """What the job's tasks show that is not this test's: a task of another run, a task the launcher did not start for its run, a second task of one run, a
    stop of the interrupted run's task that is not this test's stop, a user stop of the rerun's task and a task of the baseline that a user stopped since."""
    found: list[str] = []
    target, base = s.target, s.base["tasks"]
    named = {target.run, target.rerun}
    arns: dict[str, set[str]] = {}
    for task in s.tasks():
        if task.arn in base:
            before = base[task.arn]
            if before["status"] == "STOPPED" and (task.status, task.code, reason_digest(task.reason)) != (
                before["status"],
                before["code"],
                before["reason_digest"],
            ):
                found.append("a task that was stopped at the baseline has a stop record that changed since")
            elif before["status"] != "STOPPED" and task.status == "STOPPED" and task.code == "UserInitiated":
                found.append("a task of the baseline was stopped by a user since: this test stops only its own task")
            continue
        if task.run not in named:
            found.append("a task runs no single run or a run that is not one of the two named runs")
            continue
        if not s.launched(task.run, task.started_by):
            found.append(f"the task of run {task.run} was not started by the launcher for that run from the job's task definition")
        arns.setdefault(task.run, set()).add(task.arn)
        if task.status == "STOPPED":
            user = task.code == "UserInitiated"
            code = known(task.code, STOP_CODES, "a stop code that is no ECS stop code") if task.code else "an unknown code"
            if task.run == target.run and not (user and task.reason == s.token):
                found.append(f"the task of run {task.run} was stopped by {code}, not by this test's stop")
            if task.run == target.rerun and user:
                found.append(f"the task of the rerun, run {task.run}, was stopped by a user")
    return found + [f"{len(items)} tasks all run {run}: a run has one task" for run, items in sorted(arns.items()) if len(items) > 1]


class Judge:
    """The findings of the rules: a fault and a fact that is not shown, each under the check it belongs to. A check is true only when its rule ran to its end
    and found neither. A rule judges only the records that were read whole; whether a fault is a fail or only suspected is decided once, by the
    completeness rule (``verdict_of``)."""

    def __init__(self) -> None:
        self.fails: dict[str, list[str]] = {}
        self.unshown: dict[str, list[str]] = {}
        self.done: set[str] = set()

    def fail(self, name: str, reason: str) -> None:
        self.fails.setdefault(name, []).append(reason)

    def miss(self, name: str, reason: str) -> None:
        self.unshown.setdefault(name, []).append(reason)

    def status(self, name: str) -> bool | None:
        return False if self.fails.get(name) else None if self.unshown.get(name) or name not in self.done else True


def views(s: Scene, j: Judge, name: str) -> list[tuple[str, Meta]]:
    """The metadata views of every table that a rule can judge, each named; a table with none is not shown."""
    found: list[tuple[str, Meta]] = []
    for table, read in s.ev.tables.items():
        if not read.views():
            j.miss(name, f"table {table}: no metadata was read")
        found += [(table, meta) for meta in read.views()]
    return found


def rule_reads_agree(s: Scene, j: Judge) -> None:
    n = "reads_agree"
    for name, read in s.ev.tables.items():
        if read.cat is None or read.file is None:
            j.miss(n, f"table {name}: the catalog and the metadata file were not both read")
        elif differing := differences(read.cat, read.file):
            j.fail(n, f"table {name}: the catalog and the metadata file it names differ in {', '.join(differing)}")
        for label, meta in (("catalog", read.cat), ("metadata file", read.file)):
            if meta is None:
                continue
            if meta.main is None:
                j.fail(n, f"table {name}: the {label} has no refs.main")
            elif meta.current != meta.main:
                j.fail(n, f"table {name}: current-snapshot-id is not refs.main in the {label}")
            elif meta.main not in meta.snaps:
                j.fail(n, f"table {name}: main names no listed snapshot in the {label}")
    j.done.add(n)


def rule_counts(s: Scene, j: Judge) -> None:
    n = "counts"
    for name, read in s.ev.tables.items():
        if read.walk is None:
            j.miss(n, f"table {name}: the manifests were not read")
            continue
        if read.walk.unread:
            j.miss(n, f"table {name}: a manifest was not read, so its files and rows are not counted")
        for meta in read.views():
            files, rows = meta.count("total-data-files"), meta.count("total-records")
            if files is None or rows is None:
                j.miss(n, f"table {name}: the summary of main has no total")
                continue
            if files != len(read.walk.files):
                j.fail(n, f"table {name}: the summary counts {files} data files and the manifests list {len(read.walk.files)}")
            if rows != read.walk.records:
                j.fail(n, f"table {name}: the summary counts {rows} rows and the manifests count {read.walk.records}")
        if read.walk.repeated:
            j.fail(n, f"table {name}: {len(read.walk.repeated)} live data files are listed twice")
        rule_complete(n, j, name, read)
    j.done.add(n)


def rule_complete(n: str, j: Judge, name: str, read: TableRead) -> None:
    """The manifests that main itself added hold the files its summary says it added and deleted (Iceberg writes such a count only when it is not
    zero). A manifest without its count and a list with no manifest are unread records of the walk (``record_gaps``)."""
    walk, meta = read.walk, read.file or read.cat
    main = None if meta is None else meta.main
    if walk is None or meta is None or main is None or main not in meta.snaps:
        return
    summary = meta.snaps[main].summary
    for kind, own in (("added", walk.own_added), ("deleted", walk.own_deleted)):
        said = int(summary.get(f"{kind}-data-files", "0"))
        if own is not None and own != said:
            j.fail(n, f"table {name}: the manifests that main added record {own} {kind} data files, its summary {said}")


def rule_files_present(s: Scene, j: Judge) -> None:
    n = "files_present"
    for name, read in s.ev.tables.items():
        if read.presence is None:
            j.miss(n, f"table {name}: the existence of the data files was not read")
            continue
        absent, other, later = read.presence.absent, read.presence.other, read.presence.later
        if read.presence.unread:
            j.miss(n, f"table {name}: {len(read.presence.unread)} data files were not read")
        if read.presence.meta_unread:
            j.miss(n, f"table {name}: {len(read.presence.meta_unread)} manifests or manifest lists were not read")
        if read.walk is not None and read.walk.unread:
            j.miss(n, f"table {name}: the data files of a manifest that was not read are not shown")
        if absent:
            j.fail(n, f"table {name}: {len(absent)} data files that main lists no object holds")
        if other:
            j.fail(n, f"table {name}: {len(other)} data files have another size than their manifest entry records")
        if later:
            j.fail(n, f"table {name}: {len(later)} data files were written after the snapshot that added them (put back or replaced)")
        for manifest_name in read.presence.meta_later:
            j.fail(n, f"table {name}: manifest {manifest_name} was written more than once or deleted (put back or replaced)")
    j.done.add(n)


def rule_history(s: Scene, j: Judge) -> None:
    n = "history"
    for name, meta in views(s, j, n):
        if s.shot(name)["main"] not in meta.lineage(meta.main):
            j.fail(n, f"table {name}: the baseline's main is not in the history of main")
    j.done.add(n)


def rule_one_publish(s: Scene, j: Judge) -> None:
    n = "one_publish"
    for name, meta in views(s, j, n):
        new = s.new_on(name, meta)
        if name == s.runs_name:
            rows = meta.count("total-records")
            late = s.rerun_live and not new
            if len(new) != 1:
                (j.miss if late else j.fail)(n, f"table {name}: main holds {len(new)} new snapshots, not one")
            if rows is None:
                j.miss(n, f"table {name}: main's summary has no row count")
            elif rows != s.shot(name)["records"] + 1:
                (j.miss if late else j.fail)(n, f"table {name}: main holds {rows} rows, not the baseline's {s.shot(name)['records']} and one more")
        elif len(new) > 1:
            j.fail(n, f"table {name}: main holds {len(new)} new snapshots, not at most one")
    j.done.add(n)


def rule_no_extra_snapshot(s: Scene, j: Judge) -> None:
    n = "no_extra_snapshot"
    runs = (s.target.run, s.target.rerun)
    for name, meta in views(s, j, n):
        on_main = set(s.new_on(name, meta))
        foreign = sorted(set(meta.refs) - set(s.shot(name)["refs"]) - {"main", *(s.branch(run) for run in runs)})
        if foreign:
            j.fail(n, f"table {name}: {len(foreign)} branches that are not this test's")
        stray = set(meta.snaps) - s.known(name) - on_main - s.held_by_branches(name, meta, runs)
        if stray:
            j.fail(n, f"table {name}: {len(stray)} new snapshots that neither main nor a publish branch of this test holds")
        if s.held_by_branches(name, meta, [s.target.run]) & on_main:
            j.fail(n, f"table {name}: a snapshot of the interrupted run's branch is reachable from main")
        for run in runs:
            held = s.held_by_branches(name, meta, [run])
            if len(held) > 1:
                j.fail(n, f"table {name}: the branch of run {run} holds {len(held)} new snapshots, not one (a publish writes one for each table)")
    j.done.add(n)


def rule_recovery(s: Scene, j: Judge) -> None:
    n = "recovery"
    found = s.ev.recovery
    if found is None:
        j.miss(n, "the recovery record of the rerun was not read")
        return
    doc, dep, base = found.document, s.dep, s.base
    layer = {*dep.tables, dep.runs_table}
    if doc["namespace"] != dep.namespace or doc["runs_table"] != dep.runs_table:
        j.fail(n, "the recovery record names another namespace or runs table")
    if set(doc["snapshot_set"]) != set(dep.tables) or set(doc["tables"]) != layer:
        outside = len(set(doc["tables"]) - layer) + len(set(doc["snapshot_set"]) - set(dep.tables))
        j.fail(n, f"the recovery record does not name the tables of the layer ({outside} table keys it names are not the layer's)")
    for name, entry in sorted((name, entry) for name, entry in doc["tables"].items() if name in layer):
        read = s.ev.tables.get(name)
        if read is None or not read.views():
            j.miss(n, f"table {name}: no metadata was read to compare with the recovery record")
        else:
            for meta in read.views():
                if meta.main != entry["main_snapshot_id"]:
                    j.fail(n, f"table {name}: main is {meta.main}, the recovery record names {entry['main_snapshot_id']}")
        if name != dep.runs_table and doc["snapshot_set"].get(name) != entry["main_snapshot_id"]:
            j.fail(n, f"table {name}: the snapshot set of the recovery record and its table entry name different snapshots")
        recorded = found.files.get(name)
        if recorded is None:
            j.miss(n, f"table {name}: the metadata file that the recovery record names was not read")
            continue
        if recorded.main is None or not recorded.current == recorded.main == entry["main_snapshot_id"]:
            j.fail(n, f"table {name}: the metadata file that the recovery record names has another head than the record")
        if read is not None and any((recorded.uuid, recorded.location) != (meta.uuid, meta.location) for meta in read.views()):
            j.fail(n, f"table {name}: the metadata file that the recovery record names is another table's")
        verified = None if read is None else read.file or read.cat
        if verified is not None and recorded.main is not None and recorded.snaps.get(recorded.main) != verified.snaps.get(recorded.main):
            j.fail(n, f"table {name}: the main entry of the metadata file that the recovery record names is not the verified entry of that snapshot")
    if doc["mode"] != "real":
        j.miss(n, "the recovery record is not of mode real: a live verdict judges a real publish only")
    rule_backup(s, j, doc)
    ledger = doc["tables"].get(dep.runs_table, {}).get("runs")
    if ledger is None:
        j.fail(n, "the recovery record holds no ledger of runs")
    else:
        if ledger.get(s.target.rerun) != doc["snapshot_set"]:
            j.fail(n, "the ledger row of the rerun is not its snapshot set")
        if s.target.run in ledger:
            j.fail(n, "the ledger names the interrupted run")
        if len(ledger) != base["runs_table"]["records"] + 1:
            j.fail(n, f"the ledger holds {len(ledger)} rows, not the baseline's {base['runs_table']['records']} and one more")
    j.done.add(n)


def rule_backup(s: Scene, j: Judge, doc: Mapping[str, Any]) -> None:
    """The rerun's stored backup, parsed whole with the producer's snapshot row: its SHA-256 is the recovery record's, it is the rerun's backup of every
    table of the layer in this namespace, and each table shows its main at the baseline's, a metadata file and a lineage that holds every snapshot of the
    baseline with its parent, main among them (the backup is taken before the commit, and the interrupted run committed nothing)."""
    n, dep = "recovery", s.dep
    if s.ev.backup is None:
        j.miss(n, "the stored backup of the rerun was not read")
        return
    digest, backup = s.ev.backup
    if digest != doc["publish_run"]["backup_sha256"]:
        j.fail(n, "the backup digest of the recovery record is not the SHA-256 of the stored backup")
    if backup["namespace"] != dep.namespace or set(backup["tables"]) != {*dep.tables, dep.runs_table}:
        j.fail(n, "the stored backup is not the backup of the layer's tables in its namespace")
        return
    for name, entry in sorted(backup["tables"].items()):
        shot = s.shot(name)
        lineage = {row.snapshot_id: row.parent_id for row in entry["snapshots"]}
        if entry["refs"].get("main") != shot["main"]:
            j.fail(n, f"table {name}: the stored backup shows another main than the baseline's")
        if entry["metadata_file"] is None:
            j.fail(n, f"table {name}: the stored backup names no metadata file for a table that has a main")
        if len(lineage) != len(entry["snapshots"]) or any(lineage.get(int(snapshot), -1) != parent for snapshot, parent in shot["parents"].items()):
            j.fail(n, f"table {name}: the stored backup's lineage does not hold each snapshot of the baseline once with its parent, main among them")


def rule_lease(s: Scene, j: Judge) -> None:
    n = "lease_released"
    lease = s.ev.lease
    if lease is None:
        j.miss(n, "the publish lease was not read")
        return
    if "released" not in lease and not held_here(lease, s.dep.namespace):
        j.fail(n, "the publish lease is not a lease of this layer and namespace")
    elif "released" not in lease:
        holder = s.ev.listing.runs.get(lease["run_id"]) if s.ev.listing else None
        if (holder is not None and holder.state in LIVE) or (holder is None and s.ev.listing is not None and s.ev.listing.unread):
            j.miss(n, f"the publish lease is held by {run_label(lease['run_id'], (s.target.run, s.target.rerun))}, which has not ended")
        else:
            j.fail(n, f"the publish lease is still held by {run_label(lease['run_id'], (s.target.run, s.target.rerun))}")
    elif lease["token"] == s.base["lease"]["token"]:
        j.fail(n, "the release record is the baseline's: nothing has released the lease since")
    j.done.add(n)


def rule_runs(s: Scene, j: Judge) -> None:
    n = "runs_settled"
    listing = s.ev.listing
    if listing is None:
        j.miss(n, "the run listing was not read")
        return
    for reason in run_problems(s):
        j.fail(n, reason)
    for reason in pin_unshown(s):
        j.miss(n, reason)
    for run, want in ((s.target.run, "failed"), (s.target.rerun, "success")):
        item = listing.runs.get(run)
        if item is None:
            j.fail(n, f"run {run} is not in DAG {DAG}" + (" among the rows read whole" if listing.unread else ""))
        elif item.state in LIVE:
            j.miss(n, f"run {run} has not ended (it is {item.state})")
        elif item.state != want:
            j.fail(n, f"run {run} ended {item.state}" + (": the stop did not interrupt it" if run == s.target.run else ": the rerun did not succeed"))
    j.done.add(n)


def rule_tasks(s: Scene, j: Judge) -> None:
    n = "tasks_marked"
    if s.ev.running is None or s.ev.stopped is None:
        j.miss(n, "a task listing was not read")
    tasks = s.tasks()
    for reason in task_problems(s):
        j.fail(n, reason)
    listed = {task.arn for task in tasks}
    if s.ev.running is not None and s.ev.stopped is not None and not s.own_tasks(s.target.run) and s.stop_call()[0] is None:
        j.miss(n, f"the task of run {s.target.run} is not listed and CloudTrail shows no stop of it by this test: how it ended cannot be shown")
    if s.ev.running is not None and s.ev.stopped is not None and s.live(s.target.rerun) is False and not s.own_tasks(s.target.rerun):
        j.miss(n, f"the task of run {s.target.rerun} is not listed: how the rerun's task ended cannot be shown")
    for task in tasks:
        if task.arn not in s.base["tasks"] and task.status != "STOPPED":
            j.miss(n, f"{task_label(s, task)} has not stopped (it is {known(task.status, TASK_STATUSES, 'in a status that is no ECS task status')})")
    for arn, before in sorted(s.base["tasks"].items()):
        if arn not in listed and before["status"] != "STOPPED" and s.ev.running is not None and s.ev.stopped is not None:
            j.miss(n, "a task that ran at the baseline is not listed now: how it ended cannot be shown")
    j.done.add(n)


def rule_dag(s: Scene, j: Judge) -> None:
    n = "dag_active"
    if s.ev.listing is None:
        j.miss(n, "the run listing was not read")
    elif s.ev.listing.active is None:
        j.miss(n, f"the pause state of DAG {DAG} was not read")
    elif not s.ev.listing.active:
        j.miss(n, f"DAG {DAG} reads paused: a pause can leave a marked run queued where no read sees it")
    j.done.add(n)


def rule_lease_history(s: Scene, j: Judge) -> None:
    """The lease versions since the baseline: the interrupted run took the lease, then the rerun took it and released it, and nothing else wrote it."""
    n = "lease_history"
    timeline = s.timeline
    if timeline is None or s.ev.history is None:
        j.miss(n, "the lease history was not read")
        return
    for reason in timeline.foreign:
        j.fail(n, reason)
    for why in timeline.unread:
        j.miss(n, f"a lease version in the test window was not read ({why})")
    for run, taken, label in ((s.target.run, timeline.x_take, "the interrupted run"), (s.target.rerun, timeline.y_take, "the rerun")):
        if taken is None:
            reason = f"{label} never took the publish lease in the test window" + (": the stop came before its publish" if run == s.target.run else "")
            (j.fail if s.live(run) is False else j.miss)(n, reason)  # a run that has not ended may take the lease yet
    if timeline.y_take is not None and timeline.y_release is None and s.live(s.target.rerun) is False:
        j.fail(n, "the lease history holds no release by the rerun")
    if s.ev.lease is not None and s.ev.history.newest != s.ev.lease:
        j.miss(n, "the lease changed between the read of its history and the read of its object")
    j.done.add(n)


def rule_stop(s: Scene, j: Judge) -> None:
    """The test's one StopTask call of the interrupted run's task (CloudTrail, which keeps 90 days) came after its run took the lease and before the rerun
    took it, by the test's operator with the token; while ECS still lists the task, its stop time agrees; and its run committed nothing. When records beside
    it leave the call unshown, no stop is placed."""
    n = "stop_in_publish"
    timeline = s.timeline
    call, why, failed = s.stop_call()
    if call is None:
        (j.fail if failed else j.miss)(n, why)
    for why in sorted(set(s.stop_gaps())):  # a record that was not read whole or validated: the read is incomplete (``record_gaps``)
        j.miss(n, why)
    for _ in s.described_apart():
        j.miss(n, "ECS describes one task twice with identities or stops that disagree")
    stops = [task for task in s.own_tasks(s.target.run) if task.status == "STOPPED"]
    for task in stops:
        if task.stopped_at is None:
            j.miss(n, f"the stopped task of run {s.target.run} has no stop time")
        elif call is not None and not call.at <= task.stopped_at + ONE_SECOND <= call.at + STOP_AGREE + ONE_SECOND:
            j.miss(n, f"the ECS stop time of the task of run {s.target.run} and its CloudTrail StopTask time disagree")
        if call is not None and isinstance(task.seen, str):
            j.miss(n, f"ECS lists the stopped task of run {s.target.run} with a source of its identity that {task.seen}")
        elif call is not None and set(task.seen) != {(field, value) for field, _, value in call.seen}:
            j.miss(n, f"ECS lists a stopped task of run {s.target.run} that the test's StopTask call does not answer with the same identity")
    if call is not None:
        if timeline is None:
            j.miss(n, "the lease history was not read, so the stop cannot be placed in the publish")
        elif timeline.x_take is None:
            j.fail(n, f"the task of run {s.target.run} stopped and its run never took the publish lease")
        elif call.at < timeline.x_take - ONE_SECOND:
            j.fail(n, f"the task of run {s.target.run} stopped before its run took the publish lease")
        elif call.at < timeline.x_take + ONE_SECOND:
            j.miss(n, f"the stop of run {s.target.run} and its lease take fall within one second")
        elif timeline.y_take is not None and call.at > timeline.y_take:
            j.fail(n, f"the task of run {s.target.run} stopped after the rerun took the publish lease")
    if s.ev.x_committed is None:
        j.miss(n, "whether the interrupted run wrote a recovery record was not read")
    elif s.ev.x_committed:
        j.fail(n, "the interrupted run wrote its recovery record: its publish committed")
    j.done.add(n)


def listed_sources(item: Mapping[str, Any]) -> tuple[Seen, ...] | str:
    """Every identity value that a source of a task as ECS lists it gives through the agreement table's rows of the answered task (``LISTING``), or the
    reason one is not of its form."""
    seen: set[Seen] = set()
    for path, read in LISTING:
        try:
            seen.update(pair for _, value in located(item, path) for pair in read(value))
        except Unshaped as why:
            return f"at {path} {why}"
    return tuple(sorted(seen))


def rule_snapshot_times(s: Scene, j: Judge) -> None:
    """Each new snapshot on main was made while the rerun held the lease; each snapshot on the interrupted run's branch while that run held it, before
    its task stopped. Each snapshot's time is the S3 LastModified of the first metadata file in metadata-log that holds it."""
    n = "snapshot_times"
    timeline = s.timeline
    if timeline is None:
        j.miss(n, "the lease history was not read")
        return
    stops = sorted({task.stopped_at for task in s.own_tasks(s.target.run) if task.status == "STOPPED"}, key=str)
    call = s.stop_call()[0]
    stop = stops[0] if len(stops) == 1 else None if stops or call is None else call.at + STOP_GRACE  # after ECS dropped the task: the call and the grace
    for name, read in s.ev.tables.items():
        if not read.views():
            j.miss(n, f"table {name}: no metadata was read")
            continue
        for meta in read.views():
            for snapshot in s.new_on(name, meta):
                if snapshot not in read.snap_times:
                    j.miss(n, read.snap_unread.get(snapshot, f"table {name}: the metadata time of snapshot {snapshot} was not read"))
                    continue
                made = read.snap_times[snapshot]
                outside = f"table {name}: snapshot {snapshot} on main was made outside the rerun's lease"
                if timeline.y_take is None:
                    j.miss(n, f"table {name}: the rerun's lease take is not in the history")
                elif made < timeline.y_take or (timeline.y_release is not None and made >= timeline.y_release + ONE_SECOND):
                    j.fail(n, outside)
            for snapshot in sorted(s.held_by_branches(name, meta, [s.target.run])):
                if snapshot not in read.snap_times:
                    j.miss(n, read.snap_unread.get(snapshot, f"table {name}: the metadata time of snapshot {snapshot} was not read"))
                    continue
                made = read.snap_times[snapshot]
                if timeline.x_take is None:
                    j.miss(n, f"table {name}: the interrupted run's lease take is not known")
                elif made < timeline.x_take:
                    j.fail(n, f"table {name}: snapshot {snapshot} on the interrupted run's branch was made before its run took the lease")
                if timeline.y_take is not None:
                    if made >= timeline.y_take + ONE_SECOND:
                        j.fail(n, f"table {name}: snapshot {snapshot} on the interrupted run's branch was made after the rerun took the lease")
                    elif made >= timeline.y_take:
                        j.miss(n, f"table {name}: the branch snapshot and the rerun's lease take fall in the same S3 second")
                if stop is None:
                    j.miss(n, f"table {name}: the interrupted run's stop time is not known")
                elif made >= stop + BAND:
                    j.fail(n, f"table {name}: snapshot {snapshot} on the interrupted run's branch was made after its task stopped")
                elif made + BAND > stop and (timeline.y_take is None or made < timeline.y_take):
                    j.miss(n, f"table {name}: the order of the branch snapshot and the stop is within the clock allowance")
    j.done.add(n)


def rule_ledger_rows(s: Scene, j: Judge) -> None:
    """The publish_runs data files added since the baseline: exactly one, of one row, whose run_id bounds name the rerun. The bounds are the column's
    minimum and maximum that the writer recorded in the manifest (exact for a run ID: Iceberg truncates a bound at 16 characters); the file itself is
    shown unchanged since that commit by its size and modification time (files_present)."""
    n = "ledger_rows"
    read = s.ev.tables.get(s.runs_name)
    meta = None if read is None else read.file or read.cat
    if read is None or meta is None or read.walk is None:
        j.miss(n, f"table {s.runs_name}: the manifests were not read")
        return
    field = meta.columns.get("run_id")
    added = [item for item in read.walk.files if item.added is None or item.added not in s.known(s.runs_name)]
    if field is None:
        j.miss(n, f"table {s.runs_name}: the current schema has no run_id column")
        j.done.add(n)
        return
    if not added and s.rerun_live:
        j.miss(n, f"table {s.runs_name}: the rerun has not ended and added no row yet")
    elif len(added) != 1:
        j.fail(n, f"table {s.runs_name}: {len(added)} data files were added since the baseline, not one")
    for item in added:
        if item.added is None:
            j.miss(n, f"table {s.runs_name}: a live data file names no snapshot that added it")
            continue
        if item.records != 1:
            j.fail(n, f"table {s.runs_name}: the data file added since the baseline holds {item.records} rows, not one")
        low, high = item.lower.get(field), item.upper.get(field)
        if low is None or high is None or low != high:
            j.miss(n, f"table {s.runs_name}: the run of the added row cannot be named from its bounds")
            continue
        try:
            named = low.decode()
        except UnicodeDecodeError:
            j.miss(n, f"table {s.runs_name}: the run_id bound of the added row is not a text")
            continue
        if named != s.target.rerun:
            j.fail(n, f"table {s.runs_name}: the row added since the baseline names another run than the rerun")
    j.done.add(n)


def rule_no_pause(s: Scene, j: Judge) -> None:
    n = "no_pause"
    if s.ev.listing is None:
        j.miss(n, "the run listing was not read")
        return
    paused, unshown = pause_findings(s)
    for reason in paused:
        j.fail(n, reason)
    for reason in unshown:
        j.miss(n, reason)
    if s.ev.listing.unread:
        j.miss(n, "a row of the run listing was not read whole: it may be an audit log row of a pause")
    j.done.add(n)


RULES: dict[str, Callable[[Scene, Judge], None]] = {
    "reads_agree": rule_reads_agree,
    "counts": rule_counts,
    "files_present": rule_files_present,
    "history": rule_history,
    "one_publish": rule_one_publish,
    "no_extra_snapshot": rule_no_extra_snapshot,
    "recovery": rule_recovery,
    "lease_released": rule_lease,
    "lease_history": rule_lease_history,
    "stop_in_publish": rule_stop,
    "snapshot_times": rule_snapshot_times,
    "ledger_rows": rule_ledger_rows,
    "runs_settled": rule_runs,
    "tasks_marked": rule_tasks,
    "dag_active": rule_dag,
    "no_pause": rule_no_pause,
}


def record_gaps(s: Scene, reads: Reads, verdict: bool, lease_age: bool = False) -> list[str]:
    """The completeness rule: why the command's records were not all read in full and validated, or nothing when they were. Every record the command
    needs counts: the run listing and each of its rows, both ECS task listings (one page each) with every ARN and description, the lease object, the
    lease version listing and every version in the test window, each table's catalog answer and the task facts (``task_gaps``); for the verdict also each
    table's metadata file, manifest list, every manifest and every data-file read, the recovery record with each metadata file it names, the stored backup, the
    interrupted run's recovery record, CloudTrail's one page and every StopTask record (an unparsed record and a contradicting one included). With
    ``lease_age`` (check start, which judges the lease by its age) also the AWS server's time and the modification time of the lease read. Each reason
    names a kind of record and a count, never a received value. Any reason makes the command's answer unproven, never pass and never fail. It runs first
    in every verdict path (the verdict and each step check), before any rule or step outcome."""
    ev = s.ev
    found = [f"a read failed: {why}" for why in reads.unproven]
    if ev.listing is None:
        found.append("the run listing was not read")
    else:
        if ev.listing.unread:
            found.append(f"{len(ev.listing.unread)} rows of the run listing were not read whole")
        if unshown := pause_findings(s)[1]:
            found.append(f"{len(unshown)} audit log rows in the test window do not show their effect on the pause state of {DAG}")
        if confs := pin_unshown(s):
            found.append(f"{len(confs)} named runs are listed without their submitted conf")
    found += [f"the {desired} task listing was not read whole" for desired, tasks in (("RUNNING", ev.running), ("STOPPED", ev.stopped)) if tasks is None]
    found += task_gaps(s)
    if ev.lease is None:
        found.append("the publish lease was not read")
    elif lease_age and lease_state(ev.lease, ev.lease_time, ev.lease_modified) == "unread":
        found.append(LEASE_UNREAD)
    if ev.history is None:
        found.append("the lease history was not read")
    elif unread := [version for version in ev.history.window if version.unread]:
        found.append(f"{len(unread)} lease versions in the test window were not read whole")
    for name, read in sorted(ev.tables.items()):
        needed = (
            (("catalog answer", read.cat),)
            if not verdict
            else (("catalog answer", read.cat), ("metadata file", read.file), ("manifests", read.walk), ("data-file reads", read.presence))
        )
        found += [f"table {name}: its {kind} was not read" for kind, value in needed if value is None]
        if verdict and read.walk is not None and read.walk.unread:
            found.append(f"table {name}: {len(read.walk.unread)} manifests were not read whole")
        if verdict and read.walk is not None and read.walk.repeated:
            found.append(f"table {name}: {len(read.walk.repeated)} live data files are listed twice, so their entries are duplicate records")
        if verdict and read.presence is not None and read.presence.unread:
            found.append(f"table {name}: {len(read.presence.unread)} data files were not read")
        if verdict and read.presence is not None and read.presence.meta_unread:
            found.append(f"table {name}: {len(read.presence.meta_unread)} manifests or manifest lists were not read")
        if verdict and read.snap_unread:
            found.append(f"table {name}: {len(read.snap_unread)} snapshots could not be placed from metadata-log")
        if verdict and any(meta.count("total-data-files") is None or meta.count("total-records") is None for meta in read.views()):
            found.append(f"table {name}: the summary of main has no total")
    if verdict:
        if ev.recovery is None:
            found.append("the recovery record of the rerun was not read")
        elif unread_files := [name for name, meta in ev.recovery.files.items() if meta is None]:
            found.append(f"{len(unread_files)} metadata files that the recovery record names were not read")
        if ev.backup is None:
            found.append("the stored backup of the rerun was not read")
        if ev.x_committed is None:
            found.append("whether the interrupted run wrote a recovery record was not read")
        if ev.stops is None:
            found.append("CloudTrail's StopTask calls were not read")
        elif unparsed := s.stop_gaps():
            found.append(f"{len(unparsed)} CloudTrail StopTask records were not read whole or contradict another record")
    return found


def task_fact_gaps(tasks: Sequence[Task]) -> list[str]:
    """The facts of each task description that every command binds, plan included: its status is an ECS task status, its desired status an ECS desired
    status, a STOPPED task wants STOPPED, its stop code is an ECS stop code and a stopped task has its stop time. A description that fails one is a
    malformed record, never a fault. Each reason names a count, never a value."""
    return [
        f"{count} {what}"
        for count, what in (
            (sum(task.status not in TASK_STATUSES for task in tasks), "task descriptions name a status that is no ECS task status"),
            (sum(task.desired not in DESIRED_STATUSES for task in tasks), "task descriptions name a desired status that is no ECS desired status"),
            (
                sum(task.status == "STOPPED" and task.desired != "STOPPED" for task in tasks),
                "stopped tasks are described with a desired status other than STOPPED",
            ),
            (sum(bool(task.code) and task.code not in STOP_CODES for task in tasks), "task descriptions name a stop code that is no ECS stop code"),
            (sum(task.status == "STOPPED" and task.stopped_at is None for task in tasks), "stopped tasks are described without their stop time"),
        )
        if count
    ]


def task_gaps(s: Scene) -> list[str]:
    """The task facts that every command needs, at every level (``task_fact_gaps``), and no two descriptions of one task that disagree."""
    apart = len(s.described_apart())
    return [*task_fact_gaps(s.tasks()), *([f"{apart} tasks are described twice with identities or stops that disagree"] if apart else [])]


def suspected(fails: Mapping[str, Sequence[str]]) -> dict[str, int]:
    """The faults that the readable records show on an incomplete read, by kind (the check) and count, with no received value."""
    return {name: len(fails[name]) for name in sorted(fails) if fails[name]}


def verdict_of(s: Scene, reads: Reads) -> dict[str, Any]:
    """The verdict of the fresh reads. Pass only when every record was read in full and validated (``record_gaps`` finds nothing) and every check is true.
    Fail only on such a complete read, when a rule found a fault. On an incomplete read the verdict is unproven, and each fault the readable records show
    is listed as suspected, by its check and count."""
    gaps = record_gaps(s, reads, verdict=True)
    judge = Judge()
    before = len(reads.unproven)
    for name, rule in RULES.items():
        reads.guard(f"rule {name}", partial(rule, s, judge))
    gaps += [f"a check did not run to its end: {why}" for why in reads.unproven[before:]]
    checks = {name: judge.status(name) for name in CHECKS}
    unproven = [*gaps, *(reason for name in CHECKS for reason in judge.unshown.get(name, []))]
    unproven += [f"check {name} did not run to its end" for name, value in checks.items() if value is None and not judge.unshown.get(name) and not gaps]
    if gaps:
        found = suspected(judge.fails)
        checks = {name: None if name in found else value for name, value in checks.items()}
        unproven += [f"suspected {name}: {count} faults that the records read whole show" for name, count in found.items()]
        return {"command": "verdict", "verdict": "unproven", "fails": [], "suspected": found, "unproven": unproven, "checks": checks}
    fails = [reason for name in CHECKS for reason in judge.fails.get(name, [])]
    if fails:
        word = "fail"
    elif unproven or not all(value is True for value in checks.values()):
        word = "unproven"
    else:
        word = "pass"
    return {"command": "verdict", "verdict": word, "fails": fails, "suspected": {}, "unproven": unproven, "checks": checks}


def check_document(step: str, s: Scene, reads: Reads) -> dict[str, Any]:
    """One check of a step. ``unexpected`` only on a complete read (``record_gaps`` at the step's level); on an incomplete read the check is unproven and
    each fault the readable records show is counted as suspected, with no received value."""
    gaps = record_gaps(s, reads, verdict=False, lease_age=step == "start")
    status, reasons, record = step_outcome(step, s)
    found: dict[str, int] = {}
    if gaps:
        if status == "unexpected":
            found = {"unexpected": len(reasons)}
            reasons = [f"suspected: {len(reasons)} faults that the records read whole show"]
        status = "unproven"
        reasons = [*gaps, *reasons]
    if status != "holds":  # the stop command is printed only when the start holds
        record = {}
    return {"command": "check", "step": step, "status": status, "reasons": reasons, "suspected": found, "unproven": reads.unproven, "record": record}


def stop_command(target: Target, token: str, deployment: Deployment, arn: str) -> str:
    return shlex.join(
        [
            "aws",
            "ecs",
            "stop-task",
            "--cluster",
            target.cluster,
            "--task",
            arn,
            "--reason",
            token,
            "--region",
            deployment.region,
            "--profile",
            deployment.profile,
        ]
    )


def operator_commands(target: Target, token: str, deployment: Deployment) -> dict[str, str]:
    """The exact commands of the operator: the start and the rerun are the reviewed ``trigger_dag`` lines, the stop is ``aws ecs stop-task`` for the task that
    ``check start`` names (a placeholder here)."""

    def trigger_line(run: str) -> str:
        return (
            f".venv/bin/python -m scripts.orchestration.trigger_dag --dag {DAG} --mode real --run-id {run} --silver-snapshot-run {target.silver_run} "
            f"--marker {token} --require-active --wait-seconds 30"
        )

    return {"start": trigger_line(target.run), "stop": stop_command(target, token, deployment, "<TASK_ARN>"), "rerun": trigger_line(target.rerun)}


def step_outcome(step: str, s: Scene) -> tuple[str, list[str], dict[str, str]]:
    """What one step shows after the operator ran it: the status (``holds``, ``not yet``, ``unexpected``), the reasons and the record the operator needs."""
    ev, target = s.ev, s.target
    wrong: list[str] = []
    waiting: list[str] = []
    record: dict[str, str] = {}
    unshown: list[str] = []
    listing = ev.listing
    fault = wrong.append  # a fault that the records read whole show; on an incomplete read it is only suspected (``check_document``)

    if listing is not None:
        if listing.active is False:
            wrong.append(f"DAG {DAG} reads paused: this test never changes a pause state; activate it first: {ACTIVATE_COMMAND}")
        elif listing.active is None:
            unshown.append(f"the pause state of DAG {DAG} was not read")
        for reason in [*run_problems(s), *pause_findings(s)[0]]:
            fault(reason)
        unshown += pause_findings(s)[1] + pin_unshown(s)
    for reason in task_problems(s):
        fault(reason)
    runs = (target.run, target.rerun) if step == "rerun" else (target.run,)
    for name, read in ev.tables.items():
        meta = read.cat
        if meta is None:
            continue
        on_main = set(s.new_on(name, meta))
        if step != "rerun" and meta.main != s.shot(name)["main"]:
            wrong.append(f"table {name}: main moved from the baseline before the stop")
        stray = set(meta.snaps) - s.known(name) - s.held_by_branches(name, meta, runs) - (on_main if step == "rerun" else set())
        if stray:
            wrong.append(f"table {name}: {len(stray)} snapshots that no publish branch of this test holds (another writer's)")
        wrong += [
            f"table {name}: the branch of run {run} holds {len(held)} new snapshots, not one"
            for run in runs
            if len(held := s.held_by_branches(name, meta, [run])) > 1
        ]
    tasks = s.tasks()
    first = [task for task in tasks if task.run == target.run and task.arn not in s.base["tasks"]]
    lease = ev.lease
    listed = ev.running is not None and ev.stopped is not None
    xrun = listing.runs.get(target.run) if listing else None
    if step == "start":
        if listing is not None:
            if xrun is None or xrun.state == "queued":
                waiting.append(f"run {target.run} has not started")
            elif xrun.state != "running":
                fault(f"run {target.run} is already {xrun.state}")
            if target.rerun in listing.runs:
                fault("the rerun is already started")
        alive = [task for task in first if task.status == "RUNNING"]
        if listed and not first:
            waiting.append(f"no task of the job runs {target.run} yet")
        elif any(task.status == "STOPPED" for task in first):
            fault(f"the task of run {target.run} has already stopped")
        elif len(alive) == 1:
            record = {"arn": alive[0].arn, "stop_command": stop_command(target, s.token, s.dep, alive[0].arn)}
        if lease is not None:
            state = lease_state(lease, ev.lease_time, ev.lease_modified)  # "unread" is a gap of the record (``record_gaps``), judged by no rule here
            if state == "edge":
                waiting.append(f"the publish lease is not shown held yet: {LEASE_EDGE}")
            elif state in ("released", "expired"):
                waiting.append("the publish lease is not held by a running run yet")
            elif state == "held" and (lease["run_id"] != target.run or not held_here(lease, s.dep.namespace)):
                wrong.append(
                    f"the publish lease is held by {run_label(lease['run_id'], (target.run, target.rerun))} or is not a lease of this layer and namespace, "
                    f"not by {target.run}"
                )
    else:
        stops = [task for task in first if task.status == "STOPPED"]
        if listed and not first:
            waiting.append(f"no task of run {target.run} is listed")
        elif first and not stops:
            waiting.append(f"the task of run {target.run} has not stopped yet")
        elif stops and not all(task.code == "UserInitiated" and task.reason == s.token for task in stops):
            fault(f"the task of run {target.run} was not stopped by this test's stop")
        if listing is not None:
            if xrun is None or xrun.state in LIVE:
                waiting.append(f"run {target.run} has not ended")
            elif xrun.state != "failed":
                fault(f"run {target.run} ended {xrun.state}, not failed")
        if step == "stop":
            if listing is not None and target.rerun in listing.runs:
                fault("the rerun is already started")
            if lease is not None and ("released" in lease or lease["run_id"] != target.run or not held_here(lease, s.dep.namespace)):
                wrong.append("the publish lease is not held by the interrupted run: the stop did not land inside its publish")
            timeline = s.timeline
            if timeline is None:
                unshown.append("the lease history was not read, so the stop cannot be placed in the publish")
            else:
                for reason in timeline.foreign:
                    fault(reason)
                unshown += [f"a lease version in the test window was not read ({why})" for why in timeline.unread]
                for task in stops:
                    if timeline.x_take is None or (task.stopped_at is not None and task.stopped_at < timeline.x_take):
                        fault(f"the task of run {target.run} stopped before its run took the publish lease")
                    elif task.stopped_at is None:
                        unshown.append(f"the stopped task of run {target.run} has no stop time")
        elif listing is not None:
            yrun = listing.runs.get(target.rerun)
            if yrun is None or yrun.state in LIVE:
                waiting.append(f"the rerun {target.rerun} has not ended")
            elif yrun.state != "success":
                fault(f"the rerun {target.rerun} ended {yrun.state}")
    if not wrong and not waiting and step == "start" and not record and listed:
        waiting.append("no single RUNNING task of the job runs the first run")
    status = "unexpected" if wrong else "unproven" if ev_unproven(ev) or unshown else "not yet" if waiting else "holds"
    return status, wrong or unshown or waiting, record if status == "holds" else {}


def ev_unproven(ev: Evidence) -> bool:
    return ev.listing is None or ev.running is None or ev.stopped is None or ev.lease is None or any(read.cat is None for read in ev.tables.values())


# -- the baseline file --------------------------------------------------------------------------------------------------------------------------------------
def load_baseline(path: Path) -> dict[str, Any]:
    """The baseline that ``plan`` wrote, read without following a symlink and checked against its closed schema. It is opened without blocking and must be
    a regular file, so a FIFO or a device is refused at once."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not stat.S_ISREG(os.fstat(descriptor).st_mode):
        os.close(descriptor)
        raise Unshown("the baseline is not a regular file")
    with os.fdopen(descriptor, "rb") as stream:
        body = stream.read(MAX_BASELINE + 1)
    if len(body) > MAX_BASELINE:
        raise ValueError("the baseline is larger than the bound")
    found: dict[str, Any] = decoded(body, BASELINE, "baseline")
    servers = {service: anchor_of(reading).server for service, reading in found["clock"].items()}
    if any(server is None for server in servers.values()):
        raise Unshown("the baseline's first reply of a service has no usable Date header")
    if found["airflow_window"] != utc_stamp((servers["airflow"] or 0.0) - ONE_SECOND):
        raise Unshown("the baseline's window is not its first Airflow reply's server time less a second")
    return found


def write_baseline(path: Path, document: Mapping[str, Any]) -> None:
    """Create the baseline once: exclusive, private, in its folder opened without following a link (the folder's descriptor anchors the create), and not
    through a symlink. Nothing else is written."""
    body = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()
    decoded(body, BASELINE, "baseline")
    try:
        folder = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        raise Refused(f"the folder {path.parent} is a link or no folder: the baseline is created in a real folder") from None
    try:
        descriptor = os.open(path.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=folder)
    finally:
        os.close(folder)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(body)
        stream.flush()
        os.fsync(stream.fileno())


def emit(document: Mapping[str, Any]) -> None:
    sys.stdout.write(json.dumps(document, indent=2, sort_keys=True) + "\n")


def stamp(clock: Clock) -> str:
    return datetime.fromtimestamp(clock.epoch(), UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def caller_arn(answer: Any) -> str:
    """The caller ARN of a GetCallerIdentity answer: an answer of its form whose Arn is a caller ARN of the closed caller grammar (an IAM root, user or role,
    an STS assumed role with its session or a federated user) of the answer's Account, else ``Unshown`` without the received values."""
    found = validated(answer, CALLER, "caller identity")
    parts = caller_parts(found["Arn"])
    if parts is None or parts[1] != found["Account"]:
        raise Unshown("the caller identity's Arn is no caller ARN of its Account")
    arn: str = found["Arn"]
    return arn


def plan_baseline(target: Target, ctx: Context, reads: Reads) -> dict[str, Any]:
    """The baseline read, or ``Refused`` naming each reason the test cannot start from it. The deployment's region, which the cluster identity and the
    printed stop bind, is checked first."""
    dep = ctx.deployment
    if not (isinstance(dep.region, str) and FORM["region"].fullmatch(dep.region)):
        raise Refused("the deployment's region is not a region name")
    operator = reads.guard("caller identity", lambda: caller_arn(reads.budget.call(ctx.ports.sts.get_caller_identity)))
    reads.home = operator_cluster(operator, dep.region, target.cluster)  # every task description is bound to the whole ARNs of this cluster
    ev = gather(reads, [*dep.tables, dep.runs_table], 2)
    committed = [run for run in (target.run, target.rerun) if reads.guard(f"recovery record of {run}", partial(reads.exists, COMMITTED_KEY.format(run=run)))]
    reads.measure(None)  # no clock is trusted: the plan's own replies must already agree
    if reads.unproven:
        raise Refused("; ".join(reads.unproven))
    if gaps := task_fact_gaps([*(ev.running or []), *(ev.stopped or [])]):  # every task that the baseline binds, validated before any write or print
        raise Refused("; ".join(gaps))
    listing, lease = ev.listing, ev.lease
    if listing is None or lease is None:
        raise Refused("the run listing or the lease was not read")
    if listing.window is None:
        raise Refused(
            "the Airflow server's time was not read: its first reply held no usable Date header (one HTTP date in GMT), so the window of the runs and the "
            "audit log cannot be set from the server's own clock"
        )
    if ev.lease_version is None:
        raise Refused("S3 names no version of the publish lease: the lease history cannot be read without the bucket's versions")
    trace = ctx.ports.trace
    if not listing.clock or trace is None or not trace.readings:
        raise Refused("the Airflow or the AWS server's time was not read: the plan's first reply of each service anchors its clock")
    problems: list[str] = []
    named = (target.run, target.rerun)
    if not listing.active:
        problems.append(f"DAG {DAG} reads paused and this test never changes a pause state; activate it first: {ACTIVATE_COMMAND}")
    match lease_state(lease, ev.lease_time, ev.lease_modified):
        case "held":
            problems.append(f"the publish lease is held by {run_label(lease['run_id'], named)}")
        case "edge":
            problems.append(f"the publish lease is not shown held or expired: {LEASE_EDGE}")
        case "unread":
            problems.append(LEASE_UNREAD)
    problems += [f"run {run} exists in DAG {DAG}" for run in named if run in listing.runs]
    problems += [f"a task already runs {task.run}" for task in [*(ev.running or []), *(ev.stopped or [])] if task.run in named]
    problems += [f"the recovery record of run {run} exists" for run in committed]
    shots: dict[str, dict[str, Any]] = {}
    for name, read in ev.tables.items():
        if read.cat is None or read.file is None:
            raise Refused(f"table {name} was not read twice")
        if differing := differences(read.cat, read.file):
            problems.append(f"table {name}: the catalog and the metadata file it names differ in {', '.join(differing)}")
        problems += [f"table {name} has the branch of run {run}" for run in named if BRANCH_PREFIX + run.lower() in read.cat.refs]
        shot = reads.guard(f"baseline of table {name}", partial(shot_of, read.cat))
        if shot is not None:
            shots[name] = shot
    if problems or reads.unproven:
        raise Refused("; ".join([*problems, *reads.unproven]))
    described = [*(ev.running or []), *(ev.stopped or [])]
    if apart := sorted({one.arn for one, other in combinations(described, 2) if one.arn == other.arn and one != other}):
        raise Refused(f"ECS describes {len(apart)} tasks twice with descriptions that disagree: the baseline cannot name their one state")
    tasks = {task.arn: task for task in described}  # every description of one ARN is equal here, so one stands for all
    return {
        "schema": 5,
        "token": "publish_fault_test:" + secrets.token_hex(16),
        "time": stamp(ctx.clock),
        "airflow_window": listing.window,
        "airflow_audit_id": listing.audit_id,
        "clock": {"airflow": reading_document(listing.clock[0]), "aws": reading_document(trace.readings[0])},
        "target": {"run": target.run, "rerun": target.rerun, "silver_run": target.silver_run, "cluster": target.cluster},
        "namespace": dep.namespace,
        "family": dep.family,
        "tables": {name: shots[name] for name in dep.tables},
        "runs_table": shots[dep.runs_table],
        "runs_name": dep.runs_table,
        "lease": lease,
        "lease_version": ev.lease_version,
        "tasks": {arn: {"status": task.status, "code": task.code, "reason_digest": reason_digest(task.reason)} for arn, task in sorted(tasks.items())},
        "runs": {run: {"state": item.state, "note": item.note} for run, item in sorted(listing.runs.items())},
        "active": True,
        "operator": operator,
    }


def run_plan(arguments: argparse.Namespace, build: Callable[[Target], Context], ignored: Callable[[Path], bool]) -> int:
    target = make_target(run=arguments.run, rerun=arguments.rerun_run, silver_run=arguments.silver_run, cluster=arguments.cluster)
    path: Path = arguments.baseline
    if not path.parent.is_dir() or os.path.lexists(path):
        raise Refused(f"{path} exists, or its folder does not: the baseline is created once, in an existing folder")
    if not ignored(path.parent):
        raise Refused(f"the folder {path.parent} is not ignored by Git")
    ctx = build(target)
    reads = Reads(ctx, Budget.of(ctx.clock, "the baseline", READ_SECONDS), target.cluster)
    baseline = plan_baseline(target, ctx, reads)
    write_baseline(path, baseline)
    commands = operator_commands(target, baseline["token"], ctx.deployment)
    check_line = f".venv/bin/python -m scripts.lakehouse.publish_fault_test check {{}} --baseline {shlex.quote(str(path))}"
    emit(
        {
            "command": "plan",
            "status": "planned",
            "baseline": str(path),
            "token": baseline["token"],
            "precondition": PRECONDITION,
            "authorization": f"step 2 stops the job's task of run {target.run} in cluster {target.cluster}: the owner authorizes that exact stop first",
            "steps": [{"step": name, "command": commands[name], "then": check_line.format(name)} for name in STEPS],
            "then": f".venv/bin/python -m scripts.lakehouse.publish_fault_test verdict --baseline {shlex.quote(str(path))}",
        }
    )
    return 0


def unproven_document(command: str, reason: str, advice: str) -> dict[str, Any]:
    return {"command": command, "verdict" if command == "verdict" else "status": "unproven", "unproven": [reason], "next": advice}


def run_read(arguments: argparse.Namespace, build: Callable[[Target], Context]) -> int:
    """``check`` and ``verdict``: read the baseline and the world afresh and print the result. A baseline that is no baseline, a setup that refuses and every
    failed read give ``unproven``."""
    command = arguments.command
    failure = VERDICT_EXIT["unproven"]
    try:
        base = load_baseline(arguments.baseline)
        target = Target(**base["target"])
    except Exception as error:
        emit(unproven_document(command, f"baseline: {describe(error)}", "plan again to a new baseline file: a baseline is written once and never repaired"))
        return failure
    try:
        ctx = build(target)
        dep = ctx.deployment
        if (base["namespace"], base["family"], base["runs_name"]) != (dep.namespace, dep.family, dep.runs_table) or set(base["tables"]) != set(dep.tables):
            raise Refused("the baseline is of another deployment")
    except Exception as error:
        emit(unproven_document(command, f"setup: {describe(error)}", "the reads could not be set up: nothing was read"))
        return failure
    reads = Reads(ctx, Budget.of(ctx.clock, "the reads", READ_SECONDS), target.cluster, operator_cluster(base["operator"], dep.region, target.cluster))
    names = [*dep.tables, dep.runs_table]
    if command == "verdict":
        ev = gather(reads, names, 3, base)
        ev.recovery = reads.recovery(target.rerun)
        ev.backup = reads.guard("backup", partial(reads.backup, target.rerun))
        ev.x_committed = reads.guard("recovery record of the interrupted run", partial(reads.exists, COMMITTED_KEY.format(run=target.run)))
        ev.stops = reads.guard("stop calls", lambda: reads.stop_calls(Scene(base, target, dep, ev).since))
        reads.measure(base)
        result = verdict_of(Scene(base, target, dep, ev), reads)
        emit(result)
        return VERDICT_EXIT[result["verdict"]]
    scene = Scene(base, target, dep, gather(reads, names, 1, base))
    reads.measure(base)
    document = check_document(arguments.step, scene, reads)
    emit(document)
    return CHECK_EXIT[document["status"]]


# -- the command line ----------------------------------------------------------------------------------------------------------------------------------------
def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = cli.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="read the baseline, write it once and print the operator's commands; changes nothing else")
    plan.add_argument("--run", required=True, help="the gold run whose task the operator stops")
    plan.add_argument("--rerun-run", required=True, help="the gold run that reruns it")
    plan.add_argument("--silver-run", required=True, help="the silver run both gold runs publish from")
    plan.add_argument("--cluster", required=True, help="the ECS cluster of the job")
    plan.add_argument("--baseline", type=Path, required=True, help="the new baseline file, in an existing folder that Git ignores")
    check_command = commands.add_parser("check", help="read the objects of one step after the operator ran it; changes nothing")
    check_command.add_argument("step", choices=STEPS)
    check_command.add_argument("--baseline", type=Path, required=True)
    verdict = commands.add_parser("verdict", help="read the end state and give pass, fail or unproven; changes nothing")
    verdict.add_argument("--baseline", type=Path, required=True)
    return cli


def polaris_loader(catalog_name: str) -> Loader:
    """Load a table through Polaris with the read-only principal (``lakehouse_reader``), by ``PolarisCatalog.load`` of ``register_aws_catalog``, the project's
    read path. The credentials come from the project's Parameter Store; nothing here creates or resets a principal. Polaris answers on the loopback port
    that ``scripts.lakehouse.catalog`` names."""
    from scripts.infrastructure import secret_store
    from scripts.lakehouse import catalog, principal_credentials, register_aws_catalog

    store = secret_store.open_store(ROOT)
    pair = (store.find(secret_store.POLARIS_READER_CLIENT_ID), store.find(secret_store.POLARIS_READER_CLIENT_SECRET))
    if not pair[0] or not pair[1]:
        raise Refused("the read-only catalog principal has no stored credentials")
    form = {"grant_type": "client_credentials", "client_id": pair[0], "client_secret": pair[1], "scope": "PRINCIPAL_ROLE:ALL"}
    status, body = catalog.request("POST", principal_credentials.OAUTH_ENDPOINT, form=form, decode=partial(decoded, schema=Free(), name="token answer"))
    if status != 200 or not body or "access_token" not in body:
        raise Refused(f"Polaris refused the read-only principal (HTTP {status})")
    access = str(body["access_token"])

    def request(method: str, path: str, *, body: Mapping[str, Any] | None = None, deadline: float) -> tuple[int, object]:
        return catalog.request(method, path, access, dict(body) if body is not None else None, decode=partial(decoded, schema=CATALOG, name="catalog answer"))

    reader = register_aws_catalog.PolarisCatalog(request, catalog_name)

    def load(namespace: str, table: str, budget: Budget) -> Mapping[str, Any]:
        answer = reader.load((namespace, table), deadline=budget.end)
        if answer is None:
            raise LookupError("the catalog does not hold the table")
        return answer

    return load


def raw_marks(
    body: bytes, outer: Rec, members: Mapping[str, Schema], name: str = "AWS answer", parse: Callable[[str, Any], object] | None = None
) -> tuple[Any, list[dict[str, Any]]]:
    """The raw JSON of one answer checked against the verifier's own closed forms (``RAW_ANSWERS``) before botocore parses it, so no member is dropped
    unseen: the outer object must be of its form with each key once (or this raises); each item of a member that holds items is judged on its own, and
    the mark of each item that names a key twice, is not of its form (a member outside the form included) or that ``parse`` (the consumer's own parser of
    one item) refuses says where. Returns the document and the marks."""
    try:
        value = json.loads(body, object_pairs_hook=marked_pairs)
    except RecursionError:
        raise ValueError("the document is nested deeper than the parser reads") from None
    if isinstance(value, Doubled):
        raise SchemaError(f"{name}: a key is named twice")
    check(value, outer, name)
    for key, item in value.items():
        if key not in members and (where := twice_at(item, outer.fields[key], f"{name}.{key}")) is not None:
            raise SchemaError(f"{where}: a key is named twice")
    marks: list[dict[str, Any]] = []
    for member, form in members.items():
        for position, item in enumerate(value.get(member, [])):
            path = f"{name}.{member}[{position}]"
            try:
                if (where := twice_at(item, form, path)) is not None:
                    raise SchemaError(f"{where}: a key is named twice")
                check(item, form, path)
                if parse is not None:
                    parse(member, item)
            except SchemaError as error:
                marks.append({"member": member, "at": position, "why": str(error)})
            except Exception as error:  # the consumer's parser of one item refused it: the item is unread, never the answer
                marks.append({"member": member, "at": position, "why": f"{path}: not of the form botocore parses ({type(error).__name__})"})
    return value, marks


def sdk_items(operation_model: Any) -> Callable[[str, Any], object]:
    """botocore's own parser of one item of an answer: the response parser of the call's protocol with botocore's default timestamp parser (the parser
    that a client without parser settings uses), run on an answer that holds only that item. An item that it refuses would fail the whole answer."""
    parser = parsers.create_parser(operation_model.metadata["protocol"])
    shape = operation_model.output_shape

    def parse(member: str, item: Any) -> object:
        return parser.parse({"body": json.dumps({member: [item]}).encode(), "headers": {}, "status_code": 200}, shape)

    return parse


def strict_answer(response_dict: dict[str, Any], customized_response_dict: dict[str, Any] | None = None, operation_model: Any = None, **_: Any) -> None:
    """Read an ECS or CloudTrail answer's raw JSON before botocore parses it. A successful answer is checked against the verifier's closed form of that
    call (``raw_marks``): botocore keeps only the members of its model, so a member outside the form is found here or nowhere. Each item that is not of
    its form is marked by its position in the answer's ``raw_unparsed`` member and replaced by an empty item that botocore parses (the reader never
    judges a marked item, and records why); an outer object not of its form raises. An error answer must name each key once (botocore then raises it)."""
    body = response_dict.get("body") or b""
    status = response_dict.get("status_code")
    if not (isinstance(status, int) and 200 <= status < 300):
        if body:
            decoded(body, Free(), "AWS answer")
        return
    form = RAW_ANSWERS.get(getattr(operation_model, "name", ""))
    if form is None or customized_response_dict is None:
        raise SchemaError("AWS answer: an answer of a call that the verifier does not read")
    value, marks = raw_marks(body, *form, parse=sdk_items(operation_model))
    customized_response_dict[RAW_UNPARSED] = marks
    if marks:
        for mark in marks:
            value[mark["member"]][mark["at"]] = {} if isinstance(form[1][mark["member"]], Rec) else ""
        response_dict["body"] = json.dumps(value).encode()


def strict_answers(session: Any) -> None:
    """Make every ECS and CloudTrail client of ``session`` read its answers with the tool's strict decoder (botocore's ``before-parse`` event)."""
    for service in ("ecs", "cloudtrail"):
        session.events.register(f"before-parse.{service}", strict_answer)


def live_context(target: Target) -> Context:
    """The ports over the project's own AWS profile, the settings file of the deployment, the read-only catalog principal and the launcher. Nothing here
    writes: the clients are wrapped to serve reads and the one command run reads."""
    import boto3

    from scripts.lakehouse import catalog

    settings = decoded(SETTINGS_FILE.read_text(), Free(), "settings")
    contract = decoded(CONTRACT_FILE.read_text(), Free(), "contract")["publish"]
    deployment = Deployment(
        os.environ.get("AWS_PROFILE", settings["aws_profile"]),
        settings["aws_region"],
        str(settings["data_bucket_name"]),
        str(contract["namespaces"]["real"]),
        sorted(contract["tables"]),
        str(contract["runs_table"]),
        f"{settings['project_name']}_{settings['environment']}_job_",  # the family prefix of the deployment (infra/services/airflow.tf)
    )
    session = boto3.Session(profile_name=deployment.profile, region_name=deployment.region)
    strict_answers(session)

    def launch(arguments: list[str], seconds: float) -> CompletedProcess[str]:
        return run_command(sys.executable, ["-m", "scripts.orchestration.trigger_dag", *arguments], cwd=ROOT, timeout=seconds)

    clock = Clock(time.monotonic, time.time)
    return Context(build_ports(session, polaris_loader(catalog.CATALOG), launch, clock), clock, deployment)


def main(argv: Sequence[str] | None = None, *, build: Callable[[Target], Context] | None = None, ignored: Callable[[Path], bool] | None = None) -> int:
    arguments = parser().parse_args(list(sys.argv[1:] if argv is None else argv))
    try:
        if arguments.command == "plan":
            return run_plan(arguments, build or live_context, ignored or layer_acceptance.ignored)
        return run_read(arguments, build or live_context)
    except Refused as refused:
        emit({"command": arguments.command, "status": "refused", "reason": str(refused)})
        return REFUSED
    except Exception as error:  # the failure path of a whole command: whatever escaped is unproven (a plan is refused), never a crash or a pass
        if arguments.command == "plan":
            emit({"command": "plan", "status": "refused", "reason": f"the plan failed: {describe(error)}"})
            return REFUSED
        emit(unproven_document(arguments.command, f"command: {describe(error)}", "read again"))
        return VERDICT_EXIT["unproven"]


if __name__ == "__main__":
    with contextlib.suppress(BrokenPipeError):
        sys.exit(main())
