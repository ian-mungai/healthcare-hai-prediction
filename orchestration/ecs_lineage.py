"""Lineage of a job that the direct ECS launch library ran: OpenLineage datasets and facets rebuilt from declared lineage and durable S3 evidence.

The launch operator (``orchestration/ecs_launch_operator.py``) returns the facets of ``LineageSource.facets`` to Airflow's OpenLineage provider, which sends
them over HTTP to OpenMetadata's lineage route with the lineage bot credential and a 5 second limit. Nothing is spooled. A layer job also sends its own
per-table events from inside its pin and upload phases (``orchestration/job_lineage.py``, owner decision Nov 16 2026): the same events as the evidence
step's, built by the same code with the same identity (``invocation_text``), so a table's event sent from both places is one event and one edge.
A missed event is rebuilt by ``replay`` from the same evidence by the same builder, so a replay gives the same bytes every time:

    python -m orchestration.ecs_lineage replay --bucket <bucket> --job gold --run-id <run> --attempt 1 --template gold_build \
        --dag-id gold_transform_dag --task-id gold_build --dag-run-id <Airflow run ID> [--send http://127.0.0.1:8585 --credential-file <path>]

Where the parts come from:

- The datasets of a silver run are declared by the run manifest of its own staged code (``declared_from_manifest``, ``orchestration/run_manifest.py``): its
  pin tables, which are the bronze tables silver pins (the dbt sources it declares that the bronze table map lists, and the loader tables of its pin
  policy), and its silver publish contract. Nothing on a silver path reads a declaration file of a checkout (``scripts/quality/manifest_reads.py`` fails
  when one does). The other jobs' declarations (bronze, gold, features and the model sets) are read from the files of the code in use by
  ``orchestration/local_declarations.py``, which this module imports only for them (``declared_lineage``): only the jobs of
  ``config/orchestration/ecs_broker_jobs.json`` that read or write tables have one, and the training and drift jobs are a recorded limit (below). A dataset
  is named for the Glue mirror table that OpenMetadata's Glue connector creates (``dataset``): namespace ``iceberg://<service>`` (the tables are Iceberg
  tables, and the snapshot record schemas allow that form) and name ``<OpenMetadata database>.<Glue database>.<table>``, from
  ``config/metadata/ingestion/glue.json`` and ``config/lakehouse/athena_mirror.json``. The names come from those files, never from the live mirror, so they
  are the same while the mirror's ``enabled`` is false; OpenMetadata resolves them once the mirror is on and ingested (it creates no unresolved entity).
  Bronze is a mirror layer like the others (``bronze``), so a bronze table is named the same way and resolves once the mirror holds it.
- A succeeded silver run is judged by the manifest in its own staged code archive, never by a checkout (``run_declared``): the job's ``layer_run.json``
  names the code run that staged the archive, and the archive (``lakehouse/run_stage/<code run>/inputs/code.tar.gz``) must hash to the code digest that the
  launch claim bound, which covers the manifest. The manifest's revision must be the archive's own commit ID, which the record must repeat. One bounded
  reader reads the archive (``orchestration/archive_reader.py``: compressed and decompressed bytes counted below the tar parser, a deadline on each blocking
  read, the response closed on every exit), once per attempt. An archive without a manifest is refused with the drain instruction. A run that did not
  succeed has no datasets: it reads no evidence object and no archive, and its launch records' times stand.
- The launch identity, the times, the outcome and the input run bound at launch come from the launch records (``orchestration/ecs_launch.py``). The records
  write times as ``+00:00``, which OpenMetadata 2.0.7 refuses with a 400, so every event carries its eventTime in the UTC Z form with no fraction or
  exactly three digits, as milliseconds (``utc_time``).
- The versions come from the job's evidence under ``lakehouse/layer_runs/<layer>/<run>/``: the pin file (the input snapshots) and the output record.
  The input snapshot record is checked by ``snapshots.validate_input_record``: it names exactly the declared inputs, and its pins equal the frozen pins.
  For gold and features the frozen pins are the snapshot set that the input run bound at launch published; the pin must also name that run. Silver pins
  bronze inside the job, so its frozen pins are the pin file that the run's one claim (``state/pinned.json``) covers. The output record is checked by
  ``snapshots.validate_snapshot_record``. Any record that breaks a rule is refused with its key; an unreadable object is never read as missing, except
  the one optional read: a job's output record that the role is denied (AccessDenied) gives the declared outputs without versions and the state ``unreadable``.
- A layer job's datasets travel in one event per published table, never in the task's own event. OpenMetadata pairs every input of an event with every
  output of the same event, so one event with the layer's 137 inputs and 71 outputs would claim 9,727 edges. The run's record
  ``metadata/dbt/<layer>/<run>/table_inputs.json`` (written beside its dbt copy by the job's upload phase from the manifest's dependencies) gives each table
  the tables its own model reads (``layer_table_events``), and the versions come from the evidence above. The task's own event and the facets the provider
  gets carry the run facet and its state only. The evidence step sends the table events like the bronze ones (below), and the replay adds them.
- A bronze load and a silver or gold publish also rebuild the data dictionary of each table they loaded or published, and each records what it rebuilt:
  under ``dictionary`` in the bronze run record (``scripts/lakehouse/bronze_run.py``) and in ``publish/dictionary.json`` of a layer run's evidence
  (``scripts/lakehouse/gold_publish.py``). Each dictionary in a record is one table event of the run (for silver and gold, after the layer's own): the table it
  describes in, with the glossary table where the dictionary uses it, and ``<layer>_dictionary.<table>`` out, at the recorded snapshots
  (``dictionary_events``; owner decisions Dec 16 2026). A bronze run's dictionary events carry the two times of its record. A dictionary whose rebuild failed
  has no entry and gets no event. A record that is missing, unreadable or refused costs no other event.
- A record also draws its events again on their own, without the launch records (``dictionary_replay``): on a fresh catalog the events of the run arrive before
  the Glue ingestion has catalogued the dictionaries, the receiver answers them with HTTP 200 and draws nothing, so the metadata job checks that the record
  proves its rebuild, replays them after that ingestion and reads the edges back (``scripts/infrastructure/openmetadata_dictionary_edges.py``). The metadata
  job gives the declaration the record is judged by: a silver run's is the run manifest of its own staged code, bound by the code digest of its launch claim
  (``manifest_declared``); bronze and gold are declared by files.
- The bronze job sends no event for its own tables. Their only inputs are the raw S3 files its run record lists, and OpenMetadata 2.0.7 resolves an S3
  dataset only to a container entity that an S3 storage connector made, which this project does not run; the receiver would discard every such event (a dataset
  it cannot resolve is skipped, and an event with no resolvable input writes nothing). The bronze task's own event names no dataset either, and the bronze to
  silver edge comes from the silver job's table events. The raw files of each bronze table are written onto the table by the metadata job (owner decision
  "Raw-file lineage route", Nov 13 2026).

Recorded limits:

- The training and drift jobs declare no datasets: their DAGs run a task per step with no lineage hooks, so no live event of theirs carries datasets.
- The provider's listener asks the operator of the Airflow task for lineage. A job DAG's registered task runs the launch operator inside it, so the task
  forwards the two hooks to that operator (``dag_runtime.JobLineage``). The features and training DAGs still run a ``@task`` callable per step with no hooks,
  so their live events carry no job datasets.
- A table event that is not sent in time or at all (a stalled or refused receiver, a credential the HTTP client refuses, the deadline) is logged, without the
  credential, and never fails the evidence step or the task; ``replay`` rebuilds it. The table events name the job task and the launch attempt of the claim.
- Gold, features, bronze and the model sets declare the files of the code in use (``local_declarations``), so a run of an earlier revision that published
  other tables is refused by a later one.
- Silver's frozen pins are its own pin file under the run's one claim, not a value known at launch: a weaker check than gold and features get.
- A run that did not succeed never reads the times record: its launch records' times stand (a silver attempt that failed before it pinned wrote none, and its
  absent key answers AccessDenied in production).
- The job's times record (``TIMES_FILE``, see ``job_times``) is absent only when the key is not found. In production a missing key answers AccessDenied too (the
  launch role cannot list the bucket), and that answer, like any other error of the read, propagates: such a run (one of an earlier code revision, say) gets no
  Airflow-side table events, with a warning in the step's log and a refusal from ``replay``, and never events with other times than the job's.
- A replayed event has its own stable run ID (``run_uuid``), not the run ID the provider gave the live event. OpenMetadata keys lineage edges on the
  datasets, so a replay adds the same edges.

This module imports nothing from Airflow or from ``scripts``, so it runs in the Airflow image and offline.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.parse
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import cache, partial
from pathlib import Path
from typing import Any

from orchestration import archive_reader, run_manifest
from orchestration.ecs_adapter import body_bytes, error_code, mapping, refusal_code
from orchestration.ecs_launch import LaunchError, LaunchStore, S3LaunchStore, launch_record_prefix
from orchestration.interface import glue_name
from orchestration.snapshots import SnapshotError, validate_input_record, validate_snapshot_record
from orchestration.training_contract import RUN_ID as RUN_ID_PATTERN
from orchestration.training_contract import STORED_RUN as STORED_RUN_PATTERN

ROOT = Path(__file__).resolve().parents[1]
ROUTE = "/api/v1/openlineage/lineage"
DELIVERY_SECONDS = 5.0
TABLE_EVENTS_SECONDS = 300.0  # one deadline for all the per-table events of one bronze or layer run, sized at 0.22 s an event
TRANSPORT_TYPE, TRANSPORT_URL, TRANSPORT_KEY = "OPENLINEAGE__TRANSPORT__TYPE", "OPENLINEAGE__TRANSPORT__URL", "OPENLINEAGE__TRANSPORT__AUTH__API_KEY"
# the client's HTTP type and the project's (infra/services/airflow.tf sets the second)
HTTP_TRANSPORT_TYPES = ("http", "hai_lineage.http_transport.UtcHttpTransport")
JOB_NAMESPACE = "hai-prediction-aws"  # the provider's namespace (AIRFLOW__OPENLINEAGE__NAMESPACE in infra/services/airflow.tf)
PRODUCER = "https://github.com/ian-mungai/healthcare-hai-prediction"
EVENT_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
PARENT_SCHEMA = "https://openlineage.io/spec/facets/1-1-0/ParentRunFacet.json#/$defs/ParentRunFacet"
VERSION_SCHEMA = "https://openlineage.io/spec/facets/1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet"
FACET_FILE = Path("data_contracts/orchestration/launch_lineage_facet.schema.json")
FACET_SCHEMA = f"{PRODUCER}/blob/main/{FACET_FILE.as_posix()}"
SPEC_FOLDER = Path("data_contracts/openlineage")
SPEC_FILES = {  # copies of https://openlineage.io/spec/... taken on Nov 5 2026; a changed copy is refused
    "DatasetVersionDatasetFacet-1-0-0.json": "de983b6eef3b095d25599b2a5a39627b3181425a9fdf665ae59547e0eeb323ce",
    "OpenLineage-1-0-2.json": "262bda97312d2271f40b0ddd30c01251239c9b8292603039960f307b1a4d94fd",
    "OpenLineage-2-0-2.json": "69f68bee00b9beac88a87059c0102410e7bb05f3f43c46d02a0409831eceb0d2",
}
JOBS_FILE = Path("config/orchestration/ecs_broker_jobs.json")
HOST_FILE = Path("config/orchestration/host_jobs.json")
FEATURE_SCHEMA_FILE = Path("data_contracts/features/feature_schema.json")
GLUE_FILE = Path("config/metadata/ingestion/glue.json")
MIRROR_FILE = Path("config/lakehouse/athena_mirror.json")
BRONZE_NAMESPACE = "bronze"  # the lakehouse namespace of the bronze tables, which have no Glue database
EVIDENCE_PREFIX = "lakehouse/layer_runs"
STAGE_KEY = "lakehouse/run_stage/{run}/inputs/code.tar.gz"
INPUTS_KEY = "metadata/dbt/{layer}/{run}/table_inputs.json"  # written by the layer job's upload phase beside its dbt copy (scripts/lakehouse/layer_run.py)
INPUTS_KEYS = {"schema", "layer", "run_id", "tables"}
DICTIONARY_LAYERS = ("bronze", "silver", "gold")  # the jobs that rebuild data dictionaries
DICTIONARY_RECORD = "publish/dictionary.json"  # in a layer run's evidence: what its publish rebuilt
BRONZE_DICTIONARY_RECORD = "lakehouse/bronze_runs/{run}/check.json"  # the bronze run record, which holds what the run's load rebuilt under ``dictionary``
DICTIONARY_LINEAGE_KEYS = {"glossary_snapshot", "tables"}
DICTIONARY_EDGE_KEYS = {"describes", "snapshot", "glossary"}
GLOSSARY_TABLE = "glossary"  # in each dictionary namespace: the short forms the dictionaries explain
SNAPSHOT_ID = re.compile(r"[1-9][0-9]{0,18}")
MODE = "real"
EVIDENCE_BYTES = 2 * 1024**2
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,127}")
PLAIN_NAME = re.compile(r"[A-Za-z0-9_.:/+-]{1,256}")  # a name, a time or an object key
RUN_ID = re.compile(RUN_ID_PATTERN)
STORED_RUN = re.compile(STORED_RUN_PATTERN)  # the input run that a stored pin names, the stamp form of before the run ID redesign too
BRONZE_JOB = "bronze"  # the one job whose lineage comes from its run record (raw_lineage.bronze_run_events)
PIN_TEMPLATES = ("pin_silver", "pin_gold")  # the only templates whose invocation names an input run (submission_request.schema.json)
TERMINAL = {"succeeded": "COMPLETE", "cancelled": "ABORT"}  # every other outcome is FAIL
JOB_TASK = "job"  # the task of a one-job chain that launches (``dag_runtime.CHAIN_TASKS``); its identity is what the table events of a job name
INVOCATION_FIELDS = ("template", "dag_id", "task_id", "dag_run_id", "attempt")
TIMES_FILE = (
    "lineage_times.json"  # beside the other run records: the run's two lineage times, written by the job (scripts/lakehouse/layer_run.py) when it sends lineage
)
TIMES_KEYS = frozenset({"schema", "run_id", "started_at", "completed_at"})


class LineageRefused(ValueError):
    """Evidence or declared lineage breaks a rule. The message names the object and the rule."""


class EvidenceUnavailable(RuntimeError):
    """An evidence object or launch record cannot be read. It is never read as missing."""


class EvidenceDenied(EvidenceUnavailable):
    """The role may not read an evidence object (S3 answers AccessDenied, which is also what an absent key answers when the role cannot list). Only the one
    optional record, a succeeded job's output record, reads it as unreadable; every other read refuses."""


class DeliveryFailed(RuntimeError):
    """The receiver did not accept an event within the limit. The message never holds the credential."""


@dataclass(frozen=True)
class Layer:
    """Where a layer job keeps its evidence: the pin file, the schema of its inputs and outputs, the output record, and the record of the input run."""

    pin: str
    input_schema: str
    output: str
    output_schema: str
    frozen: tuple[str, str] | None  # (layer, output record) of the input run, or None when the input is pinned inside the job (silver pins bronze)


LAYERS = {
    "silver": Layer("pins.json", "bronze", "silver_snapshot.json", "silver", None),
    "gold": Layer("silver_pins.json", "silver", "publish/commit.json", "gold", ("silver", "silver_snapshot.json")),
    "features": Layer("gold_pins.json", "gold", "features_snapshot.json", "features", ("gold", "publish/commit.json")),
}


# A model set's features run pins the domain matrices of a base run (the base pins file, with the digest of the base run's ledger row) and publishes its table
MODEL_LAYER = Layer("base_pins.json", "features", "features_snapshot.json", "features", ("features", "features_snapshot.json"))


@dataclass(frozen=True)
class Checks:
    """The record rules ``job_lineage`` applies: the validators of an input record and of an output record, and whether the pins are compared with what the
    input run published. The Airflow side checks everything against the closed schemas and the launch records. A layer job (``orchestration/job_lineage.py``)
    has no ``jsonschema`` in its image and has already compared its pins with the input run's record in its pin phase (``scripts/lakehouse/layer_run.py``
    ``check_input_versions``), so it runs every rule but the closed schema and does not read the input run's evidence again."""

    inputs: Callable[..., dict[str, Any]] = validate_input_record
    outputs: Callable[..., dict[str, Any]] = validate_snapshot_record
    frozen: bool = True


SCHEMA_CHECKS = Checks()

TABLE_EVENT_JOBS = tuple(LAYERS)  # the jobs whose datasets travel in one event per table, never in the task's own event
EVENT_JOBS = (*TABLE_EVENT_JOBS, BRONZE_JOB)  # the jobs that send per-table events: the layer jobs, and bronze for the dictionaries its load rebuilt


def canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


@dataclass(frozen=True)
class Connector:
    """What the Glue connector creates: its service, its OpenMetadata database and the Glue database of each mirrored lakehouse namespace."""

    service: str
    database: str
    schemas: Mapping[str, str]


@cache
def connector() -> Connector:
    """The service and database names of the Glue connector and the Glue database of each layer, so the datasets name the tables the connector creates."""
    source = json.loads((ROOT / GLUE_FILE).read_text())["source"]
    layers = json.loads((ROOT / MIRROR_FILE).read_text())["layers"]
    schemas = {str(spec["namespace"]): glue_name(str(spec["database"])) for spec in layers.values()}
    return Connector(str(source["serviceName"]), str(source["serviceConnection"]["config"]["databaseName"]), schemas)


def dataset(schema: str, table: str) -> dict[str, str]:
    """The OpenLineage dataset of a lakehouse table: namespace ``iceberg://<service>`` and name ``<database>.<Glue database>.<table>``. A table is in the Glue
    database of its layer in ``config/lakehouse/athena_mirror.json``, bronze included, by the name that this set gives it (``glue_name``)."""
    if not IDENTIFIER.fullmatch(schema) or not IDENTIFIER.fullmatch(table):
        raise LineageRefused(f"{plain(schema)}.{plain(table)} is not a plain catalog identifier")
    found = connector()
    glue_database = found.schemas.get(schema)
    if glue_database is None:
        raise LineageRefused(f"{schema} is not a lakehouse namespace of the Glue mirror")
    return {"namespace": f"iceberg://{found.service}", "name": f"{found.database}.{glue_database}.{table}"}


def connector_fqn(item: Mapping[str, str]) -> str:
    """The FQN of the table the Glue connector creates for a dataset. A dataset it would name differently or not create at all is refused."""
    found = connector()
    parts = str(item.get("name", "")).split(".")
    mirrored = {database: schema for schema, database in found.schemas.items()}
    if item.get("namespace") != f"iceberg://{found.service}" or len(parts) != 3 or parts[0] != found.database or parts[1] not in mirrored:
        raise LineageRefused(f"{item.get('namespace')} {item.get('name')} is not a table the {found.service} connector creates")
    if dataset(mirrored[parts[1]], parts[2]) != dict(item):
        raise LineageRefused(f"{item.get('namespace')} {item.get('name')} is not named as the {found.service} connector names it")
    return f"{found.service}.{item['name']}"


def lineage_layer(job: str, *, root: Path = ROOT) -> str:
    """The job whose lineage a launch family carries: a model set's family (``features_m1``) is a host family that is like the features job and has the
    features layer's lineage, so its launch records stay under its own family and its datasets are the layer's. Any other family is its own layer."""
    like = json.loads((root / HOST_FILE).read_text())["jobs"].get(job, {}).get("like")
    return str(like) if like else job


def model_set_of(job: str, *, root: Path = ROOT) -> str | None:
    """The model set (``m1`` to ``m6``) whose host family ``job`` is, or None for any other family."""
    layer = lineage_layer(job, root=root)
    return job.removeprefix(f"{layer}_") if layer != job and layer == "features" else None


def declared_lineage(job: str, *, root: Path = ROOT) -> dict[str, list[dict[str, str]]]:
    """The declared lineage of a bronze, gold, features or model set job, from the files of ``root`` (``orchestration/local_declarations.py``, imported here so
    that nothing on a silver path names a declaration file). A silver run is declared by its manifest only (``declared_from_manifest``)."""
    from orchestration import local_declarations

    return local_declarations.declared_lineage(job, root=root)


def declared_from_manifest(job: str, manifest: run_manifest.RunManifest) -> dict[str, list[dict[str, str]]]:
    """The tables a silver, gold or features run reads and writes, from the run manifest alone: silver reads the pin tables of the manifest and writes its
    silver publish contract, gold reads the silver contract and writes its own, features read the gold contract and write theirs."""
    if job == "silver":
        return {
            "inputs": [dataset(BRONZE_NAMESPACE, table) for table in manifest.pin_tables],
            "outputs": [dataset("silver", table) for table in manifest.publish_contracts["silver"]],
        }
    if job in ("gold", "features"):
        below = "silver" if job == "gold" else "gold"
        return {
            "inputs": [dataset(below, table) for table in manifest.publish_contracts[below]],
            "outputs": [dataset(job, table) for table in manifest.publish_contracts[job]],
        }
    raise LineageRefused(f"{job} has no declaration in a run manifest")


EMPTY: dict[str, list[dict[str, str]]] = {"inputs": [], "outputs": []}


def unread(key: str, error: Exception) -> EvidenceUnavailable:
    """The lineage error of a failed read of an object that is not missing: a denial, or any other failure by its code or its type."""
    code = error_code(error)
    return (EvidenceDenied if code == "AccessDenied" else EvidenceUnavailable)(f"{key}: {code}")


def stage_error(key: str, error: Exception) -> Exception:
    """The lineage error of a failed read of a staged object: a missing key is a refusal, a denial or any other failure an unavailable object."""
    if refusal_code(error) == "NoSuchKey":
        return LineageRefused(f"{key}: missing, so the staged code of the run is not known")
    return unread(key, error)


def staged_manifest(evidence: S3Evidence, code_run: str, digest: str) -> run_manifest.RunManifest:
    """The run manifest of the staged code archive of ``code_run``, which must hash to ``digest`` (the code digest the launch claim bound). The one bounded
    reader (``archive_reader``) reads it and closes the response on every exit; an archive without a manifest is refused with the drain instruction."""
    key = STAGE_KEY.format(run=code_run)
    try:
        body = mapping(evidence.client.get_object(Bucket=evidence.bucket, Key=key)).get("Body")
        found = archive_reader.read_archive(body, {run_manifest.MANIFEST_NAME}, digest=digest)
    except archive_reader.ArchiveRefused as error:
        raise LineageRefused(f"{key}: {error}") from None
    except Exception as error:  # the archive is read from the open response, so a read of it fails with whatever the client raises
        raise stage_error(key, error) from None
    try:
        return run_manifest.of_archive(found.commit, found.files.get(run_manifest.MANIFEST_NAME), key)
    except run_manifest.ManifestError as error:
        raise LineageRefused(f"{key}: {error}") from None


def run_declared(job: str, evidence: S3Evidence, facts: LaunchFacts) -> dict[str, list[dict[str, str]]]:
    """The declaration of a silver run for the run that ``facts`` describes: the run manifest of its own staged code archive, which must hash to the code digest
    of the launch claim, never a checkout. The identity record (the job's ``layer_run.json``) of a succeeded run names the run, the silver layer, the real mode,
    the code run that staged the archive, the claim's digest and the revision the manifest names, or it is refused. A run that did not succeed pinned and
    published nothing the lineage checks: it has no datasets, reads no evidence object and no archive (its launch records' times stand)."""
    if lineage_layer(job) != "silver":
        raise LineageRefused(f"{job} is not judged by a run manifest")
    if facts.outcome != "succeeded":
        return EMPTY
    return manifest_declared(evidence, facts.run_id, facts.code_digest)


def manifest_declared(evidence: S3Evidence, run_id: str, code_digest: str) -> dict[str, list[dict[str, str]]]:
    """The declaration of the succeeded silver run ``run_id``: the run manifest of its own staged code archive, which must hash to ``code_digest`` (the code
    digest of its launch claim), never a checkout. ``run_declared`` judges the run's lineage by it, and the metadata job the dictionaries the run rebuilt and
    the inputs it recorded (``scripts/infrastructure/openmetadata_lineage_check.py`` ``declaration``), so all give the same refusals. The identity record (the
    job's ``layer_run.json``) names the run, the silver layer, the real mode, the code run that staged the archive, the claim's digest and the revision the
    manifest names, or it is refused."""
    key = f"{EVIDENCE_PREFIX}/silver/{run_id}/layer_run.json"
    record = evidence.read(key)
    if not isinstance(record, dict):
        raise LineageRefused(f"{key}: missing or not an object, so the staged code of the run is not known")
    if (record.get("run_id"), record.get("layer"), record.get("mode")) != (run_id, "silver", MODE):
        raise LineageRefused(f"{key}: does not name run {run_id}, the silver layer and the {MODE} mode, so it does not say which code this run ran")
    revision, staged, code_run = record.get("git_revision"), record.get("code_sha256"), record.get("code_run")
    if not (
        isinstance(revision, str)
        and run_manifest.REVISION.fullmatch(revision)
        and isinstance(staged, str)
        and DIGEST.fullmatch(staged)
        and staged == code_digest
        and isinstance(code_run, str)
        and STORED_RUN.fullmatch(code_run)
    ):
        raise LineageRefused(f"{key}: does not name the code run, a Git revision and the digest of the staged code that the launch bound")
    manifest = staged_manifest(evidence, code_run, code_digest)
    if manifest.git_revision != revision:
        raise LineageRefused(f"{key}: names revision {revision}, but the staged code that the launch bound is revision {manifest.git_revision}")
    return declared_from_manifest("silver", manifest)


def step_invocation(request: Mapping[str, Any]) -> dict[str, Any]:
    """The invocation a snapshot record is bound to: the step's submission request. The input run stays only on a pin template, as its schema says."""
    body = dict(request)
    if body.get("template") not in PIN_TEMPLATES:
        body.pop("input_run_id", None)
    return body


def invocation_text(request: Mapping[str, Any], deadline: int) -> str:
    """The lineage identity that the launch gives a job's phases (``LINEAGE_INVOCATION``): the five fields of the launching step's request that name its
    events, with the task of the one-job chain (``JOB_TASK``, the task the evidence step's per-table events name), the input run bound at launch and
    ``deadline``, the absolute time (epoch seconds) before which the job must end. The job rebuilds from the identity the same run IDs, job names and run
    facet that the evidence step builds, so an event sent from the job and one sent from Airflow for the same table are the same event, and it keeps its
    lineage delivery inside the deadline. ``deadline`` is the launch's own limit counted from the time the launch request is built, which is never later
    than the time the launcher counts it from (the task start it records after RunTask), so it never lets a send run past the launcher's deadline."""
    body = {name: request[name] for name in INVOCATION_FIELDS} | {"task_id": JOB_TASK, "input_run": request.get("input_run_id") or "latest"}
    return canonical(body | {"deadline_epoch": int(deadline)})


def job_times(evidence: S3Evidence, layer: str, run_id: str, *, complete: bool) -> tuple[str, str | None] | None:
    """The times that a layer job wrote for its run (``TIMES_FILE``): the task start and the time its upload began. Both senders of the run's per-table events
    use them, so one run's events have one set of times. Only a record that is not found is absent (None: the launch records' times then stand). Every other
    outcome of the read propagates, a denial included, because an event built from the launch times where the job sent the record's would make every table
    event of the run differ: the job's own send skips and says why, the Airflow step logs it and goes on, and the replay command fails with the reason.
    In production a missing key also answers AccessDenied (the launch role cannot list the bucket), so such a run has no Airflow-side table events, visibly.
    ``complete`` says the caller needs the upload time too (the table events of a succeeded job): a record without it is refused. A record that breaks a rule
    is refused with its key."""
    key = f"{EVIDENCE_PREFIX}/{layer}/{run_id}/{TIMES_FILE}"
    record = evidence.read(key)
    if record is None:
        return None
    if not isinstance(record, dict) or not {"schema", "run_id", "started_at"} <= set(record) <= TIMES_KEYS or record["schema"] != 1:
        raise LineageRefused(f"{key}: does not have the keys schema, run_id and started_at, and completed_at when the upload began")
    if record["run_id"] != run_id:
        raise LineageRefused(f"{key}: belongs to another run ({plain(record['run_id'])})")
    started = timestamp_text(record["started_at"], f"{key} started_at")
    if "completed_at" not in record:
        if complete:
            raise LineageRefused(f"{key}: has no upload time, so the table events of a succeeded job have no second time")
        return started, None
    return started, timestamp_text(record["completed_at"], f"{key} completed_at")


def timestamp_text(value: Any, where: str) -> str:
    """A bounded ISO 8601 UTC time as given; anything else is refused."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) and len(value) <= 40 else None
    except ValueError:
        parsed = None
    offset = None if parsed is None else parsed.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        raise LineageRefused(f"{where}: {plain(value)} is not a UTC time")
    return str(value)


def utc_time(value: str) -> str:
    """An ISO 8601 time in UTC with a trailing Z and no fraction (when it has no whole millisecond) or exactly three fraction digits (milliseconds, cut
    and not rounded). OpenMetadata 2.0.7 refuses a numeric offset such as ``+00:00`` (the launch records write that form) and reads the digits after the
    point as whole milliseconds (JsonUtils.java, ``SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")``), so ``.123456`` is stored as 123456 ms, two
    minutes late, and ``.1`` as 1 ms; three digits are the only count it stores as written. Anything that is not an ISO 8601 date-time is returned as
    given. A case compares this with ``services/lineage/http_transport.py`` ``utc_time``, which does the same for the scheduler's events and cannot be
    imported here (it needs the client)."""
    if "t" not in value.lower():
        return value
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return value
    try:
        moment = (moment if moment.tzinfo else moment.replace(tzinfo=UTC)).astimezone(UTC)
    except OverflowError:
        return value
    millis = moment.microsecond // 1000
    fraction = f".{millis:03d}" if millis else ""
    return moment.isoformat(timespec="seconds").removesuffix("+00:00") + fraction + "Z"


def plain(value: Any) -> str:
    """A value of a record as a diagnostic may show it: a short plain name, or a fixed text for anything else, so no record can write a line of its own."""
    return value if isinstance(value, str) and PLAIN_NAME.fullmatch(value) else "<not a plain name>"


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise LineageRefused(f"duplicate key {plain(key)}")
        result[key] = value
    return result


def whole_body(key: str, body: bytes) -> bytes:
    """The body of an object of at most ``EVIDENCE_BYTES`` bytes. A larger one is refused with its key and never cut."""
    if len(body) > EVIDENCE_BYTES:
        raise LineageRefused(f"{key}: larger than {EVIDENCE_BYTES} bytes")
    return body


def parse_record(key: str, body: bytes) -> Any:
    """An evidence record of at most ``EVIDENCE_BYTES`` bytes as JSON with no duplicate key; anything else is refused with its key."""
    whole_body(key, body)
    try:
        record = json.loads(body, object_pairs_hook=unique_object)
    except LineageRefused as error:
        raise LineageRefused(f"{key}: {error}") from None
    except (ValueError, RecursionError):
        raise LineageRefused(f"{key}: is not JSON") from None
    if record is None:  # None stands for a missing object
        raise LineageRefused(f"{key}: holds no record")
    return record


class S3Evidence:
    """Bounded reads of evidence objects of the project bucket. A missing object is None; any other failure raises ``EvidenceUnavailable``."""

    def __init__(self, client: Any, bucket: str) -> None:
        self.client = client
        self.bucket = bucket

    def stored(self, key: str) -> bytes | None:
        """The bytes of a whole object of at most ``EVIDENCE_BYTES`` bytes, whose body is closed on every exit."""
        try:
            reply = self.client.get_object(Bucket=self.bucket, Key=key)
            try:
                body = body_bytes(reply, EVIDENCE_BYTES + 1)
            finally:
                with contextlib.suppress(Exception):
                    reply["Body"].close()
        except Exception as error:
            if refusal_code(error) == "NoSuchKey":
                return None
            raise unread(key, error) from None
        return whole_body(key, body)

    def read(self, key: str) -> Any:
        body = self.stored(key)
        return None if body is None else parse_record(key, body)


@dataclass(frozen=True)
class LaunchFacts:
    """What the launch records say of one attempt: its times, its outcome and the input run bound at launch."""

    run_id: str
    job: str
    attempt: int
    started_at: str
    ended_at: str
    outcome: str
    input_run: str
    model: str = ""  # the model set of a model set family's launch, else empty
    code_digest: str = ""  # the digest of the staged code that the launch was bound to


def launch_facts(store: LaunchStore, run_id: str, job: str, attempt: int) -> LaunchFacts:
    """Read the claim and the records of the attempt and of the claim's owning attempt. A retry that adopted an earlier launch takes that launch's times
    and outcome, and keeps its own attempt as its identity. An attempt whose launch has no end record has no lineage yet."""
    try:
        claim = store.run_record(run_id, job, "claim")
        owner = int(claim["attempt"]) if claim is not None else attempt
        attempts = sorted({attempt, owner})
        records = store.records(run_id, job, attempts)
    except LaunchError as error:
        raise EvidenceUnavailable(f"launch records of {run_id}:{job}:{attempt}: {error}") from None
    by_attempt = {(record["attempt"], record["event"]): record for record in records}
    end = by_attempt.get((owner, "end")) or by_attempt.get((attempt, "end"))
    if claim is None or end is None:
        raise LineageRefused(f"{run_id}:{job}:{attempt} has no {'claim' if claim is None else 'end record'}: there is nothing to rebuild yet")
    intent = by_attempt.get((owner, "intent")) or by_attempt.get((attempt, "intent")) or claim
    return LaunchFacts(
        run_id,
        lineage_layer(job),
        attempt,
        intent["at"],
        end["at"],
        end["outcome"],
        str(claim["bound"].get("input_run", "latest")),
        model_set_of(job) or "",
        str(claim["bound"].get("code_digest", "")),
    )


@dataclass(frozen=True)
class JobLineage:
    """The datasets of one attempt with their version facets, and the run facet ``haiLaunch``."""

    inputs: list[dict[str, Any]]
    outputs: list[dict[str, Any]]
    launch: dict[str, Any] = field(default_factory=dict)


def version_facet(identity: Mapping[str, str]) -> dict[str, Any]:
    return {"version": {"_producer": PRODUCER, "_schemaURL": VERSION_SCHEMA, "datasetVersion": identity["id"]}}


def snapshot_items(schema: str, snapshots: Any, where: str) -> list[dict[str, Any]]:
    if not isinstance(snapshots, dict):
        raise LineageRefused(f"{where}: the snapshot set is not an object")
    items = []
    for table, snapshot in snapshots.items():
        if not IDENTIFIER.fullmatch(str(table)):
            raise LineageRefused(f"{where}: table {plain(table)} is not a plain catalog identifier")
        items.append({**dataset(schema, table), "snapshot": {"kind": "iceberg_snapshot", "id": str(snapshot)}})
    return sorted(items, key=lambda item: (item["namespace"], item["name"]))


def require_record(record: Any, where: str, run_id: str, schema: str | None, keys: set[str], optional: frozenset[str] = frozenset()) -> dict[str, Any]:
    """A layer record of this run in real mode, of the given namespace, with exactly the given keys and any of the optional ones."""
    if record is None:
        raise LineageRefused(f"{where}: missing from the evidence of a succeeded job")
    if not isinstance(record, dict) or not keys <= set(record) <= keys | optional:
        raise LineageRefused(f"{where}: does not have exactly the keys {sorted(keys)}")
    if record["run_id"] != run_id:
        raise LineageRefused(f"{where}: belongs to another run ({plain(record['run_id'])})")
    if "mode" in keys and record["mode"] != MODE:
        raise LineageRefused(f"{where}: is not a real mode record ({plain(record['mode'])})")
    if schema is not None and "namespace" in keys and record["namespace"] != schema:
        raise LineageRefused(f"{where}: names namespace {plain(record['namespace'])}, not {schema}")
    return record


SNAPSHOT_KEYS = {"schema", "run_id", "mode", "namespace", "snapshot_set"}
PIN_KEYS = SNAPSHOT_KEYS | {"source_run_id"}
COMMIT_KEYS = {"schema", "run_id", "backup_sha256", "snapshot_set", "state"}
SET_KEYS = frozenset({"feature_set", "base_run"})  # a features run's record names its feature set, and a model set's names the base run it read
MODEL_PIN_KEYS = PIN_KEYS | {"base_row_sha256"}
DIGEST = re.compile(r"[0-9a-f]{64}")
ROW_FIELDS = (
    "run_id",
    "committed_at",
    "snapshot_set",
    "base_run",
)  # what the model set publish reads of a base run's publish_runs row (feature_sets.ROW_FIELDS)
APPLY_RECORD = "feast_apply.json"  # the base run's own record of the publication it committed, uploaded by its Feast phase


def output_set(
    evidence: S3Evidence, layer_name: str, run_id: str, *, required: bool, expect: Mapping[str, str] | None = None
) -> tuple[list[dict[str, Any]] | None, str]:
    """The published snapshots of a layer run from its output record, or None when it is absent and not required. ``expect`` names fields of the record
    that must have the given values (a model set's record names its set and the base run it read)."""
    layer = LAYERS[layer_name]
    key = f"{EVIDENCE_PREFIX}/{layer_name}/{run_id}/{layer.output}"
    record = evidence.read(key)
    if record is None and not required:
        return None, key
    if layer.output.endswith("commit.json"):
        record = require_record(record, key, run_id, None, COMMIT_KEYS)
        if record["state"] != "committed":
            raise LineageRefused(f"{key}: the publish is not committed ({plain(record['state'])})")
    else:
        record = require_record(record, key, run_id, layer.output_schema, SNAPSHOT_KEYS, SET_KEYS if layer_name == "features" else frozenset())
        for field, value in (expect or {}).items():
            if record.get(field) != value:
                raise LineageRefused(f"{key}: names {field} {plain(record.get(field))}, not {value}")
    return snapshot_items(layer.output_schema, record["snapshot_set"], key), key


def base_row_digest(row: Mapping[str, Any]) -> str:
    """The SHA-256 of a base run's ``publish_runs`` row in the writer's canonical form (``feature_sets.base_row_digest``): the ``ROW_FIELDS``, sorted keys and
    compact separators."""
    document = {name: row.get(name) for name in ROW_FIELDS}
    return hashlib.sha256(json.dumps(document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def base_row(evidence: S3Evidence, source: str) -> dict[str, Any]:
    """The ``publish_runs`` row of base run ``source`` as its own evidence gives it, never the ledger's head. Its full snapshot set comes from its features
    record and its commit time from the apply record of its own Feast phase, which names the publication it committed (run, commit time, table count and the
    digest of the snapshot set) and is uploaded once, after the commit. A missing or inconsistent record is refused."""
    folder = f"{EVIDENCE_PREFIX}/features/{source}"
    snapshot_key, apply_key = f"{folder}/{LAYERS['features'].output}", f"{folder}/{APPLY_RECORD}"
    snapshot = require_record(evidence.read(snapshot_key), snapshot_key, source, "features", SNAPSHOT_KEYS, SET_KEYS)
    if snapshot.get("feature_set") not in (None, "base"):
        raise LineageRefused(f"{snapshot_key}: is the record of set {plain(snapshot['feature_set'])}, not of a base run")
    snapshots = snapshot["snapshot_set"]
    applied = evidence.read(apply_key)
    if applied is None:
        raise LineageRefused(
            f"{apply_key}: missing: the commit time of base run {source}, which its row digest covers, is recorded nowhere else in the evidence"
        )
    publication = applied.get("publication") if isinstance(applied, dict) else None
    if not isinstance(publication, dict) or applied.get("step") != "apply" or applied.get("run_id") != source or applied.get("mode") != MODE:
        raise LineageRefused(f"{apply_key}: is not the apply record of real base run {source}")
    if publication.get("run_id") != source or publication.get("tables") != len(snapshots):
        raise LineageRefused(f"{apply_key}: its publication is not the {len(snapshots)} tables of base run {source}")
    sealed = hashlib.sha256(json.dumps(dict(sorted(snapshots.items())), separators=(",", ":")).encode()).hexdigest()
    if publication.get("snapshot_set_sha256") != sealed:
        raise LineageRefused(f"{snapshot_key}: its snapshot set is not the one that base run {source} committed ({apply_key})")
    return {"run_id": source, "committed_at": timestamp_text(publication.get("committed_at"), apply_key), "snapshot_set": snapshots, "base_run": None}


def input_pins(
    evidence: S3Evidence, facts: LaunchFacts, declared: Mapping[str, Any], checks: Checks = SCHEMA_CHECKS
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], str, str | None]:
    """The pins of the job's pin file and the frozen pins they must equal, with the key of the pin file and the input run the file names. A model set's
    pin file pins the domain matrices of its base run, so the pins it must equal are those tables of the base run's record."""
    layer = MODEL_LAYER if facts.model else LAYERS[facts.job]
    folder = f"{EVIDENCE_PREFIX}/{facts.job}/{facts.run_id}"
    key = f"{folder}/{layer.pin}"
    record = evidence.read(key)
    if layer.frozen is None:
        claim_key = f"{folder}/state/pinned.json"
        claim = evidence.read(claim_key) if checks.frozen else {"layer": facts.job, "mode": MODE, "run_id": facts.run_id}
        if claim != {"layer": facts.job, "mode": MODE, "run_id": facts.run_id}:
            raise LineageRefused(f"{claim_key}: the run's one pin claim is missing or names another run, so its pins are not frozen")
        if record is None:
            raise LineageRefused(f"{key}: missing from the evidence of a succeeded job")
        pins = snapshot_items(layer.input_schema, record, key)
        return pins, pins, key, None
    record = require_record(record, key, facts.run_id, layer.input_schema, MODEL_PIN_KEYS if facts.model else PIN_KEYS)
    if facts.model and not (isinstance(record["base_row_sha256"], str) and DIGEST.fullmatch(record["base_row_sha256"])):
        raise LineageRefused(f"{key}: the digest of the base run's ledger row is not a SHA-256")
    source = record["source_run_id"]
    if not isinstance(source, str) or not STORED_RUN.fullmatch(source):
        raise LineageRefused(f"{key}: the input run {plain(source)} is not a run ID")
    if facts.input_run != "latest" and source != facts.input_run:
        raise LineageRefused(f"{key}: pins run {source}, not the input run {facts.input_run} bound at launch")
    pins = snapshot_items(layer.input_schema, record["snapshot_set"], key)
    if not checks.frozen:
        return pins, pins, key, source
    frozen, _ = output_set(evidence, layer.frozen[0], source, required=True)
    if facts.model:
        if base_row_digest(base_row(evidence, source)) != record["base_row_sha256"]:
            raise LineageRefused(f"{key}: base_row_sha256 is not the digest of the row of base run {source} that its own evidence gives")
        pinned = {(item["namespace"], item["name"]) for item in declared["inputs"]}
        frozen = [item for item in frozen or [] if (item["namespace"], item["name"]) in pinned]
    return pins, frozen or [], key, source


def job_lineage(
    job: str, invocation: Mapping[str, Any], declared: Mapping[str, Any], evidence: S3Evidence, facts: LaunchFacts, checks: Checks = SCHEMA_CHECKS
) -> JobLineage:
    """The datasets of one ended attempt with the versions its evidence proves. Raises ``LineageRefused`` or ``EvidenceUnavailable``."""
    succeeded = facts.outcome == "succeeded"
    inputs = [dict(item) for item in declared["inputs"]]
    outputs = [dict(item) for item in declared["outputs"]]
    versions: dict[tuple[str, str], dict[str, str]] = {}
    unreadable = ""
    source = None
    if succeeded and job in LAYERS and inputs:
        pins, frozen, key, source = input_pins(evidence, facts, declared, checks)
        record = {"version": 1, "invocation": dict(invocation), "inputs": pins}
        try:
            checked = checks.inputs(record, dict(invocation), inputs, succeeded=True, pinned=frozen)
        except SnapshotError as error:
            raise LineageRefused(f"{key}: {error}") from None
        versions |= {(item["namespace"], item["name"]): item["snapshot"] for item in checked["inputs"]}
    if succeeded and job in LAYERS and outputs:
        try:
            expect = {"feature_set": facts.model, "base_run": source} if facts.model and source else None
            found, key = output_set(evidence, job, facts.run_id, required=False, expect=expect)
        except EvidenceDenied as error:  # the one optional read: unreadable is not missing, and says so
            found, unreadable = None, str(error)
        if found is not None:
            record = {"version": 1, "invocation": dict(invocation), "outputs": found}
            try:
                checked = checks.outputs(record, dict(invocation), outputs, succeeded=True)
            except SnapshotError as error:
                raise LineageRefused(f"{key}: {error}") from None
            versions |= {(item["namespace"], item["name"]): item["snapshot"] for item in checked["outputs"]}

    def versioned(item: dict[str, Any]) -> dict[str, Any]:
        identity = versions.get((item["namespace"], item["name"]))
        return item if identity is None else {**item, "facets": version_facet(identity)}

    missing = [item for item in outputs if (item["namespace"], item["name"]) not in versions]
    state = "not_applicable" if not outputs else "complete" if not missing else "missing" if len(missing) == len(outputs) else "partial"
    if unreadable:
        state = "unreadable"
    return JobLineage(
        inputs=[versioned(item) for item in inputs],
        outputs=[versioned(item) for item in outputs],
        launch=launch_facet(invocation, facts, state, missing, f"{EvidenceDenied.__name__}: {unreadable}" if unreadable else None),
    )


def recorded_inputs(key: str, record: Any, layer: str, run_id: str) -> dict[str, list[dict[str, str]]]:
    """The tables that an inputs record names, each with the layer and the table of each input. A record of another shape, run or layer, an input that is no
    lakehouse table and a table that reads itself are refused by key."""
    if not isinstance(record, dict) or set(record) != INPUTS_KEYS or record["schema"] != 1:
        raise LineageRefused(f"{key}: does not have exactly the keys {sorted(INPUTS_KEYS)} of schema version 1")
    if record["run_id"] != run_id:
        raise LineageRefused(f"{key}: belongs to another run ({plain(record['run_id'])})")
    if record["layer"] != layer:
        raise LineageRefused(f"{key}: names layer {plain(record['layer'])}, not {layer}")
    tables = record["tables"]
    if not isinstance(tables, dict):
        raise LineageRefused(f"{key}: the tables are not an object")
    for table, reads in tables.items():
        if not IDENTIFIER.fullmatch(table):
            raise LineageRefused(f"{key}: the table {plain(table)} is not a plain catalog identifier")
        shaped = isinstance(reads, list) and all(isinstance(item, dict) and set(item) == {"layer", "table"} for item in reads)
        if not shaped or not all(isinstance(value, str) and IDENTIFIER.fullmatch(value) for item in reads for value in item.values()):
            raise LineageRefused(f"{key}: the inputs of {table} are not a list of layer and table")
        for item in reads:
            if item["layer"] not in connector().schemas:
                raise LineageRefused(f"{key}: {item['layer']} is not a lakehouse namespace of the Glue mirror")
            if (item["layer"], item["table"]) == (layer, table):
                raise LineageRefused(f"{key}: {table} reads itself")
    return tables


def table_inputs(
    evidence: S3Evidence, layer: str, run_id: str, declared: Mapping[str, Any] | Callable[[], Mapping[str, Any]]
) -> dict[str, list[dict[str, str]]]:
    """The tables a layer run published, each with the tables its own model reads, from the run's record beside its dbt copy. A record that is missing, names
    another run or layer, names a table the job did not publish or an input it neither pinned nor published, or breaks a rule of ``recorded_inputs``, is refused
    by key. ``declared`` is the declaration of the run, or a function that gives it, which is called once the record itself is good."""
    key = INPUTS_KEY.format(layer=layer, run=run_id)
    record = evidence.read(key)
    if record is None:
        raise LineageRefused(f"{key}: missing from the evidence of a succeeded job")
    tables = recorded_inputs(key, record, layer, run_id)
    declared = declared() if callable(declared) else declared
    published = {item["name"] for item in declared["outputs"]}
    allowed = {(item["namespace"], item["name"]) for item in [*declared["inputs"], *declared["outputs"]]}
    found: dict[str, list[dict[str, str]]] = {}
    for table, reads in tables.items():
        if dataset(layer, table)["name"] not in published:
            raise LineageRefused(f"{key}: {table} is not a published table of the {layer} job")
        items = []
        for item in reads:
            read = dataset(item["layer"], item["table"])
            if (read["namespace"], read["name"]) not in allowed:
                raise LineageRefused(f"{key}: {table} reads {read['name']}, which the job neither pinned nor published (not declared)")
            items.append(read)
        found[table] = items
    return found


def dictionary_record_key(layer: str, run_id: str) -> str:
    """Where a bronze, silver or gold run records the data dictionaries it rebuilt."""
    return BRONZE_DICTIONARY_RECORD.format(run=run_id) if layer == BRONZE_JOB else f"{EVIDENCE_PREFIX}/{layer}/{run_id}/{DICTIONARY_RECORD}"


def read_dictionary_record(evidence: S3Evidence, layer: str, run_id: str) -> Any:
    """The record of the data dictionaries a run rebuilt, or None when it has none: a layer run's record file, or the ``dictionary`` part of a bronze run
    record under the run ID of that record."""
    record = evidence.read(dictionary_record_key(layer, run_id))
    if layer != BRONZE_JOB or not isinstance(record, dict):
        return record
    rebuilt = record.get("dictionary")
    return {**rebuilt, "run_id": record.get("run_id")} if isinstance(rebuilt, dict) else rebuilt


def dictionary_edges(layer: str, run_id: str, record: Any, declared: Mapping[str, Any]) -> list[tuple[str, list[dict[str, Any]], dict[str, Any]]]:
    """Each dictionary that the run's record says it rebuilt, by table name, with its input datasets and its output dataset at the recorded snapshots. No
    record, or a record of a rebuild that replaced nothing, gives none; a record that breaks a rule is refused with its key."""
    key = dictionary_record_key(layer, run_id)
    if record is None:
        return []
    if not isinstance(record, dict) or record.get("run_id") != run_id:
        raise LineageRefused(f"{key}: belongs to another run or is not a record")
    if "lineage" not in record:
        return []
    space = f"{layer}_dictionary"
    if record.get("namespace") != space:
        raise LineageRefused(f"{key}: names namespace {plain(record.get('namespace'))}, not {space}")
    lineage = record["lineage"]
    if not isinstance(lineage, dict) or set(lineage) != DICTIONARY_LINEAGE_KEYS or not isinstance(lineage["tables"], dict):
        raise LineageRefused(f"{key}: the lineage does not have exactly the keys {sorted(DICTIONARY_LINEAGE_KEYS)}")
    glossary = lineage["glossary_snapshot"]

    def versioned(schema: str, table: str, snapshot: Any) -> dict[str, Any]:
        if not isinstance(snapshot, str) or not SNAPSHOT_ID.fullmatch(snapshot):
            raise LineageRefused(f"{key}: {schema}.{table} has the snapshot {plain(snapshot)}, which is not a snapshot ID")
        return {**dataset(schema, table), "facets": version_facet({"id": snapshot})}

    published = {item["name"] for item in declared["outputs"]}
    found = []
    for table, edge in sorted(lineage["tables"].items()):
        if not IDENTIFIER.fullmatch(str(table)) or dataset(layer, table)["name"] not in published:
            raise LineageRefused(f"{key}: {plain(table)} is not a published table of the {layer} job")
        if not isinstance(edge, dict) or set(edge) != DICTIONARY_EDGE_KEYS:
            raise LineageRefused(f"{key}: the entry of {table} does not have exactly the keys {sorted(DICTIONARY_EDGE_KEYS)}")
        uses = edge["glossary"]
        if not isinstance(uses, bool) or (uses and glossary is None):
            raise LineageRefused(f"{key}: the glossary use of {table} is not a boolean, or names a glossary table the record has no snapshot of")
        inputs = [versioned(layer, table, edge["describes"])]
        if uses:
            inputs.append(versioned(space, GLOSSARY_TABLE, glossary))
        found.append((table, inputs, versioned(space, table, edge["snapshot"])))
    return found


def parent_facet(invocation: Mapping[str, Any]) -> dict[str, Any]:
    """The parent run of a job's per-table events: the job's own task run."""
    return {
        "_producer": PRODUCER,
        "_schemaURL": PARENT_SCHEMA,
        "run": {"runId": run_uuid(invocation)},
        "job": {"namespace": JOB_NAMESPACE, "name": f"{invocation['dag_id']}.{invocation['task_id']}"},
    }


def recorded_times(record: Any, key: str, facts: LaunchFacts) -> LaunchFacts:
    """``facts`` with the two times a dictionary record holds. Both senders of a bronze run read them, so one run's events have one set of times."""
    return replace(
        facts,
        started_at=timestamp_text(record.get("started_at"), f"{key} started_at"),
        ended_at=timestamp_text(record.get("completed_at"), f"{key} completed_at"),
    )


def dictionary_events(evidence: S3Evidence, declared: Mapping[str, Any], invocation: Mapping[str, Any], facts: LaunchFacts) -> list[dict[str, Any]]:
    """The events of the data dictionaries that a succeeded bronze, silver or gold run rebuilt, in the form of a table event and under the job's task run. The
    dictionaries are extra to the load or the publish: a record that cannot be read or is refused is one line on standard error and gives no event."""
    if facts.job not in DICTIONARY_LAYERS or facts.outcome != "succeeded":
        return []
    try:
        key = dictionary_record_key(facts.job, facts.run_id)
        record = read_dictionary_record(evidence, facts.job, facts.run_id)
        rebuilt = dictionary_edges(facts.job, facts.run_id, record, declared)
        if rebuilt and facts.job == BRONZE_JOB:
            facts = recorded_times(record, key, facts)
    except (LineageRefused, EvidenceUnavailable) as error:
        sys.stderr.write(f"no lineage for the data dictionaries of {facts.job} run {facts.run_id}: {type(error).__name__}: {error}\n")
        return []
    return rebuilt_events(rebuilt, invocation, facts)


def rebuilt_events(
    rebuilt: Sequence[tuple[str, list[dict[str, Any]], dict[str, Any]]], invocation: Mapping[str, Any], facts: LaunchFacts
) -> list[dict[str, Any]]:
    """The START and COMPLETE of each rebuilt dictionary of ``dictionary_edges``, each its own run under the task run of ``invocation``."""
    launch = launch_facet(invocation, facts, "complete", [])
    parent = parent_facet(invocation)
    found = []
    for table, inputs, output in rebuilt:
        dictionary_invocation = {**invocation, "task_id": f"{invocation['task_id']}.{facts.job}_dictionary.{table}"}
        for event in events(JobLineage(inputs, [output], launch), dictionary_invocation, facts):
            event["run"]["facets"]["parent"] = parent
            found.append(event)
    return found


def dictionary_replay(
    layer: str, run_id: str, record: Any, declared: Mapping[str, Any]
) -> tuple[list[tuple[str, list[dict[str, Any]], dict[str, Any]]], list[str]]:
    """The dictionaries that a bronze, silver or gold run rebuilt (``dictionary_edges``) and their events as canonical JSON lines, from the run's record alone:
    no launch record is read, so the metadata job can send them again after its Glue ingestion. ``record`` is the record that the caller read
    (``read_dictionary_record``), so what the caller validated is what is replayed. The events name a replay task of the run and the time the rebuild ended, so
    a repeat gives the same bytes. Unlike the senders of a run, a record that is missing is refused, as is one that breaks a rule. ``declared`` is the
    declaration of the run that the caller judged the record by: a silver run's is its run manifest's (``manifest_declared``), never a checkout's."""
    key = dictionary_record_key(layer, run_id)
    if record is None:
        raise LineageRefused(f"{key}: missing, or it holds no record of rebuilt data dictionaries")
    rebuilt = dictionary_edges(layer, run_id, record, declared)
    if not rebuilt:
        return [], []
    ended = timestamp_text(record.get("completed_at"), f"{key} completed_at")
    invocation = {
        "request_version": 2,
        "template": "dictionary_replay",
        "run_id": run_id,
        "mode": MODE,
        "attempt": 1,
        "dag_id": "metadata_ingest_dag",
        "task_id": "metadata_run",
        "dag_run_id": run_id,
    }
    facts = LaunchFacts(run_id, layer, 1, ended, ended, "succeeded", "latest")
    return rebuilt, [canonical(event) for event in rebuilt_events(rebuilt, invocation, facts)]


def layer_table_events(
    evidence: S3Evidence, declared: Mapping[str, Any], invocation: Mapping[str, Any], facts: LaunchFacts, checks: Checks = SCHEMA_CHECKS
) -> list[dict[str, Any]]:
    """The events of a layer job's published tables. Each table is its own run, a child of the step's run: the tables its own model reads in (as the run's
    record beside its dbt copy lists them) and itself out, each with the version the layer's evidence proves, so the receiver's pairing of the inputs of an
    event with its outputs gives the tables' real edges, not every input with every output of the layer. The events of the data dictionaries that a silver
    or gold run rebuilt follow (``dictionary_events``). A job that did not succeed claims no table."""
    if facts.outcome != "succeeded":
        return []
    layer = facts.job
    times = job_times(evidence, layer, facts.run_id, complete=True)
    if times is not None and times[1] is not None:  # the job's own times, which it sends with: one run, one set of event times
        facts = replace(facts, started_at=times[0], ended_at=times[1])
    full = job_lineage(layer, invocation, declared, evidence, facts, checks)
    versioned = {(item["namespace"], item["name"]): item for item in [*full.inputs, *full.outputs]}
    reads = table_inputs(evidence, layer, facts.run_id, declared)
    parent = parent_facet(invocation)
    found = []
    for table in sorted(reads):
        output = versioned[(dataset(layer, table)["namespace"], dataset(layer, table)["name"])]
        inputs = [versioned[(item["namespace"], item["name"])] for item in reads[table]]
        state = "complete" if "facets" in output else "unreadable" if full.launch["snapshotState"] == "unreadable" else "missing"
        missing = [] if state == "complete" else [{"namespace": output["namespace"], "name": output["name"]}]
        launch = launch_facet(invocation, facts, state, missing, full.launch.get("refusal"))
        table_invocation = {**invocation, "task_id": f"{invocation['task_id']}.{table}"}
        for event in events(JobLineage(inputs, [output], launch), table_invocation, facts):
            event["run"]["facets"]["parent"] = parent
            found.append(event)
    return found + dictionary_events(evidence, declared, invocation, facts)


def launch_facet(invocation: Mapping[str, Any], facts: LaunchFacts, state: str, missing: list[dict[str, str]], refusal: str | None = None) -> dict[str, Any]:
    facet: dict[str, Any] = {
        "_producer": PRODUCER,
        "_schemaURL": FACET_SCHEMA,
        "runId": facts.run_id,
        "job": facts.job,
        "attempt": facts.attempt,
        "template": invocation["template"],
        "boundInputRun": facts.input_run,
        "snapshotState": state,
        "missingOutputs": missing,
    }
    if refusal is not None:
        facet["refusal"] = refusal[:600]
    return facet


def run_uuid(invocation: Mapping[str, Any]) -> str:
    """A stable run ID of the step's task attempt, from the same fields as the invocation key."""
    key = [JOB_NAMESPACE, invocation["dag_id"], invocation["task_id"], invocation["dag_run_id"], invocation["run_id"], invocation["attempt"]]
    return str(uuid.uuid5(uuid.NAMESPACE_URL, canonical(key)))


def events(lineage: JobLineage, invocation: Mapping[str, Any], facts: LaunchFacts) -> list[dict[str, Any]]:
    """The START and terminal events of the step's task attempt. START names the declared inputs without versions; a terminal event other than COMPLETE
    names no output."""
    terminal = TERMINAL.get(facts.outcome, "FAIL")
    plain_inputs = [{"namespace": item["namespace"], "name": item["name"]} for item in lineage.inputs]
    found = []
    for event_type, instant in (("START", facts.started_at), (terminal, facts.ended_at)):
        found.append(
            {
                "eventType": event_type,
                "eventTime": utc_time(instant),
                "run": {"runId": run_uuid(invocation), "facets": {"haiLaunch": lineage.launch}},
                "job": {"namespace": JOB_NAMESPACE, "name": f"{invocation['dag_id']}.{invocation['task_id']}"},
                "inputs": lineage.inputs if event_type == "COMPLETE" else plain_inputs,
                "outputs": lineage.outputs if event_type == "COMPLETE" else [],
                "producer": PRODUCER,
                "schemaURL": EVENT_SCHEMA,
            }
        )
    return found


@cache
def validators() -> tuple[Any, Any]:
    """The event schema check and the facet schema check. ``jsonschema`` and ``referencing`` are imported here, not at the top, because the layer jobs run
    this module in images that hold neither (the job builds events and never checks them against the spec)."""
    from jsonschema import Draft202012Validator
    from referencing import Registry, Resource

    resources = []
    for name, digest in sorted(SPEC_FILES.items()):
        raw = (ROOT / SPEC_FOLDER / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise LineageRefused(f"{SPEC_FOLDER / name} is not the pinned copy of the OpenLineage spec")
        document = json.loads(raw)
        resources.append((document["$id"], Resource.from_contents(document)))
    registry = Registry().with_resources(resources)
    return Draft202012Validator({"$ref": EVENT_SCHEMA}, registry=registry), Draft202012Validator(json.loads((ROOT / FACET_FILE).read_text()))


def broken_rule(error: Any) -> str:
    """Where a document breaks which rule of its schema, without the value: the text of the error itself repeats it."""
    return f"{error.json_path} breaks the rule {error.validator}"


def check_event(event: Mapping[str, Any]) -> None:
    """Refuse an event that is not an OpenLineage 2-0-2 RunEvent or whose ``haiLaunch`` facet breaks its closed schema."""
    event_check, facet_check = validators()
    problems = [broken_rule(error) for error in event_check.iter_errors(dict(event))]
    problems += [f"haiLaunch: {broken_rule(error)}" for error in facet_check.iter_errors(event.get("run", {}).get("facets", {}).get("haiLaunch"))]
    if problems:
        raise LineageRefused(f"event {event.get('eventType')} is not valid: {problems[:3]}")


@dataclass
class LineageSource:
    """The lineage of one step's launch, as the launch operator hands it to Airflow's OpenLineage provider and as the replay rebuilds it."""

    job: str
    run_id: str
    attempt: int
    invocation: Mapping[str, Any]
    declared: Mapping[str, Any] | Callable[[], Mapping[str, Any]] | None  # the declaration of a job that has no run manifest, or a function that gives it
    evidence: S3Evidence
    store: LaunchStore
    frozen: dict[str, Mapping[str, Any]] = field(default_factory=dict, compare=False, repr=False)  # the run's declaration, made once for the source

    @property
    def layer(self) -> str:
        """The job whose lineage this launch family carries (``job`` is the family its launch records sit under)."""
        return lineage_layer(self.job)

    def local(self) -> Mapping[str, Any]:
        """The declaration of a job that is not judged by a run manifest, evaluated when it is first needed and never for a silver run."""
        if "local" not in self.frozen:
            found = self.declared() if callable(self.declared) else self.declared
            self.frozen["local"] = EMPTY if found is None else found
        return self.frozen["local"]

    def declaration(self, facts: LaunchFacts) -> Mapping[str, Any]:
        """The declaration the run is judged by: for a silver run that of the manifest of its own staged code (``run_declared``, made once for the source,
        never today's files), for any other job the one given."""
        if self.layer != "silver":
            return self.local()
        if "run" not in self.frozen:
            self.frozen["run"] = run_declared(self.job, self.evidence, facts)
        return self.frozen["run"]

    def lineage(self) -> tuple[JobLineage, LaunchFacts]:
        """The task's own lineage: the run facet and no dataset. A layer job's versions are checked here and stay in the facet's state, but its datasets travel
        in the per-table events, because one event holding every input and every output makes the receiver pair each input with each output."""
        facts = launch_facts(self.store, self.run_id, self.job, self.attempt)
        if self.layer == BRONZE_JOB:
            return JobLineage([], [], launch_facet(self.invocation, facts, "not_applicable", [])), facts
        full = job_lineage(self.layer, self.invocation, self.declaration(facts), self.evidence, facts)
        return (JobLineage([], [], full.launch) if self.layer in TABLE_EVENT_JOBS else full), facts

    def table_events(self, facts: LaunchFacts) -> list[dict[str, Any]]:
        """The per-table events of a succeeded job: a layer job's published tables with their own inputs and its rebuilt dictionaries, or a bronze job's rebuilt
        dictionaries. The declaration is the one the run is judged by (``declaration``)."""
        if self.layer == BRONZE_JOB:
            return dictionary_events(self.evidence, self.declaration(facts), self.invocation, facts)
        return layer_table_events(self.evidence, self.declaration(facts), self.invocation, facts)

    def table_lines(self) -> list[str]:
        """The per-table events of a succeeded job as canonical JSON lines, the bytes the replay gives; nothing for a run that did not succeed."""
        facts = launch_facts(self.store, self.run_id, self.job, self.attempt)
        if self.layer not in EVENT_JOBS or facts.outcome != "succeeded":
            return []
        found = self.table_events(facts)
        for event in found:
            check_event(event)
        return [canonical(event) for event in found]

    def send_table_events(self, environ: Mapping[str, str] | None = None) -> int:
        """Send the per-table events of a succeeded bronze or layer run to the receiver of the HTTP lineage settings, within ``TABLE_EVENTS_SECONDS``.
        Nothing is read or sent without those settings. Returns how many events were sent; ``DeliveryFailed`` when the receiver fails or the deadline passes."""
        target = http_lineage(os.environ if environ is None else environ)
        if self.layer not in EVENT_JOBS or target is None:
            return 0
        lines = self.table_lines()
        send_within(lines, target[0], target[1], TABLE_EVENTS_SECONDS)
        return len(lines)

    def events(self) -> list[dict[str, Any]]:
        lineage, facts = self.lineage()
        # The task's START of a succeeded job carries the start the job sent its own START with (the provider's facets do not read the record). A run that did
        # not succeed keeps the launch records' times and never reads the record: its key can answer AccessDenied (a silver attempt that failed before it pinned
        # wrote none), and the table events of a succeeded job read it strictly (``layer_table_events``).
        if self.layer in TABLE_EVENT_JOBS and facts.outcome == "succeeded":
            times = job_times(self.evidence, self.layer, self.run_id, complete=False)
            facts = facts if times is None else replace(facts, started_at=times[0])
        found = events(lineage, self.invocation, facts)
        if self.layer in EVENT_JOBS:
            found += self.table_events(facts)
        for event in found:
            check_event(event)
        return found

    def facets(self, complete: bool = True) -> dict[str, Any]:
        """Inputs, outputs and run facets for the provider. A refused or unreadable record never fails the task: the datasets go without versions and
        the facet names the refusal."""
        try:
            lineage, _ = self.lineage()
        except (LineageRefused, EvidenceUnavailable) as error:
            facts = LaunchFacts(self.run_id, self.layer, self.attempt, "", "", "unknown", "latest", model_set_of(self.job) or "")
            with contextlib.suppress(LineageRefused, EvidenceUnavailable):  # the facet still names the run, job and attempt; the refusal says why
                facts = launch_facts(self.store, self.run_id, self.job, self.attempt)
            grouped = self.layer in TABLE_EVENT_JOBS or self.layer == BRONZE_JOB  # a declaration names every table of the job, so a refusal claims none of them
            declared = EMPTY if self.layer == "silver" else self.local()  # a silver run's declaration is its manifest's: a refusal has none
            outputs = [] if self.layer == BRONZE_JOB else [dict(item) for item in declared["outputs"]]
            lineage = JobLineage(
                [] if grouped else [dict(item) for item in declared["inputs"]],
                [] if grouped else outputs,
                launch_facet(self.invocation, facts, "refused", outputs, f"{type(error).__name__}: {error}"),
            )
        inputs = lineage.inputs if complete else [{"namespace": item["namespace"], "name": item["name"]} for item in lineage.inputs]
        return {"inputs": inputs, "outputs": lineage.outputs if complete else [], "run_facets": {"haiLaunch": lineage.launch}}


class Cancellation:
    """A stop that a sender checks before it writes and that aborts a write or read in flight. ``stop`` (from any thread) refuses every later send and shuts
    down the connection that a send has registered. That ends a write or a read that is blocked on an existing socket: the shutdown wakes it. It does not
    end a connect that is in progress: the connection has no socket until the connect returns, and a DNS lookup inside it cannot be interrupted. That worker
    returns from the connect by itself (or by its timeout), finds the stop at the check that follows and writes nothing, so a stop never lets a late send
    through, though the thread can outlive the caller until its connect returns. A send registers its connection under the lock (``begin``) and checks
    before and after connecting (``check``), so a stop is never missed between the last check and the write: either a check sees it, or the stop has
    already closed the connection that the write is about to use, which then fails (the connection does not reconnect by itself)."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stopped = False
        self.connection: http.client.HTTPConnection | None = None

    def begin(self, connection: http.client.HTTPConnection) -> None:
        with self.lock:
            if self.stopped:
                raise DeliveryFailed("the send was cancelled")
            self.connection = connection

    def check(self) -> None:
        with self.lock:
            if self.stopped:
                raise DeliveryFailed("the send was cancelled")

    def end(self) -> None:
        with self.lock:
            self.connection = None

    def stop(self) -> None:
        with self.lock:
            self.stopped = True
            connection, self.connection = self.connection, None
        if connection is not None:
            with contextlib.suppress(OSError):
                if connection.sock is not None:
                    connection.sock.shutdown(socket.SHUT_RDWR)  # wakes a read that is blocked on the connection
            connection.close()


def post_event(url: str, payload: bytes, credential: str, timeout: float = DELIVERY_SECONDS, cancel: Cancellation | None = None) -> int:
    """POST one event to ``<url>/api/v1/openlineage/lineage`` with the bearer credential. Each connect, send and read waits at most ``timeout`` seconds.
    With ``cancel`` the send is refused once it is stopped, even after the connection is made and before the first byte is written, and a write or read in
    flight is aborted when the stop comes (a connect in progress is not: see ``Cancellation``). Every failure is a ``DeliveryFailed`` that names the kind of
    failure and never the credential: the HTTP client puts a header value it refuses (a key with a trailing newline, a character outside Latin-1) into its
    own error text, so that text is never shown."""
    parts = urllib.parse.urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname or parts.path not in ("", "/") or parts.query or parts.username:
        raise DeliveryFailed("the receiver must be an http or https address with no path, query or user")
    kind = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    try:
        connection = kind(parts.hostname, parts.port, timeout=timeout)
    except ValueError:
        raise DeliveryFailed("the receiver address has an invalid port") from None
    try:
        if cancel is not None:
            connection.auto_open = 0  # a connection that a stop closed never reconnects by itself
            cancel.begin(connection)
            cancel.check()
            connection.connect()
            cancel.check()
        connection.request("POST", ROUTE, body=payload, headers={"Content-Type": "application/json", "Authorization": f"Bearer {credential}"})
        response = connection.getresponse()
        response.read(65536)
    except ValueError as error:  # includes UnicodeError: the request was refused before it was sent
        raise DeliveryFailed(f"the request was refused before it was sent: {type(error).__name__}; check the credential's characters") from None
    except (OSError, http.client.HTTPException) as error:
        if cancel is not None and cancel.stopped:
            raise DeliveryFailed("the send was cancelled") from None
        raise DeliveryFailed(f"the receiver did not answer within {timeout:g} s: {type(error).__name__}") from None
    finally:
        if cancel is not None:
            cancel.end()
        connection.close()
    if not 200 <= response.status < 300:
        raise DeliveryFailed(f"the receiver answered HTTP {response.status}")
    return int(response.status)


def http_lineage(environ: Mapping[str, str]) -> tuple[str, str] | None:
    """The receiver address and credential of the HTTP lineage settings (``infra/services/airflow.tf``), or None when HTTP lineage is not on: the type is the
    client's ``http`` or the project's ``hai_lineage.http_transport.UtcHttpTransport``, which the services stack sets."""
    url, key = environ.get(TRANSPORT_URL, ""), environ.get(TRANSPORT_KEY, "")
    return (url, key) if environ.get(TRANSPORT_TYPE) in HTTP_TRANSPORT_TYPES and url and key else None


def send_within(lines: Sequence[str], url: str, credential: str, seconds: float) -> None:
    """Send each line in order with ``post_event`` inside one total deadline. No send starts after it and each waits at most the time left. Raises
    ``DeliveryFailed`` for the first failure, for an exception of the sender that is not one (named by its type only, because its text can hold a header)
    and when the deadline passes with events unsent. The sender writes nothing to stderr and ends only by finishing or by failing."""
    end = time.monotonic() + seconds
    failure: list[DeliveryFailed] = []
    finished: list[bool] = []

    def run() -> None:
        try:
            for line in lines:
                left = end - time.monotonic()
                if left <= 0:
                    failure.append(DeliveryFailed(f"the deadline of {seconds:g} s passed with events unsent"))
                    return
                post_event(url, line.encode(), credential, timeout=min(DELIVERY_SECONDS, left))
            finished.append(True)
        except DeliveryFailed as error:
            failure.append(error)
        except Exception as error:  # nothing of the thread may reach stderr or end it as a success
            failure.append(DeliveryFailed(f"the sender stopped with {type(error).__name__}"))

    sender = threading.Thread(target=run, daemon=True)
    sender.start()
    sender.join(seconds)
    if sender.is_alive():
        raise DeliveryFailed(f"the deadline of {seconds:g} s passed with events unsent")
    if failure:
        raise failure[0]
    if not finished:
        raise DeliveryFailed("the sender ended without sending every event")


def parser() -> argparse.ArgumentParser:
    command = argparse.ArgumentParser(
        prog="python -m orchestration.ecs_lineage", description="Rebuild the lineage events of a direct ECS job from S3 evidence."
    )
    sub = command.add_subparsers(dest="command", required=True)
    replay_command = sub.add_parser("replay", help="print the events of one step's attempt, one JSON line each, and optionally send them")
    replay_command.add_argument("--job", action="append", required=True, help="one job; a second one is refused")
    for option in ("--bucket", "--run-id", "--template", "--dag-id", "--task-id", "--dag-run-id"):
        replay_command.add_argument(option, required=True)
    replay_command.add_argument("--attempt", type=int, required=True)
    replay_command.add_argument("--input-run", help="the input run of a pin template's invocation")
    replay_command.add_argument("--training", help="the training parameters of the invocation, as JSON")
    replay_command.add_argument("--send", metavar="URL", help="the receiver, for example http://127.0.0.1:8585")
    replay_command.add_argument("--credential-file", type=Path, help="file that holds the lineage bot credential; required with --send")
    return command


def read_arguments(argv: Sequence[str]) -> argparse.Namespace:
    """The settings of a command line. A second ``--job`` is refused here, because this module imports no command helper from ``scripts``."""
    command = parser()
    args = command.parse_args(argv)
    if len(args.job) != 1:
        command.error("argument --job: given more than once")
    args.job = args.job[0]
    return args


def replay(client: Any, argv: Sequence[str], *, declared: Mapping[str, Any] | None = None, send: tuple[str, str] | None = None) -> list[str]:
    """The events of one step's attempt as canonical JSON lines, rebuilt from the launch records and the evidence; nothing is written to the bucket.
    ``send`` is the receiver address and credential; each event is sent in order, so a repeat sends the same bytes again."""
    args = read_arguments(["replay", *argv])
    request: dict[str, Any] = {
        "request_version": 2,
        "template": args.template,
        "run_id": args.run_id,
        "mode": MODE,
        "attempt": args.attempt,
        "dag_id": args.dag_id,
        "task_id": args.task_id,
        "dag_run_id": args.dag_run_id,
    }
    if args.input_run:
        request["input_run_id"] = args.input_run
    if args.training:
        request["training"] = json.loads(args.training)
    invocation = step_invocation(request)
    # A silver run is declared by the manifest of its own staged code, whatever the caller gives and whatever the checkout holds (see ``run_declared``); any
    # other job is declared by the caller or, when it gives none, by the files of the code in use, read only when needed.
    source = LineageSource(
        job=args.job,
        run_id=args.run_id,
        attempt=args.attempt,
        invocation=invocation,
        declared=declared if declared is not None else partial(declared_lineage, args.job),
        evidence=S3Evidence(client, args.bucket),
        store=S3LaunchStore(client, args.bucket, launch_record_prefix()),
    )
    lines = [canonical(event) for event in source.events()]
    if send is not None:
        for line in lines:
            post_event(send[0], line.encode(), send[1])
    return lines


def s3_client() -> Any:
    import boto3

    return boto3.client("s3")


def main(argv: Sequence[str] | None = None, client_factory: Callable[[], Any] = s3_client) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    args = read_arguments(arguments)
    if args.send and args.credential_file is None:
        sys.stderr.write("--send needs --credential-file\n")
        return 2
    send = (args.send, args.credential_file.read_text().strip()) if args.send else None
    try:
        lines = replay(client_factory(), arguments[1:], send=send)
    except (LineageRefused, EvidenceUnavailable, DeliveryFailed) as error:
        sys.stderr.write(f"replay refused: {type(error).__name__}: {error}\n")
        return 1
    sys.stdout.write("".join(line + "\n" for line in lines))
    return 0


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__``, and ``local_declarations`` imports the module by its package name: a second copy with classes of its
    # own, so its ``LineageRefused`` is not the one that ``main`` catches. Run the package copy, so that every module shares one set of classes.
    from orchestration.ecs_lineage import main as packaged_main

    raise SystemExit(packaged_main())
