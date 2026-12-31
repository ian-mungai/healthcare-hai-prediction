"""Start, poll, stop and report one ECS task per job for the direct ECS launch.

The adapter holds no state. A job key names one task: the key gives both the ``clientToken`` and the ``startedBy`` tag of ``RunTask``, so a repeated
start returns the task that already runs (``list_tasks`` finds it by tag) or the one the first call created. Only the named job families start. Every call
has a 5 second connect and 10 second read limit, and the caller owns the job deadline. Reads have two SDK retries. RunTask has none: it goes through a client
of its own that makes one attempt per call (``send_config``), so every request that may reach ECS passes the caller's guard, and a retry can never answer
for a request whose reply was lost (a task may exist). The guard runs again at the SDK's send boundary, after signing and any credential refresh, so a hold
that is set while the SDK works still withholds the call. The adapter refuses a RunTask client with retries. Every job runs in one place: the bridge task of the
family's ``_host`` definition on the host's EC2 capacity provider. It carries no awsvpc network, and the capacity provider strategy is always sent, so no
change of the cluster default can move a task. A failure that a later call can cure raises ``TaskUnavailable``, the rest raise ``TaskRefused``. Reasons shown
to callers carry no ARN and no account number.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from botocore.config import Config
from botocore.exceptions import ClientError

TRANSIENT_CODES = frozenset({"ThrottlingException", "ServerException", "ServiceUnavailableException", "RequestLimitExceeded", "InternalFailure"})
GIB = 1024**3
STOPPED_PAGES = 10
DESCRIBE_BATCH = 100
PENDING_STATUSES = frozenset({"PROVISIONING", "PENDING", "ACTIVATING"})
STOPPING_STATUSES = frozenset({"DEACTIVATING", "STOPPING", "DEPROVISIONING"})
STOPPED = "STOPPED"
NO_EXIT_CODE = 125
USER_STOP_CODE = 143
USER_STOP = "UserInitiated"  # ECS's stop code of a task that a StopTask call stopped
JOB_NAME = re.compile(r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*")
RESERVED_JOB_WORDS = frozenset({"job", "host"})
GUARD = "guard"  # the container of a layer task that ends the task when a phase fails (services/hai/task_guard.py)
REASON_LIMIT = 200
ERROR_CODE = re.compile(r"[A-Za-z0-9]+")  # the form of an AWS error code: a name such as NoSuchKey or an HTTP status such as 404
ARN = re.compile(r"arn:[^\s,;]+")
ACCOUNT = re.compile(r"\b[0-9]{12}\b")
# The closed failure record that a job phase writes as one log line (the writer is scripts/phase_failure.py, which the job images hold and this module cannot
# import: the Airflow image mounts a fixed module list). The lists below are the writer's, and tests/test_phase_failure.py keeps them equal. Only a line that
# fits the record exactly is read: a checked phase name, codes of the fixed list and numeric facts, so no text of a job can reach the launch record.
FAILURE_MARKER = "phase_failure: "
FAILURE_VERSION = 1
FAILURE_MAX_CODES = 8
FAILURE_MAX_LINE = 2000
FAILURE_PHASES = (
    "init",
    "fetch",
    "pin",
    "build",
    "validate",
    "verify",
    "export",
    "publish",
    "upload",
    "maintain",
    "feast",
    "load",
    "check",
    "inventory",
    "stage",
    "prepare",
    "extract",
    "train",
    "promote",
    "research",
    "canary",
    "notify",
    "baseline",
    "current",
    "serve",
    "ingest",
    "run",
    "guard",
    "unknown",
)
FAILURE_STARTUP_CODES = (
    "credentials",
    "dbt_extension_directory_missing",
    "dbt_extension_missing",
    "dbt_profile_unreadable",
    "dbt_target_downloads_extensions",
    "dbt_target_not_executed",
    "dbt_target_refused",
    "dbt_target_unknown",
    "ecr_address_unusable",
    "ecr_unreachable",
    "input_file_missing",
    "input_file_unreadable",
    "mlflow_address_unusable",
    "mlflow_unreachable",
    "mode_files_unenumerated",
    "openmetadata_address_unusable",
    "openmetadata_unreachable",
    "plan_inputs_empty",
    "plan_inputs_missing",
    "polaris_address_unusable",
    "polaris_unreachable",
    "redis_address_unusable",
    "redis_unreachable",
    "region_invalid",
    "region_unset",
    "s3_address_unusable",
    "s3_unreachable",
    "startup_check_internal_error",
    "task_environment_unrecognised",
)
FAILURE_CAPACITY_CODES = (
    "capacity_cpu_unreadable",
    "capacity_engine_floor",
    "capacity_file_garbled",
    "capacity_memory_unreadable",
    "capacity_override_invalid",
    "capacity_profile_unknown",
    "capacity_spill_floor",
)
FAILURE_ERROR_CODES = (
    "archive_error",
    "binding_error",
    "bronze_error",
    "check_error",
    "config_error",
    "deploy_refused",
    "dispatch_error",
    "guard_timeout",
    "key_error",
    "os_error",
    "phase_failed",
    "phase_stopped",
    "pipeline_error",
    "provenance_error",
    "publish_error",
    "run_refused",
    "step_error",
    "step_failed",
    "type_error",
    "unexpected_error",
    "value_error",
)
FAILURE_CONTAINER_CODES = (
    "container_create_error",
    "container_initialization_error",
    "container_inspect_error",
    "container_out_of_memory",
    "container_pull_error",
    "container_reason_other",
    "container_runtime_error",
    "container_start_error",
    "container_timeout",
)
# A training run that fitted none of its requested types: the run itself and the status of each unfitted type (the writer's, which a test keeps equal).
FAILURE_TRAINING_TYPES = tuple(f"hai_{number}" for number in range(1, 7))
FAILURE_TRAINING_STATUSES = ("not_converged", "not_estimable", "not_run")
FAILURE_TRAINING_CODES = ("nothing_fitted", *(f"{kind}_{status}" for kind in FAILURE_TRAINING_TYPES for status in FAILURE_TRAINING_STATUSES))
# A refused launch of the publisher, and what its evidence check reports (the writer's, which a test keeps equal): the sorts of problem of the check, the fixed
# reasons a unit did not complete and the lists of units that were not attempted.
FAILURE_PUBLISHER_CODES = ("publisher_bootstrap_missing", "publisher_inputs_refused", "publisher_launch_refused", "publisher_original_run_missing")
FAILURE_EVIDENCE_CHECKS = (
    "versions_changed",
    "write_not_listed",
    "counters_differ",
    "record_unverified",
    "intent_problem",
    "completion_count",
    "skip_unproven",
    "manual_unproven",
)
FAILURE_EVIDENCE_UNIT_REASONS = (
    "api_validation",
    "archive_members_differ",
    "bad_zip",
    "bls_ambiguous_results",
    "bls_invalid_period",
    "bls_invalid_rows",
    "bls_missing_or_duplicate_periods",
    "bls_missing_series",
    "bls_quota",
    "bls_reported_error_or_warning",
    "bls_series_scope_mismatch",
    "bls_unrequested_year",
    "byte_cap_exceeded",
    "capture_contract",
    "capture_failed",
    "completion_conflict_unreadable",
    "connection_reset",
    "content_length_mismatch",
    "empty_response",
    "encoded_response_requires_review",
    "expected_hash_mismatch",
    "file_not_found",
    "host_slot_timeout",
    "html_instead_of_data",
    "http_429",
    "http_client_error",
    "http_error",
    "http_other_status",
    "http_protocol_error",
    "http_server_error",
    "incomplete_read",
    "intent_forged",
    "intent_unreadable",
    "invalid_archive_structure",
    "invalid_content_length",
    "invalid_document_structure",
    "invalid_gzip_signature",
    "invalid_json",
    "invalid_pdf_structure",
    "invalid_xls_signature",
    "json_decode",
    "json_inspection_size_limit",
    "keys_not_enabled",
    "missing_key",
    "network",
    "not_enough_disk_space",
    "os_error",
    "pagination_limit_before_termination",
    "partial_http_response",
    "payload_differs_after_storage",
    "permission",
    "registry_contract",
    "retryable_request",
    "size_limit",
    "source_held",
    "spec_incomplete",
    "storage_contract",
    "text_decode",
    "timeout",
    "unexpected_signed_response_media_type",
    "unexpected_text_payload",
    "validation",
)
FAILURE_EVIDENCE_NOT_ATTEMPTED = ("keyed_not_attempted", "paused_not_attempted")
FAILURE_EVIDENCE_CODES = (
    *(f"evidence_{name}" for name in (*FAILURE_EVIDENCE_CHECKS, *FAILURE_EVIDENCE_UNIT_REASONS, *FAILURE_EVIDENCE_NOT_ATTEMPTED)),
    "evidence_other",
)
# What this reader names a code of a line or a stored record that it does not know (the writer's, which a test keeps equal), so that a line written before the
# reader was refreshed, or an end record that a later reader wrote, keeps the codes that are known. Only a name of the shape of a code is named, not free text.
FAILURE_UNKNOWN_CODE = "unknown_code"
FAILURE_CODE_SHAPE = re.compile(r"[a-z][a-z0-9_]{0,63}")
FAILURE_CODES = (
    *FAILURE_STARTUP_CODES,
    *FAILURE_CAPACITY_CODES,
    *FAILURE_ERROR_CODES,
    *FAILURE_CONTAINER_CODES,
    *FAILURE_TRAINING_CODES,
    *FAILURE_PUBLISHER_CODES,
    *FAILURE_EVIDENCE_CODES,
    FAILURE_UNKNOWN_CODE,
)
FAILURE_LINE_FACTS = ("available", "engine_floor", "headroom", "memory", "sibling_reserve", "siblings", "spill_floor", "spill_free")
FAILURE_FACTS = (*FAILURE_LINE_FACTS, "exit_code")
# The fixed figures and the ranges of the facts (the writer's, which a test keeps equal). A refusal of the capacity module is fixed by its memory and its
# count of other containers, so a fact is accepted only for its code, in its range and consistent with the others.
FAILURE_ENGINE_FLOOR = 2 * GIB
FAILURE_SPILL_FLOOR = GIB
FAILURE_SIBLING_RESERVE = 256 * (1 << 20)
FAILURE_HEADROOM_FLOOR = GIB
FAILURE_HEADROOM_PERCENT = 6
FAILURE_SPILL_SHARE_PERCENT = 60
FAILURE_MAX_SIBLINGS = 10
FAILURE_RANGES = {
    "available": (-(1 << 44), FAILURE_ENGINE_FLOOR - 1),
    "engine_floor": (FAILURE_ENGINE_FLOOR, FAILURE_ENGINE_FLOOR),
    "exit_code": (1, 255),
    "headroom": (FAILURE_HEADROOM_FLOOR, 1 << 44),
    "memory": (1 << 20, 1 << 44),
    "sibling_reserve": (0, FAILURE_MAX_SIBLINGS * FAILURE_SIBLING_RESERVE),
    "siblings": (0, FAILURE_MAX_SIBLINGS),
    "spill_floor": (FAILURE_SPILL_FLOOR, FAILURE_SPILL_FLOOR),
    "spill_free": (0, 1 << 50),
}
FAILURE_ENGINE_FACTS = frozenset({"memory", "headroom", "siblings", "sibling_reserve", "available", "engine_floor"})
FAILURE_SPILL_FACTS = frozenset({"spill_free", "spill_floor"})
FAILURE_BYTE_FACTS = ("available", "engine_floor", "headroom", "memory", "sibling_reserve", "spill_floor", "spill_free")
# Where a stored record came from: the phase's own line (``job``), the state of the task alone (``task``) or the guard that reported its own time limit
# (``guard``).
FAILURE_SOURCES = ("job", "task", "guard")
FAILURE_TEMPLATES = {
    **{code: code.replace("_", " ") for code in FAILURE_CODES},
    "capacity_engine_floor": (
        "only {available_gib} GiB is left for the engines, below the floor of {engine_floor_gib} GiB (memory {memory_gib} GiB, headroom {headroom_gib} GiB, "
        "{siblings} other containers)"
    ),
    "capacity_spill_floor": "only {spill_free_gib} GiB is free for the spill, below the floor of {spill_floor_gib} GiB",
    "capacity_memory_unreadable": "the memory of the container cannot be read",
    "capacity_cpu_unreadable": "the CPU count of the container cannot be read",
    "capacity_file_garbled": "a capacity file of the container cannot be read as a number",
    "capacity_override_invalid": "an explicit capacity override is not understood",
    "capacity_profile_unknown": "the capacity profile is unknown",
    "guard_timeout": "the guard stopped the task at its time limit",
    "phase_failed": "the phase failed (exit code {exit_code})",
    "phase_stopped": "the container was stopped by ECS (exit code {exit_code})",
    "dbt_target_not_executed": "the dbt target check was not executed because the task capacity could not be derived",
    "nothing_fitted": "no requested type was fitted",
    "unknown_code": "a code that this reader does not know",
    "publisher_launch_refused": "the launch of the publisher was refused",
    "publisher_bootstrap_missing": "the capture root has no bootstrap run record",
    "publisher_original_run_missing": "the original run of the retry has no run record",
    "publisher_inputs_refused": "the inputs of the publisher were refused",
    **{f"evidence_{name}": f"a unit did not complete: {name.replace('_', ' ')}" for name in FAILURE_EVIDENCE_UNIT_REASONS},
    "evidence_versions_changed": "a stored version was removed, replaced or added that the run did not record",
    "evidence_write_not_listed": "a write that the run recorded is not in the storage listing",
    "evidence_counters_differ": "the counters of the run record differ from its writes, or from the intents in the storage listing",
    "evidence_record_unverified": "a stored completion record does not verify",
    "evidence_intent_problem": "an intent does not read or is missing, or the newest record of a claimed reversion is not the reversion record of this run",
    "evidence_completion_count": "a completed unit does not have exactly one completion record",
    "evidence_skip_unproven": (
        "the skip counters differ from the skipped units, a unit skipped as complete has no completion record, "
        "or a unit skipped as recently stale has no stale record from the retry interval"
    ),
    "evidence_manual_unproven": (
        "a manual unit has no seed file and no verified earlier capture, or a manual unit that the run lists as stale or missing has no stale record"
    ),
    "evidence_keyed_not_attempted": "a unit was not attempted because the task holds no keys for its source",
    "evidence_paused_not_attempted": "a unit was not attempted because its source is paused",
    "evidence_other": "a unit did not complete, or the check found a problem, of a kind that has no code",
    **{
        f"{kind}_{status}": f"{kind.upper()} {'was not run' if status == 'not_run' else 'is ' + status.replace('_', ' ')}"
        for kind in FAILURE_TRAINING_TYPES
        for status in FAILURE_TRAINING_STATUSES
    },
}
CONTAINER_REASONS = {
    "CannotStartContainerError": "container_start_error",
    "CannotPullContainerError": "container_pull_error",
    "CannotCreateContainerError": "container_create_error",
    "CannotInspectContainerError": "container_inspect_error",
    "DockerTimeoutError": "container_timeout",
    "ContainerRuntimeTimeoutError": "container_timeout",
    "ContainerRuntimeError": "container_runtime_error",
    "ResourceInitializationError": "container_initialization_error",
    "OutOfMemoryError": "container_out_of_memory",
}


class TaskRefused(Exception):
    """The request cannot succeed as it stands: an unnamed family, a denied call or a refused parameter."""


class TaskUnavailable(Exception):
    """The call failed in a way a later identical call can cure: throttling, a timeout, no capacity. After a timeout or a lost reply a task may exist."""


class SendUnknown(TaskUnavailable):
    """The RunTask call may have reached ECS and its answer is unknown (a timeout, a lost reply, a server error). A task may exist."""


class SendWithheld(Exception):
    """The caller's guard refused the RunTask call just before it was made. Nothing was sent."""


class GuardFailed(Exception):
    """The caller's guard raised ``error`` at the send boundary. Nothing was sent, and the error is the guard's own, not a failure of the call."""

    def __init__(self, error: Exception) -> None:
        super().__init__(str(error))
        self.error = error


class CapacityUnavailable(TaskUnavailable):
    """RunTask answered that the host has no room. The answer is definite: no task was created."""


class MalformedAnswer(ValueError):
    """An AWS answer is not a mapping, lacks a member that the code reads or holds one of another type. The text names the member, never a value."""


def error_code(error: Exception) -> str:
    """The error code that AWS gave when it is text of letters and digits, or the type of any other exception; never a text that can hold a part of an
    answer."""
    response = getattr(error, "response", None)
    details = response.get("Error") if isinstance(response, dict) else None
    code = details.get("Code") if isinstance(details, dict) else None
    return code if isinstance(code, str) and ERROR_CODE.fullmatch(code) else type(error).__name__


def mapping(answer: Any) -> dict[str, Any]:
    """The answer, which must be a mapping."""
    if not isinstance(answer, dict):
        raise MalformedAnswer("the answer is not a mapping")
    return answer


def member[Kind](answer: Any, key: str, kind: type[Kind]) -> Kind:
    """One member that AWS always sends, which must have the type ``kind``. A missing one and ``null`` are never read as an empty one."""
    found = mapping(answer).get(key)
    if not isinstance(found, kind) or (kind is int and isinstance(found, bool)):
        raise MalformedAnswer(f"the answer holds no valid {key}")
    return found


def optional_member[Kind](answer: Any, key: str, kind: type[Kind]) -> Kind | None:
    """One member that AWS leaves out by contract, or None when it is left out. ``null`` is not left out."""
    return member(answer, key, kind) if key in mapping(answer) else None


def members[Kind](answer: Any, key: str, kind: type[Kind]) -> list[Kind]:
    """A list that AWS always sends. One entry of another type refuses the whole list."""
    found = member(answer, key, list)
    if not all(isinstance(item, kind) for item in found):
        raise MalformedAnswer(f"the answer holds no valid {key}")
    return found


def next_token(answer: Any) -> str | None:
    """The token of the next page, or None after the last one: ECS leaves ``nextToken`` out of its last page."""
    token = optional_member(answer, "nextToken", str)
    if token == "":
        raise MalformedAnswer("the answer holds no valid nextToken")
    return token


def body_bytes(answer: Any, limit: int | None = None) -> bytes:
    """The whole body of a ``GetObject`` answer, or its first ``limit`` bytes when it is longer. A caller that needs the whole object asks for one byte more
    than it accepts and refuses an answer of that length. One read with a size can give fewer bytes than it was asked for, also when the connection ended
    early, so the reads go on until one gives none or ``limit`` bytes are held. They are a part of the call: they raise what the client raises."""
    body = mapping(answer).get("Body")
    if body is None or not hasattr(body, "read"):
        raise MalformedAnswer("the answer holds no valid Body")
    pieces: list[bytes] = []
    held = 0
    while limit is None or held < limit:
        piece = body.read() if limit is None else body.read(limit - held)
        if not isinstance(piece, bytes):
            raise MalformedAnswer("the answer holds no valid Body")
        if piece:
            pieces.append(piece)
            held += len(piece)
        if limit is None or not piece:
            break
    return b"".join(pieces)


def refused(error: Exception) -> bool:
    """Whether the service refused the request, so that it changed nothing: an error answer that is no server error."""
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 400) if isinstance(error, ClientError) else None
    return type(status) is int and 300 <= status < 500


def refusal_code(error: Exception) -> str:
    """The code of a confirmed refusal, or an empty text. The same code in a server error proves nothing: the request may have been carried out."""
    return error_code(error) if refused(error) else ""


class EcsClient(Protocol):
    """The boto3 ECS client calls the adapter makes."""

    def run_task(self, **arguments: Any) -> dict[str, Any]: ...

    def describe_tasks(self, **arguments: Any) -> dict[str, Any]: ...

    def stop_task(self, **arguments: Any) -> dict[str, Any]: ...

    def list_tasks(self, **arguments: Any) -> dict[str, Any]: ...


@runtime_checkable
class DefinitionClient(Protocol):
    """The boto3 ECS client call that reads a task definition. Only the launch library's preflight needs it, so it is not part of ``EcsClient``."""

    def describe_task_definition(self, **arguments: Any) -> dict[str, Any]: ...


class LogsClient(Protocol):
    """The boto3 CloudWatch Logs client call the adapter makes."""

    def get_log_events(self, **arguments: Any) -> dict[str, Any]: ...


@dataclass(frozen=True)
class FamilyNames:
    """The task definition family of each job, ``<project>_job_<job>_host_<environment>``: ``prefix`` is ``<project>_job_`` and ``suffix`` is
    ``_host_<environment>``. The one place that builds a family name from a job or reads the job back from a family name."""

    prefix: str
    suffix: str

    @classmethod
    def deployment(cls, project: str, environment: str) -> FamilyNames:
        """The family names of one project and environment."""
        return cls(f"{project}_job_", f"_host_{environment}")

    def of(self, job: str) -> str:
        """The family that runs the job."""
        return f"{self.prefix}{job}{self.suffix}"

    def job_of(self, family: str) -> str | None:
        """The job that the family runs, or None when the family is no job family of this project and environment: another prefix or suffix (another
        project, another environment, the old name order, text after the environment) or a middle that is no job name. A middle with the word ``job`` or
        ``host`` is refused, because it would also read as the family of a project or environment whose name extends this one."""
        if not family.startswith(self.prefix) or not family.endswith(self.suffix):
            return None
        job = family[len(self.prefix) : len(family) - len(self.suffix)]
        return job if JOB_NAME.fullmatch(job) and not RESERVED_JOB_WORDS & set(job.split("_")) else None


@dataclass(frozen=True)
class EcsSettings:
    """Where a job runs. ``names`` gives the family of each job, so a job named ``train`` runs the definition ``names.of("train")`` on the capacity
    provider ``host_capacity_provider``. An empty provider refuses every start."""

    cluster: str
    names: FamilyNames
    project_tag: str
    log_group: str
    families: frozenset[str]
    host_capacity_provider: str


@dataclass(frozen=True)
class TaskFound:
    """A task found by its identity. ``created_at`` is the time ECS created it, in epoch seconds, or None when ECS gave none."""

    arn: str
    created_at: float | None


@dataclass(frozen=True)
class TaskReport:
    """One task's state. ``exit_code`` is set once the task ended. ``containers`` pairs each container with its exit code, or None when it never ran.
    ``reasons`` pairs a container with the code (``container_reason_code``) of the reason ECS gives for it, for the containers that have one. ``stop_code``
    and ``reason`` are ECS's stop code and stopped reason of a task that ended: for a stop by a StopTask call, ``USER_STOP`` and the reason of that call."""

    state: str
    exit_code: int | None
    reason: str
    containers: tuple[tuple[str, int | None], ...] = ()
    reasons: tuple[tuple[str, str], ...] = ()
    stop_code: str = ""


def client_config() -> Config:
    """Every cloud call ends after 5 seconds to connect and 10 to read, with two retries."""
    return Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2, "mode": "standard"})


def send_config() -> Config:
    """The RunTask client: the same limits and one attempt per call, with no SDK retry (``total_max_attempts`` 1, which botocore takes over a
    ``max_attempts`` from the environment or the config file). The caller owns every repeat, each behind its own guard."""
    return Config(connect_timeout=5, read_timeout=10, retries={"total_max_attempts": 1, "mode": "standard"})


def sends_once(client: Any) -> bool:
    """True when a botocore client makes one attempt per call. A stand-in without the SDK's client metadata has no retry handler."""
    config = getattr(getattr(client, "meta", None), "config", None)
    if config is None:
        return True
    return bool((getattr(config, "retries", None) or {}).get("total_max_attempts") == 1)


def scrub(text: str) -> str:
    """A reason without ARNs or account numbers, at most 200 characters."""
    return ACCOUNT.sub("[account]", ARN.sub("[arn]", text))[:REASON_LIMIT]


def facts_fit(codes: Sequence[str], facts: Mapping[str, object], *, stored: bool) -> bool:
    """Whether the facts belong to the codes and are what a refusal of the capacity module can produce (the writer's ``facts_fit``, kept equal by a test):
    only the facts of the capacity codes present, and the exit code in a stored record, each an integer in its range, and the figures of a refusal consistent
    with the fixed floors."""
    allowed = FAILURE_FACTS if stored else FAILURE_LINE_FACTS
    for name, value in facts.items():
        low, high = FAILURE_RANGES.get(name, (1, 0))
        if name not in allowed or type(value) is not int or not low <= value <= high:
            return False
    figures: dict[str, int] = {name: value for name, value in facts.items() if isinstance(value, int)}
    need: set[str] = set()
    if "capacity_engine_floor" in codes:
        need |= FAILURE_ENGINE_FACTS
    if "capacity_spill_floor" in codes:
        need |= FAILURE_SPILL_FACTS
    if {name for name in figures if name != "exit_code"} != need:
        return False
    if "capacity_engine_floor" in codes:
        memory, siblings = figures["memory"], figures["siblings"]
        headroom = max(FAILURE_HEADROOM_FLOOR, memory * FAILURE_HEADROOM_PERCENT // 100)
        reserve = siblings * FAILURE_SIBLING_RESERVE
        expected = (headroom, reserve, memory - headroom - reserve)
        if (figures["headroom"], figures["sibling_reserve"], figures["available"]) != expected or figures["available"] >= FAILURE_ENGINE_FLOOR:
            return False
    return not ("capacity_spill_floor" in codes and figures["spill_free"] * FAILURE_SPILL_SHARE_PERCENT // 100 >= FAILURE_SPILL_FLOOR)


def closed_failure(record: object, *, stored: bool) -> dict[str, Any] | None:
    """The record when it fits the closed form exactly, else None. A line of a job has the keys v, phase, codes and facts. A stored record adds the container
    (a name of the phase list) and its source. Every value is a number or a name of a fixed list, so no text can pass: a code that is not on the list, but has
    the shape of one, is kept as ``unknown_code`` (once, at the place of the first), and its name is dropped."""
    keys = {"v", "phase", "codes", "facts", "container", "source"} if stored else {"v", "phase", "codes", "facts"}
    if not isinstance(record, dict) or set(record) != keys or type(record["v"]) is not int or record["v"] != FAILURE_VERSION:
        return None
    codes, facts = record["codes"], record["facts"]
    named = (
        isinstance(codes, list)
        and 1 <= len(codes) <= FAILURE_MAX_CODES
        and len(set(map(str, codes))) == len(codes)
        and all(isinstance(code, str) and (code in FAILURE_CODES or FAILURE_CODE_SHAPE.fullmatch(code) is not None) for code in codes)
    )
    known = list(dict.fromkeys(code if code in FAILURE_CODES else FAILURE_UNKNOWN_CODE for code in codes)) if named else []
    valid = (
        record["phase"] in FAILURE_PHASES
        and named
        and isinstance(facts, dict)
        and facts_fit(known, facts, stored=stored)
        and (not stored or (record["container"] in FAILURE_PHASES and record["source"] in FAILURE_SOURCES))
    )
    if not valid or not isinstance(record["phase"], str):
        return None
    return {key: (known if key == "codes" else dict(record[key]) if key == "facts" else record[key]) for key in sorted(keys)}


def reject_constant(_name: str) -> None:
    raise ValueError("a constant that is not JSON")


def parse_failure_line(line: str) -> dict[str, Any] | None:
    """The closed record that one log line holds, or None for any other line (free text, a record with another key, a name that has not the shape of a code, a
    text value). A name of the shape of a code that is not listed is kept as ``unknown_code``."""
    if not line.startswith(FAILURE_MARKER) or len(line) > FAILURE_MAX_LINE:
        return None
    try:
        found = json.loads(line[len(FAILURE_MARKER) :], parse_constant=reject_constant)
    except ValueError:
        return None
    return closed_failure(found, stored=False)


def failure_from_tail(tail: str) -> dict[str, Any] | None:
    """The last closed record in a log tail. A line that is not one is skipped and never repaired, and no other line is read."""
    for item in reversed(tail.splitlines()):
        found = parse_failure_line(item)
        if found is not None:
            return found
    return None


def stored_failure(record: object) -> dict[str, Any]:
    """The record of an end record, checked against the closed form again. Anything else raises ``ValueError``."""
    found = closed_failure(record, stored=True)
    if found is None:
        raise ValueError("the failure record is not in the closed form")
    return found


def container_reason_code(text: object) -> str:
    """The code for the reason ECS gives for a container, from its leading error name alone. An empty reason has no code, and a name that is not listed is
    ``container_reason_other``. The rest of the text is never read."""
    if not isinstance(text, str) or not text.strip():
        return ""
    match = re.match(r"[A-Za-z]+", text.strip())
    return CONTAINER_REASONS.get(match.group(0), "container_reason_other") if match else "container_reason_other"


def render_failure(record: Mapping[str, Any]) -> str:
    """The message of a stored record, from the fixed templates and its own numbers."""
    facts = record["facts"]
    values: dict[str, str] = {name: str(value) for name, value in facts.items()}
    values.update({f"{name}_gib": f"{facts[name] / GIB:.2f}" for name in FAILURE_BYTE_FACTS if name in facts})
    shown = "; ".join(FAILURE_TEMPLATES[code].format_map(defaultdict(lambda: "?", values)) for code in record["codes"])
    return f"phase {record['phase']} failed in container {record['container']}: {shown}"


def end_reason(end: Mapping[str, Any] | None) -> str:
    """The reason of an end record, and the only text of it that is shown (the Airflow error, a log, a summary) or copied (a cancel, a retry, a settle). An end
    record keeps its failure as a closed failure record and also as free text, and a text of an older or a later writer may differ from the record that this
    reader checks. A record that holds a closed failure record therefore has its reason derived from that record (validated again, so a code that this reader
    does not list reads as ``unknown_code``) and never from its free text. Only a record with no closed failure record (a cancel, a timeout, a close without a
    task, a record of an older writer) gives its stored ``reason``. None has an empty reason."""
    if end is None:
        return ""
    if "failure" in end:
        return render_failure(stored_failure(end["failure"]))
    return str(end["reason"])


def classify(error: Exception) -> Exception:
    """A failed call or a malformed answer as the adapter's transient or permanent refusal."""
    if isinstance(error, ClientError):
        code = error_code(error)
        return TaskRefused(code) if refused(error) and code not in TRANSIENT_CODES else TaskUnavailable(code)
    return TaskUnavailable(str(error) if isinstance(error, MalformedAnswer) else type(error).__name__)


def asked(call: Callable[..., Any], **arguments: Any) -> Any:
    """The answer of one client call. Whatever the client raises is the adapter's own refusal."""
    try:
        return call(**arguments)
    except Exception as error:
        raise classify(error) from None


@contextlib.contextmanager
def answered() -> Iterator[None]:
    """The checks of one answer. An answer that is not in the form that the caller reads is the adapter's own refusal: it proves nothing about a task."""
    try:
        yield
    except MalformedAnswer as error:
        raise classify(error) from None


class EcsAdapter:
    """One ECS cluster's task calls for the launcher. ``sender`` is the client RunTask goes through, ``ecs`` when not given. It must make one
    attempt per call, else the adapter refuses to be built."""

    def __init__(self, ecs: EcsClient, logs: LogsClient, settings: EcsSettings, sender: EcsClient | None = None) -> None:
        self.ecs = ecs
        self.logs = logs
        self.settings = settings
        self.sender = ecs if sender is None else sender
        self.at_send: contextvars.ContextVar[Callable[[], None] | None] = contextvars.ContextVar("at_send", default=None)
        events = getattr(getattr(self.sender, "meta", None), "events", None)
        if events is not None:
            # First, so that nothing that answers the send runs before the guard; botocore runs this after signing and any credential refresh.
            events.register_first("before-send.ecs.RunTask", self.check_at_send, unique_id=f"hai-send-guard-{id(self)}")
        if not sends_once(self.sender):
            raise ValueError(
                "the RunTask client must make one attempt per call (build it with send_config): an SDK retry would send again after the caller's guard "
                "and could hide the lost reply of a request that created a task"
            )

    def check_at_send(self, **_: Any) -> None:
        """The guard of the call in progress, run by the SDK right before the request leaves; a refusal stops the call and nothing is sent."""
        guard = self.at_send.get()
        if guard is not None:
            guard()

    def send(self, guard: Callable[[], None] | None, arguments: dict[str, Any]) -> dict[str, Any]:
        """RunTask with ``guard`` run again at the SDK's send boundary. A client without SDK events (a stand-in) is guarded by the call before it only."""
        if guard is None:
            return self.sender.run_task(**arguments)
        refused: list[Exception] = []

        def at_send() -> None:
            try:
                guard()
            except Exception as error:
                refused.append(error)
                raise

        token = self.at_send.set(at_send)
        try:
            return self.sender.run_task(**arguments)
        except Exception:
            if refused:
                raise GuardFailed(refused[0]) from None
            raise
        finally:
            self.at_send.reset(token)

    @classmethod
    def from_session(cls, session: Any, settings: EcsSettings) -> EcsAdapter:
        """The adapter over a boto3 session: reads with ``client_config`` and RunTask through its own client with ``send_config``."""
        return cls(
            session.client("ecs", config=client_config()),
            session.client("logs", config=client_config()),
            settings,
            sender=session.client("ecs", config=send_config()),
        )

    @staticmethod
    def identity(key: str) -> str:
        """The ECS ``startedBy`` value of the task started for ``key``: the same on every start, so the task can be found again after a lost reply."""
        return f"hai-{hashlib.sha256(key.encode()).hexdigest()[:40]}"

    def find(self, key: str) -> str | None:
        """The ARN of the running task started for ``key``, or None when ECS lists none. A failed listing raises, so the caller keeps the question open."""
        running = self.running(startedBy=self.identity(key))
        return running[0] if running else None

    def page(self, token: str | None, **wanted: str) -> tuple[list[str], str | None]:
        """One page of the task listing: its ARNs and the token of the next page."""
        found = asked(self.ecs.list_tasks, cluster=self.settings.cluster, **wanted, **({"nextToken": token} if token else {}))
        with answered():
            return members(found, "taskArns", str), next_token(found)

    def running(self, **wanted: str) -> list[str]:
        """The first page of the listing of running tasks that names a task, or an empty list after the last page. An empty page that names a next one does
        not show that no task runs."""
        token: str | None = None
        for _ in range(STOPPED_PAGES):
            arns, token = self.page(token, **wanted)
            if arns or token is None:
                return arns
        raise TaskUnavailable("running_task_listing_too_long")

    def described(self, arns: list[str]) -> list[dict[str, Any]]:
        """The tasks that ECS describes for the ARNs."""
        found = asked(self.ecs.describe_tasks, cluster=self.settings.cluster, tasks=arns)
        with answered():
            return members(found, "tasks", dict)

    def all_described(self, arns: list[str]) -> dict[str, dict[str, Any]]:
        """The description of each listed task by its ARN. A task that ECS does not describe (it can forget one between the two calls) could be any task, so a
        reply without it proves nothing and raises."""
        found = self.described(arns)
        with answered():
            tasks = {member(task, "taskArn", str): task for task in found}
        if set(arns) - set(tasks):
            raise TaskUnavailable("listed_task_not_described")
        return {arn: tasks[arn] for arn in arns}

    def unstopped(self, definition: str) -> list[str]:
        """The ARNs of the tasks of a task definition family that ECS does not show STOPPED: every task it lists with desired status RUNNING (pending or
        running), and every task with desired status STOPPED whose last status is not STOPPED yet (a stopping task still runs its containers). A failed or
        unfinished listing, or a describe reply that leaves a listed task out, raises: neither is evidence that the family is idle."""
        busy = self.running(family=definition)
        if busy:
            return busy
        token: str | None = None
        for _ in range(STOPPED_PAGES):
            arns, token = self.page(token, family=definition, desiredStatus=STOPPED)
            for start in range(0, len(arns), DESCRIBE_BATCH):
                tasks = self.all_described(arns[start : start + DESCRIBE_BATCH])
                with answered():
                    busy += [arn for arn, task in tasks.items() if member(task, "lastStatus", str) != STOPPED]
            if token is None:
                return busy
        raise TaskUnavailable("stopped_task_listing_too_long")

    def lookup(self, key: str, definition: str) -> TaskFound | None:
        """The task started for ``key`` in any state ECS still lists: running first, then stopped (ECS keeps a stopped task for about an hour), so a task that
        ended before the caller looked is found too. None means no listed task carries the identity. A failed or unfinished listing raises.
        ``definition`` is the task definition family of the key's task: the stopped listing names it, so only that family's tasks are described (a role may
        describe only the tasks of the families it starts)."""
        started_by = self.identity(key)
        running = self.running(startedBy=started_by)
        if running:
            found = self.described([running[0]])
            return TaskFound(running[0], self.created_at(found[0]) if found else None)
        token: str | None = None
        for _ in range(STOPPED_PAGES):
            arns, token = self.page(token, desiredStatus=STOPPED, family=definition)
            for start in range(0, len(arns), DESCRIBE_BATCH):
                tasks = self.all_described(arns[start : start + DESCRIBE_BATCH])
                with answered():  # ECS leaves startedBy out of a task that was started without one
                    mine = [arn for arn, task in tasks.items() if optional_member(task, "startedBy", str) == started_by]
                if mine:
                    return TaskFound(mine[0], self.created_at(tasks[mine[0]]))
            if token is None:
                return None
        raise TaskUnavailable("stopped_task_listing_too_long")

    @staticmethod
    def created_at(task: Mapping[str, Any]) -> float | None:
        """The time ECS created the task, or None: ECS leaves ``createdAt`` out while it has none."""
        with answered():
            created = optional_member(task, "createdAt", datetime)
        return None if created is None else created.timestamp()

    def definition(self, family: str) -> str:
        """The task definition that runs the family."""
        return self.settings.names.of(family)

    def is_revision(self, family: str, arn: str) -> bool:
        """True when ``arn`` names one revision of the task definition that runs the family."""
        return re.fullmatch(rf"arn:aws[a-z-]*:ecs:[a-z0-9-]+:[0-9]{{12}}:task-definition/{re.escape(self.definition(family))}:[1-9][0-9]*", arn) is not None

    def task_definition(self, family: str) -> dict[str, Any]:
        """The latest active revision of the task definition that runs the family, as ECS describes it: a family name without a revision names that
        revision. A failed call raises ``TaskUnavailable`` or ``TaskRefused``, a reply without a task definition ``TaskUnavailable``."""
        if family not in self.settings.families:
            raise TaskRefused("family_not_named")
        if not isinstance(self.ecs, DefinitionClient):
            raise TaskRefused("task_definition_reader_missing")
        found = asked(self.ecs.describe_task_definition, taskDefinition=self.definition(family))
        with answered():
            return dict(member(found, "taskDefinition", dict))

    def placement(self) -> dict[str, Any]:
        """The ``RunTask`` arguments that place the task on the host capacity provider. A refusal comes before any cloud call."""
        if not self.settings.host_capacity_provider:
            raise TaskRefused("host_provider_not_set")
        return {"capacityProviderStrategy": [{"capacityProvider": self.settings.host_capacity_provider, "weight": 1}]}

    def start(
        self,
        family: str,
        key: str,
        environment: Mapping[str, Mapping[str, str]],
        guard: Callable[[], None] | None = None,
        revision: str | None = None,
    ) -> str:
        """Run the family's task once for ``key`` and return its ARN. ``environment`` maps a container name to the variables it receives. The task has no
        security group: the host firewall bounds it. ``guard`` runs immediately before the RunTask call, after the discovery of a running task, and raises
        ``SendWithheld`` to stop the call. The call is one request with no SDK retry. A RunTask call that may have been sent and has no answer raises
        ``SendUnknown``. ``revision``, when given, is the ARN of the one revision of the family's definition to run, in place of its latest active revision."""
        if family not in self.settings.families:
            raise TaskRefused("family_not_named")
        if revision is not None and not self.is_revision(family, revision):
            raise TaskRefused("revision_not_of_family")
        where = self.placement()
        digest = hashlib.sha256(key.encode()).hexdigest()
        started_by = self.identity(key)
        running = self.running(startedBy=started_by)
        if running:
            return running[0]
        if guard is not None:
            guard()
        request = dict(
            cluster=self.settings.cluster,
            taskDefinition=revision if revision is not None else self.definition(family),
            count=1,
            **where,
            overrides={
                "containerOverrides": [
                    {"name": name, "environment": [{"name": variable, "value": value} for variable, value in values.items()]}
                    for name, values in environment.items()
                ]
            },
            propagateTags="TASK_DEFINITION",
            enableECSManagedTags=True,
            tags=[{"key": "Project", "value": self.settings.project_tag}, {"key": "HaiJob", "value": family}],
            startedBy=started_by,
            clientToken=digest,
        )
        try:
            reply = self.send(guard, request)
        except GuardFailed as failed:
            raise failed.error from None
        except Exception as error:
            failure = classify(error)
            if isinstance(failure, TaskUnavailable):
                raise SendUnknown(str(failure)) from None
            raise failure from None
        try:
            tasks = members(reply, "tasks", dict)
            if tasks:
                return member(tasks[0], "taskArn", str)
            reasons = " ".join(optional_member(item, "reason", str) or "" for item in members(reply, "failures", dict))
        except MalformedAnswer as error:
            raise SendUnknown(str(error)) from None
        if re.search(r"capacity|RESOURCE:|AGENT", reasons, re.IGNORECASE):
            raise CapacityUnavailable(scrub(reasons))
        raise TaskRefused(scrub(reasons) or "no_task_started")

    def poll(self, task_arn: str) -> TaskReport:
        """The task's state now. A task counts as passed only when every one of its containers exited 0, except the guard of a layer task: ECS stops the guard
        when the last phase ends, so its exit code says nothing about the job, and a failed phase fails the job with the phase's own code. A reply that
        describes no task, or has no task list, raises ``TaskUnavailable``: ECS documents no guarantee that it describes a task it created, so such a reply
        says nothing about how the task is doing, and every caller keeps the task unresolved."""
        tasks = self.described([task_arn])
        if not tasks:
            raise TaskUnavailable("task_not_described")
        task = tasks[0]
        with answered():
            status = member(task, "lastStatus", str)
            if status != STOPPED:
                return TaskReport("pending" if status in PENDING_STATUSES else "stopping" if status in STOPPING_STATUSES else "running", None, "")
            # ECS leaves out the containers of a task that had none, the exit code of a container that never ran, a reason it does not have and the stop code.
            listed = members(task, "containers", dict) if "containers" in task else []
            containers = tuple((member(item, "name", str), optional_member(item, "exitCode", int)) for item in listed)
            why = [(member(item, "name", str), optional_member(item, "reason", str)) for item in listed]
            reason = scrub(optional_member(task, "stoppedReason", str) or "")
            stop_code = optional_member(task, "stopCode", str) or ""
        reasons = tuple((name, code) for name, text in why if (code := container_reason_code(text)))
        codes = [code for name, code in containers if name != GUARD]
        if codes and all(code == 0 for code in codes):
            return TaskReport("succeeded", 0, reason, containers, reasons, stop_code)
        failing = next((code for code in codes if code not in (0, None)), None)
        fallback = USER_STOP_CODE if stop_code == USER_STOP else NO_EXIT_CODE
        return TaskReport("failed", failing if failing is not None else fallback, reason, containers, reasons, stop_code)

    def stop(self, task_arn: str, reason: str) -> None:
        """Ask ECS to stop the task. A task that already ended is not an error. The answer is not read: the caller polls the task until it has ended."""
        try:
            self.ecs.stop_task(cluster=self.settings.cluster, task=task_arn, reason=reason[:100])
        except Exception as error:
            if isinstance(error, ClientError) and refused(error) and "not found" in str(error.response.get("Error", {}).get("Message", "")).lower():
                return
            raise classify(error) from None

    def tail(self, task_arn: str, container: str, stream_prefix: str, lines: int) -> str:
        """The last ``lines`` log lines of one container, or nothing while its stream does not exist."""
        stream = f"{stream_prefix}/{container}/{task_arn.rsplit('/', 1)[-1]}"
        try:
            found = self.logs.get_log_events(logGroupName=self.settings.log_group, logStreamName=stream, limit=lines, startFromHead=False)
        except Exception as error:
            if refusal_code(error) == "ResourceNotFoundException":
                return ""
            raise classify(error) from None
        with answered():
            return "\n".join(member(event, "message", str) for event in members(found, "events", dict))
