"""The closed failure record that a host job writes when its phase fails.

A failed phase writes one line, ``phase_failure: {json}``, as its last line. The record has exactly four keys: ``v`` (1), ``phase`` (a name from ``PHASES``),
``codes`` (one to eight names from ``CODES``) and ``facts`` (numbers under the names of ``FACTS``: the capacity figures of a refusal and an exit code). It holds
no stderr, no exception text and no log line, so no job value, credential, bucket name or location can reach it. A number is data too, so the facts are only the
capacity figures of a refusal that the capacity module measured (``measured``), each in its own range and consistent with the others; a job's own exception can
carry none, and the exit code is added by the launcher from ECS. A failure of a class that has no code of its own is the one safe code ``unexpected_error``.
A training run that fitted none of its types tags its error with ``nothing_fitted_codes``: the code of the run and the status of each type.
A publisher run whose evidence check found problems tags its error with ``check_error`` and ``evidence_codes``: the code of each fixed reason a unit did
not complete and of each sort of problem of the check, and ``evidence_other`` for any other. A refused launch of the publisher names its reason with one of
``PUBLISHER_CODES``.

The launcher reads the line from the log of the failing container (``orchestration.ecs_adapter.parse_failure_line``, the reader, which the Airflow image holds
and this module is not part of), validates it against the same lists, adds the container identity and keeps it in the end record of the launch. A code that
the reader does not know but that has the shape of one becomes ``unknown_code``, so a job that writes a code before the reader holds it still names its other
codes. A message for a person is rendered from fixed templates. ``tests/test_phase_failure.py`` keeps the lists of the two modules equal.
``resource_peaks.recorded``, which every ECS job entry point runs through, writes a generic record for a failed job that wrote none."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any, TextIO

MARKER = "phase_failure: "
VERSION = 1
MAX_CODES = 8
MAX_LINE = 2000
PHASES = (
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
# The findings of the host job startup check that can fail (scripts.infrastructure.startup_check).
STARTUP_CODES = (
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
# The refusals of the task capacity (scripts.lakehouse.task_capacity).
CAPACITY_CODES = (
    "capacity_cpu_unreadable",
    "capacity_engine_floor",
    "capacity_file_garbled",
    "capacity_memory_unreadable",
    "capacity_override_invalid",
    "capacity_profile_unknown",
    "capacity_spill_floor",
)
# One safe category for each kind of error that a job entry point names, and the two states of a task: a phase that failed with no code of its own, and a
# container that ECS stopped with SIGTERM when another one failed.
ERROR_CODES = (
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
# What ECS says of a container that never ran or never exited (the launcher derives these from the container status, never from the text of its reason).
CONTAINER_CODES = (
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
# What a training run reports when it fitted none of its requested types (``scripts.training.aws_run``): the run itself and one code for the status of each
# unfitted type. The names are closed like every other code, so the record states the reason and the statuses without a number or a text. A test keeps the
# types and the statuses equal to the training contract and the model slots.
TRAINING_TYPES = tuple(f"hai_{number}" for number in range(1, 7))
TRAINING_STATUSES = ("not_converged", "not_estimable", "not_run")
TRAINING_CODES = ("nothing_fitted", *(f"{kind}_{status}" for kind in TRAINING_TYPES for status in TRAINING_STATUSES))
# Why a publisher launch is refused before any request (``scripts.acquisition.publisher_run``).
PUBLISHER_CODES = ("publisher_bootstrap_missing", "publisher_inputs_refused", "publisher_launch_refused", "publisher_original_run_missing")
# What the evidence check of a publisher run reports (``scripts.acquisition.capture_mode.check_run``). A problem of the check carries the fixed name of its sort
# (``EVIDENCE_CHECKS``, in the order of a record: a change in the stored data comes first). A unit that did not complete carries its recorded reason, and a
# unit that was not attempted the name of its list. A test keeps the reasons equal to those that capture mode and the transport set.
EVIDENCE_CHECKS = (
    "versions_changed",
    "write_not_listed",
    "counters_differ",
    "record_unverified",
    "intent_problem",
    "completion_count",
    "skip_unproven",
    "manual_unproven",
)
EVIDENCE_UNIT_REASONS = (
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
EVIDENCE_NOT_ATTEMPTED = ("keyed_not_attempted", "paused_not_attempted")
EVIDENCE_CODES = (*(f"evidence_{name}" for name in (*EVIDENCE_CHECKS, *EVIDENCE_UNIT_REASONS, *EVIDENCE_NOT_ATTEMPTED)), "evidence_other")
# The transport's failure codes that are class names, and the HTTP status classes: no status number reaches a record.
EVIDENCE_ALIASES = {
    "CaptureError": "capture_contract",
    "ConnectionResetError": "connection_reset",
    "HTTPError": "http_error",
    "OSError": "os_error",
    "TimeoutError": "timeout",
    "URLError": "network",
}
HTTP_STATUS = re.compile(r"http_([0-9])[0-9]{2}")
HTTP_CLASSES = {"4": "http_client_error", "5": "http_server_error"}
# What a reader names a code of a line that it does not know (a reader refreshed later than the job that wrote the line). A job never writes it.
UNKNOWN_CODE = "unknown_code"
CODES = (*STARTUP_CODES, *CAPACITY_CODES, *ERROR_CODES, *CONTAINER_CODES, *TRAINING_CODES, *PUBLISHER_CODES, *EVIDENCE_CODES, UNKNOWN_CODE)
# The facts a job may write, all capacity figures in bytes except the count of other containers. The exit code is a fact of the stored record only: the launcher
# takes it from ECS.
LINE_FACTS = ("available", "engine_floor", "headroom", "memory", "sibling_reserve", "siblings", "spill_floor", "spill_free")
FACTS = (*LINE_FACTS, "exit_code")
# The fixed figures of the capacity module (scripts.lakehouse.task_capacity), which a test keeps equal.
GIB = 1 << 30
ENGINE_FLOOR = 2 * GIB
SPILL_FLOOR = GIB
SIBLING_RESERVE = 256 * (1 << 20)
HEADROOM_FLOOR = GIB
HEADROOM_PERCENT = 6
SPILL_SHARE_PERCENT = 60
MAX_SIBLINGS = 10  # an ECS task has at most ten containers
# The range of each fact: bytes up to 16 TiB (a spill filesystem up to 1 PiB), a count of other containers, an exit code. A refusal fixes the rest.
RANGES = {
    "available": (-(1 << 44), ENGINE_FLOOR - 1),
    "engine_floor": (ENGINE_FLOOR, ENGINE_FLOOR),
    "exit_code": (1, 255),
    "headroom": (HEADROOM_FLOOR, 1 << 44),
    "memory": (1 << 20, 1 << 44),
    "sibling_reserve": (0, MAX_SIBLINGS * SIBLING_RESERVE),
    "siblings": (0, MAX_SIBLINGS),
    "spill_floor": (SPILL_FLOOR, SPILL_FLOOR),
    "spill_free": (0, 1 << 50),
}
ENGINE_FACTS = frozenset({"memory", "headroom", "siblings", "sibling_reserve", "available", "engine_floor"})
SPILL_FACTS = frozenset({"spill_free", "spill_floor"})
# The class of an error, by the name of any class in its bases, to its category. The text of an error is never read.
ERROR_CLASSES = {
    "BindingError": "binding_error",
    "BronzeError": "bronze_error",
    "CheckError": "check_error",
    "ConfigError": "config_error",
    "DeployRefused": "deploy_refused",
    "DispatchError": "dispatch_error",
    "KeyError": "key_error",
    "OSError": "os_error",
    "PipelineError": "pipeline_error",
    "ProvenanceError": "provenance_error",
    "PublishError": "publish_error",
    "RunRefused": "run_refused",
    "StepError": "step_error",
    "StepFailed": "step_failed",
    "TarError": "archive_error",
    "TypeError": "type_error",
    "ValueError": "value_error",
}


class Measured(dict[str, int]):
    """Facts that the capacity module measured. Only an instance of this class is kept in a record: a job's own exception cannot carry facts."""


def measured(facts: Mapping[str, int]) -> Measured:
    """The listed capacity facts of a measurement, as the one kind of facts that a record keeps."""
    return Measured({name: value for name, value in facts.items() if name in LINE_FACTS and type(value) is int})


def facts_fit(codes: Sequence[str], facts: Mapping[str, object], *, stored: bool) -> bool:
    """Whether the facts belong to the codes and are what a refusal of the capacity module can produce: only the facts of the capacity codes present (and the
    exit code in a stored record), each an integer in its range, and the figures of a refusal consistent with the fixed floors, so that they follow from the
    memory and the count of other containers alone."""
    allowed = FACTS if stored else LINE_FACTS
    for name, value in facts.items():
        low, high = RANGES.get(name, (1, 0))
        if name not in allowed or type(value) is not int or not low <= value <= high:
            return False
    figures: dict[str, int] = {name: value for name, value in facts.items() if isinstance(value, int)}
    need: set[str] = set()
    if "capacity_engine_floor" in codes:
        need |= ENGINE_FACTS
    if "capacity_spill_floor" in codes:
        need |= SPILL_FACTS
    if {name for name in figures if name != "exit_code"} != need:
        return False
    if "capacity_engine_floor" in codes:
        memory, siblings = figures["memory"], figures["siblings"]
        headroom = max(HEADROOM_FLOOR, memory * HEADROOM_PERCENT // 100)
        reserve = siblings * SIBLING_RESERVE
        expected = (headroom, reserve, memory - headroom - reserve)
        if (figures["headroom"], figures["sibling_reserve"], figures["available"]) != expected or figures["available"] >= ENGINE_FLOOR:
            return False
    return not ("capacity_spill_floor" in codes and figures["spill_free"] * SPILL_SHARE_PERCENT // 100 >= SPILL_FLOOR)


def nothing_fitted_codes(statuses: Mapping[str, str]) -> tuple[str, ...]:
    """The codes of a training run that fitted none of its requested types: ``nothing_fitted``, then the status of each unfitted type (``statuses`` maps a type
    such as ``HAI_1`` to its status) in the order of the types. A type or status that is not listed has no code."""
    found = {f"{hai_type.lower()}_{status}" for hai_type, status in statuses.items()}
    return ("nothing_fitted", *(code for code in TRAINING_CODES[1:] if code in found))


def evidence_code(reason: str) -> str:
    """The code of a unit's recorded reason or of a problem's sort. A reason that is not listed, a text with a key or a number in it included, is
    ``evidence_other``. An HTTP status other than 429 is the code of its class, so no number of the run reaches the record."""
    name = EVIDENCE_ALIASES.get(reason, reason)
    status = HTTP_STATUS.fullmatch(name)
    if status is not None and name != "http_429":
        name = HTTP_CLASSES.get(status[1], "http_other_status")
    elif name.startswith("api_validation_"):
        name = "api_validation"
    code = f"evidence_{name}"
    return code if code in EVIDENCE_CODES else "evidence_other"


def evidence_codes(reasons: Iterable[str]) -> tuple[str, ...]:
    """The codes of the reasons and sorts of the problems of an evidence check, each once, in the order of ``EVIDENCE_CODES``."""
    found = {evidence_code(reason) for reason in reasons}
    return tuple(code for code in EVIDENCE_CODES if code in found)


def record(phase: str, codes: Sequence[str], facts: Mapping[str, int] | None = None) -> dict[str, Any]:
    """The closed record of a failure. A phase or code that is not on its list becomes ``unknown`` or ``unexpected_error``. Facts are kept only when they are
    ``measured`` and fit their codes; otherwise the capacity codes that need them are dropped with them."""
    chosen = list(dict.fromkeys(code for code in codes if isinstance(code, str) and code in CODES))[:MAX_CODES]
    kept = dict(facts) if isinstance(facts, Measured) else {}
    if not facts_fit(chosen, kept, stored=False):
        chosen = [code for code in chosen if code not in ("capacity_engine_floor", "capacity_spill_floor")]
        kept = {}
    return {"v": VERSION, "phase": phase if phase in PHASES else "unknown", "codes": chosen or ["unexpected_error"], "facts": kept}


def record_for(phase: str, error: BaseException | None) -> dict[str, Any]:
    """The record of an error: the codes that the error carries (``failure_codes``) and the facts of a capacity refusal (``failure_facts``, kept only when
    measured), else the category of its class, else ``unexpected_error``; no error is a phase that failed with no code of its own. The message of the error is
    never read."""
    if error is None:
        return record(phase, ("phase_failed",))
    tagged = getattr(error, "failure_codes", None)
    codes = (
        tuple(tagged)
        if isinstance(tagged, tuple | list)
        else (next((ERROR_CLASSES[kind.__name__] for kind in type(error).__mro__ if kind.__name__ in ERROR_CLASSES), "unexpected_error"),)
    )
    return record(phase, codes, getattr(error, "failure_facts", None))


def line(found: Mapping[str, Any]) -> str:
    """The failure line of a record, without its line end."""
    return MARKER + json.dumps(found, sort_keys=True, separators=(",", ":"))


def emit(found: Mapping[str, Any], stream: TextIO | None = None) -> None:
    """Write a record on standard error, as the last line of the phase. It is best effort: any fault of the stream, an interrupt included, ends it and never
    reaches the job, whose result it must not change."""
    try:
        target = sys.stderr if stream is None else stream
        target.write(line(found) + "\n")
        target.flush()
    except BaseException:
        return


def emit_error(phase: str, error: BaseException | None, stream: TextIO | None = None) -> None:
    """The record of an error, written like ``emit``: best effort, never raising."""
    try:
        emit(record_for(phase, error), stream)
    except BaseException:
        return


def phase_of(argv: Sequence[str]) -> str:
    """The phase an entry point runs: its first argument when that is a phase name, else the name of its script when that is one, else ``unknown``."""
    if len(argv) > 1 and argv[1] in PHASES:
        return argv[1]
    stem = Path(argv[0]).stem if argv and argv[0] else ""
    return stem if stem in PHASES else "unknown"


class StderrTail:
    """Stands in for standard error while a job runs. Every write goes through, and one fact is kept: whether the job wrote a failure line itself. It keeps no
    text of the job, so the recorder cannot copy any of it."""

    def __init__(self, stream: TextIO) -> None:
        self.stream = stream
        self.marked = False
        self.head = ""

    def write(self, text: str) -> int:
        written = self.stream.write(text)
        for index, part in enumerate(text.split("\n")):
            if index:
                self.settle()
                self.head = ""
            if len(self.head) < len(MARKER):
                self.head = (self.head + part)[: len(MARKER)]
        return written

    def settle(self) -> None:
        if self.head == MARKER:
            self.marked = True

    def finish(self) -> None:
        """Count the text after the last line end as a line."""
        self.settle()
        self.head = ""

    def __getattr__(self, name: str) -> Any:
        return getattr(self.stream, name)
