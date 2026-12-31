"""Start and stop the AWS host control plane for a working session: ``start``, ``refresh``, ``bootstrap``, ``stop``, ``status``, ``session`` and
``first-start-check``, which only reads and refuses unless the first start of a new account can run.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.host_session start``. The profile and region come from ``.env`` through
``load_configuration``. The cluster, the host group, the capacity provider, the service names and the one-shot task families come from the ``terraform output
-json`` of the platform and services stacks. Every AWS call goes through ``AwsCli`` with the project profile. Every wait has a deadline and fails visibly.
Output names no account ID and no ARN, and shows a provider reason only as a fixed category. ``start``, ``refresh`` and ``session`` write the code record with
the data key: ``DATA_KEY_ARN`` when it is set, else the storage output ``data_key_arn``. Without either they are refused before any AWS call.

``refresh`` places new code on a host that is already on, redeploys every service and reloads the online store as
``start`` does. It never changes the desired capacity and never stops the host. The service and one-shot names come from the services state that Terraform
reads in ``infra/services`` (``terraform output`` and ``terraform state pull``), so a local file and a remote backend work alike. With a local file, a
checkout whose copy is older than the applied stack names fewer services than the stack has.
Run ``refresh`` from the checkout that holds the newest services state; ``refresh`` and ``status`` print the serial of the state they read
(``services_state: serial <n>``), and ``refresh`` refuses a name that ECS does not have.

``stop`` lists the running job tasks of the project first, as ``aws_tasks list`` does, and changes nothing while any runs: it refuses, or with
``--wait-seconds N`` polls every 15 seconds until none runs and refuses when the N seconds pass. ``--force-stop`` skips the check. A listing that fails
or cannot be read refuses; it is never read as "no job task is running". Stopping the host ends every task on it; a job launched in the seconds between
the check and the stop loses its task. Its launch stays unresolved, and the next host stop or start that finds the host empty, once its claim is 20 minutes
old, records it as cancelled: a cancelled launch is terminal, so trying again needs a new run.

After the host-off is verified (``stop``, ``stop_after_failure``) and before the capacity is raised when the group already shows 0 desired and no instance
(``host_on``), the session settles the launches that the stopped host leaves behind
(``scripts/infrastructure/host_launch_settle.py``, rule 11 of ``orchestration/ecs_launch.py``): every claimed launch of a catalog job with no end record is
recorded ``cancelled`` when the host group has no instance, ECS lists no ACTIVE container instance and no unstopped task of the job, and the claim is older than
20 minutes. Each launch is reported as a step by run, job and attempt. A settle failure is reported, never stops the host-off or the
start, and the next stop or start repeats the settle.

``session`` is the development command that replaces the hand records of a host session. It runs ``start``, prints the host address, holds the host on for
``--hold-seconds`` (default 3600, at most 43200; Ctrl+C or SIGTERM ends the hold early), runs ``stop`` with ``--stop-wait-seconds`` (default 1800) and writes
one JSON record, ``data/host_session/sessions/session_<UTC time>_<id>.json`` (``--record-folder`` changes the folder). The record holds the phases, the times,
the host address, the serial of the services state and the ``status`` document after the start and after the stop. A job task that still runs at the end
refuses the stop, leaves the host on and says so in the record; stop it later with ``stop``. In production (``ENVIRONMENT=prod``) the host is always on, so
``session`` refuses before any AWS call and no hand start, stop or record exists.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import signal
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar

from monitoring.scheduled_dags import scheduled_dags
from orchestration.ecs_adapter import FamilyNames
from orchestration.training_contract import CODE_RUN, MODEL_NAMES, compose_run_id, new_run_hex
from scripts import data_key
from scripts.acquisition.cli_tools import run_argv
from scripts.acquisition.s3_store import AwsCli, StorageError
from scripts.command_flags import Once
from scripts.infrastructure.ecs_answers import SETUP_CLOSING_LINE, by_name, closing_value, services_answer, task_page, tasks_answer, update_answer, validated
from scripts.infrastructure.render_platform_config import PLATFORM_DIRECTORY, made_up_empty_state, state_exists, terraform_document
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration, project_data_key, storage_data_key_arn
from scripts.process import CompletedProcess

if TYPE_CHECKING:
    from scripts.infrastructure.aws_tasks import JobTask
    from scripts.infrastructure.host_launch_settle import HostLaunchSettle

SERVICES_DIRECTORY = REPO_ROOT / "infra" / "services"
JOBS_DIRECTORY = REPO_ROOT / "infra" / "jobs"
FEATURE_SCHEMA = REPO_ROOT / "data_contracts" / "features" / "feature_schema.json"
BOOTSTRAP_MARKER = REPO_ROOT / "data" / "host_session" / "polaris_bootstrap.launched"
SESSION_RECORDS = REPO_ROOT / "data" / "host_session" / "sessions"
DEV_HOLD_SECONDS = 3600  # the default hold of a development session
DEV_MAX_HOLD_SECONDS = 43200
DEV_STOP_WAIT_SECONDS = 1800  # how long the end of a development session waits for a running job task
PRODUCTION = "prod"
SERIAL_SECONDS = 15  # the bound of the services state serial lookup, which only reports
REGISTRATION_SECONDS = 600
HOST_PREPARE_SECONDS = 600
BOOTSTRAP_SECONDS = 600
SERVICES_STABLE_SECONDS = 1200
SERVICE_RESTART_SECONDS = 900
TERMINATE_SECONDS = 900
POLL_SECONDS = 15
STOP_PROGRESS_SECONDS = 60
CALL_SECONDS = 180
RUN_TASK_ATTEMPTS = 3
ROOM_SECONDS = 300
ROOM_POLL_SECONDS = 15
ROOM_REASONS = frozenset({"RESOURCE:CPU", "RESOURCE:MEMORY"})  # a RunTask refusal that ends when a task that still stops gives its room back
UNCONFIRMED = "request_unconfirmed"
UNCLASSIFIED = frozenset({UNCONFIRMED, "request_failed", "invalid_response"})  # the codes of a call that has no provider error code: its effect is not known
TASK_POLL_SECONDS = 6
FAILED_POLLS_ALLOWED = 3
DESCRIBE_SERVICES_LIMIT = 10
DESCRIBE_TASKS_LIMIT = 100
FIRST_SERVICE = "postgres"
HOST_PREPARE = "host_prepare"
POLARIS_BOOTSTRAP = "polaris_bootstrap"
OPENMETADATA_SERVICE = "openmetadata"
OPENMETADATA_BOOTSTRAP = "openmetadata_bootstrap"
MLFLOW_USER = "mlflow_user"
MLFLOW_USER_SKIPPED = 3  # the exit code of the task when the model API login is not stored: nothing was checked
MLFLOW_USER_SECONDS = 300
CODE_FETCH = "code_fetch"
CATALOG_SETUP = "catalog_setup"
CATALOG_STEPS = ("catalog", "check", "inspect", "principal", "restore")
CATALOG_IDENTITIES = ("reader", "e2e", "bronze", "silver", "gold", "features", "serving")
CATALOG_APPROVAL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
CATALOG_STEP_SECONDS = 600
CATALOG_MAX_STEP_SECONDS = 3600
CATALOG_SLACK_SECONDS = 300  # the task start, the lease margin and the log delay beyond the step deadline
CATALOG_LOG_SECONDS = 180
CATALOG_REFUSAL = re.compile(r"aws catalog setup .*")
CATALOG_LINE = re.compile(rf"\{{.*\}}|{CATALOG_REFUSAL.pattern}")
ARN_TEXT = re.compile(r"arn:aws[a-z-]*:[^\s\"',]*")
CATALOG_LINE_LIMIT = 4000  # the display limit of one result or refusal line
CATALOG_RESULT_LIMIT = (
    250_000  # what is kept to parse: below the 256 KiB event limit of CloudWatch Logs, above any reply of a step (the restore names every table)
)
CODE_FETCH_SECONDS = 1200
PROMETHEUS_RESTORE = "prometheus_restore"
PROMETHEUS_RESTORE_SECONDS = 1800
# The services that open the Prometheus data folder (infra/services/prometheus_history.tf): the restore runs only while both are stopped.
PROMETHEUS_SERVICES = ("monitoring", "prometheus_history")
PROMETHEUS_HOLD_SECONDS = 300
POSTGRES_BACKUP = "postgres_backup"  # the backup service: it dumps every database at an interval
POSTGRES_FINAL_BACKUP = "postgres_final_backup"  # the one-shot with the same dump and upload steps, one pass each (infra/services/postgres_backup.tf)
FINAL_BACKUP_HOLD_SECONDS = 300  # how long the backup service may take to stop before the final dump runs
FINAL_BACKUP_SECONDS = 1800  # the deadline of the final dump and its upload at a stop
FINAL_BACKUP_FAILURE_SECONDS = 900  # the same at the cleanup of a failed command, which holds every shutdown signal
FINAL_BACKUP_CONTAINERS = ("postgres_backup_dump", "postgres_backup_upload")  # the containers of the final backup one-shot (infra/services/postgres_backup.tf)
SERVICES_SCRIPTS = SERVICES_DIRECTORY / "scripts"
# The scripts the registered final backup task definition must embed (infra/services/postgres_backup.tf reads these files): a definition that was not applied
# after a change of them runs older scripts.
FINAL_BACKUP_SCRIPTS = {"postgres_backup_dump": SERVICES_SCRIPTS / "pg_backup_dump.sh", "postgres_backup_upload": SERVICES_SCRIPTS / "pg_backup_upload.py"}
CODE_RUN_ID = re.compile(CODE_RUN)
CODE_SHA256 = re.compile(r"[a-f0-9]{64}")
CODE_ENVIRONMENT = ("CODE_RUN_ID", "CODE_SHA256", "CODE_MODE")
CODE_IDENTIFY_SCRIPT = REPO_ROOT / "infra" / "services" / "scripts" / "code_identify.py"
CODE_IDENTITY = re.compile(rf"code_identify: identity run ({CODE_RUN}) code ([a-f0-9]{{64}})")
CODE_IDENTITY_SECONDS = 180
SETUP_LOG_SECONDS = 180  # how long the reading of the log of a finished setup may take
FAILURE_LOG_SECONDS = 120  # how long the logs of all failed tasks together may be read for their reasons, after everything else is done
CODE_LOG_CONTAINER = "code_fetch"  # the container name is also the awslogs stream prefix of the code task
POSTGRES_COMPONENT = "postgres"  # the log group component of the postgres task (infra/services/main.tf container_component)
MONITORING_COMPONENT = "monitoring"  # the service and the log group component of the monitoring task (infra/services/main.tf container_component)
STATE_EXPORTER = "host_state_exporter"  # the container of the monitoring task that reads the DAG list, and its awslogs stream prefix
DAG_NAMES = r"[\w.-]+(?:,[\w.-]+)*"
SCHEDULED_DAGS = re.compile(rf"event=exporter_scheduled_dags paused=(-|{DAG_NAMES}) active=(-|{DAG_NAMES})", re.ASCII)
SCHEDULED_DAGS_FAILED = re.compile(rf"event=exporter_source_failed source=airflow reason=\w+(?: missing=(?P<missing>{DAG_NAMES}))?", re.ASCII)
OTHER_SOURCE = re.compile(r"event=exporter_(?:relay_failed|source_failed source=(?!airflow )\w+) reason=\w+", re.ASCII)  # the other lines of the exporter
SCHEDULED_DAGS_SECONDS = 300  # two readings of the exporter, which reads every 120 seconds, and the log delay
LOG_COMPONENT = "airflow"  # the log group component of the code one-shot (infra/services/main.tf container_component)
ONLINE_RELOAD = "online_reload"
ONLINE_RELOAD_SECONDS = 2400  # the features task: code fetch, then the load of one set (feast_job.JOB_SECONDS is 1800)
RELOAD_PHASE = "reload"
RELOAD_JOB_TAG = "key=HaiJob,value=features"  # the Airflow launch role may describe only tasks with a job tag, and its launch check lists stopped ones too
RELOAD_LOG_STREAM = "features/feast"  # the awslogs stream prefix of the features task (its layer) and the container that runs the reload
RELOAD_OUTCOMES = ("loaded", "already_loaded", "skipped")  # scripts.features.online_reload prints one line of JSON with one of these outcomes
RELOAD_OUTCOME_SECONDS = 180
RELOAD_CONTAINER = (
    "feast"  # the last container of the features task runs the reload (LAYER_PHASE reload); a task of an older revision lacks RELEASE_MODEL there
)
RELOAD_VARIABLE = "RELEASE_MODEL"
TASK_FAMILY = re.compile(r"[A-Za-z0-9_-]{1,255}")  # the family names that ECS accepts
POLARIS_PORT = 8181
CODE_RECORD_KEY = "lakehouse/host_state/code_run_record.json"
CATALOG_PENDING_KEY = "lakehouse/host_state/catalog_recovery_pending.json"  # ``start --catalog-recovery`` asked for a recovery that has not ended
CATALOG_DONE_KEY = "lakehouse/host_state/catalog_recovery_done.json"  # the owed ID of the last restore whose catalog recovery succeeded
CODE_RECORD = re.compile(rf"({CODE_RUN}) ([a-f0-9]{{64}})")
DATABASE_SERVER = "postgres"  # the container of the postgres task that serves the databases
TASK_ID_END = 8  # how much of a task ID the output shows, as ``aws_tasks`` does
FAILED_SETUPS_END = 2  # the setup of a second task of one deployment that fails ends the start: ECS replaced the first task, and that did not help
SETUP_CONTAINERS = ("postgres_restore_fetch", "postgres_databases")  # the setup containers of the postgres task, in the order they run
SETUP_LEFT = "a database that the setup finished can be visible and none is half-restored; correct the cause and run the command again"
SETUP_REFUSAL = re.compile(r"(?:pg_restore_fetch (?:failed|refused)|postgres_databases: restore refused): .*")  # the last words of a failed setup script
ERROR_WORDS = ("refused", "failed")
NOTHING_OWED = "none"
# The whole lines of infra/services/scripts/pg_databases.sh that prove data in the catalog database. No other line of its log does.
SETUP_DATA_LINES = frozenset(
    {
        "postgres_databases: database polaris has data, left as it is",
        "postgres_databases: restored database polaris in place",
        "postgres_databases: restored database polaris",
    }
)
# The whole lines of the same script that say that the catalog database holds nothing: Polaris then has no realm and no catalog, so no reload can succeed.
CATALOG_ABSENT_LINES = frozenset(
    {
        "postgres_databases: database polaris is empty and has no completed dump",
        "postgres_databases: database polaris is empty, restore is off",
        "postgres_databases: database polaris created empty, no completed dump",
        "postgres_databases: database polaris created empty, restore is off",
    }
)
# What makes the catalog of a new account and then reloads the online store, in this order. The reader names no namespace, so it takes no approval.
CATALOG_COMMANDS = (
    "bootstrap --again --keep-on",
    "catalog-setup catalog",
    *(f"catalog-setup principal --identity {name}{'' if name == 'reader' else ' --namespace-approval APPROVAL_ID'}" for name in CATALOG_IDENTITIES),
    "start --catalog-recovery",
)
CATALOG_RESTORE_SECONDS = 900
# The reviewed installer. Every code task carries its text as the container command, so the registered task definition, which may still hold an older
# installer, never decides how the code is installed, verified or restored.
CODE_FETCH_SCRIPT = REPO_ROOT / "infra" / "services" / "scripts" / "code_fetch.py"
OPENMETADATA_BOOTSTRAP_SECONDS = 1500
OPENMETADATA_STOP_SECONDS = 300
FAILED_ROLLOUT = "FAILED"
COMPLETED_ROLLOUT = "COMPLETED"
OTHER_REASON = "other reason"
STOPPED_REASONS = (
    ("essential container", "essential container exited"),
    ("failed to start", "task failed to start"),
    ("terminated", "host terminated"),
    ("stopped by user", "stopped by user"),
    ("user initiated", "stopped by user"),
    ("scaling activity", "scaling activity"),
)
ROLLOUT_REASONS = (("circuit breaker", "deployment circuit breaker"), ("alarm", "deployment alarm"))
RUN_TASK_CODE = re.compile(r"[A-Z][A-Z0-9_]*(:[A-Z0-9_]+)?")


Answer = TypeVar("Answer")


class HostSessionError(Exception):
    """A step failed; the message names the step and the cause, never an ARN or an account ID."""


class AwsCallFailed(HostSessionError):
    """An AWS call failed. ``code`` is the provider's error code (or a fixed word such as ``request_unconfirmed``), which the launch record store reads."""

    def __init__(self, message: str, code: str) -> None:
        super().__init__(message)
        self.code = code


class WrongAnswer(HostSessionError):
    """ECS or the setup log answered something that does not answer the question (``ecs_answers``); the message names the call and the field."""


def refused_by_provider(error: HostSessionError) -> bool:
    """True when the call failed with an error code of the provider (AccessDeniedException, ThrottlingException): the provider answered and did not apply it.
    A call with no provider code (a timeout, a CLI read error, an unreadable answer) may have been applied, so it is no refusal."""
    return isinstance(error, AwsCallFailed) and error.code not in UNCLASSIFIED


class CodeMissing(HostSessionError):
    """A start without ``--code-run`` found no verified checkout or no code run record on the host (a fresh or lost data volume)."""


class TaskExitError(HostSessionError):
    """A one-shot task ran to its end and a container exited with a code other than 0. A task that never started has no exit code and is not this error.

    ``exits`` maps each container to its exit code.
    """

    def __init__(self, message: str, exits: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.exits = exits or {}


class TerminationRequested(Exception):
    """The process received SIGTERM or SIGHUP; it unwinds through the same cleanup as any other failure."""


class HeldSignals:
    """The signals that arrived while they were held. The handler only appends the number and writes nothing: a handler runs between two bytecodes of the
    main program, possibly inside a write that it interrupted, and a buffered stream refuses a second write there (``RuntimeError: reentrant call``). The
    reports are written by ``flush``, from the main program, at ``flush_held_signals`` points and when the hold ends."""

    def __init__(self, report: Callable[[str, str], None]) -> None:
        self.report, self.pending = report, list[int]()

    def hold(self, number: int, _frame: object) -> None:
        self.pending.append(number)

    def flush(self) -> None:
        """Report each held signal once, oldest first. A report that a closed output refuses is dropped: the signal was still held."""
        while self.pending:
            number = self.pending.pop(0)
            with contextlib.suppress(OSError, ValueError, RuntimeError):
                self.report("signal_deferred", f"{signal.Signals(number).name} received; stopping the host, please wait")


ACTIVE_HOLDS: list[HeldSignals] = []


def flush_held_signals() -> None:
    """Report the signals that every active hold has recorded so far; a no-op when none is held."""
    for held in list(ACTIVE_HOLDS):
        held.flush()


@contextlib.contextmanager
def deferred_signals(report: Callable[[str, str], None]) -> Iterator[None]:
    """Hold SIGINT, SIGTERM and SIGHUP while the host is being stopped, so a second signal cannot cut the cleanup short. The handler only records each
    signal; it is reported through ``report`` outside the handler, at the next ``flush_held_signals`` and at the end of the hold."""
    held = HeldSignals(report)
    earlier = {number: signal.signal(number, held.hold) for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    ACTIVE_HOLDS.append(held)
    try:
        yield
    finally:
        try:
            held.flush()
        finally:
            for number, handler in earlier.items():
                signal.signal(number, handler)
            ACTIVE_HOLDS.remove(held)


def install_termination_handler() -> Callable[[], None]:
    """Turn SIGTERM and SIGHUP into ``TerminationRequested``; the returned function restores the earlier handlers."""

    def request(number: int, _frame: object) -> None:
        raise TerminationRequested(signal.Signals(number).name)

    earlier = {number: signal.signal(number, request) for number in (signal.SIGTERM, signal.SIGHUP)}

    def restore() -> None:
        for number, handler in earlier.items():
            signal.signal(number, handler)

    return restore


def age_text(seconds: float) -> str:
    """A run time for the owner: ``45 s``, ``2 min 05 s`` or ``1 h 02 min``."""
    hours, rest = divmod(max(int(seconds), 0), 3600)
    minutes, remainder = divmod(rest, 60)
    if hours:
        return f"{hours} h {minutes:02d} min"
    return f"{minutes} min {remainder:02d} s" if minutes else f"{remainder} s"


def category(reason: object, categories: tuple[tuple[str, str], ...]) -> str:
    """The fixed category of a provider reason; the reason text itself can hold identifiers and never reaches the output."""
    text = str(reason).lower()
    return next((name for needle, name in categories if needle in text), OTHER_REASON)


def result_line(message: str, model: str) -> dict[str, Any] | None:
    """The reload result of ``model`` that a log message holds: a JSON object with the set and one of ``RELOAD_OUTCOMES``, else None. The fields of its
    outcome are checked by ``complete_result``."""
    text = message.strip()
    if not text.startswith("{"):
        return None
    try:
        document = json.loads(text)
    except ValueError:
        return None
    return document if isinstance(document, dict) and document.get("feature_set") == model and document.get("outcome") in RELOAD_OUTCOMES else None


def complete_result(document: dict[str, Any]) -> bool:
    """True when a result line has the fields of its outcome: ``loaded`` and ``already_loaded`` name the run, the base run (run IDs) and the load ID,
    ``skipped`` names a reason and the held runs (a list of run IDs, empty when no run is held)."""

    def text(name: str) -> bool:
        return isinstance(document.get(name), str) and bool(document[name])

    if document["outcome"] == "skipped":
        held = document.get("skipped_held")
        return text("reason") and isinstance(held, list) and all(isinstance(run, str) and CODE_RUN_ID.fullmatch(run) for run in held)
    return text("load_id") and all(text(name) and CODE_RUN_ID.fullmatch(document[name]) for name in ("run_id", "base_run"))


def code_environment(overrides: dict[str, Any] | None, container: str) -> dict[str, str]:
    """The code environment variables (CODE_RUN_ID, CODE_SHA256) that the container overrides of a RunTask call or a described task set for ``container``.
    Overrides that name a container or one of its variables twice are refused: they do not say which code the task runs."""
    containers = by_name((overrides or {}).get("containerOverrides", []), "the container overrides of a code task", WrongAnswer)
    variables = by_name(containers.get(container, {}).get("environment", []), "the variables of a code task", WrongAnswer)
    return {name: variables[name]["value"] for name in CODE_ENVIRONMENT if name in variables}


def code_command(overrides: dict[str, Any] | None, container: str) -> str | None:
    """The command text that the container overrides of a RunTask call or a described task set for ``container``, or None."""
    commands = [entry["command"][0] for entry in (overrides or {}).get("containerOverrides", []) if entry.get("name") == container and entry.get("command")]
    return commands[0] if commands else None


def run_task_code(reason: object) -> str:
    """A RunTask failure reason when it is a fixed code such as ``RESOURCE:MEMORY``, otherwise a fixed category."""
    text = str(reason).split(" ", 1)[0]
    return text if RUN_TASK_CODE.fullmatch(text) else OTHER_REASON


def run_task_refusals(launched: dict[str, Any]) -> list[str]:
    """The codes of the failures that a RunTask answer names, in its order."""
    failures = launched.get("failures")
    return [run_task_code(item.get("reason") if isinstance(item, dict) else None) for item in failures] if isinstance(failures, list) else []


def started_nothing(launched: dict[str, Any]) -> bool:
    """True only when a RunTask answer holds an empty task list and a reason in every failure. Any other answer may stand for a started task."""
    failures = launched.get("failures")
    named = isinstance(failures, list) and all(isinstance(item, dict) and isinstance(item.get("reason"), str) and item["reason"].strip() for item in failures)
    return launched.get("tasks") == [] and bool(failures) and named


def refused_for_room(launched: dict[str, Any]) -> bool:
    """True only when a RunTask answer started nothing and every failure in it names missing room."""
    return started_nothing(launched) and set(run_task_refusals(launched)) <= ROOM_REASONS


@dataclass(frozen=True)
class Clock:
    """The time source of every wait; a case replaces it to run time forward without sleeping. ``wall`` is the clock time in epoch seconds, which a task's
    start time is measured against."""

    now: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    wall: Callable[[], float] = time.time


@dataclass(frozen=True)
class ReloadTask:
    """The features host task of the jobs stack (output ``host_run_tasks.features``): its family and, per container, the variables a launch must fill."""

    family: str
    variables: dict[str, list[str]]


@dataclass(frozen=True)
class Names:
    """The names a session needs, read from Terraform outputs; ``services`` has the first service first.

    ``code_record_bucket`` is the data bucket that holds the code run record kept outside the data volume (``CODE_RECORD_KEY``) and ``postgres_log_group`` the
    log group of the postgres task. Without the bucket no code run record is read or written; without either one ``start`` and ``refresh`` fail after the
    deployment, because it is then not known whether a catalog recovery is owed.

    ``reload``, ``host_address`` and ``log_group`` are what ``start`` and ``refresh`` need for the online store reload: the features task of the jobs stack, the
    host's private address (the Polaris endpoint the task is given) and the log group of the code one-shot (where its identity line is read). They are empty
    when the outputs are missing or the command does not read them, and a command that needs one refuses by name when it is empty. ``jobs_log_group`` is the
    jobs log group of the project and environment (the name that the jobs stack requires), where the result line of a reload is read; it is empty for a command
    that does not start or when the settings name no project, and then a reload's result is reported as unknown. ``monitoring_log_group`` is the log group of
    the monitoring task; it is empty without the monitoring stack, and then ``start`` reports the paused DAGs as unknown."""

    cluster: str
    group: str
    provider: str
    project_tag: str
    services: dict[str, str]
    one_shot: dict[str, str]
    state_serial: int | None = None
    reload: ReloadTask | None = None
    host_address: str = ""
    log_group: str = ""
    jobs_log_group: str = ""
    code_record_bucket: str = ""
    postgres_log_group: str = ""
    monitoring_log_group: str = ""


def tolerant_runner(*args: Any, **kwargs: Any) -> CompletedProcess[str]:
    """Run an AWS command in its own session, so a terminal Ctrl-C aimed at the whole foreground group cannot kill a host-off request in flight.

    A successful command with no output (``set-desired-capacity``) answers an empty JSON object.
    """
    result = run_argv(*args, own_session=True, **kwargs)
    if result.returncode == 0 and not result.stdout.strip():
        return CompletedProcess(result.args, 0, "{}", result.stderr)
    return result


def output_value(document: dict[str, Any], name: str, kind: type) -> Any:
    """One Terraform output value of the given type, or a configuration error naming the output."""
    item = document.get(name)
    value = item.get("value") if isinstance(item, dict) else None
    if not isinstance(value, kind) or not value:
        raise ConfigurationError(f"The Terraform output {name} is missing or has the wrong type.")
    return value


def services_state_serial(settings: dict[str, str], remaining: Callable[[], float] | None = None) -> int | None:
    """The serial of the services state, read with ``terraform state pull`` in the services folder, so a local file and a remote backend work alike.

    The read has its own bound, ``SERIAL_SECONDS``, or the time the caller has left when that is shorter; no process starts when none is left. None when
    Terraform cannot read the state in that time, prints nothing (no state, or an empty local file), prints the empty state that it makes up for a missing
    remote object (``state list`` then says that there is no state, and shares the same bound) or the document has no whole-number serial. A persisted state
    with serial 0 and no lineage keeps its serial."""
    seconds = SERIAL_SECONDS if remaining is None else min(SERIAL_SECONDS, remaining())
    started = time.monotonic()
    try:
        document = terraform_document(SERVICES_DIRECTORY, ["state", "pull"], settings, "The services state could not be read.", timeout=seconds)
        if made_up_empty_state(document) and not state_exists(SERVICES_DIRECTORY, settings, seconds - (time.monotonic() - started)):
            return None
    except ConfigurationError:
        return None
    serial = document.get("serial")
    return serial if isinstance(serial, int) and not isinstance(serial, bool) else None


def limit(remaining: Callable[[], float] | None) -> dict[str, float]:
    """The ``timeout`` argument of one lookup under the deadline, or none when the caller has no deadline."""
    return {} if remaining is None else {"timeout": remaining()}


def family_name(task: object) -> str | None:
    """The task definition family that one task of an output names, or None when it names none that ECS accepts."""
    family = task.get("task_definition") if isinstance(task, dict) else None
    return family if isinstance(family, str) and TASK_FAMILY.fullmatch(family) else None


def reload_task(jobs: dict[str, Any]) -> ReloadTask | None:
    """The features host task of the jobs outputs, or None when ``host_run_tasks`` is null (host jobs are off) or has no features task with a family and its
    container variables."""
    tasks = (jobs.get("host_run_tasks") or {}).get("value")
    features = tasks.get("features") if isinstance(tasks, dict) else None
    family = family_name(features)
    variables = features.get("container_environment") if isinstance(features, dict) else None
    if family is None or not isinstance(variables, dict) or RELOAD_VARIABLE not in (variables.get(RELOAD_CONTAINER) or []):
        return None
    return ReloadTask(family, {str(container): [str(name) for name in names] for container, names in variables.items()})


def jobs_log_group(settings: dict[str, str]) -> str:
    """The jobs log group of the project and environment, ``<project_name>_jobs_<environment>``: the only name that the jobs stack accepts for its log group
    (infra/jobs/variables.tf, ``log_group_name``). Empty when the settings name no project or environment."""
    project, environment = settings.get("project_name", ""), settings.get("environment", "")
    return f"{project}_jobs_{environment}" if project and environment else ""


def task_family(key: str, task: object) -> str:
    """The task definition that the services outputs name for a one-shot task."""
    family = family_name(task)
    if family is None:
        raise ConfigurationError(f"The one_shot_run_task output names no task definition for {key}.")
    return family


def load_names(settings: dict[str, str], remaining: Callable[[], float] | None = None, reload: bool = False, serial: bool = False) -> Names:
    """Read the platform and services outputs with the project profile; with ``reload`` also the jobs outputs (a stop never waits for them).

    ``remaining`` gives the seconds left under the caller's deadline. It is read before each lookup, which gets only that much time.
    """
    platform = terraform_document(PLATFORM_DIRECTORY, ["output", "-json"], settings, "The platform outputs could not be read.", **limit(remaining))
    services = terraform_document(SERVICES_DIRECTORY, ["output", "-json"], settings, "The services outputs could not be read.", **limit(remaining))
    service_names = output_value(services, "service_names", dict)
    one_shot = {str(key): task_family(str(key), task) for key, task in output_value(services, "one_shot_run_task", dict).items()}
    ordered = {key: service_names[key] for key in sorted(service_names, key=lambda key: key != FIRST_SERVICE)}
    if FIRST_SERVICE not in ordered:
        raise ConfigurationError("The service_names output has no postgres service.")
    for key in (HOST_PREPARE, POLARIS_BOOTSTRAP):
        if key not in one_shot:
            raise ConfigurationError(f"The one_shot_run_task output has no {key} task.")
    jobs = terraform_document(JOBS_DIRECTORY, ["output", "-json"], settings, "The jobs outputs could not be read.", **limit(remaining)) if reload else {}
    address, groups = (platform.get(name, {}).get("value") for name in ("host_private_ip", "log_group_names"))

    def log_group(component: str) -> str:
        name = groups.get(component) if isinstance(groups, dict) else None
        return name if isinstance(name, str) else ""

    return Names(
        cluster=output_value(platform, "cluster_name", str),
        group=output_value(platform, "host_autoscaling_group_name", str),
        provider=output_value(platform, "ec2_capacity_provider_name", str),
        project_tag=output_value(platform, "project_tag", str),
        services=ordered,
        one_shot=one_shot,
        state_serial=services_state_serial(settings, remaining) if serial else None,
        reload=reload_task(jobs),
        host_address=address if isinstance(address, str) else "",
        log_group=log_group(LOG_COMPONENT),
        jobs_log_group=jobs_log_group(settings) if reload else "",
        code_record_bucket=settings.get("data_bucket_name", ""),
        postgres_log_group=log_group(POSTGRES_COMPONENT),
        monitoring_log_group=log_group(MONITORING_COMPONENT),
    )


class Session:
    """One host session: the AWS adapter, the names, the clock and a step report."""

    def __init__(
        self,
        cli: AwsCli,
        names: Names,
        clock: Clock | None = None,
        marker: Path = BOOTSTRAP_MARKER,
        report: Callable[[str], None] | None = None,
        job_names: FamilyNames | None = None,
    ) -> None:
        """``job_names`` gives the job task families of the project and environment; ``refresh`` needs it to find the running job tasks."""
        self.cli, self.names, self.clock, self.marker, self.job_names = cli, names, clock or Clock(), marker, job_names
        self.deadline: float | None = None
        self.setup_task, self.setup_state = "", ""
        self.setup_failures: dict[str, tuple[str, int]] = {}  # the setup container that failed in each database task and its exit code, by task ARN
        self.failed_tasks: dict[str, str] = {}  # the failed container of each task that an error named (``name_failures``), by task ARN
        self.interrupted = False  # a signal ended the hold of a development session or arrived during a cleanup, which held it
        self.host_off_open = False  # a host-off began and is not verified
        self.catalog_absent = False  # the setup of the current postgres task said that the catalog database is empty
        self.owed_id = ""  # what the setup of the current postgres task printed: the owed ID of a restore or NOTHING_OWED; empty until its log was read
        self.launch_settle: HostLaunchSettle | None = None  # set by ``open_session``: ends the launches that a stopped host leaves with no end record
        self.launch_tokens: dict[str, str] = {}
        self.last_task: dict[str, str] = {}
        self.report = report or (lambda line: sys.stdout.write(line + "\n"))
        self.environment = "dev"
        self.cleanup_outcome: str | None = None  # how the last ``stop_after_failure`` ended: kept_on, host_off_verified or host_off_failed: <reason>
        self.host_requested = False  # a host-on request was made or may have been made: a development session then owes a capacity-zero request
        self.services_ready = (
            False  # ``deploy_services`` saw every service stable and the postgres setup complete: the databases then hold the restored history
        )
        self.final_backup_outcome: str | None = None  # how the last final dump ended: taken, interrupted, skipped: <reason> or failed: <reason>
        self.final_definition = ""  # the ARN, with its revision, of the final backup task definition whose scripts were checked
        self.backup_hold: tuple[str, int] | None = None  # the interval backup service that the final dump scaled to zero, with the count it had
        self.final_task_open = False  # a final backup task may still be running (it was launched or may have been, and no stop was seen)
        self.output_errors = 0  # the reports that a closed output refused during a development session

    def step(self, name: str, detail: str = "ok") -> None:
        """Report one finished step, after any held signal that has arrived."""
        flush_held_signals()
        self.report(f"{name}: {detail}")

    def signal_held(self, name: str, detail: str) -> None:
        """Report a signal that a cleanup held and keep that it came."""
        self.interrupted = True
        self.step(name, detail)

    def call(self, service: str, operation: str, arguments: list[str] | None = None) -> dict[str, Any]:
        """One AWS call within the remaining budget of the running wait (never more than the 180-second limit); an AWS failure becomes a session error."""
        remaining = float(CALL_SECONDS)
        if self.deadline is not None:
            remaining = min(remaining, self.deadline - self.clock.now())
            if remaining <= 0:
                raise HostSessionError(f"{service} {operation} not started: the wait deadline has passed")
        try:
            return self.cli.call_bounded(service, operation, arguments, timeout=remaining)
        except StorageError as error:
            raise AwsCallFailed(f"{service} {operation} failed ({error})", error.code) from None

    def ecs(self, operation: str, arguments: list[str], reader: Callable[..., Answer], *asked: object) -> Answer:
        """One ECS call on the project's cluster. ``reader`` (``ecs_answers``) checks the reply against what was ``asked`` and gives the asked items."""
        reply = self.call("ecs", operation, ["--cluster", self.names.cluster, *arguments])
        return reader(reply, *asked, lambda problem: WrongAnswer(f"ecs {operation}: {problem}"))

    def listed(self, option: str, name: str, desired: str = "RUNNING") -> list[str]:
        """The ARNs of the tasks of a family (``--family``) or a service (``--service-name``) that ECS lists under one desired status."""
        return self.ecs("list-tasks", [option, name, "--desired-status", desired], task_page)

    def wait(self, what: str, check: Callable[[], Any], seconds: int, every: int) -> Any:
        """Poll ``check`` until it returns a truthy value within ``seconds``, or within the time that the deadline around this wait leaves when that is less.
        Each call gets the remaining budget, and a success after the deadline fails."""
        begun, failed, outer = self.clock.now(), 0, self.deadline
        end = begun + seconds if outer is None else min(begun + seconds, outer)
        limit = f"{seconds} s" if end == begun + seconds else f"{max(end - begun, 0):.0f} s, the time that the deadline around it left"
        self.deadline = end
        try:
            while True:
                flush_held_signals()
                try:
                    value = check()
                    failed = 0
                except HostSessionError as error:
                    failed += 1
                    if failed >= FAILED_POLLS_ALLOWED:
                        raise HostSessionError(f"{what}: {FAILED_POLLS_ALLOWED} failed polls in a row; last: {error}") from None
                    value = None
                if value and self.clock.now() <= end:
                    return value
                if self.clock.now() >= end:
                    raise HostSessionError(f"{what} not reached within {limit}")
                self.clock.sleep(min(every, end - self.clock.now()))
        finally:
            self.deadline = outer

    def group_state(self) -> dict[str, Any]:
        """The host group, read only. The answer must be the one asked group with a whole number as its capacity and a list of its instances."""
        reply = self.call("autoscaling", "describe-auto-scaling-groups", ["--auto-scaling-group-names", self.names.group])
        if reply.get("AutoScalingGroups") == []:
            raise HostSessionError("the host group was not found")

        def refuse(problem: str) -> WrongAnswer:
            return WrongAnswer(f"the answer about the host group cannot be used: {problem}")

        group = validated(validated(reply, "groups", refuse)["AutoScalingGroups"][0], "group", refuse)
        if group["AutoScalingGroupName"] != self.names.group:
            raise refuse("it names another group")
        return group

    def active_instances(self) -> list[dict[str, Any]]:
        """The container instances that are ACTIVE with a connected agent."""
        arns = self.call("ecs", "list-container-instances", ["--cluster", self.names.cluster]).get("containerInstanceArns", [])
        if not arns:
            return []
        described = self.call("ecs", "describe-container-instances", ["--cluster", self.names.cluster, "--container-instances", *arns])
        return [item for item in described.get("containerInstances", []) if item.get("status") == "ACTIVE" and item.get("agentConnected") is True]

    def lookup_services(self) -> tuple[list[dict[str, Any]], list[str]]:
        """The project services ECS has, as it describes them in the session's order, and the names it reports absent (a ``MISSING`` failure entry).

        A failure entry of any other reason raises. The state names a service that the apply has not created yet when an apply was interrupted.
        """
        names = list(self.names.services.values())
        found: dict[str, dict[str, Any]] = {}
        for index in range(0, len(names), DESCRIBE_SERVICES_LIMIT):
            asked = names[index : index + DESCRIBE_SERVICES_LIMIT]
            found.update(self.ecs("describe-services", ["--services", *asked], services_answer, asked))
        return [found[name] for name in names if name in found], [name for name in names if name not in found]

    def service_states(self) -> list[dict[str, Any]]:
        """Every project service as ECS describes it, in the session's order; a service ECS does not have raises."""
        found, absent = self.lookup_services()
        if absent:
            raise HostSessionError(f"services not found: {', '.join(absent)}")
        return found

    @staticmethod
    def settled(service: dict[str, Any], forced: str = "") -> bool:
        """True when the service has one deployment, PRIMARY and COMPLETED, the desired running count and no pending task; a FAILED rollout raises. With
        ``forced``, the ID of a deployment that the caller started, only that deployment settles the service or raises."""
        deployments = service["deployments"]
        counted = [deployment for deployment in deployments if forced in ("", deployment["id"])]
        for deployment in counted:
            if deployment.get("rolloutState") == FAILED_ROLLOUT:
                reason = category(deployment.get("rolloutStateReason", ""), ROLLOUT_REASONS)
                raise HostSessionError(f"service {service['serviceName']} rollout FAILED: {reason}")
        if counted != deployments or [(item["status"], item.get("rolloutState")) for item in deployments] != [("PRIMARY", COMPLETED_ROLLOUT)]:
            return False
        return service["runningCount"] == service["desiredCount"] and service["pendingCount"] == 0

    def services_stable(self, names: list[str] | None = None) -> bool:
        """True when the named services (default all) are settled."""
        wanted = set(names or self.names.services.values())
        return all(self.settled(service) for service in self.service_states() if service["serviceName"] in wanted)

    def host_on(self) -> None:
        """Set the desired capacity to 1 and wait for one ACTIVE, agent-connected container instance that belongs to the capacity provider.

        An instance can be ACTIVE before ECS lists it in its capacity provider, and RunTask on the provider then fails with "contains no container
        instances"; ``capacityProviderName`` of ``describe-container-instances`` shows the membership.
        """
        self.settle_launches("start")
        self.host_requested = True
        self.call("autoscaling", "set-desired-capacity", ["--auto-scaling-group-name", self.names.group, "--desired-capacity", "1", "--no-honor-cooldown"])
        self.step("host_on_requested")
        seen = [""]

        def ready() -> bool:
            active = self.active_instances()
            seen[0] = ""
            if len(active) != 1:
                seen[0] = "no single ACTIVE, agent-connected container instance"
            elif active[0].get("capacityProviderName") != self.names.provider:
                seen[0] = "the container instance is registered but is not in the capacity provider"
            return not seen[0]

        try:
            self.wait("host registration", ready, REGISTRATION_SECONDS, POLL_SECONDS)
        except HostSessionError as error:
            raise HostSessionError(f"{error}; last seen: {seen[0]}" if seen[0] else str(error)) from None
        self.step("host_registered")

    def settle_launches(self, point: str, keep_error: bool = False) -> None:
        """End the claimed launches that a stopped host leaves with no end record (``HostLaunchSettle``). It reports and never raises a failure, so a settle
        failure changes neither the host-off nor the start. A session with no settle (a case, a command that does not stop the host) does nothing.
        ``keep_error`` is for the cleanup of a failed command: a SIGINT or SIGTERM during the settle is reported and dropped, so the failure that started the
        cleanup stays the one the command raises."""
        if self.launch_settle is None:
            return
        try:
            self.launch_settle.run(point)
        except (KeyboardInterrupt, TerminationRequested):
            if not keep_error:
                raise
            self.interrupted = True
            self.step("launch_settle_interrupted", "interrupted; the host is off and the first error stands; the next stop or start repeats the settle")

    def host_off(self) -> None:
        """Set the desired capacity to 0 and verify the group has no instance left. A request that the provider refuses with an error code leaves the host
        on, so the interval backup service that the final dump stopped is given back (``resume_interval_backup``); the refusal is the error that propagates."""
        self.host_off_open = True
        try:
            self.call("autoscaling", "set-desired-capacity", ["--auto-scaling-group-name", self.names.group, "--desired-capacity", "0", "--no-honor-cooldown"])
        except HostSessionError as error:
            if refused_by_provider(error):
                self.resume_interval_backup()
            raise
        self.step("host_off_requested")

        def gone() -> bool:
            group = self.group_state()
            return group["DesiredCapacity"] == 0 and not group["Instances"]

        self.wait("host termination", gone, TERMINATE_SECONDS, POLL_SECONDS)
        self.host_off_open = False
        self.step("host_off_verified")

    def run_task(self, key: str, family: str, overrides: dict[str, Any] | None = None, definition: str = "") -> dict[str, Any]:
        """RunTask with a client token kept until a reply arrives, so a launch whose reply was lost is retried as the same launch, never a second one. A
        ``definition`` (the ARN of a checked revision) is what RunTask names instead of the family, which ECS resolves to the latest revision."""
        token = self.launch_tokens.setdefault(key, uuid.uuid4().hex)
        extra = ["--overrides", json.dumps(overrides, separators=(",", ":"), sort_keys=True)] if overrides else []
        arguments = [
            "--cluster",
            self.names.cluster,
            "--task-definition",
            definition or family,
            "--capacity-provider-strategy",
            f"capacityProvider={self.names.provider},weight=1",
            "--propagate-tags",
            "TASK_DEFINITION",
            "--enable-ecs-managed-tags",
            "--tags",
            f"key=Project,value={self.names.project_tag}",
            *([RELOAD_JOB_TAG] if key.startswith(ONLINE_RELOAD) else []),
            "--client-token",
            token,
            *extra,
        ]
        for attempt in range(RUN_TASK_ATTEMPTS):
            try:
                launched = self.call("ecs", "run-task", arguments)
            except HostSessionError as error:
                if UNCONFIRMED not in str(error):
                    del self.launch_tokens[key]
                    raise
                self.step(key, f"RunTask reply lost (attempt {attempt + 1} of {RUN_TASK_ATTEMPTS}); retrying the same launch")
                continue
            del self.launch_tokens[key]
            return launched
        raise HostSessionError(f"{key} RunTask unconfirmed after {RUN_TASK_ATTEMPTS} attempts; the task may be running")

    def run_task_with_room(self, key: str, family: str, overrides: dict[str, Any] | None = None, definition: str = "") -> dict[str, Any]:
        """RunTask, asked again for at most ``ROOM_SECONDS`` after a refusal for missing room, or for the time that the session deadline leaves when that is
        less. Such a refusal started no task, so each request is a new launch. The last answer is returned, a refusal included."""
        launched = self.run_task(key, family, overrides, definition)
        outer = self.deadline
        end = self.clock.now() + ROOM_SECONDS if outer is None else min(self.clock.now() + ROOM_SECONDS, outer)
        self.deadline = end
        try:
            while refused_for_room(launched):
                reasons = ", ".join(sorted(set(run_task_refusals(launched))))
                if self.clock.now() + ROOM_POLL_SECONDS >= end:
                    break
                if key == POSTGRES_FINAL_BACKUP:
                    self.final_task_open = False
                self.step(key, f"RunTask refused for {reasons}: a task that still stops may hold the room; asking again")
                self.clock.sleep(ROOM_POLL_SECONDS)
                flush_held_signals()
                if key == POSTGRES_FINAL_BACKUP:
                    self.final_task_open = True
                try:
                    launched = self.run_task(key, family, overrides, definition)
                except HostSessionError as error:
                    error.args = (f"{error}; ECS refused the request before it for {reasons}", *error.args[1:])
                    raise
        finally:
            self.deadline = outer
        return launched

    def one_shot(self, key: str, seconds: int, overrides: dict[str, Any] | None = None) -> str:
        """Run ``run_one_shot`` under one session deadline, so every AWS call of the one-shot, a RunTask retry included, gets only the time left of
        ``seconds`` and is refused once it has passed. The answer is the ARN of the task that ran."""
        outer = self.deadline
        end = self.clock.now() + seconds
        self.deadline = end if outer is None else min(end, outer)
        try:
            return self.run_one_shot(key, seconds, overrides)
        except HostSessionError as error:
            # A call refused by the deadline names only the AWS operation; the owner reads which one-shot it was.
            if not str(error).startswith(key):
                raise HostSessionError(f"{key}: {error}") from None
            raise
        finally:
            self.deadline = outer

    def family_of(self, key: str) -> str:
        """The task family of a one-shot key: the features task for an online store reload, otherwise the services stack's one-shot."""
        if key.startswith(ONLINE_RELOAD):
            if self.names.reload is None:
                raise HostSessionError(f"{key}: the jobs stack has no features host task")
            return self.names.reload.family
        return self.names.one_shot[key]

    def run_one_shot(self, key: str, seconds: int, overrides: dict[str, Any] | None) -> str:
        """Run a one-shot task once and require exit code 0. The caller's session deadline bounds everything: each wait is capped by it and each AWS call
        is refused once it has passed, so the wait for an earlier task, the launch with its retries and the wait for the stop share one limit.

        A running task of the family with the same code overrides is awaited, never doubled. A running task with other code overrides is awaited until it
        stops, then the requested task launches, so two tasks of the family never run at once and the requested code is the code that is installed.
        """
        family = self.family_of(key)
        if key == POSTGRES_FINAL_BACKUP:
            self.final_task_open = True

        running = self.listed("--family", family)
        if running and not self.same_code(key, running, overrides):
            self.step(key, "a task of this family is already running for another run or digest; waiting for it to stop, then launching the requested one")
            self.wait(f"{key} running task stop", lambda: self.all_stopped(running), seconds, TASK_POLL_SECONDS)
            running = []
        if running:
            task = running[0]
            self.step(key, "a task of this family is already running; waiting for it")
        else:
            try:
                launched = self.run_task_with_room(key, family, overrides, self.final_definition if key == POSTGRES_FINAL_BACKUP else "")
            except HostSessionError as error:
                if key == POSTGRES_FINAL_BACKUP and refused_by_provider(error) and not self.family_tasks_running(family):
                    self.final_task_open = False  # the provider refused the launch and ECS shows no task of the family
                raise
            tasks = launched.get("tasks")
            if launched.get("failures") or not isinstance(tasks, list) or len(tasks) != 1:
                reasons = run_task_refusals(launched)
                if started_nothing(launched):
                    self.final_task_open = False  # ECS named a failure and started no task
                raise HostSessionError(f"{key} RunTask failures: {reasons or ['no task started']}")
            task = tasks[0]["taskArn"]
        self.last_task[key] = str(task)

        def stopped() -> dict[str, Any] | None:
            found = self.described([task])[0]
            return found if found["lastStatus"] == "STOPPED" else None

        stopped_task = self.wait(f"{key} task stop", stopped, seconds, TASK_POLL_SECONDS)
        if key == POSTGRES_FINAL_BACKUP:
            self.final_task_open = False
        exits = {item["name"]: item.get("exitCode") for item in stopped_task["containers"]}
        absent = [name for name in FINAL_BACKUP_CONTAINERS if key == POSTGRES_FINAL_BACKUP and name not in exits]
        if absent and all(code == 0 for code in exits.values()):
            raise HostSessionError(f"{key} stopped without an exit code for {', '.join(absent)}: whether the dump and the upload both ended well is not known")
        if not exits or any(code != 0 for code in exits.values()):
            message = f"{key} exit codes: {exits}; stop reason: {category(stopped_task.get('stoppedReason'), STOPPED_REASONS)}"
            # Only a container that ran to its end with a nonzero exit code proves that its script ran. A task that never started has no exit code.
            ran = bool(exits) and all(isinstance(code, int) for code in exits.values()) and stopped_task.get("stopCode") != "TaskFailedToStart"
            raise TaskExitError(message, exits) if ran else HostSessionError(message)
        self.step(key, f"exit codes {exits}")
        return str(task)

    def family_tasks_running(self, family: str) -> bool:
        """True when ECS lists a task of the family that is not STOPPED, or when the listing fails (the state is then not known)."""
        try:
            return bool(self.listed("--family", family))
        except HostSessionError:
            return True

    def described(self, arns: list[str]) -> list[dict[str, Any]]:
        """The tasks of ``arns`` as ECS describes them, in that order."""
        found: list[dict[str, Any]] = []
        for index in range(0, len(arns), DESCRIBE_TASKS_LIMIT):
            asked = arns[index : index + DESCRIBE_TASKS_LIMIT]
            found.extend(self.ecs("describe-tasks", ["--tasks", *asked], tasks_answer, asked))
        return found

    def described_service(self, name: str) -> dict[str, Any]:
        """The service ``name`` as ECS describes it; a service ECS does not have raises."""
        found = self.ecs("describe-services", ["--services", name], services_answer, [name])
        if name not in found:
            raise HostSessionError(f"services not found: {name}")
        return found[name]

    def same_code(self, key: str, arns: list[str], overrides: dict[str, Any] | None) -> bool:
        """True when every task in ``arns`` runs with the code environment (CODE_RUN_ID, CODE_SHA256, CODE_MODE) and the command that ``overrides`` ask for."""
        if key.startswith(ONLINE_RELOAD) or key in {CATALOG_SETUP, POSTGRES_FINAL_BACKUP}:
            return False  # a task of any other launch is never this one: wait for it to stop, then launch
        wanted = (code_environment(overrides, key), code_command(overrides, key))
        return all((code_environment(task.get("overrides"), key), code_command(task.get("overrides"), key)) == wanted for task in self.described(arns))

    def all_stopped(self, arns: list[str]) -> bool:
        """True when every task in ``arns`` is STOPPED."""
        return all(task["lastStatus"] == "STOPPED" for task in self.described(arns))

    def deploy_services(self, new_databases: bool = False) -> None:
        """Force a new deployment of every project service, postgres first, then wait until these deployments are stable. The setup log must then say that the
        catalog database has data or was restored (``SETUP_DATA_LINES``). Every other log is a failure of its own name, unless ``new_databases`` says that the
        databases are meant to be empty. Another database that was created empty, as for a service that was just switched on, is no failure."""
        forced: dict[str, tuple[str, str]] = {}
        for key, name in self.names.services.items():
            # Stop scales the catalog and backup services to zero and the restore hold the Prometheus services, so their deployment sets the count back to one.
            count = ["--desired-count", "1"] if key in {OPENMETADATA_SERVICE, POSTGRES_BACKUP} or key in PROMETHEUS_SERVICES else []
            forced[name] = self.force_deployment(key, name, count)
        self.step("services_deployment_forced", ", ".join(self.names.services.values()))
        lines, counts = self.stable_databases_log(forced)
        no_data = SETUP_DATA_LINES.isdisjoint(lines)
        self.catalog_absent = no_data and not CATALOG_ABSENT_LINES.isdisjoint(lines)
        self.owed_id = closing_value(lines, lambda problem: WrongAnswer(f"the setup log of the databases is contradictory: {problem}"))
        if no_data:
            if not new_databases:
                raise HostSessionError(
                    "the databases are empty, as far as the setup log shows: it does not say that the catalog database polaris has data or was restored. "
                    "The data volume is new or was lost, and either no completed backup was found, or restore is off and none was looked for. When the "
                    "databases are meant to be new, or to set the catalog up again, run start --new-databases --keep-on, bootstrap --again, the "
                    f"catalog-setup steps and then start --catalog-recovery{self.name_failures(self.setup_failures)}"
                )
            self.step(
                "new_databases",
                "the setup log shows no data in the catalog database, as --new-databases allows; the catalog needs bootstrap and the catalog-setup steps",
            )
        self.services_ready = True
        self.step("services_stable", counts)

    def force_deployment(self, key: str, name: str, count: list[str]) -> tuple[str, str]:
        """Force a new deployment of one project service. The answer is the ID and the task definition of the one PRIMARY deployment that ECS names in its reply
        for this service; any other reply raises. ``count`` holds the options that set the desired count. The AWS command line sends a call again after a
        broken connection, and each attempt that arrived starts a deployment, because the call has no client token. The reply to the last attempt names the
        last deployment, and only that one counts. A database setup that it cuts off is done again by its own database task."""
        started = self.primary_of(self.ecs("update-service", ["--service", name, *count, "--force-new-deployment"], update_answer, name))
        if not started[0]:
            raise HostSessionError(f"update-service for {key} answered no single new deployment")
        return started

    def stable_databases_log(self, forced: dict[str, tuple[str, str]]) -> tuple[list[str], str]:
        """The setup log of the database task once every service is stable, and the running count of each service. ``forced`` holds the deployment that this
        command started for each service, and only these count: ECS can still show an earlier one, a rollback completes an earlier one again and another
        actor can start a later one. ECS can also replace the task between two reads, and the setup of the new one can restore the databases. So one poll
        reads everything that decides: every service is settled with at least one wanted task, the setup of one task is finished, the log of that task and
        then that every service is still settled like that, with the counts of that answer, and that the task is still the finished one. A poll with a failed
        read, a service that is not settled or a replaced task proves nothing, and the next poll starts again. A log without its closing line ends the wait
        only when its task is still the same one. An error names the last state that a poll saw, each service that shows another deployment and what failed in
        each database task (``name_failures``)."""
        self.setup_failures = {}
        seen, others, database = [""], [""], self.names.services.get(FIRST_SERVICE, "")

        def set_up() -> bool:
            finished = self.postgres_setup(forced.get(database))
            seen[0] = "postgres setup finished" if finished else f"postgres setup unfinished: {self.setup_state}"
            return finished

        def read_services() -> dict[str, dict[str, Any]]:
            services = {str(service["serviceName"]): service for service in self.service_states()}
            replaced = [name for name, service in services.items() if self.primary_of(service)[0] != forced[name][0]]
            others[0] = f"; ECS shows another deployment of {', '.join(replaced)}: run the command again" if replaced else ""
            return services

        def settled_services() -> list[dict[str, Any]]:
            services = read_services()
            unsettled = [name for name, service in services.items() if not self.settled(service, forced[name][0]) or service["desiredCount"] < 1]
            seen[0] = f"services not settled: {', '.join(unsettled)}" if unsettled else "postgres setup finished and every service settled"
            return [] if unsettled else list(services.values())

        def read() -> tuple[list[str], HostSessionError | None, str] | None:
            if not set_up():
                service = read_services().get(database)
                if service is not None:
                    self.settled(service, forced[database][0])  # raises for a failed rollout; that of another service must not cut a running restore
                return None
            if not settled_services():
                return None
            task, lines, unread = self.setup_task, [], None
            try:
                lines = self.databases_log()
            except HostSessionError as error:
                unread = error
            services = settled_services()
            if not services or not set_up():
                return None
            if self.setup_task != task:
                seen[0] = "ECS replaced the database task while its setup was read"
                return None
            return lines, unread, ", ".join(f"{service['serviceName']}={service['runningCount']}" for service in services)

        try:
            lines, unread, counts = self.wait("services stable", read, SERVICES_STABLE_SECONDS, POLL_SECONDS)
        except HostSessionError as error:
            state = f"; last state seen: {seen[0]}{others[0]}" if seen[0] else ""
            raise HostSessionError(f"{error}{state}{self.name_failures(self.setup_failures)}") from None
        except (KeyboardInterrupt, TerminationRequested) as error:
            raise type(error)(f"{str(error) or 'SIGINT'}{named}" if (named := self.name_failures(self.setup_failures)) else str(error)) from None
        if unread is not None:
            raise HostSessionError(f"{unread}{self.name_failures(self.setup_failures)}")
        return lines, counts

    def restart_service(self, key: str, seconds: int = SERVICE_RESTART_SECONDS) -> None:
        """Force a new deployment of one project service and wait until every task that ran before it is STOPPED and the new deployment is COMPLETED.

        No process that served the service before the call is left when this returns, so no request that process had accepted can still complete. A failed
        call, a rollout that ends FAILED or a wait past ``seconds`` raises HostSessionError.
        """
        name = self.names.services.get(key)
        if name is None:
            raise HostSessionError(f"the service {key} is not in the session's services")
        before = self.listed("--service-name", name)
        deployment, _ = self.force_deployment(key, name, [])
        self.step(f"{key}_restart_forced", f"{len(before)} task(s) to stop")
        self.wait(f"{key} restart", lambda: self.replaced(name, deployment, before), seconds, POLL_SECONDS)
        self.step(f"{key}_restarted")

    def replaced(self, name: str, deployment: str, before: list[str]) -> bool:
        """True when every task in ``before`` is STOPPED and the deployment is the only one left on the service, COMPLETED."""
        return self.all_stopped(before) and self.settled(self.described_service(name), deployment)

    def openmetadata_bootstrap(self) -> None:
        """Run the repeatable catalog bootstrap (administrator password, bot tokens) once the services are stable.

        A failure is reported and never stops the session: the data chain does not depend on the catalog.
        """
        if OPENMETADATA_BOOTSTRAP not in self.names.one_shot:
            return
        try:
            self.one_shot(OPENMETADATA_BOOTSTRAP, OPENMETADATA_BOOTSTRAP_SECONDS)
        except HostSessionError as error:
            self.step(
                "openmetadata_bootstrap_failed", f"{error}; the host stays on and the data chain is not affected; run start or refresh again to repeat it"
            )

    def mlflow_user(self) -> None:
        """Make sure the model API's MLflow user exists with its stored login and may read the served models, once the services are stable.

        The task (``infra/services/scripts/mlflow_user.py``) creates or checks the user from its Parameter Store login. A failure is reported and never
        stops the session: the data chain does not depend on it, and the model API loads no model until it passes.
        """
        if MLFLOW_USER not in self.names.one_shot:
            return
        try:
            self.one_shot(MLFLOW_USER, MLFLOW_USER_SECONDS)
        except TaskExitError as error:
            if set(error.exits.values()) == {MLFLOW_USER_SKIPPED}:
                self.step(
                    "mlflow_user_skipped",
                    "the model API login is not stored yet, so no account was checked and the model API cannot load models; create the serving secrets, "
                    "then run start or refresh again",
                )
                return
            self.mlflow_user_failed(error)
            return
        except HostSessionError as error:
            self.mlflow_user_failed(error)
            return
        self.step("mlflow_user_ready")

    def mlflow_user_failed(self, error: HostSessionError) -> None:
        """Report the failed account check; the session goes on."""
        self.step(
            "mlflow_user_failed", f"{error}; the host stays on and the model API cannot load models until it passes; run start or refresh again to repeat it"
        )

    def service_stopped(self, name: str) -> bool:
        """True when ECS shows that the named service wants no task and has no running and no pending one. A service that still wants one can start it next."""
        service = self.described_service(name)
        return (service["desiredCount"], service["runningCount"], service["pendingCount"]) == (0, 0, 0)

    def openmetadata_stop(self) -> None:
        """Scale the catalog service to zero and wait, so OpenSearch and the server close their files before the instance goes.

        A failure is reported and never holds the host on.
        """
        name = self.names.services.get(OPENMETADATA_SERVICE)
        if name is None:
            return
        try:
            self.call("ecs", "update-service", ["--cluster", self.names.cluster, "--service", name, "--desired-count", "0"])
            self.wait("catalog service stop", lambda: self.service_stopped(name), OPENMETADATA_STOP_SECONDS, POLL_SECONDS)
            self.step("openmetadata_stopped")
        except HostSessionError as error:
            self.step("openmetadata_stop_failed", f"{error}; stopping the host anyway; the index rebuilds from the database after a restore")

    def final_backup(self, seconds: int = FINAL_BACKUP_SECONDS) -> None:
        """Take one more dump of every backed-up database, so that what the interval dumps have not yet seen survives the host stop.

        The restore reads the newest completed backup set. The interval dump writes one and so does this final dump. The backup service is scaled to zero and
        verified stopped first (the dump and the upload step then have the backup folder to themselves), and then the final backup one-shot runs the same dump
        and upload steps once: the dump step exits 0 only for a set whose every database reads back whole, the upload step starts only after that, takes only
        the set that dump wrote and writes the completion marker last, so a set that stopped half way has no marker and the restore never selects it.
        The one-shot must end with exit code 0 in both containers within ``seconds``. The launch names the task definition revision whose embedded scripts
        were checked against this checkout (``check_final_backup_scripts``) and carries a new task ID that the dump and upload steps check, so the upload
        never takes the set that an earlier dump left.

        It never holds the host on: a stack with no such one-shot (the backup is off) or a postgres task whose setup is not complete (its databases may not
        hold the restored history, and a new set would hide the older ones) skips it, and a failure is reported by name with the exit codes of the containers.
        The host stops anyway, because a failed stop leaves a billed host running; the newest usable completed set stays the restore point. An interruption or
        SIGTERM is reported and re-raised, so the caller still reaches its drain and host-off steps. The backup service stays at zero until the next start,
        unless the host-off request is refused: ``resume_interval_backup`` then gives it back its count, once the final task is known to have ended or never
        to have been launched.

        Recorded limits (docs/restore_after_teardown.md, "Known limits of the final dump"): it assumes one host sheet at a time.
        """
        self.final_definition = ""
        self.backup_hold, self.final_task_open, self.setup_failures = None, False, {}
        if POSTGRES_FINAL_BACKUP not in self.names.one_shot:
            self.final_backup_outcome = "skipped: the stack plans no final backup one-shot"
            self.step("final_backup_skipped", "the services stack plans no postgres_final_backup one-shot (the backup is off), so no final dump is taken")
            return
        try:
            if not self.postgres_setup():
                self.final_backup_outcome = f"skipped: the postgres setup is unfinished ({self.setup_state})"
                self.step(
                    "final_backup_skipped", f"the postgres setup is not complete ({self.setup_state}), so a dump could hide the restored history; none is taken"
                )
                return
            self.check_final_backup_scripts()
            service = self.names.services.get(POSTGRES_BACKUP)
            if service is None:
                raise HostSessionError("the services state has no postgres_backup service, so the backup folder cannot be held")
            was = self.described_service(service)["desiredCount"]
            self.backup_hold = (service, was)  # kept before the write: a reply that is lost after the write applied still leaves the count to give back
            try:
                self.call("ecs", "update-service", ["--cluster", self.names.cluster, "--service", service, "--desired-count", "0"])
            except HostSessionError as error:
                if refused_by_provider(error):
                    self.backup_hold = None  # the provider refused the write, so the service still has its count
                raise
            self.step("final_backup_service_scaled_down", service)
            self.wait("backup service stop", lambda: self.service_stopped(service) and self.tasks_stopped(service), FINAL_BACKUP_HOLD_SECONDS, POLL_SECONDS)
            self.one_shot(POSTGRES_FINAL_BACKUP, seconds, self.final_backup_overrides())
            self.final_backup_outcome = "taken"
            self.step("final_backup_taken", "every database was dumped, uploaded and marked complete; the restore starts from this set")
        except (KeyboardInterrupt, TerminationRequested):
            self.final_backup_outcome = "interrupted"
            self.step("final_backup_interrupted", "interrupted; the host is turned off now; a set without its completion marker is never restored")
            raise
        except HostSessionError as error:
            problem = f"{error}{self.name_failures(self.setup_failures)}"
            self.final_backup_outcome = f"failed: {problem}"
            self.step("final_backup_failed", f"{problem}; stopping the host anyway; the newest usable completed set stays the restore point")

    def check_final_backup_scripts(self) -> None:
        """Raise unless the registered final backup task definition embeds the dump and upload scripts of this checkout, and keep its ARN (with the revision) in
        ``final_definition``. A definition that was not applied after a change of the scripts runs older ones, and an old pair can mark a stale set complete,
        so the dump is reported as not taken before anything is changed. The launch names this revision: a family name resolves to the latest one."""
        family = self.names.one_shot[POSTGRES_FINAL_BACKUP]
        definition = self.call("ecs", "describe-task-definition", ["--task-definition", family]).get("taskDefinition", {})
        arn = definition.get("taskDefinitionArn")
        if not isinstance(arn, str) or not arn:
            raise HostSessionError(
                "ECS did not name the revision of the final backup task definition, so its scripts cannot be tied to the launch; no dump was taken"
            )
        listed = [item for item in definition.get("containerDefinitions", []) if isinstance(item, dict)]
        embedded = by_name(listed, "the containers of the final backup task definition", lambda problem: HostSessionError(f"{problem}; no dump was taken"))
        stale = [name for name, path in FINAL_BACKUP_SCRIPTS.items() if embedded.get(name, {}).get("command") != [self.script_text(path)]]
        if stale:
            raise HostSessionError(
                f"the registered final backup task definition runs other scripts than this checkout for {', '.join(stale)}: "
                "apply the services stack; no dump was taken"
            )
        self.final_definition = arn

    @staticmethod
    def script_text(path: Path) -> str:
        """The text of a local script; a script that cannot be read raises ``HostSessionError`` that names the file, so the dump is reported as not taken."""
        try:
            return path.read_text(encoding="utf-8")
        except (OSError, ValueError) as error:
            raise HostSessionError(
                f"the local script {path.name} cannot be read ({type(error).__name__}), so it cannot be checked against the task definition; no dump was taken"
            ) from None

    def resume_interval_backup(self) -> None:
        """After a refused host-off request, give the interval backup service the count it had before the final dump, when no final task can still run.

        The host stays on after a refusal, and without this the service stays at zero and no interval dump runs until the next start. While the final task may
        still run (it was launched and no stop was seen) the service stays at zero, so two dump containers never share the backup folder. A failed call is
        reported by name and never replaces the refusal that the caller raises.
        """
        if self.backup_hold is None or self.final_task_open:
            return
        name, count = self.backup_hold
        try:
            self.call("ecs", "update-service", ["--cluster", self.names.cluster, "--service", name, "--desired-count", str(count)])
        except HostSessionError as error:
            self.step("backup_service_restore_failed", f"{error}; the host stays on without interval dumps; run start or refresh to set {name} back")
            return
        self.backup_hold = None
        self.step("backup_service_restored", f"{name} back to {count}; the host-off request was refused, so the host stays on")

    def final_backup_overrides(self) -> dict[str, Any]:
        """The RunTask overrides of the final backup: a new task ID in both containers (``PG_BACKUP_TASK_ID``). The dump step writes it into its result file
        and the upload step takes only a result file that carries it, so it never uploads the set that an earlier dump left."""
        environment = [{"name": "PG_BACKUP_TASK_ID", "value": uuid.uuid4().hex}]
        return {"containerOverrides": [{"name": name, "environment": environment} for name in FINAL_BACKUP_CONTAINERS]}

    def running_job_tasks(self) -> list[JobTask]:
        """The job tasks of the project's families that are not STOPPED (a task that is stopping counts), listed as ``aws_tasks list`` lists them under its
        120-second cleanup limit. A listing that fails raises. ``TaskCleanup`` is imported here because ``aws_tasks`` imports this module."""
        from scripts.infrastructure.aws_tasks import TaskCleanup

        if self.job_names is None:
            raise HostSessionError("the session has no job task family names")
        cleanup = TaskCleanup(self, self.job_names)
        with cleanup.bounded():
            return cleanup.discover()

    def job_task_line(self, task: JobTask) -> str:
        """One running job task for the owner: its family, the last 8 characters of its ID and how long it has run, never an ARN."""
        shown = f"{task.family} {task.suffix}" + (" (writer)" if task.writer else "")
        return f"{shown}, run time unknown" if task.started_at is None else f"{shown} running {age_text(self.clock.wall() - task.started_at)}"

    def check_no_job_tasks(self, wait_seconds: int) -> None:
        """Return when no job task of the project runs; change nothing and raise ``HostSessionError`` otherwise.

        With running tasks the check polls every ``POLL_SECONDS`` until none runs and refuses when ``wait_seconds`` have passed (0: it refuses at once). The
        deadline bounds the polling; a listing in flight at the deadline may take up to its own 120-second limit more. A listing that fails is never read as
        "none running": the check refuses at once when the deadline has passed and after ``FAILED_POLLS_ALLOWED`` failed listings in a row otherwise. An
        interrupt or SIGTERM leaves the host on and says so.
        """
        if self.job_names is None:
            raise HostSessionError(
                "stop refused: the session has no job task family names, so running job tasks cannot be checked; --force-stop skips the check"
            )
        end, failed = self.clock.now() + max(wait_seconds, 0), 0
        shown: set[str] | None = None
        reported = self.clock.now()
        try:
            while True:
                tasks: list[JobTask] | None = None
                try:
                    tasks, failed = self.running_job_tasks(), 0
                except HostSessionError as error:
                    failed += 1
                    if failed >= FAILED_POLLS_ALLOWED or self.clock.now() >= end:
                        raise HostSessionError(
                            f"stop refused: the running job tasks could not be listed ({error}); nothing was changed; --force-stop skips the check"
                        ) from None
                if tasks is not None:
                    if not tasks:
                        self.step("job_tasks", "no job task is running")
                        return
                    lines = [self.job_task_line(task) for task in tasks]
                    now = self.clock.now()
                    if now >= end:
                        for line in lines:
                            self.step("job_task", line)
                        waited = f"; still running after a wait of {wait_seconds} s" if wait_seconds else ""
                        raise HostSessionError(
                            f"stop refused: {len(tasks)} job task(s) running ({'; '.join(lines)}){waited}; wait for them (stop --wait-seconds N) or end them "
                            "(aws_tasks stop); stop --force-stop turns the host off anyway and ends them"
                        )
                    names = {task.arn for task in tasks}
                    if names != shown or now - reported >= STOP_PROGRESS_SECONDS:
                        if names != shown:
                            for line in lines:
                                self.step("job_task", line)
                        self.step("stop_waiting", f"{len(tasks)} job task(s) running; {int(end - now)} s of the wait of {wait_seconds} s left")
                        shown, reported = names, now
                self.clock.sleep(min(POLL_SECONDS, end - self.clock.now()))
        except (KeyboardInterrupt, TerminationRequested):
            self.step("stop_interrupted", "interrupted while checking for job tasks; nothing was stopped and the host is still on; run stop again")
            raise

    def stop(self, wait_seconds: int = 0, force_stop: bool = False) -> None:
        """Check that no job task runs, take the final dump of the databases, stop the catalog service, then turn the host off and verify it.

        The check comes first and changes nothing: while a job task runs, ``stop`` refuses, or with ``wait_seconds`` waits up to that deadline for the tasks to
        end and then refuses. ``force_stop`` skips the check and reports that it did. An interruption or SIGTERM during the check leaves the host on. After the
        check, the final backup of the databases runs (``final_backup``), then the catalog drain, which also runs after an interruption of the final backup (the
        interruption still propagates after it); an interruption or SIGTERM during either still reaches the host-off step, which then holds every shutdown
        signal until it is verified. Known limits of the final dump under the operating rule of one host sheet at a time (overlapping stops, a job not yet
        visible to ECS, racing dump containers): docs/restore_after_teardown.md, "Known limits of the final dump".
        """
        if force_stop:
            self.step("stop_forced", "the running job task check is skipped by --force-stop; a job task that runs now ends with the host")
        else:
            self.check_no_job_tasks(wait_seconds)
        unwinding = True
        try:
            try:
                self.final_backup()
            finally:
                self.openmetadata_stop()
            unwinding = False
        finally:
            with deferred_signals(self.signal_held):
                self.host_off()
            self.settle_launches("stop", keep_error=unwinding)

    def stop_after_failure(self, command: str, keep_on: bool) -> None:
        """Stop and verify the host after a failed command, or leave it on for diagnosis; a failed stop is reported and the first failure still propagates.

        It never checks for running job tasks, unlike ``stop``: it is the cleanup of a command that already failed, and a refusal or a wait here would leave a
        failed host running and billed with nobody present. ``--keep-on`` is the way to keep the host; a job that a half-started host loses stays an
        unresolved launch, which a later host stop or start ends as cancelled (``settle_launches``), as for a job launched between the check of ``stop`` and
        its host-off call. Every shutdown signal is held from the first report to the verified host-off, so a second signal cannot cut the cleanup short; a
        signal during the launch settle that follows is reported and dropped, so the error that started the cleanup is the one the command raises. When the
        services had become stable, the cleanup first takes the final dump of the databases (``final_backup``, bounded by ``FINAL_BACKUP_FAILURE_SECONDS``, its
        failure only reported), because what the failed command left in them would be lost with the host.
        """
        with deferred_signals(self.signal_held):
            self.step(f"{command}_failed", "the host is left on" if keep_on else "stopping the host")
            if keep_on:
                self.cleanup_outcome = "kept_on"
                self.step("host_kept_on", "left on for diagnosis; run stop when done")
                return
            if self.services_ready:
                self.cleanup_final_backup()
            try:
                self.host_off()
            except HostSessionError as error:
                self.cleanup_outcome = f"host_off_failed: {error}"
                self.step("host_off_failed", f"the host may still be on; run stop ({error})")
                return
            self.cleanup_outcome = "host_off_verified"
        self.settle_launches("stop", keep_error=True)

    def cleanup_final_backup(self) -> None:
        """The optional final dump of a failed command's cleanup. Whatever it raises is reported and dropped, so the required host-off request that follows
        always runs and the failure that started the cleanup stays the one the command raises."""
        try:
            self.final_backup(FINAL_BACKUP_FAILURE_SECONDS)
        except Exception as error:
            self.final_backup_outcome = f"failed: {type(error).__name__}: {error}"
            self.step(
                "final_backup_failed", f"{type(error).__name__}: {error}; stopping the host anyway; the newest usable completed set stays the restore point"
            )

    def code_overrides(self, code: tuple[str, str] | None, mode: str = "install") -> dict[str, Any]:
        """The RunTask overrides of a code task: the run ID and digest of ``code`` when given, the CODE_MODE unless it is the default install and the text of
        the reviewed installer as the command."""
        environment = [] if code is None else [{"name": "CODE_RUN_ID", "value": code[0]}, {"name": "CODE_SHA256", "value": code[1]}]
        environment += [] if mode == "install" else [{"name": "CODE_MODE", "value": mode}]
        script = (CODE_IDENTIFY_SCRIPT if mode == "identify" else CODE_FETCH_SCRIPT).read_text(encoding="utf-8")
        return {"containerOverrides": [{"name": CODE_FETCH, "environment": environment, "command": [script]}]}

    def place_code(self, code: tuple[str, str] | None) -> tuple[str, str]:
        """Run the code tasks after host_prepare and answer the code run ID and digest of the checkout: with ``code`` (run ID, code digest) the install of that
        archive as /data/repo and then a separate verification that repo shows the release and the release holds every file of its archive; without it a check
        that the existing checkout is a complete release, which fails on a host that has none, and then the identity task, which reads the run ID that the
        install recorded beside the digest of the release repo shows (``read_identity``). Each task runs a reviewed script as its command. When a task ran and
        failed, a restore task makes repo show a verified checkout again, and the error says what repo shows. start stops the host before any service."""
        if CODE_FETCH not in self.names.one_shot:
            raise HostSessionError("the code_fetch one-shot is missing: apply the services stack with code_fetch_task_role_arn first")
        try:
            self.one_shot(CODE_FETCH, CODE_FETCH_SECONDS, self.code_overrides(code))
            if code is not None:
                self.one_shot(CODE_FETCH, CODE_FETCH_SECONDS, self.code_overrides(code, "verify"))
                self.step("code_verified", code[0])
        except TaskExitError as error:
            raise (HostSessionError if code is not None else CodeMissing)(f"{error}; {self.restore_code(code)}") from None
        except HostSessionError as error:
            raise HostSessionError(f"{error}; the code task did not run to its end, so what repo shows is not known; no service was deployed") from None
        return code if code is not None else self.read_identity()

    def tasks_stopped(self, name: str) -> bool:
        """True when every task ECS lists for the service, wanted RUNNING or STOPPED, has reached the status STOPPED.

        ``runningCount`` is 0 as soon as a task leaves RUNNING, while its containers still close their files in STOPPING, so the count alone does not show that
        Prometheus has let go of its data folder. Every listed task needs a description (``described``): an answer that omits a task, a failure entry or a
        description for another task raises, because the state is then in doubt and the restore must not run.
        """
        return self.all_stopped(self.service_tasks(name))

    def service_tasks(self, name: str) -> list[str]:
        """The ARN of every task ECS lists for the service, wanted RUNNING or STOPPED, once."""
        return list(dict.fromkeys(arn for desired in ("RUNNING", "STOPPED") for arn in self.listed("--service-name", name, desired)))

    def hold_prometheus_services(self) -> list[str]:
        """Scale the services that open the Prometheus data folder to zero and wait until ECS shows no running or pending task and every task STOPPED.

        The services keep desired count one in the stack, and ECS starts them as soon as the instance registers, so on a cold host and on a repeated start they
        can already run. ``deploy_services`` sets the count back to one after the restore. A service that the state does not name, that ECS does not have or
        that does not stop within ``PROMETHEUS_HOLD_SECONDS`` raises, and the restore does not run.
        """
        missing = [key for key in PROMETHEUS_SERVICES if key not in self.names.services]
        if missing:
            raise HostSessionError(
                f"the stack plans a prometheus_restore one-shot but the services state has no {', '.join(missing)} service, "
                "so the data folder cannot be held; no restore ran"
            )
        held = [self.names.services[key] for key in PROMETHEUS_SERVICES]
        for name in held:
            self.call("ecs", "update-service", ["--cluster", self.names.cluster, "--service", name, "--desired-count", "0"])
        self.step("prometheus_services_scaled_down", ", ".join(held))
        self.wait(
            "Prometheus services stop",
            lambda: all(self.service_stopped(name) and self.tasks_stopped(name) for name in held),
            PROMETHEUS_HOLD_SECONDS,
            POLL_SECONDS,
        )
        self.step("prometheus_services_stopped", ", ".join(held))
        return held

    def restore_prometheus(self) -> None:
        """Run the Prometheus history restore one-shot (monitoring/prometheus_history.py restore) while Prometheus and its shipper are stopped.

        The blocks of S3 that the data volume lacks are downloaded, verified and placed, so Prometheus opens them as its own at the deployment that follows. The
        two services are held at zero first and verified stopped, on a cold host and on a repeated start alike (``hold_prometheus_services``). A stack with no
        such one-shot (the history roles are not applied) starts as before and says so; a restore that fails stops the start.
        """
        if PROMETHEUS_RESTORE not in self.names.one_shot:
            self.step("prometheus_restore_skipped", "the services stack plans no prometheus_restore one-shot, so no metric history returns")
            return
        self.hold_prometheus_services()
        self.one_shot(PROMETHEUS_RESTORE, PROMETHEUS_RESTORE_SECONDS)
        self.step("prometheus_restored", "the metric history of S3 is on the data volume before Prometheus starts")

    def read_identity(self) -> tuple[str, str]:
        """The code run ID and digest of the release that repo shows, from the identity task (``infra/services/scripts/code_identify.py``): it prints one
        line from the record that the install wrote beside the digest, and this reads that line from the task's log. A host with no record is refused by
        name: give --code-run and --code-sha256 once, which writes it."""
        missing = (
            "start without --code-run needs the code run record of the release that repo shows (repo_releases/<digest>/run_id, written by an install with "
            "--code-run and --code-sha256); none was found. Give --code-run and --code-sha256 once; no service was deployed"
        )
        try:
            task = self.one_shot(CODE_FETCH, CODE_FETCH_SECONDS, self.code_overrides(None, "identify"))
        except TaskExitError:
            raise CodeMissing(missing) from None
        except HostSessionError as error:
            raise HostSessionError(f"{error}; the identity task did not run to its end, so the code run is not known; no service was deployed") from None
        found = self.wait("code identity log", lambda: self.identity_line(task), CODE_IDENTITY_SECONDS, TASK_POLL_SECONDS)
        self.step("code_identity", found[0])
        return found

    def log_events(self, group: str, stream: str) -> list[dict[str, Any]] | None:
        """Every event of one log stream, read from its start to its end: CloudWatch answers in pages, some of them empty, and ``nextForwardToken`` repeats
        when no page follows. None while the stream does not exist. The reading is bounded by the deadline of the running wait, and a log that passes it
        raises, so no caller gets the first pages of a log as the whole log. A page without a list of event objects or without a token raises too: only a
        repeated token ends a log."""
        events: list[dict[str, Any]] = []
        token = ""
        while True:
            arguments = ["--log-group-name", group, "--log-stream-name", stream, "--start-from-head"]
            try:
                page = self.call("logs", "get-log-events", arguments + (["--next-token", token] if token else []))
            except HostSessionError as error:
                if "ResourceNotFound" in str(error):
                    return None
                raise
            found, following = page.get("events"), page.get("nextForwardToken")
            if not isinstance(found, list) or not all(isinstance(event, dict) for event in found):
                raise HostSessionError("a log page holds no list of events, so the log was not read to its end")
            if not isinstance(following, str) or not following:
                raise HostSessionError("a log page holds no token, so the log was not read to its end")
            events += found
            if following == token:
                return events
            token = following

    def identity_line(self, task: str) -> tuple[str, str] | None:
        """The identity of the identity task's log: (run ID, digest), or None while the log has no such line yet."""
        stream = f"{CODE_LOG_CONTAINER}/{CODE_LOG_CONTAINER}/{task.rsplit('/', 1)[-1]}"
        events = self.log_events(self.names.log_group, stream)
        if events is None:
            return None
        found = [CODE_IDENTITY.fullmatch(str(event.get("message", "")).strip()) for event in events]
        lines = [(item.group(1), item.group(2)) for item in found if item is not None]
        return lines[-1] if lines else None

    def restore_code(self, code: tuple[str, str] | None) -> str:
        """Run the restore task after a failed code task and answer what repo shows, from the task's own exit code."""
        try:
            self.one_shot(CODE_FETCH, CODE_FETCH_SECONDS, self.code_overrides(code, "restore"))
        except TaskExitError:
            return "repo shows no verified checkout, an empty folder; no service was deployed; run start with --code-run and --code-sha256"
        except HostSessionError as error:
            return f"the check of repo after the failure did not run ({error}), so what repo shows is not known; no service was deployed"
        self.step("code_restored", "repo shows a verified checkout")
        return "repo shows a verified checkout, not the requested code; no service was deployed"

    def read_code_record(self) -> tuple[str, str] | None:
        """The code run record kept outside the data volume (an object in the data bucket, ``<run ID> <digest>``), or None when there is none or the session
        names no bucket. An unreadable or malformed record raises, so a fresh volume never installs an archive nobody named."""
        try:
            text = self.read_state(CODE_RECORD_KEY)
        except HostSessionError as error:
            raise HostSessionError(f"the code run record cannot be read ({error})") from None
        if text is None:
            return None
        match = CODE_RECORD.fullmatch(text)
        if match is None:
            raise HostSessionError("the code run record holds an unexpected form; give --code-run and --code-sha256 once")
        return match.group(1), match.group(2)

    def write_code_record(self, identity: tuple[str, str]) -> None:
        """Keep the run ID and digest of the code that repo shows outside the data volume. A failed write is reported and never fails the session."""
        if not self.names.code_record_bucket:
            return
        try:
            self.write_state(CODE_RECORD_KEY, f"{identity[0]} {identity[1]}")
        except HostSessionError as error:
            self.step("code_record_not_written", f"{error}; a fresh data volume then needs --code-run and --code-sha256")
            return
        self.step("code_record_written", identity[0])

    def place_recorded_code(self, code: tuple[str, str] | None) -> tuple[str, str]:
        """``place_code``, then the record outside the volume. Without ``code`` and with no checkout or no record on the host, the stored record names the
        archive to install; the checkout on the host always wins when it has a record."""
        try:
            identity = self.place_code(code)
        except CodeMissing:
            recorded = self.read_code_record()
            if recorded is None:
                raise
            self.step("code_record_used", recorded[0])
            identity = self.place_code(recorded)
        self.write_code_record(identity)
        return identity

    def ended_log(self, group: str, task: str, container: str, last: re.Pattern[str], seconds: int) -> tuple[list[str], bool, str, bool]:
        """The newest good read of the log of an ended container: its lines, whether ``last`` matched one in time, when it began (UTC, empty without a good
        read) and whether a later read failed. A line can arrive after any read, so the log is read again until it has that line, for at most ``seconds``."""
        stream = f"{container}/{container}/{task.rsplit('/', 1)[-1]}"
        lines: list[str] = []
        closed, began, failed = False, "", False

        def found() -> bool:
            nonlocal lines, began, failed
            if self.deadline is not None and self.clock.now() >= self.deadline:
                return False  # no call can start any more, so this is no failed read
            now, failed = self.utc_text(), True
            events = self.log_events(group, stream)
            if events is not None:
                lines, began, failed = [str(event.get("message", "")).strip() for event in events], now, False
            return any(last.fullmatch(line) for line in lines)

        with contextlib.suppress(HostSessionError):
            closed = self.wait(f"{container} log", found, seconds, TASK_POLL_SECONDS)
        return lines, closed, began, failed

    def name_failures(self, failures: dict[str, tuple[str, int]]) -> str:
        """What failed in each task, for the end of an error: the end of the task ID, the container and its exit code. This reads no log. ``failed_tasks`` keeps
        the tasks, and ``explain_failures`` reads why they failed when nothing else is left to do."""
        self.failed_tasks |= {task: container for task, (container, _) in failures.items()}
        return "".join(f"; task {task[-TASK_ID_END:]}: container {container} exited with code {code}" for task, (container, code) in failures.items())

    def failure_reason(self, task: str, container: str, seconds: int) -> str:
        """The refusal line of a failed container from its log, or else what the newest good read showed, when it began and whether a later read failed."""
        group, refusal = (self.names.log_group, CATALOG_REFUSAL) if container == CATALOG_SETUP else (self.names.postgres_log_group, SETUP_REFUSAL)
        lines, _, began, failed = self.ended_log(group, task, container, refusal, seconds)
        refused = [line for line in lines if refusal.fullmatch(line)]
        errors = [f"; the last error line of that read: {line}" for line in lines if any(word in line for word in ERROR_WORDS)]
        read = f"the read of its log that began at {began} showed no refusal line{''.join(errors[-1:])}{'; a later read failed' if failed else ''}"
        return shown(ARN_TEXT.sub("<arn>", refused[-1] if refused else read if began else "no read of its log succeeded"))

    def explain_failures(self, command: str) -> None:
        """Show why each task in ``failed_tasks`` failed. Only this reads a log for a reason, and ``main`` calls it when the command has nothing left to do: its
        error is shown and the host is off or stays on. It reads nothing after an interrupt or while a host-off is not verified. Each log gets an equal time.
        A failure here is reported and changes nothing else."""
        if self.interrupted or self.host_off_open:
            return
        share = FAILURE_LOG_SECONDS // max(len(self.failed_tasks), 1)
        try:
            for task, container in self.failed_tasks.items():
                write_error(f"{command} reason: task {task[-TASK_ID_END:]}, container {container}: {self.failure_reason(task, container, share)}\n")
        except (Exception, KeyboardInterrupt) as error:
            write_error(f"{command} reason: the reading of the logs ended early ({type(error).__name__})\n")

    @staticmethod
    def primary_of(service: dict[str, Any]) -> tuple[str, str]:
        """The ID and the task definition of the one PRIMARY deployment of a service; empty texts when ECS lists none or more than one."""
        found = [deployment for deployment in service["deployments"] if deployment["status"] == "PRIMARY"]
        return (str(found[0]["id"]), str(found[0]["taskDefinition"])) if len(found) == 1 else ("", "")

    def primary_task_definition(self, service: str) -> str:
        """The task definition of the one PRIMARY deployment of a service, or an empty text when ECS names no single one."""
        return self.primary_of(self.described_service(service))[1]

    @staticmethod
    def failed_setup(task: dict[str, Any]) -> tuple[str, int] | None:
        """The first setup container of a database task that ended with an exit code other than 0, with that code. A container that stopped without an exit
        code never ran, so it is no failure of the setup."""
        ended = {item["name"]: item.get("exitCode") for item in task["containers"] if item["lastStatus"] == "STOPPED"}
        return next(((name, ended[name]) for name in SETUP_CONTAINERS if ended.get(name)), None)

    def postgres_setup(self, forced: tuple[str, str] | None = None) -> bool:
        """True when the database task of one deployment runs its server and every setup container of it (the backup fetch while restore is on, the roles and
        databases with their restore) ended with exit code 0. That deployment is ``forced``, the ID and the task definition of the one that the caller
        started, or else the PRIMARY one that ECS names. A forced deployment keeps the task definition, so the deployment ID decides which tasks count.

        ECS can stop a task of the deployment and start another one, so only the one task that ECS wants RUNNING can finish the setup. ``setup_failures`` keeps
        the container and the exit code of each failed setup, and the caller names them in its error (``name_failures``). The failed setup of the wanted task
        raises, and so do ``FAILED_SETUPS_END`` failed setups, unless the wanted task finished its own. Anything else is not completion: the answer is then
        False and ``setup_state`` names what is unfinished. ``setup_task`` becomes the task only after every check has passed: its log tells whether a recovery
        is owed. Without ``forced`` (a stop, which waits for nothing here) only the tasks that ECS lists as wanted are read."""
        self.setup_task = self.setup_state = ""
        name = self.names.services.get(FIRST_SERVICE)
        if name is None:
            self.setup_state = "the session names no database service"
            return False
        tasks = self.described(self.service_tasks(name) if forced else self.listed("--service-name", name))
        if not tasks:
            self.setup_state = "no running database task"
            return False
        current = forced or self.primary_of(self.described_service(name))
        if not all(current):
            self.setup_state = "the current deployment is not known"
            return False
        started = [task for task in tasks if task.get("startedBy") == current[0]]
        wanted = [task for task in started if task["desiredStatus"] == "RUNNING"]
        self.setup_failures |= {task["taskArn"]: failed for task in started if (failed := self.failed_setup(task))}
        unfinished = [] if wanted else [f"the task is {task['lastStatus']}, to be {task['desiredStatus']}" for task in started]
        if not started:
            unfinished.append("no task of the current deployment")
        if any(task["desiredStatus"] == "RUNNING" and not task.get("startedBy") for task in tasks):
            unfinished.append("a task names no deployment")
        if len(wanted) > 1:
            unfinished.append("more than one wanted task of the current deployment")
        elif wanted:
            unfinished += self.unfinished_task(wanted[0], current[1])
        failures = len(self.setup_failures)
        if unfinished and (failures >= FAILED_SETUPS_END or len(wanted) == 1 and wanted[0]["taskArn"] in self.setup_failures):
            raise HostSessionError(f"postgres setup failed in {failures} database task(s); {SETUP_LEFT}")
        if not unfinished:
            self.setup_task = str(wanted[0]["taskArn"])
        self.setup_state = ", ".join(unfinished)
        return not unfinished

    @staticmethod
    def unfinished_task(task: dict[str, Any], definition: str) -> list[str]:
        """What the one wanted database task has not finished."""
        containers = {item["name"]: item for item in task["containers"]}
        unfinished = [f"{name} is not in the task" for name in (DATABASE_SERVER, SETUP_CONTAINERS[-1]) if name not in containers]
        if task["taskDefinitionArn"] != definition:
            unfinished.append("the task does not show the task definition of the current deployment")
        for name in (item for item in SETUP_CONTAINERS if item in containers):
            if (containers[name]["lastStatus"], containers[name].get("exitCode")) != ("STOPPED", 0):
                unfinished.append(f"{name} {containers[name]['lastStatus']}")
        if DATABASE_SERVER in containers and containers[DATABASE_SERVER]["lastStatus"] != "RUNNING":
            unfinished.append(f"the server container is {containers[DATABASE_SERVER]['lastStatus']}")
        if task["lastStatus"] != "RUNNING":
            unfinished.append(f"the task is {task['lastStatus']}, to be {task['desiredStatus']}")
        return unfinished

    def databases_log(self) -> list[str]:
        """The log lines of the databases container of the current postgres task, read to its closing line. Everything else raises, because it shows neither an
        owed recovery nor empty databases for certain. The owed ID stays on the data volume, so the next start finds it."""
        if not self.setup_task:
            raise HostSessionError("the log of the postgres_databases container cannot be read: no finished setup of the current database task is known")
        if not self.names.postgres_log_group:
            raise HostSessionError("the log of the postgres_databases container cannot be read: the log group of the postgres task is not known")
        lines, closed, _, _ = self.ended_log(self.names.postgres_log_group, self.setup_task, "postgres_databases", SETUP_CLOSING_LINE, SETUP_LOG_SECONDS)
        if not closed:
            raise HostSessionError(
                "the log of the postgres_databases container was not read to its closing line (postgres_databases: setup complete) within "
                f"{SETUP_LOG_SECONDS} s, so the reads do not show whether a catalog recovery is owed or the databases are empty; "
                "run the command again. A services stack that was applied before this line existed never prints it: turn the host on with start --keep-on "
                "(it ends with this message and leaves the host on), apply the services stack, then run start --catalog-recovery once when the older setup "
                "may have restored the databases of this data volume, or start when it did not"
            )
        return lines

    def read_state(self, key: str) -> str | None:
        """The text of a host state object kept outside the data volume (in the data bucket), or None when there is none or the session names no bucket.
        A failed read raises."""
        if not self.names.code_record_bucket:
            return None
        with tempfile.TemporaryDirectory(prefix="host_state_") as folder:
            target = Path(folder) / "object"
            try:
                self.call("s3api", "get-object", ["--key", key, str(target)])
            except HostSessionError as error:
                if "NoSuchKey" in str(error):
                    return None
                raise
            return target.read_text(encoding="utf-8").strip() if target.exists() else ""

    def write_state(self, key: str, text: str) -> None:
        """Store a host state object; S3 answers the put only once the object is stored. A failed write raises."""
        if not self.names.code_record_bucket:
            raise HostSessionError("the session names no data bucket")
        with tempfile.TemporaryDirectory(prefix="host_state_") as folder:
            body = Path(folder) / "object"
            body.write_text(f"{text}\n", encoding="utf-8")
            self.call("s3api", "put-object", ["--key", key, "--body", str(body), "--content-type", "text/plain"])

    def owed_recovery(self) -> str:
        """Why a catalog recovery is owed, or an empty text. A restore owes one while the owed ID that the postgres setup printed differs from the ID of the
        last completed recovery. The marker owes one too: ``start --catalog-recovery`` asked for it, no restore stands behind it and no owed ID shows it. The
        recovery is idempotent, so a record that is lost or cannot be read repeats it and never skips it. The empty text needs two answers: no marker is in
        the bucket, and the setup printed that nothing is owed or the ID that is recorded as done. It raises when the bucket or the setup is not known."""
        if not self.names.code_record_bucket:
            raise HostSessionError("the session names no data bucket, so it is not known whether a catalog recovery is owed")
        try:
            if self.read_state(CATALOG_PENDING_KEY) is not None:
                return "a start with --catalog-recovery asked for it"
        except HostSessionError as error:
            return f"the marker of --catalog-recovery cannot be read ({error})"
        if not self.owed_id:
            raise HostSessionError("the setup of the current database task was not read, so it is not known whether a catalog recovery is owed")
        if self.owed_id == NOTHING_OWED:
            return ""
        try:
            done = self.read_state(CATALOG_DONE_KEY)
        except HostSessionError as error:
            return f"databases were restored and the record of the last recovery cannot be read ({error})"
        return "" if done == self.owed_id else f"databases were restored and no recovery is recorded for that restore ({self.owed_id})"

    def catalog_recovery(self) -> None:
        """Bring the catalog to the newest committed snapshot of each layer (the ``restore`` step of the catalog setup one-shot, which runs on the host under
        its own role with the root credential) when it is owed (``owed_recovery``). Only a recovery that succeeded is recorded, so a failed one is repeated by
        the next start."""
        reason = self.owed_recovery()
        if not reason:
            return
        self.step("catalog_recovery_owed", reason)
        try:
            lines = self.catalog_setup("restore", seconds=CATALOG_RESTORE_SECONDS)
        except HostSessionError as error:
            raise HostSessionError(f"catalog restore failed: {error}") from None
        counts = restore_counts(lines)
        self.step("catalog_restored", ", ".join(f"{word} {count}" for word, count in sorted(counts.items())) or "no table to restore")
        self.record_recovery()

    def record_recovery(self) -> None:
        """Record the owed ID as done and remove the marker of ``--catalog-recovery``. What fails is reported and the next start repeats the recovery."""
        if self.owed_id not in ("", NOTHING_OWED):
            try:
                self.write_state(CATALOG_DONE_KEY, self.owed_id)
            except HostSessionError as error:
                self.step("catalog_recovery_done_not_written", f"{error}; the next start repeats the catalog recovery")
        try:
            self.call("s3api", "delete-object", ["--key", CATALOG_PENDING_KEY])
        except HostSessionError as error:
            self.step("catalog_recovery_marker_not_cleared", f"{error}; the next start repeats the catalog recovery")

    def reload_overrides(self, model: str, code: tuple[str, str]) -> dict[str, Any]:
        """The RunTask overrides of one reload launch: every container of the features task gets the variables the jobs stack leaves empty for it. The launch
        is the feast container reloading ``model`` (LAYER_PHASE reload); every build container ends at once. A variable this tool cannot fill is refused."""
        if self.names.reload is None:
            raise HostSessionError("the jobs stack has no features host task")
        values = {
            "RUN_ID": compose_run_id("reload", new_run_hex(), 1, MODEL_NAMES[model]),
            "CODE_RUN_ID": code[0],
            "CODE_SHA256": code[1],
            "POLARIS_URI": f"http://{self.names.host_address}:{POLARIS_PORT}/api/catalog",
            "LAYER_PHASE": RELOAD_PHASE,
            "RELEASE_MODEL": model,
            "FEATURES_RUN": "",
            "INPUT_RUN_ID": "",
            "FEATURE_SET": "",
            "LINEAGE_INVOCATION": "",  # a reload belongs to no pipeline run, so it has no identity to send lineage events under and sends none
            "HAI_DEADLINE_UTC": "",  # a reload has no launch library to set a launch deadline: its driver counts from its init container
        }
        unknown = sorted({name for names in self.names.reload.variables.values() for name in names if name not in values})
        if unknown:
            raise HostSessionError(f"the features task has variables that the reload cannot fill: {', '.join(unknown)}")
        return {
            "containerOverrides": [
                {"name": container, "environment": [{"name": name, "value": values[name]} for name in names]}
                for container, names in self.names.reload.variables.items()
            ]
        }

    def reload_outcome(self, model: str, task: str) -> dict[str, Any] | None:
        """The result of a finished reload launch, from the task's log in the jobs log group: the one JSON line that ``scripts.features.online_reload`` prints
        for ``model`` (outcome ``loaded``, ``already_loaded`` or ``skipped``), with the fields of its outcome (``complete_result``). The log is read to its
        end (``log_events``), so the one line counts across every page.
        None when the log has no such line within ``RELOAD_OUTCOME_SECONDS``, which bounds the reading of the pages too (a log that never ends is
        unknown), has more than one line of a result for the set on any page, has a line without its fields or cannot be read: the task exited 0, so its
        reload finished, and only the report of its outcome is missing."""
        if not self.names.jobs_log_group:
            return None
        stream = f"{RELOAD_LOG_STREAM}/{task.rsplit('/', 1)[-1]}"

        def line() -> list[dict[str, Any]] | None:
            events = self.log_events(self.names.jobs_log_group, stream)
            found = [result_line(str(event.get("message", "")), model) for event in events or []]
            return [item for item in found if item is not None] or None

        try:
            results = self.wait(f"online store reload log of set {model}", line, RELOAD_OUTCOME_SECONDS, TASK_POLL_SECONDS)
        except HostSessionError:
            return None
        return results[0] if len(results) == 1 and complete_result(results[0]) else None

    def reload_online_store(self, code: tuple[str, str]) -> list[str]:
        """Reload the online store of every online model set: one launch of the features task per set (``online_sets``), one after the other, each a
        feast container that loads the newest run of the set with load evidence again (``scripts.features.online_reload``). The store keeps no snapshot, so
        it is empty after every start. A launch that is refused, fails or passes its deadline raises, and ``start`` then stops the host unless ``keep_on``.

        A launch that ends ``skipped`` (a held newer run on a changed schema) is no failure: it loaded nothing, and the report names the set, the held run and
        the reason. The sets whose result says that no features table exists yet (``tables_absent``) share one line. A launch whose outcome its log did not
        confirm in time is reported as unknown, never as reloaded. Two closing lines keep the two apart: the sets whose result confirmed a skip serve no
        online features, and the sets whose outcome is unknown may not. The answer is the sets that are not confirmed loaded (absent, skipped, then
        unknown)."""
        absent: list[str] = []
        skipped: list[str] = []
        unknown: list[str] = []
        for model in online_sets():
            try:
                task = self.one_shot(f"{ONLINE_RELOAD}_{model}", ONLINE_RELOAD_SECONDS, self.reload_overrides(model, code))
            except HostSessionError as error:
                raise HostSessionError(f"online store reload of set {model} failed: {error}") from None
            outcome = self.reload_outcome(model, task)
            if outcome is None:
                unknown.append(model)
                self.step(
                    "online_store_reload_outcome_unknown",
                    f"{model}: the launch exited 0 but this command could not confirm its outcome from its log; check the set's online store",
                )
            elif outcome["outcome"] == "skipped" and outcome.get("tables_absent") is True:
                absent.append(model)
            elif outcome["outcome"] == "skipped":
                skipped.append(model)
                self.step("online_store_reload_skipped", f"{model}: {outcome['reason']}")
            else:
                self.step("online_store_reloaded", model)
        if absent:
            self.step("features_tables_absent", f"{', '.join(absent)}: the features tables do not exist yet, so nothing was loaded; a features run makes them")
        if skipped:
            self.step(
                "online_store_not_loaded",
                f"{', '.join(skipped)}: skipped, so no online features and no online predictions from these sets' models, until a reload loads them",
            )
        if unknown:
            self.step(
                "online_store_reload_unconfirmed",
                f"{', '.join(unknown)}: the outcome of the reload is unknown, so these sets may serve no online features; check their online stores",
            )
        return absent + skipped + unknown

    def refuse_missing_inputs(self, code: tuple[str, str] | None) -> None:
        """Refuse, before the host turns on, a start that cannot place its code or reload the online store."""
        if CODE_FETCH not in self.names.one_shot:
            raise HostSessionError(
                "--code-run needs the code_fetch one-shot; apply the services stack with code_fetch_task_role_arn first"
                if code is not None
                else "start needs the code_fetch one-shot to read the code run record; apply the services stack with code_fetch_task_role_arn first"
            )
        self.refuse_missing_reload()
        if code is None and not self.names.log_group:
            raise HostSessionError("the platform output log_group_names has no airflow group, so the code identity cannot be read")

    def refuse_missing_reload(self) -> None:
        """Refuse, before anything changes, a command that cannot reload the online store at its end."""
        if self.names.reload is None:
            raise HostSessionError(
                "the jobs stack has no features host task (output host_run_tasks.features.task_definition is null or missing), so the online store cannot "
                "be reloaded; apply the jobs stack with host jobs enabled first"
            )
        if not self.names.host_address:
            raise HostSessionError("the platform output host_private_ip is missing, so the reload task has no Polaris address")

    def start(self, keep_on: bool = False, code: tuple[str, str] | None = None, catalog_recovery: bool = False, new_databases: bool = False) -> None:
        """Host on, host_prepare, the code checkout, the Prometheus history restore, every service redeployed and stable, then the online store reloaded.
        Any failure, interruption or SIGTERM stops the host unless ``keep_on``. ``code`` (run ID, code digest) is the code of the reload launch too;
        without it the identity task reads it from the record of the release repo shows. start refuses before the host turns on when the stack has no
        code one-shot or no features task. ``catalog_recovery`` runs the catalog recovery although no database is restored, for a data volume that was made
        from a snapshot: its databases have data, but S3 may hold later commits. The marker is written before the host turns on. ``new_databases``
        accepts empty databases (the first start of an account, or a wanted new disk with no backup) and skips no other check. When the databases setup then
        says that the catalog database is empty, there is no catalog to reload from: the start ends in success after the services and names the commands that
        make the catalog, with the reload last (``name_catalog_commands``). A start that succeeded ends with the paused DAGs (``report_paused_dags``)."""
        self.refuse_missing_inputs(code)
        if catalog_recovery:
            try:
                self.write_state(CATALOG_PENDING_KEY, "catalog recovery asked for")
            except HostSessionError as error:
                raise HostSessionError(f"the pending marker of the catalog recovery could not be written, so the host was not started: {error}") from None
        succeeded = False
        try:
            self.host_on()
            self.one_shot(HOST_PREPARE, HOST_PREPARE_SECONDS)
            identity = self.place_recorded_code(code)
            self.restore_prometheus()
            self.deploy_services(new_databases)
            self.catalog_recovery()
            self.mlflow_user()
            if self.catalog_absent:
                self.name_catalog_commands()
            else:
                self.reload_online_store(identity)
                self.openmetadata_bootstrap()
            succeeded = True
        finally:
            if not succeeded:
                self.stop_after_failure("start", keep_on)
        self.report_paused_dags()

    def scheduled_dags(self, expected: tuple[str, ...]) -> tuple[list[str], list[str]] | str:
        """The paused and the active DAGs of ``expected`` from the newest line of the running host state exporter, or why that line does not tell them. Only
        whole lines about another source are passed over: a line that is cut or malformed is never replaced by an older good one."""
        tasks = self.listed("--service-name", self.names.services[MONITORING_COMPONENT])
        if len(tasks) != 1:
            raise HostSessionError(f"the monitoring service has {len(tasks)} running tasks instead of one")
        stream = f"{STATE_EXPORTER}/{STATE_EXPORTER}/{tasks[0].rsplit('/', 1)[-1]}"
        lines = [str(event.get("message", "")).strip() for event in self.log_events(self.names.monitoring_log_group, stream) or []]
        newest = next((line for line in reversed(lines) if OTHER_SOURCE.fullmatch(line) is None), None)
        if newest is None:
            return "the exporter has not read the DAG list yet"
        if failed := SCHEDULED_DAGS_FAILED.fullmatch(newest):
            named = (failed["missing"] or "").split(",")
            missing = [name for name in expected if name in named]
            return f"the DAG list lacks {', '.join(missing)}" if missing else "the newest reading of the DAG list failed"
        found = SCHEDULED_DAGS.fullmatch(newest)
        if found is None:
            return "the newest line of the exporter is not a whole reading"
        paused, active = ([] if names == "-" else names.split(",") for names in found.groups())
        if missing := [name for name in expected if name not in (*paused, *active)]:
            return f"the newest reading lacks {', '.join(missing)}"
        return (paused, active) if sorted(paused + active) == sorted(expected) else "the newest reading names other DAGs than the DAG files"

    def paused_dags(self) -> str:
        """What the report says: the paused DAGs, none, or unknown with the reason."""
        look, problem = "open Airflow with: bash scripts/open_ui.sh airflow", ""

        def reading() -> tuple[list[str], list[str]] | None:
            nonlocal problem
            found = self.scheduled_dags(expected)
            problem = f" ({found})" if isinstance(found, str) else ""
            return None if isinstance(found, str) else found

        try:
            expected = scheduled_dags()
            if MONITORING_COMPONENT not in self.names.services or not self.names.monitoring_log_group:
                raise HostSessionError("the stack has no monitoring service or no monitoring log group")
            paused, active = self.wait("a reading of the DAG list by the host state exporter", reading, SCHEDULED_DAGS_SECONDS, POLL_SECONDS)
        except (HostSessionError, ValueError, KeyboardInterrupt, TerminationRequested) as error:
            reason = f"{error}{problem}" if isinstance(error, (HostSessionError, ValueError)) else "the reading was interrupted"
            return f"unknown: {reason}. A DAG that has a schedule can be paused, and its runs are then skipped. To look, {look}"
        if not paused:
            return f"none; on: {', '.join(active)}"
        return (
            f"{', '.join(paused)}: paused although a schedule is set, so Airflow skips every scheduled run. Nothing failed and nothing was "
            f"started. To switch a DAG on, {look}, open the DAG and use the switch beside its name. Airflow can then start the last missed run at once"
        )

    def report_paused_dags(self) -> None:
        """Name every DAG that has a schedule and is paused, at the end of a production start. Only production has schedules (``ingestion_schedule``), so
        another set is not read. This changes nothing and fails nothing: what cannot be read is unknown, and a closed output is passed over."""
        if self.environment != PRODUCTION:
            return
        restore = self.safe_report()
        try:
            self.step("paused_dags", self.paused_dags())
        finally:
            restore()

    def name_catalog_commands(self) -> None:
        """Say that the catalog does not exist yet and print the commands that make it and then reload the online store, in their order."""
        self.step(
            "catalog_absent",
            "the code and the services are in place and the host stays on; the databases setup says that the catalog database is empty, so the online store "
            "was not reloaded. Run the next commands in this order, one after the other, while the host is on. Put an approval word of your own in place of "
            "APPROVAL_ID (letters, digits, dashes and underscores)",
        )
        for number, command in enumerate(CATALOG_COMMANDS, 1):
            self.step(f"next_command_{number}", f"bash scripts/host.sh {command}")

    def check_first_start(self) -> None:
        """Refuse a first start that ``start`` cannot finish, or one on a host that is not at zero. Read only."""
        if CODE_FETCH not in self.names.one_shot:
            raise HostSessionError(f"nothing was changed: the code one-shot task definition is not registered; {apply_first('services')}")
        if self.names.reload is None:
            raise HostSessionError(f"nothing was changed: the jobs stack has no features host task; {apply_first('jobs')}")
        try:
            group = self.group_state()
        except HostSessionError as error:
            raise HostSessionError(f"nothing was changed: {error}; run the same command again") from None
        if group["DesiredCapacity"] != 0 or group["Instances"]:
            raise HostSessionError(
                f"nothing was changed: the host is not at zero (desired capacity {group['DesiredCapacity']}, group instances "
                f"{len(group['Instances'])}); after a first start that stopped, run bash scripts/host.sh stop and then "
                "scripts/infrastructure/owner/code_checkout.sh --first-start again; a host with your services needs no first start"
            )
        self.step("first_start_ready", "the code one-shot is registered and the host is at zero")

    def state_report(self) -> str:
        """What the session read its names from: the serial of the services state and the number of services and one-shot tasks."""
        serial = "unknown" if self.names.state_serial is None else str(self.names.state_serial)
        return f"serial {serial}; {len(self.names.services)} service(s), {len(self.names.one_shot)} one-shot task(s)"

    def check_refreshable(self, code: tuple[str, str] | None) -> None:
        """Refuse a refresh before it changes anything: code the stack cannot place, a stack that cannot reload the online store, a host that is not one
        registered instance in the capacity provider, a running job task or a service in the state that ECS does not have.
        ``TaskCleanup`` lists the job tasks as ``aws_tasks list`` does; it is imported here because ``aws_tasks`` imports this module."""
        from scripts.infrastructure.aws_tasks import TaskCleanup

        if code is not None and CODE_FETCH not in self.names.one_shot:
            raise HostSessionError("--code-run needs the code_fetch one-shot; apply the services stack with code_fetch_task_role_arn first")
        self.refuse_missing_reload()
        group, active = self.group_state(), self.active_instances()
        counts = f"desired capacity {group.get('DesiredCapacity')}, group instances {len(group.get('Instances', []))}, active container instances {len(active)}"
        if group.get("DesiredCapacity") != 1 or len(group.get("Instances", [])) != 1 or len(active) != 1:
            raise HostSessionError(f"refresh refused: it needs exactly one registered container instance ({counts}); run start to turn the host on")
        if active[0].get("capacityProviderName") != self.names.provider:
            raise HostSessionError("refresh refused: the container instance is registered but is not in the capacity provider; run start or wait")
        if self.job_names is None:
            raise HostSessionError("refresh refused: the session has no job task family names, so running job tasks cannot be checked")
        tasks = TaskCleanup(self, self.job_names).list_tasks()
        if tasks:
            shown = ", ".join(f"{task.family} {task.suffix}" for task in tasks)
            raise HostSessionError(f"refresh refused: {len(tasks)} job task(s) running ({shown}); wait for them or run aws_tasks stop")
        _, absent = self.lookup_services()
        if absent:
            raise HostSessionError(
                f"refresh refused: ECS does not have {', '.join(absent)}, which the services state names (state {self.state_report()}); "
                "apply the services stack, or run refresh from the checkout that holds the newest services state"
            )

    def refresh(self, code: tuple[str, str] | None = None) -> None:
        """New code on a host that is on: host_prepare, the code checkout, every service of the services state redeployed and stable, the online store
        reloaded (its service is redeployed too and keeps no snapshot) and the catalog bootstrap.

        The host must be exactly one registered container instance and no job task may run; refresh never changes the desired capacity. A failure after
        the checks, an interruption or SIGTERM never stops the host: it is reported and the host stays on, so the owner reads what failed and runs it again.
        """
        self.step("services_state", self.state_report())
        self.check_refreshable(code)
        self.step("refresh_checked", "one registered instance, no job task running, every named service present")
        try:
            self.one_shot(HOST_PREPARE, HOST_PREPARE_SECONDS)
            identity = self.place_recorded_code(code)
            self.deploy_services()
            owed = self.owed_recovery()
            if owed:
                self.step("catalog_recovery_owed", f"{owed}; refresh does not run it, the next start does")
            self.mlflow_user()
            self.reload_online_store(identity)
            self.openmetadata_bootstrap()
        except HostSessionError as error:
            self.step("refresh_failed", f"the host stays on and is not stopped; read the failure above and run refresh again ({error})")
            raise

    def utc_text(self) -> str:
        """The clock time as UTC text, ``2026-11-21T18:57:43Z``."""
        return datetime.fromtimestamp(self.clock.wall(), UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    def status_record(self) -> dict[str, Any]:
        """The ``status`` document, or the reason it could not be read: a record keeps what it can."""
        try:
            return self.status()
        except HostSessionError as error:
            return {"error": str(error)}

    def save_record(self, path: Path, record: dict[str, Any]) -> bool:
        """Write the session record whole through a temporary name and report a failure as a step; True when it was written."""
        temporary = path.with_name(path.name + ".part")
        try:
            temporary.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            temporary.replace(path)
        except OSError as error:
            self.step("session_record_failed", f"the session record could not be written ({type(error).__name__})")
            return False
        return True

    def safe_report(self) -> Callable[[], None]:
        """Route every line through a writer that cannot raise: a closed output (a broken pipe, a closed stream, a buffered stream that refuses a reentrant
        write) is counted and the session carries on. The answer puts the earlier writer back."""
        earlier = self.report

        def write(line: str) -> None:
            try:
                earlier(line)
            except (OSError, ValueError, RuntimeError):
                self.output_errors += 1

        self.report = write

        def restore() -> None:
            self.report = earlier

        return restore

    def dev_session(self, hold_seconds: int, stop_wait_seconds: int, record_folder: Path, code: tuple[str, str] | None = None) -> None:
        """A development session in one command: ``start``, a hold, ``stop`` and a record of the status at each end.

        The hold lasts ``hold_seconds`` and ends early on Ctrl+C or SIGTERM; the host work happens through the host's own services meanwhile (the owner opens
        a web interface or triggers a DAG). At the end of the hold the session tries ``stop`` with ``stop_wait_seconds``: it waits that long for a running job
        task and then refuses, which leaves the host on and says so; a later ``stop`` is then needed.

        One rule covers every other path: once the host was asked to turn on, the session ends with a capacity-zero request and a record, whatever fails. A
        failed start stops the host as ``start`` does. Any other failure after the host was asked to turn on (an interruption, SIGTERM or any error while the
        status is read, in the hold or in the setup) stops the host as a failed start does, without the job task check. That cleanup and the closing of the
        record run with every shutdown signal held, so a second signal cannot cut them short. Output goes through a writer that cannot raise: a closed
        output is counted in the record and never skips the stop. The error the caller sees is always the first one; the outcome of a denied cleanup, a host
        that may still be on and a record that could not be written are added to it as notes, which the command line prints.

        The record is one JSON file in ``record_folder`` with the phases, the times, the host address, the serial of the services state, the number of output
        errors and the ``status`` document after the start and after the stop or the cleanup; it names no ARN. It is written before the host turns on (a record
        that cannot be written refuses the session) and again after each phase. The production host is always on: in production this refuses before any AWS
        call.
        """
        if self.environment == PRODUCTION:
            raise HostSessionError("session refused: the production host is always on, so nobody starts or stops it by hand; this command is for development")
        check_hold(hold_seconds)
        started = self.utc_text()
        path = record_folder / f"session_{started.replace('-', '').replace(':', '')}_{uuid.uuid4().hex[:8]}.json"
        record: dict[str, Any] = {
            "environment": self.environment,
            "started_at": started,
            "hold_seconds": hold_seconds,
            "stop_wait_seconds": stop_wait_seconds,
            "code_run": None if code is None else code[0],
            "services_state_serial": self.names.state_serial,
        }
        try:
            record_folder.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            raise HostSessionError(f"the session record folder {record_folder} could not be made ({type(error).__name__}); nothing was started") from None
        if not self.save_record(path, record):
            raise HostSessionError(f"the session record could not be written in {record_folder}; nothing was started")
        self.host_requested, self.cleanup_outcome, self.output_errors = False, None, 0
        restore = self.safe_report()
        try:
            self.step("session_record", path.name)
            try:
                saved = self.run_dev_session(path, record, hold_seconds, stop_wait_seconds, code)
            except BaseException as error:
                self.close_failed_session(path, record, error)
                raise
        finally:
            restore()
        if not saved:
            raise HostSessionError("the host is off, but the session record could not be written")

    def run_dev_session(self, path: Path, record: dict[str, Any], hold_seconds: int, stop_wait_seconds: int, code: tuple[str, str] | None) -> bool:
        """The phases of a development session; True when the closing record was written. Any exception goes to ``close_failed_session``."""
        self.start(code=code)
        record |= {"start": "started", "host_address": self.names.host_address}
        record["after_start"] = self.status_record()
        self.save_record(path, record)
        self.step("host_address", self.names.host_address)
        self.step(
            "session_ready",
            f"the host is on and its services are stable; at the end of the hold ({hold_seconds} s) it tries to stop the host and waits up to "
            f"{stop_wait_seconds} s for running job tasks; when a job task still runs, the host stays on and needs a later stop; "
            "press Ctrl+C to end the hold sooner",
        )
        record["hold_ended"] = self.hold(hold_seconds)
        self.interrupted = record["hold_ended"] != "time"
        self.step("hold_ended", str(record["hold_ended"]))
        record["stop"] = "attempted"
        self.stop(stop_wait_seconds)
        with deferred_signals(self.signal_held):
            record |= {"stop": "stopped", "after_stop": self.status_record(), "ended_at": self.utc_text(), "output_errors": self.output_errors}
            return self.save_record(path, record)

    def close_failed_session(self, path: Path, record: dict[str, Any], error: BaseException) -> None:
        """End a development session that failed: stop the host when it was asked to turn on and no cleanup ran yet (never while the job wait of ``stop``
        refused, which leaves the host on), read the status, close and save the record and add what the caller must know to ``error`` as notes.

        Every shutdown signal is held from here to the end. The function raises nothing of its own: a status that cannot be read is recorded as an error, a
        record that cannot be written is noted on ``error`` and the first error stays the one the caller sees."""
        reason = str(error) or type(error).__name__
        with deferred_signals(self.signal_held):
            stopping = record.get("stop") == "attempted"
            if not stopping and self.host_requested and self.cleanup_outcome is None:
                self.stop_after_failure("session", False)
            status = self.status_record()
            off = status.get("desired_capacity") == 0 and not status.get("active_container_instances")
            if stopping:
                outcome = "refused" if reason.startswith("stop refused") else ("stopped" if off else "failed")
                record |= {"stop": outcome, "stop_error": reason, "after_stop": status}
            elif record.get("start") == "started":
                record |= {"session_error": f"{type(error).__name__}: {reason}", "cleanup": self.cleanup_outcome, "after_cleanup": status}
            else:
                record |= {"start": "failed", "start_error": reason, "start_cleanup": self.cleanup_outcome or "nothing was started", "after_cleanup": status}
            record |= {"ended_at": self.utc_text(), "output_errors": self.output_errors}
            if not off:
                self.step("session_host_left_on", "the host may still be on; run stop when the job tasks are done")
                error.add_note("the host may still be on; run stop")
            if self.cleanup_outcome is not None and self.cleanup_outcome.startswith("host_off_failed"):
                error.add_note(f"host cleanup: {self.cleanup_outcome}")
            if not self.save_record(path, record):
                error.add_note(f"session record not written: {path.name}")

    def hold(self, seconds: int) -> str:
        """Wait ``seconds`` with the host on, in steps of ``POLL_SECONDS``; the answer is ``time``, ``interrupted`` (Ctrl+C) or ``terminated`` (SIGTERM)."""
        end = self.clock.now() + seconds
        try:
            while self.clock.now() < end:
                self.clock.sleep(min(POLL_SECONDS, end - self.clock.now()))
        except KeyboardInterrupt:
            return "interrupted"
        except TerminationRequested:
            return "terminated"
        return "time"

    def bootstrap(self, again: bool = False, keep_on: bool = False) -> None:
        """Run polaris_bootstrap once, only after postgres and polaris are stable. Once begun, any failure or SIGTERM stops the host unless ``keep_on``."""
        if self.marker.exists() and not again:
            raise HostSessionError("polaris_bootstrap already ran; a second run reports that the realm exists (use --again to force)")
        gate = [self.names.services[key] for key in (FIRST_SERVICE, "polaris") if key in self.names.services]
        if len(gate) != 2 or not self.services_stable(gate):
            raise HostSessionError("postgres and polaris are not both stable; run start first")
        succeeded = False
        try:
            self.marker.parent.mkdir(parents=True, exist_ok=True)
            self.marker.write_text("launched\n", encoding="utf-8")
            self.one_shot(POLARIS_BOOTSTRAP, BOOTSTRAP_SECONDS)
            succeeded = True
        finally:
            if not succeeded:
                self.stop_after_failure("bootstrap", keep_on)

    def catalog_lines(self, task: str) -> list[str] | None:
        """The result or refusal lines of the catalog setup task's log (one JSON object, or lines that start ``aws catalog setup``), or None while the log
        has none yet. A line shows no ARN and is kept whole up to ``CATALOG_RESULT_LIMIT`` characters, so the caller parses the complete result; only the
        display (``shown``) cuts it at ``CATALOG_LINE_LIMIT``."""
        stream = f"{CATALOG_SETUP}/{CATALOG_SETUP}/{task.rsplit('/', 1)[-1]}"
        lines = [str(event.get("message", "")).strip() for event in self.log_events(self.names.log_group, stream) or []]
        found = [ARN_TEXT.sub("<arn>", line)[:CATALOG_RESULT_LIMIT] for line in lines if CATALOG_LINE.fullmatch(line)]
        return found or None

    def catalog_setup(
        self, step: str, identity: str | None = None, approval: str | None = None, seconds: int = CATALOG_STEP_SECONDS, dry_run: bool = False
    ) -> list[str]:
        """Run one catalog setup step as the one-shot task on the host and answer the lines it logged (its result, one JSON object).

        The task runs ``scripts.lakehouse.aws_catalog_setup`` from /data/repo under its own role; this only launches it and reads its log, so it holds no
        catalog credential. It refuses before launching when the stack has no such one-shot or Postgres and Polaris are not both stable. A task that exits
        with a code other than 0 raises at once, and its refusal line follows when nothing else is left to do (``explain_failures``)."""
        command = catalog_command(step, identity, approval, seconds, dry_run)
        if CATALOG_SETUP not in self.names.one_shot:
            raise HostSessionError("the catalog_setup one-shot is missing: apply the services stack with catalog_setup_task_role_arn first")
        if not self.names.log_group:
            raise HostSessionError("the platform output log_group_names has no airflow group, so the task's result cannot be read")
        gate = [self.names.services[key] for key in (FIRST_SERVICE, "polaris") if key in self.names.services]
        if len(gate) != 2 or not self.services_stable(gate):
            raise HostSessionError("postgres and polaris are not both stable; run start first")
        overrides = {"containerOverrides": [{"name": CATALOG_SETUP, "command": command}]}
        try:
            task = self.one_shot(CATALOG_SETUP, seconds + CATALOG_SLACK_SECONDS, overrides)
        except TaskExitError as error:
            failed = next(item for item in error.exits.items() if item[1])
            raise TaskExitError(f"{error}{self.name_failures({self.last_task[CATALOG_SETUP]: failed})}", error.exits) from None
        lines = self.wait("catalog setup log", lambda: self.catalog_lines(task), CATALOG_LOG_SECONDS, TASK_POLL_SECONDS)
        for line in lines:
            self.step("catalog_setup_result", shown(line))
        return lines

    def status(self) -> dict[str, Any]:
        """Host, container instance and per-service counts; read only."""
        group = self.group_state()
        found, absent = self.lookup_services()
        services = {
            item["serviceName"]: {
                "desired": item["desiredCount"],
                "running": item["runningCount"],
                "pending": item["pendingCount"],
                "rollout": [deployment.get("rolloutState") for deployment in item["deployments"]],
            }
            for item in found
        }
        return {
            "absent_services": absent,
            "services_state_serial": self.names.state_serial,
            "desired_capacity": group.get("DesiredCapacity"),
            "group_instances": len(group.get("Instances", [])),
            "active_container_instances": len(self.active_instances()),
            "services": services,
        }


def apply_first(stack: str) -> str:
    """The next command of a first start that comes before the apply of a stack."""
    return f'apply the {stack} stack first: run bash scripts/infrastructure/terraform.sh --{stack} plan -out "$PWD/plans/{stack}.tfplan"'


def catalog_command(step: str, identity: str | None, approval: str | None, seconds: int, dry_run: bool = False) -> list[str]:
    """The container command of one catalog setup launch, checked before anything is sent: the step, its identity and approval, the step deadline and, for
    the restore step, the dry run flag."""
    if step not in CATALOG_STEPS:
        raise HostSessionError(f"the catalog setup step must be one of {', '.join(CATALOG_STEPS)}")
    if not 1 <= seconds <= CATALOG_MAX_STEP_SECONDS:
        raise HostSessionError(f"--seconds must be from 1 to {CATALOG_MAX_STEP_SECONDS}")
    if step != "principal" and (identity is not None or approval is not None):
        raise HostSessionError("--identity and --namespace-approval belong to the principal step only")
    if dry_run and step != "restore":
        raise HostSessionError("--dry-run belongs to the restore step only")
    command = ["--seconds", str(seconds), step]
    if step == "principal":
        if identity not in CATALOG_IDENTITIES:
            raise HostSessionError(f"the principal step needs --identity, one of {', '.join(CATALOG_IDENTITIES)}")
        command += ["--identity", identity]
        if approval is not None:
            if not CATALOG_APPROVAL.fullmatch(approval):
                raise HostSessionError("an approval ID has letters, digits, dashes and underscores only, at most 64")
            command += ["--namespace-approval", approval]
    if dry_run:
        command.append("--dry-run")
    return command


def shown(line: str) -> str:
    """A result or refusal line as it is displayed: cut at ``CATALOG_LINE_LIMIT`` characters with its full length named. Never parse the displayed text."""
    return line if len(line) <= CATALOG_LINE_LIMIT else f"{line[:CATALOG_LINE_LIMIT]} ... cut, {len(line)} characters in all"


def restore_counts(lines: list[str]) -> dict[str, int]:
    """The outcome counts of the restore step's result line (the last JSON object of its log). A line that is not that reply fails the restore."""
    try:
        reply = json.loads(lines[-1]) if lines else None
    except ValueError:
        reply = None
    counts = reply.get("counts") if isinstance(reply, dict) and reply.get("step") == "restore" else None
    if not isinstance(counts, dict) or not all(isinstance(word, str) and type(count) is int for word, count in counts.items()):
        raise HostSessionError("catalog restore failed: the task's result line is not the restore reply")
    return counts


def online_sets() -> list[str]:
    """The model sets that have an online load (m1, m2 and m4 today), from the feature schema, so the list never lives in a second place."""
    document = json.loads(FEATURE_SCHEMA.read_text(encoding="utf-8"))
    return sorted(name for name, entry in document["model_sets"].items() if entry["online"])


def record_key(settings: dict[str, str]) -> str:
    """The data key that the code record is written with: ``DATA_KEY_ARN`` of the caller when it is set, else the storage output ``data_key_arn``, as the
    other owner commands read it. Either one must be a key of the project's account and region. Raises ConfigurationError with the names of both otherwise."""
    given = os.environ.get(data_key.VARIABLE)
    try:
        return project_data_key(json.dumps(given), settings) if given else storage_data_key_arn(settings, REPO_ROOT / "infra")
    except ConfigurationError:
        raise ConfigurationError(
            f"The code record is written with the data key, and no data key of the project's account and region was found: set {data_key.VARIABLE} to its "
            "ARN, or make the storage output data_key_arn readable (the applied storage stack in infra/)."
        ) from None


def open_session(reload: bool = False, serial: bool = False, key: bool = False) -> Session:
    """The session of the project profile, with the names read from the Terraform outputs; ``reload`` also reads the jobs outputs (the commands that
    reload the online store), ``serial`` also reads the serial of the services state (the commands that print or record it) and ``key`` also finds the
    data key (the commands that write the code record). Raises ConfigurationError."""
    settings, _ = load_configuration(REPO_ROOT / ".env")
    if key:
        settings = {**settings, "data_key_arn": record_key(settings)}
    session = Session(AwsCli(settings, tolerant_runner), load_names(settings, reload=reload, serial=serial))
    from scripts.infrastructure.host_launch_settle import HostLaunchSettle

    session.launch_settle = HostLaunchSettle(session)
    session.job_names = FamilyNames.deployment(settings["project_name"], settings["environment"])
    session.environment = settings["environment"]
    return session


def write_error(text: str) -> None:
    """Write to standard error; a closed stream is ignored, because the exit code carries the failure."""
    with contextlib.suppress(OSError, ValueError):
        sys.stderr.write(text)


def check_hold(seconds: int) -> None:
    """Refuse a hold outside 1 to ``DEV_MAX_HOLD_SECONDS`` seconds."""
    if not 1 <= seconds <= DEV_MAX_HOLD_SECONDS:
        raise HostSessionError(f"the hold must be 1 to {DEV_MAX_HOLD_SECONDS} seconds, not {seconds}")


def whole_seconds(text: str) -> int:
    """A whole number of seconds that is 0 or more, or an argparse error."""
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number of seconds") from None
    if value < 0:
        raise argparse.ArgumentTypeError(f"{text!r} is below 0 seconds")
    return value


def build_parser() -> argparse.ArgumentParser:
    """The command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    start = commands.add_parser("start", help="host on, host_prepare, the code checkout, redeploy every service, wait until stable, reload the online store")
    start.add_argument("--keep-on", action="store_true", help="on failure leave the host on for diagnosis")
    start.add_argument(
        "--catalog-recovery",
        action="store_true",
        help="bring the catalog to the newest committed snapshots although no database is restored; use it when the data volume was made from a snapshot",
    )
    start.add_argument(
        "--new-databases",
        action="store_true",
        help="accept empty databases: the first start of an account, or a wanted new data volume with no completed backup; without it start refuses them",
    )
    start.add_argument(
        "--code-run",
        help="run ID whose staged code archive becomes /data/repo; give it with --code-sha256 (without it start uses the run recorded for /data/repo)",
    )
    start.add_argument("--code-sha256", help="SHA-256 of that code.tar.gz (the content of its code.sha256)")
    refresh = commands.add_parser(
        "refresh", help="new code on a running host: host_prepare, the code checkout, redeploy every service, reload the online store, never stops the host"
    )
    refresh.add_argument("--code-run", help="run ID whose staged code archive becomes /data/repo; give it with --code-sha256")
    refresh.add_argument("--code-sha256", help="SHA-256 of that code.tar.gz (the content of its code.sha256)")
    bootstrap = commands.add_parser("bootstrap", help="run polaris_bootstrap once")
    bootstrap.add_argument("--again", action="store_true", help="run it again although it already ran")
    bootstrap.add_argument("--keep-on", action="store_true", help="on failure leave the host on for diagnosis")
    catalog = commands.add_parser(
        "catalog-setup", help="run one AWS catalog setup step as a one-shot task on the host (needs the host on and the services stable)"
    )
    catalog.add_argument("step", choices=CATALOG_STEPS)
    catalog.add_argument("--identity", action=Once, choices=CATALOG_IDENTITIES, help="the identity of the principal step")
    catalog.add_argument("--namespace-approval", help="the owner's approval ID for creating the identity's absent namespaces")
    catalog.add_argument("--seconds", type=int, default=CATALOG_STEP_SECONDS, help="the deadline of the step inside the task")
    catalog.add_argument("--dry-run", action="store_true", help="the restore step only: report what would change and write nothing")
    stop = commands.add_parser("stop", help="refuse while a job task runs, then host off and verify the instance terminated")
    drain = stop.add_mutually_exclusive_group()
    drain.add_argument(
        "--wait-seconds",
        type=whole_seconds,
        default=0,
        metavar="N",
        help="while a job task runs, poll every 15 seconds until none runs and refuse when N seconds have passed (default 0: refuse at once)",
    )
    drain.add_argument("--force-stop", action="store_true", help="skip the running job task check; the host goes off and every job task on it ends")
    development = commands.add_parser(
        "session",
        help="development only: start the host, hold it for a bounded time, stop it (waiting for a running job task) and record its status; production refuses",
    )
    development.add_argument(
        "--hold-seconds", type=int, default=DEV_HOLD_SECONDS, help=f"how long the host stays on after the start, 1 to {DEV_MAX_HOLD_SECONDS}"
    )
    development.add_argument(
        "--stop-wait-seconds",
        type=whole_seconds,
        default=DEV_STOP_WAIT_SECONDS,
        metavar="N",
        help="at the end, wait up to N seconds for a running job task and then refuse and leave the host on",
    )
    development.add_argument("--code-run", help="run ID whose staged code archive becomes /data/repo; give it with --code-sha256")
    development.add_argument("--code-sha256", help="SHA-256 of that code.tar.gz (the content of its code.sha256)")
    development.add_argument("--record-folder", type=Path, default=SESSION_RECORDS, help="where the session record is written")
    commands.add_parser("first-start-check", help="refuse unless the code one-shot is registered and the host is at zero, read only")
    commands.add_parser("status", help="host and service counts, read only")
    return parser


def given_code(arguments: argparse.Namespace) -> tuple[str, str] | None:
    """The code run and its digest from the arguments of a start, a refresh or a session, or None when neither one is given."""
    if arguments.code_run is None and arguments.code_sha256 is None:
        return None
    if not CODE_RUN_ID.fullmatch(arguments.code_run or "") or not CODE_SHA256.fullmatch(arguments.code_sha256 or ""):
        raise HostSessionError("give --code-run <run ID> and --code-sha256 <64 lowercase hex characters> together")
    return arguments.code_run, arguments.code_sha256


def main(argv: list[str] | None = None) -> int:
    """Run one subcommand and return 0 on success, 1 on a failed, interrupted or terminated step, 2 on a configuration error."""
    arguments = build_parser().parse_args(argv)
    code = None
    if arguments.command in {"start", "refresh", "session"}:
        try:
            code = given_code(arguments)
        except HostSessionError as error:
            sys.stderr.write(f"usage: {error}\n")
            return 2
    if arguments.command == "session":
        try:
            check_hold(arguments.hold_seconds)
        except HostSessionError as error:
            sys.stderr.write(f"usage: {error}\n")
            return 2
    if arguments.command == "catalog-setup":
        try:
            catalog_command(arguments.step, arguments.identity, arguments.namespace_approval, arguments.seconds, arguments.dry_run)
        except HostSessionError as error:
            sys.stderr.write(f"usage: {error}\n")
            return 2
    try:
        # These three commands place the code and reload the online store.
        places_code = arguments.command in {"start", "refresh", "session"}
        first = arguments.command == "first-start-check"
        session = open_session(places_code or first, arguments.command in {"status", "refresh", "session"}, places_code)
    except ConfigurationError as error:
        refused = f" nothing was changed; when an output is missing, {apply_first('services')}" if first else ""
        sys.stderr.write(f"configuration: {error}{refused}\n")
        return 2
    restore = install_termination_handler()
    try:
        if arguments.command == "start":
            session.start(arguments.keep_on, code=code, catalog_recovery=arguments.catalog_recovery, new_databases=arguments.new_databases)
        elif arguments.command == "refresh":
            session.refresh(code=code)
        elif arguments.command == "session":
            session.dev_session(arguments.hold_seconds, arguments.stop_wait_seconds, arguments.record_folder, code=code)
        elif arguments.command == "bootstrap":
            session.bootstrap(arguments.again, arguments.keep_on)
        elif arguments.command == "catalog-setup":
            session.catalog_setup(arguments.step, arguments.identity, arguments.namespace_approval, arguments.seconds, arguments.dry_run)
        elif arguments.command == "stop":
            session.stop(arguments.wait_seconds, arguments.force_stop)
        elif arguments.command == "first-start-check":
            session.check_first_start()
        else:
            sys.stdout.write(json.dumps(session.status(), indent=2, sort_keys=True) + "\n")
        session.explain_failures(arguments.command)
    except (HostSessionError, TerminationRequested, KeyboardInterrupt) as error:
        write_error(f"{arguments.command} failed: {type(error).__name__} {error}\n")
        for note in getattr(error, "__notes__", []):
            write_error(f"{arguments.command} note: {note}\n")
        if isinstance(error, HostSessionError):
            session.explain_failures(arguments.command)
        return 1
    finally:
        restore()
    return 0


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__``, and ``aws_tasks`` imports the module by its package name: a second copy with classes of its own, so its
    # ``HostSessionError`` is not the one that ``main`` catches. Run the package copy, so that every module shares one set of classes.
    from scripts.infrastructure.host_session import main as packaged_main

    raise SystemExit(packaged_main())
