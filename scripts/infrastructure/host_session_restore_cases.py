"""Host session cases for the restore after a teardown: the code run record kept outside the data volume and the check of the postgres task's database setup.

The stand-in host here adds the record object in the data bucket (``s3api get-object`` and ``put-object``) and a postgres service task whose setup
containers end with an exit code the case chooses.
A start on a fresh data volume finds no code record on the host, so it reads the record that an earlier start wrote to the data bucket.
"""

from __future__ import annotations

import contextlib
import dataclasses
import importlib
import io
import itertools
import json
import os
import tempfile
import uuid
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration.ecs_adapter import FamilyNames
from scripts import data_key
from scripts.acquisition.s3_store import AwsCli, StorageError
from scripts.infrastructure import render_project_config
from scripts.infrastructure.host_session import CATALOG_LINE_LIMIT, HostSessionError, Session
from scripts.infrastructure.host_session_stand_in import (
    BACKUP_FAMILY,
    BACKUP_SERVICE,
    CATALOG_SETUP_FAMILY,
    CLOSING_LINE,
    CONFIGURATION,
    DATA_LINE,
    EPOCH,
    LOG_GROUP,
    PAGE_LIMIT,
    PAGE_SECONDS,
    POSTGRES_LOG_GROUP,
    PROFILE,
    RECORD_BUCKET,
    REGION,
    RUNNING,
    SERVICES,
    STAND_IN_DATA_KEY,
    StandInError,
    StandInHost,
    answer_later_pages,
)
from scripts.infrastructure.render_project_config import REPO_ROOT
from scripts.process import CompletedProcess, TimeoutExpired

LOG_DEADLINE = 180  # SETUP_LOG_SECONDS, written here again: a longer limit there must fail the cases
STABLE_DEADLINE = 1200  # SERVICES_STABLE_SECONDS, written here again for the same reason
TASK_DEFINITION_OLD = "arn:aws:ecs:stand-in:111111111111:task-definition/stand-in-postgres:8"
DEPLOYMENT_OLD = "ecs-svc/1111111111111111111"  # an earlier deployment of the same service
DEPLOYMENT_NEW = "ecs-svc/9999999999999999999"  # a deployment that another actor started
POLL = 15  # POLL_SECONDS, written here again for the same reason as the deadlines
OLD_TASK = "arn:aws:ecs:stand-in:111111111111:task/stand-in-cluster/postgrestask0000"
PENDING_KEY = "lakehouse/host_state/catalog_recovery_pending.json"
DONE_KEY = "lakehouse/host_state/catalog_recovery_done.json"
RECORD_KEY = "lakehouse/host_state/code_run_record.json"
STATE_KEYS = {"pending": PENDING_KEY, "done": DONE_KEY, "record": RECORD_KEY}
MLFLOW_USER_FAMILY = "stand-in-mlflow-user"
RUN_NEW = "20261117T150000Z-cccccccc"
SHA_NEW = "c" * 64
RUN_OLD = "20261108T130000Z-bbbbbbbb"
SHA_OLD = "b" * 64
DATA_KEY = STAND_IN_DATA_KEY.replace("us-west-2", REGION)  # the stand-in key in the region of the stand-in settings
OTHER_KEY = DATA_KEY.replace("0a1b2c3d", "1a1b2c3d")
EMPTY_LINE = "postgres_databases: database polaris is empty and has no completed dump"
CASE_ERRORS = (AssertionError, LookupError, StopIteration, TypeError, ValueError, AttributeError, NameError, OSError, HostSessionError)


class RecordHost(StandInHost):
    """A stand-in host with the code record object and a postgres task. ``setup_exits`` maps a setup container of the postgres task to its exit code, to
    None while it runs or to "PENDING" while it has not started. ``old_setup`` adds a task of an older task definition whose setup containers all ended well.
    ``restored`` makes the setup restore databases: it leaves a new owed ID (``owed``) on the data volume, which every later setup prints until the next
    restore. A setup that ended well says that the catalog database has data. ``databases_lines`` replaces its log lines, ``only_old_task`` lists only the
    older task, ``no_task`` lists none and ``late_log_reads`` answers that many reads of its log as a stream that does not exist yet. The log ends with the
    closing line of the setup, but the first ``cut_log_reads`` reads show only an early line."""

    def __init__(
        self,
        faults: set[str] | None = None,
        setup_exits: Mapping[str, int | str | None] | None = None,
        old_setup: bool = False,
        restored: bool = False,
        **fields: Any,
    ) -> None:
        super().__init__(faults, code_fetch=True, **fields)
        self.setup_exits, self.old_setup = setup_exits, old_setup
        self.restored = restored
        if restored:
            self.restore_databases()
        self.objects_at_launch: list[dict[str, str]] = []
        self.databases_lines: list[str] = []
        self.no_task = False
        self.only_old_task, self.late_log_reads, self.cut_log_reads = False, 0, 0
        self.database_tasks[OLD_TASK] = DEPLOYMENT_OLD

    def restore_databases(self) -> None:
        """The setup of a postgres task restores databases, whoever started that task."""
        self.owed = str(uuid.uuid4())

    @property
    def record(self) -> str | None:
        """The code run record object, or None."""
        return self.objects.get(RECORD_KEY)

    @record.setter
    def record(self, value: str | None) -> None:
        if value is None:
            self.objects.pop(RECORD_KEY, None)
        else:
            self.objects[RECORD_KEY] = value

    def denied(self, key: str) -> bool:
        """Every object call is refused by ``s3_denied``; only those of one object by ``s3_denied_pending``, ``s3_denied_done`` and ``s3_denied_record``."""
        return "s3_denied" in self.faults or any(f"s3_denied_{name}" in self.faults and key == value for name, value in STATE_KEYS.items())

    def read_denied(self, key: str) -> bool:
        """Only reads of one object are refused by ``s3_denied_pending_read`` and ``s3_denied_done_read``; a write still works."""
        return self.denied(key) or any(f"s3_denied_{name}_read" in self.faults and key == value for name, value in STATE_KEYS.items())

    def s3_get_object(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if self.read_denied(options["--key"][0]):
            raise StandInError("AccessDenied")
        return super().s3_get_object(options)

    def s3_put_object(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if self.denied(options["--key"][0]):
            raise StandInError("AccessDenied")
        return super().s3_put_object(options)

    def s3_delete_object(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if self.denied(options["--key"][0]) or "s3_delete_denied" in self.faults:
            raise StandInError("AccessDenied")
        return super().s3_delete_object(options)

    def catalog_setup_exit(self, options: dict[str, list[str]], code: int) -> int:
        self.objects_at_launch.append(dict(self.objects))
        return super().catalog_setup_exit(options, code)

    def ecs_list_tasks(self, options: dict[str, list[str]]) -> dict[str, Any]:
        if self.setup_exits is not None and options.get("--service-name") == [SERVICES["postgres"]]:
            if self.no_task:
                return {"taskArns": []}
            if options["--desired-status"] == ["STOPPED"]:
                return super().ecs_list_tasks(options)
            return {"taskArns": [OLD_TASK] if self.only_old_task else [*([OLD_TASK] if self.old_setup else []), self.database_task()]}
        return super().ecs_list_tasks(options)

    def containers_of(self, states: Mapping[str, int | str | None]) -> list[dict[str, Any]]:
        containers: list[dict[str, Any]] = [{"name": "postgres", "lastStatus": "RUNNING"}]
        for name, state in states.items():
            if isinstance(state, int):
                containers.append({"name": name, "lastStatus": "STOPPED", "exitCode": state})
            else:
                containers.append({"name": name, "lastStatus": "PENDING" if state == "PENDING" else "RUNNING"})
        return containers

    def postgres_task(self, arn: str) -> dict[str, Any]:
        if arn != OLD_TASK:
            return super().postgres_task(arn)
        shown = {"taskArn": arn, "taskDefinitionArn": TASK_DEFINITION_OLD, "startedBy": self.database_tasks[arn], **RUNNING}
        return {**shown, "containers": self.containers_of(dict.fromkeys(self.setup_exits or {}, 0))}

    def setup_containers(self) -> list[dict[str, Any]]:
        return super().setup_containers() if self.setup_exits is None else self.containers_of(self.setup_exits)

    def setup_lines(self) -> list[str]:
        if self.setup_exits is None:
            return super().setup_lines()
        ended_well = self.setup_exits.get("postgres_databases") == 0
        shown = "postgres_databases: restored database polaris in place" if self.restored else DATA_LINE
        refused = "postgres_databases: restore refused: database airflow: pg_restore failed or passed its 1200 second deadline"
        return [*(self.databases_lines or ["unrelated line", shown if ended_well else refused]), *([self.closing_line()] if ended_well else [])]

    def logs_get_log_events(self, options: dict[str, list[str]]) -> dict[str, Any]:
        container, _, task = options["--log-stream-name"][0].partition("/")
        if options["--log-group-name"] == [POSTGRES_LOG_GROUP] and "log_denied" in self.faults:
            raise StandInError("AccessDeniedException")
        if options["--log-group-name"] != [POSTGRES_LOG_GROUP] or self.setup_exits is None:
            return super().logs_get_log_events(options)
        if container == "postgres_restore_fetch" and task.endswith(self.database_task().rsplit("/", 1)[-1]):
            reason = "pg_restore_fetch failed: no completed backup set is usable: the dump of airflow differs from its marker"
            return {"events": [] if "--next-token" in options else [{"message": reason}], "nextForwardToken": "f/0"}
        if self.late_log_reads > 0:
            self.late_log_reads -= 1
            raise StandInError("ResourceNotFoundException")
        if self.cut_log_reads > 0 and "--next-token" not in options:
            self.cut_log_reads -= 1
            return {"events": [{"message": "SET"}], "nextForwardToken": "f/0"}
        return super().logs_get_log_events(options)


def build(
    faults: set[str] | None = None,
    *,
    checkout: str | None = SHA_OLD,
    code_run: str | None = RUN_OLD,
    record: str | None = None,
    setup_exits: Mapping[str, int | str | None] | None = None,
    mlflow_user: bool = False,
    old_setup: bool = False,
    restored: bool = False,
    catalog_setup: bool = True,
    host: RecordHost | None = None,
    log_group: str = POSTGRES_LOG_GROUP,
    bucket: str = RECORD_BUCKET,
) -> tuple[RecordHost, Session, list[str]]:
    """A session over the stand-in. ``record`` is the value of the code run record; ``log_group`` and ``bucket`` are the names the session has;
    ``catalog_setup`` gives the stack the catalog setup one-shot, which the restore step runs in."""
    from dataclasses import replace

    cases = importlib.import_module("scripts.infrastructure.host_session_cases")
    module = importlib.import_module("scripts.infrastructure.host_session")  # the module as it is loaded now: a plant replaces it in sys.modules
    lines = list[str]()
    if host is None:
        host = RecordHost(faults, setup_exits, old_setup, restored, checkout=checkout, code_run=code_run, catalog_setup=catalog_setup)
        host.record = record
    else:
        host.keep_setup_log()
        host.faults, host.setup_exits, host.restored = set(faults or ()), setup_exits, restored
        if restored:
            host.restore_databases()
    if mlflow_user:
        host.families["mlflow_user"] = MLFLOW_USER_FAMILY
    cli = AwsCli(CONFIGURATION, host.runner)
    names = replace(cases.names(), code_record_bucket=bucket, postgres_log_group=log_group)
    if mlflow_user:
        names = replace(names, one_shot={**names.one_shot, "mlflow_user": MLFLOW_USER_FAMILY})
    if catalog_setup:
        names = replace(names, one_shot={**names.one_shot, "catalog_setup": CATALOG_SETUP_FAMILY})
    marker = cases.Path(cases.tempfile.mkdtemp(prefix="host_session_restore_")) / "polaris_bootstrap.launched"
    session = module.Session(cli, names, module.Clock(lambda: host.now, host.advance, lambda: EPOCH.timestamp() + host.now), marker, lines.append)
    return host, session, lines


def failure(action: Callable[[], object]) -> str | None:
    try:
        action()
    except HostSessionError as error:
        return str(error)
    return None


class TimedText(io.StringIO):
    """Standard error of a command; ``written`` holds the time and the text of each write."""

    def __init__(self, host: StandInHost) -> None:
        super().__init__()
        self.host, self.written = host, list[tuple[float, str]]()

    def write(self, text: str) -> int:
        self.written.append((self.host.now, text))
        return super().write(text)


@dataclasses.dataclass
class Ended:
    """How a command line ended: the exit code, the ``<command> failed`` line, its time and the ``<command> reason`` lines without that word."""

    code: int
    error: str
    failed_at: float
    reasons: list[str]


def command_line(host: StandInHost, session: Session, command: str, *options: str) -> Ended:
    """Run one command of ``session`` through ``main``, the real end of every command."""
    module = importlib.import_module("scripts.infrastructure.host_session")  # the module as it is loaded now: a plant replaces it in sys.modules
    output = TimedText(host)
    with mock.patch.object(module, "open_session", lambda *_: session), contextlib.redirect_stderr(output):
        code = int(module.main([command, *options]))
    failed = next(((at, text) for at, text in output.written if text.startswith(f"{command} failed: ")), (host.now, ""))
    return Ended(code, failed[1], failed[0], [text.partition(" reason: ")[2].strip() for _, text in output.written if text.startswith(f"{command} reason: ")])


def host_off_times(host: StandInHost) -> tuple[float, float]:
    """When the last command asked for the host to be off, and its last look at the host group, which verified it."""
    asked = [entry["at"] for entry in host.log if entry["options"].get("--desired-capacity") == ["0"]]
    looks = [entry["at"] for entry in host.log if entry["operation"] == "describe-auto-scaling-groups"]
    return float(max(asked, default=-1)), float(max(looks, default=-1))


def installs(host: RecordHost) -> list[str]:
    """The CODE_MODE of every code task the host ran."""
    return list(getattr(host, "modes", []))


def start_with_code_writes_the_record_outside_the_volume() -> dict[str, bool]:
    host, session, lines = build()
    session.start(code=(RUN_NEW, SHA_NEW))
    put = host.puts[-1] if host.puts else {}
    return {
        "the record holds the run ID and the digest": host.record == f"{RUN_NEW} {SHA_NEW}",
        "it is one put of the record key": put.get("--key") == [RECORD_KEY],
        "the report names the run only": f"code_record_written: {RUN_NEW}" in lines and not any(SHA_NEW in line for line in lines),
    }


def command(argv: list[str], output: str | None, environment: str | None = None) -> tuple[int, str, RecordHost, int]:
    """The exit code and the error text of the real ``main`` over the stand-in, with the host and the count of Terraform lookups of the data key.
    ``output`` is the storage output ``data_key_arn`` as Terraform prints it (None is a failed lookup) and ``environment`` the caller's ``DATA_KEY_ARN``."""
    module = importlib.import_module("scripts.infrastructure.host_session")
    host, built, lines = build()
    if argv[0] == "refresh":
        host.desired, host.instance_up_at = 1, 0.0
    original, clock, lookups, errors = module.Session, built.clock, list[list[str]](), io.StringIO()
    settings = {"aws_profile": PROFILE, "aws_region": REGION, "data_bucket_name": RECORD_BUCKET, "expected_account_id": "1" * 12}
    settings |= {"project_name": "stand_in", "environment": "dev"}

    def session(cli: AwsCli, names: Any) -> Session:
        return original(cli, names, clock, built.marker, lines.append)

    def terraform(program: str, arguments: list[str], **_: Any) -> CompletedProcess[str]:
        lookups.append([program, *arguments])
        return CompletedProcess([program, *arguments], 0 if output is not None else 1, output or "", "")

    with (
        mock.patch.dict(os.environ, {data_key.VARIABLE: environment} if environment is not None else {}),
        mock.patch.object(module, "load_configuration", lambda *_: (settings, None)),
        mock.patch.object(module, "load_names", lambda *_, **__: built.names),
        mock.patch.object(module, "tolerant_runner", host.runner),
        mock.patch.object(module, "Session", session),
        mock.patch.object(module, "install_termination_handler", lambda: lambda: None),
        mock.patch.object(render_project_config, "run_command", terraform),
        contextlib.redirect_stderr(errors),
    ):
        if environment is None:
            os.environ.pop(data_key.VARIABLE, None)
        code = int(module.main(argv))
    if [item for item in lookups if item[0] != "terraform" or item[-3:] != ["output", "-json", "data_key_arn"]]:
        raise AssertionError("a lookup is not the read of the data key output")
    return code, errors.getvalue() + "\n".join(lines), host, len(lookups)


def start_finds_the_data_key_of_the_code_record() -> dict[str, bool]:
    start = ["start", "--code-run", RUN_NEW, "--code-sha256", SHA_NEW]
    code, text, host, lookups = command(start, json.dumps(DATA_KEY))
    given, _, named, unread = command(start, None, OTHER_KEY)
    refreshed, _, second, _ = command(["refresh"], json.dumps(DATA_KEY))
    keys = [[key for put in found.puts if put["--key"] == [RECORD_KEY] for key in put["--ssekms-key-id"]] for found in (host, named, second)]
    return {
        "a start without the variable writes the record with the key of the storage output": code == 0 and lookups == 1 and keys[0] == [DATA_KEY],
        "the report says the record was written": f"code_record_written: {RUN_NEW}" in text and "code_record_not_written" not in text,
        "the caller's variable is used without a lookup": given == 0 and unread == 0 and keys[1] == [OTHER_KEY],
        "a refresh finds the key too": refreshed == 0 and keys[2] == [DATA_KEY],
    }


def start_without_a_data_key_is_refused_before_the_host_turns_on() -> dict[str, bool]:
    results = {}
    for name, output, environment in (
        ("no output", None, None),
        ("an empty output", "null", None),
        ("a malformed variable", json.dumps(DATA_KEY), "alias/data"),
        ("a key of another account", json.dumps(DATA_KEY), OTHER_KEY.replace("1" * 12, "2" * 12)),
        ("a key of another region", json.dumps(DATA_KEY), OTHER_KEY.replace(REGION, "eu-central-1")),
    ):
        code, text, host, _ = command(["start"], output, environment)
        results[f"{name} is a configuration error that names the setting"] = code == 2 and text.startswith("configuration: ") and "DATA_KEY_ARN" in text
        results[f"{name} makes no AWS call"] = not host.log
    code, _, host, lookups = command(["stop"], None)
    return {**results, "a stop needs no key": code == 0 and lookups == 0 and host.desired == 0}


def start_without_flags_writes_the_identity_of_the_checkout() -> dict[str, bool]:
    host, session, _ = build()
    session.start()
    return {
        "the record is the run and digest that the host shows": host.record == f"{RUN_OLD} {SHA_OLD}",
        "one write": len(host.puts) == 1,
    }


def start_on_a_fresh_volume_uses_the_stored_record() -> dict[str, bool]:
    host, session, lines = build(checkout=None, code_run=None, record=f"{RUN_NEW} {SHA_NEW}")
    session.start()
    return {
        "the stored archive is installed": host.checkout == SHA_NEW and host.code_run == RUN_NEW,
        "the report says the stored record was used": f"code_record_used: {RUN_NEW}" in lines,
        "every reload carries the stored run and digest": bool(host.reloads)
        and all(item["launch"]["fetch"]["CODE_RUN_ID"] == RUN_NEW and item["launch"]["fetch"]["CODE_SHA256"] == SHA_NEW for item in host.reloads),
        "the record is unchanged in content": host.record == f"{RUN_NEW} {SHA_NEW}",
        "the host stays on": host.desired == 1,
    }


def start_on_a_fresh_volume_uses_a_stored_record_of_a_run_named_by_the_one_form() -> dict[str, bool]:
    """A code run staged under a pipeline run's ID (``<name>_<8 hex>``, ``training_contract.CODE_RUN``) is a code run record, like the commit time form."""
    run = "gold_abcdef01_2"
    host, session, lines = build(checkout=None, code_run=None, record=f"{run} {SHA_NEW}")
    session.start()
    return {
        "the stored archive is installed": host.checkout == SHA_NEW and host.code_run == run,
        "the report says the stored record was used": f"code_record_used: {run}" in lines,
        "the record is unchanged in content": host.record == f"{run} {SHA_NEW}",
    }


def start_prefers_the_record_of_the_checkout_over_the_stored_one() -> dict[str, bool]:
    host, session, lines = build(record=f"{RUN_NEW} {SHA_NEW}")
    session.start()
    return {
        "the checkout is kept": host.checkout == SHA_OLD,
        "the stored record is replaced by what the host shows": host.record == f"{RUN_OLD} {SHA_OLD}",
        "the stored record was not used": not any(line.startswith("code_record_used") for line in lines),
    }


def start_without_any_record_is_still_refused() -> dict[str, bool]:
    host, session, _ = build(checkout=None, code_run=None)
    message = failure(session.start)
    return {
        "start fails and deploys nothing": message is not None and "no service was deployed" in message,
        "nothing is deployed and the host is off": not any(entry["operation"] == "update-service" for entry in host.log) and host.desired == 0,
        "no record is written": not host.puts,
    }


def a_malformed_stored_record_is_refused_by_name() -> dict[str, bool]:
    host, session, _ = build(checkout=None, code_run=None, record="not a record")
    message = failure(session.start)
    return {
        "start fails and names the record form": message is not None and "code run record" in message and "unexpected form" in message,
        "nothing is deployed and the host is off": not any(entry["operation"] == "update-service" for entry in host.log) and host.desired == 0,
    }


def an_unreadable_stored_record_is_named_when_the_volume_is_fresh() -> dict[str, bool]:
    host, session, _ = build({"s3_denied"}, checkout=None, code_run=None)
    message = failure(session.start)
    return {
        "start fails and names the unreadable record": message is not None and "code run record" in message and "AccessDenied" in message,
        "the host is off": host.desired == 0,
    }


def a_failed_record_write_is_reported_and_start_continues() -> dict[str, bool]:
    host, session, lines = build({"s3_denied_record"})
    session.start(code=(RUN_NEW, SHA_NEW))
    return {
        "start finishes and the host stays on": host.desired == 1 and bool(host.reloads),
        "the report says the record was not written": any(line.startswith("code_record_not_written") for line in lines),
        "the report holds no digest": not any(SHA_NEW in line for line in lines),
    }


def a_session_without_the_bucket_name_does_not_say_that_nothing_is_owed() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, bucket="")
    message = failure(session.start) or ""
    return {
        "start fails and names the missing bucket": "no data bucket" in message and "catalog recovery" in message,
        "nothing is reloaded and the host is off": host.reloads == [] and host.desired == 0,
        "no record call": not any(entry["service"] == "s3api" for entry in host.log),
    }


def start_fails_by_name_when_the_database_setup_failed() -> dict[str, bool]:
    host, session, _ = build(setup_exits={**SETUP_OK, "postgres_databases": 1})
    ended = command_line(host, session, "start")
    return {
        "start fails and names the setup and the reason from its log": ended.code == 1
        and "postgres setup failed" in ended.error
        and len(ended.reasons) == 1
        and "restore refused: database airflow" in ended.reasons[0],
        "it says what a failed setup can leave and what to do": "a database that the setup finished can be visible" in ended.error
        and "run the command again" in ended.error,
        "the host is turned off": host.desired == 0,
        "the online store is not reloaded": host.reloads == [],
        "no task is kept as the finished setup": session.setup_task == "",
    }


def start_fails_by_name_when_the_backup_fetch_failed() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": 1})
    ended = command_line(host, session, "start")
    return {
        "start fails and names the fetch and the reason from its log": ended.code == 1
        and "postgres setup failed" in ended.error
        and len(ended.reasons) == 1
        and "no completed backup set is usable" in ended.reasons[0],
        "the host is turned off": host.desired == 0,
    }


def start_passes_when_the_setup_ended_well() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_databases": 0, "postgres_restore_fetch": 0})
    session.start()
    return {
        "start finishes": bool(host.reloads) and host.desired == 1,
        "only the databases container log is read, to see whether a restore ran": all(
            entry["options"]["--log-stream-name"][0].startswith("postgres_databases/")
            for entry in host.log
            if entry["service"] == "logs" and entry["options"]["--log-group-name"] == [POSTGRES_LOG_GROUP]
        ),
    }


def start_runs_the_mlflow_user_task_after_the_services_are_stable() -> dict[str, bool]:
    host, session, lines = build(mlflow_user=True)
    session.start()
    log = [entry for entry in host.log if entry["operation"] in {"run-task", "update-service"}]
    last_update = max(index for index, entry in enumerate(log) if entry["operation"] == "update-service")
    ran = [index for index, entry in enumerate(log) if entry["operation"] == "run-task" and entry["options"]["--task-definition"] == [MLFLOW_USER_FAMILY]]
    return {
        "the task runs once": len(ran) == 1,
        "it runs after the last deployment": bool(ran) and ran[0] > last_update,
        "the report says it ended": "mlflow_user_ready: ok" in lines,
        "the host stays on": host.desired == 1,
    }


def a_failed_mlflow_user_task_is_reported_and_start_continues() -> dict[str, bool]:
    host, session, lines = build({"exit_code:mlflow_user=1"}, mlflow_user=True)
    session.start()
    return {
        "start finishes and the online store is reloaded": host.desired == 1 and bool(host.reloads),
        "the report names the failed step and the way out": any(line.startswith("mlflow_user_failed") and "start or refresh" in line for line in lines),
    }


def a_skipped_mlflow_user_task_is_not_reported_ready_and_start_continues() -> dict[str, bool]:
    host, session, lines = build({"exit_code:mlflow_user=3"}, mlflow_user=True)
    session.start()
    return {
        "start finishes and the online store is reloaded": host.desired == 1 and bool(host.reloads),
        "the report says skipped and names the way out": any(
            line.startswith("mlflow_user_skipped") and "not stored" in line and "start or refresh" in line for line in lines
        ),
        "no ready and no failed line is reported": not any(line.startswith(("mlflow_user_ready", "mlflow_user_failed")) for line in lines),
    }


def a_stack_without_the_mlflow_user_task_runs_nothing_for_it() -> dict[str, bool]:
    host, session, lines = build()
    session.start()
    return {"no mlflow_user step is reported": not any(line.startswith("mlflow_user") for line in lines)}


def start_waits_for_a_running_fetch_and_a_pending_setup() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": None, "postgres_databases": "PENDING"})
    message = failure(session.start)
    return {
        "start does not call the services stable while the setup has not completed": message is not None and "services stable" in message,
        "the message names the unfinished containers and their states": message is not None
        and "postgres_restore_fetch" in message
        and "RUNNING" in message
        and "postgres_databases" in message
        and "PENDING" in message,
        "nothing is reloaded and the host is turned off": host.reloads == [] and host.desired == 0,
    }


def start_needs_both_setup_containers_to_have_ended_well() -> dict[str, bool]:
    checks = {}
    for name, states in (
        ("fetch ended, databases still running", {"postgres_restore_fetch": 0, "postgres_databases": None}),
        ("databases ended, fetch still running", {"postgres_restore_fetch": None, "postgres_databases": 0}),
    ):
        host, session, _ = build(setup_exits=states)
        message = failure(session.start)
        checks[f"{name}: start fails and reloads nothing"] = message is not None and "services stable" in message and host.reloads == []
    return checks


def a_setup_that_ended_in_an_older_task_definition_does_not_count() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": None}, old_setup=True)
    message = failure(session.start)
    return {"start fails although the older task finished its setup": message is not None and "services stable" in message and host.reloads == []}


def a_setup_of_the_current_task_definition_with_an_older_task_still_listed_passes() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": 0}, old_setup=True)
    session.start()
    return {"start finishes": bool(host.reloads) and host.desired == 1}


def start_restores_the_catalog_after_a_restored_database() -> dict[str, bool]:
    host, session, lines = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": 0}, restored=True)
    host.restore_counts = {"advanced": 1, "registered": 2}
    session.start()
    return {
        "the catalog restore runs once as the restore step of the catalog setup one-shot": host.catalog_launches == [["--seconds", "900", "restore"]],
        "it runs before the online store reload": host.catalog_launch_reloads == [0] and bool(host.reloads),
        "the report names the counts": any(line.startswith("catalog_restored") and "advanced 1" in line and "registered 2" in line for line in lines),
    }


def start_does_not_touch_the_catalog_when_nothing_was_restored() -> dict[str, bool]:
    host, session, lines = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": 0}, restored=False)
    session.start()
    return {"no catalog restore launch": host.catalog_launches == [], "no catalog report line": not any(line.startswith("catalog_restored") for line in lines)}


def a_failed_catalog_restore_fails_start_by_name_and_stops_the_host() -> dict[str, bool]:
    """The services are stable by then, so the cleanup takes the final dump before the host goes off. The log of the failed task comes after both."""
    checks: dict[str, bool] = {}
    for label, group, reason in (
        ("its refusal line", LOG_GROUP, "(namespace): namespace gold"),
        ("a log that never comes", "", "no read of its log succeeded"),
    ):
        host, session, lines = build({"restore_refuses"}, setup_exits=SETUP_OK, restored=True)
        host.families["postgres_final_backup"] = BACKUP_FAMILY
        host.services[BACKUP_SERVICE] = dict(host.services[SERVICES["polaris"]])
        one_shot, services = session.names.one_shot | {"postgres_final_backup": BACKUP_FAMILY}, session.names.services | {"postgres_backup": BACKUP_SERVICE}
        session.names = dataclasses.replace(session.names, one_shot=one_shot, services=services)
        genuine, reads = host.handlers[("logs", "get-log-events")], list[float]()

        def log(options: dict[str, list[str]], group: str = group, genuine: Any = genuine, reads: list[float] = reads, host: RecordHost = host) -> Any:
            if not options["--log-stream-name"][0].startswith("catalog_setup/"):
                return genuine(options)
            reads.append(host.now)
            return genuine(options | {"--log-group-name": [group]})

        host.handlers[("logs", "get-log-events")] = log
        ended = command_line(host, session, "start")
        verified = host_off_times(host)[1]
        checks |= {
            f"{label}: start fails and names the catalog restore, its task and its exit code": ended.code == 1
            and "catalog restore failed" in ended.error
            and "container catalog_setup exited with code 1" in ended.error,
            f"{label}: it is shown as the one reason": len(ended.reasons) == 1 and reason in ended.reasons[0],
            f"{label}: the final dump was taken, nothing is reloaded and the host is off": any(line.startswith("final_backup_taken") for line in lines)
            and host.reloads == []
            and host.desired == 0,
            f"{label}: the log is read only after the host is off and after the error is shown": bool(reads)
            and min(reads) >= verified >= ended.failed_at - POLL,
        }
    return checks


def a_failed_catalog_restore_keeps_the_host_with_keep_on() -> dict[str, bool]:
    host, session, lines = build({"restore_refuses"}, setup_exits=SETUP_OK, restored=True)
    ended = command_line(host, session, "start", "--keep-on")
    return {
        "start fails and shows the reason": ended.code == 1 and "namespace gold" in "".join(ended.reasons),
        "the host is left on": host.desired == 1 and any(line.startswith("host_kept_on") for line in lines),
    }


def a_restored_database_on_a_stack_without_the_one_shot_fails_start_by_name() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": 0}, restored=True, catalog_setup=False)
    message = failure(session.start)
    return {
        "start fails and names the missing one-shot": message is not None
        and "catalog restore failed" in message
        and "catalog_setup one-shot is missing" in message,
        "nothing is launched and nothing is reloaded": host.catalog_launches == [] and host.reloads == [],
    }


def a_result_line_that_is_not_the_restore_reply_fails_start() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_restore_fetch": 0, "postgres_databases": 0}, restored=True)
    host.restore_counts = {"registered": "many"}
    message = failure(session.start)
    return {"start fails and says the line is not the restore reply": message is not None and "not the restore reply" in message}


SETUP_OK = {"postgres_restore_fetch": 0, "postgres_databases": 0}


def published_table_rows() -> list[dict[str, str]]:
    """The outcome of every table the published layers hold today (each ledger included), named from the checked contracts: a normal restore reply."""
    rows: list[dict[str, str]] = []
    for filename in ("gold_contract", "silver_publish", "features_publish"):
        contract = json.loads((REPO_ROOT / "data_contracts" / "lakehouse" / f"{filename}.json").read_text(encoding="utf-8"))["publish"]
        namespace = contract["namespaces"]["real"]
        rows += [
            {"table": f"{namespace}.{name}", "backup": f"{namespace}_aaaaaaaa", "outcome": "registered"}
            for name in sorted([*contract["tables"], contract["runs_table"]])
        ]
    return rows


def a_restore_reply_with_every_published_table_completes_the_start() -> dict[str, bool]:
    rows = published_table_rows()
    host, session, lines = build(setup_exits=SETUP_OK, restored=True)
    host.restore_tables, host.restore_counts = rows, {"registered": len(rows)}
    message = failure(session.start)
    shown = [line for line in lines if line.startswith("catalog_setup_result:")]
    return {
        "the reply is longer than the display limit": len(json.dumps(host.restore_tables)) > CATALOG_LINE_LIMIT,
        "start completes": message is None and bool(host.reloads) and host.desired == 1,
        "the report names every table in the counts": any(line.startswith("catalog_restored") and f"registered {len(rows)}" in line for line in lines),
        "the recovery is recorded as done": host.objects.get(DONE_KEY) == host.owed,
        "the displayed result line is cut to the display limit and says so": len(shown) == 1
        and len(shown[0]) <= CATALOG_LINE_LIMIT + 200
        and "cut" in shown[0],
    }


def a_failed_catalog_recovery_is_retried_by_the_next_start() -> dict[str, bool]:
    host, session, _ = build({"restore_refuses"}, setup_exits=SETUP_OK, restored=True)
    first = failure(session.start)
    recorded = DONE_KEY in host.objects
    _, session2, lines2 = build(setup_exits=SETUP_OK, host=host)
    session2.start()
    return {
        "the first start fails by name": first is not None and "catalog restore failed" in first,
        "a failed recovery is not recorded as done": not recorded,
        "the next start runs the recovery although nothing was restored in it": len(host.catalog_launches) == 2,
        "the recovery succeeded and is recorded": host.objects.get(DONE_KEY) == host.owed and any(line.startswith("catalog_restored") for line in lines2),
        "the start after that runs no recovery": run_again_skips(host),
    }


def run_again_skips(host: RecordHost) -> bool:
    launches = len(host.catalog_launches)
    _, session, _ = build(setup_exits=SETUP_OK, host=host)
    session.start()
    return len(host.catalog_launches) == launches


def the_done_record_is_written_only_after_the_recovery() -> dict[str, bool]:
    host, session, lines = build(setup_exits=SETUP_OK, restored=True)
    session.start()
    return {
        "the recovery ran once and found no done record": [DONE_KEY in found for found in host.objects_at_launch] == [False],
        "the done record holds the owed ID of the restore": host.objects.get(DONE_KEY) == host.owed,
        "a restore leaves no marker of the option": not any(PENDING_KEY in put["--key"] for put in host.puts),
        "the report names the owed recovery and its end": [line.split(":")[0] for line in lines if line.startswith("catalog_re")]
        == ["catalog_recovery_owed", "catalog_restored"],
        "the start after that runs no recovery": run_again_skips(host),
    }


def a_setup_log_that_cannot_be_read_fails_the_start_by_name() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, faults, group, reason in (("a refused log", {"log_denied"}, POSTGRES_LOG_GROUP, "closing line"), ("no log group", set[str](), "", "log group")):
        host, session, _ = build(faults, setup_exits=SETUP_OK, restored=True, log_group=group)
        message = failure(session.start) or ""
        untouched = host.catalog_launches == [] and host.reloads == [] and host.desired == 0
        _, following, _ = build(setup_exits=SETUP_OK, host=host)
        following.start()
        checks |= {
            f"{label}: start fails and names the log": "postgres_databases container" in message and reason in message,
            f"{label}: nothing is recovered or reloaded and the host is off": untouched,
            f"{label}: the next start recovers": len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed,
        }
    return checks


def a_setup_log_that_is_not_read_to_its_end_fails_the_start() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, reply in (("an empty reply", {}), ("a null event", {"events": [None], "nextForwardToken": "f/0"})):
        host, session, _ = build(setup_exits=SETUP_OK, restored=True)
        answer_later_pages(host, POSTGRES_LOG_GROUP, reply)
        message = failure(session.start) or ""
        checks[f"{label} on the second page: start fails and recovers nothing"] = "closing line" in message and host.catalog_launches == []
    host, session, _ = build(setup_exits=SETUP_OK, restored=True)
    host.cut_log_reads = 1
    answer_later_pages(host, POSTGRES_LOG_GROUP, {"events": [{"message": DATA_LINE}, {"message": host.closing_line()}], "nextForwardToken": "f/0"})
    session.start()
    return {**checks, "a closing line on the second page: the recovery ran once": len(host.catalog_launches) == 1}


def a_setup_log_that_never_ends_is_left_at_its_deadline() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    genuine = host.handlers[("logs", "get-log-events")]
    pages = itertools.count(1)

    def endless(options: dict[str, list[str]]) -> dict[str, Any]:
        if options["--log-group-name"] != [POSTGRES_LOG_GROUP]:
            return dict(genuine(options))
        host.advance(PAGE_SECONDS)
        page = next(pages)
        if page > PAGE_LIMIT:
            raise StandInError("a client that reads the log pages for ever")
        return {"events": [], "nextForwardToken": f"f/{page}"}

    host.handlers[("logs", "get-log-events")] = endless
    message = failure(session.start) or ""
    return {
        "start fails and names the log": "closing line" in message and host.catalog_launches == [],
        "the reading ended at its deadline": 2 <= next(pages) <= LOG_DEADLINE // PAGE_SECONDS + 2,
    }


def a_setup_reason_comes_from_a_log_read_to_its_end() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    late = {"events": [{"message": "postgres_databases: restore refused: the late reason"}], "nextForwardToken": "f/0"}
    for label, reply, reason in (
        ("a malformed second page", {}, "no read of its log succeeded"),
        ("a reason on the second page", late, "the late reason"),
    ):
        host, session, _ = build(setup_exits={"postgres_databases": 1})
        answer_later_pages(host, POSTGRES_LOG_GROUP, reply)
        ended = command_line(host, session, "start")
        checks[f"{label}: start fails and names it"] = "postgres setup failed" in ended.error and reason in "".join(ended.reasons) and host.desired == 0
    host, session, _ = build(setup_exits={"postgres_databases": 1})
    host.late_log_reads = 5
    ended = command_line(host, session, "start")
    checks["a log that does not exist at the first reads: start names the reason"] = "pg_restore failed" in "".join(ended.reasons) and host.late_log_reads == 0
    return checks


def an_unreadable_pending_marker_runs_the_recovery() -> dict[str, bool]:
    host, session, _ = build({"s3_denied_pending_read"}, setup_exits=SETUP_OK)
    session.start()
    return {"the recovery ran once": len(host.catalog_launches) == 1, "start finished": bool(host.reloads) and host.desired == 1}


def a_done_record_that_cannot_be_written_is_reported_and_the_next_start_repeats() -> dict[str, bool]:
    host, session, lines = build({"s3_denied_done"}, setup_exits=SETUP_OK, restored=True)
    session.start()
    launched = len(host.catalog_launches)
    _, following, _ = build(setup_exits=SETUP_OK, host=host)
    following.start()
    return {
        "the recovery ran and start finished": launched == 1 and bool(host.reloads) and host.desired == 1,
        "the report says so": any(line.startswith("catalog_recovery_done_not_written") and "next start repeats" in line for line in lines),
        "the next start repeats the recovery and records it": len(host.catalog_launches) == 2 and host.objects.get(DONE_KEY) == host.owed,
    }


def a_lost_or_unreadable_done_record_repeats_the_recovery() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, change, faults in (
        ("lost", "remove", set[str]()),
        ("unreadable", "", {"s3_denied_done_read"}),
        ("empty", "", set[str]()),
        ("of another form", "not an ID", set[str]()),
    ):
        host, session, _ = build(setup_exits=SETUP_OK, restored=True)
        session.start()
        if change == "remove":
            host.objects.pop(DONE_KEY, None)
        elif not faults:
            host.objects[DONE_KEY] = change
        _, following, lines = build(faults, setup_exits=SETUP_OK, host=host)
        following.start()
        checks |= {
            f"a done record that is {label}: the recovery repeats": len(host.catalog_launches) == 2,
            f"a done record that is {label}: the report says that one is owed": any(line.startswith("catalog_recovery_owed") for line in lines),
            f"a done record that is {label}: it is written again": host.objects.get(DONE_KEY) == host.owed,
        }
    return checks


def a_start_that_is_killed_after_the_restore_is_recovered_by_the_next_start() -> dict[str, bool]:
    class Killed(BaseException):
        """The process ends at once: no cleanup of the session runs."""

    def killed(*_: object) -> None:
        raise Killed

    checks: dict[str, bool] = {}
    for moment in ("services_stable", "databases_log", "catalog_recovery"):
        host, session, _ = build(setup_exits=SETUP_OK, restored=True)
        with mock.patch.object(session, moment, killed), mock.patch.object(session, "stop_after_failure", lambda *_: None):
            try:
                session.start()
                ended = False
            except Killed:
                ended = True
        launched = len(host.catalog_launches)
        _, following, _ = build(setup_exits=SETUP_OK, host=host)
        following.start()
        checks |= {
            f"killed at {moment}: nothing was recovered": ended and launched == 0,
            f"killed at {moment}: the next start recovers once and records it": len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed,
        }
    return checks


def a_restore_of_a_task_that_ecs_started_is_recovered_by_the_next_start() -> dict[str, bool]:
    host, first, _ = build(setup_exits=SETUP_OK)
    first.start()
    launched = len(host.catalog_launches)
    host.restore_databases()  # ECS replaced the postgres task while no command ran, and its setup restored the databases
    _, session, _ = build(setup_exits=SETUP_OK, host=host)
    session.start()
    return {
        "the start before it recovered nothing": launched == 0,
        "the next start recovers once and records it": len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed,
        "the start after that runs no recovery": run_again_skips(host),
    }


def a_second_restore_after_a_done_one_is_recovered() -> dict[str, bool]:
    host, first, _ = build(setup_exits=SETUP_OK, restored=True)
    first.start()
    earlier = host.objects.get(DONE_KEY)
    _, second, _ = build(setup_exits=SETUP_OK, restored=True, host=host)
    second.start()
    return {
        "each restore is recovered once": len(host.catalog_launches) == 2,
        "the done record holds the ID of the second restore": earlier != host.owed and host.objects.get(DONE_KEY) == host.owed,
        "the start after that runs no recovery": run_again_skips(host),
    }


def a_volume_that_was_restored_before_the_owed_id_existed_owes_nothing() -> dict[str, bool]:
    host, session, lines = build(setup_exits=SETUP_OK)
    session.start()
    plain = len(host.catalog_launches)
    _, forced, _ = build(setup_exits=SETUP_OK, host=host)
    forced.start(catalog_recovery=True)
    return {
        "a start recovers nothing and reports nothing owed": plain == 0 and not any(line.startswith("catalog_recovery") for line in lines),
        "the option still forces one recovery": len(host.catalog_launches) == 1,
        "no done record is written, because no ID is owed": DONE_KEY not in host.objects,
        "the start after that runs no recovery": run_again_skips(host),
    }


def a_pending_marker_of_an_earlier_start_runs_the_recovery_and_is_cleared() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    host.objects[PENDING_KEY] = "pending"
    session.start()
    return {"the recovery ran once": len(host.catalog_launches) == 1, "the marker is cleared": PENDING_KEY not in host.objects}


def a_marker_that_cannot_be_cleared_is_reported_and_start_continues() -> dict[str, bool]:
    host, session, lines = build({"s3_delete_denied"}, setup_exits=SETUP_OK)
    session.start(catalog_recovery=True)
    return {
        "start finished": bool(host.reloads) and host.desired == 1,
        "the marker stays so the next start retries": PENDING_KEY in host.objects,
        "the report says the marker was not cleared": any(line.startswith("catalog_recovery_marker_not_cleared") for line in lines),
    }


def a_readable_log_without_a_restore_and_no_marker_runs_no_recovery() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    session.start()
    return {"no recovery ran": host.catalog_launches == [], "no record was written": not {PENDING_KEY, DONE_KEY} & set(host.objects)}


def a_restore_before_a_failed_rollout_is_recovered_by_the_next_start() -> dict[str, bool]:
    host, session, _ = build({"never_stable", "s3_denied"}, setup_exits=SETUP_OK, restored=True)
    message = failure(session.start)
    launched = len(host.catalog_launches)
    _, again, _ = build(setup_exits=SETUP_OK, host=host)
    again.start()
    return {
        "the first start fails before any recovery, with no object stored": message is not None and "services stable" in message and launched == 0,
        "the next start recovers although it restored nothing": len(host.catalog_launches) == 1,
        "the recovery is recorded": host.objects.get(DONE_KEY) == host.owed,
    }


def the_catalog_recovery_option_recovers_when_nothing_was_restored() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    session.start(catalog_recovery=True)
    calls = [(entry["operation"], entry["options"].get("--key")) for entry in host.log]
    marker, capacity = calls.index(("put-object", [PENDING_KEY])), calls.index(("set-desired-capacity", None))
    failed, stopped, _ = build({"never_stable"}, setup_exits=SETUP_OK, restored=False)
    message = failure(lambda: stopped.start(catalog_recovery=True))
    kept, launched = PENDING_KEY in failed.objects, len(failed.catalog_launches)
    _, following, _ = build(setup_exits=SETUP_OK, host=failed)
    following.start()
    bare, plain, _ = build()
    plain.start(catalog_recovery=True)
    return {
        "the recovery ran once and before the reload": host.catalog_launches == [["--seconds", "900", "restore"]] and host.catalog_launch_reloads == [0],
        "the marker is written before the host turns on and cleared after the recovery": marker < capacity and PENDING_KEY not in host.objects,
        "a start that fails before the recovery keeps the marker": message is not None and kept and launched == 0,
        "the next start without the option recovers once and clears the marker": len(failed.catalog_launches) == 1 and PENDING_KEY not in failed.objects,
        "a stack without restore recovers too": len(bare.catalog_launches) == 1,
    }


def the_catalog_recovery_option_without_its_marker_refuses_before_the_host_turns_on() -> dict[str, bool]:
    host, session, _ = build({"s3_denied_pending"}, setup_exits=SETUP_OK)
    message = failure(lambda: session.start(catalog_recovery=True)) or ""
    return {
        "start names the marker": "pending marker" in message and "host was not started" in message,
        "the host was never turned on": not any(entry["operation"] == "set-desired-capacity" for entry in host.log),
    }


def the_options_reach_start_from_the_command_line() -> dict[str, bool]:
    module = importlib.import_module("scripts.infrastructure.host_session")
    seen: list[dict[str, Any]] = []

    class Recorder:
        def __init__(self, *_: object) -> None:
            pass

        def start(self, keep_on: bool = False, **options: Any) -> None:
            seen.append(options)

        def explain_failures(self, _: str) -> None:
            pass

    with mock.patch.object(module, "open_session", Recorder), mock.patch.object(module, "install_termination_handler", lambda: lambda: None):
        codes = [module.main(["start", *option]) for option in (["--catalog-recovery"], ["--new-databases"], [])]
    chosen = [(item.get("catalog_recovery"), item.get("new_databases")) for item in seen]
    return {"each option is passed on alone and is off by default": codes == [0, 0, 0] and chosen == [(True, False), (False, True), (False, False)]}


def a_new_disk_without_a_completed_backup_ends_with_that_reason() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, code in (("with the stored code record", None), ("with --code-run", (RUN_NEW, SHA_NEW))):
        host, session, lines = build(checkout=None, code_run=None, record=f"{RUN_NEW} {SHA_NEW}", setup_exits=SETUP_OK)
        host.databases_lines = [EMPTY_LINE, "postgres_databases: database airflow created empty, no completed dump"]
        message = failure(partial(session.start, code=code)) or ""
        checks |= {
            f"{label}: start names the empty databases and the missing backup": "databases are empty" in message and "no completed backup" in message,
            f"{label}: nothing is reloaded or recovered and the host is off": host.reloads == [] and host.catalog_launches == [] and host.desired == 0,
            f"{label}: no final dump of the empty databases is tried": not any(line.startswith("final_backup") for line in lines),
        }
    host, session, _ = build(setup_exits=SETUP_OK)
    host.databases_lines = [DATA_LINE, "postgres_databases: database mlflow created empty, no completed dump"]
    session.start()
    return checks | {"a database that was enabled later does not fail the start": bool(host.reloads) and host.desired == 1}


def empty_databases_are_accepted_only_with_the_new_databases_option() -> dict[str, bool]:
    refused, plain, _ = build(setup_exits=SETUP_OK)
    refused.databases_lines = [EMPTY_LINE]
    message = failure(plain.start) or ""
    host, session, lines = build(setup_exits=SETUP_OK)
    host.databases_lines = [EMPTY_LINE]
    accepted = failure(partial(session.start, new_databases=True))
    failed, other, _ = build(setup_exits={**SETUP_OK, "postgres_databases": 1})
    setup = failure(partial(other.start, new_databases=True)) or ""
    cut, unread, _ = build(setup_exits=SETUP_OK)
    cut.databases_lines, cut.cut_log_reads = [EMPTY_LINE], 10**6
    closing = failure(partial(unread.start, new_databases=True)) or ""
    return {
        "without the option start refuses and names it": "databases are empty" in message and "start --new-databases" in message and refused.desired == 0,
        "with the option start ends without a reload, which needs the catalog": accepted is None and host.reloads == [] and host.desired == 1,
        "it names the commands that make the catalog, the reload last": [line.split(": ", 1)[1] for line in lines if line.startswith("next_command_")][::9]
        == ["bash scripts/host.sh bootstrap --again --keep-on", "bash scripts/host.sh start --catalog-recovery"],
        "the report says that the databases are empty": any(line.startswith("new_databases") for line in lines),
        "with the option a failed setup still fails": "postgres setup failed" in setup and failed.desired == 0,
        "with the option a log without its closing line still fails": "closing line" in closing and cut.desired == 0,
    }


def printed_setup(databases: dict[str, int], dumps: dict[str, int], restore: bool) -> tuple[list[str], str]:
    """What the databases script of this checkout prints before its closing line and the owed ID of that line, with the stand-in server and programs of
    ``run_postgres_backup_e2e``: ``databases`` exist with that many tables, ``dumps`` are the dumps of the newest backup, ``restore`` is the switch."""
    backup = importlib.import_module("scripts.infrastructure.run_postgres_backup_e2e")
    folder = Path(tempfile.mkdtemp(prefix="host_session_setup_"))
    environment = backup.restore_environment(folder, databases, dumps)
    code, output = backup.databases_shell(environment if restore else backup.without_restore(environment), folder)
    if code != 0 or not backup.owed(output):
        raise AssertionError(f"the databases script did not end well: {output}")
    return output.splitlines()[:-1], backup.owed(output)


def after_setup(printed: tuple[list[str], str], restore: bool) -> tuple[RecordHost, Session, list[str]]:
    """A session on a host whose setup log is ``printed``; without ``restore`` the postgres task has no fetch container."""
    host, session, lines = build(setup_exits=SETUP_OK if restore else {"postgres_databases": 0})
    host.databases_lines, host.owed = printed
    return host, session, lines


def start_decides_from_what_the_databases_script_prints() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    dumps = {"polaris": 7, "airflow": 11, "mlflow": 4, "mlflow_auth": 2}
    for label, polaris, dumped, restore, proven in (
        ("it has data, restore on", {"polaris": 9}, {}, True, True),
        ("it has data, restore off", {"polaris": 9}, {}, False, True),
        ("it is restored in place", {"polaris": 0}, dumps, True, True),
        ("it is restored under a staged name", {}, dumps, True, True),
        ("it is empty, restore on, no backup", {"polaris": 0}, {}, True, False),
        ("it is empty, restore off", {"polaris": 0}, {}, False, False),
        ("it is missing, restore on, no backup", {}, {}, True, False),
        ("it is missing, restore off", {}, {}, False, False),
    ):
        printed = printed_setup({"postgres": 0, **polaris}, dumped, restore)
        host, session, _ = after_setup(printed, restore)
        message = failure(session.start) or ""
        checks[f"{label}: start {'succeeds' if proven else 'refuses the empty databases by name'}"] = (
            message == "" and bool(host.reloads) and host.desired == 1
            if proven
            else "databases are empty" in message and "start --new-databases" in message and host.reloads == [] and host.desired == 0
        )
        accepted, first, lines = after_setup(printed, restore)
        checks[f"{label}: start --new-databases succeeds and {'reports nothing empty' if proven else 'reports it'}"] = (
            failure(partial(first.start, new_databases=True)) is None
            and bool(accepted.reloads) is proven
            and any(line.startswith("new_databases") for line in lines) is not proven
            and any(line.startswith("catalog_absent") for line in lines) is not proven
        )
        checks[f"{label}: a recovery runs only after a restore"] = len(accepted.catalog_launches) == int(bool(dumped))
    return checks


def the_starts_after_new_databases_need_no_option() -> dict[str, bool]:
    """The way of a new account: ``start --new-databases``, ``bootstrap --again``, which fills the catalog database, ``start --catalog-recovery``, ``start``."""
    checks: dict[str, bool] = {}
    for restore in (True, False):
        host, session, _ = after_setup(printed_setup({"postgres": 0, "polaris": 0}, {}, restore), restore)
        first = failure(partial(session.start, new_databases=True, keep_on=True))
        bootstrapped = failure(partial(session.bootstrap, again=True))
        host.databases_lines, _ = printed_setup({"postgres": 0, "polaris": 12, "airflow": 40, "mlflow": 30, "mlflow_auth": 9}, {}, restore)
        _, recovering, _ = build(setup_exits=host.setup_exits, host=host)
        recovery = failure(partial(recovering.start, catalog_recovery=True))
        _, plain, _ = build(setup_exits=host.setup_exits, host=host)
        plain.job_names = FamilyNames.deployment("stand_in", "dev")
        checks[f"restore {'on' if restore else 'off'}: every step succeeds and one recovery runs"] = [
            first,
            bootstrapped,
            recovery,
            failure(plain.refresh),
            failure(plain.start),
        ] == [None] * 5 and len(host.catalog_launches) == 1
    return checks


def only_a_whole_line_of_the_catalog_database_shows_that_the_catalog_is_absent() -> dict[str, bool]:
    """With ``--new-databases`` every log that does not say in a whole line that ``polaris`` is empty leads to the reload, whose failure fails the start."""
    checks: dict[str, bool] = {}
    for label, line in (
        ("no line of any database", "SET"),
        ("a state with no name here", "postgres_databases: database polaris is in a state that this checkout does not know"),
        ("another database that is empty", EMPTY_LINE.replace("polaris", "airflow")),
        ("another database that was created empty", "postgres_databases: database mlflow created empty, no completed dump"),
        ("a database whose name begins with the same word", EMPTY_LINE.replace("polaris", "polaris_copy")),
        ("the words inside a longer line", f"NOTICE: {EMPTY_LINE}"),
        ("the words before more text", f"{EMPTY_LINE} no more"),
        ("a catalog database that has data", DATA_LINE),
    ):
        host, session, lines = build(faults={"reload_fails:m1"}, setup_exits=SETUP_OK)
        host.databases_lines = [line]
        message = failure(partial(session.start, new_databases=True, keep_on=True)) or ""
        checks[f"{label}: the reload is launched, its failure fails the start and no other way is named"] = (
            "online store reload of set m1 failed" in message
            and len(host.reloads) == 1
            and host.desired == 1
            and not any(item.startswith(("catalog_absent", "next_command")) for item in lines)
        )
    return checks


def only_the_whole_line_of_the_catalog_database_shows_that_it_has_data() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, line in (
        ("no line of any database", "SET"),
        ("a state with no name here", "postgres_databases: database polaris is in a state that this checkout does not know"),
        ("another database that has data", DATA_LINE.replace("polaris", "airflow")),
        ("another database that was restored in place", "postgres_databases: restored database airflow in place"),
        ("another database that was restored", "postgres_databases: restored database mlflow"),
        ("a database whose name begins with the same word", "postgres_databases: restored database polaris_copy"),
        ("the words inside a longer line", f"NOTICE: {DATA_LINE}"),
        ("the words before more text", f"{DATA_LINE} no more"),
    ):
        for command in ("start", "refresh"):
            host, _, lines, run = deploying(command)
            reloads, host.databases_lines = len(host.reloads), [line]
            message = failure(run) or ""
            checks[f"{command}, {label}: it is refused by name and nothing is reloaded"] = (
                "databases are empty" in message and len(host.reloads) == reloads and not any(item.startswith("services_stable") for item in lines)
            )
            checks[f"{command}, {label}: the message is true with restore on and off"] = "no completed backup" in message and "restore is off" in message
    return checks


def a_setup_log_without_its_closing_line_is_read_again() -> dict[str, bool]:
    module = importlib.import_module("scripts.infrastructure.host_session")
    script = (REPO_ROOT / "infra" / "services" / "scripts" / "pg_databases.sh").read_text(encoding="utf-8")
    host, session, _ = build(setup_exits=SETUP_OK, restored=True)
    host.cut_log_reads = 2
    session.start()
    empty, new_disk, _ = build(setup_exits=SETUP_OK)
    empty.databases_lines, empty.cut_log_reads = [EMPTY_LINE], 2
    message = failure(new_disk.start) or ""
    return {
        "the last command of the databases script prints the line that start waits for": script.splitlines()[-1] == f'echo "{CLOSING_LINE} ${{owed:-none}}"'
        and all(module.SETUP_CLOSING_LINE.fullmatch(f"{CLOSING_LINE} {owed}") for owed in ("none", host.owed)),
        "a closing line without a whole owed ID does not count": not any(
            module.SETUP_CLOSING_LINE.fullmatch(f"{CLOSING_LINE}{end}") for end in ("", " ", " None", f" {host.owed[:-1]}", f" {host.owed} more")
        ),
        "a restore that the first reads do not show is recovered": len(host.catalog_launches) == 1 and host.cut_log_reads == 0,
        "empty databases that the first reads do not show are refused": "databases are empty" in message and empty.reloads == [],
    }


def a_setup_log_that_never_shows_its_closing_line_fails_and_keeps_the_recovery() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        host, session, _ = build(setup_exits=SETUP_OK)
        if command == "refresh":
            session.start()
        reloads = len(host.reloads)
        _, again, _ = build(setup_exits=SETUP_OK, restored=True, host=host)
        again.job_names = FamilyNames.deployment("stand_in", "dev")
        host.cut_log_reads = 10**6
        message = failure(getattr(again, command)) or ""
        read = 10**6 - host.cut_log_reads
        host.cut_log_reads = 0
        _, following, _ = build(setup_exits=SETUP_OK, host=host)
        launched, reloaded = len(host.catalog_launches), len(host.reloads) - reloads
        checks |= {
            f"{command} fails with that reason": "closing line" in message,
            f"{command} reads the log again until one deadline and not longer": 2 <= read <= LOG_DEADLINE // 6 + 2,
            f"{command} reloads and recovers nothing": reloaded == 0 and launched == 0,
            f"the start after the failed {command} runs the recovery": failure(following.start) is None and len(host.catalog_launches) == 1,
        }
    return checks


def a_stack_without_restore_needs_the_closing_line_too() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_databases": 0})
    host.cut_log_reads = 10**6
    message = failure(session.start) or ""
    order = [message.find(words) for words in ("start --keep-on", "apply the services stack", "start --catalog-recovery")]
    return {
        "start fails with that reason and the host is off": "closing line" in message and host.desired == 0,
        "nothing is reloaded or recovered": host.reloads == [] and host.catalog_launches == [],
        "the message names the order for a stack that was applied before the line existed": 0 <= order[0] < order[1] < order[2],
    }


def a_recovery_that_is_owed_when_restore_is_switched_off_is_run() -> dict[str, bool]:
    host, session, _ = build(setup_exits={"postgres_databases": 0})
    host.restore_databases()  # an earlier setup restored the databases, and its recovery never ran
    session.start()
    _, following, _ = build(setup_exits={"postgres_databases": 0}, host=host)
    following.start()
    return {
        "the recovery ran once": len(host.catalog_launches) == 1,
        "it is recorded with the ID on the data volume": host.objects.get(DONE_KEY) == host.owed,
    }


def an_empty_list_of_database_tasks_is_no_finished_setup() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=True)
    host.no_task = True
    message = failure(session.start) or ""
    untouched = host.catalog_launches == [] and host.reloads == [] and host.desired == 0
    host.no_task = False
    _, following, _ = build(setup_exits=SETUP_OK, host=host)
    following.start()
    return {
        "start waits and then names the missing task": "services stable" in message and "no running database task" in message,
        "nothing is recovered or reloaded and the host is off": untouched,
        "the next start with a task recovers": len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed,
    }


def a_database_task_that_does_not_show_its_setup_is_no_finished_setup() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, reason in (
        ("no databases container", "postgres_databases is not in the task"),
        ("a task of an older task definition", "the task does not show the task definition of the current deployment"),
        ("a task without a deployment", "a task names no deployment"),
        ("a task of an earlier deployment with the same task definition", "no task of the current deployment"),
        ("no database service", "the session names no database service"),
    ):
        host, session, _ = build(setup_exits={"postgres_restore_fetch": 0} if label == "no databases container" else SETUP_OK, restored=True)
        if label == "a task of an older task definition":
            change(host, "describe-tasks", "tasks", "taskDefinitionArn", TASK_DEFINITION_OLD)
        elif label == "a task without a deployment":
            hide(host, "describe-tasks", "tasks", "startedBy")
        elif label == "a task of an earlier deployment with the same task definition":
            change(host, "describe-tasks", "tasks", "startedBy", DEPLOYMENT_OLD)
        elif label == "no database service":
            session.names = dataclasses.replace(session.names, services={key: name for key, name in session.names.services.items() if key != "postgres"})
        message = failure(session.start) or ""
        checks[f"{label}: start fails by name"] = reason in message and "postgres setup unfinished" in message
        checks[f"{label}: the setup is not finished"] = session.postgres_setup() is False
        checks[f"{label}: no task is kept as the finished setup"] = session.setup_task == ""
        checks[f"{label}: nothing is recovered or reloaded"] = host.catalog_launches == [] and host.reloads == []
    return checks


def a_setup_check_without_a_forced_deployment_needs_the_current_one() -> dict[str, bool]:
    """A stop forces no deployment, so it takes the PRIMARY deployment that ECS names. An answer that does not name exactly one shows no current one."""
    checks: dict[str, bool] = {}
    for label in ("no PRIMARY deployment", "two PRIMARY deployments", "two PRIMARY deployments in the other order"):
        host, session, _ = build(setup_exits=SETUP_OK)
        session.start()
        finished, genuine = session.postgres_setup(), host.handlers[("ecs", "describe-services")]

        def describe_services(options: dict[str, list[str]], label: str = label, genuine: Any = genuine) -> dict[str, Any]:
            reply = dict(genuine(options))
            return reply | {"services": [item | {"deployments": WRONG_DEPLOYMENTS[label](item["deployments"][0])} for item in reply["services"]]}

        host.handlers[("ecs", "describe-services")] = describe_services
        named = session.postgres_setup() is False and session.setup_state == "the current deployment is not known"
        checks[f"{label}: the setup is not finished"] = finished and named and session.setup_task == ""
    return checks


def a_database_task_that_is_not_shown_as_running_is_no_finished_setup() -> dict[str, bool]:
    """The setup containers of the listed task ended well, but ECS does not show it as the one running task, so its log can be older than a restore."""
    checks: dict[str, bool] = {}
    for label, reason in (
        ("a task that stopped after it was listed", "the task is STOPPED"),
        ("a task that ECS is stopping", "the task is RUNNING, to be STOPPED"),
        ("a task that does not run yet", "the task is ACTIVATING, to be RUNNING"),
        ("two tasks", "more than one wanted task of the current deployment"),
        ("a second task without a deployment", "a task names no deployment"),
    ):
        host, session, _ = build(setup_exits=SETUP_OK, restored=False)
        genuine, arn = host.handlers[("ecs", "describe-tasks")], host.database_task

        def answer(options: dict[str, list[str]], label: str = label, genuine: Any = genuine, arn: Callable[[], str] = arn) -> dict[str, Any]:
            if arn() not in options["--tasks"]:
                return dict(genuine(options))
            task = genuine(options | {"--tasks": [arn()]})["tasks"][0]
            second = task | {"taskArn": f"{arn()}2"}
            changed = {
                "a task that stopped after it was listed": [task | {"lastStatus": "STOPPED", "desiredStatus": "STOPPED"}],
                "a task that ECS is stopping": [task | {"desiredStatus": "STOPPED"}],
                "a task that does not run yet": [task | {"lastStatus": "ACTIVATING"}],
                "two tasks": [task, second],
                "a second task without a deployment": [task, {key: value for key, value in second.items() if key != "startedBy"}],
            }
            others = [item for item in options["--tasks"] if item not in {arn(), second["taskArn"]}]
            return {"tasks": [*changed[label], *(genuine(options | {"--tasks": [item]})["tasks"][0] for item in others)], "failures": []}

        host.handlers[("ecs", "describe-tasks")] = answer
        if label in {"two tasks", "a second task without a deployment"}:
            listing = host.handlers[("ecs", "list-tasks")]

            def both(options: dict[str, list[str]], listing: Any = listing, arn: Callable[[], str] = arn) -> dict[str, Any]:
                listed = listing(options)["taskArns"]
                return {"taskArns": [*listed, *([f"{arn()}2"] if arn() in listed else [])]}

            host.handlers[("ecs", "list-tasks")] = both
        message = failure(session.start) or ""
        checks[f"{label}: start fails by name"] = "postgres setup unfinished" in message and reason in message
        checks[f"{label}: nothing is recovered or reloaded"] = host.catalog_launches == [] and host.reloads == []
        checks[f"{label}: the final backup sees no finished setup"] = session.postgres_setup() is False and session.setup_task == ""
    return checks


def change(host: RecordHost, operation: str, kind: str, field: str, value: str) -> None:
    """Give ``field`` another value in every item of an ECS answer that has it."""
    genuine = host.handlers[("ecs", operation)]

    def answer(options: dict[str, list[str]]) -> dict[str, Any]:
        reply = genuine(options)
        return {**reply, kind: [{**item, **({field: value} if field in item else {})} for item in reply[kind]]}

    host.handlers[("ecs", operation)] = answer


def hide(host: RecordHost, operation: str, kind: str, field: str) -> None:
    """Leave ``field`` out of every item of an ECS answer."""
    genuine = host.handlers[("ecs", operation)]

    def answer(options: dict[str, list[str]]) -> dict[str, Any]:
        reply = genuine(options)
        for item in reply[kind]:
            item.pop(field, None)
        return dict(reply)

    host.handlers[("ecs", operation)] = answer


def replace_database_task(host: RecordHost, moment: str, always: bool = False) -> None:
    """Let ECS replace the database task of the same deployment, whose setup restores the databases, at ``moment``: ``services`` (before the answer that shows
    every service stable) or ``log`` (after the log of the first task was read). With ``always`` each later read of a log is followed by one more
    replacement."""
    genuine = dict(host.handlers)
    state = {"replaced": False, "described": False}

    def replace_task() -> None:
        state["replaced"] = True
        host.keep_setup_log()
        host.start_database_task()
        host.restore_databases()

    def describe_tasks(options: dict[str, list[str]]) -> dict[str, Any]:
        if host.database_task() in options["--tasks"]:
            state["described"] = all(item["state"] == "COMPLETED" for item in host.services.values())
        return dict(genuine[("ecs", "describe-tasks")](options))

    def describe_services(options: dict[str, list[str]]) -> dict[str, Any]:
        if moment == "services" and len(options["--services"]) > 1 and not state["replaced"] and state["described"]:
            replace_task()
        return dict(genuine[("ecs", "describe-services")](options))

    def log_events(options: dict[str, list[str]]) -> dict[str, Any]:
        reply = dict(genuine[("logs", "get-log-events")](options))
        of_setup = options["--log-group-name"] == [POSTGRES_LOG_GROUP] and options["--log-stream-name"][0].startswith("postgres_databases/")
        if moment == "log" and of_setup and "--next-token" not in options and (always or not state["replaced"]):
            replace_task()
        return reply

    handlers = {("ecs", "describe-tasks"): describe_tasks, ("ecs", "describe-services"): describe_services, ("logs", "get-log-events"): log_events}
    host.handlers.update(handlers)


def a_database_task_that_is_replaced_between_two_reads_is_read_again() -> dict[str, bool]:
    """The log of the first task says that nothing is owed. The task that replaced it restored the databases, so a recovery is owed."""
    checks: dict[str, bool] = {}
    for moment in ("services", "log"):
        host, session, _ = build(setup_exits=SETUP_OK, restored=False)
        replace_database_task(host, moment)
        session.start()
        checks[f"{moment}: start recovers the restore of the new task once"] = len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed
        host, first, _ = build(setup_exits=SETUP_OK, restored=False)
        first.start()
        _, session, lines = build(setup_exits=SETUP_OK, host=host)
        session.job_names = FamilyNames.deployment("stand_in", "dev")
        replace_database_task(host, moment)
        session.refresh()
        checks[f"{moment}: refresh reports the owed recovery"] = any(line.startswith("catalog_recovery_owed") and "next start" in line for line in lines)
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    replace_database_task(host, "log", always=True)
    message = failure(session.start) or ""
    checks["a task that changes at every read ends start by name"] = "ECS replaced the database task while its setup was read" in message
    checks["then nothing is recovered or reloaded and the host is off"] = host.catalog_launches == [] and host.reloads == [] and host.desired == 0
    return checks


def an_owed_recovery_is_never_ruled_out_without_a_read_setup() -> dict[str, bool]:
    _, session, _ = build(setup_exits=SETUP_OK)
    owed, log = failure(session.owed_recovery) or "", failure(session.databases_log) or ""
    return {
        "a session that read no setup does not say that nothing is owed": "not known" in owed and "catalog recovery" in owed,
        "a session that knows no finished setup reads no empty log": "no finished setup" in log,
    }


def fail_reads_after_the_log(session: Session, operation: str, faults: int) -> dict[str, int]:
    """The next ``faults`` calls of ``operation`` fail once the setup log was read, as an AWS call that is still refused after the retries of the CLI does."""
    state = {"left": 0}
    genuine = session.cli.call_bounded

    def call(service: str, name: str, arguments: list[str] | None = None, *, timeout: float) -> dict[str, Any]:
        if name == operation and state["left"]:
            state["left"] -= 1
            raise StorageError(name, "ServerException")
        reply = genuine(service, name, arguments, timeout=timeout)
        if name == "get-log-events" and POSTGRES_LOG_GROUP in (arguments or []) and "injected" not in state:
            state.update(left=faults, injected=faults)
        return reply

    vars(session.cli)["call_bounded"] = call
    return state


def a_failed_read_after_the_setup_log_is_read_again() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for operation in ("list-tasks", "describe-tasks", "describe-services"):
        for faults in (1, 2):
            host, session, _ = build(setup_exits=SETUP_OK, restored=True)
            state = fail_reads_after_the_log(session, operation, faults)
            checks[f"{faults} failed {operation}: start finishes and recovers once"] = (
                failure(session.start) is None and state == {"left": 0, "injected": faults} and len(host.catalog_launches) == 1 and host.desired == 1
            )
            host, first, _ = build(setup_exits=SETUP_OK, restored=False)
            first.start()
            _, session, lines = build(setup_exits=SETUP_OK, restored=True, host=host)
            session.job_names = FamilyNames.deployment("stand_in", "dev")
            state = fail_reads_after_the_log(session, operation, faults)
            checks[f"{faults} failed {operation}: refresh finishes and reports the owed recovery"] = (
                failure(session.refresh) is None
                and state == {"left": 0, "injected": faults}
                and any(line.startswith("catalog_recovery_owed") for line in lines)
            )
    return checks


def reads_that_keep_failing_after_the_setup_log_end_the_start_by_name() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for operation in ("list-tasks", "describe-tasks", "describe-services"):
        host, session, _ = build(setup_exits=SETUP_OK, restored=True)
        fail_reads_after_the_log(session, operation, 3)
        message = failure(session.start) or ""
        checks[f"{operation}: start ends and names the read"] = "services stable: 3 failed polls in a row" in message and "ServerException" in message
        checks[f"{operation}: nothing is recovered or reloaded and the host is off"] = host.catalog_launches == [] and host.reloads == [] and host.desired == 0
        _, following, _ = build(setup_exits=SETUP_OK, host=host)
        following.start()
        checks[f"{operation}: the next start recovers once"] = len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed
    return checks


def change_services_after_the_log(host: RecordHost, change: Callable[[dict[str, Any]], object], answers: int) -> dict[str, Any]:
    """Change the scheduler and Polaris in the next ``answers`` descriptions of all services once the setup log was read to its closing line. ``logs`` counts
    those readings, and ``read_at`` is the time of the first one."""
    state: dict[str, Any] = {"left": answers, "logs": 0, "read_at": None}
    genuine = dict(host.handlers)

    def log_events(options: dict[str, list[str]]) -> dict[str, Any]:
        reply = dict(genuine[("logs", "get-log-events")](options))
        if options["--log-group-name"] == [POSTGRES_LOG_GROUP] and any(CLOSING_LINE in event["message"] for event in reply["events"]):
            state.update(logs=state["logs"] + 1, read_at=host.now if state["read_at"] is None else state["read_at"])
        return reply

    def describe_services(options: dict[str, list[str]]) -> dict[str, Any]:
        reply = dict(genuine[("ecs", "describe-services")](options))
        if state["logs"] and state["left"] and len(options["--services"]) > 1:
            state["left"] -= 1
            for service in reply["services"]:
                if service["serviceName"] != SERVICES["postgres"]:
                    change(service)
        return reply

    host.handlers.update({("logs", "get-log-events"): log_events, ("ecs", "describe-services"): describe_services})
    return state


def deploying(command: str) -> tuple[RecordHost, Session, list[str], Callable[[], None]]:
    """A session whose ``command`` (start or refresh) is about to deploy the services; the last value runs it and leaves the host on after a failure."""
    host, session, lines = build(setup_exits=SETUP_OK)
    if command == "refresh":
        session.start()
        _, session, lines = build(setup_exits=SETUP_OK, host=host)
        session.job_names = FamilyNames.deployment("stand_in", "dev")
        return host, session, lines, session.refresh
    return host, session, lines, partial(session.start, keep_on=True)


def show_deployments(host: RecordHost, name: str, shown: Callable[[float, dict[str, Any]], list[dict[str, Any]]]) -> None:
    """Let ECS list other deployments for the service ``name`` from the next forced deployment on. ``shown`` gets the seconds since then and the deployment
    that the command started, and it answers the listed deployments, PRIMARY first."""
    begun = host.forced.get(name, 0)
    if name == SERVICES["postgres"]:
        host.keep_setup_log()
    host.listings[name] = lambda ours: [ours] if host.forced.get(name, 0) == begun else shown(host.now - host.services[name]["forced_at"], ours)


ROLLOUT_ENDS = 30  # when another deployment takes the place of the command's own one, before any other service is settled
OWN_SHOWS = 300  # when the earlier deployment is gone, after every other service is settled
EACH_DEPLOYMENT = [(command, key) for command in ("start", "refresh") for key in ("postgres", "polaris")]


def another(ident: str, ours: dict[str, Any], status: str = "PRIMARY", state: str = "COMPLETED") -> dict[str, Any]:
    """Another deployment of the same service and the same task definition."""
    return ours | {"id": ident, "status": status, "rolloutState": state}


def earlier_for(seconds: float, earlier: str, age: float, ours: dict[str, Any]) -> list[dict[str, Any]]:
    """The earlier deployment, complete, for ``seconds``, then the one that the command started."""
    return [another(earlier, ours) if age < seconds else ours]


def earlier_failed(earlier: str, age: float, ours: dict[str, Any]) -> list[dict[str, Any]]:
    """The deployment that the command started and, until ``OWN_SHOWS``, an earlier one whose rollout failed."""
    return [ours, *([another(earlier, ours, "ACTIVE", "FAILED")] if age < OWN_SHOWS else [])]


def own_failed(earlier: str, age: float, ours: dict[str, Any]) -> list[dict[str, Any]]:
    """The earlier deployment that a rollback completed, and the failed one that the command started."""
    return [another(earlier, ours), ours | {"status": "ACTIVE", "rolloutState": "FAILED"}]


def a_deployment_that_the_command_did_not_start_never_counts() -> dict[str, bool]:
    """An earlier deployment that ECS keeps showing, one that a rollback completes again and one that another actor starts are all complete, with a finished
    setup and a log that shows data."""
    checks: dict[str, bool] = {}
    for command, key in EACH_DEPLOYMENT:
        for label in ("an earlier deployment", "a rollback", "a rollback after one answer with the failed rollout", "a deployment of another actor"):
            host, _, lines, run = deploying(command)
            name, reloads = SERVICES[key], len(host.reloads)
            ident = DEPLOYMENT_NEW if label == "a deployment of another actor" else host.deployment_id(name)

            def shown(age: float, ours: dict[str, Any], label: str = label, ident: str = ident) -> list[dict[str, Any]]:
                if label != "an earlier deployment" and age < ROLLOUT_ENDS:
                    return [ours]
                if "failed rollout" in label and age < ROLLOUT_ENDS + POLL:
                    return [another(ident, ours, state="IN_PROGRESS"), ours | {"status": "ACTIVE", "rolloutState": "FAILED"}]
                return [another(ident, ours)]

            show_deployments(host, name, shown)
            message = failure(run) or ""
            checks[f"{command}, {label} of {key}: it ends at the deadline and says what to do"] = (
                host.now - deployed_at(host) == STABLE_DEADLINE
                and f"services stable not reached within {STABLE_DEADLINE} s; last state seen: " in message
                and message.endswith(f"; ECS shows another deployment of {name}: run the command again")
            )
            checks[f"{command}, {label} of {key}: nothing is reported stable or reloaded"] = (
                not any(line.startswith("services_stable") for line in lines) and len(host.reloads) == reloads
            )
    return checks


def an_earlier_database_task_in_a_late_answer_never_counts() -> dict[str, bool]:
    """The answer about all services shows the command's own deployment as complete. Every answer about the database service alone and about its tasks still
    shows the earlier one, with a finished setup and a log that shows data."""
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        host, _, lines, run = deploying(command)
        reloads, earlier, genuine = len(host.reloads), host.deployment_id(SERVICES["postgres"]), host.handlers[("ecs", "describe-services")]
        show_deployments(host, SERVICES["postgres"], partial(earlier_for, 10**6, earlier))

        def describe_services(options: dict[str, list[str]], host: RecordHost = host, genuine: Any = genuine) -> dict[str, Any]:
            with mock.patch.dict(host.listings, clear=len(options["--services"]) > 1):
                return dict(genuine(options))

        host.handlers[("ecs", "describe-services")] = describe_services
        message = failure(run) or ""
        checks[f"{command}: it ends at the deadline and names the missing task"] = host.now - deployed_at(host) == STABLE_DEADLINE and message.endswith(
            "last state seen: postgres setup unfinished: no task of the current deployment"
        )
        checks[f"{command}: nothing is reported stable or reloaded"] = (
            not any(line.startswith("services_stable") for line in lines) and len(host.reloads) == reloads
        )
    return checks


def a_command_waits_until_ecs_shows_its_own_deployment() -> dict[str, bool]:
    """The earlier deployment shows until long after every other service is settled. The database task of the command's own one then finds empty databases."""
    checks: dict[str, bool] = {}
    for command, key in EACH_DEPLOYMENT:
        host, _, lines, run = deploying(command)
        reloads, earlier = len(host.reloads), host.deployment_id(SERVICES[key])
        show_deployments(host, SERVICES[key], partial(earlier_for, OWN_SHOWS, earlier))
        if key == "postgres":
            host.databases_lines = [EMPTY_LINE]
        message = failure(run)
        if key == "postgres":
            checks[f"{command}: the empty databases of its own task end it"] = "the databases are empty" in (message or "") and len(host.reloads) == reloads
        else:
            stable = [line for line in lines if line.startswith("services_stable")]
            checks[f"{command}: it goes on only after its own deployment of {key} is complete"] = (
                message is None and len(stable) == 1 and host.reloads[reloads]["at"] - deployed_at(host) >= OWN_SHOWS
            )
    return checks


def only_the_failed_rollout_of_the_command_ends_it() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for command, key in EACH_DEPLOYMENT:
        host, _, lines, run = deploying(command)
        earlier = host.deployment_id(SERVICES[key])
        show_deployments(host, SERVICES[key], partial(earlier_failed, earlier))
        message = failure(run)
        checks[f"{command}: an earlier failed rollout of {key} that ECS still lists does not end it"] = (
            message is None and sum(line.startswith("services_stable") for line in lines) == 1
        )
        host, _, _, run = deploying(command)
        earlier = host.deployment_id(SERVICES[key])
        show_deployments(host, SERVICES[key], partial(own_failed, earlier))
        message = failure(run) or ""
        checks[f"{command}: its own failed rollout of {key} ends it by name before the deadline"] = (
            f"service {SERVICES[key]} rollout FAILED: deployment circuit breaker" in message and host.now - deployed_at(host) <= ROLLOUT_ENDS
        )
    return checks


def a_failed_rollout_of_another_service_does_not_cut_a_running_restore() -> dict[str, bool]:
    """A service that needs the database can fail while a long restore runs. A command that ended then would cut the restore, and so would every later one."""
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        host, _, _, run = deploying(command)
        show_deployments(host, SERVICES["polaris"], lambda _, ours: [ours | {"rolloutState": "FAILED"}])
        listed = host.handlers[("ecs", "list-tasks")]

        def list_tasks(options: dict[str, list[str]], host: RecordHost = host, listed: Any = listed) -> dict[str, Any]:
            ended = not host.forced or host.now - deployed_at(host) >= OWN_SHOWS
            host.setup_exits = SETUP_OK if ended else {**SETUP_OK, "postgres_databases": None}
            return dict(listed(options))

        host.handlers[("ecs", "list-tasks")] = list_tasks
        message = failure(run) or ""
        checks[f"{command}: it names the failed rollout only after the restore ended"] = (
            f"service {SERVICES['polaris']} rollout FAILED" in message and OWN_SHOWS <= host.now - deployed_at(host) <= OWN_SHOWS + 4 * POLL
        )
    return checks


WRONG_DEPLOYMENTS: dict[str, Callable[[dict[str, Any]], object]] = {
    "no deployment": lambda ours: [],
    "no PRIMARY deployment": lambda ours: [ours | {"status": "ACTIVE"}],
    "two PRIMARY deployments": lambda ours: [ours, another(DEPLOYMENT_NEW, ours)],
    "two PRIMARY deployments in the other order": lambda ours: [another(DEPLOYMENT_NEW, ours), ours],
    "the PRIMARY deployment twice": lambda ours: [ours, ours],
}


def an_update_answer_without_one_new_deployment_ends_the_command() -> dict[str, bool]:
    """The last row is an answer that never arrives: ECS may have started the deployment, and the session does not run the command line again."""
    checks: dict[str, bool] = {}
    for command, key in EACH_DEPLOYMENT:
        for label in (*WRONG_DEPLOYMENTS, "a lost answer"):
            host, _, lines, run = deploying(command)
            genuine = host.handlers[("ecs", "update-service")]

            def update_service(options: dict[str, list[str]], label: str = label, key: str = key, genuine: Any = genuine) -> dict[str, Any]:
                reply = dict(genuine(options))
                if options["--service"] == [SERVICES[key]]:
                    if label == "a lost answer":
                        raise TimeoutExpired(["aws"], 0)
                    reply["service"]["deployments"] = WRONG_DEPLOYMENTS[label](reply["service"]["deployments"][0])
                return reply

            host.handlers[("ecs", "update-service")] = update_service
            message = failure(run) or ""
            named = "ecs update-service failed" in message and "request_unconfirmed" in message
            checks[f"{command}, {label} for {key}: it ends at once by name"] = (
                named if label == "a lost answer" else f"update-service for {key} answered no single new deployment" in message
            ) and host.now == deployed_at(host)
            sent = [entry["at"] for entry in host.log if entry["options"].get("--service") == [SERVICES[key]] and entry["at"] == host.now]
            checks[f"{command}, {label} for {key}: the session runs the command line once and reports nothing stable"] = len(sent) == 1 and not any(
                line.startswith("services_stable") for line in lines
            )
    return checks


def a_forced_deployment_that_the_command_line_sends_again() -> dict[str, bool]:
    """The AWS command line sends a call again after a broken connection, as often as the environment that the adapter gives it allows. A forced deployment
    has no client token, so each attempt that arrived started one. The last answer names the last one, here after the earlier one in its list. ECS shows the
    earlier one until ``OWN_SHOWS``: its database task has either finished its setup or was stopped in it. The task of the last one then restores the
    databases."""
    checks: dict[str, bool] = {}
    for command, key in EACH_DEPLOYMENT:
        for cut in (False, True) if key == "postgres" else (False,):
            host, session, lines, run = deploying(command)
            name, begun, reloads, logged = SERVICES[key], host.forced.get(SERVICES[key], 0), len(host.reloads), len(host.log)
            show_deployments(host, name, partial(earlier_for, OWN_SHOWS, f"ecs-svc/{name}-{begun + 2}"))
            genuine, runner = dict(host.handlers), host.runner

            def attempts(argv: list[str], name: str = name, runner: Any = runner, **settings: Any) -> Any:
                forced = "--force-new-deployment" in argv and name in argv
                for _ in range(int(settings["env"]["AWS_MAX_ATTEMPTS"]) - 1 if forced else 0):
                    runner(argv, **settings)
                return runner(argv, **settings)

            def update_service(options: dict[str, list[str]], genuine: dict[Any, Any] = genuine) -> dict[str, Any]:
                reply = dict(genuine[("ecs", "update-service")](options))
                reply["service"]["deployments"].reverse()
                return reply

            def list_tasks(options: dict[str, list[str]], host: RecordHost = host, genuine: dict[Any, Any] = genuine, cut: bool = cut) -> dict[str, Any]:
                shown = bool(host.forced) and host.now - deployed_at(host) >= OWN_SHOWS
                host.setup_exits = SETUP_OK if shown or not cut else {**SETUP_OK, "postgres_databases": 137}
                if shown and not host.restored:
                    host.restored = True
                    host.restore_databases()
                return dict(genuine[("ecs", "list-tasks")](options))

            session.cli.runner = attempts
            host.handlers[("ecs", "update-service")] = update_service
            if key == "postgres":
                host.handlers[("ecs", "list-tasks")] = list_tasks
            message = failure(run)
            label = f"{command}, {key}{', a setup that was cut off' if cut else ''}"
            streams = {
                entry["options"]["--log-stream-name"][0].rsplit("/", 1)[-1] for entry in host.log[logged:] if POSTGRES_LOG_GROUP in str(entry["options"])
            }
            checks[f"{label}: the adapter allows three attempts, and each started a deployment"] = host.forced[name] - begun == 3
            checks[f"{label}: it follows only the last one"] = (
                message is None
                and sum(line.startswith("services_stable") for line in lines) == 1
                and host.reloads[reloads]["at"] - deployed_at(host) >= OWN_SHOWS
                and streams == {host.database_task().rsplit("/", 1)[-1]}
            )
            if key == "postgres" and command == "start":
                checks[f"{label}: the restore of the last one is recovered once"] = len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed
            elif key == "postgres":
                checks[f"{label}: the restore of the last one is reported"] = any(line.startswith("catalog_recovery_owed") for line in lines)
    return checks


def every_forced_deployment_reads_the_setup_of_its_own_database_task() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK)
    session.start()
    started = [host.database_task()]
    for _ in range(2):
        _, session, _ = build(setup_exits=SETUP_OK, host=host)
        session.job_names = FamilyNames.deployment("stand_in", "dev")
        session.refresh()
        started.append(host.database_task())
    read = [entry["options"]["--log-stream-name"][0] for entry in host.log if entry["options"].get("--log-group-name") == [POSTGRES_LOG_GROUP]]
    return {
        "three commands have three database tasks": len(set(started)) == 3,
        "each command reads the log of its own task": list(dict.fromkeys(read))
        == [f"postgres_databases/postgres_databases/{arn.rsplit('/', 1)[-1]}" for arn in started],
        "only the last task runs": [host.postgres_task(arn)["lastStatus"] for arn in started] == ["STOPPED", "STOPPED", "RUNNING"],
    }


UNSETTLED_ANSWERS: dict[str, Callable[[dict[str, Any]], object]] = {
    "a count at zero": lambda service: service.update(runningCount=0),
    "a pending task": lambda service: service.update(pendingCount=1),
    "a rollout in progress": lambda service: service["deployments"][0].update(rolloutState="IN_PROGRESS"),
    "no wanted task": lambda service: service.update(desiredCount=0, runningCount=0),
    "a deployment that is no longer PRIMARY": lambda service: service["deployments"][0].update(status="ACTIVE"),
    "its deployment twice": lambda service: service["deployments"].append(service["deployments"][0]),
}


def a_service_that_is_not_settled_after_the_log_was_read_is_read_again() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    whole = "services_stable: " + ", ".join(f"{name}=1" for name in (SERVICES["postgres"], SERVICES["airflow_scheduler"], SERVICES["polaris"]))
    for command in ("start", "refresh"):
        for label, change in UNSETTLED_ANSWERS.items():
            host, _, lines, run = deploying(command)
            state = change_services_after_the_log(host, change, 1)
            message = failure(run)
            checks[f"{command}, {label} in one answer: it succeeds after another poll with the true counts"] = (
                message is None and state["left"] == 0 and state["logs"] == 2 and [line for line in lines if line.startswith("services_stable")] == [whole]
            )
    return checks


def a_service_that_stays_unsettled_after_the_log_was_read_ends_at_the_deadline() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        for label, change in UNSETTLED_ANSWERS.items():
            host, _, lines, run = deploying(command)
            reloads = len(host.reloads)
            change_services_after_the_log(host, change, 10**6)
            message = failure(run) or ""
            begun = deployed_at(host)
            checks[f"{command}, {label} in every answer: it ends at the deadline and names the services"] = (
                host.now - begun == STABLE_DEADLINE
                and f"services stable not reached within {STABLE_DEADLINE} s" in message
                and f"last state seen: services not settled: {SERVICES['airflow_scheduler']}, {SERVICES['polaris']}" in message
            )
            checks[f"{command}, {label} in every answer: nothing is reported stable or reloaded"] = (
                not any(line.startswith("services_stable") for line in lines) and len(host.reloads) == reloads
            )
    return checks


def deployed_at(host: RecordHost) -> float:
    """The time of the last forced deployment, at which the wait for stable services begins."""
    return float(max(entry["at"] for entry in host.log if "--force-new-deployment" in entry["options"]))


def a_rollout_that_failed_after_the_log_was_read_ends_with_its_name() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        host, _, lines, run = deploying(command)
        state = change_services_after_the_log(host, lambda service: service["deployments"][0].update(rolloutState="FAILED"), 10**6)
        message = failure(run) or ""
        checks[f"{command} names the failed rollout and its reason"] = (
            f"service {SERVICES['airflow_scheduler']} rollout FAILED: deployment circuit breaker" in message
        )
        checks[f"{command} does not wait for the deadline"] = state["read_at"] is not None and host.now - state["read_at"] <= 60
        checks[f"{command} reports nothing stable"] = not any(line.startswith("services_stable") for line in lines)
    return checks


def a_setup_log_that_is_read_just_before_the_deadline_ends_with_it() -> dict[str, bool]:
    """The setup ends one second before the deadline of the services, and its log never shows the closing line: the wait for that log has 180 seconds of its
    own, and the start may not take them."""
    checks: dict[str, bool] = {}
    for command in ("start", "refresh"):
        host, _, lines, run = deploying(command)
        genuine, moved, reads = dict(host.handlers), list[float](), list[float]()

        def describe_tasks(
            options: dict[str, list[str]], host: RecordHost = host, genuine: dict[Any, Any] = genuine, moved: list[float] = moved
        ) -> dict[str, Any]:
            if host.database_task() not in options["--tasks"]:
                return dict(genuine[("ecs", "describe-tasks")](options))
            last = deployed_at(host) + STABLE_DEADLINE - 1
            if not moved and host.now >= last - 15:
                host.advance(last - host.now)
                moved.append(host.now)
            host.setup_exits = SETUP_OK if moved else {**SETUP_OK, "postgres_databases": None}
            return dict(genuine[("ecs", "describe-tasks")](options))

        def log_events(options: dict[str, list[str]], host: RecordHost = host, genuine: dict[Any, Any] = genuine, reads: list[float] = reads) -> dict[str, Any]:
            if options["--log-group-name"] == [POSTGRES_LOG_GROUP]:
                reads.append(host.now)
            return dict(genuine[("logs", "get-log-events")](options))

        host.handlers.update({("ecs", "describe-tasks"): describe_tasks, ("logs", "get-log-events"): log_events})
        host.cut_log_reads = 10**6
        message = failure(run) or ""
        begun = deployed_at(host)
        checks[f"{command}: the log was read one second before the deadline"] = bool(reads) and min(reads) - begun == STABLE_DEADLINE - 1
        checks[f"{command} ends at the deadline of the services"] = host.now - begun == STABLE_DEADLINE
        checks[f"{command} names the wait and the finished setup as the last state"] = (
            f"services stable not reached within {STABLE_DEADLINE} s; last state seen: postgres setup finished and every service settled" in message
        )
    return checks


def a_state_of_an_earlier_poll_is_named_as_the_last_one_seen() -> dict[str, bool]:
    """The first poll shows a running setup and every later one fails: the state is not the current one. A setup that finished in between is not shown as
    unfinished."""
    host, session, _ = build(setup_exits={**SETUP_OK, "postgres_databases": None})
    refused = {"now": False}
    genuine = dict(host.handlers)

    def list_tasks(options: dict[str, list[str]]) -> dict[str, Any]:
        if options.get("--service-name") != [SERVICES["postgres"]] or options["--desired-status"] == ["STOPPED"]:
            return dict(genuine[("ecs", "list-tasks")](options))
        if refused["now"]:
            raise StandInError("ServerException")
        refused["now"] = True
        return dict(genuine[("ecs", "list-tasks")](options))

    host.handlers[("ecs", "list-tasks")] = list_tasks
    message = failure(session.start) or ""
    other, finished, _ = build(setup_exits=SETUP_OK)
    fail_reads_after_the_log(finished, "describe-services", 3)
    later = failure(finished.start) or ""
    third, between, _ = build(setup_exits={**SETUP_OK, "postgres_databases": None})
    described = third.handlers[("ecs", "describe-services")]

    def describe_services(options: dict[str, list[str]]) -> dict[str, Any]:
        if len(options["--services"]) > 1 and third.forced:
            third.setup_exits = SETUP_OK  # the next poll finds a finished setup
            raise StandInError("ServerException")
        return dict(described(options))

    third.handlers[("ecs", "describe-services")] = describe_services
    unread = failure(between.start) or ""
    return {
        "a setup that finished after the first poll is the last state": "3 failed polls in a row" in unread
        and unread.endswith("; last state seen: postgres setup finished"),
        "the state of the first poll is the last one seen": "3 failed polls in a row" in message
        and message.endswith("; last state seen: postgres setup unfinished: postgres_databases RUNNING"),
        "a finished setup is not named unfinished": "3 failed polls in a row" in later and "unfinished" not in later and other.desired == 0,
    }


def an_unread_log_of_a_replaced_task_is_read_again() -> dict[str, bool]:
    """The log of a task that ECS replaces cannot be read. Only the log of the task that is still the current one after the read may end the start."""
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    replace_database_task(host, "log")
    genuine, refused = session.databases_log, list[str]()

    def read() -> list[str]:
        lines = genuine()
        if not refused:
            refused.append("refused")
            raise HostSessionError("the log of the postgres_databases container cannot be read")
        return lines

    with mock.patch.object(session, "databases_log", read):
        message = failure(session.start)
    return {"start reads the log of the new task and recovers once": message is None and refused == ["refused"] and len(host.catalog_launches) == 1}


def refresh_reports_an_owed_recovery_and_leaves_it_to_the_next_start() -> dict[str, bool]:
    host, first, _ = build(setup_exits=SETUP_OK)
    first.start()
    reloads = len(host.reloads)
    _, session, lines = build({"s3_denied"}, setup_exits=SETUP_OK, restored=True, host=host)
    session.job_names = FamilyNames.deployment("stand_in", "dev")
    message = failure(session.refresh)
    launched = len(host.catalog_launches)
    _, following, _ = build(setup_exits=SETUP_OK, host=host)
    following.start()
    _, quiet, silent = build(setup_exits=SETUP_OK, host=host)
    quiet.job_names = FamilyNames.deployment("stand_in", "dev")
    quiet.refresh()
    return {
        "refresh finishes and reloads, also when the data bucket refuses every call": message is None and len(host.reloads) > reloads,
        "refresh reports the owed recovery and does not run it": launched == 0
        and any(line.startswith("catalog_recovery_owed") and "next start" in line for line in lines),
        "the next start recovers once": len(host.catalog_launches) == 1 and host.objects.get(DONE_KEY) == host.owed,
        "a refresh after that reports nothing owed": not any(line.startswith("catalog_recovery_owed") for line in silent),
    }


def a_setup_log_that_arrives_late_is_read_again() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK, restored=False)
    host.late_log_reads = 2
    session.start()
    return {"the log is read when it exists": host.late_log_reads == 0, "no recovery ran, because the log shows no restore": host.catalog_launches == []}


def a_postgres_task_of_an_older_task_definition_alone_is_no_finished_setup() -> dict[str, bool]:
    host, session, _ = build(setup_exits=SETUP_OK)
    host.only_old_task = True
    message = failure(session.start) or ""
    running, stopping, lines = build(setup_exits=SETUP_OK)
    stopping.start()
    stopping.names = dataclasses.replace(stopping.names, one_shot={**stopping.names.one_shot, "postgres_final_backup": "stand-in-final"})
    running.only_old_task = True
    stopping.stop(force_stop=True)
    return {
        "start does not finish and names the missing current task": "postgres setup unfinished" in message and "no task of the current" in message,
        "stop takes no final dump and says why": any(line.startswith("final_backup_skipped") and "no task of the current" in line for line in lines),
        "stop still turns the host off": running.desired == 0,
    }


HELPERS = {
    "TimedText",
    "Ended",
    "command",
    "command_line",
    "host_off_times",
    "build",
    "another",
    "earlier_failed",
    "earlier_for",
    "own_failed",
    "change_services_after_the_log",
    "deploying",
    "deployed_at",
    "fail_reads_after_the_log",
    "hide",
    "change",
    "replace_database_task",
    "show_deployments",
    "failure",
    "installs",
    "RecordHost",
    "run_again_skips",
    "published_table_rows",
    "printed_setup",
    "after_setup",
}
CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "restore_a_database_task_that_is_replaced_between_two_reads": a_database_task_that_is_replaced_between_two_reads_is_read_again,
    "restore_a_deployment_that_the_command_did_not_start": a_deployment_that_the_command_did_not_start_never_counts,
    "restore_an_earlier_database_task_in_a_late_answer": an_earlier_database_task_in_a_late_answer_never_counts,
    "restore_a_command_waits_for_its_own_deployment": a_command_waits_until_ecs_shows_its_own_deployment,
    "restore_only_the_failed_rollout_of_the_command_ends_it": only_the_failed_rollout_of_the_command_ends_it,
    "restore_a_failed_rollout_does_not_cut_a_running_restore": a_failed_rollout_of_another_service_does_not_cut_a_running_restore,
    "restore_an_update_answer_without_one_new_deployment": an_update_answer_without_one_new_deployment_ends_the_command,
    "restore_a_forced_deployment_that_is_sent_again": a_forced_deployment_that_the_command_line_sends_again,
    "restore_every_forced_deployment_has_its_own_database_task": every_forced_deployment_reads_the_setup_of_its_own_database_task,
    "restore_a_setup_check_without_a_forced_deployment": a_setup_check_without_a_forced_deployment_needs_the_current_one,
    "restore_a_failed_read_after_the_setup_log_is_read_again": a_failed_read_after_the_setup_log_is_read_again,
    "restore_reads_that_keep_failing_after_the_setup_log_end_the_start": reads_that_keep_failing_after_the_setup_log_end_the_start_by_name,
    "restore_an_unread_log_of_a_replaced_task_is_read_again": an_unread_log_of_a_replaced_task_is_read_again,
    "restore_a_service_that_is_not_settled_after_the_log_is_read_again": a_service_that_is_not_settled_after_the_log_was_read_is_read_again,
    "restore_a_service_that_stays_unsettled_after_the_log": a_service_that_stays_unsettled_after_the_log_was_read_ends_at_the_deadline,
    "restore_a_rollout_that_failed_after_the_log": a_rollout_that_failed_after_the_log_was_read_ends_with_its_name,
    "restore_a_setup_log_that_is_read_just_before_the_deadline": a_setup_log_that_is_read_just_before_the_deadline_ends_with_it,
    "restore_a_state_of_an_earlier_poll_is_the_last_one_seen": a_state_of_an_earlier_poll_is_named_as_the_last_one_seen,
    "restore_a_failed_catalog_recovery_is_retried_by_the_next_start": a_failed_catalog_recovery_is_retried_by_the_next_start,
    "restore_a_failed_catalog_restore_fails_start_by_name_and_stops_the_host": a_failed_catalog_restore_fails_start_by_name_and_stops_the_host,
    "restore_a_failed_catalog_restore_keeps_the_host_with_keep_on": a_failed_catalog_restore_keeps_the_host_with_keep_on,
    "restore_a_failed_mlflow_user_task_is_reported_and_start_continues": a_failed_mlflow_user_task_is_reported_and_start_continues,
    "restore_a_failed_record_write_is_reported_and_start_continues": a_failed_record_write_is_reported_and_start_continues,
    "restore_a_malformed_stored_record_is_refused_by_name": a_malformed_stored_record_is_refused_by_name,
    "restore_a_marker_that_cannot_be_cleared_is_reported_and_start_continues": a_marker_that_cannot_be_cleared_is_reported_and_start_continues,
    "restore_a_done_record_that_cannot_be_written_is_reported_and_repeated": a_done_record_that_cannot_be_written_is_reported_and_the_next_start_repeats,
    "restore_a_pending_marker_of_an_earlier_start_runs_the_recovery_and_is_cleared": a_pending_marker_of_an_earlier_start_runs_the_recovery_and_is_cleared,
    "restore_a_readable_log_without_a_restore_and_no_marker_runs_no_recovery": a_readable_log_without_a_restore_and_no_marker_runs_no_recovery,
    "restore_a_new_disk_without_a_completed_backup_ends_with_that_reason": a_new_disk_without_a_completed_backup_ends_with_that_reason,
    "restore_a_postgres_task_of_an_older_task_definition_alone_is_no_finished_setup": a_postgres_task_of_an_older_task_definition_alone_is_no_finished_setup,
    "restore_a_restore_before_a_failed_rollout_is_recovered_by_the_next_start": a_restore_before_a_failed_rollout_is_recovered_by_the_next_start,
    "restore_a_setup_log_that_arrives_late_is_read_again": a_setup_log_that_arrives_late_is_read_again,
    "restore_a_setup_log_without_its_closing_line_is_read_again": a_setup_log_without_its_closing_line_is_read_again,
    "restore_a_setup_log_that_never_shows_its_closing_line": a_setup_log_that_never_shows_its_closing_line_fails_and_keeps_the_recovery,
    "restore_a_stack_without_restore_needs_the_closing_line_too": a_stack_without_restore_needs_the_closing_line_too,
    "restore_a_recovery_that_is_owed_when_restore_is_switched_off_is_run": a_recovery_that_is_owed_when_restore_is_switched_off_is_run,
    "restore_a_database_task_that_is_not_shown_as_running_is_no_finished_setup": a_database_task_that_is_not_shown_as_running_is_no_finished_setup,
    "restore_an_empty_list_of_database_tasks_is_no_finished_setup": an_empty_list_of_database_tasks_is_no_finished_setup,
    "restore_a_database_task_that_does_not_show_its_setup": a_database_task_that_does_not_show_its_setup_is_no_finished_setup,
    "restore_an_owed_recovery_is_never_ruled_out_without_a_read_setup": an_owed_recovery_is_never_ruled_out_without_a_read_setup,
    "restore_empty_databases_need_the_new_databases_option": empty_databases_are_accepted_only_with_the_new_databases_option,
    "restore_start_decides_from_what_the_databases_script_prints": start_decides_from_what_the_databases_script_prints,
    "restore_the_starts_after_new_databases_need_no_option": the_starts_after_new_databases_need_no_option,
    "restore_only_the_whole_line_of_the_catalog_database_shows_data": only_the_whole_line_of_the_catalog_database_shows_that_it_has_data,
    "restore_only_a_whole_line_shows_an_absent_catalog": only_a_whole_line_of_the_catalog_database_shows_that_the_catalog_is_absent,
    "restore_refresh_reports_an_owed_recovery": refresh_reports_an_owed_recovery_and_leaves_it_to_the_next_start,
    "restore_the_options_of_start_from_the_command_line": the_options_reach_start_from_the_command_line,
    "restore_the_catalog_recovery_option_recovers_when_nothing_was_restored": the_catalog_recovery_option_recovers_when_nothing_was_restored,
    "restore_the_catalog_recovery_option_without_its_marker": the_catalog_recovery_option_without_its_marker_refuses_before_the_host_turns_on,
    "restore_a_restore_reply_with_every_published_table_completes_the_start": a_restore_reply_with_every_published_table_completes_the_start,
    "restore_a_restored_database_on_a_stack_without_the_one_shot_fails_start_by_name": a_restored_database_on_a_stack_without_the_one_shot_fails_start_by_name,
    "restore_a_result_line_that_is_not_the_restore_reply_fails_start": a_result_line_that_is_not_the_restore_reply_fails_start,
    "restore_a_session_without_the_bucket_name_does_not_say_that_nothing_is_owed": a_session_without_the_bucket_name_does_not_say_that_nothing_is_owed,
    "restore_a_setup_of_the_current_task_definition_with_an_older_task_still_listed_passes": (
        a_setup_of_the_current_task_definition_with_an_older_task_still_listed_passes
    ),
    "restore_a_setup_that_ended_in_an_older_task_definition_does_not_count": a_setup_that_ended_in_an_older_task_definition_does_not_count,
    "restore_a_skipped_mlflow_user_task_is_not_reported_ready_and_start_continues": a_skipped_mlflow_user_task_is_not_reported_ready_and_start_continues,
    "restore_a_stack_without_the_mlflow_user_task_runs_nothing_for_it": a_stack_without_the_mlflow_user_task_runs_nothing_for_it,
    "restore_setup_log_not_read_to_its_end_fails_the_start": a_setup_log_that_is_not_read_to_its_end_fails_the_start,
    "restore_setup_log_that_never_ends_is_left_at_its_deadline": a_setup_log_that_never_ends_is_left_at_its_deadline,
    "restore_setup_reason_comes_from_the_whole_log": a_setup_reason_comes_from_a_log_read_to_its_end,
    "restore_an_unreadable_pending_marker_runs_the_recovery": an_unreadable_pending_marker_runs_the_recovery,
    "restore_a_setup_log_that_cannot_be_read_fails_the_start": a_setup_log_that_cannot_be_read_fails_the_start_by_name,
    "restore_an_unreadable_stored_record_is_named_when_the_volume_is_fresh": an_unreadable_stored_record_is_named_when_the_volume_is_fresh,
    "restore_start_does_not_touch_the_catalog_when_nothing_was_restored": start_does_not_touch_the_catalog_when_nothing_was_restored,
    "restore_start_finds_the_data_key_of_the_code_record": start_finds_the_data_key_of_the_code_record,
    "restore_start_fails_by_name_when_the_backup_fetch_failed": start_fails_by_name_when_the_backup_fetch_failed,
    "restore_start_fails_by_name_when_the_database_setup_failed": start_fails_by_name_when_the_database_setup_failed,
    "restore_start_needs_both_setup_containers_to_have_ended_well": start_needs_both_setup_containers_to_have_ended_well,
    "restore_start_on_a_fresh_volume_uses_a_stored_record_of_a_run_named_by_the_one_form": (
        start_on_a_fresh_volume_uses_a_stored_record_of_a_run_named_by_the_one_form
    ),
    "restore_start_on_a_fresh_volume_uses_the_stored_record": start_on_a_fresh_volume_uses_the_stored_record,
    "restore_start_passes_when_the_setup_ended_well": start_passes_when_the_setup_ended_well,
    "restore_start_prefers_the_record_of_the_checkout_over_the_stored_one": start_prefers_the_record_of_the_checkout_over_the_stored_one,
    "restore_start_restores_the_catalog_after_a_restored_database": start_restores_the_catalog_after_a_restored_database,
    "restore_start_runs_the_mlflow_user_task_after_the_services_are_stable": start_runs_the_mlflow_user_task_after_the_services_are_stable,
    "restore_start_waits_for_a_running_fetch_and_a_pending_setup": start_waits_for_a_running_fetch_and_a_pending_setup,
    "restore_start_with_code_writes_the_record_outside_the_volume": start_with_code_writes_the_record_outside_the_volume,
    "restore_start_without_a_data_key_is_refused_before_the_host_turns_on": start_without_a_data_key_is_refused_before_the_host_turns_on,
    "restore_start_without_any_record_is_still_refused": start_without_any_record_is_still_refused,
    "restore_start_without_flags_writes_the_identity_of_the_checkout": start_without_flags_writes_the_identity_of_the_checkout,
    "restore_the_done_record_is_written_only_after_the_recovery": the_done_record_is_written_only_after_the_recovery,
    "restore_a_lost_or_unreadable_done_record_repeats_the_recovery": a_lost_or_unreadable_done_record_repeats_the_recovery,
    "restore_a_start_that_is_killed_after_the_restore_is_recovered": a_start_that_is_killed_after_the_restore_is_recovered_by_the_next_start,
    "restore_a_restore_of_a_task_that_ecs_started_is_recovered": a_restore_of_a_task_that_ecs_started_is_recovered_by_the_next_start,
    "restore_a_second_restore_after_a_done_one_is_recovered": a_second_restore_after_a_done_one_is_recovered,
    "restore_a_volume_restored_before_the_owed_id_owes_nothing": a_volume_that_was_restored_before_the_owed_id_existed_owes_nothing,
}
if len(CASES) != sum(1 for value in globals().values() if callable(value) and getattr(value, "__module__", None) == __name__) - len(HELPERS):
    raise SystemExit("a case function is missing from CASES")
