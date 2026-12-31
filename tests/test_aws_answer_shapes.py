"""A malformed AWS answer and a client exception end each script with its own error, which holds no part of the answer.

Contract: every call of an AWS client can raise any exception (botocore raises ``ResponseParserError``, which is neither a ``ClientError`` nor a
``BotoCoreError`` and quotes the body, for an answer that it cannot parse), and every member of an answer can be missing or of another type. The script then
reports its own error with at most the AWS error code or the type of the exception. It never ends in another exception, never takes a missing member for an
empty one and never shows a value.

``SITES`` holds one row for each place that reads an answer: the error the script raises there, the call and the malformed answers. Each row runs with an
exception that quotes a marker, with a refusal whose message holds the marker and with each malformed answer. Scripts with an exit code of their own run
through ``main`` or ``run``.

``READERS`` holds one row for each reader of an answer with one valid answer, which holds only members that the reader reads. ``wrong_answers`` makes the wrong
ones from it: another answer than a mapping, each member as ``None`` and as a value of another type, each list with one wrong entry beside the valid ones, each
member left out that AWS always sends, each continuation token of a wrong form and a body that is absent, is not bytes or fails while it is read. The valid
answer is the control: it does not end in the error of the row, and neither does it without a member that AWS leaves out by contract.

``BOUNDED`` holds one row for each reader of an object with a size limit. A read of a body can answer fewer bytes than it was asked for, so each row runs with
bodies that arrive in pieces: the reader judges the whole object, refuses a longer one by that reason and never accepts the first part of either.
"""

from __future__ import annotations

import hashlib
import importlib.util
import inspect
import io
import json
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest import mock

import pytest
from botocore.exceptions import ClientError, ConnectTimeoutError, IncompleteReadError, ReadTimeoutError
from botocore.parsers import ResponseParserError
from botocore.response import StreamingBody

from orchestration import ecs_adapter, ecs_lineage, ecs_preflight, layer_report
from orchestration.ecs_adapter import CapacityUnavailable, EcsAdapter, EcsSettings, FamilyNames, SendUnknown, TaskRefused, TaskUnavailable
from scripts.acquisition import completion_record
from scripts.features import feast_aws
from scripts.infrastructure import (
    access_logging,
    aws_answers,
    data_key_cutover,
    external_secrets,
    image_digest_check,
    mlflow_reader_setup,
    open_ui,
    openmetadata_chain,
    openmetadata_ingest,
    openmetadata_lineage_check,
    openmetadata_persistent_bootstrap,
    openmetadata_raw_files,
    secret_store,
    services_apply,
    state_migration,
    state_protection,
)
from scripts.lakehouse import aws_catalog_setup, catalog_restore, catalog_setup_state, task_capacity
from scripts.orchestration import trigger_dag
from scripts.process import CompletedProcess
from scripts.project_names import DEFAULT_PROJECT
from tests.support import SYNTHETIC_DATA_KEY, check

ROOT = Path(__file__).resolve().parents[1]
MARKER = "marker-7f3b9c"  # stands for a value inside an answer: no message and no output may hold it
RUN = "20261224T120000Z"
NAMES = FamilyNames.deployment("example_project", "dev")
SPEC = catalog_setup_state.LaunchSpec("/example_project/services_apply_lock", "example_cluster", NAMES)
TARGET = state_protection.Deployment("example", "us-west-2", "example-bucket", "111111111111")
PRE_KEY_RECORD = data_key_cutover.Record(data_key_cutover.PRE_KEY, "")
NO_TEXT: tuple[Any, ...] = ({}, {"Parameter": None}, {"Parameter": MARKER}, {"Parameter": {"Name": "x"}}, {"Parameter": {"Value": [MARKER]}})
NO_BODY: tuple[Any, ...] = ({}, {"Body": None}, {"Body": MARKER})


class Answers:
    """An AWS client. Every operation raises ``failure`` when there is one and answers ``reply`` otherwise; ``others`` fixes the answer of named operations."""

    def __init__(self, reply: Any = None, failure: Exception | None = None, others: dict[str, Any] | None = None) -> None:
        self.reply, self.failure, self.others = reply, failure, others or {}

    def __getattr__(self, operation: str) -> Callable[..., Any]:
        def call(*_args: Any, **_arguments: Any) -> Any:
            if operation in self.others:
                fixed = self.others[operation]
                return fixed(**_arguments) if callable(fixed) else fixed
            if self.failure is not None:
                raise self.failure
            return self.reply

        return call


class Broken:
    """A body whose read fails with a part of the answer in its text."""

    def read(self, *_size: int) -> bytes:
        raise ResponseParserError(MARKER)

    def close(self) -> None:
        return None


@dataclass(frozen=True)
class Site:
    """One place that reads an answer: ``call`` runs it with the client, ``error`` is the script's own error and ``malformed`` the answers it must refuse."""

    error: type[Exception]
    call: Callable[[Answers], Any]
    malformed: tuple[Any, ...] = ()
    others: dict[str, Any] | None = None


class Ended(Exception):
    """A script ended with its error exit code; the text is all of its output."""


def exit_error(script: Callable[[], int]) -> None:
    """Run a script and raise ``Ended`` with its output when it returns its error code 1."""
    out, err = io.StringIO(), io.StringIO()
    with mock.patch("sys.stdout", out), mock.patch("sys.stderr", err):
        code = script()
    if code == 1 and err.getvalue():
        raise Ended(out.getvalue() + err.getvalue())


def loaded(path: str) -> ModuleType:
    """A script that a container runs by its path."""
    spec = importlib.util.spec_from_file_location(Path(path).stem, ROOT / path)
    if spec is None or spec.loader is None:
        raise AssertionError(path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


MLFLOW_USER = loaded("infra/services/scripts/mlflow_user.py")
PG_UPLOAD = loaded("infra/services/scripts/pg_backup_upload.py")


def store(client: Answers) -> secret_store.SecretStore:
    return secret_store.SecretStore(client, lambda: client, project=DEFAULT_PROJECT)


def clients(client: Answers) -> Callable[[str, float], Any]:
    return lambda _service, _left: client


def guard(client: Answers) -> catalog_setup_state.LaunchGuard:
    return catalog_setup_state.LaunchGuard(clients(client), SPEC, drain=0.0)


def soon() -> catalog_setup_state.Deadline:
    return catalog_setup_state.Deadline.after(20.0)


def records(client: Answers) -> catalog_setup_state.CatalogState:
    return catalog_setup_state.CatalogState(clients(client), "example-bucket", deadline=soon())


def host_services(client: Answers) -> aws_catalog_setup.HostServices:
    settings = dict.fromkeys(aws_catalog_setup.SETTINGS, "example")
    services = aws_catalog_setup.HostServices({**settings, "CATALOG_SETUP_ROLE_ARN": "arn:aws:iam::111111111111:role/example"})
    services.__dict__["session"] = SimpleNamespace(client=lambda *_args, **_options: client)
    return services


def bucket(client: Answers) -> state_migration.Bucket:
    found = object.__new__(state_migration.Bucket)
    found.s3 = found.sts = found.writer = client
    found.settings = state_migration.Settings("storage", "example", "us-west-2", "example-bucket", "111111111111", "arn:example", ROOT)
    return found


def access(client: Answers) -> layer_report.ReportAccess:
    return layer_report.ReportAccess(client, "example-bucket", client, client, "example_cluster", NAMES, "example_group", ROOT)


def reader_setup(client: Answers) -> None:
    exit_error(lambda: mlflow_reader_setup.main([], {"MLFLOW_TRACKING_URI": "http://127.0.0.1:5100"}, ssm=client))


def model_api_user(client: Answers) -> None:
    names = ("USER_PARAMETER", "CREDENTIAL_PARAMETER", "ADMIN_PASSWORD_PARAMETER")
    exit_error(lambda: MLFLOW_USER.run({"MLFLOW_URL": "http://127.0.0.1:5100", **{name: f"/example/{name.lower()}" for name in names}}, client))


def catalog_bootstrap(client: Answers) -> None:
    module = openmetadata_persistent_bootstrap
    environment = {
        "OM_API": "http://127.0.0.1:8585/api",
        "OM_ADMIN_PASSWORD": "synthetic",
        "OM_BOT_PARAMETERS": '{"lineage": "/example/lineage", "ingestion": "/example/ingestion"}',
        "DATA_KEY_ARN": SYNTHETIC_DATA_KEY,
    }
    with (
        mock.patch.object(module.base, "call", lambda *_args, **_options: (200, {})),
        mock.patch.object(module.base, "login", lambda *_args: "session"),
        mock.patch.object(module, "ensure_bot", lambda *_args: "token"),
        mock.patch.object(module, "retire_bot", lambda *_args: "absent"),
        mock.patch.object(module, "lineage_settings", lambda *_args: "current"),
        mock.patch.object(module, "search_reindex", lambda *_args: "index current"),
    ):
        exit_error(lambda: module.main([], environment, client))


def uploaded(client: Answers) -> None:
    PG_UPLOAD.put_once(client, "example-bucket", "example", Path(__file__), "0" * 64)


def probed(client: Answers) -> None:
    """The probe answers a state instead of an error."""
    state = external_secrets.probe(client, "example")
    if state.startswith("not readable ("):
        raise Ended(state)


def reported(client: Answers) -> None:
    """The write of the lineage report returns its reason instead of an error."""
    reason = openmetadata_lineage_check.write_report(client, "example-bucket", "example", {})
    if reason is not None:
        raise Ended(reason)


def with_client(module: Any, name: str, call: Callable[[], Any]) -> Callable[[Answers], Any]:
    """``call`` while the client factory ``name`` of ``module`` answers the client of the case."""

    def run(client: Answers) -> Any:
        with mock.patch.object(module, name, lambda _target, **_options: client):
            return call()

    return run


PAGE = {"IsTruncated": False}
SITES: dict[str, Site] = {
    "secret_store.read": Site(secret_store.SecretStoreError, lambda c: store(c).read(secret_store.REDIS_PASSWORD), NO_TEXT),
    "secret_store.read (Secrets Manager)": Site(secret_store.SecretStoreError, lambda c: store(c).read("bls_api_key"), ({}, {"SecretString": [MARKER]})),
    "secret_store.present": Site(
        secret_store.SecretStoreError, lambda c: store(c).present(secret_store.REDIS_PASSWORD), (*NO_TEXT, {"Parameter": {"Type": MARKER}})
    ),
    "secret_store.lock_value": Site(secret_store.SecretStoreError, lambda c: store(c).lock_value(), NO_TEXT),
    "secret_store.give_lock_back": Site(
        secret_store.SecretStoreError, lambda c: store(c).give_lock_back("token"), (), {"get_parameter": {"Parameter": {"Value": "token"}}}
    ),
    "secret_store.put": Site(secret_store.SecretStoreError, lambda c: store(c).put(secret_store.REDIS_PASSWORD, "synthetic"), NO_TEXT),
    "mlflow_reader_setup": Site(Ended, reader_setup, NO_TEXT),
    "mlflow_user": Site(Ended, model_api_user, NO_TEXT),
    "openmetadata_persistent_bootstrap": Site(Ended, catalog_bootstrap, NO_TEXT, {"put_parameter": {}}),
    "feast_aws": Site(feast_aws.ReadError, lambda c: feast_aws.fetch_password(lambda: feast_aws.SsmSecretReader(c), 5.0), NO_TEXT),
    "catalog_setup_state.confirm": Site(catalog_setup_state.StateError, lambda c: guard(c).confirm("token", soon()), NO_TEXT),
    "catalog_setup_state.take": Site(catalog_setup_state.StateError, lambda c: guard(c).take("token", soon())),
    "catalog_setup_state.release": Site(catalog_setup_state.StateError, lambda c: guard(c).release("token"), NO_TEXT),
    "catalog_setup_state.scan": Site(catalog_setup_state.StateError, lambda c: guard(c).scan(soon()), ({}, {"taskArns": MARKER}, {"taskArns": [7]})),
    "catalog_setup_state.scan (tasks)": Site(
        catalog_setup_state.StateError,
        lambda c: guard(c).scan(soon()),
        ({}, {"tasks": []}, {"failures": []}, {"tasks": MARKER, "failures": []}, {"tasks": [MARKER], "failures": []}),
        {"list_tasks": {"taskArns": ["arn:example"]}},
    ),
    "catalog_setup_state.read": Site(catalog_setup_state.StateError, lambda c: records(c).read("example"), NO_BODY),
    "catalog_setup_state.read (version)": Site(
        catalog_setup_state.StateError, lambda c: records(c).read("example"), ({"Body": io.BytesIO(b"{}")}, {"Body": io.BytesIO(b"{}"), "ETag": [MARKER]})
    ),
    "catalog_setup_state.create": Site(catalog_setup_state.StateError, lambda c: records(c).create("example", {}), ({}, {"ETag": [MARKER]}, MARKER)),
    "catalog_setup_state.replace": Site(catalog_setup_state.StateError, lambda c: records(c).replace("example", {}, "1"), ({}, {"ETag": [MARKER]}, MARKER)),
    "aws_catalog_setup.describe": Site(
        secret_store.SecretStoreError,
        lambda c: aws_catalog_setup.PairVault(c, project=DEFAULT_PROJECT).describe(sorted(aws_catalog_setup.writable_names())[0]),
        ({}, {"Parameter": MARKER}, {"Parameter": {"Type": [MARKER], "Version": 1, "DataType": "text"}}),
    ),
    "aws_catalog_setup.verify_identity": Site(aws_catalog_setup.SetupError, lambda c: host_services(c).verify_identity(soon()), ({}, {"Arn": [MARKER]})),
    "state_migration.identity": Site(state_migration.Stopped, lambda c: bucket(c).identity(), ({}, {"Arn": [MARKER]})),
    "state_migration.versioning": Site(state_migration.Stopped, lambda c: bucket(c).versioning(), ({}, {"Status": MARKER})),
    "state_migration.exists": Site(state_migration.Stopped, lambda c: bucket(c).exists("example")),
    "state_migration.read": Site(state_migration.Stopped, lambda c: bucket(c).read("example"), NO_BODY),
    "ecs_preflight.code_digest": Site(TaskUnavailable, lambda c: ecs_preflight.s3_digest_reader(c, "example-bucket")(RUN), NO_BODY),
    "ecs_preflight.manifest": Site(TaskUnavailable, lambda c: ecs_preflight.s3_manifest_reader(c, "example-bucket")(RUN, "0" * 64), NO_BODY),
    "ecs_preflight.bronze_request": Site(TaskUnavailable, lambda c: ecs_preflight.bronze_request_reader(c, "example-bucket", {})(RUN), NO_BODY),
    "ecs_preflight.stored_code_run": Site(ecs_preflight.InputNotReady, lambda c: ecs_preflight.S3CodeRuns(c, "example-bucket").stored(RUN), NO_BODY),
    "ecs_preflight.current_code_run": Site(TaskUnavailable, lambda c: ecs_preflight.ssm_current_code_run_reader(c, "/example")(), NO_TEXT),
    "ecs_preflight.launch_hold": Site(TaskUnavailable, lambda c: ecs_preflight.ssm_launch_hold_reader(c, "/example")(), NO_TEXT),
    "ecs_preflight.launch_hold (lock)": Site(TaskUnavailable, lambda c: ecs_preflight.ssm_launch_hold_reader(c, "/example", "/example_lock")(), NO_TEXT),
    "layer_report.list_versions": Site(
        layer_report.ReportError,
        lambda c: layer_report.list_versions(c, "example-bucket", 10_000, time.monotonic() + 5),
        ({}, {"IsTruncated": True}, {**PAGE, "Versions": MARKER}, {**PAGE, "Versions": [{"Key": "a"}]}, {**PAGE, "DeleteMarkers": [MARKER]}),
    ),
    "layer_report.read_object": Site(layer_report.ReportError, lambda c: layer_report.read_object(access(c), "example", 100, "the example"), NO_BODY),
    "layer_report.staged_contract": Site(
        layer_report.ReportError,
        lambda c: layer_report.staged_contract(access(c), RUN, "0" * 64, 100, time.monotonic() + 5),
        (*NO_BODY, {"Body": Broken(), "ContentLength": 1}),
    ),
    "layer_report.task_description": Site(
        layer_report.ReportError,
        lambda c: layer_report.task_description(access(c), "arn:example"),
        ({}, {"tasks": MARKER}, {"tasks": [MARKER], "failures": []}, {"tasks": [{"containers": [MARKER]}], "failures": []}),
    ),
    "layer_report.running_facts": Site(
        layer_report.ReportError, lambda c: layer_report.running_facts(access(c), "silver", time.monotonic() + 5), ({}, {"taskArns": MARKER}, {"taskArns": [7]})
    ),
    "layer_report.host_facts": Site(
        layer_report.ReportError,
        lambda c: layer_report.host_facts(access(c), time.monotonic() + 5),
        ({}, {"AutoScalingGroups": MARKER}, {"AutoScalingGroups": [MARKER]}, {"AutoScalingGroups": [{}], "containerInstanceArns": []}),
    ),
    "layer_report.carry_record": Site(layer_report.ReportError, lambda c: layer_report.carry_record(access(c), "silver", RUN), NO_BODY),
    "access_logging.live_policy": Site(
        state_protection.Refused, with_client(access_logging, "s3_client", lambda: access_logging.live_policy(TARGET)), ({}, {"Policy": [MARKER]})
    ),
    "access_logging.read_back": Site(
        state_protection.Refused,
        with_client(access_logging, "s3_client", lambda: access_logging.read_back(TARGET, "user/example")),
        ({}, {"LoggingEnabled": MARKER}),
    ),
    "state_protection.policy_text": Site(state_protection.Refused, lambda c: state_protection.policy_text(c, "example-bucket"), ({}, {"Policy": [MARKER]})),
    "state_protection.live_rules": Site(
        state_protection.Refused, lambda c: state_protection.check_lifecycle(state_protection.live_rules(c, "example-bucket")), ({}, {"Rules": MARKER})
    ),
    "data_key_cutover.fetch": Site(
        state_protection.Refused,
        with_client(data_key_cutover, "s3_client", lambda: data_key_cutover.fetch(TARGET)),
        (*NO_BODY, {"Body": io.BytesIO(data_key_cutover.encoded(PRE_KEY_RECORD, TARGET.digest)), "ETag": [MARKER]}),
    ),
    "data_key_cutover.keep": Site(
        state_protection.Refused, with_client(data_key_cutover, "s3_client", lambda: data_key_cutover.keep(ROOT / "absent", TARGET, PRE_KEY_RECORD, None))
    ),
    "data_key_cutover.live_key_policy": Site(
        state_protection.Refused,
        with_client(data_key_cutover, "kms_client", lambda: data_key_cutover.live_key_policy(TARGET, SYNTHETIC_DATA_KEY)),
        ({}, {"KeyMetadata": MARKER}),
    ),
    "external_secrets.probe": Site(Ended, probed),
    "openmetadata_chain.source_run": Site(
        openmetadata_chain.ChainError, lambda c: openmetadata_chain.source_run(c, "example-bucket", "gold", RUN, "silver", "example"), NO_BODY
    ),
    "openmetadata_chain.silver_claim": Site(openmetadata_chain.ChainError, lambda c: openmetadata_chain.silver_claim(c, "example-bucket", RUN), NO_BODY),
    "openmetadata_ingest.fetch_dbt": Site(openmetadata_ingest.FetchFailed, lambda c: openmetadata_ingest.fetch_dbt(c, "example-bucket", ROOT / "tests")),
    "openmetadata_raw_files.recorded_order": Site(
        openmetadata_raw_files.WriteFailed, lambda c: openmetadata_raw_files.recorded_order(c, "example-bucket", [RUN]), ({}, {"LastModified": MARKER})
    ),
    "openmetadata_raw_files.acquisition_index": Site(
        openmetadata_raw_files.WriteFailed,
        lambda c: openmetadata_raw_files.acquisition_index(c, "example-bucket"),
        ({}, {**PAGE, "Contents": MARKER}, {**PAGE, "Contents": [MARKER]}, {**PAGE, "Contents": [{"Key": [MARKER]}]}),
    ),
    "openmetadata_raw_files.acquisition_index (record)": Site(
        openmetadata_raw_files.WriteFailed,
        lambda c: openmetadata_raw_files.acquisition_index(c, "example-bucket"),
        NO_BODY,
        {"list_objects_v2": {**PAGE, "Contents": [{"Key": "example"}]}},
    ),
    "openmetadata_raw_files.run_blocks": Site(
        openmetadata_raw_files.WriteFailed, lambda c: openmetadata_raw_files.run_blocks(c, "example-bucket", RUN), NO_BODY
    ),
    "openmetadata_lineage_check.write_report": Site(Ended, reported),
    "pg_backup_upload.put_once": Site(PG_UPLOAD.Failed, uploaded),
}


class Stream:
    """A response body that gives ``value`` once and then its end. ``value`` is bytes in a valid answer."""

    def __init__(self, value: Any) -> None:
        self.value, self.ended = value, False

    def read(self, *_size: int) -> Any:
        if self.ended:
            return b""
        self.ended = True
        return self.value

    def close(self) -> None:
        return None


@dataclass(frozen=True)
class Reader:
    """One reader of an answer. ``valid`` is an answer that it accepts, ``optional`` the paths of the members that AWS leaves out by contract and ``tokens`` the
    continuation tokens, which the last page leaves out. ``control`` is the text of the own refusal that the valid answer ends in, when it ends in one, and
    ``ends`` the errors that it ends in when they are of another type than ``error`` (a stored document that is refused for its content)."""

    error: type[Exception]
    call: Callable[[Answers], Any]
    valid: Any
    optional: tuple[str, ...] = ()
    tokens: tuple[str, ...] = ()
    others: dict[str, Any] | None = None
    control: str = ""
    ends: tuple[type[Exception], ...] = ()


def fresh(value: Any) -> Any:
    """A copy of an answer with bodies that nobody has read."""
    if isinstance(value, dict):
        return {key: fresh(item) for key, item in value.items()}
    if isinstance(value, list):
        return [fresh(item) for item in value]
    return Stream(value.value) if isinstance(value, Stream) else value


def wrong_values(value: Any) -> list[Any]:
    """Values of another type than ``value``, ``None`` and the empty list first."""
    if isinstance(value, Stream):
        return [None, MARKER, Stream(None), Stream([65]), Stream(MARKER), Broken()]
    return [
        None,
        *([] if isinstance(value, list) else [[], [MARKER]]),
        *([] if isinstance(value, dict) else [{}]),
        7 if not isinstance(value, int) or isinstance(value, bool) else MARKER,
    ]


def wrong_answers(value: Any, optional: tuple[str, ...], path: str = "") -> Iterator[tuple[str, Any]]:
    """Every answer that differs from the valid one in one place, with the name of the place."""
    for wrong in wrong_values(value):
        shown = f"a body with {wrong.value!r}" if isinstance(wrong, Stream) else type(wrong).__name__ if isinstance(wrong, Broken) else repr(wrong)
        yield f"{path or 'the answer'} is {shown}", wrong
    if isinstance(value, dict):
        for key in value:
            name = f"{path}.{key}" if path else key
            if name not in optional:
                yield f"{name} is left out", {held: item for held, item in value.items() if held != key}
            yield from ((what, {**value, key: wrong}) for what, wrong in wrong_answers(value[key], optional, name))
    if isinstance(value, list):
        yield from ((f"{path} has {wrong!r} beside its valid entries", [*value, wrong]) for wrong in (None, 7))
        if value and isinstance(value[0], dict):
            yield from ((what, [wrong, *value[1:]]) for what, wrong in wrong_answers(value[0], optional, path) if isinstance(wrong, dict))


def without(value: Any, path: list[str]) -> Any:
    """The valid answer without the member at ``path``."""
    if isinstance(value, list):
        return [without(item, path) for item in value]
    if len(path) == 1:
        return {key: item for key, item in value.items() if key != path[0]}
    return {**value, path[0]: without(value[path[0]], path[1:])}


class Ecs(Answers):
    """The ECS client of the adapter, which looks for this operation by its name before it calls it."""

    def describe_task_definition(self, **_arguments: Any) -> Any:
        return self.others.get("describe_task_definition", self.reply)


SETTINGS = EcsSettings("example_cluster", NAMES, "example_project", "example_logs", frozenset({"silver"}), "example_provider")
TASK = "arn:aws:ecs:us-west-2:111111111111:task/example_cluster/0123456789abcdef"
FAMILY = NAMES.of("silver")
OTHER = NAMES.of("gold")
BINDING = "job_memory_mib=1024 example"
DEFINITION = {
    "status": "ACTIVE",
    "memory": "1024",
    "containerDefinitions": [{"name": "init", "dockerLabels": {services_apply.HOST_CAPACITY_LABEL: BINDING}}, {"name": "run"}],
}
STORED = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
BUCKET_POLICY = '{"Version": "2012-10-17", "Statement": []}'


def adapter(client: Answers) -> EcsAdapter:
    known: Any = Ecs(client.reply, client.failure, client.others)
    return EcsAdapter(known, known, SETTINGS)


def stopped_only(**arguments: Any) -> dict[str, Any]:
    """A task listing that holds one stopped task and no running one."""
    return {"taskArns": [TASK] if arguments.get("desiredStatus") == "STOPPED" else []}


def restored(client: Answers) -> catalog_restore.LiveStore:
    return catalog_restore.LiveStore(client, "example-bucket")


def image_status(client: Answers) -> None:
    """The check returns a status instead of an error."""
    answer = client.describe_images()
    with mock.patch.object(image_digest_check, "run_command", lambda *_args, **_options: CompletedProcess([], 0, json.dumps(answer), "")):
        status = image_digest_check.ecr_status("111111111111.example/repository", "sha256:0", "example", "us-west-2", 5.0)
    if status != "present":
        raise Ended(status)


def registered(client: Answers) -> None:
    """The check of the host revisions returns its reason instead of an error."""
    with mock.patch.object(services_apply, "reserved_memory", lambda *_args: None):
        reason = services_apply.registration_problem({FAMILY: client.describe_task_definition()}, BINDING, NAMES)
    if reason is not None:
        raise Ended(reason)


def started(client: Answers) -> str:
    return adapter(client).start("silver", f"{RUN}:silver:1", {"run": {"RUN_ID": RUN}})


def kept(client: Answers) -> None:
    """The write of the cutover record. The copy in the checkout is not written."""
    with mock.patch.object(data_key_cutover, "s3_client", lambda _target, **_options: client), mock.patch.object(data_key_cutover, "cache"):
        data_key_cutover.keep(ROOT / "absent", TARGET, PRE_KEY_RECORD, None)


READERS: dict[str, Reader] = {
    "secret_store.read": Reader(secret_store.SecretStoreError, lambda c: store(c).read(secret_store.REDIS_PASSWORD), {"Parameter": {"Value": "synthetic"}}),
    "secret_store.read (Secrets Manager)": Reader(secret_store.SecretStoreError, lambda c: store(c).read("bls_api_key"), {"SecretString": "synthetic"}),
    "secret_store.present": Reader(
        secret_store.SecretStoreError, lambda c: store(c).present(secret_store.REDIS_PASSWORD), {"Parameter": {"Type": "SecureString"}}
    ),
    "secret_store.lock_value": Reader(secret_store.SecretStoreError, lambda c: store(c).lock_value(), {"Parameter": {"Value": "synthetic"}}),
    "mlflow_reader_setup": Reader(
        mlflow_reader_setup.StepFailed, lambda c: mlflow_reader_setup.read_parameter(c, "example"), {"Parameter": {"Value": "synthetic"}}
    ),
    "mlflow_user": Reader(MLFLOW_USER.Refused, lambda c: MLFLOW_USER.parameter(c, "example"), {"Parameter": {"Value": "synthetic"}}),
    "openmetadata_persistent_bootstrap": Reader(
        RuntimeError, lambda c: openmetadata_persistent_bootstrap.read_parameter(c, "example"), {"Parameter": {"Value": "synthetic"}}
    ),
    "feast_aws": Reader(
        feast_aws.ReadError, lambda c: feast_aws.fetch_password(lambda: feast_aws.SsmSecretReader(c), 5.0), {"Parameter": {"Value": "synthetic"}}
    ),
    "external_secrets.probe": Reader(Ended, probed, {"SecretString": "synthetic"}),
    "catalog_setup_state.confirm": Reader(catalog_setup_state.StateError, lambda c: guard(c).confirm("token", soon()), {"Parameter": {"Value": "token"}}),
    "catalog_setup_state.scan": Reader(catalog_setup_state.StateError, lambda c: guard(c).prove_no_live_task(soon()), {"taskArns": []}, tokens=("nextToken",)),
    "catalog_setup_state.scan (tasks)": Reader(
        catalog_setup_state.StateError,
        lambda c: guard(c).scan(soon()),
        {
            "tasks": [{"taskArn": "arn:example", "lastStatus": "STOPPED", "group": "service:example", "taskDefinitionArn": "arn:example/example:1"}],
            "failures": [{"arn": "arn:other"}],
        },
        ("tasks.group", "tasks.taskDefinitionArn"),
        others={"list_tasks": {"taskArns": ["arn:example"]}},
    ),
    "catalog_setup_state.read": Reader(catalog_setup_state.StateError, lambda c: records(c).read("example"), {"Body": Stream(b"{}"), "ETag": '"1"'}),
    "aws_catalog_setup.describe": Reader(
        secret_store.SecretStoreError,
        lambda c: aws_catalog_setup.PairVault(c, project=DEFAULT_PROJECT).describe(sorted(aws_catalog_setup.writable_names())[0]),
        {"Parameter": {"Type": "SecureString", "Version": 1, "DataType": "text"}},
    ),
    "aws_catalog_setup.verify_identity": Reader(
        aws_catalog_setup.SetupError, lambda c: host_services(c).verify_identity(soon()), {"Arn": "arn:aws:sts::111111111111:assumed-role/example/task"}
    ),
    "catalog_restore.names": Reader(
        catalog_restore.RestoreError,
        lambda c: restored(c).names("lakehouse/example/"),
        {"IsTruncated": False, "Contents": [{"Key": "example", "LastModified": STORED}]},
        ("Contents",),
        ("NextContinuationToken",),
    ),
    "catalog_restore.read": Reader(catalog_restore.RestoreError, lambda c: restored(c).read("example"), {"Body": Stream(b"{}")}),
    "services_apply.registration_problem": Reader(Ended, registered, DEFINITION),
    "image_digest_check.ecr_status": Reader(Ended, image_status, {"imageDetails": [{"imageDigest": "sha256:0"}]}),
    "open_ui.host_instance": Reader(
        open_ui.OpenUiError,
        lambda c: open_ui.host_instance(mock.Mock(call=lambda *_args: c.describe_instances()), "example_project", "dev"),
        {"Reservations": [{"Instances": []}, {"Instances": [{"InstanceId": "i-0123456789abcdef0"}]}]},
    ),
    "ecs_adapter.find": Reader(TaskUnavailable, lambda c: adapter(c).find("key"), {"taskArns": [TASK]}, tokens=("nextToken",)),
    "ecs_adapter.unstopped": Reader(TaskUnavailable, lambda c: adapter(c).unstopped(FAMILY), {"taskArns": []}, tokens=("nextToken",)),
    "ecs_adapter.unstopped (tasks)": Reader(
        TaskUnavailable,
        lambda c: adapter(c).unstopped(FAMILY),
        {"tasks": [{"taskArn": TASK, "lastStatus": "STOPPED"}]},
        others={"list_tasks": stopped_only},
    ),
    "ecs_adapter.lookup (running task)": Reader(
        TaskUnavailable,
        lambda c: adapter(c).lookup("key", FAMILY),
        {"tasks": [{"createdAt": STORED}]},
        ("tasks.createdAt",),
        others={"list_tasks": {"taskArns": [TASK]}},
    ),
    "ecs_adapter.lookup (stopped task)": Reader(
        TaskUnavailable,
        lambda c: adapter(c).lookup("key", FAMILY),
        {"tasks": [{"taskArn": TASK, "startedBy": EcsAdapter.identity("key"), "createdAt": STORED}]},
        ("tasks.startedBy", "tasks.createdAt"),
        others={"list_tasks": stopped_only},
    ),
    "ecs_adapter.lookup": Reader(TaskUnavailable, lambda c: adapter(c).lookup("key", FAMILY), {"taskArns": []}, tokens=("nextToken",)),
    "ecs_adapter.task_definition": Reader(TaskUnavailable, lambda c: adapter(c).task_definition("silver"), {"taskDefinition": {}}),
    "ecs_adapter.start (discovery)": Reader(TaskUnavailable, started, {"taskArns": [TASK]}, tokens=("nextToken",)),
    "ecs_adapter.start": Reader(SendUnknown, started, {"tasks": [{"taskArn": TASK}]}, others={"list_tasks": {"taskArns": []}}),
    "ecs_adapter.start (failures)": Reader(
        SendUnknown,
        started,
        {"tasks": [], "failures": [{"reason": "RESOURCE:MEMORY"}]},
        ("failures.reason",),
        others={"list_tasks": {"taskArns": []}},
        ends=(CapacityUnavailable, TaskRefused),
    ),
    "ecs_adapter.poll": Reader(
        TaskUnavailable,
        lambda c: adapter(c).poll(TASK),
        {
            "tasks": [
                {
                    "lastStatus": "STOPPED",
                    "containers": [{"name": "run", "exitCode": 0, "reason": "example"}],
                    "stoppedReason": "example",
                    "stopCode": "EssentialContainerExited",
                }
            ]
        },
        ("tasks.containers", "tasks.containers.exitCode", "tasks.containers.reason", "tasks.stoppedReason", "tasks.stopCode"),
    ),
    "ecs_adapter.tail": Reader(TaskUnavailable, lambda c: adapter(c).tail(TASK, "run", "run", 10), {"events": [{"message": "example"}]}),
    "ecs_preflight.code_digest": Reader(TaskUnavailable, lambda c: ecs_preflight.s3_digest_reader(c, "example-bucket")(RUN), {"Body": Stream(b"0" * 64)}),
    "ecs_preflight.manifest": Reader(
        TaskUnavailable, lambda c: ecs_preflight.s3_manifest_reader(c, "example-bucket")(RUN, "0" * 64), {"Body": Stream(b"example")}, ends=(TaskRefused,)
    ),
    "ecs_preflight.bronze_request": Reader(
        TaskUnavailable, lambda c: ecs_preflight.bronze_request_reader(c, "example-bucket", {})(RUN), {"Body": Stream(b"{}")}, ends=(TaskRefused,)
    ),
    "ecs_preflight.stored_code_run": Reader(
        ecs_preflight.InputNotReady,
        lambda c: ecs_preflight.S3CodeRuns(c, "example-bucket").stored(RUN),
        {"Body": Stream(b"{}")},
        ends=(ecs_preflight.LaunchRefused,),
    ),
    "ecs_preflight.current_code_run": Reader(
        TaskUnavailable, lambda c: ecs_preflight.ssm_current_code_run_reader(c, "/example")(), {"Parameter": {"Value": RUN}}
    ),
    "ecs_preflight.launch_hold": Reader(TaskUnavailable, lambda c: ecs_preflight.ssm_launch_hold_reader(c, "/example")(), {"Parameter": {"Value": "clear"}}),
    "ecs_lineage.read": Reader(ecs_lineage.EvidenceUnavailable, lambda c: ecs_lineage.S3Evidence(c, "example-bucket").read("example"), {"Body": Stream(b"{}")}),
    "ecs_lineage.staged_manifest": Reader(
        ecs_lineage.EvidenceUnavailable,
        lambda c: ecs_lineage.staged_manifest(ecs_lineage.S3Evidence(c, "example-bucket"), RUN, "0" * 64),
        {"Body": Stream(b"example")},
        ends=(ecs_lineage.LineageRefused,),
    ),
    "layer_report.list_versions": Reader(
        layer_report.ReportError,
        lambda c: layer_report.list_versions(c, "example-bucket", 10_000, time.monotonic() + 5),
        {
            "IsTruncated": False,
            "Versions": [{"Key": "a", "VersionId": "1", "ETag": '"1"', "Size": 1}],
            "DeleteMarkers": [{"Key": "a", "VersionId": "2"}],
        },
        ("Versions", "DeleteMarkers"),
        ("NextKeyMarker", "NextVersionIdMarker"),
    ),
    "layer_report.read_object": Reader(
        layer_report.ReportError, lambda c: layer_report.read_object(access(c), "example", 100, "the example"), {"Body": Stream(b"example")}
    ),
    "layer_report.staged_contract": Reader(
        layer_report.ReportError,
        lambda c: layer_report.staged_contract(access(c), RUN, "0" * 64, 100, time.monotonic() + 5),
        {"Body": Stream(b"example"), "ContentLength": 7},
        control="does not match its code.sha256",
    ),
    "layer_report.task_description": Reader(
        layer_report.ReportError,
        lambda c: layer_report.task_description(access(c), "arn:example"),
        {
            "tasks": [
                {
                    "taskArn": "arn:example",
                    "taskDefinitionArn": "arn:example/example:1",
                    "lastStatus": "STOPPED",
                    "overrides": {},
                    "containers": [{"name": "run", "lastStatus": "STOPPED", "exitCode": 0}],
                }
            ],
            "failures": [],
        },
        ("tasks.overrides", "tasks.containers.lastStatus", "tasks.containers.exitCode"),
    ),
    "layer_report.running_facts": Reader(
        layer_report.ReportError,
        lambda c: layer_report.running_facts(access(c), "silver", time.monotonic() + 5),
        {"taskArns": ["arn:example"]},
        tokens=("nextToken",),
    ),
    "layer_report.host_facts": Reader(
        layer_report.ReportError,
        lambda c: layer_report.host_facts(access(c), time.monotonic() + 5),
        {
            "AutoScalingGroups": [{"DesiredCapacity": 1, "Instances": [{"InstanceId": "i-0123456789abcdef0"}]}],
            "containerInstanceArns": ["arn:example"],
            "containerInstances": [{"containerInstanceArn": "arn:example", "ec2InstanceId": "i-0123456789abcdef0"}],
            "failures": [],
        },
        tokens=("nextToken",),
    ),
    "layer_report.carry_record": Reader(layer_report.ReportError, lambda c: layer_report.carry_record(access(c), "silver", RUN), {"Body": Stream(b"example")}),
    "access_logging.live_policy": Reader(
        state_protection.Refused, with_client(access_logging, "s3_client", lambda: access_logging.live_policy(TARGET)), {"Policy": BUCKET_POLICY}
    ),
    "access_logging.read_back": Reader(
        state_protection.Refused,
        with_client(access_logging, "s3_client", lambda: access_logging.read_back(TARGET, "user/example")),
        {"LoggingEnabled": {"TargetBucket": TARGET.bucket, "TargetPrefix": access_logging.LOGS_PREFIX}, "Policy": BUCKET_POLICY},
        control="does not hold the statement",
    ),
    "state_protection.policy_text": Reader(state_protection.Refused, lambda c: state_protection.policy_text(c, "example-bucket"), {"Policy": BUCKET_POLICY}),
    "state_protection.live_rules": Reader(state_protection.Refused, lambda c: state_protection.live_rules(c, "example-bucket"), {"Rules": []}),
    "state_migration.identity": Reader(state_migration.Stopped, lambda c: bucket(c).identity(), {"Account": "111111111111", "Arn": "arn:example"}),
    "state_migration.versioning": Reader(state_migration.Stopped, lambda c: bucket(c).versioning(), {"Status": "Enabled"}),
    "state_migration.exists": Reader(state_migration.Stopped, lambda c: bucket(c).exists("example"), {}),
    "state_migration.read": Reader(state_migration.Stopped, lambda c: bucket(c).read("example"), {"Body": Stream(b"example")}),
    "data_key_cutover.fetch": Reader(
        state_protection.Refused,
        with_client(data_key_cutover, "s3_client", lambda: data_key_cutover.fetch(TARGET)),
        {"Body": Stream(data_key_cutover.encoded(PRE_KEY_RECORD, TARGET.digest)), "ETag": '"1"'},
    ),
    "data_key_cutover.live_key_policy": Reader(
        state_protection.Refused,
        with_client(data_key_cutover, "kms_client", lambda: data_key_cutover.live_key_policy(TARGET, SYNTHETIC_DATA_KEY)),
        {"KeyMetadata": {"Arn": SYNTHETIC_DATA_KEY}, "Policy": "{}"},
    ),
    "openmetadata_chain.source_run": Reader(
        openmetadata_chain.ChainError,
        lambda c: openmetadata_chain.source_run(c, "example-bucket", "gold", RUN, "silver", "example"),
        {"Body": Stream(b"{}")},
        control="does not have exactly the keys",
    ),
    "openmetadata_chain.silver_claim": Reader(
        openmetadata_chain.ChainError,
        lambda c: openmetadata_chain.silver_claim(c, "example-bucket", RUN),
        {"Body": Stream(b"{}")},
        control="is not a launch claim",
    ),
    "openmetadata_raw_files.recorded_order": Reader(
        openmetadata_raw_files.WriteFailed, lambda c: openmetadata_raw_files.recorded_order(c, "example-bucket", [RUN]), {"LastModified": STORED}
    ),
    "openmetadata_raw_files.acquisition_index": Reader(
        openmetadata_raw_files.WriteFailed,
        lambda c: openmetadata_raw_files.acquisition_index(c, "example-bucket"),
        {"IsTruncated": False, "Contents": []},
        ("Contents",),
        ("NextContinuationToken",),
    ),
    "openmetadata_raw_files.acquisition_index (record)": Reader(
        openmetadata_raw_files.WriteFailed,
        lambda c: openmetadata_raw_files.acquisition_index(c, "example-bucket"),
        {"Body": Stream(b"{}")},
        others={"list_objects_v2": {**PAGE, "Contents": [{"Key": "example"}]}},
        control="record",
    ),
    "openmetadata_raw_files.run_blocks": Reader(
        openmetadata_raw_files.WriteFailed,
        lambda c: openmetadata_raw_files.run_blocks(c, "example-bucket", RUN),
        {"Body": Stream(b"{}")},
        control="schema",
    ),
}

WRITES: dict[str, tuple[type[Exception], Callable[[Answers], Any]]] = {
    "data_key_cutover.keep": (state_protection.Refused, kept),
    "state_migration.migrate": (state_migration.Stopped, lambda c: migrated(c)),
    "catalog_setup_state.create": (catalog_setup_state.StateError, lambda c: records(c).create("example", {})),
    "catalog_setup_state.replace": (catalog_setup_state.StateError, lambda c: records(c).replace("example", {}, "1")),
    "catalog_setup_state.pending": (catalog_setup_state.StateError, lambda c: records(c).pending("silver").set()),
    "ecs_preflight.bind": (ecs_preflight.InputNotReady, lambda c: ecs_preflight.S3CodeRuns(c, "example-bucket").bind(RUN, RUN)),
    "openmetadata_lineage_check.write_report": (Ended, reported),
    "pg_backup_upload.put_once": (PG_UPLOAD.Failed, uploaded),
}


def error_answer(code: str, status: int) -> ClientError:
    """An error answer to a write with its HTTP status."""
    response: Any = {"Error": {"Code": code, "Message": MARKER}, "ResponseMetadata": {"HTTPStatusCode": status}}
    return ClientError(response, "PutObject")


def migrated(client: Answers) -> None:
    """The migrate step up to its copy, on a bucket that does not hold the state yet."""
    target = bucket(client)
    before_copy = ("admit_stack_folder", "require_recorded_key", "regular_entry", "backend_found", "new_record", "write_targets", "write_private")
    fixed: dict[str, Any] = {
        "read_record": lambda _settings: None,
        "read_local": lambda _settings: (b"{}", mock.Mock()),
        "found_bytes": lambda *_args, **_options: b"{}",
        "preflight": lambda *_args: "absent",
        "Bucket": lambda _settings, _loopback: target,
    }
    fixed |= {name: mock.Mock() for name in before_copy}
    with mock.patch.multiple(state_migration, **fixed):
        state_migration.command_migrate(target.settings, False)


def text_of(site: Site | Reader, client: Answers) -> str:
    """The text of the script's own error. Any other end of the call fails the case."""
    try:
        with pytest.raises(site.error) as caught:
            site.call(client)
    except Exception as error:
        raise AssertionError(f"ended with {type(error).__name__} instead of {site.error.__name__}") from None
    return str(caught.value)


@pytest.fixture(autouse=True)
def environment() -> Iterator[None]:
    """No wait between two tries of a write, the data key that every write names and the project of the rendered settings, which a clean checkout lacks."""
    with (
        mock.patch.object(secret_store, "THROTTLE_WAIT_SECONDS", 0.0),
        mock.patch.object(task_capacity, "rendered_project", lambda _root: DEFAULT_PROJECT),
        mock.patch.dict("os.environ", {"DATA_KEY_ARN": SYNTHETIC_DATA_KEY}),
    ):
        yield


@pytest.mark.parametrize("name", sorted(SITES))
def test_a_client_exception_ends_in_the_error_of_the_script(name: str) -> None:
    site = SITES[name]
    unparsed = ResponseParserError(f"Unable to parse response, invalid XML received:\n{MARKER}")
    refused = ClientError({"Error": {"Code": "AccessDeniedException", "Message": MARKER}}, "Example")
    for failure in (unparsed, refused):
        text = text_of(site, Answers(failure=failure, others=site.others))
        check(MARKER not in text, f"{name}: the error holds a part of the answer ({type(failure).__name__})")


@pytest.mark.parametrize("name", sorted(name for name, site in SITES.items() if site.malformed))
def test_a_malformed_answer_ends_in_the_error_of_the_script(name: str) -> None:
    site = SITES[name]
    for number, reply in enumerate(site.malformed):
        try:
            text = text_of(site, Answers(reply, others=site.others))
        except AssertionError as error:
            raise AssertionError(f"{name}: malformed answer {number}: {error}") from None
        check(MARKER not in text, f"{name}: malformed answer {number}: the error holds a part of the answer")


@pytest.mark.parametrize("answer", ["{}", '{"imageDetails": null}', '{"imageDetails": "marker"}', "[]"])
def test_an_image_listing_without_a_list_is_a_failed_check(answer: str) -> None:
    with mock.patch.object(image_digest_check, "run_command", lambda *_args, **_options: CompletedProcess([], 0, answer, "")):
        status = image_digest_check.ecr_status("111111111111.example/repository", "sha256:0", "example", "us-west-2", 5.0)
    check(status == "failed", f"a listing without a list reads as {status}")


@pytest.mark.parametrize(
    "answer", [{}, {"Reservations": MARKER}, {"Reservations": [MARKER]}, {"Reservations": [{"Instances": [MARKER]}]}, {"Reservations": [{}]}]
)
def test_an_instance_listing_without_a_list_is_refused(answer: dict[str, Any]) -> None:
    client: Any = SimpleNamespace(call=lambda *_args: answer)
    with pytest.raises(open_ui.OpenUiError) as caught:
        open_ui.host_instance(client, "example_project", "dev")
    check("malformed" in str(caught.value) and MARKER not in str(caught.value), f"the refusal reads: {caught.value}")


@pytest.mark.parametrize("cause", ["unparsed", "deadline"])
def test_an_unreadable_launch_store_refuses_the_training_start(cause: str) -> None:
    """The store's own failure shows its type only; the deadline refusal of the command keeps its own text."""
    failure = ResponseParserError(MARKER) if cause == "unparsed" else trigger_dag.TriggerError("the deadline passed before the launch store was read")
    model = sorted(trigger_dag.RESEARCH_MODELS)[0]
    with mock.patch.object(trigger_dag, "reservation_of", mock.Mock(side_effect=failure)), pytest.raises(trigger_dag.TriggerError) as caught:
        trigger_dag.require_reservation({"model": model, "features_run": "latest", "run_id": RUN}, time.monotonic() + 5)
    text = str(caught.value)
    check(MARKER not in text and ("ResponseParserError" if cause == "unparsed" else "deadline passed") in text, f"the refusal reads: {text}")


def test_an_unreadable_answer_to_a_code_run_write_is_retried() -> None:
    client = Answers(failure=ResponseParserError(MARKER))
    with pytest.raises(ecs_preflight.InputNotReady) as caught:
        ecs_preflight.S3CodeRuns(client, "example-bucket").bind(RUN, RUN)
    check(MARKER not in str(caught.value) and "not confirmed" in str(caught.value), f"the refusal reads: {caught.value}")


def test_an_unreadable_answer_to_the_state_copy_is_not_reported_as_unwritten() -> None:
    """The copy may exist after an answer that nobody could read, so the stop must not say that nothing was written."""
    with pytest.raises(state_migration.Stopped) as caught:
        migrated(Answers(failure=ResponseParserError(MARKER)))
    text = str(caught.value)
    check(MARKER not in text and "unconfirmed" in text and "nothing was written" not in text, f"the stop reads: {text}")


@pytest.mark.parametrize("name", ["ecs_preflight.bind", "pg_backup_upload.put_once"])
def test_a_missing_data_key_keeps_its_own_refusal(name: str) -> None:
    """A write that cannot name the data key is refused before a request, and is never reported as a failed or unconfirmed one."""
    client = Answers({})
    calls: dict[str, tuple[type[Exception], Callable[[], Any]]] = {
        "ecs_preflight.bind": (ecs_preflight.LaunchRefused, lambda: ecs_preflight.S3CodeRuns(client, "example-bucket").bind(RUN, RUN)),
        "pg_backup_upload.put_once": (
            PG_UPLOAD.Refused,
            lambda: uploaded(client),
        ),
    }
    error, call = calls[name]
    with mock.patch.dict("os.environ", {"DATA_KEY_ARN": ""}), pytest.raises(error, match="DATA_KEY_ARN"):
        call()


def test_a_secret_write_with_an_unreadable_answer_keeps_the_apply_lock() -> None:
    """The write may have landed, so the lock stays and the error names the token and the command that gives it back."""

    class Writer:
        def __init__(self) -> None:
            self.lock = ""

        def put_parameter(self, **arguments: Any) -> dict[str, Any]:
            if arguments["Name"] != secret_store.APPLY_LOCK:
                raise ResponseParserError(MARKER)
            self.lock = arguments["Value"]
            return {}

        def get_parameter(self, **_arguments: Any) -> dict[str, Any]:
            return {"Parameter": {"Value": self.lock}}

        def delete_parameter(self, **_arguments: Any) -> dict[str, Any]:
            raise AssertionError("the lock of an unanswered write was given back")

    writer = Writer()
    with pytest.raises(secret_store.UnansweredWrite) as caught:
        secret_store.SecretStore(writer, project=DEFAULT_PROJECT).put(secret_store.REDIS_PASSWORD, "synthetic")
    text = str(caught.value)
    check(MARKER not in text and f"--token '{writer.lock}'" in text and "ResponseParserError" in text, f"the error reads: {text}")


@pytest.mark.parametrize(
    "call",
    [
        lambda c: guard(c).confirm("token", soon()),
        lambda c: mlflow_reader_setup.read_parameter(c, "example"),
        lambda c: feast_aws.fetch_password(lambda: feast_aws.SsmSecretReader(c), 5.0),
    ],
    ids=["catalog_setup_state.confirm", "mlflow_reader_setup.read_parameter", "feast_aws.fetch_password"],
)
def test_an_answer_without_a_value_is_not_reported_as_another_fault(call: Callable[[Answers], Any]) -> None:
    """The text says that the answer held no text value, not that the parameter is empty or that another holder has the hold."""
    for reply in NO_TEXT:
        with pytest.raises((catalog_setup_state.StateError, mlflow_reader_setup.StepFailed, feast_aws.ReadError), match="text value"):
            call(Answers(reply))


@pytest.mark.parametrize("name", sorted(READERS))
def test_a_wrong_answer_is_refused_as_a_whole(name: str) -> None:
    reader = READERS[name]
    wrong = list(wrong_answers(reader.valid, reader.optional))
    malformed: tuple[Any, ...] = ([], [MARKER], 7, {})
    wrong += [(f"{token} is {value!r}", {**reader.valid, token: value}) for token in reader.tokens for value in malformed]
    if "nextToken" in reader.tokens:
        wrong += [("nextToken is None", {**reader.valid, "nextToken": None}), ("nextToken is empty", {**reader.valid, "nextToken": ""})]
    accepted = []
    for what, answer in wrong:
        try:
            text = text_of(reader, Answers(fresh(answer), others=reader.others))
        except AssertionError as error:
            accepted.append(f"{what}: {error}")
            continue
        except BaseException:  # pytest.fail of a call that ended without an error
            accepted.append(f"{what}: accepted")
            continue
        if MARKER in text:
            accepted.append(f"{what}: the error holds a part of the answer")
        if reader.control and reader.control in text:
            accepted.append(f"{what}: accepted, because the reader went on to {reader.control!r}")
    check(not accepted, f"{name}: {len(accepted)} of {len(wrong)} wrong answers were not refused: {'; '.join(accepted)}")


@pytest.mark.parametrize("name", sorted(READERS))
def test_the_valid_answer_of_each_reader_is_accepted(name: str) -> None:
    """Also without each member that AWS leaves out by contract."""
    reader = READERS[name]
    for answer in (reader.valid, *(without(reader.valid, path.split(".")) for path in reader.optional)):
        try:
            reader.call(Answers(fresh(answer), others=reader.others))
        except reader.error as error:
            check(bool(reader.control) and reader.control in str(error), f"{name}: the valid answer ended in: {error}")
        except reader.ends:
            continue


@pytest.mark.parametrize("name", sorted(WRITES))
def test_a_write_without_a_readable_answer_is_unconfirmed(name: str) -> None:
    """The service may hold the change after a timeout, a server error and an answer that nobody can read."""
    error, call = WRITES[name]
    server_error = error_answer("InternalError", 500)
    unanswered = [Answers(failure=failure) for failure in (ReadTimeoutError(endpoint_url=MARKER), ResponseParserError(MARKER), server_error)]
    for client in (*unanswered, Answers(None), Answers([]), Answers(7)):
        shown = type(client.failure).__name__ if client.failure is not None else repr(client.reply)
        with pytest.raises(error) as caught:
            call(client)
        text = str(caught.value)
        check(MARKER not in text and "nothing was written" not in text and "could not be written" not in text, f"{name}: {shown}: {text}")
        check("unconfirmed" in text or "not confirmed" in text or getattr(caught.value, "unconfirmed", False), f"{name}: {shown}: {text}")


@pytest.mark.parametrize("name", ["data_key_cutover.keep", "state_migration.migrate"])
def test_a_refused_write_and_one_that_was_not_sent_wrote_nothing(name: str) -> None:
    error, call = WRITES[name]
    refused = error_answer("PreconditionFailed", 412)
    for failure in (refused, ConnectTimeoutError(endpoint_url=MARKER)):
        with pytest.raises(error) as caught:
            call(Answers(failure=failure))
        text = str(caught.value)
        check(MARKER not in text and "nothing was written" in text and "unconfirmed" not in text, f"{name}: {type(failure).__name__}: {text}")


@pytest.mark.parametrize("name", sorted(SITES))
def test_an_error_code_of_another_form_is_not_shown(name: str) -> None:
    """Only a code of letters and digits is a code. Any other value could be a part of an answer, so the type of the exception stands for it."""
    site = SITES[name]
    for code in ([MARKER], {MARKER: 1}, f"{MARKER} text", None, 7):
        response: Any = {"Error": {"Code": code}}
        text = text_of(site, Answers(failure=ClientError(response, "Example"), others=site.others))
        check(MARKER not in text, f"{name}: the code {type(code).__name__} is shown: {text}")


# These rows read an answer that the caller already holds, so no client call of theirs can fail.
HELD_ANSWERS = {"image_digest_check.ecr_status", "open_ui.host_instance", "services_apply.registration_problem"}
ABSENT_CODES = ("NoSuchKey", "404", "NoSuchBucketPolicy", "ParameterNotFound", "ResourceNotFoundException", "AccessDenied")


@pytest.mark.parametrize("name", sorted((READERS | SITES).keys() - HELD_ANSWERS))
def test_the_code_of_a_missing_object_in_a_server_error_proves_nothing(name: str) -> None:
    """Such an answer ends as any other server error, never as a missing object, parameter or policy."""
    row = (READERS | SITES)[name]
    token = secret_store.LOCK_TOKEN  # a new one for each write
    plain = text_of(row, Answers(failure=error_answer("InternalError", 500), others=row.others))
    for code in ABSENT_CODES:
        text = text_of(row, Answers(failure=error_answer(code, 500), others=row.others))
        check(token.sub("", text) == token.sub("", plain).replace("InternalError", code), f"{name}: {code} with a server error ended in: {text}")


def test_a_write_client_of_a_conditional_write_sends_one_request() -> None:
    """A repeat could meet the object that a first request without an answer wrote, and its refusal would then read as nothing written."""
    session = SimpleNamespace(client=lambda _service, config: config)
    with mock.patch.object(state_protection.boto3, "Session", lambda **_options: session):
        attempts = state_protection.s3_client(TARGET, once=True).retries["total_max_attempts"]
        reads = state_protection.s3_client(TARGET).retries["max_attempts"]
    with mock.patch.object(state_migration.boto3, "Session", lambda **_options: session):
        writer = state_migration.Bucket(bucket(Answers()).settings, False).writer.retries["total_max_attempts"]
    check((attempts, reads, writer) == (1, 2, 1), f"the attempts are {(attempts, reads, writer)}")


def test_the_cutover_record_is_written_with_the_client_that_sends_one_request() -> None:
    asked: list[bool] = []

    def client(_target: Any, once: bool = False) -> Answers:
        asked.append(once)
        return Answers({})

    with mock.patch.object(data_key_cutover, "s3_client", client), mock.patch.object(data_key_cutover, "cache", lambda *_arguments: None):
        data_key_cutover.keep(ROOT, TARGET, PRE_KEY_RECORD, None)
    check(asked == [True], f"the clients of the write are {asked}")


@pytest.mark.parametrize(
    "call",
    [lambda c: adapter(c).find("key"), started, lambda c: adapter(c).unstopped(FAMILY)[0]],
    ids=["find", "start", "unstopped"],
)
def test_an_empty_page_that_names_a_next_one_is_no_proof_of_an_idle_cluster(call: Callable[[Answers], Any]) -> None:
    """The next page names the running task. A start that took the empty page for the whole list would send a second task."""

    def page(**arguments: Any) -> dict[str, Any]:
        return {"taskArns": [TASK]} if arguments.get("nextToken") == "2" else {"taskArns": [], "nextToken": "2"}

    found = call(Answers({"tasks": [{"taskArn": "another"}]}, others={"list_tasks": page}))
    check(found == TASK, f"the task of the second page reads as {found}")


@pytest.mark.parametrize(
    "name", ["MalformedAnswer", "error_code", "refusal_code", "mapping", "member", "optional_member", "members", "next_token", "body_bytes"]
)
def test_the_two_homes_of_the_readers_hold_the_same_code(name: str) -> None:
    """The Airflow containers mount no ``scripts/infrastructure``, and the collectors import no ``orchestration``, so each side holds its own copy."""
    one, other = (inspect.getsource(getattr(home, name)) for home in (ecs_adapter, aws_answers))
    check(one == other, f"{name} differs between orchestration/ecs_adapter.py and scripts/infrastructure/aws_answers.py")


@pytest.mark.parametrize("home", [ecs_adapter, aws_answers], ids=["orchestration", "scripts"])
def test_only_a_client_error_status_shows_a_refusal(home: ModuleType) -> None:
    malformed: tuple[Any, ...] = (None, [], False, 0, 200, 500, 503, "404", MARKER, 404.0)
    for status in malformed:
        failure = error_answer("NoSuchKey", 404)
        failure.response["ResponseMetadata"]["HTTPStatusCode"] = status
        check(home.refusal_code(failure) == "", f"the status {status!r} reads as a refusal")
    check(home.refusal_code(error_answer("NoSuchKey", 404)) == "NoSuchKey", "a real refusal is read")


@pytest.mark.parametrize("tasks", [[], [{"taskArn": "another", "startedBy": "other"}], [{"startedBy": "other"}]], ids=["none", "another", "unnamed"])
def test_a_listed_task_that_ecs_does_not_describe_is_no_proof_of_absence(tasks: list[dict[str, Any]]) -> None:
    """The launch that reads None sends a second task."""
    failures = [{"arn": TASK, "reason": "MISSING"}]
    with pytest.raises(TaskUnavailable):
        adapter(Answers({"tasks": tasks, "failures": failures}, others={"list_tasks": stopped_only})).lookup("key", FAMILY)


def test_a_stop_that_ends_in_a_server_error_has_not_stopped_the_task() -> None:
    def ended(status: int) -> Answers:
        failure = error_answer("InvalidParameterException", status)
        failure.response["Error"]["Message"] = "The referenced task was not found."
        return Answers(failure=failure)

    adapter(ended(400)).stop(TASK, "example")  # the task has ended before
    with pytest.raises(TaskUnavailable):
        adapter(ended(503)).stop(TASK, "example")


@pytest.mark.parametrize("wrong", [None, 7, {"environment": None}, {"environment": [None]}, {"environment": [{"value": RUN}]}], ids=repr)
def test_one_malformed_override_refuses_the_code_run(wrong: Any) -> None:
    code_run = f"{RUN}-0a1b2c3d"
    valid = {"name": "init", "environment": [{"name": "CODE_RUN_ID", "value": code_run}]}
    task = {"overrides": {"containerOverrides": [{"name": "run"}, valid]}}
    check(layer_report.code_run_of({"code_run": code_run}, task) == code_run, "the valid overrides name the run")
    with pytest.raises(layer_report.ReportError):
        layer_report.code_run_of({"code_run": code_run}, {"overrides": {"containerOverrides": [valid, wrong]}})


JSON_READERS = (
    "catalog_setup_state.read",
    "data_key_cutover.fetch",
    "ecs_lineage.read",
    "ecs_preflight.bronze_request",
    "ecs_preflight.stored_code_run",
    "openmetadata_chain.silver_claim",
    "openmetadata_chain.source_run",
)
ITEM_READER = Reader(
    catalog_restore.RestoreError,
    lambda c: catalog_restore.read_items(restored(c), "example-bucket"),
    None,
    others={
        "list_objects_v2": {
            "IsTruncated": False,
            "Contents": [{"Key": f"{catalog_restore.BACKUP_PREFIXES[0]}catalog_committed_gold_bbbbbbbb.json", "LastModified": STORED}],
        }
    },
)


@pytest.mark.parametrize("name", [*JSON_READERS, "catalog_restore.read_items"])
@pytest.mark.parametrize("body", [b"null", b"[]", b"[" * 50_000 + b"]" * 50_000], ids=["null", "list", "deep"])
def test_a_stored_object_in_another_form_is_refused_and_is_not_missing(name: str, body: bytes) -> None:
    if name == "ecs_lineage.read" and body == b"[]":
        return  # a list is a record that its reader checks
    reader = READERS.get(name, ITEM_READER)
    with pytest.raises((reader.error, *reader.ends, ecs_lineage.LineageRefused)):
        reader.call(Answers({"Body": Stream(body), "ETag": '"1"'}, others=reader.others))


class Pieces:
    """A response body that answers each read with one of its ``pieces`` at most, as a connection can: a read can give fewer bytes than it was asked for.
    ``failure`` is raised after the last piece instead of the end of the body. ``asked`` holds the size of each read, ``closed`` whether it was closed."""

    def __init__(self, *pieces: bytes, failure: Exception | None = None) -> None:
        self.pieces, self.failure = [piece for piece in pieces if piece], failure
        self.asked: list[int | None] = []
        self.closed = False

    def read(self, size: int | None = None) -> bytes:
        self.asked.append(size)
        if not self.pieces and self.failure is not None:
            raise self.failure
        if size is None:
            self.pieces = [b"".join(self.pieces)]
        first = self.pieces.pop(0) if self.pieces else b""
        if size is not None and len(first) > size:
            self.pieces.insert(0, first[size:])
        return first[:size]

    def close(self) -> None:
        self.closed = True


@dataclass(frozen=True)
class Bounded:
    """One reader of a stored object of at most ``limit`` bytes. ``whole`` is an object that it accepts, also with spaces behind it, and ``found`` what it gives
    for the bytes of an accepted object. ``damaged`` is the reason for the same object with other text behind it (empty where the reader hands the bytes on
    to a caller that judges them), ``large`` the one for a longer object and ``unread`` the one for a body that fails while it is read."""

    limit: int
    whole: bytes
    call: Callable[[Answers], Any]
    found: Callable[[bytes], Any]
    damaged: str
    large: str
    unread: str
    refusal: type[Exception]
    failure: type[Exception]
    others: dict[str, Any] | None = None


def as_json(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode()


def carried(client: Answers) -> bytes | None:
    with mock.patch.object(layer_report.acceptance, "LIMIT", 100):
        return layer_report.carry_record(access(client), "silver", RUN)


STORED_RUN = "silver_3f9a1c07"
DATA_FILE = "raw/p/c/datasets/d/x/a.csv"
STORED_FILE = {"key": DATA_FILE, "version_id": "v1", "sha256": "a" * 64, "byte_count": 3}
UNIT = completion_record.build(
    key="a" * 64,
    source_id="S",
    collection="p/c",
    mode="file",
    run_id="run01",
    code_sha256="a" * 64,
    bundle_sha256="a" * 64,
    retrieved_at_utc="2026-11-12T00:00:00Z",
    receipt={**STORED_FILE, "key": "raw/p/c/manifests/x/receipt.json"},
    manifests=[{**STORED_FILE, "key": "raw/p/c/manifests/x/manifest.json"}],
    data_objects=[{**STORED_FILE, "role": "data", "stored_file_name": "a.csv"}],
    other_objects=[],
)
UNIT_KEY = completion_record.record_key("raw/", UNIT["unit_key"], UNIT["payload_sha256"])
PIN = {"schema": 1, "run_id": RUN, "mode": "real", "namespace": "silv\u00e9r", "source_run_id": STORED_RUN, "snapshot_set": {"t": 1}}
CLAIM = {"event": "claim", "job": "silver", "run_id": RUN, "note": "\u00e9", "bound": {"code_digest": "a" * 64, "input_run": STORED_RUN}}
REQUEST = {"tables": ["alpha"], "target": "real", "dry_run": False, "inventory_sha256": "f" * 64, "skipped_tables": []}
BOUNDED = {
    "ecs_lineage.read": Bounded(
        ecs_lineage.EVIDENCE_BYTES,
        as_json({"note": "\u00e9"}),
        lambda c: ecs_lineage.S3Evidence(c, "example-bucket").read("example"),
        lambda _body: {"note": "\u00e9"},
        "is not JSON",
        f"larger than {ecs_lineage.EVIDENCE_BYTES} bytes",
        "ResponseParserError",
        ecs_lineage.LineageRefused,
        ecs_lineage.EvidenceUnavailable,
    ),
    "ecs_preflight.bronze_request": Bounded(
        ecs_preflight.BRONZE_REQUEST_BYTES,
        as_json(REQUEST),
        lambda c: ecs_preflight.bronze_request_reader(c, "example-bucket", {"alpha": "first"})(RUN)["BRONZE_REQUEST_SHA256"],
        lambda body: hashlib.sha256(body).hexdigest(),
        "bronze_request_malformed",
        "bronze_request_too_large",
        "bronze_request_unreadable",
        TaskRefused,
        TaskUnavailable,
    ),
    "ecs_preflight.code_digest": Bounded(
        256,
        b"0" * 64,
        lambda c: ecs_preflight.s3_digest_reader(c, "example-bucket")(RUN),
        lambda _body: "0" * 64,
        "code_digest_malformed",
        "code_digest_too_large",
        "code_digest_unreadable",
        TaskRefused,
        TaskUnavailable,
    ),
    "ecs_preflight.stored_code_run": Bounded(
        256,
        as_json({"code_run": RUN + "-0a1b2c3d"}),
        lambda c: ecs_preflight.S3CodeRuns(c, "example-bucket").stored(RUN),
        lambda _body: RUN + "-0a1b2c3d",
        "is malformed",
        "is malformed: larger than 256 bytes",
        "is unreadable",
        ecs_preflight.LaunchRefused,
        ecs_preflight.InputNotReady,
    ),
    "layer_report.carry_record": Bounded(
        100,
        as_json({"note": "\u00e9"}),
        carried,
        lambda body: body,
        "",
        "is larger than its limit",
        "ResponseParserError",
        layer_report.ReportError,
        layer_report.ReportError,
    ),
    "layer_report.read_object": Bounded(
        100,
        as_json({"note": "\u00e9"}),
        lambda c: layer_report.read_object(access(c), "example", 100, "the example"),
        lambda body: body,
        "",
        "is larger than its limit",
        "ResponseParserError",
        layer_report.ReportError,
        layer_report.ReportError,
    ),
    "openmetadata_chain.silver_claim": Bounded(
        openmetadata_chain.PIN_BYTES,
        as_json(CLAIM),
        lambda c: openmetadata_chain.silver_claim(c, "example-bucket", RUN),
        lambda _body: (STORED_RUN, "a" * 64),
        "is not JSON",
        f"larger than {openmetadata_chain.PIN_BYTES} bytes",
        "ResponseParserError",
        openmetadata_chain.ChainError,
        openmetadata_chain.ChainError,
    ),
    "openmetadata_chain.source_run": Bounded(
        openmetadata_chain.PIN_BYTES,
        as_json(PIN),
        lambda c: openmetadata_chain.source_run(c, "example-bucket", "gold", RUN, "silver_pins.json", "silv\u00e9r"),
        lambda _body: STORED_RUN,
        "is not JSON",
        f"larger than {openmetadata_chain.PIN_BYTES} bytes",
        "ResponseParserError",
        openmetadata_chain.ChainError,
        openmetadata_chain.ChainError,
    ),
    "openmetadata_raw_files.acquisition_index (record)": Bounded(
        openmetadata_raw_files.RECORD_BYTES,
        as_json(UNIT),
        lambda c: openmetadata_raw_files.acquisition_index(c, "example-bucket")[(DATA_FILE, "v1")]["unit_key"],
        lambda _body: UNIT["unit_key"],
        "is not JSON",
        f"larger than {openmetadata_raw_files.RECORD_BYTES} bytes",
        "ResponseParserError",
        openmetadata_raw_files.WriteFailed,
        openmetadata_raw_files.WriteFailed,
        {"list_objects_v2": lambda Prefix, **_arguments: {**PAGE, "Contents": [{"Key": UNIT_KEY}] if UNIT_KEY.startswith(Prefix) else []}},
    ),
}


def judged(reader: Bounded, body: Pieces) -> Any:
    return reader.call(Answers({"Body": body}, others=reader.others))


@pytest.mark.parametrize("name", sorted(BOUNDED))
def test_a_stored_object_that_arrives_in_pieces_is_read_whole(name: str) -> None:
    reader = BOUNDED[name]
    whole, limit = reader.whole, reader.limit
    middle = whole.find("\u00e9".encode()[:1]) + 1  # behind the first byte of a character of two bytes, or 0 in a text without one
    accepted = {
        "one piece": [whole],
        "one byte at a time": [whole[at : at + 1] for at in range(len(whole))],
        "a cut after the valid text": [whole, b" \n"],
        "a cut inside a character": [whole[:middle], whole[middle:]],
        "exactly the limit": [whole, b" " * (limit - len(whole))],
        "exactly the limit with its last byte alone": [whole, b" " * (limit - len(whole) - 1), b" "],
    }
    for label, pieces in accepted.items():
        found = judged(reader, Pieces(*pieces))
        check(found == reader.found(b"".join(pieces)), f"{name}, {label}: {str(found)[:200]}")


@pytest.mark.parametrize("name", sorted(BOUNDED))
def test_the_first_part_of_a_stored_object_is_never_taken_for_the_whole(name: str) -> None:
    """The first read gives an object that the reader would accept. What follows it is other text, too long or never arrives."""
    reader = BOUNDED[name]
    whole, limit = reader.whole, reader.limit
    if not reader.damaged:
        check(judged(reader, Pieces(whole, b"!")) == whole + b"!", f"{name}: the caller gets a part of the object")
    refused = {
        **({"other text behind the valid text": ([whole, b"!"], reader.damaged)} if reader.damaged else {}),
        "one byte over the limit": ([whole, b" " * (limit + 1 - len(whole))], reader.large),
        "one byte over the limit in one piece": ([whole.ljust(limit) + b"!"], reader.large),
        "the limit and then more": ([whole.ljust(limit), b"!", b"!"], reader.large),
    }
    for label, (pieces, reason) in refused.items():
        with pytest.raises(reader.refusal) as error:
            judged(reader, Pieces(*pieces))
        check(reason in str(error.value), f"{name}, {label}: {error.value}")
    for label, pieces in {"after the valid text": [whole], "at the limit": [whole.ljust(limit)]}.items():
        with pytest.raises(reader.failure) as error:
            judged(reader, Pieces(*pieces, failure=ResponseParserError(MARKER)))
        check(reader.unread in str(error.value) and MARKER not in str(error.value), f"{name}, a body that fails {label}: {error.value}")


@pytest.mark.parametrize("home", [ecs_adapter, aws_answers], ids=["orchestration", "scripts"])
def test_a_bounded_read_goes_on_to_the_end_of_the_body_or_to_its_limit(home: ModuleType) -> None:
    """One read can answer fewer bytes than it was asked for: botocore checks the length of an object only when a read finds its end."""

    def read(limit: int | None, body: Any) -> bytes:
        return bytes(home.body_bytes({"Body": body}, limit))

    for pieces in ([b"abc"], [b"a", b"b", b"c"], [b"ab", b"c"], []):
        for limit in (3, 4, 100, None):
            check(read(limit, Pieces(*pieces)) == b"".join(pieces), f"the limit {limit} of {pieces}")
    longer = Pieces(b"ab", b"cdef", b"g")
    check(read(4, longer) == b"abcd" and longer.asked == [4, 2] and longer.pieces == [b"ef", b"g"], f"{longer.asked} {longer.pieces}")
    unlimited = Pieces(b"ab", b"cd")
    check(read(None, unlimited) == b"abcd" and unlimited.asked == [None], f"a read without a limit is one read: {unlimited.asked}")
    dropped = StreamingBody(io.BytesIO(b"{}"), 3)  # the connection ended before the length that the answer named
    with pytest.raises(IncompleteReadError):
        read(100, dropped)
    with pytest.raises(ResponseParserError):
        read(100, Pieces(b"{}", failure=ResponseParserError(MARKER)))
    for wrong in (None, MARKER, [65]):
        later = SimpleNamespace(read=mock.Mock(side_effect=[b"{}", wrong, b""]))
        with pytest.raises(home.MalformedAnswer):
            read(100, later)


def test_the_body_of_an_evidence_object_is_closed_on_every_exit() -> None:
    """The reader leaves a longer object unread, and only a close gives its connection back."""
    reader = BOUNDED["ecs_lineage.read"]
    whole = Pieces(reader.whole)
    check(judged(reader, whole) == {"note": "\u00e9"} and whole.closed, "a whole object")
    for body in (Pieces(reader.whole.ljust(reader.limit), b"!!"), Pieces(reader.whole, failure=ResponseParserError(MARKER))):
        with pytest.raises((reader.refusal, reader.failure)):
            judged(reader, body)
        check(body.closed, f"the body stays open after {body.asked}")
