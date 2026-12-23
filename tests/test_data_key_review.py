"""The writers and tools that the independent review of the one-bucket change found: each names the data key, or refuses.

The stub S3 client here answers as the bucket policy of ``infra/main.tf`` does once the cutover requires the key: a write that does not name SSE-KMS with
the data key is denied and stores nothing. Nothing in this file reaches AWS, Terraform or DVC.
"""

from __future__ import annotations

import io
import json
import sys
import types
from collections.abc import Callable, Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts import data_key
from scripts.infrastructure.state_migration_s3_stand_in import logging_plan_changes
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
KEY = "arn:aws:kms:us-west-2:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
OTHER_KEY = "arn:aws:kms:us-west-2:111111111111:key/1a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
CLI_NAMING = ["--server-side-encryption", "aws:kms", "--ssekms-key-id", KEY, "--bucket-key-enabled"]


@pytest.fixture
def keyed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(data_key.VARIABLE, KEY)


@pytest.fixture
def keyless(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(data_key.VARIABLE, raising=False)


class Bucket:
    """A boto3 S3 client over a dictionary that denies a put without the data key, as the bucket policy does, and honours ``IfNoneMatch`` and ``IfMatch``."""

    def __init__(self) -> None:
        self.objects: dict[str, tuple[str, bytes]] = {}
        self.puts: list[dict[str, Any]] = []

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        if (arguments.get("ServerSideEncryption"), arguments.get("SSEKMSKeyId")) != ("aws:kms", KEY):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "the bucket policy denies a write that names no data key"}}, "PutObject")
        key, held = arguments["Key"], self.objects.get(arguments["Key"])
        if (arguments.get("IfNoneMatch") == "*" and held is not None) or ("IfMatch" in arguments and (held is None or held[0] != arguments["IfMatch"])):
            raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "condition"}}, "PutObject")
        self.puts.append(arguments)
        version = f'"v{len(self.puts)}"'
        body = arguments["Body"]
        self.objects[key] = (version, body if isinstance(body, bytes) else body.encode())
        return {"ETag": version}

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        held = self.objects.get(arguments["Key"])
        if held is None:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "absent"}}, "GetObject")
        return {"ETag": held[0], "Body": io.BytesIO(held[1])}


# --- finding 1: the Airflow launch records and the owner's CLI adapter ---


def launch_store(client: Bucket) -> Any:
    from orchestration.ecs_launch import S3LaunchStore

    class Store(S3LaunchStore):
        def get(self, key: str) -> dict[str, Any] | None:
            return json.loads(client.objects[key][1]) if key in client.objects else None

    return Store(client, "bucket", "launch_records")


CLAIM = {"event": "claim", "run_id": "run1", "job": "silver", "attempt": 1, "at": "2026-12-15T00:00:00Z"}


def test_a_claim_is_created_with_the_data_key(keyed: None) -> None:
    client = Bucket()
    launch_store(client).put_once(CLAIM)
    check(list(client.objects) == ["launch_records/run1/silver/claim.json"], f"the claim is stored: {sorted(client.objects)}")


def test_a_decision_is_replaced_with_the_data_key_and_its_version_condition(keyed: None) -> None:
    client = Bucket()
    client.objects["launch_records/run1/silver/decision.json"] = ('"held"', b"{}")
    replaced = launch_store(client).replace_decision({**CLAIM, "event": "decision", "decision": "close"}, '"held"')
    check(replaced is True, "the replacement is stored")
    check(client.puts[-1]["IfMatch"] == '"held"', f"the replacement keeps its version condition: {client.puts}")


def test_the_family_index_is_written_with_the_data_key(keyed: None) -> None:
    client = Bucket()
    launch_store(client).index_family(CLAIM)
    check(list(client.objects) == ["launch_records/families/silver/run1.json"], f"the index is stored: {sorted(client.objects)}")


def test_a_code_run_binding_is_written_with_the_data_key(keyed: None) -> None:
    from orchestration.ecs_preflight import S3CodeRuns

    client = Bucket()
    S3CodeRuns(client, "bucket").bind("run1", "20261215T120000Z-0a1b2c3d")
    check(list(client.objects) == ["lakehouse/run_stage/run1/inputs/code_run.json"], f"the binding is stored: {sorted(client.objects)}")


def test_the_launch_writers_refuse_by_name_without_the_key(keyless: None) -> None:
    from orchestration.ecs_launch import LaunchRefused
    from orchestration.ecs_preflight import S3CodeRuns

    client = Bucket()
    store = launch_store(client)
    calls = (
        lambda: store.put_once(CLAIM),
        lambda: store.replace_decision({**CLAIM, "event": "decision"}, '"held"'),
        lambda: store.index_family(CLAIM),
        lambda: S3CodeRuns(client, "bucket").bind("run1", "20261215T120000Z-0a1b2c3d"),
    )
    for call in calls:
        with pytest.raises(LaunchRefused, match="DATA_KEY_ARN"):
            call()
    check(client.puts == [], f"a refused write sends nothing: {client.puts}")


def test_the_airflow_containers_mount_the_shared_helper_and_hold_the_key() -> None:
    text = (ROOT / "infra" / "services" / "airflow.tf").read_text(encoding="utf-8")
    check('"scripts/data_key.py"' in text, "the Airflow launch files mount scripts/data_key.py, which the launch store imports")
    check('coalesce(var.data_key_arn, "-")' in text and "DATA_KEY_ARN" in text, "the Airflow launch environment holds DATA_KEY_ARN from the storage output")


class RecordingSession:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, list[str]]] = []

    def call(self, service: str, operation: str, arguments: list[str]) -> dict[str, Any]:
        self.calls.append((service, operation, list(arguments)))
        return {"ETag": '"new"'}


def adapter_options(**arguments: Any) -> list[str]:
    from scripts.infrastructure.host_launch_settle import CliS3Client

    session: Any = RecordingSession()
    CliS3Client(session).put_object(Bucket="bucket", Key="k", Body=b"{}", **arguments)
    return session.calls[0][2]


def test_the_owner_adapter_forwards_the_key() -> None:
    options = adapter_options(IfNoneMatch="*", **data_key.put_arguments({data_key.VARIABLE: KEY}))
    check(options[-5:] == CLI_NAMING, f"the key options are forwarded: {options}")
    check("--if-none-match" in options and options[options.index("--if-none-match") + 1] == "*", f"the create condition is forwarded: {options}")


def test_the_owner_adapter_forwards_the_version_condition() -> None:
    options = adapter_options(IfMatch='"held"', **data_key.put_arguments({data_key.VARIABLE: KEY}))
    check("--if-match" in options and options[options.index("--if-match") + 1] == '"held"', f"the replace condition is forwarded: {options}")


def cli_commands(arguments: list[str], settings: Mapping[str, str]) -> list[list[str]]:
    from scripts.acquisition.s3_store import AwsCli

    commands: list[list[str]] = []

    def runner(command: list[str], **_: Any) -> Any:
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout="{}", stderr="")

    full = {"aws_profile": "p", "aws_region": "us-west-2", "data_bucket_name": "b", "expected_account_id": "1" * 12, **settings}
    AwsCli(full, runner).call("s3api", "put-object", arguments)
    return commands


def test_the_cli_adapter_accepts_a_caller_that_names_exactly_the_key(keyless: None) -> None:
    (command,) = cli_commands(["--key", "k", *CLI_NAMING], {"data_key_arn": KEY})
    check(command.count("--ssekms-key-id") == 1 and command[-5:] == CLI_NAMING, f"the key is named once: {command}")


@pytest.mark.parametrize(
    "named",
    [["--server-side-encryption", "AES256"], ["--server-side-encryption", "aws:kms", "--ssekms-key-id", OTHER_KEY, "--bucket-key-enabled"]],
    ids=["sse-s3", "another-key"],
)
def test_the_cli_adapter_still_refuses_another_encryption(keyless: None, named: list[str]) -> None:
    from scripts.acquisition.s3_store import StorageError

    with pytest.raises(StorageError, match="encryption_named"):
        cli_commands(["--key", "k", *named], {"data_key_arn": KEY})


# --- the catalog setup records, a writer the first inventory missed ---


def catalog_state(client: Bucket) -> Any:
    from scripts.lakehouse.catalog_setup_state import CatalogState, Deadline

    return CatalogState(lambda _service, _left: client, "bucket", deadline=Deadline.after(30))


def test_a_catalog_setup_record_is_created_and_replaced_with_the_data_key(keyed: None) -> None:
    client = Bucket()
    state = catalog_state(client)
    version = state.create("lakehouse/catalog_setup/locks/a.json", {"until": 1})
    check(version is not None, "the record is created")
    check(state.replace("lakehouse/catalog_setup/locks/a.json", {"until": 0}, version) is not None, "the record is replaced at its version")


def test_a_pending_write_mark_is_written_with_the_data_key(keyed: None) -> None:
    from scripts.lakehouse.catalog_setup_state import PendingMark

    client = Bucket()
    PendingMark(catalog_state(client), "bronze").set()
    check(len(client.puts) == 1, f"the mark is stored: {client.puts}")


def test_the_catalog_setup_task_holds_the_key() -> None:
    text = (ROOT / "infra" / "services" / "catalog_setup.tf").read_text(encoding="utf-8")
    check('{ name = "DATA_KEY_ARN", value = coalesce(var.data_key_arn, "-") }' in text, "the catalog setup task carries DATA_KEY_ARN")


# --- finding 3: the Feast registry and the DVC remotes ---


def feast_store(monkeypatch: pytest.MonkeyPatch, client: Bucket) -> Any:
    registry_store = types.ModuleType("feast.infra.registry.registry_store")
    monkeypatch.setattr(registry_store, "RegistryStore", object, raising=False)
    proto = types.ModuleType("feast.protos.feast.core.Registry_pb2")

    class Registry:
        def __init__(self) -> None:
            self.version_id = ""
            self.last_updated = SimpleNamespace(FromDatetime=lambda _moment: None)

        def SerializeToString(self) -> bytes:
            return b"registry"

    monkeypatch.setattr(proto, "Registry", Registry, raising=False)
    for name in ("feast", "feast.infra", "feast.infra.registry", "feast.protos", "feast.protos.feast", "feast.protos.feast.core"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, registry_store.__name__, registry_store)
    monkeypatch.setitem(sys.modules, proto.__name__, proto)
    monkeypatch.delitem(sys.modules, "scripts.features.feast_registry_store", raising=False)
    import boto3

    monkeypatch.setattr(boto3, "client", lambda *_a, **_k: client)
    from scripts.features.feast_registry_store import S3ObjectRegistryStore

    store = S3ObjectRegistryStore(SimpleNamespace(path="s3://bucket/lakehouse/feast/registry.pb", s3_additional_kwargs=None), Path("."))
    return store, Registry


def test_the_feast_registry_is_written_with_the_data_key(keyed: None, monkeypatch: pytest.MonkeyPatch) -> None:
    client = Bucket()
    store, registry = feast_store(monkeypatch, client)
    store.update_registry_proto(registry())
    check(list(client.objects) == ["lakehouse/feast/registry.pb"], f"the registry is stored: {sorted(client.objects)}")


def test_the_feast_registry_write_refuses_without_the_key(keyless: None, monkeypatch: pytest.MonkeyPatch) -> None:
    client = Bucket()
    store, registry = feast_store(monkeypatch, client)
    with pytest.raises(data_key.DataKeyError):
        store.update_registry_proto(registry())
    check(client.puts == [], "a refused registry write sends nothing")


def recording_dvc(calls: list[list[str]]) -> Callable[[list[str], object, object], str]:
    """A stand-in for ``run_dvc`` that records the arguments of each command and returns no output."""

    def run(arguments: list[str], _project: object, _deadline: object) -> str:
        calls.append(list(arguments))
        return ""

    return run


def dvc_calls(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, remote: str) -> list[list[str]]:
    from scripts.training import dvc_baseline

    calls: list[list[str]] = []
    monkeypatch.setattr(dvc_baseline, "run_dvc", recording_dvc(calls))
    dvc_baseline.configure_remote(tmp_path, remote)
    return calls


def test_an_s3_dvc_remote_names_the_data_key(keyed: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """dvc-s3 3.3.0 passes ``sse`` and ``sse_kms_key_id`` of a remote as the encryption of its uploads (``dvc_s3/__init__.py:189-195``)."""
    calls = dvc_calls(monkeypatch, tmp_path, "s3://bucket/dvc/")
    check(
        calls
        == [
            ["remote", "add", "--local", "--force", "--default", "store", "s3://bucket/dvc/"],
            ["remote", "modify", "--local", "store", "sse", "aws:kms"],
            ["remote", "modify", "--local", "store", "sse_kms_key_id", KEY],
        ],
        f"the S3 remote is configured with the key: {calls}",
    )


def test_an_s3_dvc_remote_without_the_key_is_refused_before_dvc_runs(keyless: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    from scripts.training import dvc_baseline

    calls: list[list[str]] = []
    monkeypatch.setattr(dvc_baseline, "run_dvc", recording_dvc(calls))
    with pytest.raises(dvc_baseline.BaselineError, match="DATA_KEY_ARN"):
        dvc_baseline.configure_remote(tmp_path, "s3://bucket/dvc/")
    check(calls == [], f"no DVC command runs: {calls}")


def test_a_folder_dvc_remote_needs_no_key(keyless: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls = dvc_calls(monkeypatch, tmp_path, str(tmp_path / "remote"))
    check(calls == [["remote", "add", "--local", "--force", "--default", "store", str(tmp_path / "remote")]], f"a folder remote is added as it is: {calls}")


def test_the_owner_dvc_configuration_names_the_data_key() -> None:
    from scripts.infrastructure.render_project_config import dvc_local_config

    text = dvc_local_config({"data_bucket_name": "example-bucket", "aws_region": "us-west-2"}, KEY)
    check("    sse = aws:kms\n" in text and f"    sse_kms_key_id = {KEY}\n" in text, f"the owner's remote names the key: {text}")


# --- finding 4: a keyed backend is never initialized again without its key ---


def backend_case(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, cached: str | None, given: str, written: str | None) -> tuple[Any, list[list[str]]]:
    """A Terraform stand-in over one stack folder whose cached backend names ``cached``; its init leaves a cache that names ``written``."""
    from scripts.infrastructure import state_migration as migration

    for name in ("TF_CLI_ARGS", "TF_CLI_ARGS_init", "TF_DATA_DIR", "TF_WORKSPACE"):
        monkeypatch.delenv(name, raising=False)
    settings = migration.Settings(
        stack="alerts", profile="p", region="us-west-2", bucket="b", account="1" * 12, project_user="user", root=tmp_path, data_key_arn=given
    )
    marker = settings.folder / ".terraform" / "terraform.tfstate"
    marker.parent.mkdir(parents=True)

    def cache(key: str | None) -> None:
        marker.write_text(json.dumps({"version": 3, "backend": {"type": "s3", "config": {"encrypt": True, "kms_key_id": key}}}), encoding="utf-8")

    cache(cached)
    calls: list[list[str]] = []

    def run(_program: str, arguments: list[str], **_: Any) -> Any:
        calls.append(list(arguments))
        cache(written)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(migration, "run_command", run)
    return migration.Terraform(settings), calls


@pytest.mark.parametrize("given", ["", OTHER_KEY], ids=["no-key", "another-key"])
def test_a_keyed_backend_is_refused_before_the_init(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, given: str) -> None:
    from scripts.infrastructure.state_migration import Stopped

    terraform, calls = backend_case(monkeypatch, tmp_path, cached=KEY, given=given, written=given or None)
    with pytest.raises(Stopped, match="DATA_KEY_ARN"):
        terraform.init(remote=True, path_style=False)
    check(calls == [], f"Terraform is not run on a keyed backend without its key: {calls}")


def test_an_init_that_leaves_another_configuration_is_not_accepted(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    terraform, calls = backend_case(monkeypatch, tmp_path, cached=None, given=KEY, written=None)
    check(terraform.init(remote=True, path_style=False) is False, "an init whose cached backend does not name the key is a failed init")
    check(len(calls) == 1, "the init ran once")


@pytest.mark.parametrize(("cached", "given"), [(None, ""), (None, KEY), (KEY, KEY)], ids=["before-the-key", "keying", "same-key"])
def test_an_init_that_leaves_the_expected_configuration_is_accepted(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cached: str | None, given: str) -> None:
    terraform, calls = backend_case(monkeypatch, tmp_path, cached=cached, given=given, written=given or None)
    check(terraform.init(remote=True, path_style=False) is True and len(calls) == 1, "the init is accepted")


# --- finding 5: the services render needs the key once the key exists ---


def services_render(monkeypatch: pytest.MonkeyPatch, *, output: str | None, pre_key: bool) -> dict[str, Any]:
    from scripts.infrastructure import render_platform_config as render
    from scripts.infrastructure.render_project_config import ConfigurationError

    platform = {name: {"value": {"a": "b"} if name in ("log_group_names", "ecr_repository_urls") else "x"} for name in render.SERVICES_PLATFORM_KEYS}
    monkeypatch.setattr(render, "platform_outputs", lambda _storage: platform)
    monkeypatch.setattr(render, "platform_values", lambda _storage: {})
    monkeypatch.setattr(render, "services_environment_values", lambda _storage: {})

    def read(_storage: Any, _directory: Path) -> str:
        if output is None:
            raise ConfigurationError("the output cannot be read")
        return output

    def before(_storage: Any, _directory: Path) -> None:
        if not pre_key:
            raise ConfigurationError("the state does not show a storage stack without a key")

    monkeypatch.setattr(render, "storage_data_key_arn", read)
    monkeypatch.setattr(render, "storage_before_data_key", before, raising=False)
    return render.services_values({"data_bucket_name": "b"})


def test_the_services_render_takes_a_valid_output(monkeypatch: pytest.MonkeyPatch) -> None:
    check(services_render(monkeypatch, output=KEY, pre_key=False).get("data_key_arn") == KEY, "the key is rendered")


def test_the_services_render_is_refused_when_the_output_cannot_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.infrastructure.render_project_config import ConfigurationError

    with pytest.raises(ConfigurationError):
        services_render(monkeypatch, output=None, pre_key=False)


def test_the_services_render_is_keyless_only_before_the_key(monkeypatch: pytest.MonkeyPatch) -> None:
    check("data_key_arn" not in services_render(monkeypatch, output=None, pre_key=True), "a verified pre-key state renders without the key")


# --- finding 2: the access logging guard and read-back for logging into the project bucket ---


BUCKET_NAME = "example-project-data"
READER = "role/example_admin"


def plan_shape(changes: Mapping[str, list[str]]) -> tuple[str, int, str]:
    """The guard's shape of a saved plan made with the write denies off, whose logging resources hold the approved before and after."""
    from scripts.infrastructure import access_logging

    document = {
        "complete": True,
        "variables": {"data_key_writes_required": {"value": False}},
        "resource_changes": logging_plan_changes(BUCKET_NAME, READER, changes, "1" * 12),
        "output_changes": {},
    }
    target: Any = SimpleNamespace(bucket=BUCKET_NAME, account="1" * 12, region="us-west-2")
    return access_logging.plan_shape(document, target, READER)


LOGGING = "aws_s3_bucket_logging.data[0]"
POLICY = "aws_s3_bucket_policy.tls"
LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
MOVE = {LOGGING: ["update"], POLICY: ["update"], LIFECYCLE: ["update"]}


@pytest.mark.parametrize("changes", [MOVE, {**MOVE, LOGGING: ["create"]}], ids=["move", "fresh"])
def test_the_guard_accepts_the_reviewed_in_place_apply(changes: dict[str, list[str]]) -> None:
    from scripts.infrastructure import access_logging

    shape, made, problems = plan_shape(changes)
    check(shape == access_logging.TURNS_ON and made == 0, f"the plan turns the logging on in place: {shape}, {made}, {problems}")


def test_the_guard_knows_a_retry_and_a_plan_with_nothing_left() -> None:
    from scripts.infrastructure import access_logging

    check(plan_shape({**MOVE, LOGGING: ["no-op"]})[0] == access_logging.PART_MADE, "a partial apply leaves the rest")
    check(plan_shape(dict.fromkeys(MOVE, ["no-op"]))[0] == access_logging.ALL_MADE, "nothing left to change")


@pytest.mark.parametrize(
    "address",
    ["aws_s3_bucket.logs[0]", "aws_s3_bucket_policy.logs[0]", "aws_s3_bucket_lifecycle_configuration.logs[0]", "aws_s3_bucket_public_access_block.logs[0]"],
)
def test_the_guard_refuses_a_planned_destroy_of_the_old_logging_bucket(address: str) -> None:
    from scripts.infrastructure import access_logging

    shape, _, problems = plan_shape({**MOVE, address: ["delete"]})
    check(shape == access_logging.ANYTHING_ELSE and "state rm" in problems, f"the refusal names the state detach that comes first: {shape}, {problems}")


@pytest.mark.parametrize(
    "changes",
    [{**MOVE, "aws_s3_bucket.data": ["update"]}, {**MOVE, POLICY: ["delete", "create"]}, {**MOVE, "aws_kms_key.data": ["update"]}],
    ids=["the-data-bucket", "a-replaced-policy", "a-changed-key"],
)
def test_the_guard_refuses_any_other_change(changes: dict[str, list[str]]) -> None:
    from scripts.infrastructure import access_logging

    check(plan_shape(changes)[0] == access_logging.ANYTHING_ELSE, "another change is not the reviewed plan")


def live_policy() -> dict[str, Any]:
    logs = [f"arn:aws:s3:::{BUCKET_NAME}/data_bucket_logs/*"]
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": f"arn:aws:s3:::{BUCKET_NAME}/*"},
            {
                "Sid": "DenyLogPrefixWritesExceptLogDelivery",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:PutObject"],
                "Resource": logs,
                "Condition": {"StringNotEquals": {"aws:PrincipalServiceName": "logging.s3.amazonaws.com"}},
            },
            {
                "Sid": "AllowLogDeliveryFromTheProjectBucket",
                "Effect": "Allow",
                "Principal": {"Service": "logging.s3.amazonaws.com"},
                "Action": "s3:PutObject",
                "Resource": logs[0],
                "Condition": {"ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{BUCKET_NAME}"}, "StringEquals": {"aws:SourceAccount": "1" * 12}},
            },
            {
                "Sid": "DenyLogReadsToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging"],
                "Resource": logs,
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [f"arn:aws:iam::{'1' * 12}:{READER}"]}},
            },
        ],
    }


def read_back(monkeypatch: pytest.MonkeyPatch, *, target: str, policy: dict[str, Any]) -> None:
    from scripts.infrastructure import access_logging

    client = SimpleNamespace(
        get_bucket_logging=lambda Bucket: {"LoggingEnabled": {"TargetBucket": target, "TargetPrefix": "data_bucket_logs/"}},
        get_bucket_policy=lambda Bucket: {"Policy": json.dumps(policy)} if Bucket == BUCKET_NAME else {"Policy": "{}"},
    )
    monkeypatch.setattr(access_logging, "s3_client", lambda _target: client)
    deployment: Any = SimpleNamespace(bucket=BUCKET_NAME, account="1" * 12)
    access_logging.read_back(deployment, READER)


def test_the_read_back_accepts_logging_into_the_project_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    read_back(monkeypatch, target=BUCKET_NAME, policy=live_policy())


def test_the_read_back_refuses_the_old_logging_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.infrastructure.state_protection import Refused

    with pytest.raises(Refused, match="does not deliver"):
        read_back(monkeypatch, target=f"{BUCKET_NAME}-logs", policy=live_policy())


@pytest.mark.parametrize("missing", ["DenyLogPrefixWritesExceptLogDelivery", "AllowLogDeliveryFromTheProjectBucket", "DenyLogReadsToEveryoneElse"])
def test_the_read_back_refuses_a_policy_without_a_log_statement(monkeypatch: pytest.MonkeyPatch, missing: str) -> None:
    from scripts.infrastructure.state_protection import Refused

    policy = live_policy()
    policy["Statement"] = [statement for statement in policy["Statement"] if statement["Sid"] != missing]
    with pytest.raises(Refused, match=missing):
        read_back(monkeypatch, target=BUCKET_NAME, policy=policy)


def test_the_read_back_refuses_a_read_deny_that_leaves_version_tags_open(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.infrastructure.state_protection import Refused

    policy = live_policy()
    policy["Statement"][-1]["Action"].remove("s3:GetObjectVersionTagging")
    with pytest.raises(Refused, match="DenyLogReadsToEveryoneElse"):
        read_back(monkeypatch, target=BUCKET_NAME, policy=policy)


def test_the_guide_detaches_the_old_logging_resources_before_the_first_storage_plan_and_brings_the_bucket_to_this_code_before_the_prefix_sheet() -> None:
    text = (ROOT / "docs" / "terraform_state_migration.md").read_text(encoding="utf-8")
    order = text[text.index("## Owner order") :]
    places = [
        order.find(step)
        for step in (
            "state rm 'aws_s3_bucket.logs[0]'",
            "--before-data-key plan -out",
            "--before-data-key apply",
            "owner/state_prefix_apply.sh",
            "--data-key-cutover plan",
        )
    ]
    check(places == sorted(places) and places[0] >= 0, f"the state detach, the plan and apply of this code, the prefix sheet, then the key plan: {places}")
