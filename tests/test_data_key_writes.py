"""Every writer of the project bucket names the data key.

The bucket default stays SSE-S3, so a write that names nothing is stored SSE-S3 and the bucket policy denies it. Each way a writer sends the key has one
helper in ``scripts/data_key.py``; these cases hold the helper to the property names of the installed library, each writer to the helper (a fake client
records what it is sent) and each writer to the refusal when it holds no key. A writer that keeps its own copy of the helper (a file that imports nothing
from the repository) is held equal to it.
"""

from __future__ import annotations

import contextlib
import gzip
import importlib
import importlib.util
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from scripts import data_key
from scripts.infrastructure import secret_store
from scripts.lakehouse import principal_credentials
from tests.support import check

ROOT = Path(__file__).resolve().parents[1]
KEY = "arn:aws:kms:us-west-2:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
ENVIRONMENT = {data_key.VARIABLE: KEY}
NAMING = {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": KEY, "BucketKeyEnabled": True}


@pytest.fixture
def keyed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(data_key.VARIABLE, KEY)


@pytest.fixture
def keyless(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(data_key.VARIABLE, raising=False)


class Recorder:
    """The boto3 S3 client surface the writers use: it records each call and answers with an empty reply."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        self.calls.append(("put_object", arguments))
        return {}

    def upload_file(self, filename: str, bucket: str, key: str, **arguments: Any) -> None:
        self.calls.append(("upload_file", {"Filename": filename, "Bucket": bucket, "Key": key, **arguments}))


# --- the helper ---


@pytest.mark.parametrize(
    "value", ["", "-", "alias/data", "arn:aws:kms:us-west-2:111111111111:alias/example_data_dev", "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", KEY + "x"]
)
def test_a_value_that_is_no_key_arn_is_refused(value: str) -> None:
    for helper in (
        data_key.data_key,
        data_key.put_arguments,
        data_key.upload_extra_args,
        data_key.cli_arguments,
        data_key.mlflow_upload_extra_args,
        data_key.fsspec_properties,
        data_key.parameter_arguments,
    ):
        with pytest.raises(data_key.DataKeyError):
            helper({data_key.VARIABLE: value})
    with pytest.raises(data_key.DataKeyError):
        data_key.put_arguments({})


def test_each_helper_names_exactly_the_key() -> None:
    check(data_key.put_arguments(ENVIRONMENT) == NAMING, f"boto3 put arguments: {data_key.put_arguments(ENVIRONMENT)}")
    check(data_key.upload_extra_args(ENVIRONMENT) == {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": KEY}, "upload_file ExtraArgs")
    check(
        data_key.cli_arguments(ENVIRONMENT) == ["--server-side-encryption", "aws:kms", "--ssekms-key-id", KEY, "--bucket-key-enabled"],
        f"the CLI options: {data_key.cli_arguments(ENVIRONMENT)}",
    )
    check(data_key.parameter_arguments(ENVIRONMENT) == {"KeyId": KEY}, "the put_parameter arguments")
    check(json.loads(data_key.mlflow_upload_extra_args(ENVIRONMENT)) == {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": KEY}, "the MLflow extra arguments")
    check(
        data_key.fsspec_properties(ENVIRONMENT)
        == {"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO", "s3.server-side-encryption": "aws:kms", "s3.sse-kms-key-id": KEY},
        "the pyiceberg fsspec properties",
    )


def test_the_environment_is_the_default_source(keyed: None) -> None:
    check(data_key.put_arguments() == NAMING, "the helper reads DATA_KEY_ARN of the process when no environment is given")


# --- the library evidence: the property names each helper sends exist in the installed library ---


def botocore_members(operation: str) -> set[str]:
    import botocore

    path = Path(botocore.__file__).parent / "data" / "s3" / "2006-03-01" / "service-2.json.gz"
    model = json.loads(gzip.decompress(path.read_bytes()))
    return set(model["shapes"][f"{operation}Request"]["members"])


@pytest.mark.parametrize("operation", ["PutObject", "CreateMultipartUpload", "CopyObject"])
def test_botocore_takes_the_put_arguments_on_every_write_operation(operation: str) -> None:
    check(set(NAMING) <= botocore_members(operation), f"botocore {operation} lacks one of {sorted(NAMING)}")


def test_botocore_takes_the_key_of_a_parameter() -> None:
    import botocore

    path = Path(botocore.__file__).parent / "data" / "ssm" / "2014-11-06" / "service-2.json.gz"
    model = json.loads(gzip.decompress(path.read_bytes()))
    check("KeyId" in model["shapes"]["PutParameterRequest"]["members"], "botocore PutParameter takes KeyId")


def test_the_transfer_manager_takes_the_key_and_not_the_bucket_key_argument() -> None:
    from boto3.s3.transfer import S3Transfer

    allowed = set(S3Transfer.ALLOWED_UPLOAD_ARGS)
    check({"ServerSideEncryption", "SSEKMSKeyId"} <= allowed, "upload_file takes ServerSideEncryption and SSEKMSKeyId")
    check("BucketKeyEnabled" not in allowed, "upload_file takes no BucketKeyEnabled, so upload_extra_args names none")


# --- the writers, each held to the helper ---


def only_call(client: Recorder, name: str) -> dict[str, Any]:
    named = [arguments for operation, arguments in client.calls if operation == name]
    check(len(named) == 1, f"expected one {name} call, got {client.calls}")
    return named[0]


def names_the_key(arguments: Mapping[str, Any]) -> bool:
    return all(arguments.get(name) == value for name, value in NAMING.items())


def test_the_lakehouse_writers_name_the_key(keyed: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.lakehouse import bronze_run, gold_publish, layer_run

    client = Recorder()
    check(bronze_run.put_once(client, "bucket", "k", b"x"), "bronze put_once creates")
    check(names_the_key(only_call(client, "put_object")), "bronze_run.put_once names the key")
    client = Recorder()
    check(layer_run.put_once(client, "bucket", "k", b"x", "n"), "layer put_once creates")
    check(names_the_key(only_call(client, "put_object")), "layer_run.put_once names the key")
    client = Recorder()
    store = gold_publish.S3Store(client, "bucket", "lakehouse/backup/")
    store.put("a", b"x")
    check(names_the_key(only_call(client, "put_object")), "gold_publish.S3Store.put names the key")
    client = Recorder()
    gold_publish.S3Store(client, "bucket", "lakehouse/backup/").put_new("a", b"x")
    check(names_the_key(only_call(client, "put_object")), "gold_publish.S3Store.put_new names the key")
    # An upload names the key through the transfer manager's own arguments.
    client = Recorder()
    folder = tmp_path / "run"
    folder.mkdir()
    (folder / "layer_run.json").write_text("{}", encoding="utf-8")
    job: Any = type("Job", (), {"folder": folder, "layer": "silver", "run": "r1"})()
    monkeypatch.setattr(layer_run, "accepted_publish", lambda _job: None)
    monkeypatch.setattr(layer_run, "check_stored_committed_snapshot", lambda *_: None)
    monkeypatch.setattr(layer_run, "uploadable", lambda _job: [folder / "layer_run.json"])
    layer_run.upload(job, "bucket", client)
    upload = only_call(client, "upload_file")
    check(upload["ExtraArgs"] == data_key.upload_extra_args(), f"layer_run.upload names the key: {upload}")


def test_the_serving_feature_and_training_writers_name_the_key(keyed: None) -> None:
    from scripts.features import feast_sets
    from scripts.serving import manifests
    from scripts.training import promote_receipt

    client = Recorder()
    manifests.S3ManifestStore(client, "bucket", "serving/deployments").put_history("HAI_1", "d1", b"{}")
    check(names_the_key(only_call(client, "put_object")), "the serving history record names the key")
    client = Recorder()
    manifests.S3ManifestStore(client, "bucket", "serving/deployments").replace_active("HAI_1", b"{}", None)
    check(names_the_key(only_call(client, "put_object")), "the serving active record names the key")
    client = Recorder()
    manifests.S3ManifestStore(client, "bucket", "serving/deployments").bind_canary("HAI_1", "r1", "v1", b"{}")
    check(names_the_key(only_call(client, "put_object")), "the serving canary record names the key")
    client = Recorder()
    check(promote_receipt.put_once(client, "bucket", "k", b"{}"), "the promotion receipt is created")
    check(names_the_key(only_call(client, "put_object")), "the promotion receipt names the key")
    client = Recorder()
    feast_sets.S3HoldStore(client, "bucket").write_new("set", "r1", {"a": 1})
    check(names_the_key(only_call(client, "put_object")), "the feature set hold record names the key")


def test_the_monitoring_writers_name_the_key(keyed: None) -> None:
    from monitoring import aws_run, prometheus_history

    client = Recorder()
    aws_run.create_object(client, "bucket", "k", b"{}", "application/json")
    check(names_the_key(only_call(client, "put_object")), "the drift record names the key")
    client = Recorder()
    check(prometheus_history.put_new(client, "bucket", "k", b"x", 1, {}), "the Prometheus block is created")
    check(names_the_key(only_call(client, "put_object")), "the Prometheus block names the key")


def test_a_writer_without_the_key_refuses_to_write(keyless: None) -> None:
    from monitoring import aws_run, prometheus_history
    from scripts.lakehouse import bronze_run, layer_run
    from scripts.training import promote_receipt

    client = Recorder()
    with pytest.raises(data_key.DataKeyError):
        bronze_run.put_once(client, "bucket", "k", b"x")
    with pytest.raises(data_key.DataKeyError):
        layer_run.put_once(client, "bucket", "k", b"x", "n")
    with pytest.raises(data_key.DataKeyError):
        promote_receipt.put_once(client, "bucket", "k", b"{}")
    with pytest.raises(data_key.DataKeyError):
        aws_run.create_object(client, "bucket", "k", b"{}", "application/json")
    with pytest.raises(prometheus_history.HistoryError):
        prometheus_history.put_new(client, "bucket", "k", b"x", 1, {})
    check(client.calls == [], f"a refused write sends nothing: {client.calls}")


def load_standalone(path: Path) -> Any:
    specification = importlib.util.spec_from_file_location(path.stem, path)
    if specification is None or specification.loader is None:
        raise RuntimeError(f"{path} cannot be loaded")
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_the_standalone_copies_equal_the_helper(monkeypatch: pytest.MonkeyPatch) -> None:
    from monitoring import prometheus_history

    uploader = load_standalone(ROOT / "infra" / "services" / "scripts" / "pg_backup_upload.py")
    for value in (KEY, "", "-", "arn:aws:kms:us-west-2:111111111111:alias/x"):
        monkeypatch.setenv(data_key.VARIABLE, value)
        expected = data_key.put_arguments({data_key.VARIABLE: value}) if data_key.KEY_ARN.fullmatch(value) else None
        for module, refusal in ((uploader, uploader.Refused), (prometheus_history, prometheus_history.HistoryError)):
            if expected is None:
                with pytest.raises(refusal):
                    module.key_arguments()
            else:
                check(module.key_arguments() == expected, f"{module.__name__} names what the helper names")
    check(
        uploader.DATA_KEY.pattern == data_key.KEY_ARN.pattern and prometheus_history.DATA_KEY.pattern == data_key.KEY_ARN.pattern,
        "the three key patterns are equal",
    )


def test_the_postgres_uploader_names_the_key(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    uploader = load_standalone(ROOT / "infra" / "services" / "scripts" / "pg_backup_upload.py")
    monkeypatch.setenv(data_key.VARIABLE, KEY)
    client = Recorder()
    dump = tmp_path / "dump"
    dump.write_bytes(b"PGDMP")
    uploader.put_once(client, "bucket", "k", dump, "0" * 64)
    check(names_the_key(only_call(client, "put_object")), "the PostgreSQL uploader names the key")


# --- the AWS CLI adapter and the task role ---


class Runner:
    def __init__(self) -> None:
        self.commands: list[list[str]] = []

    def __call__(self, command: list[str], **_: Any) -> Any:
        self.commands.append(command)
        return type("Result", (), {"returncode": 0, "stdout": "{}", "stderr": ""})()


SETTINGS = {
    "aws_profile": "example_project_dev",
    "aws_region": "us-west-2",
    "data_bucket_name": "example-bucket",
    "expected_account_id": "111111111111",
    "data_key_arn": KEY,
}


def test_the_cli_adapter_names_the_key_on_every_write_operation(keyless: None) -> None:
    from scripts.acquisition.s3_store import AwsCli

    runner = Runner()
    client = AwsCli(dict(SETTINGS), runner)
    client.call("s3api", "put-object", ["--key", "k", "--body", "f", "--if-none-match", "*"])
    client.call("s3api", "head-object", ["--key", "k"])
    put, head = runner.commands
    check(put[-5:] == data_key.cli_arguments(ENVIRONMENT), f"a put-object names the key: {put[-8:]}")
    check("--ssekms-key-id" not in head, "a read operation names nothing")


def test_the_cli_adapter_refuses_a_write_without_a_key_or_with_its_own_encryption(keyless: None, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition.s3_store import AwsCli, StorageError

    runner = Runner()
    without = {name: value for name, value in SETTINGS.items() if name != "data_key_arn"}
    with pytest.raises(StorageError) as refusal:
        AwsCli(without, runner).call("s3api", "put-object", ["--key", "k"])
    check(refusal.value.code == "data_key_unset", f"no key: {refusal.value.code}")
    with pytest.raises(StorageError) as named:
        AwsCli(dict(SETTINGS), runner).call("s3api", "put-object", ["--key", "k", "--server-side-encryption", "AES256"])
    check(named.value.code == "encryption_named", f"a caller's own encryption: {named.value.code}")
    check(runner.commands == [], "a refused write runs no command")
    monkeypatch.setenv(data_key.VARIABLE, KEY)
    AwsCli(without, runner).call("s3api", "put-object", ["--key", "k"])
    check(data_key.cli_arguments(ENVIRONMENT) == runner.commands[0][-5:], "the process environment is the fallback of a client without a setting")


def task_storage(client: Recorder, key: str | None = KEY) -> Any:
    from scripts.acquisition.task_role import TaskStorage

    configuration = {name: SETTINGS[name] for name in ("data_bucket_name", "expected_account_id", "aws_region")}
    return TaskStorage(client, configuration if key is None else {**configuration, "data_key_arn": key})


def put_request(tmp_path: Path, *extra: str) -> list[str]:
    body = tmp_path / "body"
    body.write_bytes(b"x")
    return [
        "--key",
        "raw/x",
        "--body",
        str(body),
        "--if-none-match",
        "*",
        "--checksum-sha256",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "--metadata",
        "{}",
        *extra,
    ]


def test_the_task_role_puts_with_exactly_the_data_key(tmp_path: Path) -> None:
    client = Recorder()
    storage = task_storage(client)
    storage.call("s3api", "put-object", put_request(tmp_path))
    check(names_the_key(only_call(client, "put_object")), "the task storage names the key it holds")
    client = Recorder()
    task_storage(client).call("s3api", "put-object", put_request(tmp_path, "--server-side-encryption", "aws:kms", "--ssekms-key-id", KEY))
    check(names_the_key(only_call(client, "put_object")), "a caller that names exactly the key is accepted")


def test_the_task_role_refuses_another_encryption_another_key_and_no_key(tmp_path: Path) -> None:
    from scripts.acquisition.task_role import StorageError

    other = KEY[:-1] + "e"
    for extra, code in (
        (("--server-side-encryption", "AES256"), "encryption_named"),
        (("--ssekms-key-id", other), "encryption_named"),
    ):
        client = Recorder()
        with pytest.raises(StorageError) as refusal:
            task_storage(client).call("s3api", "put-object", put_request(tmp_path, *extra))
        check(refusal.value.code == code and client.calls == [], f"{extra}: {refusal.value.code}")
    client = Recorder()
    with pytest.raises(StorageError) as unset:
        task_storage(client, None).call("s3api", "put-object", put_request(tmp_path))
    check(unset.value.code == "data_key_unset" and client.calls == [], f"a task without the key: {unset.value.code}")


# --- the shell writers ---


def test_the_shell_writers_name_the_key() -> None:
    stage = (ROOT / ".github" / "scripts" / "stage_code.sh").read_text(encoding="utf-8")
    check(
        "--server-side-encryption aws:kms" in stage and '--ssekms-key-id "$DATA_KEY_ARN"' in stage and "--bucket-key-enabled" in stage,
        "stage_code.sh names the key",
    )
    check('refuse "Set DATA_KEY_ARN' in stage, "stage_code.sh refuses to write without the key")
    check("DATA_KEY_ARN" in (ROOT / ".github" / "workflows" / "stage_code.yml").read_text(encoding="utf-8"), "the workflow passes the key to the script")
    checkout = (ROOT / "scripts" / "infrastructure" / "owner" / "code_checkout.sh").read_text(encoding="utf-8")
    check(checkout.count('--sse aws:kms --sse-kms-key-id "$DATA_KEY_ARN"') == 2, "code_checkout.sh names the key on both copies")


# --- Spark and Iceberg: the catalog names the key ---


class RecordingBuilder:
    """The chain of ``SparkSession.builder`` that ``spark_session`` calls: it records each setting and answers with a session that holds the same settings."""

    def __init__(self) -> None:
        self.settings: dict[str, str] = {}

    def __getattr__(self, name: str) -> Any:
        if name in ("appName", "master"):
            return lambda *_: self
        raise AttributeError(name)

    def config(self, name: str, value: Any) -> RecordingBuilder:
        self.settings[name] = str(value)
        return self

    def getOrCreate(self) -> Any:
        settings = self.settings
        return type("Session", (), {"conf": type("Conf", (), {"set": staticmethod(lambda name, value: settings.__setitem__(name, str(value)))})()})()


def spark_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, warehouse: bool) -> dict[str, str]:
    import sys
    import types

    from scripts.lakehouse import session

    builder = RecordingBuilder()
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    monkeypatch.setattr(sql, "SparkSession", type("SparkSession", (), {"builder": builder}), raising=False)
    monkeypatch.setattr(pyspark, "sql", sql, raising=False)
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
    monkeypatch.setattr(session, "validate_task_credentials", lambda **_: False)
    monkeypatch.setattr(session, "job_memory", lambda: "1g")
    monkeypatch.setattr(session, "job_threads", lambda: 1)
    for name, value in (
        ("POLARIS_URI", "http://polaris:8181/api/catalog"),
        ("POLARIS_CLIENT_ID", "id"),
        ("POLARIS_CLIENT_SECRET", "secret"),
        ("AWS_REGION", "us-west-2"),
    ):
        monkeypatch.setenv(name, value)
    session.spark_session("case", tmp_path / "warehouse" if warehouse else None)
    return builder.settings


def test_the_spark_catalog_names_the_data_key_on_every_write(keyed: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Iceberg 1.11.0 ``S3FileIOProperties`` (iceberg-spark-runtime-4.1_2.13-1.11.0.jar, checked against ICEBERG_RUNTIME_SHA512, ``javap -constants``):
    ``SSE_TYPE`` is ``s3.sse.type``, ``SSE_TYPE_KMS`` is ``kms``, ``SSE_KEY`` is ``s3.sse.key``. The class has no Bucket Key property, so Iceberg requests none.
    """
    settings = spark_settings(monkeypatch, tmp_path, warehouse=False)
    prefix = "spark.sql.catalog.hai_lakehouse"
    check(settings.get(f"{prefix}.io-impl") == "org.apache.iceberg.aws.s3.S3FileIO", f"the S3 FileIO is the catalog's: {settings}")
    check(settings.get(f"{prefix}.s3.sse.type") == "kms" and settings.get(f"{prefix}.s3.sse.key") == KEY, f"the catalog names the key: {settings}")
    check(data_key.iceberg_spark_properties(ENVIRONMENT) == {"s3.sse.type": "kms", "s3.sse.key": KEY}, "the helper names the same two properties")


def test_a_spark_catalog_without_the_key_refuses_to_start(keyless: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    with pytest.raises(data_key.DataKeyError):
        spark_settings(monkeypatch, tmp_path, warehouse=False)


def test_the_local_fixture_catalog_writes_no_object_to_s3_and_names_no_key(keyless: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    settings = spark_settings(monkeypatch, tmp_path, warehouse=True)
    check(not [name for name in settings if ".s3.sse." in name], f"a file catalog holds no S3 property: {settings}")


# --- pyiceberg: the serving sink names the key through the fsspec FileIO ---


SINK_ENVIRONMENT = {
    "POLARIS_URI": "http://10.0.0.5:8181/api/catalog",
    "POLARIS_CLIENT_ID": "writer",
    "POLARIS_CLIENT_SECRET": "x",
    "AWS_REGION": "us-west-2",
    data_key.VARIABLE: KEY,
}


def sink_catalog_properties(environ: Mapping[str, str]) -> dict[str, Any]:
    from types import SimpleNamespace
    from unittest import mock

    from scripts.serving import iceberg_sink

    seen: list[dict[str, Any]] = []

    def load_catalog(name: str, **properties: Any) -> object:
        seen.append({"name": name, **properties})
        return object()

    standin = SimpleNamespace(import_module=lambda _name: SimpleNamespace(load_catalog=load_catalog))
    sink = iceberg_sink.IcebergSink(environ)
    with mock.patch.object(iceberg_sink.reads, "polaris_token", return_value="token"), mock.patch.object(iceberg_sink, "importlib", standin):
        sink._catalog(10.0)
    sink.close(1.0)
    return seen[0]


def test_the_serving_sink_writes_through_the_fsspec_file_io_with_the_data_key() -> None:
    """pyiceberg 0.12.0 reads ``s3.server-side-encryption`` and ``s3.sse-kms-key-id`` only in its fsspec FileIO (``pyiceberg/io/__init__.py:83-84``, applied in
    ``pyiceberg/io/fsspec.py:216-220``), which ``py-io-impl`` selects (``pyiceberg/io/__init__.py:349-371``); its PyArrow FileIO reads neither.
    """
    properties = sink_catalog_properties(SINK_ENVIRONMENT)
    check(
        all(properties.get(name) == value for name, value in data_key.fsspec_properties(SINK_ENVIRONMENT).items()),
        f"the sink names the FileIO and the key: {sorted(properties)}",
    )
    check(properties.get("s3.region") == "us-west-2", "the sink still names the region")


def test_a_serving_sink_without_the_key_refuses_to_start() -> None:
    from scripts.serving import iceberg_sink

    with pytest.raises(data_key.DataKeyError):
        iceberg_sink.IcebergSink({name: value for name, value in SINK_ENVIRONMENT.items() if name != data_key.VARIABLE})


def test_the_table_creation_names_the_key_too() -> None:
    from types import SimpleNamespace
    from unittest import mock

    from scripts.serving import iceberg_sink

    seen: list[dict[str, Any]] = []

    def load_catalog(name: str, **properties: Any) -> Any:
        seen.append({"name": name, **properties})
        return SimpleNamespace(create_namespace_if_not_exists=lambda _name: None, create_table_if_not_exists=lambda *_a, **_k: mock.MagicMock())

    standin = SimpleNamespace(import_module=lambda name: SimpleNamespace(load_catalog=load_catalog) if name == "pyiceberg.catalog" else mock.MagicMock())
    with mock.patch.object(iceberg_sink.reads, "polaris_token", return_value="token"), mock.patch.object(iceberg_sink, "importlib", standin):
        iceberg_sink.create_table(SINK_ENVIRONMENT)
    check(
        bool(seen) and seen[0].get("s3.sse-kms-key-id") == KEY and seen[0].get("py-io-impl") == "pyiceberg.io.fsspec.FsspecFileIO",
        f"create_table names the key: {seen}",
    )


@pytest.mark.parametrize("status", [404, 200], ids=["a-new-principal", "a-principal-whose-pair-is-refused"])
def test_a_catalog_login_is_not_issued_when_its_write_would_be_refused(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    """Polaris replaces the working pair when it issues one, so a missing key setting stops the step before that request."""
    monkeypatch.delenv(data_key.VARIABLE, raising=False)
    asked: list[tuple[str, str]] = []

    def request(method: str, path: str, *_: Any, **__: Any) -> tuple[int, Any]:
        asked.append((method, path))
        return (status, None) if method == "GET" else (201, {"credentials": {"clientId": "id", "clientSecret": "synthetic"}})

    vault = mock.Mock(find=lambda name: None)
    with pytest.raises(secret_store.SecretStoreError, match=data_key.VARIABLE):
        principal_credentials.ensure_credentials(
            principal="reader",
            names=(secret_store.POLARIS_DB_PASSWORD, secret_store.POLARIS_ROOT_SECRET),
            vault=vault,
            request=request,
            access="access",
            check=lambda *_: None,
            lock=contextlib.nullcontext(),
        )
    check([method for method, _ in asked] == ["GET"], f"only the read of the principal was sent: {asked}")
