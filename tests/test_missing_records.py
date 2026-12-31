"""Each reader of a stored record says "not there" only when S3 itself answers ``NoSuchKey`` for it.

Contract: a refused read, a read that got no answer, an answer without an error code of S3 (a proxy or a front end answers a bare 404) and a damaged record
each end in an error, or for a reader that hands on the bytes in those bytes. None of them ends as a missing record does, and no error shows the bucket.
``ROWS`` holds one row per reader: how it is called, what a missing record gives and what a damaged one gives. The readers of the serving manifests, of the
feature registry and of the publisher's snapshots have their cases beside their own stand-ins.
"""

from __future__ import annotations

import io
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from monitoring import aws_run, live_restore, prometheus_history
from orchestration import ecs_launch, ecs_lineage, ecs_preflight, layer_report, training_contract
from orchestration.ecs_adapter import FamilyNames
from scripts.lakehouse import bronze_mirror, catalog_setup_state, unit_records

BUCKET = "example-bucket"
RUN = "silver_12345678"
CODE_RUN = "code_12345678"
BLOCK = "01HAAAAAAAAAAAAAAAAAAAAAAA"
DAMAGED = b"{"
DIGEST = "0" * 64


def refusal(code: str, status: int) -> ClientError:
    answer: Any = {"Error": {"Code": code, "Message": f"the answer for {BUCKET}"}, "ResponseMetadata": {"HTTPStatusCode": status}}
    return ClientError(answer, "GetObject")


class BrokenBody(io.BytesIO):
    def read(self, *_: Any) -> bytes:
        raise ConnectionResetError(f"the connection to {BUCKET} ended")


FAULTS: dict[str, Callable[[], Any]] = {
    "refused": lambda: refusal("AccessDenied", 403),
    "no error code of S3": lambda: refusal("404", 404),
    "no answer": lambda: EndpointConnectionError(endpoint_url=f"https://{BUCKET}.s3.example"),
    "body cut": BrokenBody,
}


class OneRecord:
    """An S3 client whose every read gives ``answer``: an exception, a body or bytes. The probe key of the launch store, which cannot exist, is missing."""

    def __init__(self, answer: Any) -> None:
        self.answer = answer

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        if arguments["Key"].endswith("/absent-probe.json"):
            raise refusal("NoSuchKey", 404)
        if isinstance(self.answer, Exception):
            raise self.answer
        body, length = (io.BytesIO(self.answer), len(self.answer)) if isinstance(self.answer, bytes) else (self.answer, 1)
        return {"Body": body, "ContentLength": length, "ETag": '"1"'}


@dataclass(frozen=True)
class Row:
    """``missing`` and ``damaged``: the value that the reader gives, or the text that its error holds."""

    call: Callable[[Any], Any]
    missing: Any
    damaged: Any


@dataclass(frozen=True)
class Raised:
    text: str


def access(client: Any) -> layer_report.ReportAccess:
    names = FamilyNames.deployment("example", "dev")
    return layer_report.ReportAccess(client, BUCKET, client, client, "example_cluster", names, "example_group", Path("unused"))


def catalog_state(client: Any) -> catalog_setup_state.CatalogState:
    return catalog_setup_state.CatalogState(lambda *_: client, BUCKET, deadline=catalog_setup_state.Deadline.after(20.0))


def named_manifest(client: Any) -> bytes:
    def get(bucket: str, key: str, version: str) -> bytes:
        return bytes(client.get_object(Bucket=bucket, Key=key, VersionId=version)["Body"].read())

    ref = {"key": f"{unit_records.RAW_ROOT}example/manifests/one.json", "version_id": "1", "sha256": DIGEST, "byte_count": 1}
    storage: Any = SimpleNamespace(get=get)
    return unit_records.fetch_manifest(storage, BUCKET, "example", ref, "the record")


ROWS = {
    "the launch store": Row(lambda c: ecs_launch.S3LaunchStore(c, BUCKET, "lakehouse/launch_records").get("claim.json"), None, Raised("is not JSON")),
    "the staged code digest": Row(
        lambda c: ecs_preflight.s3_digest_reader(c, BUCKET)(CODE_RUN), Raised("code_digest_not_staged"), Raised("code_digest_malformed")
    ),
    "the staged code archive": Row(
        lambda c: ecs_preflight.s3_manifest_reader(c, BUCKET)(CODE_RUN, DIGEST), Raised("code_archive_not_staged"), Raised("code_archive_refused")
    ),
    "the bronze request": Row(
        lambda c: ecs_preflight.bronze_request_reader(c, BUCKET, {})(RUN), Raised("bronze_request_not_staged"), Raised("bronze_request_malformed")
    ),
    "the code run binding": Row(lambda c: ecs_preflight.S3CodeRuns(c, BUCKET).stored(RUN), None, Raised("is malformed")),
    "the lineage evidence": Row(lambda c: ecs_lineage.S3Evidence(c, BUCKET).read("example.json"), None, Raised("is not JSON")),
    "the lineage code archive": Row(
        lambda c: ecs_lineage.staged_manifest(ecs_lineage.S3Evidence(c, BUCKET), CODE_RUN, DIGEST), Raised("missing, so"), Raised("inputs/code.tar.gz: ")
    ),
    "a run record of the layer report": Row(
        lambda c: layer_report.read_object(access(c), "example.json", 100, "the example"), Raised("the example is missing"), DAMAGED
    ),
    "the code archive of the layer report": Row(
        lambda c: layer_report.staged_contract(access(c), RUN, DIGEST, 100, time.monotonic() + 5), Raised("archive is missing"), Raised("archive")
    ),
    "the published live run": Row(lambda c: aws_run.read_object(c, BUCKET, "drift_demo/example/_complete.json"), None, DAMAGED),
    "the restored live run": Row(
        lambda c: live_restore.restore_run(c, BUCKET, Path("unused"), "example"),
        live_restore.skipped("example", "incomplete: no _complete.json"),
        live_restore.skipped("example", "marker_unreadable: the completion marker is not a JSON document with a files table"),
    ),
    "the metric block": Row(
        lambda c: prometheus_history.read_manifest(c, BUCKET, BLOCK, {}), Raised(f"Gone: {BLOCK}/manifest.json"), Raised("manifest cannot be read")
    ),
    "the bronze load receipt": Row(lambda c: bronze_mirror.read_receipt(c, BUCKET, "bronze_12345678"), None, Raised("load receipt")),
    "the catalog setup state": Row(lambda c: catalog_state(c).read("example.json"), None, Raised("is not a record")),
    "the named source manifest": Row(named_manifest, Raised("is not stored at the version"), Raised("differs from the digest")),
}
# The readers that hand on the error of the client as it came. The program around them shows its type and its code.
HANDS_ON = {"the launch store", "the published live run", "the restored live run", "the bronze load receipt", "the named source manifest"}


def outcome(row: Row, answer: Any) -> Any:
    try:
        return row.call(OneRecord(answer))
    except Exception as error:
        return Raised(f"{type(error).__name__}: {error}")


def ends_as(found: Any, expected: Any) -> bool:
    if isinstance(expected, Raised):
        return isinstance(found, Raised) and expected.text in found.text
    return bool(found == expected)


@pytest.mark.parametrize("name", sorted(ROWS))
def test_a_missing_and_a_damaged_record_are_told_apart(name: str) -> None:
    row = ROWS[name]
    missing, damaged = outcome(row, refusal("NoSuchKey", 404)), outcome(row, DAMAGED)
    if not ends_as(missing, row.missing) or not ends_as(damaged, row.damaged) or ends_as(damaged, row.missing):
        raise AssertionError(f"missing ends as {missing!r} and damaged ends as {damaged!r}")


@pytest.mark.parametrize("fault", sorted(FAULTS))
@pytest.mark.parametrize("name", sorted(ROWS))
def test_a_failed_read_is_never_a_missing_record(name: str, fault: str) -> None:
    row = ROWS[name]
    found = outcome(row, FAULTS[fault]())
    if not isinstance(found, Raised) or ends_as(found, row.missing):
        raise AssertionError(f"the failed read ends as {found!r}")
    if name not in HANDS_ON and BUCKET in found.text:
        raise AssertionError(f"the error shows the bucket: {found.text}")


@pytest.mark.parametrize("record", [b"null", b"[]", b"1", b"[" * 10_000 + b"]" * 10_000], ids=["null", "list", "number", "nested"])
def test_a_load_receipt_that_is_no_object_is_damaged_and_not_missing(record: bytes) -> None:
    client = OneRecord(record)
    with (
        mock.patch.object(bronze_mirror, "attempts", return_value=[]),
        pytest.raises(bronze_mirror.AttemptError, match="the load receipt of bronze_12345678 is not a JSON object"),
    ):
        bronze_mirror.acceptance(client, BUCKET, "bronze_12345678")


def test_a_manifest_answer_without_a_body_is_a_failed_read() -> None:
    client = SimpleNamespace(get_object=lambda **_: {"ETag": '"1"'})
    with pytest.raises(KeyError, match="Body"):
        named_manifest(client)


def test_the_metric_history_keeps_the_same_name_of_a_missing_object() -> None:
    """Its task mounts ``monitoring/`` only, so it cannot import the shared name."""
    if prometheus_history.GONE != training_contract.ABSENT:
        raise AssertionError(f"{prometheus_history.GONE} is not {training_contract.ABSENT}")


@pytest.mark.parametrize(
    ("failure", "text"),
    [
        (FAULTS["no answer"](), "s3_unreadable: EndpointConnectionError"),
        (ConnectionResetError(f"the connection to {BUCKET} ended"), "ConnectionResetError: the connection to <bucket> ended"),
        (TimeoutError("the restore ran longer than 5 seconds"), "TimeoutError: the restore ran longer than 5 seconds"),
    ],
)
def test_the_restore_of_the_live_runs_names_a_failed_listing_without_the_bucket(
    failure: Exception, text: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    client = SimpleNamespace(list_objects_v2=mock.Mock(side_effect=failure))
    with mock.patch.object(boto3, "client", return_value=client):
        status = live_restore.main(["--bucket", BUCKET, "--workspace", str(tmp_path)])
    said = capsys.readouterr().err
    if status != 1 or text not in said or BUCKET in said:
        raise AssertionError(f"exit {status}: {said}")
