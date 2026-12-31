"""Every S3 listing call path refuses an incomplete page, against a loopback S3 stand-in.

A listing page that does not say whether it is the last one (no ``IsTruncated``), or that says it is truncated and names no next marker, must stop the
listing before any decision or write that depends on it. A complete listing over several pages still passes. Each call path runs through its real
function with a real boto3 client (or, for the owner commands that read S3 through the AWS CLI, the project's ``AwsCli`` with its ``runner`` seam) pointed
at ``LoopbackS3``, an HTTP server on the loopback interface that answers ListObjectsV2, ListObjectVersions, GetObject and PutObject. The stand-in pages
every listing in pages of ``PAGE_SIZE`` and can leave one field out of every truncated page (``LoopbackS3.omit``).

Substitution: the AWS CLI process is replaced by ``CliRunner``, which makes the same call the CLI makes through botocore against the stand-in: one call
for ``--no-paginate``, and otherwise botocore's paginator and ``build_full_result``, which is the CLI's automatic pagination. A separate local record
compares it with the real CLI.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

import boto3
import pytest
from botocore.config import Config

from scripts.process import CompletedProcess
from tests.support import SYNTHETIC_DATA_KEY, check

REPO = Path(__file__).resolve().parents[1]
BUCKET = "hai-listing-bucket"
OWNER = "1" * 12
STAND_IN_CREDENTIAL = "stand_in"  # the loopback stand-in checks no signature
PAGE_SIZE = 2
LIST_CAP = 40  # listing requests one case may make; a loop that restarts the listing fails here instead of running on
EPOCH = datetime(2026, 12, 18, tzinfo=UTC)
NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/"
OBJECT_FAULTS = ("IsTruncated", "NextContinuationToken")
VERSION_FAULTS = ("IsTruncated", "NextKeyMarker", "NextVersionIdMarker")
EXTRA = "last-page-names-"  # the stand-in adds this next marker to the last page, which says it is not truncated
REPEAT = "repeat"  # the stand-in answers each later page with the next marker it was asked with, so the listing would never end
CYCLE = "cycle"  # the third page says it is truncated and names the marker the first page named, so the listing would run in a circle
NO_ENTRIES = "no-entries"  # every object page keeps its key count and names no key
LEASES = "promote/models/listing_model/"


class LoopbackS3:
    """A versioned bucket behind a loopback HTTP server. A key holds its versions newest first; a delete marker is a version with no bytes."""

    def __init__(self) -> None:
        self.keys: dict[str, list[tuple[str, bytes | None, datetime]]] = {}
        self.counter = 0
        self.omit = ""
        self.only = ""
        self.kinds: list[str] = []
        self.lists: list[str] = []
        self.gets: list[str] = []
        self.puts: list[str] = []
        self.lock = threading.Lock()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self.handler())
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> LoopbackS3:
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(5)

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.server.server_address[1]}"

    def put(self, key: str, data: bytes | None, *, at: datetime | None = None) -> str:
        """Add the newest version of ``key``; ``None`` adds a delete marker. Returns its version ID."""
        self.counter += 1
        version = f"v{self.counter:07d}"
        self.keys.setdefault(key, []).insert(0, (version, data, at or EPOCH + timedelta(seconds=self.counter)))
        return version

    def client(self) -> Any:
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint,
            region_name="us-west-2",
            aws_access_key_id=STAND_IN_CREDENTIAL,
            aws_secret_access_key=STAND_IN_CREDENTIAL,
            config=Config(s3={"addressing_style": "path"}, retries={"total_max_attempts": 1}, connect_timeout=5, read_timeout=10),
        )

    def current(self, prefix: str) -> list[tuple[str, str, bytes, datetime]]:
        found = []
        for key in sorted(self.keys):
            version, data, modified = self.keys[key][0]
            if key.startswith(prefix) and data is not None:
                found.append((key, version, data, modified))
        return found

    def entries(self, prefix: str) -> list[tuple[str, str, bytes | None, datetime, bool]]:
        return [
            (key, version, data, modified, position == 0)
            for key in sorted(self.keys)
            if key.startswith(prefix)
            for position, (version, data, modified) in enumerate(self.keys[key])
        ]

    def pages_of(self, prefix: str, versions: bool = False) -> int:
        """How many pages a complete listing of the prefix takes."""
        count = len(self.entries(prefix) if versions else self.current(prefix))
        return max(1, -(-count // PAGE_SIZE))

    def listed(self, prefix: str) -> int:
        return sum(1 for asked in self.lists if asked == prefix)

    def head(self, truncated: bool, following: dict[str, str], kind: str) -> str:
        """The page's IsTruncated and next markers, with the fault of ``omit`` applied to the pages of ``only`` (a kind of listing) or, unset, to every page."""
        self.kinds.append(kind)
        omit = self.omit if self.only in ("", kind) else ""
        if not truncated and omit.startswith(EXTRA):
            following = {omit[len(EXTRA) :]: "past-the-end"}
        parts = [] if omit == "IsTruncated" and truncated else [f"<IsTruncated>{str(truncated).lower()}</IsTruncated>"]
        parts += [f"<{name}>{escape(value)}</{name}>" for name, value in following.items() if not (truncated and name == omit)]
        return "".join(parts)

    def objects_page(self, prefix: str, token: str, size: int) -> bytes:
        found = self.current(prefix)
        first = int(token[1:]) if token else 0
        page = found[first : first + size]
        truncated = first + size < len(found)
        body = [f'<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="{NAMESPACE}"><Name>{BUCKET}</Name><Prefix>{escape(prefix)}</Prefix>']
        body.append(f"<KeyCount>{len(page)}</KeyCount><MaxKeys>{size}</MaxKeys>")
        following = token if self.omit == REPEAT and token else f"c{first + size}"
        if self.omit == CYCLE and first == 2 * size:
            truncated, following = True, f"c{size}"
        body.append(self.head(truncated, {"NextContinuationToken": following} if truncated else {}, "objects"))
        for key, _version, data, modified in page if self.omit != NO_ENTRIES else []:
            body.append(
                f"<Contents><Key>{escape(key)}</Key><LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
                f"<ETag>&quot;{hashlib.md5(data, usedforsecurity=False).hexdigest()}&quot;</ETag><Size>{len(data)}</Size></Contents>"
            )
        body.append("</ListBucketResult>")
        return "".join(body).encode()

    def versions_page(self, prefix: str, key_marker: str, version_marker: str, size: int) -> bytes:
        found = self.entries(prefix)
        first = 0
        if key_marker and version_marker:
            first = next(index for index, entry in enumerate(found) if (entry[0], entry[1]) == (key_marker, version_marker)) + 1
        elif key_marker:
            first = next((index for index, entry in enumerate(found) if entry[0] > key_marker), len(found))
        page = found[first : first + size]
        truncated = first + size < len(found)
        body = [f'<?xml version="1.0" encoding="UTF-8"?><ListVersionsResult xmlns="{NAMESPACE}"><Name>{BUCKET}</Name><Prefix>{escape(prefix)}</Prefix>']
        body.append(f"<MaxKeys>{size}</MaxKeys>")
        following = (key_marker, version_marker) if self.omit == REPEAT and key_marker else (page[-1][0], page[-1][1])
        if self.omit == CYCLE and first == 2 * size:
            truncated, following = True, (found[size - 1][0], found[size - 1][1])
        body.append(self.head(truncated, {"NextKeyMarker": following[0], "NextVersionIdMarker": following[1]} if truncated else {}, "versions"))
        for key, version, data, modified, latest in page:
            common = f"<Key>{escape(key)}</Key><VersionId>{version}</VersionId><IsLatest>{str(latest).lower()}</IsLatest>"
            common += f"<LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
            if data is None:
                body.append(f"<DeleteMarker>{common}</DeleteMarker>")
            else:
                body.append(
                    f"<Version>{common}<ETag>&quot;{hashlib.md5(data, usedforsecurity=False).hexdigest()}&quot;</ETag><Size>{len(data)}</Size></Version>"
                )
        body.append("</ListVersionsResult>")
        return "".join(body).encode()

    def handler(self) -> type[BaseHTTPRequestHandler]:
        store = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_: object) -> None:
                pass

            def answer(self, status: int, body: bytes, content_type: str = "application/xml") -> None:
                head = f"HTTP/1.1 {status} stand-in\r\nContent-Type: {content_type}\r\nContent-Length: {len(body)}\r\n\r\n"
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(head.encode() + body)

            def error(self, status: int, code: str) -> None:
                self.answer(status, f'<?xml version="1.0"?><Error><Code>{code}</Code><Message>{code}</Message></Error>'.encode())

            def target(self) -> tuple[str, dict[str, list[str]]]:
                split = urlsplit(self.path)
                parts = split.path.lstrip("/").split("/", 1)
                return (unquote(parts[1]) if len(parts) > 1 else ""), parse_qs(split.query, keep_blank_values=True)

            def do_GET(self) -> None:
                key, query = self.target()

                def first(name: str) -> str:
                    return query.get(name, [""])[0]

                if not key and ("list-type" in query or "versions" in query):
                    prefix = first("prefix")
                    size = min(PAGE_SIZE, int(first("max-keys") or PAGE_SIZE))
                    with store.lock:
                        store.lists.append(prefix)
                        if len(store.lists) > LIST_CAP:
                            self.error(403, "AccessDenied")
                            return
                        if "versions" in query and first("version-id-marker") and not first("key-marker"):
                            self.error(400, "InvalidArgument")
                            return
                        body = (
                            store.versions_page(prefix, first("key-marker"), first("version-id-marker"), size)
                            if "versions" in query
                            else store.objects_page(prefix, first("continuation-token"), size)
                        )
                    self.answer(200, body)
                    return
                with store.lock:
                    store.gets.append(key)
                    held = store.keys.get(key, [])
                    wanted = first("versionId")
                    data = next((item[1] for item in held if item[0] == wanted), None) if wanted else (held[0][1] if held else None)
                if data is None:
                    self.error(404, "NoSuchKey")
                    return
                self.answer(200, data, "application/octet-stream")

            def do_HEAD(self) -> None:
                key, _ = self.target()
                with store.lock:
                    held = store.keys.get(key, [])
                if not held or held[0][1] is None:
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(held[0][1] or b"")))
                self.send_header("x-amz-version-id", held[0][0])
                self.end_headers()

            def do_PUT(self) -> None:
                key, _ = self.target()
                length = int(self.headers.get("Content-Length") or 0)
                data = self.rfile.read(length)
                with store.lock:
                    store.puts.append(key)
                    if self.headers.get("If-None-Match") == "*" and store.keys.get(key) and store.keys[key][0][1] is not None:
                        self.error(412, "PreconditionFailed")
                        return
                    store.put(key, data)
                self.answer(200, b"")

        return Handler


CLI_OPERATIONS = {"list-objects-v2": "list_objects_v2", "list-object-versions": "list_object_versions"}
CLI_PARAMETERS = {
    "--prefix": "Prefix",
    "--continuation-token": "ContinuationToken",
    "--key-marker": "KeyMarker",
    "--version-id-marker": "VersionIdMarker",
    "--max-keys": "MaxKeys",
}


@dataclass
class CliRunner:
    """The ``runner`` of ``AwsCli``: answers an ``aws s3api`` command line as the AWS CLI does, through botocore against the stand-in."""

    store: LoopbackS3
    commands: list[list[str]] = field(default_factory=list)

    def __call__(self, command: list[str], **_: Any) -> CompletedProcess[str]:
        self.commands.append(command)
        operation, options = command[2], command[3:]
        named: dict[str, Any] = {}
        flags: set[str] = set()
        paging: dict[str, Any] = {}
        index = 0
        while index < len(options):
            option = options[index]
            if option in ("--no-paginate", "--no-cli-pager", "--no-cli-auto-prompt") or not option.startswith("--"):
                flags.add(option)
                index += 1
                continue
            value = options[index + 1]
            if option == "--bucket":
                named["Bucket"] = value
            elif option == "--expected-bucket-owner":
                named["ExpectedBucketOwner"] = value
            elif option in CLI_PARAMETERS:
                named[CLI_PARAMETERS[option]] = int(value) if option == "--max-keys" else value
            elif option == "--max-items":
                paging["MaxItems"] = int(value)
            elif option == "--starting-token":
                paging["StartingToken"] = value
            index += 2
        client = self.store.client()
        if operation == "get-bucket-versioning":
            reply: dict[str, Any] = {"Status": "Enabled"}
        elif operation == "get-object":
            target = Path(options[-1])
            body = client.get_object(Bucket=named["Bucket"], Key=options[options.index("--key") + 1])
            target.write_bytes(body["Body"].read())
            reply = {"ContentLength": target.stat().st_size}
        elif "--no-paginate" in flags:
            reply = getattr(client, CLI_OPERATIONS[operation])(**named)
        else:
            reply = client.get_paginator(CLI_OPERATIONS[operation]).paginate(**named, PaginationConfig=paging).build_full_result()
        reply.pop("ResponseMetadata", None)
        return CompletedProcess(command, 0, json.dumps(reply, default=lambda value: value.isoformat()), "")


def cli(store: LoopbackS3) -> Any:
    from scripts.acquisition.s3_store import AwsCli

    configuration = {"aws_profile": "hai_listing_stand_in", "aws_region": "us-west-2", "data_bucket_name": BUCKET, "expected_account_id": OWNER}
    return AwsCli(configuration, runner=CliRunner(store))


@dataclass(frozen=True)
class Site:
    """One listing call path: the prefix it lists, whether it lists versions, how to seed the store, how to run it and what its refusal looks like."""

    name: str
    prefix: str
    versions: bool
    seed: Callable[[LoopbackS3], None]
    run: Callable[[LoopbackS3, Path], Any]
    refused: Callable[[Any, str], bool]
    passed: Callable[[Any, LoopbackS3], bool] = lambda outcome, _store: not isinstance(outcome, BaseException)
    pages: Callable[[LoopbackS3], int] | None = None
    early: bool = False


def outcome_of(run: Callable[[], Any]) -> Any:
    try:
        return run()
    except Exception as error:
        return error


def publisher_refused(outcome: Any, missing: str) -> bool:
    from scripts.acquisition.publisher_run import PublisherError

    return isinstance(outcome, PublisherError) and missing in str(outcome)


def receipt_refused(outcome: Any, missing: str) -> bool:
    from scripts.training.promote_receipt import ReceiptError

    return isinstance(outcome, ReceiptError) and missing in str(outcome)


def attempt_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.bronze_mirror import AttemptError

    return isinstance(outcome, AttemptError) and missing in str(outcome)


def plain(count: int, prefix: str, *, suffix: str = ".json", body: bytes = b"{}") -> Callable[[LoopbackS3], None]:
    def seed(store: LoopbackS3) -> None:
        for number in range(1, count + 1):
            store.put(f"{prefix}{number:05d}{suffix}", body)

    return seed


def versioned(prefix: str, *, suffix: str = "/manifest.json") -> Callable[[LoopbackS3], None]:
    """Five keys with two versions each and one delete marker, so a version listing takes six pages."""

    def seed(store: LoopbackS3) -> None:
        for number in range(1, 6):
            store.put(f"{prefix}part{number}{suffix}", b"old")
            store.put(f"{prefix}part{number}{suffix}", b"new")
        store.put(f"{prefix}part9{suffix}", None)

    return seed


def storage(store: LoopbackS3) -> Any:
    return SimpleNamespace(client=store.client(), configuration={"data_bucket_name": BUCKET, "expected_account_id": OWNER})


def capture_mode_objects(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import capture_mode

    return [item["Key"] for item in capture_mode.list_objects(storage(store), "raw/ingestion_units/")]


def capture_mode_versions(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import capture_mode

    return capture_mode.list_versions(storage(store), ["raw/cms/"])


def storage_refused(outcome: Any, missing: str) -> bool:
    """The task storage keeps only a closed code in its error; the refusal that names the field is its cause."""
    from scripts.acquisition.s3_store import StorageError

    return isinstance(outcome, StorageError) and outcome.code == "listing_incomplete" and missing in str(outcome.__cause__)


def manual_stale_manifests(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import manual_stale

    return manual_stale.current_manifests(storage(store), "raw/cms/")


PUBLISHER_ENVIRONMENT = {"DATA_BUCKET_NAME": BUCKET, "EXPECTED_ACCOUNT_ID": OWNER, "CAPTURE_ROOT": "raw/", "PUBLISHER_QUEUE_SHA256": "a" * 64}


def publisher_prefix() -> str:
    from scripts.acquisition import publisher_run

    return publisher_run.state_prefix(PUBLISHER_ENVIRONMENT)


def publisher_latest(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import publisher_run

    newest = max(store.current(publisher_prefix()))[0]
    return publisher_run.require_latest(store.client(), {"key": newest}, PUBLISHER_ENVIRONMENT)


def ledger_prefix() -> str:
    from scripts.acquisition import task_role

    return task_role.BLS_LEDGER_PREFIX


LEDGER_LIMIT = 6


def ledger_seed(store: LoopbackS3) -> None:
    for number in range(1, LEDGER_LIMIT):
        store.put(f"{ledger_prefix()}{number:010d}.json", b'{"batch_id": "earlier"}', at=EPOCH)


def ledger_reserve(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import task_role

    environment = {"AWS_REGION": "us-west-2", "DATA_BUCKET_NAME": BUCKET, "EXPECTED_ACCOUNT_ID": OWNER, "DATA_KEY_ARN": SYNTHETIC_DATA_KEY}
    keys = task_role.TaskKeys("bls_api_v2", environment, factory=lambda _service, _region: store.client(), clock=lambda: EPOCH + timedelta(hours=1))
    keys.reserve_request("batch-under-test", LEDGER_LIMIT)
    return sorted(store.puts)


def ledger_refused(outcome: Any, _missing: str) -> bool:
    from scripts.acquisition.task_role import QuotaPause

    return isinstance(outcome, QuotaPause) and "unavailable" in str(outcome)


def openmetadata_index(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.infrastructure import openmetadata_raw_files

    return openmetadata_raw_files.acquisition_index(store.client(), BUCKET)


def openmetadata_refused(outcome: Any, missing: str) -> bool:
    from scripts.infrastructure.openmetadata_raw_files import WriteFailed

    return isinstance(outcome, WriteFailed) and missing in str(outcome)


def read_first_record(outcome: Any, store: LoopbackS3) -> bool:
    """The listing passed when the call path went on to read the records it listed (the seeded records are not valid, so the read refuses one)."""
    return bool(store.gets) and "IsTruncated" not in str(outcome) and "Next" not in str(outcome)


def lease_generations(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.training import promote_lease

    return promote_lease.generations(store.client(), BUCKET, "listing_model")


RECORD = "research/research_abcdef01/canary_HAI_1.json"
RECORD_BODY = b'{"decision": "promote"}'


def record_seed(store: LoopbackS3) -> None:
    """The record and four longer keys that begin with its key, so the listing of its exact key takes three pages."""
    store.put(RECORD, RECORD_BODY)
    for number in range(1, 5):
        store.put(f"{RECORD}.{number}", b"{}")


def launch_record(store: LoopbackS3, _tmp: Path) -> Any:
    from orchestration import airflow_steps

    return airflow_steps.object_reader(store.client(), BUCKET)(RECORD)


def record_refused(outcome: Any, missing: str) -> bool:
    from orchestration.promotion_chain import RecordUnreadable

    return isinstance(outcome, RecordUnreadable) and f"{RECORD} cannot be listed: " in str(outcome) and missing in str(outcome)


def record_read(outcome: Any, store: LoopbackS3) -> bool:
    return bool(outcome == RECORD_BODY and store.gets == [RECORD])


def mirror_attempts(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import bronze_mirror

    return bronze_mirror.attempts(store.client(), BUCKET, MIRROR_RUN)


MIRROR_RUN = "bronze_" + "b" * 32


def mirror_prefix() -> str:
    from scripts.lakehouse import bronze_mirror

    return bronze_mirror.attempt_key(MIRROR_RUN, 0)[: -len("000.json")]


def mirror_seed(store: LoopbackS3) -> None:
    from scripts.lakehouse import bronze_mirror

    for sequence in range(1, 6):
        store.put(bronze_mirror.attempt_key(MIRROR_RUN, sequence), b"{}")


def catalog_names(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import catalog_restore

    return catalog_restore.LiveStore(store.client(), BUCKET).names("catalog_backups/")


def catalog_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.catalog_restore import RestoreError

    return isinstance(outcome, RestoreError) and missing in str(outcome)


def layer_input(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import layer_run

    return layer_run.input_listing(store.client(), BUCKET, "lakehouse/silver/")


FEATURE_RECORD = "lakehouse/layer_runs/features/run_1/hold.json"
RUN_RECORD = "lakehouse/bronze_runs/run_1/run.json"
LAUNCH_FAMILY = "lakehouse/launch_records/families/drift/"


def exact_key(key: str, body: bytes) -> Callable[[LoopbackS3], None]:
    """The record at ``key`` in two versions, the newest holding ``body``, and four longer keys that begin with it, so a listing of the key spans pages."""

    def seed(store: LoopbackS3) -> None:
        store.put(key, b'{"version": 1}')
        store.put(key, body)
        for number in range(1, 5):
            store.put(f"{key}.{number}", b"{}")

    return seed


def feature_record(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.features import feast_sets

    return feast_sets.S3HoldStore(store.client(), BUCKET).read("hold.json", "run_1")


def feature_refused(outcome: Any, missing: str) -> bool:
    from scripts.features.publication_reads import ReadError

    return isinstance(outcome, ReadError) and missing in str(outcome)


def run_record(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import bronze_run

    return bronze_run.read_run_record(store.client(), BUCKET, RUN_RECORD)


def run_record_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.bronze_run import StepError

    return isinstance(outcome, StepError) and missing in str(outcome)


def launch_listing(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.infrastructure import host_launch_settle

    runner = CliRunner(store)

    def call(service: str, operation: str, arguments: list[str]) -> Any:
        return json.loads(runner(["aws", service, operation, "--bucket", BUCKET, *arguments]).stdout)

    session = cast(host_launch_settle.Session, SimpleNamespace(call=call))
    return host_launch_settle.CliS3Client(session).list_objects_v2(Bucket=BUCKET, Prefix=LAUNCH_FAMILY)


def launch_refused(outcome: Any, missing: str) -> bool:
    from scripts.infrastructure.host_session import HostSessionError

    return isinstance(outcome, HostSessionError) and missing in str(outcome)


def family_seed(store: LoopbackS3) -> None:
    for number in range(1, 6):
        store.put(f"{LAUNCH_FAMILY}pipeline_{number:08x}.json", b"{}")


def family_runs(store: LoopbackS3, _tmp: Path) -> Any:
    from orchestration import ecs_launch

    return ecs_launch.S3LaunchStore(store.client(), BUCKET, "lakehouse/launch_records").family_runs("drift")


def family_refused(outcome: Any, missing: str) -> bool:
    from orchestration.ecs_launch import LaunchRefused

    return isinstance(outcome, LaunchRefused) and "family index of drift" in str(outcome) and missing in str(outcome)


HISTORY_PREFIX, DEMO_PREFIX = "prometheus/blocks/", "drift_demo/"


def history_listing(store: LoopbackS3, _tmp: Path) -> Any:
    from monitoring import prometheus_history

    return prometheus_history.listing(store.client(), BUCKET)


def history_refused(outcome: Any, missing: str) -> bool:
    from monitoring.prometheus_history import HistoryError

    return isinstance(outcome, HistoryError) and missing in str(outcome)


def report_listing(store: LoopbackS3, _tmp: Path) -> Any:
    from orchestration import layer_report

    versions, deleted = layer_report.list_versions(store.client(), BUCKET, 100_000, time.monotonic() + 60)
    return [*versions, *deleted]


def report_refused(outcome: Any, missing: str) -> bool:
    from orchestration.layer_report import ReportError

    return isinstance(outcome, ReportError) and missing in str(outcome)


def demo_runs(store: LoopbackS3, _tmp: Path) -> Any:
    """The stand-in pages the keys and does not fold them into folders, so a complete listing names no run here."""
    from monitoring import live_restore

    return live_restore.run_names(store.client(), BUCKET)


def demo_refused(outcome: Any, missing: str) -> bool:
    return type(outcome).__name__ == "IncompleteListing" and missing in str(outcome)


def source_inventory(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import source_objects

    return source_objects.list_prefix(store.client(), BUCKET, source_objects.Prefix("raw", "cms", "raw/cms/"), 30.0)


def inventory_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.source_objects import InventoryError

    return isinstance(outcome, InventoryError) and missing in str(outcome)


def step_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.layer_run import StepError

    return isinstance(outcome, StepError) and missing in str(outcome)


def bronze_storage(store: LoopbackS3) -> Any:
    from scripts.lakehouse import bronze

    return bronze.S3Storage.from_client(store.client())


def bronze_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.bronze import BronzeError

    return isinstance(outcome, BronzeError) and missing in str(outcome)


def retired_build(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import retired_objects

    return retired_objects.build(store.client(), BUCKET, ["cms/hospitals"], {})


def retired_pages(store: LoopbackS3) -> int:
    from scripts.acquisition.raw_root import read_roots

    return sum(store.pages_of(f"{root}cms/hospitals/", versions=True) for root in read_roots())


def retired_listed(store: LoopbackS3) -> int:
    from scripts.acquisition.raw_root import read_roots

    return sum(store.listed(f"{root}cms/hospitals/") for root in read_roots())


def unsourced_read(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import bronze_unsourced

    return bronze_unsourced.read_unsourced(store.client(), BUCKET)


def unsourced_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.bronze_source_history import UnsourcedError

    return isinstance(outcome, UnsourcedError) and missing in str(outcome)


def glue_files(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import glue_mirror

    reader = next(value for value in vars(glue_mirror).values() if isinstance(value, type) and "files" in vars(value) and "folder" in vars(value))
    return reader(store.client(), BUCKET, "bronze").files("hospitals")


def glue_has_metadata(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.lakehouse import glue_mirror

    return glue_mirror.has_metadata(store.client(), BUCKET, "hospitals")


def mirror_refused(outcome: Any, missing: str) -> bool:
    from scripts.lakehouse.glue_mirror import MirrorError

    return isinstance(outcome, MirrorError) and missing in str(outcome)


def restore_fetch() -> Any:
    spec = importlib.util.spec_from_file_location("pg_restore_fetch_under_test", REPO / "infra/services/scripts/pg_restore_fetch.py")
    if spec is None or spec.loader is None:
        raise AssertionError("the restore fetch file does not load as a module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def restore_markers(store: LoopbackS3, _tmp: Path) -> Any:
    return restore_fetch().marker_keys(store.client(), BUCKET)


def restore_seed(store: LoopbackS3) -> None:
    for day in range(1, 6):
        store.put(f"pg_backups/complete/202612{day:02d}T000000Z.json", b"{}")


def restore_refused(outcome: Any, missing: str) -> bool:
    return type(outcome).__name__ == "IncompleteListing" and missing in str(outcome)


def legacy_seed(store: LoopbackS3) -> None:
    for number in range(1, 6):
        store.put(f"raw/legacy/file{number}.csv", b"legacy")


def legacy_baseline(store: LoopbackS3, tmp: Path) -> Path:
    path = tmp / "baseline.json"
    path.write_text(
        json.dumps(
            {
                "objects": [{"Key": key, "Size": len(data)} for key, _version, data, _ in store.current("")],
                "versions": [
                    {"Key": key, "VersionId": version, "Size": len(data or b""), "IsLatest": latest} for key, version, data, _, latest in store.entries("")
                ],
                "delete_markers": [],
            }
        )
    )
    return path


def retire_plan(store: LoopbackS3, tmp: Path) -> Any:
    from scripts.acquisition import retire_layout

    baseline = legacy_baseline(store, tmp)
    store.lists.clear()
    return retire_layout.retire(cli(store), baseline, tmp / "evidence")


def capture_refused(outcome: Any, missing: str) -> bool:
    from scripts.acquisition.transport import CaptureError

    return isinstance(outcome, CaptureError) and missing in str(outcome)


def retire_passed(outcome: Any, _store: LoopbackS3) -> bool:
    return isinstance(outcome, dict) and outcome.get("status") == "planned_only" and outcome.get("old_objects") == 5


def both_listings(store: LoopbackS3) -> int:
    return store.pages_of("") + store.pages_of("", versions=True)


def dataset_inventory(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import verify_dataset_storage

    listing, versions = verify_dataset_storage.inventory(cli(store))
    return sorted(item["Key"] for item in listing["Contents"]), len(versions["Versions"])


def run_e2e_inventory(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import run_e2e

    found = run_e2e.inventory(cli(store))
    return len(found["objects"]), len(found["versions"])


class MainRefused(Exception):
    """A command's ``main`` stopped with the usage error that its argument parser prints, carrying that error text."""


def through_main(module: Any, store: LoopbackS3, arguments: list[str]) -> Any:
    """Run the command's own ``main`` (the entry point the base has too) with the project settings and the AWS CLI pointed at the stand-in. A usage error
    becomes ``MainRefused`` with its text; otherwise the JSON report it printed (the whole output, or its last line after other lines) is returned."""
    settings = {"aws_profile": "hai_listing_stand_in", "aws_region": "us-west-2", "data_bucket_name": BUCKET, "expected_account_id": OWNER}
    printed, errors = io.StringIO(), io.StringIO()
    with (
        mock.patch.object(module, "load_configuration", lambda _path: (settings, None)),
        mock.patch.object(module, "verify_project_identity", lambda _settings: None),
        mock.patch.object(module, "AwsCli", lambda _settings: cli(store)),
        mock.patch.object(sys, "argv", ["main", *arguments]),
        contextlib.redirect_stdout(printed),
        contextlib.redirect_stderr(errors),
    ):
        try:
            module.main()
        except SystemExit as stop:
            if stop.code == 2:
                return MainRefused(errors.getvalue())
    text = printed.getvalue().strip()
    try:
        return json.loads(text)
    except ValueError:
        return json.loads(text.splitlines()[-1])


def main_refused(outcome: Any, missing: str) -> bool:
    return isinstance(outcome, MainRefused) and missing in str(outcome)


def dataset_seed(store: LoopbackS3) -> None:
    legacy_seed(store)
    store.put("pub/coll/datasets/ds1/data.csv", b"dataset rows")
    store.put("pub/coll/manifests/ds1/manifest.json", b'{"manifest": 1}')


def dataset_main(store: LoopbackS3, tmp: Path) -> Any:
    from scripts.acquisition import verify_dataset_storage

    def record(key: str) -> dict[str, Any]:
        version, data, _modified = store.keys[key][0]
        return {"key": key, "version_id": version, "byte_count": len(data or b"")}

    def size(key: str) -> int:
        """The byte count of the key's newest version; the dataset seed writes no delete markers."""
        return len(store.keys[key][0][1] or b"")

    legacy = [key for key in sorted(store.keys) if key.startswith("raw/legacy/")]
    baseline = {
        "objects": [{"Key": key, "Size": size(key)} for key in legacy],
        "versions": [{"Key": key, "VersionId": store.keys[key][0][0], "Size": size(key), "IsLatest": True} for key in legacy],
        "delete_markers": [],
    }
    reconciliation = {
        "storage_contract_version": "4.0.0",
        "publisher": "pub",
        "collection": "coll",
        "manifests": [{"dataset_id": "ds1", "object": record("pub/coll/manifests/ds1/manifest.json")}],
        "objects": [{"object": record("pub/coll/datasets/ds1/data.csv")}],
    }
    (tmp / "reconciliation.json").write_text(json.dumps(reconciliation))
    (tmp / "baseline.json").write_text(json.dumps(baseline))
    store.lists.clear()
    arguments = ["--reconciliation", str(tmp / "reconciliation.json"), "--baseline", str(tmp / "baseline.json"), "--output", str(tmp / "report.json")]
    return through_main(verify_dataset_storage, store, arguments)


def records_main(store: LoopbackS3, tmp: Path) -> Any:
    from scripts.acquisition import verify_storage_records

    (tmp / "evidence").mkdir()
    return through_main(
        verify_storage_records, store, ["--output", str(tmp / "out"), "--evidence-root", str(tmp / "evidence"), "--retirements", "--replacements"]
    )


def records_listing(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import verify_storage_records

    listing = verify_storage_records.live_listing(cli(store))
    return len(listing["Versions"]), len(listing.get("DeleteMarkers", []))


UNIT = "c" * 64


def manual_context(store: LoopbackS3, tmp: Path, client: Any = None) -> Any:
    from scripts.acquisition import manual_units

    def refuse(*_: Any) -> Any:
        raise AssertionError("no capture runs in a listing case")

    return manual_units.Context(
        client=client or cli(store),
        root="raw/",
        run_id="manual_" + "d" * 32,
        code_sha256="e" * 64,
        bundle_sha256="f" * 64,
        scratch=tmp,
        capture=refuse,
        unit_key=lambda _unit: UNIT,
        collection=lambda _unit: "cms/hospitals",
    )


def completion_prefix() -> str:
    from scripts.acquisition import completion_record

    return completion_record.unit_prefix("raw/", UNIT)


def stale_prefix() -> str:
    from scripts.acquisition import stale_record

    return stale_record.stale_prefix("raw/", UNIT)


def manual_completion(store: LoopbackS3, tmp: Path) -> Any:
    from scripts.acquisition import manual_units

    return manual_units.newest_completion({}, manual_context(store, tmp))


def manual_stale_record(store: LoopbackS3, tmp: Path) -> Any:
    from scripts.acquisition import manual_units

    return manual_units.newest_stale({}, manual_context(store, tmp))


def manual_task_stale_record(store: LoopbackS3, tmp: Path) -> Any:
    """The task's own path: the handler's listing goes through ``capture_mode.ManualClient`` over the task storage's boto3 client."""
    from scripts.acquisition import capture_mode, manual_units, task_role

    task_storage = task_role.TaskStorage(store.client(), {"data_bucket_name": BUCKET, "expected_account_id": OWNER})
    return manual_units.newest_stale({}, manual_context(store, tmp, capture_mode.ManualClient(task_storage)))


def manual_task_refused(outcome: Any, missing: str) -> bool:
    """The task path lists through ``capture_mode.list_objects``, whose refusal is a ``StorageError`` caused by the reason."""
    return storage_refused(outcome, missing)


def manual_refused(outcome: Any, missing: str) -> bool:
    from scripts.acquisition.manual_units import ManualUnitError

    return isinstance(outcome, ManualUnitError) and missing in str(outcome)


def read_last_record(prefix: Callable[[], str]) -> Callable[[Any, LoopbackS3], bool]:
    """The listing passed when the call path read the newest key of the whole listing (the seeded records are not valid, so reading it refuses it)."""
    return lambda outcome, store: max(store.current(prefix()))[0] in store.gets and "IsTruncated" not in str(outcome) and "Next" not in str(outcome)


def index_listing(store: LoopbackS3, _tmp: Path) -> Any:
    from scripts.acquisition import single_copy_index

    tally, findings = single_copy_index.Tally(), single_copy_index.Findings()
    listing = single_copy_index.read_listing(cli(store), float("inf"), tally, findings)
    return listing, findings.report()


def index_refused(outcome: Any, _missing: str) -> bool:
    return isinstance(outcome, tuple) and outcome[0] is None and "listing_incomplete" in outcome[1]


def index_passed(outcome: Any, store: LoopbackS3) -> bool:
    return isinstance(outcome, tuple) and outcome[0] is not None and len(outcome[0].listed) == len(store.entries("")) and not outcome[1]


def keys_of(prefix: Callable[[], str] | str, versions: bool = False) -> Callable[[Any, LoopbackS3], bool]:
    def passed(outcome: Any, store: LoopbackS3) -> bool:
        wanted = prefix() if callable(prefix) else prefix
        return not isinstance(outcome, BaseException) and len(outcome) == len(store.entries(wanted) if versions else store.current(wanted))

    return passed


SITES = [
    Site("ecs_launch_family_runs", LAUNCH_FAMILY, False, family_seed, family_runs, family_refused, keys_of(LAUNCH_FAMILY)),
    Site("prometheus_history_listing", HISTORY_PREFIX, False, plain(5, HISTORY_PREFIX), history_listing, history_refused, keys_of(HISTORY_PREFIX)),
    Site("layer_report_versions", "lakehouse/", True, versioned("lakehouse/silver/"), report_listing, report_refused, keys_of("lakehouse/", versions=True)),
    Site("live_restore_run_names", DEMO_PREFIX, False, plain(5, DEMO_PREFIX), demo_runs, demo_refused, lambda outcome, _s: outcome == []),
    Site(
        "capture_mode_list_objects",
        "raw/ingestion_units/",
        False,
        plain(5, "raw/ingestion_units/"),
        capture_mode_objects,
        storage_refused,
        keys_of("raw/ingestion_units/"),
    ),
    Site("capture_mode_list_versions", "raw/cms/", True, versioned("raw/cms/"), capture_mode_versions, storage_refused, keys_of("raw/cms/", versions=True)),
    Site(
        "manual_stale_current_manifests",
        "raw/cms/",
        True,
        versioned("raw/cms/"),
        manual_stale_manifests,
        storage_refused,
        lambda outcome, _s: len(outcome) == 5,
    ),
    Site(
        "publisher_run_require_latest",
        "",
        False,
        lambda store: plain(5, publisher_prefix())(store),
        publisher_latest,
        publisher_refused,
        lambda outcome, _s: outcome is None,
    ),
    Site(
        "task_role_ledger",
        "",
        False,
        ledger_seed,
        ledger_reserve,
        ledger_refused,
        lambda outcome, _s: outcome == [f"{ledger_prefix()}{LEDGER_LIMIT:010d}.json"],
    ),
    Site(
        "openmetadata_acquisition_index",
        "raw/ingestion_units/",
        False,
        plain(5, "raw/ingestion_units/"),
        openmetadata_index,
        openmetadata_refused,
        read_first_record,
    ),
    Site("promote_lease_generations", LEASES, False, plain(5, f"{LEASES}lease-00000"), lease_generations, receipt_refused, keys_of(LEASES)),
    Site("launch_record_reader", RECORD, False, record_seed, launch_record, record_refused, record_read),
    Site("bronze_mirror_attempts", "", False, mirror_seed, mirror_attempts, attempt_refused, read_first_record),
    Site("catalog_restore_names", "catalog_backups/", False, plain(5, "catalog_backups/"), catalog_names, catalog_refused, keys_of("catalog_backups/")),
    Site("layer_run_input_listing", "lakehouse/silver/", True, versioned("lakehouse/silver/", suffix=".parquet"), layer_input, step_refused),
    Site(
        "feast_sets_hold_record_read",
        FEATURE_RECORD,
        False,
        exact_key(FEATURE_RECORD, b'{"version": 2}'),
        feature_record,
        feature_refused,
        lambda outcome, _store: outcome == {"version": 2},
        early=True,
    ),
    Site(
        "bronze_run_read_run_record",
        RUN_RECORD,
        True,
        exact_key(RUN_RECORD, b'{"version": 2}'),
        run_record,
        run_record_refused,
        lambda outcome, _store: outcome == {"version": 2},
        early=True,
    ),
    Site(
        "host_launch_settle_family_listing",
        LAUNCH_FAMILY,
        False,
        plain(5, LAUNCH_FAMILY),
        launch_listing,
        launch_refused,
        lambda outcome, _store: isinstance(outcome, dict) and len(outcome.get("Contents", [])) == 2 and outcome.get("IsTruncated") is True,
        early=True,
    ),
    Site(
        "source_objects_list_prefix",
        "raw/cms/",
        True,
        versioned("raw/cms/"),
        source_inventory,
        inventory_refused,
        lambda outcome, _store: isinstance(outcome, tuple) and len(outcome[0]) == 11,
    ),
    Site("bronze_list_keys", "raw/cms/", True, versioned("raw/cms/"), lambda store, _t: bronze_storage(store).list_keys(BUCKET, "raw/cms/"), bronze_refused),
    Site(
        "bronze_list_current", "raw/cms/", True, versioned("raw/cms/"), lambda store, _t: bronze_storage(store).list_current(BUCKET, "raw/cms/"), bronze_refused
    ),
    Site(
        "bronze_list_history", "raw/cms/", True, versioned("raw/cms/"), lambda store, _t: bronze_storage(store).list_history(BUCKET, "raw/cms/"), bronze_refused
    ),
    Site("retired_objects_build", "", True, versioned("cms/hospitals/", suffix=".csv"), retired_build, bronze_refused, pages=retired_pages),
    Site("bronze_unsourced_read", "lakehouse/bronze_runs/", False, plain(5, "lakehouse/bronze_runs/", suffix="/other.json"), unsourced_read, unsourced_refused),
    Site(
        "glue_mirror_files",
        "lakehouse/bronze/hospitals/metadata/",
        False,
        plain(5, "lakehouse/bronze/hospitals/metadata/", suffix="-00000000-0000-0000-0000-000000000000.metadata.json"),
        glue_files,
        mirror_refused,
    ),
    Site(
        "glue_mirror_has_metadata",
        "lakehouse/bronze/hospitals/metadata/",
        False,
        plain(5, "lakehouse/bronze/hospitals/metadata/", suffix=".avro"),
        glue_has_metadata,
        mirror_refused,
        lambda outcome, _s: outcome is False,
    ),
    Site(
        "glue_mirror_has_metadata_on_the_first_page",
        "lakehouse/bronze/hospitals/metadata/",
        False,
        plain(5, "lakehouse/bronze/hospitals/metadata/", suffix="-00000000-0000-0000-0000-000000000000.metadata.json"),
        glue_has_metadata,
        mirror_refused,
        lambda outcome, _s: outcome is True,
        early=True,
    ),
    Site("pg_restore_fetch_marker_keys", "pg_backups/complete/", False, restore_seed, restore_markers, restore_refused, keys_of("pg_backups/complete/")),
    Site("retire_layout_retire", "", False, legacy_seed, retire_plan, capture_refused, retire_passed, pages=both_listings),
    Site(
        "verify_dataset_storage_inventory",
        "",
        False,
        legacy_seed,
        dataset_inventory,
        capture_refused,
        lambda outcome, _s: outcome == ([f"raw/legacy/file{n}.csv" for n in range(1, 6)], 5),
        pages=both_listings,
    ),
    Site("run_e2e_inventory", "", False, legacy_seed, run_e2e_inventory, capture_refused, lambda outcome, _s: outcome == (5, 5), pages=both_listings),
    Site("verify_storage_records_live_listing", "", True, versioned("raw/cms/"), records_listing, capture_refused, lambda outcome, _s: outcome == (10, 1)),
    Site(
        "verify_dataset_storage_main",
        "",
        False,
        dataset_seed,
        dataset_main,
        main_refused,
        lambda outcome, _s: (
            isinstance(outcome, dict) and outcome.get("status") == "collection_inventory_verified" and outcome.get("total_current_objects") == 7
        ),
        pages=both_listings,
    ),
    Site(
        "verify_storage_records_main",
        "",
        True,
        versioned("raw/cms/"),
        records_main,
        main_refused,
        lambda outcome, _s: isinstance(outcome, dict) and outcome.get("live_versions") == 10 and outcome.get("delete_markers") == 1,
    ),
    Site(
        "manual_units_newest_completion",
        "",
        False,
        lambda store: plain(5, completion_prefix())(store),
        manual_completion,
        manual_refused,
        read_first_record,
    ),
    Site(
        "manual_units_newest_stale",
        "",
        False,
        lambda store: plain(5, stale_prefix())(store),
        manual_stale_record,
        manual_refused,
        read_last_record(stale_prefix),
    ),
    Site(
        "manual_units_newest_stale_in_the_task",
        "",
        False,
        lambda store: plain(5, stale_prefix())(store),
        manual_task_stale_record,
        manual_task_refused,
        read_last_record(stale_prefix),
    ),
    Site("single_copy_index_read_listing", "", True, versioned("raw/cms/"), index_listing, index_refused, index_passed),
]
PREFIXES = {
    "publisher_run_require_latest": publisher_prefix,
    "task_role_ledger": ledger_prefix,
    "bronze_mirror_attempts": mirror_prefix,
    "manual_units_newest_completion": completion_prefix,
    "manual_units_newest_stale": stale_prefix,
    "manual_units_newest_stale_in_the_task": stale_prefix,
}


def prefix_of(site: Site) -> str:
    return PREFIXES[site.name]() if site.name in PREFIXES else site.prefix


def expected_pages(site: Site, store: LoopbackS3) -> int:
    return site.pages(store) if site.pages else store.pages_of(prefix_of(site), site.versions)


def pages_listed(site: Site, store: LoopbackS3) -> int:
    if site.name == "retired_objects_build":
        return retired_listed(store)
    return len(store.lists) if site.pages else store.listed(prefix_of(site))


def cases() -> Iterator[Any]:
    for site in SITES:
        yield pytest.param(site, "", id=f"{site.name}-complete")
        for missing in VERSION_FAULTS if site.versions else OBJECT_FAULTS:
            yield pytest.param(site, missing, id=f"{site.name}-without-{missing}")
        for marker in () if site.early else VERSION_FAULTS[1:] if site.versions else OBJECT_FAULTS[1:]:
            yield pytest.param(site, EXTRA + marker, id=f"{site.name}-{EXTRA}{marker}")


def without_named_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """The stand-in clients carry their own credential, so a named AWS profile of the shell that runs the cases (one that may not exist) does not reach
    boto3."""
    monkeypatch.delenv("AWS_PROFILE", raising=False)


@pytest.mark.parametrize(("site", "missing"), list(cases()))
def test_listing_page(site: Site, missing: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    without_named_profile(monkeypatch)
    with LoopbackS3() as store:
        site.seed(store)
        check(expected_pages(site, store) >= 3, f"{site.name}: the seeded listing spans at least three pages")
        store.omit = missing
        outcome = outcome_of(lambda: site.run(store, tmp_path))
        if not missing:
            check(site.passed(outcome, store), f"{site.name}: a complete listing passes, got {outcome!r}")
            check(site.early or pages_listed(site, store) == expected_pages(site, store), f"{site.name}: every page of a complete listing is read")
            return
        named = missing.removeprefix(EXTRA)
        check(site.refused(outcome, named), f"{site.name}: a page with {missing} is refused by name, got {outcome!r}")
        check(store.puts == [], f"{site.name}: nothing is written after an incomplete page")
        if not missing.startswith(EXTRA):
            check(pages_listed(site, store) == 1, f"{site.name}: the listing stops at the first incomplete page")


def index_repeat_refused(outcome: Any, _missing: str) -> bool:
    return isinstance(outcome, tuple) and outcome[0] is None and "listing_malformed" in outcome[1] and "earlier page" in str(outcome[1])


def inventory_repeat_refused(outcome: Any, _missing: str) -> bool:
    return inventory_refused(outcome, "the same page marker twice")


REPEAT_REFUSED = {"single_copy_index_read_listing": index_repeat_refused, "source_objects_list_prefix": inventory_repeat_refused}


@pytest.mark.parametrize("site", [site for site in SITES if not site.early], ids=lambda site: site.name)
def test_listing_refuses_a_repeated_marker(site: Site, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A listing refuses a next marker that an earlier page named, so a listing that would not end stops: in a hand-written loop, under a paginator and in
    a CLI listing read page by page."""
    without_named_profile(monkeypatch)
    refused = REPEAT_REFUSED.get(site.name, site.refused)
    with LoopbackS3() as store:
        site.seed(store)
        store.omit = REPEAT
        outcome = outcome_of(lambda: site.run(store, tmp_path))
        check(refused(outcome, "earlier page"), f"{site.name}: a repeated next marker is refused, got {outcome!r}")
        check(store.puts == [], f"{site.name}: nothing is written after a repeated marker")
        check(len(store.lists) <= 3, f"{site.name}: the listing stops at the repeated marker")


@pytest.mark.parametrize("site", [site for site in SITES if not site.early], ids=lambda site: site.name)
def test_listing_refuses_a_marker_an_earlier_page_named(site: Site, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A page that names the marker of a page before the one it answers is refused too: the paginator's own check compares a token with the one before it only,
    so such a listing would run in a circle."""
    without_named_profile(monkeypatch)
    refused = index_repeat_refused if site.name == "single_copy_index_read_listing" else site.refused
    with LoopbackS3() as store:
        site.seed(store)
        store.omit = CYCLE
        outcome = outcome_of(lambda: site.run(store, tmp_path))
        check(refused(outcome, "earlier page"), f"{site.name}: a marker an earlier page named is refused, got {outcome!r}")
        check(store.puts == [], f"{site.name}: nothing is written after a circular marker")
        check(pages_listed(site, store) == 3, f"{site.name}: the listing stops at the page that names an earlier marker")


def test_a_promotion_listing_refuses_a_count_without_its_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    """Through the real client: a page that counts keys and names none is refused by the readers of the lease and of the Production record. It is never
    read as a prefix that holds no record."""
    from scripts.training import production_record, promote_lease, promote_receipt

    without_named_profile(monkeypatch)
    with LoopbackS3() as store:
        store.put(f"{LEASES}lease-0000000001.json", b"{}")
        store.put("promote/production/HAI_1/0000000001.json", b"{}")
        store.omit = NO_ENTRIES
        client = store.client()
        readers: dict[str, Callable[[], Any]] = {
            "lease": lambda: promote_lease.generations(client, BUCKET, "listing_model"),
            "Production record": lambda: production_record.newest(client, BUCKET, "HAI_1", "listing_model"),
        }
        for name, read in readers.items():
            outcome = outcome_of(read)
            refused = isinstance(outcome, promote_receipt.ReceiptError) and " cannot be listed: " in str(outcome) and "KeyCount" in str(outcome)
            check(refused, f"the {name} listing with a count and no entries is refused, got {outcome!r}")
        check(len(store.lists) == 2 and store.gets == [] and store.puts == [], f"each reader stops at its first page: {store.lists} {store.gets}")


DUAL_SITES = ("retire_layout_retire", "verify_dataset_storage_inventory", "verify_dataset_storage_main", "run_e2e_inventory")


@pytest.mark.parametrize(
    ("site", "missing"),
    [(site, missing) for site in SITES if site.name in DUAL_SITES for missing in (*VERSION_FAULTS, *(EXTRA + name for name in VERSION_FAULTS[1:]))],
    ids=lambda value: value.name if isinstance(value, Site) else value,
)
def test_second_listing_page(site: Site, missing: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A call path that reads the object listing and then the version listing refuses a bad page of the version listing on its own: the object listing is
    complete and read to its end, and the version listing stops at the bad page."""
    without_named_profile(monkeypatch)
    with LoopbackS3() as store:
        site.seed(store)
        store.omit, store.only = missing, "versions"
        outcome = outcome_of(lambda: site.run(store, tmp_path))
        check(site.refused(outcome, missing.removeprefix(EXTRA)), f"{site.name}: a version listing page with {missing} is refused by name, got {outcome!r}")
        check(store.puts == [], f"{site.name}: nothing is written after an incomplete version listing page")
        check(store.kinds.count("objects") == store.pages_of(""), f"{site.name}: the object listing is read to its end first")
        if not missing.startswith(EXTRA):
            check(store.kinds.count("versions") == 1, f"{site.name}: the version listing stops at its first incomplete page")
