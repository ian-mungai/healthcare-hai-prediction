"""Cases of the ``source_objects`` inventory job with real Spark and Iceberg against a loopback S3 stand-in.

``run_bronze_e2e`` runs them with the other bronze scenarios. They also run alone, inside the Spark image, and the same stand-in times the job at the size of a
measured bucket (a file of ``prefix<TAB>versions`` lines):

    python -m scripts.lakehouse.source_objects_cases
    python -m scripts.lakehouse.source_objects_cases --time version_count.tsv [--latency-ms 30]

The stand-in is an HTTP server on the loopback interface that answers ``ListObjectVersions`` (paged, with delete markers) and ``GetObject`` by version ID. The
job under test runs through its real entry point ``source_objects.main`` with the boto3 client, its paginated listing and its manifest reads; only the Spark
session, the Glue client and the scheme of the metadata file's address are passed in. The catalog is a throwaway Iceberg catalog in a temporary folder.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.sax.saxutils import escape

from scripts.lakehouse import bronze, bronze_metadata, glue_mirror, source_objects, version_listing
from scripts.lakehouse.session import spark_session

BUCKET = "hai-test-bucket"
EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
BASIS = "Objects these cases record as removed on purpose."
COMMITTED_RETIREMENTS = bronze.RETIRED


class LoopbackS3:
    """A versioned bucket behind a loopback HTTP server. A key holds its versions newest first; a delete marker is a version with no bytes."""

    def __init__(self, page_size: int = 3) -> None:
        self.page_size = page_size
        self.keys: dict[str, list[tuple[str, bytes | None, datetime]]] = {}
        self.counter = 0
        self.pages: list[str] = []
        self.gets: list[tuple[str, str]] = []
        self.failing: set[str] = set()
        self.reversed_prefix = ""
        self.incomplete_prefix = ""
        self.left_out = ""
        self.slow_prefix = ""
        self.slow_seconds = 0.0
        self.latency = 0.0
        self.lock = threading.Lock()
        self.ordered: list[tuple[str, str, bytes | None, datetime, bool]] | None = None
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

    def put(self, key: str, data: bytes | None, version: str = "") -> str:
        """Add the newest version of ``key``; ``None`` adds a delete marker. Returns its version ID, ``version`` when one is given."""
        self.counter += 1
        version = version or f"v{self.counter:07d}"
        self.keys.setdefault(key, []).insert(0, (version, data, EPOCH + timedelta(seconds=self.counter)))
        self.ordered = None
        return version

    def purge(self, key: str, version: str) -> None:
        """Delete one version permanently, as ``DeleteObject`` with a version ID does."""
        self.keys[key] = [item for item in self.keys[key] if item[0] != version]
        if not self.keys[key]:
            del self.keys[key]
        self.ordered = None

    def entries(self) -> list[tuple[str, str, bytes | None, datetime, bool]]:
        if self.ordered is None:
            self.ordered = [
                (key, version, data, modified, position == 0) for key in sorted(self.keys) for position, (version, data, modified) in enumerate(self.keys[key])
            ]
        return self.ordered

    def listing(self, prefix: str, key_marker: str, version_marker: str) -> bytes:
        import bisect

        found = self.entries()
        start = bisect.bisect_left(found, prefix, key=lambda entry: entry[0])
        stop = bisect.bisect_left(found, prefix + "\U0010ffff", lo=start, key=lambda entry: entry[0])
        within = found[start:stop]
        if prefix and prefix == self.reversed_prefix:
            within = within[::-1]
        first = 0
        if key_marker:
            first = next(index for index, entry in enumerate(within) if (entry[0], entry[1]) == (key_marker, version_marker)) + 1
        page = within[first : first + self.page_size]
        truncated = first + self.page_size < len(within)
        parts = [
            '<?xml version="1.0" encoding="UTF-8"?>',
            '<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
            f"<Name>{BUCKET}</Name><Prefix>{escape(prefix)}</Prefix><MaxKeys>{self.page_size}</MaxKeys><EncodingType>url</EncodingType>",
        ]
        omitted = self.left_out if prefix and prefix == self.incomplete_prefix else ""
        if omitted != "IsTruncated":
            parts.append(f"<IsTruncated>{str(truncated).lower()}</IsTruncated>")
        if truncated:
            following = {"NextKeyMarker": quote(page[-1][0]), "NextVersionIdMarker": page[-1][1]}
            parts += [f"<{name}>{value}</{name}>" for name, value in following.items() if name != omitted]
        for key, version, data, modified, latest in page:
            common = f"<Key>{quote(key)}</Key><VersionId>{version}</VersionId><IsLatest>{str(latest).lower()}</IsLatest>"
            common += f"<LastModified>{modified.strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
            if data is None:
                parts.append(f"<DeleteMarker>{common}</DeleteMarker>")
            else:
                parts.append(
                    f"<Version>{common}<ETag>&quot;{hashlib.md5(data, usedforsecurity=False).hexdigest()}&quot;</ETag><Size>{len(data)}</Size></Version>"
                )
        parts.append("</ListVersionsResult>")
        return "".join(parts).encode()

    def handler(self) -> type[BaseHTTPRequestHandler]:
        store = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_: object) -> None:
                pass

            def answer(self, status: int, body: bytes, content_type: str = "application/xml") -> None:
                head = f"HTTP/1.1 {status} stand-in\r\nContent-Type: {content_type}\r\nContent-Length: {len(body)}\r\n\r\n"
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
                    self.wfile.write(head.encode() + body)  # one write, so a small answer is not held back for the acknowledgement of its header

            def do_GET(self) -> None:
                if store.latency:
                    time.sleep(store.latency)
                split = urlsplit(self.path)
                query = parse_qs(split.query, keep_blank_values=True)
                parts = split.path.lstrip("/").split("/", 1)
                key = unquote(parts[1]) if len(parts) > 1 else ""
                if "versions" in query:
                    prefix = query.get("prefix", [""])[0]
                    with store.lock:
                        store.pages.append(prefix)
                        body = store.listing(prefix, query.get("key-marker", [""])[0], query.get("version-id-marker", [""])[0])
                    if prefix == store.slow_prefix:
                        time.sleep(store.slow_seconds)
                    self.answer(200, body)
                    return
                version = query.get("versionId", [""])[0]
                with store.lock:
                    store.gets.append((key, version))
                    data = next((item[1] for item in store.keys.get(key, []) if item[0] == version), None)
                if key in store.failing or data is None:
                    self.answer(403, b'<?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>refused</Message></Error>')
                    return
                self.answer(200, data, "application/octet-stream")

        return Handler


class FakeGlue:
    """The Glue calls of the mirror, held in memory. ``drop_writes`` answers every write as a success and stores nothing."""

    def __init__(self) -> None:
        self.tables: dict[tuple[str, str], dict[str, Any]] = {}
        self.drop_writes = False
        self.writes = 0

    def get_table(self, DatabaseName: str, Name: str) -> dict[str, Any]:
        from botocore.exceptions import ClientError

        if (DatabaseName, Name) not in self.tables:
            raise ClientError({"Error": {"Code": "EntityNotFoundException", "Message": "absent"}}, "GetTable")
        return {"Table": {**self.tables[(DatabaseName, Name)], "VersionId": str(self.writes)}}

    def create_table(self, DatabaseName: str, TableInput: dict[str, Any]) -> dict[str, Any]:
        self.writes += 1
        if not self.drop_writes:
            self.tables[(DatabaseName, TableInput["Name"])] = json.loads(json.dumps(TableInput))
        return {}

    def update_table(self, DatabaseName: str, TableInput: dict[str, Any], VersionId: str) -> dict[str, Any]:
        return self.create_table(DatabaseName, TableInput)


class AddressedSource:
    """The Spark side of the mirror with the throwaway catalog's ``file:`` metadata addresses shown as ``s3://`` addresses, which the mirror requires."""

    def __init__(self, spark: Any, namespace: str, warehouse: Path) -> None:
        from scripts.lakehouse.session import CATALOG

        self.inner = glue_mirror.SparkSource(spark, CATALOG, namespace)
        self.warehouse = warehouse

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        found = self.inner.pointer(table, snapshot_id)
        return None if found is None else f"s3://{BUCKET}/lakehouse/" + found.split(f"{self.warehouse}/", 1)[1]

    def columns(self, table: str) -> list[tuple[str, str]]:
        return self.inner.columns(table)


def manifest_bytes(objects: list[dict[str, Any]]) -> bytes:
    return json.dumps({"snapshot_id": "s1", "source_id": "SRC", "objects": objects}).encode()


def stored(key: str, version: str, data: bytes, chain: list[str] | None = None) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "role": "data",
        "object": {"bucket": BUCKET, "key": key, "version_id": version, "sha256": digest_of(data), "byte_count": len(data)},
    }
    return entry if chain is None else {**entry, "member_chain": chain}


def digest_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class Rig:
    """One stand-in bucket, one throwaway catalog and the job's real entry point."""

    def __init__(self, spark: Any, warehouse: Path, store: LoopbackS3) -> None:
        self.spark, self.warehouse, self.store = spark, warehouse, store
        self.glue = FakeGlue()
        self.runs = 0
        self.output = ""
        self.retired = warehouse.parent / "source_objects_retired.json"
        self.retire()

    def retire(self, *records: tuple[str, str, bytes]) -> None:
        """Make ``records`` (key, version ID, the bytes the version held) the whole retirement file that the job reads."""
        objects = [{"key": key, "version_id": version, "sha256": digest_of(data)} for key, version, data in records]
        self.retired.write_text(json.dumps({"version": 1, "basis": BASIS, "objects": objects}))

    def run(self, namespace: str = "bronze", *, raw: bool = True, arguments: tuple[str, ...] = ()) -> tuple[int, str]:
        """Run the job once under a new run ID; return its exit status and that run ID. What it printed is in ``output``."""
        self.runs += 1
        run_id = f"bronze_{self.runs:08x}"
        environment = {
            "AWS_ENDPOINT_URL_S3": self.store.endpoint,
            "AWS_ACCESS_KEY_ID": "stand_in",
            "AWS_SECRET_ACCESS_KEY": "stand_in",
            "AWS_REGION": "us-west-2",
            "AWS_EC2_METADATA_DISABLED": "true",
            "HAI_READ_RAW_ROOT": "true" if raw else "",
        }
        text = io.StringIO()
        with (
            mock.patch.dict(os.environ, environment),
            mock.patch.object(bronze, "RETIRED", self.retired),
            contextlib.redirect_stdout(text),
            contextlib.redirect_stderr(text),
        ):
            code = source_objects.main(
                ["inventory", "--run", run_id, "--namespace", namespace, "--bucket", BUCKET, *arguments],
                spark=self.spark,
                glue=self.glue,
                mirror_source=AddressedSource(self.spark, namespace, self.warehouse),
            )
        self.output = text.getvalue()
        if code:
            sys.stderr.write(f"{run_id} exited {code}: {self.output}\n")
        return code, run_id

    def rows(self, namespace: str = "bronze") -> dict[tuple[str, str], dict[str, Any]]:
        if not self.spark.catalog.tableExists(f"{namespace}.source_objects"):
            return {}
        self.spark.catalog.refreshTable(f"{namespace}.source_objects")
        return {(row["s3_key"], row["s3_version_id"]): row.asDict() for row in self.spark.table(f"{namespace}.source_objects").collect()}

    def snapshots(self, namespace: str = "bronze") -> int:
        if not self.spark.catalog.tableExists(f"{namespace}.source_objects"):
            return 0
        self.spark.catalog.refreshTable(f"{namespace}.source_objects")
        return int(self.spark.table(f"{namespace}.source_objects.snapshots").count())


def seed(store: LoopbackS3) -> dict[str, tuple[str, str]]:
    """A small bucket with every kind of entry the inventory records. Returns each named version as (key, version ID)."""
    named: dict[str, tuple[str, str]] = {}

    def add(name: str, key: str, data: bytes | None) -> None:
        named[name] = (key, store.put(key, data))

    member = "cms/hospitals/datasets/general/release_date=2026-01-01/aaa/hospitals.csv"
    add("member_old", member, b"old bytes")
    add("member", member, b"current bytes")
    add(
        "manifest",
        "cms/hospitals/manifests/release_date=2026-01-01/s1/general/manifest.json",
        manifest_bytes([stored(member, named["member"][1], b"current bytes", ["outer.zip", "hospitals.csv"])]),
    )
    add("receipt", "cms/hospitals/manifests/release_date=2026-01-01/s1/general/receipt.json", b'{"not": "a manifest"}')
    add("unnamed", "cms/hospitals/datasets/general/release_date=2026-01-01/bbb/loose.csv", b"no manifest names this")
    add("broken", "cms/ipps/manifests/release_date=2026-01-01/s9/broken/manifest.json", b"this is not JSON")
    add("removed", "cms/ipps/datasets/files/removed.csv", b"removed later")
    add("marker", "cms/ipps/datasets/files/removed.csv", None)
    document = b"a psi report"
    add("document", f"ahrq/patient_safety_indicators/documents/{digest_of(document)}/report.pdf", document)
    add(
        "document_manifest",
        "ahrq/patient_safety_indicators/manifests/capture_id=c1/manifest.json",
        json.dumps({"role": "methodology", "sha256": digest_of(document), "byte_count": len(document), "source_id": "PSI", "document_id": "psi"}).encode(),
    )
    payload = b"a single copy payload"
    add("payload", f"bronze_objects/sha256/{digest_of(payload)}", payload)
    add("raw_payload", f"raw/bronze_objects/sha256/{digest_of(b'raw payload')}", b"raw payload")
    raw_member = "raw/census/acs/datasets/acs5/capture_id=c1/ccc/acs.json"
    add("raw_member", raw_member, b"raw acs")
    add("raw_manifest", "raw/census/acs/manifests/capture_id=c1/acs5/manifest.json", manifest_bytes([stored(raw_member, named["raw_member"][1], b"raw acs")]))
    add("unit", "raw/ingestion_units/acs/unit1/complete.json", b'{"unit": 1}')
    add("stale", "raw/ingestion_stale/acs/unit2/stale.json", b'{"unit": 2}')
    store.put("lakehouse/bronze/other/data.parquet", b"outside every listed prefix")
    store.put("ingestion_test/run/x.json", b"a test root is never listed")
    return named


def placed(key: str) -> tuple[str, str]:
    """The root and area a key belongs to, worked out from the key alone."""
    root = "raw/" if key.startswith("raw/") else ""
    parts = key[len(root) :].split("/")
    if parts[0] in ("bronze_objects", "ingestion_units", "ingestion_stale"):
        return root, parts[0]
    return root, "/".join(parts[:2])


def expected_rows(store: LoopbackS3) -> dict[tuple[str, str], tuple[Any, ...]]:
    found = {}
    for key, version, data, modified, latest in store.entries():
        if key.startswith(("lakehouse/", "ingestion_test/")):
            continue
        root, area = placed(key)
        kind, etag, size = (
            ("delete_marker", None, None) if data is None else ("version", f'"{hashlib.md5(data, usedforsecurity=False).hexdigest()}"', len(data))
        )
        found[(key, version)] = (root, area, kind, etag, size, modified.replace(tzinfo=None), latest)
    return found


def listed_fields(rows: dict[tuple[str, str], dict[str, Any]]) -> dict[tuple[str, str], tuple[Any, ...]]:
    return {
        identity: (row["root"], row["area"], row["kind"], row["etag"], row["byte_count"], row["last_modified"].replace(tzinfo=None), row["is_latest"])
        for identity, row in rows.items()
    }


def digests_match(store: LoopbackS3, rows: dict[tuple[str, str], dict[str, Any]]) -> bool:
    prefix = "cms/hospitals/"
    entries: list[version_listing.Entry] = [
        ("D", key, version, "", 0) if data is None else ("V", key, version, f'"{hashlib.md5(data, usedforsecurity=False).hexdigest()}"', len(data))
        for key, version, data, _, _ in store.entries()
        if key.startswith(prefix)
    ]
    wanted = version_listing.canonical_digest(prefix, entries)["sha256"]
    return {row["listing_sha256"] for identity, row in rows.items() if identity[0].startswith(prefix)} == {wanted}


def link_of(row: dict[str, Any]) -> tuple[Any, ...]:
    return (row["sha256"], row["manifest_key"], row["manifest_version_id"], row["member_path"])


def without_run_markers(rows: dict[tuple[str, str], dict[str, Any]]) -> dict[tuple[str, str], dict[str, Any]]:
    return {identity: {name: value for name, value in row.items() if name != "last_listed_run"} for identity, row in rows.items()}


def listing_scenarios(rig: Rig, named: dict[str, tuple[str, str]]) -> dict[str, bool]:
    results: dict[str, bool] = {}
    code, first = rig.run()
    rows = rig.rows() if code == 0 else {}
    store = rig.store
    results["source_objects_bootstrap_passes"] = code == 0
    results["source_objects_bootstrap_has_exactly_the_listed_versions_and_markers"] = listed_fields(rows) == expected_rows(store)
    results["source_objects_bootstrap_paged_the_listing"] = store.pages.count("cms/hospitals/") == 2
    results["source_objects_bootstrap_is_one_snapshot"] = rig.snapshots() == 1
    results["source_objects_bootstrap_marks_every_row_with_the_run"] = bool(rows) and all(
        (row["first_listed_run"], row["last_listed_run"], row["absent_since_run"]) == (first, first, None) for row in rows.values()
    )
    results["source_objects_listing_digest_is_the_canonical_digest"] = digests_match(store, rows)
    empty = (None, None, None, None)

    def link(name: str) -> tuple[Any, ...]:
        row = rows.get(named[name])
        return link_of(row) if row else ("absent",)

    results["source_objects_manifest_links_the_exact_version_it_names"] = link("member") == (
        digest_of(b"current bytes"),
        *named["manifest"],
        "outer.zip!hospitals.csv",
    )
    results["source_objects_manifest_does_not_link_another_version_of_the_key"] = link("member_old") == empty
    results["source_objects_unnamed_object_has_no_link"] = link("unnamed") == empty and link("receipt") == empty
    results["source_objects_delete_marker_has_no_link"] = link("marker") == empty
    results["source_objects_unreadable_manifest_is_listed_and_counted"] = link("broken") == empty and '"unreadable_manifests": 1' in rig.output
    results["source_objects_single_document_manifest_links_its_document"] = link("document") == (
        digest_of(b"a psi report"),
        *named["document_manifest"],
        None,
    )
    results["source_objects_payload_sha256_comes_from_its_key"] = link("payload") == (digest_of(b"a single copy payload"), None, None, None) and link(
        "raw_payload"
    ) == (digest_of(b"raw payload"), None, None, None)
    results["source_objects_raw_manifest_links_the_raw_object"] = link("raw_member") == (digest_of(b"raw acs"), *named["raw_manifest"], None)
    results["source_objects_reads_each_manifest_version_once_and_no_other_object"] = sorted(store.gets) == sorted(
        named[name] for name in ("manifest", "broken", "document_manifest", "raw_manifest")
    )

    store.gets.clear()
    code, second = rig.run()
    again = rig.rows()
    results["source_objects_rerun_unchanged_passes"] = code == 0
    results["source_objects_rerun_unchanged_changes_only_run_markers"] = without_run_markers(again) == without_run_markers(rows) and {
        row["last_listed_run"] for row in again.values()
    } == {second}
    results["source_objects_rerun_unchanged_is_one_more_snapshot"] = rig.snapshots() == 2
    results["source_objects_rerun_unchanged_reads_no_manifest"] = store.gets == []

    member = named["member"][0]
    newest = store.put(member, b"a newer capture")
    code, third = rig.run()
    grown = rig.rows()
    results["source_objects_new_version_adds_one_row"] = code == 0 and set(grown) - set(again) == {(member, newest)} and set(again) <= set(grown)
    results["source_objects_new_version_takes_is_latest"] = (
        bool(grown) and grown[(member, newest)]["is_latest"] is True and grown[named["member"]]["is_latest"] is False
    )
    results["source_objects_new_version_is_first_listed_in_its_run"] = (
        grown[(member, newest)]["first_listed_run"] == third and grown[named["member"]]["first_listed_run"] == first
    )
    results["source_objects_a_link_survives_a_later_run"] = link_of(grown[named["member"]]) == link("member")

    late = store.put(
        "cms/hospitals/manifests/release_date=2026-02-01/s2/general/manifest.json", manifest_bytes([stored(member, newest, b"a newer capture", ["late.csv"])])
    )
    code, _ = rig.run()
    linked = rig.rows()
    results["source_objects_a_later_manifest_links_a_row_that_had_no_link"] = code == 0 and link_of(linked[(member, newest)]) == (
        digest_of(b"a newer capture"),
        "cms/hospitals/manifests/release_date=2026-02-01/s2/general/manifest.json",
        late,
        "late.csv",
    )
    second_name = store.put(
        "cms/hospitals/manifests/release_date=2025-01-01/s0/general/manifest.json", manifest_bytes([stored(*named["member"], b"current bytes", ["second.csv"])])
    )
    code, _ = rig.run()
    kept = rig.rows()
    results["source_objects_a_second_manifest_does_not_move_an_existing_link"] = (
        code == 0 and link_of(kept[named["member"]]) == link("member") and bool(second_name)
    )

    store.purge(*named["unnamed"])
    code, purged = rig.run()
    after = rig.rows()
    results["source_objects_deleted_version_is_marked_absent"] = code == 0 and after[named["unnamed"]]["absent_since_run"] == purged
    results["source_objects_deleted_version_keeps_its_row"] = set(kept) == set(after)
    results["source_objects_deleted_version_is_no_longer_the_latest"] = (
        kept[named["unnamed"]]["is_latest"] is True and after[named["unnamed"]]["is_latest"] is False
    )
    results["source_objects_only_the_deleted_version_is_marked_absent"] = [
        identity for identity, row in after.items() if row["absent_since_run"] is not None
    ] == [named["unnamed"]]
    code, _ = rig.run()
    later = rig.rows()
    results["source_objects_absent_since_keeps_the_first_run"] = code == 0 and later[named["unnamed"]] == after[named["unnamed"]]
    code, _ = rig.run(raw=False)
    root_only = rig.rows()
    results["source_objects_a_root_that_is_not_listed_is_not_marked_absent"] = code == 0 and all(
        row == later[identity] for identity, row in root_only.items() if identity[0].startswith("raw/")
    )
    return results


def refusal_scenarios(rig: Rig, named: dict[str, tuple[str, str]]) -> dict[str, bool]:
    results: dict[str, bool] = {}
    store = rig.store
    before, snapshots, writes = rig.rows(), rig.snapshots(), rig.glue.writes

    def unchanged() -> bool:
        return rig.rows() == before and rig.snapshots() == snapshots and rig.glue.writes == writes

    key = "cms/hospitals/manifests/release_date=2026-03-01/s3/general/manifest.json"
    version = store.put(key, manifest_bytes([]))
    store.failing = {key}
    code, _ = rig.run()
    results["source_objects_a_failed_manifest_read_fails_the_run"] = code == 1 and key in rig.output
    results["source_objects_a_failed_run_commits_nothing"] = unchanged()
    code, _ = rig.run("bronze_e2e")
    results["source_objects_a_failed_bootstrap_creates_no_table"] = code == 1 and not rig.spark.catalog.tableExists("bronze_e2e.source_objects")
    store.failing = set()
    store.purge(key, version)

    store.reversed_prefix = "cms/hospitals/"
    code, _ = rig.run()
    results["source_objects_a_key_out_of_order_is_refused"] = code == 1 and "not in key order" in rig.output
    results["source_objects_a_key_out_of_order_commits_nothing"] = unchanged()
    store.reversed_prefix = ""

    store.incomplete_prefix = "cms/hospitals/"
    for left_out, case in (("IsTruncated", "truncation_flag"), ("NextKeyMarker", "next_key_marker"), ("NextVersionIdMarker", "next_version_marker")):
        store.left_out = left_out
        code, _ = rig.run()
        results[f"source_objects_a_page_without_its_{case}_fails_the_run"] = code == 1 and left_out in rig.output and "cms/hospitals/" in rig.output
        results[f"source_objects_a_page_without_its_{case}_commits_nothing"] = unchanged()
        before, snapshots, writes = rig.rows(), rig.snapshots(), rig.glue.writes
    store.incomplete_prefix = ""

    store.slow_prefix, store.slow_seconds = "cms/ipps/", 4.0
    started = time.monotonic()
    code, _ = rig.run(arguments=("--page-seconds", "1"))
    results["source_objects_a_page_past_its_deadline_fails_the_run"] = code == 1 and "deadline" in rig.output and "cms/ipps/" in rig.output
    results["source_objects_a_page_past_its_deadline_fails_before_the_answer_arrives"] = time.monotonic() - started < 3.5
    results["source_objects_a_page_past_its_deadline_commits_nothing"] = unchanged()
    store.slow_prefix = ""
    time.sleep(4.0)

    held, store.keys, store.ordered = store.keys, {}, None
    code, _ = rig.run()
    results["source_objects_an_empty_bucket_is_refused"] = code == 1 and "no object version" in rig.output
    results["source_objects_an_empty_bucket_marks_nothing_absent"] = unchanged()
    store.keys, store.ordered = held, None
    return results


def mirror_scenarios(rig: Rig) -> dict[str, bool]:
    results: dict[str, bool] = {}
    glue = rig.glue

    def held() -> dict[str, str]:
        parameters: dict[str, str] = glue.tables.get(("bronze", "source_objects"), {}).get("Parameters", {})
        return parameters

    def committed() -> str:
        snapshot = bronze.latest_snapshot(rig.spark, "bronze", "source_objects")
        return AddressedSource(rig.spark, "bronze", rig.warehouse).pointer("source_objects", int(snapshot or 0)) or ""

    code, run_id = rig.run()
    results["source_objects_mirror_points_at_the_committed_metadata_file"] = (
        code == 0 and held().get("metadata_location") == committed() and held().get("hai_run_id") == run_id
    )
    before, snapshots = held().copy(), rig.snapshots()
    glue.drop_writes = True
    code, _ = rig.run()
    results["source_objects_mirror_readback_mismatch_fails_the_run"] = code == 1 and "Glue" in rig.output and held() == before
    results["source_objects_mirror_readback_mismatch_follows_the_commit"] = rig.snapshots() == snapshots + 1
    glue.drop_writes = False
    code, _ = rig.run()
    results["source_objects_next_run_repairs_the_mirror"] = code == 0 and held().get("metadata_location") == committed()
    writes = glue.writes
    code, _ = rig.run("bronze_e2e")
    results["source_objects_qualification_namespace_is_not_mirrored"] = code == 0 and glue.writes == writes and rig.snapshots("bronze_e2e") == 1
    return results


def frozen_json(evidence: dict[str, tuple[str, str]], retirement: dict[str, tuple[str, str]]) -> tuple[str, str | None]:
    """The two JSON columns of a frozen row, written by bronze's own functions: a manifest whose evidence objects and whose own fields name stored versions, and
    the audit of a retirement. ``evidence`` and ``retirement`` hold those versions by their place."""
    objects = [
        {"role": role, "object": {"bucket": BUCKET, "key": evidence[role][0], "version_id": evidence[role][1], "sha256": "0" * 64, "byte_count": 1}}
        for role in ("capture_receipt", "capture_log")
        if role in evidence
    ]
    manifest: dict[str, Any] = {"snapshot_id": "s1", "source_id": "ACS", "objects": objects}
    if "parent" in evidence:
        manifest["parent_record"] = {"key": evidence["parent"][0], "version_id": evidence["parent"][1]}
    target = {"bucket": BUCKET, "key": "unused", "version_id": "unused", "sha256": "0" * 64, "byte_count": 1}
    table = {"table": "acs_derived", "encodings": [], "format": "csv"}
    item = bronze.input_item(table, manifest, "unused", "unused", b"{}", target, {"role": "data", "object": target}, ["derived.csv"])
    if not retirement:
        return str(item["manifest_evidence_json"]), None
    older = {"predecessor_snapshot_id": "s0"}
    for place in ("record", "replacement", "replacement_manifest"):
        older |= {f"{place}_key": retirement[place][0], f"{place}_version_id": retirement[place][1]}
    older["replacement_sha256"] = "0" * 64
    return str(item["manifest_evidence_json"]), bronze.retirement_for(older, retirement["retired"], "0" * 64, "")


def acceptance_report(spark: Any, snapshot: int | None = None) -> dict[str, dict[str, int]]:
    """The answer of the acceptance query: its counts by leaving table, with ``file_metadata`` read at ``snapshot`` when one is given."""
    report = {}
    query = source_objects.acceptance_sql() if snapshot is None else source_objects.acceptance_sql(metadata_snapshot=snapshot)
    for row in spark.sql(query).collect():
        counts = row.asDict()
        report[counts.pop("table_name")] = counts
    return report


def counted(referenced: int, *, retired: int = 0, missing: int = 0) -> dict[str, int]:
    return {"referenced": referenced, "present": referenced - retired - missing, "retired": retired, "missing": missing}


def acceptance_scenarios(rig: Rig, named: dict[str, tuple[str, str]]) -> dict[str, bool]:
    """Frozen ``file_metadata`` and ``stored_copies`` rows of leaving tables, checked against the inventory with the acceptance query."""
    spark = rig.spark
    leaving = json.loads(bronze.LEAVING.read_text())["tables"]
    psi, ipps, acs = "ahrq_psi_documents_pdf", "cms_ipps_pdf_rows", "acs_derived"
    # One distinct inventory row for each place a frozen row's JSON names a version, so that each place is counted and can go missing on its own.
    evidence = {role: (f"cms/hospitals/evidence/{role}.json", "") for role in ("capture_receipt", "capture_log", "parent")}
    retirement = {place: (f"cms/hospitals/evidence/{place}.json", "") for place in ("retired", "record", "replacement", "replacement_manifest")}
    for places in (evidence, retirement):
        for place, (key, _) in places.items():
            places[place] = (key, rig.store.put(key, place.encode()))
    code, _ = rig.run()

    def freeze(
        psi_version: str,
        copy_version: str,
        superseding_version: str,
        evidence_of: dict[str, tuple[str, str]] = evidence,
        retirement_of: dict[str, tuple[str, str]] = retirement,
    ) -> None:
        fields = bronze_metadata.FIELDS
        row = dict.fromkeys(fields) | {
            "kind": "observation",
            "table_name": psi,
            "s3_key": named["document"][0],
            "s3_version_id": psi_version,
            "manifest_key": named["document_manifest"][0],
            "manifest_version_id": named["document_manifest"][1],
            "superseded_by_manifest_key": named["manifest"][0],
            "superseded_by_manifest_version_id": superseding_version,
        }
        evidence_json, retirement_json = frozen_json(evidence_of, retirement_of)
        derived = dict.fromkeys(fields) | {
            "kind": "observation",
            "table_name": acs,
            "s3_key": named["member"][0],
            "s3_version_id": named["member"][1],
            "manifest_key": named["manifest"][0],
            "manifest_version_id": named["manifest"][1],
            "manifest_evidence_json": evidence_json,
            "retirement_record_json": retirement_json,
        }
        stays_json, stays_retirement = frozen_json(
            {"capture_receipt": ("cms/hospitals/gone.json", "gone")}, {place: ("cms/hospitals/gone.json", "gone") for place in retirement}
        )
        outside = dict.fromkeys(fields) | {
            "kind": "observation",
            "table_name": "a_table_that_stays",
            "s3_key": "cms/hospitals/gone.csv",
            "s3_version_id": "gone",
            "manifest_evidence_json": stays_json,
            "retirement_record_json": stays_retirement,
        }
        # A frozen row of the table whose stored copy the cases check, naming no version: it adds no reference, so ipps counts only its copy, and it keeps the
        # refusal of a leaving table with stored copies and no file_metadata row from firing on the frozen rows.
        copied = dict.fromkeys(fields) | {"kind": "observation", "table_name": ipps}
        frame = spark.createDataFrame([tuple(item[field] for field in fields) for item in (row, derived, outside, copied)], bronze_metadata.SCHEMA)
        frame.writeTo("bronze.file_metadata").using("iceberg").createOrReplace()
        columns = [part.split(" ")[0] for part in bronze.COPIES_SCHEMA.split(", ")]
        copy = dict.fromkeys(columns) | {
            "table_name": ipps,
            "s3_key": named["removed"][0],
            "s3_version_id": copy_version,
            "manifest_key": named["broken"][0],
            "manifest_version_id": named["broken"][1],
        }
        spark.createDataFrame([tuple(copy[name] for name in columns)], bronze.COPIES_SCHEMA).writeTo("bronze.stored_copies").using("iceberg").createOrReplace()

    def answer(snapshot: int | None = None) -> dict[str, dict[str, int]]:
        return acceptance_report(spark, snapshot)

    def current_tables_head() -> int:
        """Record the head snapshot of the frozen rows, then leave only the table that stays, as the first bronze publish of the current tables does."""
        snapshot = int(spark.sql(bronze_metadata.REFS_SQL.format(namespace="bronze")).collect()[0]["snapshot_id"])
        spark.sql("DELETE FROM bronze.file_metadata WHERE table_name <> 'a_table_that_stays'")
        return snapshot

    def without(places: dict[str, tuple[str, str]], place: str) -> dict[str, tuple[str, str]]:
        return {**places, place: (places[place][0], "a_version_with_no_row")}

    results: dict[str, bool] = {}
    good = (named["document"][1], named["removed"][1], named["manifest"][1])
    freeze(*good)
    found = answer()
    results["source_objects_acceptance_answers_for_every_leaving_table"] = code == 0 and set(found) == {entry["table"] for entry in leaving}
    results["source_objects_acceptance_passes_when_every_referenced_version_has_a_row"] = (
        found.get(psi) == counted(3) and found.get(ipps) == counted(2) and sum(counts["missing"] for counts in found.values()) == 0
    )
    results["source_objects_acceptance_counts_every_version_the_json_columns_name"] = found.get(acs) == counted(9)
    freeze("a_version_with_no_row", named["removed"][1], named["manifest"][1])
    results["source_objects_acceptance_fails_on_a_missing_file_metadata_object"] = answer().get(psi) == counted(3, missing=1)
    freeze(named["document"][1], "a_version_with_no_row", named["manifest"][1])
    results["source_objects_acceptance_fails_on_a_missing_stored_copy"] = answer().get(ipps) == counted(2, missing=1)
    freeze(named["document"][1], named["removed"][1], "a_version_with_no_row")
    results["source_objects_acceptance_fails_on_a_missing_superseding_manifest"] = answer().get(psi) == counted(3, missing=1)
    for place, case in (("capture_receipt", "receipt_version"), ("capture_log", "second_evidence_version"), ("parent", "manifest_field_version")):
        freeze(*good, evidence_of=without(evidence, place))
        results[f"source_objects_acceptance_fails_on_a_missing_{case}"] = answer().get(acs) == counted(9, missing=1)
    for place in retirement:
        freeze(*good, retirement_of=without(retirement, place))
        results[f"source_objects_acceptance_fails_on_a_missing_{place}_version_of_the_retirement_record"] = answer().get(acs) == counted(9, missing=1)
    freeze(*good, evidence_of={}, retirement_of={})
    results["source_objects_acceptance_reads_rows_without_evidence_or_retirement"] = answer().get(acs) == counted(2)
    freeze(*good)
    with mock.patch.object(source_objects, "EVIDENCE_LIMIT", 2, create=True):
        results["source_objects_acceptance_fails_on_more_evidence_than_it_reads"] = answer().get(acs, {}).get("missing") == 1
    # The first bronze publish of the current tables leaves the frozen rows out of the file_metadata head; the acceptance reads them at a named snapshot.
    freeze(*good)
    frozen = current_tables_head()
    found = answer(frozen)
    results["source_objects_acceptance_reads_the_frozen_rows_at_a_named_snapshot"] = (
        found.get(psi) == counted(3) and found.get(acs) == counted(9) and found.get(ipps) == counted(2)
    )
    results["source_objects_acceptance_refuses_a_head_without_the_frozen_rows"] = answer().get(ipps, {}).get("missing") == 1
    freeze("a_version_with_no_row", named["removed"][1], named["manifest"][1])
    results["source_objects_acceptance_counts_a_missing_version_at_a_snapshot"] = answer(current_tables_head()).get(psi) == counted(3, missing=1)
    return results


def acceptance_option_scenarios() -> dict[str, bool]:
    """The ``--metadata-snapshot`` option of ``acceptance-sql``, which needs no Spark: a positive integer only, and it moves every ``file_metadata`` read (each
    column pair, each place of a retirement record, the evidence and the refusal of a table with copies and no metadata row) and never a ``stored_copies``
    read."""

    def printed(argv: list[str]) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            try:
                code = source_objects.main(argv)
            except SystemExit as stop:
                code = int(stop.code or 0)
        return code, out.getvalue()

    clause = " FOR VERSION AS OF 123"
    reads = len(source_objects.REFERENCES["file_metadata"]) + len(source_objects.RETIREMENT_PLACES) + 2
    code, text = printed(["acceptance-sql", "--metadata-snapshot", "123"])
    head_code, head = printed(["acceptance-sql"])
    refused = [printed(["acceptance-sql", "--metadata-snapshot", value])[0] for value in ("0", "-1", "abc", "1.5")]
    return {
        "source_objects_acceptance_option_reads_every_file_metadata_reference_at_the_snapshot": code == 0
        and text.count(clause) == reads
        and text.count(f".file_metadata{clause}") == text.count(".file_metadata") == reads
        and "stored_copies FOR" not in text,
        "source_objects_acceptance_option_leaves_the_head_query_unchanged": head_code == 0
        and "VERSION AS OF" not in head
        and head == source_objects.acceptance_sql() + "\n",
        "source_objects_acceptance_option_refuses_anything_but_a_positive_integer": code == 0 and all(value != 0 for value in refused),
    }


def late_link_scenarios(rig: Rig) -> dict[str, bool]:
    """Manifests listed before the object version they name. The object is linked by the run that first lists it, whether or not the manifest is read again."""
    results: dict[str, bool] = {}
    store = rig.store

    def later(label: str) -> tuple[str, str, bytes, Any]:
        """A payload version that exists with a known ID but that no listing returns until ``show`` puts it back."""
        data = f"a payload that arrives late: {label}".encode()
        key = f"bronze_objects/sha256/{digest_of(data)}"
        version = store.put(key, data)
        held, store.ordered = store.keys.pop(key), None
        return key, version, data, held

    def show(key: str, held: Any) -> None:
        store.keys[key], store.ordered = held, None

    def name(manifest_key: str, key: str, version: str, data: bytes) -> tuple[Any, ...]:
        return (digest_of(data), manifest_key, store.put(manifest_key, manifest_bytes([stored(key, version, data, ["late.bin"])])), "late.bin")

    def link(rows: dict[tuple[str, str], dict[str, Any]], key: str, version: str) -> tuple[Any, ...]:
        row = rows.get((key, version))
        return link_of(row) if row else ("absent",)

    key, version, data, held = later("payload on run 2")
    manifest_key = "cms/hospitals/manifests/release_date=2026-04-01/s4/general/manifest.json"
    wanted = name(manifest_key, key, version, data)
    code, _ = rig.run()
    first = rig.rows()
    results["source_objects_a_manifest_is_listed_before_the_object_it_names"] = code == 0 and (manifest_key, wanted[2]) in first and (key, version) not in first
    show(key, held)
    store.gets.clear()
    code, _ = rig.run()
    second = rig.rows()
    results["source_objects_a_late_object_is_linked_by_the_run_that_lists_it"] = code == 0 and link(second, key, version) == wanted
    results["source_objects_a_late_object_is_linked_without_reading_its_manifest_again"] = (manifest_key, wanted[2]) not in store.gets
    held_reference = json.loads(first[(manifest_key, wanted[2])].get("unlinked_json") or "null") if (manifest_key, wanted[2]) in first else None
    results["source_objects_a_manifests_row_holds_the_reference_until_it_is_linked"] = (
        held_reference == [[key, version, digest_of(data), "late.bin"]] and second[(manifest_key, wanted[2])]["unlinked_json"] is None
    )
    code, _ = rig.run()
    third = rig.rows()
    results["source_objects_a_late_link_stays_on_a_stable_run"] = code == 0 and link(third, key, version) == wanted
    code, _ = rig.run()
    fourth = rig.rows()
    results["source_objects_a_stable_run_after_a_late_link_changes_only_run_markers"] = code == 0 and without_run_markers(fourth) == without_run_markers(third)

    key, version, data, held = later("payload after an idle run and a reread")
    wanted = name("cms/ipps/manifests/release_date=2026-04-01/s5/files/manifest.json", key, version, data)
    codes = [rig.run()[0], rig.run()[0]]
    store.put("cms/ipps/datasets/files/another.csv", b"changes the manifest's prefix while the payload is still missing")
    codes.append(rig.run()[0])
    codes.append(rig.run()[0])
    show(key, held)
    codes.append(rig.run()[0])
    results["source_objects_a_reference_outlives_idle_runs_and_a_reread_of_its_manifest"] = codes == [0] * 5 and link(rig.rows(), key, version) == wanted

    key, version, data, held = later("payload listed while its manifest's root is not")
    wanted = name("raw/census/acs/manifests/capture_id=c2/acs5/manifest.json", key, version, data)
    code, _ = rig.run()
    show(key, held)
    root_code, _ = rig.run(raw=False)
    results["source_objects_a_late_object_is_linked_while_its_manifests_root_is_not_listed"] = (code, root_code) == (0, 0) and link(
        rig.rows(), key, version
    ) == wanted

    key, version, data, held = later("payload whose manifest is deleted first")
    gone = "cms/hospitals/manifests/release_date=2026-04-02/s6/general/manifest.json"
    wanted = name(gone, key, version, data)
    codes = [rig.run()[0]]
    store.purge(gone, wanted[2])
    codes.append(rig.run()[0])
    show(key, held)
    codes.append(rig.run()[0])
    results["source_objects_a_deleted_manifest_links_no_later_object"] = codes == [0] * 3 and link(rig.rows(), key, version) == (
        digest_of(data),
        None,
        None,
        None,
    )

    key, version, data, held = later("payload whose manifest is deleted before its root is left out")
    gone = "raw/census/acs/manifests/capture_id=c3/acs5/manifest.json"
    wanted = name(gone, key, version, data)
    codes = [rig.run()[0]]
    store.purge(gone, wanted[2])
    codes.append(rig.run()[0])
    show(key, held)
    codes.append(rig.run(raw=False)[0])
    results["source_objects_a_deleted_manifest_of_a_root_that_is_not_listed_links_nothing"] = codes == [0] * 3 and link(rig.rows(), key, version) == (
        digest_of(data),
        None,
        None,
        None,
    )

    key, version, data, held = later("payload whose manifest is deleted in the run that lists it")
    same = "cms/hospitals/manifests/release_date=2026-04-03/s7/general/manifest.json"
    wanted = name(same, key, version, data)
    codes = [rig.run()[0]]
    store.purge(same, wanted[2])
    show(key, held)
    codes.append(rig.run()[0])
    results["source_objects_a_manifest_deleted_in_the_same_run_links_nothing"] = codes == [0] * 2 and link(rig.rows(), key, version) == (
        digest_of(data),
        None,
        None,
        None,
    )
    return results


def retired_scenarios(rig: Rig) -> dict[str, bool]:
    """Versions that ``retired_objects.json`` records as removed from S3 on purpose, in the inventory and in the acceptance query."""
    results: dict[str, bool] = {}
    spark, store = rig.spark, rig.store
    listed_key = "cms/hospitals/datasets/general/release_date=2026-01-01/aaa/kept.csv"
    listed = (listed_key, store.put(listed_key, b"kept"))
    manifest_key = "cms/hospitals/manifests/release_date=2026-01-01/s1/general/manifest.json"
    manifest = (manifest_key, store.put(manifest_key, manifest_bytes([stored(*listed, b"kept")])))
    first_record = ("cms/ipps/datasets/files/duplicate.csv", "deleted_before_the_first_run", b"a duplicate")
    second_record = ("cms/hospitals/datasets/general/release_date=2025-01-01/bbb/private.csv", "also_deleted_before", b"a private file")
    rig.retire(first_record, second_record)

    def identity(record: tuple[str, str, bytes]) -> tuple[str, str]:
        return record[0], record[1]

    def retired_row(record: tuple[str, str, bytes], area: str, run: str) -> dict[str, Any]:
        row: dict[str, Any] = dict.fromkeys(
            (
                *("etag", "byte_count", "last_modified", "manifest_key", "manifest_version_id", "member_path"),
                *("first_listed_run", "last_listed_run", "absent_since_run", "listing_sha256", "unlinked_json"),
            )
        )
        row |= {"root": "", "area": area, "s3_key": record[0], "s3_version_id": record[1], "kind": "retired", "is_latest": False}
        return row | {"sha256": digest_of(record[2]), "retired_basis": BASIS, "retired_run": run}

    code, first = rig.run()
    rows = rig.rows() if code == 0 else {}
    results["source_objects_each_retired_record_is_a_row_of_kind_retired"] = (
        code == 0
        and set(rows) == {listed, manifest, identity(first_record), identity(second_record)}
        and rows[identity(first_record)] == retired_row(first_record, "cms/ipps", first)
        and rows[identity(second_record)] == retired_row(second_record, "cms/hospitals", first)
    )
    results["source_objects_a_listed_version_with_no_record_has_no_retirement"] = bool(rows) and all(
        (rows[found]["kind"], rows[found].get("retired_basis", "no column"), rows[found].get("retired_run", "no column")) == ("version", None, None)
        for found in (listed, manifest)
    )
    results["source_objects_retired_rows_are_in_the_first_commit"] = rig.snapshots() == 1

    store.gets.clear()
    code, _ = rig.run()
    again = rig.rows()
    results["source_objects_a_rerun_adds_no_retired_row"] = code == 0 and bool(rows) and set(again) == set(rows)
    results["source_objects_a_rerun_leaves_every_retired_row_as_it_is"] = (
        code == 0 and bool(rows) and all(again.get(identity(record)) == rows.get(identity(record)) is not None for record in (first_record, second_record))
    )
    results["source_objects_retired_rows_do_not_make_a_prefix_changed"] = code == 0 and store.gets == []

    third_record = ("census/acs/datasets/acs5/capture_id=c0/ddd/recorded_later.json", "recorded_after_the_first_run", b"recorded later")
    rig.retire(first_record, second_record, third_record)
    code, third = rig.run()
    grown = rig.rows()
    results["source_objects_a_new_record_adds_one_row_with_its_run"] = (
        code == 0 and set(grown) - set(again) == {identity(third_record)} and grown[identity(third_record)] == retired_row(third_record, "census/acs", third)
    )
    results["source_objects_an_earlier_record_keeps_the_run_that_first_loaded_it"] = (
        code == 0 and grown.get(identity(first_record), {}).get("retired_run") == first
    )

    doomed_key = "cms/ipps/datasets/files/retired_later.csv"
    doomed = (doomed_key, store.put(doomed_key, b"listed, then retired"))
    unrecorded_key = "cms/ipps/datasets/files/deleted_without_a_record.csv"
    unrecorded = (unrecorded_key, store.put(unrecorded_key, b"listed, then deleted by nobody knows what"))
    code, seen = rig.run()
    before = rig.rows()
    store.purge(*doomed)
    store.purge(*unrecorded)
    fourth_record = (*doomed, b"listed, then retired")
    rig.retire(first_record, second_record, third_record, fourth_record)
    code, gone = rig.run()
    after = rig.rows()
    wanted = before.get(doomed, {}) | {
        "kind": "retired",
        "is_latest": False,
        "absent_since_run": gone,
        "sha256": digest_of(b"listed, then retired"),
        "retired_basis": BASIS,
        "retired_run": gone,
    }
    results["source_objects_a_listed_version_that_is_deleted_and_recorded_becomes_retired"] = (
        code == 0 and doomed in before and after.get(doomed) == wanted and wanted["first_listed_run"] == seen
    )
    results["source_objects_a_deleted_version_with_no_record_is_absent_and_not_retired"] = (
        code == 0 and unrecorded in after and (after[unrecorded]["kind"], after[unrecorded]["absent_since_run"]) == ("version", gone)
    )
    code, _ = rig.run()
    results["source_objects_a_rerun_after_a_retirement_changes_no_retired_row"] = code == 0 and rig.rows().get(doomed) == wanted

    acs = "acs_derived"

    def reference(found: tuple[str, str]) -> dict[str, int] | None:
        """The acceptance counts of one leaving table whose one frozen row names ``found`` and a manifest version that is listed."""
        fields = bronze_metadata.FIELDS
        row = dict.fromkeys(fields) | {
            "kind": "observation",
            "table_name": acs,
            "s3_key": found[0],
            "s3_version_id": found[1],
            "manifest_key": manifest[0],
            "manifest_version_id": manifest[1],
        }
        spark.createDataFrame([tuple(row[field] for field in fields)], bronze_metadata.SCHEMA).writeTo("bronze.file_metadata").using(
            "iceberg"
        ).createOrReplace()
        columns = [part.split(" ")[0] for part in bronze.COPIES_SCHEMA.split(", ")]
        copy = dict.fromkeys(columns) | {"table_name": "a_table_that_stays", "s3_key": "unused", "s3_version_id": "unused"}
        spark.createDataFrame([tuple(copy[name] for name in columns)], bronze.COPIES_SCHEMA).writeTo("bronze.stored_copies").using("iceberg").createOrReplace()
        return acceptance_report(spark).get(acs)

    results["source_objects_acceptance_counts_a_listed_version_as_present"] = reference(listed) == counted(2)
    results["source_objects_acceptance_passes_a_version_retired_before_the_first_run"] = reference(identity(first_record)) == counted(2, retired=1)
    results["source_objects_acceptance_passes_a_version_retired_after_it_was_listed"] = reference(doomed) == counted(2, retired=1)
    results["source_objects_acceptance_fails_on_a_missing_version_with_no_record"] = reference(
        ("cms/hospitals/never_stored.csv", "no_record_and_no_version")
    ) == counted(2, missing=1)
    results["source_objects_acceptance_fails_on_a_deleted_version_with_no_record"] = reference(unrecorded) == counted(2, missing=1)

    held, snapshots, writes = rig.rows(), rig.snapshots(), rig.glue.writes
    rig.retire(first_record, second_record, third_record, fourth_record, (*listed, b"kept"))
    code, _ = rig.run()
    results["source_objects_a_retired_record_that_is_still_listed_fails_the_run"] = (
        code == 1 and listed[0] in rig.output and listed[1] in rig.output and "still listed" in rig.output
    )
    results["source_objects_a_retired_record_that_is_still_listed_commits_nothing"] = (
        code == 1 and rig.rows() == held and rig.snapshots() == snapshots and rig.glue.writes == writes
    )
    code, _ = rig.run("bronze_e2e")
    results["source_objects_a_retired_record_that_is_still_listed_creates_no_table"] = code == 1 and not spark.catalog.tableExists("bronze_e2e.source_objects")

    rig.retire(first_record, ("a_collection_nobody_lists/x.csv", "unchecked", b"unchecked"))
    code, _ = rig.run()
    results["source_objects_a_retired_record_under_no_listed_prefix_fails_the_run"] = code == 1 and "a_collection_nobody_lists/x.csv" in rig.output
    results["source_objects_a_retired_record_under_no_listed_prefix_commits_nothing"] = (
        code == 1 and rig.rows() == held and rig.snapshots() == snapshots and rig.glue.writes == writes
    )

    recorded = json.loads(COMMITTED_RETIREMENTS.read_text())
    rig.retired = COMMITTED_RETIREMENTS
    code, _ = rig.run("bronze_e2e")
    loaded = {
        found: (row["sha256"], row.get("retired_basis")) for found, row in (rig.rows("bronze_e2e") if code == 0 else {}).items() if row["kind"] == "retired"
    }
    results["source_objects_every_record_of_the_committed_retirement_file_is_loaded"] = bool(loaded) and loaded == {
        (record["key"], record["version_id"]): (record["sha256"], recorded["basis"]) for record in recorded["objects"]
    }
    return results


def retired_link_scenarios(rig: Rig) -> dict[str, bool]:
    """A recorded retirement that a listed manifest names, which is what the retirement file is built from. The retired row takes the manifest's link, whichever
    of the manifest, the record and the row came first, and keeps the first link it took."""
    results: dict[str, bool] = {}
    store = rig.store
    records: list[tuple[str, str, bytes]] = []

    def record(key: str, version: str, data: bytes) -> None:
        records.append((key, version, data))
        rig.retire(*records)

    def manifest(snapshot: str, objects: list[dict[str, Any]], version: str = "") -> tuple[str, str]:
        key = f"cms/hospitals/manifests/release_date=2026-01-01/{snapshot}/general/manifest.json"
        return key, store.put(key, manifest_bytes(objects), version)

    def retirement(rows: dict[tuple[str, str], dict[str, Any]], key: str, version: str) -> tuple[Any, ...]:
        row = rows.get((key, version))
        return (row["kind"], *link_of(row)) if row else ("absent",)

    def waiting(rows: dict[tuple[str, str], dict[str, Any]], identity: tuple[str, str]) -> Any:
        row = rows.get(identity)
        return json.loads(row["unlinked_json"] or "null") if row else "absent"

    folder = "cms/hospitals/datasets/general/release_date=2026-01-01"
    csv, data = f"{folder}/aaa/private.csv", b"a private csv"
    unknown = (f"{folder}/bbb/never_stored.csv", "no_record_and_no_version")
    record(csv, "csv-v1", data)
    first_manifest = manifest("s5", [stored(csv, "csv-v1", data, ["outer.zip", "private.csv"]), stored(*unknown, b"unknown", ["unknown.csv"])], "m-v1")
    code, loaded = rig.run()
    rows = rig.rows() if code == 0 else {}
    wanted = ("retired", digest_of(data), *first_manifest, "outer.zip!private.csv")
    results["source_objects_a_retired_version_a_listed_manifest_names_takes_its_link"] = code == 0 and retirement(rows, csv, "csv-v1") == wanted
    results["source_objects_the_retired_link_is_in_the_commit_that_adds_the_row"] = rig.snapshots() == 1 and retirement(rows, csv, "csv-v1") == wanted
    results["source_objects_a_linked_retired_version_leaves_unlinked_json_and_an_unknown_one_stays"] = waiting(rows, first_manifest) == [
        [*unknown, digest_of(b"unknown"), "unknown.csv"]
    ]

    code, _ = rig.run()
    again = rig.rows()
    results["source_objects_a_rerun_keeps_a_retired_rows_link"] = (
        code == 0 and retirement(again, csv, "csv-v1") == wanted and without_run_markers(again) == without_run_markers(rows)
    )
    second_manifest = manifest("s0", [stored(csv, "csv-v1", data, ["other.csv"])])
    code, _ = rig.run()
    kept = rig.rows()
    results["source_objects_a_second_manifest_does_not_move_a_retired_rows_link"] = (
        code == 0 and retirement(kept, csv, "csv-v1") == wanted and waiting(kept, second_manifest) is None
    )

    held_key, held_data = f"{folder}/ccc/recorded_later.csv", b"recorded after its manifest was read"
    held_manifest = manifest("s6", [stored(held_key, "held-v1", held_data, ["held.csv"])])
    codes = [rig.run()[0]]
    before = rig.rows()
    record(held_key, "held-v1", held_data)
    store.gets.clear()
    code, _ = rig.run()
    codes.append(code)
    after = rig.rows()
    results["source_objects_a_record_added_after_its_manifest_was_read_takes_the_held_link"] = (
        codes == [0, 0] and store.gets == [] and retirement(after, held_key, "held-v1") == ("retired", digest_of(held_data), *held_manifest, "held.csv")
    )
    results["source_objects_a_record_added_after_its_manifest_was_read_clears_the_held_reference"] = (
        waiting(before, held_manifest) == [[held_key, "held-v1", digest_of(held_data), "held.csv"]] and waiting(after, held_manifest) is None
    )

    bare_key, bare_data = f"{folder}/ddd/retired_first.csv", b"retired before any manifest named it"
    record(bare_key, "bare-v1", bare_data)
    codes = [rig.run()[0]]
    bare = rig.rows().get((bare_key, "bare-v1"), {})
    bare_manifest = manifest("s7", [stored(bare_key, "bare-v1", bare_data, ["bare.csv"])])
    codes.append(rig.run()[0])
    filled = rig.rows()
    results["source_objects_a_manifest_that_arrives_after_a_retired_row_fills_only_its_link"] = (
        codes == [0, 0]
        and (bare.get("kind"), bare.get("manifest_key", "absent")) == ("retired", None)
        and filled.get((bare_key, "bare-v1")) == bare | {"manifest_key": bare_manifest[0], "manifest_version_id": bare_manifest[1], "member_path": "bare.csv"}
        and waiting(filled, bare_manifest) is None
    )

    listed_key, listed_data = f"{folder}/eee/listed_first.csv", b"listed with no link, then retired"
    listed_version = store.put(listed_key, listed_data)
    code, seen = rig.run()
    unlinked_row = rig.rows().get((listed_key, listed_version), {})
    store.purge(listed_key, listed_version)
    record(listed_key, listed_version, listed_data)
    listed_manifest = manifest("s8", [stored(listed_key, listed_version, listed_data, ["listed.csv"])])
    gone_code, gone = rig.run()
    changed = rig.rows()
    results["source_objects_a_listed_row_that_becomes_retired_takes_the_link_in_that_commit"] = (
        (code, gone_code) == (0, 0)
        and (unlinked_row.get("kind"), unlinked_row.get("manifest_key", "absent"), unlinked_row.get("first_listed_run")) == ("version", None, seen)
        and retirement(changed, listed_key, listed_version) == ("retired", digest_of(listed_data), *listed_manifest, "listed.csv")
        and changed[(listed_key, listed_version)]["retired_run"] == gone
        and waiting(changed, listed_manifest) is None
    )
    results["source_objects_retirement_run_of_a_linked_row_is_the_run_that_loaded_it"] = changed.get((csv, "csv-v1"), {}).get("retired_run") == loaded
    return results


def scenarios(spark: Any, warehouse: Path) -> dict[str, bool]:
    """Every case, in one bucket and the catalog of ``spark`` whose warehouse folder is ``warehouse``. The two namespaces the job writes start empty."""

    def clear() -> None:
        for name in ("bronze.source_objects", "bronze_e2e.source_objects", "bronze.file_metadata", "bronze.stored_copies"):
            spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")

    clear()
    results: dict[str, bool] = {}
    try:
        with LoopbackS3() as store:
            named = seed(store)
            rig = Rig(spark, warehouse, store)
            results.update(listing_scenarios(rig, named))
            results.update(refusal_scenarios(rig, named))
            results.update(mirror_scenarios(rig))
            results.update(acceptance_scenarios(rig, named))
            results.update(acceptance_option_scenarios())
            results.update(late_link_scenarios(rig))
        clear()
        with LoopbackS3() as store:
            results.update(retired_scenarios(Rig(spark, warehouse, store)))
        clear()
        with LoopbackS3() as store:
            results.update(retired_link_scenarios(Rig(spark, warehouse, store)))
    finally:
        clear()
    return results


def fill(store: LoopbackS3, counts: dict[str, int]) -> int:
    """A bucket with the given number of versions under each prefix. Below a collection, one version in four is a manifest that names two of the others, which
    is an assumption of the timing and not a measured share. Returns the number of manifest versions."""
    manifests = 0
    for prefix, total in counts.items():
        if prefix.endswith("ingestion_units/"):
            for index in range(total):
                store.put(f"{prefix}unit/{index:06d}.json", b"{}")
            continue
        named: list[dict[str, Any]] = []
        for index in range(total):
            if index % 4 == 3:
                store.put(f"{prefix}manifests/release_date=2026-01-01/s{index:06d}/d/manifest.json", manifest_bytes(named))
                manifests, named = manifests + 1, []
            elif index % 4 == 2:
                store.put(f"{prefix}manifests/release_date=2026-01-01/s{index:06d}/d/receipt.json", b"{}")
            else:
                key, data = f"{prefix}datasets/d/release_date=2026-01-01/{index:06d}/file.csv", str(index).encode()
                named.append(stored(key, store.put(key, data), data, ["archive.zip", "file.csv"]))
    return manifests


def timing(measured: Path, latency_ms: float) -> int:
    """Time a bootstrap and a rerun of the job on a bucket of the measured size, with the time of each part."""
    rows = [line.split("\t") for line in measured.read_text().splitlines()]
    counts = {cells[0]: int(cells[1]) for cells in rows if cells[0].endswith("/")}
    parts: dict[str, float] = {}

    def timed(label: str, work: Any) -> Any:
        def run(*arguments: Any, **keywords: Any) -> Any:
            started = time.monotonic()
            try:
                return work(*arguments, **keywords)
            finally:
                parts[label] = parts.get(label, 0.0) + time.monotonic() - started

        return run

    patches = {"list_prefix": "listing", "read_manifests": "manifest_reads", "commit": "commit", "register": "mirror_stand_in"}
    with throwaway() as (spark, warehouse), LoopbackS3(page_size=1000) as store, contextlib.ExitStack() as stack:
        manifests = fill(store, counts)
        store.latency = latency_ms / 1000
        for name, label in patches.items():
            stack.enter_context(mock.patch.object(source_objects, name, timed(label, getattr(source_objects, name))))
        rig = Rig(spark, warehouse, store)
        sys.stdout.write(
            f"versions {sum(counts.values())}, prefixes with versions {len(counts)}, "
            f"manifest versions {manifests}, added latency per S3 request {latency_ms:g} ms\n"
        )
        for label in ("bootstrap", "rerun_unchanged"):
            parts.clear()
            store.pages.clear()
            store.gets.clear()
            started = time.monotonic()
            code, _ = rig.run()
            seconds = time.monotonic() - started
            if code:
                sys.stdout.write(rig.output)
                return 1
            split = ", ".join(f"{part} {spent:.1f} s" for part, spent in parts.items())
            sys.stdout.write(f"{label}: total {seconds:.1f} s ({split}); list pages {len(store.pages)}, manifest reads {len(store.gets)}\n")
        present = len(rig.rows())
        sys.stdout.write(f"rows after both runs {present}, snapshots {rig.snapshots()}\n")
        return 0 if present == sum(counts.values()) else 1


@contextlib.contextmanager
def throwaway() -> Iterator[tuple[Any, Path]]:
    root = Path(tempfile.mkdtemp(prefix="source_objects_e2e_"))
    spark = spark_session("source-objects-e2e", warehouse=root / "warehouse")
    try:
        yield spark, root / "warehouse"
    finally:
        spark.stop()
        shutil.rmtree(root, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--time", type=Path, help="time a bootstrap and a rerun at the size of this measured version count file instead of running the cases")
    parser.add_argument("--latency-ms", type=float, default=0.0, help="with --time: the delay added to each S3 request")
    args = parser.parse_args(argv)
    if args.time is not None:
        return timing(args.time, args.latency_ms)
    with throwaway() as (spark, warehouse):
        results = scenarios(spark, warehouse)
    for name, passed in results.items():
        sys.stdout.write(f"{'PASS' if passed else 'FAIL'} {name}\n")
    sys.stdout.write(f"{sum(results.values())} of {len(results)} scenarios passed\n")
    return 0 if results and all(results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
