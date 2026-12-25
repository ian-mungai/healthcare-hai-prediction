"""The inventory of every captured object: ``bronze.source_objects``, one row per S3 object version, delete marker or recorded retirement.

    python -m scripts.lakehouse.source_objects inventory --run <bronze run ID> [--namespace bronze|bronze_e2e] [--bucket NAME]
    python -m scripts.lakehouse.source_objects acceptance-sql [--metadata-snapshot <file_metadata snapshot ID>]

The ECS task starts it through ``scripts.lakehouse.source_objects_run``, which adds the startup check and the engine limits of the task, as ``bronze_run`` does
for ``bronze``.

``inventory`` is the job of the bronze DAG step ``source_objects``, between the stage job and the bronze load, under the run's bronze ID and the bronze task
role. It lists every version and delete marker of each prefix of ``prefixes`` in key order, links the objects that a capture manifest names and commits the
result as one Iceberg snapshot: the first run creates the table with its rows and every later run is one ``MERGE`` on ``(s3_key, s3_version_id)``. Everything is
read before the first write, so a run that fails while it lists or reads a manifest commits nothing.

The prefixes are all 40 captured collections: those of the bronze table map and the four whose tables all left it. Those four stay listed, and the bronze role
keeps list and manifest version reads on them alone, because Registry Q4 (owner, Nov 18 2026) requires the inventory to hold every captured object, including
those of the tables that left bronze.

A row is never deleted. A version that a listing of its root and area no longer returns gets ``absent_since_run``, the first run that did not see it; a root
that the run does not list (``raw/`` without its read grant) is left as it is. A rerun on an unchanged bucket moves ``last_listed_run`` and nothing else.
``listing_sha256`` is ``version_listing.canonical_digest`` of the row's prefix. A prefix whose digest is the committed one gets no manifest read; a prefix that
changed has all its manifest versions read. An object version that a manifest names and that the run neither lists nor holds a retirement record for is kept in
``unlinked_json`` on the manifest version's row, in the same commit, so the run that first lists or records the object links it whichever prefix changed. A
manifest version that is no longer listed links nothing. An object, listed or retired, keeps the first manifest that linked it.

Every record of ``config/lakehouse/retired_objects.json``, a version removed from S3 on purpose, is a row of kind ``retired`` with the record's SHA-256, the
file's ``basis`` and ``retired_run``, the run that first loaded it. It joins the same ``MERGE``: a version the table already holds becomes ``retired`` and keeps
its listing columns, and a row that is already ``retired`` changes only to take its first manifest link. A record whose version a listing still returns, or
whose key is under no prefix the run lists, fails the run.

After the commit of a real run the table is registered in the bronze Glue database (``glue_mirror.mirror``) and the registration is read back
(``glue_mirror.check``). A registration that does not point at the metadata file of the committed snapshot fails the run; the next run registers again.

``acceptance-sql`` prints the query of the live acceptance, in SQL that Spark and Athena both accept: for each table of
``config/lakehouse/bronze_leaving_scope.json`` the number of key and version pairs that its frozen ``file_metadata`` and ``stored_copies`` rows reference, in
their columns and inside ``manifest_evidence_json`` and ``retirement_record_json`` (``referenced``), split into those the inventory holds as stored
(``present``), those it holds as ``retired`` and those that have no inventory row or were deleted with no retirement record (``missing``). It passes when
``missing`` is 0 in every row.

The first bronze publish that keeps to the current table map leaves the frozen ``file_metadata`` rows out of the head; the earlier snapshots keep them, and the
``stored_copies`` rows stay at the head. ``--metadata-snapshot`` names the ``file_metadata`` snapshot to read: the last one before that publish, which the live
run records with the acceptance counts before that publish. With it, every ``file_metadata`` read of the query is ``FOR VERSION AS OF`` that snapshot and the
``stored_copies`` read stays at the head. A leaving table with ``stored_copies`` rows and no ``file_metadata`` row in the snapshot read counts as one missing
reference, so a run that reads a head without the frozen rows fails instead of passing on the copies alone.
"""

from __future__ import annotations

import argparse
import heapq
import json
import os
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from typing import Any

from scripts import s3_listing
from scripts.command_flags import Once
from scripts.lakehouse import bronze, glue_mirror, version_listing
from scripts.lakehouse.bronze_dispatch import NAMESPACES

PHASE = "inventory"
TABLE = "source_objects"
REAL_NAMESPACE = NAMESPACES["real"][0]
PAYLOAD_AREA = "bronze_objects"
PAYLOAD_PREFIX = f"{PAYLOAD_AREA}/sha256/"
SHA256 = re.compile(r"[a-f0-9]{64}")
AREA = re.compile(r"[a-z0-9_]+(?:/[a-z0-9_]+)?")
# The deadline of one listing page, request and answer together. The client's own read timeout starts again with every byte of a slow answer.
PAGE_SECONDS = 60.0
# A listing that does not end within this many pages is refused: S3 answers up to 1,000 entries a page and the whole bucket measured 102 pages on Dec 16 2026.
LIST_PAGES = 20_000
CONNECT_SECONDS = 5
READ_SECONDS = 30
CALL_ATTEMPTS = 3
MANIFEST_READERS = 16
FIELDS = (
    ("root", "STRING"),
    ("area", "STRING"),
    ("s3_key", "STRING"),
    ("s3_version_id", "STRING"),
    ("kind", "STRING"),
    ("etag", "STRING"),
    ("byte_count", "BIGINT"),
    ("last_modified", "TIMESTAMP"),
    ("is_latest", "BOOLEAN"),
    ("sha256", "STRING"),
    ("manifest_key", "STRING"),
    ("manifest_version_id", "STRING"),
    ("member_path", "STRING"),
    ("first_listed_run", "STRING"),
    ("last_listed_run", "STRING"),
    ("absent_since_run", "STRING"),
    ("listing_sha256", "STRING"),
    ("unlinked_json", "STRING"),
    ("retired_basis", "STRING"),
    ("retired_run", "STRING"),
)
RETIRED_KIND = "retired"
SCHEMA = ", ".join(f"{name} {kind}" for name, kind in FIELDS)
VIEW = "source_objects_listing"
# An object keeps the manifest that linked it first, with that manifest's SHA-256 and member path. Only a row with no manifest yet takes the listing's link.
# A retirement record changes a listed row once. Afterwards it matches only while the retired row has no manifest link and a manifest of the run names it.
MERGE = """MERGE INTO {table} t USING {view} s ON t.s3_key = s.s3_key AND t.s3_version_id = s.s3_version_id
WHEN MATCHED AND s.kind = '{retired}' AND t.kind <> '{retired}' THEN UPDATE SET
    t.kind = s.kind,
    t.is_latest = false,
    t.absent_since_run = coalesce(t.absent_since_run, '{run}'),
    t.sha256 = coalesce(t.sha256, s.sha256),
    t.manifest_key = coalesce(t.manifest_key, s.manifest_key),
    t.manifest_version_id = CASE WHEN t.manifest_key IS NULL THEN s.manifest_version_id ELSE t.manifest_version_id END,
    t.member_path = CASE WHEN t.manifest_key IS NULL THEN s.member_path ELSE t.member_path END,
    t.retired_basis = s.retired_basis,
    t.retired_run = s.retired_run
WHEN MATCHED AND s.kind = '{retired}' AND t.kind = '{retired}' AND t.manifest_key IS NULL AND s.manifest_key IS NOT NULL THEN UPDATE SET
    t.manifest_key = s.manifest_key,
    t.manifest_version_id = s.manifest_version_id,
    t.member_path = s.member_path
WHEN MATCHED AND s.kind <> '{retired}' THEN UPDATE SET
    t.is_latest = s.is_latest,
    t.last_listed_run = s.last_listed_run,
    t.listing_sha256 = s.listing_sha256,
    t.unlinked_json = s.unlinked_json,
    t.absent_since_run = NULL,
    t.sha256 = CASE WHEN t.manifest_key IS NULL THEN coalesce(s.sha256, t.sha256) ELSE t.sha256 END,
    t.manifest_key = coalesce(t.manifest_key, s.manifest_key),
    t.manifest_version_id = CASE WHEN t.manifest_key IS NULL THEN s.manifest_version_id ELSE t.manifest_version_id END,
    t.member_path = CASE WHEN t.manifest_key IS NULL THEN s.member_path ELSE t.member_path END
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.absent_since_run IS NULL AND concat(t.root, '|', t.area) IN ({listed})
THEN UPDATE SET t.absent_since_run = '{run}', t.is_latest = false"""
# Every column pair of the frozen rows that names one stored version: the object itself and each manifest the row names.
REFERENCES = {
    "file_metadata": (
        ("s3_key", "s3_version_id"),
        ("manifest_key", "manifest_version_id"),
        ("superseded_by_manifest_key", "superseded_by_manifest_version_id"),
        ("canonical_superseding_manifest_key", "canonical_superseding_manifest_version_id"),
    ),
    "stored_copies": (("s3_key", "s3_version_id"), ("manifest_key", "manifest_version_id")),
}
REFERENCE = "SELECT table_name, {key} AS s3_key, {version} AS s3_version_id FROM {namespace}.{table}{at} WHERE {key} IS NOT NULL"
# The time travel clause of the ``file_metadata`` reads, which Spark and Athena both accept; empty at the head.
METADATA_AT = " FOR VERSION AS OF {snapshot}"
# The JSON columns are read with regular expressions, the one reading Spark and Athena share. Bronze writes them with sorted keys, so inside one JSON object
# "key" comes before "version_id" and no brace lies between them. The patterns hold no backslash, which the two engines read differently in a string literal;
# a value with an escaped character therefore matches no inventory row and counts as missing.
EVIDENCE_PAIR = '"key": "([^"]*)"[^{{}}]*"version_id": "([^"]*)"'
# The versions a retirement audit names: the retired object, the record that replaced it, the replacement and the manifest that lists the replacement.
RETIREMENT_PLACES = ("", "record_", "replacement_", "replacement_manifest_")
RETIREMENT_VALUE = """nullif(regexp_extract(retirement_record_json, '"{field}": "([^"]*)"', 1), '')"""
RETIREMENT_REFERENCE = """SELECT table_name, {key}, {version} FROM {namespace}.file_metadata{at} WHERE {key} IS NOT NULL"""
EVIDENCE_REFERENCE = """SELECT table_name, element_at(evidence_keys, slot.n), element_at(evidence_versions, slot.n)
FROM evidence JOIN slot ON slot.n <= cardinality(evidence_keys)"""
# A manifest with more evidence objects than the query has slots for is counted as one missing reference, never read in part.
EVIDENCE_LIMIT = 10_000
EVIDENCE_REFUSAL = """SELECT table_name, 'more evidence objects than the acceptance query reads', '' FROM evidence WHERE cardinality(evidence_keys) > {limit}"""
# A leaving table with stored copies and no file_metadata row in the snapshot read is counted as one missing reference: its frozen rows were not read.
METADATA_REFUSAL = """SELECT DISTINCT copies.table_name, 'stored copies and no file_metadata row in the snapshot read', ''
FROM {namespace}.stored_copies AS copies
WHERE copies.table_name IN (SELECT table_name FROM leaving)
    AND NOT EXISTS (SELECT 1 FROM {namespace}.file_metadata{at} AS metadata WHERE metadata.table_name = copies.table_name)"""
ACCEPTANCE = """WITH leaving AS (SELECT table_name FROM (VALUES {tables}) AS listed (table_name)),
digit AS (SELECT d FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) AS digits (d)),
slot AS (
SELECT n FROM (SELECT 1 + a.d + 10 * b.d + 100 * c.d + 1000 * e.d AS n FROM digit a CROSS JOIN digit b CROSS JOIN digit c CROSS JOIN digit e) AS numbered
WHERE n <= {limit}
),
evidence AS (
SELECT DISTINCT table_name,
    regexp_extract_all(manifest_evidence_json, '{pair}', 1) AS evidence_keys,
    regexp_extract_all(manifest_evidence_json, '{pair}', 2) AS evidence_versions
FROM {namespace}.file_metadata{at}
WHERE manifest_evidence_json IS NOT NULL AND table_name IN (SELECT table_name FROM leaving)
),
referenced AS (
{references}
)
SELECT leaving.table_name,
    count(referenced.s3_key) AS referenced,
    count_if(referenced.s3_key IS NOT NULL AND inventory.kind <> '{retired}' AND inventory.absent_since_run IS NULL) AS present,
    count_if(referenced.s3_key IS NOT NULL AND inventory.kind = '{retired}') AS retired,
    count_if(referenced.s3_key IS NOT NULL
        AND (inventory.s3_key IS NULL OR inventory.kind <> '{retired}' AND inventory.absent_since_run IS NOT NULL)) AS missing
FROM leaving
LEFT JOIN referenced ON referenced.table_name = leaving.table_name
LEFT JOIN {namespace}.{table} AS inventory ON inventory.s3_key = referenced.s3_key AND inventory.s3_version_id = referenced.s3_version_id
GROUP BY leaving.table_name
ORDER BY missing DESC, leaving.table_name"""


class InventoryError(RuntimeError):
    """The inventory cannot be listed, linked, committed or registered; the message says which."""


@dataclass(frozen=True)
class Prefix:
    root: str
    area: str
    prefix: str


@dataclass(frozen=True)
class Entry:
    place: Prefix
    kind: str
    key: str
    version: str
    etag: str
    size: int
    last_modified: datetime
    is_latest: bool


# What a manifest says about one object version: its SHA-256, the manifest's key and version, and the member path when the manifest names one.
Link = tuple[str | None, str, str, str | None]


def prefixes() -> list[Prefix]:
    """Every prefix the inventory lists, at each root the task may read.

    The collections are those of the table map and those of the tables that left the bronze scope, whose objects stay stored. The content-addressed payloads
    come last: a payload is stored before the manifest that names it, so every manifest listed before them names a payload that their listing returns.
    """
    roots = bronze.read_roots()
    leaving = json.loads(bronze.LEAVING.read_text())["tables"]
    collections = sorted({entry["collection"] for entry in (*bronze.load_table_map(bronze.TABLE_MAP)["tables"], *leaving)})
    found = [Prefix(root, collection, f"{root}{collection}/") for collection in collections for root in roots]
    found += [Prefix(root, folder.rstrip("/"), f"{root}{folder}") for root in roots if root == bronze.RAW_ROOT for folder in bronze.RECORD_FOLDERS]
    found += [Prefix(root, PAYLOAD_AREA, f"{root}{PAYLOAD_PREFIX}") for root in roots]
    if unsafe := sorted({place.area for place in found if not AREA.fullmatch(place.area)}):
        raise InventoryError(f"{unsafe[0]!r} is not a plain collection or folder name")
    return found


def client_config() -> Any:
    from botocore.config import Config

    return Config(
        connect_timeout=CONNECT_SECONDS,
        read_timeout=READ_SECONDS,
        max_pool_connections=MANIFEST_READERS,
        retries={"total_max_attempts": CALL_ATTEMPTS, "mode": "standard"},
    )


def list_prefix(client: Any, bucket: str, place: Prefix, page_seconds: float) -> tuple[list[Entry], str]:
    """Every version and delete marker under one prefix, and the canonical digest of that listing.

    A page answers versions and delete markers in two lists, each in key order; they are merged and never sorted, so a listing that is not in key order reaches
    ``version_listing.canonical_digest`` as it came and is refused there.
    """
    entries: list[Entry] = []
    markers: dict[str, str] = {}
    seen: list[dict[str, str]] = []
    for _ in range(LIST_PAGES):
        budget = glue_mirror.Budget(page_seconds)
        try:
            page = budget.run(f"a listing page of {place.prefix}", partial(client.list_object_versions, Bucket=bucket, Prefix=place.prefix, **markers))
        except glue_mirror.MirrorDeadline:
            raise InventoryError(f"{place.prefix}: a listing page passed its deadline of {page_seconds:g} seconds") from None
        except Exception as error:
            raise InventoryError(f"{place.prefix}: the version listing failed: {glue_mirror.explain(error, 'S3')}") from error
        versions = [("V", item) for item in page.get("Versions", [])]
        deleted = [("D", item) for item in page.get("DeleteMarkers", [])]
        for kind, item in heapq.merge(versions, deleted, key=lambda found: str(found[1]["Key"])):
            entries.append(
                Entry(place, kind, item["Key"], item["VersionId"], item.get("ETag", ""), int(item.get("Size", 0)), item["LastModified"], bool(item["IsLatest"]))
            )
        following = s3_listing.following(page, s3_listing.VERSIONS, lambda reason: InventoryError(f"{place.prefix}: {reason}"))
        if following is None:
            break
        if following == markers:
            raise InventoryError(f"{place.prefix}: the version listing answered the same page marker twice")
        if following in seen:
            raise InventoryError(f"{place.prefix}: {s3_listing.REPEATED}")
        seen.append(following)
        markers = following
    else:
        raise InventoryError(f"{place.prefix}: the version listing is larger than {LIST_PAGES} pages")
    try:
        digest = version_listing.canonical_digest(place.prefix, ((entry.kind, entry.key, entry.version, entry.etag, entry.size) for entry in entries))
    except ValueError as error:
        raise InventoryError(f"{place.prefix}: {error}") from None
    return entries, str(digest["sha256"])


def is_manifest(entry: Entry) -> bool:
    """Whether the entry is a capture manifest version, as bronze reads them: a ``manifest.json`` below the ``manifests`` folder of a collection."""
    return entry.kind == "V" and entry.key.startswith(f"{entry.place.prefix}manifests/") and entry.key.endswith("/manifest.json")


def read_manifests(client: Any, bucket: str, manifests: Sequence[Entry]) -> list[bytes]:
    """The bytes of each manifest version, in the given order. A read that fails fails the run and no further read starts."""

    def one(entry: Entry) -> bytes:
        try:
            return bytes(client.get_object(Bucket=bucket, Key=entry.key, VersionId=entry.version)["Body"].read())
        except Exception as error:
            raise InventoryError(f"{entry.key} (version {entry.version}): the manifest cannot be read: {glue_mirror.explain(error, 'S3')}") from error

    pool = ThreadPoolExecutor(max_workers=MANIFEST_READERS)
    try:
        return list(pool.map(one, manifests))
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def named_objects(manifest: Entry, raw: bytes, listed: Iterable[Entry]) -> list[tuple[tuple[str, str], Link]] | None:
    """The object versions one manifest version names, each with its link, or None for bytes that are no JSON object.

    A storage manifest names each object by key and version. A single-document manifest names its document by SHA-256, and the document is the one current
    version under the collection with that SHA-256 as a path segment (the rule of ``bronze.single_document``).
    """
    try:
        document = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(document, dict):
        return None
    if "objects" not in document:
        digest = document.get("sha256")
        if not set(document) >= bronze.SINGLE_DOCUMENT or not isinstance(digest, str) or not SHA256.fullmatch(digest):
            return []
        found = [
            entry
            for entry in listed
            if entry.place == manifest.place and entry.kind == "V" and entry.is_latest and f"/{digest}/" in entry.key and "/manifests/" not in entry.key
        ]
        return [((found[0].key, found[0].version), (digest, manifest.key, manifest.version, None))] if len(found) == 1 else []
    objects = document["objects"]
    if not isinstance(objects, list):
        return None
    links: list[tuple[tuple[str, str], Link]] = []
    for stored in objects:
        target = stored.get("object") if isinstance(stored, Mapping) else None
        if not isinstance(target, Mapping):
            continue
        key, version, digest = target.get("key"), target.get("version_id"), target.get("sha256")
        if not (isinstance(key, str) and isinstance(version, str)):
            continue
        chain = stored.get("member_chain")
        path = "!".join(chain) if isinstance(chain, list) and chain and all(isinstance(part, str) for part in chain) else None
        links.append(((key, version), (digest if isinstance(digest, str) and SHA256.fullmatch(digest) else None, manifest.key, manifest.version, path)))
    return links


def payload_digest(entry: Entry) -> str | None:
    name = entry.key[len(entry.place.prefix) :]
    return name if entry.kind == "V" and entry.place.area == PAYLOAD_AREA and SHA256.fullmatch(name) else None


def committed_digests(spark: Any, table: str) -> dict[tuple[str, str], set[str]]:
    """The listing digests that the committed table holds for the present rows of each root and area."""
    found: dict[tuple[str, str], set[str]] = {}
    for row in spark.table(table).where(f"absent_since_run IS NULL AND kind <> '{RETIRED_KIND}'").select("root", "area", "listing_sha256").distinct().collect():
        found.setdefault((row["root"], row["area"]), set()).add(row["listing_sha256"])
    return found


def committed_unlinked(spark: Any, table: str) -> dict[tuple[str, str], str]:
    """For each present manifest version that named object versions no run has listed yet: those references, as the table holds them."""
    rows = spark.table(table).where("absent_since_run IS NULL AND unlinked_json IS NOT NULL").select("s3_key", "s3_version_id", "unlinked_json").collect()
    return {(row["s3_key"], row["s3_version_id"]): row["unlinked_json"] for row in rows}


def retired_rows(run: str, places: Sequence[Prefix], listed: set[tuple[str, str]]) -> list[dict[str, Any]]:
    """The row values of each recorded retirement, without a manifest link, refusing a record whose version is listed or could not have been listed."""
    checksums = bronze.load_retired(bronze.RETIRED).checksums
    basis = str(json.loads(bronze.RETIRED.read_text())["basis"])
    if still := sorted(listed & checksums.keys()):
        key, version = still[0]
        others = f" ({len(still) - 1} more records are in the same state)" if len(still) > 1 else ""
        raise InventoryError(f"{key} (version {version}) is recorded as retired and is still listed in S3{others}: the record and the bucket disagree")
    rows: list[dict[str, Any]] = []
    for (key, version), sha256 in checksums.items():
        place = next((place for place in places if key.startswith(place.prefix)), None)
        if place is None:
            raise InventoryError(
                f"{key} (version {version}) is recorded as retired and is under no prefix this run lists, so the run cannot tell that it is gone"
            )
        values: dict[str, Any] = {"root": place.root, "area": place.area, "s3_key": key, "s3_version_id": version, "kind": RETIRED_KIND, "is_latest": False}
        rows.append(values | {"sha256": sha256, "retired_basis": basis, "retired_run": run})
    return rows


def listing_rows(
    client: Any,
    bucket: str,
    run: str,
    places: Sequence[Prefix],
    committed: Mapping[tuple[str, str], set[str]],
    unlinked: Mapping[tuple[str, str], str],
    page_seconds: float,
) -> tuple[list[tuple[Any, ...]], dict[str, int]]:
    """The rows of one listing of every prefix, with the links of the manifests read, and the counts of the report."""
    entries: list[Entry] = []
    digests: dict[tuple[str, str], str] = {}
    for place in places:
        found, digest = list_prefix(client, bucket, place, page_seconds)
        entries += found
        digests[(place.root, place.area)] = digest
    if not entries:
        raise InventoryError(f"the listing of {len(places)} prefixes returned no object version: refusing to mark the whole inventory absent")
    listed = {(entry.key, entry.version) for entry in entries}
    if len(listed) != len(entries):
        raise InventoryError("the listings returned one key and version twice")
    retirements = retired_rows(run, places, listed)
    known = listed | {(record["s3_key"], record["s3_version_id"]) for record in retirements}
    changed = {place for place, digest in digests.items() if committed.get(place) != {digest}}
    manifests = [entry for entry in entries if is_manifest(entry) and (entry.place.root, entry.place.area) in changed]
    named: dict[tuple[str, str], list[tuple[tuple[str, str], Link]]] = {}
    unreadable = 0
    for manifest, raw in zip(manifests, read_manifests(client, bucket, manifests), strict=True):
        found_names = named_objects(manifest, raw, entries)
        if found_names is None:
            unreadable += 1
        else:
            named[(manifest.key, manifest.version)] = found_names
    # The references an earlier run kept, of each manifest version that is not read again. One whose root and area this run lists without it is deleted.
    read = {(manifest.key, manifest.version) for manifest in manifests}
    for identity, held_json in unlinked.items():
        if identity in read or (identity not in listed and any(identity[0].startswith(place.prefix) for place in places)):
            continue
        named[identity] = [((key, version), (digest, *identity, path)) for key, version, digest, path in json.loads(held_json)]
    links: dict[tuple[str, str], Link] = {}
    waiting: dict[tuple[str, str], str] = {}
    for manifest_identity, references in named.items():
        unresolved = sorted({(key, version, link[0], link[3]) for (key, version), link in references if (key, version) not in known}, key=json.dumps)
        if unresolved:
            waiting[manifest_identity] = json.dumps(unresolved)
        for identity, link in references:
            held = links.get(identity)
            if held is None or (link[1], link[2], link[3] or "") < (held[1], held[2], held[3] or ""):
                links[identity] = link
    rows: list[tuple[Any, ...]] = []
    for entry in entries:
        sha256, manifest_key, manifest_version, member_path = links.get((entry.key, entry.version), (None, None, None, None))
        marker = entry.kind == "D"
        rows.append(
            (
                entry.place.root,
                entry.place.area,
                entry.key,
                entry.version,
                "delete_marker" if marker else "version",
                None if marker else entry.etag,
                None if marker else entry.size,
                entry.last_modified,
                entry.is_latest,
                payload_digest(entry) or sha256,
                manifest_key,
                manifest_version,
                member_path,
                run,
                run,
                None,
                digests[(entry.place.root, entry.place.area)],
                waiting.get((entry.key, entry.version)),
                None,
                None,
            )
        )
    for record in retirements:
        if retired_link := links.get((record["s3_key"], record["s3_version_id"])):
            record |= {"manifest_key": retired_link[1], "manifest_version_id": retired_link[2], "member_path": retired_link[3]}
        rows.append(tuple(record.get(name) for name, _ in FIELDS))
    counts = {"prefixes": len(places), "changed_prefixes": len(changed), "entries": len(entries), "retired_records": len(retirements)}
    counts |= {"delete_markers": sum(entry.kind == "D" for entry in entries), "manifests_read": len(manifests), "unreadable_manifests": unreadable}
    return rows, counts


def commit(spark: Any, namespace: str, run: str, places: Sequence[Prefix], rows: list[tuple[Any, ...]], exists: bool) -> int:
    """Write the listing as one Iceberg commit and return the committed snapshot."""
    table = f"{namespace}.{TABLE}"
    frame = spark.createDataFrame(rows, SCHEMA)
    if exists:
        frame.createOrReplaceTempView(VIEW)
        listed = ", ".join(sorted(f"'{place.root}|{place.area}'" for place in places))
        try:
            spark.sql(MERGE.format(table=table, view=VIEW, listed=listed, run=run, retired=RETIRED_KIND))
        finally:
            spark.catalog.dropTempView(VIEW)
    else:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        frame.coalesce(1).writeTo(table).using("iceberg").tableProperty("format-version", "2").tableProperty("write.merge.mode", "copy-on-write").create()
    snapshot = bronze.latest_snapshot(spark, namespace, TABLE)
    if snapshot is None:
        raise InventoryError(f"{table} has no snapshot after its commit")
    return snapshot


def register(spark: Any, namespace: str, run: str, snapshot: int, glue: Any, source: Any) -> str:
    """Register the committed snapshot in the bronze Glue database and read it back. A test namespace and a switched-off mirror register nothing."""
    config = glue_mirror.load_config()
    wanted, reason = glue_mirror.tables_to_mirror(config, namespace, "real" if namespace == REAL_NAMESPACE else "qualify", [TABLE])
    if not wanted:
        return f"skipped: {reason}"
    if source is None:
        from scripts.lakehouse.session import CATALOG

        source = glue_mirror.SparkSource(spark, CATALOG, namespace)
    glue = glue or glue_mirror.glue_client()
    snapshots = {TABLE: snapshot}
    committed = f"the run committed snapshot {snapshot} of {namespace}.{TABLE}, but"
    report = glue_mirror.mirror(config, namespace, "real", snapshots, source, glue, run)
    if report["status"] == "failed":
        raise InventoryError(f"{committed} its Glue registration failed: {report['reason']}. The next run registers it again")
    readback = glue_mirror.check(config, namespace, snapshots, source, glue, run)
    if not readback["ok"]:
        raise InventoryError(f"{committed} Glue does not point at its metadata file: {readback['tables'][TABLE]}. The next run registers it again")
    return str(report["tables"][TABLE])


def inventory(spark: Any, client: Any, bucket: str, namespace: str, run: str, page_seconds: float, glue: Any = None, source: Any = None) -> dict[str, Any]:
    """One run of the job: list, link, commit, register. Returns the counts of the run."""
    table = f"{namespace}.{TABLE}"
    exists = bool(spark.catalog.tableExists(table))
    places = prefixes()
    digests, unlinked = (committed_digests(spark, table), committed_unlinked(spark, table)) if exists else ({}, {})
    rows, counts = listing_rows(client, bucket, run, places, digests, unlinked, page_seconds)
    snapshot = commit(spark, namespace, run, places, rows, exists)
    absent = int(spark.table(table).where(f"absent_since_run = '{run}'").count())
    report: dict[str, Any] = {"run": run, "table": table, "snapshot": snapshot, "newly_absent": absent, **counts}
    sys.stdout.write("source_objects committed: " + json.dumps(report, sort_keys=True) + "\n")
    report["mirror"] = register(spark, namespace, run, snapshot, glue, source)
    sys.stdout.write(f"glue mirror {report['mirror']}\n")
    return report


def metadata_snapshot_id(value: str) -> int:
    """A ``file_metadata`` snapshot ID: a positive integer, refused otherwise."""
    if not value.isdigit() or int(value) <= 0:
        raise argparse.ArgumentTypeError(f"{value!r} is not a positive integer snapshot ID")
    return int(value)


def acceptance_sql(namespace: str = REAL_NAMESPACE, metadata_snapshot: int | None = None) -> str:
    """The acceptance query over the frozen rows of the tables that left the bronze scope, in SQL that Spark and Athena both run. With ``metadata_snapshot``,
    every ``file_metadata`` read is at that snapshot and ``stored_copies`` is read at the head."""
    if metadata_snapshot is not None and (type(metadata_snapshot) is not int or metadata_snapshot <= 0):
        raise InventoryError(f"{metadata_snapshot!r} is not a positive integer snapshot ID")
    at = "" if metadata_snapshot is None else METADATA_AT.format(snapshot=metadata_snapshot)
    names = sorted(entry["table"] for entry in json.loads(bronze.LEAVING.read_text())["tables"])
    if unsafe := [name for name in names if not glue_mirror.TABLE_NAME.fullmatch(name)]:
        raise InventoryError(f"{unsafe[0]!r} is not a plain table name")
    references = [
        REFERENCE.format(key=key, version=version, namespace=namespace, table=table, at=at if table == "file_metadata" else "")
        for table, pairs in REFERENCES.items()
        for key, version in pairs
    ]
    for place in RETIREMENT_PLACES:
        key, version = RETIREMENT_VALUE.format(field=f"{place}key"), RETIREMENT_VALUE.format(field=f"{place}version_id")
        references.append(RETIREMENT_REFERENCE.format(key=key, version=version, namespace=namespace, at=at))
    references += [EVIDENCE_REFERENCE, EVIDENCE_REFUSAL.format(limit=EVIDENCE_LIMIT), METADATA_REFUSAL.format(namespace=namespace, at=at)]
    return ACCEPTANCE.format(
        at=at,
        tables=", ".join(f"('{name}')" for name in names),
        references="\nUNION\n".join(references),
        pair=EVIDENCE_PAIR.format(),
        limit=EVIDENCE_LIMIT,
        namespace=namespace,
        table=TABLE,
        retired=RETIRED_KIND,
    )


def main(argv: Sequence[str] | None = None, *, spark: Any = None, glue: Any = None, mirror_source: Any = None) -> int:
    """Run one command. ``spark``, ``glue`` and ``mirror_source`` are the services a caller supplies; without them the task's own are built."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=(PHASE, "acceptance-sql"))
    parser.add_argument("--run", type=bronze.bronze_run_id, help="the bronze run ID of the DAG run")
    parser.add_argument("--namespace", action=Once, choices=tuple(names[0] for names in NAMESPACES.values()), default=REAL_NAMESPACE)
    parser.add_argument("--bucket", default=os.environ.get("DATA_BUCKET_NAME", ""))
    parser.add_argument("--page-seconds", type=float, default=PAGE_SECONDS, help="the deadline of one listing page")
    parser.add_argument("--metadata-snapshot", type=metadata_snapshot_id, help="acceptance-sql: the file_metadata snapshot ID to read the frozen rows at")
    args = parser.parse_args(argv)
    if args.command == "acceptance-sql":
        sys.stdout.write(acceptance_sql(metadata_snapshot=args.metadata_snapshot) + "\n")
        return 0
    if args.run is None:
        parser.error("inventory needs --run")
    session = spark
    try:
        if not args.bucket:
            raise InventoryError("DATA_BUCKET_NAME (or --bucket) is not set")
        client = bronze.S3Storage(task_role=True, config=client_config()).client
        if session is None:
            from scripts.lakehouse.session import job_memory, spark_session

            session = spark_session(TABLE, memory=job_memory())
        inventory(session, client, args.bucket, args.namespace, args.run, args.page_seconds, glue, mirror_source)
    except (InventoryError, bronze.BronzeError, OSError) as error:
        sys.stderr.write(f"source_objects: run {args.run} failed: {error}\n")
        return 1
    finally:
        if session is not None and spark is None:
            session.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
