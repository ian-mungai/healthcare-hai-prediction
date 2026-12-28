"""Publish the sealed gold build to the Iceberg gold namespace.

Every step is one launcher job. The steps share records in the run's publish folder; each record names the hash of the record before it, so a
step runs only on the exact output of the step before:

- the export (``scripts/lakehouse/gold_export.py``, the consumer): it hashes the mounted sealed copy inside the container, refuses when the digest
  differs from the expected one and otherwise writes one Parquet file per gold table and a manifest (the quality image, network none). The launcher
  accepts its result by ``accept_consumer`` and records the digest of that exact result; every step below runs only against that digest.
- ``candidates``: one Iceberg branch per table and run; the export is written to the branch (``INSERT`` into an empty one, otherwise ``MERGE INTO``).
  Nothing changes on ``main``.
- ``reconcile``: rows and a content fingerprint of exactly the candidate snapshot IDs against the export.
- ``backup``: the catalog state written under a repeatable name and read back.
- ``commit``: set ``main`` of each table to its reconciled candidate in one compare-and-swap commit, then write the ``publish_runs`` row last.
  Readers read that row first and read only the snapshot IDs it names. After the row, the step registers the tables in Glue (``mirror_after_commit``) and, for
  silver and gold, rebuilds the data dictionaries of the published tables (``dictionaries_after_commit``); neither can undo the commit.

Spark runs inside the project's Spark image; this module imports no Spark package at load time. It records counts, names, hashes and snapshot
IDs only, never row values or credentials.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import sys
import tempfile
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple, Protocol

from scripts import data_key
from scripts.command_flags import Once
from scripts.lakehouse import glue_mirror
from scripts.lakehouse.gold_publish_record import (
    IDENT_MAX,
    RESULT_NAME,
    RUN_ID,
    RUN_ID_PATTERN,
    SHA256,
    STORED_RUN,
    PublishError,
    accept_consumer,
    read_record,
    sha256_bytes,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTRACT = REPO_ROOT / "data_contracts/lakehouse/gold_contract.json"

CATALOG = "hai_lakehouse"
MODES = ("publish_fixture", "real")
STEPS = ("candidates", "reconcile", "backup", "commit")
IDENT = re.compile(rf"[A-Za-z_][A-Za-z0-9_]{{0,{IDENT_MAX - 1}}}")
BACKUP_NAME = re.compile(rf"catalog_backup_{RUN_ID_PATTERN}\.json")
COMMITTED_NAME = re.compile(rf"catalog_committed_{RUN_ID_PATTERN}\.json")
SCHEMA = 1
COMMITTED_SCHEMA = 2
SNAPSHOT_IDS = range(1, 2**63)  # Iceberg's snapshot ID: a positive signed 64-bit long (the table spec's long)
# The fingerprint formula of ``fingerprint_sql``, the scan that binds a fingerprint to its snapshot ID and the schema check of that snapshot. The candidates and
# reconcile records name it, and a record of another version is not reused: version 2 scanned the branch by name, so its fingerprint may belong to another
# snapshot than its ID, and version 3 matched columns by name, so its snapshot may hold a renamed, replaced or missing field.
FINGERPRINT_VERSION = 4

DEFAULT_PUBLISH_DIR = "/workspace/out/publish"
# The layers whose publishes rebuild data dictionaries, and the longest the rebuild may hold the commit step. A table not reached by then is reported failed.
DICTIONARY_LAYERS = ("silver", "gold")
DICTIONARY_SECONDS = 900.0


ABSENT_NAMESPACE = ("SCHEMA_NOT_FOUND", "NAMESPACE_NOT_FOUND", "does not exist")
NAMESPACE_EXISTS = "DESCRIBE NAMESPACE {catalog}.{namespace}"
CREATE_NAMESPACE = "CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}"
CREATE_TABLE = "CREATE TABLE IF NOT EXISTS {table} ({columns}) USING iceberg TBLPROPERTIES ('format-version' = '2')"
REFS = "SELECT name, type, snapshot_id FROM {table}.refs"
SNAPSHOTS = "SELECT snapshot_id, parent_id, operation, committed_at FROM {table}.snapshots"
METADATA_LOG = "SELECT file FROM {table}.metadata_log_entries ORDER BY timestamp DESC LIMIT 1"
ADD_COLUMNS = "ALTER TABLE {table} ADD COLUMNS ({columns})"
DROP_COLUMNS = "ALTER TABLE {table} DROP COLUMNS ({columns})"
CREATE_BRANCH = "ALTER TABLE {table} CREATE BRANCH {branch}"
FINGERPRINT = "SELECT count(*) AS n, CAST(coalesce(sum(CAST(xxhash64({columns}, {flags}) AS DECIMAL(38, 0))), 0) AS STRING) AS fp FROM {source}"
MERGE = "MERGE INTO {table}.branch_{branch} AS t USING {view} AS s ON {on} {matched}WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE"
MERGE_MATCHED = "WHEN MATCHED AND NOT ({same}) THEN UPDATE SET * "
# The same rows as a MERGE into a branch that holds none: every export row is unmatched and nothing is matched or deleted, so the join is skipped.
INSERT = "INSERT INTO {table}.branch_{branch} ({names}) SELECT {names} FROM {view}"
RUNS_COLUMNS = (
    ("run_id", "STRING"),
    ("mode", "STRING"),
    ("committed_at", "TIMESTAMP"),
    ("sealed_sha256", "STRING"),
    ("export_manifest_sha256", "STRING"),
    ("backup_name", "STRING"),
    ("backup_sha256", "STRING"),
    ("snapshot_set", "STRING"),
    ("base_run", "STRING"),
)
NULL_COLUMN = "CAST(NULL AS STRING) AS {column}"
MAIN_SNAPSHOT = "SELECT snapshot_id FROM {table}.refs WHERE name = 'main'"
MERGE_RUN = "MERGE INTO {table} AS t USING {view} AS s ON t.run_id = s.run_id WHEN NOT MATCHED THEN INSERT *"
SELECT_RUN = "SELECT {columns} FROM {table} WHERE run_id = '{run_id}'"
SELECT_HEAD = "SELECT {columns} FROM {table} ORDER BY committed_at DESC, run_id DESC LIMIT 1"
REFRESH_TABLE = "REFRESH TABLE {table}"
SELECT_ALL_RUNS = "SELECT {columns} FROM {table} ORDER BY committed_at ASC, run_id ASC"


class SnapshotMissing(PublishError):
    """The table holds no snapshot of the ID that a schema read named."""


class InjectedFault(Exception):
    """An interruption that a test asked for at a named point of a step."""


@dataclass
class Faults:
    """Interruption points for the end-to-end cases. The command line never builds one; only a case passes it to a step.

    ``actions`` lets a case act at a point (for example write to the catalog as another writer would) before the step goes on or the point raises."""

    points: frozenset[str] = frozenset()
    hits: list[str] = field(default_factory=list)
    actions: Mapping[str, Callable[[], None]] = field(default_factory=dict)

    def hit(self, point: str) -> None:
        """Run the case's action at a named point, then raise there when the case asked for it."""
        self.hits.append(point)
        action = self.actions.get(point)
        if action is not None:
            action()
        if point in self.points:
            raise InjectedFault(point)


def ident(name: str) -> str:
    """A name that is safe to place in a statement."""
    if not IDENT.fullmatch(name):
        raise PublishError(f"{name!r} is not a plain identifier")
    return name


def quote(name: str) -> str:
    """A column name quoted for Spark."""
    return "`" + ident(name) + "`"


def sha256_file(path: Path) -> str:
    """SHA-256 of a file, read in blocks."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def canonical(document: Mapping[str, Any]) -> bytes:
    """The bytes of a record: sorted keys, two-space indent, a final newline."""
    return (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()


def write_record(path: Path, document: Mapping[str, Any]) -> str:
    """Write a record atomically (a temporary sibling, flushed, then renamed); returns its SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data = canonical(document)
    handle, temporary = tempfile.mkstemp(dir=path.parent, prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    return sha256_bytes(data)


def branch_name(prefix: str, run_id: str) -> str:
    """The run's branch name: the plan's prefix and the run ID in lower case with underscores."""
    if not RUN_ID.fullmatch(run_id):
        raise PublishError(f"{run_id!r} is not a run ID")
    return ident(prefix + run_id.lower().replace("-", "_"))


def backup_name(run_id: str) -> str:
    """The repeatable name of the run's catalog backup."""
    name = f"catalog_backup_{run_id}.json"
    if not BACKUP_NAME.fullmatch(name):
        raise PublishError(f"{run_id!r} is not a run ID")
    return name


def committed_name(run_id: str) -> str:
    """The name of the run's post-commit recovery snapshot: the catalog state after ``main`` of every table reached the committed snapshot."""
    name = f"catalog_committed_{run_id}.json"
    if not COMMITTED_NAME.fullmatch(name):
        raise PublishError(f"{run_id!r} is not a run ID")
    return name


@dataclass(frozen=True)
class Plan:
    """What the gold contract's ``publish`` entry says: the tables with their merge keys, the namespaces by mode and the settings."""

    tables: Mapping[str, tuple[str, ...]]
    namespaces: Mapping[str, str]
    branch_prefix: str
    runs_table: str
    backup_prefix: str | None
    retain_sets: int
    expire_after_days: int
    orphan_after_days: int
    # A note per table that a refused column change adds to its message (the features plan names the model set tables).
    column_change_notes: Mapping[str, str] = field(default_factory=dict)

    @property
    def writable(self) -> frozenset[str]:
        """The tables the writer may touch: the contract's tables and the runs table."""
        return frozenset([*self.tables, self.runs_table])


def load_plan(path: Path = CONTRACT) -> Plan:
    """Read the ``publish`` entry of the gold contract."""
    return plan_from(json.loads(path.read_text())["publish"])


def plan_from(entry: Mapping[str, Any]) -> Plan:
    """The plan of a contract's ``publish`` entry, read from a file or frozen in a run manifest (``orchestration/run_manifest.py``)."""
    tables = {name: tuple(ident(column) for column in item["merge_key"]) for name, item in sorted(entry["tables"].items())}
    for name in tables:
        ident(name)
    namespaces = {mode: ident(namespace) for mode, namespace in entry["namespaces"].items()}
    if set(namespaces) != set(MODES):
        raise PublishError(f"the contract names namespaces for {sorted(namespaces)}, not for {list(MODES)}")
    maintenance = entry["maintenance"]
    return Plan(
        tables=tables,
        namespaces=namespaces,
        branch_prefix=ident(entry["branch_prefix"]),
        runs_table=ident(entry["runs_table"]),
        backup_prefix=entry.get("backup_prefix"),
        retain_sets=int(maintenance["retain_sets"]),
        expire_after_days=int(maintenance["expire_after_days"]),
        orphan_after_days=int(maintenance["orphan_after_days"]),
    )


class BackupStore(Protocol):
    """Where the catalog backup goes: write a named object and read it back. ``put_new`` creates an object only when no object of that name exists and answers
    False, changing nothing, when one does; the recovery snapshot is written this way."""

    def put(self, name: str, data: bytes) -> None: ...

    def put_new(self, name: str, data: bytes) -> bool: ...

    def get(self, name: str) -> bytes: ...


@dataclass
class FolderStore:
    """A folder on a mounted path (the offline runs)."""

    root: Path

    def put(self, name: str, data: bytes) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=self.root, prefix=name + ".", suffix=".tmp")
        with os.fdopen(handle, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.root / name)

    def put_new(self, name: str, data: bytes) -> bool:
        self.root.mkdir(parents=True, exist_ok=True)
        handle, temporary = tempfile.mkstemp(dir=self.root, prefix=name + ".", suffix=".tmp")
        try:
            with os.fdopen(handle, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.link(temporary, self.root / name)
            except FileExistsError:
                return False
            return True
        finally:
            with contextlib.suppress(OSError):
                os.unlink(temporary)

    def get(self, name: str) -> bytes:
        return (self.root / name).read_bytes()


@dataclass
class S3Store:
    """An S3 prefix under ``lakehouse/`` through a boto3 client the caller built from the job's AWS credentials."""

    client: Any
    bucket: str
    prefix: str

    def __post_init__(self) -> None:
        if not self.prefix.startswith("lakehouse/") or not self.prefix.endswith("/") or ".." in self.prefix:
            raise PublishError("the backup prefix must be a folder under lakehouse/")

    def put(self, name: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self.prefix + name, Body=data, **data_key.put_arguments())

    def put_new(self, name: str, data: bytes) -> bool:
        """Create the object with a conditional write: S3 refuses a key that exists (412), which answers False. Any other refusal raises."""
        try:
            self.client.put_object(Bucket=self.bucket, Key=self.prefix + name, Body=data, IfNoneMatch="*", **data_key.put_arguments())
        except Exception as error:
            response = getattr(error, "response", None)
            code = str((response or {}).get("Error", {}).get("Code", "")) if isinstance(response, dict) else ""
            if code in ("PreconditionFailed", "412"):
                return False
            raise
        return True

    def get(self, name: str) -> bytes:
        return bytes(self.client.get_object(Bucket=self.bucket, Key=self.prefix + name)["Body"].read())


def remove_tree(path: Path) -> None:
    """Remove a folder this module made (files and folders only; a link is removed as a link)."""
    if not path.exists() and not path.is_symlink():
        return
    if path.is_symlink() or path.is_file():
        path.unlink()
        return
    for child in path.iterdir():
        remove_tree(child)
    path.rmdir()


def export_files_match(export_dir: Path, manifest: Mapping[str, Any]) -> bool:
    """True when every exported file is present with the hash the manifest names."""
    for item in manifest.get("tables", {}).values():
        file = export_dir / str(item["file"])
        if not file.is_file() or sha256_file(file) != item["file_sha256"]:
            return False
    return True


@dataclass
class Context:
    """One step's inputs. ``spark`` is a session on the target catalog; the namespace is fixed by the mode.

    ``accepted_result_sha256`` is the digest of the consumer result as the launcher accepted it; a step refuses a result file with any other bytes.
    """

    spark: Any
    plan: Plan
    run_id: str
    mode: str
    publish_dir: Path
    sealed_sha256: str
    store: BackupStore | None = None
    faults: Faults = field(default_factory=Faults)
    create_namespace: bool = False
    needs_sealed: bool = True
    accepted_result_sha256: str = ""
    base_run: str | None = None
    # The folder whose config/lakehouse holds the glossary and the generated descriptions that the layer dictionaries show.
    config_root: Path = REPO_ROOT

    def __post_init__(self) -> None:
        if self.mode not in self.plan.namespaces:
            raise PublishError(f"mode {self.mode!r} is not one of {list(MODES)}")
        if not RUN_ID.fullmatch(self.run_id) or (self.needs_sealed and not SHA256.fullmatch(self.sealed_sha256)):
            raise PublishError("a publish needs a run ID and the SHA-256 of the sealed copy")
        if self.needs_sealed and not SHA256.fullmatch(self.accepted_result_sha256):
            raise PublishError("a publish step needs the SHA-256 of the consumer result that the launcher accepted")

    @property
    def namespace(self) -> str:
        return self.plan.namespaces[self.mode]

    @property
    def branch(self) -> str:
        return branch_name(self.plan.branch_prefix, self.run_id)

    def fq(self, name: str) -> str:
        """The fully qualified table, only for a table the contract names and only in this mode's namespace."""
        if name not in self.plan.writable:
            raise PublishError(f"{name!r} is not a gold table of the contract")
        return f"{CATALOG}.{self.namespace}.{name}"

    def sql(self, template: str, **parts: str) -> Any:
        return self.spark.sql(template.format(catalog=CATALOG, namespace=self.namespace, **parts))

    def path(self, name: str) -> Path:
        return self.publish_dir / name


def table_refs(ctx: Context, name: str) -> dict[str, int]:
    """Branch and tag heads of a table by name."""
    table = ctx.fq(name)
    with named_failure(name, "reading the table refs"):
        rows = ctx.sql(REFS, table=table).collect()
    return {str(row[0]): int(row[2]) for row in rows}


def table_exists(ctx: Context, name: str) -> bool:
    """Whether the table exists."""
    table = ctx.fq(name)
    with named_failure(name, "checking that the table exists"):
        return bool(ctx.spark.catalog.tableExists(table))


def main_head(ctx: Context, name: str) -> int | None:
    """The snapshot ID of ``main``, or None for a table that has no snapshot on main or does not exist."""
    if not table_exists(ctx, name):
        return None
    return table_refs(ctx, name).get("main")


def fingerprint_sql(columns: Sequence[Sequence[str]], source: str) -> str:
    """Rows and an order-independent content hash over every column. ``xxhash64`` skips a null argument, so one boolean null flag per column follows the
    columns in the same call: a null in one column and a null in another are different rows."""
    names = [str(column[0]) for column in columns]
    flags = ", ".join(f"isnull({quote(name)})" for name in names)
    return FINGERPRINT.format(columns=", ".join(quote(name) for name in names), flags=flags, source=source)


def fingerprint(ctx: Context, columns: Sequence[Sequence[str]], source: str) -> tuple[int, str]:
    row = ctx.spark.sql(fingerprint_sql(columns, source)).collect()[0]
    return int(row[0]), str(row[1])


def canonical_type(kind: Any) -> str:
    """A type as text with the child IDs, child names and nullability of its nested types and without comments, so two types compare by structure: the printed
    form of a list or map omits the IDs and nullability, and that of a struct carries comments."""
    if kind.isPrimitiveType():
        return str(kind.toString())
    kind_id = str(kind.typeId().name())
    if kind_id == "STRUCT":
        children = ", ".join(f"{child.fieldId()}:{child.name()}:{child.isRequired()}:{canonical_type(child.type())}" for child in kind.asStructType().fields())
        return f"struct<{children}>"
    if kind_id == "LIST":
        items = kind.asListType()
        return f"list<{items.elementId()}:{items.isElementRequired()}:{canonical_type(items.elementType())}>"
    pairs = kind.asMapType()
    return f"map<{pairs.keyId()}:{canonical_type(pairs.keyType())}, {pairs.valueId()}:{pairs.isValueRequired()}:{canonical_type(pairs.valueType())}>"


def iceberg_table(ctx: Context, name: str) -> Any:
    """The Iceberg table object of a gold table, through the Spark session's JVM."""
    return ctx.spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(ctx.spark._jsparkSession, ctx.fq(name))


def table_fields(ctx: Context, name: str, snapshot: int | None = None) -> dict[int, tuple[str, str]]:
    """The Iceberg fields (ID, name and type) of the table's current schema, or of the schema that ``snapshot`` was written with. A snapshot read by ID uses
    its own schema, and the IDs tell an added field from a renamed, replaced or retyped one, which names alone cannot."""
    _, metadata = table_metadata(ctx, name)
    with named_failure(name, "reading the table schema"):
        if snapshot is None:
            schema = metadata.schema()
        else:
            held = metadata.snapshot(snapshot)
            if held is None:
                raise SnapshotMissing(f"{name}: the table no longer holds snapshot {snapshot}")
            schema_id = held.schemaId()
            if schema_id is None:
                raise PublishError(f"{name}: snapshot {snapshot} records no schema ID")
            schema = metadata.schemasById().get(schema_id)
        return {int(field.fieldId()): (str(field.name()), canonical_type(field.type())) for field in schema.columns()}


def schema_gap(ctx: Context, name: str, snapshot: int, columns: Sequence[Sequence[str]]) -> list[str]:
    """The export's columns that the schema of ``snapshot`` predates, or a refusal for a column that the snapshot holds as another field.

    A column is the same field when the snapshot holds its Iceberg field ID under its name and type. The same ID under another name is a rename. The name
    under another ID is a field that replaced a dropped one; Spark resolves names without regard to case, so the case of letters is ignored there, and more
    than one match is refused as ambiguous. Another type is a type change. None of these is a supported addition, and none can be compared with the export
    by fingerprint."""
    live = table_fields(ctx, name)
    then = table_fields(ctx, name, snapshot)
    by_name = {field[0]: (field_id, field[1]) for field_id, field in live.items()}
    missing: list[str] = []
    for column in (str(item[0]) for item in columns):
        field_id, kind = by_name[column]
        if field_id in then:
            old_name, old_kind = then[field_id]
            if old_name != column:
                raise PublishError(f"{name}: snapshot {snapshot} holds column `{column}` as the field that was renamed from `{old_name}`")
            if old_kind != kind:
                raise PublishError(f"{name}: snapshot {snapshot} holds column `{column}` with type {old_kind}, not {kind}; a type change is not published")
        else:
            same_name = [other for other, field in then.items() if field[0].casefold() == column.casefold()]
            if len(same_name) > 1:
                raise PublishError(f"{name}: snapshot {snapshot} holds several fields whose names match column `{column}` by case; the match is ambiguous")
            if same_name:
                raise PublishError(f"{name}: snapshot {snapshot} holds a column `{column}` that was replaced by another field of the same name, up to case")
            missing.append(column)
    return missing


def require_current_schema(ctx: Context, name: str, snapshot: int, columns: Sequence[Sequence[str]]) -> None:
    """Refuse a candidate snapshot that was written before a column of the export, so the pinned reader of the committed ID never meets a missing column."""
    missing = schema_gap(ctx, name, snapshot, columns)
    if missing:
        listed = ", ".join(f"`{column}`" for column in missing)
        raise PublishError(
            f"{name}: candidate snapshot {snapshot} was written before column {listed}, and no snapshot of the branch holds it: "
            "a MERGE wrote none because the export's rows equal the branch's; add the column with a change of rows or publish it later"
        )


def require_live_columns(ctx: Context, name: str, snapshot: int) -> None:
    """Refuse a candidate snapshot with a column that the live schema no longer holds under the same field ID: a later run's candidates step dropped it
    (``evolve_columns``). Main would then hold a column that the live schema lacks, and a later publish could remove it without a refusal. The new run has
    to keep every column that a committed snapshot holds, also one that a stopped commit of the refused run already put on main."""
    live = table_fields(ctx, name)
    gone = sorted(column for field_id, (column, _) in table_fields(ctx, name, snapshot).items() if field_id not in live)
    if gone:
        listed = ", ".join(f"`{column}`" for column in gone)
        raise PublishError(
            f"{name}: candidate snapshot {snapshot} holds column {listed} that the table no longer has, because a later run dropped it; "
            "this step moves no main; publish again under a new run ID"
        )


def parquet_view(ctx: Context, export_dir: Path, name: str, item: Mapping[str, Any]) -> str:
    """Register the exported file as a temporary view and return its name."""
    view = "export_" + ident(name)
    with named_failure(name, "reading the exported file"):
        ctx.spark.read.parquet(str(export_dir / item["file"])).createOrReplaceTempView(view)
    return view


def table_ddl(ctx: Context, view: str) -> str:
    """Column definitions for a new Iceberg table: the view's columns and Spark types."""
    return ", ".join(f"{quote(field.name)} {field.dataType.simpleString()}" for field in ctx.spark.table(view).schema.fields)


def verified_export(ctx: Context) -> tuple[dict[str, Any], str, Path]:
    """The export manifest of this run, checked against the accepted consumer result, the expected sealed digest and the files on disk."""
    export_dir = ctx.path("export")
    result_path = ctx.path(RESULT_NAME)
    result, _ = read_record(result_path)
    if sha256_file(result_path) != ctx.accepted_result_sha256:
        raise PublishError("the consumer result is not the one the launcher accepted")
    accept_consumer(result, {"sha256": ctx.sealed_sha256}, ctx.run_id)
    manifest, manifest_sha = read_record(export_dir / "manifest.json")
    if manifest.get("run_id") != ctx.run_id or manifest.get("sealed_sha256") != ctx.sealed_sha256 or manifest.get("in_container_sha256") != ctx.sealed_sha256:
        raise PublishError("the export is not the export of this run's sealed copy")
    if result.get("manifest_sha256") != manifest_sha:
        raise PublishError("the consumer result does not match the export manifest")
    if set(manifest["tables"]) != set(ctx.plan.tables):
        raise PublishError("the export does not hold exactly the contract's tables")
    if not export_files_match(export_dir, manifest):
        raise PublishError("an exported file changed after the consumer wrote it")
    return manifest, manifest_sha, export_dir


def committed_run(ctx: Context) -> dict[str, Any] | None:
    """This run's ``publish_runs`` row, or None."""
    if not table_exists(ctx, ctx.plan.runs_table):
        return None
    with named_failure(ctx.plan.runs_table, "reading the row of this run"):
        rows = ctx.sql(SELECT_RUN, columns=runs_select(ctx), table=ctx.fq(ctx.plan.runs_table), run_id=ctx.run_id).collect()
    if not rows:
        return None
    return run_row(rows[0])


def runs_select(ctx: Context) -> str:
    """The select list of every ``publish_runs`` column in ``RUNS_COLUMNS`` order. A column that the table has not gained yet (an old table) reads null."""
    present = {field.name for field in ctx.spark.table(ctx.fq(ctx.plan.runs_table)).schema.fields}
    return ", ".join(quote(name) if name in present else NULL_COLUMN.format(column=quote(name)) for name, _ in RUNS_COLUMNS)


def run_row(row: Any) -> dict[str, Any]:
    document = {name: row[index] for index, (name, _) in enumerate(RUNS_COLUMNS)}
    document["committed_at"] = document["committed_at"].astimezone(UTC).isoformat() if document["committed_at"] is not None else None
    document["snapshot_set"] = json.loads(document["snapshot_set"])
    return document


def ensure_namespace(ctx: Context, namespace: str | None = None) -> None:
    """The namespace (the publish's own unless another is named) must exist. A local catalog creates it; the writer principal never creates one (its grants
    stop at the tables)."""
    name = ident(namespace or ctx.namespace)
    with named_failure(f"namespace {name}", "checking that the namespace exists"):
        try:
            ctx.spark.sql(NAMESPACE_EXISTS.format(catalog=CATALOG, namespace=name)).collect()
            return
        except Exception as error:
            if not any(marker in str(error) for marker in ABSENT_NAMESPACE):
                raise
    if not ctx.create_namespace:
        raise PublishError(f"namespace {name} does not exist")
    with named_failure(f"namespace {name}", "creating the namespace"):
        ctx.spark.sql(CREATE_NAMESPACE.format(catalog=CATALOG, namespace=name))


def same_columns(columns: Sequence[Sequence[str]], key: Sequence[str]) -> str:
    return " AND ".join(f"t.{quote(str(c[0]))} <=> s.{quote(str(c[0]))}" for c in columns if c[0] not in key)


class ColumnChanges(NamedTuple):
    """How an export changes an existing table's columns: the names to add, the export's types by name and the names to drop before the add."""

    added: list[str]
    wanted: dict[str, str]
    dropped: list[str]


def uncommitted_columns(ctx: Context, name: str) -> set[str]:
    """The live columns that no committed snapshot holds: an earlier publish added them and was then refused or stopped. It only reads.

    A column is committed when its Iceberg field ID is in the schema of main's head snapshot or of the snapshot that the newest ``publish_runs`` row names
    for the table. The IDs decide, because a name can belong to a renamed or replaced field. A row that names a snapshot the table no longer holds is
    refused, because its columns cannot be told."""
    live = table_fields(ctx, name)
    committed: set[int] = set()
    head = main_head(ctx, name)
    if head is not None:
        committed |= set(table_fields(ctx, name, head))
    published = ((published_head(ctx) or {}).get("snapshot_set") or {}).get(name)
    if published is not None:
        try:
            committed |= set(table_fields(ctx, name, int(published)))
        except SnapshotMissing as error:
            raise PublishError(f"{name}: publish_runs names snapshot {published} that the table no longer holds; no column is dropped") from error
    return {column for field_id, (column, _) in live.items() if field_id not in committed}


def column_changes(ctx: Context, name: str, view: str) -> ColumnChanges:
    """The columns that the export adds to an existing table and the leftover ones that it drops. It only reads.

    A column that the table has and the export lacks, or that has another type in the export, is refused by name when a committed snapshot holds it:
    removing or retyping a committed column needs its own reviewed change. A column that no committed snapshot holds (``uncommitted_columns``) is dropped,
    and one of another type is in ``added`` as well."""
    table = ctx.fq(name)
    with named_failure(name, "reading the columns"):
        wanted = {field.name: field.dataType.simpleString() for field in ctx.spark.table(view).schema.fields}
        current = {field.name: field.dataType.simpleString() for field in ctx.spark.table(table).schema.fields}
    removed = sorted(set(current) - set(wanted))
    retyped = sorted(column for column in set(current) & set(wanted) if current[column] != wanted[column])
    leftover = uncommitted_columns(ctx, name) if removed or retyped else set()
    details = [f"removes column {column}" for column in removed if column not in leftover] + [
        f"changes the type of column {column} from {current[column]} to {wanted[column]}" for column in retyped if column not in leftover
    ]
    if details:
        note = ctx.plan.column_change_notes.get(name, "")
        raise PublishError(f"{name}: the export {'; '.join(details)}; a committed column is never removed or retyped by a publish{note}")
    return ColumnChanges([column for column in wanted if column not in current or column in retyped], wanted, [*removed, *retyped])


def alter_columns(ctx: Context, name: str, action: str, statement: str, columns: Sequence[str]) -> None:
    """Change the columns of a table."""
    table = ctx.fq(name)
    with named_failure(name, action):
        ctx.sql(statement, table=table, columns=", ".join(columns))


def evolve_columns(ctx: Context, name: str, view: str) -> list[str]:
    """Drop the leftover columns that the export lacks or retypes and add the export's new columns, before the branch is compared with the export. Returns
    the added names.

    A rerun finds nothing to change. Iceberg has one current schema for all branches, so an added column is live before its snapshot is committed and stays
    when the publish is refused or stops. A dropped column that is added again gets a new field ID, so an older run whose branch already holds the column
    is refused on a rerun (``schema_gap``) and publishes under a new run ID. The commit of an older run whose candidate holds a dropped column is refused for
    every table of the publish before any main moves (``require_live_columns``), so no commit moves main to a column that the live schema lacks. That check
    reads top-level columns by field ID. A run that is already committed does not reach it."""
    added, wanted, dropped = column_changes(ctx, name, view)
    if dropped:
        listed = ", ".join(dropped)
        alter_columns(ctx, name, f"dropping column {listed}", DROP_COLUMNS, [quote(column) for column in dropped])
        sys.stderr.write(f"gold publish: {name}: dropped column {listed} that an earlier publish added and no committed snapshot holds\n")
        ctx.faults.hit(f"candidates:after_drop:{name}")
    if added:
        alter_columns(ctx, name, f"adding column {', '.join(added)}", ADD_COLUMNS, [f"{quote(column)} {wanted[column]}" for column in added])
    return added


def merge_statement(ctx: Context, name: str, view: str, columns: Sequence[Sequence[str]], key: Sequence[str]) -> str:
    on = " AND ".join(f"t.{quote(column)} <=> s.{quote(column)}" for column in key)
    same = same_columns(columns, key)
    matched = MERGE_MATCHED.format(same=same) if same else ""
    return MERGE.format(table=ctx.fq(name), branch=ctx.branch, view=view, on=on, matched=matched)


def insert_statement(ctx: Context, name: str, view: str, columns: Sequence[Sequence[str]]) -> str:
    names = ", ".join(quote(str(column[0])) for column in columns)
    return INSERT.format(table=ctx.fq(name), branch=ctx.branch, view=view, names=names)


def publish_candidates(ctx: Context) -> dict[str, Any]:
    """Write every table to the run's branch and record the candidate snapshot IDs. Nothing becomes visible on ``main``.

    A rerun republishes into the same branches: a table whose branch already holds the export's rows and fingerprint is left as it is, so a
    retry creates no second snapshot. A branch that holds no rows takes the export by INSERT and any other changed branch by MERGE. A run that is already
    committed refuses. The scan reads the branch head by the snapshot ID that it read first, so a
    fingerprint always belongs to its ID. A snapshot that predates a column of the export is merged, never scanned, and a head that still lacks the column is
    refused. A rerun over the branch that the last run left writes that run's table entries again. Each table's entry records the export's fingerprint and,
    when that snapshot is still the candidate (this step wrote nothing and the branch did not move), its ID and fingerprint, so the reconcile step scans only
    the snapshots that a write of this step or another writer left. A record
    of another fingerprint version keeps its base snapshots and none of its table entries.

    The columns of every existing table are checked before the first write: a removed or retyped committed column is refused, and a column that an earlier
    refused or stopped publish left is dropped (``evolve_columns``).
    """
    manifest, manifest_sha, export_dir = verified_export(ctx)
    ensure_namespace(ctx)
    if committed_run(ctx) is not None:
        raise PublishError("this run is already committed; its candidates are not rewritten")
    for name, item in manifest["tables"].items():
        if table_exists(ctx, name):
            column_changes(ctx, name, parquet_view(ctx, export_dir, name, item))
    record_path = ctx.path("candidates.json")
    previous = read_record(record_path)[0] if record_path.is_file() else None
    if previous is not None and previous.get("export_manifest_sha256") != manifest_sha:
        raise PublishError("candidates.json belongs to a different export of this run")
    bases = dict(previous["bases"]) if previous is not None else {}
    if previous is None:
        bases = {name: main_head(ctx, name) for name in ctx.plan.tables}
    same_version = previous is not None and previous.get("fingerprint_version") == FINGERPRINT_VERSION
    candidates: dict[str, Any] = dict(previous["tables"]) if previous is not None and same_version else {}
    document = {
        "schema": SCHEMA,
        "run_id": ctx.run_id,
        "mode": ctx.mode,
        "namespace": ctx.namespace,
        "branch": ctx.branch,
        "sealed_sha256": ctx.sealed_sha256,
        "export_manifest_sha256": manifest_sha,
        "fingerprint_version": FINGERPRINT_VERSION,
        "bases": bases,
        "tables": candidates,
        "complete": False,
    }
    write_record(record_path, document)
    ctx.faults.hit("candidates:planned")
    for name, item in manifest["tables"].items():
        view = parquet_view(ctx, export_dir, name, item)
        fq = ctx.fq(name)
        if not table_exists(ctx, name):
            with named_failure(name, "creating the table"):
                ctx.sql(CREATE_TABLE, table=fq, columns=table_ddl(ctx, view))
        else:
            evolve_columns(ctx, name, view)
        if ctx.branch not in table_refs(ctx, name):
            with named_failure(name, "creating the run branch"):
                ctx.sql(CREATE_BRANCH, table=fq, branch=ctx.branch)
        ctx.faults.hit(f"candidates:after_branch:{name}")
        columns = item["columns"]
        with named_failure(name, "fingerprinting the export"):
            export_rows, export_hash = fingerprint(ctx, columns, view)
        before = table_refs(ctx, name)[ctx.branch]
        predates = bool(schema_gap(ctx, name, before, columns))
        branch_rows: int | None = None
        branch_hash: str | None = None
        if predates:
            written = True
        else:
            with named_failure(name, "fingerprinting the branch head"):
                branch_rows, branch_hash = fingerprint(ctx, columns, f"{fq} VERSION AS OF {before}")
            written = (branch_rows, branch_hash) != (export_rows, export_hash)
        if written:
            write = insert_statement(ctx, name, view, columns) if branch_rows == 0 else merge_statement(ctx, name, view, columns, item["merge_key"])
            with named_failure(name, "writing the export to the run branch"):
                ctx.spark.sql(write)
        ctx.faults.hit(f"candidates:after_merge:{name}")
        head = table_refs(ctx, name)[ctx.branch]
        if predates or head != before:
            require_current_schema(ctx, name, head, columns)
        entry = {
            "candidate_snapshot_id": head,
            "rows": int(item["rows"]),
            "base_snapshot_id": bases[name],
            "export_rows": export_rows,
            "export_fingerprint": export_hash,
            "fingerprinted_snapshot_id": None,
        }
        kept = candidates.get(name)
        if kept is not None and not written and kept.get("candidate_snapshot_id") == head:
            entry = kept  # a rerun over the branch that the last run left writes that run's entry again
        elif not written and head == before:
            entry |= {"fingerprinted_snapshot_id": head, "snapshot_rows": branch_rows, "snapshot_fingerprint": branch_hash}
        candidates[name] = entry
        write_record(record_path, document)
        ctx.faults.hit(f"candidates:after_record:{name}")
    document["complete"] = True
    sha = write_record(record_path, document)
    return {"step": "candidates", "tables": len(candidates), "record_sha256": sha}


def verified_candidates(ctx: Context, manifest_sha: str) -> tuple[dict[str, Any], str]:
    document, sha = read_record(ctx.path("candidates.json"))
    if document.get("run_id") != ctx.run_id or document.get("export_manifest_sha256") != manifest_sha or document.get("sealed_sha256") != ctx.sealed_sha256:
        raise PublishError("candidates.json does not belong to this run's export")
    if document.get("complete") is not True or set(document["tables"]) != set(ctx.plan.tables):
        raise PublishError("the candidates are not complete")
    return document, sha


def candidate_fingerprints(name: str, candidate: Mapping[str, Any]) -> tuple[int, str]:
    """The export's rows and fingerprint that the candidates step recorded for a table, or a refusal when the entry lacks them."""
    rows, found = candidate.get("export_rows"), candidate.get("export_fingerprint")
    if type(rows) is not int or not isinstance(found, str):
        raise PublishError(f"{name}: the candidates record holds no export fingerprint")
    return rows, found


def reconcile_candidates(ctx: Context) -> dict[str, Any]:
    """Compare rows and content fingerprints of exactly the candidate snapshot IDs with the export, and check that ``main`` is unchanged.

    A candidate with a column that a later run dropped is refused before its fingerprint is read or taken from the record (``require_live_columns``).

    The export's fingerprint comes from the candidates record: the export files are bound by the manifest's hashes (``verified_export``) and the record by
    the digest in the step chain. A snapshot that the candidates step fingerprinted by ID is not scanned again; every other candidate snapshot (the
    candidates step wrote it, or the record names another one) is scanned once.
    """
    manifest, manifest_sha, _ = verified_export(ctx)
    candidates, candidates_sha = verified_candidates(ctx, manifest_sha)
    if candidates.get("fingerprint_version") != FINGERPRINT_VERSION:
        raise PublishError(
            f"candidates.json has fingerprint version {candidates.get('fingerprint_version')}, not {FINGERPRINT_VERSION}; run the candidates step again"
        )
    tables: dict[str, Any] = {}
    problems: list[str] = []
    for name, item in manifest["tables"].items():
        candidate = candidates["tables"][name]
        columns = item["columns"]
        wanted_rows, wanted = candidate_fingerprints(name, candidate)
        snapshot = int(candidate["candidate_snapshot_id"])
        require_live_columns(ctx, name, snapshot)
        if candidate.get("fingerprinted_snapshot_id") == snapshot:
            rows, found = candidate_fingerprints(
                name, {"export_rows": candidate.get("snapshot_rows"), "export_fingerprint": candidate.get("snapshot_fingerprint")}
            )
        else:
            require_current_schema(ctx, name, snapshot, columns)
            with named_failure(name, "fingerprinting the candidate snapshot"):
                rows, found = fingerprint(ctx, columns, f"{ctx.fq(name)} VERSION AS OF {snapshot}")
        head = main_head(ctx, name)
        entry = {
            "candidate_snapshot_id": snapshot,
            "rows": rows,
            "export_rows": wanted_rows,
            "manifest_rows": int(item["rows"]),
            "fingerprint": found,
            "export_fingerprint": wanted,
            "main_snapshot_id": head,
            "main_unchanged": head == candidate["base_snapshot_id"],
        }
        entry["equal"] = rows == wanted_rows == int(item["rows"]) and found == wanted
        if not entry["equal"]:
            problems.append(f"{name}: the candidate snapshot differs from the export")
        if not entry["main_unchanged"] and head != snapshot:
            problems.append(f"{name}: main moved since the run started")
        tables[name] = entry
        ctx.faults.hit(f"reconcile:after_table:{name}")
    document = {
        "schema": SCHEMA,
        "run_id": ctx.run_id,
        "candidates_sha256": candidates_sha,
        "fingerprint_version": FINGERPRINT_VERSION,
        "tables": tables,
        "pass": not problems,
    }
    sha = write_record(ctx.path("reconcile.json"), document)
    if problems:
        raise PublishError("; ".join(problems[:5]))
    return {"step": "reconcile", "tables": len(tables), "record_sha256": sha}


class SnapshotRow(NamedTuple):
    """One snapshot of a table in the catalog backup, written as a JSON array of these three fields in this order."""

    snapshot_id: int
    parent_id: int | None
    operation: str

    @classmethod
    def of(cls, value: Any) -> SnapshotRow:
        """The row that a backup document holds, or ``ValueError`` unless it is exactly three fields of these types in this order (a boolean is no
        integer), each ID in ``SNAPSHOT_IDS``."""
        if type(value) is not list or len(value) != len(cls._fields):
            raise ValueError("a snapshot row is not a list of three fields")
        snapshot, parent, operation = value
        if type(snapshot) is not int or (parent is not None and type(parent) is not int) or type(operation) is not str:
            raise ValueError("a snapshot row is not a snapshot ID, a parent ID or none and an operation")
        if snapshot not in SNAPSHOT_IDS or (parent is not None and parent not in SNAPSHOT_IDS):
            raise ValueError("a snapshot row's snapshot ID or parent ID is outside Iceberg's positive signed 64-bit range")
        return cls(snapshot, parent, operation)


def catalog_state(ctx: Context) -> dict[str, Any]:
    """The catalog pointers of the namespace's gold tables: metadata file, refs and snapshot lineage. No row values."""
    state: dict[str, Any] = {}
    for name in [*ctx.plan.tables, ctx.plan.runs_table]:
        if not table_exists(ctx, name):
            continue
        fq = ctx.fq(name)
        file = metadata_file(ctx, name)
        with named_failure(name, "reading the snapshots"):
            snapshots = ctx.sql(SNAPSHOTS, table=fq).collect()
        state[name] = {
            "metadata_file": file or None,
            "refs": dict(sorted(table_refs(ctx, name).items())),
            "snapshots": sorted(SnapshotRow(int(row[0]), None if row[1] is None else int(row[1]), str(row[2])) for row in snapshots),
        }
    return state


def catalog_backup(ctx: Context) -> dict[str, Any]:
    """Write the catalog state under the run's repeatable name and read it back."""
    if ctx.store is None:
        raise PublishError("no backup location is configured")
    manifest, manifest_sha, _ = verified_export(ctx)
    reconcile, reconcile_sha = read_record(ctx.path("reconcile.json"))
    if reconcile.get("pass") is not True or reconcile.get("run_id") != ctx.run_id:
        raise PublishError("the reconcile record is not a pass for this run")
    document = {"schema": SCHEMA, "run_id": ctx.run_id, "namespace": ctx.namespace, "tables": catalog_state(ctx)}
    data = canonical(document)
    name = backup_name(ctx.run_id)
    ctx.store.put(name, data)
    ctx.faults.hit("backup:after_write")
    stored = ctx.store.get(name)
    if sha256_bytes(stored) != sha256_bytes(data):
        raise PublishError("the backup read back differs from what was written")
    record = {"schema": SCHEMA, "run_id": ctx.run_id, "reconcile_sha256": reconcile_sha, "name": name, "backup_sha256": sha256_bytes(data), "read_back": True}
    ctx.faults.hit("backup:before_record")
    sha = write_record(ctx.path("backup.json"), record)
    return {"step": "backup", "name": name, "record_sha256": sha}


def metadata_file(ctx: Context, name: str) -> str:
    """The newest metadata file of a table, or an empty text when the table has none."""
    table = ctx.fq(name)
    with named_failure(name, "reading the metadata file"):
        log = ctx.sql(METADATA_LOG, table=table).collect()
    return str(log[0][0]) if log else ""


def committed_document(ctx: Context, snapshot_set: Mapping[str, int]) -> dict[str, Any]:
    """The post-commit recovery snapshot of this run, from the catalog as it is now. Refuses unless ``main`` of every table of the plan is the committed
    snapshot and the run's ``publish_runs`` row exists and names the same snapshot set. Holds no time, so a rerun builds the same bytes."""
    row = committed_run(ctx)
    if row is None:
        raise PublishError("the run's publish_runs row does not exist, so no recovery snapshot is written")
    if {name: int(value) for name, value in dict(row["snapshot_set"]).items()} != dict(snapshot_set):
        raise PublishError("the run's publish_runs row names another snapshot set than the commit")
    tables: dict[str, Any] = {}
    for name in sorted(snapshot_set):
        head = main_head(ctx, name)
        if head != snapshot_set[name]:
            raise PublishError(f"{name}: main is not the committed snapshot, so no recovery snapshot is written")
        tables[name] = {"metadata_file": metadata_file(ctx, name), "main_snapshot_id": head}
    runs_head = main_head(ctx, ctx.plan.runs_table)
    if runs_head is None:
        raise PublishError("the publish_runs table has no snapshot on main")
    ledger = {str(item["run_id"]): {name: int(value) for name, value in sorted(dict(item["snapshot_set"]).items())} for item in published_runs(ctx)}
    tables[ctx.plan.runs_table] = {"metadata_file": metadata_file(ctx, ctx.plan.runs_table), "main_snapshot_id": runs_head, "runs": ledger}
    if any(not entry["metadata_file"] for entry in tables.values()):
        raise PublishError("a table has no metadata file, so no recovery snapshot is written")
    return {
        "schema": COMMITTED_SCHEMA,
        "kind": "committed",
        "run_id": ctx.run_id,
        "namespace": ctx.namespace,
        "mode": ctx.mode,
        "runs_table": ctx.plan.runs_table,
        "snapshot_set": {name: int(value) for name, value in sorted(snapshot_set.items())},
        "publish_run": {key: row[key] for key in ("sealed_sha256", "export_manifest_sha256", "backup_sha256")},
        "tables": tables,
    }


def same_run_state(stored: bytes, document: Mapping[str, Any], runs_table: str, *, moved_files: Collection[str] = ()) -> bool:
    """True when a stored snapshot is this run's state: its JSON content (not its bytes) equals the regenerated document except the ledger entry
    (``publish_runs``). A later run that shares the ledger advances that entry, so it may hold other runs' rows and a newer file, but it must keep its shape and
    contain this run's own row with the same snapshot set. Any other field that differs makes it a different snapshot.

    The metadata file of a table in ``moved_files`` may differ too, as long as both name one and main is at the same snapshot. The rerun of a committed run
    names the tables whose run branch the commit left there: another writer that moves such a branch writes a new metadata file of the table and leaves main
    alone. The stored file is the one written when main reached the committed snapshot, so it stays the recovery point. Any other table's file must match."""
    try:
        old = json.loads(stored)
    except ValueError:
        return False
    if not isinstance(old, dict) or not isinstance(old.get("tables"), dict):
        return False
    ledger = old["tables"].get(runs_table)
    if not isinstance(ledger, dict) or not isinstance(ledger.get("metadata_file"), str) or type(ledger.get("main_snapshot_id")) is not int:
        return False
    rows = ledger.get("runs")
    if not isinstance(rows, dict) or rows.get(document["run_id"]) != document["snapshot_set"]:
        return False

    def kept(name: str, entry: Any) -> Any:
        if name in moved_files and isinstance(entry, dict) and isinstance(entry.get("metadata_file"), str) and entry["metadata_file"]:
            return {**entry, "metadata_file": True}
        return entry

    return {**old, "tables": {name: kept(name, entry) for name, entry in old["tables"].items() if name != runs_table}} == {
        **document,
        "tables": {name: kept(name, entry) for name, entry in document["tables"].items() if name != runs_table},
    }


def write_committed_snapshot(ctx: Context, snapshot_set: Mapping[str, int], *, moved_files: Collection[str] = ()) -> dict[str, Any]:
    """Create ``catalog_committed_<run>.json`` once and read it back. An object that exists is left alone when its content is this run's state (the ledger entry
    may have moved on because a later run advanced the shared ``publish_runs``, but it must still hold this run's row; so may the metadata file of a table
    in ``moved_files``, see ``same_run_state``); one that differs in anything else stops the step, and nothing is ever replaced."""
    if ctx.store is None:
        raise PublishError("no backup location is configured")
    document = committed_document(ctx, snapshot_set)
    data = canonical(document)
    name = committed_name(ctx.run_id)
    created = ctx.store.put_new(name, data)
    ctx.faults.hit("commit:after_committed_snapshot_write")
    stored = ctx.store.get(name)
    if created and stored != data:
        raise PublishError("the recovery snapshot read back differs from what was written")
    if not created and stored != data and not same_run_state(stored, document, ctx.plan.runs_table, moved_files=moved_files):
        raise PublishError("a different recovery snapshot of this run already exists and is never replaced")
    return {"name": name, "snapshot_sha256": sha256_bytes(stored), "created": created}


def ensure_committed_snapshot(ctx: Context, snapshot_set: Mapping[str, int]) -> dict[str, Any]:
    """The rerun of a committed run: write the snapshot when ``main`` of every table is still this run's set, leave an identical one alone, refuse another.
    When a later commit moved ``main``, this run's state is no longer the catalog's, so nothing is written. A table whose run branch the commit left may have
    a newer metadata file than the stored snapshot (``same_run_state``)."""
    if any(main_head(ctx, name) != snapshot_set[name] for name in snapshot_set):
        return {"name": committed_name(ctx.run_id), "skipped": "main moved after this run"}
    return write_committed_snapshot(ctx, snapshot_set, moved_files=frozenset(branches_left(ctx, snapshot_set)))


def runs_view(ctx: Context, row: Mapping[str, Any]) -> str:
    """A one-row temporary view holding the ``publish_runs`` row."""
    committed = datetime.fromisoformat(str(row["committed_at"]))
    values = {**row, "committed_at": committed, "snapshot_set": json.dumps(row["snapshot_set"], sort_keys=True)}
    schema = ", ".join(f"{name} {kind}" for name, kind in RUNS_COLUMNS)
    view = "publish_run_row"
    ctx.spark.createDataFrame([tuple(values[name] for name, _ in RUNS_COLUMNS)], schema).createOrReplaceTempView(view)
    return view


def ensure_runs_table(ctx: Context) -> None:
    """Create the runs table, or add the columns an older table lacks (``base_run``); old rows read null in an added column."""
    table = ctx.fq(ctx.plan.runs_table)
    if not table_exists(ctx, ctx.plan.runs_table):
        columns = ", ".join(f"{quote(name)} {kind}" for name, kind in RUNS_COLUMNS)
        with named_failure(ctx.plan.runs_table, "creating the table"):
            ctx.sql(CREATE_TABLE, table=table, columns=columns)
        return
    with named_failure(ctx.plan.runs_table, "reading the columns"):
        present = {field.name for field in ctx.spark.table(table).schema.fields}
    missing = [f"{quote(name)} {kind}" for name, kind in RUNS_COLUMNS if name not in present]
    if missing:
        alter_columns(ctx, ctx.plan.runs_table, "adding the missing columns", ADD_COLUMNS, missing)


def commit_receipt(ctx: Context, backup_sha: str, snapshot_set: Mapping[str, int]) -> dict[str, Any]:
    """The ``commit.json`` record of a committed run: the one shape both the first commit and a retry write."""
    return {"schema": SCHEMA, "run_id": ctx.run_id, "backup_sha256": backup_sha, "snapshot_set": dict(snapshot_set), "state": "committed"}


def restore_receipt(path: Path, receipt: Mapping[str, Any]) -> str:
    """Write the receipt of a run whose ``publish_runs`` row exists, or confirm that the receipt on disk is identical; returns its SHA-256.

    An interruption after the row and before the receipt leaves no ``commit.json``. A receipt that records anything else is refused and kept.
    """
    if path.is_file():
        on_disk, sha = read_record(path)
        if on_disk != dict(receipt):
            raise PublishError("commit.json records another commit of this run")
        return sha
    return write_record(path, receipt)


def run_record(ctx: Context, manifest_sha: str, backup: Mapping[str, Any], snapshot_set: Mapping[str, int]) -> dict[str, Any]:
    """The ``publish_runs`` row of this commit. ``base_run`` is the base run a features model set run read; every other run writes none."""
    return {
        "run_id": ctx.run_id,
        "mode": ctx.mode,
        "committed_at": datetime.now(UTC).isoformat(),
        "sealed_sha256": ctx.sealed_sha256,
        "export_manifest_sha256": manifest_sha,
        "backup_name": backup["name"],
        "backup_sha256": backup["backup_sha256"],
        "snapshot_set": dict(snapshot_set),
        "base_run": ctx.base_run,
    }


def error_kind(error: Exception) -> str:
    """The simple class name of an exception, of the Java exception behind a Py4J error when there is one. Its message can hold a catalog response body."""
    java = getattr(error, "java_exception", None)
    return str(java.getClass().getSimpleName()) if java is not None else type(error).__name__


@contextlib.contextmanager
def named_failure(table: str, action: str) -> Iterator[None]:
    """Refuse a failure of the block with the table, the action and the exception's class only. The exception stays chained, so its message (which can hold a
    catalog response body) stays out of the refusal that the command line prints. A refusal of the block itself passes unchanged."""
    try:
        yield
    except PublishError:
        raise
    except Exception as error:
        raise PublishError(f"{table}: {action} failed ({error_kind(error)})") from error


def table_metadata(ctx: Context, name: str) -> tuple[Any, Any]:
    """The table operations and freshly refreshed metadata of a table."""
    with named_failure(name, "reading the table metadata"):
        ops = iceberg_table(ctx, name).operations()
        return ops, ops.refresh()


def require_descendant(ctx: Context, name: str, expected: int | None, candidate: int, metadata: Any = None) -> None:
    """Refuse unless ``expected`` (main's snapshot; None: no main) is the candidate or one of its ancestors in the table metadata (None: refresh it now).

    The walk follows the candidate's parent IDs. A parent that the metadata no longer holds (an expired snapshot) ends the walk, so the commit is refused:
    moving main to a snapshot whose lineage cannot be shown to contain main's head could drop main's commits. Iceberg's fast-forward made the same check.
    """
    if expected is None:
        return
    if metadata is None:
        _, metadata = table_metadata(ctx, name)
    current: int | None = int(candidate)
    with named_failure(name, "reading the ancestors of the candidate"):
        while current is not None:
            if current == expected:
                return
            snapshot = metadata.snapshot(current)
            parent = None if snapshot is None else snapshot.parentId()
            current = None if parent is None else int(parent)
    raise PublishError(f"{name}: main's snapshot {expected} is not an ancestor of the candidate {candidate}, so the commit would drop it; main is not moved")


def commit_main(ctx: Context, name: str, expected: int | None, candidate: int) -> None:
    """Set ``main`` of a table to the candidate snapshot ID in one compare-and-swap commit, only while main is still at ``expected`` (None: no main) and
    ``expected`` is an ancestor of the candidate.

    The commit is ``TableOperations.commit(base, TableMetadata.buildFrom(base).setBranchSnapshot(candidate, "main").build())`` on freshly refreshed
    metadata, with no retry: the REST catalog asserts that main is still at base's snapshot and the file catalog swaps the metadata version, so another
    writer's commit, rollback or branch move between the check here and the swap makes the commit fail instead of being replaced. ``manageSnapshots`` and a
    ``Transaction`` retry on a refreshed base and would undo that writer's change. The ancestry is checked on the same base that the swap uses, so main only
    moves forward along its own lineage.
    """
    ops, base = table_metadata(ctx, name)
    with named_failure(name, "preparing the commit of main"):
        ref = base.ref("main")
        current = None if ref is None else int(ref.snapshotId())
        if current != expected:
            raise PublishError(f"{name}: main moved after the commit's checks (expected {expected}, found {current}); main is not moved")
        if base.snapshot(int(candidate)) is None:
            raise PublishError(f"{name}: the candidate snapshot {candidate} is not in the table; main is not moved")
        require_descendant(ctx, name, expected, candidate, base)
        updated = ctx.spark._jvm.org.apache.iceberg.TableMetadata.buildFrom(base).setBranchSnapshot(int(candidate), "main").build()
    ctx.faults.hit(f"commit:before_cas:{name}")
    with named_failure(name, "the compare-and-swap commit of main"):
        ops.commit(base, updated)


def remove_run_branch(ctx: Context, name: str, candidate: int) -> int | None:
    """Remove the run's branch of a table only while it is still at the candidate; returns the head of a branch that stays (None: no branch is left).

    The removal is one ``TableOperations.commit(base, updated)`` on freshly refreshed metadata whose branch is at the candidate, with ``updated`` =
    ``TableMetadata.buildFrom(base).setRef(branch, marked).removeRef(branch).build()``, where ``marked`` is the branch's ref at the same snapshot with
    another minimum number of snapshots to keep. The builder records the changed ref (a ref equal to the one it holds records nothing; equality includes
    the retention fields) and then the removal, so the REST catalog's ``UpdateRequirements`` sends ``assert-ref-snapshot-id`` for the branch at the
    candidate, and the file catalog swaps the whole metadata version: a writer that moved the branch after the read makes the commit fail instead of losing
    its snapshot. The ref keeps the candidate, so this also holds when the candidate is the table's only snapshot (a first publish whose merge wrote
    nothing). ``DROP BRANCH`` removes by name and checks nothing. A branch that another writer moved and a failed removal leave the branch, and the caller
    names it. A failed lookup of the branch, and a failed removal whose branch cannot be read back (the refresh, the ref lookup or its snapshot ID fails), are
    refused with ``PublishError``, so the caller names the table among the branches whose clean-up is unknown and still writes the run's row.
    """
    ops, base = table_metadata(ctx, name)
    with named_failure(name, "preparing the removal of the run branch"):
        ref = base.ref(ctx.branch)
        if ref is None:
            return None
        head = int(ref.snapshotId())
        if head != candidate:
            return head
        keep = 2 if ref.minSnapshotsToKeep() is not None and int(ref.minSnapshotsToKeep()) == 1 else 1
        iceberg = ctx.spark._jvm.org.apache.iceberg
        marked = iceberg.SnapshotRef.builderFrom(ref).minSnapshotsToKeep(keep).build()
        updated = iceberg.TableMetadata.buildFrom(base).setRef(ctx.branch, marked).removeRef(ctx.branch).build()
    ctx.faults.hit(f"commit:before_drop:{name}")
    try:
        ops.commit(base, updated)
    except Exception as failure:
        _, now = table_metadata(ctx, name)
        with named_failure(name, f"the removal of the run branch failed ({error_kind(failure)}) and reading its head back"):
            ref = now.ref(ctx.branch)
            return None if ref is None else int(ref.snapshotId())
    return None


def branches_left(ctx: Context, snapshot_set: Mapping[str, int]) -> dict[str, int]:
    """The head of each table's run branch that is still present, by table: what a committed run left. It reads the refs only and changes none."""
    heads = {name: table_refs(ctx, name).get(ctx.branch) for name in snapshot_set}
    return {name: head for name, head in heads.items() if head is not None}


def commit_publish(ctx: Context) -> dict[str, Any]:
    """Move ``main`` of every table to its reconciled candidate and write the ``publish_runs`` row last.

    A rerun after a success changes nothing. A rerun after an interruption moves the tables still behind. A table whose ``main`` is
    neither the recorded base nor the candidate stops the commit before any table moves. A rerun that finds the run's row checks the row's mode,
    sealed digest, export manifest digest, backup name and digest and snapshot set against the run's records, then restores a missing ``commit.json``.
    A run that is not yet committed stops before any table moves when its candidates or reconcile record has another fingerprint version than this code.
    Each table moves through ``commit_main``: main lands only on the reconciled candidate and only while it is still at the recorded base that the checks saw.
    A candidate with a column that a later run dropped stops the commit before any table moves (``require_live_columns``).
    A table that still has to move needs its run branch at the candidate and its recorded base among the candidate's ancestors, checked before any table
    moves. A table whose main already holds its candidate (an earlier attempt's swap applied though the attempt failed) is accepted whatever its branch now
    holds. The run's branch of a table is removed only while it is at the candidate (``remove_run_branch``); a branch that another writer moved, or
    whose removal failed, is left and named in ``branches_left``. A removal that failed and whose branch could not be read back either is named in
    ``branches_unknown``; the run row is still written, because every main is right by then. A rerun of a committed run names every run branch still
    present and changes no ref.
    """
    manifest, manifest_sha, _ = verified_export(ctx)
    candidates, candidates_sha = verified_candidates(ctx, manifest_sha)
    reconcile, reconcile_sha = read_record(ctx.path("reconcile.json"))
    backup, backup_sha = read_record(ctx.path("backup.json"))
    if reconcile.get("pass") is not True or reconcile.get("candidates_sha256") != candidates_sha:
        raise PublishError("the reconcile record is not a pass for these candidates")
    if backup.get("read_back") is not True or backup.get("reconcile_sha256") != reconcile_sha or backup.get("run_id") != ctx.run_id:
        raise PublishError("the backup record was not read back for this reconcile record")
    snapshot_set = {name: int(candidates["tables"][name]["candidate_snapshot_id"]) for name in sorted(ctx.plan.tables)}
    existing = committed_run(ctx)
    if existing is not None:
        identity = {
            "mode": ctx.mode,
            "sealed_sha256": ctx.sealed_sha256,
            "export_manifest_sha256": manifest_sha,
            "backup_name": backup["name"],
            "backup_sha256": backup["backup_sha256"],
            "snapshot_set": snapshot_set,
            "base_run": ctx.base_run,
        }
        if any(existing[key] != value for key, value in identity.items()):
            raise PublishError("this run is committed with a different identity, predecessor hash or snapshot set")
        recovery = ensure_committed_snapshot(ctx, snapshot_set)
        sha = restore_receipt(ctx.path("commit.json"), commit_receipt(ctx, backup_sha, snapshot_set))
        return {
            "step": "commit",
            "already_committed": True,
            "tables": len(snapshot_set),
            "record_sha256": sha,
            "recovery_snapshot": recovery,
            "branches_left": branches_left(ctx, snapshot_set),
            "mirror": mirror_after_commit(ctx),
            "dictionaries": dictionaries_after_commit(ctx),
        }
    for label, record in (("candidates", candidates), ("reconcile", reconcile)):
        if record.get("fingerprint_version") != FINGERPRINT_VERSION:
            raise PublishError(
                f"the {label} record has fingerprint version {record.get('fingerprint_version')}, not {FINGERPRINT_VERSION}; "
                "rerun the candidates, reconcile and backup steps before the commit"
            )
    heads = {name: main_head(ctx, name) for name in snapshot_set}
    for name, candidate in snapshot_set.items():
        base = candidates["tables"][name]["base_snapshot_id"]
        if heads[name] not in (base, candidate):
            raise PublishError(f"{name}: main moved since the run started; nothing is committed")
        require_live_columns(ctx, name, candidate)
        if heads[name] == candidate:
            continue  # main already holds the verified candidate (an earlier attempt's swap applied); the branch no longer matters
        branch_head = table_refs(ctx, name).get(ctx.branch)
        if branch_head is None:
            raise PublishError(f"{name}: the run's branch is gone and main is not at the candidate")
        if branch_head != candidate:
            raise PublishError(f"{name}: the branch head is not the reconciled candidate")
        require_descendant(ctx, name, None if base is None else int(base), candidate)
    for name, candidate in snapshot_set.items():
        if heads[name] != candidate:
            ctx.faults.hit(f"commit:before_ff:{name}")
            base = candidates["tables"][name]["base_snapshot_id"]
            commit_main(ctx, name, None if base is None else int(base), candidate)
        ctx.faults.hit(f"commit:after_ff:{name}")
    for name, candidate in snapshot_set.items():
        if main_head(ctx, name) != candidate:
            raise PublishError(f"{name}: main is not at the reconciled candidate after its commit")
    left: dict[str, int] = {}
    unknown: dict[str, str] = {}
    for name, candidate in snapshot_set.items():
        try:
            branch_head = remove_run_branch(ctx, name, candidate)
        except PublishError as error:
            # main is at the candidate, so the clean-up's failure is reported and the run row is still written
            unknown[name] = str(error)
            sys.stderr.write(f"gold publish: {name}: the run branch {ctx.branch} may be left; its clean-up failed: {error}\n")
            continue
        if branch_head is not None:
            left[name] = branch_head
    ctx.faults.hit("commit:before_publish_runs")
    ensure_runs_table(ctx)
    row = run_record(ctx, manifest_sha, backup, snapshot_set)
    with named_failure(ctx.plan.runs_table, "writing the row of this run"):
        ctx.spark.sql(MERGE_RUN.format(table=ctx.fq(ctx.plan.runs_table), view=runs_view(ctx, row)))
    ctx.faults.hit("commit:after_publish_runs")
    recovery = write_committed_snapshot(ctx, snapshot_set)
    ctx.faults.hit("commit:after_committed_snapshot")
    sha = write_record(ctx.path("commit.json"), commit_receipt(ctx, backup_sha, snapshot_set))
    return {
        "step": "commit",
        "already_committed": False,
        "tables": len(snapshot_set),
        "record_sha256": sha,
        "recovery_snapshot": recovery,
        "branches_left": left,
        "branches_unknown": unknown,
        "mirror": mirror_after_commit(ctx),
        "dictionaries": dictionaries_after_commit(ctx),
    }


class LedgerOrder:
    """Where a run stands in the ``publish_runs`` ledger, for the Glue registrations of its tables. The order of the rows is the order of the publishes.

    The ledger is read once, inside ``budget``, and the run's own row must be in it. ``published`` is the snapshot set of that row. ``keep`` is the guard of
    ``glue_mirror.mirror``. A run writes its row before its first registration, so a registration that names a run which the copy does not hold may come from a
    newer publish. The ledger is then read again, once for each such run."""

    def __init__(self, ctx: Context, budget: glue_mirror.Budget) -> None:
        self.ctx, self.budget = ctx, budget
        self.asked: dict[str, Exception | None] = {}
        self.read()

    def read(self) -> None:
        rows = self.budget.run("reading the committed sets", live_runs, self.ctx)
        place = next((index for index, row in enumerate(rows) if row["run_id"] == self.ctx.run_id), None)
        if place is None:
            raise glue_mirror.MirrorError(f"{self.ctx.plan.runs_table} holds no row of run {self.ctx.run_id}")
        invalid = [row["run_id"] for row in rows[place + 1 :] if not isinstance(row["run_id"], str) or not STORED_RUN.fullmatch(row["run_id"])]
        if invalid:
            raise glue_mirror.MirrorError(f"a newer committed set has no valid run ID ({invalid[0]!r}), so no run can be named as its publisher")
        self.published = {str(name): int(snapshot) for name, snapshot in rows[place]["snapshot_set"].items()}
        self.known = {row["run_id"] for row in rows}
        self.later = rows[place + 1 :]

    def newer(self, table: str) -> str | None:
        """The newest later run that published ``table``. No row names the glossary, which every publish of the layer rebuilds: any later run counts for it."""
        return next((row["run_id"] for row in reversed(self.later) if table in row["snapshot_set"] or table not in self.published), None)

    def keep(self, table: str, existing: Mapping[str, Any] | None, snapshot_id: int) -> str | None:
        """Leave ``table`` to a newer run that published it. Any other registration may be replaced."""
        holder = (existing or {}).get("Parameters", {}).get("hai_run_id")
        if self.newer(table) is None and holder and holder != glue_mirror.S3_RUN_ID and holder not in self.known:
            self.ask(holder)
        newer = self.newer(table)
        return None if newer is None else f"{glue_mirror.SUPERSEDED}{newer}"

    def ask(self, holder: str) -> None:
        """Read the ledger again for a run that it did not hold. A read that failed refuses every table of that run and is not repeated."""
        if holder not in self.asked:
            try:
                self.read()
                self.asked[holder] = None
            except Exception as error:
                self.asked[holder] = error
        failure = self.asked[holder]
        if failure is not None:
            raise failure


def mirror_after_commit(ctx: Context, source: Any = None, glue: Any = None, config: Any = None) -> dict[str, Any]:
    """Register the committed snapshot set of this run in Glue.

    The publish is already committed, so this never raises and never undoes it.

    The set comes from the run's own ``publish_runs`` row, not from the live main: a later publish that failed halfway cannot move the mirror to a set that
    was not committed. A table that a newer row names is left to that run (``LedgerOrder``), and the report is then ``superseded`` and names the run. The model
    sets share one ledger and publish different tables, so a newer row of other tables changes nothing. One absolute deadline starts here, before the first
    Spark read. It bounds the read of the ledger, the Glue client setup and every Spark and Glue call, so no step blocks the job past it and no write is issued
    after it. The report goes to ``mirror.json`` in the publish folder, to standard error when it failed, and into the step's JSON line. A retry that is
    superseded or cannot read the ledger keeps the record that the run has. Skipped runs write nothing.
    """
    entered = time.monotonic()
    layer = ctx.plan.namespaces["real"]
    order: LedgerOrder | None = None
    try:
        config = config or glue_mirror.load_config()
        wanted, reason = glue_mirror.tables_to_mirror(config, layer, ctx.mode, list(ctx.plan.tables))
        if not wanted:
            return {"status": "skipped", "reason": reason, "tables": {}}
        budget = glue_mirror.Budget(config.mirror_seconds, started=entered)
        order = LedgerOrder(ctx, budget)
        if source is None:
            source = glue_mirror.SparkSource(ctx.spark, CATALOG, ctx.namespace)
        if glue is None:
            glue = budget.run("creating the Glue client", glue_mirror.glue_client)
        report = glue_mirror.mirror(config, layer, ctx.mode, order.published, source, glue, ctx.run_id, budget, order.keep)
    except Exception as error:
        report = {"status": "failed", "reason": glue_mirror.explain(error), "tables": {}}
    superseded = any(outcome.startswith(glue_mirror.SUPERSEDED) for outcome in report["tables"].values())
    try:
        if (order is not None and not superseded) or not ctx.path("mirror.json").exists():
            write_record(ctx.path("mirror.json"), {"schema": SCHEMA, "run_id": ctx.run_id, **report})
    except OSError as error:
        report["record"] = f"mirror.json was not written: {error.__class__.__name__}"
    if report["status"] == "failed":
        with contextlib.suppress(OSError):
            sys.stderr.write(
                f"{layer} publish: the Glue mirror FAILED and the publish stays committed: {report['reason']}. Rerun this step to retry the mirror.\n"
            )
    return report


def dictionary_namespace(ctx: Context) -> str:
    """The namespace of the plan's dictionaries: ``<layer>_dictionary``, and ``<layer>_dictionary_e2e`` for a test publish."""
    return ident(f"{ctx.plan.namespaces['real']}_dictionary" + ("" if ctx.mode == "real" else "_e2e"))


def iceberg_columns(ctx: Context, name: str, snapshot: int) -> list[tuple[str, str]]:
    """The names and Iceberg types of the columns of ``snapshot``, in table order."""
    with named_failure(name, "reading the published schema"):
        table = iceberg_table(ctx, name)
        schema = table.schemas().get(table.snapshot(int(snapshot)).schemaId())
        return [(str(field.name()), str(field.type().toString())) for field in schema.columns()]


def cause(error: Exception) -> str:
    """One line for a failed dictionary step. This module's own refusals and an error that names a local file say what is wrong; any other error is named by
    its class only, because its message can hold a catalog response body."""
    local = isinstance(error, OSError) and error.filename is not None
    return str(error) if local or isinstance(error, PublishError | glue_mirror.MirrorError) else error_kind(error)


def mirror_dictionaries(
    ctx: Context, space: str, names: Sequence[str], run_id: str, source: Any = None, glue: Any = None, config: Any = None
) -> dict[str, Any]:
    """Register the newest snapshot of each rebuilt dictionary in the layer's dictionary Glue database, under a mirror deadline of its own. The dictionaries
    of a newer publish keep their registration (``LedgerOrder``). Never raises."""
    try:
        config = config or glue_mirror.load_config()
        wanted, reason = glue_mirror.tables_to_mirror(config, space, ctx.mode, names)
        if not wanted:
            return {"status": "skipped", "reason": reason, "tables": {}}
        budget = glue_mirror.Budget(config.mirror_seconds)
        order = LedgerOrder(ctx, budget)
        snapshots = {name: main_snapshot(ctx, space, name, budget) for name in wanted}
        if glue is None:
            glue = budget.run("creating the Glue client", glue_mirror.glue_client)
        source = source or glue_mirror.SparkSource(ctx.spark, CATALOG, space)
        return glue_mirror.mirror(config, space, ctx.mode, snapshots, source, glue, run_id, budget, order.keep)
    except Exception as error:
        return {"status": "failed", "reason": glue_mirror.explain(error), "tables": {}}


def main_snapshot(ctx: Context, space: str, name: str, budget: Any) -> int:
    """The snapshot that ``main`` of ``space.name`` is at, read inside ``budget``."""
    table = f"{CATALOG}.{space}.{ident(name)}"

    def read() -> int:
        with named_failure(f"{space}.{name}", "reading the snapshot of main"):
            return int(ctx.spark.sql(MAIN_SNAPSHOT.format(table=table)).collect()[0][0])

    return int(budget.run(f"reading the snapshot of {space}.{name}", read))


def dictionaries_after_commit(ctx: Context) -> dict[str, Any]:
    """Rebuild the data dictionary of each table of the newest committed set, and the layer's glossary table, then register them in Glue.

    Only silver and gold have dictionaries. The publish is already committed, so this never raises and never undoes it: a failure is in the report, in
    ``dictionary.json`` in the publish folder and on standard error, and a rerun of the commit step rebuilds everything. Only the run that the newest
    ``publish_runs`` row names rebuilds: a retry of a run that a later commit superseded is skipped and its record stays as it is, because a record names the
    snapshots of its own run. A retry that cannot read that row writes over no record either. Each dictionary is replaced whole in one Iceberg commit, and one
    that fails stops no other. One absolute deadline bounds the rebuild.

    The record in ``dictionary.json`` also holds the time the rebuild ended and ``lineage``: each dictionary this step rebuilt with the published snapshot it
    describes, its own new snapshot and whether it uses the glossary table this step rebuilt. The layer job's lineage events and the metadata job's replay of
    them are built from it (``orchestration/ecs_lineage.py``), so a dictionary whose rebuild failed has no entry and draws no edge.
    """
    layer = ctx.plan.namespaces["real"]
    if layer not in DICTIONARY_LAYERS:
        return {"status": "skipped", "reason": f"the {layer} layer has no data dictionaries", "tables": {}}
    from scripts.lakehouse import layer_dictionary as dictionary

    started = time.monotonic()
    outcomes: dict[str, str] = {}
    report: dict[str, Any]
    lineage: dict[str, Any] = {}
    head_is_this_run = False
    try:
        budget = glue_mirror.Budget(DICTIONARY_SECONDS, started=started)
        head = budget.run("reading the newest committed set", published_head, ctx)
        if head is None:
            raise PublishError("no committed snapshot set exists")
        head_run = head.get("run_id")
        if not isinstance(head_run, str) or not STORED_RUN.fullmatch(head_run):
            raise PublishError(f"the newest committed set has no valid run ID ({head_run!r}), so no run can be named as its publisher")
        if head_run != ctx.run_id:
            reason = f"run {ctx.run_id} is superseded by the committed run {head_run}, whose publish rebuilds the dictionaries"
            return {"status": "skipped", "reason": reason, "tables": {}}
        head_is_this_run = True
        described, glossary = dictionary.layer_texts(ctx.config_root, layer)
        space = dictionary_namespace(ctx)
        budget.run(f"checking namespace {space}", ensure_namespace, ctx, space)
        snapshots = {name: int(snapshot) for name, snapshot in dict(head["snapshot_set"]).items()}
        edges: dict[str, dict[str, Any]] = {}
        glossary_table: list[str] = []

        def replace_named(name: str, rows: Any, schema: str) -> int:
            with named_failure(f"{space}.{name}", "replacing the dictionary"):
                return dictionary.replace_table(ctx.spark, f"{CATALOG}.{space}.{ident(name)}", rows, schema)

        def rebuild(name: str) -> int:
            columns: list[tuple[str, str]] = []
            if name == dictionary.GLOSSARY_TABLE:
                rows, schema = dictionary.glossary_rows(glossary), dictionary.GLOSSARY_SCHEMA
            else:
                columns = budget.run(f"reading the schema of {name}", iceberg_columns, ctx, name, snapshots[name])
                rows = dictionary.layer_rows(columns, described.get(name), glossary)
                schema = dictionary.LAYER_SCHEMA
            count = int(budget.run(f"replacing {space}.{name}", replace_named, name, rows, schema, write=True))
            written = str(main_snapshot(ctx, space, name, budget))
            if name == dictionary.GLOSSARY_TABLE:
                glossary_table.append(written)
            else:
                edges[name] = {"describes": str(snapshots[name]), "snapshot": written, "glossary": dictionary.uses_glossary_table(columns, glossary)}
            return count

        rebuilt: list[str] = []
        for name in [*sorted(snapshots), dictionary.GLOSSARY_TABLE]:
            try:
                outcomes[name] = f"{rebuild(name)} rows"
                rebuilt.append(name)
            except Exception as error:
                outcomes[name] = f"failed: {cause(error)}"
        lineage = {
            "glossary_snapshot": glossary_table[0] if glossary_table else None,
            "tables": {name: {**edge, "glossary": edge["glossary"] and bool(glossary_table)} for name, edge in edges.items()},
        }
        failed = {name: text for name, text in outcomes.items() if text.startswith("failed")}
        report = {"status": "failed" if failed else "ok", "namespace": space, "tables": outcomes}
        if failed:
            report["reason"] = f"{len(failed)} of {len(outcomes)} dictionaries failed; the first: {next(iter(failed))} {next(iter(failed.values()))}"
        if rebuilt:
            report["mirror"] = mirror_dictionaries(ctx, space, rebuilt, head_run)
    except Exception as error:
        report = {"status": "failed", "reason": cause(error), "tables": outcomes}
    report["seconds"] = round(time.monotonic() - started, 1)
    try:
        rebuilt_record = {"lineage": lineage, "completed_at": datetime.now(UTC).isoformat(timespec="seconds")} if lineage else {}
        if head_is_this_run or not ctx.path("dictionary.json").exists():
            write_record(ctx.path("dictionary.json"), {"schema": SCHEMA, "run_id": ctx.run_id, **report, **rebuilt_record})
    except OSError as error:
        report["record"] = f"dictionary.json was not written: {error.__class__.__name__}"
    mirrored = report.get("mirror", {})
    if report["status"] == "failed":
        with contextlib.suppress(OSError):
            sys.stderr.write(
                f"{layer} publish: the data dictionaries FAILED and the publish stays committed: {report['reason']}. Rerun this step to rebuild them.\n"
            )
    elif mirrored.get("status") == "failed":
        with contextlib.suppress(OSError):
            sys.stderr.write(
                f"{layer} publish: the Glue mirror of the data dictionaries FAILED and the publish stays committed: {mirrored['reason']}. Rerun this step.\n"
            )
    return report


def published_head(ctx: Context) -> dict[str, Any] | None:
    """The newest ``publish_runs`` row: a reader reads this first and then reads only the snapshot IDs it names."""
    if not table_exists(ctx, ctx.plan.runs_table):
        return None
    with named_failure(ctx.plan.runs_table, "reading the newest publish run"):
        rows = ctx.sql(SELECT_HEAD, columns=runs_select(ctx), table=ctx.fq(ctx.plan.runs_table)).collect()
    return run_row(rows[0]) if rows else None


def published_runs(ctx: Context) -> list[dict[str, Any]]:
    """Every committed set, oldest first."""
    if not table_exists(ctx, ctx.plan.runs_table):
        return []
    with named_failure(ctx.plan.runs_table, "reading the publish runs"):
        rows = ctx.sql(SELECT_ALL_RUNS, columns=runs_select(ctx), table=ctx.fq(ctx.plan.runs_table)).collect()
    return [run_row(row) for row in rows]


def live_runs(ctx: Context) -> list[dict[str, Any]]:
    """Every committed set of now, oldest first. The Iceberg catalog of a Spark session keeps a loaded table for at least 30 seconds, so without the refresh a
    second read misses the row that another job committed since the first one."""
    if table_exists(ctx, ctx.plan.runs_table):
        with named_failure(ctx.plan.runs_table, "refreshing the publish runs"):
            ctx.sql(REFRESH_TABLE, table=ctx.fq(ctx.plan.runs_table))
    return published_runs(ctx)


def newest_rows(rows: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """The newest committed row that names each table. ``rows`` are in commit order, oldest first (``published_runs``)."""
    return {name: row for row in rows for name in row["snapshot_set"]}


def build_store(plan: Plan, local: Path | None) -> BackupStore | None:
    """The backup store of this run: a folder next to the local warehouse offline, the S3 prefix from the contract otherwise."""
    if local is not None:
        return FolderStore(local.parent / "catalog_backup")
    if plan.backup_prefix is None:
        return None
    import boto3

    deployment = json.loads(Path("/workspace/infra/deployment.auto.tfvars.json").read_text())
    session = boto3.Session(region_name=os.environ["AWS_REGION"])
    return S3Store(session.client("s3"), str(deployment["data_bucket_name"]), plan.backup_prefix)


def parse(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=STEPS)
    parser.add_argument("--run", required=True)
    parser.add_argument("--mode", action=Once, required=True, choices=MODES, help="the run's publish mode")
    parser.add_argument("--sealed-sha256", required=True)
    parser.add_argument("--accepted-result-sha256", required=True, help="the digest of the consumer result that the launcher accepted")
    parser.add_argument("--publish-dir", default=DEFAULT_PUBLISH_DIR)
    parser.add_argument("--local-warehouse", help="a throwaway file catalog for the offline runs; refused when a catalog URI is set")
    return parser.parse_args(list(argv))


def main(argv: Sequence[str] | None = None) -> int:
    """Run one step. Prints one JSON line with counts and hashes; a refusal prints its reason to standard error and exits 1."""
    args = parse(sys.argv[1:] if argv is None else argv)
    local = Path(args.local_warehouse) if args.local_warehouse else None
    if local is not None and os.environ.get("POLARIS_URI"):
        sys.stderr.write("gold publish: a local warehouse is refused when a catalog URI is set\n")
        return 1
    plan = load_plan()
    publish_dir = Path(args.publish_dir)
    try:
        from scripts.lakehouse.session import spark_session

        spark = spark_session(f"gold_publish_{args.step}", local)
        try:
            ctx = Context(
                spark,
                plan,
                args.run,
                args.mode,
                publish_dir,
                args.sealed_sha256,
                build_store(plan, local) if args.step in ("backup", "commit") else None,
                create_namespace=local is not None,
                accepted_result_sha256=args.accepted_result_sha256,
            )
            steps = {"candidates": publish_candidates, "reconcile": reconcile_candidates, "backup": catalog_backup, "commit": commit_publish}
            sys.stdout.write(json.dumps(steps[args.step](ctx)) + "\n")
        finally:
            spark.stop()
    except PublishError as error:
        sys.stderr.write(f"gold publish: {error}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
