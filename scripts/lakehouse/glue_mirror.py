"""Mirror published Iceberg tables into read-only Glue registrations for Athena. Polaris stays the catalog and the source of truth.

After a publish commits, ``gold_publish.mirror_after_commit`` calls ``mirror``; the silver and features publishes commit through the same engine
(``gold_publish.commit_publish``), so they call it too, and the silver and gold publishes also register the data dictionaries they rebuild, in the
``silver_dictionary`` and ``gold_dictionary`` databases (``gold_publish.mirror_dictionaries``). After a bronze load commits,
``bronze_mirror.mirror_after_load`` calls it for the loaded tables and for the dictionary of each (the ``bronze_dictionary`` layer, a Glue database of its own).
For every table that the publish contract names, all Public research data, the mirror makes one Glue table. Its ``metadata_location`` is the metadata
file of the table's committed snapshot, taken from the ``publish_runs`` row of the run. A repeat with the same file, snapshot and run writes nothing. A run
never replaces the registration of a newer publish of the same table: every write carries the version of the registration that was judged by the ledger
(``gold_publish.LedgerOrder``), and Glue refuses it when another run wrote in between. Only mode ``real`` and the layers of
``config/lakehouse/athena_mirror.json`` are mirrored, so test namespaces and the runs table never reach Glue (``violations``). The Glue registrations are also
what the OpenMetadata Glue connector reads (owner decision of Nov 7 2026), because OpenMetadata 2.0.7 has no Iceberg connector. The mirror never raises and
stops at ``mirror_seconds``: a failure comes back in the report.

``python -m scripts.lakehouse.glue_mirror check --layer silver|gold|features`` compares each registration with Polaris and exits 1 on any difference.
Each table of the layer is compared at the newest run that published it, the tables of the model sets included. A table that no run published is named and is
no difference. It writes nothing.

``python -m scripts.lakehouse.glue_mirror register --source s3 --layer silver|gold|features|bronze|all [--dry-run] [--bucket NAME]`` registers the tables
that are already published, without Spark and without Polaris. The bronze layer has no publish step and no ``publish_runs`` table, so it has no
``check``. Its load registers its own tables when it commits (``bronze_mirror``), and ``register`` fills or repairs it, for the tables that
``config/lakehouse/bronze_tables.json`` lists and the bronze tables that silver's dbt sources name (so every silver input resolves). It does not take the
``bronze_dictionary`` layer: only the bronze load registers the dictionaries. A bronze table that a complete bronze run record
(``lakehouse/bronze_runs/<run>/check.json``) skipped for lack of a source object, that no record loaded and that has no metadata file in S3 has no table
yet and is named as left out, unless silver reads it. Every other table without a metadata file, or whose newest one has no main branch, fails with ``no
committed publish found`` and the command exits 1, also before the first publish of a model set: the command reads no publish ledger, so it cannot tell a
table that was never published from one that is lost. ``check`` reads the ledger. The other tables are registered in the same run.
It reads each table's metadata files in S3 and registers the snapshot that the main branch of the newest metadata file points to, never a staged or audit
branch snapshot. A table whose metadata cannot be resolved without doubt is refused and named: no file, two files with one version number, a file name that
is not numbered, a file that Iceberg cannot read (``PARTS`` lists its fields), a location that is not the table folder, a main that is missing or not a
branch, or a type the mirror cannot map. The registration records the run ``registered_from_s3``. A later publish replaces it. A registration that a publish
wrote is kept when it names its run, is whole for an Iceberg reader (``registration_gap``) and names a file of the table with the registered snapshot
committed (``table_state``). It fails by name otherwise. A rerun with unchanged metadata writes nothing. ``--dry-run`` plans and writes nothing. The caller
needs Glue write access (the administrator profile; the project user has none) and read access to the bucket.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import importlib
import itertools
import json
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, NamedTuple, Protocol

from orchestration.interface import glue_name, rendered_glue_names
from scripts import s3_listing
from scripts.command_flags import Once

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG = REPO_ROOT / "config/lakehouse/athena_mirror.json"
RENDERED_INPUTS = REPO_ROOT / "infra/iam/deployment.auto.tfvars.json"
# The layers with a publish contract and a publish_runs table: their publishes register tables and ``check`` compares them with Polaris.
PUBLISHED_LAYERS = ("silver", "gold", "features")
# Bronze has no publish_runs table, so no check; its load registers the loaded tables itself (``bronze_mirror``). ``register`` covers the tables that
# ``config/lakehouse/bronze_tables.json`` lists and the ones that silver's dbt sources read.
MIRRORED_LAYERS = ("bronze", *PUBLISHED_LAYERS)
# The generated bronze data dictionaries: a configured layer with a Glue database of its own, registered only by the bronze load (``bronze_mirror``), so the
# by-hand ``register`` and ``check`` do not take it. A load registers every dictionary of its tables again, so a rerun repairs a failed registration.
DICTIONARY_LAYER = "bronze_dictionary"
# The dictionaries of the silver and gold tables, registered only by the publish that rebuilds them (``gold_publish.mirror_dictionaries``).
PUBLISH_DICTIONARY_LAYERS = ("silver_dictionary", "gold_dictionary")
CONFIG_LAYERS = (*MIRRORED_LAYERS, DICTIONARY_LAYER, *PUBLISH_DICTIONARY_LAYERS)
BRONZE_TABLES = REPO_ROOT / "config/lakehouse/bronze_tables.json"
SILVER_BRONZE_SOURCES = REPO_ROOT / "dbt/models/silver/staging/_bronze__sources.yml"
# The bronze tables that silver reads, derived on the host from the dbt sources above and staged with the bronze job (the Spark image has no dbt or yaml).
SILVER_READERS = REPO_ROOT / "config/lakehouse/bronze_silver_readers.json"
SILVER_REASON = "a silver model reads it"
# The publish contract of each mirrored layer: the features publish is the gold engine with its own contract (scripts/features/features_publish.py).
LAYER_CONTRACTS = {
    "silver": REPO_ROOT / "data_contracts/lakehouse/silver_publish.json",
    "gold": REPO_ROOT / "data_contracts/lakehouse/gold_contract.json",
    "features": REPO_ROOT / "data_contracts/lakehouse/features_publish.json",
}
POINTER = re.compile(r"s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/(?:[^/]+/)*metadata/[^/]+\.metadata\.json")
# The newest metadata file whose current snapshot is the committed one. A later publish that failed halfway moves main, but not this answer.
COMMITTED_METADATA_FILE = "SELECT file FROM {table}.metadata_log_entries WHERE latest_snapshot_id = {snapshot} ORDER BY timestamp DESC LIMIT 1"
CONNECT_SECONDS = 5
READ_SECONDS = 20
# The AWS library sends a Glue call once: the rounds of ``current`` and ``register`` own the repeats, because only they stop at the deadline.
GLUE_ATTEMPTS = 1
S3_ATTEMPTS = 2
READ_ROUNDS = 2
WRITE_ROUNDS = 3
REPEAT_PAUSE = 0.5
# The Iceberg formats that write a table ID and the branches into every metadata file.
FORMATS = (2, 3)
# What makes a Glue table an Iceberg registration for a reader: Iceberg refuses another ``table_type``.
TABLE_TYPE = "EXTERNAL_TABLE"
TABLE_FORMAT = "ICEBERG"
TABLE_NAME = re.compile(r"[a-z][a-z0-9_]{0,127}")
LOCATION_CUT = "/metadata/"
S3_RUN_ID = "registered_from_s3"
METADATA_FILE = re.compile(r"(?P<version>[0-9]{5,})-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.metadata\.json")
SCALAR_TYPES = {
    "boolean": "boolean",
    "int": "int",
    "long": "bigint",
    "float": "float",
    "double": "double",
    "date": "date",
    "time": "string",
    "timestamp": "timestamp",
    "timestamptz": "timestamp",
    "timestamp_ns": "timestamp",
    "timestamptz_ns": "timestamp",
    "string": "string",
    "uuid": "string",
    "binary": "binary",
}
DECIMAL_TYPE = re.compile(r"decimal\((?P<precision>[0-9]+),\s*(?P<scale>[0-9]+)\)")
FIXED_TYPE = re.compile(r"fixed\[[0-9]+\]")


class MirrorError(RuntimeError):
    """One table cannot be mirrored; the message says why in plain words."""


class MirrorDeadline(MirrorError):
    """The one absolute deadline of a mirror run passed."""


class Budget:
    """One absolute deadline, started when the hook is entered. Every blocking step runs through ``run``, so none can hold the publish job past it.

    A step that is still running at the deadline is abandoned: its result is discarded and no later step starts. A step cannot be interrupted once it
    is inside a Spark or Glue call, so ``run`` reports that and a write that was already issued is reported as possibly landed. ``end`` is fixed before any
    worker exists. A worker marks itself with that same number as its first act and then checks it again, so one that the system starts or resumes after the
    deadline begins no read and no write, and a client of ``guarded_client`` refuses a request that the AWS library is still preparing at the deadline
    (``sdk_logs.request_deadline``). A request that left the library before the deadline can still open its connection and land after it.
    """

    def __init__(self, seconds: float, started: float | None = None) -> None:
        self.seconds = seconds
        self.end = (time.monotonic() if started is None else started) + seconds
        self.stopped = threading.Event()

    def remaining(self) -> float:
        return self.end - time.monotonic()

    def run(self, label: str, work: Callable[..., Any], *arguments: Any, write: bool = False, **keywords: Any) -> Any:
        """Run ``work`` in a helper thread and wait for it until the deadline. Every call, read or write, checks the deadline again as the worker starts."""
        from scripts.sdk_logs import DeadlineReached, request_deadline

        passed = f"the mirror deadline of {self.seconds:g} seconds passed before {label}"
        left = self.remaining()
        if left <= 0 or self.stopped.is_set():
            raise MirrorDeadline(passed)
        box: dict[str, Any] = {}

        def target() -> None:
            try:
                with request_deadline(self.end):
                    if self.stopped.is_set() or self.remaining() <= 0:
                        raise MirrorDeadline(passed)
                    box["value"] = work(*arguments, **keywords)
            except DeadlineReached:
                box["error"] = MirrorDeadline(passed)
            except BaseException as error:
                box["error"] = error

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        thread.join(left)
        if thread.is_alive():
            self.stopped.set()
            if write:
                raise MirrorDeadline(
                    f"the mirror deadline of {self.seconds:g} seconds passed during {label}: the write may have landed or may still land, "
                    "so rerun the step to register again and, for a published layer, run check"
                )
            raise MirrorDeadline(f"the mirror deadline of {self.seconds:g} seconds passed during {label}")
        if "error" in box:
            raise box["error"]
        return box.get("value")


@dataclass(frozen=True)
class Layer:
    namespace: str
    database: str


@dataclass(frozen=True)
class MirrorConfig:
    enabled: bool
    marker: str
    layers: Mapping[str, Layer]
    mirror_seconds: float = 300


class Source(Protocol):
    """The Polaris side: the current metadata file and the columns of a published table."""

    def pointer(self, table: str, snapshot_id: int) -> str | None: ...

    def columns(self, table: str) -> list[tuple[str, str]]: ...


def error_kind(error: Exception) -> str:
    """The simple class name of an exception, of the Java exception behind a Py4J error when there is one. Its message can hold a catalog response body."""
    java = getattr(error, "java_exception", None)
    return str(java.getClass().getSimpleName()) if java is not None else type(error).__name__


@contextlib.contextmanager
def catalog_read(action: str) -> Iterator[None]:
    """Refuse a failed catalog read of the block with the action and the exception's class only (``error_kind``): the mirror report is printed and stored."""
    try:
        yield
    except MirrorError:
        raise
    except Exception as error:
        raise MirrorError(f"{action} failed ({error_kind(error)})") from error


class SparkSource:
    """Polaris read through the publish step's Spark session."""

    def __init__(self, spark: Any, catalog: str, namespace: str) -> None:
        self.spark = spark
        self.catalog = catalog
        self.namespace = namespace

    def fq(self, table: str) -> str:
        if not TABLE_NAME.fullmatch(table):
            raise MirrorError(f"{table!r} is not a plain table name")
        return f"{self.catalog}.{self.namespace}.{table}"

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        with catalog_read(f"reading the metadata file of {table}"):
            rows = self.spark.sql(COMMITTED_METADATA_FILE.format(table=self.fq(table), snapshot=int(snapshot_id))).collect()
        return str(rows[0][0]) if rows else None

    def columns(self, table: str) -> list[tuple[str, str]]:
        with catalog_read(f"reading the columns of {table}"):
            return [(str(name), "timestamp" if kind == "timestamp_ntz" else str(kind)) for name, kind in self.spark.table(self.fq(table)).dtypes]


def glue_type(kind: Any, path: str = "type") -> str:
    """The Glue column type of the Iceberg type at ``path``; a type the mirror cannot map is refused."""
    if isinstance(kind, str):
        if kind in SCALAR_TYPES:
            return SCALAR_TYPES[kind]
        decimal = DECIMAL_TYPE.fullmatch(kind)
        if decimal:
            return f"decimal({decimal['precision']},{decimal['scale']})"
        if FIXED_TYPE.fullmatch(kind):
            return "binary"
    elif isinstance(kind, dict):
        if kind["type"] == "list":
            return f"array<{glue_type(kind['element'], f'{path}.element')}>"
        if kind["type"] == "map":
            return f"map<{glue_type(kind['key'], f'{path}.key')},{glue_type(kind['value'], f'{path}.value')}>"
        if kind["type"] == "struct":
            parts = [f"{field['name']}:{glue_type(field['type'], f'{path}.fields[{index}].type')}" for index, field in enumerate(kind["fields"])]
            return f"struct<{','.join(parts)}>"
    raise MirrorError(f"{path} has no Glue type")


class NoMainBranch(MirrorError):
    """A whole metadata file of a table to which nothing was ever committed."""


def whole_number(low: int, high: int) -> Callable[[Any], bool]:
    return lambda value: type(value) is int and low <= value <= high


def word(names: str) -> Callable[[Any], bool]:
    pattern = re.compile(names, re.IGNORECASE)
    return lambda value: isinstance(value, str) and pattern.fullmatch(value) is not None


INTEGER, LONG = 2**31, 2**63
# The plain types of a metadata field, each with its test.
PLAIN: dict[str, Callable[[Any], bool]] = {
    "integer": whole_number(-INTEGER, INTEGER - 1),
    "positive integer": whole_number(1, INTEGER - 1),
    "long": whole_number(-LONG, LONG - 1),
    "count": whole_number(0, LONG - 1),
    "positive long": whole_number(1, LONG - 1),
    "text": lambda value: isinstance(value, str),
    "flag": lambda value: isinstance(value, bool),
    "branch or tag": word("branch|tag"),
    "struct": lambda value: value == "struct",
    "asc or desc": word("asc|desc"),
    "nulls-first or nulls-last": word("nulls-first|nulls-last"),
    "type name": word(
        "|".join(SCALAR_TYPES)
        + r"|unknown|variant|geometry\s*(\([^)]*\))?|geography\s*(\([^,]*(,\s*\w*\s*)?\))?|fixed\[\s*\d+\s*\]|decimal\(\s*\d+\s*,\s*\d+\s*\)"
    ),
}


# What the parser does without a field: it refuses the file, it accepts a field that is left out, or it also accepts a null.
REFUSED, ACCEPTED, NULL = "refused", "accepted", "null"


class Field(NamedTuple):
    """A field that the parser of Iceberg reads: its name, its type and what the parser does without it. The parser reads it in ``formats`` only, and not at
    all beside the field ``instead``, None for a field without one: no name in a file is None."""

    name: str
    kind: str
    absent: str = REFUSED
    formats: tuple[int, ...] = FORMATS
    instead: str | None = None


# Every part of a metadata file with the fields that the parsers of Iceberg 1.11.0 read (``TableMetadataParser`` and the parsers that it calls). A type is a
# plain one, the name of a part, or a list, a map or a log of one. ``table_state`` judges the format version, which picks the fields, and the location.
PARTS: dict[str, tuple[Field, ...]] = {
    "metadata": (
        Field("table-uuid", "text"),
        Field("last-sequence-number", "long"),
        Field("last-updated-ms", "long"),
        Field("last-column-id", "integer"),
        Field("current-schema-id", "integer"),
        Field("schemas", "list of schema"),
        Field("default-spec-id", "integer"),
        Field("partition-specs", "list of partition spec"),
        Field("last-partition-id", "integer"),
        Field("default-sort-order-id", "integer"),
        Field("sort-orders", "list of sort order"),
        Field("next-row-id", "long", formats=(3,)),
        Field("properties", "map of text", ACCEPTED),
        Field("current-snapshot-id", "long", NULL),
        Field("refs", "map of ref", ACCEPTED),
        Field("snapshots", "list of snapshot", ACCEPTED),
        Field("encryption-keys", "list of encryption key", ACCEPTED),
        Field("statistics", "list of statistics file", ACCEPTED),
        Field("partition-statistics", "list of partition statistics file", ACCEPTED),
        Field("snapshot-log", "log of snapshot entry", ACCEPTED),
        Field("metadata-log", "log of metadata entry", ACCEPTED),
    ),
    "snapshot": (
        Field("snapshot-id", "long"),
        Field("timestamp-ms", "long"),
        Field("manifest-list", "text", ACCEPTED),
        Field("manifests", "list of text", instead="manifest-list"),
        Field("sequence-number", "long", ACCEPTED),
        Field("parent-snapshot-id", "long", ACCEPTED),
        Field("summary", "map of text", ACCEPTED),
        Field("schema-id", "integer", NULL),
        Field("first-row-id", "count", NULL),
        Field("added-rows", "count", NULL),
        Field("key-id", "text", NULL),
    ),
    "ref": (
        Field("snapshot-id", "long"),
        Field("type", "branch or tag"),
        Field("min-snapshots-to-keep", "positive integer", NULL),
        Field("max-snapshot-age-ms", "positive long", NULL),
        Field("max-ref-age-ms", "positive long", NULL),
    ),
    "schema": (
        Field("type", "struct"),
        Field("schema-id", "integer", NULL),
        Field("identifier-field-ids", "list of integer", NULL),
        Field("fields", "list of column"),
    ),
    "column": (Field("id", "integer"), Field("name", "text"), Field("required", "flag"), Field("type", "type"), Field("doc", "text", NULL)),
    "struct type": (Field("fields", "list of column"),),
    "list type": (Field("element-id", "integer"), Field("element", "type"), Field("element-required", "flag")),
    "map type": (
        Field("key-id", "integer"),
        Field("key", "type"),
        Field("value-id", "integer"),
        Field("value", "type"),
        Field("value-required", "flag"),
    ),
    "partition spec": (Field("spec-id", "integer"), Field("fields", "list of partition field")),
    "partition field": (Field("name", "text"), Field("transform", "text"), Field("source-id", "integer"), Field("field-id", "integer", ACCEPTED)),
    "sort order": (Field("order-id", "integer"), Field("fields", "list of sort field")),
    "sort field": (
        Field("transform", "text"),
        Field("source-id", "integer"),
        Field("direction", "asc or desc"),
        Field("null-order", "nulls-first or nulls-last"),
    ),
    "encryption key": (
        Field("key-id", "text"),
        Field("key-metadata", "text"),
        Field("encrypted-by-id", "text", NULL),
        Field("properties", "map of text", ACCEPTED),
    ),
    "statistics file": (
        Field("snapshot-id", "long"),
        Field("statistics-path", "text"),
        Field("file-size-in-bytes", "long"),
        Field("file-footer-size-in-bytes", "long"),
        Field("blob-metadata", "list of statistics blob"),
    ),
    "statistics blob": (
        Field("type", "text"),
        Field("snapshot-id", "long"),
        Field("sequence-number", "long"),
        Field("fields", "list of integer"),
        Field("properties", "map of text", ACCEPTED),
    ),
    "partition statistics file": (Field("snapshot-id", "long"), Field("statistics-path", "text"), Field("file-size-in-bytes", "long")),
    "snapshot entry": (Field("timestamp-ms", "long"), Field("snapshot-id", "long")),
    "metadata entry": (Field("timestamp-ms", "long"), Field("metadata-file", "text")),
}
# The parser takes two times of a log for ordered within this clock skew.
CLOCK_SKEW_MS = 60_000


def entries_of(value: Any) -> list[Any]:
    """The entries of a list or an object. The parser takes a log of any other type for an empty one."""
    return list(value.values()) if isinstance(value, dict) else value if isinstance(value, list) else []


def unreadable(value: Any, kind: str, version: int, path: str = "") -> str | None:
    """The first part of ``value`` that the parser of Iceberg refuses in a file of format ``version``, as its path and why. None when it reads ``value`` as a
    ``kind``, one of ``PLAIN``, of ``PARTS`` or a list, map or log of one. The answer repeats no value and no name that the file chose, so an entry of an
    object is named by its position."""
    if kind in PLAIN:
        return None if PLAIN[kind](value) else f"{path} is not {kind}"
    if kind == "type":
        if not isinstance(value, dict):
            return unreadable(value, "type name", version, path)
        if value.get("type") not in ("struct", "list", "map"):
            return f"{path}.type is not struct, list or map"
        kind = f"{value['type']} type"
    shape, _, item = kind.partition(" of ")
    if (shape == "list" and not isinstance(value, list)) or (shape not in ("list", "log") and not isinstance(value, dict)):
        return f"{path} is not a {shape}"
    if not item:
        read = [field for field in PARTS[kind] if version in field.formats and (field.instead is None or field.instead not in value)]
        missing = [field.instead or field.name for field in read if field.absent == REFUSED and field.name not in value]
        if missing:
            return f"{path}.{missing[0]} is missing".removeprefix(".")
        held = [field for field in read if field.name in value and not (field.absent == NULL and value[field.name] is None)]
        parts = [(f"{path}.{field.name}".removeprefix("."), value[field.name], field.kind) for field in held]
    else:
        parts = [(f"{path}[{index}]", entry, item) for index, entry in enumerate(entries_of(value))]
    return next((found for name, entry, part in parts if (found := unreadable(entry, part, version, name)) is not None), None)


def branches(document: Mapping[str, Any]) -> Mapping[str, Any]:
    """The branches and tags of a readable ``document``. Without the field, Iceberg takes the current snapshot for main."""
    current = document.get("current-snapshot-id")
    derived = {} if current in (None, -1) else {"main": {"snapshot-id": current, "type": "branch"}}
    refs: Mapping[str, Any] = document.get("refs", derived)
    return refs


def contradiction(document: Mapping[str, Any]) -> str | None:
    """The first rule between the fields of a readable ``document`` that Iceberg refuses to break, as the path of a field and why. None when all hold."""
    snapshots, refs, current = document.get("snapshots", []), branches(document), document.get("current-snapshot-id")
    listed, schemas = {item["snapshot-id"] for item in snapshots}, {item.get("schema-id") or 0 for item in document["schemas"]}
    rules: list[tuple[bool, str]] = [
        (document["current-schema-id"] in schemas, "current-schema-id names no schema of the file"),
        (len(schemas) == len(document["schemas"]), "schemas holds one ID twice"),
        (len(listed) == len(snapshots), "snapshots holds one ID twice"),
        ("main" not in refs or refs["main"]["snapshot-id"] == current != -1, "current-snapshot-id is not the snapshot of main"),
    ]
    for name, key in (("partition-specs", "spec-id"), ("sort-orders", "order-id")):
        rules.append((bool(document[name]), f"{name} is empty"))
        rules.append((len({item[key] for item in document[name]}) == len(document[name]), f"{name} holds one ID twice"))
    for index, item in enumerate(document["partition-specs"]):
        numbered = sum("field-id" in field for field in item["fields"])
        rules.append((numbered in (0, len(item["fields"])), f"partition-specs[{index}].fields has a field-id for some fields only"))
    for index, item in enumerate(document["sort-orders"]):
        rules.append(((item["order-id"] == 0) == (not item["fields"]), f"sort-orders[{index}].order-id is not 0 for an order without fields only"))
    for index, item in enumerate(snapshots):
        newer = item.get("sequence-number", 0) > document["last-sequence-number"]
        rules.append((not newer, f"snapshots[{index}].sequence-number is higher than last-sequence-number"))
        lineage = "manifest-list" not in item or item.get("first-row-id") is None or item.get("added-rows") is not None
        rules.append((lineage, f"snapshots[{index}].added-rows is missing beside first-row-id"))
    rules.append((current is None or current < 0 or current in listed, "current-snapshot-id names no snapshot of the file"))
    for index, ref in enumerate(refs.values()):
        rules.append((ref["snapshot-id"] in listed, f"refs[{index}] names no snapshot of the file"))
        kept = [ref.get(rule) for rule in ("min-snapshots-to-keep", "max-snapshot-age-ms")]
        rules.append((ref["type"].lower() == "branch" or kept == [None, None], f"refs[{index}] is a tag with a rule for the snapshots of a branch"))
    for name in ("snapshot-log", "metadata-log"):
        times = [*(entry["timestamp-ms"] for entry in entries_of(document.get(name))), document["last-updated-ms"]]
        ordered = all(late - early >= -CLOCK_SKEW_MS for early, late in itertools.pairwise(times))
        rules.append((ordered, f"{name} is not in the order of time up to last-updated-ms"))
    return next((why for right, why in rules if not right), None)


@dataclass(frozen=True)
class TableState:
    """The committed state of a table as one of its metadata files holds it."""

    file: str
    uuid: str
    main: int
    snapshots: Mapping[int, Mapping[str, Any]]
    fields: Sequence[Mapping[str, Any]]


def table_state(document: Mapping[str, Any], location: str, file: str) -> TableState:
    """Read the metadata document of ``file`` as the committed state of the table at ``location``. The one judge of a metadata file: a new registration, one
    that is kept and one that is unchanged all rest on it. A file that the parser of Iceberg refuses is refused by the field (``PARTS`` and
    ``contradiction``). A field that the parser can do without may be missing, but a broken one is refused, because the parser reads it and no reader could
    then open the table. That column IDs, default values and transforms fit the schema is not judged. The mirror adds five rules of its own: format 2 or 3, a
    table ID, the location of the table, a schema with columns and a main that is a branch."""

    def require(right: bool, why: str) -> None:
        if not right:
            raise MirrorError(f"{file}: {why}")

    version = document.get("format-version")
    require(type(version) is int and version in FORMATS, "format-version is not 2 or 3")
    broken = unreadable(document, "metadata", int(version or 0)) or contradiction(document)
    require(broken is None, str(broken))
    require(document["table-uuid"] != "", "table-uuid is empty")
    require(document.get("location") == location, f"location is not {location}")
    fields = next(item["fields"] for item in document["schemas"] if (item.get("schema-id") or 0) == document["current-schema-id"])
    require(bool(fields), "current-schema-id names a schema without columns")
    main = branches(document).get("main")
    if main is None:
        raise NoMainBranch(f"{file} has no main branch")
    require(main["type"].lower() == "branch", "refs.main is not a branch")
    return TableState(file, document["table-uuid"], main["snapshot-id"], {item["snapshot-id"]: item for item in document["snapshots"]}, fields)


class S3Source:
    """The table side read from the metadata files in S3, with no Spark and no Polaris. It only reads.

    The folder of a table is exactly ``lakehouse/<namespace>/<table>``. Its metadata files are the numbered ``<version>-<uuid>.metadata.json`` files in
    ``metadata/``; the highest version is the newest. The committed snapshot is the one that the main branch of the newest file points to, and that file is the
    one to register, the same rule as the Polaris query. Anything that leaves the answer open is a ``MirrorError``.
    """

    def __init__(self, s3: Any, bucket: str, namespace: str) -> None:
        self.s3 = s3
        self.bucket = bucket
        self.namespace = namespace
        self.listed: dict[str, list[tuple[int, str]]] = {}
        self.documents: dict[str, dict[str, Any]] = {}

    def folder(self, table: str) -> str:
        if not TABLE_NAME.fullmatch(table):
            raise MirrorError(f"{table!r} is not a plain table name")
        return f"lakehouse/{self.namespace}/{table}"

    def files(self, table: str) -> list[tuple[int, str]]:
        """The metadata files of the table, newest first."""
        if table not in self.listed:
            prefix = f"{self.folder(table)}/metadata/"
            found: list[tuple[int, str]] = []

            def listing() -> list[Any]:
                pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
                return list(s3_listing.checked(pages, s3_listing.OBJECTS, lambda reason: MirrorError(f"{table}: {prefix}: {reason}")))

            pages = at("S3", listing)
            for page in pages:
                for item in page.get("Contents", []):
                    name = item["Key"][len(prefix) :]
                    if not name.endswith(".metadata.json"):
                        continue
                    match = METADATA_FILE.fullmatch(name)
                    if match is None:
                        raise MirrorError(f"{table}: {name} is not a numbered metadata file name")
                    found.append((int(match["version"]), item["Key"]))
            if not found:
                raise MirrorError(f"{NO_PUBLISH}no metadata file under {prefix}")
            if len({version for version, _ in found}) != len(found):
                raise MirrorError(f"{table}: two metadata files carry the same version number")
            self.listed[table] = sorted(found, reverse=True)
        return self.listed[table]

    def document(self, key: str) -> dict[str, Any]:
        if key not in self.documents:
            raw = object_body(self.s3, self.bucket, key)
            try:
                document = json.loads(raw)
            except ValueError as error:
                raise MirrorError(f"{key.rsplit('/', 1)[-1]} is not JSON") from error
            if not isinstance(document, dict):
                raise MirrorError(f"{key.rsplit('/', 1)[-1]} is not a metadata document")
            self.documents[key] = document
        return self.documents[key]

    def read_state(self, table: str, key: str) -> TableState:
        return table_state(self.document(key), f"s3://{self.bucket}/{self.folder(table)}", f"s3://{self.bucket}/{key}")

    def newest(self, table: str) -> TableState:
        """The committed state of the table now, from its newest metadata file. Without one, or without a main branch in it, there is no committed publish."""
        try:
            return self.read_state(table, self.files(table)[0][1])
        except NoMainBranch as error:
            raise MirrorError(f"{NO_PUBLISH}{error}") from error

    def registered(self, config: MirrorConfig, table: str, existing: Mapping[str, Any]) -> None:
        """Refuse the registration ``existing`` unless it is whole and names a file of this table that has the registered snapshot committed."""
        gap = registration_gap(config, existing)
        if gap is not None:
            raise MirrorError(f"the registration is not whole ({gap}): nothing was changed")
        held, root = existing["Parameters"], f"s3://{self.bucket}/"
        file = held["metadata_location"]
        if table_folder(file) != f"{root}{self.folder(table)}":
            raise MirrorError(f"the registration names no metadata file of the table ({file!r}): nothing was changed")
        try:
            state = self.read_state(table, file.removeprefix(root))
        except Exception as error:
            if glue_error_code(error) != "NoSuchKey":
                raise
            raise MirrorError(f"the metadata file of the registration does not exist ({file}): nothing was changed") from error
        if str(state.main) != held["hai_snapshot_id"]:
            raise MirrorError(f"the metadata file of the registration does not have the registered snapshot on main ({file}): nothing was changed")
        if state.uuid != self.newest(table).uuid:
            raise MirrorError(f"the metadata file of the registration has another table-uuid than the newest one ({file}): nothing was changed")

    def relation(self, table: str, held: int, wanted: int) -> str:
        """How the snapshot ``held`` stands to ``wanted`` in the newest metadata file: same, ancestor, newer, unlisted or unrelated.

        An ancestor is a snapshot that the file lists and that is on the parent chain of ``wanted``. A snapshot that the file does not list is unlisted, even
        when a parent pointer names it: it cannot be shown to be older. Newer is a listed snapshot with a higher sequence number than ``wanted``. Any other
        listed snapshot is unrelated.
        """
        if held == wanted:
            return "same"
        entries = self.newest(table).snapshots
        if held not in entries:
            return "unlisted"
        step: Any = wanted
        seen: set[Any] = set()
        while step is not None and step not in seen:
            seen.add(step)
            step = entries[step].get("parent-snapshot-id") if step in entries else None
            if step == held:
                return "ancestor"
        if entries[held].get("sequence-number", 0) > entries[wanted].get("sequence-number", 0):
            return "newer"
        return "unrelated"

    def pointer(self, table: str, snapshot_id: int) -> str | None:
        state = self.newest(table)
        return state.file if state.main == snapshot_id else None

    def columns(self, table: str) -> list[tuple[str, str]]:
        state = self.newest(table)
        return [(field["name"], glue_type(field["type"], f"{state.file}: current schema, fields[{index}].type")) for index, field in enumerate(state.fields)]


class DryRunGlue:
    """The Glue client of a dry run: reads go through, a write is dropped. The mirror then reports what it would have done."""

    def __init__(self, glue: Any) -> None:
        self.glue = glue

    def get_table(self, **arguments: Any) -> Any:
        return self.glue.get_table(**arguments)

    def create_table(self, **arguments: Any) -> dict[str, Any]:
        return {}

    def update_table(self, **arguments: Any) -> dict[str, Any]:
        return {}


def load_config(path: Path = CONFIG, environ: Mapping[str, str] | None = None) -> MirrorConfig:
    document = json.loads(path.read_text())
    layers = {name: Layer(item["namespace"], glue_name(item["database"], environ)) for name, item in document["layers"].items()}
    return MirrorConfig(document["enabled"] is True, document["mirror_marker"], layers, float(document["mirror_seconds"]))


def violations(config: MirrorConfig) -> list[str]:
    """Why the config may not be used: a layer other than ``CONFIG_LAYERS`` (a qualification namespace is none) or a namespace other than the layer's own."""
    found: list[str] = []
    for layer, spec in config.layers.items():
        if layer not in CONFIG_LAYERS:
            found.append(f"layer {layer} may not be mirrored: only {', '.join(CONFIG_LAYERS)}")
        elif spec.namespace != layer:
            found.append(f"layer {layer} names namespace {spec.namespace}, not {layer}")
    return found


def tables_to_mirror(config: MirrorConfig, layer: str, mode: str, published: Sequence[str]) -> tuple[list[str], str]:
    """The tables this publish mirrors, or none with the reason."""
    spec = config.layers.get(layer)
    if not config.enabled:
        return [], "the mirror is off in config/lakehouse/athena_mirror.json"
    if mode != "real":
        return [], f"mode {mode} is a test mode"
    if spec is None or spec.namespace != layer:
        return [], f"namespace {layer} is not mirrored"
    wanted = list(dict.fromkeys(published))
    return wanted, "" if wanted else f"the {layer} publish named no table"


def glue_error_code(error: Exception) -> str | None:
    """The service error code of ``error``, or None for any error without one: no response, a response that is not a mapping, no ``Error`` or no code."""
    response = getattr(error, "response", None)
    detail = response.get("Error") if isinstance(response, Mapping) else None
    code = detail.get("Code") if isinstance(detail, Mapping) else None
    return str(code) if code else None


SERVICE_TAG = "hai_service"


def at(service: str, work: Callable[..., Any], *arguments: Any, **keywords: Any) -> Any:
    """Run one service interaction and tag any error it raises with the ``service`` that was called (``S3`` or ``Glue``), unless a deeper call tagged it first.
    ``work`` holds the whole interaction, every page it iterates and every body it reads. ``explain`` reads the tag, so a failure is named after the call that
    was made, never after the code it carries."""
    try:
        return work(*arguments, **keywords)
    except Exception as error:
        if getattr(error, SERVICE_TAG, None) is None:
            with contextlib.suppress(AttributeError, TypeError):
                setattr(error, SERVICE_TAG, service)
        raise


def object_body(s3: Any, bucket: str, key: str) -> bytes:
    """The whole body of one S3 object. The request and the body read are one S3 interaction, so a failure of either is tagged S3."""
    return bytes(at("S3", lambda: s3.get_object(Bucket=bucket, Key=key)["Body"].read()))


def explain(error: Exception, service: str = "Glue") -> str:
    """The cause of a failure in one line: the service error code with the service that answered it (the one ``at`` tagged, else ``service``), or else the
    error's type and message. An AWS SDK error without a code (a broken stream, a timeout, no connection) also names the tagged service. It never raises,
    whatever the error carries."""
    from botocore.exceptions import BotoCoreError

    code = glue_error_code(error)
    called = getattr(error, SERVICE_TAG, None)
    if code:
        return f"{code} from {called or service}"
    kind = f"{type(error).__name__} from {called}" if called and isinstance(error, BotoCoreError) else type(error).__name__
    try:
        return f"{kind}: {error}"
    except Exception:
        return kind


# The service codes of a fault that passes, beside every answer with a server status (500 or higher).
PASSING_CODES = frozenset({"ThrottlingException", "Throttling", "TooManyRequestsException", "OperationTimeoutException"})


def passing(error: Exception) -> bool:
    """Whether a call may work when it is sent again: no connection, no answer, a server error or a throttled call. A write that ended this way may
    have landed."""
    from botocore.exceptions import ConnectionError as NoConnection
    from botocore.exceptions import HTTPClientError

    response = getattr(error, "response", None)
    answer = response.get("ResponseMetadata") if isinstance(response, Mapping) else None
    status = answer.get("HTTPStatusCode") if isinstance(answer, Mapping) else None
    return isinstance(error, NoConnection | HTTPClientError) or glue_error_code(error) in PASSING_CODES or (status or 0) >= 500


def pause(budget: Budget | None) -> None:
    """Wait before a call is repeated, never past the deadline."""
    time.sleep(REPEAT_PAUSE if budget is None else max(0.0, min(REPEAT_PAUSE, budget.remaining())))


def current(glue: Any, database: str, table: str, budget: Budget | None = None) -> dict[str, Any] | None:
    """The registration of ``table``, None without one. A read that met a passing fault is sent again, ``READ_ROUNDS`` reads in all, each inside ``budget``."""
    sent = 0
    while True:
        sent += 1
        try:
            read = functools.partial(at, "Glue", glue.get_table, DatabaseName=database, Name=table)
            answer = read() if budget is None else budget.run(f"reading the registration of {table}", read)
            table_document: dict[str, Any] = answer["Table"]
            return table_document
        except Exception as error:
            if glue_error_code(error) == "EntityNotFoundException":
                return None
            if sent == READ_ROUNDS or not passing(error):
                raise
            pause(budget)


def client_config(attempts: int) -> Any:
    """Short timeouts and at most ``attempts`` requests for each call, so a missing network path fails fast instead of holding the publish job."""
    from botocore.config import Config

    return Config(connect_timeout=CONNECT_SECONDS, read_timeout=READ_SECONDS, retries={"total_max_attempts": attempts, "mode": "standard"})


def guarded_client(service: Literal["glue", "s3"], attempts: int) -> Any:
    """A client that sends no request of a ``Budget`` step after the deadline of that step."""
    import boto3

    from scripts.sdk_logs import guard_client

    client = boto3.Session(region_name=os.environ["AWS_REGION"]).client(service, config=client_config(attempts))
    guard_client(client)
    return client


def glue_client() -> Any:
    return guarded_client("glue", GLUE_ATTEMPTS)


def s3_client() -> Any:
    return guarded_client("s3", S3_ATTEMPTS)


# Judges the registration that was just read, None for a table without one, before any write. An outcome string leaves the table as it is, None lets the write
# go on and a MirrorError refuses it.
Guard = Callable[[str, Mapping[str, Any] | None, int], str | None]
# How Glue refuses a write that lost its race: the update carries an old version, the table to create exists or the table to update is gone.
LOST_RACE = frozenset({"ConcurrentModificationException", "AlreadyExistsException", "EntityNotFoundException"})
SUPERSEDED = "superseded by run "
NOT_PUBLISHED = "not published yet: "
# The one name of a table that ``register`` finds without a committed publish: never published or lost, it cannot tell which.
NO_PUBLISH = "no committed publish found: "


def read_again(glue: Any, database: str, table: str, budget: Budget, refused: Exception | None) -> dict[str, Any] | None:
    """The registration for the next round of ``register``. When the write before it ended with ``refused``, a fault that leaves open whether it landed, a
    read that fails says so."""
    try:
        return current(glue, database, table, budget)
    except Exception as error:
        if refused is None or not passing(refused):
            raise
        cause = str(error) if isinstance(error, MirrorError) else explain(error)
        raise MirrorError(
            f"a write of {database}.{table} got no usable answer ({explain(refused)}) and the registration could not be read again ({cause}): "
            "the write may have landed, so rerun the step to register again"
        ) from error


def register(
    config: MirrorConfig, spec: Layer, table: str, snapshot_id: int, run_id: str, source: Source, glue: Any, budget: Budget, guard: Guard | None = None
) -> str:
    """Create or move one registration to the committed snapshot's metadata file; returns created, updated, unchanged or the outcome of ``guard``.

    ``guard`` judges the registration that each round reads, and the write of that round carries the version of the same registration, so Glue refuses it when
    another writer came between. The table is then read and judged again, for at most ``WRITE_ROUNDS`` writes and one last read inside ``budget``. That read
    also finds a write that landed although its answer was lost. Without a guard nothing judges what another writer registered, so the write is only repeated
    while the registration keeps the version of the round before, and any other one ends it with the error of the write.
    """
    if not TABLE_NAME.fullmatch(table):
        raise MirrorError("the table name is not a plain lower-case name")
    pointer = budget.run(f"reading the metadata file of {table}", source.pointer, table, snapshot_id)
    if pointer is not None and not POINTER.fullmatch(pointer):
        raise MirrorError("the metadata file is not an s3:// path that ends in .metadata.json")
    columns: list[tuple[str, str]] = []
    judged: str | None = None
    refused: Exception | None = None
    for sent in range(WRITE_ROUNDS + 1):
        existing = read_again(glue, spec.database, table, budget, refused)
        held = {} if existing is None else existing.get("Parameters", {})
        if existing is not None and held.get(config.marker) != "true":
            raise MirrorError(f"Glue already holds {spec.database}.{table} and it is not a mirror: nothing was changed")
        kept = guard(table, existing, snapshot_id) if guard is not None else None
        if kept is not None:
            return kept
        if pointer is None:
            raise MirrorError(f"Polaris holds no metadata file for the committed snapshot {snapshot_id}: the registration was not changed")
        if existing is not None and registration_gap(config, existing, pointer, snapshot_id, run_id) is None:
            return "unchanged"
        version = None if existing is None else existing.get("VersionId")
        if refused is not None and guard is None and version != judged:
            raise refused
        if sent == WRITE_ROUNDS:
            break
        judged = version
        columns = columns or budget.run(f"reading the columns of {table}", source.columns, table)
        try:
            return write_registration(glue, spec.database, table_input(config, table, snapshot_id, run_id, pointer, columns, existing), existing, budget)
        except Exception as error:
            refused = error
            if passing(error):
                pause(budget)
            elif glue_error_code(error) not in LOST_RACE:
                raise
    cause = "" if refused is None else explain(refused)
    raise MirrorError(f"{WRITE_ROUNDS} writes of {spec.database}.{table} did not land, the last one with {cause}: rerun the step to register it")


def registration_parameters(config: MirrorConfig, pointer: str, snapshot: int | str, run_id: str) -> dict[str, str]:
    return {"table_type": TABLE_FORMAT, "metadata_location": pointer, config.marker: "true", "hai_snapshot_id": str(snapshot), "hai_run_id": run_id}


def table_folder(pointer: str) -> str:
    return pointer.rsplit(LOCATION_CUT, 1)[0]


def registration_gap(
    config: MirrorConfig, existing: Mapping[str, Any], pointer: str | None = None, snapshot: int | None = None, run_id: str | None = None
) -> str | None:
    """The first part of the Glue table ``existing`` that an Iceberg reader or the mirror cannot use, None for a whole registration. ``pointer``, ``snapshot``
    and ``run_id`` are the values that it must hold. Without them, any metadata file, snapshot ID and run that it names will do. It judges what ``table_input``
    writes, so the two cannot differ. The columns are not compared."""
    held = existing.get("Parameters") or {}
    file, folder = str(held.get("metadata_location", "")), (existing.get("StorageDescriptor") or {}).get("Location")
    if existing.get("TableType") != TABLE_TYPE:
        return f"TableType is {existing.get('TableType')!r}, not {TABLE_TYPE!r}"
    if not POINTER.fullmatch(file):
        return f"metadata_location is no metadata file: {file!r}"
    if folder != table_folder(file):
        return f"Location is {folder!r}, not the table folder of {file!r}"
    snapshot_id, run = held.get("hai_snapshot_id") if snapshot is None else snapshot, held.get("hai_run_id") if run_id is None else run_id
    if not str(snapshot_id).isdigit():
        return f"hai_snapshot_id is no snapshot ID: {snapshot_id!r}"
    if not isinstance(run, str) or (run_id is None and not run):
        return "hai_run_id is missing"
    for name, value in registration_parameters(config, pointer or file, str(snapshot_id), run).items():
        if held.get(name) != value:
            return f"{name} is {held.get(name)!r}, not {value!r}"
    return None


def table_input(
    config: MirrorConfig, table: str, snapshot_id: int, run_id: str, pointer: str, columns: Sequence[tuple[str, str]], existing: Mapping[str, Any] | None
) -> dict[str, Any]:
    """The Glue table that registers ``pointer`` in the place of ``existing``."""
    parameters = registration_parameters(config, pointer, snapshot_id, run_id)
    replaced = None if existing is None else existing["Parameters"].get("metadata_location")
    if replaced is not None and replaced != pointer:
        parameters["previous_metadata_location"] = replaced
    return {
        "Name": table,
        "TableType": TABLE_TYPE,
        "Parameters": parameters,
        "StorageDescriptor": {"Columns": [{"Name": name, "Type": kind} for name, kind in columns], "Location": table_folder(pointer)},
    }


def write_registration(glue: Any, database: str, document: Mapping[str, Any], existing: Mapping[str, Any] | None, budget: Budget) -> str:
    """Send one write: a create for a table without a registration, or an update at the version of ``existing``. Returns created or updated."""
    table = document["Name"]
    if existing is None:
        try:
            budget.run(f"creating the registration of {table}", at, "Glue", glue.create_table, write=True, DatabaseName=database, TableInput=document)
        except Exception as error:
            if glue_error_code(error) == "EntityNotFoundException":
                raise MirrorError(f"database {database} does not exist: apply the Athena mirror stack first") from error
            raise
        return "created"
    budget.run(
        f"updating the registration of {table}",
        at,
        "Glue",
        glue.update_table,
        write=True,
        DatabaseName=database,
        TableInput=document,
        VersionId=existing["VersionId"],
    )
    return "updated"


def mirror(
    config: MirrorConfig,
    layer: str,
    mode: str,
    snapshots: Mapping[str, int],
    source: Source,
    glue: Any,
    run_id: str = "",
    budget: Budget | None = None,
    guard: Guard | None = None,
) -> dict[str, Any]:
    """Mirror the newest committed snapshot set of one layer. Never raises: each table's outcome and any failure are in the report.

    ``snapshots`` maps each table to its committed snapshot ID. Each registration points at the metadata file of that snapshot, not at the live main,
    which a later publish that failed halfway may have moved. Every Spark read and Glue call runs under one absolute deadline (``budget``, which the hook
    starts when it is entered). After it passes, no further step starts and the tables not reached are reported failed. The status is failed when a table
    failed, else superseded when ``guard`` left a table to a newer run, else ok or unchanged.
    """
    wanted, reason = tables_to_mirror(config, layer, mode, list(snapshots))
    if not wanted:
        return {"status": "skipped", "reason": reason, "tables": {}}
    budget = budget or Budget(config.mirror_seconds)
    outcomes: dict[str, str] = {}
    for table in wanted:
        try:
            outcomes[table] = register(config, config.layers[layer], table, snapshots[table], run_id, source, glue, budget, guard)
        except Exception as error:
            outcomes[table] = "failed: " + (str(error) if isinstance(error, MirrorError) else explain(error))
    failed = [table for table, outcome in outcomes.items() if outcome.startswith("failed")]
    superseded = [outcome for outcome in outcomes.values() if outcome.startswith(SUPERSEDED)]
    status = "failed" if failed else "superseded" if superseded else "unchanged" if set(outcomes.values()) == {"unchanged"} else "ok"
    report: dict[str, Any] = {"status": status, "tables": outcomes}
    if failed:
        report["reason"] = "; ".join(f"{table} {outcomes[table]}" for table in failed)
    elif superseded:
        report["reason"] = "; ".join(f"{superseded.count(outcome)} of {len(outcomes)} tables {outcome}" for outcome in dict.fromkeys(superseded))
    return report


def check(config: MirrorConfig, layer: str, snapshots: Mapping[str, int], source: Source, glue: Any, run_id: str) -> dict[str, Any]:
    """Compare each table's Glue registration with the committed snapshot set's metadata file, snapshot and run, and judge whether it is whole. Reads only."""
    spec = config.layers[layer]
    outcomes: dict[str, str] = {}
    for table, snapshot_id in snapshots.items():
        try:
            wanted = source.pointer(table, snapshot_id)
            found = current(glue, spec.database, table)
            if found is None:
                outcomes[table] = "missing in Glue"
            elif found.get("Parameters", {}).get(config.marker) != "true":
                outcomes[table] = "in Glue but not a mirror"
            elif wanted is None:
                outcomes[table] = f"no Polaris metadata file for the committed snapshot {snapshot_id}"
            else:
                held = found["Parameters"].get("metadata_location")
                same_snapshot = found["Parameters"].get("hai_snapshot_id") == str(snapshot_id)
                held_run = found["Parameters"].get("hai_run_id")
                gap = registration_gap(config, found, wanted, snapshot_id, run_id)
                if gap is None:
                    outcomes[table] = "match"
                elif held != wanted or not same_snapshot:
                    outcomes[table] = f"differs: committed {wanted} (snapshot {snapshot_id}), Glue {held}"
                elif held_run != run_id:
                    outcomes[table] = f"stale run: Glue records run {held_run}, the committed run is {run_id}"
                else:
                    outcomes[table] = f"differs: {gap}"
        except Exception as error:
            outcomes[table] = "unreadable: " + (str(error) if isinstance(error, MirrorError) else explain(error))
    return {"ok": all(outcome == "match" for outcome in outcomes.values()), "tables": outcomes}


def names_publish_run(run: Any) -> bool:
    """Whether a registration's run is one that a publish or a bronze load records: a run ID, one of the form before the present one or a load by hand."""
    from scripts.lakehouse import bronze_mirror
    from scripts.lakehouse.gold_publish_record import STORED_RUN

    return isinstance(run, str) and (run == bronze_mirror.HAND_RUN or any(form.fullmatch(run) for form in (STORED_RUN, bronze_mirror.RUN_ID)))


def register_from_s3(config: MirrorConfig, layer: str, tables: Sequence[str], s3: Any, bucket: str, glue: Any, dry_run: bool = False) -> dict[str, Any]:
    """Register the published tables of one layer from their metadata files in S3. Never raises: each table's outcome is in the report.

    The tables are the ones the layer's publish contract names. One absolute deadline bounds every S3 read and Glue call. A table that cannot be resolved
    is reported failed and the others go on, also a table without a committed publish. A registration that a publish wrote stays as it is, also when the
    publish lands while the metadata is read. One that names no run or that ``S3Source.registered`` refuses stays too and is reported failed: a rerun of the
    publish's commit step writes it again. A registration of this command is replaced when its snapshot is an ancestor of the one to write, or when it names
    the same snapshot and is refused. With ``dry_run`` nothing is written.
    """
    wanted, reason = tables_to_mirror(config, layer, "real", tables)
    if not wanted:
        return {"status": "skipped", "reason": reason, "tables": {}}
    spec = config.layers[layer]
    budget = Budget(config.mirror_seconds)
    source = S3Source(s3, bucket, spec.namespace)
    outcomes: dict[str, str] = {}
    snapshots: dict[str, int] = {}

    def keep_publish(table: str, existing: Mapping[str, Any]) -> str:
        """The outcome of a table that a publish registered, after the proof that the registration is whole."""
        run = existing.get("Parameters", {}).get("hai_run_id")
        if not names_publish_run(run):
            raise MirrorError(f"the registration names no publish run ({run!r}): nothing was changed")
        budget.run(f"reading the registered metadata file of {table}", source.registered, config, table, existing)
        return f"kept: registered by publish run {run}"

    for table in wanted:
        try:
            held = current(glue, spec.database, table, budget) if TABLE_NAME.fullmatch(table) else None
            parameters = {} if held is None else held.get("Parameters", {})
            if parameters.get(config.marker) == "true" and parameters.get("hai_run_id") != S3_RUN_ID:
                outcomes[table] = keep_publish(table, held or {})
                continue
            snapshots[table] = budget.run(f"reading the metadata of {table}", source.newest, table).main
        except Exception as error:
            outcomes[table] = "failed: " + (str(error) if isinstance(error, MirrorError) else explain(error))

    def keep_or_refuse(table: str, existing: Mapping[str, Any] | None, snapshot_id: int) -> str | None:
        """Leave a publish's registration, an identical one and anything that is not provably older. Only an ancestor registration is replaced, and one at the
        same snapshot that is not whole."""
        if existing is None:
            return None
        held = existing.get("Parameters", {})
        if held.get("hai_run_id") != S3_RUN_ID:
            return keep_publish(table, existing)
        theirs = str(held.get("hai_snapshot_id", ""))
        if not theirs.isdigit():
            raise MirrorError(
                f"the registration holds no readable snapshot ID ({theirs!r}), and cannot be shown older than the one to write: nothing was changed"
            )
        relation = source.relation(table, int(theirs), snapshot_id)
        if relation == "same":
            try:
                budget.run(f"reading the registered metadata file of {table}", source.registered, config, table, existing)
            except MirrorDeadline:
                raise
            except MirrorError:
                return None
            return "unchanged"
        if relation != "ancestor":
            why = {"newer": "is newer than", "unlisted": "is not listed in the newest metadata, so it cannot be shown to be an ancestor of"}.get(
                relation, "is not an ancestor of"
            )
            raise MirrorError(f"the registration holds snapshot {theirs}, which {why} the snapshot that register would write: nothing was changed")
        return None

    if snapshots:
        report = mirror(config, layer, "real", snapshots, source, DryRunGlue(glue) if dry_run else glue, S3_RUN_ID, budget, keep_or_refuse)
        outcomes.update(report["tables"])
    failed = any(outcome.startswith("failed") for outcome in outcomes.values())
    changed = any(outcome in ("created", "updated") for outcome in outcomes.values())
    return {"status": "failed" if failed else "ok" if changed else "unchanged", "tables": outcomes}


def silver_bronze_sources(path: Path = SILVER_BRONZE_SOURCES) -> set[str]:
    """Every bronze table that a silver dbt model reads, from the dbt sources file. A source that the mirror cannot name by its table name is refused."""
    yaml = importlib.import_module("yaml")

    tables: set[str] = set()
    for source in yaml.safe_load(path.read_text())["sources"]:
        if source.get("schema") != "bronze":
            raise MirrorError(f"the dbt source {source['name']} is not in the bronze schema: the mirror lists bronze tables only")
        for table in source["tables"]:
            if "identifier" in table or not TABLE_NAME.fullmatch(str(table["name"])):
                raise MirrorError(f"the dbt source table {table['name']} has an identifier or a name that is not a plain table name: register cannot name it")
            tables.add(str(table["name"]))
    return tables


def silver_readers_file(path: Path = SILVER_READERS) -> set[str]:
    """The bronze tables that a silver model reads, from the small file derived from the dbt sources (``silver_bronze_sources``) that the Spark image can read.
    The bronze run E2E and ``tests/test_bronze_glue_hook_unsourced.py`` fail when the file and the dbt sources differ."""
    return {str(name) for name in json.loads(path.read_text())["tables"]}


def omission_decision(
    candidates: Sequence[str],
    *,
    s3: Any,
    bucket: str,
    glue: Any,
    database: str,
    readers: Collection[str],
    storage: Any,
    table_map: Mapping[str, Any],
    budget: Budget | None = None,
    roots: tuple[str, ...] | None = None,
) -> tuple[list[str], dict[str, str]]:
    """The one rule for leaving a bronze table out of a registration, shared by ``register`` and the bronze load's hook: ``(left out, kept with its reason)``.

    A table may be left out only when no silver model reads it, it has no metadata file in S3, no Glue entry (only a real table-not-found answer counts) and no
    source object or observation history in its own source collection under ``roots`` (``bronze_source_history.source_evidence``, delete-marked manifests
    included; None takes the loader's own roots). A table that fails any condition is kept (required). An S3 listing, a Glue call or a history read that fails
    raises ``MirrorError``: nothing is guessed. With a ``budget`` every read runs under its absolute deadline.
    """
    from scripts.lakehouse import bronze_source_history

    def run(label: str, function: Callable[..., Any], *arguments: Any) -> Any:
        return budget.run(label, function, *arguments) if budget is not None else function(*arguments)

    kept: dict[str, str] = {name: SILVER_REASON for name in candidates if name in readers}
    rest = [name for name in candidates if name not in kept]

    def in_s3() -> None:
        for name in rest:
            if has_metadata(s3, bucket, name):
                kept[name] = "its table metadata exists in S3"

    def in_glue() -> None:
        for name in rest:
            if name not in kept and current(glue, database, name, budget) is not None:
                kept[name] = "a Glue table of that name exists"

    def in_sources() -> None:
        left = [name for name in rest if name not in kept]
        if left:
            for name in sorted(bronze_source_history.source_evidence(storage, bucket, dict(table_map), left, roots)):
                kept[name] = bronze_source_history.HISTORY_REASON

    for label, step, text, service in (
        ("listing the table metadata in S3", in_s3, "the bronze table metadata in S3 cannot be listed", "S3"),
        ("reading the Glue registrations", in_glue, "Glue could not say whether a bronze table exists", "Glue"),
        ("listing the source collections", in_sources, "the source collection of a bronze table cannot be listed", "S3"),
    ):
        try:
            run(label, step)
        except Exception as error:
            raise MirrorError(f"{text}: {explain(error, service)}") from error
    return [name for name in candidates if name not in kept], kept


def bronze_loader_tables(path: Path = BRONZE_TABLES) -> list[str]:
    """The side tables that every bronze load commits beside the mapped tables: ``classification.loader_tables`` of the bronze table map."""
    return sorted(json.loads(path.read_text())["classification"]["loader_tables"])


def bronze_table_set(tables: Iterable[str], loader_tables: Iterable[str] | None = None) -> list[str]:
    """The bronze tables to mirror for ``tables`` that a load or the table map names: those tables and the loader side tables. The bronze load's hook
    (``bronze_mirror``) and the by-hand ``register`` both take their set from this function, so they cannot disagree."""
    return sorted({*tables, *(bronze_loader_tables() if loader_tables is None else loader_tables)})


def model_set_tables() -> list[str]:
    """The table of each model set of the features layer. Each set has a publish of its own, after the publish of the contract's tables."""
    from scripts.features import feature_schema

    return sorted(str(spec["table"]) for spec in feature_schema.load_schema()["model_sets"].values())


def layer_tables(layer: str) -> list[str]:
    """The tables a layer mirrors: those of its publish contract, for features also the table of each model set, and for bronze the listed tables, the loader
    side tables and the sources of silver."""
    if layer == "bronze":
        listed = {str(item["table"]) for item in json.loads(BRONZE_TABLES.read_text())["tables"]}
        return sorted({*bronze_table_set(listed), *silver_bronze_sources()})
    tables = list(layer_plan(layer).tables)
    return [*tables, *model_set_tables()] if layer == "features" else tables


def has_metadata(s3: Any, bucket: str, table: str) -> bool:
    """Whether the bronze table has any metadata file in S3: a table with one exists in the catalog, whatever a bronze run record says."""
    prefix = f"lakehouse/bronze/{table}/metadata/"

    def any_file() -> bool:
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        checked = s3_listing.checked(pages, s3_listing.OBJECTS, lambda reason: MirrorError(f"{table}: {prefix}: {reason}"))
        return any(item["Key"].endswith(".metadata.json") for page in checked for item in page.get("Contents", []))

    return bool(at("S3", any_file))


def bronze_table_map() -> dict[str, Any]:
    """The committed bronze table map, whose collections and selectors an omission is reconciled with."""
    from scripts.lakehouse import bronze

    return bronze.load_table_map(BRONZE_TABLES)


def left_out_line(layer: str, table: str, roots: Sequence[str]) -> str:
    """The by-hand register's report line for a table it leaves out, with the read roots its source history was checked under."""
    return (
        f"{layer}.{table}: left out: a bronze run record skipped it and no run loaded it "
        f"(no source object yet; no source history under the read roots: {list(roots)})\n"
    )


def bronze_register_tables(s3: Any, bucket: str, glue: Any, database: str, sources: Any = None) -> tuple[list[str], list[str], dict[str, str]]:
    """The bronze tables ``register`` registers, the declared tables it leaves out and, for each candidate it keeps, why.

    A bronze run record only proposes an omission: some complete record skips the table and no record loaded it. ``omission_decision`` (the rule the bronze
    load's hook shares) then decides: a table that a silver model reads, that has a metadata file in S3, a Glue entry or a source object or observation history
    stays required and flows to normal metadata resolution, which fails clearly when its metadata is missing. A run record, a Glue call or a listing that
    fails raises ``MirrorError``: nothing is guessed.
    """
    from scripts.lakehouse import bronze, bronze_source_history, bronze_unsourced

    listed = layer_tables("bronze")
    try:
        unsourced = bronze_unsourced.read_unsourced(s3, bucket)
        candidates = sorted(set(unsourced) & set(listed))
        readers = silver_bronze_sources()
    except Exception as error:
        raise MirrorError(f"the bronze run records cannot be read as evidence: {explain(error, 'S3')}") from error
    if not candidates:
        return listed, [], {}
    storage = sources if sources is not None else bronze.S3Storage.from_client(s3)
    left_out, kept = omission_decision(
        candidates,
        s3=s3,
        bucket=bucket,
        glue=glue,
        database=database,
        readers=readers,
        storage=storage,
        table_map=bronze_table_map(),
        roots=bronze_source_history.READ_ROOTS,
    )
    return [name for name in listed if name not in left_out], left_out, kept


def layer_plan(layer: str) -> Any:
    """The publish plan of a mirrored layer, read from its own contract."""
    from scripts.lakehouse import gold_publish

    return gold_publish.load_plan(LAYER_CONTRACTS[layer])


def committed_sets(spark: Any, layer: str) -> list[tuple[dict[str, int], str]]:
    """What the layer's ledger says is published now: for each run that is the newest to publish any table of the layer, those tables' snapshots and the run."""
    from scripts.lakehouse import gold_publish

    ctx = gold_publish.Context(spark, layer_plan(layer), f"{layer}_00000000", "real", Path("/nonexistent"), "", needs_sealed=False)
    newest = gold_publish.newest_rows(gold_publish.published_runs(ctx))
    found: dict[str, dict[str, int]] = {}
    for table in layer_tables(layer):
        if table in newest:
            found.setdefault(str(newest[table]["run_id"]), {})[table] = int(newest[table]["snapshot_set"][table])
    if not found:
        raise MirrorError(f"no committed {layer} snapshot set exists")
    return [(snapshots, run) for run, snapshots in found.items()]


def register_main(
    args: argparse.Namespace, parser: argparse.ArgumentParser, glue: Any, s3: Any, config: MirrorConfig, tables: Sequence[str] | None, sources: Any = None
) -> int:
    """The ``register`` command: one report line per table, exit 1 when any table failed."""
    bucket = args.bucket or os.environ.get("DATA_BUCKET_NAME", "")
    if not bucket:
        parser.error("register needs the data bucket: pass --bucket or set DATA_BUCKET_NAME")
    layers = list(MIRRORED_LAYERS) if args.layer == "all" else [args.layer]
    s3 = s3 or s3_client()
    glue = glue or glue_client()
    failed = False
    for layer in layers:
        wanted = tables
        if wanted is None and layer == "bronze":
            from scripts.lakehouse import bronze_source_history

            try:
                wanted, left_out, kept = bronze_register_tables(s3, bucket, glue, config.layers["bronze"].database, sources)
            except MirrorError as error:
                sys.stdout.write(f"{layer}: failed: {error}\n")
                failed = True
                continue
            for table in left_out:
                sys.stdout.write(left_out_line(layer, table, bronze_source_history.READ_ROOTS))
            for table, why in kept.items():
                sys.stdout.write(f"{layer}.{table}: required: a bronze run record skips it but {why}\n")
        report = register_from_s3(config, layer, wanted if wanted is not None else layer_tables(layer), s3, bucket, glue, dry_run=args.dry_run)
        if report["status"] == "skipped":
            sys.stdout.write(f"{layer}: skipped: {report['reason']}\n")
        for table, outcome in report["tables"].items():
            note = " (dry run, nothing written)" if args.dry_run and outcome in ("created", "updated") else ""
            sys.stdout.write(f"{layer}.{table}: {outcome}{note}\n")
        failed = failed or report["status"] == "failed"
    if failed:
        sys.stderr.write("glue mirror register: at least one table was refused or failed; the others are registered, rerun after the cause is fixed\n")
    return 1 if failed else 0


def main(
    argv: Sequence[str] | None = None,
    source: Source | None = None,
    glue: Any = None,
    config: MirrorConfig | None = None,
    snapshots: Mapping[str, int] | None = None,
    run_id: str | None = None,
    s3: Any = None,
    tables: Sequence[str] | None = None,
    sources: Any = None,
) -> int:
    """The ``check`` and ``register`` commands. ``check`` without a source and a Glue client builds them: Spark on the Polaris catalog and boto3."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("check", "register"))
    parser.add_argument("--layer", action=Once, required=True, choices=(*MIRRORED_LAYERS, "all"))
    parser.add_argument("--source", action=Once, choices=("s3",), help="register reads the table metadata from this source: the metadata files in S3")
    parser.add_argument("--bucket", help="register: the data bucket (default: DATA_BUCKET_NAME)")
    parser.add_argument("--dry-run", action="store_true", help="register: plan and write nothing")
    args = parser.parse_args(list(sys.argv[1:] if argv is None else argv))
    config = config or load_config(environ=rendered_glue_names(RENDERED_INPUTS))
    if args.command == "register":
        if args.source is None:
            parser.error("register needs --source s3")
        return register_main(args, parser, glue, s3, config, tables, sources)
    if args.layer not in PUBLISHED_LAYERS or args.source or args.dry_run or args.bucket:
        parser.error("check takes one layer with a publish_runs table (silver, gold or features) and no --source, --bucket or --dry-run")
    spark = None
    try:
        if source is None or snapshots is None or run_id is None:
            from scripts.lakehouse.session import CATALOG, spark_session

            spark = spark_session(f"glue_mirror_{args.command}", None)
            source = source or SparkSource(spark, CATALOG, config.layers[args.layer].namespace)
        unpublished: list[str] = []
        sets: Sequence[tuple[Mapping[str, int], str]]
        if snapshots is None or run_id is None:
            sets = committed_sets(spark, args.layer)
            published = {table for tables_of_run, _ in sets for table in tables_of_run}
            unpublished = [table for table in layer_tables(args.layer) if table not in published]
        else:
            sets = [(snapshots, run_id)]
        glue = glue or glue_client()
        results = [check(config, args.layer, tables_of_run, source, glue, run) for tables_of_run, run in sets]
    finally:
        if spark is not None:
            spark.stop()
    for result in results:
        for table, outcome in result["tables"].items():
            sys.stdout.write(f"{args.layer}.{table}: {outcome}\n")
    for table in unpublished:
        sys.stdout.write(f"{args.layer}.{table}: {NOT_PUBLISHED}the publish ledger names no run that published it\n")
    passed = all(result["ok"] for result in results)
    if not passed:
        sys.stderr.write(f"glue mirror check: {args.layer} differs from the committed snapshot sets\n")
    return 0 if passed else 1


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__``, and ``gold_publish`` imports the module by its package name: a second copy with ``MirrorError`` and
    # ``MirrorDeadline`` classes of its own, so a caller that catches them would not catch what this copy raises. Run the package copy, so that every module
    # shares one set of classes.
    from scripts.lakehouse.glue_mirror import main as packaged_main

    sys.exit(packaged_main())
