"""Load stored source files into bronze Iceberg tables, exactly as published, from the S3 manifests alone.

Run from the repository root; the catalog script starts it inside the Spark container with the Polaris catalog:

    .venv/bin/python -m scripts.lakehouse.catalog job bronze -- --group hai
    .venv/bin/python -m scripts.lakehouse.catalog job bronze -- --group hospital_structure

``config/lakehouse/bronze_tables.json`` names each bronze table, the S3 collection it reads, the dataset IDs or member
name pattern that select its files, the file format and any expected counts. For each table the loader lists every
``manifest.json`` under the collection's ``manifests/`` prefix, reads each by exact version and selects its ``data``
objects. Each object is downloaded by key and version into a scratch folder, checked against the manifest's SHA-256
and size and parsed by the strict reader of its table's format (``FORMATS``): CSV, text lines, the rows of a workbook,
a SAS file, a PDF or a Word document, or a JSON list of variables. Text is decoded with the encodings that the table
declares: UTF-8 unless it declares others, which are UTF-8 followed by Windows-1252 or UTF-16 alone. The first one that
decodes the whole file is used and recorded. Spark reads the rows with an all-text schema, so every value stays exactly
as published. The files of a table load in batches (``BATCH_FILES``, ``BATCH_BYTES``, ``BATCH_ROWS_BYTES``). When every file
of a batch has passed its checks, one Iceberg commit replaces the partitions of its objects; a bad file commits nothing of
its batch. A later file whose rows do not fit the batch is put off: it starts the next batch and is downloaded and parsed a second time, at most once for each
filled batch. The rows carry lineage back to the manifest and the stored file; ``bronze.column_map`` records each published
header, and any SAS variable label, beside its column, and ``bronze.file_preambles`` the lines before a header. Both are
committed before the table, so a load that stops between the commits leaves side rows that the next load replaces. ``bronze.file_periods`` holds the
period or vintage of the files whose rows state none (``scripts/lakehouse/file_periods.py``): a file without one stops the load before its first write. After
the counts pass, each loaded table's dictionary in ``bronze_dictionary`` is rebuilt (``scripts/lakehouse/dictionary.py``).
Only S3 and the committed table map are read, so a clean checkout can rebuild bronze.
A table may declare how its CSV is laid out (delimiter, byte-order mark, label row, preamble, unnamed
headers) and narrow its files by capture with a snapshot pattern. While the raw read capability is on (``HAI_READ_RAW_ROOT=true``), a collection that
``config/lakehouse/raw_read_collections.json`` lists follows the ingestion records, and every other collection loads what it loads with the capability off.
Where the setting ``HAI_RAW_WITHOUT_HISTORY=true`` is on too (a new bucket whose bronze role may read every mapped collection under ``raw/``), a run decides
once, from the complete version history, which mapped collections never had a manifest under the bucket root. It reads those from ``raw/`` alone, as listed
ones, and stores them in its inventory (``raw_without_history``), which every later step and retry uses. It refuses, and never switches by itself, when the
root manifests of a collection are all deleted and when a published collection would be read from another root than before (``decide_without_history``,
``refuse_other_root``).
In a listed collection the completion and stale records of the ingestion units choose what loads (``scripts/lakehouse/unit_records.py``). Every earlier
capture stays a retired observation, an object no record names stops its table, and an object the newest record names that an earlier generation retired loads
again as a new observation bound to the run ID of a reversion record (any other record that names it stops its table); the old observation stays retired. A
stale record that points at anything but the unit's newest completion record's objects stops its table. Bronze never matches an object between the bucket root
and ``raw/`` by name, with one exception: a bucket-root capture that the production bootstrap replaced is retired through the completion record of its unit,
where that record provides the same file, and stays the loaded data, labelled stale, where it does not (``scripts/lakehouse/bootstrap_supersession.py``).
Unchanged bytes keep their canonical object key and move to the raw version through an audited retirement. A manual unit's stale record names its bucket-root
capture. Failure modes: plans/bronze_hai_20261002/, bronze_manifest_20261002/ and bronze_county_20261002/.

Recovery from a refused load: a load is refused before its first write when it would publish a table whose metadata names no load generation, which silver
refuses to read. The refusal names each such table and why: metadata published before load generations (a legacy catalog) that this load does not restamp, a
table the request did not select, or a table the copies table holds no copy of. It prints no command. Recover with one load of the whole
table map, never a partial one, and name the tables that have no source object yet in ``--unsourced-tables``. A table is named once: a table both
requested and left out is refused, and so is one of the map that is neither:

1. When the sources hold a capture the published generation lacks, load every table of the map that has a source object: ``--tables`` with the name of each
   table that ``--unsourced-tables`` does not name.
2. When the sources equal the published generation, that load writes no copy and is refused again. Run ``--bootstrap-all``: it writes the copies of every table,
   loads no data and stamps them.
3. When a table holds another number of rows of a file than the last load that read it recorded (a load that lost rows was refused after its write), every
   load that does not read the file again is refused and names the table. Run ``--bootstrap-all`` with ``--repair-tables`` and that table.
4. When a table lacks an object that its metadata lists, ``--bootstrap-all`` alone fails its verification and publishes nothing. Add ``--repair-tables``
   with that table: it loads the table's objects before the verification.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import itertools
import json
import os
import re
import sys
import tempfile
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, datetime
from functools import partial, reduce
from pathlib import Path
from typing import Any, Protocol

from orchestration.training_contract import run_id_pattern
from scripts import s3_listing
from scripts.acquisition.raw_root import RAW_ROOT, READ_RAW_VARIABLE, read_roots, strip_root
from scripts.acquisition.source_registry import reject_constant, unique_object
from scripts.command_flags import Once
from scripts.lakehouse import bronze_consumer_columns, person_fields
from scripts.lakehouse.file_readers import UTF16_MARKS, ReaderError, RowsBudgetSpent, open_rows, parse_line, rows_budget
from scripts.lakehouse.namespace_binding import DICTIONARY_NAMESPACE, namespace_name
from scripts.pseudonym_core import PseudonymizationError

TABLE_MAP = Path("config/lakehouse/bronze_tables.json")
# Objects the privacy deletion removed from S3 that manifests still list: skipped by exact key, version and SHA-256 [146].
RETIRED = Path("config/lakehouse/retired_objects.json")
# Tables taken out of the table map, dropped with their dictionaries and side rows [257].
REMOVED = Path("config/lakehouse/removed_tables.json")
# Tables that left the bronze scope: no load writes them and no drop touches them. Their rows leave the metadata at the next publish, and their stored copies
# stay as the record of what bronze held.
LEAVING = Path("config/lakehouse/bronze_leaving_scope.json")
# The columns each silver staging projection reads by name, derived from the models; a loaded table that lacks one of them fails the load by table and column.
CONSUMER_COLUMNS = Path("config/lakehouse/bronze_consumer_columns.json")
# A manifest with these fields and no objects list records one document by checksum [153].
SINGLE_DOCUMENT = frozenset({"role", "sha256", "byte_count", "source_id"})
# The collections that follow the ingestion records, and so also read raw/, while the raw read capability is on. Read beside the table map.
RAW_READ = Path("config/lakehouse/raw_read_collections.json")
# Set to true only where the role may read every mapped collection under raw/: a collection without history under the bucket root is then read from raw/.
WITHOUT_HISTORY_VARIABLE = "HAI_RAW_WITHOUT_HISTORY"
# The field that holds those collections, in the table map a run carries, its pinned inventory and the loader report.
WITHOUT_HISTORY = "raw_without_history"
DEPLOYMENT = Path("infra/deployment.auto.tfvars.json")
# The folders under raw/ that hold the completion and stale records of each ingestion unit.
RECORD_FOLDERS = ("ingestion_units/", "ingestion_stale/")
KeyReader = Callable[[str], str | None]
# The section of this module's documentation that describes how to recover from a refused load.
RECOVERY_SECTION = "Recovery from a refused load"
SCRATCH = Path(tempfile.gettempdir()) / "bronze_scratch"
REPORT_ROOT = Path("data/e2e/bronze_load")
# The files of one table that share its commits: at most this many files, and at most this many source bytes. A larger file is a batch alone.
BATCH_FILES = 32
BATCH_BYTES = 256 * 1024 * 1024
# The rows files of a batch of two or more files never hold more than this many bytes in the scratch folder, also while one is written: a compressed file can
# grow many times. A file that needs more than what is left starts the next batch, and the first file of a batch has no limit.
BATCH_ROWS_BYTES = 1024 * 1024 * 1024
# Format -> file extensions. text_lines, sheet_rows and sas store files losslessly without interpretation [68]-[80].
# pdf_rows has no extension list: PDFs are recognized by content, since some are stored without one [99].
# CSV tables accept .txt and .dat names; their content must still pass strict CSV validation [120] [121].
# Text lines also keep JSON documents that are not variable lists, sheet rows read macro-enabled workbooks without
# running them, and docx_rows keeps Word paragraphs and table rows [132] [133] [135].
FORMATS: dict[str, tuple[str, ...]] = {
    "csv": (".csv", ".txt", ".dat"),
    "text_lines": (".txt", ".csv", ".dat", ".html", ".json"),
    "sheet_rows": (".xlsx", ".xls", ".xlsm"),
    "sas": (".sas7bdat",),
    "pdf_rows": (),
    "csv_rows": (".csv",),
    "json_variables": (".json",),
    "docx_rows": (".docx",),
}
# Formats a data table's dictionary may be: their rows hold names and descriptions in cells or attributes [124] [126].
DICTIONARY_FORMATS = ("pdf_rows", "csv_rows", "sheet_rows", "json_variables")
CSV_OPTIONS = (
    "delimiter",
    "byte_order_mark",
    "label_row",
    "preamble",
    "unnamed_headers",
    "quoted_fields",
    "end_of_file_marker",
    "trailing_blank_lines",
    "header_trailing_delimiter",
)
PREAMBLE_LIMIT = 500
# The DOS end-of-file marker some older exporters append after the final line [145].
EOF_MARKER = "\x1a"
# Manifest roles a table may load; data tables load data only [101].
ROLES = ("data", "dictionary", "methodology", "reference")
# A manifest with one of these statuses records a capture that failed or is partial: its objects never load and never replace another capture.
FAILED_SNAPSHOT_STATUSES = frozenset({"rejected", "evidence_only_partial"})
# Columns a format always has; csv and sas tables take their columns from each file's header.
FIXED_COLUMNS = {
    "text_lines": (("line_text", "STRING"), ("line_terminator", "STRING")),
    "sheet_rows": (
        ("sheet_name", "STRING"),
        ("sheet_index", "INT"),
        ("sheet_row", "INT"),
        ("date_system", "STRING"),
        ("cells", "ARRAY<STRING>"),
        ("cell_types", "ARRAY<STRING>"),
    ),
    "pdf_rows": (
        ("row_kind", "STRING"),
        ("page", "INT"),
        ("table_index", "INT"),
        ("table_row", "INT"),
        ("cells", "ARRAY<STRING>"),
        ("reader", "STRING"),
    ),
    "csv_rows": (("cells", "ARRAY<STRING>"),),
    "json_variables": (("variable_name", "STRING"), ("attributes", "MAP<STRING,STRING>")),
    "docx_rows": (("block_kind", "STRING"), ("block_index", "INT"), ("table_index", "INT"), ("table_row", "INT"), ("cells", "ARRAY<STRING>")),
}
# Publisher labels (SAS variable labels) sit beside their header; other formats leave them null [96].
COLUMN_MAP_SCHEMA = "_object_key STRING, table_name STRING, position INT, original_header STRING, column_name STRING, original_label STRING"
# Lines before a declared CSV header are kept here with their numbers [117].
PREAMBLE_SCHEMA = "_object_key STRING, table_name STRING, line_number INT, line_text STRING"
# Delete the side-table rows named in the prune_keys view, in the current namespace; fixed text, never built from values [222].
PRUNE_SIDE_ROWS = {
    "column_map": "DELETE FROM column_map WHERE _object_key IN (SELECT _object_key FROM prune_keys) AND table_name IN (SELECT table_name FROM prune_keys)",
    "file_preambles": (
        "DELETE FROM file_preambles WHERE _object_key IN (SELECT _object_key FROM prune_keys) AND table_name IN (SELECT table_name FROM prune_keys)"
    ),
}
# Side rows of removed tables, matched by table name only [260].
REMOVED_SIDE_ROWS = {
    "column_map": "DELETE FROM column_map WHERE table_name IN (SELECT table_name FROM removed_names)",
    "file_periods": "DELETE FROM file_periods WHERE bronze_table IN (SELECT table_name FROM removed_names)",
    "file_preambles": "DELETE FROM file_preambles WHERE table_name IN (SELECT table_name FROM removed_names)",
    "stored_copies": "DELETE FROM stored_copies WHERE table_name IN (SELECT table_name FROM removed_names)",
}
# One row per stored copy of each table's files, loaded or not, with its lineage [206]. ``row_count`` and ``checksum_count`` are the rows of the copy's
# object in the loaded table and the distinct file checksums among them, counted by the load at the table's main snapshot ``counted_snapshot``: silver reads
# them and does not scan every bronze table, and a real silver build refuses counts whose snapshot is not the one it pinned for the table (an interrupted
# rewrite leaves the counts of the snapshot before it). A loaded copy of an existing table always has all three (0 when the table holds no row of it); a copy
# that is not loaded has none, and a loaded copy without them was written before they existed: the load counts it, and silver refuses to build while one
# remains. ``generation`` is the load generation of the load attempt that last wrote or counted the table's copies: an ID of its own for each attempt,
# never derived from what it loads. An attempt writes the copies of the tables it selected before it publishes, only after its verification passes, its
# metadata with the same ID on the rows of those tables and, on every other table's rows, the ID of the last load that wrote and verified that table
# (bronze_metadata ``load_generation``, per table). Silver compares each table's copies with its own table's ID, so it refuses the copies of a table that an
# attempt stopped or failed between the two wrote, a repair of unchanged content included, also after a later load of other tables passes.
COPIES_SCHEMA = (
    "table_name STRING, _object_key STRING, sha256 STRING, s3_key STRING, s3_version_id STRING, source_id STRING, snapshot_id STRING, "
    "dataset_id STRING, release_id STRING, release_partition STRING, manifest_key STRING, manifest_version_id STRING, member_path STRING, "
    "file_name STRING, byte_count BIGINT, loaded BOOLEAN, retired BOOLEAN, row_count BIGINT, checksum_count BIGINT, counted_snapshot STRING, generation STRING"
)
COUNT_TYPES = {"row_count": "BIGINT", "checksum_count": "BIGINT", "counted_snapshot": "STRING"}
COUNT_COLUMNS = tuple(COUNT_TYPES)
ADDED_TYPES = {**COUNT_TYPES, "generation": "STRING"}  # the columns a copies table that an earlier loader made lacks
# A loaded copy that lacks a count or the snapshot of its counts is uncounted. The dbt macro uncounted_copy_predicate holds the same text, and silver refuses
# to build while one remains.
UNCOUNTED_COPY = "loaded and (row_count is null or checksum_count is null or counted_snapshot is null)"
LINEAGE = (
    "_object_key",
    "_source_id",
    "_snapshot_id",
    "_dataset_id",
    "_release_id",
    "_manifest_key",
    "_manifest_version_id",
    "_manifest_sha256",
    "_s3_key",
    "_s3_version_id",
    "_member_path",
    "_member_sha256",
    "_release_partition",
    "_source_encoding",
    "_row_number",
)


def bronze_run_id(text: str) -> str:
    """The argument type of ``--run-id``: a bronze run ID such as ``bronze_0a1b2c3d``."""
    if not re.fullmatch(run_id_pattern("bronze"), text):
        raise argparse.ArgumentTypeError("the run ID must look like bronze_0a1b2c3d")
    return text


class BronzeError(ValueError):
    """An input, validation or count check failed; the message names the object, never its values."""


# The fixed message of a workbook the reader could not read. The reader's own error can quote a cell, so it is never passed on or chained.
WORKBOOK_UNREADABLE = "workbook_unreadable: the workbook cannot be read"


class Storage(Protocol):
    """The S3 operations the loader needs: list current keys, get or download one exact version."""

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]: ...

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]: ...

    def get(self, bucket: str, key: str, version_id: str) -> bytes: ...

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None: ...


def load_table_map(path: Path = TABLE_MAP) -> dict[str, Any]:
    """Read and validate the table map: each key once in an object, unique names, one selector per table and a supported format.

    While the raw read capability is on, the map carries the list of raw read collections that lies beside it (``raw_read``), so a run reads the list of the
    code its map comes from.
    """
    # Decoded to text, as the silver pin reader and the AWS bronze wrapper do: json.loads strips a byte-order mark from bytes and refuses it in text.
    try:
        config = json.loads(path.read_text(), object_pairs_hook=unique_object, parse_constant=reject_constant)
    except ValueError as error:
        raise BronzeError(f"Cannot read {path.name}: {error}") from error
    if not isinstance(config, dict):
        raise BronzeError(f"{path.name} must contain a JSON object")
    names = [table["table"] for table in config["tables"]]
    if len(set(names)) != len(names):
        raise BronzeError("the table map repeats a table name")
    for table in config["tables"]:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", table["table"]) or not re.fullmatch(r"[a-z0-9_]+/[a-z0-9_]+", table["collection"]):
            raise BronzeError(f"{table['table']}: table names are lowercase identifiers and collections are publisher/collection")
        if table["format"] not in FORMATS:
            raise BronzeError(f"{table['table']}: format {table['format']!r} is not supported; supported: {', '.join(FORMATS)}")
        if ("dataset_ids" in table) == ("member_pattern" in table):
            raise BronzeError(f"{table['table']}: give exactly one selector, dataset_ids or member_pattern")
        if "member_pattern" in table:
            re.compile(table["member_pattern"])
        encodings = table.setdefault("encodings", ["utf-8"])
        # UTF-8 is always tried first; a table opts into Windows-1252 when its publisher writes it (failure mode 50).
        # UTF-16 stands alone: a UTF-16 file decodes without error as Windows-1252, so the two never share a table [162].
        eight_bit = bool(encodings) and encodings[0] == "utf-8" and all(name in ("utf-8", "cp1252") for name in encodings)
        if not (eight_bit or encodings == ["utf-16"]) or len(set(encodings)) != len(encodings):
            raise BronzeError(f"{table['table']}: encodings must be utf-8 optionally followed by cp1252, or utf-16 alone")
        roles = table.setdefault("roles", ["data"])
        if not roles or any(role not in ROLES for role in roles) or ("data" in roles) != (roles == ["data"]):
            raise BronzeError(f"{table['table']}: roles are either data alone or any of {', '.join(ROLES[1:])}")
        if "distinct_files" in table:
            raise BronzeError(f"{table['table']}: distinct_files is gone; every table loads one copy of each file [204]")
        check_csv_options(table)
    by_name = {table["table"]: table for table in config["tables"]}
    for table in config["tables"]:
        if "dictionary" in table:
            target = by_name.get(table["dictionary"].get("table", ""))
            if target is None or target["format"] not in DICTIONARY_FORMATS:
                raise BronzeError(f"{table['table']}: its dictionary must name a {', '.join(DICTIONARY_FORMATS)} table in the map")
            re.compile(table["dictionary"]["file_pattern"])
            re.compile(table["dictionary"].get("section_pattern", ""))
    if RAW_ROOT in read_roots():
        config[RAW_READ.stem] = load_raw_read(path.with_name(RAW_READ.name), config)
    return dict(config)


def check_csv_options(table: dict[str, Any]) -> None:
    """Refuse layout options a table's format cannot use, or that are malformed [113] to [119]."""
    name, file_format = table["table"], table["format"]
    if "snapshot_pattern" in table:
        re.compile(table["snapshot_pattern"])
    if "delimiter" in table and (file_format not in {"csv", "csv_rows"} or len(table["delimiter"]) != 1 or table["delimiter"] in '"\r\n'):
        raise BronzeError(f"{name}: a delimiter is one character other than a quote or line break, for csv or csv_rows tables")
    for key in ("byte_order_mark", "quoted_fields"):
        if key in table and (file_format not in {"csv", "csv_rows"} or not isinstance(table[key], bool)):
            raise BronzeError(f"{name}: {key} is true or false, for csv or csv_rows tables")
    csv_only = ("label_row", "preamble", "unnamed_headers", "end_of_file_marker", "trailing_blank_lines", "header_trailing_delimiter")
    if any(key in table for key in csv_only) and file_format != "csv":
        raise BronzeError(f"{name}: {', '.join(csv_only)} apply to csv tables only")
    for key in ("end_of_file_marker", "trailing_blank_lines", "header_trailing_delimiter"):
        if key in table and not isinstance(table[key], bool):
            raise BronzeError(f"{name}: {key} is true or false")
    if "label_row" in table and not (isinstance(table["label_row"], dict) and isinstance(table["label_row"].get("first_label"), str)):
        raise BronzeError(f"{name}: label_row names the label row's first cell as first_label")
    if "preamble" in table:
        if not (isinstance(table["preamble"], dict) and isinstance(table["preamble"].get("header_pattern"), str)):
            raise BronzeError(f"{name}: preamble names the header line's pattern as header_pattern")
        re.compile(table["preamble"]["header_pattern"])
    if "unnamed_headers" in table and not isinstance(table["unnamed_headers"], bool):
        raise BronzeError(f"{name}: unnamed_headers is true or false")


def select(table: dict[str, Any], dataset_id: str, file_name: str, snapshot_id: str = "") -> bool:
    """Return whether a data object belongs to the table; a snapshot pattern narrows either selector [119]."""
    if "snapshot_pattern" in table and re.search(table["snapshot_pattern"], snapshot_id) is None:
        return False
    if "dataset_ids" in table:
        return dataset_id in table["dataset_ids"]
    return re.search(table["member_pattern"], file_name) is not None


def load_raw_read(path: Path, config: dict[str, Any]) -> list[str]:
    """The collections that the list at ``path`` names. Refuses a list that is malformed, unsorted, repeats a collection or names one that the table map
    ``config`` does not have."""
    try:
        listed = json.loads(path.read_text(encoding="utf-8"))
    except OSError:
        raise BronzeError(f"{path} cannot be read") from None
    except ValueError:
        raise BronzeError(f"{path} is not JSON") from None
    if not isinstance(listed, list) or not all(isinstance(name, str) for name in listed):
        raise BronzeError(f"{path} is not a list of collection names")
    for before, name in itertools.pairwise(listed):
        if name <= before:
            raise BronzeError(f"{path}: {name} is {'listed twice' if name == before else 'out of order'}")
    unknown = sorted(set(listed) - {table["collection"] for table in config["tables"]})
    if unknown:
        raise BronzeError(f"{path}: {unknown[0]} is not a collection of the table map")
    return listed


def raw_read(config: Mapping[str, Any]) -> frozenset[str]:
    """The collections that follow the ingestion records in this run: none while the raw read capability is off, otherwise those the table map ``config``
    carries (``load_table_map``) and those the run decided to read from raw/ alone (``without_history``). Every rule about a listed collection asks this
    function."""
    if RAW_ROOT not in read_roots():
        return frozenset()
    if RAW_READ.stem not in config:
        raise BronzeError(f"the raw read is on and the table map was read without {RAW_READ.name}")
    return frozenset(config[RAW_READ.stem]) | without_history(config)


def without_history(config: Mapping[str, Any]) -> frozenset[str]:
    """The collections this run reads from raw/ alone, because the bucket root held no manifest of them when the run was staged. None where the setting
    (``HAI_RAW_WITHOUT_HISTORY``) is off."""
    if WITHOUT_HISTORY not in config and os.environ.get(WITHOUT_HISTORY_VARIABLE) == "true":
        raise BronzeError(f"{WITHOUT_HISTORY_VARIABLE} is on and this run has not decided which collections it reads from raw/")
    return frozenset(config.get(WITHOUT_HISTORY, ()))


def decide_without_history(storage: Any, bucket: str, config: dict[str, Any], names: Iterable[str] | None = None) -> dict[str, Any]:
    """The table map with the run's decision: the collections (of the tables ``names``, or every mapped one) that never had a manifest under the bucket root.
    The map is returned as it is where the setting is off.

    The version history decides, so a deleted manifest still counts as history. A listing that fails or is cut off raises. A collection whose root manifests
    are all deleted is refused: emptying a root folder never switches the collection to raw/.
    """
    if os.environ.get(WITHOUT_HISTORY_VARIABLE) != "true":
        return config
    if RAW_ROOT not in read_roots():
        raise BronzeError(f"{WITHOUT_HISTORY_VARIABLE} needs {READ_RAW_VARIABLE}")
    found = []
    selected = None if names is None else set(names)
    for collection in sorted({table["collection"] for table in config["tables"] if selected is None or table["table"] in selected}):
        prefix = f"{collection}/manifests/"
        if not any(key.endswith("/manifest.json") for key, _, _ in storage.list_history(bucket, prefix)):
            found.append(collection)
        elif not any(key.endswith("/manifest.json") for key, _ in storage.list_keys(bucket, prefix)):
            raise BronzeError(
                f"{collection}: every manifest under the bucket root is deleted, and the run does not switch to raw/ by itself. Restore them, or remove "
                "every version of them to read the collection from raw/"
            )
    return {**config, WITHOUT_HISTORY: found}


def recorded_without_history(config: dict[str, Any], inventory: Mapping[str, Any]) -> dict[str, Any]:
    """The table map with the decision stored in the run's inventory. A run staged with the setting off stored none and reads as it did then."""
    if WITHOUT_HISTORY not in inventory and os.environ.get(WITHOUT_HISTORY_VARIABLE) != "true":
        return config
    found = inventory.get(WITHOUT_HISTORY, [])
    unknown = sorted(set(found) - {table["collection"] for table in config["tables"]})
    if unknown:
        raise BronzeError(f"the source inventory: {unknown[0]} is not a collection of the table map")
    if found and RAW_ROOT not in read_roots():
        raise BronzeError("the source inventory reads collections from raw/ and this task cannot read raw/")
    return {**config, WITHOUT_HISTORY: found}


def refuse_other_root(config: dict[str, Any], names: Iterable[str], previous: Iterable[dict[str, Any]]) -> None:
    """Refuse a load that would read a published collection from another root than its published captures came from. A run that made no decision (the setting
    is off) is not asked."""
    if WITHOUT_HISTORY not in config:
        return
    selected = set(names)
    collections = {table["table"]: table["collection"] for table in config["tables"] if table["table"] in selected}
    published = sorted(
        (row["table_name"], row["manifest_key"].startswith(RAW_ROOT)) for row in previous if row["kind"] == "observation" and row["table_name"] in collections
    )
    for table, raw in published:
        collection = collections[table]
        if not raw and collection in without_history(config):
            raise BronzeError(
                f"{collection}: {table} was loaded from the bucket root, which now holds no manifest of the collection, and the load does not switch to raw/ "
                "by itself. Restore the root manifests and stage a new run"
            )
        if raw and collection not in raw_read(config):
            raise BronzeError(
                f"{collection}: {table} was loaded from raw/, and the bucket root now holds manifests of the collection. Remove every version of them, or "
                f"list the collection in {RAW_READ.name}, and stage a new run"
            )


def source_roots(config: Mapping[str, Any], collection: str, roots: tuple[str, ...] | None = None) -> tuple[str, ...]:
    """The key prefixes under which a collection's captures are read, one for each read root. Raw joins the bucket root only for a listed collection
    (``raw_read``). A collection without history under the bucket root (``without_history``) is read from raw alone.

    Every listing of a collection's manifests asks this function. A document is read beside its manifest, under the same root.
    """
    if roots is None:
        alone = RAW_ROOT in read_roots() and collection in without_history(config)
        roots = (RAW_ROOT,) if alone else tuple(root for root in read_roots() if root != RAW_ROOT or collection in raw_read(config))
    return tuple(f"{root}{collection}/" for root in roots)


def single_document(storage: Storage, bucket: str, collection: str, manifest_key: str, manifest: dict[str, Any]) -> dict[str, Any]:
    """Read a single-document manifest as a storage manifest with one object, found by its SHA-256 [153] [154].

    The object is the one current version under the collection with the SHA-256 as a path segment; a scope exception,
    when present, must allow this exact document and role. The download is checked against the SHA-256 and size later.
    """
    digest, role = manifest["sha256"], manifest["role"]
    scope = manifest.get("scope_exception")
    if scope is not None and (not isinstance(scope, dict) or scope.get("allowed_document_sha256") != digest or scope.get("allowed_role") != role):
        raise BronzeError(f"{manifest_key}: the scope exception does not allow this document and role")
    root = manifest_key[: len(manifest_key) - len(strip_root(manifest_key))]
    found = [(key, version) for key, version in storage.list_current(bucket, f"{root}{collection}/") if f"/{digest}/" in key and "/manifests/" not in key]
    if len(found) != 1:
        raise BronzeError(
            f"{manifest_key}: no stored object has the document's SHA-256" if not found else f"{manifest_key}: {len(found)} stored objects share it"
        )
    key, version = found[0]
    capture = next((part.split("=", 1)[1] for part in manifest_key.split("/") if part.startswith("capture_id=")), "")
    if not capture:
        raise BronzeError(f"{manifest_key}: a single-document manifest needs a capture_id path segment")
    stored = {
        "role": role,
        "dataset_id": manifest.get("document_id", ""),
        "object": {"bucket": bucket, "key": key, "version_id": version, "sha256": digest, "byte_count": manifest["byte_count"]},
    }
    return {"snapshot_id": capture, "source_id": manifest["source_id"], "release_id": capture, "objects": [stored]}


def resolved_manifest(storage: Storage, bucket: str, collection: str, manifest_key: str, manifest: dict[str, Any]) -> dict[str, Any]:
    """A manifest with its objects listed, the one way bronze reads every manifest: a single-document manifest lists its one object by its SHA-256
    (``single_document``), and any other manifest is read as stored."""
    if "objects" not in manifest and set(manifest) >= SINGLE_DOCUMENT:
        return single_document(storage, bucket, collection, manifest_key, manifest)
    return manifest


def names_version(storage: Storage, bucket: str, collection: str, manifests: dict[tuple[str, str], bytes], identity: tuple[str, str], digest: str) -> bool:
    """True when one of the listed manifests names this exact object version with this SHA-256; a manifest that cannot be read names nothing."""
    for (manifest_key, _), raw in manifests.items():
        try:
            manifest = resolved_manifest(storage, bucket, collection, manifest_key, json.loads(raw))
        except (BronzeError, ValueError):
            continue
        for stored in manifest.get("objects", []):
            target = stored.get("object", {})
            if (target.get("key", ""), target.get("version_id", "")) == identity and target.get("sha256") == digest:
                return True
    return False


@dataclass(frozen=True)
class RetiredObjects:
    """Carry retirement checksums and serialized audit records by exact object key and version."""

    checksums: dict[tuple[str, str], str] = dataclass_field(default_factory=dict)
    records: dict[tuple[str, str], str] = dataclass_field(default_factory=dict)


def load_retired(path: Path = RETIRED) -> RetiredObjects:
    """Return exact key/version checksums and audit records, refusing malformed or repeated retirements.

    A missing file means nothing is retired, so a missing object still stops the load.
    """
    if not path.exists():
        return RetiredObjects()
    retired = RetiredObjects()
    for entry in json.loads(path.read_text())["objects"]:
        key, version, digest = entry.get("key"), entry.get("version_id"), entry.get("sha256")
        if not (isinstance(key, str) and key and isinstance(version, str) and version):
            raise BronzeError("a retired entry needs a key and a version ID")
        if not (isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise BronzeError(f"{key}: a retired entry's SHA-256 must be 64 hex digits")
        if (key, version) in retired.checksums:
            raise BronzeError(f"{key}: the retired list repeats an entry")
        retired.checksums[(key, version)] = digest
        retired.records[(key, version)] = json.dumps(entry, sort_keys=True)
    return retired


def input_item(
    table: dict[str, Any],
    manifest: dict[str, Any],
    manifest_key: str,
    manifest_version: str,
    raw: bytes,
    target: dict[str, Any],
    stored: dict[str, Any],
    chain: list[str],
    entry_index: int = 0,
) -> dict[str, Any]:
    """Return one stored object's load input: its table, lineage and the table's read options."""
    partition = next((part for part in target["key"].split("/") if part.startswith(("release_date=", "capture_id="))), "")
    return {
        "table": table["table"],
        "observation_id": hashlib.sha256(json.dumps([manifest_key, manifest_version, entry_index]).encode()).hexdigest(),
        "object_key": hashlib.sha256(f"{manifest['snapshot_id']}\x00{json.dumps(chain)}".encode()).hexdigest()[:32],
        "source_id": manifest["source_id"],
        "snapshot_id": manifest["snapshot_id"],
        "dataset_id": stored.get("dataset_id", ""),
        "release_id": str(manifest.get("release_id") or ""),
        "manifest_key": manifest_key,
        "manifest_version_id": manifest_version,
        "manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "bucket": target["bucket"],
        "key": target["key"],
        "version_id": target.get("version_id", ""),
        "sha256": target["sha256"],
        "byte_count": target["byte_count"],
        "member_chain": chain,
        "release_partition": partition,
        "file_name": chain[-1].rsplit("/", 1)[-1],
        "failed_attempt": manifest.get("snapshot_status") in FAILED_SNAPSHOT_STATUSES,
        "manifest_entry_json": json.dumps(stored, sort_keys=True),
        "manifest_evidence_json": json.dumps(
            {
                "manifest": {key: value for key, value in manifest.items() if key not in {"objects", "supersedes", "correction"}},
                "evidence_objects": [entry for entry in manifest.get("objects", []) if entry.get("role") not in ROLES],
            },
            sort_keys=True,
        ),
        "encodings": list(table["encodings"]),
        "format": table["format"],
        **{key: table[key] for key in CSV_OPTIONS if key in table},
    }


def superseded(manifests: dict[tuple[str, str], bytes]) -> dict[tuple[str, str], tuple[str, str]]:
    """Return the manifests that a corrected manifest in the same collection replaces [249] to [251].

    A corrected manifest names the one it replaces by key, version and SHA-256 and may change only the roles its
    correction names. A wrong or ambiguous supersession stops discovery.
    """
    replaced: dict[tuple[str, str], tuple[str, str]] = {}
    for (key, version), raw in manifests.items():
        manifest = json.loads(raw)
        named = manifest.get("supersedes")
        if named is None:
            continue
        target = (named.get("key", ""), named.get("version_id", ""))
        if target not in manifests or hashlib.sha256(manifests[target]).hexdigest() != named.get("sha256"):
            raise BronzeError(f"{key}: supersedes no stored manifest with that key, version and SHA-256")
        if target in replaced:
            raise BronzeError(f"{target[0]}: two manifests supersede it ({replaced[target]}, {key})")
        replaced[target] = (key, version)
        original = json.loads(manifests[target])
        changes = {(change["key"], change["version_id"]): change for change in manifest.get("correction", {}).get("changes", [])}
        rest = {name: value for name, value in manifest.items() if name not in {"objects", "supersedes", "correction"}}
        same = rest == {name: value for name, value in original.items() if name != "objects"} and len(manifest["objects"]) == len(original["objects"])
        for new, old in zip(manifest["objects"], original["objects"], strict=False):
            change = changes.get((old["object"].get("key", ""), old["object"].get("version_id", "")))
            expected = {**old, "role": change["to_role"]} if change and old.get("role") == change["from_role"] else old
            same = same and new == expected
        if not same:
            raise BronzeError(f"{key}: the corrected manifest changes more than the roles its correction names (beyond the named roles)")
    chained = sorted(key for key, version in replaced.values() if (key, version) in replaced)
    if chained:
        raise BronzeError(f"{chained[0]}: a superseding manifest is itself superseded")
    return replaced


def retirement_for(older: dict[str, str] | None, identity: tuple[str, str], sha256: str, earlier: str | None) -> str:
    """The audit record of an object that a newer record supersedes, or the one an earlier generation stored for it. Empty when the object is not superseded."""
    if earlier:
        return earlier
    if older is None:
        return ""
    return json.dumps({"key": identity[0], "version_id": identity[1], "sha256": sha256, "reason": "superseded_by_newer_record", **older}, sort_keys=True)


def reversion_item(
    selection: Any, item: dict[str, Any], named: dict[tuple[str, str], dict[str, Any]], retired_before: dict[str, str | None]
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """The input for an object a record names, and the old retired observation to keep when the input is a new one.

    An observation an earlier generation retired stays retired for good. Only a reversion record (its key carries the run ID) may name its object again: the
    object then loads as a new observation whose identity includes that run ID. Any other record that names it stops the table by name.
    """
    identity = (item["key"], item["version_id"])
    if selection is None or item["observation_id"] not in retired_before:
        return item, None
    run = named[identity].get("reversion_run")
    fresh = hashlib.sha256(json.dumps([item["observation_id"], run]).encode()).hexdigest()
    if run is None or fresh in retired_before:
        raise BronzeError(
            f"{item['table']}: {named[identity]['record']} names {identity[0]}, which an earlier generation retired; only a reversion record may load it again"
        )
    return {**item, "observation_id": fresh}, {**item, "retired": True, "retirement_record_json": retired_before[item["observation_id"]]}


def retire_siblings(
    history: dict[tuple[str, ...], list[dict[str, Any]]],
    item: dict[str, Any],
    chosen_id: str | None,
    older: dict[str, str] | None,
    unselected: list[dict[str, Any]],
    place: tuple[str, str, str | None],
) -> None:
    """Keep every other published observation of this manifest entry as a retired copy, so an observation a reversion rebound never disappears from the history.

    An observation an earlier generation retired keeps its retirement record. One still live is retired now.
    """
    entry = (item["manifest_key"], item["manifest_version_id"], item["key"], item["version_id"], item["manifest_entry_json"])
    for row in history.get(entry, []):
        if row["observation_id"] in {item["observation_id"], chosen_id}:
            continue
        reason = row["retirement_record_json"] if row["retired"] else retirement_for(older or {}, (item["key"], item["version_id"]), item["sha256"], "")
        unselected.append(
            {
                "collection": place[0],
                "dataset_id": item["dataset_id"],
                "file_name": place[1],
                "role": place[2],
                "retired": True,
                "copy": {**item, "observation_id": row["observation_id"], "retired": True, "retirement_record_json": reason},
            }
        )


def admit(
    inputs: list[dict[str, Any]],
    unselected: list[dict[str, Any]],
    collection: str,
    item: dict[str, Any],
    place: tuple[str, str | None],
    context: tuple[Any, dict[tuple[str, str], dict[str, Any]], dict[str, str | None], dict[tuple[str, ...], list[dict[str, Any]]]],
) -> None:
    """Take a selected object as an input. A reversion's new observation keeps the old retired one and every earlier rebound one as unselected copies."""
    selection, named, retired_before, history = context
    chosen, retired_copy = reversion_item(selection, item, named, retired_before)
    inputs.append(chosen)
    if retired_copy is not None:
        unselected.append(
            {"collection": collection, "dataset_id": item["dataset_id"], "file_name": place[0], "role": place[1], "retired": True, "copy": retired_copy}
        )
    retire_siblings(history, item, chosen["observation_id"], None, unselected, (collection, place[0], place[1]))


def discover(
    storage: Storage,
    bucket: str,
    config: dict[str, Any],
    names: Iterable[str],
    retired: RetiredObjects | None = None,
    canonical_keys: dict[tuple[str, str], str] | None = None,
    canonical_observations: dict[tuple[str, str], str] | None = None,
    published_observations: set[str] | None = None,
    roots: tuple[str, ...] | None = None,
    retired_before: dict[str, str | None] | None = None,
    previous_observations: Iterable[dict[str, Any]] = (),
    count_superseded: bool = False,
    staging: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """List the chosen tables' inputs from the S3 manifests under each read root; return them with the unselected data objects.

    Objects keep the exact key and version ID they were stored with, whichever root holds them.

    With the raw read capability on, the newest record of each unit chooses the loaded objects of a listed collection (``raw_read``), and every other
    collection is read as with the capability off. A table of a listed collection for which the records name no object stops the run: a newer record that
    leaves out its file would retire everything it loaded. Manifests are still listed, so the observation
    history stays: an object only an older record names becomes a retired observation. Before any manifest is read for observations, failed attempts or
    corrections, the selection decides once whether a record admits it (``Selection.admits``). A raw manifest no record admits, such as the one a capture leaves
    when it stops before its record, adds nothing: it is reported as an unrecorded manifest by its collection and key. One that holds an observation an
    earlier generation published (``previous_observations``), such as a capture an older stale record admitted, is read for retirement only: its published
    observations stay as retired history, and it loads, confirms and admits nothing. An object that no record names, in an admitted manifest or under the
    bucket root, stops its table. Every manifest entry that a table selects and a record names must agree with the record's SHA-256 and length, whatever the
    manifest's status (``Selection.agree``).

    Objects on the retired list are skipped and reported as retired, matched on key, version and SHA-256; every list
    entry under a discovered collection must match a manifest object [146] to [148]. Stage (``staging``) has no published history, so there an entry
    matches when any listed manifest names its exact version and SHA-256; the load, which has the history, keeps the full rule. Stage also decides itself which
    tables stay out of a run for lack of an object (``check_unsourced`` and ``bronze_pin.require_objects``), so there such a table does not stop discovery.

    A matching copy that a later manifest supersedes is returned only when an earlier generation published it (``published_observations``), so a load never
    adds an observation of a copy that was replaced before it was ever loaded. With ``count_superseded`` every matching superseded copy is returned, whatever
    was published: the catalog registrations use that to ask whether a table has any source history at all.
    """
    if not isinstance(retired, RetiredObjects):
        if retired:
            raise BronzeError("discovery requires typed retirement evidence, not a checksum mapping")
        retired = RetiredObjects()
    published_observations = published_observations or set()
    retired_before = retired_before or {}
    previous_observations = list(previous_observations)
    history: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in previous_observations:
        history[(row["manifest_key"], row["manifest_version_id"], row["s3_key"], row["s3_version_id"], row["manifest_entry_json"])].append(row)
    published_keys = {row["observation_id"]: row["_object_key"] for row in previous_observations}
    published_manifests = {(row["manifest_key"], row["manifest_version_id"]) for row in previous_observations}
    tables = {table["table"]: table for table in config["tables"]}
    chosen = [tables[name] for name in names]
    by_collection: dict[str, list[dict[str, Any]]] = {}
    for table in chosen:
        by_collection.setdefault(table["collection"], []).append(table)
    inputs: list[dict[str, Any]] = []
    unselected: list[dict[str, Any]] = []
    raw_alone = without_history(config) if roots is None else frozenset()
    # A collection read from raw/ alone has no root manifest for this run, also when one appears after the run decided.
    manifest_cache: dict[str, dict[tuple[str, str], bytes]] = {f"{collection}/": {} for collection in raw_alone}

    def manifests_of(prefix: str) -> dict[tuple[str, str], bytes]:
        """Every manifest stored under one collection prefix, read once."""
        if prefix not in manifest_cache:
            manifest_cache[prefix] = {
                (manifest_key, manifest_version): storage.get(bucket, manifest_key, manifest_version)
                for manifest_key, manifest_version in storage.list_keys(bucket, f"{prefix}manifests/")
                if manifest_key.endswith("/manifest.json")
            }
        return manifest_cache[prefix]

    follows = raw_read(config) if roots is None else frozenset()
    recorded = {collection: group for collection, group in by_collection.items() if collection in follows}
    records = None
    if recorded:
        from scripts.lakehouse import unit_records

        records = unit_records.select(
            storage,
            bucket,
            {collection: [table["table"] for table in group] for collection, group in recorded.items()},
            manifests_of,
            recorded,
            retired_before,
            published_observations,
            raw_alone,
        )
    for collection, group in sorted(by_collection.items()):
        selection = records if collection in recorded else None
        prefixes = source_roots(config, collection, roots)
        named = selection.named[collection] if selection is not None else {}
        named_manifests = selection.manifests[collection] if selection is not None else {}
        unnamed: dict[str, list[str]] = {}
        superseded_copies: list[tuple[dict[str, Any], str, str, str | None]] = []
        listed = {identity: digest for identity, digest in retired.checksums.items() if identity[0].startswith(prefixes)}
        matched: set[tuple[str, str]] = set()
        listed_manifests = {identity: raw for prefix in prefixes for identity, raw in manifests_of(prefix).items()} | named_manifests
        stored_manifests = {identity: raw for identity, raw in listed_manifests.items() if selection is None or selection.admits(collection, identity)}
        retiring = {identity: raw for identity, raw in listed_manifests.items() if identity not in stored_manifests and identity in published_manifests}
        unrecorded = sorted({key for key, version in listed_manifests if (key, version) not in stored_manifests and (key, version) not in retiring})
        skipped = superseded(stored_manifests)
        for (manifest_key, manifest_version), raw in (stored_manifests | retiring).items():
            replacement = skipped.get((manifest_key, manifest_version))
            manifest = resolved_manifest(storage, bucket, collection, manifest_key, json.loads(raw))
            if not {"objects", "snapshot_id", "source_id"} <= set(manifest):
                raise BronzeError(f"{manifest_key}: not a storage manifest")
            for entry_index, stored in enumerate(manifest["objects"]):
                role = stored.get("role")
                identity = (stored["object"].get("key", ""), stored["object"].get("version_id", ""))
                if selection is not None and (manifest_key, manifest_version) in named_manifests:
                    selection.confirm(collection, identity, stored, manifest_key)
                is_retired = identity in listed
                if is_retired:
                    if listed[identity] != stored["object"].get("sha256"):
                        raise BronzeError(f"{identity[0]}: the retired list's SHA-256 differs from the manifest's")
                    matched.add(identity)
                candidates = [table for table in group if role in table["roles"]]
                if not candidates and not is_retired:
                    continue
                target = stored["object"]
                chain = stored.get("member_chain") or [target["key"].rsplit("/", 1)[-1]]
                file_name = chain[-1].rsplit("/", 1)[-1]
                matches = [table for table in candidates if select(table, stored.get("dataset_id", ""), chain[-1], manifest["snapshot_id"])]
                if len(matches) > 1:
                    raise BronzeError(f"{target['key']}: selected by two tables ({', '.join(table['table'] for table in matches)})")
                if matches and selection is not None and identity in named:
                    selection.agree(collection, identity, stored, manifest_key)
                if replacement and matches:
                    item = input_item(matches[0], manifest, manifest_key, manifest_version, raw, target, stored, chain, entry_index)
                    if item["observation_id"] not in published_observations and not count_superseded:
                        continue
                    item.update(retired=is_retired, superseded_by_manifest_key=replacement[0], superseded_by_manifest_version_id=replacement[1])
                    item["retirement_record_json"] = retired.records[identity] if is_retired else None
                    unselected.append(
                        {"collection": collection, "dataset_id": stored.get("dataset_id", ""), "file_name": file_name, "superseded": True, "copy": item}
                    )
                    continue
                if is_retired and matches and (manifest_key, manifest_version) in retiring:
                    # A manifest read only to retire it retires its previously published observations and adds no other lineage.
                    copy = input_item(matches[0], manifest, manifest_key, manifest_version, raw, target, stored, chain, entry_index)
                    if copy["observation_id"] not in published_observations:
                        continue
                if is_retired:
                    entry = {"collection": collection, "dataset_id": stored.get("dataset_id", ""), "file_name": file_name, "role": role, "retired": True}
                    # A retired copy of a table's file is still listed with its lineage, never loaded [206].
                    if matches:
                        entry["copy"] = {
                            **input_item(matches[0], manifest, manifest_key, manifest_version, raw, target, stored, chain, entry_index),
                            "retired": True,
                            "retirement_record_json": retired.records[identity],
                        }
                    unselected.append(entry)
                    continue
                if (manifest_key, manifest_version) in retiring:
                    if matches and selection is not None:
                        published = input_item(matches[0], manifest, manifest_key, manifest_version, raw, target, stored, chain, entry_index)
                        if published["observation_id"] in published_observations:
                            prior = selection.superseded[collection].get(identity, {})
                            retirement = retirement_for(prior, identity, target["sha256"], retired_before.get(published["observation_id"], ""))
                            superseded_copies.append((published, retirement, file_name, role))
                    continue
                if not matches:
                    if role == "data" and not replacement:
                        unselected.append({"collection": collection, "dataset_id": stored.get("dataset_id", ""), "file_name": file_name})
                    continue
                table = matches[0]
                if FORMATS[table["format"]] and not file_name.lower().endswith(FORMATS[table["format"]]):
                    raise BronzeError(f"{table['table']}: {file_name!r} does not have the declared {table['format']} format")
                if not target.get("version_id") or target.get("sha256") != stored.get("member_sha256", target.get("sha256")):
                    raise BronzeError(f"{target['key']}: the manifest gives no S3 version or inconsistent checksums")
                item = input_item(table, manifest, manifest_key, manifest_version, raw, target, stored, chain, entry_index)
                if item["failed_attempt"]:
                    unselected.append(
                        {"collection": collection, "dataset_id": item["dataset_id"], "file_name": file_name, "failed_attempt": True, "copy": item}
                    )
                elif selection is None or (identity in named and (manifest_key, manifest_version) in named_manifests):
                    admit(inputs, unselected, collection, item, (file_name, role), (selection, named, retired_before, history))
                elif retirement := retirement_for(
                    selection.superseded[collection].get(identity), identity, target["sha256"], retired_before.get(item["observation_id"], "")
                ):
                    superseded_copies.append((item, retirement, file_name, role))
                elif identity in named:
                    admit(inputs, unselected, collection, item, (file_name, role), (selection, named, retired_before, history))
                else:
                    unnamed.setdefault(table["table"], []).append(identity[0])
        if selection is not None:
            from scripts.lakehouse import bootstrap_supersession

            # Only this collection's inputs: an unlisted collection keeps the keys it has with the capability off.
            own = [item for item in inputs if any(item["table"] == table["table"] for table in group)]
            bootstrap_supersession.relocate(own, superseded_copies, canonical_keys or {}, canonical_observations or {}, published_keys)
        for item, retirement, file_name, role in superseded_copies:
            copy = {**item, "retired": True, "retirement_record_json": retirement}
            unselected.append({"collection": collection, "dataset_id": item["dataset_id"], "file_name": file_name, "role": role, "retired": True, "copy": copy})
            older = selection.superseded[collection].get((item["key"], item["version_id"])) if selection is not None else None
            retire_siblings(history, item, None, older, unselected, (collection, file_name, role))
        if staging:
            matched |= {
                identity for identity in set(listed) - matched if names_version(storage, bucket, collection, listed_manifests, identity, listed[identity])
            }
        stale = sorted(identity[0] for identity in set(listed) - matched)
        if stale:
            raise BronzeError(f"{stale[0]}: the retired list entry matches no manifest object ({len(stale)} such entries)")
        unlisted = selection.unconfirmed(collection) if selection is not None else []
        if unlisted:
            absent = unlisted[0]
            if selection is not None and absent in selection.aliases[collection]:
                raise BronzeError(f"{named[absent]['record']}: the record's SHA-256, length or role for {absent[0]} differs from its manifest")
            raise BronzeError(f"{named[absent]['record']}: the record names {absent[0]}, which no manifest it names lists ({len(unlisted)} such objects)")
        unselected.extend({"collection": collection, "manifest_key": key, "unrecorded_manifest": True} for key in unrecorded)
        if unnamed:
            table_name, keys = min(unnamed.items())
            raise BronzeError(
                f"{table_name}: {len(keys)} stored objects are named by no completion or stale record, for example {sorted(keys)[0]}"
                f" (collection {collection}: no completion record of its unit, no stale record and no bootstrap predecessor entry explains it)"
            )
    inputs.sort(key=lambda item: (item["table"], item["snapshot_id"], json.dumps(item["member_chain"]), item["manifest_key"]))
    # One archive snapshot can list a shared member (its dictionary) in each dataset's manifest: same bytes load once [111].
    canonical_observations = canonical_observations or {}
    inputs.sort(key=lambda item: item["observation_id"] != canonical_observations.get((item["table"], item["sha256"]), item["observation_id"]))
    unique: dict[tuple[str, str], dict[str, Any]] = {}
    for item in inputs:
        first = unique.setdefault((item["table"], item["object_key"]), item)
        if first is not item:
            if first["sha256"] != item["sha256"]:
                raise BronzeError("two stored objects share one snapshot and member chain")
            unselected.append(
                {
                    "collection": "/".join(strip_root(item["manifest_key"]).split("/")[:2]),
                    "dataset_id": item["dataset_id"],
                    "file_name": item["file_name"],
                    "identical_copy": True,
                    "copy": item,
                }
            )
    inputs = list(unique.values())
    kept: dict[tuple[str, str], dict[str, Any]] = {}
    canonical_keys = canonical_keys or {}
    for item in sorted(
        inputs, key=lambda item: (item["object_key"] != canonical_keys.get((item["table"], item["sha256"]), item["object_key"]), item["object_key"])
    ):
        first = kept.setdefault((item["table"], item["sha256"]), item)
        if first is not item:
            unselected.append(
                {
                    "collection": "/".join(strip_root(item["key"]).split("/", 2)[:2]),
                    "dataset_id": item["dataset_id"],
                    "file_name": item["file_name"],
                    "identical_copy": True,
                    "copy": item,
                }
            )
    for identity, item in kept.items():
        if identity in canonical_keys and item["object_key"] != canonical_keys[identity]:
            raise BronzeError(f"{identity[0]}: immutable canonical key {canonical_keys[identity]} is absent or retired; reviewed mapping required")
    inputs = [item for item in inputs if kept[(item["table"], item["sha256"])] is item]
    unselected.sort(key=lambda entry: (entry["collection"], entry.get("dataset_id", ""), entry.get("file_name", ""), entry.get("manifest_key", "")))
    if records is not None:
        from scripts.lakehouse import bootstrap_supersession

        bootstrap_supersession.keep_published_keys(
            [entry["copy"] for entry in unselected if "copy" in entry and tables[entry["copy"]["table"]]["collection"] in recorded],
            canonical_keys,
            canonical_observations,
            published_keys,
        )
        for item in [*inputs, *(entry["copy"] for entry in unselected if "copy" in entry)]:
            info = records.named.get(tables[item["table"]]["collection"], {}).get((item["key"], item["version_id"]))
            if info is not None:
                item.update(info["label"])
        loaded = {item["table"] for item in inputs}
        empty = sorted(table["table"] for group in recorded.values() for table in group if table["table"] not in loaded)
        if empty and not staging:
            raise BronzeError(f"{empty[0]}: no completion or stale record names an object this table loads ({len(empty)} such tables)")
    return inputs, unselected


def freshness_report(inputs: list[dict[str, Any]]) -> dict[str, Any]:
    """Count the loaded objects by freshness and list each with its label and last retrieval time. Empty unless the inputs came from ingestion records."""
    labelled = [item for item in inputs if "freshness" in item]
    if not labelled:
        return {}
    names = ("table", "key", "version_id", "sha256", "freshness", "stale_reason", "stale_record", "last_retrieved_at_utc")
    objects = sorted(({name: item[name] for name in names} for item in labelled), key=lambda row: (row["table"], row["key"], row["version_id"]))
    stale = sum(row["freshness"] == "stale" for row in objects)
    return {"current_objects": len(objects) - stale, "stale_objects": stale, "objects": objects}


def validate_csv(path: Path, jsonl: Path | None = None, encodings: Iterable[str] = ("utf-8",)) -> tuple[list[str], int, str]:
    """Stream strict comma-separated CSV with one header row; return the header, data row count and encoding."""
    found = read_csv(path, jsonl, encodings, {})
    return found["headers"], found["rows"], found["encoding"]


def read_csv(path: Path, jsonl: Path | None, encodings: Iterable[str], options: dict[str, Any]) -> dict[str, Any]:
    """Stream strict CSV once per allowed encoding until one decodes; optionally write rows to JSON Lines.

    Returns the header, labels, data row count, encoding and any preamble lines. Refuses an undeclared byte-order mark,
    bytes that no allowed encoding defines, malformed quoting and rows that differ from the header width. Python's
    ``csv`` module is the exact reader: Spark's own CSV reader turns empty fields into nulls and quoted CRLF into LF.
    A declared mark is removed and the rest read as UTF-8 [113]; a declared label row, preamble and delimiter follow
    the table map [114] to [117], and a declared extra header delimiter is dropped [256]. A declared end-of-file
    marker (0x1A) is accepted only as the last line [145], and declared blank lines only after the last row [161].
    """
    with path.open("rb") as raw:
        head = raw.read(3)
    marked = head == b"\xef\xbb\xbf"
    # Windows-1252 decodes UTF-16 without error: an undeclared UTF-16 mark is refused [194] [195].
    if head.startswith(UTF16_MARKS) and list(encodings) != ["utf-16"]:
        raise BronzeError("the file starts with a UTF-16 byte-order mark; declare the table's encodings as utf-16 alone")
    if marked and not options.get("byte_order_mark"):
        raise BronzeError("the file starts with a UTF-8 byte-order mark")
    failures = []
    for encoding in ("utf-8-sig",) if marked else encodings:
        try:
            found = _stream_rows(path, jsonl, encoding, options)
        except UnicodeDecodeError as error:
            failures.append(f"{encoding.upper()} at byte {error.start}")
            continue
        if len(set(found["headers"])) != len(found["headers"]):
            raise BronzeError("the header repeats a column name")
        return {**found, "encoding": encoding}
    raise BronzeError(f"the file is not valid in any allowed encoding ({'; '.join(failures)})")


def _stream_rows(path: Path, jsonl: Path | None, encoding: str, options: dict[str, Any]) -> dict[str, Any]:
    """Read every row strictly in one encoding, checking widths and writing JSON Lines when asked."""
    rows = markers = blanks = 0
    preamble: list[str] = []
    try:
        with path.open(encoding=encoding, errors="strict", newline="") as handle, open_rows(jsonl) if jsonl is not None else nullcontext() as sink:
            source: Iterator[str] = iter(handle)
            if "preamble" in options:
                pattern = re.compile(options["preamble"]["header_pattern"])
                while True:
                    line = handle.readline()
                    if not line or len(preamble) >= PREAMBLE_LIMIT:
                        raise BronzeError(f"no line within the first {PREAMBLE_LIMIT} matches the header pattern")
                    if pattern.search(line.rstrip("\r\n")):
                        break
                    preamble.append(line.rstrip("\r\n"))
                source = itertools.chain([line], handle)
            delimiter = options.get("delimiter", ",")
            reader = csv.reader(source, strict=True, delimiter=delimiter)
            headers = next(reader, None)
            if not headers:
                raise BronzeError("the file has no header row")
            # A declared extra delimiter ends the header line only; its empty last field is dropped [256].
            if options.get("header_trailing_delimiter"):
                if len(headers) < 2 or headers[-1] != "":
                    raise BronzeError("the header's last field is not empty, so it has no trailing delimiter to drop")
                headers = headers[:-1]
            labels: list[str | None] = [None] * len(headers)
            if "label_row" in options:
                first = options["label_row"]["first_label"]
                # The label row is read as one physical line, so a declared rule can read undoubled quotes [130].
                label_line = next(source, None)
                try:
                    row = parse_line(label_line.rstrip("\r\n"), delimiter, options.get("quoted_fields", False)) if label_line is not None else None
                except ReaderError as error:
                    raise BronzeError(str(error).replace("the file", "the label row")) from None
                if row is None or len(row) != len(headers) or row[0] != first:
                    raise BronzeError(f"the label row is missing: the second row must start with {first!r} and match the header's width")
                labels = list(row)
            offset = len(preamble) + (2 if "label_row" in options else 1)
            for number, row in enumerate(reader, offset + 1):
                if markers:
                    raise BronzeError(f"line {number} follows the end-of-file marker")
                if not row and options.get("trailing_blank_lines"):
                    blanks += 1
                    continue
                if blanks:
                    raise BronzeError(f"line {number} follows a blank line")
                if row == [EOF_MARKER] and options.get("end_of_file_marker"):
                    markers += 1
                    continue
                if len(row) != len(headers):
                    raise BronzeError(f"line {number} has {len(row)} fields; the header has {len(headers)}")
                rows += 1
                if sink is not None:
                    sink.write(json.dumps({"r": rows, "v": row}, ensure_ascii=True) + "\n")
    except csv.Error as error:
        raise BronzeError(f"the file is not valid CSV ({error})") from None
    return {"headers": headers, "labels": labels, "rows": rows, "preamble": preamble, "end_of_file_markers": markers, "trailing_blank_lines": blanks}


def column_names(headers: list[str], unnamed: bool = False) -> list[str]:
    """Map published headers to bronze column names mechanically; refuse empty or colliding results.

    A header that begins with an underscore (SAS automatic variables such as ``_NAME_``) maps to ``u_`` plus the rest,
    so no published header can take a lineage column's name (failure mode 81). A table that declares unnamed headers
    names an empty header ``unnamed_<position>`` (failure mode 118).
    """
    names = []
    for position, header in enumerate(headers, 1):
        name = re.sub(r"[^0-9a-z]+", "_", header.strip().lower()).strip("_")
        if not name and unnamed and not header.strip():
            names.append(f"unnamed_{position}")
            continue
        if not name:
            raise BronzeError(f"header {header!r} has no letters or digits")
        if header.strip().startswith("_"):
            names.append(f"u_{name}")
        else:
            names.append(f"c_{name}" if name[0].isdigit() else name)
    if len(set(names)) != len(names):
        raise BronzeError("two published headers collide on one bronze column name")
    return names


def sas_column_names(names: list[str]) -> list[str]:
    """Map SAS variable names by lowercasing only; a leading underscore gets a ``u`` prefix (failure mode 82)."""
    mapped = []
    for name in names:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise BronzeError(f"SAS variable {name!r} is not an identifier")
        lowered = name.lower()
        mapped.append(f"u{lowered}" if lowered.startswith("_") else lowered)
    if len(set(mapped)) != len(mapped):
        raise BronzeError("two SAS variable names collide on one bronze column name")
    return mapped


def sha256_file(path: Path) -> tuple[str, int]:
    """Hash a file in chunks and return its SHA-256 and size."""
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def ensure_table(spark: Any, namespace: str, table: str, file_format: str = "csv") -> None:
    """Create the namespace, the bronze table (with the format's fixed columns) and the column map if missing."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", namespace) or not re.fullmatch(r"[a-z][a-z0-9_]*", table):
        raise BronzeError("namespace and table names are lowercase identifiers")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    lineage = ", ".join(f"{name} {'BIGINT' if name == '_row_number' else 'STRING'}" for name in LINEAGE)
    fixed = "".join(f", {name} {kind}" for name, kind in FIXED_COLUMNS.get(file_format, ()))
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {namespace}.{table} ({lineage}{fixed}) USING iceberg PARTITIONED BY (_object_key) TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {namespace}.column_map ({COLUMN_MAP_SCHEMA}) USING iceberg "
        "PARTITIONED BY (_object_key) TBLPROPERTIES ('format-version'='2')"
    )
    if "original_label" not in spark.table(f"{namespace}.column_map").columns:
        spark.sql(f"ALTER TABLE {namespace}.column_map ADD COLUMNS (original_label STRING)")
    existing = spark.table(f"{namespace}.{table}").columns
    added = [name for name in LINEAGE if name not in existing]
    if added:
        spark.sql(f"ALTER TABLE {namespace}.{table} ADD COLUMNS ({', '.join(f'{name} STRING' for name in added)})")


def read_rows(spark: Any, jsonl: Path, names: list[str]) -> Any:
    """Read the validated rows from JSON Lines with an explicit schema: every value text, numbered in file order."""
    from pyspark.sql.functions import col

    frame = spark.read.schema("r BIGINT, v ARRAY<STRING>").option("mode", "FAILFAST").json(jsonl.as_uri())
    return frame.select(col("r").alias("_row_number"), *[col("v")[index].alias(name) for index, name in enumerate(names)])


def read_fixed_frame(spark: Any, jsonl: Path, schema: str, columns: Iterable[tuple[str, str]]) -> Any:
    """Read stored fixed-column rows from JSON Lines with an explicit schema, numbered in file order."""
    from pyspark.sql.functions import col

    frame = spark.read.schema(schema).option("mode", "FAILFAST").json(jsonl.as_uri())
    return frame.select(col("r").alias("_row_number"), *[col(key).alias(name) for name, key in columns])


def read_sheet_frame(spark: Any, jsonl: Path) -> Any:
    """Read stored worksheet rows from JSON Lines with an explicit schema, numbered in workbook order."""
    from scripts.lakehouse.file_readers import SHEET_COLUMNS, SHEET_SCHEMA

    return read_fixed_frame(spark, jsonl, SHEET_SCHEMA, SHEET_COLUMNS)


def read_csv_object(item: dict[str, Any], path: Path, rows_path: Path, keys: KeyReader | None = None) -> dict[str, Any]:
    """Read one CSV object into JSON Lines rows, apply the table's person-field policy and return what the loader needs, with format counts in ``stats``.

    A policy failure removes the rows file, which still holds the published values, and stops the load with a fixed code.
    """
    found = read_csv(path, rows_path, item["encodings"], {key: item[key] for key in CSV_OPTIONS if key in item})
    stats = {key: found[key] for key in ("end_of_file_markers", "trailing_blank_lines") if found[key]}
    try:
        protected = person_fields.protect(item["table"], found["headers"], found["labels"], rows_path, keys)
    except (person_fields.PersonFieldError, PseudonymizationError) as error:
        rows_path.unlink(missing_ok=True)
        raise BronzeError(f"person fields: {error}") from None
    except BaseException:
        rows_path.unlink(missing_ok=True)
        raise
    if protected is not None:
        found = {**found, "headers": protected.headers, "labels": [None] * len(protected.headers)}
        stats.update(protected.stats)
    return {**found, "stats": stats}


def parse_object(
    spark: Any, item: dict[str, Any], path: Path, rows_path: Path, keys: KeyReader | None = None
) -> tuple[Any, int, str, list[str], list[str | None], dict[str, int], list[str]]:
    """Validate one downloaded file in its format; return its Spark rows, count, encoding, headers, labels, counts and preamble."""
    from scripts.lakehouse import file_readers

    file_format = item.get("format", "csv")
    try:
        person_fields.refuse_blocked(item["table"])
    except person_fields.PersonFieldError as error:
        raise BronzeError(f"person fields: {error}") from None
    try:
        if file_format == "csv":
            found = read_csv_object(item, path, rows_path, keys)
            names = column_names(found["headers"], item.get("unnamed_headers", False))
            return read_rows(spark, rows_path, names), found["rows"], found["encoding"], found["headers"], found["labels"], found["stats"], found["preamble"]
        if file_format == "csv_rows":
            rows, encoding = file_readers.read_csv_rows(
                path, rows_path, item["encodings"], item.get("delimiter", ","), item.get("byte_order_mark", False), item.get("quoted_fields", False)
            )
            return read_fixed_frame(spark, rows_path, file_readers.CSV_ROWS_SCHEMA, file_readers.CSV_ROWS_COLUMNS), rows, encoding, [], [], {}, []
        if file_format == "json_variables":
            rows = file_readers.read_json_variables(path, rows_path)
            return read_fixed_frame(spark, rows_path, file_readers.JSON_SCHEMA, file_readers.JSON_COLUMNS), rows, "utf-8", [], [], {}, []
        if file_format == "sas":
            headers, labels, rows, encoding = file_readers.read_sas(path, rows_path)
            return read_rows(spark, rows_path, sas_column_names(headers)), rows, encoding, headers, labels, {}, []
        if file_format == "text_lines":
            rows, encoding = file_readers.read_text_lines(path, rows_path, item["encodings"])
            return read_rows(spark, rows_path, list(file_readers.TEXT_COLUMNS)), rows, encoding, [], [], {}, []
        if file_format == "docx_rows":
            rows, stats = file_readers.read_docx_rows(path, rows_path)
            return read_fixed_frame(spark, rows_path, file_readers.DOCX_SCHEMA, file_readers.DOCX_COLUMNS), rows, "docx", [], [], stats, []
        if file_format == "pdf_rows":
            rows, stats = file_readers.read_pdf_rows(path, rows_path)
            return read_fixed_frame(spark, rows_path, file_readers.PDF_SCHEMA, file_readers.PDF_COLUMNS), rows, "pdf", [], [], stats, []
        try:
            rows, encoding, stats = file_readers.read_sheet_rows(path, rows_path)
        except file_readers.ReaderError:
            rows_path.unlink(missing_ok=True)
            raise
        except Exception:
            # A native reader error can quote the cell it stopped at, and the rows file already holds unprotected cells: keep neither.
            rows_path.unlink(missing_ok=True)
            raise BronzeError(WORKBOOK_UNREADABLE) from None
        except BaseException:
            rows_path.unlink(missing_ok=True)
            raise
        try:
            stats.update(person_fields.protect_sheets(item["table"], rows_path, keys))
        except (person_fields.PersonFieldError, PseudonymizationError) as error:
            rows_path.unlink(missing_ok=True)
            raise BronzeError(f"person fields: {error}") from None
        except BaseException:
            rows_path.unlink(missing_ok=True)
            raise
        return read_sheet_frame(spark, rows_path), rows, encoding, [], [], stats, []
    except file_readers.ReaderError as error:
        raise BronzeError(str(error)) from None


class StageSeconds(dict[str, float]):
    """The seconds of each stage of a load, added up over its files and batches. A stage timed inside another one has its seconds to itself, so no second is in
    two stages. ``schema`` holds every statement that only creates a table or adds columns; a statement that creates a table with its rows is a commit."""

    def __init__(self) -> None:
        super().__init__()
        self.inner: list[float] = []

    @contextmanager
    def timed(self, stage: str) -> Iterator[None]:
        began = time.monotonic()
        self.inner.append(0.0)
        try:
            yield
        finally:
            spent = time.monotonic() - began
            self[stage] = self.get(stage, 0.0) + spent - self.inner.pop()
            if self.inner:
                self.inner[-1] += spent


@dataclass(frozen=True)
class StagedFile:
    """One file of a batch that passed its checks: its Spark rows, read from its rows file in the scratch folder, and what the commits write beside them."""

    item: dict[str, Any]
    frame: Any
    rows: int
    encoding: str
    headers: list[str]
    labels: list[str | None]
    stats: dict[str, int]
    preamble: list[str]


def file_label(item: dict[str, Any]) -> str:
    return f"{item['table']} {item['snapshot_id']} {item['file_name']}"


@contextmanager
def named_failure(label: str) -> Iterator[None]:
    """Any failure names what was loading: the table, snapshot and file (51)."""
    try:
        yield
    except BronzeError as error:
        raise BronzeError(f"{label}: {error}") from None
    except Exception as error:
        # Storage, network and Spark errors name the file too (failure mode 52); the original stays chained.
        raise BronzeError(f"{label}: {type(error).__name__}: {error}") from error


def scratch_paths(scratch: Path, item: dict[str, Any]) -> tuple[Path, Path]:
    """The scratch copy of one object and its rows file. The copy keeps the published extension: the Excel readers choose their parser by it."""
    return scratch / f"{item['object_key']}{Path(item['file_name']).suffix.lower()}", scratch / f"{item['object_key']}.jsonl"


def remove_scratch(scratch: Path, items: Iterable[dict[str, Any]]) -> None:
    for item in items:
        for path in scratch_paths(scratch, item):
            path.unlink(missing_ok=True)


def batches(items: Iterable[dict[str, Any]]) -> Iterator[list[dict[str, Any]]]:
    """Cut the files of one table, in order, into batches under both caps. A repeated object key starts a new batch, so the later file replaces the earlier."""
    batch: list[dict[str, Any]] = []
    for item in items:
        full = len(batch) == BATCH_FILES or sum(held["byte_count"] for held in batch) + item["byte_count"] > BATCH_BYTES
        if batch and (full or item["object_key"] in {held["object_key"] for held in batch}):
            yield batch
            batch = []
        batch.append(item)
    if batch:
        yield batch


def stage_file(spark: Any, item: dict[str, Any], storage: Storage, scratch: Path, keys: KeyReader | None, seconds: StageSeconds) -> StagedFile:
    """Download, check and validate one object into its rows file, and remove the downloaded copy."""
    path, rows_path = scratch_paths(scratch, item)
    try:
        with seconds.timed("download"):
            storage.download(item["bucket"], item["key"], item["version_id"], path)
        with seconds.timed("hash"):
            read = sha256_file(path)
        if read != (item["sha256"], item["byte_count"]):
            raise BronzeError(f"{item['snapshot_id']} {item['table']}: the bytes read do not match the recorded SHA-256 and size")
        with seconds.timed("parse"):
            return StagedFile(item, *parse_object(spark, item, path, rows_path, keys))
    finally:
        path.unlink(missing_ok=True)


def spark_counts(staged: list[StagedFile]) -> dict[str, int]:
    """The rows that Spark reads of each file, by object key, in one read of the batch. A file without rows has no entry."""
    from pyspark.sql.functions import lit

    keys = reduce(lambda left, right: left.unionAll(right), [file.frame.select(lit(file.item["object_key"]).alias("_object_key")) for file in staged])
    return {row["_object_key"]: row["count"] for row in keys.groupBy("_object_key").count().collect()}


def aligned_rows(file: StagedFile, columns: list[str]) -> Any:
    """One file's rows in the table's columns: lineage first; a column this file lacks stays null, never an empty string."""
    from pyspark.sql.functions import lit

    item = file.item
    lineage = {
        "_object_key": item["object_key"],
        "_source_id": item["source_id"],
        "_snapshot_id": item["snapshot_id"],
        "_dataset_id": item["dataset_id"],
        "_release_id": item["release_id"],
        "_manifest_key": item["manifest_key"],
        "_manifest_version_id": item["manifest_version_id"],
        "_manifest_sha256": item["manifest_sha256"],
        "_s3_key": item["key"],
        "_s3_version_id": item["version_id"],
        "_member_path": "!".join(item["member_chain"]),
        "_member_sha256": item["sha256"],
        "_release_partition": item["release_partition"],
        "_source_encoding": file.encoding,
    }
    present = set(file.frame.columns)
    ordered = []
    for name in columns:
        if name in lineage:
            ordered.append(lit(lineage[name]).alias(name))
        elif name in present:
            ordered.append(file.frame[name])
        else:
            ordered.append(lit(None).cast("string").alias(name))
    return file.frame.select(*ordered)


def commit_batch(spark: Any, namespace: str, staged: list[StagedFile], seconds: StageSeconds) -> None:
    """Replace the rows of a batch's files: one commit on the preambles, one on the column map and the last one on the table itself."""
    item = staged[0].item
    target = f"{namespace}.{item['table']}"
    with_preamble = [file for file in staged if "preamble" in file.item]
    with seconds.timed("schema"):
        ensure_table(spark, namespace, item["table"], item.get("format", "csv"))
        columns = spark.table(target).columns
        added = [name for name in dict.fromkeys(name for file in staged for name in file.frame.columns) if name not in columns]
        if added:
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({', '.join(f'{name} STRING' for name in added)})")
        if with_preamble:
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {namespace}.file_preambles ({PREAMBLE_SCHEMA}) USING iceberg "
                "PARTITIONED BY (_object_key) TBLPROPERTIES ('format-version'='2')"
            )
    if with_preamble:
        with seconds.timed("commit_file_preambles"):
            write_preambles(spark, namespace, with_preamble)
    mapping = [
        (file.item["object_key"], file.item["table"], position, header, name, label)
        for file in staged
        if file.headers
        for position, (header, name, label) in enumerate(
            zip(file.headers, [name for name in file.frame.columns if name != "_row_number"], file.labels, strict=True), 1
        )
    ]
    if mapping:
        with seconds.timed("commit_column_map"):
            spark.createDataFrame(mapping, COLUMN_MAP_SCHEMA).writeTo(f"{namespace}.column_map").overwritePartitions()
    with seconds.timed("commit_table"):
        rows = reduce(lambda left, right: left.unionAll(right), [aligned_rows(file, [*columns, *added]) for file in staged])
        rows.writeTo(target).overwritePartitions()


def load_batch(
    spark: Any, batch: list[dict[str, Any]], storage: Storage, namespace: str, scratch: Path, keys: KeyReader | None, seconds: StageSeconds
) -> list[StagedFile]:
    """Load the first files of a batch, at least one and as many as ``BATCH_ROWS_BYTES`` holds the rows files of, and return them: every one of them passes its
    checks before the first commit, and no scratch file outlives the call."""
    scratch.mkdir(parents=True, exist_ok=True)
    staged: list[StagedFile] = []
    written = 0
    try:
        for item in batch:
            try:
                with named_failure(file_label(item)), rows_budget(BATCH_ROWS_BYTES - written if staged else None):
                    staged.append(stage_file(spark, item, storage, scratch, keys, seconds))
                    written += scratch_paths(scratch, item)[1].stat().st_size
            except RowsBudgetSpent:
                remove_scratch(scratch, [item])
                break
            if written >= BATCH_ROWS_BYTES:
                break
        first, last = file_label(staged[0].item), file_label(staged[-1].item)
        label = first if len(staged) == 1 else f"{first} to {last} (a batch of {len(staged)} files)"
        with seconds.timed("count"), named_failure(label):
            counted = spark_counts(staged)
        for file in staged:
            if counted.get(file.item["object_key"], 0) != file.rows:
                raise BronzeError(f"{file_label(file.item)}: Spark read a different row count from the validation pass")
        with named_failure(label):
            commit_batch(spark, namespace, staged, seconds)
        return staged
    finally:
        remove_scratch(scratch, batch)


def write_preambles(spark: Any, namespace: str, files: list[StagedFile]) -> None:
    """Replace the preamble lines of the files with their numbers; a file without any keeps none [117]."""
    from pyspark.sql.functions import col

    rows = [(file.item["object_key"], file.item["table"], number, text) for file in files for number, text in enumerate(file.preamble, 1)]
    # Replace exactly the rows of these files, also of a file that now has none.
    replaced = col("_object_key").isin([file.item["object_key"] for file in files])
    spark.createDataFrame(rows, PREAMBLE_SCHEMA).writeTo(f"{namespace}.file_preambles").overwrite(replaced)


class TableCounts(dict[str, tuple[int, int]]):
    """The rows and distinct file checksums per object key of one table, counted at its main snapshot ``snapshot``."""

    def __init__(self, snapshot: str, objects: dict[str, tuple[int, int]]) -> None:
        super().__init__(objects)
        self.snapshot = snapshot


def main_snapshot(spark: Any, namespace: str, name: str) -> str | None:
    """The snapshot ID of a table's ``main`` branch, as the silver pin reads it (``scripts/lakehouse/pins.py``), or None for a table with no commit yet."""
    from pyspark.sql.functions import col

    rows = spark.table(f"{namespace}.{name}.refs").where(col("name") == "main").select("snapshot_id").collect()
    return str(rows[0]["snapshot_id"]) if rows and rows[0]["snapshot_id"] is not None else None


def object_counts(spark: Any, namespace: str, names: Iterable[str]) -> dict[str, dict[str, tuple[int, int]]]:
    """Per loaded table and object key, the rows and the distinct file checksums the table holds at its main snapshot (``TableCounts``): one grouped read
    of two columns per table, of that snapshot (``versionAsOf``, the time-travel option this Spark and Iceberg accept), so the counts and the snapshot they
    name agree whatever commits after the read.

    A table that does not exist yet or has no commit has no entry. The load, the copies table and the verification all use these counts, so the tables are
    read once."""
    from pyspark.sql import functions

    counts: dict[str, dict[str, tuple[int, int]]] = {}
    for name in sorted(set(names)):
        if not spark.catalog.tableExists(f"{namespace}.{name}"):
            continue
        snapshot = main_snapshot(spark, namespace, name)
        if snapshot is None:
            continue
        grouped = (
            spark.read.option("versionAsOf", snapshot)
            .table(f"{namespace}.{name}")
            .groupBy("_object_key")
            .agg(functions.count(functions.lit(1)).alias("rows"), functions.countDistinct("_member_sha256").alias("checksums"))
        )
        counts[name] = TableCounts(snapshot, {row["_object_key"]: (int(row["rows"]), int(row["checksums"])) for row in grouped.collect()})
    return counts


def uncounted_copies(frame: Any, tables: Iterable[str]) -> Any:
    """The loaded copies of the named tables that lack a count: the one predicate that the check and the backfill share with the silver refusal."""
    from pyspark.sql import functions

    return frame.where(functions.col("table_name").isin(sorted(set(tables))) & functions.expr(UNCOUNTED_COPY))


def stale_tables(frame: Any, snapshots: dict[str, str]) -> set[str]:
    """The tables of ``snapshots`` (table to its main snapshot now) that have a loaded copy counted at another snapshot: an interrupted rewrite left them."""
    from pyspark.sql import functions

    if not snapshots:
        return set()
    loaded = frame.where(functions.col("loaded") & functions.col("table_name").isin(sorted(snapshots)) & functions.col("counted_snapshot").isNotNull())
    pairs = loaded.select("table_name", "counted_snapshot").distinct().collect()
    return {row["table_name"] for row in pairs if row["counted_snapshot"] != snapshots[row["table_name"]]}


def counts_recorded(spark: Any, namespace: str, names: Iterable[str], counts: dict[str, dict[str, tuple[int, int]]] | None = None) -> bool:
    """True when the copies table has the count columns and every loaded copy of the named tables that exist carries its counts, taken at the table's main
    snapshot now (``counts``, ``object_counts`` of the tables, names it; without it the snapshots are read here).

    A table that does not exist has no counts to obtain, so it never makes the copies table uncounted here. A copies table written before the counts existed is
    uncounted, and so are counts of an earlier snapshot of their table: the next load writes it again, even when the metadata generation is unchanged."""
    target = f"{namespace}.stored_copies"
    if not spark.catalog.tableExists(target):
        return False
    frame = spark.table(target)
    if any(column not in frame.columns for column in COUNT_COLUMNS):
        return False
    existing = [name for name in sorted(set(names)) if spark.catalog.tableExists(f"{namespace}.{name}")]
    if uncounted_copies(frame, existing).limit(1).count() != 0:
        return False
    return not stale_tables(frame, current_snapshots(spark, namespace, existing, counts))


def copies_settled(spark: Any, namespace: str, names: Iterable[str], loads: dict[str, str | None]) -> bool:
    """True when every copy of the named tables names the load generation that ``loads`` (table to its published load generation) names for its table."""
    from pyspark.sql.functions import col

    target = f"{namespace}.stored_copies"
    if not spark.catalog.tableExists(target) or "generation" not in spark.table(target).columns:
        return False
    stamped = spark.table(target).where(col("table_name").isin(sorted(set(names)))).select("table_name", "generation").distinct().collect()
    return all(row["generation"] is not None and row["generation"] == loads.get(row["table_name"]) for row in stamped)


def written_tables(
    spark: Any,
    namespace: str,
    names: Iterable[str],
    inputs: list[dict[str, Any]],
    unselected: list[dict[str, Any]],
    loads: dict[str, str | None],
    counts: dict[str, dict[str, tuple[int, int]]] | None,
) -> set[str]:
    """The tables whose copies a load writes, each with the load's own load generation, which it then publishes for them: none for an unchanged retry
    (``counts`` is ``object_counts`` of its tables, given only for one) whose copies carry counts of the current snapshots and the published load generation
    of their table (``loads``), otherwise every named table that has a copy (``copy_tables``). The refusal of a load that would publish a table without a
    load generation and the copies write both take it from here, so the refusal comes before the first write."""
    if counts is not None and counts_recorded(spark, namespace, names, counts) and copies_settled(spark, namespace, names, loads):
        return set()
    return copy_tables(names, inputs, unselected)


def current_snapshots(spark: Any, namespace: str, names: Iterable[str], counts: dict[str, dict[str, tuple[int, int]]] | None = None) -> dict[str, str]:
    """The main snapshot of each named table that has one: the one its ``counts`` were taken at when they name it, otherwise read now."""
    found: dict[str, str] = {}
    for name in names:
        counted = getattr((counts or {}).get(name), "snapshot", None)
        snapshot = counted if counted is not None else main_snapshot(spark, namespace, name)
        if snapshot is not None:
            found[name] = snapshot
    return found


def copy_counts(counts: dict[str, dict[str, tuple[int, int]]], table: str, object_key: str, loaded: bool) -> tuple[int | None, int | None, str | None]:
    """The rows and file checksums that a copy records and the snapshot they were counted at: those of its object, or 0 and 0 when its table holds none of
    it, for a loaded copy of a table that exists. A copy that is not loaded, or whose table does not exist, has none: it is not counted. Counts that name no
    snapshot record none, so the copy stays uncounted."""
    if not loaded or table not in counts:
        return (None, None, None)
    rows, checksums = counts[table].get(object_key, (0, 0))
    return (rows, checksums, getattr(counts[table], "snapshot", None))


def copies_columns() -> list[str]:
    """The names of the copies table's columns, in the order its rows are written."""
    return [field.split()[0] for field in COPIES_SCHEMA.split(", ")]


def held_without_counts(spark: Any, target: str, rows: list[tuple[Any, ...]], counts: dict[str, dict[str, tuple[int, int]]]) -> set[str]:
    """The tables in ``rows`` that have no counts to obtain and whose stored rows already equal the rows to write."""
    from pyspark.sql.functions import col

    columns = copies_columns()
    held = set()
    for table in {row[0] for row in rows if row[0] not in counts}:
        stored = {tuple(stored_row[column] for column in columns) for stored_row in spark.table(target).where(col("table_name") == table).collect()}
        if stored == {row for row in rows if row[0] == table}:
            held.add(table)
    return held


def held_empty(spark: Any, target: str, chosen: list[str], rows: list[tuple[Any, ...]]) -> set[str]:
    """The tables with no copy to write whose rows in the copies table are none already, when that table has a snapshot: an identical empty write is no write.

    The first write of a copies table is never held, because the run's pin needs its first snapshot. A table that still has stored rows is not held either:
    the write that clears them is the one that makes it empty."""

    from pyspark.sql.functions import col

    written = {row[0] for row in rows}
    empty = [name for name in chosen if name not in written]
    if not empty or spark.table(f"{target}.snapshots").limit(1).count() == 0:
        return set()
    stored = {row["table_name"] for row in spark.table(target).where(col("table_name").isin(empty)).select("table_name").distinct().collect()}
    return {name for name in empty if name not in stored}


def copy_tables(names: Iterable[str], inputs: list[dict[str, Any]], unselected: list[dict[str, Any]]) -> set[str]:
    """The named tables that ``write_copies`` writes rows of: each that has a loaded input or a listed copy."""
    return {item["table"] for item, _ in copy_entries(inputs, unselected)} & set(names)


def copy_entries(inputs: list[dict[str, Any]], unselected: list[dict[str, Any]]) -> list[tuple[dict[str, Any], bool]]:
    """Every copy that the copies table lists, with whether it is loaded: each loaded input and each listed copy that is not [206]."""
    return [(item, True) for item in inputs] + [(entry["copy"], False) for entry in unselected if "copy" in entry]


def write_copies(
    spark: Any,
    namespace: str,
    names: Iterable[str],
    inputs: list[dict[str, Any]],
    unselected: list[dict[str, Any]],
    counts: dict[str, dict[str, tuple[int, int]]] | None = None,
    generation: str | None = None,
    seconds: StageSeconds | None = None,
) -> int:
    """Replace the named tables' rows in the copies table: every loaded input and every listed copy [206], each with the rows and checksums its table holds
    and ``generation``, the load generation of the attempt, which it publishes with its metadata after the copies.

    ``counts`` is ``object_counts`` of the named tables; without it they are read here. A table that has no counts to obtain (its bronze table does not exist)
    is written once, so silver can refuse it by name, and is left alone while its stored rows are what would be written: a retry makes no new snapshot.
    ``seconds`` receives the time of the table's creation and of its added columns."""
    from pyspark.sql.functions import col

    seconds = StageSeconds() if seconds is None else seconds
    chosen = sorted(set(names))
    if counts is None:
        counts = object_counts(spark, namespace, chosen)
    copies = copy_entries(inputs, unselected)
    rows = [
        (
            item["table"],
            item["object_key"],
            item["sha256"],
            item["key"],
            item["version_id"],
            item["source_id"],
            item["snapshot_id"],
            item["dataset_id"],
            item["release_id"],
            item["release_partition"],
            item["manifest_key"],
            item["manifest_version_id"],
            "!".join(item["member_chain"]),
            item["file_name"],
            int(item["byte_count"]),
            loaded,
            bool(item.get("retired")),
            *copy_counts(counts, item["table"], item["object_key"], loaded),
            generation,
        )
        for item, loaded in copies
        if item["table"] in chosen
    ]
    with seconds.timed("schema"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {namespace}.stored_copies ({COPIES_SCHEMA}) USING iceberg "
            "PARTITIONED BY (table_name) TBLPROPERTIES ('format-version'='2')"
        )
        add_missing_columns(spark, f"{namespace}.stored_copies", ADDED_TYPES)
    unchanged = held_without_counts(spark, f"{namespace}.stored_copies", rows, counts) | held_empty(spark, f"{namespace}.stored_copies", chosen, rows)
    rows = [row for row in rows if row[0] not in unchanged]
    chosen = [name for name in chosen if name not in unchanged]
    if not chosen:
        return 0
    # Replace exactly the named tables' rows in one commit, also when a table now has none.
    spark.createDataFrame(rows, COPIES_SCHEMA).writeTo(f"{namespace}.stored_copies").overwrite(col("table_name").isin(chosen))
    return len(rows)


def add_missing_columns(spark: Any, target: str, types: dict[str, str]) -> None:
    """Add to the table ``target`` each column of ``types`` (name to type) that a table an earlier loader made lacks."""
    present = spark.table(target).columns
    if missing := [column for column in types if column not in present]:
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({', '.join(f'{column} {types[column]}' for column in missing)})")


def backfill_counts(
    spark: Any,
    namespace: str,
    tables: Iterable[str],
    counts: dict[str, dict[str, tuple[int, int]]],
    generation: str | None = None,
    seconds: StageSeconds | None = None,
) -> int:
    """Count the loaded copies of the named tables that the copies table holds without counts, or with counts of another snapshot than their table's main
    snapshot now, whatever tables the load selected, and stamp the rows of each table it counts with ``generation`` (the load generation of this attempt)
    when one is given; return the rows written. The rows of every other table keep their counts and their load generation. The attempt publishes its load
    generation only for the tables it wrote and verified, so a table counted here and not verified by the attempt keeps metadata of another load
    generation than its copies: silver refuses it until a load writes and verifies it (its rows changed since the load that verified them).

    A copies table written before the counts existed holds every table's copies uncounted, a load writes only the rows of its selected tables, and a load
    stopped between a table's rewrite and the copies write leaves that table's counts at its earlier snapshot, so those tables are counted here. ``counts``
    holds the tables already counted by this load; the others are read once. A table that does not exist stays uncounted, a table whose files hold other
    numbers of rows than recorded keeps its counts (``changed_counts``), and a copies table whose counts are those of the current snapshots is not written.
    ``seconds`` receives the time of the added columns, of the counts and of the commit."""
    from pyspark.sql.functions import col

    seconds = StageSeconds() if seconds is None else seconds
    target = f"{namespace}.stored_copies"
    if not spark.catalog.tableExists(target):
        return 0
    frame = spark.table(target)
    if any(column not in frame.columns for column in COUNT_COLUMNS):
        return 0
    with seconds.timed("schema"):
        add_missing_columns(spark, target, ADDED_TYPES)
    frame = spark.table(target)
    existing = [name for name in sorted(set(tables)) if spark.catalog.tableExists(f"{namespace}.{name}")]
    pending = sorted(
        {row["table_name"] for row in uncounted_copies(frame, tables).select("table_name").distinct().collect()}
        | stale_tables(frame, current_snapshots(spark, namespace, existing, counts))
    )
    known = {table: counts[table] for table in pending if table in counts}
    with seconds.timed("table_counts"):
        known.update(object_counts(spark, namespace, [table for table in pending if table not in known]))
    # Only the tables whose counts were obtained are counted again; one that does not exist keeps its counts, and a retry makes no new snapshot. A table that
    # holds another number of rows of a file than recorded keeps its counts too: silver refuses it until a load reads the file again.
    changed = changed_counts(spark, namespace, known)
    pending = [table for table in pending if table in known and table not in changed]
    if not pending:
        return 0
    columns = copies_columns()
    rows = []
    for row in frame.where(col("table_name").isin(pending)).collect():
        values = {column: row[column] for column in columns}
        values.update(zip(COUNT_COLUMNS, copy_counts(known, row["table_name"], row["_object_key"], bool(row["loaded"])), strict=True))
        if generation is not None:
            values["generation"] = generation
        rows.append(tuple(values[column] for column in columns))
    with seconds.timed("commit_stored_copies"):
        spark.createDataFrame(rows, COPIES_SCHEMA).writeTo(target).overwrite(col("table_name").isin(pending))
    return len(rows)


def load_objects(
    spark: Any,
    inputs: list[dict[str, Any]],
    storage: Storage,
    namespace: str,
    scratch: Path = SCRATCH,
    keys: KeyReader | None = None,
    seconds: StageSeconds | None = None,
) -> dict[str, dict[str, int]]:
    """Load the input objects table by table, in batches, and return per-table object and row counts. ``seconds`` receives the time of each stage."""
    seconds = StageSeconds() if seconds is None else seconds
    tables: dict[str, list[dict[str, Any]]] = {}
    for item in inputs:
        tables.setdefault(item["table"], []).append(item)
    summary: dict[str, dict[str, int]] = {}
    for table, items in tables.items():
        counts = summary[table] = {"objects": 0, "rows": 0}
        for batch in batches(items):
            while batch:
                loaded = load_batch(spark, batch, storage, namespace, scratch, keys, seconds)
                batch = batch[len(loaded) :]
                for file in loaded:
                    counts["objects"] += 1
                    counts["rows"] += file.rows
                    for key, value in file.stats.items():
                        counts[key] = counts.get(key, 0) + value
    return summary


def require_loaded_rows(summary: Mapping[str, Mapping[str, int]], inputs: Iterable[dict[str, Any]], counts: dict[str, dict[str, tuple[int, int]]]) -> None:
    """Refuse a load whose tables hold another number of rows of the loaded files than the files hold (``summary``, from their validation pass)."""
    held = dict.fromkeys(summary, 0)
    for item in inputs:
        if item["table"] in held:
            held[item["table"]] += counts.get(item["table"], {}).get(item["object_key"], (0, 0))[0]
    wrong = [table for table, loaded in summary.items() if held[table] != loaded["rows"]]
    if wrong:
        raise BronzeError("; ".join(f"{table}: the table holds {held[table]} rows of the loaded files, which hold {summary[table]['rows']}" for table in wrong))


def changed_counts(spark: Any, namespace: str, counts: Mapping[str, Mapping[str, tuple[int, int]]]) -> dict[str, int]:
    """Per table of ``counts``, the files of which it holds another number of rows than the copies table records, when it has any. The recorded number comes
    from the last load that read the file, so only a load that reads the file again may replace it: a write that lost rows, whose own load was refused,
    never becomes the recorded number through a later load. A file without a recorded number, or of which the table holds no row, is not compared."""
    if not counts:
        return {}
    from pyspark.sql.functions import col

    target = f"{namespace}.stored_copies"
    if not spark.catalog.tableExists(target) or "row_count" not in spark.table(target).columns:
        return {}
    recorded = spark.table(target).where(col("table_name").isin(sorted(counts))).select("table_name", "_object_key", "loaded", "row_count").collect()
    held = [(row["table_name"], row["row_count"], counts[row["table_name"]].get(row["_object_key"])) for row in recorded if row["loaded"]]
    return dict(Counter(table for table, rows, now in held if rows is not None and now is not None and now[0] != rows))


def require_recorded_rows(changed: Mapping[str, int], repaired: Iterable[str] = (), unsourced: Iterable[str] = ()) -> None:
    """Refuse a load that would record another number of rows (``changed_counts``) for files that it did not read. The repair it names holds the tables of this
    repair too (``repaired``): this attempt records nothing, so a repair of the other tables alone would be refused for these."""
    if changed:
        files = ", ".join(f"{table} ({number} file{'s' if number > 1 else ''})" for table, number in sorted(changed.items()))
        raise BronzeError(
            f"these tables hold another number of rows of a file than the last load that read it recorded: {files}. "
            f"Load them again with --bootstrap-all --repair-tables {','.join(sorted({*changed, *repaired}))}"
            + (f" --unsourced-tables {','.join(unsourced)}" if unsourced else "")
        )


def latest_snapshot(spark: Any, namespace: str, name: str) -> int | None:
    """The newest snapshot of a table by the commit time the catalog recorded, or None for a table that exists and has no commit yet."""
    from pyspark.sql import functions

    rows = spark.table(f"{namespace}.{name}.snapshots").orderBy(functions.desc("committed_at")).limit(1).collect()
    return int(rows[0]["snapshot_id"]) if rows else None


def table_snapshots(spark: Any, namespace: str, names: list[str]) -> dict[str, int]:
    """The current snapshot of each loaded table: the newest by the commit time the catalog recorded. The run record names these snapshots."""
    found: dict[str, int] = {}
    for name in names:
        snapshot = latest_snapshot(spark, namespace, name)
        if snapshot is None:
            raise BronzeError(f"{namespace}.{name} has no snapshot after the load")
        found[name] = snapshot
    return found


def verify(
    spark: Any, config: dict[str, Any], inputs: list[dict[str, Any]], namespace: str, counts: dict[str, dict[str, tuple[int, int]]] | None = None
) -> dict[str, dict[str, Any]]:
    """Recount each loaded table against its inputs and the table map's expected distinct files and rows.

    ``counts`` is ``object_counts`` of the loaded tables: the objects and rows come from it, so the load reads each table once for them.
    Without it each table is read here."""
    from pyspark.sql import functions

    results: dict[str, dict[str, Any]] = {}
    try:
        consumers = bronze_consumer_columns.load(CONSUMER_COLUMNS)
    except bronze_consumer_columns.ConsumerColumnsError as error:
        raise BronzeError(str(error)) from error
    for table in config["tables"]:
        keys = {item["object_key"] for item in inputs if item["table"] == table["table"]}
        if not keys:
            continue
        frame = spark.table(f"{namespace}.{table['table']}")
        per_object = None if counts is None else counts.get(table["table"])
        if per_object is None:
            loaded = {row["_object_key"] for row in frame.select("_object_key").distinct().collect()}
            rows = frame.count()
        else:
            loaded = set(per_object)
            rows = sum(object_rows for object_rows, _ in per_object.values())
        distinct = frame.groupBy("_member_sha256").agg(functions.max("_row_number").alias("rows"))
        check: dict[str, Any] = {
            "objects": len(loaded),
            "objects_match_inputs": loaded == keys,
            "rows": rows,
            "distinct_files": distinct.count(),
            "distinct_rows": int(distinct.agg(functions.sum("rows")).collect()[0][0] or 0),
        }
        expectations = [check["objects_match_inputs"]]
        # The loaded table has every column its silver staging models read by name; a table of another layout stops here, before silver runs.
        outcome = bronze_consumer_columns.check_loaded(table["table"], True, frame.columns, check["rows"], consumers)
        check["consumer_columns"] = outcome.status
        check["missing_consumer_columns"] = sorted(outcome.missing)
        if outcome.missing:
            check["consumer_columns_refusal"] = bronze_consumer_columns.refusal(table["table"], outcome.missing, frame.columns)
        expectations.append(not outcome.missing)
        # [207] The copies table agrees with the loaded rows: one loaded copy per file, and exactly the loaded objects.
        if spark.catalog.tableExists(f"{namespace}.stored_copies"):
            copies = spark.table(f"{namespace}.stored_copies").where(functions.col("table_name") == table["table"]).collect()
            live = {row["sha256"] for row in copies if not row["retired"]}
            per_file = Counter(row["sha256"] for row in copies if row["loaded"])
            check["copies"] = len(copies)
            check["one_loaded_copy_per_file"] = set(per_file) == live and all(count == 1 for count in per_file.values())
            check["loaded_copies_match_rows"] = {row["_object_key"] for row in copies if row["loaded"]} == loaded
            expectations += [check["one_loaded_copy_per_file"], check["loaded_copies_match_rows"]]
        fixed = [field for field in ("distinct_files", "distinct_rows") if f"expected_{field}" in table]
        if fixed and table["collection"] in without_history(config):
            # The table map counts the captures under the bucket root. A collection read from raw/ alone is held to the files its run pinned: exactly those, and
            # of each the rows 1 to its last one, once.
            check["fixed_counts"] = "not applied: they count captures under the bucket root"
            count, numbers, last = functions.count(functions.lit(1)), functions.countDistinct("_row_number"), functions.max("_row_number")
            files = frame.groupBy("_member_sha256").agg(count.alias("rows"), numbers.alias("row_numbers"), last.alias("last_row")).collect()
            pinned = {item["sha256"] for item in inputs if item["table"] == table["table"]}
            check["distinct_files_match_expected"] = {file["_member_sha256"] for file in files} == pinned
            check["file_rows_match_row_numbers"] = all(file["rows"] == file["row_numbers"] == file["last_row"] for file in files)
            expectations += [check["distinct_files_match_expected"], check["file_rows_match_row_numbers"]]
        else:
            for field in fixed:
                check[f"{field}_match_expected"] = check[field] == table[f"expected_{field}"]
                expectations.append(check[f"{field}_match_expected"])
        check["passed"] = all(expectations)
        results[table["table"]] = check
    return results


def prune(
    spark: Any, config: dict[str, Any], names: Iterable[str], inputs: list[dict[str, Any]], namespace: str, seconds: StageSeconds | None = None
) -> dict[str, int]:
    """Drop each run table's partitions that its inputs no longer select, with their column-map and preamble rows [150].

    Only the named tables are touched; a table with no inputs in this run is left as it is and counts 0. Side-table rows
    are matched against the inputs directly, so rows left by a run that stopped partway are removed too [223]. ``seconds``
    receives the time of each commit, under the name of the load's commit on the same table.
    """
    from pyspark.sql.functions import col

    seconds = StageSeconds() if seconds is None else seconds
    pruned: dict[str, int] = {}
    tables = {table["table"] for table in config["tables"]}
    keep: dict[str, set[str]] = {}
    for name in names:
        keys = {item["object_key"] for item in inputs if item["table"] == name}
        pruned[name] = 0
        if not keys or name not in tables:
            continue
        keep[name] = keys
        if not spark.catalog.tableExists(f"{namespace}.{name}"):
            continue
        loaded = {row["_object_key"] for row in spark.table(f"{namespace}.{name}").select("_object_key").distinct().collect()}
        stale = sorted(loaded - keys)
        if stale:
            # An empty overwrite with a filter deletes the matching rows in one commit, with no SQL text built from values.
            with seconds.timed("commit_table"):
                spark.table(f"{namespace}.{name}").limit(0).writeTo(f"{namespace}.{name}").overwrite(col("_object_key").isin(stale))
            pruned[name] = len(stale)
    # One row-level delete per side table for the whole run: a side-table file can hold rows of several objects, so a
    # whole-file overwrite may be refused [222], and one rewrite per table took hours [223]. Keys come from a view.
    previous = spark.catalog.currentDatabase()
    spark.catalog.setCurrentDatabase(namespace)
    try:
        for side, statement in PRUNE_SIDE_ROWS.items():
            if not keep or not spark.catalog.tableExists(f"{namespace}.{side}"):
                continue
            present = spark.table(f"{namespace}.{side}").where(col("table_name").isin(sorted(keep))).select("table_name", "_object_key").distinct()
            stale_rows = [(row["table_name"], row["_object_key"]) for row in present.collect() if row["_object_key"] not in keep[row["table_name"]]]
            if stale_rows:
                spark.createDataFrame(stale_rows, "table_name STRING, _object_key STRING").createOrReplaceTempView("prune_keys")
                with seconds.timed(f"commit_{side}"):
                    spark.sql(statement)
    finally:
        # The catalog's default namespace can be empty, which cannot be set back; qualified names never depend on it.
        if previous:
            spark.catalog.setCurrentDatabase(previous)
    return pruned


def load_removed(path: Path, config: dict[str, Any]) -> list[str]:
    """Read the removed-tables list; refuse a bad name, a repeat or a table still in the map [258]."""
    if not path.exists():
        return []
    mapped = {table["table"] for table in config["tables"]}
    names: list[str] = []
    for entry in json.loads(path.read_text())["tables"]:
        name = entry.get("table")
        if not (isinstance(name, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,99}", name)):
            raise BronzeError("a removed table needs a plain lower-case identifier")
        if not (isinstance(entry.get("reason"), str) and entry["reason"] and isinstance(entry.get("decision"), str) and entry["decision"]):
            raise BronzeError(f"{name}: a removed table needs a reason and a decision")
        if name in names:
            raise BronzeError(f"{name}: the removed list names it twice")
        if name in mapped:
            raise BronzeError(f"{name}: still in the table map, so it cannot be removed")
        names.append(name)
    return names


def load_leaving(path: Path, config: dict[str, Any], removed: Iterable[str] = ()) -> list[str]:
    """Read the tables that left the bronze scope; refuse a bad name, a repeat, a mapped table or a removed one."""
    if not path.exists():
        return []
    mapped = {table["table"] for table in config["tables"]}
    barred = set(removed)
    names: list[str] = []
    for entry in json.loads(path.read_text())["tables"]:
        name = entry.get("table")
        if not (isinstance(name, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,99}", name)):
            raise BronzeError("a table that left the scope needs a plain lower-case identifier")
        if name in names:
            raise BronzeError(f"{name}: the leaving list names it twice")
        if name in mapped:
            raise BronzeError(f"{name}: still in the table map, so it has not left the scope")
        if name in barred:
            raise BronzeError(f"{name}: on the removed list, which drops it; a table that left the scope is kept")
        names.append(name)
    return names


def drop_removed(spark: Any, names: list[str], namespace: str, dictionary_namespace: str = DICTIONARY_NAMESPACE) -> dict[str, str]:
    """Purge removed tables, their bound dictionaries and side rows, then report dropped or absent."""
    namespace_name(namespace)
    namespace_name(dictionary_namespace)

    outcome: dict[str, str] = {}
    for name in names:
        found = spark.catalog.tableExists(f"{namespace}.{name}") or spark.catalog.tableExists(f"{dictionary_namespace}.{name}")
        outcome[name] = "dropped" if found else "absent"
    if not names:
        return outcome
    spark.createDataFrame([(name,) for name in names], "table_name STRING").createOrReplaceTempView("removed_names")
    previous = spark.catalog.currentDatabase()
    spark.catalog.setCurrentDatabase(namespace)
    try:
        for side, statement in REMOVED_SIDE_ROWS.items():
            if spark.catalog.tableExists(f"{namespace}.{side}"):
                spark.sql(statement)
    finally:
        if previous:
            spark.catalog.setCurrentDatabase(previous)
    for name in names:
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.{name} PURGE")
        spark.sql(f"DROP TABLE IF EXISTS {dictionary_namespace}.{name} PURGE")
    return outcome


class S3Storage:
    """Read versioned source objects with the local project profile or the AWS task identity."""

    def __init__(self, *, task_role: bool = False, config: Any = None) -> None:
        import boto3

        session = (
            boto3.Session(region_name=os.environ["AWS_REGION"])
            if task_role
            else boto3.Session(profile_name=os.environ["AWS_PROFILE"], region_name=os.environ["AWS_REGION"])
        )
        self.client = session.client("s3", config=config)

    @classmethod
    def from_client(cls, client: Any) -> S3Storage:
        """The reader over an S3 client that the caller already holds, so a route reads the sources with its own credentials."""
        storage = object.__new__(cls)
        storage.client = client
        return storage

    def versions(self, bucket: str, prefix: str) -> Iterator[Any]:
        """The pages of the version listing of the prefix, each checked to be a page of a complete listing (``s3_listing.checked``)."""
        pages = self.client.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix)
        return s3_listing.checked(pages, s3_listing.VERSIONS, lambda reason: BronzeError(f"{prefix}: {reason}"))

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        """Return each current manifest key with its version ID from one paginated version listing."""
        keys = []
        for page in self.versions(bucket, prefix):
            for entry in page.get("Versions", []):
                if entry["IsLatest"] and entry["Key"].endswith("/manifest.json"):
                    keys.append((entry["Key"], entry["VersionId"]))
        return sorted(keys)

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        """Return every current object key under the prefix with its version ID."""
        keys: list[tuple[str, str]] = []
        for page in self.versions(bucket, prefix):
            keys.extend((entry["Key"], entry["VersionId"]) for entry in page.get("Versions", []) if entry["IsLatest"])
        return sorted(keys)

    def list_history(self, bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
        """Return every version of every key under the prefix, noncurrent ones and delete markers included, as (key, version ID, is a delete marker).

        Discovery never calls this: it reads current versions only (``list_keys`` and ``list_current``). The catalog registrations call it to ask whether a
        table ever had a source, and a run to decide whether a collection has root history (``decide_without_history``), because a delete marker hides a
        manifest from the current listing and leaves every earlier version readable by its exact ID.
        A key's versions come newest first, as S3 returns them.
        """
        found: list[tuple[str, str, bool]] = []
        for page in self.versions(bucket, prefix):
            found.extend((entry["Key"], entry["VersionId"], False) for entry in page.get("Versions", []))
            found.extend((entry["Key"], entry["VersionId"], True) for entry in page.get("DeleteMarkers", []))
        return found

    def get(self, bucket: str, key: str, version_id: str) -> bytes:
        return bytes(self.client.get_object(Bucket=bucket, Key=key, VersionId=version_id)["Body"].read())

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
        self.client.download_file(bucket, key, str(path), ExtraArgs={"VersionId": version_id})


def drop_removed_job(config: dict[str, Any], dictionary_namespace: str = DICTIONARY_NAMESPACE, *, qualification_tables: list[str] | None = None) -> int:
    """Drop the listed removed tables and write a counts-only report."""
    from scripts.lakehouse.session import job_memory, spark_session

    try:
        if qualification_tables is None:
            names = load_removed(REMOVED, config)
        else:
            if config["namespace"] != "bronze_e2e" or dictionary_namespace != "bronze_dictionary_e2e":
                raise BronzeError("qualification removal requires both test twin namespaces")
            names = qualification_tables
            if not names or len(set(names)) != len(names) or any(name not in {table["table"] for table in config["tables"]} for name in names):
                raise BronzeError("qualification removal requires unique loaded table-map names")
    except BronzeError as error:
        sys.stderr.write(f"bronze: {error}\n")
        return 1
    spark = spark_session("bronze", memory=job_memory())
    try:
        outcome = drop_removed(spark, names, config["namespace"], dictionary_namespace=dictionary_namespace)
    finally:
        spark.stop()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report = {"run_at_utc": stamp, "mode": "drop_removed", "removed": outcome, "passed": True}
    REPORT_ROOT.mkdir(parents=True, exist_ok=True)
    (REPORT_ROOT / f"report_{stamp}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")
    return 0


def check_unsourced(
    storage: Storage,
    bucket: str,
    config: dict[str, Any],
    names: list[str],
    unsourced: list[str],
    previous: list[dict[str, Any]],
    retired: RetiredObjects | None = None,
) -> None:
    """Refuse a table the run leaves out unless it is a table of the map, not requested, never published and has no source object in the pinned inventory.

    The stage leaves a table out when no object matches it. The loader reads the same manifests for the left-out tables again, so a request that drops a table
    whose manifests it holds fails here instead of publishing a generation without that table. A table that has stored objects whose observations are rejected,
    retired or superseded has no loadable object but its observations belong in the generation, so it is never left out. Discovery runs as in the stage: it gets
    no published history, and a table without an object is the expected answer.
    """
    declared = {table["table"] for table in config["tables"]}
    if len(set(unsourced)) != len(unsourced):
        raise BronzeError("a table is left out of the load twice")
    for name in unsourced:
        if name not in declared:
            raise BronzeError(f"{name}: not a table of the table map, so it cannot be left out of the load")
        if name in names:
            raise BronzeError(f"{name}: also requested, so it cannot be left out of the load")
        if any(row["kind"] == "observation" and row["table_name"] == name for row in previous):
            raise BronzeError(f"{name}: has published observations, so it cannot be left out of the load")
    if not unsourced:
        return
    found, excluded = discover(storage, bucket, config, unsourced, retired, staging=True)
    if found:
        raise BronzeError(
            f"{found[0]['table']}: a source object exists for this table ({len(found)} found), so it cannot be left out of the load: "
            "it appeared after the stage listed the sources, or the request dropped it. Stage a new run"
        )
    history = sorted({entry["copy"]["table"] for entry in excluded if "copy" in entry and entry["copy"]["table"] in unsourced})
    if history:
        raise BronzeError(
            f"{history[0]}: stored objects of this table have rejected, retired or superseded observations but no loadable object "
            f"({len(history)} such tables), so it cannot be left out of the load: those observations belong in the metadata generation"
        )


def selected_names(config: dict[str, Any], args: Any) -> list[str]:
    """The tables a run loads: every table of a bootstrap, the tables of a group or the named tables.

    A bootstrap or repair run that names the tables left out for lack of a source object (``--unsourced-tables``) requests every other table, because a
    table cannot be both loaded and left out. A group or a table list is taken as given, so naming a left-out table in it is refused later.
    """
    left_out = set(args.unsourced_tables.split(",")) if args.unsourced_tables else set()
    return (
        [table["table"] for table in config["tables"] if table["table"] not in left_out]
        if args.bootstrap_all
        else [table["table"] for table in config["tables"] if table.get("group") == args.group]
        if args.group
        else args.tables.split(",")
    )


@dataclass(frozen=True)
class Decision:
    """What a load of ``names`` does before its first write: the metadata it builds, the published load generation of each table, whether it is an unchanged
    retry, the counts that retry reads, the tables whose copies it writes and the tables it would publish without a load generation."""

    metadata: list[dict[str, Any]]
    loads: dict[str, str | None]
    unchanged: bool
    counts: dict[str, dict[str, tuple[int, int]]] | None
    written: set[str]
    unnamed: list[str]


def decide(
    spark: Any,
    config: dict[str, Any],
    previous: list[dict[str, Any]],
    names: list[str],
    inputs: list[dict[str, Any]],
    unselected: list[dict[str, Any]],
    unsourced: list[str],
    leaving: Iterable[str],
    everything: list[str],
    rewrite: bool,
    seconds: StageSeconds,
) -> Decision:
    """The one decision of a load before it writes: which tables' copies it writes and which tables it would publish without a load generation, which it
    refuses (``rewrite`` is a load that never counts as an unchanged retry: a bootstrap, a repair or a copies-only run). ``seconds`` receives the time of
    the counts."""
    from scripts.lakehouse import bronze_metadata

    metadata = bronze_metadata.build(names, inputs, unselected, previous, everything, unsourced, leaving)
    bronze_metadata.validate_successor(previous, metadata, leaving)
    loads = bronze_metadata.table_loads(previous)
    # A retry whose complete metadata generation equals the published one changes nothing: a plain load writes no table and loads no data.
    unchanged = bool(previous) and previous[0]["generation"] == metadata[0]["generation"] and not rewrite
    # The tables are counted once, for the copies table and the verification: silver reads the counts and does not scan the tables again. An unchanged
    # retry loads and prunes nothing, so its counts are those after the load and decide here which copies it writes.
    counts = None
    if unchanged:
        with seconds.timed("table_counts"):
            counts = object_counts(spark, config["namespace"], {item["table"] for item in inputs})
    # A copies table without counts (written before they existed) is written again, also for an unchanged generation, and so are the copies of the
    # selected tables when one names another load generation than the published one of its table (an attempt that stopped or failed wrote it).
    written = written_tables(spark, config["namespace"], names, inputs, unselected, loads, counts)
    # A load publishes the load generation of each table whose copies it writes and keeps the published one of every other table, so a table that names
    # none (metadata published before load generations) would publish none, which silver refuses: the load is refused before it writes anything.
    unnamed = bronze_metadata.unnamed_tables({row["table_name"] for row in metadata}, written, loads)
    return Decision(metadata, loads, unchanged, counts, written, unnamed)


def unnamed_refusal(unnamed: list[str], names: list[str]) -> str:
    """The refusal of a load that would publish the tables ``unnamed`` without a load generation: each table with why this load does not stamp it, and the
    section of this module's documentation that describes the recovery. A selected table in the metadata has an observation, so it belongs to
    ``copy_tables``. Only a settled retry can leave it unwritten. No stored row can satisfy ``copies_settled`` for a missing load generation, so the
    selected table must have no stored copy. Use that decision without rereading the catalog."""

    def why(table: str) -> str:
        if table not in names:
            return "not selected by this load"
        return "it has no stored copy, so this load writes none"

    reasons = "; ".join(f"{table}: {why(table)}" for table in unnamed)
    return (
        f"the metadata of {', '.join(unnamed)} names no load generation and this load does not write their copies ({reasons}). "
        f"Recovery: see {RECOVERY_SECTION} in the documentation of scripts/lakehouse/bronze.py"
    )


def metadata_tables(config: dict[str, Any], names: list[str], namespace: str) -> list[str]:
    """The tables whose metadata must be complete. Production needs the whole committed map. The qualification namespace needs only the selected tables."""
    if namespace == "bronze_e2e":
        return list(names)
    if namespace == config["namespace"]:
        return [table["table"] for table in config["tables"]]
    raise BronzeError(f"{namespace}: scoped metadata is for the bronze_e2e qualification namespace only")


def main(argv: list[str] | None = None) -> int:
    """Load the chosen group or tables into the Polaris catalog and write a counts-only report."""
    from scripts.lakehouse.session import job_memory, spark_session

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--group", action=Once)
    choice.add_argument("--tables", action=Once, help="comma-separated table names")
    choice.add_argument("--bootstrap-all", action="store_true", help="publish full-map metadata without pruning. Load data only with --repair-tables")
    choice.add_argument("--drop-removed", action="store_true", help="drop the tables in config/lakehouse/removed_tables.json")
    # Moving to one copy per file: tables whose kept copy is already loaded only need their copies listed and the other
    # copies pruned; verification still compares every table with its inputs, so a missing copy fails the run [211].
    parser.add_argument("--copies-only", action="store_true", help="list copies, prune and verify without loading objects")
    parser.add_argument("--diagnose", action="store_true", help="report bootstrap metadata conflicts without writing to the catalog or S3")
    parser.add_argument("--repair-tables", action=Once, help="with --bootstrap-all, load these comma-separated tables before full-map verification")
    parser.add_argument("--namespace", action=Once, type=namespace_name)
    parser.add_argument("--run-id", type=bronze_run_id, help="the bronze run ID that the Glue mirror registrations name (a loader started by hand names none)")
    parser.add_argument("--dictionary-namespace", type=namespace_name, default=DICTIONARY_NAMESPACE)
    parser.add_argument("--bucket", help="source bucket supplied by the AWS run binding")
    parser.add_argument("--task-role", action="store_true", help="use the AWS task identity without a local profile")
    parser.add_argument("--qualification-tables", action=Once, help="comma-separated loaded tables for removal on the two test twins only")
    parser.add_argument("--inventory", type=Path, help="read only the manifest and object versions of this pinned source inventory")
    parser.add_argument("--selected-metadata", action="store_true", help="bronze_e2e only: publish metadata for the selected tables instead of the full map")
    parser.add_argument(
        "--unsourced-tables",
        action=Once,
        help="comma-separated declared tables that have no source object yet and stay out of the load; a bootstrap or repair run requests the others",
    )
    args = parser.parse_args(argv)
    if args.selected_metadata and args.namespace != "bronze_e2e":
        parser.error("--selected-metadata is valid only with --namespace bronze_e2e")
    if args.unsourced_tables is not None and args.selected_metadata:
        parser.error("--unsourced-tables excludes --selected-metadata")
    if args.diagnose and (not args.bootstrap_all or args.copies_only):
        parser.error("--diagnose requires --bootstrap-all and excludes --copies-only")
    if args.repair_tables is not None and (not args.bootstrap_all or args.copies_only or args.diagnose):
        parser.error("--repair-tables requires --bootstrap-all and excludes --copies-only and --diagnose")
    config = load_table_map()
    if args.namespace is not None:
        config["namespace"] = args.namespace
    try:
        person_fields.check_tables([table["table"] for table in config["tables"]])
        leaving = load_leaving(LEAVING, config, load_removed(REMOVED, config))
    except (BronzeError, person_fields.PersonFieldError) as error:
        sys.stderr.write(f"bronze: {error}\n")
        return 1
    repair_names = args.repair_tables.split(",") if args.repair_tables is not None else []
    if args.repair_tables is not None and (
        len(repair_names) != len(set(repair_names)) or any(name not in {table["table"] for table in config["tables"]} for name in repair_names)
    ):
        parser.error("--repair-tables must name distinct tables from the committed table map")
    if args.drop_removed:
        return drop_removed_job(
            config,
            dictionary_namespace=args.dictionary_namespace,
            qualification_tables=None if args.qualification_tables is None else args.qualification_tables.split(","),
        )
    if args.qualification_tables is not None:
        parser.error("qualification table selection is valid only with --drop-removed")
    if args.task_role and not args.bucket:
        parser.error("task-role loads require the source bucket from the run binding")
    names = selected_names(config, args)
    if not names or any(name not in {table["table"] for table in config["tables"]} for name in names):
        sys.stderr.write("bronze: unknown group or table\n")
        return 1
    bucket = args.bucket if args.bucket is not None else str(json.loads(DEPLOYMENT.read_text())["data_bucket_name"])
    storage: Storage = S3Storage(task_role=args.task_role)
    from scripts.lakehouse import bronze_metadata, bronze_mirror, bronze_pin, dictionary, file_periods

    inventory = bronze_pin.read_inventory(args.inventory.read_bytes()) if args.inventory else None
    history = storage
    try:
        if inventory is None:
            config = decide_without_history(storage, bucket, config, names if args.selected_metadata else None)
        else:
            config = recorded_without_history(config, inventory)
    except BronzeError as error:
        sys.stderr.write(f"bronze: {error}\n")
        return 1
    if inventory is not None:
        storage = bronze_pin.PinnedStorage(storage, inventory)
    everything = metadata_tables(config, names, config["namespace"]) if args.selected_metadata else [table["table"] for table in config["tables"]]
    unsourced = args.unsourced_tables.split(",") if args.unsourced_tables else []

    spark = spark_session("bronze", memory=job_memory())
    dictionaries: dict[str, int] = {}
    dictionary_lineage: dict[str, Any] = {}
    pruned: dict[str, int] = {}
    seconds = StageSeconds()
    copies = 0
    counted_elsewhere = 0
    metadata_index: dict[str, str] = {}
    mirror: dict[str, Any] = {"status": "skipped", "reason": "the load did not pass its checks, so nothing is committed to mirror", "tables": {}}
    try:
        previous = bronze_metadata.read(spark, config["namespace"])
        # Every attempt has a load generation of its own. It stamps it on the copies it writes or counts, and publishes it on the metadata of the tables it
        # wrote and verified; every other table's metadata keeps the load generation of the last load that wrote and verified it.
        attempt = uuid.uuid4().hex
        canonical_keys = {(row["table_name"], row["sha256"]): row["_object_key"] for row in previous if row["kind"] == "object"}
        canonical_observations = {(row["table_name"], row["sha256"]): row["observation_id"] for row in previous if row["kind"] == "object"}
        published_observations = {row["observation_id"] for row in previous if row["kind"] == "observation"}
        retired_before = {row["observation_id"]: row["retirement_record_json"] for row in previous if row["kind"] == "observation" and row["retired"]}
        refuse_other_root(config, names, previous)
        inputs, unselected = discover(
            storage,
            bucket,
            config,
            names,
            load_retired(),
            canonical_keys,
            canonical_observations,
            published_observations,
            retired_before=retired_before,
            previous_observations=[row for row in previous if row["kind"] == "observation"],
        )
        if inventory is not None:
            bronze_pin.verify_replay(inventory, inputs)
        check_unsourced(storage, bucket, config, names, unsourced, previous, load_retired())
        # The inventory pins the manifests, and each manifest names its receipt by version and SHA-256, so the receipts are read from the bucket itself.
        periods = file_periods.of_inputs(history, bucket, inputs, unselected)
        period_digests = file_periods.digests(periods)
        if args.diagnose:
            diagnostic = bronze_metadata.diagnose(names, inputs, unselected, previous, everything, unsourced, leaving) | {"file_periods": period_digests}
            path = REPORT_ROOT / "diagnostic.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(diagnostic, indent=2, sort_keys=True) + "\n")
            sys.stdout.write(json.dumps({"report": str(path), **{key: diagnostic[key] for key in ("passed", "failing_checksum_count", "file_periods")}}) + "\n")
            return 0 if diagnostic["passed"] else 1
        load_inputs = [item for item in inputs if item["table"] in repair_names] if repair_names else inputs
        rewrite = bool(args.copies_only or args.bootstrap_all or repair_names)
        decision = decide(spark, config, previous, names, inputs, unselected, unsourced, leaving, everything, rewrite, seconds)
        metadata, loads, unchanged, counts, written = decision.metadata, decision.loads, decision.unchanged, decision.counts, decision.written
        if decision.unnamed:
            raise BronzeError(unnamed_refusal(decision.unnamed, names))
        summary = (
            {}
            if unchanged or args.copies_only or (args.bootstrap_all and not repair_names)
            else load_objects(spark, load_inputs, storage, config["namespace"], SCRATCH, None, seconds)
        )
        pruned = {} if unchanged or args.bootstrap_all else prune(spark, config, names, inputs, config["namespace"], seconds)
        if counts is None:
            with seconds.timed("table_counts"):
                counts = object_counts(spark, config["namespace"], {item["table"] for item in inputs})
        require_loaded_rows(summary, load_inputs, counts)
        unread = {name: counts[name] for name in written if name in counts and name not in summary}
        require_recorded_rows(changed_counts(spark, config["namespace"], unread), repair_names, unsourced)
        if written:
            with seconds.timed("commit_stored_copies"):
                copies = write_copies(spark, config["namespace"], names, inputs, unselected, counts, generation=attempt, seconds=seconds)
        # The tables this load did not select are counted too, so no loaded copy of the map is left without its counts (silver refuses to read one). Their
        # rows carry this attempt's load generation, which their metadata does not name: their counts changed without a load that verified them.
        mapped = [table["table"] for table in config["tables"]]
        counted_elsewhere = backfill_counts(spark, config["namespace"], mapped, counts, attempt, seconds)
        with seconds.timed("checks"):
            checks = verify(spark, config, inputs, config["namespace"], counts)
        snapshots = table_snapshots(spark, config["namespace"], names) if all(check["passed"] for check in checks.values()) else {}
        # Dictionaries follow every passing load, so they never describe an older bronze table [91].
        if all(check["passed"] for check in checks.values()):
            dictionary_names = sorted(set(repair_names) & checks.keys()) if args.bootstrap_all else sorted(checks)
            rebuild_began = dictionary.now()
            with seconds.timed("dictionaries"):
                if dictionary_names and not unchanged:
                    dictionaries = dictionary.build(spark, config, dictionary_names, config["namespace"], dictionary_namespace=args.dictionary_namespace)
                dictionary_lineage = dictionary.rebuilt(spark, args.dictionary_namespace, sorted(dictionaries), snapshots, rebuild_began)
            with seconds.timed("commit_file_periods"):
                file_periods.write(spark, config["namespace"], names, periods)
            # The tables this attempt wrote the copies of, all verified above, name its load generation; every other table keeps the published one.
            # A retry that wrote nothing publishes what is published, which publish leaves as it is.
            metadata = [{**row, "load_generation": attempt if row["table_name"] in written else loads.get(row["table_name"])} for row in metadata]
            with seconds.timed("commit_metadata"):
                generation = bronze_metadata.publish(spark, config["namespace"], metadata, leaving, partial(seconds.timed, "schema"))
            index_path = REPORT_ROOT / "object_index" / f"{generation}.json"
            index_sha256 = bronze_metadata.write_bootstrap(metadata, index_path)
            metadata_index = {"generation": generation, "path": str(index_path), "sha256": index_sha256}
            # The load and its metadata generation are committed. The mirror reports its own failure and never undoes them.
            mirror = bronze_mirror.mirror_after_load(
                spark,
                config["namespace"],
                names,
                snapshots,
                args.run_id,
                unsourced=unsourced,
                history=history,
                bucket=bucket,
                table_map=config,
                dictionary_namespace=args.dictionary_namespace,
            )
    except (BronzeError, bronze_metadata.MetadataError, file_periods.PeriodError) as error:
        sys.stderr.write(f"bronze: {error}\n")
        return 1
    finally:
        spark.stop()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    unloaded: dict[str, int] = {}
    for entry in unselected:
        kind = " identical copy" if entry.get("identical_copy") else f" retired {entry['role']}" if entry.get("retired") else ""
        if entry.get("unrecorded_manifest"):
            label = f"{entry['collection']} unrecorded manifest {entry['manifest_key']}"
        else:
            label = f"{entry['collection']} {entry['dataset_id']} .{entry['file_name'].rsplit('.', 1)[-1].lower()}{kind}"
        unloaded[label] = unloaded.get(label, 0) + 1
    passed = all(check["passed"] for check in checks.values())
    for check in checks.values():
        if check.get("consumer_columns_refusal"):
            sys.stderr.write(f"bronze: {check['consumer_columns_refusal']}\n")
    report = {
        "run_at_utc": stamp,
        "mode": "bootstrap_all" if args.bootstrap_all else "copies_only" if args.copies_only else "load",
        "tables": names,
        "repair_tables": repair_names,
        "inputs": len(inputs),
        "loaded": summary,
        "stage_seconds": {stage: round(spent, 3) for stage, spent in seconds.items()},
        "checks": checks,
        "pruned": {name: count for name, count in pruned.items() if count},
        "stored_copies": copies,
        "counts_backfilled": counted_elsewhere,
        "file_periods": period_digests,
        "metadata_index": metadata_index,
        "snapshots": snapshots,
        "dictionaries": dictionaries,
        **({"dictionary_lineage": dictionary_lineage} if dictionary_lineage else {}),
        "mirror": mirror,
        "unselected": unloaded,
        "unsourced_tables": sorted(unsourced),
        **({WITHOUT_HISTORY: config[WITHOUT_HISTORY]} if WITHOUT_HISTORY in config else {}),
        "passed": passed,
    }
    if freshness := freshness_report(inputs):
        report["freshness"] = freshness
    REPORT_ROOT.mkdir(parents=True, exist_ok=True)
    (REPORT_ROOT / f"report_{stamp}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    sys.stdout.write(json.dumps(report, sort_keys=True) + "\n")
    return 0 if passed else 1


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__``, and ``bronze_pin``, ``unit_records`` and ``dictionary`` import the module by its package name: a second
    # copy with a ``BronzeError`` of its own, so ``main`` would not catch what they raise. Run the package copy, so that every module shares one set of classes.
    from scripts.lakehouse.bronze import main as packaged_main

    raise SystemExit(packaged_main())
