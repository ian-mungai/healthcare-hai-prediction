"""End-to-end test of the manifest-driven bronze loader with real Spark and Iceberg against a synthetic S3.

Run from the repository root; the catalog script starts it inside the Spark container without the Polaris service:

    .venv/bin/python -m scripts.lakehouse.catalog job bronze_e2e

Every scenario uses synthetic manifests and files held by an in-memory stand-in for versioned S3 and a throwaway
local Iceberg catalog under the container's scratch folder, so it never touches S3 or the real catalog. Failure modes
are in plans/bronze_hai_20261002/ (1 to 35), bronze_manifest_20261002/ (36 to 53),
bronze_ipps_occmix_20261002/ (68 to 82), bronze_dictionary_20261002/ (83 to 96), publisher_dictionaries_20261002/
(97 to 112), bronze_county_20261002/ (113 to 131), bronze_remaining_20261003/ (132 to 149) and
bronze_gaps_20261003/ (150 to 159) and bronze_utf16_20261003/ (194 to 198); numbers in brackets.
The report under data/e2e/bronze/ holds outcomes only.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import threading
import time
import zipfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager, redirect_stderr
from datetime import UTC, date, datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

from scripts.acquisition import cms_owners_contract, completion_record
from scripts.acquisition.raw_root import READ_RAW_VARIABLE
from scripts.lakehouse import bronze, bronze_metadata, care_compare_tables, dictionary, file_periods, file_readers, person_fields, source_objects_cases
from scripts.lakehouse.session import spark_session

REPORT_ROOT = Path("data/e2e/bronze")
BUCKET = "synthetic-bucket"
# Edge cases Spark's CSV reader must keep exactly as Python's csv module reads them [43].
EDGE_ROWS = [
    ["010001", "Hospital, Inc.", 'Say "hi"', "", "Not Available"],
    ["45005A", "Line one\r\nline two", "  padded  ", "--", "N/A"],
    ["000123", "***", "", " ", "0.000"],
]
EDGE_HEADER = ["Facility ID", "Facility Name", "Note", "Score", "Footnote"]


class FakeStorage:
    """Versioned objects in memory, standing in for S3: list current keys, get or download one exact version."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.downloads: list[Path] = []

    def put(self, key: str, data: bytes) -> str:
        version = f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}"
        self.objects[(key, version)] = data
        return version

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        if bucket != BUCKET:
            raise KeyError(bucket)
        return sorted((key, version) for key, version in self.objects if key.startswith(prefix))

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return self.list_keys(bucket, prefix)

    def list_history(self, bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
        return [(key, version, False) for key, version in self.list_keys(bucket, prefix)]

    def get(self, bucket: str, key: str, version_id: str) -> bytes:
        return self.objects[(key, version_id)]

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
        path.write_bytes(self.objects[(key, version_id)])
        self.downloads.append(path)


def csv_bytes(header: list[str], rows: list[list[str]]) -> bytes:
    """Write CRLF CSV the way the publishers do: quoted only where needed."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().encode()


def store(
    storage: FakeStorage,
    collection: str,
    dataset: str,
    snapshot: str,
    members: list[tuple[list[str] | None, str, bytes]],
    release: str = "2026-01-01",
    role: str = "data",
) -> str:
    """Store data objects and their manifest under the collection, as the acquisition storage step does."""
    objects = []
    for chain, name, data in members:
        digest = hashlib.sha256(data).hexdigest()
        key = f"{collection}/datasets/{dataset}/release_date=2026-01-01/{digest}/{name}"
        version = storage.put(key, data)
        entry: dict[str, Any] = {
            "role": role,
            "dataset_id": dataset,
            "object": {"bucket": BUCKET, "key": key, "version_id": version, "sha256": digest, "byte_count": len(data)},
        }
        if chain is not None:
            entry.update({"member_chain": chain, "member_sha256": digest})
        objects.append(entry)
    objects.append({"role": "capture_receipt", "dataset_id": dataset, "object": {"bucket": BUCKET, "key": f"{collection}/manifests/x/receipt.json"}})
    manifest = {"snapshot_id": snapshot, "source_id": dataset.upper(), "dataset_id": dataset, "release_id": release, "objects": objects}
    base = f"{collection}/manifests/release_date={release}/{snapshot}/{dataset}"
    storage.put(f"{base}/receipt.json", b'{"not": "a manifest"}')
    storage.put(f"{base}/manifest.json", json.dumps(manifest).encode())
    return base


def pdf_text(value: str) -> str:
    """Escape a string for a PDF literal; the en dash is WinAnsi byte 0x96."""
    escaped = value.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    return escaped.replace("\u2013", "\\226")


def pdf_document(pages: list[dict[str, Any]]) -> bytes:
    """Write a minimal PDF: each page may hold one ruled table (rows of cells) and loose text lines, in Helvetica."""
    objects = ["<< /Type /Catalog /Pages 2 0 R >>", "", "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>"]
    kids = []
    for page in pages:
        commands = []
        rows = page.get("table", [])
        if rows:
            # Wide enough for each column's longest text, so no character falls outside its cell.
            widths = [max(60, 5 * max(len(row[column]) for row in rows) + 10) for column in range(len(rows[0]))]
            top, height, left = 740, 22, 40
            edges = [left + sum(widths[:index]) for index in range(len(widths) + 1)]
            for index in range(len(rows) + 1):
                commands.append(f"{left} {top - index * height} m {edges[-1]} {top - index * height} l S")
            for edge in edges:
                commands.append(f"{edge} {top} m {edge} {top - len(rows) * height} l S")
            for number, row in enumerate(rows):
                for column, cell in enumerate(row):
                    if cell:
                        commands.append(f"BT /F1 8 Tf {edges[column] + 3} {top - number * height - 14} Td ({pdf_text(cell)}) Tj ET")
        for number, line in enumerate(page.get("lines", [])):
            commands.append(f"BT /F1 9 Tf 40 {200 - number * 14} Td ({pdf_text(line)}) Tj ET")
        stream = "\n".join(commands).encode("latin-1")
        objects.append(f"<< /Length {len(stream)} >>\nstream\n" + stream.decode("latin-1") + "\nendstream")
        objects.append(f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents {len(objects)} 0 R >>")
        kids.append(f"{len(objects)} 0 R")
    objects[1] = f"<< /Type /Pages /Kids [{' '.join(kids)}] /Count {len(kids)} >>"
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += f"{number} 0 obj\n{body}\nendobj\n".encode("latin-1")
    xref = len(out)
    out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    out += "".join(f"{offset:010d} 00000 n \n" for offset in offsets).encode()
    out += f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode()
    return bytes(out)


def table_map(path: Path, tables: list[dict[str, Any]]) -> Path:
    """Write a synthetic table map."""
    path.write_text(json.dumps({"version": 1, "namespace": "bronze", "tables": tables}))
    return path


def expect_error(action: Callable[[], object], fragment: str) -> bool:
    """Return True only when the action raises BronzeError mentioning the fragment."""
    try:
        action()
    except bronze.BronzeError as error:
        return fragment in str(error)
    return False


def refusal(action: Callable[[], object]) -> str:
    """The message of the BronzeError the action raises, or an empty text when it raises none."""
    try:
        action()
    except bronze.BronzeError as error:
        return str(error)
    return ""


# Workbook written with openpyxl; expected rows after dropping trailing empty cells [72] [73].
EXPECTED_SHEET_ROWS = [
    ("Data", 1, 1, ["PROV", "CMI", "FLAG", "DATE"], ["s", "s", "s", "s"]),
    ("Data", 1, 2, ["010001", "1.2345", "TRUE", "2026-01-02T00:00:00"], ["s", "n", "b", "d"]),
    ("Data", 1, 3, [None, "0.1"], [None, "n"]),
    ("Data", 1, 4, [], []),
    ("Data", 1, 5, ["42"], ["n"]),
    ("Notes", 2, 1, ["note, with comma", "#N/A"], ["s", "e"]),
]


def write_workbook(path: Path) -> None:
    """Write a two-sheet workbook with text, numbers, a boolean, a date, an error, gaps and an empty row."""
    from openpyxl import Workbook

    book = Workbook()
    data = book.active
    data.title = "Data"
    data.append(["PROV", "CMI", "FLAG", "DATE"])
    data.append(["010001", 1.2345, True, date(2026, 1, 2)])  # Excel has no date-only type: it reads back as midnight
    data["B3"] = 0.1
    data["A5"] = 42
    notes = book.create_sheet("Notes")
    notes["A1"] = "note, with comma"
    notes["B1"] = "#N/A"
    book.save(path)


def trim(values: list[str | None] | None) -> list[str | None]:
    """Drop trailing empty cells, which readers pad differently."""
    values = list(values or [])
    while values and values[-1] is None:
        values.pop()
    return values


def trim_to(types: list[str | None] | None, values: list[str | None] | None) -> list[str | None]:
    """Cut a row's cell types to the length of its trimmed values."""
    return list(types or [])[: len(trim(values))]


def scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """Run every scenario and return its outcome."""
    results: dict[str, bool] = {}
    storage = FakeStorage()
    scratch = root / "scratch"
    scratch.mkdir()
    hai = "(?:^|/)(?:Healthcare[ _]Associated[ _]Infections ?- ?Hospital|(?:[a-z0-9_]*_)?77hc[-_]ibv8)\\.csv$"
    layout_2019 = csv_bytes(["Provider ID", "Score"], [["010001", "Not Available"]])
    # A different file in the 2019 layout: identical bytes would load once [204].
    layout_2019_other = csv_bytes(["Provider ID", "Score"], [["010002", "Not Available"]])
    layout_2024 = csv_bytes(["Facility ID", "City/Town", "Score"], [["010001", "X", "--"], ["020002", "Y", "0.5"]])
    store(storage, "cms/hospitals", "legacy_hai", "snap_a", [(["h.zip", "Healthcare Associated Infections - Hospital.csv"], "h.csv", layout_2019)])
    store(
        storage,
        "cms/hospitals",
        "hai_ids",
        "snap_b",
        [(["77hc-ibv8.csv"], "77hc-ibv8.csv", layout_2024), (["pdc_s3_hos_data_77hc_ibv8.csv"], "p.csv", layout_2019_other)],
    )
    store(storage, "cms/hospitals", "other", "snap_c", [(["PCH_HEALTHCARE_ASSOCIATED_INFECTIONS_HOSPITAL.csv"], "pch.csv", layout_2019)])
    store(storage, "cms/provider_of_services", "cms_pos", "snap_d", [(None, "Hospital_and_other.DATA.Q1.csv", csv_bytes(EDGE_HEADER, EDGE_ROWS))])
    store(storage, "cms/provider_of_services", "cms_pos", "snap_e", [(None, "Hospital_and_other.DATA.Q2.csv", csv_bytes(EDGE_HEADER, EDGE_ROWS[:1]))])
    store(storage, "cms/ipps", "cms_ipps", "snap_f", [(["impact.xlsx"], "impact.xlsx", b"PK\x03\x04 not really excel")])
    tables: list[dict[str, Any]] = [
        {
            "table": "hai_hospital",
            "group": "hai",
            "collection": "cms/hospitals",
            "member_pattern": hai,
            "format": "csv",
            "expected_distinct_files": 3,
            "expected_distinct_rows": 4,
        },
        {"table": "provider_of_services", "group": "structure", "collection": "cms/provider_of_services", "dataset_ids": ["cms_pos"], "format": "csv"},
    ]
    config = bronze.load_table_map(table_map(root / "map.json", tables))

    # [37] [38] [39] Only manifest.json files under the mapped collection are read; unselected data objects are reported.
    inputs, unselected = bronze.discover(storage, BUCKET, config, ["hai_hospital", "provider_of_services"])
    hospital = [item for item in inputs if item["table"] == "hai_hospital"]
    results["manifests_select_named_and_id_only_files_and_skip_pch"] = len(hospital) == 3 and len(inputs) == 5
    results["unselected_objects_reported"] = [entry["file_name"] for entry in unselected] == ["PCH_HEALTHCARE_ASSOCIATED_INFECTIONS_HOSPITAL.csv"]
    results["lineage_names_manifest_version"] = all(
        item["manifest_key"].endswith("/manifest.json") and item["manifest_version_id"].startswith("v-") for item in inputs
    )
    overlap: list[dict[str, Any]] = [
        *tables,
        {"table": "all_hospitals", "group": "hai", "collection": "cms/hospitals", "member_pattern": "\\.csv$", "format": "csv"},
    ]
    results["overlapping_tables_refused"] = expect_error(
        lambda: bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "overlap.json", overlap)), ["hai_hospital", "all_hospitals"]),
        "two tables",
    )
    wrong: list[dict[str, Any]] = [{"table": "ipps", "group": "structure", "collection": "cms/ipps", "dataset_ids": ["cms_ipps"], "format": "csv"}]
    results["format_mismatch_refused"] = expect_error(
        lambda: bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "wrong.json", wrong)), ["ipps"]), "format"
    )
    results["unknown_format_refused"] = expect_error(
        lambda: bronze.load_table_map(table_map(root / "bad.json", [{**tables[1], "format": "parquet"}])), "format"
    )

    # [42] [43] [45] Spark reads the file; values and row numbers equal Python's csv module exactly.
    summary = bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    edge = spark.table("bronze.provider_of_services").where("_snapshot_id = 'snap_d'").orderBy("_row_number").collect()
    loaded = [[row["facility_id"], row["facility_name"], row["note"], row["score"], row["footnote"]] for row in edge]
    results["spark_values_equal_python_csv"] = loaded == EDGE_ROWS and [row["_row_number"] for row in edge] == [1, 2, 3]
    results["row_counts_match_each_file"] = summary["provider_of_services"]["rows"] == 4 and summary["hai_hospital"]["rows"] == 4

    # [19] [20] Header layouts form one table; a column a file lacks stays null, never an empty string.
    hai_rows = spark.table("bronze.hai_hospital").collect()
    results["header_layouts_union_with_nulls"] = sum(row["provider_id"] is not None for row in hai_rows) == 2 and all(
        row["city_town"] is None for row in hai_rows if row["provider_id"]
    )

    # [46] Scratch copies are removed after each commit.
    results["scratch_files_removed"] = bool(storage.downloads) and not any(path.exists() for path in storage.downloads)

    # [21] [22] [23] A rerun replaces each object's rows in place.
    before = sorted(json.dumps(row.asDict(), sort_keys=True, default=str) for row in spark.table("bronze.provider_of_services").collect())
    bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    after = sorted(json.dumps(row.asDict(), sort_keys=True, default=str) for row in spark.table("bronze.provider_of_services").collect())
    results["rerun_replaces_rows_without_duplicates"] = before == after

    # [41] Verification compares distinct files and rows with the table map's expected counts.
    checks = bronze.verify(spark, config, inputs, "bronze")
    results["verification_matches_expected_counts"] = checks["hai_hospital"]["passed"] and checks["provider_of_services"]["passed"]
    strict = bronze.load_table_map(table_map(root / "strict.json", [{**tables[0], "expected_distinct_rows": 99}, tables[1]]))
    results["verification_reports_a_count_mismatch"] = not bronze.verify(spark, strict, inputs, "bronze")["hai_hospital"]["passed"]

    # A loaded table must have every column that silver reads by name: a declared table of another layout fails verification by table and column.
    consumers = root / "consumer_columns.json"
    loaded_columns = list(spark.table("bronze.hai_hospital").columns)

    def declare(entry: dict[str, Any]) -> None:
        consumers.write_text(json.dumps({"version": 2, "tables": {"hai_hospital": entry}}))

    declare({"columns": {name: ["stg_hai_hospital"] for name in loaded_columns}})
    with patch.object(bronze, "CONSUMER_COLUMNS", consumers):
        passed = bronze.verify(spark, config, inputs, "bronze")["hai_hospital"]
    results["verification_passes_a_table_with_every_consumer_column"] = passed["passed"] and passed["consumer_columns"] == "ok"
    declare({"columns": {**{name: ["stg_hai_hospital"] for name in loaded_columns}, "column_nobody_loaded": ["int_one", "int_two"]}})
    with patch.object(bronze, "CONSUMER_COLUMNS", consumers):
        refused = bronze.verify(spark, config, inputs, "bronze")["hai_hospital"]
        skipped = bronze.verify(spark, config, [item for item in inputs if item["table"] != "hai_hospital"], "bronze")
    results["verification_refuses_a_table_missing_a_consumer_column_by_name"] = (
        not refused["passed"]
        and refused["missing_consumer_columns"] == ["column_nobody_loaded"]
        and "hai_hospital" in refused["consumer_columns_refusal"]
        and "column_nobody_loaded (read by int_one, int_two)" in refused["consumer_columns_refusal"]
    )
    results["verification_skips_a_declared_table_with_no_input_in_the_run"] = "hai_hospital" not in skipped
    declare({"any": "a model reads every column"})
    with patch.object(bronze, "CONSUMER_COLUMNS", consumers):
        anything = bronze.verify(spark, config, inputs, "bronze")["hai_hospital"]
    results["verification_passes_a_table_declared_any_and_says_so"] = anything["passed"] and anything["consumer_columns"] == "any"

    # [9] [17] [18] [44] Checksums, ragged rows, invalid UTF-8 and byte-order marks fail before anything is written.
    snapshots = spark.table("bronze.provider_of_services.snapshots").count()
    target = next(item for item in inputs if item["table"] == "provider_of_services")
    results["checksum_mismatch_stops_before_write"] = (
        expect_error(lambda: bronze.load_objects(spark, [dict(target, sha256="0" * 64)], storage, "bronze", scratch), "SHA-256")
        and spark.table("bronze.provider_of_services.snapshots").count() == snapshots
    )
    for name, data, fragment in (
        ("ragged", b"A,B\r\n1,2,3\r\n", "fields"),
        ("utf8", b"A,B\r\n\xff,2\r\n", "UTF-8"),
        ("bom", b"\xef\xbb\xbfA,B\r\n1,2\r\n", "byte-order"),
    ):
        path = scratch / f"{name}.csv"
        path.write_bytes(data)
        results[f"validation_rejects_{name}"] = expect_error(partial(bronze.validate_csv, path), fragment)
    # [50] [51] Windows-1252 decodes only where the table allows it; undefined bytes and UTF-8-only tables still fail by name.
    cp1252 = csv_bytes(["Facility Name", "Note"], [["Saint Mary\u2019s", "A \u2013 B"]]).decode().encode("cp1252")
    store(storage, "cms/hospital_ownership", "cms_chow", "snap_g", [(None, "CHOW.csv", cp1252)])
    store(storage, "cms/hospital_ownership", "enroll", "snap_h", [(None, "ENROLL.csv", cp1252)])
    encoded: list[dict[str, Any]] = [
        {
            "table": "chow",
            "group": "structure",
            "collection": "cms/hospital_ownership",
            "dataset_ids": ["cms_chow"],
            "format": "csv",
            "encodings": ["utf-8", "cp1252"],
        },
        {"table": "enroll", "group": "structure", "collection": "cms/hospital_ownership", "dataset_ids": ["enroll"], "format": "csv"},
    ]
    encoded_inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "encoded.json", encoded)), ["chow", "enroll"])
    bronze.load_objects(spark, [item for item in encoded_inputs if item["table"] == "chow"], storage, "bronze", scratch)
    chow = spark.table("bronze.chow").collect()
    results["cp1252_decoded_where_allowed"] = [(row["facility_name"], row["note"], row["_source_encoding"]) for row in chow] == [
        ("Saint Mary\u2019s", "A \u2013 B", "cp1252")
    ]
    results["utf8_only_table_refuses_cp1252_by_name"] = expect_error(
        lambda: bronze.load_objects(spark, [item for item in encoded_inputs if item["table"] == "enroll"], storage, "bronze", scratch), "ENROLL.csv"
    )
    undefined = scratch / "undefined.csv"
    undefined.write_bytes(b"A,B\r\n\x81,2\r\n")
    results["undefined_byte_fails_in_every_encoding"] = expect_error(partial(bronze.validate_csv, undefined, None, ("utf-8", "cp1252")), "not valid")
    results["unknown_encoding_refused"] = expect_error(
        lambda: bronze.load_table_map(table_map(root / "enc_bad.json", [{**encoded[1], "encodings": ["latin-1"]}])), "encoding"
    )

    # [52] A storage error while loading an object names the table, snapshot and file.
    class RefusingStorage(FakeStorage):
        def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
            raise OSError("refused")

    refusing = RefusingStorage()
    refusing.objects = storage.objects
    chow_item = next(item for item in encoded_inputs if item["table"] == "chow")
    results["storage_error_names_the_file"] = expect_error(
        lambda: bronze.load_objects(spark, [chow_item], refusing, "bronze", scratch), "chow snap_g CHOW.csv: OSError"
    )
    # [68] [69] [70] [71] Text files load one row per line with its terminator and rebuild byte for byte.
    text_cp1252 = b"PROV  NAME\tX\r\n010001  Saint Mary\x92s \x96 East\r\n\r\nlone\rcarriage\n  padded  \x0c form feed\x1a"
    store(storage, "cms/file_formats", "text_a", "snap_t1", [(["IMPFIL94.TXT"], "IMPFIL94.TXT", text_cp1252)])
    store(storage, "cms/file_formats", "text_b", "snap_t2", [(["impact.csv"], "impact.csv", b"a,b\nc,d\n")])
    store(storage, "cms/file_formats", "text_c", "snap_t3", [(["bad.txt"], "bad.txt", b"A\x81B\n")])
    store(storage, "cms/file_formats", "text_d", "snap_t4", [(["empty.txt"], "empty.txt", b"")])
    workbook = scratch / "fixture.xlsx"
    write_workbook(workbook)
    store(storage, "cms/file_formats", "sheet_a", "snap_x1", [(["impact.xlsx"], "impact.xlsx", workbook.read_bytes())])
    formats: list[dict[str, Any]] = [
        {
            "table": "file_text_lines",
            "group": "files",
            "collection": "cms/file_formats",
            "member_pattern": "(?i)\\.(txt|csv)$",
            "format": "text_lines",
            "encodings": ["utf-8", "cp1252"],
        },
        {"table": "file_sheet_rows", "group": "files", "collection": "cms/file_formats", "member_pattern": "(?i)\\.xlsx?$", "format": "sheet_rows"},
    ]
    file_inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "formats.json", formats)), ["file_text_lines", "file_sheet_rows"])
    good = [item for item in file_inputs if item["snapshot_id"] in {"snap_t1", "snap_t2", "snap_x1"}]
    bronze.load_objects(spark, good, storage, "bronze", scratch)
    lines = spark.table("bronze.file_text_lines").where("_snapshot_id = 'snap_t1'").orderBy("_row_number").collect()
    rebuilt = b"".join((row["line_text"] + row["line_terminator"]).encode(row["_source_encoding"]) for row in lines)
    results["text_lines_rebuild_byte_for_byte"] = rebuilt == text_cp1252 and len(lines) == 6 and lines[0]["_source_encoding"] == "cp1252"
    results["text_lines_keep_padding_and_control_characters"] = lines[5]["line_text"] == "  padded  \x0c form feed\x1a" and lines[5]["line_terminator"] == ""
    trailing = spark.table("bronze.file_text_lines").where("_snapshot_id = 'snap_t2'").orderBy("_row_number").collect()
    results["final_terminator_adds_no_phantom_line"] = [(row["line_text"], row["line_terminator"]) for row in trailing] == [("a,b", "\n"), ("c,d", "\n")]
    by_snapshot = {item["snapshot_id"]: item for item in file_inputs}
    results["text_undefined_byte_refused_by_name"] = expect_error(
        lambda: bronze.load_objects(spark, [by_snapshot["snap_t3"]], storage, "bronze", scratch), "bad.txt: the file is not valid"
    )
    results["empty_text_file_refused"] = expect_error(lambda: bronze.load_objects(spark, [by_snapshot["snap_t4"]], storage, "bronze", scratch), "empty")
    # [72] [73] Excel rows keep sheet, row position, each cell's stored value as text and its type.
    sheet_rows = spark.table("bronze.file_sheet_rows").orderBy("_row_number").collect()
    seen = [(row["sheet_name"], row["sheet_index"], row["sheet_row"], trim(row["cells"]), trim_to(row["cell_types"], row["cells"])) for row in sheet_rows]
    results["excel_cells_keep_text_and_type"] = seen == EXPECTED_SHEET_ROWS
    results["colliding_headers_fail"] = expect_error(lambda: bronze.column_names(["Facility ID", "Facility_ID"]), "collide")
    # [81] Headers that begin with an underscore (SAS automatic variables) map to u_ and never reach a lineage name.
    results["underscore_headers_map_clear_of_lineage"] = bronze.column_names(["_row_number", "_NAME_", "Name"]) == ["u_row_number", "u_name", "name"]
    # [82] SAS names map by lowercasing only, so names that differ by a trailing underscore stay apart.
    results["sas_names_keep_trailing_underscores"] = bronze.sas_column_names(["E_A_1", "E_A_1_", "_NAME_"]) == ["e_a_1", "e_a_1_", "u_name_"]
    results["underscore_collisions_refused"] = expect_error(lambda: bronze.column_names(["_NAME_", "u name"]), "collide")
    mapping = {(row["original_header"], row["column_name"]) for row in spark.table("bronze.column_map").collect()}
    results["column_map_records_original_headers"] = ("City/Town", "city_town") in mapping and ("Facility ID", "facility_id") in mapping
    results.update(dictionary_scenarios(spark, root, storage, scratch, formats))
    results.update(publisher_dictionary_scenarios(spark, root, storage, scratch))
    results.update(county_scenarios(spark, root, storage, scratch))
    results.update(remaining_scenarios(spark, root, storage, scratch))
    results.update(person_field_scenarios(spark, root, storage, scratch))
    return results


# Two editions of an owners-style dictionary with spacer columns, a page break, a repeated header and an en dash [102]-[106].
OWNERS_HEADER = ["", "Term Name", "", "Variable Name", "", "Description", "Type"]
EDITION_OLD: list[dict[str, Any]] = [
    {
        "table": [
            OWNERS_HEADER,
            ["Enrollment ID", "", "", "ENROLLMENT ID", "", "Old text.", "CHAR"],
            ["Associate ID", "", "", "ASSOCIATE ID", "", "PAC ID.", "CHAR"],
        ]
    }
]
# The newer edition uses the CMS three-cell layout: each header label sits one cell right of its row values [112].
SHIFTED_HEADER = ["", "Term Name", "", "", "Variable Name", "", "", "Description", "", "", "Type", ""]
EDITION_NEW: list[dict[str, Any]] = [
    {
        "table": [
            ["Owners Data Dictionary", "", "", "", "", "", "", "", "", "", "", ""],
            SHIFTED_HEADER,
            ["Enrollment ID", "", "", "ENROLLMENT ID", "", "", "New text", "", "", "CHAR", "", ""],
        ]
    },
    {
        "table": [
            SHIFTED_HEADER,
            ["", "", "", "", "", "", "continued.", "", "", "", "", ""],
            ["Owner Non-Profit Flag", "", "", "NON PROFIT \u2013 OWNER", "", "", "Flag.", "", "", "CHAR", "", ""],
        ],
        "lines": ["Page 2 of 2"],
    },
]
# A Care Compare-style file table: types and column names, no per-column description [108].
CARE_COMPARE: list[dict[str, Any]] = [
    {
        "table": [
            ["Table", "HAI - Hospital"],
            ["File Name", "HEALTHCARE_ASSOCIATED_INFECTIONS-"],
            ["", "HOSPITAL.CSV"],
            ["Data Type", "Column Name - CSV"],
            ["Char(6)", "Facility ID"],
            ["Char(13)", "Score"],
            ["Table", "Other file"],
            ["File Name", "OTHER.CSV"],
            ["Data Type", "Column Name - CSV"],
            ["Num(8)", "Score"],
        ]
    },
    {"lines": ["Text-only layout page", "FIELD  START  LENGTH"]},
]


def publisher_dictionary_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """Dictionary PDFs load as published rows; descriptions come from the newest edition that defines a column [97] to [110]."""
    results: dict[str, bool] = {}
    owners = csv_bytes(["ENROLLMENT ID", "ASSOCIATE ID", "NON PROFIT - OWNER", "EXTRA COLUMN"], [["1", "2", "Y", "x"]])
    store(storage, "cms/owners", "cms_owners", "snap_o1", [(None, "owners.csv", owners)], release="2026-02-01")
    store(storage, "cms/owners", "cms_owners", "snap_d1", [(None, "Owners_Data_Dictionary.pdf", pdf_document(EDITION_OLD))], "2022-01-01", "dictionary")
    store(storage, "cms/owners", "cms_owners", "snap_d2", [(None, "Owners_Data_Dictionary.pdf", pdf_document(EDITION_NEW))], "2024-01-01", "methodology")
    store(
        storage,
        "cms/owners",
        "cms_owners",
        "snap_d3",
        [(None, "Owners_Data_Dictionary_no_extension", pdf_document([*EDITION_OLD, {"lines": ["copy"]}]))],
        "2022-01-01",
        "dictionary",
    )
    care = pdf_document(CARE_COMPARE)
    store(
        storage,
        "cms/hospitals",
        "cms_dictionaries",
        "snap_c1",
        [(["a.zip", "HOSPITAL_Data_Dictionary.pdf"], "HOSPITAL_Data_Dictionary.pdf", care)],
        "2025-01-01",
        "reference",
    )
    store(
        storage,
        "cms/hospitals",
        "cms_dictionaries",
        "snap_c2",
        [(["b.zip", "HOSPITAL_Data_Dictionary.pdf"], "HOSPITAL_Data_Dictionary.pdf", care)],
        "2025-04-01",
        "reference",
    )
    # [111] The same archive snapshot lists its dictionary in a second dataset's manifest under the same member path.
    store(
        storage,
        "cms/hospitals",
        "cms_other_dataset",
        "snap_c1",
        [(["a.zip", "HOSPITAL_Data_Dictionary.pdf"], "HOSPITAL_Data_Dictionary.pdf", care)],
        "2025-01-01",
        "dictionary",
    )
    roles = ["dictionary", "methodology", "reference"]
    tables: list[dict[str, Any]] = [
        {
            "table": "owners",
            "group": "pub",
            "collection": "cms/owners",
            "dataset_ids": ["cms_owners"],
            "format": "csv",
            "dictionary": {"table": "owners_dictionaries", "file_pattern": "(?i)owners_data_dictionary"},
        },
        {
            "table": "owners_dictionaries",
            "group": "pub",
            "collection": "cms/owners",
            "member_pattern": "(?i)data_dictionary",
            "format": "pdf_rows",
            "roles": roles,
        },
        {
            "table": "care_dictionaries",
            "group": "pub",
            "collection": "cms/hospitals",
            "member_pattern": "(?i)HOSPITAL_Data_Dictionary\\.pdf$",
            "format": "pdf_rows",
            "roles": roles,
        },
        {
            "table": "hai_hospital",
            "group": "hai",
            "collection": "cms/hospitals",
            "member_pattern": "(?:^|/)(?:Healthcare[ _]Associated[ _]Infections ?- ?Hospital|(?:[a-z0-9_]*_)?77hc[-_]ibv8)\\.csv$",
            "format": "csv",
            "dictionary": {
                "table": "care_dictionaries",
                "file_pattern": "(?i)HOSPITAL_Data_Dictionary",
                "section_pattern": "(?i)^HEALTHCARE_ASSOCIATED_INFECTIONS-HOSPITAL\\.CSV$",
            },
        },
    ]
    config = bronze.load_table_map(table_map(root / "publisher.json", tables))
    inputs, _ = bronze.discover(storage, BUCKET, config, ["owners", "owners_dictionaries", "care_dictionaries"])
    by_table: dict[str, list[dict[str, Any]]] = {}
    for item in inputs:
        by_table.setdefault(item["table"], []).append(item)
    # [101] Data tables never take dictionary objects; dictionary tables take only their roles.
    results["data_table_skips_dictionary_roles"] = [item["file_name"] for item in by_table["owners"]] == ["owners.csv"]
    # [99] [100] One copy per distinct file, chosen by content; a name without an extension is accepted.
    results["shared_member_across_manifests_loads_once"] = sum(item["snapshot_id"] == "snap_c1" for item in inputs) == 1
    results["identical_copies_load_once"] = len(by_table["care_dictionaries"]) == 1 and len(by_table["owners_dictionaries"]) == 3
    results["pdf_found_by_content_not_extension"] = "Owners_Data_Dictionary_no_extension" in {item["file_name"] for item in by_table["owners_dictionaries"]}
    summary = bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    rows = spark.table("bronze.owners_dictionaries").where("_snapshot_id = 'snap_d2'").orderBy("_row_number").collect()
    # [97] [110] Table rows and text lines are both kept, with the reader recorded.
    kinds = {row["row_kind"] for row in rows}
    texts = [row["cells"][0] for row in rows if row["row_kind"] == "text"]
    results["pdf_tables_and_text_kept"] = kinds == {"table", "text"} and "Page 2 of 2" in texts and summary["owners_dictionaries"]["rows"] > 0
    results["en_dash_read_as_published"] = any("NON PROFIT \u2013 OWNER" in (cell or "") for row in rows for cell in row["cells"])
    results["reader_recorded"] = {row["reader"] for row in rows} == {"pdfplumber 0.11.10"}
    # [98] Non-PDF and text-free files are refused by name.
    store(storage, "cms/bad", "bad", "snap_b1", [(None, "bad_Data_Dictionary.pdf", b"hello")], "2022-01-01", "dictionary")
    store(storage, "cms/bad", "bad", "snap_b2", [(None, "scan_Data_Dictionary.pdf", pdf_document([{}]))], "2022-01-01", "dictionary")
    bad_map = bronze.load_table_map(table_map(root / "bad.json", [{**tables[1], "table": "bad_dictionaries", "collection": "cms/bad"}]))
    bad_inputs, _ = bronze.discover(storage, BUCKET, bad_map, ["bad_dictionaries"])
    by_name = {item["file_name"]: item for item in bad_inputs}
    results["non_pdf_refused_by_name"] = expect_error(
        lambda: bronze.load_objects(spark, [by_name["bad_Data_Dictionary.pdf"]], storage, "bronze", scratch), "bad_Data_Dictionary.pdf: not a PDF"
    )
    results["text_free_pdf_refused"] = expect_error(
        lambda: bronze.load_objects(spark, [by_name["scan_Data_Dictionary.pdf"]], storage, "bronze", scratch), "no text"
    )
    # [102] to [108] Descriptions from the newest edition, continuation joined, exact matches only, types kept apart.
    dictionary.build(spark, config, ["owners", "hai_hospital"], "bronze")
    described = {row["column_name"]: row.asDict() for row in spark.table("bronze_dictionary.owners").collect()}
    enrollment = described["enrollment_id"]
    results["newest_edition_with_continuation"] = (enrollment["description"], enrollment["description_variants"]) == ("New text continued.", 2)
    results["description_names_file_and_edition"] = enrollment["description_source"] == "publisher dictionary Owners_Data_Dictionary.pdf (2024-01-01)"
    results["older_edition_fills_its_columns"] = described["associate_id"]["description"] == "PAC ID."
    results["dash_variants_match_exactly"] = described["non_profit_owner"]["description"] == "Flag."
    results["unmatched_column_has_no_description"] = described["extra_column"]["description"] is None
    results["publisher_type_kept"] = enrollment["publisher_type"] == "CHAR"
    care_rows = {row["column_name"]: row.asDict() for row in spark.table("bronze_dictionary.hai_hospital").collect()}
    results["type_only_dictionary_gives_type_not_description"] = (care_rows["facility_id"]["publisher_type"], care_rows["facility_id"]["description"]) == (
        "Char(6)",
        None,
    )
    # [108] Types come from the HAI file's own section, not another file's column of the same name.
    results["type_from_the_file_section"] = care_rows["score"]["publisher_type"] == "Char(13)"
    return results


BOM = b"\xef\xbb\xbf"
EXPORT_HEADER = ["GEO_ID", "NAME", "DP02_0001E"]
EXPORT_LABELS = ["Geography", "Geographic Area Name", "Estimate!!HOUSEHOLDS BY TYPE!!Total households"]
SAHIE = b"Filename:  sahie_2022.csv\nCreated:   12JUL24  02:44\n \nyear,version,statefips,countyfips,\n2022,1,01,001,\n"
GROUP_JSON = {"variables": {"DP02_0001E": {"label": "Estimate!!HOUSEHOLDS BY TYPE!!Total households", "concept": "SOCIAL", "predicateType": "int"}}}


def county_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """County-context layouts: byte-order marks, label rows, pipes, preambles, capture selectors and CSV and JSON dictionaries [113] to [127]."""
    results: dict[str, bool] = {}
    export = BOM + csv_bytes(EXPORT_HEADER, [EXPORT_LABELS, ["0500000US01001", "Autauga County, Alabama", "22308"]])
    no_labels = BOM + csv_bytes(EXPORT_HEADER, [["0500000US01003", "Baldwin County, Alabama", "87190"]])
    store(storage, "census/acs", "acs_dp02", "ACS_EXPORT__a", [(["x.zip", "ACSDP5Y2024.DP02-Data.csv"], "ACSDP5Y2024.DP02-Data.csv", export)])
    store(storage, "census/acs", "acs_dp03", "ACS_EXPORT__b", [(["y.zip", "ACSDP5Y2024.DP03-Data.csv"], "ACSDP5Y2024.DP03-Data.csv", no_labels)])
    summary = b"#GEO_ID|B16005_001E|B16005_001M\n0500000US01001|100|5\n"
    store(storage, "census/acs", "acs", "ACS_SUMMARY__c", [(None, "acsdt5y2018-b16005.dat", summary)])
    metadata = BOM + csv_bytes(["Column Name", "Label"], [["GEO_ID", "Geography"], ["B16005_001E", "Estimate!!Total:"]])
    store(storage, "census/acs", "acs_b16005", "ACS_EXPORT__d", [(["z.zip", "ACSDT5Y2018.B16005-Column-Metadata.csv"], "m.csv", metadata)], role="reference")
    profile = csv_bytes(["DP02_0001E", "state", "county"], [["22308", "01", "001"]])
    detailed = csv_bytes(["B16001_001E", "state", "county"], [["55000", "01", "001"]])
    store(storage, "census/acs", "acs", "Census_API__e", [(None, "observations.csv", profile)])
    store(storage, "census/acs", "acs", "Census_Detailed__f", [(None, "observations.csv", detailed)])
    store(storage, "census/acs", "acs", "Census_API__e", [(None, "group.json", json.dumps(GROUP_JSON).encode())], role="dictionary")
    store(storage, "census/sahie", "sahie", "SAHIE__g", [(None, "sahie_2022.csv", SAHIE)])
    store(storage, "census/sahie", "sahie", "SAHIE__h", [(None, "sahie_2023.csv", b"Filename: none\n2023,1,01,001,\n")])
    store(storage, "census/county_adjacency", "adj", "ADJ__i", [(None, "county_adjacency2024.txt", b"County Name|County GEOID\nAutauga County, AL|01001\n")])
    store(storage, "cdc/wonder_mortality", "wonder", "WONDER__j", [(None, "wonder_help_ucd.html", b"<html><body>Deaths</body></html>\n")], role="dictionary")
    places = csv_bytes(["MeasureID", "Measure full name"], [["ACCESS2", "Current lack of health insurance"]])
    store(storage, "cdc/places", "places", "PLACES__k", [(None, "rows.csv", places)], role="methodology")
    roles = ["dictionary", "methodology", "reference"]
    first = {"first_label": "Geography"}
    tables: list[dict[str, Any]] = [
        {
            "table": "acs_dp02",
            "group": "c",
            "collection": "census/acs",
            "dataset_ids": ["acs_dp02"],
            "format": "csv",
            "byte_order_mark": True,
            "label_row": first,
        },
        {
            "table": "acs_dp03",
            "group": "c",
            "collection": "census/acs",
            "dataset_ids": ["acs_dp03"],
            "format": "csv",
            "byte_order_mark": True,
            "label_row": first,
        },
        {
            "table": "acs_summary_b16005",
            "group": "c",
            "collection": "census/acs",
            "member_pattern": "^acsdt5y\\d{4}-b16005\\.dat$",
            "format": "csv",
            "delimiter": "|",
            "dictionary": {"table": "acs_documents_csv", "file_pattern": "-Column-Metadata\\.csv$"},
        },
        {
            "table": "acs_api_profile",
            "group": "c",
            "collection": "census/acs",
            "member_pattern": "^observations\\.csv$",
            "snapshot_pattern": "^Census_API__",
            "format": "csv",
            "dictionary": {"table": "acs_documents_json", "file_pattern": "^group\\.json$"},
        },
        {
            "table": "acs_api_detailed",
            "group": "c",
            "collection": "census/acs",
            "member_pattern": "^observations\\.csv$",
            "snapshot_pattern": "^Census_Detailed__",
            "format": "csv",
        },
        {
            "table": "acs_documents_csv",
            "group": "c",
            "collection": "census/acs",
            "member_pattern": "\\.csv$",
            "format": "csv_rows",
            "byte_order_mark": True,
            "roles": roles,
        },
        {"table": "acs_documents_json", "group": "c", "collection": "census/acs", "member_pattern": "\\.json$", "format": "json_variables", "roles": roles},
        {
            "table": "sahie",
            "group": "c",
            "collection": "census/sahie",
            "member_pattern": "^sahie_\\d{4}\\.csv$",
            "format": "csv",
            "preamble": {"header_pattern": "^year,"},
            "unnamed_headers": True,
        },
        {
            "table": "county_adjacency",
            "group": "c",
            "collection": "census/county_adjacency",
            "member_pattern": "^county_adjacency20\\d\\d\\.txt$",
            "format": "csv",
            "delimiter": "|",
        },
        {
            "table": "wonder_documents_text",
            "group": "c",
            "collection": "cdc/wonder_mortality",
            "member_pattern": "\\.html$",
            "format": "text_lines",
            "roles": roles,
        },
        {"table": "places_documents_csv", "group": "c", "collection": "cdc/places", "member_pattern": "\\.csv$", "format": "csv_rows", "roles": roles},
    ]
    config = bronze.load_table_map(table_map(root / "county.json", tables))
    names = [table["table"] for table in tables]
    inputs, unselected = bronze.discover(storage, BUCKET, config, names)
    by_table: dict[str, list[dict[str, Any]]] = {}
    for item in inputs:
        by_table.setdefault(item["table"], []).append(item)
    # [119] Same-named files from different captures go to the table whose snapshot pattern matches.
    results["snapshot_pattern_splits_same_named_files"] = [item["snapshot_id"] for item in by_table["acs_api_profile"]] == ["Census_API__e"] and [
        item["snapshot_id"] for item in by_table["acs_api_detailed"]
    ] == ["Census_Detailed__f"]
    loose = [*tables, {"table": "acs_api_any", "group": "c", "collection": "census/acs", "member_pattern": "^observations\\.csv$", "format": "csv"}]
    results["snapshot_overlap_still_refused"] = expect_error(
        lambda: bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "loose.json", loose)), ["acs_api_profile", "acs_api_any"]),
        "two tables",
    )
    results["county_inputs_all_selected"] = not [entry for entry in unselected if entry["collection"].startswith(("census/", "cdc/"))]
    failing = {"acs_dp03", "sahie"}
    loadable = [item for item in inputs if item["table"] not in failing and item["snapshot_id"] != "SAHIE__h"]
    bronze.load_objects(spark, loadable, storage, "bronze", scratch)
    # [113] [114] The mark is removed, the label row becomes labels, and row numbers count data rows only.
    rows = spark.table("bronze.acs_dp02").collect()
    results["byte_order_mark_removed_and_label_row_kept_as_labels"] = [(row["geo_id"], row["dp02_0001e"], row["_row_number"]) for row in rows] == [
        ("0500000US01001", "22308", 1)
    ]
    labels = {row["column_name"]: row["original_label"] for row in spark.table("bronze.column_map").where("table_name = 'acs_dp02'").collect()}
    results["labels_in_column_map"] = labels == dict(zip(["geo_id", "name", "dp02_0001e"], EXPORT_LABELS, strict=True))
    # [115] A file without its label row is refused by name instead of losing a data row.
    dp03 = by_table["acs_dp03"]
    results["missing_label_row_refused"] = expect_error(lambda: bronze.load_objects(spark, dp03, storage, "bronze", scratch), "label row")
    # [113] Without the declared option a byte-order mark is still refused.
    plain = bronze.load_table_map(table_map(root / "plain.json", [{**tables[0], "byte_order_mark": False, "label_row": first}]))
    plain_inputs, _ = bronze.discover(storage, BUCKET, plain, ["acs_dp02"])
    results["undeclared_byte_order_mark_refused"] = expect_error(
        lambda: bronze.load_objects(spark, plain_inputs, storage, "bronze", scratch), "byte-order mark"
    )
    # [116] [120] Pipe files named .dat or .txt load as columns.
    summary_rows = spark.table("bronze.acs_summary_b16005").collect()
    results["pipe_dat_loads_columns"] = [(row["geo_id"], row["b16005_001e"], row["b16005_001m"]) for row in summary_rows] == [("0500000US01001", "100", "5")]
    adjacency = spark.table("bronze.county_adjacency").collect()
    results["pipe_txt_loads_columns"] = [(row["county_name"], row["county_geoid"]) for row in adjacency] == [("Autauga County, AL", "01001")]
    # [117] [118] Preamble lines are stored with their numbers; the trailing empty header gets a positional name.
    sahie = [item for item in by_table["sahie"] if item["snapshot_id"] == "SAHIE__g"]
    bronze.load_objects(spark, sahie, storage, "bronze", scratch)
    sahie_rows = spark.table("bronze.sahie").collect()
    results["preamble_skipped_and_unnamed_header_kept"] = [(row["year"], row["countyfips"], row["unnamed_5"], row["_row_number"]) for row in sahie_rows] == [
        ("2022", "001", "", 1)
    ]
    preamble = spark.table("bronze.file_preambles").where("table_name = 'sahie'").orderBy("line_number").collect()
    results["preamble_lines_stored"] = [(row["line_number"], row["line_text"]) for row in preamble] == [
        (1, "Filename:  sahie_2022.csv"),
        (2, "Created:   12JUL24  02:44"),
        (3, " "),
    ]
    missing = [item for item in by_table["sahie"] if item["snapshot_id"] == "SAHIE__h"]
    results["missing_header_after_preamble_refused"] = expect_error(lambda: bronze.load_objects(spark, missing, storage, "bronze", scratch), "header pattern")
    results["undeclared_empty_header_refused"] = expect_error(lambda: bronze.column_names(["year", ""]), "no letters or digits")
    # [121] [123] HTML loads as text lines; CSV documents keep every row's cells, header included.
    html = spark.table("bronze.wonder_documents_text").collect()
    results["html_document_loads_as_text_lines"] = [row["line_text"] for row in html] == ["<html><body>Deaths</body></html>"]
    cells = [list(row["cells"]) for row in spark.table("bronze.places_documents_csv").orderBy("_row_number").collect()]
    results["csv_document_rows_kept_as_cells"] = cells == [["MeasureID", "Measure full name"], ["ACCESS2", "Current lack of health insurance"]]
    variables = spark.table("bronze.acs_documents_json").collect()
    results["json_variables_stored"] = [(row["variable_name"], row["attributes"]["label"], row["attributes"]["predicateType"]) for row in variables] == [
        ("DP02_0001E", GROUP_JSON["variables"]["DP02_0001E"]["label"], "int")
    ]
    store(storage, "census/bad_json", "acs", "ACS_BAD__l", [(None, "group.json", b'{"fields": {}}')], role="dictionary")
    bad_json = bronze.load_table_map(table_map(root / "bad_json.json", [{**tables[6], "collection": "census/bad_json"}]))
    bad_inputs, _ = bronze.discover(storage, BUCKET, bad_json, ["acs_documents_json"])
    results["json_without_variables_refused"] = expect_error(lambda: bronze.load_objects(spark, bad_inputs, storage, "bronze", scratch), "variables")
    # [114] [124] [125] [127] Descriptions from label rows, CSV column metadata and JSON variable labels.
    dictionary.build(spark, config, ["acs_dp02", "acs_summary_b16005", "acs_api_profile"], "bronze")
    dp02 = {row["column_name"]: row.asDict() for row in spark.table("bronze_dictionary.acs_dp02").collect()}
    results["label_row_gives_description"] = (dp02["dp02_0001e"]["description"], dp02["dp02_0001e"]["description_source"]) == (
        EXPORT_LABELS[2],
        dictionary.PUBLISHER,
    )
    summary_dictionary = {row["column_name"]: row.asDict() for row in spark.table("bronze_dictionary.acs_summary_b16005").collect()}
    results["column_metadata_csv_gives_description"] = (
        summary_dictionary["b16005_001e"]["description"] == "Estimate!!Total:"
        and summary_dictionary["b16005_001e"]["description_source"] == "publisher dictionary ACSDT5Y2018.B16005-Column-Metadata.csv (2026-01-01)"
        and summary_dictionary["b16005_001m"]["description"] is None
    )
    profile_dictionary = {row["column_name"]: row.asDict() for row in spark.table("bronze_dictionary.acs_api_profile").collect()}
    results["json_label_gives_description_and_type"] = (
        profile_dictionary["dp02_0001e"]["description"],
        profile_dictionary["dp02_0001e"]["publisher_type"],
    ) == (
        GROUP_JSON["variables"]["DP02_0001E"]["label"],
        "int",
    )
    # [130] Undoubled inner quotes in a label row and in a document line are read by the declared rule; data rows stay strict.
    s0601 = BOM + (b'"GEO_ID","S0601_C01_025E",\r\n"Geography","Total!!Speak English "very well"",\r\n"0500000US01001","12.5",\r\n')
    store(storage, "census/quotes", "acs_s0601", "ACS_EXPORT__m", [(["q.zip", "ACSST5Y2010.S0601-Data.csv"], "s.csv", s0601)])
    s0601_metadata = BOM + b'"Column Name","Label"\r\n"S0601_C01_025E","Total!!Speak English "very well""\r\n'
    store(
        storage,
        "census/quotes",
        "acs_s0601",
        "ACS_EXPORT__m",
        [(["q.zip", "ACSST5Y2010.S0601-Column-Metadata.csv"], "c.csv", s0601_metadata)],
        role="reference",
    )
    quoted = {"byte_order_mark": True, "quoted_fields": True}
    quote_tables: list[dict[str, Any]] = [
        {
            "table": "acs_s0601",
            "group": "c",
            "collection": "census/quotes",
            "dataset_ids": ["acs_s0601"],
            "format": "csv",
            "label_row": first,
            "unnamed_headers": True,
            **quoted,
        },
        {
            "table": "acs_quote_documents",
            "group": "c",
            "collection": "census/quotes",
            "member_pattern": "\\.csv$",
            "format": "csv_rows",
            "roles": roles,
            **quoted,
        },
    ]
    quote_config = bronze.load_table_map(table_map(root / "quotes.json", quote_tables))
    quote_inputs, _ = bronze.discover(storage, BUCKET, quote_config, ["acs_s0601", "acs_quote_documents"])
    bronze.load_objects(spark, quote_inputs, storage, "bronze", scratch)
    s0601_rows = spark.table("bronze.acs_s0601").collect()
    s0601_labels = {row["column_name"]: row["original_label"] for row in spark.table("bronze.column_map").where("table_name = 'acs_s0601'").collect()}
    results["undoubled_quotes_in_label_row_kept"] = (
        [(row["geo_id"], row["s0601_c01_025e"], row["unnamed_3"]) for row in s0601_rows] == [("0500000US01001", "12.5", "")]
        and s0601_labels["s0601_c01_025e"] == 'Total!!Speak English "very well"'
        and s0601_labels["unnamed_3"] == ""
    )
    quote_cells = [list(row["cells"]) for row in spark.table("bronze.acs_quote_documents").orderBy("_row_number").collect()]
    results["undoubled_quotes_in_document_kept"] = quote_cells == [["Column Name", "Label"], ["S0601_C01_025E", 'Total!!Speak English "very well"']]
    strict = bronze.load_table_map(table_map(root / "strict.json", [{**quote_tables[0], "quoted_fields": False}]))
    strict_inputs, _ = bronze.discover(storage, BUCKET, strict, ["acs_s0601"])
    results["undeclared_undoubled_quotes_refused"] = expect_error(
        lambda: bronze.load_objects(spark, strict_inputs, storage, "bronze", scratch), "not valid CSV"
    )
    results["unquoted_field_breaks_the_rule"] = file_readers.split_quoted_line('"a",b"c"', ",") is None and file_readers.split_quoted_line(
        '"a","b "c"",', ","
    ) == [
        "a",
        'b "c"',
        "",
    ]
    # [126] A data table may not link to a text-lines document table.
    linked = [{**tables[9]}, {"table": "wonder", "group": "c", "collection": "cdc/wonder_mortality", "member_pattern": "\\.csv$", "format": "csv"}]
    linked[1]["dictionary"] = {"table": "wonder_documents_text", "file_pattern": "html"}
    results["text_dictionary_link_refused"] = expect_error(lambda: bronze.load_table_map(table_map(root / "linked.json", linked)), "dictionary")
    return results


# A Word body: a paragraph with a tab and a line break, an empty paragraph, a two-row table (one cell holding two
# paragraphs), a content control holding a paragraph, and tab stops in paragraph properties that are not text [133].
W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
DOCX_BODY = (
    '<w:p><w:pPr><w:tabs><w:tab w:val="left" w:pos="720"/></w:tabs></w:pPr>'
    '<w:r><w:t>Nurse</w:t><w:tab/><w:t xml:space="preserve">vacancy </w:t><w:br/><w:t>rate</w:t></w:r></w:p>'
    "<w:p/>"
    "<w:tbl><w:tr><w:tc><w:p><w:r><w:t>Hospital</w:t></w:r></w:p></w:tc><w:tc><w:p><w:r><w:t>Rate</w:t></w:r></w:p></w:tc></w:tr>"
    "<w:tr><w:tc><w:p><w:r><w:t>A</w:t></w:r></w:p><w:p><w:r><w:t>B</w:t></w:r></w:p></w:tc><w:tc><w:p/></w:tc></w:tr></w:tbl>"
    "<w:sdt><w:sdtContent><w:p><w:hyperlink><w:r><w:t>Linked</w:t></w:r></w:hyperlink><w:del><w:r><w:delText>gone</w:delText></w:r></w:del></w:p>"
    "</w:sdtContent></w:sdt>"
    "<w:sectPr/>"
)
EXPECTED_DOCX_ROWS = [
    ("paragraph", 1, None, None, ["Nurse\tvacancy \nrate"]),
    ("paragraph", 2, None, None, [""]),
    ("table", 3, 1, 1, ["Hospital", "Rate"]),
    ("table", 3, 1, 2, ["A\nB", ""]),
    ("paragraph", 4, None, None, ["Linked"]),
]


def docx_bytes(body: str, doctype: str = "", part: str = "word/document.xml") -> bytes:
    """Write a minimal Word package with the given body, optionally with a DOCTYPE or under another part name."""
    import zipfile

    document = f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>{doctype}<w:document xmlns:w="{W_NS}"><w:body>{body}</w:body></w:document>'
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
        archive.writestr(part, document)
    return buffer.getvalue()


def remaining_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """Remaining sources: macro workbooks, Word documents, JSON documents, report PDFs, package parts, layouts and end-of-file markers [132]-[145]."""
    results: dict[str, bool] = {}
    workbook = root / "pivot.xlsm"
    write_workbook(workbook)
    upper = root / "upper.XLSX"
    write_workbook(upper)
    # A different archive comment keeps the two workbooks distinct files; identical bytes would load once [204].
    with zipfile.ZipFile(upper, "a") as archive:
        archive.comment = b"upper"
    store(
        storage,
        "state/finance",
        "ca",
        "CA__a",
        [
            (None, "pivot.xlsm", workbook.read_bytes()),
            (["pivot.xlsm", "[Content_Types].xml"], "member__Content_Types_.xml", b"<Types/>"),
            (["pivot.xlsm", "xl/printerSettings/printerSettings1.bin"], "printerSettings1.bin", b"\x00\x01"),
            (["pivot.xlsm", "xl/_rels/workbook.xml.rels"], "workbook.xml.rels", b"<Relationships/>"),
            (None, "HPSA.XLSX", upper.read_bytes()),
        ],
    )
    store(storage, "state/finance", "ca", "CA__b", [(None, "vacancy.docx", docx_bytes(DOCX_BODY))])
    store(storage, "state/finance", "ca", "CA__c", [(None, "datapackage.json", b'{\n  "name": "hafd",\n  "resources": []\n}\n')])
    report = pdf_document([{"table": [["Hospital", "RN FTE"], ["A", "12.5"]], "lines": ["Hospital nurse staffing 2014"]}])
    store(storage, "state/finance", "ca", "CA__d", [(None, "2014HNSS_Appendices.pdf", report)])
    store(storage, "state/finance", "ca", "CA__e", [(None, "columns.json", b'[{"name": "beds"}]')], role="methodology")
    page = csv_bytes(["FAC_ID", "BEDS"], [["106010735", "120"]])
    nonresp = csv_bytes(["FAC_ID", "REASON"], [["106010739", "closed"]])
    store(storage, "state/util", "hcai_util", "UTIL__f", [(None, "page_1_6.csv", page), (None, "nonresp_1_6.csv", nonresp)])
    roles = ["dictionary", "methodology", "reference"]
    tables: list[dict[str, Any]] = [
        {"table": "finance_sheet_rows", "group": "r", "collection": "state/finance", "member_pattern": "(?i)\\.(xlsx?|xlsm)$", "format": "sheet_rows"},
        {"table": "finance_documents_docx", "group": "r", "collection": "state/finance", "member_pattern": "(?i)\\.docx$", "format": "docx_rows"},
        {
            "table": "finance_text_lines",
            "group": "r",
            "collection": "state/finance",
            "member_pattern": "\\.json$",
            "format": "text_lines",
        },
        {"table": "finance_reports_pdf", "group": "r", "collection": "state/finance", "member_pattern": "(?i)\\.pdf$", "format": "pdf_rows"},
        {
            "table": "finance_documents_text",
            "group": "r",
            "collection": "state/finance",
            "member_pattern": "\\.json$",
            "format": "text_lines",
            "roles": roles,
        },
        {"table": "util_pages", "group": "r", "collection": "state/util", "member_pattern": "^page_\\d+_\\d+\\.csv$", "format": "csv"},
        {"table": "util_nonresponse", "group": "r", "collection": "state/util", "member_pattern": "^nonresp_\\d+_\\d+\\.csv$", "format": "csv"},
    ]
    config = bronze.load_table_map(table_map(root / "remaining.json", tables))
    names = [table["table"] for table in tables]
    inputs, unselected = bronze.discover(storage, BUCKET, config, names)
    by_table: dict[str, list[str]] = {}
    for item in inputs:
        by_table.setdefault(item["table"], []).append(item["file_name"])
    # [137] Package parts stay unselected and are listed by name; the whole workbook is selected.
    parts = sorted(entry["file_name"] for entry in unselected if entry["collection"] == "state/finance")
    results["package_parts_left_unselected"] = parts == ["[Content_Types].xml", "printerSettings1.bin", "workbook.xml.rels"]
    # [132] [141] Macro-enabled and upper-case workbooks select and load as sheet rows, like .xlsx.
    results["xlsm_and_upper_case_workbooks_selected"] = sorted(by_table.get("finance_sheet_rows", [])) == ["HPSA.XLSX", "pivot.xlsm"]
    bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    sheet_rows = spark.table("bronze.finance_sheet_rows").where("_snapshot_id = 'CA__a'").collect()
    by_file: dict[str, list[Any]] = {}
    for row in sheet_rows:
        by_file.setdefault(row["_s3_key"].rsplit("/", 1)[-1], []).append(row)
    for name in ("pivot.xlsm", "HPSA.XLSX"):
        ordered = sorted(by_file.get(name, []), key=lambda row: row["_row_number"])
        seen = [(row["sheet_name"], row["sheet_index"], row["sheet_row"], trim(row["cells"]), trim_to(row["cell_types"], row["cells"])) for row in ordered]
        results[f"{'xlsm' if name.endswith('xlsm') else 'upper_case_xlsx'}_cells_kept"] = seen == EXPECTED_SHEET_ROWS
    # [133] Word paragraphs and table rows keep document order, tabs and breaks; tab stops and deleted text are not text.
    docx_rows = spark.table("bronze.finance_documents_docx").orderBy("_row_number").collect()
    results["docx_blocks_kept_in_order"] = [
        (row["block_kind"], row["block_index"], row["table_index"], row["table_row"], list(row["cells"])) for row in docx_rows
    ] == EXPECTED_DOCX_ROWS
    # [134] Non-packages, packages without a document part and DOCTYPE declarations are refused by name.
    hostile = '<!DOCTYPE w:document [<!ENTITY x "y">]>'
    for label, data in (
        ("not_zip", b"PK-not-really"),
        ("no_document_part", docx_bytes("<w:p/>", part="word/other.xml")),
        ("doctype", docx_bytes("<w:p/>", doctype=hostile)),
    ):
        path = root / f"{label}.docx"
        path.write_bytes(data)
        try:
            file_readers.read_docx_rows(path, root / f"{label}.jsonl")
            refused = False
        except file_readers.ReaderError as error:
            refused = {"not_zip": "not a Word package", "no_document_part": "word/document.xml", "doctype": "DOCTYPE"}[label] in str(error)
        results[f"docx_{label}_refused"] = refused
    # [135] A JSON document that is not a variable list loads as text lines, as published.
    json_lines = spark.table("bronze.finance_text_lines").orderBy("_row_number").collect()
    results["json_document_loads_as_text_lines"] = [row["line_text"] for row in json_lines] == ["{", '  "name": "hafd",', '  "resources": []', "}"]
    methodology = spark.table("bronze.finance_documents_text").collect()
    results["json_methodology_loads_as_text_lines"] = [row["line_text"] for row in methodology] == ['[{"name": "beds"}]']
    # [136] A report PDF held as data loads in a data-role PDF table with its table rows and text.
    report_rows = spark.table("bronze.finance_reports_pdf").orderBy("_row_number").collect()
    results["report_pdf_loads_as_data"] = [list(row["cells"]) for row in report_rows if row["row_kind"] == "table"] == [
        ["Hospital", "RN FTE"],
        ["A", "12.5"],
    ] and any(row["cells"] == ["Hospital nurse staffing 2014"] for row in report_rows)
    # [138] Two layouts in one dataset load to their own tables.
    pages = spark.table("bronze.util_pages").collect()
    nonresponse = spark.table("bronze.util_nonresponse").collect()
    results["two_layouts_split_by_member_pattern"] = [(row["fac_id"], row["beds"]) for row in pages] == [("106010735", "120")] and [
        (row["fac_id"], row["reason"]) for row in nonresponse
    ] == [("106010739", "closed")]
    # [139] A single-document manifest without an objects list stops discovery by name.
    storage.put("state/cdph/manifests/doc/manifest.json", json.dumps({"source_id": "CDPH", "role": "reference", "sha256": "0" * 64}).encode())
    cdph = bronze.load_table_map(
        table_map(root / "cdph.json", [{"table": "cdph", "group": "r", "collection": "state/cdph", "member_pattern": "\\.pdf$", "format": "pdf_rows"}])
    )
    results["single_document_manifest_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, cdph, ["cdph"]), "not a storage manifest")
    # [145] A declared end-of-file marker on the last line is counted, not loaded; anywhere else it is refused.
    hsa = csv_bytes(["MEDICARE_PROV_NUM", "TOTAL_CASES"], [["010001", "*"], ["010005", "12"]])
    store(storage, "cms/hsa", "hsa", "HSA__g", [(None, "Hospital_Service_Area_2024.csv", hsa + b"\x1a")])
    store(storage, "cms/hsa", "hsa", "HSA__h", [(None, "Hospital_Service_Area_2023.csv", hsa + b"\x1a\r\n010009,3\r\n")])
    hsa_table = {"table": "hsa", "group": "r", "collection": "cms/hsa", "member_pattern": "\\.csv$", "format": "csv", "end_of_file_marker": True}
    hsa_config = bronze.load_table_map(table_map(root / "hsa.json", [hsa_table]))
    hsa_inputs, _ = bronze.discover(storage, BUCKET, hsa_config, ["hsa"])
    clean = [item for item in hsa_inputs if item["snapshot_id"] == "HSA__g"]
    summary = bronze.load_objects(spark, clean, storage, "bronze", scratch)
    hsa_rows = spark.table("bronze.hsa").orderBy("_row_number").collect()
    results["end_of_file_marker_counted_not_loaded"] = [(row["medicare_prov_num"], row["total_cases"]) for row in hsa_rows] == [
        ("010001", "*"),
        ("010005", "12"),
    ] and summary["hsa"].get("end_of_file_markers") == 1
    after = [item for item in hsa_inputs if item["snapshot_id"] == "HSA__h"]
    results["line_after_end_of_file_marker_refused"] = expect_error(
        lambda: bronze.load_objects(spark, after, storage, "bronze", scratch), "follows the end-of-file marker"
    )
    plain_hsa = bronze.load_table_map(table_map(root / "hsa_plain.json", [{**hsa_table, "end_of_file_marker": False}]))
    plain_hsa_inputs = [item for item in bronze.discover(storage, BUCKET, plain_hsa, ["hsa"])[0] if item["snapshot_id"] == "HSA__g"]
    results["undeclared_end_of_file_marker_refused"] = expect_error(
        lambda: bronze.load_objects(spark, plain_hsa_inputs, storage, "bronze", scratch), "has 1 fields"
    )
    results["end_of_file_marker_option_only_for_csv"] = expect_error(
        lambda: bronze.load_table_map(table_map(root / "hsa_rows.json", [{**hsa_table, "format": "csv_rows"}])), "csv tables only"
    )
    results.update(retired_scenarios(spark, root, storage, scratch))
    results.update(gap_scenarios(spark, root, storage, scratch))
    results.update(utf16_scenarios(spark, root, storage, scratch))
    results.update(copies_scenarios(spark, root, storage, scratch))
    results.update(supersession_scenarios(spark, root, storage, scratch))
    results.update(removed_table_scenarios(spark, root, storage, scratch))
    results.update(file_period_scenarios(spark))
    results.update(atomic_metadata_scenarios(spark, root, storage))
    return results


def stored_identity(collection: str, dataset: str, name: str, data: bytes) -> dict[str, str]:
    """Return the key, version and SHA-256 that store() gives a data object."""
    digest = hashlib.sha256(data).hexdigest()
    key = f"{collection}/datasets/{dataset}/release_date=2026-01-01/{digest}/{name}"
    return {"key": key, "version_id": f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}", "sha256": digest}


def retired_map(path: Path, entries: list[dict[str, str]]) -> Path:
    """Write a synthetic retired-objects list."""
    path.write_text(json.dumps({"version": 1, "objects": entries}))
    return path


def retired_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """Objects deleted for privacy but still listed in manifests: skipped only when listed, matched exactly [146] to [148]."""
    results: dict[str, bool] = {}
    kept = csv_bytes(["FAC_NO", "BEDS"], [["106010735", "120"]])
    gone = csv_bytes(["FAC_NO", "BEDS"], [["106010739", "80"]])
    store(storage, "state/retired", "ca", "CA__r", [(None, "CA_file_001.csv", kept), (None, "CA_file_002.csv", gone)])
    retired = stored_identity("state/retired", "ca", "CA_file_002.csv", gone)
    del storage.objects[(retired["key"], retired["version_id"])]
    table = {"table": "retired_csv", "group": "r", "collection": "state/retired", "member_pattern": "\\.csv$", "format": "csv"}
    config = bronze.load_table_map(table_map(root / "retired.json", [table]))
    listed = bronze.load_retired(retired_map(root / "retired_list.json", [retired]))
    # [146] A listed object is skipped and reported as retired; the rest loads.
    inputs, unselected = bronze.discover(storage, BUCKET, config, ["retired_csv"], listed)
    results["retired_object_skipped"] = [item["file_name"] for item in inputs] == ["CA_file_001.csv"]
    results["retired_object_reported"] = [(entry["file_name"], entry.get("retired")) for entry in unselected] == [("CA_file_002.csv", True)]
    bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    rows = spark.table("bronze.retired_csv").collect()
    results["rest_of_collection_loads"] = [(row["fac_no"], row["beds"]) for row in rows] == [("106010735", "120")]
    # [146] Without the list the missing object is still selected, so the load would stop on it.
    plain, _ = bronze.discover(storage, BUCKET, config, ["retired_csv"])
    results["unlisted_missing_object_still_selected"] = sorted(item["file_name"] for item in plain) == ["CA_file_001.csv", "CA_file_002.csv"]
    # [147] An entry whose SHA-256 differs from the manifest's is refused; malformed lists are refused before discovery.
    wrong = bronze.load_retired(retired_map(root / "retired_wrong.json", [{**retired, "sha256": "0" * 64}]))
    results["retired_checksum_mismatch_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, ["retired_csv"], wrong), "SHA-256")
    results["malformed_retired_list_refused"] = expect_error(
        lambda: bronze.load_retired(retired_map(root / "retired_bad.json", [{**retired, "sha256": "xyz"}])), "64 hex"
    ) and expect_error(lambda: bronze.load_retired(retired_map(root / "retired_twice.json", [retired, retired])), "repeats")
    # [148] An entry under a discovered collection that matches no manifest object is refused; other collections are not checked.
    stale_entry = {**retired, "key": retired["key"].replace("CA_file_002", "CA_file_009")}
    stale = bronze.load_retired(retired_map(root / "retired_stale.json", [retired, stale_entry]))
    results["stale_retired_entry_refused"] = expect_error(
        lambda: bronze.discover(storage, BUCKET, config, ["retired_csv"], stale), "matches no manifest object"
    )
    elsewhere = bronze.load_retired(retired_map(root / "retired_elsewhere.json", [retired, {**stale_entry, "key": "other/collection/x.csv"}]))
    results["other_collection_entries_ignored"] = len(bronze.discover(storage, BUCKET, config, ["retired_csv"], elsewhere)[0]) == 1
    return results


def dictionary_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path, formats: list[dict[str, Any]]) -> dict[str, bool]:
    """One dictionary per bronze table: published columns only, counted within the files that carry them [83] to [94]."""
    results: dict[str, bool] = {}
    layouts = "cms/layouts"
    store(storage, layouts, "lay_a", "snap_l1", [(None, "a.csv", csv_bytes(["Provider ID", "Score"], [["010001", ""], ["020002", "5"]]))])
    store(storage, layouts, "lay_b", "snap_l2", [(None, "b.csv", csv_bytes(["Provider_ID", "Score", "City"], [["030003", "", "X"]]))], release="2026-03-01")
    store(storage, layouts, "lay_c", "snap_l3", [(None, "c.csv", csv_bytes(["Note"], [["n1"], ["n2"]]))], release="CMS_LAY__20260924T050025Z__abc")
    entry = {"table": "layouts", "group": "layouts", "collection": layouts, "dataset_ids": ["lay_a", "lay_b", "lay_c"], "format": "csv"}
    config = bronze.load_table_map(table_map(root / "dictionary.json", [entry, *formats]))
    inputs, _ = bronze.discover(storage, BUCKET, config, ["layouts"])
    by_snapshot = {item["snapshot_id"]: item for item in inputs}
    bronze.load_objects(spark, [by_snapshot["snap_l1"], by_snapshot["snap_l2"]], storage, "bronze", scratch)

    def rows(table: str) -> dict[str, dict[str, Any]]:
        return {row["column_name"]: row.asDict() for row in spark.table(f"bronze_dictionary.{table}").collect()}

    # [91] A file loaded after a build appears only after the rebuild.
    dictionary.build(spark, config, ["layouts"], "bronze")
    results["dictionary_lists_only_loaded_columns"] = "note" not in rows("layouts")
    bronze.load_objects(spark, [by_snapshot["snap_l3"]], storage, "bronze", scratch)
    # [90] A column map row whose object is not in the bronze table is ignored.
    stray = [("gone_object", "layouts", 1, "Gone Header", "provider_id", None)]
    spark.createDataFrame(stray, bronze.COLUMN_MAP_SCHEMA).writeTo("bronze.column_map").overwritePartitions()
    # [85] [96] A publisher label stored beside its header becomes the description; other columns stay without one.
    score_object = by_snapshot["snap_l1"]["object_key"]
    labelled = [(score_object, "layouts", 1, "Provider ID", "provider_id", None), (score_object, "layouts", 2, "Score", "score", "Measure score")]
    spark.createDataFrame(labelled, bronze.COLUMN_MAP_SCHEMA).writeTo("bronze.column_map").overwritePartitions()
    # [89] A column no file carries any more stays listed with zero files.
    spark.sql("ALTER TABLE bronze.layouts ADD COLUMNS (orphan STRING)")
    counts = dictionary.build(spark, config, ["layouts", "file_text_lines", "file_sheet_rows"], "bronze")
    layout = rows("layouts")
    # [83] Lineage columns never appear; every published column does, in the bronze table's order.
    published = [name for name in spark.table("bronze.layouts").columns if name not in bronze.LINEAGE]
    ordered = sorted(layout.values(), key=lambda row: row["position"])
    results["dictionary_excludes_lineage"] = [row["column_name"] for row in ordered] == published and counts["layouts"] == len(published)
    results["dictionary_rebuilt_after_new_file"] = layout["note"]["files"] == 1
    # [84] Every published header behind a column is kept.
    results["dictionary_keeps_header_variants"] = layout["provider_id"]["original_headers"] == ["Provider ID", "Provider_ID"]
    results["dictionary_ignores_stray_column_map_rows"] = "Gone Header" not in layout["provider_id"]["original_headers"]
    # [86] [87] Counts cover only the files that carry the column; nulls and empty values are separate.
    city, score = layout["city"], layout["score"]
    results["counts_only_files_with_the_column"] = (city["files"], city["rows"], city["null_rows"], city["empty_rows"]) == (1, 1, 0, 0)
    results["empty_and_null_counted_apart"] = (score["rows"], score["null_rows"], score["empty_rows"]) == (3, 0, 2) and score["missing_share"] == 2 / 3
    results["publisher_label_is_the_description"] = (score["description"], score["description_source"]) == ("Measure score", "publisher variable label")
    results["no_description_invented"] = layout["provider_id"]["description"] is None and layout["provider_id"]["description_source"] is None
    # [88] Release ranges only from dates; capture IDs are not shown as releases.
    provider = layout["provider_id"]
    results["release_range_from_dates"] = (provider["first_release"], provider["last_release"]) == ("2026-01-01", "2026-03-01")
    results["capture_ids_not_shown_as_releases"] = layout["note"]["first_release"] is None and layout["note"]["last_release"] is None
    orphan = layout["orphan"]
    results["orphaned_column_listed_with_zero_files"] = (orphan["files"], orphan["rows"], orphan["missing_share"]) == (0, 0, None)
    # [85] [87] Storage-format columns carry the format's own description and count every file; empty arrays are empty.
    lines, sheets = rows("file_text_lines"), rows("file_sheet_rows")
    results["format_columns_described_by_format"] = all(
        row["description"] and row["description_source"] == "bronze storage format" and row["original_headers"] is None
        for row in [*lines.values(), *sheets.values()]
    )
    results["format_columns_count_every_file"] = (lines["line_text"]["files"], lines["line_text"]["rows"], lines["line_text"]["empty_rows"]) == (2, 8, 1)
    results["empty_cell_arrays_counted_as_empty"] = (sheets["cells"]["rows"], sheets["cells"]["empty_rows"], sheets["cells"]["null_rows"]) == (6, 1, 0)
    # [91] [92] [94] A rebuild gives the same rows, in any batch size.
    before = sorted(json.dumps(row, sort_keys=True) for row in layout.values())
    dictionary.build(spark, config, ["layouts"], "bronze", batch=2)
    results["rebuild_is_idempotent_in_batches"] = before == sorted(json.dumps(row, sort_keys=True) for row in rows("layouts").values())
    # [93] Names outside the table map or missing from bronze are refused before anything is written.
    snapshots = spark.table("bronze_dictionary.layouts.snapshots").count()
    missing = bronze.load_table_map(table_map(root / "missing.json", [entry, {**entry, "table": "never_loaded", "dataset_ids": ["none"]}]))
    results["unknown_table_refused"] = expect_error(lambda: dictionary.build(spark, config, ["layouts", "not_mapped"], "bronze"), "not_mapped")
    results["unloaded_table_refused_before_writing"] = (
        expect_error(lambda: dictionary.build(spark, missing, ["layouts", "never_loaded"], "bronze"), "never_loaded")
        and spark.table("bronze_dictionary.layouts.snapshots").count() == snapshots
    )
    return results


def gap_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """Gap fixes: pruning a narrowed selection, single-document manifests and Care Compare families [150] to [158]."""
    results: dict[str, bool] = {}
    # [150] [151] A table whose selection narrows drops the object it no longer selects; other tables are untouched.
    other = csv_bytes(["PRVDR_NUM", "FAC_NAME"], [["010001", "General"]])
    clia = csv_bytes(["PRVDR_NUM", "CLIA_LAB"], [["01D0000001", "Lab"]])
    store(storage, "cms/pos", "cms_pos", "POS__a", [(None, "POS_OTHER_DEC22.csv", other), (None, "PQWB.POSQ.CLIA.DATA.MAR25.csv", clia)])
    wide = {"table": "pos", "group": "g", "collection": "cms/pos", "dataset_ids": ["cms_pos"], "format": "csv"}
    wide_config = bronze.load_table_map(table_map(root / "pos_wide.json", [wide]))
    wide_inputs, _ = bronze.discover(storage, BUCKET, wide_config, ["pos"])
    bronze.load_objects(spark, wide_inputs, storage, "bronze", scratch)
    loaded_before = spark.table("bronze.pos").select("_object_key").distinct().count()
    narrow = [
        {"table": "pos", "group": "g", "collection": "cms/pos", "member_pattern": "(?i)^(?!PQWB\\.POSQ\\.CLIA\\.).*\\.csv$", "format": "csv"},
        {
            "table": "pos_clia",
            "group": "g",
            "collection": "cms/pos",
            "member_pattern": "(?i)^PQWB\\.POSQ\\.CLIA\\.DATA\\.[A-Z]{3}\\d{2}\\.csv$",
            "format": "csv",
        },
    ]
    narrow_config = bronze.load_table_map(table_map(root / "pos_narrow.json", narrow))
    narrow_inputs, _ = bronze.discover(storage, BUCKET, narrow_config, ["pos", "pos_clia"])
    bronze.load_objects(spark, narrow_inputs, storage, "bronze", scratch)
    pruned = bronze.prune(spark, narrow_config, ["pos", "pos_clia"], narrow_inputs, "bronze")
    checks = bronze.verify(spark, narrow_config, narrow_inputs, "bronze")
    results["narrowed_selection_pruned"] = (
        loaded_before == 2
        and pruned == {"pos": 1, "pos_clia": 0}
        and checks["pos"]["passed"]
        and checks["pos"]["objects"] == 1
        and checks["pos_clia"]["passed"]
    )
    stale_map = spark.table("bronze.column_map").where("table_name = 'pos' AND original_header = 'CLIA_LAB'").count()
    results["pruned_object_column_map_removed"] = stale_map == 0
    results["clia_rows_in_own_table"] = [(row["prvdr_num"], row["clia_lab"]) for row in spark.table("bronze.pos_clia").collect()] == [("01D0000001", "Lab")]
    untouched = spark.table("bronze.hsa").count()
    bronze.prune(spark, narrow_config, ["pos"], narrow_inputs, "bronze")
    results["tables_outside_run_untouched"] = spark.table("bronze.hsa").count() == untouched
    results["table_without_inputs_not_emptied"] = bronze.prune(spark, narrow_config, ["pos"], [], "bronze") == {"pos": 0} and (
        spark.table("bronze.pos").count() == 1
    )
    # [153] [154] A single-document manifest resolves to the one stored object under its SHA-256 and loads as a document.
    document = pdf_document([{"lines": ["Infection prevention program plan"]}])
    digest = hashlib.sha256(document).hexdigest()
    storage.put(f"state/plan/references/capture_id=CDPH_x/{digest}/plan_redacted.pdf", document)
    single = {
        "source_id": "CDPH",
        "role": "reference",
        "sha256": digest,
        "byte_count": len(document),
        "original_file_name": "Plan_Redacted.pdf",
        "scope_exception": {"allowed_document_sha256": digest, "allowed_role": "reference"},
    }
    storage.put("state/plan/manifests/capture_id=CDPH_x/CDPH_x/m1/manifest.json", json.dumps(single).encode())
    plan_table = {
        "table": "plan_documents_pdf",
        "group": "g",
        "collection": "state/plan",
        "member_pattern": "(?i)\\.pdf$",
        "format": "pdf_rows",
        "roles": ["reference"],
    }
    plan_config = bronze.load_table_map(table_map(root / "plan.json", [plan_table]))
    plan_inputs, _ = bronze.discover(storage, BUCKET, plan_config, ["plan_documents_pdf"])
    results["single_document_resolved"] = [(item["snapshot_id"], item["file_name"], item["sha256"]) for item in plan_inputs] == [
        ("CDPH_x", "plan_redacted.pdf", digest)
    ]
    bronze.load_objects(spark, plan_inputs, storage, "bronze", scratch)
    results["single_document_loaded"] = any(row["cells"] == ["Infection prevention program plan"] for row in spark.table("bronze.plan_documents_pdf").collect())
    for label, change, fragment in (
        ("scope_mismatch", {"scope_exception": {"allowed_document_sha256": "0" * 64, "allowed_role": "reference"}}, "scope exception"),
        ("missing_object", {"sha256": "1" * 64, "scope_exception": {"allowed_document_sha256": "1" * 64, "allowed_role": "reference"}}, "no stored object"),
    ):
        collection = f"state/plan_{label}"
        storage.put(f"{collection}/references/capture_id=CDPH_y/{digest}/plan_redacted.pdf", document)
        storage.put(f"{collection}/manifests/capture_id=CDPH_y/CDPH_y/m1/manifest.json", json.dumps({**single, **change}).encode())
        variant = bronze.load_table_map(table_map(root / f"{label}.json", [{**plan_table, "collection": collection}]))
        results[f"single_document_{label}_refused"] = expect_error(partial(bronze.discover, storage, BUCKET, variant, ["plan_documents_pdf"]), fragment)
    storage.put(f"state/plan_twice/references/capture_id=CDPH_z/{digest}/a.pdf", document)
    storage.put(f"state/plan_twice/references/capture_id=CDPH_z/{digest}/b.pdf", document)
    storage.put("state/plan_twice/manifests/capture_id=CDPH_z/CDPH_z/m1/manifest.json", json.dumps(single).encode())
    twice = bronze.load_table_map(table_map(root / "twice.json", [{**plan_table, "collection": "state/plan_twice"}]))
    results["single_document_two_objects_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, twice, ["plan_documents_pdf"]), "2 stored objects")
    # [155] Families: the dataset-ID prefix, dates, fiscal years, periods and edition words are not part of the family.
    family = care_compare_tables.family
    results["family_names_normalized"] = (
        family("Timely_and_Effective_Care-Hospital.csv")
        == family("dgck-syfz_2026-07-22_Timely_and_Effective_Care-Hospital.csv")
        == family("Timely and Effective Care - Hospital.csv")
        == "timely_and_effective_care_hospital"
        and family("HVBP_Safety_11_09_2018.csv") == family("hvbp_safety.csv") == "hvbp_safety"
        and family("FY2017_Net_Change_in_Base_Op_DRG_Payment_Amt_2018-11-30.csv") == family("FY2024_Net_Change_in_Base_Op_DRG_Payment_Amt.csv")
        and family("ASC_CCN_PR17Q3_18Q2.csv") == "asc_ccn"
        and family("Data_Updates_April_2021.csv") == family("data_updates_october_2019_updated.csv") == "data_updates"
        and family("DOD_TE_January_2019_Production_11-29-18.csv") == family("DOD_TE_July_2019_Production.csv") == "dod_te"
        and family("IPFQR_QualityMeasures_Facility_revised.csv") == family("IPFQR_QualityMeasures_Facility.csv")
        and family("3n5g-6b7f.csv") is None
        and family("Complications_and_Deaths-Hospital.csv") != family("Complications_and_Deaths-State.csv")
    )
    datasets = {
        "cms_legacy_timely_and_effective_care_hospital": ["Timely_and_Effective_Care-Hospital.csv"],
        "cms_yv7e_xc69": ["yv7e-xc69.csv", "yv7e-xc69_2026-07-22_Timely_and_Effective_Care-Hospital.csv"],
        "cms_legacy_pdc_s3_hos_data_yv7e_xc69": ["yv7e-xc69.csv"],
        "cms_legacy_zz99_zz99": ["zz99-zz99.csv"],
        "cms_legacy_hai": ["Healthcare_Associated_Infections-Hospital.csv"],
        "cms_legacy_contacts": ["Hospitals_CASPER_ASPEN_Contacts.csv"],
        "cms_legacy_book": ["Measure_Dates.xlsx"],
    }
    assigned = care_compare_tables.assign(datasets, existing={"cms_legacy_hai"}, excluded={"cms_legacy_contacts"})
    entries = {entry["table"]: entry for entry in care_compare_tables.table_entries(assigned, datasets)}
    results["legacy_and_id_datasets_share_a_table"] = entries["cms_cc_timely_and_effective_care_hospital"]["dataset_ids"] == [
        "cms_legacy_pdc_s3_hos_data_yv7e_xc69",
        "cms_legacy_timely_and_effective_care_hospital",
        "cms_yv7e_xc69",
    ]
    results["unnamed_id_keeps_its_id"] = entries["cms_cc_zz99_zz99"]["dataset_ids"] == ["cms_legacy_zz99_zz99"]
    results["existing_and_excluded_datasets_skipped"] = not any(
        set(entry["dataset_ids"]) & {"cms_legacy_hai", "cms_legacy_contacts"} for entry in entries.values()
    )
    results["workbook_family_gets_sheet_rows"] = entries["cms_cc_measure_dates_sheet_rows"]["format"] == "sheet_rows"
    results["generator_is_deterministic"] = care_compare_tables.table_entries(assigned, datasets) == care_compare_tables.table_entries(
        care_compare_tables.assign(datasets, existing={"cms_legacy_hai"}, excluded={"cms_legacy_contacts"}), datasets
    )
    split = {"cms_legacy_mixed": ["HCAHPS-Hospital.csv", "HCAHPS-State.csv"]}
    try:
        care_compare_tables.assign(split, existing=set(), excluded=set())
        results["dataset_with_two_families_refused"] = False
    except care_compare_tables.FamilyError as error:
        results["dataset_with_two_families_refused"] = "cms_legacy_mixed" in str(error)
    # [161] Blank lines after the last row are counted, not loaded; a blank line before data is still refused.
    blank = csv_bytes(["CCN", "SCORE"], [["010001", "7"]])
    store(storage, "cms/blank", "asc", "ASC__b", [(None, "ASC_NATIONAL_pr18q1_18q4.csv", blank + b"\r\n")])
    store(storage, "cms/blank", "asc", "ASC__c", [(None, "ASC_STATE_pr18q1_18q4.csv", blank + b"\r\n010005,9\r\n")])
    blank_table = {"table": "asc_blank", "group": "g", "collection": "cms/blank", "member_pattern": "\\.csv$", "format": "csv", "trailing_blank_lines": True}
    blank_config = bronze.load_table_map(table_map(root / "blank.json", [blank_table]))
    blank_inputs, _ = bronze.discover(storage, BUCKET, blank_config, ["asc_blank"])
    clean_blank = [item for item in blank_inputs if item["snapshot_id"] == "ASC__b"]
    blank_summary = bronze.load_objects(spark, clean_blank, storage, "bronze", scratch)
    results["trailing_blank_line_counted_not_loaded"] = [(row["ccn"], row["score"]) for row in spark.table("bronze.asc_blank").collect()] == [
        ("010001", "7")
    ] and blank_summary["asc_blank"].get("trailing_blank_lines") == 1
    inner = [item for item in blank_inputs if item["snapshot_id"] == "ASC__c"]
    results["blank_line_before_data_refused"] = expect_error(lambda: bronze.load_objects(spark, inner, storage, "bronze", scratch), "follows a blank line")
    plain_blank = bronze.load_table_map(table_map(root / "blank_plain.json", [{**blank_table, "trailing_blank_lines": False}]))
    plain_blank_inputs = [item for item in bronze.discover(storage, BUCKET, plain_blank, ["asc_blank"])[0] if item["snapshot_id"] == "ASC__b"]
    results["undeclared_trailing_blank_line_refused"] = expect_error(
        lambda: bronze.load_objects(spark, plain_blank_inputs, storage, "bronze", scratch), "has 0 fields"
    )
    # [162] A UTF-16 tab-separated file loads when the table declares UTF-16 alone; UTF-16 never shares a table.
    utf16 = "% Change\tNumber of Hospitals\r\n0.5%\t12\r\n".encode("utf-16")
    store(storage, "cms/utf16", "pct", "PCT__d", [(None, "FY2017_Percent_Change_in_Medicare_Payments_2018-12-03.csv", utf16)])
    utf16_table = {
        "table": "pct_utf16",
        "group": "g",
        "collection": "cms/utf16",
        "member_pattern": "\\.csv$",
        "format": "csv",
        "encodings": ["utf-16"],
        "delimiter": "\t",
    }
    utf16_config = bronze.load_table_map(table_map(root / "utf16.json", [utf16_table]))
    utf16_inputs, _ = bronze.discover(storage, BUCKET, utf16_config, ["pct_utf16"])
    bronze.load_objects(spark, utf16_inputs, storage, "bronze", scratch)
    utf16_rows = spark.table("bronze.pct_utf16").collect()
    results["utf16_tab_file_loads"] = [(row["change"], row["number_of_hospitals"], row["_source_encoding"]) for row in utf16_rows] == [("0.5%", "12", "utf-16")]
    results["utf16_mixed_encodings_refused"] = expect_error(
        lambda: bronze.load_table_map(table_map(root / "utf16_mixed.json", [{**utf16_table, "encodings": ["utf-8", "utf-16"]}])), "encodings"
    )
    # [163] Listed datasets go to a table of their own with their reading options; the rest of the family keeps the CSV table.
    family_sets = {
        "cms_legacy_fy2017_pct": ["FY2017_Percent_Change_in_Medicare_Payments_2018-12-03.csv"],
        "cms_legacy_fy2019_pct": ["FY2019_Percent_Change_in_Medicare_Payments.csv"],
    }
    overrides = {"cms_legacy_fy2017_pct": {"suffix": "utf16", "encodings": ["utf-16"], "delimiter": "\t"}}
    split_entries = {
        entry["table"]: entry for entry in care_compare_tables.table_entries(care_compare_tables.assign(family_sets, set(), set()), family_sets, overrides)
    }
    results["override_datasets_get_own_table"] = (
        split_entries["cms_cc_percent_change_in_medicare_payments_utf16"]["dataset_ids"] == ["cms_legacy_fy2017_pct"]
        and split_entries["cms_cc_percent_change_in_medicare_payments_utf16"]["encodings"] == ["utf-16"]
        and split_entries["cms_cc_percent_change_in_medicare_payments_utf16"]["delimiter"] == "\t"
        and split_entries["cms_cc_percent_change_in_medicare_payments"]["dataset_ids"] == ["cms_legacy_fy2019_pct"]
    )
    # [164] Each CSV family links to the Care Compare dictionaries by an anchored section pattern built from its words.
    linked = {
        entry["table"]: entry
        for entry in care_compare_tables.table_entries(
            care_compare_tables.assign(datasets, existing={"cms_legacy_hai"}, excluded={"cms_legacy_contacts"}), datasets
        )
    }
    section = re.compile(linked["cms_cc_timely_and_effective_care_hospital"]["dictionary"]["section_pattern"])
    results["family_sections_matched"] = (
        all(
            section.search(name)
            for name in ("TIMELY_AND_EFFECTIVE_CARE-HOSPITAL.CSV", "TIMELYANDEFFECTIVECARE-HOSPITAL.CSV", "Timely_and_Effective_Care-Hospital_11_09_2018.csv")
        )
        and not any(
            section.search(name)
            for name in ("PCH_TIMELY_AND_EFFECTIVE_CARE-HOSPITAL.CSV", "TIMELY_AND_EFFECTIVE_CARE-STATE.CSV", "TIMELY_AND_EFFECTIVE_CARE-HOSPITALS.CSV")
        )
        and linked["cms_cc_timely_and_effective_care_hospital"]["dictionary"]["table"] == "cms_hospitals_dictionaries"
        and "dictionary" not in linked["cms_cc_measure_dates_sheet_rows"]
    )
    fiscal = re.compile(care_compare_tables.section_pattern("net_change_in_base_op_drg_payment_amt"))
    results["fiscal_year_section_matched"] = bool(fiscal.search("FY2020_NET_CHANGE_IN_BASE_OP_DRG_PAYMENT_AMT.CSV")) and not fiscal.search(
        "FY2020_NET_CHANGE_IN_BASE_OP_DRG_PAYMENT_"
    )
    return results


def utf16_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """UTF-16 files: refused by single-byte tables, read by a UTF-16 table, split from their snapshot's other files [194] to [198]."""
    results: dict[str, bool] = {}
    utf16_text = b"\xff\xfe" + "PROV\tWAGE\r\n010001\t$28.20\r\n".encode("utf-16-le")
    plain_text = "PUF description\r\nWages and hours\r\n".encode("cp1252")
    names = ("FY_2017_FR_OccMix_PUF.txt", "FY_2017_FR_S3_OCCMIX_PUF description.txt")
    store(storage, "cms/occmix_utf16", "cms_occmix", "OCCMIX__u", [(None, names[0], utf16_text), (None, names[1], plain_text)])
    single_byte = {"table": "occmix_text", "group": "g", "collection": "cms/occmix_utf16", "member_pattern": "(?i)\\.txt$", "format": "text_lines"}
    wide = bronze.load_table_map(table_map(root / "utf16_wide.json", [{**single_byte, "encodings": ["utf-8", "cp1252"]}]))
    wide_inputs, _ = bronze.discover(storage, BUCKET, wide, ["occmix_text"])
    # [194] [195] A single-byte table refuses the UTF-16 file by name and says what to declare.
    results["utf16_mark_refused_by_cp1252_table"] = expect_error(
        lambda: bronze.load_objects(spark, wide_inputs, storage, "bronze", scratch), "UTF-16 byte-order mark"
    ) and expect_error(lambda: bronze.load_objects(spark, wide_inputs, storage, "bronze", scratch), names[0])
    results["utf16_refusal_names_the_fix"] = expect_error(lambda: bronze.load_objects(spark, wide_inputs, storage, "bronze", scratch), "encodings as utf-16")
    # [194] A NUL byte in a single-byte text file is refused too.
    store(storage, "cms/occmix_nul", "cms_occmix", "OCCMIX__n", [(None, "nul.txt", b"A\x00B\r\nC\r\n")])
    nul_table = {**single_byte, "table": "nul_text", "collection": "cms/occmix_nul", "encodings": ["utf-8", "cp1252"]}
    nul_config = bronze.load_table_map(table_map(root / "utf16_nul.json", [nul_table]))
    nul_inputs, _ = bronze.discover(storage, BUCKET, nul_config, ["nul_text"])
    results["nul_byte_refused_by_text_table"] = expect_error(lambda: bronze.load_objects(spark, nul_inputs, storage, "bronze", scratch), "NUL byte")
    # [194] A CSV table refuses a UTF-16 mark it does not declare.
    utf16_csv = b"\xff\xfe" + "PROV,WAGE\r\n010001,28.20\r\n".encode("utf-16-le")
    store(storage, "cms/occmix_csv16", "cms_occmix", "OCCMIX__c", [(None, "wages.csv", utf16_csv)])
    csv_table = {
        "table": "csv16",
        "group": "g",
        "collection": "cms/occmix_csv16",
        "member_pattern": "(?i)\\.csv$",
        "format": "csv",
        "encodings": ["utf-8", "cp1252"],
    }
    csv_config = bronze.load_table_map(table_map(root / "utf16_csv.json", [csv_table]))
    csv_inputs, _ = bronze.discover(storage, BUCKET, csv_config, ["csv16"])
    results["utf16_mark_refused_by_cp1252_csv_table"] = expect_error(
        lambda: bronze.load_objects(spark, csv_inputs, storage, "bronze", scratch), "UTF-16 byte-order mark"
    )
    # [196] [198] The UTF-16 table takes exactly the named file; the single-byte table keeps the snapshot's other file.
    pattern = "FY_2017_FR_OccMix_PUF"
    split = [
        {**single_byte, "member_pattern": f"(?i)^(?!{pattern}\\.txt$).*\\.txt$", "encodings": ["utf-8", "cp1252"]},
        {
            **single_byte,
            "table": "occmix_text_utf16",
            "member_pattern": f"(?i)^{pattern}\\.txt$",
            "snapshot_pattern": "^OCCMIX__u$",
            "encodings": ["utf-16"],
        },
    ]
    split_config = bronze.load_table_map(table_map(root / "utf16_split.json", split))
    split_inputs, _ = bronze.discover(storage, BUCKET, split_config, ["occmix_text", "occmix_text_utf16"])
    try:
        bronze.load_objects(spark, split_inputs, storage, "bronze", scratch)
    except bronze.BronzeError:
        return {**results, "utf16_table_reads_text": False, "single_byte_table_keeps_other_files": False}
    checks = bronze.verify(spark, split_config, split_inputs, "bronze")
    utf16_rows = spark.table("bronze.occmix_text_utf16").orderBy("_row_number").collect()
    plain_rows = spark.table("bronze.occmix_text").orderBy("_row_number").collect()
    results["utf16_table_reads_text"] = (
        [row["line_text"] for row in utf16_rows] == ["PROV\tWAGE", "010001\t$28.20"]
        and all(row["_source_encoding"] == "utf-16" for row in utf16_rows)
        and checks["occmix_text_utf16"]["passed"]
    )
    results["single_byte_table_keeps_other_files"] = [row["line_text"] for row in plain_rows] == ["PUF description", "Wages and hours"] and (
        checks["occmix_text"]["passed"]
    )
    return results


def copies_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """A file stored more than once loads once, from the copy with the smallest object key; every copy is listed [204] to [208]."""
    results: dict[str, bool] = {}
    same = csv_bytes(["CCN", "SCORE"], [["010001", "1.5"], ["010002", "2.5"]])
    other = csv_bytes(["CCN", "SCORE"], [["010003", "3.5"]])
    same_sha = hashlib.sha256(same).hexdigest()
    store(storage, "cms/copies", "first", "COPY__a", [(["a.zip", "scores.csv"], "scores.csv", same)])
    store(storage, "cms/copies", "second", "COPY__b", [(["b.zip", "scores_again.csv"], "scores_again.csv", same)])
    store(storage, "cms/copies", "third", "COPY__c", [(None, "scores.csv", same), (None, "other.csv", other)])
    store(storage, "cms/copies", "fourth", "COPY__d", [(None, "scores_retired.csv", same)])
    retired = stored_identity("cms/copies", "fourth", "scores_retired.csv", same)
    del storage.objects[(retired["key"], retired["version_id"])]
    table = {"table": "copy_scores", "group": "c", "collection": "cms/copies", "member_pattern": "\\.csv$", "format": "csv"}
    config = bronze.load_table_map(table_map(root / "copies.json", [table]))
    listed = bronze.load_retired(retired_map(root / "copies_retired.json", [retired]))
    inputs, unselected = bronze.discover(storage, BUCKET, config, ["copy_scores"], listed)
    copies = [entry["copy"] for entry in unselected if entry.get("identical_copy")]
    # [204] Every table loads one copy per SHA-256, with no option to ask for it.
    results["copies_load_once_by_default"] = len(inputs) == 2 and len(copies) == 2 and len({item["sha256"] for item in inputs}) == 2
    # [205] The kept copy is the one with the smallest object key, whatever the listing order.
    candidates = sorted(item["object_key"] for item in [*inputs, *copies] if item["sha256"] == same_sha)
    kept = next(item for item in inputs if item["sha256"] == same_sha)
    results["kept_copy_has_smallest_object_key"] = kept["object_key"] == candidates[0] and len(candidates) == 3
    results["distinct_files_option_refused"] = expect_error(
        lambda: bronze.load_table_map(table_map(root / "copies_flag.json", [{**table, "distinct_files": True}])), "distinct_files"
    )
    # [208] Copies loaded before the change are pruned.
    bronze.load_objects(spark, [*inputs, *copies], storage, "bronze", scratch)
    pruned = bronze.prune(spark, config, ["copy_scores"], inputs, "bronze")
    loaded = {row["_object_key"] for row in spark.table("bronze.copy_scores").select("_object_key").distinct().collect()}
    results["previous_copies_pruned"] = pruned == {"copy_scores": 2} and loaded == {item["object_key"] for item in inputs}
    # [206] Every copy is listed with its lineage, loaded or not, retired copies included; a rerun replaces the rows.
    bronze.write_copies(spark, "bronze", ["copy_scores"], inputs, unselected)
    bronze.write_copies(spark, "bronze", ["copy_scores"], inputs, unselected)
    rows = spark.table("bronze.stored_copies").where("table_name = 'copy_scores'").collect()
    same_rows = [row for row in rows if row["sha256"] == same_sha]
    results["every_copy_listed"] = (
        len(rows) == 5
        and len(same_rows) == 4
        and sum(row["loaded"] for row in same_rows) == 1
        and len({row["s3_key"] for row in same_rows}) == 4
        and {row["file_name"] for row in same_rows} == {"scores.csv", "scores_again.csv", "scores_retired.csv"}
    )
    results["retired_copy_listed_not_loaded"] = [(row["loaded"], row["retired"]) for row in rows if row["file_name"] == "scores_retired.csv"] == [(False, True)]
    # [206] Each loaded copy carries the rows and the distinct file checksums that its object holds in the table, so silver need not scan the table; a copy that
    # holds no rows has none.
    counted = {row["_object_key"]: (row.asDict().get("row_count"), row.asDict().get("checksum_count")) for row in rows if row["loaded"]}
    wanted_counts = {item["object_key"]: (2 if item["sha256"] == same_sha else 1, 1) for item in inputs}
    results["copies_carry_the_counts_of_their_objects"] = counted == wanted_counts and all(
        row.asDict().get("row_count") is None and row.asDict().get("checksum_count") is None for row in rows if not row["loaded"]
    )
    # The counts that the copies table takes are the ones the verification uses: it reports the same result with them as it finds without.
    counts = bronze.object_counts(spark, "bronze", ["copy_scores"])
    results["verification_with_counts_equals_verification_without"] = bronze.verify(spark, config, inputs, "bronze", counts) == bronze.verify(
        spark, config, inputs, "bronze"
    )

    # A loaded copy that its table holds no row of is counted 0 and 0, and one whose table does not exist is not counted: a null count always means an upgrade
    # left the copy out, which silver refuses to read.
    def loaded_counts(counted_tables: dict[str, dict[str, tuple[int, int]]]) -> set[tuple[Any, Any]]:
        bronze.write_copies(spark, "bronze", ["copy_scores"], inputs, unselected, counted_tables)
        loaded_rows = spark.table("bronze.stored_copies").where("table_name = 'copy_scores' AND loaded").collect()
        return {(row["row_count"], row["checksum_count"]) for row in loaded_rows}

    results["a_loaded_copy_without_rows_is_counted_zero"] = loaded_counts({"copy_scores": {}}) == {(0, 0)}
    results["a_loaded_copy_of_a_missing_table_is_not_counted"] = loaded_counts({}) == {(None, None)}
    bronze.write_copies(spark, "bronze", ["copy_scores"], inputs, unselected)
    # [207] Verification checks the copies against the loaded rows.
    check = bronze.verify(spark, config, inputs, "bronze")["copy_scores"]
    results["verification_checks_copies"] = check["passed"] and check["one_loaded_copy_per_file"] and check["loaded_copies_match_rows"]
    wrong = [entry for entry in unselected if entry.get("copy") is not copies[0]]
    bronze.write_copies(spark, "bronze", ["copy_scores"], [*inputs, copies[0]], wrong)
    tampered = bronze.verify(spark, config, inputs, "bronze")["copy_scores"]
    results["verification_catches_two_loaded_copies"] = not tampered["passed"] and not tampered["one_loaded_copy_per_file"]
    bronze.write_copies(spark, "bronze", ["copy_scores"], inputs, unselected)
    # [222] A column-map file that also holds rows of kept copies is rewritten, not refused, and keeps those rows.
    spark.sql("CREATE NAMESPACE IF NOT EXISTS shared")
    spark.sql("CREATE TABLE shared.column_map (" + bronze.COLUMN_MAP_SCHEMA + ") USING iceberg TBLPROPERTIES ('format-version'='2')")
    bronze.load_objects(spark, [*inputs, *copies], storage, "shared", scratch)
    mapped = [(item["object_key"], "copy_scores", 1, "CCN", "ccn", None) for item in [*inputs, *copies]]
    spark.createDataFrame(mapped, bronze.COLUMN_MAP_SCHEMA).coalesce(1).writeTo("shared.column_map").overwritePartitions()
    shared_pruned = bronze.prune(spark, config, ["copy_scores"], inputs, "shared")
    remaining = {row["_object_key"] for row in spark.table("shared.column_map").collect()}
    results["prune_rewrites_shared_side_files"] = shared_pruned == {"copy_scores": 2} and remaining == {item["object_key"] for item in inputs}
    # [223] Side rows left behind after their data rows were pruned (a stopped run) are removed by the next run.
    orphan = [("0" * 32, "copy_scores", 1, "CCN", "ccn", None)]
    spark.createDataFrame(orphan, bronze.COLUMN_MAP_SCHEMA).writeTo("shared.column_map").append()
    bronze.prune(spark, config, ["copy_scores"], inputs, "shared")
    after = {row["_object_key"] for row in spark.table("shared.column_map").collect()}
    results["prune_removes_orphaned_side_rows"] = after == {item["object_key"] for item in inputs}
    # A copies table that an earlier loader wrote has no counts: it is reported as not counted, the next write adds the columns, and then it is counted.
    legacy = bronze.COPIES_SCHEMA.replace(", row_count BIGINT, checksum_count BIGINT, counted_snapshot STRING", "")
    if legacy == bronze.COPIES_SCHEMA:
        raise AssertionError("the copies schema no longer ends with the count columns this case removes")
    spark.sql(f"CREATE TABLE shared.stored_copies ({legacy}) USING iceberg PARTITIONED BY (table_name) TBLPROPERTIES ('format-version'='2')")
    before_columns = spark.table("shared.stored_copies").columns
    not_counted_before = not bronze.counts_recorded(spark, "shared", ["copy_scores"])
    bronze.write_copies(spark, "shared", ["copy_scores"], inputs, unselected)
    results["a_copies_table_without_counts_is_migrated_and_counted"] = (
        "row_count" not in before_columns
        and not_counted_before
        and bronze.counts_recorded(spark, "shared", ["copy_scores"])
        and {row["_object_key"] for row in spark.table("shared.stored_copies").where("loaded").collect()} == {item["object_key"] for item in inputs}
    )
    return results


def corrected(storage: FakeStorage, base: str, changes: list[dict[str, str]], extra: dict[str, Any] | None = None, name: str = "corrected") -> dict[str, str]:
    """Store a manifest that supersedes the one under base, with the named role changes; return its identity."""
    key = f"{base}/manifest.json"
    (version,) = [found for stored_key, found in storage.list_keys(BUCKET, key) if stored_key == key]
    raw = storage.get(BUCKET, key, version)
    manifest = json.loads(raw)
    named = {(change["key"], change["version_id"]): change for change in changes}
    for item in manifest["objects"]:
        change = named.get((item["object"].get("key", ""), item["object"].get("version_id", "")))
        if change and item["role"] == change["from_role"]:
            item["role"] = change["to_role"]
    manifest.update(extra or {})
    manifest["supersedes"] = {"key": key, "version_id": version, "sha256": hashlib.sha256(raw).hexdigest()}
    manifest["correction"] = {"issue": "BRZ-011", "changes": changes}
    body = json.dumps(manifest).encode()
    new_key = f"{base.rsplit('/', 1)[0]}/{name}/manifest.json"
    return {"key": new_key, "version_id": storage.put(new_key, body), "sha256": hashlib.sha256(body).hexdigest()}


def supersession_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """A corrected manifest replaces the one it supersedes; a wrong or ambiguous supersession is refused [249] to [252]."""
    results: dict[str, bool] = {}
    # The publisher ends the header, and only the header, with a delimiter [256].
    detail = b"HPSA Name,HPSA ID,\r\nExample Area,1234567890\r\nOther Area,1234567891\r\n"

    def setup(collection: str) -> tuple[str, list[dict[str, str]], dict[str, Any]]:
        base = store(storage, collection, "hpsa", "HPSA__s", [(None, "DETAIL.csv", detail)], role="dictionary")
        identity = stored_identity(collection, "hpsa", "DETAIL.csv", detail)
        change = [{"key": identity["key"], "version_id": identity["version_id"], "from_role": "dictionary", "to_role": "data"}]
        tables: list[dict[str, Any]] = [
            {
                "table": f"{collection.replace('/', '_')}_documents",
                "group": "s",
                "collection": collection,
                "member_pattern": "\\.csv$",
                "format": "csv_rows",
                "roles": ["dictionary"],
            },
            {
                "table": f"{collection.replace('/', '_')}_detail",
                "group": "s",
                "collection": collection,
                "member_pattern": "^DETAIL\\.csv$",
                "format": "csv",
                "header_trailing_delimiter": True,
            },
        ]
        config = bronze.load_table_map(table_map(root / f"{collection.replace('/', '_')}.json", tables))
        return base, change, config

    def tables_of(config: dict[str, Any]) -> list[str]:
        return [table["table"] for table in config["tables"]]

    # [249] Before the correction the file is a document; after it, only the corrected manifest is read.
    base, change, config = setup("hrsa/supersede")
    before, _ = bronze.discover(storage, BUCKET, config, tables_of(config))
    corrected(storage, base, change)
    after, _ = bronze.discover(storage, BUCKET, config, tables_of(config))
    results["superseded_manifest_skipped"] = [item["table"] for item in before] == ["hrsa_supersede_documents"] and [item["table"] for item in after] == [
        "hrsa_supersede_detail"
    ]
    # [252] The corrected file loads as a data table with its records.
    bronze.load_objects(spark, after, storage, "bronze", scratch)
    rows = spark.table("bronze.hrsa_supersede_detail").collect()
    results["corrected_file_loads_as_data"] = sorted(row["hpsa_id"] for row in rows) == ["1234567890", "1234567891"]
    # [256] Without the option the extra header delimiter is refused; with it, a non-empty last header or a wider row is.
    path = scratch / "trailing_header.csv"
    path.write_bytes(detail)
    results["trailing_header_delimiter_needs_option"] = expect_error(lambda: bronze.read_csv(path, None, ["utf-8"], {}), "fields; the header has 3")
    found = bronze.read_csv(path, None, ["utf-8"], {"header_trailing_delimiter": True})
    results["trailing_header_delimiter_dropped"] = found["headers"] == ["HPSA Name", "HPSA ID"] and found["rows"] == 2
    path.write_bytes(b"HPSA Name,HPSA ID\r\nExample Area,1234567890\r\n")
    results["trailing_header_delimiter_requires_empty_last_header"] = expect_error(
        lambda: bronze.read_csv(path, None, ["utf-8"], {"header_trailing_delimiter": True}), "empty"
    )
    path.write_bytes(b"HPSA Name,HPSA ID,\r\nExample Area,1234567890,\r\n")
    results["trailing_header_delimiter_rows_keep_width"] = expect_error(
        lambda: bronze.read_csv(path, None, ["utf-8"], {"header_trailing_delimiter": True}), "fields; the header has 2"
    )
    results["trailing_header_delimiter_csv_only"] = expect_error(
        lambda: bronze.load_table_map(
            table_map(
                root / "trailing_rows.json",
                [{"table": "t_rows", "group": "s", "collection": "x/y", "member_pattern": "x", "format": "csv_rows", "header_trailing_delimiter": True}],
            )
        ),
        "header_trailing_delimiter",
    )
    # [250] A supersedes entry that matches no stored manifest, or differs in SHA-256, is refused.
    base, change, config = setup("hrsa/supersede_missing")
    target = corrected(storage, base, change)
    raw = json.loads(storage.get(BUCKET, target["key"], target["version_id"]))
    raw["supersedes"]["sha256"] = "0" * 64
    storage.objects[(target["key"], target["version_id"])] = json.dumps(raw).encode()
    results["supersedes_wrong_hash_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "supersedes")
    raw["supersedes"]["key"] = f"{base}/gone/manifest.json"
    storage.objects[(target["key"], target["version_id"])] = json.dumps(raw).encode()
    results["supersedes_missing_manifest_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "supersedes")
    # [250] Two manifests superseding one, or a superseding manifest that is itself superseded, are refused.
    base, change, config = setup("hrsa/supersede_twice")
    corrected(storage, base, change, name="first")
    corrected(storage, base, change, name="second")
    results["two_superseders_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "supersede")
    base, change, config = setup("hrsa/supersede_chain")
    corrected(storage, base, change, name="first")
    chain_base = f"{base.rsplit('/', 1)[0]}/first"
    corrected(storage, chain_base, [], name="second")
    results["superseded_superseder_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "supersede")
    # [251] A superseding manifest with any change beyond the named roles is refused.
    base, change, config = setup("hrsa/supersede_extra")
    corrected(storage, base, change, extra={"release_id": "2099-01-01"})
    results["extra_change_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "beyond")
    base, change, config = setup("hrsa/supersede_unnamed")
    corrected(storage, base, [{**change[0], "to_role": "reference"}])
    raw_key = f"{base.rsplit('/', 1)[0]}/corrected/manifest.json"
    (version,) = [found for key, found in storage.list_keys(BUCKET, raw_key) if key == raw_key]
    raw = json.loads(storage.get(BUCKET, raw_key, version))
    raw["correction"]["changes"][0]["to_role"] = "data"
    storage.objects[(raw_key, version)] = json.dumps(raw).encode()
    results["unnamed_role_change_refused"] = expect_error(lambda: bronze.discover(storage, BUCKET, config, tables_of(config)), "beyond")
    return results


def file_period_scenarios(spark: Any) -> dict[str, bool]:
    """The period rows of the selected tables replace the stored ones in one commit, an equal set makes no snapshot and a removed table loses its rows."""
    results: dict[str, bool] = {}
    target = f"bronze.{file_periods.TABLE}"
    basis = {"vintage": "2024", "period_start": "", "period_end": "", "period_basis": "publisher_file_name"}

    def rows(table: str, *digests: str) -> list[dict[str, str]]:
        return [{"bronze_table": table, "member_sha256": digest, "release_id": "R", "file_name": f"{digest}.csv", **basis} for digest in digests]

    def store(names: list[str], *stored: dict[str, str]) -> int:
        return file_periods.write(spark, "bronze", names, {"geography_file_periods": list(stored)})

    def held() -> set[tuple[str, str]]:
        return {(row["bronze_table"], row["member_sha256"]) for row in spark.table(target).collect()}

    results["a_load_without_a_dated_table_makes_no_period_table"] = store(["copy_scores"]) == 0 and not spark.catalog.tableExists(target)
    results["period_rows_are_stored"] = store(["svi", "sahie"], *rows("svi", "a", "b"), *rows("sahie", "c")) == 3 and held() == {
        ("svi", "a"),
        ("svi", "b"),
        ("sahie", "c"),
    }
    first = spark.table(target).collect()[0]
    results["a_missing_period_is_null"] = first["period_start"] is None and first["release_label"] is None
    snapshot = bronze.latest_snapshot(spark, "bronze", file_periods.TABLE)
    unchanged = store(["svi", "sahie"], *rows("sahie", "c"), *rows("svi", "b", "a"))
    results["equal_period_rows_make_no_snapshot"] = unchanged == 0 and bronze.latest_snapshot(spark, "bronze", file_periods.TABLE) == snapshot
    store(["svi"], *rows("svi", "d"))
    results["only_the_rows_of_the_selected_table_are_replaced"] = held() == {("svi", "d"), ("sahie", "c")}
    bronze.drop_removed(spark, ["svi"], "bronze")
    results["a_removed_table_loses_its_period_rows"] = held() == {("sahie", "c")}
    return results


def removed_table_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """A removed table is dropped with its dictionary and side rows; a table that left the scope is not. Nothing else changes [257] to [260]."""
    from scripts.lakehouse import dictionary

    results: dict[str, bool] = {}
    store(
        storage,
        "x/removal",
        "docs",
        "RM__a",
        [(None, "drop_me.csv", csv_bytes(["A"], [["1"]])), (None, "keep_me.csv", csv_bytes(["A"], [["2"]])), (None, "left_me.csv", csv_bytes(["A"], [["3"]]))],
    )
    drop = {"table": "removal_drop", "group": "rm", "collection": "x/removal", "member_pattern": "^drop_me\\.csv$", "format": "csv"}
    keep = {"table": "removal_keep", "group": "rm", "collection": "x/removal", "member_pattern": "^keep_me\\.csv$", "format": "csv"}
    left = {"table": "removal_left", "group": "rm", "collection": "x/removal", "member_pattern": "^left_me\\.csv$", "format": "csv"}
    loaded = ["removal_drop", "removal_keep", "removal_left"]
    both = bronze.load_table_map(table_map(root / "removal_both.json", [drop, keep, left]))
    inputs, unselected = bronze.discover(storage, BUCKET, both, loaded)
    bronze.load_objects(spark, inputs, storage, "bronze", scratch)
    bronze.write_copies(spark, "bronze", loaded, inputs, unselected)
    dictionary.build(spark, both, loaded, "bronze")
    kept_only = bronze.load_table_map(table_map(root / "removal_kept.json", [keep]))
    listed = root / "removed_tables.json"
    listed.write_text(json.dumps({"version": 1, "tables": [{"table": "removal_drop", "reason": "synthetic", "decision": "synthetic"}]}))

    def side_tables(name: str) -> dict[str, int]:
        return {side: spark.table(f"bronze.{side}").where(f"table_name = '{name}'").count() for side in ("column_map", "stored_copies")}

    # [258] A listed table still in the map, a bad name or a repeat is refused before anything is dropped.
    results["removed_table_still_mapped_refused"] = expect_error(lambda: bronze.load_removed(listed, both), "still in the table map")
    bad = root / "removed_bad.json"
    bad.write_text(json.dumps({"version": 1, "tables": [{"table": "x; DROP", "reason": "r", "decision": "d"}]}))
    results["removed_table_bad_name_refused"] = expect_error(lambda: bronze.load_removed(bad, kept_only), "identifier")
    twice = root / "removed_twice.json"
    twice.write_text(json.dumps({"version": 1, "tables": [{"table": "removal_drop", "reason": "r", "decision": "d"}] * 2}))
    results["removed_table_repeat_refused"] = expect_error(lambda: bronze.load_removed(twice, kept_only), "twice")
    before_keep, before_left = side_tables("removal_keep"), side_tables("removal_left")
    # A table that left the scope is out of the map and off the removed list: no load writes it and no drop touches it.
    left_list = root / "bronze_leaving_scope.json"
    left_list.write_text(json.dumps({"version": 1, "tables": [{"table": "removal_left", "collection": "x/removal"}]}))
    leaving_names = bronze.load_leaving(left_list, kept_only, bronze.load_removed(listed, kept_only))
    results["leaving_table_is_read_from_the_record"] = leaving_names == ["removal_left"]
    results["leaving_table_still_mapped_refused"] = expect_error(lambda: bronze.load_leaving(left_list, both), "still in the table map")
    results["leaving_table_on_removed_list_refused"] = expect_error(lambda: bronze.load_leaving(left_list, kept_only, ["removal_left"]), "kept")
    for label, entries, message in (
        ("bad_name", [{"table": "x; DROP"}], "identifier"),
        ("repeat", [{"table": "removal_left"}] * 2, "twice"),
    ):
        broken = root / f"leaving_{label}.json"
        broken.write_text(json.dumps({"version": 1, "tables": entries}))
        results[f"leaving_table_{label}_refused"] = expect_error(partial(bronze.load_leaving, broken, kept_only), message)
    # [257] The table, its dictionary and its side rows go.
    outcome = bronze.drop_removed(spark, bronze.load_removed(listed, kept_only), "bronze")
    results["removed_table_dropped"] = (
        outcome == {"removal_drop": "dropped"}
        and not spark.catalog.tableExists("bronze.removal_drop")
        and not spark.catalog.tableExists(f"{dictionary.NAMESPACE}.removal_drop")
        and side_tables("removal_drop") == {"column_map": 0, "stored_copies": 0}
    )
    # [260] Every other table keeps its rows, dictionary and side rows.
    results["other_tables_untouched"] = (
        spark.table("bronze.removal_keep").count() == 1
        and spark.catalog.tableExists(f"{dictionary.NAMESPACE}.removal_keep")
        and side_tables("removal_keep") == before_keep
        and before_keep["column_map"] > 0
    )
    # A table that left the scope keeps its rows, dictionary and side rows when the removed tables are dropped.
    results["leaving_table_not_dropped"] = (
        outcome == {"removal_drop": "dropped"}
        and spark.table("bronze.removal_left").count() == 1
        and spark.catalog.tableExists(f"{dictionary.NAMESPACE}.removal_left")
        and side_tables("removal_left") == before_left
        and before_left["column_map"] > 0
    )
    # [259] A rerun reports the table as absent and changes nothing.
    results["removed_table_rerun_absent"] = bronze.drop_removed(spark, bronze.load_removed(listed, kept_only), "bronze") == {"removal_drop": "absent"}
    return results


def atomic_metadata_scenarios(spark: Any, root: Path, storage: FakeStorage) -> dict[str, bool]:
    """Publish complete metadata, reject partial generations and preserve a pinned historical reader."""
    collection = "cms/atomic_metadata"
    payload = b"synthetic\nvalue\n"
    table = {"table": "atomic_files", "collection": collection, "member_pattern": r"\.csv$", "format": "csv"}
    config = bronze.load_table_map(table_map(root / "atomic_metadata.json", [table]))
    first = store(storage, collection, "first", "first_capture", [(["first.csv"], "first.csv", payload)])
    first_key = first + "/manifest.json"
    first_version = next(version for key, version in storage.objects if key == first_key)
    physical = json.loads(storage.get(BUCKET, first_key, first_version))["objects"][0]["object"]
    names = ["atomic_files"]
    inputs, excluded = bronze.discover(storage, BUCKET, config, names)
    original = stamped(bronze_metadata.build(names, inputs, excluded, [], names))
    namespace = "metadata_atomic"
    bronze_metadata.publish(spark, namespace, original)
    table_name = namespace + ".file_metadata"
    refs_sql = "SELECT snapshot_id FROM metadata_atomic.file_metadata.refs WHERE name = 'main'"
    snapshot = spark.sql(refs_sql).collect()[0]["snapshot_id"]
    bronze_metadata.publish(spark, namespace, original)
    same_snapshot = spark.sql(refs_sql).collect()[0]["snapshot_id"]
    results = {"metadata_republish_is_idempotent": snapshot == same_snapshot}
    second = store(storage, collection, "second", "later_capture_2", [(["second.csv"], "second.csv", payload)], release="2026-04-01")
    key = second + "/manifest.json"
    version = next(version for found, version in storage.objects if found == key)
    manifest = json.loads(storage.get(BUCKET, key, version))
    manifest["objects"][0]["object"] = physical
    del storage.objects[(key, version)]
    storage.put(key, json.dumps(manifest).encode())
    canonical_keys = {(row["table_name"], row["sha256"]): row["_object_key"] for row in original if row["kind"] == "object"}
    canonical_observations = {(row["table_name"], row["sha256"]): row["observation_id"] for row in original if row["kind"] == "object"}
    unfrozen, _ = bronze.discover(storage, BUCKET, config, names)
    results["failing_first_unfrozen_discovery_changes_canonical_key"] = unfrozen[0]["object_key"] < original[0]["canonical_object_key"]
    inputs, excluded = bronze.discover(storage, BUCKET, config, names, canonical_keys=canonical_keys, canonical_observations=canonical_observations)
    updated = stamped(bronze_metadata.build(names, inputs, excluded, original, names))
    bronze_metadata.publish(spark, namespace, updated)
    pinned = {row["generation"] for row in bronze_metadata.read(spark, namespace, int(snapshot))}
    current = bronze_metadata.read(spark, namespace)
    published_snapshot = spark.sql(refs_sql).collect()[0]["snapshot_id"]
    missing_kind = [dict(row) for row in updated if row["kind"] == "observation"]
    for row in missing_kind:
        row["generation_row_count"] = len(missing_kind)
        row["generation_object_count"] = 0
    missing_kind_digest = bronze_metadata.generation_digest(missing_kind)
    for row in missing_kind:
        row["generation"] = missing_kind_digest
    for name, invalid, reason in (
        ("partial_generation_is_never_published", updated[:-1], "partial"),
        ("generation_missing_kind_fails_closed", missing_kind, "both object and observation"),
    ):
        try:
            bronze_metadata.publish(spark, namespace, invalid)
        except bronze_metadata.MetadataError as error:
            results[name] = reason in str(error) and spark.sql(refs_sql).collect()[0]["snapshot_id"] == published_snapshot
        else:
            results[name] = False
    results["pinned_metadata_reader_excludes_later_generation"] = (
        pinned == {original[0]["generation"]} and {row["generation"] for row in current} == {updated[0]["generation"]} and len(current) == 3
    )
    results["metadata_preserves_bootstrap_canonical_key"] = results["failing_first_unfrozen_discovery_changes_canonical_key"] and all(
        row["canonical_object_key"] == original[0]["canonical_object_key"] for row in current
    )
    results["metadata_preserves_observation_dates_and_names"] = {row["publication_date"] for row in current if row["kind"] == "observation"} == {
        "2026-01-01",
        "2026-04-01",
    }
    index = root / "bootstrap.json"
    digest = bronze_metadata.write_bootstrap(current, index)
    results["bootstrap_export_is_write_once_and_repeatable"] = (
        digest == bronze_metadata.write_bootstrap(current, index) and hashlib.sha256(index.read_bytes()).hexdigest() == digest
    )
    from pyspark.sql.functions import lit

    for name, bad_rows in (
        ("partial_generation", updated[:-1]),
        ("missing_kind", [row for row in updated if row["kind"] == "observation"]),
        ("idempotent_republish", updated),
    ):
        bad_namespace = "metadata_mutant_" + name
        bronze_metadata.publish(spark, bad_namespace, updated)
        before_snapshot = bronze_metadata.snapshot(spark, bad_namespace)
        spark.createDataFrame([tuple(row[field] for field in bronze_metadata.FIELDS) for row in bad_rows], bronze_metadata.SCHEMA).writeTo(
            bad_namespace + ".file_metadata"
        ).overwrite(lit(True))
        after_snapshot = bronze_metadata.snapshot(spark, bad_namespace)
        results["failing_first_" + name + "_unsafe_writer_changes_snapshot"] = before_snapshot != after_snapshot
        visible = [row.asDict() for row in spark.table(bad_namespace + ".file_metadata").collect()]
        results["failing_first_" + name + "_unguarded_reader_sees_rows"] = sorted(json.dumps(row, sort_keys=True) for row in visible) == sorted(
            json.dumps(row, sort_keys=True) for row in bad_rows
        )
    weak_reader = {row["generation"] for row in spark.table(table_name).collect()}
    results["failing_first_unpinned_reader_sees_later_generation"] = weak_reader != {original[0]["generation"]}
    results.update(metadata_commit_scenarios(spark, original, updated))
    return results


def metadata_commit_scenarios(spark: Any, original: list[dict], updated: list[dict]) -> dict[str, bool]:
    """Exercise two real Iceberg writers, stale publication and a native commit rejection; no S3 is involved.

    Failure modes: lost concurrent generation, stale resurrection, indefinite rendezvous, wrong rejection cause and
    a failed Iceberg commit changing the published head. Unsafe native overwrites supply the failing-first controls.
    """
    from pyspark.sql.functions import lit

    def branch(base: list[dict], suffix: str) -> list[dict]:
        rows = [dict(row) for row in base]
        seed = next(row for row in rows if row["kind"] == "observation")
        rows.append({**seed, "observation_id": suffix, "manifest_key": suffix + "/manifest.json", "loaded": False})
        for row in rows:
            row["generation_row_count"] = len(rows)
        digest = bronze_metadata.generation_digest(rows)
        for row in rows:
            row["generation"] = digest
        bronze_metadata.validate(rows)
        return rows

    def content(rows: list[dict]) -> list[str]:
        return sorted(json.dumps(row, sort_keys=True) for row in rows)

    left, right = branch(original, "publisher_left"), branch(original, "publisher_right")
    namespace = "metadata_two_publishers"
    bronze_metadata.publish(spark, namespace, original)
    barrier = threading.Barrier(2, timeout=30)
    reader = bronze_metadata.read
    outcomes: dict[str, str] = {}

    def rendezvous(session: Any, selected: str, snapshot_id: int | None = None) -> list[dict]:
        rows = reader(session, selected, snapshot_id)
        if selected == namespace:
            barrier.wait()
        return rows

    def writer(name: str, rows: list[dict]) -> None:
        session = spark.newSession()
        session.sparkContext.setJobGroup(name, "synthetic metadata publisher", interruptOnCancel=True)
        try:
            bronze_metadata.publish(session, namespace, rows)
            outcomes[name] = "committed"
        except Exception as error:
            outcomes[name] = (
                "conflict" if any(word in str(error).lower() for word in ("conflict", "validationexception", "commitfailed")) else type(error).__name__
            )
        finally:
            session.sparkContext.setLocalProperty("spark.jobGroup.id", None)

    workers = [threading.Thread(target=writer, args=(name, rows), daemon=True) for name, rows in (("left", left), ("right", right))]
    try:
        with patch.object(bronze_metadata, "read", rendezvous):
            for worker in workers:
                worker.start()
            for worker in workers:
                worker.join(timeout=120)
            if any(worker.is_alive() for worker in workers):
                raise TimeoutError("metadata publishers exceeded the 240-second join deadline")
    finally:
        barrier.abort()
        for name in ("left", "right"):
            spark.sparkContext.cancelJobGroup(name)
        for worker in workers:
            worker.join(timeout=10)
        if any(worker.is_alive() for worker in workers):
            raise TimeoutError("metadata publisher did not stop after cancellation")
    visible = reader(spark, namespace)
    results = {
        "two_publishers_have_one_commit_and_one_native_conflict": sorted(outcomes.values()) == ["committed", "conflict"],
        "concurrent_reader_sees_one_whole_generation": content(visible) in (content(left), content(right)),
    }
    unsafe_namespace = "metadata_two_unsafe_publishers"
    bronze_metadata.publish(spark, unsafe_namespace, original)
    for rows in (left, right):
        spark.createDataFrame([tuple(row[field] for field in bronze_metadata.FIELDS) for row in rows], bronze_metadata.SCHEMA).writeTo(
            unsafe_namespace + ".file_metadata"
        ).overwrite(lit(True))
    results["failing_first_unconditional_publishers_lose_left_observation"] = content(reader(spark, unsafe_namespace)) == content(right)
    stale_namespace = "metadata_stale_writer"
    bronze_metadata.publish(spark, stale_namespace, original)
    bronze_metadata.publish(spark, stale_namespace, updated)
    before = bronze_metadata.snapshot(spark, stale_namespace)
    try:
        bronze_metadata.publish(spark, stale_namespace, left)
    except bronze_metadata.MetadataError as error:
        results["stale_writer_refused_before_commit"] = "loses or changes" in str(error) and bronze_metadata.snapshot(spark, stale_namespace) == before
    else:
        results["stale_writer_refused_before_commit"] = False
    results["stale_writer_preserves_newer_observations"] = content(reader(spark, stale_namespace)) == content(updated)
    with patch.object(bronze_metadata, "validate_successor", lambda _old, _new, _leaving=(): None):
        bronze_metadata.publish(spark, stale_namespace, left)
    results["failing_first_unguarded_stale_writer_loses_newer_generation"] = content(reader(spark, stale_namespace)) == content(left)

    failure_namespace = "metadata_failed_commit"
    bronze_metadata.publish(spark, failure_namespace, original)
    before = bronze_metadata.snapshot(spark, failure_namespace)
    frame_factory = spark.createDataFrame

    class FailedBaseFrame:
        """Delegate to the real writer, changing only its validation base to an absent snapshot."""

        def __init__(self, frame: Any) -> None:
            self.frame = frame

        def writeTo(self, table: str) -> Any:
            writer = self.frame.writeTo(table)

            class Commit:
                def option(self, name: str, value: Any) -> Any:
                    writer.option(name, "-1" if name == "validate-from-snapshot-id" else value)
                    return self

                def overwrite(self, condition: Any) -> None:
                    writer.overwrite(condition)

            return Commit()

    try:
        with patch.object(spark, "createDataFrame", lambda *args: FailedBaseFrame(frame_factory(*args))):
            bronze_metadata.publish(spark, failure_namespace, left)
    except Exception as error:
        results["native_failed_commit_keeps_previous_snapshot"] = (
            "snapshot" in str(error).lower() and "-1" in str(error) and bronze_metadata.snapshot(spark, failure_namespace) == before
        )
    else:
        results["native_failed_commit_keeps_previous_snapshot"] = False
    results["native_failed_commit_keeps_previous_generation_bytes"] = content(reader(spark, failure_namespace)) == content(original)
    spark.createDataFrame([tuple(row[field] for field in bronze_metadata.FIELDS) for row in left], bronze_metadata.SCHEMA).writeTo(
        failure_namespace + ".file_metadata"
    ).overwrite(lit(True))
    results["failing_first_unconditional_writer_changes_failed_commit_snapshot"] = bronze_metadata.snapshot(spark, failure_namespace) != before
    return results


# The timed stages of a load that writes no preamble.
REPAIR_STAGES = (
    *("download", "hash", "parse", "schema", "count", "commit_column_map", "commit_table", "table_counts", "commit_stored_copies"),
    *("checks", "dictionaries", "commit_file_periods", "commit_metadata"),
)


def bootstrap_repair_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """Repair missing synthetic files through bronze.main while retaining an untouched native table."""
    from scripts.lakehouse import session

    namespace = "bootstrap_repair"
    names = ["repair_first", "repair_second", "retained"]
    storage = FakeStorage()
    tables = []
    for name in names:
        collection = "synthetic/" + name
        tables.append({"table": name, "collection": collection, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]})
        members: list[tuple[list[str] | None, str, bytes]] = [(["data.csv"], "data.csv", csv_bytes(["value"], [[name]]))]
        if name == "repair_first":
            members.append((["missing.csv"], "missing.csv", csv_bytes(["value"], [["missing"]])))
        store(storage, collection, name, "capture", members)
    config = {"namespace": namespace, "tables": tables}
    inputs, _excluded = bronze.discover(storage, BUCKET, config, names)
    retained = [item for item in inputs if item["table"] == "retained"]
    bronze.load_objects(spark, retained, storage, namespace, root / "retained")
    preloaded = [item for item in inputs if item["table"] == "repair_first" and item["file_name"] == "data.csv"]
    bronze.load_objects(spark, preloaded, storage, namespace, root / "preloaded")
    before_repair = spark.table(f"{namespace}.repair_first").collect()
    retained_refs = "SELECT snapshot_id FROM bootstrap_repair.retained.refs WHERE name = 'main'"
    retained_snapshot = spark.sql(retained_refs).collect()[0]["snapshot_id"]
    deployment = root / "repair_deployment.json"
    deployment.write_text(json.dumps({"data_bucket_name": BUCKET}))
    report_root = root / "repair_report"
    original_stop = spark.stop
    codes: list[int] = []
    with (
        patch.object(session, "spark_session", lambda *_args, **_kwargs: spark),
        patch.object(session, "job_memory", lambda: "synthetic"),
        patch.object(spark, "stop", lambda: None),
        patch.object(bronze, "DEPLOYMENT", deployment),
        patch.object(bronze, "REPORT_ROOT", report_root),
        patch.object(bronze, "SCRATCH", root / "repair_scratch"),
        patch.object(bronze, "S3Storage", lambda *, task_role=False: storage),
        patch.object(bronze, "load_table_map", lambda: config),
        patch.object(person_fields, "check_tables", lambda _tables: None),
        patch.object(bronze, "load_retired", bronze.RetiredObjects),
        patch.object(sys, "argv", ["bronze", "--bootstrap-all", "--repair-tables", "repair_first,repair_second"]),
    ):
        before_downloads = len(storage.downloads)
        codes.append(bronze.main())
        first_metadata = bronze_metadata.snapshot(spark, namespace)
        first_rows = bronze_metadata.read(spark, namespace)
        first = {name: spark.table(f"{namespace}.{name}").orderBy("_object_key", "_row_number").collect() for name in names}
        codes.append(bronze.main())
        repeat = {name: spark.table(f"{namespace}.{name}").orderBy("_object_key", "_row_number").collect() for name in names}
        loaded_paths = storage.downloads[before_downloads:]
    rows = bronze_metadata.read(spark, namespace)
    reports = [json.loads(path.read_text()) for path in report_root.glob("report_*.json")]
    expected_keys = {item["object_key"] for item in inputs if item["table"] != "retained"}

    def content(generation: list[dict[str, Any]]) -> list[str]:
        return sorted(json.dumps({key: value for key, value in row.items() if key != "load_generation"}, sort_keys=True, default=str) for row in generation)

    first_loads, repeat_loads = bronze_metadata.table_loads(first_rows), bronze_metadata.table_loads(rows)
    return {
        "native_bootstrap_repair_creates_first_full_generation": codes == [0, 0]
        and {row["table_name"] for row in rows} == set(names)
        and first_metadata is not None,
        "native_bootstrap_repair_loads_only_named_objects": len(loaded_paths) == 6 and {path.stem for path in loaded_paths} == expected_keys,
        "native_bootstrap_repair_adds_missing_file_without_losing_or_duplicating_rows": len(before_repair) == 1
        and before_repair[0]["value"] == "repair_first"
        and len(first["repair_first"]) == 2
        and {row["_object_key"] for row in first["repair_first"]} == {item["object_key"] for item in inputs if item["table"] == "repair_first"}
        and sorted(row["value"] for row in first["repair_first"]) == ["missing", "repair_first"],
        "native_bootstrap_repair_preserves_untouched_snapshot": spark.sql(retained_refs).collect()[0]["snapshot_id"] == retained_snapshot,
        # A repeated repair rewrites the copies of the repaired tables under its own load generation, so its metadata names that generation (silver refuses
        # copies that the metadata does not name) and keeps every other field of the first repair's metadata.
        "native_bootstrap_repair_repeat_has_equal_rows_and_metadata": first == repeat
        and content(rows) == content(first_rows)
        and all(repeat_loads.get(name) not in (None, first_loads.get(name)) for name in ("repair_first", "repair_second")),
        "native_bootstrap_repair_checks_all_tables": bool(reports)
        and all(set(report["checks"]) == set(names) and report["passed"] and not report["pruned"] for report in reports),
        "bronze_report_holds_the_seconds_of_each_stage": bool(reports)
        and all(
            set(report.get("stage_seconds", {})) == set(REPAIR_STAGES)
            and all(seconds >= 0 for seconds in report["stage_seconds"].values())
            and report["stage_seconds"]["commit_table"] > 0
            for report in reports
        ),
        "native_bootstrap_repair_dictionary_scope": all(set(report["dictionaries"]) == set(names[:2]) for report in reports),
        "native_bootstrap_repair_restores_session_stop": spark.stop == original_stop,
    }


LEFT_ENVELOPE = {"generation", "generation_row_count", "generation_object_count"}
SETUP_LOAD = "e" * 32  # the load generation of a scenario's setup, which writes its copies and publishes its metadata without bronze.main


def stamped(rows: list[dict[str, Any]], load: str = SETUP_LOAD) -> list[dict[str, Any]]:
    """A generation as a load attempt publishes it: every row names the attempt's load generation (publish refuses a row that names none)."""
    return [{**row, "load_generation": load} for row in rows]


def silver_guards_pass(copies: list[dict[str, Any]], metadata: list[dict[str, Any]], tables: list[str]) -> bool:
    """Whether silver's two load-generation guards (``require_copy_counts`` and ``assert_file_metadata_generation``) accept the stored copies and the file
    metadata rows of a build that reads ``tables``: every loaded copy carries its counts, the metadata rows of each table name one load generation and
    every copy of a table names that one. The rule is the SQL's (a test compares the two over the states a failed or partial load leaves); the pinned
    snapshots and the completeness of the generation are not read here: a scenario's loads publish through ``bronze.main``, which validates both."""
    for table in tables:
        stamps = {row["load_generation"] for row in metadata if row["table_name"] == table}
        named = sum(row["table_name"] == table for row in metadata) == sum(
            row["table_name"] == table and row["load_generation"] is not None for row in metadata
        )
        load = next(iter(stamps)) if len(stamps) == 1 and named else None
        if stamps and load is None:
            return False
        for copy in (row for row in copies if row["table_name"] == table):
            if copy["loaded"] and None in (copy["row_count"], copy["checksum_count"], copy["counted_snapshot"]):
                return False
            if copy["generation"] is None or copy["generation"] != load:
                return False
    return True


def publish_legacy(spark: Any, namespace: str, rows: list[dict[str, Any]]) -> None:
    """Write ``rows`` as the first metadata generation of ``namespace`` the way a load before load generations left it: the table has no load generation
    column, so no row names one. Only a scenario's setup writes it so; publish refuses such rows, and adds the column to such a table first."""
    bronze_metadata.validate(rows)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    fields = [field for field in bronze_metadata.FIELDS if field != "load_generation"]
    schema = ", ".join(column for column in bronze_metadata.SCHEMA.split(", ") if column.split()[0] in fields)
    frame = spark.createDataFrame([tuple(row[field] for field in fields) for row in rows], schema)
    frame.writeTo(f"{namespace}.{bronze_metadata.TABLE}").using("iceberg").tableProperty("format-version", "2").create()


def left_scope_record(root: Path, label: str, names: list[str]) -> Path:
    """Write a synthetic record of the tables that left the bronze scope."""
    record = root / f"{label}_leaving_scope.json"
    record.write_text(json.dumps({"version": 1, "tables": [{"table": name, "collection": "synthetic/" + name} for name in names]}))
    return record


def leaving_scope_run(
    spark: Any, root: Path, label: str, storage: FakeStorage, config: dict[str, Any], leaving: list[str], tokens: list[str]
) -> tuple[int, dict[str, Any]]:
    """Run ``bronze.main`` on the real Spark session with the synthetic storage, table map and leaving record; return its exit code and its report."""
    from scripts.lakehouse import session

    deployment = root / f"{label}_deployment.json"
    deployment.write_text(json.dumps({"data_bucket_name": BUCKET}))
    report_root = root / f"{label}_report"
    with (
        patch.object(session, "spark_session", lambda *_args, **_kwargs: spark),
        patch.object(session, "job_memory", lambda: "synthetic"),
        patch.object(spark, "stop", lambda: None),
        patch.object(bronze, "DEPLOYMENT", deployment),
        patch.object(bronze, "REPORT_ROOT", report_root),
        patch.object(bronze, "SCRATCH", root / f"{label}_scratch"),
        patch.object(bronze, "LEAVING", left_scope_record(root, label, leaving)),
        patch.object(bronze, "S3Storage", lambda *, task_role=False: storage),
        patch.object(bronze, "load_table_map", lambda: config),
        patch.object(person_fields, "check_tables", lambda _tables: None),
        patch.object(bronze, "load_retired", bronze.RetiredObjects),
        patch.object(sys, "argv", ["bronze", *tokens]),
    ):
        code = bronze.main()
    reports = sorted(report_root.glob("report_*.json"))
    return code, json.loads(reports[-1].read_text()) if reports else {}


def leaving_scope_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """A table that left the bronze scope keeps its data, dictionary, side rows and stored copies through bronze.main, and its metadata rows leave the
    generation: a new retained capture loaded from a catalog published before load generations (one load upgrades it), and a first publication over a
    shared checksum."""
    namespace = "leaving_scope"
    storage = FakeStorage()
    tables: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]}
        for name in ("scope_kept", "scope_gone")
    ]
    names = [table["table"] for table in tables]
    for name in names:
        # Each table has its own snapshot ID: the column map and the object partitions are keyed by the object key, which comes from the snapshot ID and member.
        store(storage, "synthetic/" + name, name, f"capture_{name}", [(None, "data.csv", csv_bytes(["value"], [[name]]))])
    both = {"namespace": namespace, "tables": tables}
    inputs, excluded = bronze.discover(storage, BUCKET, both, names)
    bronze.load_objects(spark, inputs, storage, namespace, root / "leaving_scope_first_scratch")
    bronze.write_copies(spark, namespace, names, inputs, excluded)
    dictionary.build(spark, both, names, namespace)
    publish_legacy(spark, namespace, bronze_metadata.build(names, inputs, excluded, [], names))

    def frozen(rows: list[Any]) -> list[str]:
        return sorted(json.dumps(row.asDict(True) if hasattr(row, "asDict") else row, sort_keys=True, default=str) for row in rows)

    def held(name: str) -> dict[str, Any]:
        side = {kind: frozen(spark.table(f"{namespace}.{kind}").where(f"table_name = '{name}'").collect()) for kind in ("column_map", "stored_copies")}
        metadata = [
            {key: value for key, value in row.items() if key not in LEFT_ENVELOPE}
            for row in bronze_metadata.read(spark, namespace)
            if row["table_name"] == name
        ]
        return {
            "table": frozen(spark.table(f"{namespace}.{name}").collect()),
            "snapshot": bronze.latest_snapshot(spark, namespace, name),
            "dictionary": frozen(spark.table(f"{dictionary.NAMESPACE}.{name}").collect()),
            "dictionary_snapshot": bronze.latest_snapshot(spark, dictionary.NAMESPACE, name),
            "metadata": frozen(metadata),
            **side,
        }

    gone_before, kept_before = held("scope_gone"), held("scope_kept")
    store(storage, "synthetic/scope_kept", "scope_kept", "capture_two", [(None, "more.csv", csv_bytes(["value"], [["later"]]))], release="2026-02-01")
    retained = {"namespace": namespace, "tables": tables[:1]}
    code, report = leaving_scope_run(spark, root, "leaving_scope_load", storage, retained, ["scope_gone"], ["--tables", "scope_kept"])
    gone_after, kept_after = held("scope_gone"), held("scope_kept")
    results = {
        "leaving_scope_both_tables_hold_side_table_rows_before_the_switch": all(
            held_rows["column_map"] and held_rows["stored_copies"] for held_rows in (gone_before, kept_before)
        ),
        "leaving_scope_new_retained_capture_publishes": code == 0
        and len(kept_after["table"]) == len(kept_before["table"]) + 1
        and kept_after["snapshot"] != kept_before["snapshot"]
        and len(kept_after["metadata"]) > len(kept_before["metadata"]),
        "leaving_scope_table_rows_and_snapshot_unchanged": gone_after["table"] == gone_before["table"] != []
        and gone_after["snapshot"] == gone_before["snapshot"],
        "leaving_scope_dictionary_rows_and_snapshot_unchanged": gone_after["dictionary"] == gone_before["dictionary"] != []
        and gone_after["dictionary_snapshot"] == gone_before["dictionary_snapshot"],
        "leaving_scope_side_table_rows_unchanged": gone_after["column_map"] == gone_before["column_map"] != []
        and gone_after["stored_copies"] == gone_before["stored_copies"],
        "leaving_scope_metadata_rows_leave_the_generation": gone_before["metadata"] != [] and gone_after["metadata"] == [],
        "leaving_scope_legacy_catalog_upgrades_in_one_load": code == 0
        and {row["table_name"] for row in bronze_metadata.read(spark, namespace)} == {"scope_kept"}
        and {row["load_generation"] for row in bronze_metadata.read(spark, namespace)}
        == {row["generation"] for row in spark.table(f"{namespace}.stored_copies").where("table_name = 'scope_kept'").collect()}
        and None not in {row["load_generation"] for row in bronze_metadata.read(spark, namespace)},
        "leaving_scope_report_names_only_the_retained_table": set(report.get("checks", {})) == {"scope_kept"}
        and set(report.get("snapshots", {})) == {"scope_kept"}
        and set(report.get("dictionaries", {})) == {"scope_kept"},
    }
    # A reviewed checksum group spans the boundary: the retained owner and the aliases of a table that left the scope share one file's checksum.
    shared = csv_bytes(["value"], [["shared"]])
    pair: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]}
        for name in ("bound_kept", "bound_gone")
    ]
    for table in pair:
        store(storage, table["collection"], table["table"], "capture", [(None, "data.csv", shared)])
    items, _unselected = bronze.discover(storage, BUCKET, {"namespace": "leaving_boundary", "tables": pair}, ["bound_kept", "bound_gone"])
    owner = next(item for item in items if item["table"] == "bound_kept")
    fields = ("table_name", "observation_id", "_object_key", "s3_key", "s3_version_id", "byte_count", "manifest_key", "manifest_version_id")
    group = {
        "sha256": owner["sha256"],
        "owner_table": "bound_kept",
        "canonical_observation_id": owner["observation_id"],
        "observations": [
            {"logical_id" if field == "_object_key" else field: row[field] for field in fields}
            for item in (owner, *(item for item in items if item["table"] == "bound_gone"))
            for row in [bronze_metadata.observation(item, False)]
        ],
    }
    ownership = root / "leaving_boundary_ownership.json"
    ownership.write_text(json.dumps({"schema_version": 1, "groups": [group]}))
    with patch.object(bronze_metadata, "BOOTSTRAP_OWNERSHIP", ownership):
        code, report = leaving_scope_run(
            spark,
            root,
            "leaving_boundary",
            storage,
            {"namespace": "leaving_boundary", "tables": pair[:1]},
            ["bound_gone"],
            ["--bootstrap-all", "--repair-tables", "bound_kept"],
        )
    published = bronze_metadata.read(spark, "leaving_boundary")
    results["leaving_scope_first_publication_over_a_shared_checksum"] = (
        code == 0
        and {row["table_name"] for row in published} == {"bound_kept"}
        and sum(row["kind"] == "object" for row in published) == 1
        and not spark.catalog.tableExists("leaving_boundary.bound_gone")
        and spark.table("leaving_boundary.bound_kept").count() == 1
    )
    return results


def complete(storage: FakeStorage, base: str) -> None:
    """Store the completion record of the raw capture under ``base`` that ``store`` made, as the capture writer does: it names every file of its manifest."""

    def stored(name: str) -> dict[str, Any]:
        key, version = next(identity for identity in storage.objects if identity[0] == f"{base}/{name}")
        data = storage.objects[(key, version)]
        return {"key": key, "version_id": version, "sha256": hashlib.sha256(data).hexdigest(), "byte_count": len(data)}

    reference = stored("manifest.json")
    entries = [entry for entry in json.loads(storage.objects[(reference["key"], reference["version_id"])])["objects"] if entry["role"] != "capture_receipt"]
    files = [{"role": entry["role"], **{name: value for name, value in entry["object"].items() if name != "bucket"}} for entry in entries]
    data_objects = [{**item, "stored_file_name": item["key"].rsplit("/", 1)[-1]} for item in files if item["role"] == "data"]
    triples = sorted(["data", item["stored_file_name"], item["sha256"]] for item in data_objects)
    unit, payload = (hashlib.sha256(completion_record.canonical(value)).hexdigest() for value in (base, triples))
    record = {
        "kind": completion_record.KIND,
        "schema_version": completion_record.SCHEMA_VERSION,
        "unit_key": unit,
        "payload_sha256": payload,
        "collection": "/".join(base.split("/")[1:3]),
        "source_id": "SYNTHETIC",
        "mode": "direct",
        "run_id": "bronze_aaaaaaaa",
        "code_sha256": "c" * 64,
        "bundle_sha256": "d" * 64,
        "retrieved_at_utc": "2026-11-01T10:00:00Z",
        "receipt": stored("receipt.json"),
        "manifests": [reference],
        "data_objects": data_objects,
        "other_objects": [item for item in files if item["role"] != "data"],
    }
    storage.put(f"raw/{completion_record.UNITS_FOLDER}{unit}/{payload}.json", completion_record.canonical(record) + b"\n")


RAW_ONLY_FORMATS = ("csv", "text_lines", "sheet_rows", "pdf_rows", "docx_rows", "csv_rows", "json_variables")


def raw_only_bucket(root: Path) -> tuple[FakeStorage, dict[str, Any]]:
    """A bucket that holds one recorded raw capture for a table of each format that a synthetic file can be written for, and its table map. No writer makes a
    SAS file here. The CSV table has the fixed counts of another bucket."""
    storage = FakeStorage()
    workbook = root / "raw_only.xlsx"
    write_workbook(workbook)
    files = {
        "csv": ("rows.csv", csv_bytes(["value"], [["one"], ["two"]])),
        "text_lines": ("lines.txt", b"one\ntwo\n"),
        "sheet_rows": ("book.xlsx", workbook.read_bytes()),
        "pdf_rows": ("dictionary.pdf", pdf_document(EDITION_NEW)),
        "docx_rows": ("report.docx", docx_bytes(DOCX_BODY)),
        "csv_rows": ("shells.csv", csv_bytes(["Name", "Label"], [["GEO_ID", "Geography"]])),
        "json_variables": ("group.json", json.dumps(GROUP_JSON).encode()),
    }
    tables: list[dict[str, Any]] = []
    for name in RAW_ONLY_FORMATS:
        complete(storage, store(storage, f"raw/synthetic/{name}", name, f"capture_{name}", [(None, *files[name])]))
        tables.append({"table": f"raw_{name}", "collection": f"synthetic/{name}", "format": name, "dataset_ids": [name]})
    tables[0] |= {"expected_distinct_files": 30, "expected_distinct_rows": 5000}
    (root / bronze.RAW_READ.name).write_text("[]")
    with patch.dict(os.environ, {READ_RAW_VARIABLE: "true"}):
        return storage, bronze.load_table_map(table_map(root / "raw_only.json", tables))


def raw_only_check(spark: Any, config: dict[str, Any]) -> dict[str, Any]:
    """``bronze.verify`` of the CSV table of the new bucket against the one file it holds, as a run that read its collection from raw/ alone."""
    (file,) = spark.table("raw_only.raw_csv").select("_object_key", "_member_sha256").distinct().collect()
    inputs = [{"table": "raw_csv", "object_key": file["_object_key"], "sha256": file["_member_sha256"]}]
    return bronze.verify(spark, {**config, bronze.WITHOUT_HISTORY: ["synthetic/csv"]}, inputs, "raw_only")["raw_csv"]


def lost_rows_scenario(spark: Any, root: Path) -> dict[str, bool]:
    """A write that keeps fewer rows of a file than the file holds, with its last row lost: the load names the table and writes no copies row for it. After a
    good load and a repair that loses the row, no load that does not read the file again accepts the short table: a retry, a metadata-only bootstrap and a
    copies-only run refuse it, a load of another table leaves its recorded count alone, and a repair restores the row."""
    from pyspark.sql.functions import col

    storage, namespace, name = FakeStorage(), "lost_rows", "lost_last_row"
    table: dict[str, Any] = {"table": name, "collection": f"synthetic/{name}", "format": "csv", "encodings": ["utf-8"], "roles": ["data"]}
    table["dataset_ids"] = [name]
    store(storage, table["collection"], name, "capture_lost", [(None, "data.csv", csv_bytes(["value"], [["one"], ["two"], ["three"]]))])
    other = {**table, "table": "lost_other", "collection": "synthetic/lost_other", "dataset_ids": ["lost_other"]}
    store(storage, other["collection"], "lost_other", "capture_other", [(None, "data.csv", csv_bytes(["value"], [["one"]]))])
    write = bronze.commit_batch

    def short(session: Any, target: str, staged: list[Any], *rest: Any) -> None:
        write(session, target, staged, *rest)
        session.table(f"{target}.{name}").where(col("_row_number") < 3).writeTo(f"{target}.{name}").overwritePartitions()

    config = {"namespace": namespace, "tables": [table]}
    errors = io.StringIO()
    with patch.object(bronze, "commit_batch", short), redirect_stderr(errors):
        lost, _ = leaving_scope_run(spark, root, "lost_rows_first", storage, config, [], ["--tables", name])
    held = spark.table(f"{namespace}.{name}").count()
    whole, report = leaving_scope_run(spark, root, "lost_rows_retry", storage, config, [], ["--tables", name])
    whole_rows = spark.table(f"{namespace}.{name}").count()
    both = {"namespace": namespace, "tables": [table, other]}
    names = f"{name},lost_other"
    published, _ = leaving_scope_run(spark, root, "lost_rows_both", storage, both, [], ["--tables", names])
    repair = ["--bootstrap-all", "--repair-tables", name]

    def recorded() -> int:
        return int(spark.table(f"{namespace}.stored_copies").where(col("table_name") == name).collect()[0]["row_count"])

    with patch.object(bronze, "commit_batch", short), redirect_stderr(io.StringIO()):
        broken, _ = leaving_scope_run(spark, root, "lost_rows_repair", storage, both, [], repair)
    short_rows = spark.table(f"{namespace}.{name}").count()
    refused = {}
    for label, tokens in {"retry": ["--tables", names], "bootstrap": ["--bootstrap-all"], "copies": ["--copies-only", "--tables", names]}.items():
        said = io.StringIO()
        with redirect_stderr(said):
            code, _ = leaving_scope_run(spark, root, f"lost_rows_{label}", storage, both, [], tokens)
        refused[label] = code == 1 and f"{name} (1 file)" in said.getvalue() and f"--repair-tables {name}" in said.getvalue() and recorded() == 3
    elsewhere, _ = leaving_scope_run(spark, root, "lost_rows_elsewhere", storage, both, [], ["--tables", "lost_other"])
    stale, recorded_before = not bronze.counts_recorded(spark, namespace, [name]), recorded()
    repaired, _ = leaving_scope_run(spark, root, "lost_rows_repaired", storage, both, [], repair)
    settled, _ = leaving_scope_run(spark, root, "lost_rows_settled", storage, both, [], ["--tables", names])
    restored = recorded() == spark.table(f"{namespace}.{name}").count() == 3
    # A reader that found fewer rows of the file recorded them: the repair reads the file again, so its own count replaces the recorded one.
    spark.sql("UPDATE lost_rows.stored_copies SET row_count = 2 WHERE table_name = 'lost_last_row'")
    replaced, _ = leaving_scope_run(spark, root, "lost_rows_replaced", storage, both, [], repair)
    replaced_count = recorded()
    # Two tables with other recorded counts: the repair of one names both, with the tables left out, so the named command ends the refusals.
    spark.sql("UPDATE lost_rows.stored_copies SET row_count = row_count + 1")
    absent = {**table, "table": "lost_absent", "collection": "synthetic/lost_absent", "dataset_ids": ["lost_absent"]}
    three, said = {"namespace": namespace, "tables": [table, other, absent]}, io.StringIO()
    left_out = ["--unsourced-tables", "lost_absent"]
    with redirect_stderr(said):
        one, _ = leaving_scope_run(spark, root, "lost_rows_one_of_two", storage, three, [], [*repair, *left_out])
    named = f"--bootstrap-all --repair-tables {name},lost_other --unsourced-tables lost_absent"
    ended, _ = leaving_scope_run(spark, root, "lost_rows_named", storage, three, [], named.split())
    return {
        **{
            f"a_short_table_after_a_failed_repair_is_refused_by_{label}": published == 0 and broken == 1 and short_rows == 2 and ok
            for label, ok in refused.items()
        },
        "a_load_of_another_table_keeps_the_recorded_count_so_silver_still_refuses_the_short_table": elsewhere == 0 and stale and recorded_before == 3,
        "a_repair_restores_the_lost_row_and_the_next_retry_passes": repaired == 0 and settled == 0 and restored,
        "a_repair_replaces_a_count_that_an_older_reader_recorded": replaced == 0 and replaced_count == 3,
        "the_repair_that_a_refusal_names_holds_every_table_it_needs": one == 1 and named in said.getvalue() and ended == 0 and recorded() == 3,
        "a_write_that_loses_the_last_row_of_a_file_is_refused": lost == 1
        and held == 2
        and f"{name}: the table holds 2 rows of the loaded files, which hold 3" in errors.getvalue(),
        "the_retry_after_lost_rows_loads_the_whole_file": whole == 0 and report.get("loaded") == {name: {"objects": 1, "rows": 3}} and whole_rows == 3,
    }


def raw_only_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """A new bucket without history under its root: ``bronze.main`` decides once, loads every format from raw/ and refuses to switch roots later."""
    storage, config = raw_only_bucket(root)
    config["namespace"] = "raw_only"
    names = [table["table"] for table in config["tables"]]
    tokens = ["--tables", ",".join(names)]
    with patch.dict(os.environ, {READ_RAW_VARIABLE: "true", bronze.WITHOUT_HISTORY_VARIABLE: "true"}):
        code, report = leaving_scope_run(spark, root, "raw_only_first", storage, config, [], tokens)
        checks = report.get("checks", {})
        rows = {name: spark.table(f"raw_only.{name}").count() if code == 0 else 0 for name in names}
        again, repeated = leaving_scope_run(spark, root, "raw_only_retry", storage, config, [], tokens)
        store(storage, "synthetic/csv", "csv", "capture_late", [(None, "rows.csv", csv_bytes(["value"], [["root"]]))])
        errors = io.StringIO()
        with redirect_stderr(errors):
            switched, _ = leaving_scope_run(spark, root, "raw_only_switched", storage, config, [], tokens)
        kept = spark.table("raw_only.raw_csv").count()
        whole = raw_only_check(spark, config)
        spark.sql("INSERT INTO raw_only.raw_csv SELECT * FROM raw_only.raw_csv")
        doubled = raw_only_check(spark, config)
    return {
        **lost_rows_scenario(spark, root),
        "raw_only_every_format_loads_and_passes_its_checks": code == 0 and set(checks) == set(names) and all(check["passed"] for check in checks.values()),
        "raw_only_every_table_holds_the_rows_its_load_wrote": all(rows.values())
        and rows["raw_csv"] == 2
        and rows == {name: report.get("loaded", {}).get(name, {}).get("rows") for name in names},
        "raw_only_report_names_the_collections_read_from_raw": report.get(bronze.WITHOUT_HISTORY) == sorted(table["collection"] for table in config["tables"]),
        "raw_only_fixed_counts_of_another_bucket_are_not_applied": checks.get("raw_csv", {}).get("distinct_files_match_expected") is True
        and "distinct_rows_match_expected" not in checks.get("raw_csv", {}),
        "raw_only_retry_loads_nothing": again == 0 and repeated.get("loaded") == {},
        "raw_only_root_history_that_appears_later_is_refused": switched == 1
        and "synthetic/csv: raw_csv was loaded from raw/" in errors.getvalue()
        and kept == 2,
        "raw_only_a_file_loaded_twice_is_refused": whole["passed"] is True
        and doubled["rows"] == 4
        and doubled["distinct_files_match_expected"] is True
        and doubled["file_rows_match_row_numbers"] is False
        and doubled["passed"] is False,
    }


def dictionary_lineage_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """The loader report names each dictionary that the load rebuilt, with the snapshot it describes and its own snapshot, through bronze.main. A retry that
    changes nothing says that it rebuilt none, a dictionary whose snapshot cannot be read after its rebuild is named as rebuilt with that failure and no
    snapshots, and a load whose dictionary rebuild fails leaves no report."""
    namespace = "dictionary_lineage"
    storage = FakeStorage()
    names = ["lineage_first", "lineage_second"]
    tables: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]} for name in names
    ]
    config = {"namespace": namespace, "tables": tables}
    for name in names:
        store(storage, "synthetic/" + name, name, f"capture_{name}", [(None, "data.csv", csv_bytes(["value"], [[name]]))])
    tokens = ["--tables", ",".join(names)]

    def expected(rebuilt: list[str]) -> dict[str, Any]:
        return {
            name: {
                "describes": str(bronze.latest_snapshot(spark, namespace, name)),
                "snapshot": str(bronze.latest_snapshot(spark, dictionary.NAMESPACE, name)),
                "glossary": False,
            }
            for name in rebuilt
        }

    def timed(found: dict[str, Any]) -> bool:
        times = [found.get("started_at"), found.get("completed_at")]
        parsed = [datetime.fromisoformat(value) for value in times if isinstance(value, str)]
        return len(parsed) == 2 and all(moment.utcoffset() is not None and not moment.utcoffset() for moment in parsed) and parsed[0] <= parsed[1]

    code, report = leaving_scope_run(spark, root, "dictionary_lineage_first", storage, config, [], tokens)
    found = report.get("dictionary_lineage", {})
    results = {
        "dictionary_lineage_names_each_rebuilt_dictionary_at_its_snapshots": code == 0 and found.get("tables") == expected(names),
        "dictionary_lineage_holds_the_two_utc_times_of_the_rebuild": code == 0 and timed(found),
    }
    code, report = leaving_scope_run(spark, root, "dictionary_lineage_retry", storage, config, [], tokens)
    found = report.get("dictionary_lineage", {})
    said = (found.get("rebuilt"), found.get("snapshot_failures"), found.get("tables"))
    results["dictionary_lineage_of_a_retry_that_changed_nothing_says_it_rebuilt_none"] = code == 0 and said == ([], {}, {})
    for name in names:
        store(storage, "synthetic/" + name, name, f"later_{name}", [(None, "more.csv", csv_bytes(["value"], [["later " + name]]))], release="2026-02-01")
    real_snapshot = bronze.latest_snapshot

    def unreadable(session: Any, space: str, name: str) -> Any:
        if (space, name) == (dictionary.NAMESPACE, names[1]):
            raise TimeoutError("synthetic catalog timeout")
        return real_snapshot(session, space, name)

    with patch.object(bronze, "latest_snapshot", unreadable):
        code, report = leaving_scope_run(spark, root, "dictionary_lineage_unreadable", storage, config, [], tokens)
    found = report.get("dictionary_lineage", {})
    said = (found.get("rebuilt"), found.get("snapshot_failures"), found.get("tables"))
    wanted = (names, {names[1]: "its snapshot cannot be read (TimeoutError)"}, expected(names[:1]))
    results["dictionary_lineage_names_a_rebuilt_dictionary_whose_snapshot_cannot_be_read"] = code == 0 and said == wanted
    for name in names:
        store(storage, "synthetic/" + name, name, f"last_{name}", [(None, "last.csv", csv_bytes(["value"], [["last " + name]]))], release="2026-03-01")
    with patch.object(dictionary, "replace_table", side_effect=bronze.BronzeError("synthetic rebuild failure")):
        code, report = leaving_scope_run(spark, root, "dictionary_lineage_failed", storage, config, [], tokens)
    results["dictionary_lineage_of_a_failed_rebuild_does_not_exist"] = code != 0 and report == {}
    return results


def partial_upgrade_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """A copies table without counts is upgraded by a run that selects one table: every loaded copy of the map is counted, and a counted table is left alone."""
    namespace = "partial_upgrade"
    storage = FakeStorage()
    tables: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]}
        for name in ("upgrade_selected", "upgrade_skipped")
    ]
    names = [table["table"] for table in tables]
    for name, rows in zip(names, ([["a"], ["b"]], [["c"]]), strict=True):
        store(storage, "synthetic/" + name, name, f"capture_{name}", [(None, "data.csv", csv_bytes(["value"], rows))])
    config = {"namespace": namespace, "tables": tables}
    inputs, excluded = bronze.discover(storage, BUCKET, config, names)
    bronze.load_objects(spark, inputs, storage, namespace, root / "partial_upgrade_scratch")
    bronze.write_copies(spark, namespace, names, inputs, excluded)
    dictionary.build(spark, config, names, namespace)
    publish_legacy(spark, namespace, bronze_metadata.build(names, inputs, excluded, [], names))
    # The sources then gain a capture the published metadata lacks, so the load that follows changes it (the sources differ from the catalog's generation).
    store(
        storage, "synthetic/upgrade_selected", "upgrade_selected", "capture_two", [(None, "more.csv", csv_bytes(["value"], [["later"]]))], release="2026-02-01"
    )
    newer, _unselected = bronze.discover(storage, BUCKET, config, names)
    sizes = {hashlib.sha256(csv_bytes(["value"], rows)).hexdigest(): len(rows) for rows in ([["a"], ["b"]], [["c"]], [["later"]])}
    wanted = {item["object_key"]: (item["table"], sizes[item["sha256"]]) for item in newer}
    # Metadata published before load generations: a load of one table would publish the other without one, so it is refused before it writes anything. The
    # refusal names the table and why and prints no command; the full table-map load that the Bronze runbook documents upgrades the catalog in one load, and
    # silver's two guards pass after it.
    heads = {name: bronze.latest_snapshot(spark, namespace, name) for name in [*names, "stored_copies", bronze_metadata.TABLE]}
    legacy_columns = spark.table(f"{namespace}.{bronze_metadata.TABLE}").columns
    refusal = io.StringIO()
    with redirect_stderr(refusal):
        code, _report = leaving_scope_run(spark, root, "partial_upgrade_legacy", storage, config, [], ["--tables", "upgrade_selected"])
    refused = refusal.getvalue()
    results = {
        "partial_upgrade_legacy_catalog_has_no_load_generation_column": "load_generation" not in legacy_columns,
        "partial_upgrade_sources_hold_a_capture_the_catalog_lacks": {item["object_key"] for item in newer} > {item["object_key"] for item in inputs},
        "partial_upgrade_legacy_partial_load_refused_before_any_write": code == 1
        and heads == {name: bronze.latest_snapshot(spark, namespace, name) for name in heads},
        "partial_upgrade_legacy_refusal_names_the_table_and_points_to_the_runbook": "upgrade_skipped: not selected by this load" in refused
        and bronze.RECOVERY_SECTION in refused
        and "--tables" not in refused
        and "--bootstrap-all" not in refused,
    }
    # The load the runbook documents for sources that hold a newer capture: every table of the map.
    code, _report = leaving_scope_run(spark, root, "partial_upgrade_full_map_load", storage, config, [], ["--tables", ",".join(names)])
    published = bronze_metadata.read(spark, namespace)
    copies = spark.table(f"{namespace}.stored_copies").collect()
    results["partial_upgrade_full_map_load_upgrades_a_legacy_catalog"] = (
        code == 0
        and "load_generation" in spark.table(f"{namespace}.{bronze_metadata.TABLE}").columns
        and None not in {row["load_generation"] for row in published}
        and len({row["load_generation"] for row in published}) == 1
        and {row["generation"] for row in copies} == {row["load_generation"] for row in published}
    )
    results["partial_upgrade_both_silver_guards_pass_after_the_documented_load"] = silver_guards_pass([row.asDict() for row in copies], published, names)

    def counted() -> dict[str, tuple[str, Any]]:
        loaded = spark.table(f"{namespace}.stored_copies").where("loaded").collect()
        return {row["_object_key"]: (row["table_name"], row["row_count"]) for row in loaded}

    # The copies table as an earlier loader left it: no count columns.
    for column in bronze.COUNT_COLUMNS:
        spark.sql(f"ALTER TABLE {namespace}.stored_copies DROP COLUMN {column}")
    legacy_columns = spark.table(f"{namespace}.stored_copies").columns
    code, report = leaving_scope_run(spark, root, "partial_upgrade_first", storage, config, [], ["--tables", "upgrade_selected"])
    results["partial_upgrade_run_passes_from_a_copies_table_without_counts"] = (
        code == 0 and not set(bronze.COUNT_COLUMNS) & set(legacy_columns) and report["passed"]
    )
    results["partial_upgrade_counts_every_table_not_only_the_selected_one"] = counted() == wanted
    count_tables = bronze.object_counts
    counting: list[tuple[list[str], float]] = []

    def watched(session: Any, space: str, tables: Any) -> Any:
        """The real counts, with the tables and the seconds of each read."""
        chosen, began = sorted(tables), time.monotonic()
        try:
            return count_tables(session, space, chosen)
        finally:
            if chosen:
                counting.append((chosen, time.monotonic() - began))

    def counts_timed(found: dict[str, Any], reads: list[list[str]]) -> bool:
        """The load read the counts of exactly these tables, and the seconds in its report hold every one of those reads."""
        spent = [seconds for _tables, seconds in counting]
        return [tables for tables, _seconds in counting] == reads and found["stage_seconds"].get("table_counts", 0) >= sum(spent) - min(spent) / 2

    # A table that is uncounted although the selected table is counted, as a failed earlier upgrade leaves it: the next run counts it and writes no other row.
    spark.sql("UPDATE partial_upgrade.stored_copies SET row_count = NULL, checksum_count = NULL WHERE table_name = 'upgrade_skipped'")
    selected_rows = sorted(
        json.dumps(row.asDict(), sort_keys=True) for row in spark.table(f"{namespace}.stored_copies").where("table_name = 'upgrade_selected'").collect()
    )
    with patch.object(bronze, "object_counts", watched):
        code, report = leaving_scope_run(spark, root, "partial_upgrade_second", storage, config, [], ["--tables", "upgrade_selected"])
    results["partial_upgrade_report_times_the_counts_of_a_table_it_did_not_load"] = code == 0 and counts_timed(
        report, [["upgrade_selected"], ["upgrade_skipped"]]
    )
    results["partial_upgrade_report_times_the_copies_of_a_table_it_did_not_load"] = report["stage_seconds"].get("commit_stored_copies", 0) > 0
    results["partial_upgrade_counts_an_uncounted_table_on_an_unchanged_retry"] = code == 0 and counted() == wanted
    results["partial_upgrade_leaves_the_selected_rows_as_they_were"] = selected_rows == sorted(
        json.dumps(row.asDict(), sort_keys=True) for row in spark.table(f"{namespace}.stored_copies").where("table_name = 'upgrade_selected'").collect()
    )
    # Every copy is counted now: a retry writes nothing to the copies table.
    snapshot = bronze.latest_snapshot(spark, namespace, "stored_copies")
    counting.clear()
    with patch.object(bronze, "object_counts", watched):
        code, report = leaving_scope_run(spark, root, "partial_upgrade_third", storage, config, [], ["--tables", "upgrade_selected"])
    results["partial_upgrade_unchanged_retry_reports_the_seconds_of_its_counts"] = code == 0 and counts_timed(report, [["upgrade_selected"]])
    results["partial_upgrade_counted_retry_writes_nothing"] = code == 0 and bronze.latest_snapshot(spark, namespace, "stored_copies") == snapshot
    # Rows of an object that no input selects: a run without a load removes them, and the seconds of those commits have the names of the load's commits.
    left_over = next({**item, "object_key": "f" * 32} for item in newer if item["table"] == "upgrade_selected")
    bronze.load_objects(spark, [left_over], storage, namespace, root / "partial_upgrade_scratch")
    code, report = leaving_scope_run(spark, root, "partial_upgrade_prune", storage, config, [], ["--tables", "upgrade_selected", "--copies-only"])
    spent = report.get("stage_seconds", {})
    results["partial_upgrade_report_times_the_commits_that_remove_rows"] = (
        code == 0
        and report["pruned"] == {"upgrade_selected": 1}
        and "download" not in spent
        and all(spent.get(stage, 0) > 0 for stage in ("commit_table", "commit_column_map"))
    )
    return results


def schema_stage_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """Every statement that creates a table or adds a column in a load is in the seconds of the ``schema`` stage and in no other stage."""
    namespace = "schema_stage"
    storage = FakeStorage()
    store(storage, "cms/schema_stage", "noted", "snap_s", [(None, "noted.csv", b"Note\r\n" + csv_bytes(["Code"], [["a"]]))])
    table = batch_table("noted", "cms/schema_stage", preamble={"header_pattern": "^Code"}, roles=["data"])
    config = {"namespace": namespace, "tables": [table]}
    statements: list[tuple[str, float]] = []
    writes: dict[str, tuple[float, float]] = {}
    run_statement = spark.sql

    def watched_statement(text: str, *args: Any, **kwargs: Any) -> Any:
        began = time.monotonic()
        try:
            return run_statement(text, *args, **kwargs)
        finally:
            if found := re.match(r"(CREATE|ALTER) TABLE (?:IF NOT EXISTS )?(\S+)", text):
                statements.append((f"{found[1]} {found[2].removeprefix(f'{namespace}.')}", time.monotonic() - began))

    def watched_write(stage: str, write: Callable[..., Any]) -> Callable[..., Any]:
        """The real write, with its seconds and the seconds of the schema statements in it."""

        def call(*args: Any, **kwargs: Any) -> Any:
            first, began = len(statements), time.monotonic()
            try:
                return write(*args, **kwargs)
            finally:
                writes[stage] = (time.monotonic() - began, sum(seconds for _name, seconds in statements[first:]))

        return call

    def load(label: str) -> tuple[bool, list[str], bool, bool]:
        """Whether the run passed, its schema statements, whether the ``schema`` stage holds them all and whether no second is in two stages."""
        statements.clear()
        writes.clear()
        copies, publish = watched_write("commit_stored_copies", bronze.write_copies), watched_write("commit_metadata", bronze_metadata.publish)
        began = time.monotonic()
        with patch.object(spark, "sql", watched_statement), patch.object(bronze, "write_copies", copies), patch.object(bronze_metadata, "publish", publish):
            code, report = leaving_scope_run(spark, root, label, storage, config, [], ["--tables", "noted"])
        elapsed = time.monotonic() - began
        spent = report.get("stage_seconds", {})
        rounding = 0.002
        held = spent.get("schema", 0) >= sum(seconds for _name, seconds in statements) - rounding
        once = sum(spent.values()) <= elapsed + rounding and all(spent[stage] <= whole - schema + rounding for stage, (whole, schema) in writes.items())
        return code == 0, [name for name, _seconds in statements], held, bool(writes) and once

    passed, made, held, once = load("schema_stage_created")
    results = {
        "schema_stage_holds_every_table_that_a_load_creates": passed
        and sorted(made) == ["ALTER noted", "CREATE column_map", "CREATE file_preambles", "CREATE noted", "CREATE stored_copies"]
        and held,
        "schema_stage_of_created_tables_counts_no_second_twice": once,
    }
    for column in bronze.ADDED_TYPES:
        spark.sql(f"ALTER TABLE {namespace}.stored_copies DROP COLUMN {column}")
    spark.sql(f"ALTER TABLE {namespace}.{bronze_metadata.TABLE} DROP COLUMN load_generation")
    passed, made, held, once = load("schema_stage_upgraded")
    results["schema_stage_holds_every_column_that_a_load_adds"] = (
        passed and [name for name in made if name.startswith("ALTER")] == ["ALTER stored_copies", f"ALTER {bronze_metadata.TABLE}"] and held
    )
    results["schema_stage_of_added_columns_counts_no_second_twice"] = once
    spark.sql(f"ALTER TABLE {namespace}.stored_copies DROP COLUMN generation")
    statements.clear()
    spent = bronze.StageSeconds()
    with patch.object(spark, "sql", watched_statement):
        bronze.backfill_counts(spark, namespace, ["noted"], {}, None, spent)
    results["schema_stage_holds_the_column_that_a_count_of_another_table_adds"] = [name for name, _seconds in statements] == [
        "ALTER stored_copies"
    ] and spent.get("schema", 0) >= statements[0][1]
    return results


def uncounted_copy_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """One predicate says which copies are uncounted, and a retry for a table with no bronze table writes nothing new."""
    namespace = "uncounted_copies"
    storage = FakeStorage()
    tables: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]}
        for name in ("counted_table", "absent_table")
    ]
    names = [table["table"] for table in tables]
    for name, rows in zip(names, ([["a"], ["b"]], [["c"]]), strict=True):
        store(storage, "synthetic/" + name, name, f"capture_{name}", [(None, "data.csv", csv_bytes(["value"], rows))])
    config = {"namespace": namespace, "tables": tables}
    inputs, excluded = bronze.discover(storage, BUCKET, config, names)
    bronze.load_objects(spark, [item for item in inputs if item["table"] == "counted_table"], storage, namespace, root / "uncounted_copies_scratch")
    bronze.write_copies(spark, namespace, names, inputs, excluded)

    def counted_rows() -> set[tuple[Any, Any]]:
        return {
            (row["row_count"], row["checksum_count"])
            for row in spark.table(f"{namespace}.stored_copies").where("table_name = 'counted_table' AND loaded").collect()
        }

    # A copy that has its rows but not its file checksums is uncounted like one that has neither: the check and the backfill both say so.
    spark.sql("UPDATE uncounted_copies.stored_copies SET checksum_count = NULL WHERE table_name = 'counted_table'")
    results = {"a_copy_with_rows_and_no_checksum_count_is_not_counted": not bronze.counts_recorded(spark, namespace, ["counted_table"])}
    written = bronze.backfill_counts(spark, namespace, ["counted_table"], {})
    results["a_copy_with_rows_and_no_checksum_count_is_backfilled"] = (
        written == 1 and counted_rows() == {(2, 1)} and bronze.counts_recorded(spark, namespace, ["counted_table"])
    )
    # A table with no bronze table has no counts to obtain: it is written once, so silver names it, and a retry makes no new copies snapshot.
    first = bronze.latest_snapshot(spark, namespace, "stored_copies")
    bronze.write_copies(spark, namespace, ["absent_table"], inputs, excluded)
    bronze.backfill_counts(spark, namespace, names, {})
    results["a_retry_for_a_table_without_a_bronze_table_writes_no_snapshot"] = bronze.latest_snapshot(spark, namespace, "stored_copies") == first
    results["a_table_without_a_bronze_table_leaves_the_copies_table_recorded_for_an_unchanged_retry"] = bronze.counts_recorded(spark, namespace, names)
    absent = spark.table(f"{namespace}.stored_copies").where("table_name = 'absent_table'").collect()
    results["a_table_without_a_bronze_table_stays_uncounted_for_silver_to_name"] = bool(absent) and all(
        row["loaded"] and row["row_count"] is None and row["checksum_count"] is None for row in absent
    )
    results.update(interrupted_rewrite_scenarios(spark, namespace, counted_rows))
    results.update(generation_stamp_scenarios(spark, namespace, names))
    return results


def rewrite_table(spark: Any, target: str, rows: list[Any] | None = None) -> None:
    """Commit a table's own rows again: its snapshot changes and its rows do not, as when a load writes the same file and stops before the copies."""
    frame = spark.table(target)
    spark.createDataFrame(frame.collect() if rows is None else rows, frame.schema).writeTo(target).overwritePartitions()


def generation_stamp_scenarios(spark: Any, namespace: str, names: list[str]) -> dict[str, bool]:
    """The backfill counts the copies of a table whose counts are missing or of another snapshot, and stamps only those rows with the load generation of
    the attempt that counts them, which that attempt publishes only for the tables it wrote and verified: every other table's copies keep their counts and
    the load generation of the load that wrote them, so a recount never makes another table readable. A backfill with nothing to count writes no snapshot.
    """
    attempt = "d" * 32

    def stamped() -> set[tuple[Any, Any]]:
        return {(row["table_name"], row["generation"]) for row in spark.table(f"{namespace}.stored_copies").collect()}

    before, first = stamped(), bronze.latest_snapshot(spark, namespace, "stored_copies")
    written = bronze.backfill_counts(spark, namespace, names, {}, attempt)
    results = {
        "a_backfill_with_nothing_to_count_writes_no_snapshot_and_stamps_nothing": written == 0
        and bronze.latest_snapshot(spark, namespace, "stored_copies") == first
        and stamped() == before
    }
    rewrite_table(spark, f"{namespace}.counted_table")
    written = bronze.backfill_counts(spark, namespace, names, {}, attempt)
    after = stamped()
    results["the_backfill_stamps_only_the_copies_of_the_table_it_counts"] = (
        written > 0
        and {generation for table, generation in after if table == "counted_table"} == {attempt}
        and {pair for pair in after if pair[0] != "counted_table"} == {pair for pair in before if pair[0] != "counted_table"} != set()
    )
    second = bronze.latest_snapshot(spark, namespace, "stored_copies")
    bronze.backfill_counts(spark, namespace, names, {}, attempt)
    results["a_retry_of_the_backfill_writes_no_copies_snapshot"] = bronze.latest_snapshot(spark, namespace, "stored_copies") == second
    return results


def interrupted_rewrite_scenarios(spark: Any, namespace: str, counted_rows: Callable[[], set[tuple[Any, Any]]]) -> dict[str, bool]:
    """A load stopped between a table's rewrite and the copies write leaves the counts of the snapshot before the rewrite: they name that snapshot, so the
    copies table is not counted for an unchanged retry and the next load counts the table again at its new snapshot."""

    def counted_snapshots() -> set[Any]:
        return {row["counted_snapshot"] for row in spark.table(f"{namespace}.stored_copies").where("table_name = 'counted_table' AND loaded").collect()}

    before = bronze.main_snapshot(spark, namespace, "counted_table")
    named_before = counted_snapshots()
    # The counts are read at the snapshot that they name, not at the head: a commit after the snapshot is looked up leaves them as they were at it.
    frame = spark.table(f"{namespace}.counted_table")
    rows = frame.collect()
    spark.createDataFrame(rows[:1], frame.schema).writeTo(f"{namespace}.counted_table").append()
    head = bronze.object_counts(spark, namespace, ["counted_table"])["counted_table"]
    with patch.object(bronze, "main_snapshot", return_value=before):
        pinned = bronze.object_counts(spark, namespace, ["counted_table"])["counted_table"]
    rewrite_table(spark, f"{namespace}.counted_table", rows)
    after = bronze.main_snapshot(spark, namespace, "counted_table")
    results = {
        "counts_name_the_main_snapshot_they_were_taken_at": named_before == {before} and before is not None,
        "an_interrupted_rewrite_leaves_counts_that_are_not_recorded_for_a_retry": after != before
        and not bronze.counts_recorded(spark, namespace, ["counted_table"])
        and counted_rows() == {(2, 1)},
    }
    results["counts_are_read_at_the_snapshot_they_name"] = (
        isinstance(pinned, bronze.TableCounts) and pinned.snapshot == before and set(pinned.values()) == {(2, 1)} and set(head.values()) == {(3, 1)}
    )
    written = bronze.backfill_counts(spark, namespace, ["counted_table"], {})
    results["the_next_load_counts_the_rewritten_table_at_its_new_snapshot"] = (
        written == 1 and counted_rows() == {(2, 1)} and counted_snapshots() == {after} and bronze.counts_recorded(spark, namespace, ["counted_table"])
    )
    return results


def empty_copies_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """An identical empty copies write makes no snapshot, and the first one and the one that clears stale rows still do."""
    namespace = "empty_copies"
    storage = FakeStorage()
    tables: list[dict[str, Any]] = [
        {"table": name, "collection": "synthetic/" + name, "format": "csv", "encodings": ["utf-8"], "roles": ["data"], "dataset_ids": [name]}
        for name in ("held_table", "empty_table")
    ]
    names = [table["table"] for table in tables]
    store(storage, "synthetic/held_table", "held_table", "capture_held", [(None, "data.csv", csv_bytes(["value"], [["a"], ["b"]]))])
    config = {"namespace": namespace, "tables": tables}
    inputs, excluded = bronze.discover(storage, BUCKET, config, ["held_table"])
    bronze.load_objects(spark, inputs, storage, namespace, root / "empty_copies_scratch")

    def snapshots() -> list[int]:
        return sorted(int(row["snapshot_id"]) for row in spark.table(f"{namespace}.stored_copies.snapshots").collect())

    def held_rows() -> int:
        return spark.table(f"{namespace}.stored_copies").where("table_name = 'held_table'").count()

    # No copy for a table, and no copies table yet: the write still makes the table and its first snapshot, which the run's pin needs.
    written = bronze.write_copies(spark, namespace, ["empty_table"], [], [])
    first = snapshots()
    results = {"empty_copies_first_write_makes_the_initial_snapshot": written == 0 and len(first) == 1}
    bronze.write_copies(spark, namespace, ["empty_table"], [], [])
    results["empty_copies_identical_write_makes_no_snapshot"] = snapshots() == first
    bronze.write_copies(spark, namespace, ["empty_table", "held_table"], inputs, excluded)
    held = snapshots()
    results["empty_copies_write_with_copies_makes_a_snapshot_and_the_rows"] = len(held) == len(first) + 1 and held_rows() == len(inputs) > 0
    # Rows that no copy backs any more are cleared by the empty write, and only the empty table's partition stays untouched.
    bronze.write_copies(spark, namespace, names, [], [])
    cleared = snapshots()
    results["empty_copies_write_over_stale_rows_clears_them"] = held_rows() == 0 and len(cleared) == len(held) + 1
    bronze.write_copies(spark, namespace, names, [], [])
    results["empty_copies_identical_write_after_the_clearing_makes_no_snapshot"] = snapshots() == cleared
    return results


PERSON_KEY = base64.urlsafe_b64encode(hashlib.sha256(b"synthetic bronze e2e person key").digest()).decode()
PERSON_TABLE = "cms_hospital_owners"
DROPPED_HEADERS = frozenset({"FIRST NAME - OWNER", "MIDDLE NAME - OWNER", "LAST NAME - OWNER", "TITLE - OWNER"})
PERSON_DROPPED = ("first_name_owner", "middle_name_owner", "last_name_owner", "title_owner")
PERSON_NAME = re.compile(r"fixturegiven\s+(fixturemiddle\s+)?fixturesurname", re.IGNORECASE)


def person_key(_version: str) -> str:
    """The synthetic pseudonym key reader for the person-field scenario."""
    return PERSON_KEY


def owner_csv_row(header: list[str], kind: str, **cells: str) -> list[str]:
    """One synthetic version 2 CMS owners row in the published header order."""
    base = {"ENROLLMENT ID": "E-1", "ASSOCIATE ID": "A-1", "TYPE - OWNER": kind, "PERCENTAGE OWNERSHIP": "25", "STATE - OWNER": "ZZ", **cells}
    return [base.get(column, "") for column in header]


def person_field_scenarios(spark: Any, root: Path, storage: FakeStorage, scratch: Path) -> dict[str, bool]:
    """A synthetic version 2 CMS owners file with protected person fields reaches Iceberg; a rerun gives the same table and no collected full name remains."""
    header = cms_owners_contract.HEADERS["v2"]
    people = {"FIRST NAME - OWNER": "Fixturegiven", "MIDDLE NAME - OWNER": "Fixturemiddle", "LAST NAME - OWNER": "Fixturesurname"}
    rows = [
        owner_csv_row(header, "I", **{"ASSOCIATE ID - OWNER": "0123456789", "ADDRESS LINE 1 - OWNER": "11 Nowhere Lane", **people}),
        owner_csv_row(header, "O", **{"ASSOCIATE ID - OWNER": "B-777", "ORGANIZATION NAME": "Fixturegiven Fixturemiddle Fixturesurname Clinic"}),
        owner_csv_row(header, "O", **{"ASSOCIATE ID - OWNER": "B-778", "ORGANIZATION NAME": "FIXTUREGIVEN FIXTURESURNAME'S CLINIC"}),
        owner_csv_row(header, "O", **{"ASSOCIATE ID - OWNER": "B-779", "ORGANIZATION NAME": "Unrelated Clinic"}),
    ]
    store(storage, "cms/person_fields", "cms_owners", "snap_p1", [(None, "owners.csv", csv_bytes(header, rows))])
    owners = {
        "table": PERSON_TABLE,
        "group": "persons",
        "collection": "cms/person_fields",
        "dataset_ids": ["cms_owners"],
        "format": "csv",
        "encodings": ["utf-8", "cp1252"],
    }
    inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "persons.json", [owners])), [PERSON_TABLE])
    summary = bronze.load_objects(spark, inputs, storage, "bronze", scratch, person_key)

    def table() -> list[Any]:
        return spark.table(f"bronze.{PERSON_TABLE}").orderBy("_row_number").collect()

    def snapshot() -> list[str]:
        return sorted(json.dumps(row.asDict(), sort_keys=True, default=str) for row in table())

    first, loaded = snapshot(), table()
    mapped = spark.table("bronze.column_map").where(f"table_name = '{PERSON_TABLE}'").collect()
    names = [row["organization_name"] for row in loaded]
    results = {
        "person_cms_rows_reach_iceberg": len(loaded) == len(rows) and summary[PERSON_TABLE]["rows"] == len(rows),
        "person_cms_organization_name_holds_no_collected_full_name": names == ["", "[REDACTED]", "[REDACTED]", "Unrelated Clinic"]
        and not any(PERSON_NAME.search(json.dumps(row.asDict(), default=str)) for row in loaded),
        "person_cms_scrubs_exactly_the_two_collected_forms": summary[PERSON_TABLE].get("person_cells_scrubbed") == 2,
        "person_cms_direct_identifiers_absent_from_the_table": not set(PERSON_DROPPED) & set(spark.table(f"bronze.{PERSON_TABLE}").columns)
        and not any(fragment in json.dumps(row.asDict(), default=str) for row in loaded for fragment in ("Fixturegiven", "0123456789", "Nowhere")),
        "person_cms_pseudonyms_only_on_the_individual_row": [bool(row["owner_person_pseudonym"]) for row in loaded] == [True, False, False, False]
        and all(re.fullmatch("v1:[0-9a-f]{64}", row["owner_person_pseudonym"]) for row in loaded[:1]),
        "person_cms_column_map_omits_dropped_headers": not DROPPED_HEADERS & {row["original_header"] for row in mapped},
    }
    bronze.load_objects(spark, inputs, storage, "bronze", scratch, person_key)
    results["person_cms_rerun_gives_the_same_table"] = snapshot() == first and len(table()) == len(rows)
    return results


# The three-file person table, its column map and its preambles, as a load file by file writes them: rows and the SHA-256 of the sorted rows.
GOLDEN_ROWS = {
    PERSON_TABLE: (6, "5f16713c283d50917ebb0a5965f664d73dc52a606b9c3efe6ec9745495cb491c"),
    "column_map": (100, "0a58effe5497bc3c844ec36c3988207823040a74ede8104fd3a92ad3040f16cc"),
    "file_preambles": (2, "2d8ab66125f5be36a793101cdfa53dbe40b771a8b4bac3c9e88665c87a6f6bad"),
}
SIDE_TABLES = ("column_map", "file_preambles")


def store_owner_files(storage: FakeStorage, collection: str) -> None:
    """Store three files of the person table: two header layouts, and a preamble before the header of the second file only."""
    names = {"FIRST NAME - OWNER": "Fixturegiven", "MIDDLE NAME - OWNER": "Fixturemiddle", "LAST NAME - OWNER": "Fixturesurname"}
    for number, (layout, preamble) in enumerate((("v1", b""), ("v2", b"Synthetic owners file\r\n\r\n"), ("v1", b"")), 1):
        header = cms_owners_contract.HEADERS[layout]
        rows = [
            owner_csv_row(header, "I", **{"ENROLLMENT ID": f"E-{number}", "ASSOCIATE ID - OWNER": f"012345678{number}", **names}),
            owner_csv_row(header, "O", **{"ENROLLMENT ID": f"E-{number}", "ASSOCIATE ID - OWNER": f"B-{number}", "ORGANIZATION NAME": f"Clinic {number}"}),
        ]
        store(storage, collection, "cms_owners", f"snap_o{number}", [(None, f"owners_{number}.csv", preamble + csv_bytes(header, rows))])


def was_empty(folder: Path) -> bool:
    """Remove the folder, which works only when it exists and holds nothing. The next load makes it again."""
    try:
        folder.rmdir()
    except OSError:
        return False
    return True


def batch_table(name: str, collection: str, **options: Any) -> dict[str, Any]:
    """The table map entry of one synthetic CSV table of the batch scenarios."""
    return {"table": name, "group": "batches", "collection": collection, "dataset_ids": [name], "format": "csv", "encodings": ["utf-8"], **options}


def batch_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """The files of a table load in batches: the rows of a load file by file, one commit per batch on each table, and nothing of a batch with a bad file."""
    results: dict[str, bool] = {}
    storage = FakeStorage()
    scratch = root / "batch_scratch"
    store_owner_files(storage, "cms/batch_owners")
    owners = batch_table(PERSON_TABLE, "cms/batch_owners", preamble={"header_pattern": "^ENROLLMENT ID,"}, dataset_ids=["cms_owners"])
    inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "batch_owners.json", [owners])), [PERSON_TABLE])

    def stored(namespace: str, table: str) -> list[str]:
        if not spark.catalog.tableExists(f"{namespace}.{table}"):
            return []
        return sorted(json.dumps(row.asDict(recursive=True), sort_keys=True, default=str) for row in spark.table(f"{namespace}.{table}").collect())

    def golden(namespace: str) -> dict[str, tuple[int, str]]:
        found = {table: stored(namespace, table) for table in GOLDEN_ROWS}
        return {table: (len(rows), hashlib.sha256("\n".join(rows).encode()).hexdigest()) for table, rows in found.items()}

    def commits(namespace: str, *tables: str) -> list[int]:
        return [spark.table(f"{namespace}.{table}.snapshots").count() if spark.catalog.tableExists(f"{namespace}.{table}") else 0 for table in tables]

    def replaced(item: dict[str, Any], data: bytes, **changes: Any) -> dict[str, Any]:
        """The same object key with other bytes, as a later capture of one file."""
        return {**item, "version_id": storage.put(item["key"], data), "sha256": hashlib.sha256(data).hexdigest(), "byte_count": len(data), **changes}

    everything = (PERSON_TABLE, *SIDE_TABLES)
    summary = bronze.load_objects(spark, inputs, storage, "batch_golden", scratch, person_key)
    found = golden("batch_golden")
    if found != GOLDEN_ROWS:
        sys.stdout.write(f"batch_golden holds {found}\n")
    results["batch_golden_rows_column_map_and_preambles"] = found == GOLDEN_ROWS and summary[PERSON_TABLE]["rows"] == 6
    results["batch_files_under_the_caps_make_one_commit_on_each_table"] = commits("batch_golden", *everything) == [1, 1, 1]
    with patch.object(bronze, "BATCH_FILES", 2):
        bronze.load_objects(spark, inputs, storage, "batch_pairs", scratch, person_key)
    results["batch_file_cap_splits_the_commits_and_keeps_the_rows"] = golden("batch_pairs") == found and commits("batch_pairs", *everything) == [2, 2, 2]
    sizes = [item["byte_count"] for item in inputs]
    with patch.object(bronze, "BATCH_BYTES", sizes[0] + sizes[1]):
        bronze.load_objects(spark, inputs, storage, "batch_bytes", scratch, person_key)
    with patch.object(bronze, "BATCH_BYTES", min(sizes) - 1):
        bronze.load_objects(spark, inputs, storage, "batch_large", scratch, person_key)
    results["batch_byte_cap_counts_source_bytes_and_a_larger_file_is_a_batch_alone"] = (
        golden("batch_bytes") == golden("batch_large") == found
        and commits("batch_bytes", PERSON_TABLE, "column_map") == [2, 2]
        and commits("batch_large", PERSON_TABLE, "column_map") == [3, 3]
    )

    # One bad file in the middle of a batch: no table gains a commit, no scratch file stays, and the message names the file.
    first, middle, last = inputs
    parse = bronze.parse_object

    def miscounted(session: Any, item: dict[str, Any], *args: Any) -> Any:
        frame, rows, *rest = parse(session, item, *args)
        return (frame, rows + (item is middle), *rest)

    unreviewed = csv_bytes(["ENROLLMENT ID", "FIRST NAME - OWNER"], [["E-9", "Fixturegiven"]])
    for label, bad, fragment in (
        ("wrong_checksum", {**middle, "sha256": "0" * 64}, "do not match the recorded SHA-256"),
        ("refused_person_field", replaced(middle, unreviewed), "person fields: "),
        ("wrong_row_count", middle, "a different row count"),
    ):
        before = commits("batch_golden", *everything)
        with patch.object(bronze, "parse_object", miscounted if label == "wrong_row_count" else parse):
            message = refusal(partial(bronze.load_objects, spark, [first, bad, last], storage, "batch_golden", scratch, person_key))
        results[f"batch_with_a_{label}_commits_nothing_and_names_the_file"] = (
            message.startswith(f"{PERSON_TABLE} {middle['snapshot_id']} {middle['file_name']}: ")
            and fragment in message
            and "Fixturegiven" not in message
            and commits("batch_golden", *everything) == before
            and golden("batch_golden") == found
        )
        results[f"batch_with_a_{label}_leaves_no_scratch_file"] = was_empty(scratch)

    # The table commit is the last of a batch: when it fails, the side rows are there and the next load replaces them.
    store(storage, "cms/batch_order", "ordered", "snap_r", [(None, "ordered.csv", b"Made by hand\r\n" + csv_bytes(["Code", "Score"], [["a", "x"]]))])
    ordered = batch_table("ordered", "cms/batch_order", preamble={"header_pattern": "^Code,"})
    ordered_inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "batch_order.json", [ordered])), ["ordered"])
    bronze.ensure_table(spark, "batch_order", "ordered")
    spark.sql("ALTER TABLE batch_order.ordered ADD COLUMNS (score INT)")
    message = refusal(partial(bronze.load_objects, spark, ordered_inputs, storage, "batch_order", scratch))
    results["batch_commits_the_side_rows_first_and_the_table_last"] = (
        message.startswith("ordered snap_r ordered.csv: ")
        and [len(stored("batch_order", name)) for name in SIDE_TABLES] == [2, 1]
        and commits("batch_order", "ordered") == [0]
    )
    spark.sql("ALTER TABLE batch_order.ordered DROP COLUMN score")
    bronze.load_objects(spark, ordered_inputs, storage, "batch_order", scratch)
    results["batch_load_after_a_stop_between_commits_replaces_the_side_rows"] = [len(stored("batch_order", name)) for name in ("ordered", *SIDE_TABLES)] == [
        1,
        2,
        1,
    ]

    # Tables whose files are not next to each other, a file without rows, a file that lost its preamble or header, and a repeated key.
    for table, snapshot, value in (("left", "snap_l", "l"), ("right", "snap_m", "m"), ("left", "snap_n", "n"), ("right", "snap_q", "q")):
        store(storage, f"cms/batch_{table}", table, snapshot, [(None, f"{value}.csv", b"Note\r\n" + csv_bytes(["Code"], [[value], [value * 2]]))])
    pair = [batch_table(name, f"cms/batch_{name}", preamble={"header_pattern": "^Code"}) for name in ("left", "right")]
    pair_inputs, _ = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "batch_pair.json", pair)), ["left", "right"])
    left, right = ([item for item in pair_inputs if item["table"] == name] for name in ("left", "right"))
    mixed = bronze.load_objects(spark, [right[0], left[0], right[1], left[1]], storage, "batch_mixed", scratch)
    results["batch_summary_keeps_its_counts_and_order_for_files_of_a_table_apart"] = list(mixed.items()) == [
        ("right", {"objects": 2, "rows": 4}),
        ("left", {"objects": 2, "rows": 4}),
    ]
    results["batch_files_of_a_table_apart_share_its_commit"] = commits("batch_mixed", "left", "right", "column_map") == [1, 1, 2]

    def codes(table: str) -> list[tuple[str, str]]:
        return sorted((row["_snapshot_id"], row["code"]) for row in spark.table(f"batch_mixed.{table}").collect())

    def side_rows(name: str, item: dict[str, Any]) -> int:
        return spark.table(f"batch_mixed.{name}").where(f"_object_key = '{item['object_key']}'").count()

    empty = replaced(left[0], b"Note\r\nCode\r\n")
    changed = replaced(left[1], b"Code\r\nnew\r\n")
    bronze.load_objects(spark, [empty, changed], storage, "batch_mixed", scratch)
    results["batch_replaces_only_the_partitions_of_its_files_with_rows"] = codes("left") == [("snap_l", "l"), ("snap_l", "ll"), ("snap_n", "new")] and codes(
        "right"
    ) == [("snap_m", "m"), ("snap_m", "mm"), ("snap_q", "q"), ("snap_q", "qq")]
    results["batch_clears_the_preamble_of_a_file_that_has_none_now"] = [side_rows("file_preambles", item) for item in (*left, *right)] == [1, 0, 1, 1]
    plain = {key: value for key, value in right[0].items() if key != "preamble"}
    bronze.load_objects(spark, [replaced(plain, b"no header\n", format="text_lines"), right[1]], storage, "batch_mixed", scratch)
    results["batch_keeps_the_side_rows_of_a_file_read_without_header_now"] = [side_rows(name, right[0]) for name in SIDE_TABLES] == [1, 1]
    repeated = [left[1], replaced(left[1], b"Code\r\nlater\r\n")]
    message = refusal(partial(bronze.load_objects, spark, repeated, storage, "batch_mixed", scratch))
    results["batch_repeated_object_key_keeps_the_later_file"] = message == "" and codes("left") == [("snap_l", "l"), ("snap_l", "ll"), ("snap_n", "later")]
    results["batch_scratch_folder_is_empty_after_every_load"] = was_empty(scratch)
    return results


def repetitive_workbook(text: str) -> bytes:
    """A small workbook whose rows file is many times its size: one long text in every row."""
    from openpyxl import Workbook

    workbook = Workbook()
    for _ in range(200):
        workbook.active.append([text * 1000])
    buffer = io.BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


@contextmanager
def scratch_peaks(scratch: Path) -> Iterator[list[tuple[int, int, int]]]:
    """The contents of the scratch folder just before each file leaves it: the objects with rows files, the bytes of those files and the bytes of all files.

    A file only grows until it is complete or given up, and it leaves the folder after that, so these are the largest contents."""
    seen: list[tuple[int, int, int]] = []
    unlink, replace = Path.unlink, os.replace

    def note(path: Path) -> None:
        if path.parent == scratch:
            sizes = {held.name: held.stat().st_size for held in scratch.iterdir()}
            rows = {name: size for name, size in sizes.items() if ".jsonl" in name}
            seen.append((len({name.split(".")[0] for name in rows}), sum(rows.values()), sum(sizes.values())))

    def watched_unlink(path: Path, missing_ok: bool = False) -> None:
        note(path)
        unlink(path, missing_ok=missing_ok)

    def watched_replace(source: Any, target: Any, **options: Any) -> None:
        note(Path(target))
        replace(source, target, **options)

    with patch.object(Path, "unlink", watched_unlink), patch.object(os, "replace", watched_replace):
        yield seen


def batch_expansion_scenarios(spark: Any, root: Path) -> dict[str, bool]:
    """Files whose rows files do not fit the cap together split into more batches: the same tables, and never more than the cap beside a second file."""
    storage = FakeStorage()
    scratch = root / "expansion_scratch"
    results: dict[str, bool] = {}
    stopped: list[str] = []

    def found(name: str, members: list[tuple[str, bytes]], **options: Any) -> list[dict[str, Any]]:
        """The inputs of a synthetic table with one file in each capture, in the order given."""
        for number, (file_name, data) in enumerate(members):
            store(storage, f"cms/batch_{name}", name, f"snap_{number}", [(None, file_name, data)])
        table = {key: value for key, value in batch_table(name, f"cms/batch_{name}", **options).items() if key != "encodings" or "encodings" in options}
        return bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / f"batch_{name}.json", [table])), [name])[0]

    def rows(namespace: str, table: str) -> list[str]:
        return sorted(json.dumps(row.asDict(recursive=True), sort_keys=True, default=str) for row in spark.table(f"{namespace}.{table}").collect())

    def commits(namespace: str, table: str) -> int:
        return spark.table(f"{namespace}.{table}.snapshots").count() if spark.catalog.tableExists(f"{namespace}.{table}") else 0

    def load(
        namespace: str, inputs: list[dict[str, Any]], cap: int = bronze.BATCH_ROWS_BYTES, keys: Any = None
    ) -> tuple[dict[str, dict[str, int]], int, list[tuple[int, int, int]]]:
        """Load under the cap; return the summary, the number of downloads and the contents of the scratch folder. A load that stops has no summary, and its
        message is the last one of ``stopped``."""
        before = len(storage.downloads)
        summary: dict[str, dict[str, int]] = {}
        with patch.object(bronze, "BATCH_ROWS_BYTES", cap), scratch_peaks(scratch) as seen:
            try:
                summary = bronze.load_objects(spark, inputs, storage, namespace, scratch, keys)
            except Exception as error:
                stopped.append(f"{type(error).__name__}: {error}")
        return summary, len(storage.downloads) - before, seen

    def largest(seen: list[tuple[int, int, int]], objects: int = 1) -> int:
        """The most bytes of rows files in the scratch folder while it held those of at least this many objects."""
        return max((size for held, size, _all in seen if held >= objects), default=0)

    # Workbooks that expand: two fit the cap and a third does not.
    books = found("books", [(f"book_{number}.xlsx", repetitive_workbook(text)) for number, text in enumerate("abcd")], format="sheet_rows")
    whole, _, seen = load("books_whole", books)
    one = largest(seen) // len(books)
    cap = one * 5 // 2
    split, downloads, seen = load("books_split", books, cap)
    results["batch_rows_cap_splits_compressed_files_and_keeps_the_tables_and_the_summary"] = (
        sum(item["byte_count"] for item in books) < one
        and (commits("books_whole", "books"), commits("books_split", "books")) == (1, 2)
        and len(rows("books_whole", "books")) == 800
        and rows("books_split", "books") == rows("books_whole", "books")
        and list(split.items()) == list(whole.items())
    )
    results["batch_rows_cap_reads_only_the_file_put_off_a_second_time"] = downloads == len(books) + 1
    results["batch_rows_cap_holds_at_every_moment_with_two_files"] = one < largest(seen, 2) <= cap and max(
        size for held, _rows, size in seen if held >= 2
    ) <= cap + max(item["byte_count"] for item in books)

    # A small file, then one that fits the cap alone but not beside it, and one that passes the cap alone.
    small, large = csv_bytes(["Code"], [["s"]] * 100), csv_bytes(["Code", "Text"], [["l", "x" * 100]] * 1000)
    pair = found("pair", [("small.csv", small), ("large.csv", large)])
    whole, _, seen = load("pair_whole", pair)
    both, first = largest(seen, 2), next(size for held, size, _all in seen if held == 1)
    counted = bronze.spark_counts
    beside: list[list[str]] = []

    def watched_counts(staged: list[Any]) -> Any:
        beside.append(sorted(path.name for path in scratch.iterdir()))
        return counted(staged)

    for label, cap in (("fits_alone", both - 1), ("passes_the_cap_alone", (both - first) // 2)):
        beside.clear()
        with patch.object(bronze, "spark_counts", watched_counts):
            split, downloads, seen = load(f"pair_{label}", pair, cap)
        results[f"batch_later_file_that_{label}_loads_alone_with_the_same_tables"] = (
            commits(f"pair_{label}", "pair") == 2
            and downloads == 3
            and all(rows(f"pair_{label}", table) == rows("pair_whole", table) for table in ("pair", "column_map"))
            and list(split.items()) == list(whole.items())
        )
        results[f"batch_later_file_that_{label}_never_takes_two_files_past_the_cap"] = first < largest(seen, 2) <= cap
        results[f"batch_later_file_that_{label}_leaves_the_folder_before_the_commit"] = beside == [[f"{item['object_key']}.jsonl"] for item in pair]
    _, downloads, _ = load("pair_exact", pair, both)
    results["batch_rows_cap_that_two_files_fill_exactly_keeps_them_together"] = (commits("pair_exact", "pair"), downloads) == (1, 2)
    _, downloads, _ = load("pair_reversed", pair[::-1], both - first)
    results["batch_that_its_first_file_fills_ends_with_it"] = (commits("pair_reversed", "pair"), downloads) == (2, 2)

    # A file put off that then fails its checks: the earlier batch stays, and nothing else does.
    late = found("late", [("good.csv", small), ("bad.csv", large + b"one,two,three\r\n")])
    results["batch_rows_cap_stops_no_load_of_good_files"] = not stopped
    load("late_stopped", late, first * 2)
    results["batch_file_put_off_that_fails_its_checks_keeps_the_earlier_batch"] = (
        stopped[-1:] == ["BronzeError: late snap_1 bad.csv: line 1002 has 3 fields; the header has 2"]
        and commits("late_stopped", "late") == 1
        and {row["_object_key"] for row in spark.table("late_stopped.late").collect()} == {late[0]["object_key"]}
    )
    results["batch_file_put_off_that_fails_its_checks_leaves_no_scratch_file"] = was_empty(scratch)
    refused = [pair[0], {**pair[1], "sha256": "0" * 64}]
    load("pair_refused", refused, both - 1)
    results["batch_later_file_that_is_refused_commits_nothing_under_the_rows_cap"] = (
        "do not match the recorded SHA-256" in stopped[-1] and commits("pair_refused", "pair") == 0 and was_empty(scratch)
    )

    # A file read again in its second encoding starts its rows file again, and so its share of the cap.
    accented = [csv_bytes(["Text"], [[text * 50]] * 2000) + "\u00e9\r\n".encode("cp1252") for text in "yz"]
    encoded = found("encoded", [(f"text_{number}.csv", data) for number, data in enumerate(accented)], encodings=["utf-8", "cp1252"])
    _, _, seen = load("encoded_whole", encoded)
    _, downloads, _ = load("encoded_exact", encoded, largest(seen, 2))
    results["batch_rows_cap_counts_a_file_read_in_two_encodings_once"] = (commits("encoded_exact", "encoded"), downloads) == (1, 2)

    # The protected copy of a person file is beside its rows file until it replaces it: both count.
    store_owner_files(storage, "cms/batch_owners_cap")
    owner_map = batch_table(PERSON_TABLE, "cms/batch_owners_cap", preamble={"header_pattern": "^ENROLLMENT ID,"}, dataset_ids=["cms_owners"])
    owners = bronze.discover(storage, BUCKET, bronze.load_table_map(table_map(root / "batch_owners_cap.json", [owner_map])), [PERSON_TABLE])[0][:2]
    load("owners_whole", owners, keys=person_key)
    alone = [[size for _held, size, _all in load("owners_alone", [item], keys=person_key)[2] if size] for item in owners]
    cap = alone[0][-1] + max(alone[1]) - 1
    _, downloads, seen = load("owners_split", owners, cap, person_key)
    results["batch_rows_cap_counts_the_protected_copy_of_a_person_file"] = (
        (commits("owners_split", PERSON_TABLE), downloads) == (2, 3)
        and rows("owners_split", PERSON_TABLE) == rows("owners_whole", PERSON_TABLE)
        and largest(seen, 2) <= cap
    )

    # Every format: a second file that does not fit beside the first is put off, so its reader writes through the shared opener.
    workbook = root / "each_format.xlsx"
    write_workbook(workbook)
    samples: dict[str, tuple[str, bytes]] = {
        "csv": ("each.csv", small),
        "text_lines": ("each.txt", b"one\r\ntwo\r\n"),
        "sheet_rows": ("each.xlsx", workbook.read_bytes()),
        "sas": ("each.sas7bdat", b"synthetic"),
        "pdf_rows": ("each.pdf", pdf_document([{"lines": ["one", "two"]}])),
        "csv_rows": ("each.csv", small),
        "json_variables": ("each.json", json.dumps(GROUP_JSON).encode()),
        "docx_rows": ("each.docx", docx_bytes("<w:p><w:r><w:t>one</w:t></w:r></w:p>")),
    }
    # The suite has no SAS file to store, so the parser's answer is synthetic; the reader and its rows file are the real ones.
    labels = SimpleNamespace(column_names=["ID"], column_labels=["Identifier"], number_rows=2, number_columns=1, file_encoding="utf-8")
    parser = SimpleNamespace(read_sas7bdat=lambda *_args, **_kwargs: ({"ID": ["a", "b"]}, labels))
    outcomes: dict[str, bool] = {}
    with patch.dict(sys.modules, {"pyreadstat": parser}):
        for file_format, member in samples.items():
            name = f"each_{file_format}"
            item = found(name, [member], format=file_format)[0]
            _, _, seen = load("each_alone", [item])
            cap = largest(seen) * 3 // 2
            _, downloads, seen = load("each_split", [item, {**item, "object_key": "e" * 32}], cap)
            outcomes[file_format] = (commits("each_split", name), downloads) == (2, 3) and largest(seen, 2) <= cap
    if not all(outcomes.values()):
        sys.stdout.write(f"formats under the rows cap: {outcomes}\n")
    results["batch_rows_cap_reaches_every_format"] = set(outcomes) == set(bronze.FORMATS) and all(outcomes.values())
    results["batch_rows_cap_leaves_no_scratch_file"] = was_empty(scratch)
    return results


def main() -> int:
    """Run the scenarios in a throwaway catalog and write an outcomes-only report."""
    root = Path(tempfile.mkdtemp(prefix="bronze_e2e_"))
    spark = spark_session("bronze-e2e", warehouse=root / "warehouse")
    try:
        results = scenarios(spark, root)
        results.update(bootstrap_repair_scenarios(spark, root))
        results.update(leaving_scope_scenarios(spark, root))
        results.update(raw_only_scenarios(spark, root))
        results.update(source_objects_cases.scenarios(spark, root / "warehouse"))
        results.update(dictionary_lineage_scenarios(spark, root))
        results.update(partial_upgrade_scenarios(spark, root))
        results.update(schema_stage_scenarios(spark, root))
        results.update(uncounted_copy_scenarios(spark, root))
        results.update(empty_copies_scenarios(spark, root))
        results.update(batch_scenarios(spark, root))
        results.update(batch_expansion_scenarios(spark, root))
    finally:
        spark.stop()
        shutil.rmtree(root, ignore_errors=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report = {"run_at_utc": stamp, "inputs": "synthetic only", "scenarios": results, "passed": sum(results.values()), "total": len(results)}
    REPORT_ROOT.mkdir(parents=True, exist_ok=True)
    (REPORT_ROOT / f"report_{stamp}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    for name, passed in sorted(results.items()):
        sys.stdout.write(f"{'PASS' if passed else 'FAIL'} {name}\n")
    sys.stdout.write(f"{report['passed']} of {report['total']} scenarios passed\n")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
