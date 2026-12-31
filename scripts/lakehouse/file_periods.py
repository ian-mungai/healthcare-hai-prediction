"""Store the period or vintage of each file bronze loads whose period no model can read from its rows: ``bronze.file_periods``.

The bronze load derives the rows of the files it pinned from their capture receipts, their publisher file names and the reviewed list
``config/lakehouse/reviewed_file_vintages.json``, before it writes anything. A file without a period, with two, or with a reviewed name and other bytes stops
the load. So does a file whose stored copies state two periods, whichever copy the load keeps. A copy that no load may choose, such as a retired one, is not
compared. The load stores the rows after its checks pass and replaces only the rows of the tables it selected. A retry that finds the same rows writes
nothing.

Three silver models read the table: ``stg_bronze__geography_file_periods``, ``stg_bronze__ownership_release_periods`` and ``stg_bronze__pos_file_periods``.

To compare the rows of a bucket with reviewed ones, print the row count and the SHA-256 of each set. The command reads S3 and writes nothing:

    .venv/bin/python -m scripts.lakehouse.file_periods

It chooses the copy of each file as a first load does. ``bronze --bootstrap-all --diagnose`` prints the same digests for the copies that are published.
"""

from __future__ import annotations

import csv
import hashlib
import importlib
import io
import itertools
import json
import sys
from collections.abc import Iterable, Mapping
from datetime import date
from typing import TYPE_CHECKING, Any

from scripts.lakehouse import geography_file_periods, ownership_release_periods, period_receipts, pos_file_periods
from scripts.lakehouse.period_receipts import PeriodError

if TYPE_CHECKING:
    from scripts.lakehouse.bronze import Storage

TABLE = "file_periods"
FIELDS = ("bronze_table", "member_sha256", "release_id", "file_name", "release_label", "vintage", "period_start", "period_end", "period_basis")
SCHEMA = ", ".join(f"{field} STRING" for field in FIELDS)
# The columns of each set, in the order of its digest text.
SETS = {
    "geography_file_periods": ("member_sha256", "bronze_table", "release_id", "file_name", "vintage", "period_start", "period_end", "period_basis"),
    "ownership_release_periods": ("member_sha256", "bronze_table", "release_id", "release_label", "period_start", "period_end"),
    "pos_file_periods": ("member_sha256", "release_id", "file_name", "period_start", "period_end"),
}
RECEIPTED = (
    geography_file_periods.QUARTER_TABLE,
    geography_file_periods.COVERAGE_TABLE,
    geography_file_periods.DATABASE_TABLE,
    *geography_file_periods.EDITION_TABLES,
    *ownership_release_periods.TABLES,
    pos_file_periods.TABLE,
)
TABLES = (*geography_file_periods.TABLES, *ownership_release_periods.TABLES, pos_file_periods.TABLE)
Periods = dict[str, list[dict[str, str]]]


def sound(row: Mapping[str, str]) -> bool:
    """Whether the row has no period dates or two real dates in order."""
    start, end = row["period_start"], row["period_end"]
    if not start and not end:
        return True
    try:
        return date.fromisoformat(start) <= date.fromisoformat(end)
    except ValueError:
        return False


def derive(files: Iterable[Mapping[str, str]], receipts: Mapping[str, list[dict[str, Any]]]) -> Periods:
    """The period rows of the files, by set. ``receipts`` holds the capture receipts of the files by bronze table."""
    geography, ownership, pos = geography_file_periods, ownership_release_periods, pos_file_periods
    items = list(files)

    def of(*tables: str) -> list[dict[str, Any]]:
        return [receipt for table in tables for receipt in receipts.get(table, [])]

    periods = {
        "geography_file_periods": geography.rows_for(
            [item for item in items if item["table"] in geography.TABLES],
            geography.receipt_quarters(of(geography.QUARTER_TABLE)),
            geography.receipt_coverage(of(geography.COVERAGE_TABLE)),
            geography.receipt_editions(of(*geography.EDITION_TABLES)),
            geography.receipt_databases(of(geography.DATABASE_TABLE)),
        ),
        "ownership_release_periods": ownership.rows_for(
            [item for item in items if item["table"] in ownership.TABLES], ownership.receipt_periods(of(*ownership.TABLES))
        ),
        "pos_file_periods": [
            {"bronze_table": pos.TABLE, **row}
            for row in pos.rows_for([item for item in items if item["table"] == pos.TABLE], pos.receipt_periods(of(pos.TABLE)))
        ],
    }
    for rows in periods.values():
        for row in rows:
            if not sound(row):
                raise PeriodError(f"{row['bronze_table']} file {row['file_name']} (release {row['release_id']}) has no valid period")
    return periods


def stated(row: Mapping[str, str]) -> dict[str, str]:
    """What a row says about its file, without the names of the capture and of the file that it comes from."""
    return {field: value for field, value in row.items() if field not in ("release_id", "file_name")}


def of_inputs(storage: Storage, bucket: str, inputs: list[dict[str, Any]], unselected: list[dict[str, Any]]) -> Periods:
    """The period rows of the files a load selected, from the receipts that their manifests list. Each identical copy it left out must state the same.

    Where the vintage is the capture date, copies of one file may differ in it, because the date belongs to the capture.
    """
    copies = [entry["copy"] for entry in unselected if entry.get("identical_copy")]
    copies = [copy for copy in copies if copy["table"] in TABLES and copy["table"] not in geography_file_periods.CAPTURE_TABLES]
    receipts = period_receipts.stored_receipts(storage, bucket, [*inputs, *copies], RECEIPTED)
    periods = derive([item for item in inputs if item["table"] in TABLES], receipts)
    kept = {(row["bronze_table"], row["member_sha256"]): row for rows in periods.values() for row in rows}
    for copy in copies:
        for row in itertools.chain(*derive([copy], receipts).values()):
            first = kept[(row["bronze_table"], row["member_sha256"])]
            if stated(row) != stated(first):
                raise PeriodError(
                    f"{row['bronze_table']} file {first['file_name']} has copies with two periods: "
                    f"release {first['release_id']} and release {row['release_id']} ({row['file_name']})"
                )
    return periods


def of_bucket() -> Periods:
    """The period rows of the project bucket, for the copy of each file that a first load chooses."""
    return of_inputs(*period_receipts.loaded(TABLES))


def digests(periods: Periods) -> dict[str, dict[str, Any]]:
    """The row count of each set and the SHA-256 of its rows as CSV text."""
    found = {}
    for name, columns in SETS.items():
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=columns, lineterminator="\n", extrasaction="ignore")
        writer.writeheader()
        writer.writerows(periods[name])
        found[name] = {"rows": len(periods[name]), "sha256": hashlib.sha256(buffer.getvalue().encode()).hexdigest()}
    return found


def table_rows(periods: Periods) -> list[tuple[str | None, ...]]:
    """The rows of the table, a value that a file does not have as null."""
    return [tuple(row.get(field) or None for field in FIELDS) for rows in periods.values() for row in rows]


def write(spark: Any, namespace: str, names: Iterable[str], periods: Periods) -> int:
    """Replace the stored rows of the tables ``names`` in one commit when they differ, and return the number of rows written."""
    chosen = sorted(set(names) & set(TABLES))
    if not chosen:
        return 0
    col = importlib.import_module("pyspark.sql.functions").col
    target = f"{namespace}.{TABLE}"
    rows = table_rows(periods)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({SCHEMA}) USING iceberg PARTITIONED BY (bronze_table) TBLPROPERTIES ('format-version'='2')")
    held = [tuple(row) for row in spark.table(target).collect() if row[0] in chosen]
    if len(held) == len(rows) and set(held) == set(rows):
        return 0
    spark.createDataFrame(rows, SCHEMA).writeTo(target).overwrite(col("bronze_table").isin(chosen))
    return len(rows)


def main() -> int:
    """Print the digests of the period rows of the project bucket."""
    try:
        found = digests(of_bucket())
    except PeriodError as error:
        sys.stderr.write(f"file periods: {error}\n")
        return 1
    sys.stdout.write(json.dumps(found, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
