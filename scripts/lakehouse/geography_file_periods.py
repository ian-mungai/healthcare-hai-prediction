"""The vintages and periods of the county-context files that bronze loads (failure modes 403, 410, 416 and 427).

``scripts/lakehouse/file_periods.py`` calls this module in the bronze load and stores the rows.

A HUD ZIP-to-county file takes the one publisher-stated USPS quarter its capture receipt records. A hospital service area file takes the one catalog coverage
its capture receipt records. RUCC, RUCA and county adjacency captures record no period, so each of their files takes the vintage that
``config/lakehouse/reviewed_file_vintages.json`` holds for its exact published file name and its bytes. The vintage is the publisher's reference year, not a
publication date. An ACS file takes the year in its publisher file name (ACSDP5Y2023..., acsdt5y2023-...), with the five-year period ending that year. An SVI
file takes the edition year its capture receipt's release label names, as does a PLACES file; a WONDER file takes its database name and publisher-stated
period from its receipt. SAIPE, SAHIE and MMD files take the year in their publisher file names (est23all.txt, sahie_2023.csv,
mmd_ffs_county_c258_02_prevalence_2023.csv); the one MMD file named mmd_data.csv takes its reviewed year. A BLS capture takes its capture date, the revision
vintage of the series it holds, and an HPSA or MUA capture its capture date, the day its statuses are as of. A loaded file with no period or vintage, or with
two, stops the load. So does a file that has a reviewed name and other bytes. Failure modes: plans/group_c_20261006/failure_modes_c1.md to
failure_modes_c5.md.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from scripts.lakehouse.period_receipts import PeriodError

QUARTER_TABLE = "hud_zip_county"
COVERAGE_TABLE = "cms_hsa_csv"
EDITION_TABLES = ("svi", "places")
DATABASE_TABLE = "wonder_county_mortality"
EDITION = re.compile(r"(?<!\d)((?:19|20)\d{2})(?!\d)")
ACS_FILE = re.compile(r"ACS(?:DP|ST|DT)5Y(\d{4})\.(?:DP\d{2}|[BCS]\d{4,5})-Data\.csv|acsdt5y(\d{4})-[bc]\d{5}\.dat")
ACS_EXPORTS = ("dp02", "dp03", "dp04", "dp05", "s0101", "s0601", "s1701", "s2503", "s2701", "b16005", "b19013", "b25070", "b25091", "b26001", "c16001")
ACS_SUMMARIES = ("b16005", "b19013", "b25070", "b25091", "b26001", "c16001")
ACS_TABLES = (*(f"acs_{table}" for table in ACS_EXPORTS), *(f"acs_summary_{table}" for table in ACS_SUMMARIES))
SAIPE_FILE = re.compile(r"est(\d{2})(?:all|-[a-z]{2})\.(?:txt|dat)")
SAHIE_FILE = re.compile(r"sahie[-_](\d{4})\.csv")
MMD_FILE = re.compile(r"mmd_ffs_(?:county|state)_(?:c258_\d{2}|ami)_prevalence_(\d{4})\.csv")
CAPTURE_DATE = re.compile(r"__(\d{4})(\d{2})(\d{2})T\d{6}Z__")
NAMED_YEAR_TABLES = ("saipe_text_lines", "sahie", "cms_mmd_csv")
NAMED_YEAR_FILES = {"saipe_text_lines": SAIPE_FILE, "sahie": SAHIE_FILE, "cms_mmd_csv": MMD_FILE}
CAPTURE_TABLES = ("bls_laus", "hrsa_hpsa_detail", "hrsa_mua_detail")
TEMPORAL = re.compile(r'"catalog_temporal": "(\d{4}-\d{2}-\d{2})/(\d{4}-\d{2}-\d{2})"')
REVIEWED_LIST = Path(__file__).resolve().parents[2] / "config/lakehouse/reviewed_file_vintages.json"


def reviewed_vintages(path: Path = REVIEWED_LIST) -> dict[tuple[str, str, str], str]:
    """The reviewed vintage of each listed file, by bronze table, file name and SHA-256."""
    files = json.loads(path.read_text())["files"]
    vintages = {(entry["table"], entry["file_name"], entry["sha256"]): entry["vintage"] for entry in files}
    if len(vintages) != len(files):
        raise PeriodError(f"{path.name} lists one file twice")
    return vintages


REVIEWED_VINTAGES = reviewed_vintages()
# Each table once: an MMD file is dated by its name or, for mmd_data.csv, by its reviewed vintage.
TABLES = tuple(
    dict.fromkeys(
        (
            QUARTER_TABLE,
            COVERAGE_TABLE,
            *EDITION_TABLES,
            DATABASE_TABLE,
            *CAPTURE_TABLES,
            *NAMED_YEAR_TABLES,
            *ACS_TABLES,
            *sorted({table for table, _, _ in REVIEWED_VINTAGES}),
        )
    )
)


def receipt_quarter(receipt: Mapping[str, object]) -> tuple[str, str, str] | None:
    """Return a HUD receipt's quarter label and publisher-stated period, or None when it states none."""
    listed = receipt.get("measurement_periods")
    stated = {
        (str(period["start_date"]), str(period["end_date"]))
        for period in (listed if isinstance(listed, list) else [])
        if isinstance(period, dict) and period.get("source_basis") == "publisher_stated" and period.get("start_date") and period.get("end_date")
    }
    if not stated:
        return None
    if len(stated) > 1:
        raise PeriodError(f"release {receipt.get('snapshot_id')} records more than one publisher period")
    start, end = stated.pop()
    release = receipt.get("release")
    label = str(release.get("publisher_release_label") or "") if isinstance(release, dict) else ""
    if not label:
        raise PeriodError(f"release {receipt.get('snapshot_id')} records a period but no quarter label")
    return label, start, end


def receipt_quarters(receipts: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, str, str]]:
    """Return each HUD capture's quarter label and period from its receipt, keyed by release ID."""
    quarters: dict[str, tuple[str, str, str]] = {}
    for receipt in receipts:
        found = receipt_quarter(receipt)
        if found is not None and quarters.setdefault(str(receipt["snapshot_id"]), found) != found:
            raise PeriodError(f"release {receipt['snapshot_id']} has two recorded quarters")
    return quarters


def receipt_editions(receipts: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """Return each SVI or PLACES capture's edition year from its receipt's release label, keyed by release ID [427] [453]."""
    editions: dict[str, str] = {}
    for receipt in receipts:
        release = receipt.get("release")
        label = str(release.get("publisher_release_label") or "") if isinstance(release, dict) else ""
        years = set(EDITION.findall(label))
        if len(years) > 1:
            raise PeriodError(f"release {receipt.get('snapshot_id')} names more than one edition year")
        if not years:
            continue
        year = years.pop()
        if editions.setdefault(str(receipt["snapshot_id"]), year) != year:
            raise PeriodError(f"release {receipt['snapshot_id']} has two recorded editions")
    return editions


def receipt_databases(receipts: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, str, str]]:
    """Return each WONDER capture's database (its publisher release label) and publisher-stated period, keyed by release ID [453]."""
    databases: dict[str, tuple[str, str, str]] = {}
    for receipt in receipts:
        found = receipt_quarter(receipt)
        if found is not None and databases.setdefault(str(receipt["snapshot_id"]), found) != found:
            raise PeriodError(f"release {receipt['snapshot_id']} has two recorded databases or periods")
    return databases


def receipt_coverage(receipts: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, str]]:
    """Return each hospital service area capture's catalog coverage from its receipt, keyed by release ID."""
    coverage: dict[str, tuple[str, str]] = {}
    for receipt in receipts:
        labels = [period.get("label") or "" for period in receipt.get("measurement_periods", [])]
        found = {match.groups() for label in labels if (match := TEMPORAL.search(label))}
        if not found:
            continue
        release = str(receipt["snapshot_id"])
        if len(found) > 1:
            raise PeriodError(f"release {release} records more than one catalog coverage")
        first, last = found.pop()
        start_end = (first, last)
        if coverage.setdefault(release, start_end) != start_end:
            raise PeriodError(f"release {release} has two catalog coverages")
    return coverage


def file_row(
    item: Mapping[str, str],
    quarters: Mapping[str, tuple[str, str, str]],
    coverage: Mapping[str, tuple[str, str]],
    editions: Mapping[str, str],
    databases: Mapping[str, tuple[str, str, str]],
) -> dict[str, str]:
    """Return one loaded file's period row; a file without a period or vintage stops the run [403] [410] [416] [427]."""
    table, release, name = item["table"], item["release_id"], item["file_name"]
    row = {"member_sha256": item["sha256"], "bronze_table": table, "release_id": release, "file_name": name}
    if table == QUARTER_TABLE:
        if release not in quarters:
            raise PeriodError(f"{table} file {name} (release {release}) has no recorded quarter")
        label, start, end = quarters[release]
        return row | {"vintage": label, "period_start": start, "period_end": end, "period_basis": "receipt_publisher_quarter"}
    if table == COVERAGE_TABLE:
        if release not in coverage:
            raise PeriodError(f"{table} file {name} (release {release}) has no recorded catalog coverage")
        start, end = coverage[release]
        return row | {"vintage": start[:4], "period_start": start, "period_end": end, "period_basis": "job_catalog_coverage"}
    if table == DATABASE_TABLE:
        if release not in databases:
            raise PeriodError(f"{table} file {name} (release {release}) has no recorded database and period")
        database, start, end = databases[release]
        return row | {"vintage": database, "period_start": start, "period_end": end, "period_basis": "receipt_database_period"}
    if table in EDITION_TABLES:
        if release not in editions:
            raise PeriodError(f"{table} file {name} (release {release}) has no recorded edition")
        return row | {"vintage": editions[release], "period_start": "", "period_end": "", "period_basis": "receipt_edition_year"}
    reviewed = REVIEWED_VINTAGES.get((table, name, item["sha256"]))
    if reviewed is not None:
        return row | {"vintage": reviewed, "period_start": "", "period_end": "", "period_basis": "reviewed_file_name"}
    if (table, name) in {(listed_table, listed_name) for listed_table, listed_name, _ in REVIEWED_VINTAGES}:
        raise PeriodError(f"{table} file {name} (release {release}) has a reviewed name but not the reviewed bytes: its SHA-256 is {item['sha256']}")
    if table in NAMED_YEAR_TABLES:
        match = NAMED_YEAR_FILES[table].fullmatch(name)
        if not match:
            raise PeriodError(f"{table} file {name} (release {release}) has no publisher year in its name")
        digits = match.group(1)
        year = int(digits) if len(digits) == 4 else (1900 if int(digits) >= 89 else 2000) + int(digits)
        return row | {"vintage": str(year), "period_start": f"{year}-01-01", "period_end": f"{year}-12-31", "period_basis": "publisher_file_name"}
    if table in CAPTURE_TABLES:
        match = CAPTURE_DATE.search(release)
        if not match:
            raise PeriodError(f"{table} file {name} (release {release}) has no capture date")
        captured = "-".join(match.groups())
        return row | {"vintage": captured, "period_start": "", "period_end": "", "period_basis": "capture_date"}
    if table in ACS_TABLES:
        match = ACS_FILE.fullmatch(name)
        if not match:
            raise PeriodError(f"{table} file {name} (release {release}) has no publisher vintage in its name")
        year = int(match.group(1) or match.group(2))
        return row | {"vintage": str(year), "period_start": f"{year - 4}-01-01", "period_end": f"{year}-12-31", "period_basis": "publisher_file_name"}
    raise PeriodError(f"{table} file {name} (release {release}) has no reviewed vintage")


def rows_for(
    loaded: Iterable[Mapping[str, str]],
    quarters: Mapping[str, tuple[str, str, str]],
    coverage: Mapping[str, tuple[str, str]],
    editions: Mapping[str, str] | None = None,
    databases: Mapping[str, tuple[str, str, str]] | None = None,
) -> list[dict[str, str]]:
    """Return one period row per loaded file; copies of one file must agree, and the row keeps the first release ID."""
    rows: dict[tuple[str, str], dict[str, str]] = {}
    for item in sorted(loaded, key=lambda entry: (entry["table"], entry["sha256"], entry["release_id"])):
        row = file_row(item, quarters, coverage, editions or {}, databases or {})
        kept = rows.setdefault((row["bronze_table"], row["member_sha256"]), row)
        dated = ("vintage", "period_start", "period_end")
        if tuple(kept[column] for column in dated) != tuple(row[column] for column in dated):
            raise PeriodError(f"{row['bronze_table']} file {row['file_name']} has copies with two periods")
    return sorted(rows.values(), key=lambda row: (row["bronze_table"], row["vintage"], row["member_sha256"]))
