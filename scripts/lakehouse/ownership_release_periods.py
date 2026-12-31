"""The release periods of the owner, enrollment and change-of-ownership files that bronze loads (failure mode 365).

``scripts/lakehouse/file_periods.py`` calls this module in the bronze load and stores the rows.

Each loaded file's period and release label are the publisher-stated catalog period its capture receipt records. File names are never parsed. A loaded file
whose release has no recorded period, or two, stops the load. Failure modes: plans/group_b_20261005/failure_modes_b5a.md.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from scripts.lakehouse.period_receipts import PeriodError

TABLES = ("cms_hospital_owners", "cms_hospital_enrollments", "cms_change_of_ownership")


def receipt_period(receipt: Mapping[str, object]) -> tuple[str, str, str] | None:
    """Return a receipt's release label and publisher-stated period, or None when it states none."""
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
    return label, start, end


def receipt_periods(receipts: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, str, str]]:
    """Return each capture's release label and period from its receipt, keyed by release ID."""
    periods: dict[str, tuple[str, str, str]] = {}
    for receipt in receipts:
        found = receipt_period(receipt)
        if found is None:
            continue
        release_id = str(receipt["snapshot_id"])
        if periods.setdefault(release_id, found) != found:
            raise PeriodError(f"release {release_id} has two recorded periods")
    return periods


def rows_for(loaded: Iterable[Mapping[str, str]], periods: Mapping[str, tuple[str, str, str]]) -> list[dict[str, str]]:
    """Return one period row per loaded file, sorted by table and period; a file without a period stops the load [365]."""
    rows = []
    for item in loaded:
        if item["release_id"] not in periods:
            raise PeriodError(f"{item['table']} file {item['file_name']} (release {item['release_id']}) has no recorded period")
        label, start, end = periods[item["release_id"]]
        rows.append(
            {
                "member_sha256": item["sha256"],
                "bronze_table": item["table"],
                "release_id": item["release_id"],
                "file_name": item["file_name"],
                "release_label": label,
                "period_start": start,
                "period_end": end,
            }
        )
    return sorted(rows, key=lambda row: (row["bronze_table"], row["period_end"], row["member_sha256"]))
