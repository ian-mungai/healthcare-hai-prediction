"""The periods of the Provider of Services (POS) files that bronze loads (failure modes 280 and 281).

``scripts/lakehouse/file_periods.py`` calls this module in the bronze load and stores the rows.

Each loaded POS file's period is the temporal coverage the data.cms.gov catalog gave its distribution, as its capture receipt recorded it. File names are never
parsed. A loaded file whose release has no recorded coverage stops the load. Failure modes: plans/hospital_spine_20261005/failure_modes.md.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

from scripts.lakehouse.period_receipts import PeriodError

TABLE = "cms_provider_of_services"
TEMPORAL = re.compile(r'"catalog_temporal": "(\d{4}-\d{2}-\d{2})/(\d{4}-\d{2}-\d{2})"')


def receipt_periods(receipts: Iterable[Mapping[str, Any]]) -> dict[str, tuple[str, str]]:
    """Return each POS capture's catalog coverage from its receipt, keyed by release ID."""
    periods: dict[str, tuple[str, str]] = {}
    for receipt in receipts:
        labels = [period.get("label") or "" for period in receipt.get("measurement_periods", [])]
        found = {match.groups() for label in labels if (match := TEMPORAL.search(label))}
        if not found:
            continue
        release = str(receipt["snapshot_id"])
        if len(found) > 1:
            raise PeriodError(f"release {release} records more than one catalog coverage")
        start, end = found.pop()
        coverage = (start, end)
        if periods.setdefault(release, coverage) != coverage:
            raise PeriodError(f"release {release} has two catalog coverages")
    return periods


def rows_for(loaded: Iterable[Mapping[str, str]], periods: Mapping[str, tuple[str, str]]) -> list[dict[str, str]]:
    """Return one period row per loaded POS file, sorted by period; a file without coverage stops the load [281]."""
    rows = []
    for item in loaded:
        if item["release_id"] not in periods:
            raise PeriodError(f"POS file {item['file_name']} (release {item['release_id']}) has no recorded catalog coverage")
        start, end = periods[item["release_id"]]
        rows.append(
            {"member_sha256": item["sha256"], "release_id": item["release_id"], "file_name": item["file_name"], "period_start": start, "period_end": end}
        )
    return sorted(rows, key=lambda row: (row["period_end"], row["member_sha256"]))
