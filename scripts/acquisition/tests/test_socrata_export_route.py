"""Socrata retired its file export route ``/api/views/<id>/rows.csv?accessType=DOWNLOAD`` (HTTP 410 ``feature_deprecated``, deprecated Oct 7 2026).

The bootstrap queue's Socrata units request the SODA3 export ``/api/v3/views/<id>/export.csv`` instead (``move_socrata_export``). These cases check the
committed queue and specification and the step that moves them. ``tests/test_socrata_export_bronze.py`` runs the moved units through the real capture into
bronze's reader.
"""

from __future__ import annotations

import json
import re
import urllib.parse
from pathlib import Path

import pytest

from scripts.acquisition import move_socrata_export as move
from tests.support import check

BASELINE = Path("config/acquisition/baseline_run")
RETIRED = re.compile(r"^/api/views/[a-z0-9]{4}-[a-z0-9]{4}/rows\.csv$")
# The eight units that were on the retired route, by Socrata dataset ID: their source and host.
MOVED = {
    "swc5-untb": ("PLACES", "data.cdc.gov"),
    "fu4u-a9bh": ("PLACES", "data.cdc.gov"),
    "duw2-7jbt": ("PLACES", "data.cdc.gov"),
    "h3ej-a9ec": ("PLACES", "data.cdc.gov"),
    "pqpp-u99h": ("PLACES", "data.cdc.gov"),
    "dv4u-3x3q": ("PLACES", "data.cdc.gov"),
    "m35w-spkz": ("PLACES", "data.cdc.gov"),
    "anag-cw7u": ("HHS", "healthdata.gov"),
}


def committed() -> tuple[dict, dict]:
    queue = json.loads((BASELINE / "queue.json").read_bytes())
    specs = json.loads((BASELINE / "capture_specs.json").read_text(encoding="utf-8"))
    return queue, specs


def soda3(dataset: str) -> str:
    return f"https://{MOVED[dataset][1]}/api/v3/views/{dataset}/export.csv"


def retired(dataset: str) -> str:
    return f"https://{MOVED[dataset][1]}/api/views/{dataset}/rows.csv?accessType=DOWNLOAD"


def moved_units(queue: dict) -> dict[str, dict]:
    """The queue unit of each moved dataset: the one unit of its source and host whose address names the dataset, on either route."""
    found: dict[str, list[dict]] = {dataset: [] for dataset in MOVED}
    for unit in queue["queue"]:
        parts = urllib.parse.urlsplit(unit["url"])
        for dataset, (source, host) in MOVED.items():
            if unit["source_id"] == source and parts.hostname == host and f"/views/{dataset}/" in parts.path:
                found[dataset].append(unit)
    check(all(len(units) == 1 for units in found.values()), f"each moved dataset has one unit: { {key: len(units) for key, units in found.items()} }")
    return {dataset: units[0] for dataset, units in found.items()}


def test_no_unit_of_the_bootstrap_queue_requests_the_retired_socrata_export_route() -> None:
    queue, specs = committed()
    on_retired = [unit["snapshot_id"] for unit in queue["queue"] if RETIRED.match(urllib.parse.urlsplit(unit["url"]).path)]
    check(on_retired == [], f"units still on the retired route: {on_retired}")
    units = moved_units(queue)
    for dataset, unit in units.items():
        check(unit["url"] == soda3(dataset), f"{unit['snapshot_id']} requests the SODA3 export: {unit['url']}")
        selections = specs["specs"][unit["snapshot_id"]]["receipt_template"].get("export_selections", {})
        check("accessType" not in selections.get("query", {}), f"{unit['snapshot_id']} records no query that the SODA3 request does not send: {selections}")
    record = queue["derived_from"].get("socrata_soda3_export", {})
    check(record.get("moved") == sorted(unit["snapshot_id"] for unit in units.values()), f"the queue records which units moved: {record}")


def planted(dataset: str, query: str = "accessType=DOWNLOAD") -> tuple[bytes, bytes]:
    """The committed queue and specification with one moved unit put back on the retired route, as the bundle was before the move."""
    queue, specs = committed()
    unit = moved_units(queue)[dataset]
    unit["url"] = retired(dataset).replace("accessType=DOWNLOAD", query)
    selections = specs["specs"][unit["snapshot_id"]]["receipt_template"]["export_selections"]
    if "query" in selections:
        selections["query"] = urllib.parse.parse_qs(query)
    return move.encode(queue), move.encode(specs)


def test_the_move_puts_a_retired_unit_on_the_soda3_export_and_a_second_run_gives_the_same_bytes() -> None:
    queue_bytes, specs_bytes = (BASELINE / "queue.json").read_bytes(), (BASELINE / "capture_specs.json").read_bytes()
    moved_queue, moved_specs = move.move(*planted("swc5-untb"))
    check(moved_queue == queue_bytes, "moving the planted unit gives the committed queue")
    check(moved_specs == specs_bytes, "moving the planted unit gives the committed specification")
    check(move.move(queue_bytes, specs_bytes) == (queue_bytes, specs_bytes), "a second run changes nothing")


def test_the_move_refuses_a_retired_unit_with_a_query_the_soda3_export_has_no_equal_for() -> None:
    with pytest.raises(ValueError, match="query"):
        move.move(*planted("anag-cw7u", "accessType=DOWNLOAD&%24limit=5"))


@pytest.mark.parametrize("suffix", ["", "?", "?&", "?accessType=DOWNLOAD&&", "?accessType=DOWNLOAD#part", "?accessType=DOWNLOAD&key=REVIEW_SAMPLE"])
def test_the_move_accepts_only_the_exact_retired_query_and_names_no_address_in_its_refusal(suffix: str) -> None:
    """Only ``?accessType=DOWNLOAD`` is the retired route's query. Any other query, none, or a fragment is refused, and the refusal echoes no part of it."""
    address = f"https://data.cdc.gov/api/views/swc5-untb/rows.csv{suffix}"
    with pytest.raises(ValueError) as refused:
        move.soda3_url(address)
    check(
        all(part not in str(refused.value) for part in ("REVIEW_SAMPLE", "data.cdc.gov", "swc5-untb", "#part")),
        f"the refusal names no address: {refused.value}",
    )
    check(move.soda3_url(retired("swc5-untb")) == soda3("swc5-untb"), "the exact retired address still moves")
