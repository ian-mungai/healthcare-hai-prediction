"""Socrata retired its file export route ``/api/views/<id>/rows.csv?accessType=DOWNLOAD`` (HTTP 410 ``feature_deprecated``, deprecated Oct 7 2026).

The bootstrap queue's Socrata units request the SODA3 export ``/api/v3/views/<id>/export.csv`` instead. These cases check the committed
queue and specification and a redownload of a capture stored before the move. ``tests/test_socrata_export_bronze.py``
runs the moved units through the real capture into bronze's reader.
"""

from __future__ import annotations

import hashlib
import json
import re
import urllib.parse
from pathlib import Path

import pytest

from scripts.acquisition import capture as captures
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition import redownload as harness
from scripts.acquisition.capture import capture, receipt_validator
from scripts.acquisition.run_redownload_e2e import Fixture
from scripts.acquisition.source_registry import load_registry, read_json
from scripts.acquisition.tests.task_fixture import task_run
from scripts.acquisition.tests.test_task_owners import TaskS3, Web, opener, storage
from scripts.acquisition.transport import Limits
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
ENDED = "anag-cw7u"
# The query of the retired route, as a capture from it records the query.
RETIRED_QUERY = {"accessType": ["DOWNLOAD"]}


def committed() -> tuple[dict, dict]:
    queue = json.loads((BASELINE / "queue.json").read_bytes())
    specs = json.loads((BASELINE / "capture_specs.json").read_text(encoding="utf-8"))
    return queue, specs


def soda3(dataset: str) -> str:
    return f"https://{MOVED[dataset][1]}/api/v3/views/{dataset}/export.csv"


def retired(dataset: str) -> str:
    return f"https://{MOVED[dataset][1]}/api/views/{dataset}/rows.csv?accessType=DOWNLOAD"


def moved_units(queue: dict) -> dict[str, dict]:
    """The queue unit of each moved dataset that the queue still requests: the one unit of its source and host whose address names the dataset, on either
    route. HealthData.gov ended the HHS address in Dec 2026, so that unit has left the queue."""
    found: dict[str, list[dict]] = {dataset: [] for dataset in MOVED if dataset != ENDED}
    for unit in queue["queue"]:
        parts = urllib.parse.urlsplit(unit["url"])
        for dataset in found:
            source, host = MOVED[dataset]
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
    ended = [item["unit"] for item in queue["derived_from"]["retired_units"]["units"] if item["unit"]["url"] == soda3(ENDED)]
    check(record.get("moved") == sorted(unit["snapshot_id"] for unit in [*units.values(), *ended]), f"the queue records which units moved: {record}")


@pytest.fixture
def raw_route(monkeypatch: pytest.MonkeyPatch) -> None:
    """The storage path of a task run: the collection layout, no approved hosts file inherited and the raw capture root."""
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        # Set before the removal, so the teardown restores the variable even when the run under test sets it.
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")


def old_places_capture(monkeypatch: pytest.MonkeyPatch, folder: Path, body: bytes) -> tuple[Fixture, dict]:
    """A PLACES capture stored before the move: fetched from the retired route with the query it sent, recorded in its export selection, and the queue
    unit that now asks the SODA3 export for it."""
    registry = load_registry()
    queue, specs = committed()
    unit = moved_units(queue)["swc5-untb"]
    template = specs["specs"][unit["snapshot_id"]]["receipt_template"]
    selections = template["export_selections"] | {"query": RETIRED_QUERY}
    plan = template | {"route_id": "PLACES:file:001", "file_name": "rows.csv", "expected_format": "csv", "export_selections": selections}
    with monkeypatch.context() as earlier:
        earlier.delenv("HAI_CAPTURE_ROOT", raising=False)
        # Stored before Socrata retired the route, when capture preparation still accepted it.
        earlier.setattr(captures, "on_retired_route", lambda url: False)
        limits = Limits(attempts=1, timeout_seconds=5, max_seconds=30)
        receipt = capture(plan, folder / "stored", registry, receipt_validator(), limits, opener(Web({retired("swc5-untb"): body})))
    stored = read_json(receipt)
    check(stored["acquisition"]["export_selections"]["query"] == RETIRED_QUERY, "the old capture records the query it sent")
    fixture = Fixture(folder)
    entry = {
        "snapshot_id": stored["snapshot_id"],
        "source_id": "PLACES",
        "receipt": str(receipt.relative_to(folder)),
        "receipt_sha256": hashlib.sha256(receipt.read_bytes()).hexdigest(),
        "url": soda3("swc5-untb"),
        "mode": "file",
        "bytes": len(body),
        "pages": 1,
        "disposition": "direct_download",
        "route": "publisher_url",
        "flags": [],
    }
    fixture.entries.append(entry)
    return fixture, entry


def test_a_redownload_of_an_old_places_capture_records_the_query_the_soda3_request_sent(
    raw_route: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The fresh receipt keeps the stored capture's reviewed scope but states the request it made: the SODA3 address and no retired query."""
    body = b"Year,StateAbbr,LocationName\n2023,CA,Alameda\n"
    fixture, entry = old_places_capture(monkeypatch, tmp_path, body)
    bucket = TaskS3()
    run = task_run(tmp_path, fixture, opener=opener(Web({soda3("swc5-untb"): body})), task_storage=storage(bucket))
    check(harness.execute(run)["outcomes"] == {"exact_match": 1}, "the SODA3 bytes match the stored capture")
    fresh = json.loads(bucket.objects[(harness.outcome(run, entry["snapshot_id"]) or {})["stored"]["receipt"]["key"]][1])
    acquisition = fresh["acquisition"]
    check(acquisition["requested_url"] == soda3("swc5-untb"), f"the fresh receipt names the SODA3 request: {acquisition['requested_url']}")
    selections = acquisition["export_selections"]
    check(selections["query"] == {}, f"the fresh selection records the query the SODA3 request sent, none: {selections}")
    check(selections["dataset_id"] == "swc5-untb" and selections["scope"] == "whole publisher release", f"the reviewed selection is kept: {selections}")
