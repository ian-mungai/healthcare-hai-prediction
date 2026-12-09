"""The predecessor map is built from the locked bootstrap queue and its specifications, and the committed file is exactly that build."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import bootstrap_predecessors, bootstrap_supersession
from tests.support import check

KEY_A, KEY_B, KEY_C = (hashlib.sha256(name).hexdigest() for name in (b"a", b"b", b"c"))
QUEUE, SPECS = hashlib.sha256(b"queue").hexdigest(), hashlib.sha256(b"specs").hexdigest()


def units() -> list[dict[str, Any]]:
    return [
        {"snapshot_id": "CA__2", "source_id": "CA", "disposition": "direct_download"},
        {"snapshot_id": "CA__1", "source_id": "CA", "disposition": "direct_download"},
        {"snapshot_id": "NY__1", "source_id": "NY", "disposition": "api"},
        {"snapshot_id": "FL__1", "source_id": "FL", "disposition": "api"},
        {"snapshot_id": "HUD__1", "source_id": "HUD", "disposition": "approved_manual"},
    ]


def identify(unit: dict[str, Any], spec: Mapping[str, Any]) -> tuple[str | None, str]:
    """A stand-in for the writer's own unit key and collection: CA units share one request, NY and FL have their own."""
    return {"CA": (KEY_A, "state/hospitals"), "NY": (KEY_B, "state/clinics"), "FL": (KEY_C, "state/hospitals"), "HUD": (None, "state/hud")}[unit["source_id"]]


TABLES = ["state/hospitals", "state/clinics", "state/hud", "state/reports", "federal/documents"]


def build(queue: list[dict[str, Any]] | None = None, tables: list[str] | None = None) -> dict[str, Any]:
    queue = units() if queue is None else queue
    return bootstrap_predecessors.build(queue, {unit["snapshot_id"]: {} for unit in queue}, QUEUE, SPECS, identify, TABLES if tables is None else tables)


def test_each_plain_unit_has_one_entry_with_its_one_snapshot_sorted_by_unit_key() -> None:
    body = build()
    by_key = {item["unit_sha256"]: item for item in body["units"]}
    check(by_key[KEY_B]["snapshot_ids"] == ["NY__1"] and by_key[KEY_C]["snapshot_ids"] == ["FL__1"], f"one snapshot each: {by_key}")
    check(by_key[KEY_B]["source_id"] == "NY" and by_key[KEY_B]["collection"] == "state/clinics", "the entry carries the source and the collection")
    check([item["unit_sha256"] for item in body["units"]] == sorted([KEY_B, KEY_C]), "entries are sorted by unit key")


def test_units_that_share_one_request_identity_are_grouped_and_never_retire_anything() -> None:
    body = build()
    check([item["snapshot_ids"] for item in body["grouped_units"]] == [["CA__1", "CA__2"]], f"the group keeps every snapshot sorted: {body['grouped_units']}")
    check(
        KEY_A not in {item["unit_sha256"] for item in body["units"]},
        "a grouped identity is not a plain unit, so one completion cannot retire the group's history",
    )
    check(body["grouped_units"][0]["unit_sha256"] == KEY_A, "the group names its request identity")


def test_a_manual_unit_has_no_entry_because_capture_mode_never_completes_it() -> None:
    check(all("HUD__1" not in item["snapshot_ids"] for item in build()["units"]), "a manual unit is not in the map")


def test_the_collections_of_the_table_map_that_no_queue_unit_routes_to_are_listed_sorted() -> None:
    check(build()["uncovered_collections"] == ["federal/documents", "state/reports"], f"two collections have no unit: {build()['uncovered_collections']}")
    check(build(tables=["state/clinics", "state/hospitals"])["uncovered_collections"] == [], "none when every collection has a unit")
    check("state/hospitals" not in build()["uncovered_collections"], "a collection whose units are all grouped still has units")


def test_a_collection_only_a_manual_unit_covers_is_not_uncovered() -> None:
    queue = [*units(), {"snapshot_id": "HUD__2", "source_id": "HUD", "disposition": "approved_manual"}]

    def identify_all(unit: dict[str, Any], spec: Mapping[str, Any]) -> tuple[str | None, str]:
        return {"CA": (KEY_A, "state/hospitals"), "NY": (KEY_B, "state/clinics"), "FL": (KEY_C, "state/hospitals"), "HUD": (None, "federal/documents")}[
            unit["source_id"]
        ]

    body = bootstrap_predecessors.build(queue, {unit["snapshot_id"]: {} for unit in queue}, QUEUE, SPECS, identify_all, TABLES)
    check("federal/documents" not in body["uncovered_collections"], "a manual unit has its stale record, so its collection is covered")


def test_the_map_binds_the_queue_the_specifications_and_its_own_units_by_digest() -> None:
    body = build()
    check(body["queue_sha256"] == QUEUE and body["specs_sha256"] == SPECS, "the inputs' digests")
    check(body["units_sha256"] == bootstrap_supersession.units_digest(body["units"]), "the units' digest")
    check(body["uncovered_sha256"] == bootstrap_supersession.units_digest(body["uncovered_collections"]), "the uncovered collections' digest")
    check(body["grouped_sha256"] == bootstrap_supersession.units_digest(body["grouped_units"]), "the grouped identities' digest")


def test_one_request_with_two_sources_or_collections_is_refused() -> None:
    def odd(unit: dict[str, Any], spec: Mapping[str, Any]) -> tuple[str | None, str]:
        return KEY_A, "state/hospitals" if unit["snapshot_id"] == "CA__1" else "state/other"

    with pytest.raises(bootstrap_predecessors.PredecessorError, match="one unit key"):
        bootstrap_predecessors.build(units(), {unit["snapshot_id"]: {} for unit in units()}, QUEUE, SPECS, odd, TABLES)


def test_a_unit_without_a_specification_is_refused_by_name() -> None:
    with pytest.raises(bootstrap_predecessors.PredecessorError, match="CA__2"):
        bootstrap_predecessors.build(units(), {"CA__1": {}, "NY__1": {}, "HUD__1": {}}, QUEUE, SPECS, identify, TABLES)


def test_the_encoded_map_is_read_back_by_the_bronze_loader(tmp_path: Path) -> None:
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    (bundle / "queue.json").write_bytes(b"queue")
    (bundle / "capture_specs.json").write_bytes(b"specs")
    path = tmp_path / "map.json"
    path.write_bytes(bootstrap_predecessors.encode(build()))
    loaded = bootstrap_supersession.load(path, (bundle / "queue.json", bundle / "capture_specs.json"))
    check(set(loaded.units) == {KEY_B, KEY_C} and set(loaded.grouped) == {KEY_A} and loaded.queue_sha256 == QUEUE, "the loader accepts what the builder writes")
    check(path.read_bytes().endswith(b"\n") and json.loads(path.read_bytes()) == build(), "the file is the document plus one final newline")


def test_the_committed_map_loads_against_the_tracked_inputs_and_holds_one_snapshot_for_each_unit() -> None:
    loaded = bootstrap_supersession.load()
    check(loaded.units and all(len(unit.snapshots) == 1 for unit in loaded.units.values()), "a unit key names one queue unit, so no identity is shared")
    check(loaded.grouped == {}, "the tracked queue has no grouped identity: its member and plan item selections tell the units apart")
    check(not set(loaded.grouped) & set(loaded.units), "no key is both plain and grouped")


def test_the_committed_map_has_no_unit_of_a_collection_the_bronze_table_map_does_not_read() -> None:
    tables = json.loads(Path("config/lakehouse/bronze_tables.json").read_text(encoding="utf-8"))["tables"]
    loaded = bootstrap_supersession.load()
    check(
        {unit.collection for unit in loaded.units.values()} <= {table["collection"] for table in tables},
        "bronze reads no unit of a collection that left its scope",
    )
    check(loaded.uncovered <= {table["collection"] for table in tables}, "an uncovered collection is one of the table map")


def test_the_committed_map_is_the_build_of_the_tracked_queue_and_specifications() -> None:
    problems = bootstrap_predecessors.check()
    check(problems == [], f"the committed map differs from a rebuild: {problems}")


def test_check_names_a_map_that_differs(tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    stale = build()
    stale["queue_sha256"] = "0" * 64
    path.write_bytes(bootstrap_predecessors.encode(stale))
    problems = bootstrap_predecessors.check(path)
    check(any("differs" in problem for problem in problems), f"a stale map is named: {problems}")
    check(bootstrap_predecessors.check(tmp_path / "absent.json") != [], "a missing file is a problem")
