"""A production bootstrap supersedes the bucket-root capture of each unit it completes, and bronze retires that capture from the completion record.

The predecessor map is built here by hand from its written schema, so the reader is never checked against its own builder. The lake, the records and the
captures come from the completion record cases. Replacement coverage and the move of unchanged bytes across metadata generations are in
``test_bronze_bootstrap_generations.py``.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import bootstrap_supersession, bronze, bronze_pin, unit_records
from tests.support import check
from tests.test_bronze_completion_records import (
    COLLECTION,
    NEW,
    OLD,
    ROWS_LEGACY,
    ROWS_NEW,
    ROWS_OLD,
    UNIT_A,
    UNIT_B,
    UNIT_C,
    Lake,
    capture,
    config,
    list_raw,
    plain,
    pointer,
    refused,
    write_completion,
    write_stale,
)

BUCKET = "bucket"
OTHER_COLLECTION = "state/clinics"


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def entry(unit: str, snapshots: list[str], *, source: str = "CA", collection: str = COLLECTION) -> dict[str, Any]:
    return {"unit_sha256": unit, "source_id": source, "collection": collection, "snapshot_ids": sorted(snapshots)}


def digest_of(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


QUEUE_BYTES, SPECS_BYTES = b"queue", b"specs"


def document(units: list[dict[str, Any]], uncovered: list[str] | None = None, grouped: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """The map as its schema writes it: units, grouped identities and uncovered collections sorted, bound to the inputs and to themselves."""
    ordered = sorted(units, key=lambda item: item["unit_sha256"])
    shared = sorted(grouped or [], key=lambda item: item["unit_sha256"])
    absent = sorted(uncovered or [])
    return {
        "version": 1,
        "kind": "bootstrap_predecessors",
        "queue_sha256": hashlib.sha256(QUEUE_BYTES).hexdigest(),
        "specs_sha256": hashlib.sha256(SPECS_BYTES).hexdigest(),
        "units_sha256": digest_of(ordered),
        "units": ordered,
        "grouped_sha256": digest_of(shared),
        "grouped_units": shared,
        "uncovered_sha256": digest_of(absent),
        "uncovered_collections": absent,
    }


def rebind(body: dict[str, Any]) -> dict[str, Any]:
    """Recompute the self digests after a change, so a schema fault reaches its own check instead of the tamper check."""
    body["units_sha256"], body["grouped_sha256"], body["uncovered_sha256"] = (
        digest_of(body["units"]),
        digest_of(body["grouped_units"]),
        digest_of(body["uncovered_collections"]),
    )
    return body


def bundle_of(folder: Path, queue: bytes = QUEUE_BYTES, specs: bytes = SPECS_BYTES) -> tuple[Path, Path]:
    """The tracked inputs the map was built from, as the loader finds them: the queue file and the specifications file."""
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "queue.json").write_bytes(queue)
    (folder / "capture_specs.json").write_bytes(specs)
    return folder / "queue.json", folder / "capture_specs.json"


def install(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    units: list[dict[str, Any]],
    uncovered: list[str] | None = None,
    grouped: list[dict[str, Any]] | None = None,
) -> Path:
    path = tmp_path / "bootstrap_predecessors.json"
    path.write_text(json.dumps(document(units, uncovered, grouped)))
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", path)
    monkeypatch.setattr(bootstrap_supersession, "INPUTS", bundle_of(tmp_path / "bundle"))
    return path


@pytest.fixture(autouse=True)
def raw_read(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    list_raw(tmp_path, COLLECTION)
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")


def run(lake: Lake, tmp_path: Path, collection: str = COLLECTION) -> tuple[list[dict], list[dict]]:
    return bronze.discover(lake, BUCKET, config(tmp_path, collection=collection), ["hospitals"])


def test_a_completed_unit_loads_its_raw_capture_and_retires_its_bucket_root_predecessor_from_the_completion_record(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    record = write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    inputs, unselected = run(lake, tmp_path)
    check([item["key"] for item in inputs] == [new["objects"][0]["key"]], "only the raw capture loads")
    retired = [item for item in unselected if item.get("retired") and item["copy"]["key"] == old["objects"][0]["key"]]
    check(len(retired) == 1, "the bucket-root capture is listed as one retired observation")
    audit = json.loads(retired[0]["copy"]["retirement_record_json"])
    check(audit["reason"] == "superseded_by_newer_record" and audit["record_key"] == record, f"the audit names the completion record: {audit}")
    check(audit["key"] == old["objects"][0]["key"] and audit["sha256"] == old["objects"][0]["sha256"], "the audit carries the object's key and digest")


def test_a_grouped_identity_is_refused_by_name_and_retires_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__first", files=[("data", "data.csv", ROWS_OLD)])
    capture(lake, root="", snapshot="CA__second", files=[("data", "data.csv", ROWS_LEGACY)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    record = write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [], grouped=[entry(UNIT_A, ["CA__first", "CA__second"])])
    check(
        refused(lambda: run(lake, tmp_path), record, "grouped identity", "2 queue units"),
        "one completion may not retire the history of several units that share a request identity",
    )


def test_a_unit_without_a_completion_record_leaves_its_bucket_root_capture_unexplained_and_stops_naming_the_collection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    check(
        refused(lambda: run(lake, tmp_path), "hospitals: 1 stored objects are named by no completion or stale record", old["objects"][0]["key"], COLLECTION),
        "no completion record means the capture is still the unit's only one and nothing explains it",
    )


def test_a_missing_map_explains_nothing(tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    check(refused(lambda: run(lake, tmp_path), "named by no completion or stale record", old["objects"][0]["key"]), "no map, no retirement")


def test_a_capture_of_another_unit_is_not_retired_by_this_units_completion(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__mine", files=[("data", "data.csv", ROWS_OLD)])
    theirs = capture(lake, root="", snapshot="CA__theirs", files=[("data", "data.csv", ROWS_LEGACY)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__mine"]), entry(UNIT_B, ["CA__theirs"])])
    check(
        refused(lambda: run(lake, tmp_path), "named by no completion or stale record", theirs["objects"][0]["key"]),
        "the other unit's capture stays unexplained",
    )


@pytest.mark.parametrize("field,value", [("source_id", "OTHER"), ("collection", OTHER_COLLECTION)])
def test_a_completion_record_that_disagrees_with_the_map_entry_of_its_unit_is_refused_by_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, field: str, value: str
) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    record = write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [{**entry(UNIT_A, ["CA__old"]), field: value}])
    check(
        refused(lambda: run(lake, tmp_path), record, "bootstrap predecessor"),
        f"a record whose {field} differs from the map entry stops the run naming the record",
    )


def test_a_stale_only_unit_keeps_loading_its_bucket_root_capture_as_stale_and_the_map_does_not_retire_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    write_stale(lake, UNIT_A, "bronze_aaaaaaaa", NEW, [pointer(old["objects"][0], OLD, "")], reason="host_refused")
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    inputs, _ = run(lake, tmp_path)
    check(
        [(item["key"], item["freshness"]) for item in inputs] == [(old["objects"][0]["key"], "stale")],
        "the stale pointer wins: the capture loads, labelled stale",
    )


def test_a_unit_that_has_both_records_retires_the_predecessor_the_stale_record_does_not_name(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, OLD)
    write_stale(lake, UNIT_A, "bronze_bbbbbbbb", NEW, [pointer(new["objects"][0], OLD, "raw/")])
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    inputs, unselected = run(lake, tmp_path)
    check([(item["key"], item["freshness"]) for item in inputs] == [(new["objects"][0]["key"], "stale")], "the stale record names the completion's objects")
    check(any(item.get("retired") and item["copy"]["key"] == old["objects"][0]["key"] for item in unselected), "the bucket-root predecessor is retired")


def test_a_map_snapshot_with_no_stored_capture_changes_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__never_stored"]), entry(UNIT_C, ["CA__other"], collection=OTHER_COLLECTION)])
    inputs, _ = run(lake, tmp_path)
    check([item["key"] for item in inputs] == [new["objects"][0]["key"]], "an entry for a capture that is not in storage is ignored")


def test_a_predecessor_snapshot_with_other_roles_retires_every_data_object_a_table_selects(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", b"n,m\n1,2\n")])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    _, unselected = run(lake, tmp_path)
    gone = {item["copy"]["key"] for item in unselected if item.get("retired")}
    check(
        gone >= {item["key"] for item in old["objects"] if item["role"] == "data"}, "every object of the predecessor snapshot that a table selects is retired"
    )


def broken(units: list[dict[str, Any]], change: Any, *, bind: bool = True) -> dict[str, Any]:
    body = document(units, [OTHER_COLLECTION])
    change(body)
    return rebind(body) if bind else body


MAP_FAULTS = {
    "unknown_version": (lambda body: body.update(version=2), "has other fields than its schema"),
    "wrong_kind": (lambda body: body.update(kind="retired_objects"), "has other fields than its schema"),
    "unit_sha256_not_a_digest": (lambda body: body["units"][0].update(unit_sha256="not-a-digest"), "a unit key is 64 lowercase hex digits"),
    "empty_snapshot_list": (lambda body: body["units"][0].update(snapshot_ids=[]), "names no snapshot ID"),
    "two_snapshots_for_a_plain_unit": (lambda body: body["units"][0].update(snapshot_ids=["CA__a", "CA__b"]), "exactly one snapshot"),
    "collection_not_publisher_slash_collection": (lambda body: body["units"][0].update(collection="nocollection"), "no source or no <publisher>/<collection>"),
    "extra_field": (lambda body: body["units"][0].update(note="free text"), "unit entry has other fields"),
    "uncovered_not_a_collection": (lambda body: body.update(uncovered_collections=["nocollection"]), "uncovered collections"),
    "uncovered_unsorted": (lambda body: body.update(uncovered_collections=["state/b", "state/a"]), "uncovered collections"),
    "grouped_with_one_snapshot": (lambda body: body["grouped_units"].append(entry(UNIT_B, ["CA__only"])), "at least two snapshots"),
}


@pytest.mark.parametrize("name", sorted(MAP_FAULTS))
def test_a_malformed_map_is_refused_by_its_own_rule(tmp_path: Path, name: str) -> None:
    change, reason = MAP_FAULTS[name]
    path = tmp_path / "map.json"
    path.write_text(json.dumps(broken([entry(UNIT_A, ["CA__old"])], change)))
    with pytest.raises(bronze.BronzeError, match="bootstrap_predecessors") as caught:
        bootstrap_supersession.load(path, bundle_of(tmp_path / "bundle"))
    check(reason in str(caught.value), f"{name}: {caught.value}")


@pytest.mark.parametrize("name", ["units_edited", "uncovered_edited", "grouped_edited"])
def test_an_edited_map_is_refused_by_its_digests(tmp_path: Path, name: str) -> None:
    edits = {
        "units_edited": lambda body: body["units"][0]["snapshot_ids"].append("CA__added"),
        "uncovered_edited": lambda body: body["uncovered_collections"].append("state/extra"),
        "grouped_edited": lambda body: body["grouped_units"].append(entry(UNIT_B, ["CA__a", "CA__b"])),
    }
    path = tmp_path / "map.json"
    path.write_text(json.dumps(broken([entry(UNIT_A, ["CA__old"])], edits[name], bind=False)))
    with pytest.raises(bronze.BronzeError, match="differ from the digests the file records"):
        bootstrap_supersession.load(path, bundle_of(tmp_path / "bundle"))


def test_a_map_built_from_another_queue_or_other_specifications_is_refused_at_load(tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__old"])])))
    with pytest.raises(bronze.BronzeError, match="queue.json differs from the queue the map was built from"):
        bootstrap_supersession.load(path, bundle_of(tmp_path / "other_queue", queue=b"another queue"))
    with pytest.raises(bronze.BronzeError, match="capture_specs.json differs from the specifications the map was built from"):
        bootstrap_supersession.load(path, bundle_of(tmp_path / "other_specs", specs=b"other specifications"))
    check(
        bootstrap_supersession.load(path, bundle_of(tmp_path / "same")).units[UNIT_A].snapshots == frozenset({"CA__old"}),
        "the inputs the map was built from load it",
    )


def test_a_map_whose_inputs_cannot_be_read_is_refused_rather_than_trusted(tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__old"])])))
    with pytest.raises(bronze.BronzeError, match="cannot be checked"):
        bootstrap_supersession.load(path, (tmp_path / "absent_queue.json", tmp_path / "absent_specs.json"))


def test_the_map_is_checked_against_the_tracked_inputs_by_default(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__old"])])))
    check(
        (Path("config/acquisition/baseline_run/queue.json"), Path("config/acquisition/baseline_run/capture_specs.json")) == bootstrap_supersession.INPUTS,
        "the loader reads the tracked queue and specifications",
    )
    with pytest.raises(bronze.BronzeError, match="differs from the queue the map was built from"):
        bootstrap_supersession.load(path)


def test_a_map_that_repeats_a_unit_or_gives_one_snapshot_to_two_units_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__old"]), entry(UNIT_A, ["CA__other"])])))
    with pytest.raises(bronze.BronzeError, match="repeats"):
        bootstrap_supersession.load(path, bundle_of(tmp_path / "bundle"))
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__old"]), entry(UNIT_B, ["CA__old"])])))
    with pytest.raises(bronze.BronzeError, match="two units"):
        bootstrap_supersession.load(path, bundle_of(tmp_path / "bundle"))


def test_the_map_loads_what_a_sound_file_holds(tmp_path: Path) -> None:
    path = tmp_path / "map.json"
    path.write_text(json.dumps(document([entry(UNIT_A, ["CA__b"])], [OTHER_COLLECTION, COLLECTION], [entry(UNIT_B, ["CA__x", "CA__y"])])))
    loaded = bootstrap_supersession.load(path, bundle_of(tmp_path / "bundle"))
    check(loaded.units[UNIT_A].snapshots == frozenset({"CA__b"}), "the snapshot of a unit")
    check(loaded.grouped[UNIT_B].snapshots == frozenset({"CA__x", "CA__y"}), "the snapshots of a grouped identity")
    check(loaded.uncovered == frozenset({OTHER_COLLECTION, COLLECTION}), "the uncovered collections")
    check(bootstrap_supersession.load(tmp_path / "absent.json").units == {}, "a missing file holds no unit")


def test_a_collection_no_queue_unit_covers_stops_naming_the_collection_and_the_missing_unit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    install(monkeypatch, tmp_path, [], uncovered=[COLLECTION])
    check(
        refused(lambda: run(lake, tmp_path), "hospitals", COLLECTION, "no bootstrap queue unit", "owner"),
        "the refusal names the table, the collection and what is missing, and says who decides",
    )


def test_the_uncovered_refusal_does_not_reach_a_collection_the_map_does_not_list(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    install(monkeypatch, tmp_path, [], uncovered=[OTHER_COLLECTION])
    check(
        refused(lambda: run(lake, tmp_path), "named by no completion or stale record", old["objects"][0]["key"], COLLECTION),
        "another collection's entry changes nothing here: the capture is unexplained",
    )


def test_a_collection_that_gained_a_record_since_the_map_was_built_follows_its_records(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [], uncovered=[COLLECTION])
    check(
        refused(lambda: run(lake, tmp_path), "named by no completion or stale record"),
        "a collection with a record is explained by its records alone, so the unexplained capture still stops it",
    )


def test_an_uncovered_collection_admits_nothing_that_the_refusal_function_does_not_decide(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    install(monkeypatch, tmp_path, [], uncovered=[COLLECTION])
    check(hasattr(unit_records, "refuse_uncovered"), "the owner's choice switches one function")
    check(not hasattr(bootstrap_supersession, "declare_uncovered"), "no admission rule is built before the owner decides")


def test_a_retired_list_entry_retires_its_object_exactly_and_a_live_neighbour_still_loads(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW), ("data", "extra_data.csv", ROWS_LEGACY)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    gone = old["objects"][0]
    listing = tmp_path / "retired.json"
    listing.write_text(json.dumps({"version": 1, "objects": [{"key": gone["key"], "version_id": gone["version_id"], "sha256": gone["sha256"]}]}))
    retired = bronze.load_retired(listing)
    inputs, unselected = bronze.discover(lake, BUCKET, config(tmp_path), ["hospitals"], retired)
    check(
        sorted(item["file_name"] for item in inputs) == ["data.csv", "extra_data.csv"] and {item["snapshot_id"] for item in inputs} == {"CA__new"},
        "the live captures load",
    )
    record = next(item["copy"]["retirement_record_json"] for item in unselected if item.get("retired") and item["copy"]["key"] == gone["key"])
    check(json.loads(record)["key"] == gone["key"] and "reason" not in json.loads(record), f"the listed object carries the list's own audit record: {record}")
    other = next(item["copy"]["retirement_record_json"] for item in unselected if item.get("retired") and item["copy"]["key"] == old["objects"][1]["key"])
    check(json.loads(other)["reason"] == "superseded_by_newer_record", "its neighbour is retired by the completion record, not by the list")
    bare, _ = bronze.discover(lake, BUCKET, config(tmp_path), ["hospitals"])
    check(len(bare) == 2, "without the list the same two inputs load, so the list is what retired the object")


def test_a_predecessor_is_retired_only_when_its_replacement_passes_the_same_tables_selector(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A table that selects one exact legacy snapshot ID keeps that file loaded when the replacement carries another snapshot ID."""
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__legacy", files=[("data", "data.csv", ROWS_OLD)])
    new = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__legacy"])])
    tables = config(tmp_path)
    tables["tables"][0]["snapshot_pattern"] = "^CA__legacy$"
    inputs, unselected = bronze.discover(lake, BUCKET, tables, ["hospitals"])
    check(
        [(item["key"], item["freshness"], item["stale_reason"]) for item in inputs] == [(old["objects"][0]["key"], "stale", "replacement_incomplete")],
        f"the legacy file stays the loaded data, stale, because the table cannot select the replacement: {inputs}",
    )
    check(not any(item.get("retired") and item["copy"]["key"] == old["objects"][0]["key"] for item in unselected), "the legacy file is not retired")


def with_nested_member(lake: Lake, stored: dict[str, Any]) -> dict[str, Any]:
    ref = stored["manifest"]
    manifest = json.loads(lake.objects.pop((ref["key"], ref["version_id"])))
    manifest["objects"][0]["member_chain"] = ["archive.zip", "nested/data.csv"]
    raw = json.dumps(manifest).encode()
    ref.update(version_id=lake.put(ref["key"], raw), sha256=hashlib.sha256(raw).hexdigest(), byte_count=len(raw))
    return stored


def test_a_nested_archive_selector_is_tested_with_the_full_member_path_before_a_predecessor_is_retired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    with_nested_member(lake, capture(lake, root="", snapshot="CA__legacy", files=[("data", "data.csv", ROWS_OLD)]))
    new = with_nested_member(lake, capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)]))
    write_completion(lake, new, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__legacy"])])
    tables = config(tmp_path)
    tables["tables"][0].pop("dataset_ids", None)
    tables["tables"][0].update(member_pattern=r"^nested/data\.csv$", snapshot_pattern="^CA__legacy$")
    inputs, _ = bronze.discover(lake, BUCKET, tables, ["hospitals"])
    check(
        [(item["snapshot_id"], item["freshness"], item["stale_reason"]) for item in inputs] == [("CA__legacy", "stale", "replacement_incomplete")],
        f"the legacy member stays loaded because the table cannot select the replacement's full path: {inputs}",
    )


def of_table(entries: list[dict[str, Any]], table: str, collection: str) -> list[dict[str, Any]]:
    """The unselected entries of one table: by the table of the copy, or by collection for an entry without one."""
    return [item for item in entries if (item["copy"]["table"] == table if "copy" in item else item["collection"] == collection)]


@pytest.mark.parametrize(
    ("recorded", "shared"),
    [(True, False), (False, False), (True, True)],
    ids=["its raw capture has a record", "no queue unit covers it", "it names a stored file of the listed one"],
)
def test_an_unlisted_collection_loads_what_it_loads_with_the_switch_off_beside_a_listed_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, recorded: bool, shared: bool
) -> None:
    lake = Lake()
    kept = [("data", name, b"a,b\n7,8\n") for name in ("kept_data.csv", "same_data.csv")]
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD), *kept])
    for snapshot in ("CA__three", "CA__four") if shared else ():
        named = [{"role": "data", "dataset_id": "ca", "object": {"bucket": BUCKET, **plain(old["objects"][1])}}]
        manifest = {"snapshot_id": snapshot, "source_id": "CA", "dataset_id": "ca", "release_id": "2026-01-01", "objects": named}
        lake.put(f"{OTHER_COLLECTION}/manifests/release_date=2026-01-01/{snapshot}/ca/manifest.json", json.dumps(manifest).encode())
    write_completion(lake, capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)]), UNIT_A, NEW)
    for snapshot, name in (("CA__one", "data.csv"), ("CA__two", "more_data.csv")):
        capture(lake, root="", snapshot=snapshot, files=[("data", name, ROWS_LEGACY)], collection=OTHER_COLLECTION)
    theirs = capture(lake, root="raw/", snapshot="CA__clinics", files=[("data", "data.csv", ROWS_NEW)], collection=OTHER_COLLECTION)
    if recorded:
        write_completion(lake, theirs, UNIT_B, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])], uncovered=[OTHER_COLLECTION])
    tables = config(tmp_path)
    tables["tables"].append({**tables["tables"][0], "table": "clinics", "collection": OTHER_COLLECTION})
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    _, unselected = bronze.discover(lake, BUCKET, tables, ["clinics"])
    history = [{**item["copy"], "_object_key": "published_key", "retired": False} for item in unselected if item.get("identical_copy")]
    history = [{**row, "s3_key": row["key"], "s3_version_id": row["version_id"]} for row in history]
    check(len(history) == 1 + shared, "the second file has the bytes of the first")
    off = bronze.discover(lake, BUCKET, tables, ["clinics"], previous_observations=history)
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    listed = bronze.discover(lake, BUCKET, tables, ["hospitals"])
    lake.listed.clear()
    inputs, unselected = bronze.discover(lake, BUCKET, tables, ["hospitals", "clinics"], previous_observations=history)
    check([item for item in inputs if item["table"] == "clinics"] == off[0], "the unlisted collection loads its switch-off inputs")
    check(of_table(unselected, "clinics", OTHER_COLLECTION) == off[1], "and reports the same other files")
    check([item for item in inputs if item["table"] == "hospitals"] == listed[0], "the listed collection loads what it loads alone")
    check({item["freshness"] for item in listed[0]} == {"current", "stale"}, "the listed collection labels the file its new record does not provide")
    check(of_table(unselected, "hospitals", COLLECTION) == listed[1], "and reports the same other files")
    check(not any(prefix.startswith(f"raw/{OTHER_COLLECTION}/") for prefix in lake.listed), f"the unlisted raw folder is never listed: {lake.listed}")
    copies = bronze_pin.build_inventory(lake, BUCKET, tables, ["hospitals", "clinics"])["copies"]
    check([row[0] for row in copies] == ["hospitals"], f"only the listed collection's other copy is pinned, the unlisted one has {len(history)}: {copies}")


def test_an_empty_table_of_an_unlisted_collection_stops_no_load_of_a_listed_one(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    write_completion(lake, capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)]), UNIT_A, NEW)
    tables = config(tmp_path)
    tables["tables"].append({**tables["tables"][0], "table": "clinics", "collection": OTHER_COLLECTION})
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    check(bronze.discover(lake, BUCKET, tables, ["clinics"])[0] == [], "with the switch off the table has no input and no stop")
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    inputs, _ = bronze.discover(lake, BUCKET, tables, ["hospitals", "clinics"])
    check([item["table"] for item in inputs] == ["hospitals"], f"the same with the switch on: {inputs}")


def test_a_listed_collection_with_an_unnamed_root_file_stops_by_table_name_beside_an_unlisted_one(tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    capture(lake, root="", snapshot="CA__clinics", files=[("data", "data.csv", ROWS_LEGACY)], collection=OTHER_COLLECTION)
    tables = config(tmp_path)
    tables["tables"].append({**tables["tables"][0], "table": "clinics", "collection": OTHER_COLLECTION})
    check(
        refused(
            lambda: bronze.discover(lake, BUCKET, tables, ["hospitals", "clinics"]),
            "hospitals: 1 stored objects are named by no completion or stale record",
            old["objects"][0]["key"],
        ),
        "the refusal names the table of the listed collection",
    )
