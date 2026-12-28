"""A bootstrap replaces published bucket-root captures with raw captures: bytes that did not change move across metadata generations, and a predecessor
is retired only where a usable replacement exists.

Every case publishes a real metadata generation from a bucket-root capture with the raw read off, stores the replacement under ``raw/`` with a
completion record, switches the raw read on and runs real discovery, the metadata build and the successor check. The map is built by hand from its
written schema.
"""

from __future__ import annotations

import hashlib
import json
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import bootstrap_supersession, bronze, bronze_metadata, bronze_pin, bronze_run, unit_records
from tests.support import SYNTHETIC_DATA_KEY, check
from tests.test_bronze_bootstrap_supersession import entry, install
from tests.test_bronze_completion_records import COLLECTION as COMPLETION_COLLECTION
from tests.test_bronze_completion_records import (
    MID,
    NEW,
    OLD,
    ROWS_LEGACY,
    ROWS_NEW,
    ROWS_OLD,
    UNIT_A,
    UNIT_B,
    Lake,
    capture,
    list_raw,
    pointer,
    refused,
    write_completion,
    write_stale,
)
from tests.test_bronze_completion_records import config as completion_config
from tests.test_bronze_completion_records import digest as content_digest

BUCKET = "bucket"
COLLECTION = "state/hospitals"
NOTES_OLD = b"name,meaning\nx,y\n"
NAMES = ["hospitals", "hospital_notes"]


@pytest.fixture(autouse=True)
def task_settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DATA_KEY_ARN", SYNTHETIC_DATA_KEY)
    list_raw(tmp_path, COLLECTION)


def table_map(tmp_path: Path) -> dict[str, Any]:
    tables = [
        {"table": "hospitals", "group": "r", "collection": COLLECTION, "member_pattern": "data\\.csv$", "format": "csv"},
        {"table": "hospital_notes", "group": "r", "collection": COLLECTION, "member_pattern": "notes\\.csv$", "format": "csv", "roles": ["dictionary"]},
    ]
    path = tmp_path / "tables.json"
    path.write_text(json.dumps({"version": 1, "namespace": "bronze", "tables": tables}))
    return bronze.load_table_map(path) | {bronze.RAW_READ.stem: [COLLECTION]}  # a case loads the map with the raw read off and turns it on later


def with_notes(files: list[tuple[str, str, bytes]]) -> list[tuple[str, str, bytes]]:
    """Every capture carries a dictionary, because the metadata generation needs an observation for each committed table."""
    return files if any(name == "notes.csv" for _, name, _ in files) else [*files, ("dictionary", "notes.csv", NOTES_OLD)]


def data_inputs(inputs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [item for item in inputs if item["table"] == "hospitals"]


def step(
    lake: bronze.Storage,
    tables: dict[str, Any],
    previous: list[dict[str, Any]],
    leaving: tuple[str, ...] = (),
    retired: bronze.RetiredObjects | None = None,
    chosen: tuple[str, ...] = tuple(NAMES),
) -> tuple[list[dict], list[dict], list[dict]]:
    """One bronze run as the entry point makes it: discovery with the published history, the metadata build and the successor check."""
    inputs, unselected = discover_after(lake, tables, previous, retired, chosen)
    rows = bronze_metadata.build(list(chosen), inputs, unselected, previous, NAMES, leaving=leaving)
    bronze_metadata.validate_successor(previous, rows, leaving)
    return inputs, unselected, rows


def discover_after(
    lake: bronze.Storage,
    tables: dict[str, Any],
    previous: list[dict[str, Any]],
    retired: bronze.RetiredObjects | None = None,
    chosen: tuple[str, ...] = tuple(NAMES),
) -> tuple[list[dict], list[dict]]:
    """The discovery of a load, which knows the published history."""
    keys = {(row["table_name"], row["sha256"]): row["_object_key"] for row in previous if row["kind"] == "object"}
    observed = {(row["table_name"], row["sha256"]): row["observation_id"] for row in previous if row["kind"] == "object"}
    retired_before = {row["observation_id"]: row["retirement_record_json"] for row in previous if row["kind"] == "observation" and row["retired"]}
    return bronze.discover(
        lake,
        BUCKET,
        tables,
        list(chosen),
        retired or bronze.RetiredObjects(),
        keys,
        observed,
        {row["observation_id"] for row in previous if row["kind"] == "observation"},
        retired_before=retired_before,
        previous_observations=[row for row in previous if row["kind"] == "observation"],
    )


class Published:
    """A lake whose bucket-root capture is published in a first metadata generation, with the raw read off."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: list[tuple[str, str, bytes]]) -> None:
        self.lake, self.tmp, self.monkeypatch = Lake(), tmp_path, monkeypatch
        monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
        monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
        self.tables = table_map(tmp_path)
        self.old = capture(self.lake, root="", snapshot="CA__old", files=with_notes(files))
        self.inputs, self.excluded, self.first = step(self.lake, self.tables, [])

    def replace(self, files: list[tuple[str, str, bytes]], *, snapshot: str = "CA__new", retrieved: str = NEW) -> dict[str, Any]:
        """Store the replacement capture under raw/ with its completion record, install the map and turn the raw read on."""
        new = capture(self.lake, root="raw/", snapshot=snapshot, files=with_notes(files))
        self.record = write_completion(self.lake, new, UNIT_A, retrieved)
        install(self.monkeypatch, self.tmp, [entry(UNIT_A, ["CA__old"])])
        self.monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
        return new

    def run(self, previous: list[dict[str, Any]] | None = None, leaving: tuple[str, ...] = ()) -> tuple[list[dict], list[dict], list[dict]]:
        return step(self.lake, self.tables, self.first if previous is None else previous, leaving)


def objects_of(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {row["sha256"]: row for row in rows if row["kind"] == "object"}


def test_unchanged_bytes_stored_again_under_raw_move_across_the_published_generation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    new = world.replace([("data", "data.csv", ROWS_OLD)])
    inputs, _, rows = world.run()
    check([item["key"] for item in data_inputs(inputs)] == [new["objects"][0]["key"]], "the raw capture is the loaded input")
    old_object = objects_of(world.first)[world.old["objects"][0]["sha256"]]
    moved = objects_of(rows)[world.old["objects"][0]["sha256"]]
    check(moved["_object_key"] == old_object["_object_key"], "the canonical key of the checksum is kept")
    check(data_inputs(inputs)[0]["object_key"] == old_object["_object_key"], "the loaded rows keep their canonical object key, so the table keeps its lineage")
    check((moved["s3_key"], moved["s3_version_id"]) == (new["objects"][0]["key"], new["objects"][0]["version_id"]), "the object now points at the raw version")
    check(moved["canonical_previous_observation_id"] == old_object["observation_id"], "the previous observation is recorded")


def test_both_physical_identities_stay_in_the_history_of_a_moved_object(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_OLD)])
    _, _, rows = world.run()
    before = next(row for row in world.first if row["kind"] == "observation")
    after = next(row for row in rows if row["kind"] == "observation" and row["observation_id"] == before["observation_id"])
    check((after["s3_key"], after["s3_version_id"]) == (before["s3_key"], before["s3_version_id"]), "the old observation keeps its bucket-root identity")
    check(after["retired"] is True and after["loaded"] is False, "and is retired, not deleted")
    audit = json.loads(after["retirement_record_json"])
    live = next(row for row in rows if row["kind"] == "observation" and row["loaded"])
    check(audit["replacement_key"] == live["s3_key"] and audit["replacement_version_id"] == live["s3_version_id"], f"the audit names the replacement: {audit}")
    check(
        {row["observation_id"] for row in world.first if row["kind"] == "observation"} <= {row["observation_id"] for row in rows},
        "every earlier observation is kept",
    )
    check(len([row for row in rows if row["kind"] == "observation"]) == 4, "the old and the new observation of each of the two files")


def test_an_unchanged_dictionary_moves_while_changed_data_replaces_its_checksum(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", NOTES_OLD)])
    new = world.replace([("data", "data.csv", ROWS_NEW), ("dictionary", "notes.csv", NOTES_OLD)])
    inputs, _, rows = world.run()
    check(sorted(item["file_name"] for item in inputs) == ["data.csv", "notes.csv"], "both new captures load")
    notes = objects_of(rows)[hashlib.sha256(NOTES_OLD).hexdigest()]
    check(
        notes["s3_key"].startswith("raw/") and notes["_object_key"] == objects_of(world.first)[notes["sha256"]]["_object_key"],
        "the dictionary keeps its key and moves",
    )
    check(hashlib.sha256(ROWS_OLD).hexdigest() not in objects_of(rows), "the changed data's old checksum leaves the live objects")
    check(new["objects"][0]["sha256"] in objects_of(rows), "its new checksum is a live object")


def test_a_changed_capture_still_passes_with_its_old_observation_retired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_NEW)])
    _, _, rows = world.run()
    old = next(
        row
        for row in rows
        if row["kind"] == "observation" and row["observation_id"] == next(r for r in world.first if r["kind"] == "observation")["observation_id"]
    )
    check(old["retired"] is True, "the superseded observation is retired and kept")


def test_an_identical_rerun_publishes_the_same_generation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_OLD)])
    _, _, second = world.run()
    _, _, third = world.run(second)
    check(third[0]["generation"] == second[0]["generation"], "a rerun changes nothing")


def test_a_replacement_with_the_old_snapshot_id_moves_the_same_way(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__old")
    inputs, _, rows = world.run()
    check(
        data_inputs(inputs)[0]["key"].startswith("raw/") and objects_of(rows)[data_inputs(inputs)[0]["sha256"]]["s3_key"].startswith("raw/"),
        "the object moved although the snapshot did not",
    )


def test_the_move_needs_the_audited_retirement_that_names_the_replacement(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_OLD)])
    _, _, rows = world.run()
    forged = [dict(row) for row in rows]
    for row in forged:
        if row["kind"] == "observation" and row["retired"]:
            audit = json.loads(row["retirement_record_json"])
            audit["replacement_version_id"] = "another-version"
            row["retirement_record_json"] = json.dumps(audit, sort_keys=True)
    forged_digest = bronze_metadata.generation_digest(forged)
    for row in forged:
        row["generation"] = forged_digest
    with pytest.raises(bronze_metadata.MetadataError, match="lacks an exact superseding entry|publication loses or changes"):
        bronze_metadata.validate_successor(world.first, forged)


def test_a_replacement_that_misses_a_file_keeps_that_predecessor_loaded_and_says_why(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    new = world.replace([("data", "data.csv", ROWS_NEW)])
    inputs, unselected, rows = world.run()
    by_name = {item["file_name"]: item for item in data_inputs(inputs)}
    check(sorted(by_name) == ["data.csv", "extra_data.csv"], f"the unreplaced file stays loaded: {sorted(by_name)}")
    check(by_name["data.csv"]["key"] == new["objects"][0]["key"], "the replaced file loads from raw")
    kept = by_name["extra_data.csv"]
    check(
        kept["key"] == world.old["objects"][1]["key"] and kept["freshness"] == "stale" and kept["stale_reason"] == "replacement_incomplete",
        f"stale, with the reason: {kept}",
    )
    check(kept["stale_record"] is None, "no stale record is claimed")
    retired = {item["copy"]["file_name"] for item in unselected if item.get("retired")}
    check(retired == {"data.csv", "notes.csv"}, f"the replaced files are retired and the unreplaced one is not: {retired}")
    check(len([row for row in rows if row["kind"] == "object"]) == 3, "metadata holds the three live objects")


def test_a_replacement_whose_manifest_is_a_failed_attempt_keeps_the_predecessor_even_when_another_unit_keeps_the_table_nonempty(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    failed = capture(world.lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_NEW)])
    ref = failed["manifest"]
    manifest = json.loads(world.lake.objects[(ref["key"], ref["version_id"])])
    manifest["snapshot_status"] = "evidence_only_partial"
    raw = json.dumps(manifest).encode()
    del world.lake.objects[(ref["key"], ref["version_id"])]
    failed["manifest"] = {"key": ref["key"], "version_id": world.lake.put(ref["key"], raw), "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw)}
    write_completion(world.lake, failed, UNIT_A, NEW)
    healthy = capture(world.lake, root="raw/", snapshot="CA__healthy", files=[("data", "data.csv", b"a,b\n8,9\n")])
    write_completion(world.lake, healthy, UNIT_B, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    inputs, _, _ = world.run()
    names = {(item["snapshot_id"], item["freshness"], item["stale_reason"]) for item in data_inputs(inputs)}
    check(
        ("CA__old", "stale", "replacement_failed") in names and ("CA__healthy", "current", None) in names, f"the usable predecessor stays and says why: {names}"
    )
    check(all(item["snapshot_id"] != "CA__new" for item in data_inputs(inputs)), "the failed capture never loads")


def test_a_retried_bootstrap_retires_the_predecessor_through_its_newest_completion_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    first = capture(world.lake, root="raw/", snapshot="CA__first", files=[("data", "data.csv", ROWS_LEGACY)])
    write_completion(world.lake, first, UNIT_A, OLD)
    second = world.replace([("data", "data.csv", ROWS_NEW)], snapshot="CA__second", retrieved=NEW)
    inputs, _, _ = world.run()
    check(
        [item["key"] for item in data_inputs(inputs)] == [second["objects"][0]["key"]],
        "the newest completion's capture loads and the older record's capture and the predecessor are retired",
    )


def test_a_monthly_stale_record_after_the_completion_still_lets_the_completion_retire_the_predecessor(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    new = world.replace([("data", "data.csv", ROWS_NEW)], retrieved=OLD)
    write_stale(world.lake, UNIT_A, "bronze_dddddddd", NEW, [pointer(item, OLD, "raw/") for item in new["objects"]], reason="http_status")
    inputs, unselected, _ = world.run()
    check(
        [(item["key"], item["freshness"]) for item in data_inputs(inputs)] == [(new["objects"][0]["key"], "stale")],
        "the stale record names the completion's capture",
    )
    check(
        any(item.get("retired") and item["copy"]["key"] == world.old["objects"][0]["key"] for item in unselected),
        "the predecessor is retired by the completion",
    )


def test_a_unit_with_no_completion_leaves_the_published_predecessor_loaded_by_its_own_rules(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    healthy = capture(world.lake, root="raw/", snapshot="CA__healthy", files=[("data", "data.csv", ROWS_NEW)])
    write_completion(world.lake, healthy, UNIT_B, NEW)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    with pytest.raises(bronze.BronzeError, match="named by no completion or stale record"):
        world.run()


def test_a_second_changed_completion_after_the_first_raw_generation_keeps_the_canonical_key_of_the_moved_dictionary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", NOTES_OLD)])
    world.replace([("data", "data.csv", ROWS_NEW), ("dictionary", "notes.csv", NOTES_OLD)], snapshot="CA__first", retrieved=OLD)
    _, _, second_generation = world.run()
    published = objects_of(second_generation)[hashlib.sha256(NOTES_OLD).hexdigest()]
    later = capture(world.lake, root="raw/", snapshot="CA__second", files=[("data", "data.csv", ROWS_LEGACY), ("dictionary", "notes.csv", NOTES_OLD)])
    write_completion(world.lake, later, UNIT_A, NEW)
    inputs, _, rows = world.run(second_generation)
    notes = [item for item in inputs if item["table"] == "hospital_notes"]
    check([item["key"] for item in notes] == [later["objects"][1]["key"]], f"the second completion's dictionary loads: {[item['key'] for item in notes]}")
    check(notes[0]["object_key"] == published["_object_key"], "it keeps the canonical key of the dictionary bytes")
    moved = objects_of(rows)[hashlib.sha256(NOTES_OLD).hexdigest()]
    check(moved["_object_key"] == published["_object_key"] and moved["s3_key"] == later["objects"][1]["key"], "the object moves on to the newest raw version")


def test_a_completion_with_one_failed_manifest_retires_only_the_members_that_a_healthy_manifest_replaces(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    healthy = capture(world.lake, root="raw/", snapshot="CA__healthy", files=[("data", "data.csv", ROWS_NEW)])
    failed = capture(world.lake, root="raw/", snapshot="CA__failed", files=[("data", "extra_data.csv", b"a,b\n8,9\n")])
    ref = failed["manifest"]
    manifest = json.loads(world.lake.objects[(ref["key"], ref["version_id"])])
    manifest["snapshot_status"] = "evidence_only_partial"
    raw = json.dumps(manifest).encode()
    del world.lake.objects[(ref["key"], ref["version_id"])]
    failed["manifest"] = {"key": ref["key"], "version_id": world.lake.put(ref["key"], raw), "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw)}
    both = {"objects": [*healthy["objects"], *failed["objects"]], "receipt": healthy["receipt"], "collection": COLLECTION, "manifest": healthy["manifest"]}

    def two_manifests(body: dict[str, Any]) -> None:
        body["manifests"] = [{name: item[name] for name in ("key", "version_id", "sha256", "byte_count")} for item in (healthy["manifest"], failed["manifest"])]

    write_completion(world.lake, both, UNIT_A, NEW, change=two_manifests)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    inputs, _, _ = world.run()
    names = {item["file_name"]: (item["snapshot_id"], item["freshness"], item["stale_reason"]) for item in data_inputs(inputs)}
    check(
        names == {"data.csv": ("CA__healthy", "current", None), "extra_data.csv": ("CA__old", "stale", "replacement_failed")},
        f"the healthy member replaces its predecessor and the failed one keeps its predecessor: {names}",
    )


NOTES_CHANGED = b"name,meaning\nx,z\n"
ALIAS_MANIFEST = "other/collection/manifests/capture_id=ALIAS/manifest.json"


def test_a_completion_that_changes_the_bytes_of_a_moved_dictionary_keeps_the_retired_observations_published_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_NEW)], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    moved = objects_of(second)[hashlib.sha256(NOTES_OLD).hexdigest()]
    world.replace([("data", "data.csv", ROWS_LEGACY), ("dictionary", "notes.csv", NOTES_CHANGED)], snapshot="CA__second", retrieved=NEW)
    _, _, third = world.run(second)
    published = next(row for row in second if row["kind"] == "observation" and row["observation_id"] == moved["observation_id"])
    retired = next(row for row in third if row["kind"] == "observation" and row["observation_id"] == moved["observation_id"])
    check(retired["retired"] is True and retired["_object_key"] == published["_object_key"], "the retired observation keeps the key it was published with")


def test_a_later_completion_that_omits_a_member_keeps_the_last_raw_replacement_as_the_stale_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    world.replace([("data", "data.csv", ROWS_NEW), ("data", "extra_data.csv", b"a,b\n8,9\n")], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    world.replace([("data", "data.csv", ROWS_LEGACY)], snapshot="CA__second", retrieved=NEW)
    inputs, _, _ = world.run(second)
    names = {item["file_name"]: (item["snapshot_id"], item["freshness"], item["stale_reason"]) for item in data_inputs(inputs)}
    check(
        names == {"data.csv": ("CA__second", "current", None), "extra_data.csv": ("CA__first", "stale", "replacement_incomplete")},
        f"the member the newest completion omits stays loaded from the capture that last provided it: {names}",
    )


def test_an_unchanged_replacement_of_a_reviewed_owners_checksum_moves_while_the_reviewed_group_and_its_history_stay(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    old = next(row for row in world.first if row["kind"] == "observation" and row["table_name"] == "hospitals")
    reference = {"logical_id" if field == "_object_key" else field: old[field] for field in bronze_metadata.BOOTSTRAP_REFERENCE_FIELDS}
    rule = {
        "sha256": old["sha256"],
        "owner_table": old["table_name"],
        "canonical_observation_id": old["observation_id"],
        "observations": [reference, {**reference, "table_name": "departed_alias", "observation_id": "f" * 64}],
    }
    ownership = tmp_path / "ownership.json"
    ownership.write_text(json.dumps({"schema_version": 1, "groups": [rule]}))
    monkeypatch.setattr(bronze_metadata, "BOOTSTRAP_OWNERSHIP", ownership)
    bronze_metadata.validate(world.first)
    new = world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    moved = objects_of(second)[old["sha256"]]
    check(
        (moved["_object_key"], moved["s3_key"]) == (old["_object_key"], new["objects"][0]["key"]),
        "the reviewed checksum moved to the raw version under its key",
    )
    check(any(row["observation_id"] == old["observation_id"] and row["retired"] for row in second), "the reviewed historical observation stays, retired")
    later = capture(world.lake, root="raw/", snapshot="CA__second", files=[("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", NOTES_OLD)])
    write_completion(world.lake, later, UNIT_A, NEW)
    _, _, third = world.run(second)
    check(objects_of(third)[old["sha256"]]["_object_key"] == old["_object_key"], "a later completion keeps the reviewed owner's key")


def regenerated(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The rows with the counts and the generation digest of their present content, as a publication would stamp them."""
    rows = [dict(row) for row in rows]
    objects = [row for row in rows if row["kind"] == "object"]
    for row in rows:
        row["generation_row_count"], row["generation_object_count"] = len(rows), len(objects)
    digest = bronze_metadata.generation_digest(rows)
    for row in rows:
        row["generation"] = digest
    return rows


def test_an_identical_rerun_after_a_completion_that_changed_a_moved_dictionary_publishes_the_same_generation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace([("data", "data.csv", ROWS_NEW)], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    world.replace([("data", "data.csv", ROWS_LEGACY), ("dictionary", "notes.csv", NOTES_CHANGED)], snapshot="CA__second", retrieved=NEW)
    _, _, third = world.run(second)
    _, _, fourth = world.run(third)
    check(fourth[0]["generation"] == third[0]["generation"], "the rerun restores the key each prior observation was published with, so it changes nothing")


def test_an_older_stale_pointer_to_the_bucket_root_object_does_not_hide_the_audit_of_a_later_unchanged_completion(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    write_stale(world.lake, UNIT_A, "bronze_dddddddd", MID, [pointer(item, OLD, "") for item in world.old["objects"]], reason="http_status")
    new = world.replace([("data", "data.csv", ROWS_OLD)], retrieved=NEW)
    inputs, _, rows = world.run()
    moved = objects_of(rows)[world.old["objects"][0]["sha256"]]
    check(
        data_inputs(inputs)[0]["key"] == new["objects"][0]["key"] and moved["s3_key"] == new["objects"][0]["key"],
        "the completion's audit names the replacement, so the unchanged bytes move although a stale record also names the predecessor",
    )


def test_a_later_completion_that_omits_a_member_after_two_replacements_keeps_the_last_published_member_as_the_stale_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    world.replace([("data", "data.csv", ROWS_NEW), ("data", "extra_data.csv", b"a,b\n8,9\n")], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    world.replace([("data", "data.csv", ROWS_LEGACY), ("data", "extra_data.csv", b"a,b\n10,11\n")], snapshot="CA__second", retrieved=MID)
    _, _, third = world.run(second)
    world.replace([("data", "data.csv", b"a,b\n12,13\n")], snapshot="CA__third", retrieved=NEW)
    inputs, _, _ = world.run(third)
    names = {item["file_name"]: (item["snapshot_id"], item["freshness"], item["stale_reason"]) for item in data_inputs(inputs)}
    check(
        names == {"data.csv": ("CA__third", "current", None), "extra_data.csv": ("CA__second", "stale", "replacement_incomplete")},
        f"the omitted member stays loaded from the capture that last provided it, not from the first raw version a later one retired: {names}",
    )


def test_the_stale_fallback_of_an_omitted_member_never_takes_another_units_member_of_the_same_name(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD), ("data", "extra_data.csv", ROWS_LEGACY)])
    world.replace([("data", "data.csv", ROWS_NEW), ("data", "extra_data.csv", b"a,b\n8,9\n")], snapshot="CA__first", retrieved=OLD)
    other = capture(
        world.lake, root="raw/", snapshot="CA__zz_other", files=with_notes([("data", "data.csv", b"a,b\n20,21\n"), ("data", "extra_data.csv", b"a,b\n22,23\n")])
    )
    write_completion(world.lake, other, UNIT_B, OLD)
    _, _, second = world.run()
    world.replace([("data", "data.csv", ROWS_LEGACY), ("data", "extra_data.csv", b"a,b\n10,11\n")], snapshot="CA__second", retrieved=MID)
    _, _, third = world.run(second)
    world.replace([("data", "data.csv", b"a,b\n12,13\n")], snapshot="CA__third", retrieved=NEW)
    inputs, _, _ = world.run(third)
    names = {(item["snapshot_id"], item["file_name"]): (item["freshness"], item["stale_reason"]) for item in data_inputs(inputs)}
    check(
        names
        == {
            ("CA__third", "data.csv"): ("current", None),
            ("CA__second", "extra_data.csv"): ("stale", "replacement_incomplete"),
            ("CA__zz_other", "data.csv"): ("current", None),
            ("CA__zz_other", "extra_data.csv"): ("current", None),
        },
        f"the unit that omits a member keeps its own last published member, and the other unit keeps its own files: {names}",
    )


def reviewed_owner(world: Published, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, Any]:
    """Install the reviewed ownership of the first generation's data checksum, with an alias of a table that left the scope. Return the owner's observation."""
    old = next(row for row in world.first if row["kind"] == "observation" and row["table_name"] == "hospitals")
    reference = {"logical_id" if field == "_object_key" else field: old[field] for field in bronze_metadata.BOOTSTRAP_REFERENCE_FIELDS}
    rule = {
        "sha256": old["sha256"],
        "owner_table": old["table_name"],
        "canonical_observation_id": old["observation_id"],
        "observations": [reference, {**reference, "table_name": "departed_alias", "observation_id": "f" * 64, "manifest_key": ALIAS_MANIFEST}],
    }
    ownership = tmp_path / "ownership.json"
    ownership.write_text(json.dumps({"schema_version": 1, "groups": [rule]}))
    monkeypatch.setattr(bronze_metadata, "BOOTSTRAP_OWNERSHIP", ownership)
    return old


def test_changed_bytes_for_a_reviewed_owner_retire_its_input_while_the_alias_of_a_departed_table_leaves_the_generation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    old = reviewed_owner(world, monkeypatch, tmp_path)
    alias = {
        **old,
        "table_name": "departed_alias",
        "observation_id": "f" * 64,
        "loaded": False,
        "manifest_key": ALIAS_MANIFEST,
        "manifest_entry_json": json.dumps({"alias": True}),
    }
    framed = regenerated([*world.first, alias])
    bronze_metadata.validate(framed)
    new = world.replace([("data", "data.csv", ROWS_NEW)], retrieved=OLD)
    inputs, _, rows = world.run(framed, leaving=("departed_alias",))
    check(data_inputs(inputs)[0]["key"] == new["objects"][0]["key"], "the owner loads the changed bytes")
    check(not any(row["table_name"] == alias["table_name"] for row in rows), "the alias of the table that left the scope leaves the generation")
    check(
        any(row["kind"] == "observation" and row["observation_id"] == old["observation_id"] and row["retired"] for row in rows),
        "the owner's earlier observation stays, retired",
    )
    bronze_metadata.validate(rows)


def moved_reviewed_generation(world: Published, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[dict[str, Any]]:
    reviewed_owner(world, monkeypatch, tmp_path)
    world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__first", retrieved=OLD)
    return world.run()[2]


@pytest.mark.parametrize(
    "change",
    [
        {"canonical_previous_observation_id": "e" * 64},
        {"observation_id": "d" * 64},
        {"s3_version_id": "another-version"},
    ],
    ids=["a predecessor no observation names", "a canonical observation no observation names", "a physical version no canonical observation holds"],
)
def test_standalone_validation_of_a_moved_reviewed_owner_requires_the_canonical_observations_exact_identity_and_its_link_to_the_reviewed_anchor(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, change: dict[str, Any]
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    moved = moved_reviewed_generation(world, monkeypatch, tmp_path)
    bronze_metadata.validate(moved)
    forged = regenerated([{**row, **change} if row["kind"] == "object" and row["table_name"] == "hospitals" else row for row in moved])
    with pytest.raises(bronze_metadata.MetadataError):
        bronze_metadata.validate(forged)


def unlisted_copy(world: Published, genuine: dict[str, Any], snapshot: str) -> dict[str, Any]:
    """Store a second raw manifest that lists the replacement's exact object versions and checksums. No completion record names it."""
    extra = capture(world.lake, root="raw/", snapshot=snapshot, files=with_notes([("data", "data.csv", ROWS_OLD)]))
    check(extra["objects"] == genuine["objects"], "the unlisted manifest lists the same object keys, versions and checksums")
    record = json.loads(next(data for (key, _), data in world.lake.objects.items() if key == world.record))
    check([ref["key"] for ref in record["manifests"]] == [genuine["manifest"]["key"]], "the completion record names only the replacement's own manifest")
    return extra


ORDERS = [("CA__000_unlisted", False, True), ("CA__zzz_unlisted", False, True), ("CA__000_unlisted", True, True), ("CA__000_unlisted", False, False)]
ORDER_IDS = [
    "a reviewed owner, the unlisted manifest sorting first",
    "a reviewed owner, the unlisted manifest sorting last",
    "a reviewed owner, the unlisted manifest appearing after the recorded transfer",
    "an unreviewed checksum, the unlisted manifest sorting first",
]


def reported_unrecorded(world: Published, previous: list[dict[str, Any]], manifest: dict[str, Any]) -> tuple[list[dict], list[dict]]:
    """Run bronze and check the unrecorded manifest is excluded and reported by its collection and key only, and that the record selection reads no manifest
    it does not admit. Return the inputs and the generation."""
    selections: list[unit_records.Selection] = []
    real = unit_records.select

    def recorded(*arguments: Any, **keywords: Any) -> unit_records.Selection:
        selections.append(real(*arguments, **keywords))
        return selections[-1]

    with pytest.MonkeyPatch.context() as spy:
        spy.setattr(unit_records, "select", recorded)
        inputs, unselected, rows = world.run(previous)
    check(
        bool(selections) and all(selection.admits(name, held) for selection in selections for name, group in selection.manifests.items() for held in group),
        "the record selection reads only manifests a record admits",
    )
    reports = [entry for entry in unselected if entry.get("unrecorded_manifest")]
    check(
        reports == [{"collection": COLLECTION, "manifest_key": manifest["key"], "unrecorded_manifest": True}],
        f"the unrecorded manifest is reported by collection and key only: {reports}",
    )
    observed = [*inputs, *(entry["copy"] for entry in unselected if "copy" in entry)]
    check(all(item["manifest_key"] != manifest["key"] for item in observed), "the unrecorded manifest adds no input or observation")
    check(all(row["manifest_key"] != manifest["key"] for row in rows), "no metadata row comes from the unrecorded manifest")
    return inputs, rows


@pytest.mark.parametrize(("snapshot", "after_transfer", "reviewed"), ORDERS, ids=ORDER_IDS)
def test_a_manifest_no_completion_record_names_that_lists_the_replacement_object_is_excluded_and_reported_in_every_listing_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, snapshot: str, after_transfer: bool, reviewed: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    if reviewed:
        reviewed_owner(world, monkeypatch, tmp_path)
    genuine = world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__audited", retrieved=OLD)
    previous = world.first
    if after_transfer:
        previous = world.run()[2]
    without = world.run(previous)[2]
    extra = unlisted_copy(world, genuine, snapshot)
    check((extra["manifest"]["key"] < genuine["manifest"]["key"]) == snapshot.startswith("CA__000"), "the listing order is the one the case names")
    inputs, rows = reported_unrecorded(world, previous, extra["manifest"])
    check(rows == without, "the generation and its lineage are the ones the run makes without the unrecorded manifest")
    moved = objects_of(rows)[world.old["objects"][0]["sha256"]]
    named = (genuine["manifest"]["key"], genuine["manifest"]["version_id"])
    check(
        (moved["canonical_superseding_manifest_key"], moved["canonical_superseding_manifest_version_id"]) == named,
        f"the canonical lineage names the completion record's manifest: {moved['canonical_superseding_manifest_key']}",
    )
    check(world.run(rows)[2] == rows, "an unchanged rerun keeps the same generation")


def test_a_crashed_captures_manifest_that_lists_the_exact_data_version_of_the_retry_is_reported_and_bronze_completes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    crashed = capture(world.lake, root="raw/", snapshot="CA__crashed", files=with_notes([("data", "data.csv", ROWS_NEW)]))
    retry = world.replace([("data", "data.csv", ROWS_NEW)], snapshot="CA__retry", retrieved=NEW)
    check(crashed["objects"] == retry["objects"], "the retry reuses the crashed capture's stored data versions, as the acquisition retry does")
    inputs, rows = reported_unrecorded(world, world.first, crashed["manifest"])
    check(
        [(item["manifest_key"], item["key"]) for item in data_inputs(inputs)] == [(retry["manifest"]["key"], retry["objects"][0]["key"])],
        "the table loads the retry's capture through the manifest its completion record names",
    )
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")


def test_the_moved_object_credits_the_manifest_the_newest_completion_names_over_an_older_records_earlier_sorting_manifest_of_the_same_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    older = world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__first", retrieved=OLD)
    newest = world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__second", retrieved=NEW)
    check(older["objects"] == newest["objects"] and older["manifest"]["key"] < newest["manifest"]["key"], "both list one object version; the older sorts first")
    inputs, _, rows = world.run()
    moved = objects_of(rows)[world.old["objects"][0]["sha256"]]
    named = (newest["manifest"]["key"], newest["manifest"]["version_id"])
    check(
        (moved["canonical_superseding_manifest_key"], moved["canonical_superseding_manifest_version_id"]) == named,
        f"the canonical lineage names the newest completion's manifest: {moved['canonical_superseding_manifest_key']}",
    )
    check((data_inputs(inputs)[0]["manifest_key"], data_inputs(inputs)[0]["manifest_version_id"]) == named, "the loaded input comes from that manifest")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")
    check(world.run(rows)[2] == rows, "an unchanged rerun keeps the same generation")


def test_standalone_validation_refuses_a_moved_reviewed_owner_whose_holder_is_another_manifests_observation_of_the_audited_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    old = reviewed_owner(world, monkeypatch, tmp_path)
    world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__first", retrieved=OLD)
    _, _, second = world.run()
    later = capture(world.lake, root="raw/", snapshot="CA__second", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    write_completion(world.lake, later, UNIT_A, NEW)
    _, _, third = world.run(second)
    holder = objects_of(third)[old["sha256"]]
    copy = next(
        row
        for row in third
        if row["kind"] == "observation" and row["sha256"] == old["sha256"] and row["manifest_key"] == later["manifest"]["key"] and not row["loaded"]
    )
    check((copy["s3_key"], copy["s3_version_id"]) == (holder["s3_key"], holder["s3_version_id"]), "the later manifest lists the moved holder's version")
    swapped = {
        "observation_id": copy["observation_id"],
        "canonical_superseding_manifest_key": copy["manifest_key"],
        "canonical_superseding_manifest_version_id": copy["manifest_version_id"],
    }
    forged = []
    for row in third:
        if row["kind"] == "object" and row["sha256"] == old["sha256"]:
            row = {**row, **swapped}
        elif row["kind"] == "observation" and row["observation_id"] in {copy["observation_id"], holder["observation_id"]}:
            row = {**row, "loaded": row["observation_id"] == copy["observation_id"], "_object_key": holder["_object_key"]}
        forged.append(row)
    with pytest.raises(bronze_metadata.MetadataError, match="reviewed bootstrap mapping differs"):
        bronze_metadata.validate(regenerated(forged))


def test_a_completion_record_whose_two_manifests_provide_the_same_replacement_file_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    first = capture(world.lake, root="raw/", snapshot="CA__first_copy", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    second = capture(world.lake, root="raw/", snapshot="CA__second_copy", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    check(first["objects"] == second["objects"], "both manifests list the same object versions and checksums")

    def two_manifests(body: dict[str, Any]) -> None:
        body["manifests"] = [{name: item[name] for name in ("key", "version_id", "sha256", "byte_count")} for item in (first["manifest"], second["manifest"])]

    write_completion(world.lake, first, UNIT_A, OLD, change=two_manifests)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    with pytest.raises(bronze.BronzeError, match="two manifests the completion record names provide"):
        world.run()


def test_a_replacement_manifest_that_lists_the_replacement_object_twice_for_the_table_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    stored = capture(world.lake, root="raw/", snapshot="CA__audited", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    ref = stored["manifest"]
    manifest = json.loads(world.lake.objects.pop((ref["key"], ref["version_id"])))
    manifest["objects"].append({**manifest["objects"][0], "dataset_id": "cb"})
    raw = json.dumps(manifest).encode()
    stored["manifest"] = {"key": ref["key"], "version_id": world.lake.put(ref["key"], raw), "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw)}
    write_completion(world.lake, stored, UNIT_A, OLD)
    install(monkeypatch, tmp_path, [entry(UNIT_A, ["CA__old"])])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    with pytest.raises(bronze.BronzeError, match="more than one observation of the replacement"):
        world.run()


def orphan_of(world: Published, genuine: dict[str, Any], snapshot: str, mode: str) -> dict[str, Any]:
    """Store a raw manifest no completion record names beside the genuine one, in the shape the mode names, and return its reference.

    ``stale_changed`` and ``stale_unchanged`` list the genuine capture's exact object versions; ``partial`` does too with a partial snapshot status;
    ``correction`` is a role correction that supersedes the genuine manifest.
    """
    rows = ROWS_NEW if mode == "stale_changed" else ROWS_OLD
    extra = capture(world.lake, root="raw/", snapshot=snapshot, files=with_notes([("data", "data.csv", rows)]))
    check(extra["objects"] == genuine["objects"], "the orphan lists the genuine capture's object keys, versions and checksums")
    ref = extra["manifest"]
    if mode == "partial":
        manifest = json.loads(world.lake.objects.pop((ref["key"], ref["version_id"])))
        manifest["snapshot_status"] = "evidence_only_partial"
    elif mode == "correction":
        world.lake.objects.pop((ref["key"], ref["version_id"]))
        real = genuine["manifest"]
        manifest = json.loads(world.lake.objects[(real["key"], real["version_id"])])
        manifest["supersedes"] = {name: real[name] for name in ("key", "version_id", "sha256")}
        manifest["correction"] = {"changes": []}
    else:
        return ref
    raw = json.dumps(manifest).encode()
    return {"key": ref["key"], "version_id": world.lake.put(ref["key"], raw), "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw)}


ORPHAN_MODES = ["stale_changed", "stale_unchanged", "partial", "correction"]


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
@pytest.mark.parametrize("snapshot", ["CA__000_orphan", "CA__zzz_orphan"], ids=["orphan sorting first", "orphan sorting last"])
@pytest.mark.parametrize("mode", ORPHAN_MODES)
def test_a_raw_manifest_no_completion_record_names_is_reported_before_any_observation_whatever_its_shape_or_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: str, snapshot: str, after_transfer: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    if mode != "stale_changed":
        reviewed_owner(world, monkeypatch, tmp_path)
    genuine = world.replace([("data", "data.csv", ROWS_NEW if mode == "stale_changed" else ROWS_OLD)], snapshot="CA__audited", retrieved=OLD)
    if mode.startswith("stale"):
        write_stale(world.lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(item, OLD, "raw/") for item in genuine["objects"]])
    previous = world.run()[2] if after_transfer else world.first
    without = world.run(previous)[2]
    orphan = orphan_of(world, genuine, snapshot, mode)
    check((orphan["key"] < genuine["manifest"]["key"]) == snapshot.startswith("CA__000"), "the listing order is the one the case names")
    inputs, rows = reported_unrecorded(world, previous, orphan)
    check(
        [(item["manifest_key"], item["manifest_version_id"]) for item in data_inputs(inputs)]
        == [(genuine["manifest"]["key"], genuine["manifest"]["version_id"])],
        "the table loads through the manifest the completion record names",
    )
    check(rows == without, "the generation is the one the run makes without the unrecorded manifest")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")
    check(world.run(rows)[2] == rows, "an unchanged rerun keeps the same generation")


def test_the_care_compare_generator_skips_the_unrecorded_manifest_report_and_writes_the_table_map(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from scripts.lakehouse import care_compare_tables, catalog
    from tests.test_bronze_completion_records import config

    lake = Lake()
    collection = care_compare_tables.COLLECTION
    files = [("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", NOTES_OLD)]
    genuine = capture(lake, root="raw/", snapshot="CA__retry", files=files, collection=collection)
    write_completion(lake, genuine, UNIT_A, OLD)
    orphan = capture(lake, root="raw/", snapshot="CA__orphan", files=files, collection=collection)
    tables = config(tmp_path, collection=collection) | {bronze.RAW_READ.stem: [collection]}
    table_map_path = tmp_path / "table_map.json"
    table_map_path.write_text(json.dumps({"version": 1, "namespace": "bronze", "tables": tables["tables"]}))
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    monkeypatch.setattr(bronze, "TABLE_MAP", table_map_path)
    monkeypatch.setattr(bronze, "load_table_map", lambda: tables)
    monkeypatch.setattr(bronze, "load_removed", lambda *arguments: [])
    monkeypatch.setattr(bronze, "load_leaving", lambda *arguments: [])
    monkeypatch.setattr(bronze, "load_retired", bronze.RetiredObjects)
    monkeypatch.setattr(bronze, "S3Storage", lambda: lake)
    monkeypatch.setattr(catalog, "deployment", lambda: {"aws_profile": "none_build", "aws_region": "us-west-2", "data_bucket_name": BUCKET})
    monkeypatch.setattr(care_compare_tables, "departed_datasets", lambda *arguments: set())
    # main() sets AWS_PROFILE and AWS_REGION with setdefault; setting them here lets monkeypatch restore both, so no later test sees this profile.
    monkeypatch.setenv("AWS_PROFILE", "none_build")
    monkeypatch.setenv("AWS_REGION", "us-west-2")
    _, unselected = bronze.discover(lake, BUCKET, tables, [table["table"] for table in tables["tables"]], bronze.RetiredObjects())
    check(
        [entry for entry in unselected if entry.get("unrecorded_manifest")]
        == [{"collection": collection, "manifest_key": orphan["manifest"]["key"], "unrecorded_manifest": True}],
        "real discovery reports the orphan by collection and key",
    )
    check(care_compare_tables.main() == 0, f"the generator failed: {capsys.readouterr().err}")
    written = json.loads(table_map_path.read_text())
    check(written["tables"] == tables["tables"], f"no table comes from the unrecorded manifest: {written['tables']}")


def snapshot_sorting(loaded_key: str, first: bool) -> str:
    """A snapshot ID whose data object key sorts before (``first``) or after the loaded object's key, so a copy of the same bytes from it would win or lose
    the tie between identical copies."""
    names = [f"CA__{number:03d}_orphan" for number in range(64)]
    return next(name for name in names if (hashlib.sha256(f"{name}\x00{json.dumps(['data.csv'])}".encode()).hexdigest()[:32] < loaded_key) == first)


SHARED_FILES = [("data", "data.csv", ROWS_NEW), ("dictionary", "notes.csv", b"x,y\n3,4\n")]


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
@pytest.mark.parametrize("first", [True, False], ids=["orphan copy sorting first", "orphan copy sorting last"])
def test_an_older_stale_pointer_of_another_unit_to_a_completions_object_admits_no_unrecorded_manifest_that_lists_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, first: bool, after_transfer: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, snapshot="CA__genuine", retrieved=OLD)
    other = capture(world.lake, root="raw/", snapshot="CA__other_unit", files=[("data", "data.csv", ROWS_LEGACY)])
    write_completion(world.lake, other, UNIT_B, NEW)
    previous = world.run()[2] if after_transfer else world.first
    clean = world.run(previous)[2]
    loaded = next(row for row in clean if row["kind"] == "observation" and row["loaded"] and row["sha256"] == genuine["objects"][0]["sha256"])
    orphan = capture(world.lake, root="raw/", snapshot=snapshot_sorting(loaded["_object_key"], first), files=SHARED_FILES)
    check(orphan["objects"] == genuine["objects"], "the orphan lists the completion's exact object versions and checksums")
    write_stale(world.lake, UNIT_B, "bronze_b1b1b1b1", MID, [pointer(genuine["objects"][0], OLD, "raw/")])
    inputs, rows = reported_unrecorded(world, previous, orphan["manifest"])
    check(
        [(item["manifest_key"], item["manifest_version_id"]) for item in data_inputs(inputs) if item["sha256"] == genuine["objects"][0]["sha256"]]
        == [(genuine["manifest"]["key"], genuine["manifest"]["version_id"])],
        "the completion's own manifest loads the object",
    )
    check(rows == clean, "the generation is the one the run makes without the orphan and the older pointer")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")
    check(world.run(rows)[2] == rows, "an unchanged rerun keeps the same generation")


def test_an_older_unverified_stale_pointer_admits_no_unrecorded_partial_capture(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace([("data", "data.csv", ROWS_NEW)], snapshot="CA__genuine", retrieved=NEW)
    orphan = capture(world.lake, root="raw/", snapshot="CA__orphan", files=with_notes([("data", "data.csv", ROWS_LEGACY)]))
    ref = orphan["manifest"]
    manifest = json.loads(world.lake.objects.pop((ref["key"], ref["version_id"])))
    manifest["snapshot_status"] = "evidence_only_partial"
    raw = json.dumps(manifest).encode()
    partial = {"key": ref["key"], "version_id": world.lake.put(ref["key"], raw), "sha256": hashlib.sha256(raw).hexdigest(), "byte_count": len(raw)}
    clean = reported_unrecorded(world, world.first, partial)[1]
    write_stale(world.lake, UNIT_A, "bronze_b1b1b1b1", MID, [pointer(orphan["objects"][0], OLD, "raw/")], verified=False)
    inputs, rows = reported_unrecorded(world, world.first, partial)
    check(data_inputs(inputs)[0]["manifest_key"] == genuine["manifest"]["key"], "the completion's capture loads")
    check(rows == clean, "the unverified pointer changes nothing")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
def test_a_stale_pointer_to_a_completions_objects_loads_the_completions_exact_manifest_version_when_the_listing_omits_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, snapshot="CA__genuine", retrieved=OLD)
    previous = world.run()[2] if after_transfer else world.first
    orphan = capture(world.lake, root="raw/", snapshot="CA__orphan", files=SHARED_FILES)
    write_stale(world.lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(item, OLD, "raw/") for item in genuine["objects"]])
    listed = reported_unrecorded(world, previous, orphan["manifest"])[1]
    ref = genuine["manifest"]
    world.lake.unlisted.add((ref["key"], ref["version_id"]))
    inputs, rows = reported_unrecorded(world, previous, orphan["manifest"])
    check(
        [(item["manifest_key"], item["manifest_version_id"], item["freshness"]) for item in data_inputs(inputs)] == [(ref["key"], ref["version_id"], "stale")],
        "the stale pointer loads through the completion's exact manifest version",
    )
    check(rows == listed, "the generation is the one the run makes while the listing still shows the manifest")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "the diagnostic passes")
    check(world.run(rows)[2] == rows, "an unchanged rerun keeps the same generation")


@pytest.mark.parametrize("reverse", [False, True])
def test_a_stale_only_pointer_counts_a_single_document_manifest_only_when_it_resolves_to_the_pointed_version(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool
) -> None:
    lake = Lake()
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    genuine = capture(lake, root="", snapshot="CA__only_holder", files=[("data", "data.csv", ROWS_OLD)])
    member = genuine["objects"][0]
    old_ref = (member["key"], member["version_id"])
    current_ref = (member["key"], "newer-version-of-identical-bytes")
    lake.objects[current_ref] = lake.objects[old_ref]
    original_current = lake.list_current
    monkeypatch.setattr(lake, "list_current", lambda *args: [entry for entry in original_current(*args) if entry != old_ref])
    if reverse:
        original_listing = lake.list_keys
        monkeypatch.setattr(lake, "list_keys", lambda *args: list(reversed(original_listing(*args))))
    doc_key = f"{COMPLETION_COLLECTION}/manifests/capture_id=CA__newer_document/ca/manifest.json"
    doc = {"source_id": "CA", "role": "methodology", "sha256": member["sha256"], "byte_count": member["byte_count"]}
    lake.put(doc_key, json.dumps(doc).encode())
    [document] = bronze.single_document(lake, BUCKET, COMPLETION_COLLECTION, doc_key, doc)["objects"]
    check((document["object"]["key"], document["object"]["version_id"]) == current_ref, "the single document resolves to the current version")
    write_stale(lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(member, OLD, "")])
    inputs, _ = bronze.discover(lake, BUCKET, completion_config(tmp_path), ["hospitals"])
    check(
        [((item["key"], item["version_id"]), item["manifest_key"], item["freshness"]) for item in inputs] == [(old_ref, genuine["manifest"]["key"], "stale")],
        "the only manifest that resolves to the pointed version loads it",
    )


@pytest.mark.parametrize("after_transfer", [False, True])
@pytest.mark.parametrize("wrong_run, good_run", [("bronze_aaaaaaaa", "bronze_bbbbbbbb"), ("bronze_bbbbbbbb", "bronze_aaaaaaaa")])
def test_an_older_stale_record_with_a_conflicting_digest_does_not_replace_the_newer_pointers_resolution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool, wrong_run: str, good_run: str
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, retrieved=OLD)
    previous = world.run()[2] if after_transfer else world.first
    valid = pointer(genuine["objects"][0], OLD, "raw/")
    invalid = {**valid, "sha256": hashlib.sha256(b"wrong synthetic digest").hexdigest()}
    write_stale(world.lake, UNIT_A, wrong_run, MID, [invalid])
    write_stale(world.lake, UNIT_A, good_run, NEW, [valid, pointer(genuine["objects"][1], OLD, "raw/")])
    inputs, _, _ = world.run(previous)
    check(data_inputs(inputs)[0]["freshness"] == "stale", "the newer verified pointer loads whatever the run keys' order")


def test_a_single_document_manifest_bronze_cannot_resolve_holds_no_stale_pointer(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    lake = Lake()
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    genuine = capture(lake, root="raw/", snapshot="CA__only_holder", files=[("data", "data.csv", ROWS_OLD)])
    member = genuine["objects"][0]
    original_current = lake.list_current
    monkeypatch.setattr(lake, "list_current", lambda *args: [entry for entry in original_current(*args) if entry[0] != member["key"]])
    doc_key = f"raw/{COMPLETION_COLLECTION}/manifests/capture_id=CA__unresolvable_document/ca/manifest.json"
    doc = {"source_id": "CA", "role": "methodology", "sha256": member["sha256"], "byte_count": member["byte_count"]}
    lake.put(doc_key, json.dumps(doc).encode())
    with pytest.raises(bronze.BronzeError):
        bronze.single_document(lake, BUCKET, COMPLETION_COLLECTION, doc_key, doc)
    write_stale(lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(member, OLD, "raw/")])
    inputs, _ = bronze.discover(lake, BUCKET, completion_config(tmp_path), ["hospitals"])
    check(
        [((item["key"], item["version_id"]), item["manifest_key"]) for item in inputs] == [((member["key"], member["version_id"]), genuine["manifest"]["key"])],
        "a single document bronze cannot resolve is not a second holder",
    )


@pytest.mark.parametrize("after_transfer", [False, True])
@pytest.mark.parametrize("reverse", [False, True])
def test_an_older_stale_records_match_in_a_historical_manifest_never_joins_the_newest_records_resolution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, retrieved=MID)
    previous = world.run()[2] if after_transfer else world.first
    exact = (genuine["manifest"]["key"], genuine["manifest"]["version_id"])
    wrong_digest = content_digest(b"wrong synthetic checksum")
    decoy_path = exact[0].replace("CA__", "CA__superseded_")
    manifest = json.loads(world.lake.get(BUCKET, *exact))
    manifest["objects"] = [manifest["objects"][0]]
    manifest["objects"][0]["object"]["sha256"] = wrong_digest
    blob = json.dumps(manifest).encode()
    bad_manifest = {"key": decoy_path, "version_id": world.lake.put(decoy_path, blob), "sha256": content_digest(blob), "byte_count": len(blob)}
    write_completion(world.lake, {**genuine, "manifest": bad_manifest}, UNIT_A, OLD, names=["data.csv"], run="bronze_bbbbbbbb")
    world.lake.unlisted.add((bad_manifest["key"], bad_manifest["version_id"]))
    if reverse:
        listing = world.lake.list_current
        monkeypatch.setattr(world.lake, "list_current", lambda *args: list(reversed(listing(*args))))
    valid = [pointer(item, MID, "raw/") for item in genuine["objects"]]
    write_stale(world.lake, UNIT_A, "bronze_aaaaaaaa", MID, [{**valid[0], "sha256": wrong_digest}])
    good_stale = write_stale(world.lake, UNIT_A, "bronze_cccccccc", NEW, valid)
    inputs, _, rows = world.run(previous)
    check(data_inputs(inputs)[0]["stale_record"]["key"] == good_stale, "the newest stale record loads")
    check(all(row["manifest_key"] != decoy_path for row in rows), "the historical manifest the older record matched stays out")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True and world.run(rows)[2] == rows, "diagnostics pass and a rerun keeps the generation")


@pytest.mark.parametrize("scope", [[], "invalid"], ids=["list", "string"])
def test_an_unrecorded_single_document_manifest_with_a_malformed_scope_exception_is_reported_not_raised(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, scope: Any
) -> None:
    lake = Lake()
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    genuine = capture(lake, root="raw/", snapshot="CA__only_holder", files=[("data", "data.csv", ROWS_OLD)])
    member = genuine["objects"][0]
    doc_key = f"raw/{COMPLETION_COLLECTION}/manifests/capture_id=CA__unrecorded/ca/manifest.json"
    doc = {"source_id": "CA", "role": "methodology", "sha256": member["sha256"], "byte_count": member["byte_count"], "scope_exception": scope}
    lake.put(doc_key, json.dumps(doc).encode())
    write_stale(lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(member, OLD, "raw/")])
    inputs, excluded = bronze.discover(lake, BUCKET, completion_config(tmp_path), ["hospitals"])
    check([(item["key"], item["version_id"]) for item in data_inputs(inputs)] == [(member["key"], member["version_id"])], "the exact storage holder loads")
    check(any(entry.get("unrecorded_manifest") and entry["manifest_key"] == doc_key for entry in excluded), "the malformed manifest is reported")


def conflicting_copy(lake: Lake, stored: dict[str, Any], snapshot: str) -> tuple[dict[str, Any], str]:
    """Store a listed historical manifest that lists the first object of ``stored`` at its exact version with another checksum. Return its ref and that
    checksum."""
    wrong = content_digest(b"wrong synthetic checksum")
    manifest = json.loads(lake.get(BUCKET, stored["manifest"]["key"], stored["manifest"]["version_id"]))
    manifest["snapshot_id"] = snapshot
    manifest["objects"] = [manifest["objects"][0]]
    manifest["objects"][0]["object"]["sha256"] = wrong
    blob = json.dumps(manifest).encode()
    key = stored["manifest"]["key"].replace(stored["manifest"]["key"].split("/")[-3], snapshot)
    check(key != stored["manifest"]["key"], "the historical manifest has its own key")
    return {"key": key, "version_id": lake.put(key, blob), "sha256": content_digest(blob), "byte_count": len(blob)}, wrong


def reversed_listings(lake: Lake, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("list_keys", "list_current"):
        listing = getattr(lake, name)
        monkeypatch.setattr(lake, name, lambda *args, listing=listing: list(reversed(listing(*args))))


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_an_older_stale_records_match_in_a_listed_historical_manifest_with_a_conflicting_checksum_gives_the_newest_load_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    previous = world.run()[2] if after_transfer else world.first
    stale_only = capture(world.lake, root="raw/", snapshot="CA__unit_b", files=[("data", "data.csv", ROWS_LEGACY)])
    historical, wrong = conflicting_copy(world.lake, stale_only, "CA__historical")
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    valid = pointer(stale_only["objects"][0], OLD, "raw/")
    newest = write_stale(world.lake, UNIT_B, "bronze_cccccccc", NEW, [valid])
    clean_inputs, rows = reported_unrecorded(world, previous, historical)
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", MID, [{**valid, "sha256": wrong}])
    inputs, with_older = reported_unrecorded(world, previous, historical)
    check(inputs == clean_inputs, "the older record adds, removes and relabels no load input")
    check(
        [(item["sha256"], item["stale_record"]["key"]) for item in data_inputs(inputs) if item["key"] == valid["key"]] == [(valid["sha256"], newest)],
        "only the newest record's checksum loads, labelled with the newest record",
    )
    check(with_older == rows, "the generation is the one the run makes without the older record")
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True and world.run(rows)[2] == rows, "diagnostics pass and a rerun keeps the generation")


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
@pytest.mark.parametrize("older", [False, True], ids=["no older stale record", "an older stale record matching it"])
def test_a_listed_manifest_a_completion_names_that_conflicts_with_the_loaded_checksum_stops_naming_the_record(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool, reverse: bool, older: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, retrieved=MID)
    previous = world.run()[2] if after_transfer else world.first
    historical, wrong = conflicting_copy(world.lake, genuine, "CA__superseded")
    write_completion(world.lake, {**genuine, "manifest": historical}, UNIT_A, OLD, names=["data.csv"], run="bronze_bbbbbbbb")
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    valid = [pointer(item, MID, "raw/") for item in genuine["objects"]]
    if older:
        write_stale(world.lake, UNIT_A, "bronze_aaaaaaaa", MID, [{**valid[0], "sha256": wrong}])
    newest = write_stale(world.lake, UNIT_A, "bronze_cccccccc", NEW, valid)
    check(
        refused(lambda: world.run(previous), newest, "differs from its manifest", historical["key"]),
        "the conflicting checksum stops the run naming the loaded record and the manifest",
    )


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
@pytest.mark.parametrize("storage_listed", [False, True], ids=["the document is the one holder", "a storage manifest is a second holder"])
def test_a_single_document_manifest_with_a_null_scope_exception_holds_a_stale_pointer_exactly_as_bronze_reads_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool, storage_listed: bool
) -> None:
    lake = Lake()
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    genuine = capture(lake, root="raw/", snapshot="CA__storage", files=[("data", "data.csv", ROWS_OLD)])
    member = genuine["objects"][0]
    doc_key = f"raw/{COMPLETION_COLLECTION}/manifests/capture_id=CA__document/ca/manifest.json"
    doc = {"source_id": "CA", "role": "data", "sha256": member["sha256"], "byte_count": member["byte_count"], "scope_exception": None}
    doc_version = lake.put(doc_key, json.dumps(doc).encode())
    [document] = bronze.single_document(lake, BUCKET, COMPLETION_COLLECTION, doc_key, doc)["objects"]
    check((document["object"]["key"], document["object"]["version_id"]) == (member["key"], member["version_id"]), "bronze reads null as no scope")
    if not storage_listed:
        lake.unlisted.add((genuine["manifest"]["key"], genuine["manifest"]["version_id"]))
    if reverse:
        reversed_listings(lake, monkeypatch)
    record = write_stale(lake, UNIT_A, "bronze_b1b1b1b1", NEW, [pointer(member, OLD, "raw/")])
    tables = completion_config(tmp_path)
    if storage_listed:
        check(refused(lambda: bronze.discover(lake, BUCKET, tables, ["hospitals"]), record, "2 listed manifests"), "two exact holders stop the run")
        return
    inputs, _ = bronze.discover(lake, BUCKET, tables, ["hospitals"])
    check(
        [(item["manifest_key"], item["manifest_version_id"], item["key"], item["version_id"]) for item in inputs]
        == [(doc_key, doc_version, member["key"], member["version_id"])],
        "the single document is the one holder and loads",
    )


@pytest.mark.parametrize("after_transfer", [False, True], ids=["before the first raw generation", "after the first raw generation"])
@pytest.mark.parametrize("snapshot", ["CA__000_historical", "CA__zzz_historical"], ids=["historical sorting first", "historical sorting last"])
def test_a_valid_older_stale_record_that_would_admit_a_manifest_changes_neither_the_generation_nor_its_retired_observations(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, after_transfer: bool, snapshot: str
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, snapshot="CA__new", retrieved=MID)
    previous = world.run()[2] if after_transfer else world.first
    write_stale(world.lake, UNIT_A, "bronze_cccccccc", NEW, [pointer(item, MID, "raw/") for item in genuine["objects"]])
    historical = capture(
        world.lake, root="raw/", snapshot=snapshot, files=[SHARED_FILES[0], ("dictionary", "notes.csv", b"dictionary,description\nolder,capture\n")]
    )
    check(historical["objects"][0] == genuine["objects"][0], "the historical capture shares the loaded data object")
    clean_inputs, clean = reported_unrecorded(world, previous, historical["manifest"])
    write_stale(world.lake, UNIT_A, "bronze_aaaaaaaa", OLD, [pointer(item, OLD, "raw/") for item in historical["objects"]])
    inputs, rows = reported_unrecorded(world, previous, historical["manifest"])
    check(inputs == clean_inputs and rows == clean, "the older record changes no input and no generation row")
    check(
        [row for row in rows if row["kind"] == "observation" and row["retired"]] == [row for row in clean if row["kind"] == "observation" and row["retired"]],
        "the retired observations are the ones the run makes without the older record",
    )
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True and world.run(rows)[2] == rows, "diagnostics pass and a rerun keeps the generation")


def published_stale_only(world: Published, monkeypatch: pytest.MonkeyPatch, reverse: bool) -> tuple[dict[str, Any], str, list[dict], dict[str, Any]]:
    """Publish a raw capture through its unit's only record, a verified stale record that no completion record backs. Return the capture, the record key,
    the generation and the capture's published observation."""
    first = capture(world.lake, root="raw/", snapshot="CA__stale_first", files=[("data", "data.csv", ROWS_LEGACY)])
    record = write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", MID, [pointer(first["objects"][0], OLD, "raw/")])
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    published = world.run()[2]
    check(world.run(published)[2] == published, "an unchanged rerun keeps the published generation")
    observed = next(row for row in published if row["kind"] == "observation" and row["manifest_key"] == first["manifest"]["key"])
    check(observed["loaded"] and not observed["retired"], "the stale-only capture is the loaded observation")
    return first, record, published, observed


@pytest.mark.parametrize("successor", ["stale", "completion"], ids=["a newer stale record", "a newer completion record"])
@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_a_newer_record_retires_a_published_stale_only_capture_whose_manifest_is_read_for_retirement_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, successor: str, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    first, record, published, observed = published_stale_only(world, monkeypatch, reverse)
    new = capture(world.lake, root="raw/", snapshot="CA__stale_second", files=[("data", "data.csv", b"facility,value\nthird,9\n")])
    if successor == "stale":
        write_stale(world.lake, UNIT_B, "bronze_bbbbbbbb", NEW, [pointer(new["objects"][0], OLD, "raw/")])
    else:
        write_completion(world.lake, new, UNIT_B, NEW, run="bronze_bbbbbbbb")
    inputs, unselected, rows = world.run(published)
    retired = next(row for row in rows if row["observation_id"] == observed["observation_id"])
    check(retired["retired"] and not retired["loaded"], "the published observation stays in the history, retired")
    check(json.loads(retired["retirement_record_json"])["record_key"] == record, "its audit names the older record that admitted it")
    check(
        [item["manifest_key"] for item in data_inputs(inputs) if item["key"] in {first["objects"][0]["key"], new["objects"][0]["key"]}]
        == [new["manifest"]["key"]],
        "the unit loads only the newer record's capture",
    )
    check(all(item["manifest_key"] != first["manifest"]["key"] for item in inputs), "the published manifest adds no load input")
    check(
        not any(entry.get("unrecorded_manifest") and entry["manifest_key"] == first["manifest"]["key"] for entry in unselected),
        "the published manifest is read for retirement, not reported as unrecorded",
    )
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True and world.run(rows)[2] == rows, "diagnostics pass and a rerun keeps the generation")


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_a_published_stale_only_manifest_never_loads_again_when_a_newer_completion_lists_the_same_version_through_its_own_manifest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    first, _, published, _ = published_stale_only(world, monkeypatch, reverse)
    again = capture(world.lake, root="raw/", snapshot="CA__completion", files=[("data", "data.csv", ROWS_LEGACY)])
    check(again["objects"] == first["objects"], "the completion's manifest lists the published object version again")
    write_completion(world.lake, again, UNIT_B, NEW, run="bronze_bbbbbbbb")
    check(
        refused(lambda: world.run(published), "immutable canonical key", "reviewed mapping required"),
        "the published manifest is not a load input, so the unaudited key change stops the run",
    )


@pytest.mark.parametrize("status", sorted(bronze.FAILED_SNAPSHOT_STATUSES))
@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_a_failed_attempt_manifest_a_completion_names_that_conflicts_with_the_loaded_checksum_stops_naming_the_record(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, status: str, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    genuine = world.replace(SHARED_FILES, retrieved=MID)
    previous = world.run()[2]
    historical, _ = conflicting_copy(world.lake, genuine, "CA__superseded")
    manifest = json.loads(world.lake.get(BUCKET, historical["key"], historical["version_id"]))
    manifest["snapshot_status"] = status
    blob = json.dumps(manifest).encode()
    historical.update(version_id=world.lake.put(historical["key"], blob), sha256=content_digest(blob), byte_count=len(blob))
    write_completion(world.lake, {**genuine, "manifest": historical}, UNIT_A, OLD, names=["data.csv"], run="bronze_bbbbbbbb")
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    newest = write_stale(world.lake, UNIT_A, "bronze_cccccccc", NEW, [pointer(item, MID, "raw/") for item in genuine["objects"]])
    check(
        refused(lambda: world.run(previous), newest, "differs from its manifest", historical["key"]),
        "the failed attempt's conflicting checksum stops the run naming the loaded record and the manifest",
    )


def without_manifest_identity(row: dict[str, Any]) -> dict[str, Any]:
    """The row with a retirement audit as it was written before the audit named the replacement's manifest."""
    if row["kind"] != "observation" or not row["retirement_record_json"] or "replacement_key" not in json.loads(row["retirement_record_json"]):
        return row
    audit = json.loads(row["retirement_record_json"])
    return {**row, "retirement_record_json": json.dumps({k: v for k, v in audit.items() if not k.startswith("replacement_manifest_")}, sort_keys=True)}


@pytest.mark.parametrize("reviewed", [False, True], ids=["an unreviewed checksum", "a reviewed owner"])
def test_a_generation_whose_replacement_audit_predates_the_manifest_identity_is_refused_naming_the_fresh_bootstrap_requirement(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reviewed: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    if reviewed:
        reviewed_owner(world, monkeypatch, tmp_path)
    world.replace([("data", "data.csv", ROWS_OLD)], snapshot="CA__first", retrieved=OLD)
    current = world.run()[2]
    bronze_metadata.validate(current)
    legacy = regenerated([without_manifest_identity(row) for row in current])
    check(legacy != current, "the generation holds a replacement audit")
    with pytest.raises(bronze_metadata.MetadataError, match="needs a fresh bootstrap") as stopped:
        bronze_metadata.validate(legacy)
    check(all(row["s3_key"] not in str(stopped.value) for row in legacy), "the message names no stored value")
    check("needs a fresh bootstrap" in bronze_metadata.diagnose_rows(legacy)["error"], "the diagnostic reports the same requirement")
    with pytest.raises(bronze_metadata.MetadataError, match="needs a fresh bootstrap"):
        world.run(legacy)


@pytest.mark.parametrize("successor", ["stale", "completion", "both"], ids=["a newer stale record", "a newer completion record", "a stale and a completion"])
@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_a_staged_run_retires_a_published_single_document_capture_through_its_pinned_inventory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, successor: str, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    first = capture(world.lake, root="raw/", snapshot="CA__first_stale", files=[("data", "data.csv", ROWS_LEGACY)])
    member = first["objects"][0]
    world.lake.unlisted.add((first["manifest"]["key"], first["manifest"]["version_id"]))
    key = f"raw/{COMPLETION_COLLECTION}/manifests/capture_id=CA__single_document/ca/manifest.json"
    document = {"source_id": "CA", "role": "data", "sha256": member["sha256"], "byte_count": member["byte_count"]}
    version = world.lake.put(key, json.dumps(document).encode())
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", OLD, [pointer(member, OLD, "raw/")])
    published = world.run()[2]
    before = next(row for row in published if row["kind"] == "observation" and row["manifest_key"] == key)
    check(before["loaded"] and before["manifest_version_id"] == version, "the single-document capture is the loaded observation")
    new = capture(world.lake, root="raw/", snapshot="CA__second", files=[("data", "data.csv", b"facility,value\nnew,9\n")])
    if successor in {"stale", "both"}:
        write_stale(world.lake, UNIT_B, "bronze_bbbbbbbb", MID if successor == "both" else NEW, [pointer(new["objects"][0], MID, "raw/")])
    if successor in {"completion", "both"}:
        write_completion(world.lake, new, UNIT_B, NEW, run="bronze_cccccccc")
    direct_inputs, _, direct = world.run(published)
    calls = stage_listings(world, monkeypatch)
    inventory = bronze_pin.read_inventory(bronze_pin.inventory_bytes(bronze_pin.build_inventory(world.lake, BUCKET, world.tables, NAMES)))
    check(all(prefix.startswith(granted_prefixes(world.tables)) for prefix in calls), f"stage lists only the granted prefixes: {calls}")
    check(len(calls) == len(set(calls)), f"stage lists each prefix once: {calls}")
    check([member["key"], member["version_id"]] in inventory["documents"], "stage pins the document of the retirement-only single-document manifest")
    inputs, _, rows = step(bronze_pin.PinnedStorage(world.lake, inventory), world.tables, published)
    bronze_pin.verify_replay(inventory, inputs)
    check(inputs == direct_inputs and rows == direct, "the staged run agrees with the direct run")
    after = next(row for row in rows if row["observation_id"] == before["observation_id"])
    check(after["retired"] and not after["loaded"], "the published observation is kept, retired")


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_an_explicit_retirement_through_a_retirement_only_manifest_adds_no_observation_that_was_never_published(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    seeded = world.run()[2]
    files = [("data", "data.csv", ROWS_LEGACY), ("dictionary", "notes.csv", b"notes,definition\nnew,synthetic\n")]
    first = capture(world.lake, root="raw/", snapshot="CA__partial_table_run", files=files)
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", MID, [pointer(member, OLD, "raw/") for member in first["objects"]])
    prior = step(world.lake, world.tables, seeded, chosen=("hospitals",))[2]
    published = [row for row in prior if row["kind"] == "observation" and row["manifest_key"] == first["manifest"]["key"]]
    check([row["table_name"] for row in published] == ["hospitals"], "the partial run publishes only the data entry")
    new = capture(world.lake, root="raw/", snapshot="CA__second_stale", files=[("data", "data.csv", b"facility,value\nnew,9\n")])
    write_stale(world.lake, UNIT_B, "bronze_bbbbbbbb", NEW, [pointer(new["objects"][0], OLD, "raw/")])
    dictionary = first["objects"][1]
    listed = tmp_path / "retired.json"
    listed.write_text(json.dumps({"objects": [dictionary]}))
    inputs, _, rows = step(world.lake, world.tables, prior, retired=bronze.load_retired(listed))
    check(all(item["manifest_key"] != first["manifest"]["key"] for item in inputs), "the old manifest adds no load input")
    check(
        [row["table_name"] for row in rows if row["kind"] == "observation" and row["manifest_key"] == first["manifest"]["key"]] == ["hospitals"],
        "the old manifest emits only its published observation, retired",
    )
    check(bronze_metadata.diagnose_rows(rows)["passed"] is True, "diagnostics pass")


def granted_prefixes(tables: dict[str, Any]) -> tuple[str, ...]:
    """The prefixes the bronze role may list: each mapped collection at each read root and the record folders (infra/iam/bronze_writer.tf)."""
    collections = {table["collection"] for table in tables["tables"]}
    return (
        *(prefix for collection in sorted(collections) for prefix in bronze.source_roots(tables, collection, ("", "raw/"))),
        *(f"raw/{f}" for f in bronze.RECORD_FOLDERS),
    )


def stage_listings(world: Published, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record every current-version listing the lake answers from now on."""
    calls: list[str] = []
    inner = world.lake.list_current

    def recorded(bucket: str, prefix: str) -> list[tuple[str, str]]:
        calls.append(prefix)
        return inner(bucket, prefix)

    monkeypatch.setattr(world.lake, "list_current", recorded)
    return calls


def test_a_same_content_version_written_while_stage_runs_never_splits_the_pinned_inventory(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    lake, tables = Lake(), table_map(tmp_path)
    holder = capture(lake, root="", snapshot="CA__holder", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    member = holder["objects"][0]
    lake.unlisted.add((holder["manifest"]["key"], holder["manifest"]["version_id"]))
    lake.put(
        f"{COLLECTION}/manifests/capture_id=CA__one/ca/manifest.json",
        json.dumps({"source_id": "CA", "role": "data", "sha256": member["sha256"], "byte_count": member["byte_count"]}).encode(),
    )
    lake.put(
        f"{COLLECTION}/manifests/capture_id=CA__two/ca/manifest.json",
        json.dumps(
            {"source_id": "CA", "role": "dictionary", "sha256": holder["objects"][1]["sha256"], "byte_count": holder["objects"][1]["byte_count"]}
        ).encode(),
    )
    inner, calls = lake.list_current, []

    def overwritten(bucket: str, prefix: str) -> list[tuple[str, str]]:
        """A same-content version of the data object lands after the first listing of its collection."""
        calls.append(prefix)
        if len(calls) > 1:
            lake.objects[(member["key"], "v-overwrite")] = lake.objects[(member["key"], member["version_id"])]
        want = "v-overwrite" if (member["key"], "v-overwrite") in lake.objects else member["version_id"]
        return [(k, v) for k, v in inner(bucket, prefix) if k != member["key"] or v == want]

    monkeypatch.setattr(lake, "list_current", overwritten)
    inventory = bronze_pin.read_inventory(bronze_pin.inventory_bytes(bronze_pin.build_inventory(lake, BUCKET, tables, NAMES)))
    check(calls == [f"{COLLECTION}/"], f"stage lists the collection once: {calls}")
    inputs, _ = bronze.discover(bronze_pin.PinnedStorage(lake, inventory), BUCKET, tables, NAMES)
    bronze_pin.verify_replay(inventory, inputs)
    check([member["key"], member["version_id"]] in inventory["documents"], "stage pins the version its own listing returned")


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_stage_accepts_an_explicit_retirement_of_a_published_stale_only_object_that_the_history_aware_load_retires(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    previous = capture(world.lake, root="raw/", snapshot="CA__old_stale", files=[("data", "data.csv", ROWS_LEGACY)])
    old = previous["objects"][0]
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", MID, [pointer(old, OLD, "raw/")])
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    published = world.run()[2]
    before = next(row for row in published if row["kind"] == "observation" and row["s3_key"] == old["key"])
    new = capture(world.lake, root="raw/", snapshot="CA__new_stale", files=[("data", "data.csv", b"facility,value\nnew,9\n")])
    write_stale(world.lake, UNIT_B, "bronze_bbbbbbbb", NEW, [pointer(new["objects"][0], OLD, "raw/")])
    listed = tmp_path / "retired.json"
    listed.write_text(json.dumps({"objects": [old]}))
    retired = bronze.load_retired(listed)
    direct_inputs, _, direct = step(world.lake, world.tables, published, retired=retired)
    inventory = bronze_pin.read_inventory(bronze_pin.inventory_bytes(bronze_pin.build_inventory(world.lake, BUCKET, world.tables, NAMES, retired)))
    inputs, _, rows = step(bronze_pin.PinnedStorage(world.lake, inventory), world.tables, published, retired=retired)
    bronze_pin.verify_replay(inventory, inputs)
    check(inputs == direct_inputs and rows == direct, "the staged run agrees with the direct run")
    after = next(row for row in rows if row["observation_id"] == before["observation_id"])
    check(after["retired"] and json.loads(after["retirement_record_json"]) == old, "the published observation is retired with the explicit audit")
    for wrong in ({"version_id": "v-not-stored"}, {"sha256": "0" * 64}):
        typo = tmp_path / "typo.json"
        typo.write_text(json.dumps({"objects": [{**old, **wrong}]}))
        with pytest.raises(bronze.BronzeError, match="matches no manifest object"):
            bronze_pin.build_inventory(world.lake, BUCKET, world.tables, NAMES, bronze.load_retired(typo))


def test_the_load_still_refuses_a_retired_list_entry_that_only_an_unrecorded_manifest_names(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    published = world.run()[2]
    orphan = capture(world.lake, root="raw/", snapshot="CA__unrecorded", files=[("data", "data.csv", b"facility,value\norphan,1\n")])
    listed = tmp_path / "retired.json"
    listed.write_text(json.dumps({"objects": [orphan["objects"][0]]}))
    retired = bronze.load_retired(listed)
    inventory = bronze_pin.build_inventory(world.lake, BUCKET, world.tables, NAMES, retired)
    check(
        [orphan["manifest"]["key"], orphan["manifest"]["version_id"]] in [row[:2] for row in inventory["manifests"]],
        "stage lists and pins the unrecorded manifest",
    )
    with pytest.raises(bronze.BronzeError, match="matches no manifest object"):
        step(world.lake, world.tables, published, retired=retired)


def stage_entry(world: Published, monkeypatch: pytest.MonkeyPatch, config: dict[str, Any]) -> Any:
    """Point the stage entry points at the synthetic lake and a put-recording bucket client."""
    from tests.test_bronze_stage import Store

    store = Store()
    monkeypatch.setattr(world.lake, "client", store, raising=False)
    monkeypatch.setattr(bronze_run, "table_map", lambda _code: config)
    monkeypatch.setattr(bronze_run, "storage", lambda: world.lake)
    monkeypatch.setattr(bronze_run, "owner_storage", lambda: world.lake)
    monkeypatch.setattr(bronze_run.metrics_push, "add", lambda *_args: None)
    return store


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_an_owner_partial_stage_accepts_the_explicit_retirement_that_the_history_aware_partial_load_accepts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    earlier = capture(world.lake, root="raw/", snapshot="CA__old_stale", files=[("data", "data.csv", ROWS_LEGACY)])
    old = earlier["objects"][0]
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", MID, [pointer(old, OLD, "raw/")])
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    published = world.run()[2]
    current = capture(world.lake, root="raw/", snapshot="CA__new_stale", files=[("data", "data.csv", b"facility,value\nnew,9\n")])
    write_stale(world.lake, UNIT_B, "bronze_bbbbbbbb", NEW, [pointer(current["objects"][0], MID, "raw/")])
    listed = tmp_path / "retired.json"
    listed.write_text(json.dumps({"objects": [old]}))
    monkeypatch.setattr(bronze, "RETIRED", listed)
    check(step(world.lake, world.tables, published, retired=bronze.load_retired(listed), chosen=(NAMES[1],))[0], "the partial load accepts the retirement")
    stage_entry(world, monkeypatch, world.tables)
    out = tmp_path / "owner"
    bronze_run.stage_inputs(tmp_path, BUCKET, NAMES[1], "real", False, out, "bronze_cccccccc")
    check(json.loads((out / bronze_run.REQUEST_FILE).read_bytes())["tables"] == [NAMES[1]], "the owner stages the partial run")


@pytest.mark.parametrize("reverse", [False, True], ids=["listing in key order", "listing reversed"])
def test_a_stage_that_leaves_out_an_empty_table_lists_each_prefix_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, reverse: bool) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    dictionary = world.old["objects"][1]
    manifest = {"source_id": "CA", "role": "dictionary", "sha256": dictionary["sha256"], "byte_count": dictionary["byte_count"]}
    world.lake.put(f"{COLLECTION}/manifests/capture_id=ZZ__single/ca/manifest.json", json.dumps(manifest).encode())
    config = {**world.tables, "tables": [*world.tables["tables"], {**world.tables["tables"][0], "table": "hospital_unused", "member_pattern": r"absent\.csv$"}]}
    store = stage_entry(world, monkeypatch, config)
    if reverse:
        reversed_listings(world.lake, monkeypatch)
    inner, seen = world.lake.list_current, []

    def arriving(bucket: str, prefix: str) -> list[tuple[str, str]]:
        """An equal-checksum document lands after the first listing of the collection."""
        seen.append(prefix)
        if len(seen) == 2:
            extra = dictionary["key"].replace("/release_date=2026-01-01/", "/release_date=2026-02-01/")
            world.lake.put(extra, world.lake.objects[(dictionary["key"], dictionary["version_id"])])
        return inner(bucket, prefix)

    monkeypatch.setattr(world.lake, "list_current", arriving)
    world.lake.listed.clear()
    result = bronze_run.stage_run(tmp_path, BUCKET, "bronze_cccccccc")
    check(result["skipped_count"] == 1 and len(store.puts) == 3, "the stage leaves out the empty table and writes its three objects")
    check(seen == [f"{COLLECTION}/"], f"the collection is listed once: {seen}")
    check(len(world.lake.listed) == len(set(world.lake.listed)), f"each prefix is listed once: {world.lake.listed}")


def object_key_of(snapshot: str, name: str) -> str:
    return hashlib.sha256(f"{snapshot}\x00{json.dumps([name])}".encode()).hexdigest()[:32]


def test_a_load_that_prefers_the_published_copy_of_the_same_bytes_agrees_with_the_inventory_of_the_stage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The stage knows no published keys, so it picks the copy whose key sorts first; the load keeps the published one."""
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    published = data_inputs(world.inputs)[0]["object_key"]
    earlier = next(snapshot for snapshot in (f"CA__{number}" for number in range(64)) if object_key_of(snapshot, "data.csv") < published)
    twin = capture(world.lake, root="raw/", snapshot=earlier, files=with_notes([("data", "data.csv", ROWS_OLD)]))
    write_completion(world.lake, twin, UNIT_A, NEW)
    write_stale(world.lake, UNIT_B, "bronze_aaaaaaaa", NEW, [pointer(item, OLD, "") for item in world.old["objects"]])
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    inventory = bronze_pin.read_inventory(bronze_pin.inventory_bytes(bronze_pin.build_inventory(world.lake, BUCKET, world.tables, NAMES)))
    root, copy = world.old["objects"][0], twin["objects"][0]
    check([row[1] for row in inventory["objects"] if row[0] == "hospitals"] == [copy["key"]], f"the stage picks the other copy: {inventory['objects']}")
    pinned = bronze_pin.PinnedStorage(world.lake, inventory)
    check(root["key"] not in {key for key, _ in pinned.list_current(BUCKET, "")}, "no listing answers from the pinned copies")
    inputs, unselected = discover_after(pinned, world.tables, world.first)
    check([item["key"] for item in data_inputs(inputs)] == [root["key"]], "the load keeps the published copy")
    excluded = [item["copy"] for item in unselected if item.get("identical_copy") and item["copy"]["key"] == copy["key"]]
    check([item.get("freshness") for item in excluded] == ["current"], f"the copy the load leaves out keeps the label of its record: {excluded}")
    bronze_pin.verify_replay(inventory, inputs)
    pinned.download(BUCKET, root["key"], root["version_id"], tmp_path / "published_copy")
    check((tmp_path / "published_copy").read_bytes() == ROWS_OLD, "the pinned storage serves the published copy")
    unpinned = {**inventory, "copies": [row for row in inventory["copies"] if row[1] != root["key"]]}
    data, notes = data_inputs(inputs)[0], next(item for item in inputs if item["table"] == "hospital_notes")
    for label, listing, found in (
        ("an unpinned version", unpinned, inputs),
        ("a copy with another version ID", inventory, [{**data, "version_id": "v-other"}, notes]),
        ("other content", inventory, [{**data, "sha256": "0" * 64}, notes]),
        ("another length", inventory, [{**data, "byte_count": data["byte_count"] + 1}, notes]),
        ("a missing file", inventory, [notes]),
        ("the same content twice", inventory, [data, notes, data]),
    ):
        check(refused(partial(bronze_pin.verify_replay, listing, found), "differs from the pinned source inventory"), label)
    for bad in ([root["key"]], [["hospitals", root["key"], root["version_id"]]], [["hospitals", "", root["version_id"], root["sha256"], 8]]):
        check(refused(partial(bronze_pin.read_inventory, bronze_pin.inventory_bytes({**inventory, "copies": bad})), "inventory"), f"{bad}")
    for name in ("objects", "copies"):
        for version in ("", None, 7, ["v"], {"v": 1}):
            changed = bronze_pin.inventory_bytes({**inventory, name: [["hospitals", root["key"], version, root["sha256"], 8]]})
            check(refused(partial(bronze_pin.read_inventory, changed), "needs a key and an object version"), f"{name} with the version {version!r}")


def test_a_replay_that_swaps_the_files_of_two_tables_with_equal_contents_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")
    lake, tables = Lake(), table_map(tmp_path)
    stored = capture(lake, root="raw/", snapshot="CA__new", files=[("data", "data.csv", ROWS_OLD), ("dictionary", "notes.csv", ROWS_OLD)])
    write_completion(lake, stored, UNIT_A, NEW)
    inventory = bronze_pin.build_inventory(lake, BUCKET, tables, NAMES)
    inputs, _ = bronze.discover(bronze_pin.PinnedStorage(lake, inventory), BUCKET, tables, NAMES)
    bronze_pin.verify_replay(inventory, inputs)
    swapped = [{**item, "table": other["table"]} for item, other in zip(inputs, reversed(inputs), strict=True)]
    check(refused(partial(bronze_pin.verify_replay, inventory, swapped), "differs from the pinned source inventory"), "each table keeps its own file")


# The SHA-256 of the inventory that the code before the raw read list (commit 07278effb) writes for the lake below.
GOLDEN_INVENTORY = "776c4cd57ca022a4cb22986007c002ff88d800b7b0088be9dc347ed890321272"


@pytest.mark.parametrize("switch", ["false", "true"], ids=["raw read off", "raw read on for no collection"])
def test_without_a_listed_collection_the_inventory_is_byte_equal_to_the_one_before_the_list_and_a_single_document_still_replays(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, switch: str
) -> None:
    """A document of a single-document manifest has an identical copy that only its own manifest names: the listing of the collection lacks it."""
    monkeypatch.setenv("HAI_READ_RAW_ROOT", switch)
    lake, tables = Lake(), table_map(tmp_path) | {bronze.RAW_READ.stem: []}
    inventory = bronze_pin.build_inventory(document_with_a_hidden_copy(lake, monkeypatch), BUCKET, tables, NAMES)
    check(content_digest(bronze_pin.inventory_bytes(inventory)) == GOLDEN_INVENTORY, f"the inventory changed: {inventory}")
    inputs, _ = bronze.discover(bronze_pin.PinnedStorage(lake, inventory), BUCKET, tables, NAMES)
    bronze_pin.verify_replay(inventory, inputs)


def document_with_a_hidden_copy(lake: Lake, monkeypatch: pytest.MonkeyPatch) -> Lake:
    holder = capture(lake, root="", snapshot="CA__holder", files=with_notes([("data", "data.csv", ROWS_OLD)]))
    notes = holder["objects"][1]
    body = {"source_id": "CA", "role": "dictionary", "sha256": notes["sha256"], "byte_count": notes["byte_count"]}
    lake.objects.pop((holder["manifest"]["key"], holder["manifest"]["version_id"]))
    lake.put(f"{COLLECTION}/manifests/capture_id=CA__single/ca/manifest.json", json.dumps(body).encode())
    first = object_key_of("CA__single", "notes.csv")
    later = next(snapshot for snapshot in (f"CA__{number}" for number in range(64)) if object_key_of(snapshot, "more_notes.csv") > first)
    twin = capture(lake, root="", snapshot=later, files=[("data", "data.csv", ROWS_NEW), ("dictionary", "more_notes.csv", NOTES_OLD)])
    hidden, inner = twin["objects"][1]["key"], lake.list_current
    monkeypatch.setattr(lake, "list_current", lambda bucket, prefix: [row for row in inner(bucket, prefix) if row[0] != hidden])
    return lake


def test_with_the_raw_read_on_a_stage_leaves_out_a_table_without_a_file_and_the_load_still_refuses_to_drop_a_published_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    unused = {**world.tables["tables"][0], "table": "hospital_unused", "member_pattern": r"absent\.csv$"}
    config = {**world.tables, "tables": [*world.tables["tables"], unused]}
    store = stage_entry(world, monkeypatch, config)
    monkeypatch.setattr(bronze, "RETIRED", tmp_path / "no_retired.json")
    result = bronze_run.stage_run(tmp_path, BUCKET, "bronze_cccccccc")
    check(result["skipped_count"] == 1, f"the stage leaves the table without a file out: {result}")
    staged = {put["Key"].rsplit("/", 1)[1]: put["Body"] for put in store.puts}
    inventory = bronze_pin.read_inventory(staged[bronze_run.INVENTORY_FILE])
    check(inventory["tables"] == sorted(NAMES) and json.loads(staged[bronze_run.REQUEST_FILE])["skipped_tables"] == ["hospital_unused"], "by name")
    bronze_pin.require_objects(inventory)
    pinned = bronze_pin.PinnedStorage(world.lake, inventory)
    bronze.check_unsourced(pinned, BUCKET, config, NAMES, ["hospital_unused"], world.first)
    inputs, _, _ = step(pinned, config, world.first)
    bronze_pin.verify_replay(inventory, inputs)
    check(
        refused(lambda: bronze.check_unsourced(pinned, BUCKET, config, NAMES[:1], NAMES[1:], world.first), NAMES[1], "has published observations"),
        "a published table is never left out",
    )
    check(
        refused(lambda: bronze_pin.require_objects({**inventory, "tables": [*inventory["tables"], "hospital_unused"]}), "hospital_unused", "no objects"),
        "a requested table without a file stops at the pin",
    )


def test_with_the_raw_read_on_the_stage_refuses_to_leave_out_a_table_whose_files_a_newer_record_replaced(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    world.replace(SHARED_FILES, retrieved=OLD)
    newer = capture(world.lake, root="raw/", snapshot="CA__newer", files=[("data", "data.csv", ROWS_LEGACY)])
    write_completion(world.lake, newer, UNIT_A, NEW)
    install(monkeypatch, tmp_path, [])
    world.lake.objects = {identity: data for identity, data in world.lake.objects.items() if identity[0].startswith("raw/")}
    store = stage_entry(world, monkeypatch, world.tables)
    monkeypatch.setattr(bronze, "RETIRED", tmp_path / "no_retired.json")
    check(
        refused(lambda: bronze_run.stage_run(tmp_path, BUCKET, "bronze_cccccccc"), "hospital_notes", "rejected, retired or superseded observations"),
        "its observations belong in the generation",
    )
    check(store.puts == [], "nothing is staged")


@pytest.mark.parametrize("partial_run", [True, False], ids=["a partial request names the empty table", "the empty table is requested"])
def test_the_owner_inventory_reads_the_list_of_the_code_it_stages_and_names_an_empty_table_of_a_listed_collection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, partial_run: bool
) -> None:
    world = Published(tmp_path, monkeypatch, [("data", "data.csv", ROWS_OLD)])
    new = world.replace(SHARED_FILES, retrieved=OLD)
    unused = {**world.tables["tables"][0], "table": "hospital_unused", "member_pattern": r"absent\.csv$"}
    code, elsewhere = tmp_path / "code", tmp_path / "elsewhere"
    for folder, listed in ((code, [COLLECTION]), (elsewhere, [])):
        (folder / "config/lakehouse").mkdir(parents=True)
        list_raw(folder / "config/lakehouse", *listed)
    tables = json.loads((tmp_path / "tables.json").read_text())
    (code / bronze.TABLE_MAP).write_text(json.dumps({**tables, "tables": [*tables["tables"], unused]}))
    monkeypatch.setattr(bronze_run, "owner_storage", lambda: world.lake)
    monkeypatch.chdir(elsewhere)
    names = NAMES if partial_run else [*NAMES, "hospital_unused"]
    arguments = ["inventory", "--run", "bronze_cccccccc", "--code", str(code), "--bucket", BUCKET, "--tables", ",".join(names), "--target", "real"]
    status = bronze_run.main([*arguments, "--out", str(tmp_path / "owner")])
    if not partial_run:
        check(status != 0 and not (tmp_path / "owner").exists(), "a requested table without a file is not staged")
        return
    check(status == 0, "the owner stages the run")
    inventory = json.loads((tmp_path / "owner" / bronze_run.INVENTORY_FILE).read_bytes())
    check({row[1] for row in inventory["objects"]} == {item["key"] for item in new["objects"]}, f"the listed collection reads raw/: {inventory['objects']}")
    request = json.loads((tmp_path / "owner" / bronze_run.REQUEST_FILE).read_bytes())
    check(request["skipped_tables"] == ["hospital_unused"], f"the other table without a file is named: {request}")
