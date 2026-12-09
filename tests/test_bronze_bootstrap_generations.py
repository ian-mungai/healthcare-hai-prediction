"""A bootstrap replaces published bucket-root captures with raw captures: bytes that did not change move across metadata generations, and a predecessor
is retired only where a usable replacement exists.

Every case publishes a real metadata generation from a bucket-root capture with the raw read off, stores the replacement under ``raw/`` with a
completion record, switches the raw read on and runs real discovery, the metadata build and the successor check. The map is built by hand from its
written schema.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.lakehouse import bootstrap_supersession, bronze, bronze_metadata
from tests.support import check
from tests.test_bronze_bootstrap_supersession import entry, install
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
    pointer,
    write_completion,
    write_stale,
)

BUCKET = "bucket"
COLLECTION = "state/hospitals"
NOTES_OLD = b"name,meaning\nx,y\n"
NAMES = ["hospitals", "hospital_notes"]


def table_map(tmp_path: Path) -> dict[str, Any]:
    tables = [
        {"table": "hospitals", "group": "r", "collection": COLLECTION, "member_pattern": "data\\.csv$", "format": "csv"},
        {"table": "hospital_notes", "group": "r", "collection": COLLECTION, "member_pattern": "notes\\.csv$", "format": "csv", "roles": ["dictionary"]},
    ]
    path = tmp_path / "tables.json"
    path.write_text(json.dumps({"version": 1, "namespace": "bronze", "tables": tables}))
    return bronze.load_table_map(path)


def with_notes(files: list[tuple[str, str, bytes]]) -> list[tuple[str, str, bytes]]:
    """Every capture carries a dictionary, because the metadata generation needs an observation for each committed table."""
    return files if any(name == "notes.csv" for _, name, _ in files) else [*files, ("dictionary", "notes.csv", NOTES_OLD)]


def data_inputs(inputs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [item for item in inputs if item["table"] == "hospitals"]


def step(lake: Lake, tables: dict[str, Any], previous: list[dict[str, Any]], leaving: tuple[str, ...] = ()) -> tuple[list[dict], list[dict], list[dict]]:
    """One bronze run as the entry point makes it: discovery with the published history, the metadata build and the successor check."""
    keys = {(row["table_name"], row["sha256"]): row["_object_key"] for row in previous if row["kind"] == "object"}
    observed = {(row["table_name"], row["sha256"]): row["observation_id"] for row in previous if row["kind"] == "object"}
    retired_before = {row["observation_id"]: row["retirement_record_json"] for row in previous if row["kind"] == "observation" and row["retired"]}
    inputs, unselected = bronze.discover(
        lake,
        BUCKET,
        tables,
        NAMES,
        bronze.RetiredObjects(),
        keys,
        observed,
        {row["observation_id"] for row in previous if row["kind"] == "observation"},
        retired_before=retired_before,
        previous_observations=[row for row in previous if row["kind"] == "observation"],
    )
    rows = bronze_metadata.build(NAMES, inputs, unselected, previous, NAMES, leaving=leaving)
    bronze_metadata.validate_successor(previous, rows)
    return inputs, unselected, rows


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


def test_changed_bytes_for_a_reviewed_owner_retire_its_input_while_the_frozen_alias_of_a_departed_table_keeps_its_checksum_resolution(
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
    frozen = next(row for row in rows if row["observation_id"] == "f" * 64)
    check(
        all(
            frozen[field] == alias[field] for field in bronze_metadata.FIELDS if field not in {"generation", "generation_row_count", "generation_object_count"}
        ),
        "the alias stays as published",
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
