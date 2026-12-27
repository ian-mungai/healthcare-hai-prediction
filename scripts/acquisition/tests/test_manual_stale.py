"""The bootstrap writes one create-once stale record for each manual unit, so bronze still loads the unit's bucket-root capture after the raw read switch.

The bucket is the task storage over the capture mode cases' versioned stand-in: it lists and creates under ``raw/`` and reads a bucket-root capture
only by its exact version, exactly as the task role does.
"""

from __future__ import annotations

import base64
import datetime
import fnmatch
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode, completion_record, manual_stale, manual_units, stale_record
from scripts.acquisition.collection_layout import load_routes
from scripts.acquisition.source_registry import load_registry
from scripts.acquisition.tests.test_capture_mode import Bucket
from scripts.acquisition.tests.test_task_owners import storage
from tests.support import check

COLLECTION = "hud/usps_crosswalk"
RUN = "ingestion_0a1b2c3d"
NOW = datetime.datetime(2026, 11, 18, 21, 0, 0, tzinfo=datetime.UTC)
CODE, BUNDLE = "c" * 64, "b" * 64
HUD_URL = "https://www.huduser.gov/apps/public/uspscrosswalk/home"


def plant(bucket: Bucket, key: str, body: bytes) -> dict[str, Any]:
    """A stored capture object as the project's storage step left it: one version with its SHA-256 checksum."""
    checksum = base64.b64encode(hashlib.sha256(body).digest()).decode()
    version = f"version{len(bucket.objects)}"
    bucket.objects[key] = (version, body, {"ChecksumSHA256": checksum, "ServerSideEncryption": "AES256"})
    return {"key": key, "version_id": version, "sha256": hashlib.sha256(body).hexdigest(), "byte_count": len(body)}


def plant_manifest(bucket: Bucket, found: dict[str, Any], snapshot: str) -> None:
    """The bucket-root storage manifest that lists a stored capture object, listed in the bucket's versions as the storage step leaves it."""
    manifest = {"snapshot_id": snapshot, "source_id": "HUD", "objects": [{"role": "data", "dataset_id": "hud", "object": found}]}
    key = f"{COLLECTION}/manifests/capture_id={snapshot}/hud/manifest.json"
    stored = plant(bucket, key, json.dumps(manifest).encode())
    bucket.versions.append({"Key": key, "VersionId": stored["version_id"], "LastModified": NOW})


def unit_of(index: int) -> dict[str, Any]:
    return {
        "snapshot_id": f"HUD_XLSX__{index}",
        "source_id": "HUD",
        "mode": "hud_xlsx",
        "url": HUD_URL,
        "pages": 1,
        "disposition": "approved_manual",
        "route": "manual",
    }


def spec_of(bucket: Bucket, index: int, *, present: bool = True, pointed: bool = True, listed: bool = True) -> dict[str, Any]:
    name = f"ZIP-COUNTY_{index}.xlsx"
    spec: dict[str, Any] = {"mode": "hud_xlsx", "stored_data_files": [name, "crosswalk.csv"]}
    if pointed:
        key = f"{COLLECTION}/datasets/hud/capture_id=HUD_XLSX__{index}/{name}"
        body = f"workbook {index}".encode()
        found = (
            plant(bucket, key, body)
            if present
            else {"key": key, "version_id": "version-gone", "sha256": hashlib.sha256(body).hexdigest(), "byte_count": len(body)}
        )
        if present and listed:
            plant_manifest(bucket, found, f"HUD_XLSX__{index}")
        spec["last_capture"] = {"read_root": "", "artifacts": [{"role": "data", **found, "retrieved_at_utc": "2026-09-28T21:36:18.851213+00:00"}]}
    return spec


class Case:
    def __init__(self, tmp_path: Path, count: int = 2) -> None:
        self.bucket = Bucket()
        self.units = [unit_of(index) for index in range(1, count + 1)]
        self.specs = {unit["snapshot_id"]: spec_of(self.bucket, index) for index, unit in enumerate(self.units, 1)}
        self.scratch = tmp_path / "scratch"

    def run(self, run_id: str = RUN) -> list[manual_stale.Outcome]:
        settings = manual_stale.Settings(storage(self.bucket), "raw/", run_id, CODE, BUNDLE, self.scratch, lambda: NOW, lambda unit: COLLECTION)
        return manual_stale.write(self.units, self.specs, settings)

    def stale_keys(self) -> list[str]:
        return sorted(key for key in self.bucket.objects if key.startswith("raw/ingestion_stale/"))

    def record(self, key: str) -> dict[str, Any]:
        return stale_record.parse(self.bucket.objects[key][1], key=key, root="raw/")


def test_each_manual_unit_gets_one_create_once_stale_record_naming_its_verified_last_capture(tmp_path: Path) -> None:
    case = Case(tmp_path)
    outcomes = case.run()
    check([outcome.status for outcome in outcomes] == ["written", "written"], f"two records written: {outcomes}")
    keys = case.stale_keys()
    check(len(keys) == 2, f"one record per unit: {keys}")
    for unit in case.units:
        key = stale_record.stale_key("raw/", manual_stale.unit_key(unit, case.specs[unit["snapshot_id"]]), RUN)
        check(key in keys, f"the record sits under the unit's key: {key}")
        body = case.record(key)
        expected = case.specs[unit["snapshot_id"]]["last_capture"]["artifacts"][0]
        check(body["reason"] == "manual_unit" and body["http_status"] is None, f"the reason is the manual unit: {body['reason']}")
        check(body["last_capture_verified"] is True, "the last capture is verified")
        check(body["collection"] == COLLECTION and body["source_id"] == "HUD" and body["run_id"] == RUN, "identity fields")
        check([item["key"] for item in body["last_capture"]] == [expected["key"]] and body["last_capture"][0]["read_root"] == "", "the pointer is the spec's")
        check(body["attempted_at_utc"] == "2026-11-18T21:00:00Z", f"the attempt time: {body['attempted_at_utc']}")


def test_units_that_share_one_url_have_distinct_keys_and_the_snapshot_id_is_not_part_of_the_key(tmp_path: Path) -> None:
    case = Case(tmp_path, count=3)
    keys = {manual_stale.unit_key(unit, case.specs[unit["snapshot_id"]]) for unit in case.units}
    check(len(keys) == 3, "three workbooks of one page are three units")
    renamed = {**case.units[0], "snapshot_id": "HUD_XLSX__renamed"}
    check(
        manual_stale.unit_key(renamed, case.specs[case.units[0]["snapshot_id"]])
        == manual_stale.unit_key(case.units[0], case.specs[case.units[0]["snapshot_id"]]),
        "no snapshot ID",
    )


@pytest.mark.parametrize("case_name", ["object_gone", "object_changed", "no_pointer"])
def test_a_last_capture_that_cannot_be_verified_is_recorded_unverified_so_bronze_names_the_unit(tmp_path: Path, case_name: str) -> None:
    case = Case(tmp_path, count=1)
    unit = case.units[0]
    if case_name == "object_gone":
        case.specs[unit["snapshot_id"]] = spec_of(case.bucket, 1, present=False)
    elif case_name == "object_changed":
        key = case.specs[unit["snapshot_id"]]["last_capture"]["artifacts"][0]["key"]
        version, _, fields = case.bucket.objects[key]
        case.bucket.objects[key] = (version, b"edited after the checksum was recorded", fields)
    else:
        case.specs[unit["snapshot_id"]] = spec_of(case.bucket, 1, pointed=False)
    case.run()
    body = case.record(case.stale_keys()[0])
    check(body["last_capture_verified"] is False, f"{case_name}: not verified")


def test_a_unit_with_a_completion_record_gets_no_stale_record(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    unit = case.units[0]
    key = manual_stale.unit_key(unit, case.specs[unit["snapshot_id"]])
    plant(case.bucket, f"{completion_record.unit_prefix('raw/', key)}{'a' * 64}.json", b"{}")
    case.bucket.versions.append({"Key": f"{completion_record.unit_prefix('raw/', key)}{'a' * 64}.json", "VersionId": "v", "LastModified": NOW})
    check([outcome.status for outcome in case.run()] == ["completed"], "the completion record names the unit's capture")
    check(case.stale_keys() == [], "no stale record")


def test_a_rerun_of_the_same_run_writes_nothing_more_and_a_new_run_writes_its_own_record(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    case.run()
    before = dict(case.bucket.objects)
    check([outcome.status for outcome in case.run()] == ["exists"], "the run's own record stands")
    check(case.bucket.objects == before, "nothing was written or replaced")
    case.run("ingestion_0a1b2c3e")
    check(len(case.stale_keys()) == 2, "a later run adds its own record; the first is never replaced")


def test_a_manual_unit_in_the_queue_is_the_only_kind_the_writer_takes(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    case.units[0]["disposition"] = "direct_download"
    with pytest.raises(manual_stale.ManualStaleError, match="approved_manual"):
        case.run()
    check(case.stale_keys() == [], "nothing was written")


def test_the_tracked_bundles_fifty_units_left_to_a_person_have_distinct_keys_and_a_last_capture_pointer() -> None:
    bundle = Path("config/acquisition/baseline_run")
    queue = json.loads((bundle / "queue.json").read_text())["queue"]
    specs = json.loads((bundle / "capture_specs.json").read_text())["specs"]
    manual = [unit for unit in queue if unit["disposition"] == "approved_manual" and not capture_mode.served_by_handler(unit)]
    keys = {manual_stale.unit_key(unit, specs[unit["snapshot_id"]]) for unit in manual}
    check(len(manual) == 50 and len(keys) == 50, f"50 manual units, 50 keys: {len(manual)}, {len(keys)}")
    check(all(manual_units.pointers(specs[unit["snapshot_id"]]) for unit in manual), "every manual unit's spec names its last capture")


def test_no_last_capture_pointer_of_the_tracked_bundle_names_a_version_that_was_removed_from_storage() -> None:
    """The removal of byte-identical duplicates kept one version of each file. A pointer to a removed version stops every bootstrap into an empty root."""
    specs = json.loads(Path("config/acquisition/baseline_run/capture_specs.json").read_text())["specs"]
    retired = {(item["key"], item["version_id"]) for item in json.loads(Path("config/lakehouse/retired_objects.json").read_text())["objects"]}
    named = [(item["key"], item["version_id"]) for spec in specs.values() for item in manual_units.pointers(spec)]
    gone = sorted(set(named) & retired)
    check(len(named) == 200 and not gone, f"{len(named)} pointers, {len(gone)} of them removed: {gone[:3]}")


def test_a_capture_run_writes_a_record_for_each_manual_unit_of_its_queue_and_none_for_the_other_units(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition import collection_layout, s3_store
    from scripts.acquisition.tests.test_capture_mode import World

    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")
    folder = tmp_path / "bundle"
    folder.mkdir()
    world = World(folder, ["a.csv"])
    manual = unit_of(1)
    specs = json.loads((folder / "capture_specs.json").read_text())["specs"]
    specs[manual["snapshot_id"]] = spec_of(world.bucket, 1)
    world.units.append(manual)
    world.write_inputs(specs)
    settings: dict[str, Any] = {
        "queue_path": folder / "queue.json",
        "specs_path": folder / "capture_specs.json",
        "root": "raw/",
        "run_id": RUN,
        "storage": storage(world.bucket),
        "scratch": tmp_path / "scratch",
        "code_sha256": CODE,
        "bundle_sha256": BUNDLE,
    }
    outcomes = manual_stale.for_run(capture_mode.CaptureRun(**settings), world.units, specs)
    check(
        [(outcome["snapshot_id"], outcome["status"]) for outcome in outcomes] == [(manual["snapshot_id"], "written")],
        f"one record, for the manual unit: {outcomes}",
    )
    check(
        outcomes[0]["version_id"] and outcomes[0]["unit_key"] and outcomes[0]["collection"] == COLLECTION,
        f"the outcome carries the exact version and the identity: {outcomes[0]}",
    )
    body = stale_record.parse(world.bucket.objects[outcomes[0]["key"]][1], key=outcomes[0]["key"], root="raw/")
    check(body["collection"] == COLLECTION and body["last_capture_verified"], f"the unit's collection comes from the registry route: {body['collection']}")


def test_a_record_of_this_run_that_does_not_read_as_its_own_stops_the_run_instead_of_being_trusted(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    case.run()
    key = case.stale_keys()[0]
    version, _, fields = case.bucket.objects[key]
    case.bucket.objects[key] = (version, b'{"kind": "something else"}', fields)
    with pytest.raises(manual_stale.ManualStaleError, match="does not read as"):
        case.run()


def test_an_entry_in_the_unit_folder_that_is_no_completion_record_does_not_count_as_one(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    unit = case.units[0]
    key = manual_stale.unit_key(unit, case.specs[unit["snapshot_id"]])
    stray = f"{completion_record.unit_prefix('raw/', key)}notes.txt"
    plant(case.bucket, stray, b"a note")
    case.bucket.versions.append({"Key": stray, "VersionId": "v", "LastModified": NOW})
    check([outcome.status for outcome in case.run()] == ["written"], "only a key of the completion record form names a completed unit")


def evidence_record(case: Case, outcomes: list[manual_stale.Outcome]) -> dict[str, Any]:
    """The part of a run record the manual writer owns: the writes its journal noted and the outcomes it listed."""
    return {
        "root": "raw/",
        "run_id": RUN,
        "writes": [outcome.key for outcome in outcomes if outcome.status == "written"],
        "units": {"manual_stale": [outcome.as_record() for outcome in outcomes]},
    }


def test_the_evidence_check_accepts_what_the_writer_recorded(tmp_path: Path) -> None:
    case = Case(tmp_path)
    record = evidence_record(case, case.run())
    check(manual_stale.evidence_problems(storage(case.bucket), record, tmp_path / "evidence") == [], "a clean run has no problem")


def test_the_evidence_check_names_a_stale_write_the_run_record_does_not_account_for(tmp_path: Path) -> None:
    case = Case(tmp_path)
    record = evidence_record(case, case.run())
    record["units"]["manual_stale"] = record["units"]["manual_stale"][:1]
    problems = manual_stale.evidence_problems(storage(case.bucket), record, tmp_path / "evidence")
    check(any("not in the run record" in problem for problem in problems), f"the unlisted write is named: {problems}")


def test_the_evidence_check_names_an_outcome_whose_write_the_journal_did_not_note_and_one_whose_version_is_gone(tmp_path: Path) -> None:
    case = Case(tmp_path)
    record = evidence_record(case, case.run())
    record["writes"] = record["writes"][:1]
    record["units"]["manual_stale"][1]["version_id"] = "another-version"
    problems = manual_stale.evidence_problems(storage(case.bucket), record, tmp_path / "evidence")
    check(any("is not in the run's recorded writes" in problem for problem in problems), f"a write the journal missed is named: {problems}")
    check(any("another-version" in problem for problem in problems), f"an unreadable exact version is named: {problems}")


def test_a_unit_the_manual_unit_handler_serves_is_refused_by_the_writer(tmp_path: Path) -> None:
    case = Case(tmp_path, count=1)
    case.units[0]["mode"] = "hospital_archive"
    with pytest.raises(manual_stale.ManualStaleError, match="does not serve"):
        case.run()
    check(case.stale_keys() == [], "nothing was written")


def test_the_evidence_check_leaves_the_stale_records_capture_mode_wrote_for_its_own_units_alone(tmp_path: Path) -> None:
    case = Case(tmp_path)
    record = evidence_record(case, case.run())
    unit_key = "c" * 64
    other = stale_record.stale_key("raw/", unit_key, RUN)
    body = stale_record.build(
        unit_key=unit_key,
        run_id=RUN,
        collection=COLLECTION,
        source_id="HUD",
        snapshot_id="HUD__other",
        attempted_at_utc="2026-11-18T10:00:00Z",
        reason="seed_missing",
        http_status=None,
        code_sha256=CODE,
        bundle_sha256=BUNDLE,
        last_capture_verified=False,
        last_capture=[],
    )
    plant(case.bucket, other, stale_record.encode(body))
    case.bucket.versions.append({"Key": other, "VersionId": "v", "LastModified": NOW})
    record["writes"].append(other)
    problems = manual_stale.evidence_problems(storage(case.bucket), record, tmp_path / "evidence")
    check(problems == [], f"a stale record of another reason is not this writer's: {problems}")


def corrupt_capture(case: Case) -> None:
    unit = case.units[0]
    key = case.specs[unit["snapshot_id"]]["last_capture"]["artifacts"][0]["key"]
    version, _, fields = case.bucket.objects[key]
    case.bucket.objects[key] = (version, b"edited after the checksum was recorded", fields)


@pytest.mark.parametrize("second_run", [False, True])
def test_the_evidence_check_names_a_manual_unit_whose_record_has_no_verified_capture_for_a_new_or_a_recovered_record(tmp_path: Path, second_run: bool) -> None:
    case = Case(tmp_path, count=1)
    corrupt_capture(case)
    outcomes = case.run()
    if second_run:
        outcomes = case.run()
        check([outcome.status for outcome in outcomes] == ["exists"], "the record of the lost reply stands")
    record = evidence_record(case, outcomes)
    problems = manual_stale.evidence_problems(storage(case.bucket), record, tmp_path / "evidence")
    check(any("no verified last capture" in problem for problem in problems), f"the unverified capture fails the evidence check: {problems}")


@pytest.mark.parametrize("second_run", [False, True])
def test_the_evidence_check_names_a_manual_unit_whose_verified_capture_no_manifest_lists(tmp_path: Path, second_run: bool) -> None:
    case = Case(tmp_path, count=1)
    case.specs[case.units[0]["snapshot_id"]] = spec_of(case.bucket, 1, listed=False)
    outcomes = case.run()
    if second_run:
        outcomes = case.run()
    record = case.record(case.stale_keys()[0])
    check(record["last_capture_verified"] is True, "the bytes verify")
    problems = manual_stale.evidence_problems(storage(case.bucket), evidence_record(case, outcomes), tmp_path / "evidence")
    check(any("no manifest lists" in problem for problem in problems), f"bronze could not load the capture, so the evidence check fails: {problems}")


def hide_manifest(case: Case, monkeypatch: pytest.MonkeyPatch, *, newer: bool) -> None:
    """Make the planted manifest a noncurrent version: a newer version of its key lists nothing, or a delete marker hides the key. The first version stays
    readable by its exact ID, as in S3, but a current-version listing does not return it."""
    key = next(name for name in case.bucket.objects if "/manifests/" in name)
    first, body, fields = case.bucket.objects[key]
    original = case.bucket.get_object

    def get_object(**arguments: Any) -> dict:
        if (arguments["Key"], arguments["VersionId"]) != (key, first):
            return original(**arguments)
        current = case.bucket.objects[key]
        case.bucket.objects[key] = (first, body, fields)
        try:
            return original(**arguments)
        finally:
            case.bucket.objects[key] = current

    monkeypatch.setattr(case.bucket, "get_object", get_object)
    if newer:
        case.bucket.versions.append({"Key": key, "VersionId": "newer1", "LastModified": NOW})
        case.bucket.objects[key] = ("newer1", json.dumps({"snapshot_id": "HUD_XLSX__1", "source_id": "HUD", "objects": []}).encode(), fields)
    else:
        case.bucket.delete_markers.append({"Key": key, "VersionId": "marker1", "LastModified": NOW})


@pytest.mark.parametrize("newer", [True, False], ids=["a newer version lists nothing", "a delete marker hides the key"])
def test_the_evidence_check_lists_only_the_current_manifests_as_bronze_does(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, newer: bool) -> None:
    case = Case(tmp_path, count=1)
    outcomes = case.run()
    hide_manifest(case, monkeypatch, newer=newer)
    problems = manual_stale.evidence_problems(storage(case.bucket), evidence_record(case, outcomes), tmp_path / "evidence")
    check(
        any("no manifest lists" in problem for problem in problems), f"a noncurrent manifest is invisible to bronze, so it fails the evidence check: {problems}"
    )


def test_the_publisher_role_lists_and_reads_the_manifests_of_the_manual_collections_and_no_other_bucket_root_collection() -> None:
    """The evidence check lists ``<collection>/manifests/`` at the bucket root and reads each current manifest by exact version, so the role needs exactly that
    for the collections of the units left to a person."""
    policy = json.loads(Path("infra/iam/owner_policies/job_publisher.json").read_text())["Statement"]
    manual = manual_collections()
    listed = [
        pattern for statement in policy if "s3:ListBucketVersions" in statement["Action"] for pattern in statement["Condition"]["StringLike"]["s3:prefix"]
    ]
    readable = [
        resource.removeprefix("${BUCKET_ARN}/")
        for statement in policy
        if "s3:GetObjectVersion" in statement["Action"]
        for resource in ([statement["Resource"]] if isinstance(statement["Resource"], str) else statement["Resource"])
    ]
    for collection in manual:
        prefix, manifest = f"{collection}/manifests/", f"{collection}/manifests/capture_id=SNAPSHOT/manifest.json"
        check(any(fnmatch.fnmatchcase(prefix, pattern) for pattern in listed), f"the role lists {prefix}: {listed}")
        check(any(fnmatch.fnmatchcase(manifest, pattern) for pattern in readable), f"the role reads a manifest of {collection} by version: {readable}")
    other = "cms/hospital_cost_reports/manifests/capture_id=SNAPSHOT/manifest.json"
    check(not any(fnmatch.fnmatchcase("cms/hospital_cost_reports/manifests/", pattern) for pattern in listed), "no other collection's manifests are listed")
    check(not any(fnmatch.fnmatchcase(other, pattern) for pattern in readable), "no other collection's manifests are read")


def manual_collections() -> list[str]:
    """The ``<publisher>/<collection>`` of every unit of the tracked queue that is left to a person."""
    bundle = Path("config/acquisition/baseline_run")
    queue = json.loads((bundle / "queue.json").read_text())["queue"]
    routes = load_routes(load_registry())
    manual = [unit for unit in queue if unit["disposition"] == "approved_manual" and not capture_mode.served_by_handler(unit)]
    return sorted({f"{routes[unit['source_id']]['publisher']}/{routes[unit['source_id']]['collection']}" for unit in manual})
