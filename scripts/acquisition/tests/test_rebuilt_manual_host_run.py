"""HUD workbooks and CDC WONDER exports on the host run: the seed folder gives the original, its contract rebuilds the derived file and it is stored on the
normal capture path.

Every case runs ``publisher_run.main`` over a code root with synthetic originals, plans and specifications, a bucket stand-in behind the task storage and a
publisher stand-in (the cases of ``test_publisher_host_run``). No request leaves the machine.
"""

from __future__ import annotations

import base64
import functools
import hashlib
import json
import shutil
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts.acquisition import (
    build_hud_xlsx_plan,
    build_wonder_plan,
    capture_mode,
    code_closure,
    collection_layout,
    hud_api_contract,
    hud_xlsx_contract,
    manual_units,
    publisher_lanes,
    publisher_run,
    s3_store,
    transport,
    wonder_export_contract,
    wonder_seed_copy,
)
from scripts.acquisition import completion_record as record
from scripts.acquisition.run_hud_xlsx_e2e import rows, workbook
from scripts.acquisition.run_wonder_export_e2e import FLOOR, export_text
from scripts.acquisition.run_wonder_export_e2e import rows as county_rows
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import canonical_hash, read_json
from scripts.acquisition.tests.test_publisher_host_run import RUN_ID, Host
from tests.support import check

COMMITTED = Path("config/acquisition/baseline_run")
SECOND_RUN, MONTHLY_RUN = "ingestion_0a1b2c3e", "ingestion_0a1b2c3f"
SAVED_AT = "2026-09-28T21:36:18.851213+00:00"
HUD, WONDER = "HUD", "WONDER"
UNIT_LIST_SHA256 = "e87dda2c1da25a2928df63a40ea16cf1e968baacf420a672f6a3a3cbb59b1ed5"
EXPORTS = [("D76", 2020, 2020), ("D158", 2024, 2024)]
# The code cannot change while these cases run, so each collector's code is read and hashed once and not once for every unit.
closure_hashes = functools.cache(code_closure.closure_hashes)


@functools.cache
def books() -> dict[str, bytes]:
    return {hud_xlsx_contract.file_name(*quarter): workbook(rows(*quarter)) for quarter in hud_xlsx_contract.quarters()}


@functools.cache
def exports() -> dict[tuple[str, int, int], bytes]:
    """The exports as CDC gave them: one county of each has no death."""
    found = {}
    for database, first, last in EXPORTS:
        table = county_rows(database, range(first, last + 1))
        table[4][5:] = ["0", "800", "0.0", "0.0", "461.1", "0.0"]
        found[(database, first, last)] = export_text(database, first, last, table)
    return found


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")
    monkeypatch.setattr(hud_api_contract, "closure_hashes", closure_hashes)
    monkeypatch.setattr(wonder_export_contract, "closure_hashes", closure_hashes)


def digest(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def write_plan(path: Path, plan: dict) -> Path:
    path.write_bytes(encoded_json(plan))
    path.with_suffix(".lock.json").write_bytes(encoded_json({"plan_sha256": canonical_hash(plan)}))
    return path


class RebuiltHost(Host):
    """The host with two HUD units and two WONDER units, bound by synthetic locked plans. The seed folder holds the HUD originals and the published copies of
    the WONDER exports. ``originals`` and ``derived`` are what a new bucket gets, ``first_capture`` what our own bucket has held since the first capture."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.hud_plan = build_hud_xlsx_plan.build(
            {
                "verified_downloads": [
                    {"quarter": f"{year}Q{quarter}", "filename": name, "bytes": len(books()[name]), "sha256": digest(books()[name])}
                    for year, quarter in hud_xlsx_contract.quarters()
                    for name in [hud_xlsx_contract.file_name(year, quarter)]
                ]
            }
        )
        self.wonder_plan = build_wonder_plan.build(
            {
                "verified_downloads": [
                    {"database": key[0], "years": [key[1], key[2]], "filename": f"{key[0]}.xls", "bytes": len(body), "sha256": digest(body)}
                    for key, body in exports().items()
                ]
            },
            min_counties_per_year=FLOOR,
        )
        monkeypatch.setattr(hud_xlsx_contract, "PLAN_PATH", write_plan(tmp_path / "hud_plan.json", self.hud_plan))
        monkeypatch.setattr(hud_xlsx_contract, "DECISION_PATH", tmp_path / "no_repeat_decision.json")
        monkeypatch.setattr(wonder_export_contract, "PLAN_PATH", write_plan(tmp_path / "wonder_plan.json", self.wonder_plan))
        monkeypatch.setattr(wonder_export_contract, "SPECS_PATH", tmp_path / "code/config/acquisition/baseline_run/capture_specs.json")
        self.originals: dict[str, tuple[str, bytes]] = {}
        self.derived: dict[str, tuple[str, bytes]] = {}
        self.first_capture: dict[str, list[tuple[str, bytes]]] = {}
        super().__init__(tmp_path, ["a.csv"])
        specs = read_json(self.bundle / "capture_specs.json")["specs"]
        for batch in self.hud_plan["batches"][:2]:
            body = books()[batch["file_name"]]
            made = hud_xlsx_contract.validate_workbook(body, batch, self.hud_plan)[0]
            self.add(specs, HUD, "hud_xlsx", hud_xlsx_contract.ROUTE_URL, batch, (batch["file_name"], body), ("crosswalk.csv", made))
        for batch, body in zip(self.wonder_plan["batches"], exports().values(), strict=True):
            made = wonder_export_contract.validate_export(body, batch, self.wonder_plan)[0]
            form = str(wonder_export_contract.DATABASES[batch["database"]]["form_url"])
            name = wonder_export_contract.stored_name(batch)
            snapshot = self.add(specs, WONDER, "wonder_export", form, batch, (name, body), ("county_year.csv", made))
            copy, record = wonder_seed_copy.published(body, batch, self.wonder_plan)
            specs[snapshot]["seeded_copy"] = record
            rebuilt = wonder_export_contract.validate_export(copy, batch, self.wonder_plan)[0]
            self.originals[snapshot], self.derived[snapshot] = (name, copy), ("county_year.csv", rebuilt)
            self.place(snapshot)
        self.world.write_inputs(specs)
        (self.bundle / "hosts.json").rename(self.bundle / "publisher_hosts_scope.json")
        self.write_manifest()
        self.relock()

    def add(self, specs: dict, source: str, mode: str, url: str, batch: dict, original: tuple[str, bytes], derived: tuple[str, bytes]) -> str:
        snapshot = f"{mode.upper()}__20260928T213618Z__{batch['id'][:32]}"
        self.originals[snapshot], self.derived[snapshot] = original, derived
        self.first_capture[snapshot] = [original, derived]
        artifacts = [
            {
                "role": "data",
                "key": f"{self.collection(source)}/datasets/{source.lower()}/capture_id={snapshot}/{digest(body)}/{name}",
                "version_id": f"root-{digest(body)[:8]}",
                "sha256": digest(body),
                "byte_count": len(body),
                "retrieved_at_utc": SAVED_AT,
            }
            for name, body in (original, derived)
        ]
        specs[snapshot] = {
            "mode": mode,
            "stored_data_files": sorted([original[0], derived[0]]),
            "last_capture": {"read_root": "", "artifacts": artifacts},
        }
        self.world.units.append(
            {
                "snapshot_id": snapshot,
                "source_id": source,
                "url": url,
                "mode": mode,
                "bytes": len(original[1]),
                "pages": 1,
                "flags": [],
                "disposition": "approved_manual",
                "route": "manual_browser_download",
            }
        )
        self.place(snapshot)
        return snapshot

    @staticmethod
    def collection(source: str) -> str:
        return {HUD: "hud/usps_crosswalk", WONDER: "cdc/wonder_mortality"}[source]

    def seed_file(self, snapshot: str) -> Path:
        return self.seed / "manual_units" / snapshot / self.originals[snapshot][0]

    def place(self, snapshot: str) -> None:
        self.seed_file(snapshot).parent.mkdir(parents=True, exist_ok=True)
        self.seed_file(snapshot).write_bytes(self.originals[snapshot][1])

    def snapshots(self, source: str | None = None) -> list[str]:
        return [unit["snapshot_id"] for unit in self.world.units if unit["snapshot_id"] in self.originals and source in (None, unit["source_id"])]

    def withdraw(self, source: str) -> list[str]:
        """Take the originals of a source out of the seed folder, as a clone without them has it."""
        for snapshot in self.snapshots(source):
            shutil.rmtree(self.seed_file(snapshot).parent)
        return self.snapshots(source)

    def recorded_length_grows(self, snapshot: str) -> None:
        """Let the specification record one byte more than the stored original has."""
        path = self.bundle / "capture_specs.json"
        document = read_json(path)
        document["specs"][snapshot]["last_capture"]["artifacts"][0]["byte_count"] += 1
        path.write_bytes(encoded_json(document))
        self.relock()

    def store_last_captures(self) -> dict[str, tuple]:
        """Put the capture that each specification names at the root of the bucket with its storage manifest, where our own first captures are."""
        found = {}
        bodies = [body for stored in self.first_capture.values() for _, body in stored]
        for snapshot, spec in read_json(self.bundle / "capture_specs.json")["specs"].items():
            for item in spec.get("last_capture", {}).get("artifacts", []):
                body = next(body for body in bodies if digest(body) == item["sha256"])
                fields = {"ChecksumSHA256": base64.b64encode(bytes.fromhex(item["sha256"])).decode(), "ServerSideEncryption": "AES256"}
                found[item["key"]] = self.world.bucket.objects[item["key"]] = (item["version_id"], body, fields)
            if "last_capture" in spec:
                collection = spec["last_capture"]["artifacts"][0]["key"].split("/datasets/")[0]
                key = f"{collection}/manifests/capture_id={snapshot}/{snapshot}/{digest(snapshot.encode())}/manifest.json"
                found[key] = self.store_manifest(key, encoded_json(self.manifest_of(snapshot)))
        return found

    def manifest_of(self, snapshot: str) -> dict[str, Any]:
        """The storage manifest of a unit's first capture, with the fields that bronze reads."""
        artifacts = read_json(self.bundle / "capture_specs.json")["specs"][snapshot]["last_capture"]["artifacts"]
        entries = [{"role": item["role"], "object": {name: item[name] for name in ("key", "version_id", "sha256", "byte_count")}} for item in artifacts]
        return {"snapshot_id": snapshot, "source_id": HUD if snapshot.startswith("HUD") else WONDER, "objects": entries}

    def store_manifest(self, key: str, body: bytes, version: str = "root-manifest") -> tuple:
        """Store one more version of a manifest, which is then the current one."""
        self.world.bucket.versions.append({"Key": key, "VersionId": version, "LastModified": datetime(2026, 9, 28, tzinfo=UTC)})
        self.world.bucket.objects[key] = (version, body, {})
        return self.world.bucket.objects[key]

    def manifest_key(self, snapshot: str) -> str:
        return next(key for key in self.world.bucket.objects if key.endswith("/manifest.json") and f"/manifests/capture_id={snapshot}/" in key)

    def key_of(self, snapshot: str) -> str:
        unit = next(unit for unit in self.world.units if unit["snapshot_id"] == snapshot)
        return capture_mode.unit_key_of(unit, read_json(self.bundle / "capture_specs.json")["specs"][snapshot])

    def completions(self, snapshot: str) -> list[dict[str, Any]]:
        names = sorted(self.world.bucket.names(f"raw/ingestion_units/{self.key_of(snapshot)}/"))
        return [json.loads(self.world.bucket.objects[name][1]) for name in names]

    def stale(self, snapshot: str) -> list[dict[str, Any]]:
        names = sorted(self.world.bucket.names(f"raw/ingestion_stale/{self.key_of(snapshot)}/"))
        return [json.loads(self.world.bucket.objects[name][1]) for name in names]

    def age_as_written_now(self) -> None:
        """Give the stored versions the present time, as the storage service does. The bucket stand-in dates every version in the past."""
        for item in self.world.bucket.versions:
            item["LastModified"] = datetime.now(UTC)

    def run_record(self, run_id: str = RUN_ID) -> dict[str, Any]:
        return dict(json.loads(self.world.bucket.objects[record.run_record_key("raw/", run_id)][1]))

    def passed(self, run_id: str = RUN_ID) -> bool:
        return publisher_run.bootstrap_key("raw/", run_id) in self.world.bucket.objects


@pytest.fixture
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> RebuiltHost:
    return RebuiltHost(tmp_path, monkeypatch)


def check_stored(host: RebuiltHost, snapshot: str) -> dict[str, Any]:
    """The unit has one completion record: it names the original and the rebuilt file under the raw root, byte for byte, and its collector's own receipt."""
    found = host.completions(snapshot)
    check(len(found) == 1, f"{snapshot} has one completion record: {len(found)}")
    stored = {item["stored_file_name"]: host.world.bucket.objects[item["key"]][1] for item in found[0]["data_objects"]}
    check(stored == dict([host.originals[snapshot], host.derived[snapshot]]), f"{snapshot} stores its original and its rebuilt file: {sorted(stored)}")
    named = [*found[0]["data_objects"], *found[0]["other_objects"], found[0]["receipt"], *found[0]["manifests"]]
    check(all(item["key"].startswith("raw/") for item in named), f"every object sits under the raw root: {[item['key'] for item in named]}")
    others = {item["key"].rsplit("/", 1)[1] for item in found[0]["other_objects"]}
    check(others == {"download_proof.json", "scope.json"}, f"the proof and the scope of the storage contract are stored: {others}")
    return found[0]


def test_a_new_bucket_gets_every_hud_and_wonder_unit_from_the_seed_and_a_second_run_writes_only_its_run_objects(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.run(monkeypatch)
    check(len(host.world.site.asked) == 1, f"only the direct unit sent a request: {host.world.site.asked}")
    units = host.run_record()["units"]
    check(units["manual_not_attempted"] == [], f"no unit is left to a person: {units['manual_not_attempted']}")
    check({item["snapshot_id"] for item in units["completed"]} >= set(host.snapshots()), f"every unit completed: {units}")
    for snapshot in host.snapshots():
        body = check_stored(host, snapshot)
        receipt = json.loads(host.world.bucket.objects[body["receipt"]["key"]][1])
        proof = next(item for item in body["other_objects"] if item["key"].endswith("/download_proof.json"))
        saved = json.loads(host.world.bucket.objects[proof["key"]][1])
        captured = body["retrieved_at_utc"]
        check(
            saved["created_at_utc"] == SAVED_AT, f"the proof gives the time the person saved the file, not the time of this capture: {saved['created_at_utc']}"
        )
        check(
            receipt["acquisition"]["retrieved_at_utc"] == saved.get("captured_at_utc") == captured,
            "the record, its receipt and the proof name one capture time",
        )
    check(host.passed(), "the bootstrap has its success record")
    written = len(host.world.bucket.versions)
    host.run(monkeypatch, RUN_ID=SECOND_RUN)
    added = {item["Key"] for item in host.world.bucket.versions[written:]}
    check(added == {record.run_record_key("raw/", SECOND_RUN), publisher_run.bootstrap_key("raw/", SECOND_RUN)}, f"only run objects: {added}")


def test_a_monthly_run_finds_every_seeded_unit_unchanged(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    units = host.run_record(MONTHLY_RUN)["units"]
    check({item["snapshot_id"] for item in units["unchanged"]} >= set(host.snapshots()), f"nothing changed: {units}")
    check(all(len(host.completions(snapshot)) == 1 for snapshot in host.snapshots()), "no unit got a second record")


def test_an_absent_wonder_original_is_named_in_plain_words_and_the_other_units_complete(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    absent = host.withdraw(WONDER)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    for snapshot in host.snapshots(HUD):
        check_stored(host, snapshot)
    found = host.run_record()
    check({item["snapshot_id"]: item["reason"] for item in found["missing_units"]} == dict.fromkeys(absent, "seed_missing"), f"{found['missing_units']}")
    check(not host.passed(), "a bucket without the data gets no bootstrap success record")
    logged = capfd.readouterr().out
    for snapshot in absent:
        path = f"config/acquisition/bootstrap_seed/manual_units/{snapshot}/{host.originals[snapshot][0]}"
        check(f"The seed folder has no file {path}" in logged, f"the notice names the file to place: {path}\n{logged}")
        check(f": place the file {path}" in logged, f"the failed evidence check names the file to place: {path}\n{logged}")


def test_a_wonder_original_placed_by_hand_completes_its_unit_on_the_next_run_at_once(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    absent = host.withdraw(WONDER)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    for snapshot in absent:
        host.place(snapshot)
    host.run(monkeypatch, RUN_ID=SECOND_RUN)
    check(host.passed(SECOND_RUN), "the bootstrap passes once the files are in place")
    for snapshot in absent:
        body = check_stored(host, snapshot)
        missed = datetime.fromisoformat(host.stale(snapshot)[-1]["attempted_at_utc"])
        check(datetime.fromisoformat(body["retrieved_at_utc"]) > missed, "the completion record is newer than the stale one, so bronze reads the completion")


def test_an_original_that_is_still_absent_gets_no_second_stale_record_within_the_retry_interval(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    absent = host.withdraw(WONDER)
    for run_id in (RUN_ID, SECOND_RUN):
        with pytest.raises(publisher_run.EvidenceCheckFailed):
            host.run(monkeypatch, RUN_ID=run_id)
    check(all(len(host.stale(snapshot)) == 1 for snapshot in absent), "one stale record stands for each absent original")
    check(len(host.run_record(SECOND_RUN)["missing_units"]) == len(absent), "the second run still lists them")


def test_in_a_bucket_that_holds_the_earlier_captures_an_absent_original_is_stale_and_the_bootstrap_passes(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    before = host.store_last_captures()
    absent = host.withdraw(HUD)
    host.run(monkeypatch)
    found = host.run_record()
    check(found["missing_units"] == [] and {item["snapshot_id"] for item in found["stale_units"]} == {*absent, *host.snapshots(WONDER)}, f"stale: {found}")
    check(host.passed(), "the earlier captures verify, so the bootstrap passes")
    for snapshot in absent:
        stale = host.stale(snapshot)
        check(len(stale) == 1 and stale[0]["last_capture_verified"], f"one verified stale record: {stale}")
        check({item["key"] for item in stale[0]["last_capture"]} <= set(before), "it names the earlier capture")
    check(all(host.world.bucket.objects[key] == value for key, value in before.items()), "no earlier object changed")
    logged = capfd.readouterr().out
    check(all(f"manual_units/{snapshot}/{host.originals[snapshot][0]}" in logged for snapshot in absent), f"the notice names the absent files: {logged}")


@pytest.mark.parametrize("change", ["bytes", "stored_checksum", "stored_version", "recorded_length"])
def test_an_absent_original_whose_earlier_capture_changed_is_missing_and_the_bootstrap_fails(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    if change == "recorded_length":
        host.recorded_length_grows(host.snapshots(HUD)[0])
    host.store_last_captures()
    changed = host.withdraw(HUD)[0]
    key = next(key for key in host.world.bucket.objects if key.startswith("hud/") and "/datasets/" in key and changed in key)
    version, body, fields = host.world.bucket.objects[key]
    if change == "bytes":
        host.world.bucket.objects[key] = (version, body[:-1] + b"X", fields)
    elif change == "stored_checksum":
        host.world.bucket.objects[key] = (version, body, fields | {"ChecksumSHA256": manual_units.encoded_digest("0" * 64)})
    elif change == "stored_version":
        read = host.world.bucket.get_object
        monkeypatch.setattr(host.world.bucket, "get_object", lambda **a: read(**a) | ({"VersionId": "another-version"} if a["Key"] == key else {}))
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check([item["snapshot_id"] for item in host.run_record()["missing_units"]] == [changed], "only the unit whose stored copy differs is missing")
    check(not host.passed(), "no success record")


def test_an_original_first_absent_and_then_refused_the_same_day_gets_a_stale_record_for_each_reason(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = host.withdraw(WONDER)[0]
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    host.place(snapshot)
    host.seed_file(snapshot).write_bytes(host.originals[snapshot][1] + b" ")
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch, RUN_ID=SECOND_RUN)
    found = {item["reason"] for item in host.stale(snapshot)}
    check(found == {"seed_missing", "contract_failed"}, f"the owner reads the present reason, not only the first one: {found}")


def test_a_lost_reply_on_a_stale_record_fails_the_run_and_the_next_run_passes(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.store_last_captures()
    absent = host.withdraw(HUD)
    original = host.world.bucket.put_object
    lost: list[str] = []

    def losing(**arguments: Any) -> Any:
        reply = original(**arguments)
        if not lost and arguments["Key"].startswith("raw/ingestion_stale/"):
            lost.append(arguments["Key"])
            raise ClientError({"Error": {"Code": "RequestTimeout", "Message": "reply lost"}}, "PutObject")
        return reply

    monkeypatch.setattr(host.world.bucket, "put_object", losing)
    with pytest.raises(publisher_lanes.LanesEnded):
        host.run(monkeypatch)
    check(len(lost) == 1 and not host.passed(), "the record stands and the run has no success record")
    host.age_as_written_now()
    host.run(monkeypatch, RUN_ID=SECOND_RUN)
    check(host.passed(SECOND_RUN), "the next run passes its evidence check")
    check(all(len(host.stale(snapshot)) == 1 for snapshot in absent), "each absent original has one stale record")


@pytest.mark.parametrize("source", [HUD, WONDER])
def test_an_original_with_other_bytes_is_refused_and_stores_nothing(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, source: str) -> None:
    snapshot = host.snapshots(source)[0]
    host.seed_file(snapshot).write_bytes(host.originals[snapshot][1] + b" ")
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    found = {item["snapshot_id"]: item["reason"] for item in host.run_record()["missing_units"]}
    check(found == {snapshot: "contract_failed"} and host.completions(snapshot) == [], f"only the changed file is refused: {found}")


def test_a_record_that_names_the_receipt_of_another_quarter_is_refused(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    first, second = host.snapshots(HUD)
    unit = next(unit for unit in host.world.units if unit["snapshot_id"] == second)
    spec = read_json(host.bundle / "capture_specs.json")["specs"][second]
    run = capture_mode.CaptureRun(
        queue_path=host.bundle / "queue.json",
        specs_path=host.bundle / "capture_specs.json",
        root="raw/",
        run_id="run01",
        storage={},
        scratch=host.bundle,
        code_sha256="c" * 64,
        bundle_sha256="b" * 64,
    )
    expected = capture_mode.expectation(run, unit, spec)
    receipts = {name: json.loads(host.world.bucket.objects[host.completions(name)[0]["receipt"]["key"]][1]) for name in (first, second)}
    check(capture_mode.receipt_problems(receipts[second], expected) == [], "the unit's own receipt is accepted")
    check(capture_mode.receipt_problems(receipts[first], expected) == ["the receipt names another planned item"], "another quarter's receipt is refused")


def receipt_of(host: RebuiltHost, snapshot: str) -> dict[str, Any]:
    return dict(json.loads(host.world.bucket.objects[check_stored(host, snapshot)["receipt"]["key"]][1]))


def check_times(receipt: dict[str, Any]) -> None:
    """No sentence of a receipt gives the time of the capture as the time of the download, and no passed check names an origin that this run did not read."""
    said = " ".join(receipt["quality_profile"]["warnings"])
    check("creation time" not in said, f"the capture time is not the creation time of a file: {said}")
    check("the retrieval time is the time of this capture" in said, f"the receipt says what its time is: {said}")
    check("recorded_download_hash_and_origin" not in receipt["quality_profile"]["checks_passed"], "this run read no origin from the file")


def test_the_receipt_of_a_seeded_workbook_tells_the_download_from_the_capture(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    for snapshot, batch in zip(host.snapshots(HUD), host.hud_plan["batches"], strict=False):
        receipt = receipt_of(host, snapshot)
        check_times(receipt)
        original = receipt["artifacts"][0]
        check(original["original_unchanged"] is True and original["original_file_name"] == batch["file_name"], f"the workbook is the publisher's: {original}")
        check("recorded_download_hash" in receipt["quality_profile"]["checks_passed"], "its digest was compared with the recorded download")
        [period] = receipt["measurement_periods"]
        label = receipt["release"]["publisher_release_label"]
        check(
            label == f"{batch['year']}Q{batch['quarter']}" and period["source_basis"] == "publisher_stated",
            f"the seed of the file periods reads these: {label}",
        )


def test_the_receipt_of_a_seeded_export_that_was_not_changed_says_so(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    path = host.bundle / "capture_specs.json"
    document = read_json(path)
    for snapshot in host.snapshots(WONDER):
        del document["specs"][snapshot]["seeded_copy"]
        host.originals[snapshot], host.derived[snapshot] = host.first_capture[snapshot]
        host.place(snapshot)
    path.write_bytes(encoded_json(document))
    host.relock()
    host.run(monkeypatch)
    for snapshot in host.snapshots(WONDER):
        receipt = receipt_of(host, snapshot)
        check_times(receipt)
        check(receipt["artifacts"][0]["original_unchanged"] is True, "the export is the publisher's")
        check("recorded_download_hash" in receipt["quality_profile"]["checks_passed"], "its digest was compared with the recorded download")
        check("changed copy" not in json.dumps(receipt).lower(), "nothing is called a changed copy")


def test_the_receipt_of_a_published_copy_says_what_was_changed_and_names_both_digests(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.run(monkeypatch)
    specs = read_json(host.bundle / "capture_specs.json")["specs"]
    for snapshot, batch in zip(host.snapshots(WONDER), host.wonder_plan["batches"], strict=True):
        body = check_stored(host, snapshot)
        receipt = json.loads(host.world.bucket.objects[body["receipt"]["key"]][1])
        proof = json.loads(next(host.world.bucket.objects[item["key"]][1] for item in body["other_objects"] if item["key"].endswith("/download_proof.json")))
        lineage = json.loads(receipt["lineage"]["extraction_or_query"])
        record = {name: specs[snapshot]["seeded_copy"][name] for name in wonder_export_contract.COPY_FIELDS}
        check(lineage["changed_copy"] == proof["changed_copy"] == record, f"the change is on record: {lineage['changed_copy']}")
        check(record["original_sha256"] == batch["sha256"] != record["sha256"] == receipt["artifacts"][0]["sha256"], "with the digest of each of the two files")
        [said] = [text for text in receipt["quality_profile"]["warnings"] if "changed copy" in text]
        saved_on = proof["query"]["query_date"]
        check(all(text in said for text in (saved_on, record["original_sha256"], record["sha256"], wonder_export_contract.CHANGE)), f"in plain words: {said}")
        check_times(receipt)
        copied = receipt["artifacts"][0]
        check(copied["original_unchanged"] is False, "a changed copy is not an unchanged original")
        check(copied["original_file_name"] is None, "and does not take the name of the file as CDC gave it")
        check("recorded_copy_hash" in receipt["quality_profile"]["checks_passed"], "its digest was compared with that of the recorded copy")
        check(receipt["release"]["observed_history"].startswith("Changed copy of the "), f"{receipt['release']['observed_history']}")
        [flags] = [text for text in receipt["quality_profile"]["warnings"] if "kept as text" in text]
        check("Published flags" not in flags and "hidden by this project" in flags, f"the hidden rows are not called published: {flags}")
        [period] = receipt["measurement_periods"]
        check(receipt["release"]["publisher_release_label"] == wonder_export_contract.DATABASES[batch["database"]]["title"], "the file periods read this label")
        check(
            (period["start_date"], period["end_date"], period["source_basis"])
            == (f"{batch['years'][0]}-01-01", f"{batch['years'][1]}-12-31", "publisher_stated"),
            "and period",
        )
        stored = host.world.bucket.objects[body["data_objects"][0]["key"]][1], host.world.bucket.objects[body["data_objects"][1]["key"]][1]
        check(host.first_capture[snapshot][0][1] not in stored and host.first_capture[snapshot][1][1] not in stored, "the original is not stored")


def test_a_bucket_that_holds_the_original_exports_keeps_them_and_a_later_run_writes_nothing_for_them(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = host.store_last_captures()
    kept = host.snapshots(WONDER)
    host.run(monkeypatch)
    records = {snapshot: host.stale(snapshot) for snapshot in kept}
    for snapshot, [stale] in records.items():
        check(host.completions(snapshot) == [], "no new capture stands beside the original")
        check(stale["last_capture_verified"] and stale["reason"] == "manual_unit", f"bronze reads the original by this record: {stale}")
        check({item["sha256"] for item in stale["last_capture"]} == {digest(body) for _, body in host.first_capture[snapshot]}, "it names the original")
    check(host.passed(), "the originals verify, so the bootstrap passes")
    check({item["snapshot_id"] for item in host.run_record()["stale_units"]} == set(kept), "the run lists the units that keep their first capture")
    written = len(host.world.bucket.versions)
    monkeypatch.setattr(manual_units, "RETRY_INTERVAL", timedelta(0))
    host.run(monkeypatch, RUN_ID=MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    counts = host.run_record(MONTHLY_RUN)
    check(counts["manual_counts"]["kept"] == len(kept) and counts["manual_counts"]["stale"] == 0, f"it says that they were kept: {counts['manual_counts']}")
    check(counts["manual_counts"]["attempted"] == len(host.snapshots(HUD)), f"only the other manual units are attempted: {counts['manual_counts']}")
    check(counts["counters"]["units_attempted"] == len(host.world.units) - len(kept), f"and does not count them as attempted: {counts['counters']}")
    touched = [item["Key"] for item in host.world.bucket.versions[written:] if any(host.key_of(snapshot) in item["Key"] for snapshot in kept)]
    check(touched == [] and {snapshot: host.stale(snapshot) for snapshot in kept} == records, f"no later run writes for them: {touched}")
    check(all(host.world.bucket.objects[key] == value for key, value in before.items()), "no earlier object changed")
    copies = {digest(host.originals[snapshot][1]) for snapshot in kept}
    check(not any(digest(value[1]) in copies for value in host.world.bucket.objects.values()), "no published copy is in this bucket")


def test_only_the_export_a_bucket_does_not_hold_is_captured_from_its_published_copy(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    stored = host.store_last_captures()
    absent, held = host.snapshots(WONDER)
    for key in [key for key in stored if f"capture_id={absent}/" in key]:
        del host.world.bucket.objects[key]
    host.world.bucket.versions[:] = [item for item in host.world.bucket.versions if f"capture_id={absent}/" not in item["Key"]]
    host.run(monkeypatch)
    check_stored(host, absent)
    check(host.completions(held) == [] and len(host.stale(held)) == 1, "the other one keeps its first capture")


def test_an_original_that_verifies_again_gets_a_verified_record_so_bronze_can_read_it(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    host.store_last_captures()
    unit = host.snapshots(WONDER)[0]
    key = next(key for key in host.world.bucket.objects if key.startswith("cdc/") and "/datasets/" in key and unit in key)
    whole = host.world.bucket.objects[key]
    host.world.bucket.objects[key] = (whole[0], whole[1][:-1] + b"X", whole[2])
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    host.world.bucket.objects[key] = whole
    host.run(monkeypatch, RUN_ID=SECOND_RUN)
    check([item["last_capture_verified"] for item in host.stale(unit)] == [False, True], "the newest record names a verified capture")
    check(host.passed(SECOND_RUN), "and the run passes")
    host.world.bucket.objects[key] = (whole[0], whole[1][:-1] + b"X", whole[2])
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch, RUN_ID="ingestion_0a1b2c40")
    check([item["last_capture_verified"] for item in host.stale(unit)] == [False, True, False], "each run reads the first capture again")


def test_an_original_export_that_no_longer_verifies_is_missing_and_the_published_copy_does_not_replace_it(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch
) -> None:
    host.store_last_captures()
    changed = host.snapshots(WONDER)[0]
    key = next(key for key in host.world.bucket.objects if key.startswith("cdc/") and "/datasets/" in key and changed in key)
    version, body, fields = host.world.bucket.objects[key]
    host.world.bucket.objects[key] = (version, body[:-1] + b"X", fields)
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check([item["snapshot_id"] for item in host.run_record()["missing_units"]] == [changed], "the run says which original is damaged")
    check(host.completions(changed) == [] and not host.passed(), "a changed set of rows never takes its place unseen")


def other_entry(field: str, value: str | int) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """A manifest that names the first object with another version, digest or length."""

    def change(manifest: dict[str, Any]) -> dict[str, Any]:
        manifest["objects"][0]["object"][field] = value
        return manifest

    return change


UNUSABLE: dict[str, Callable[[dict[str, Any]], Any]] = {
    "empty": lambda _manifest: {},
    "a_list": lambda manifest: manifest["objects"],
    "no_source": lambda manifest: {name: value for name, value in manifest.items() if name != "source_id"},
    "malformed_entry": lambda manifest: manifest | {"objects": ["x"]},
    "no_object": lambda manifest: manifest | {"objects": []},
    "one_object_absent": lambda manifest: manifest | {"objects": manifest["objects"][1:]},
    "another_version": other_entry("version_id", "root-other"),
    "another_digest": other_entry("sha256", "0" * 64),
    "another_length": other_entry("byte_count", 1),
    "length_as_text": other_entry("byte_count", "1"),
}


@pytest.mark.parametrize("state", [*UNUSABLE, "not_json", "unreadable", "deleted", "only_a_delete_marker", "replaced"])
def test_an_original_that_no_current_manifest_lists_fails_the_run_and_the_published_copy_does_not_replace_it(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], state: str
) -> None:
    host.store_last_captures()
    unit, held = host.snapshots(WONDER)
    key, bucket = host.manifest_key(unit), host.world.bucket
    if state == "unreadable":
        bucket.unreadable_prefix = key
    elif state == "deleted":
        bucket.delete_markers.append({"Key": key, "VersionId": "root-marker"})
    elif state == "only_a_delete_marker":
        bucket.delete_markers.append({"Key": key, "VersionId": "root-marker"})
        bucket.versions[:] = [item for item in bucket.versions if item["Key"] != key]
        del bucket.objects[key]
    elif state == "replaced":
        host.store_manifest(key, encoded_json(host.manifest_of(unit) | {"objects": []}), "root-newer")
    else:
        body = b"{not json" if state == "not_json" else encoded_json(UNUSABLE[state](host.manifest_of(unit)))
        bucket.objects[key] = (bucket.objects[key][0], body, {})
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    missing = [item["snapshot_id"] for item in host.run_record()["missing_units"]]
    check(unit in missing and not host.passed(), f"the run says which original it cannot prove: {missing}")
    check(all(host.completions(snapshot) == [] for snapshot in (unit, held)), "no published copy takes the place of an original")
    check(not host.stale(unit)[-1]["last_capture_verified"], "bronze is told that the capture is not proven")
    copies = {digest(host.originals[snapshot][1]) for snapshot in (unit, held)}
    check(not any(digest(value[1]) in copies for value in bucket.objects.values()), "no published copy is in this bucket")
    logged = capfd.readouterr().out
    words = (
        "cannot be read as a storage manifest"
        if state in {"empty", "a_list", "no_source", "malformed_entry", "length_as_text", "not_json", "unreadable"}
        else "No current manifest lists"
    )
    check(
        logged.count(words) >= 2 and "The published copy does not replace it" in logged, f"the notice and the evidence check say why in plain words: {logged}"
    )


def test_an_original_that_the_manifest_of_another_capture_lists_is_kept(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    """The removal of byte-identical duplicates left one copy of a shared file, so a unit's last capture can name an object of another capture."""
    host.store_last_captures()
    unit, other = host.snapshots(WONDER)
    mine, theirs = host.manifest_of(unit), host.manifest_of(other)
    theirs["objects"].append(mine["objects"].pop())
    for snapshot, manifest in ((unit, mine), (other, theirs)):
        host.store_manifest(host.manifest_key(snapshot), encoded_json(manifest), "root-newer")
    host.run(monkeypatch)
    check(host.passed() and all(host.stale(snapshot)[-1]["last_capture_verified"] for snapshot in (unit, other)), "both originals are kept")


@pytest.mark.parametrize("version", ["the_same", "another"])
def test_an_original_that_only_the_manifest_of_another_capture_lists_in_part_fails_the_run(
    host: RebuiltHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], version: str
) -> None:
    host.store_last_captures()
    unit, other = host.snapshots(WONDER)
    key, theirs, shared = host.manifest_key(unit), host.manifest_of(other), host.manifest_of(unit)["objects"][0]
    if version == "another":
        shared["object"]["version_id"] = "root-other"
    theirs["objects"].append(shared)
    host.store_manifest(host.manifest_key(other), encoded_json(theirs), "root-newer")
    host.world.bucket.versions[:] = [item for item in host.world.bucket.versions if item["Key"] != key]
    del host.world.bucket.objects[key]
    with pytest.raises(publisher_run.EvidenceCheckFailed):
        host.run(monkeypatch)
    check(unit in [item["snapshot_id"] for item in host.run_record()["missing_units"]], "the run says which original it cannot prove")
    check(host.completions(unit) == [] and not host.passed(), "no published copy takes the place of an original")
    check("No current manifest lists" in capfd.readouterr().out, "it says why in plain words")


def test_a_run_that_cannot_list_the_earlier_captures_stops_before_it_stores_a_published_copy(host: RebuiltHost, monkeypatch: pytest.MonkeyPatch) -> None:
    listed = host.world.bucket.list_object_versions

    def refusing(**arguments: Any) -> dict:
        if arguments["Prefix"].startswith("cdc/"):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "refused"}}, "ListObjectVersions")
        return dict(listed(**arguments))

    monkeypatch.setattr(host.world.bucket, "list_object_versions", refusing)
    with pytest.raises(publisher_lanes.LanesEnded):
        host.run(monkeypatch)
    check(all(host.completions(snapshot) == [] for snapshot in host.snapshots(WONDER)), "an unknown answer is not read as an empty bucket")


def test_the_fifty_committed_units_keep_the_unit_keys_of_the_stale_records_that_stand_in_our_bucket() -> None:
    """The keys were computed from the committed queue before the handler served these units. A stored stale record is found again only under the same key."""
    specs = read_json(COMMITTED / "capture_specs.json")["specs"]
    units = [unit for unit in read_json(COMMITTED / "queue.json")["queue"] if unit["mode"] in {"hud_xlsx", "wonder_export"}]
    keys = sorted(capture_mode.unit_key_of(unit, specs[unit["snapshot_id"]]) for unit in units)
    check(len(set(keys)) == 50 and digest("\n".join(keys).encode()) == UNIT_LIST_SHA256, f"{len(set(keys))} keys, {digest(chr(10).join(keys).encode())}")


def test_no_earlier_capture_the_committed_specifications_name_was_removed_from_storage() -> None:
    """The removal of byte-identical duplicates kept one version of each file. A unit whose original is absent falls back on the version its specification
    names, so a pointer to a removed version would make the unit missing."""
    specs = read_json(COMMITTED / "capture_specs.json")["specs"]
    removed = {(item["key"], item["version_id"]) for item in read_json(Path("config/lakehouse/retired_objects.json"))["objects"]}
    named = [(item["key"], item["version_id"]) for spec in specs.values() for item in manual_units.pointers(spec)]
    check(len(named) == 200 and not set(named) & removed, f"{len(named)} pointers, removed: {sorted(set(named) & removed)[:3]}")
