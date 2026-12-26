"""Capture mode (design 8.3): a completion record per unit decides skip, and a second run sends nothing and writes only its run record (D3, D10)."""

from __future__ import annotations

import copy
import datetime
import hashlib
import http.client
import io
import json
import os
import threading
import time
import urllib.parse
import urllib.request
import zipfile
from collections import Counter
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from email.message import Message
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import cms_owners_contract as owners_contract
from scripts.acquisition import (
    collect_bls_api,
    collect_census_acs_api,
    collect_census_acs_detailed,
    collect_census_acs_tables,
    collect_hud_api,
    collect_mmd_api,
    collection_layout,
    lane_plan,
    lane_shared,
    mapped_archives,
    redownload_controls,
    s3_store,
    store_cms_owners,
    store_hcai_util,
    store_onc_mu,
    transport,
)
from scripts.acquisition import completion_record as record
from scripts.acquisition import ingestion_intent as intent
from scripts.acquisition import onc_mu_contract as onc_contract
from scripts.acquisition import redownload_route as route
from scripts.acquisition.run_cms_owners_e2e import Response
from scripts.acquisition.run_cms_owners_e2e import synthetic_plan as owners_plan
from scripts.acquisition.run_onc_mu_e2e import body as onc_body
from scripts.acquisition.run_onc_mu_e2e import locked as onc_locked
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import REPO_ROOT, RegistryError, read_json
from scripts.acquisition.tests.test_task_owners import ACCOUNT, BUCKET, TASK_PUT, Answer, Publisher, TaskS3, Web, opener, storage
from tests.support import check

ROOT = "raw/"
INTENTS = f"{ROOT}ingestion_intents/"
DATASETS = f"{ROOT}cms/hospital_cost_reports/datasets/"
SOURCE = "CMS_HCRIS_PUF"
CODE, BUNDLE = "c" * 64, "b" * 64
BASE_TIME = datetime.datetime(2026, 11, 12, 20, 0, tzinfo=datetime.UTC)


class Crash(BaseException):
    """A process death: nothing below it may catch it as an ordinary failure."""


class Bucket(TaskS3):
    """The versioned bucket stand-in, extended with create-once refusal, version reads, listings and one planted crash."""

    def __init__(self) -> None:
        super().__init__()
        self.versions: list[dict] = []
        self.delete_markers: list[dict] = []
        self.crash_on_prefix: str | None = None
        self.before_put: dict[str, Callable[[], None]] = {}
        self.unreadable_prefix: str | None = None
        self.listed: list[str] = []
        self.clock = 0

    def put_object(self, **arguments: Any) -> dict:
        if self.crash_on_prefix and arguments["Key"].startswith(self.crash_on_prefix):
            self.crash_on_prefix = None
            raise Crash
        for prefix in [name for name in self.before_put if arguments["Key"].startswith(name)]:
            self.before_put.pop(prefix)()
        if arguments["Key"] in self.objects:
            raise self.missing("PutObject", "PreconditionFailed")
        answer = super().put_object(**arguments)
        self.clock += 1
        self.versions.append({"Key": arguments["Key"], "VersionId": answer["VersionId"], "LastModified": BASE_TIME + datetime.timedelta(seconds=self.clock)})
        return answer

    def head_object(self, **arguments: Any) -> dict:
        answer = super().head_object(**arguments)
        if "VersionId" in arguments and arguments["VersionId"] != answer["VersionId"]:
            raise self.missing("HeadObject", "404")
        return answer

    def get_object(self, **arguments: Any) -> dict:
        if self.unreadable_prefix and arguments["Key"].startswith(self.unreadable_prefix):
            raise self.missing("GetObject", "AccessDenied")
        return super().get_object(**arguments)

    def list_objects_v2(self, **arguments: Any) -> dict:
        self.listed.append(arguments["Prefix"])
        found = [item for item in self.versions if item["Key"].startswith(arguments["Prefix"])]
        return {"Contents": [{"Key": item["Key"], "LastModified": item["LastModified"]} for item in found], "IsTruncated": False}

    def list_object_versions(self, **arguments: Any) -> dict:
        found = [item for item in self.versions if item["Key"].startswith(arguments["Prefix"])]
        # The last version stored under a key is its current one, unless a delete marker hides the key.
        newest = {item["Key"]: item["VersionId"] for item in self.versions}
        hidden = {item["Key"] for item in self.delete_markers}
        return {
            "Versions": [
                {
                    "Key": item["Key"],
                    "VersionId": item["VersionId"],
                    "ETag": "x",
                    "Size": 1,
                    "IsLatest": newest[item["Key"]] == item["VersionId"] and item["Key"] not in hidden,
                }
                for item in found
            ],
            "DeleteMarkers": [item for item in self.delete_markers if item["Key"].startswith(arguments["Prefix"])],
            "IsTruncated": False,
        }

    def names(self, prefix: str = "") -> set[str]:
        return {item["Key"] for item in self.versions if item["Key"].startswith(prefix)}


class Site(Web):
    """The publisher stand-in. Each request also records what the scratch folder holds at that moment."""

    def __init__(self, bodies: dict[str, bytes]) -> None:
        super().__init__(bodies)
        self.scratch: Path | None = None
        self.scratch_seen: list[list[str]] = []
        self.asked: list[str] = []

    def open(self, request: Any, timeout: float) -> Any:
        self.asked.append(request.full_url)
        if self.scratch is not None and self.scratch.is_dir():
            self.scratch_seen.append(sorted(path.name for path in self.scratch.iterdir()))
        return super().open(request, timeout)


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", ROOT)


def template() -> dict:
    """The receipt template an inputs spec carries: a real reviewed job plan without the fields the capture sets itself."""
    batch = read_json(REPO_ROOT / read_json(REPO_ROOT / "config/acquisition/e2e_scenario.json")["batch_plan"])
    plan = dict(next(job for job in batch["jobs"] if job["job_id"] == "CMS_HCRIS_PUF_file_001")["plan"])
    for name in ("route_id", "file_name", "expected_format", "expected_sha256"):
        plan.pop(name, None)
    return plan


def csv_body(number: int) -> bytes:
    return f"id,value\n{number},{number * 2}\n".encode()


def unit_of(name: str, source: str = SOURCE) -> dict:
    url = f"https://data.cms.gov/sites/default/files/synthetic/{name}"
    tail = hashlib.sha256(name.encode()).hexdigest()[:32]
    return {
        "snapshot_id": f"{source}__20260101T000000Z__{tail}",
        "source_id": source,
        "url": url,
        "mode": "file",
        "bytes": 100,
        "pages": 1,
        "disposition": "direct_download",
        "route": "publisher_url",
        "flags": [],
        "receipt": "unused",
        "receipt_sha256": "0" * 64,
    }


def spec_of(name: str, members: list[dict] | None = None) -> dict:
    fmt = "zip" if name.endswith(".zip") else "csv"
    spec = {"mode": "file", "expected_format": fmt, "stored_data_files": [name], "receipt_template": template()}
    return spec | ({"archive_members": members} if members else {})


class World:
    """A frozen queue, its capture specification, a publisher, a bucket and the run settings, all under one temporary folder."""

    def __init__(self, folder: Path, names: list[str], members: dict[str, list[dict]] | None = None) -> None:
        self.folder, self.bucket = folder, Bucket()
        self.units = [unit_of(name) for name in names]
        self.bodies = {unit["url"]: csv_body(index) for index, unit in enumerate(self.units, 1)}
        self.site = Site(self.bodies)
        specs = {unit["snapshot_id"]: spec_of(name, (members or {}).get(name)) for unit, name in zip(self.units, names, strict=True)}
        self.write_inputs(specs)
        self.runs = 0

    def write_inputs(self, specs: dict) -> None:
        queue = self.folder / "queue.json"
        queue.write_bytes(json.dumps({"queue": self.units}).encode())
        digest = hashlib.sha256(queue.read_bytes()).hexdigest()
        queue.with_name("queue.lock.json").write_text(json.dumps({"entries": len(self.units), "queue_sha256": digest}))
        document = {"kind": "capture_specs", "queue_sha256": digest, "units": len(specs), "specs": specs}
        (self.folder / "capture_specs.json").write_bytes(json.dumps(document).encode())
        hosts = self.folder / "hosts.json"
        hosts.unlink(missing_ok=True)
        approval = route.derive_hosts(queue, hosts)["hosts_sha256"]
        (self.folder / "hosts_approval.json").write_text(json.dumps({"hosts_sha256": approval, "approved_by": "synthetic_owner"}))

    def run(self, **fields: Any) -> dict:
        self.runs += 1
        scratch = self.folder / "scratch"
        self.site.scratch = scratch
        settings: dict[str, Any] = {
            "queue_path": self.folder / "queue.json",
            "specs_path": self.folder / "capture_specs.json",
            "root": ROOT,
            "run_id": f"run{self.runs:02}",
            "storage": storage(self.bucket),
            "opener": opener(self.site),
            "scratch": scratch,
            "code_sha256": CODE,
            "bundle_sha256": BUNDLE,
            "hosts": self.folder / "hosts.json",
            "hosts_approval": self.folder / "hosts_approval.json",
        }
        run = mode.CaptureRun(**(settings | fields))
        return mode.store_run(run, *mode.capture_run(run))

    def records(self) -> dict[str, dict]:
        return {key: json.loads(self.bucket.objects[key][1]) for key in sorted(self.bucket.names(f"{ROOT}ingestion_units/"))}

    def intents(self) -> dict[str, dict]:
        return {key: json.loads(self.bucket.objects[key][1]) for key in sorted(self.bucket.names(INTENTS))}

    def unit_key(self, index: int = 0) -> str:
        unit = self.units[index]
        return mode.unit_key_of(unit, read_json(self.folder / "capture_specs.json")["specs"][unit["snapshot_id"]])


def plant(bucket: Bucket, key: str, body: bytes) -> None:
    bucket.put_object(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT, Key=key, Body=io.BytesIO(body), IfNoneMatch="*", ChecksumSHA256="x", **TASK_PUT)


def unplant(bucket: Bucket, key: str) -> None:
    bucket.objects.pop(key)
    bucket.versions[:] = [item for item in bucket.versions if item["Key"] != key]


def kind_of(key: str) -> str:
    """What a stored object is: an intent, a run object, a completion record, audit evidence, a receipt, a manifest or a data object."""
    for prefix, kind in ((INTENTS, "intent"), (f"{ROOT}ingestion_runs/", "run"), (f"{ROOT}ingestion_units/", "record")):
        if key.startswith(prefix):
            return kind
    if "/audit/" in key:
        return "audit"
    return next(
        (kind for tail, kind in (("/receipt.json", "receipt"), ("/manifest.json", "manifest")) if key.endswith(tail)),
        "data" if "/datasets/" in key else "other",
    )


def new_kinds(world: World, before: set[str]) -> Counter:
    return Counter(kind_of(key) for key in world.bucket.names() - before)


@pytest.fixture
def three(tmp_path: Path) -> World:
    return World(tmp_path, ["a.csv", "b.csv", "c.csv"])


def test_run_one_creates_one_completion_record_per_unit(three: World) -> None:
    before = mode.list_versions(storage(three.bucket), mode.evidence_prefixes(ROOT))
    result = three.run()
    check(mode.check_run(storage(three.bucket), result, before) == [], f"the evidence step passes: {mode.check_run(storage(three.bucket), result, before)}")
    found = three.records()
    check(len(found) == 3, f"one record per unit: {sorted(found)}")
    counters = result["counters"]
    check(counters["units_attempted"] == 3 and counters["skipped_complete"] == 0, str(counters))
    check(counters["http_requests"] == three.site.requests == 3, f"one request per unit: {counters} {three.site.requests}")
    for key, body in found.items():
        parsed = record.parse(encoded_json(body), key=key, root=ROOT)
        check(parsed["run_id"] == "run01" and parsed["code_sha256"] == CODE and parsed["bundle_sha256"] == BUNDLE, "the record binds run, code and bundle")
        check(parsed["collection"] == "cms/hospital_cost_reports", parsed["collection"])
        check(all(item["key"] in three.bucket.objects for item in record.objects_named(parsed)), "every named object exists")
    first = f"{ROOT}ingestion_runs/run01/"
    check(three.bucket.names(first) == {f"{first}run.json", f"{first}state/000001.json"}, "one run record and one state object")
    intents = three.intents()
    check(counters["intents_created"] == 3 and len(intents) == 3, f"one intent per captured unit: {sorted(intents)}")
    by_unit = {body["unit_key"]: body for body in found.values()}
    for key, body in intents.items():
        parsed_intent = intent.parse(three.bucket.objects[key][1], key=key, root=ROOT)
        check(parsed_intent["generation"] == 1 and parsed_intent["run_id"] == "run01", f"the first attempt of a unit is generation 1: {parsed_intent}")
        check(body["snapshot_id"] in by_unit[body["unit_key"]]["receipt"]["key"], "the unit's record names objects stored under its intent's snapshot ID")
    check(mode.verify_records(storage(three.bucket), ROOT) == [], "the evidence check passes")


def test_the_unit_key_ignores_the_snapshot_and_follows_the_request() -> None:
    first, second = unit_of("a.csv"), unit_of("a.csv")
    second["snapshot_id"] = "OTHER__20270101T000000Z__" + "e" * 32
    spec = spec_of("a.csv")
    check(mode.unit_key_of(first, spec) == mode.unit_key_of(second, spec), "a new snapshot ID names the same unit")
    changed = unit_of("b.csv")
    check(mode.unit_key_of(first, spec) != mode.unit_key_of(changed, spec), "another request is another unit")
    members = [{"member_chain": ["x.csv"], "role": "data", "dataset_id": "d"}]
    check(mode.unit_key_of(first, spec) != mode.unit_key_of(first, spec | {"archive_members": members}), "another member map is another unit")


def test_run_two_sends_nothing_and_writes_only_its_run_record(three: World) -> None:
    three.run()
    before = {item["Key"]: item["VersionId"] for item in three.bucket.versions}
    listed = mode.list_versions(storage(three.bucket), mode.evidence_prefixes(ROOT))
    asked = three.site.requests
    result = three.run()
    check(mode.check_run(storage(three.bucket), result, listed) == [], "the evidence step passes for run two")
    counters = result["counters"]
    zero = ("http_requests", "bytes_downloaded", "units_attempted", "objects_created", "intents_created", "bls_ledger_entries_added", "skipped_recent_stale")
    check(all(counters[name] == 0 for name in zero) and counters["skipped_complete"] == 3, str(counters))
    check(three.site.requests == asked, "the second run made no request")
    added = {item["Key"] for item in three.bucket.versions} - set(before)
    check(added == {f"{ROOT}ingestion_runs/run02/run.json"}, f"only the run record is new: {sorted(added)}")
    check({item["Key"]: item["VersionId"] for item in three.bucket.versions if item["Key"] in before} == before, "no earlier version changed")


def test_an_existing_record_means_the_unit_gets_no_request(three: World) -> None:
    three.run()
    four = unit_of("d.csv")
    three.units.append(four)
    three.bodies[four["url"]] = csv_body(9)
    specs = read_json(three.folder / "capture_specs.json")["specs"] | {four["snapshot_id"]: spec_of("d.csv")}
    three.write_inputs(specs)
    three.site.asked.clear()
    result = three.run()
    check(three.site.asked == [four["url"]], f"only the new unit was requested: {three.site.asked}")
    check(result["counters"]["skipped_complete"] == 3 and result["counters"]["units_attempted"] == 1, str(result["counters"]))
    check(len(three.records()) == 4, "the new unit got its record")


@pytest.mark.parametrize("change", ["digest", "version"])
def test_a_forged_record_is_refused_not_skipped(tmp_path: Path, change: str) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    key, body = next(iter(world.records().items()))
    if change == "digest":
        body["data_objects"][0]["sha256"] = "f" * 64
    else:
        body["data_objects"][0]["version_id"] = "version_that_never_existed"
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, encoded_json(body), fields)
    asked, before = world.site.requests, set(world.bucket.names())
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and result["counters"]["units_attempted"] == 0, f"a forged record is not a skip: {result['counters']}")
    check(world.site.requests == asked, "a refused unit gets no request")
    check([item["unit_key"] for item in result["units"]["refused"]] == [body["unit_key"]], str(result["units"]))
    check(world.bucket.names() - before == {f"{ROOT}ingestion_runs/run02/run.json"}, "only the run record was added")


def crashed_world(tmp_path: Path, dated: bool) -> tuple[World, set[str]]:
    """A one-unit world whose first run dies after its data objects and before its record. Returns it with the data objects the crash left."""
    world = World(tmp_path, ["a.csv"])
    if dated:
        specs = read_json(world.folder / "capture_specs.json")["specs"]
        for spec in specs.values():
            spec["receipt_template"]["release"]["release_date"] = "2026-01-01"
        world.write_inputs(specs)
    world.bucket.crash_on_prefix = f"{ROOT}ingestion_units/"
    with pytest.raises(Crash):
        world.run()
    check(world.bucket.names(f"{ROOT}ingestion_units/") == set(), "no record was written")
    data = world.bucket.names(f"{ROOT}cms/hospital_cost_reports/datasets/")
    check(bool(data), "the data object was stored before the crash")
    check(len([key for key in world.bucket.names() if key.endswith("/receipt.json")]) == 1, "the crashed attempt left its receipt")
    scratch = world.folder / "scratch"
    check(not scratch.exists() or list(scratch.iterdir()) == [], "the crashed attempt's files are removed")
    return world, data


@pytest.mark.parametrize("dated", [True, False], ids=["dated", "undated"])
def test_a_crash_after_the_data_objects_and_before_the_record_adds_no_data_version_and_orphans_only_receipt_manifest_and_audit(
    tmp_path: Path, dated: bool
) -> None:
    world, data = crashed_world(tmp_path, dated=dated)
    before = set(world.bucket.names())
    result = world.run()
    check(world.bucket.names(DATASETS) == data, "the retry created no data object")
    check(all(len([item for item in world.bucket.versions if item["Key"] == key]) == 1 for key in data), "each data object keeps its one version")
    expected = Counter({"audit": 1, "manifest": 1, "receipt": 1, "record": 1, "run": 2})
    check(
        new_kinds(world, before) == expected, f"the retry adds its audit evidence, receipt, manifest, record and run objects only: {new_kinds(world, before)}"
    )
    check(result["counters"]["units_attempted"] == 1 and result["counters"].get("intents_created") == 0, str(result["counters"]))
    (crashed,) = world.intents().values()
    check(crashed["run_id"] == "run01", "the one intent is the crashed attempt's, reused by the retry")
    (only,) = world.records().values()
    check(crashed["snapshot_id"] in only["receipt"]["key"], "the record names the receipt stored under the reused snapshot ID")
    check(
        all(crashed["snapshot_id"] in item["key"] for item in only["data_objects"] if "capture_id=" in item["key"]),
        "undated data stays under the reused capture ID",
    )


def test_a_crash_retry_of_an_archive_unit_stores_no_new_member_version(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": MEMBERS})
    world.bodies[world.units[0]["url"]] = archive(pdf(1), b"id,value\n1,2\n")
    world.bucket.crash_on_prefix = f"{ROOT}ingestion_units/"
    with pytest.raises(Crash):
        world.run()
    members = {key for key in world.bucket.names(f"{ROOT}cms/") if "/datasets/" in key or "/references/" in key}
    check(len(members) >= 2, f"the crash left the data member and the reference: {sorted(members)}")
    before = set(world.bucket.names())
    result = world.run()
    check(
        {key for key in world.bucket.names(f"{ROOT}cms/") if "/datasets/" in key or "/references/" in key} == members, "the retry stored no new member object"
    )
    check(result["counters"]["units_attempted"] == 1 and result["counters"]["intents_created"] == 0 and len(world.records()) == 1, str(result["counters"]))
    check(new_kinds(world, before)["data"] == 0, f"{new_kinds(world, before)}")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_crash_retry_of_a_collector_unit_with_an_api_page_stores_no_new_data_or_page_version(tmp_path: Path) -> None:
    world, page = api_world(tmp_path)
    adapters = {"hud_api": api_adapter(page)}
    world.bucket.crash_on_prefix = f"{ROOT}ingestion_units/"
    with pytest.raises(Crash):
        world.run(adapters=adapters)
    stored = world.bucket.names(DATASETS)
    check(len(stored) == 2, f"the crash left the data file and the API page: {sorted(stored)}")
    result = world.run(adapters=adapters)
    check(world.bucket.names(DATASETS) == stored, "the retry stored no new data or page object")
    check(result["counters"]["intents_created"] == 0 and len(world.records()) == 1, str(result["counters"]))


def test_the_intent_is_written_before_any_data_object(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.bucket.crash_on_prefix = INTENTS
    with pytest.raises(Crash):
        world.run()
    check(world.bucket.names() == set(), f"a crash on the intent write left nothing stored: {sorted(world.bucket.names())}")
    world.run()
    check(len(world.intents()) == 1 and len(world.records()) == 1, "the retry wrote its intent and then its record")


def test_two_racing_runs_of_one_unit_resolve_to_one_intent(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    key, target = world.unit_key(), intent.intent_key(ROOT, world.unit_key(), 1)
    other = "CMS_HCRIS_PUF__20260101T000000Z__" + "a" * 32
    rival = intent.encode(intent.build(unit_key=key, generation=1, snapshot_id=other, run_id="rival_run"))
    world.bucket.before_put[INTENTS] = lambda: plant(world.bucket, target, rival)
    result = world.run()
    check(world.bucket.names(INTENTS) == {target}, f"one intent: {sorted(world.bucket.names(INTENTS))}")
    check(result["counters"]["intents_created"] == 0 and result["counters"]["units_attempted"] == 1, str(result["counters"]))
    (only,) = world.records().values()
    check(all(f"capture_id={other}" in item["key"] for item in only["data_objects"]), "the loser stored its data under the winner's snapshot ID")
    check(other in only["receipt"]["key"], "and its receipt too")


def test_a_monthly_run_after_a_completed_record_with_a_changed_payload_uses_the_next_generation_and_a_fresh_snapshot_id(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    key = world.unit_key()
    (first,) = world.intents().values()
    world.bodies[world.units[0]["url"]] = csv_body(7)
    changed = world.run(recheck=True)
    check(changed["counters"]["changed"] == 1 and changed["counters"]["intents_created"] == 1, str(changed["counters"]))
    check(sorted(world.bucket.names(INTENTS)) == [intent.intent_key(ROOT, key, 1), intent.intent_key(ROOT, key, 2)], "one intent per generation")
    second = world.intents()[intent.intent_key(ROOT, key, 2)]
    check(second["generation"] == 2 and second["snapshot_id"] != first["snapshot_id"], f"a fresh snapshot ID: {first['snapshot_id']} {second['snapshot_id']}")
    by_snapshot = {
        name: [body for body in world.records().values() if name in body["receipt"]["key"]] for name in (first["snapshot_id"], second["snapshot_id"])
    }
    check(all(len(found) == 1 for found in by_snapshot.values()), "each generation has its own record and objects")
    check(
        all(f"capture_id={second['snapshot_id']}" in item["key"] for item in by_snapshot[second["snapshot_id"]][0]["data_objects"]),
        "the new data is a new object",
    )
    again = world.run(recheck=True)
    check(
        again["counters"]["unchanged"] == 1 and again["counters"]["intents_created"] == 0 and len(world.intents()) == 2, "an unchanged recheck writes no intent"
    )


def flipped_world(tmp_path: Path) -> tuple[World, str, bytes]:
    """One unit captured as payload A in run 1 and as payload B in run 2. The publisher serves A again afterwards."""
    world = World(tmp_path, ["a.csv"])
    url = world.units[0]["url"]
    world.run()
    served = world.bodies[url]
    world.bodies[url] = csv_body(7)
    world.run(recheck=True)
    world.bodies[url] = served
    return world, world.unit_key(), served


def newest_key(world: World, key: str) -> str:
    return mode.newest(mode.list_objects(storage(world.bucket), record.unit_prefix(ROOT, key)))["Key"]


def test_a_payload_that_returns_to_an_older_record_writes_a_new_record_naming_the_old_objects(tmp_path: Path) -> None:
    world, key, _ = flipped_world(tmp_path)
    (older,) = (body for body in world.records().values() if body["run_id"] == "run01")
    before_names, before = set(world.bucket.names()), listed(world)
    result = world.run(recheck=True)
    check(result["counters"]["changed"] == 1 and result["counters"]["unchanged"] == 0, f"a reversion is a change: {result['counters']}")
    check(result["counters"]["intents_created"] == 0 and result["counters"]["objects_created"] == 1, f"one record and nothing else: {result['counters']}")
    check([item["reason"] for item in result["units"]["changed"]] == ["payload_reverted"], f"the run record says why: {result['units']['changed']}")
    check(
        new_kinds(world, before_names) == Counter({"record": 1, "run": 2}), f"no data object, receipt or manifest is copied: {new_kinds(world, before_names)}"
    )
    check(result["counters"]["http_requests"] >= 1, "the payload was downloaded to compare it")
    (added,) = (name for name in world.bucket.names() - before_names if kind_of(name) == "record")
    check(added == record.record_key(ROOT, key, older["payload_sha256"], "run03"), f"the key adds the run ID: {added}")
    body = world.records()[added]
    shared = ("unit_key", "payload_sha256", "source_id", "collection", "mode", "receipt", "manifests", "data_objects", "other_objects")
    check(all(body[name] == older[name] for name in shared), "it names the older record's objects")
    check(body["run_id"] == "run03" and body["code_sha256"] == CODE, "it carries this run's identity")
    check(newest_key(world, key) == added, "the newest record is now payload A again")
    check(mode.check_run(storage(world.bucket), result, before) == [], f"the evidence step accepts it: {mode.check_run(storage(world.bucket), result, before)}")


def test_an_unchanged_run_on_the_newest_payload_writes_nothing_and_a_second_reversion_writes_another_record(tmp_path: Path) -> None:
    world, key, served = flipped_world(tmp_path)
    world.run(recheck=True)
    url = world.units[0]["url"]
    before_names = set(world.bucket.names())
    same = world.run(recheck=True)
    check(same["counters"]["unchanged"] == 1 and same["counters"]["objects_created"] == 0, str(same["counters"]))
    check(new_kinds(world, before_names) == Counter({"run": 2}), "an unchanged run writes only its run records")
    check(len(world.records()) == 3, "no record was added")
    world.bodies[url] = csv_body(7)
    before_names = set(world.bucket.names())
    back = world.run(recheck=True)
    check(back["counters"]["changed"] == 1 and len(world.records()) == 4, f"B again is another reversion: {back['counters']}")
    check(new_kinds(world, before_names) == Counter({"record": 1, "run": 2}), "again only the record")
    check(world.records()[newest_key(world, key)]["run_id"] == "run05", "the newest record is the latest reversion")
    world.bodies[url] = served
    last = world.run(recheck=True)
    check(last["counters"]["changed"] == 1 and len(world.records()) == 5, "and A once more")


def test_a_reversion_run_that_dies_before_its_run_record_leaves_a_retry_that_writes_no_second_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, key, _ = flipped_world(tmp_path)
    real = mode.save_run_record

    def die(run: Any, run_record: dict) -> None:
        raise Crash

    monkeypatch.setattr(mode, "save_run_record", die)
    with pytest.raises(Crash):
        world.run(recheck=True)
    monkeypatch.setattr(mode, "save_run_record", real)
    reverted = set(world.records())
    check(len(reverted) == 3, "the dead run stored its reversion record")
    before_names = set(world.bucket.names())
    result = world.run(recheck=True)
    check(
        set(world.records()) == reverted and result["counters"]["unchanged"] == 1 and result["counters"]["objects_created"] == 0,
        f"the retry is unchanged: {result['counters']}",
    )
    check(new_kinds(world, before_names) == Counter({"run": 2}), f"the retry writes only its own run records: {new_kinds(world, before_names)}")
    check(newest_key(world, key) in reverted, "the newest record is still the dead run's reversion record")


def test_a_reversion_to_a_record_that_does_not_verify_is_refused_and_writes_no_record(tmp_path: Path) -> None:
    world, _, _ = flipped_world(tmp_path)
    key, body = next((name, item) for name, item in world.records().items() if item["run_id"] == "run01")
    body["data_objects"][0]["sha256"] = "f" * 64
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, encoded_json(body), fields)
    before_names = set(world.bucket.names())
    result = world.run(recheck=True)
    check(len(result["units"]["refused"]) == 1 and result["units"]["changed"] == [], f"the unit is refused: {result['units']}")
    check(len(world.records()) == 2 and new_kinds(world, before_names).get("record", 0) == 0, "no record was written")


def test_the_evidence_step_checks_a_claimed_reversion_against_the_stored_newest_record(tmp_path: Path) -> None:
    world, key, _ = flipped_world(tmp_path)
    before = listed(world)
    result = world.run(recheck=True)
    forged = copy.deepcopy(result)
    forged["units"]["changed"][0]["reason"] = None
    check(any("intent" in problem for problem in mode.check_run(storage(world.bucket), forged, before)), "a reversion not claimed as one lacks its intent")
    other = copy.deepcopy(result)
    other["units"]["changed"][0]["unit_key"] = "e" * 64
    check(
        any("e" * 64 in problem for problem in mode.check_run(storage(world.bucket), other, before)), "a claimed reversion of a unit with no such record fails"
    )
    world.bodies[world.units[0]["url"]] = csv_body(7)
    world.run(recheck=True)
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any(key in problem and "reversion" in problem for problem in problems), f"a claimed reversion that is not the newest record fails: {problems}")


FORGERIES: dict[str, Callable[[dict], Any]] = {
    "not_json": lambda body: b"{not json",
    "extra_field": lambda body: body | {"note": "x"},
    "another_unit": lambda body: body | {"unit_key": "e" * 64},
    "another_generation": lambda body: body | {"generation": 2},
    "another_source": lambda body: body | {"snapshot_id": "OTHER_SOURCE__20260101T000000Z__" + "e" * 32},
    "malformed_snapshot": lambda body: body | {"snapshot_id": "not a snapshot id"},
}


def refused_without_a_trace(world: World, reason: str, before: set[str], paused: bool = False) -> None:
    result = world.run()
    check([item["reason"] for item in result["units"]["refused"]] == [reason], f"the unit is refused with its reason: {result['units']}")
    check(result["units"]["failed"] == [] and result["units"]["completed"] == [], "it is neither failed nor completed")
    check(
        result["units"]["paused_sources"] == ([SOURCE] if paused else []),
        f"a forged intent leaves the source open, a failed storage read pauses it: {result['units']}",
    )
    check(result["counters"]["objects_created"] == 0 and result["counters"]["intents_created"] == 0, str(result["counters"]))
    added = {f"{ROOT}ingestion_runs/run02/run.json", f"{ROOT}ingestion_runs/run02/state/000001.json"}
    check(world.bucket.names() - before == added, f"only the run's own objects were added: {sorted(world.bucket.names() - before - added)}")
    check(world.records() == {}, "no record was written")


@pytest.mark.parametrize("forgery", sorted(FORGERIES))
def test_a_forged_intent_stops_the_unit_visibly_and_never_gets_a_new_snapshot_id(tmp_path: Path, forgery: str) -> None:
    world, _ = crashed_world(tmp_path, dated=False)
    (target,) = world.bucket.names(INTENTS)
    version, body, fields = world.bucket.objects[target]
    forged = FORGERIES[forgery](json.loads(body))
    world.bucket.objects[target] = (version, forged if isinstance(forged, bytes) else encoded_json(forged), fields)
    refused_without_a_trace(world, "intent_forged", set(world.bucket.names()))


def test_an_unreadable_intent_stops_the_unit_visibly(tmp_path: Path) -> None:
    world, _ = crashed_world(tmp_path, dated=False)
    world.bucket.unreadable_prefix = INTENTS
    refused_without_a_trace(world, "intent_unreadable", set(world.bucket.names()), paused=True)


def test_the_skip_listing_never_reads_the_intent_prefix_and_an_intent_alone_is_not_a_skip(tmp_path: Path) -> None:
    world, _ = crashed_world(tmp_path, dated=False)
    world.bucket.listed.clear()
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and result["counters"]["units_attempted"] == 1, str(result["counters"]))
    check(world.bucket.listed != [] and not any(prefix.startswith(INTENTS) for prefix in world.bucket.listed), f"listed prefixes: {world.bucket.listed}")


def test_scratch_holds_at_most_one_units_files_at_a_time(three: World) -> None:
    three.run()
    check(three.site.scratch_seen != [] and all(len(seen) == 1 for seen in three.site.scratch_seen), f"scratch: {three.site.scratch_seen}")
    left = list((three.folder / "scratch").iterdir()) if (three.folder / "scratch").exists() else []
    check(left == [], f"no working files remain: {left}")


def test_a_source_pauses_when_its_first_unit_fails_its_contract(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv", "c.csv"])
    world.bodies[world.units[0]["url"]] = b"<html><body>Please sign in</body></html>"
    result = world.run()
    check(result["units"]["paused_sources"] == [SOURCE], str(result["units"]))
    check(world.site.asked == [world.units[0]["url"]], f"no other unit of the source was requested: {world.site.asked}")
    check(result["units"]["paused_not_attempted"] == [unit["snapshot_id"] for unit in world.units[1:]], "the rest of the source is listed as held")
    check(world.records() == {}, "nothing counts as complete")
    check(result["units"]["failed"][0]["reason"] == "html_instead_of_data", str(result["units"]["failed"]))
    state = world.bucket.names(f"{ROOT}ingestion_runs/run01/state/")
    check(len(state) == 1, f"the changed state was saved once: {sorted(state)}")


def test_a_429_of_the_generic_download_path_stores_the_default_cooldown_and_the_next_run_sends_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(transport.time, "sleep", lambda _seconds: None)
    world = World(tmp_path, ["a.csv", "b.csv"])
    url = world.units[0]["url"]
    world.site.override[url] = Response(b"", url, 429)
    now = datetime.datetime.now(datetime.UTC).replace(microsecond=0)
    resume = now + datetime.timedelta(seconds=3600)
    first = world.run(clock=lambda: now)
    check([item["reason"] for item in first["units"]["failed"]] == ["http_429"], str(first["units"]))
    check(first["source_cooldowns"] == {SOURCE: resume.isoformat()}, f"the default delay, since the publisher named none: {first.get('source_cooldowns')}")
    asked = len(world.site.asked)
    second = world.run(clock=lambda: now)
    check(len(world.site.asked) == asked and second["counters"]["http_requests"] == 0, f"no request before the cooldown ends: {world.site.asked}")
    check(second["units"]["paused_sources"] == [SOURCE] and len(second["units"]["paused_not_attempted"]) == 2, str(second["units"]))
    world.site.override.clear()
    third = world.run(clock=lambda: resume)
    check(len(third["units"]["completed"]) == 2 and "source_cooldowns" not in third, f"{third['units']}")


def retry_after_header(name: str, now: datetime.datetime) -> tuple[str | None, int]:
    """The header text a case sends and the whole seconds the cooldown must last: the publisher's own delay, or the stated default when it named none."""
    dated = format_datetime(now + datetime.timedelta(seconds=7200), usegmt=True)
    return {
        "seconds": ("7200", 7200),
        "short": ("5", 5),
        "date": (dated, 7200),
        "none": (None, 3600),
        "malformed": ("soon", 3600),
        "negative": ("-1", 3600),
    }[name]


@pytest.mark.parametrize("case", ["seconds", "short", "date", "none", "malformed", "negative"])
def test_the_generic_download_path_waits_the_publishers_retry_after_and_never_sends_before_it_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    monkeypatch.setattr(transport.time, "sleep", lambda _seconds: None)
    world = World(tmp_path, ["a.csv", "b.csv"])
    url = world.units[0]["url"]
    now = datetime.datetime.now(datetime.UTC).replace(microsecond=0)
    header, seconds = retry_after_header(case, now)
    world.site.override[url] = Response(b"", url, 429, {} if header is None else {"Retry-After": header})
    resume = now + datetime.timedelta(seconds=seconds)
    first = world.run(clock=lambda: now)
    check([item["reason"] for item in first["units"]["failed"]] == ["http_429"], str(first["units"]))
    check(first["source_cooldowns"] == {SOURCE: resume.isoformat()}, f"{case}: the publisher's delay, not the default: {first.get('source_cooldowns')}")
    (name,) = world.bucket.names(f"{ROOT}ingestion_cooldowns/")
    stored = json.loads(world.bucket.objects[name][1])
    check(stored["retry_after_seconds"] == seconds, f"{case}: {stored}")
    asked = len(world.site.asked)
    world.site.override.clear()
    before = world.run(clock=lambda: resume - datetime.timedelta(seconds=1))
    check(len(world.site.asked) == asked and before["counters"]["http_requests"] == 0, f"{case}: no request one second before the end: {world.site.asked}")
    check(before["units"]["paused_sources"] == [SOURCE] and len(before["units"]["paused_not_attempted"]) == 2, str(before["units"]))
    after = world.run(clock=lambda: resume)
    check(len(after["units"]["completed"]) == 2 and "source_cooldowns" not in after, f"{case}: the source resumes at the end: {after['units']}")


def owners_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[World, str]:
    plan, plan_path, bodies = owners_plan(tmp_path)
    versions = tmp_path / "owners_versions.json"
    s3_store.write_once(versions, encoded_json({"versions": [{"code_sha256": owners_contract.collector_code_hashes()}]}))
    monkeypatch.setattr(owners_contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(owners_contract, "VERSIONS_PATH", versions)
    release = plan["releases"][0]
    (tmp_path / "world").mkdir()
    world = World(tmp_path / "world", ["x.csv"])
    unit = world.units[0] | {"url": release["url"], "source_id": "CMS_OWNERS", "mode": "cms_owners_org", "bytes": len(bodies[release["url"]])}
    world.units[0] = unit
    world.bodies.clear()
    world.bodies.update(bodies)
    world.write_inputs({unit["snapshot_id"]: {"mode": "cms_owners_org", "plan_item": release["id"], "stored_data_files": []}})
    return world, release["url"]


def onc_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[World, str]:
    data = onc_body()
    plan, plan_path = onc_locked(tmp_path, data)
    versions = tmp_path / "onc_versions.json"
    s3_store.write_once(versions, encoded_json({"versions": [{"code_sha256": onc_contract.collector_code_hashes()}]}))
    monkeypatch.setattr(onc_contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(onc_contract, "VERSIONS_PATH", versions)
    (tmp_path / "world").mkdir()
    world = World(tmp_path / "world", ["x.csv"])
    unit = world.units[0] | {"url": plan["url"], "source_id": onc_contract.SOURCE_ID, "mode": "onc_mu_hospital", "bytes": len(data)}
    world.units[0] = unit
    world.bodies.clear()
    world.bodies[plan["url"]] = data
    world.write_inputs({unit["snapshot_id"]: {"mode": "onc_mu_hospital", "plan_item": plan["id"], "stored_data_files": []}})
    return world, plan["url"]


@pytest.mark.parametrize("build", [owners_world, onc_world])
def test_a_download_store_route_waits_the_publishers_retry_after_after_a_429(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, build: Callable[..., Any]
) -> None:
    monkeypatch.setattr(transport.time, "sleep", lambda _seconds: None)
    world, url = build(tmp_path, monkeypatch)
    now = datetime.datetime.now(datetime.UTC).replace(microsecond=0)
    resume = now + datetime.timedelta(seconds=7200)
    world.site.override[url] = Response(b"", url, 429, {"Retry-After": "7200"})
    first = world.run(clock=lambda: now)
    source = world.units[0]["source_id"]
    check([item["reason"] for item in first["units"]["failed"]] == ["http_429"], f"the 429 is the pausing reason, not a generic failure: {first['units']}")
    check(first["source_cooldowns"] == {source: resume.isoformat()}, f"the publisher's delay: {first.get('source_cooldowns')}")
    asked = len(world.site.asked)
    world.site.override.clear()
    held = world.run(clock=lambda: resume - datetime.timedelta(seconds=1))
    check(len(world.site.asked) == asked and held["units"]["paused_sources"] == [source], f"no request before the end: {held['units']}")
    done = world.run(clock=lambda: resume)
    check(len(done["units"]["completed"]) == 1, f"the unit completes at the end: {done['units']}")


MEMBERS = [
    {"member_chain": ["release/data.csv"], "role": "data", "dataset_id": "synthetic_table"},
    {"member_chain": ["release/dictionary.pdf"], "role": "reference", "dataset_id": "synthetic_table"},
]


def archive(reference: bytes, data: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as handle:
        handle.writestr("release/data.csv", data)
        handle.writestr("release/dictionary.pdf", reference)
    return buffer.getvalue()


def pdf(number: int) -> bytes:
    return b"%PDF-1.7\nexample documentation " + str(number).encode() + b"\n%%EOF"


def raising_adapter(error: BaseException) -> Any:
    """A collector stand-in that fails with ``error`` before it sends anything."""

    def adapt(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, opener: Any) -> Path:
        raise error

    return adapt


def failed_entry(tmp_path: Path, error: BaseException) -> tuple[dict, str]:
    """The one failed entry of a run whose hud_api collector raised ``error``, and the run record's stored text."""
    world, _ = api_world(tmp_path)
    result = world.run(adapters={"hud_api": raising_adapter(error)})
    (entry,) = result["units"]["failed"]
    return entry, world.bucket.objects[f"{ROOT}ingestion_runs/run01/run.json"][1].decode()


def test_a_failed_unit_names_the_message_of_a_contract_exception_and_its_category(tmp_path: Path) -> None:
    message = "HUD HTTP 401 or non-JSON type rejected; no redirect followed"
    entry, stored = failed_entry(tmp_path, RegistryError(message))
    check(entry["reason"] == "registry_contract" and entry["detail"] == message, str(entry))
    check(message in stored, "the stored run record holds the detail")


def test_a_failed_unit_of_another_exception_type_names_only_the_type(tmp_path: Path) -> None:
    entry, stored = failed_entry(tmp_path, KeyError("synthetic-secret-token-value"))
    check(entry["detail"] == "KeyError" and "synthetic-secret-token-value" not in stored, f"{entry}")


def test_a_storage_failure_names_only_its_type_because_its_text_carries_the_service_error_code(tmp_path: Path) -> None:
    entry, stored = failed_entry(tmp_path, s3_store.StorageError("list-objects-v2", "AccessDenied"))
    check(entry["reason"] == "storage_contract" and entry["detail"] == "StorageError" and "AccessDenied" not in stored, f"{entry}")


def test_a_long_contract_message_is_cut_to_300_characters(tmp_path: Path) -> None:
    entry, _ = failed_entry(tmp_path, transport.CaptureError("word " * 200))
    check(len(entry["detail"]) == 300 and entry["detail"].startswith("word word"), f"{len(entry['detail'])}")


def test_a_refused_unit_names_its_refusal_as_detail(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    key, body = next(iter(world.records().items()))
    body["data_objects"][0]["sha256"] = "f" * 64
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, encoded_json(body), fields)
    (entry,) = world.run()["units"]["refused"]
    check(entry["reason"] == "record_unverified" and 0 < len(entry["detail"]) <= 300 and entry["detail"] != entry["reason"], str(entry))


def test_the_log_line_of_a_failed_unit_carries_its_reason_and_its_detail(tmp_path: Path) -> None:
    message = "HUD response scope differs: input expected 'All', received <unexpected value>"
    world, _ = api_world(tmp_path)
    messages: list[dict] = []
    result = world.run(adapters={"hud_api": raising_adapter(RegistryError(message))}, log=messages.append)
    (entry,) = result["units"]["failed"]
    lines = [item for item in messages if item["snapshot_id"] == entry["snapshot_id"]]
    check(len(lines) == 1 and lines[0]["status"] == "failed", f"one line for the failed unit: {lines}")
    check(lines[0]["reason"] == entry["reason"] and lines[0]["detail"] == entry["detail"] == message, f"the line says why: {lines[0]}")


def test_the_log_line_of_a_failed_unit_holds_only_the_detail_that_the_run_record_stores(tmp_path: Path) -> None:
    world, _ = api_world(tmp_path)
    messages: list[dict] = []
    world.run(adapters={"hud_api": raising_adapter(KeyError("synthetic-secret-token-value"))}, log=messages.append)
    check("synthetic-secret-token-value" not in json.dumps(messages), f"no exception text reaches the log: {messages}")
    check([item["detail"] for item in messages if item["status"] == "failed"] == ["KeyError"], f"only the type name: {messages}")


def test_the_log_line_of_a_refused_unit_carries_its_reason_and_its_detail(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    key, body = next(iter(world.records().items()))
    body["data_objects"][0]["sha256"] = "f" * 64
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, encoded_json(body), fields)
    messages: list[dict] = []
    (entry,) = world.run(log=messages.append)["units"]["refused"]
    lines = [item for item in messages if item["status"] == "refused"]
    check(len(lines) == 1 and lines[0]["reason"] == entry["reason"] and lines[0]["detail"] == entry["detail"], f"the refused unit says why: {messages}")


def test_the_log_line_of_a_completed_unit_has_no_reason_and_no_detail(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    messages: list[dict] = []
    world.run(log=messages.append)
    check(messages and all("reason" not in item and "detail" not in item for item in messages), f"{messages}")


class SlowClock:
    """The transport's time module with a monotonic clock that jumps ``step`` seconds at every reading, so a download looks as slow as that."""

    def __init__(self, step: float) -> None:
        self.step, self.readings = step, 0

    def monotonic(self) -> float:
        self.readings += 1
        return self.readings * self.step

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


def slow_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, expected_bytes: int) -> World:
    """A one-file unit whose frozen queue entry expects ``expected_bytes`` and whose download shows 250 seconds at each deadline reading."""
    world = World(tmp_path, ["a.csv"])
    world.units[0]["bytes"] = expected_bytes
    world.write_inputs(read_json(world.folder / "capture_specs.json")["specs"])
    monkeypatch.setattr(transport, "time", SlowClock(250))
    return world


def test_a_large_unit_gets_a_download_time_bound_that_follows_its_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = slow_world(tmp_path, monkeypatch, 481_497_539)
    result = world.run()
    check(len(result["units"]["completed"]) == 1 and result["units"]["failed"] == [], f"a 481 MB file is allowed more than 300 seconds: {result['units']}")


def test_a_small_unit_keeps_the_default_download_time_bound(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = slow_world(tmp_path, monkeypatch, 100)
    result = world.run()
    check([item["reason"] for item in result["units"]["failed"]] == ["TimeoutError"], f"a 100-byte file stops after 300 seconds: {result['units']}")


BASELINE = REPO_ROOT / "config/acquisition/baseline_run"
HHS_EXPORT = "HHS__20260924T183908Z__75a81524d9344b1f9b93d4d9cf3fe5a5"
PLACES_EXPORT = "PLACES__20260924T060646Z__476f8feb513347bb9521180d1b0226f5"
HHS_DATASET = f"{ROOT}hhs/hospital_capacity/datasets/hhs/"


def export_body(size: int) -> bytes:
    """A SODA3 export.csv body of at least SIZE bytes: every field quoted and numbers with thousands separators, as the publisher sends it."""
    header, row = b'"hospital_pk","collection_week","total_beds_7_day_avg"\n', b'"010001","2020/08/02","1,463"\n'
    return header + row * -(-(size - len(header)) // len(row))


def export_world(folder: Path, snapshot: str, body: bytes) -> World:
    """A world of one real frozen Socrata queue unit and its reviewed capture specification, whose publisher serves BODY. The HHS unit has left the queue
    (``retire_queue_units``): its entry comes from the record of its retirement and its specification is that of the PLACES export with the HHS names."""
    queue, specs = read_json(BASELINE / "queue.json"), read_json(BASELINE / "capture_specs.json")["specs"]
    retired = [item["unit"] for item in queue["derived_from"]["retired_units"]["units"]]
    spec = specs[PLACES_EXPORT]
    if snapshot == HHS_EXPORT:
        spec |= {"receipt_template": spec["receipt_template"] | {"export_selections": {}, "publisher": "healthdata.gov", "source_id": "HHS"}}
    world = World(folder, ["a.csv"])
    world.units = [next(dict(item) for item in [*queue["queue"], *retired] if item["snapshot_id"] == snapshot)]
    world.bodies.clear()
    world.bodies[world.units[0]["url"]] = body
    world.write_inputs({snapshot: spec})
    return world


@pytest.fixture(scope="module")
def large_export() -> bytes:
    return export_body(512 * 2**20 + 1)


def test_the_hhs_export_unit_stores_a_file_above_512_mib(tmp_path: Path, large_export: bytes) -> None:
    world = export_world(tmp_path, HHS_EXPORT, large_export)
    result = world.run()
    check(len(result["units"]["completed"]) == 1 and result["units"]["failed"] == [], f"the HHS export completes above 512 MiB: {result['units']}")
    sizes = [len(world.bucket.objects[key][1]) for key in world.bucket.names(HHS_DATASET)]
    check(sizes == [len(large_export)], f"its one data object holds every byte: {sizes}")


class DroppedOnce(io.BytesIO):
    """A response body whose connection drops once AFTER bytes have been read, as an interrupted download does."""

    def __init__(self, body: bytes, after: int) -> None:
        super().__init__(body)
        self.after = after

    def read(self, size: int | None = -1, /) -> bytes:
        if self.tell() >= self.after:
            raise http.client.IncompleteRead(b"", len(self.getbuffer()) - self.tell())
        return super().read(size)


class DropsFirstAttempt(Publisher):
    """The publisher stand-in, except that the first request for URL is cut off after AFTER bytes."""

    def __init__(self, web: Web, url: str, after: int) -> None:
        super().__init__(web)
        self.url, self.after, self.dropped = url, after, False

    def https_open(self, request: Any) -> Any:
        if request.full_url != self.url or self.dropped:
            return super().https_open(request)
        self.dropped = True
        reply = self.web.open(request, 5)
        headers = Message()
        for name, value in reply.headers.items():
            headers[name] = value
        return Answer(DroppedOnce(reply.read(), self.after), headers, request.full_url, reply.status)


def test_the_hhs_export_unit_completes_after_a_first_attempt_cut_off_above_512_mib(tmp_path: Path) -> None:
    """The interrupted attempt keeps a partial body above 512 MiB under audit/request_*/attempt_*; rule 25's 1 GiB bound covers that audit file too."""
    body = export_body(514 * 2**20)
    world = export_world(tmp_path, HHS_EXPORT, body)
    publisher = DropsFirstAttempt(world.site, world.units[0]["url"], 512 * 2**20 + 1)
    result = world.run(opener=transport.ReviewedTransport(urllib.request.ProxyHandler({}), publisher))
    check(publisher.dropped and world.site.requests == 2, f"the first attempt is cut off and the retry is sent: {world.site.requests} requests")
    check(len(result["units"]["completed"]) == 1 and result["units"]["failed"] == [], f"the unit completes: {result['units']}")
    check([len(world.bucket.objects[key][1]) for key in world.bucket.names(HHS_DATASET)] == [len(body)], "its one data object holds every byte")
    audit = sorted(len(world.bucket.objects[key][1]) for key in world.bucket.names(f"{ROOT}hhs/hospital_capacity/audit/"))
    check(audit and 512 * 2**20 < audit[-1] < len(body) and audit[-1] <= 2**30, f"the partial body above 512 MiB, and within 1 GiB, is stored: {audit[-3:]}")


def test_another_socrata_unit_never_stores_a_file_above_512_mib_even_when_its_download_bound_allows_it(tmp_path: Path, large_export: bytes) -> None:
    world = export_world(tmp_path, PLACES_EXPORT, large_export)
    world.units[0]["bytes"] = 400_000_000
    world.write_inputs(read_json(world.folder / "capture_specs.json")["specs"])
    result = world.run()
    check(result["units"]["completed"] == [] and world.records() == {}, f"the PLACES unit does not complete: {result['units']}")
    check("bounded to 512 MiB" in result["units"]["failed"][0]["detail"], f"the storage bound refuses it: {result['units']['failed']}")
    check(not [key for key in world.bucket.names() if kind_of(key) == "data"], "no data object is stored")


def test_the_hhs_export_unit_gets_the_size_and_time_bounds_of_a_1_gib_file_whatever_its_recorded_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = export_world(tmp_path, HHS_EXPORT, export_body(2 * 2**20))
    world.units[0]["bytes"] = 100
    world.write_inputs(read_json(world.folder / "capture_specs.json")["specs"])
    monkeypatch.setattr(transport, "time", SlowClock(250))
    result = world.run()
    check(len(result["units"]["completed"]) == 1, f"an export grown past its recorded bytes downloads in full and in time: {result['units']}")


@pytest.mark.parametrize(
    "field,value,reason",
    [("byte_cap", 481_497_539 + 2**20, "byte_cap_exceeded"), ("disk_share", 2 * 481_497_539 + 2**30 + 2**20, "not_enough_disk_space")],
)
def test_the_hhs_export_unit_is_admitted_only_with_room_for_a_1_gib_file(tmp_path: Path, field: str, value: int, reason: str) -> None:
    world = export_world(tmp_path, HHS_EXPORT, export_body(1000))
    result = world.run(**{field: value})
    check(world.site.requests == 0 and [item["reason"] for item in result["units"]["failed"]] == [reason], f"room for 481 MB is not enough: {result['units']}")
    unit, spec = world.units[0], read_json(world.folder / "capture_specs.json")["specs"][HHS_EXPORT]
    check(lane_plan.staging_need(unit, spec) == 3 * 2**30, f"the lane plan stages the same 1 GiB bound: {lane_plan.staging_need(unit, spec)}")


def nested_archive(first: bytes, second: bytes) -> bytes:
    """A release zip with one top-level data file and two nested zips that each hold a data file called shared.csv."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as handle:
        handle.writestr("plain.csv", b"id,value\n9,9\n")
        for name, body in (("one.zip", first), ("two.zip", second)):
            inner = io.BytesIO()
            with zipfile.ZipFile(inner, "w") as nested:
                nested.writestr("shared.csv", body)
            handle.writestr(name, inner.getvalue())
    return buffer.getvalue()


NESTED_MEMBERS = [
    {"member_chain": ["plain.csv"], "role": "data", "dataset_id": "synthetic_table"},
    {"member_chain": ["one.zip", "shared.csv"], "role": "data", "dataset_id": "synthetic_table"},
    {"member_chain": ["two.zip", "shared.csv"], "role": "data", "dataset_id": "synthetic_table"},
]


def test_nested_members_with_one_file_name_and_one_content_complete_under_distinct_stored_names(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": NESTED_MEMBERS})
    url = world.units[0]["url"]
    world.bodies[url] = nested_archive(b"id,value\n1,2\n", b"id,value\n1,2\n")
    first = world.run()
    check([item["reason"] for item in first["units"]["failed"]] == [] and len(first["units"]["completed"]) == 1, str(first["units"]))
    (only,) = world.records().values()
    names = [item["stored_file_name"] for item in only["data_objects"]]
    check(len(names) == 3 and len(set(names)) == 3 and "plain.csv" in names, f"one stored name per member, the plain member keeps its name: {names}")
    check(
        all(name.endswith(".csv") for name in names) and sum(name.startswith("shared") for name in names) == 2,
        f"the two colliding members are renamed: {names}",
    )
    again = world.run(recheck=True)
    check(
        again["counters"]["unchanged"] == 1 and again["counters"]["objects_created"] == 0,
        f"a monthly run of the same archive sees no change: {again['counters']}",
    )


def test_nested_members_with_one_file_name_and_different_content_keep_their_plain_stored_name(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": NESTED_MEMBERS})
    url = world.units[0]["url"]
    world.bodies[url] = nested_archive(b"id,value\n1,2\n", b"id,value\n3,4\n")
    first = world.run()
    check(len(first["units"]["completed"]) == 1, str(first["units"]))
    (only,) = world.records().values()
    check(sorted(item["stored_file_name"] for item in only["data_objects"]) == ["plain.csv", "shared.csv", "shared.csv"], str(only["data_objects"]))


def nested_release(plain: dict[str, bytes], nested: dict[str, bytes]) -> bytes:
    """A release zip with top-level data files and two nested zips that each hold every leaf of ``nested``."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as handle:
        for name, body in plain.items():
            handle.writestr(name, body)
        for zip_name in ("one.zip", "two.zip"):
            inner = io.BytesIO()
            with zipfile.ZipFile(inner, "w") as child:
                for name, body in nested.items():
                    child.writestr(name, body)
            handle.writestr(zip_name, inner.getvalue())
    return buffer.getvalue()


def release_members(plain: list[str], nested: list[str]) -> list[dict]:
    chains = [[name] for name in plain] + [[zip_name, name] for zip_name in ("one.zip", "two.zip") for name in nested]
    return [{"member_chain": chain, "role": "data", "dataset_id": "synthetic_table"} for chain in chains]


def stored_names_of_release(tmp_path: Path, plain: dict[str, bytes], nested: dict[str, bytes]) -> list[str]:
    world = World(tmp_path, ["a.zip"], {"a.zip": release_members(list(plain), list(nested))})
    world.bodies[world.units[0]["url"]] = nested_release(plain, nested)
    first = world.run()
    check([item["reason"] for item in first["units"]["failed"]] == [] and len(first["units"]["completed"]) == 1, str(first["units"]))
    (only,) = world.records().values()
    again = world.run(recheck=True)
    check(
        again["counters"]["unchanged"] == 1 and again["counters"]["objects_created"] == 0,
        f"a monthly run of the same archive sees no change: {again['counters']}",
    )
    return [item["stored_file_name"] for item in only["data_objects"]]


def test_a_generated_member_name_never_equals_the_plain_name_of_another_member(tmp_path: Path) -> None:
    body = b"id,value\n1,2\n"
    generated = mapped_archives.stored_member_names([{**item, "sha256": hashlib.sha256(body).hexdigest()} for item in release_members([], ["shared.csv"])])
    squatters = {name: body for name in generated.values()}
    names = stored_names_of_release(tmp_path, squatters, {"shared.csv": body})
    check(len(names) == len(set(names)) == len(squatters) + 2, f"every member has its own stored name: {names}")
    check(all(name in names for name in squatters), f"each plain member keeps its own name: {names}")


def test_two_identical_members_with_a_name_that_fills_the_name_limit_get_distinct_bounded_stored_names(tmp_path: Path) -> None:
    long_name = "a." + "b" * 198
    body = b"id,value\n1,2\n"
    names = stored_names_of_release(tmp_path, {"plain.csv": b"id,value\n9,9\n"}, {long_name: body})
    check(len(names) == len(set(names)) == 3 and all(len(name) <= 200 for name in names), f"bounded and distinct: {[len(name) for name in names]}")
    check("plain.csv" in names, f"the unaffected member keeps its name: {names}")


def test_the_stored_names_of_the_members_do_not_depend_on_their_order_or_on_a_one_pass_input() -> None:
    body = hashlib.sha256(b"x").hexdigest()
    members = [{**item, "sha256": body} for item in release_members(["shared.csv"], ["shared.csv"])]
    forward = mapped_archives.stored_member_names(members)
    check(mapped_archives.stored_member_names(reversed(members)) == forward, "the order of the members does not change a name")
    check(mapped_archives.stored_member_names(iter(members)) == forward, "an iterator gives the same names as a list")


def test_a_data_change_in_a_later_run_counts_as_changed_and_a_reference_change_as_unchanged(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": MEMBERS})
    url = world.units[0]["url"]
    world.bodies[url] = archive(pdf(1), b"id,value\n1,2\n")
    first = world.run()
    check(first["counters"]["units_attempted"] == 1 and len(world.records()) == 1, str(first["counters"]))
    world.bodies[url] = archive(pdf(2), b"id,value\n1,2\n")
    before = set(world.bucket.names())
    same = world.run(recheck=True)
    check(same["counters"]["unchanged"] == 1 and same["counters"]["objects_created"] == 0, str(same["counters"]))
    second = f"{ROOT}ingestion_runs/run02/"
    check(world.bucket.names() - before == {f"{second}run.json", f"{second}state/000001.json"}, "an unchanged unit writes only the run's own records")
    world.bodies[url] = archive(pdf(2), b"id,value\n1,3\n")
    changed = world.run(recheck=True)
    check(changed["counters"]["changed"] == 1 and len(world.records()) == 2, str(changed["counters"]))


def test_the_listing_diff_fails_on_any_extra_version_or_delete_marker(three: World) -> None:
    three.run()
    client = storage(three.bucket)
    before = mode.list_versions(client, [ROOT])
    three.run()
    after = mode.list_versions(client, [ROOT])
    allowed = Counter({f"{ROOT}ingestion_runs/run02/run.json": 1})
    check(mode.diff_versions(before, after, allowed) == [], "run two differs by exactly its run record")
    check(mode.diff_versions(before, after, Counter()) != [], "an unexpected new object fails")
    plant(three.bucket, f"{ROOT}stray.json", b"{}")
    extra = mode.list_versions(client, [ROOT])
    check(any("stray.json" in problem for problem in mode.diff_versions(after, extra, Counter())), "an extra version fails")
    three.bucket.delete_markers.append({"Key": f"{ROOT}cms/marker", "VersionId": "m1"})
    marked = mode.list_versions(client, [ROOT])
    check(any("delete marker" in problem for problem in mode.diff_versions(extra, marked, Counter({f"{ROOT}stray.json": 1}))), "a delete marker fails")
    second = three.bucket.versions[-1] | {"VersionId": "second-version-of-the-stray-key"}
    three.bucket.versions.append(second)
    twice = mode.list_versions(client, [ROOT])
    check(
        any("2 new versions of" in problem and "stray.json" in problem for problem in mode.diff_versions(after, twice, Counter({f"{ROOT}stray.json": 1}))),
        "a second new version of an allowed key fails",
    )


STAND_IN_MODES = frozenset({"hud_api", "mmd_api"})


@pytest.fixture
def stand_in_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    """The API and MMD stand-ins capture through the file route and name their handler in the receipt, as the real collectors do. Storage checks the real
    collectors' route evidence for those two modes, which the stand-ins have none of, so for them storage checks the file route they captured through.
    Real-collector cases keep every storage check."""
    original = s3_store.verify_route

    def verify(receipt: dict, source: dict, lineage: dict, root: Path, evidence_only: bool) -> None:
        original(receipt, source, lineage | {"mode": "file"} if lineage.get("mode") in STAND_IN_MODES else lineage, root, evidence_only)

    monkeypatch.setattr(s3_store, "verify_route", verify)


def api_adapter(page: dict[str, bytes]) -> Any:
    """A collector stand-in: the data file is the download, and the raw API page is kept beside it with the role api_page."""

    def adapt(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, opener: Any) -> Path:
        path = mode.capture_file(unit, spec, folder, run, opener)
        receipt = read_json(path)
        lineage = json.loads(receipt["lineage"]["extraction_or_query"]) | {"mode": spec["mode"], "batch_id": spec["plan_item"]}
        receipt["lineage"]["extraction_or_query"] = json.dumps(lineage)
        target = path.parent / "raw" / "page_0001.json"
        target.write_bytes(page["body"])
        digest = hashlib.sha256(page["body"]).hexdigest()
        artifact = copy.deepcopy(receipt["artifacts"][0]) | {
            "artifact_id": "artifact_0002",
            "role": "api_page",
            "stored_file_name": "page_0001.json",
            "storage_path": "raw/page_0001.json",
            "byte_count": len(page["body"]),
            "sha256": digest,
        }
        receipt["artifacts"].append(artifact)
        path.write_bytes(encoded_json(receipt))
        return path

    return adapt


def api_world(folder: Path) -> tuple[World, dict[str, bytes]]:
    world = World(folder, ["a.csv"])
    unit = world.units[0]
    unit["mode"] = "hud_api"
    specs = read_json(folder / "capture_specs.json")["specs"]
    (spec,) = specs.values()
    spec |= {"mode": "hud_api", "plan_item": "batch_0001"}
    world.write_inputs(specs)
    return world, {"body": b'{"page": 1}'}


@pytest.mark.usefixtures("stand_in_modes")
def test_an_api_page_that_differs_while_the_data_roles_are_the_same_counts_as_unchanged(tmp_path: Path) -> None:
    world, page = api_world(tmp_path)
    adapters = {"hud_api": api_adapter(page)}
    first = world.run(adapters=adapters)
    check(first["counters"]["units_attempted"] == 1, str(first))
    (only,) = world.records().values()
    check([item["role"] for item in only["other_objects"]] == ["api_page"], "the page is named, with its role, outside the payload")
    page["body"] = b'{"page": 1, "queried": "later"}'
    second = world.run(adapters=adapters, recheck=True)
    check(second["counters"]["unchanged"] == 1 and second["counters"]["objects_created"] == 0, str(second["counters"]))
    check(len(world.records()) == 1, "no second record for the same data")


def test_a_collector_unit_without_a_plan_item_is_refused_and_never_keyed_by_its_url(tmp_path: Path) -> None:
    world, page = api_world(tmp_path)
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    for spec in specs.values():
        del spec["plan_item"]
    world.write_inputs(specs)
    result = world.run(adapters={"hud_api": api_adapter(page)})
    check(result["units"]["failed"][0]["reason"] == "spec_incomplete" and world.site.requests == 0, str(result["units"]))
    two = unit_of("b.csv") | {"mode": "hud_api"}
    one = world.units[0] | {"url": two["url"]}
    check(
        mode.unit_key_of(one, {"mode": "hud_api", "plan_item": "x"}) != mode.unit_key_of(one, {"mode": "hud_api", "plan_item": "y"}),
        "the plan item is in the key",
    )


def stale_world(tmp_path: Path) -> tuple[World, str]:
    world = World(tmp_path, ["a.csv"])
    key = mode.unit_key_of(world.units[0], read_json(tmp_path / "capture_specs.json")["specs"][world.units[0]["snapshot_id"]])
    stale = record.stale_prefix(ROOT, key) + "run00.json"
    plant(world.bucket, stale, b"{}")
    return world, stale


def test_a_unit_with_a_recent_stale_record_is_skipped_and_an_old_one_is_tried_again(tmp_path: Path) -> None:
    world, stale = stale_world(tmp_path)
    marked = next(item["LastModified"] for item in world.bucket.versions if item["Key"] == stale)
    skipped = world.run(clock=lambda: marked + datetime.timedelta(hours=19))
    check(
        skipped["counters"]["skipped_recent_stale"] == 1 and world.site.requests == 0 and skipped["counters"]["units_attempted"] == 0, str(skipped["counters"])
    )
    again = world.run(clock=lambda: marked + datetime.timedelta(hours=21))
    check(again["counters"]["units_attempted"] == 1 and len(world.records()) == 1, "after the retry interval the unit is tried again")


def test_the_run_refuses_inputs_that_do_not_match_or_hosts_that_are_missing(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    with pytest.raises(Exception, match="approved hosts file"):
        world.run(hosts=None)
    (tmp_path / "queue.json").write_bytes(json.dumps({"queue": world.units + [unit_of("z.csv")]}).encode())
    with pytest.raises(Exception, match="differs from its lock"):
        world.run()
    check(world.site.requests == 0 and world.bucket.names() == set(), "nothing was requested or written")


def test_the_run_refuses_a_root_other_than_the_one_the_storage_path_writes_under(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    with pytest.raises(Exception, match="capture root"):
        world.run(root="ingestion_test/t1/")
    check(world.site.requests == 0 and world.bucket.names() == set(), "nothing was requested or written")


def test_a_unit_over_the_byte_cap_fails_without_a_request(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    result = world.run(byte_cap=10)
    check(world.site.requests == 0 and result["units"]["failed"][0]["reason"] == "byte_cap_exceeded", str(result["units"]))


def test_the_evidence_step_fails_when_a_version_is_removed_or_a_delete_marker_appears(three: World) -> None:
    client = storage(three.bucket)
    before = mode.list_versions(client, mode.evidence_prefixes(ROOT))
    result = three.run()
    three.bucket.delete_markers.append({"Key": f"{ROOT}cms/gone", "VersionId": "m1"})
    check(any("delete marker" in problem for problem in mode.check_run(client, result, before)), "a delete marker fails the evidence step")
    three.bucket.delete_markers.clear()
    check(mode.check_run(client, result, before) == [], "without it the step passes")
    padded = before + [{"key": f"{ROOT}earlier", "version_id": "v0", "etag": "x", "kind": "version"}]
    check(any("removed or replaced" in problem for problem in mode.check_run(client, result, padded)), "a missing earlier version fails")


def test_every_problem_of_the_evidence_step_names_its_sort(three: World) -> None:
    """Each problem carries the fixed name of its sort, which the failure record of the job turns into a closed code. A unit's problem carries its reason."""
    from scripts import phase_failure

    client = storage(three.bucket)
    before = listed(three)
    result = three.run()

    def problems_of(ran: dict, earlier: list[dict] = before) -> list[mode.Problem]:
        found = mode.check_run(client, ran, earlier)
        named = [problem for problem in found if isinstance(problem, mode.Problem)]
        check(len(named) == len(found), f"every problem has a sort: {found}")
        return named

    def sorts(ran: dict, earlier: list[dict] = before) -> set[str]:
        return {problem.reason for problem in problems_of(ran, earlier)}

    check(sorts(result) == set(), "a clean run has no problem")
    three.bucket.delete_markers.append({"Key": f"{ROOT}cms/gone", "VersionId": "m1"})
    check("versions_changed" in sorts(result), "a delete marker")
    three.bucket.delete_markers.clear()
    padded = before + [{"key": f"{ROOT}earlier", "version_id": "v0", "etag": "x", "kind": "version"}]
    check("versions_changed" in sorts(result, padded), "a version that is gone")
    unlisted = copy.deepcopy(result)
    unlisted["writes"] = [*unlisted["writes"], f"{ROOT}never_written"]
    check("write_not_listed" in sorts(unlisted), "a recorded write the listing does not show")
    counted = copy.deepcopy(result)
    counted["counters"]["intents_created"] += 1
    check("counters_differ" in sorts(counted), "counters that differ from the writes")
    skipped = copy.deepcopy(result)
    skipped["units"]["skipped_complete"] = ["e" * 64]
    skipped["counters"]["skipped_complete"] = 1
    check("skip_unproven" in sorts(skipped), "a skip with no completion record")
    manual = copy.deepcopy(result)
    manual["missing_units"] = [{"unit_key": "e" * 64, "reason": "no_seed_file"}]
    check("manual_unproven" in sorts(manual), "a manual unit with no capture")
    claimed = copy.deepcopy(result)
    claimed["units"]["completed"] = [*claimed["units"]["completed"], {"unit_key": "e" * 64, "reason": None}]
    check({"intent_problem", "completion_count"} <= sorts(claimed), "a completed unit with no intent and no record")
    waiting = copy.deepcopy(result)
    waiting["units"]["paused_not_attempted"] = ["SOURCE__1"]
    waiting["units"]["keyed_not_attempted"] = ["SOURCE__2"]
    check(sorts(waiting) == {"paused_not_attempted", "keyed_not_attempted"}, "units that were not attempted are named by their list")
    failed = copy.deepcopy(result)
    failed["units"]["failed"] = [{"unit_key": "e" * 64, "snapshot_id": "SOURCE__3", "reason": "html_instead_of_data"}]
    failed["units"]["refused"] = [{"unit_key": "e" * 64, "snapshot_id": "SOURCE__4", "reason": f"{'e' * 64}: a stored record that differs"}]
    check(sorts(failed) == {"html_instead_of_data", f"{'e' * 64}: a stored record that differs"}, "a unit that did not complete carries its own reason")
    first = sorted(three.bucket.names(f"{ROOT}ingestion_units/"))[0]
    version, _, fields = three.bucket.objects[first]
    three.bucket.objects[first] = (version, b"{not json", fields)
    check("record_unverified" in sorts(result), "a stored record that does not read")
    allowed = set(phase_failure.EVIDENCE_CHECKS)
    check(all(problem.reason in allowed for problem in problems_of(result)), "every sort of the check is one that the failure record lists")


EVIDENCE_UNIT = "e" * 64


def count_up(name: str) -> Callable[[dict], None]:
    return lambda ran: ran["counters"].__setitem__(name, ran["counters"][name] + 1)


def skip_counted(ran: dict) -> None:
    ran["counters"]["skipped_complete"] = 1


def skipped_complete(ran: dict) -> None:
    ran["units"]["skipped_complete"], ran["counters"]["skipped_complete"] = [EVIDENCE_UNIT], 1


def skipped_stale(ran: dict) -> None:
    ran["units"]["skipped_recent_stale"], ran["counters"]["skipped_recent_stale"] = [EVIDENCE_UNIT], 1


def lists_missing(ran: dict) -> None:
    ran["missing_units"] = [{"unit_key": EVIDENCE_UNIT, "reason": "no_seed_file"}]


def lists_stale(ran: dict) -> None:
    ran["stale_units"] = [{"unit_key": EVIDENCE_UNIT, "reason": "stale_seed"}]


# Several problems of the evidence step share one sort, so one fixed message must describe every branch. Each branch: its sort, a fragment of the problem that
# capture mode writes for it, a change to a clean run record that makes capture mode write it, and the key phrases of that problem that the message holds
# (``tests/test_phase_failure.py`` renders the message of the sort and looks for them).
EVIDENCE_BRANCHES: list[tuple[str, str, Callable[[dict], None], tuple[str, ...]]] = [
    ("counters_differ", "recorded writes hold", count_up("objects_created"), ("counters", "writes")),
    ("counters_differ", "new intents", count_up("intents_created"), ("counters", "intents")),
    ("skip_unproven", "skip counters differ", skip_counted, ("skip counters",)),
    ("skip_unproven", "skipped as complete but has no completion record", skipped_complete, ("skipped as complete", "completion record")),
    ("skip_unproven", "skipped as recently stale but has no stale record", skipped_stale, ("recently stale", "stale record")),
    ("manual_unproven", "no seed file and no verified earlier capture", lists_missing, ("no seed file", "verified earlier capture")),
    ("manual_unproven", "is listed as stale but has no stale record", lists_stale, ("as stale", "stale record")),
]


def test_each_branch_of_a_shared_sort_is_produced_with_the_phrases_that_its_message_must_hold(three: World) -> None:
    client = storage(three.bucket)
    before = listed(three)
    result = three.run()
    for sort, fragment, mutate, phrases in EVIDENCE_BRANCHES:
        ran = copy.deepcopy(result)
        mutate(ran)
        found = mode.check_run(client, ran, before)
        problems = [problem for problem in found if isinstance(problem, mode.Problem) and problem.reason == sort and fragment in problem]
        check(len(problems) >= 1, f"the branch is produced ({sort}: {fragment}): {found}")
        for phrase in phrases:
            check(phrase in problems[0], f"the problem of {sort} holds {phrase!r}: {problems[0]}")


def unit_reasons_of(source: str) -> set[str]:
    """The fixed reasons that capture mode's source text gives a unit, found where it sets them: the first argument of a ``ContractFailure`` or an
    ``IntentRefused``, a ``super().__init__`` of a contract failure, the reason of a ``Result`` (its fourth argument), the ``reason`` of a unit's entry (a
    dictionary with a ``unit_key``), a string that ``failure_reason`` returns and the fallback of an ``or`` that names one string in a list. A module constant
    that holds the string (``RECORD_UNVERIFIED``) counts at each place that uses it, so renaming the constant is found as well."""
    import ast

    tree = ast.parse(source)
    constants = {
        target.id: item.value.value
        for item in tree.body
        if isinstance(item, ast.Assign) and isinstance(item.value, ast.Constant) and isinstance(item.value.value, str)
        for target in item.targets
        if isinstance(target, ast.Name)
    }

    def text_of(node: ast.expr | None) -> list[str]:
        if isinstance(node, ast.Name) and node.id in constants:
            return [constants[node.id]]
        return [node.value] if isinstance(node, ast.Constant) and isinstance(node.value, str) else []

    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            name = node.func.id if isinstance(node.func, ast.Name) else node.func.attr if isinstance(node.func, ast.Attribute) else ""
            super_init = name == "__init__" and isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Call)
            if (super_init or name in {"ContractFailure", "IntentRefused"}) and node.args:
                found.update(text_of(node.args[0]))
            elif name == "Result" and len(node.args) > 3:
                found.update(text_of(node.args[3]))
        elif isinstance(node, ast.Dict):
            keys = [key.value for key in node.keys if isinstance(key, ast.Constant)]
            if {"unit_key", "reason"} <= set(keys):
                found.update(
                    text
                    for key, value in zip(node.keys, node.values, strict=True)
                    if isinstance(key, ast.Constant) and key.value == "reason"
                    for text in text_of(value)
                )
        elif isinstance(node, ast.FunctionDef) and node.name == "failure_reason":
            found.update(text for item in ast.walk(node) if isinstance(item, ast.Return) for text in text_of(item.value))
        elif isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
            found.update(text for item in node.values if isinstance(item, ast.List) and len(item.elts) == 1 for text in text_of(item.elts[0]))
    return found


def test_every_fixed_reason_a_unit_can_end_with_has_its_own_evidence_code() -> None:
    """The reasons come from the module that sets them (the transport's failure codes, the error categories, the producers in capture mode's own source and the
    checks of the API payloads), so a reason added or renamed there without a code fails here and not as ``evidence_other`` in a failed run."""
    import ast
    import inspect

    from scripts import phase_failure
    from scripts.acquisition import api_fallbacks, redownload

    reasons = set(transport.KNOWN_FAILURES) | {category for _, category in redownload.ERROR_CATEGORIES}
    reasons |= {"http_429", "http_404", "http_500", "expected_hash_mismatch", "pagination_limit_before_termination"}
    reasons |= {"api_validation_KeyError", "api_validation_ValueError", "api_validation_TypeError"}
    produced = unit_reasons_of(inspect.getsource(mode))
    check(
        {"spec_incomplete", "source_held", "capture_failed", "byte_cap_exceeded", "intent_forged", "completion_conflict_unreadable", "record_unverified"}
        <= produced,
        f"the producers were found: {sorted(produced)}",
    )
    reasons |= produced
    for node in ast.walk(ast.parse(inspect.getsource(api_fallbacks.check_bls))):
        if isinstance(node, ast.Return) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            reasons.add(node.value.value)
    check(
        len(reasons) > 50 and {"html_instead_of_data", "byte_cap_exceeded", "intent_forged", "bls_missing_series"} <= reasons,
        f"the reasons were found: {len(reasons)}",
    )
    unlisted = sorted(reason for reason in reasons if reason != "other" and phase_failure.evidence_code(reason) == "evidence_other")
    check(unlisted == [], f"reasons with no evidence code: {unlisted}")
    check(phase_failure.evidence_code("other") == "evidence_other", "the one reason of no kind has the code for the rest")


@pytest.mark.parametrize(
    ("old", "which", "reason"),
    [
        ('"reason": "spec_incomplete"', 0, "spec_incomplete"),
        ('"reason": "spec_incomplete"', 1, "spec_incomplete"),
        ('return "spec_incomplete"', 0, "spec_incomplete"),
        ('RECORD_UNVERIFIED = "record_unverified"', 0, "record_unverified"),
    ],
)
def test_a_producer_that_renames_a_reason_is_caught_by_the_guard(old: str, which: int, reason: str) -> None:
    """Each place that sets a reason is renamed in turn in the source text: ``spec_incomplete`` (the two entries of a unit with no usable specification, one
    for each run path, and ``failure_reason``) and the constant of a unit whose stored record does not verify. The guard must find the new name and see that
    it has no evidence code."""
    import inspect

    from scripts import phase_failure

    source = inspect.getsource(mode)
    places = [index for index in range(len(source)) if source.startswith(old, index)]
    check(len(places) > which, f"the producer exists: {len(places)} places of {old}")
    renamed_to = f"{reason}_renamed"
    renamed = source[: places[which]] + old.replace(reason, renamed_to) + source[places[which] + len(old) :]
    reasons = unit_reasons_of(renamed)
    check(renamed_to in reasons, f"the guard finds the renamed reason: {sorted(reasons)}")
    check(phase_failure.evidence_code(renamed_to) == "evidence_other", "which has no evidence code, so the guard fails")


def test_the_evidence_step_accounts_for_intent_objects(three: World) -> None:
    client = storage(three.bucket)
    before = mode.list_versions(client, mode.evidence_prefixes(ROOT))
    result = three.run()
    check(result["counters"]["intents_created"] == 3 and mode.check_run(client, result, before) == [], "three intents, all named by the counters, pass")
    stray = intent.intent_key(ROOT, "d" * 64, 1)
    plant(three.bucket, stray, intent.encode(intent.build(unit_key="d" * 64, generation=1, snapshot_id=SOURCE + "__20260101T000000Z__" + "d" * 32, run_id="x")))
    check(any("new intents" in problem for problem in mode.check_run(client, result, before)), "an intent the counters do not name fails")
    unplant(three.bucket, stray)
    check(mode.check_run(client, result, before) == [], "without it the step passes")
    zero = intent.intent_key(ROOT, "d" * 64, 0)
    low = {
        "kind": intent.KIND,
        "schema_version": 1,
        "unit_key": "d" * 64,
        "generation": 0,
        "snapshot_id": SOURCE + "__20260101T000000Z__" + "d" * 32,
        "run_id": "x",
    }
    plant(three.bucket, zero, encoded_json(low))
    check(any(zero in problem for problem in mode.check_run(client, result, before)), "an intent of generation zero fails")
    unplant(three.bucket, zero)
    first = sorted(three.bucket.names(INTENTS))[0]
    version, _, fields = three.bucket.objects[first]
    three.bucket.objects[first] = (version, b"{not json", fields)
    check(any(first in problem for problem in mode.check_run(client, result, before)), "a malformed new intent fails")
    unplant(three.bucket, first)
    check(any("has no intent" in problem for problem in mode.check_run(client, result, before)), "a completed unit without its intent fails")


ADAPTER_MODULES = {
    "bls_api_v2": collect_bls_api,
    "census_acs_api": collect_census_acs_api,
    "census_acs_detailed": collect_census_acs_detailed,
    "census_acs_tables": collect_census_acs_tables,
    "hud_api": collect_hud_api,
    "mmd_api": collect_mmd_api,
    "cms_owners_org": store_cms_owners,
    "hcai_util_workbook": store_hcai_util,
    "onc_mu_hospital": store_onc_mu,
}


SWITCH_AT = {"onc_mu_hospital": 3, "mmd_api": 3}


@pytest.mark.parametrize("handler", sorted(ADAPTER_MODULES))
def test_each_collector_adapter_asks_its_collector_for_a_local_capture_and_never_stores_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, handler: str
) -> None:
    from scripts.acquisition import task_role

    calls: list[tuple] = []

    def execute(*arguments: Any, **options: Any) -> dict:
        calls.append((arguments, options))
        return {"receipt_path": str(tmp_path / "receipt.json")}

    monkeypatch.setattr(ADAPTER_MODULES[handler], "execute", execute)
    monkeypatch.setattr(mode, "planned_item", lambda run, name, spec: ({"id": "p", "limits": {"max_seconds": 60, "max_bytes": 1000}}, {"id": "i"}))
    chosen = storage(Bucket())
    run = mode.CaptureRun(
        tmp_path / "q.json",
        tmp_path / "s.json",
        ROOT,
        "run01",
        chosen,
        tmp_path / "scratch",
        CODE,
        BUNDLE,
        task_keys=lambda name: task_role.TaskKeys(name, {"AWS_REGION": "us-west-2"}),
    )
    unit = {"mode": handler}
    spec = {"mode": handler, "plan_item": "i", "mmd": {"measure_id": "M", "year": 2020}}
    path = mode.ADAPTERS[handler](unit, spec, tmp_path / "unit", run, "the-opener")
    check(path == tmp_path / "receipt.json", "the collector's local receipt is returned")
    arguments, options = calls[0]
    at = SWITCH_AT.get(handler, 4)
    check(arguments[at - 1] is True and arguments[at] is False, f"the network is on and storing is off: {arguments}")
    if handler in {"bls_api_v2", "census_acs_api", "census_acs_detailed", "census_acs_tables", "hud_api"}:
        check(arguments[5].storage is chosen, "a keyed collector reads its key through the run's storage")
    if handler in {"cms_owners_org", "hcai_util_workbook", "onc_mu_hospital"}:
        check("the-opener" in arguments, "the counting transport is the one passed on")


def test_a_keyed_unit_is_not_attempted_when_the_keys_switch_is_off(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    world.units[0]["mode"] = "bls_api_v2"
    for spec in specs.values():
        spec |= {"mode": "bls_api_v2", "plan_item": "b1"}
    world.write_inputs(specs)
    result = world.run()
    check(result["units"]["keyed_not_attempted"] == [world.units[0]["snapshot_id"]] and world.site.requests == 0, str(result["units"]))


def test_a_plan_item_names_exactly_one_planned_item(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition import redownload

    plans = [{"id": "plan", "batches": [{"id": "b1"}, {"id": "b2"}]}]
    monkeypatch.setattr(redownload, "load_plans_of", lambda handler: plans)
    run = mode.CaptureRun(Path("q"), Path("s"), ROOT, "run01", None, Path("scratch"), CODE, BUNDLE)
    check(mode.planned_item(run, "hud_api", {"plan_item": "b2"}) == (plans[0], {"id": "b2"}), "the named batch of its plan")
    for spec in ({"plan_item": "none"}, {}):
        with pytest.raises(mode.SpecError):
            mode.planned_item(run, "hud_api", spec)


def test_a_real_collector_capture_runs_through_capture_mode_and_a_second_run_sends_nothing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The ONC collector, its locked plan and its contract run for real; only the publisher and the bucket are stand-ins."""
    data = onc_body()
    plan, plan_path = onc_locked(tmp_path, data)
    versions = tmp_path / "onc_versions.json"
    s3_store.write_once(versions, encoded_json({"versions": [{"code_sha256": onc_contract.collector_code_hashes()}]}))
    monkeypatch.setattr(onc_contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(onc_contract, "VERSIONS_PATH", versions)
    (tmp_path / "world").mkdir()
    world = World(tmp_path / "world", ["x.csv"])
    unit = world.units[0] | {"url": plan["url"], "source_id": onc_contract.SOURCE_ID, "mode": "onc_mu_hospital", "bytes": len(data)}
    world.units[0] = unit
    world.bodies.clear()
    world.bodies[plan["url"]] = data
    world.write_inputs({unit["snapshot_id"]: {"mode": "onc_mu_hospital", "plan_item": plan["id"], "stored_data_files": []}})
    first = world.run()
    check(first["counters"]["units_attempted"] == 1 and len(first["units"]["completed"]) == 1, f"{first['units']} {first['counters']}")
    (only,) = world.records().values()
    check(only["mode"] == "onc_mu_hospital" and len(only["data_objects"]) >= 1, "the record names the collector's data")
    check(mode.verify_records(storage(world.bucket), ROOT) == [], "the record verifies by version")
    again = world.run()
    check(again["counters"]["skipped_complete"] == 1 and again["counters"]["http_requests"] == 0, str(again["counters"]))


def test_a_release_that_the_csv_parser_refuses_ends_as_one_failed_unit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, url = owners_world(tmp_path, monkeypatch)
    world.bodies[url] += b'"a quote that never ends'
    failed = world.run()["units"]["failed"]
    check([item["detail"] for item in failed] == ["CMS owners release is not a readable CSV"], f"the refusal of the contract: {failed}")


def test_an_mmd_unit_is_keyed_by_its_measure_and_year_and_needs_no_plan_item() -> None:
    unit = unit_of("m.csv") | {"mode": "mmd_api"}
    first = {"mode": "mmd_api", "mmd": {"measure_id": "C258.07", "year": 2012}}
    second = {"mode": "mmd_api", "mmd": {"measure_id": "C258.07", "year": 2013}}
    check(mode.unit_key_of(unit, first) != mode.unit_key_of(unit, second), "the year is part of the identity")
    for spec in ({"mode": "mmd_api"}, {"mode": "mmd_api", "mmd": {"measure_id": "C258.07"}}):
        with pytest.raises(mode.SpecError):
            mode.unit_key_of(unit, spec)
    flagged = unit_of("n.csv") | {"flags": ["browser_export_moved_to_api:parity_verified"]}
    check(
        mode.unit_key_of(flagged, {"mode": "file", "mmd": first["mmd"]}) != mode.unit_key_of(flagged, {"mode": "file", "mmd": second["mmd"]}),
        "a flagged file unit is an MMD unit",
    )


UNKNOWN = ["length_unknown"]
PAGE = b"<!-- maintenance --><html><body>Unavailable</body></html>"


@pytest.mark.parametrize("name", ["a.csv", "a.txt"])
@pytest.mark.parametrize(
    ("body", "media"),
    [
        (PAGE, "text/csv"),
        (b"\xef\xbb\xbf \r\n\t<script>location.reload()</script>", "text/plain"),
        ("\ufeff\n<div>Unavailable</div>".encode("utf-16-le"), "text/plain"),
        (b"\x0c\x0b<meta charset='utf-8'>", "application/octet-stream"),
        (b"\xef\xbb\xbf<?xml version='1.0'?><Error><Code>SlowDown</Code></Error>", "application/xml"),
        ("\ufeff<?xml version='1.0'?><Error/>".encode("utf-16-be"), "text/plain"),
        (b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>", "application/xml"),
        (b'<html\n lang="en"><body>Unavailable</body></html>', "text/csv"),
        (b'<form method="post" action="/login">Sign in</form>', "text/plain"),
        ("<Error><Code>SlowDown</Code></Error>".encode("utf-16-le"), "text/csv"),
        (b"<!-- edge 7 -->\n<h2>Service unavailable</h2>", "text/csv"),
        (b"<!DOCTYPE\n  Error SYSTEM 'e.dtd'>\n<Error/>", "text/csv"),
        (b"The service is unavailable.", "text/html"),
        (b"The service is unavailable.", "Text/HTML; charset=UTF-8"),
    ],
    ids=[
        "comment",
        "marked_script",
        "wide_div",
        "feed_meta",
        "xml_error",
        "wide_xml",
        "bare_xml_error",
        "html_on_two_lines",
        "form",
        "wide_without_mark",
        "h2_after_comment",
        "xml_doctype",
        "html_media",
        "html_media_with_charset",
    ],
)
def test_a_page_in_place_of_a_csv_or_txt_data_unit_is_refused_and_completes_nothing(tmp_path: Path, name: str, body: bytes, media: str) -> None:
    world = World(tmp_path, [name])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    next(iter(specs.values()))["expected_format"] = name.rsplit(".", 1)[-1]
    world.write_inputs(specs)
    url = world.units[0]["url"]
    world.site.override[url] = Response(body, url, headers={"Content-Type": media})
    failed = world.run()["units"]["failed"]
    check([item["reason"] for item in failed] == ["html_instead_of_data"], f"the page is refused as a page: {failed}")
    check(world.records() == {}, "the page has no completion record")
    check(world.site.asked == [url], f"a page is not asked for again: {world.site.asked}")


def test_a_reference_text_that_starts_with_markup_is_still_captured(tmp_path: Path) -> None:
    world = World(tmp_path, ["notes.txt"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    spec = next(iter(specs.values()))
    spec["expected_format"], spec["receipt_template"]["role"] = "txt", "methodology"
    world.write_inputs(specs)
    url = world.units[0]["url"]
    world.site.override[url] = Response(b"<notes> of the publisher\n", url, headers={"Content-Type": "text/html"})
    units = world.run()["units"]
    check(len(units["completed"]) == 1, f"the check of the data units leaves a reference document alone: {units}")


def test_a_unit_whose_file_differs_from_its_recorded_digest_completes_and_is_named_in_the_run_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["replaced.csv", "same.csv", "unrecorded.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    replaced, same, _ = specs.values()
    replaced["receipt_template"]["expected_sha256"] = "0" * 64
    same["receipt_template"]["expected_sha256"] = hashlib.sha256(world.bodies[world.units[1]["url"]]).hexdigest()
    world.write_inputs(specs)
    lines: list[dict] = []
    first = world.run(log=lines.append)
    notes = {item["snapshot_id"]: item.get("notes") for item in first["units"]["completed"]}
    expected = {unit["snapshot_id"]: found for unit, found in zip(world.units, (["digest_differs"], None, None), strict=True)}
    check(notes == expected, f"only the replaced file is named: {notes}")
    logged = {line["snapshot_id"]: line.get("notes") for line in lines}
    check(logged == expected, f"the job log names it too: {logged}")
    again = world.run(recheck=True)["units"]["unchanged"]
    check({item["snapshot_id"]: item.get("notes") for item in again} == expected, f"a monthly run names it again: {again}")


def member_archive(files: dict[tuple[str, ...], bytes]) -> bytes:
    """A zip with one member for each chain of names. A chain of two names is a member of a nested zip."""
    buffer, nested = io.BytesIO(), {chain[0]: body for chain, body in files.items() if len(chain) == 1}
    for outer, inner in [chain for chain in files if len(chain) == 2]:
        nested[outer] = member_archive({(inner,): files[(outer, inner)]})
    with zipfile.ZipFile(buffer, "w") as handle:
        for name, body in nested.items():
            handle.writestr(name, body)
    return buffer.getvalue()


def members_world(folder: Path, files: dict[tuple[str, ...], tuple[str, bytes]]) -> World:
    """A world with one archive unit, whose reviewed members have the given roles and bodies."""
    members = [{"member_chain": list(chain), "role": role, "dataset_id": "synthetic_table"} for chain, (role, _) in files.items()]
    world = World(folder, ["a.zip"], {"a.zip": members})
    world.bodies[world.units[0]["url"]] = member_archive({chain: body for chain, (_, body) in files.items()})
    return world


@pytest.mark.parametrize("page", [PAGE, b"<Error><Code>AccessDenied</Code></Error>"], ids=["html", "xml_error"])
@pytest.mark.parametrize("chain", [("release/data.csv",), ("release/DATA.TXT",), ("one.zip", "shared.csv")], ids=["csv", "upper_txt", "nested_csv"])
def test_an_archive_whose_csv_or_txt_data_member_is_a_page_is_refused_and_names_the_member(tmp_path: Path, chain: tuple[str, ...], page: bytes) -> None:
    world = members_world(tmp_path, {("plain.csv",): ("data", csv_body(1)), chain: ("data", b"\xef\xbb\xbf\r\n" + page)})
    failed = world.run()["units"]["failed"]
    check([item["reason"] for item in failed] == ["html_instead_of_data"], f"the member is refused as a page: {failed}")
    check("/".join(chain) in failed[0]["detail"] and "plain.csv" not in failed[0]["detail"], f"the detail names the one member: {failed}")
    check(world.records() == {} and world.intents() == {} and not world.bucket.names(DATASETS), "nothing of the archive is stored")


def test_an_archive_keeps_its_reference_members_and_other_data_members_that_start_with_markup(tmp_path: Path) -> None:
    files: dict[tuple[str, ...], tuple[str, bytes]] = {
        ("plain.csv",): ("data", csv_body(1)),
        ("notes.txt",): ("reference", b"<notes> of the publisher\n"),
        ("table.xml",): ("data", b"<table><row>1</row></table>\n"),
    }
    units = members_world(tmp_path, files).run()["units"]
    check(len(units["completed"]) == 1, f"the check looks at csv and txt data members only: {units}")


def headers_without_length(world: World, url: str, **headers: str) -> None:
    """Serve the file of URL without a length. ``http.client`` marks a reply whose chunks it took off the body, as it does for the one coding ``chunked``."""
    reply: Any = Response(world.bodies[url], url, headers=headers)
    reply.chunked = headers.get("Transfer-Encoding", "").lower() == "chunked"
    del reply.headers["Content-Length"]
    world.site.override[url] = reply


def test_a_reply_that_states_no_length_completes_and_is_named_in_the_run_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["open.csv", "chunked.csv", "stated.csv", "listed.csv", "other.csv"])
    for index, coding in (
        (0, {}),
        (1, {"Transfer-Encoding": "chunked"}),
        (3, {"Transfer-Encoding": "gzip, Chunked"}),
        (4, {"Transfer-Encoding": "notchunked"}),
    ):
        headers_without_length(world, world.units[index]["url"], **coding)
    lines: list[dict] = []
    units = world.run(log=lines.append)["units"]
    notes = {item["snapshot_id"]: item.get("notes") for item in units["completed"]}
    expected = {unit["snapshot_id"]: found for unit, found in zip(world.units[:3], (UNKNOWN, None, None), strict=True)}
    check(notes == expected, f"only the reply with neither a length nor chunks is named: {notes}; failed: {units['failed']}")
    refused = {item["snapshot_id"] for item in units["failed"]}
    check(refused == {unit["snapshot_id"] for unit in world.units[3:]}, f"a reply whose body keeps a transfer coding is refused: {units['failed']}")
    logged = {line["snapshot_id"]: line.get("notes") for line in lines}
    check(logged == {**dict.fromkeys(refused), **expected}, f"the job log names it too: {lines}")


def test_a_reply_without_a_length_does_not_name_the_next_unit_that_uses_a_connection_of_its_own(tmp_path: Path) -> None:
    world = World(tmp_path, ["open.csv", "own.csv"])
    headers_without_length(world, world.units[0]["url"])

    def adapter(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, counted: Any) -> Path:
        """The second unit is fetched outside the run's opener, as a collector with its own connection does."""
        return mode.capture_file(unit, spec, folder, run, counted if unit["url"] == world.units[0]["url"] else opener(world.site))

    units = world.run(adapters={"file": adapter})["units"]["completed"]
    check([item.get("notes") for item in units] == [["length_unknown"], None], f"each unit has the notes of its own replies: {units}")


@pytest.mark.parametrize(
    ("open_replies", "expected"),
    [(("extra",), UNKNOWN), (("last",), UNKNOWN), (("extra", "last"), UNKNOWN), ((), None)],
    ids=["first", "last", "both", "neither"],
)
def test_a_kept_file_that_stated_no_length_names_its_unit_whatever_its_other_replies_state(
    tmp_path: Path, open_replies: tuple[str, ...], expected: list[str] | None
) -> None:
    world = World(tmp_path, ["a.csv"])
    urls = {"last": world.units[0]["url"], "extra": world.units[0]["url"].replace("a.csv", "extra.csv")}
    world.bodies[urls["extra"]] = csv_body(9)
    for name in open_replies:
        headers_without_length(world, urls[name])

    def adapter(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, counted: Any) -> Path:
        """A collector that keeps two files for its unit."""
        found = transport.download(urls["extra"], folder / "extra", "extra.csv", "csv", "data", transport.Limits(attempts=1), opener=counted)
        check(found.complete, f"the first file is kept: {found.failure}")
        return mode.capture_file(unit, spec, folder, run, counted)

    (unit,) = world.run(adapters={"file": adapter})["units"]["completed"]
    check(unit.get("notes") == expected, f"the note belongs to the unit: {unit}")


class CutBody(io.BytesIO):
    """The body of a reply whose connection is reset at the first read."""

    def read(self, size: int | None = -1) -> bytes:
        raise ConnectionResetError


class FirstWithoutLength(Publisher):
    """The publisher stand-in whose first reply has the given status and body and states no length. Every later reply states one."""

    def __init__(self, web: Web, status: int, body: io.BytesIO, location: str | None) -> None:
        super().__init__(web)
        self.status, self.body, self.location, self.sent = status, body, location, 0

    def https_open(self, request: Any) -> Any:
        self.sent += 1
        if self.sent > 1:
            return super().https_open(request)
        headers = Message()
        if self.location is not None:
            headers["Location"] = self.location
        return Answer(self.body, headers, request.full_url, self.status)


@pytest.mark.parametrize(
    ("status", "body", "moved"),
    [(302, io.BytesIO(), True), (503, io.BytesIO(b"busy"), False), (200, CutBody(b"id"), False)],
    ids=["redirect", "refused", "cut"],
)
def test_a_reply_that_the_unit_does_not_keep_never_names_it_for_a_missing_length(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, body: io.BytesIO, moved: bool
) -> None:
    monkeypatch.setattr(transport.time, "sleep", lambda seconds: None)
    world = World(tmp_path, ["a.csv"])
    location = world.units[0]["url"].replace("a.csv", "moved.csv") if moved else None
    if location is not None:
        world.bodies[location] = csv_body(1)
    publisher = FirstWithoutLength(world.site, status, body, location)
    units = world.run(opener=transport.ReviewedTransport(urllib.request.ProxyHandler({}), publisher))["units"]
    check(publisher.sent == 2 and len(units["completed"]) == 1, f"the second reply is the file: {publisher.sent} {units}")
    check("notes" not in units["completed"][0], f"the file that was kept stated its length: {units}")


def test_a_reply_without_headers_counts_as_one_that_states_no_length() -> None:
    observer = mode.Observer(byte_cap=10**6)
    reply = SimpleNamespace(status=200)
    observer.note(reply)
    observer.read(lambda _response, size: b"id"[:size], reply, 100)
    check(observer.length_unknown, "a missing header set states no length")


class WithoutHeaders(Publisher):
    """The publisher stand-in whose replies have STATUS and no header set."""

    def __init__(self, web: Web, status: int) -> None:
        super().__init__(web)
        self.status = status

    def https_open(self, request: Any) -> Any:
        answer = super().https_open(request)
        answer.headers, answer.code = None, self.status
        return answer


@pytest.mark.parametrize("split", [False, True], ids=["whole_source", "split_source"])
@pytest.mark.parametrize(("status", "reason"), [(200, None), (302, "http_302"), (404, "http_404"), (429, "http_429")])
def test_a_publisher_reply_without_headers_gives_the_outcome_of_its_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, status: int, reason: str | None, split: bool
) -> None:
    monkeypatch.setattr(transport.time, "sleep", lambda _seconds: None)
    world = World(tmp_path, ["a.csv"])
    holds = {"holds": lane_shared.Holds(tmp_path / "holds", "lane_1")} if split else {}
    units = world.run(opener=transport.ReviewedTransport(urllib.request.ProxyHandler({}), WithoutHeaders(world.site, status)), **holds)["units"]
    check([item["reason"] for item in units["failed"]] == ([] if reason is None else [reason]), f"the status decides: {units}")
    check([item.get("notes") for item in units["completed"]] == ([UNKNOWN] if reason is None else []), f"a kept file is named for its missing length: {units}")


class ShortFirst(Site):
    """The publisher stand-in whose first reply for each URL states the whole length and closes after half of the body."""

    def open(self, request: Any, timeout: float) -> Any:
        reply = super().open(request, timeout)
        if self.asked.count(request.full_url) > 1:
            return reply
        body = self.bodies[request.full_url]
        return Response(body[: len(body) // 2], request.full_url, headers={"Content-Length": str(len(body))})


def test_a_connection_that_closes_early_once_completes_on_the_second_attempt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    waits: list[float] = []
    monkeypatch.setattr(transport.time, "sleep", waits.append)
    world = World(tmp_path, ["a.csv"])
    world.site = ShortFirst(world.bodies)
    units = world.run()["units"]
    check(len(units["completed"]) == 1 and not units["paused_sources"], f"the unit completes and its source is not paused: {units}")
    check(world.site.requests == 2 and waits == [1], f"one more request after the short wait: {world.site.requests} {waits}")
    stored = [body for key, (_, body, _) in world.bucket.objects.items() if "/datasets/" in key and key.endswith("/a.csv")]
    check(stored == [csv_body(1)], f"the stored object is the whole file: {stored}")


def test_a_stale_expected_digest_in_a_receipt_template_is_ignored_and_a_reference_only_unit_still_gets_a_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "doc.pdf"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    first, second = specs.values()
    first["receipt_template"]["expected_sha256"] = "0" * 64
    second["receipt_template"]["role"] = "methodology"
    second["expected_format"] = "pdf"
    world.write_inputs(specs)
    world.bodies[world.units[1]["url"]] = b"%PDF-1.7\nexample documentation\n%%EOF"
    result = world.run()
    check(len(result["units"]["completed"]) == 2, f"{result['units']}")
    by_name = {item["data_objects"][0]["stored_file_name"] if item["data_objects"] else "": item for item in world.records().values()}
    check(set(by_name) == {"a.csv", ""}, f"the reference-only unit names no data object: {sorted(by_name)}")
    check([item["role"] for item in by_name[""]["other_objects"]] == ["methodology"], "its document is named with its role")


def test_a_real_grouped_plan_item_resolves_and_its_collector_runs_through_capture_mode(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The CMS owners collector reads a plan with a list of releases, so the plan item names one release inside its plan."""
    plan, plan_path, bodies = owners_plan(tmp_path)
    versions = tmp_path / "owners_versions.json"
    s3_store.write_once(versions, encoded_json({"versions": [{"code_sha256": owners_contract.collector_code_hashes()}]}))
    monkeypatch.setattr(owners_contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(owners_contract, "VERSIONS_PATH", versions)
    release = plan["releases"][0]
    (tmp_path / "world").mkdir()
    world = World(tmp_path / "world", ["x.csv"])
    unit = world.units[0] | {"url": release["url"], "source_id": "CMS_OWNERS", "mode": "cms_owners_org", "bytes": len(bodies[release["url"]])}
    world.units[0] = unit
    world.bodies.clear()
    world.bodies.update(bodies)
    world.write_inputs({unit["snapshot_id"]: {"mode": "cms_owners_org", "plan_item": release["id"], "stored_data_files": []}})
    result = world.run()
    check(len(result["units"]["completed"]) == 1, f"{result['units']} {result['counters']}")
    check(mode.verify_records(storage(world.bucket), ROOT) == [], "the record verifies by version")


def deny_puts(world: World, monkeypatch: pytest.MonkeyPatch, prefix: str, nth: int = 1) -> None:
    """Refuse the nth put whose key starts with the prefix and let every other put through."""
    original, seen = world.bucket.put_object, []

    def put(**arguments: Any) -> dict:
        if arguments["Key"].startswith(prefix):
            seen.append(arguments["Key"])
            if len(seen) == nth:
                raise world.bucket.missing("PutObject", "AccessDenied")
        return original(**arguments)

    monkeypatch.setattr(world.bucket, "put_object", put)


def listed(world: World) -> list[dict]:
    return mode.list_versions(storage(world.bucket), mode.evidence_prefixes(ROOT))


def fail_listing_of_unit(world: World, monkeypatch: pytest.MonkeyPatch, index: int, nth: int) -> None:
    """Raise a genuine SDK error on the nth listing of one unit's records folder and let every other listing through."""
    prefix, original, seen = record.unit_prefix(ROOT, world.unit_key(index)), world.bucket.list_objects_v2, []

    def listing(**arguments: Any) -> dict:
        if arguments["Prefix"] == prefix:
            seen.append(prefix)
            if len(seen) == nth:
                raise world.bucket.missing("ListObjectsV2", "AccessDenied")
        return original(**arguments)

    monkeypatch.setattr(world.bucket, "list_objects_v2", listing)


def assert_source_paused_after(world: World, result: dict, before: list[dict], failed_index: int, reason: str = "storage_contract") -> None:
    """The unit before the fault completed, the faulting unit failed by name, the next unit sent nothing and was reported paused, and the run is on record."""
    first, second, third = (unit["url"] for unit in world.units)
    check(world.site.asked == [first, second], f"the unit after the fault sends no request: {world.site.asked}")
    units = result["units"]
    check(len(units["completed"]) + len(units["changed"]) == 1, f"only the unit before the fault finished: {units}")
    check(
        [(item["snapshot_id"], item["reason"]) for item in units["failed"] + units["refused"]] == [(world.units[failed_index]["snapshot_id"], reason)],
        str(units),
    )
    check(units["paused_sources"] == [SOURCE] and units["paused_not_attempted"] == [world.units[2]["snapshot_id"]], f"the source is paused: {units}")
    check(f"{ROOT}ingestion_runs/{result['run_id']}/run.json" in world.bucket.names(), "the run record was saved")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(
        len(problems) == 2 and sum("was not attempted" in item for item in problems) == 1, f"the evidence step names the failed and the paused unit: {problems}"
    )
    check(third not in world.site.asked, "the third unit was never requested")


@pytest.mark.parametrize(("recheck", "nth"), [(False, 2), (True, 1), (True, 2)], ids=["generation", "monthly_recheck", "monthly_generation"])
def test_a_records_listing_error_after_an_earlier_success_pauses_the_source_so_no_later_unit_sends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recheck: bool, nth: int
) -> None:
    world = World(tmp_path, ["a.csv", "b.csv", "c.csv"])
    fail_listing_of_unit(world, monkeypatch, 1, nth)
    before = listed(world)
    result = world.run(recheck=recheck)
    assert_source_paused_after(world, result, before, 1)


def test_an_unreadable_record_of_a_monthly_recheck_after_an_earlier_success_pauses_the_source(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv", "c.csv"])
    world.run()
    world.site.asked.clear()
    world.bucket.unreadable_prefix = record.unit_prefix(ROOT, world.unit_key(1))
    before = listed(world)
    result = world.run(recheck=True)
    first, second = world.units[0]["url"], world.units[1]["url"]
    check(world.site.asked == [first, second], f"the unit after the unreadable record sends no request: {world.site.asked}")
    units = result["units"]
    check(units["paused_sources"] == [SOURCE] and units["paused_not_attempted"] == [world.units[2]["snapshot_id"]], f"the source is paused: {units}")
    check(len(units["refused"]) == 1 and units["refused"][0]["snapshot_id"] == world.units[1]["snapshot_id"], f"the unit is refused by name: {units}")
    check(any("was not attempted" in item for item in mode.check_run(storage(world.bucket), result, before)), "the evidence step names the paused unit")


def test_a_refused_upload_after_an_earlier_success_pauses_the_source(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "calibration").mkdir()
    calibration = World(tmp_path / "calibration", ["a.csv"])
    calibration.run()
    per_unit = len(calibration.bucket.names(DATASETS))
    world = World(tmp_path, ["a.csv", "b.csv", "c.csv"])
    deny_puts(world, monkeypatch, DATASETS, per_unit + 1)
    before = listed(world)
    result = world.run()
    assert_source_paused_after(world, result, before, 1)


def sibling(world: World, name: str, names: list[str]) -> World:
    """A second world with its own folder and publisher that shares the first one's bucket."""
    folder = world.folder / name
    folder.mkdir()
    other = World(folder, names)
    other.bucket = world.bucket
    return other


def forged_record_world(world: World, change: Callable[[dict], dict]) -> World:
    """A world whose queue holds only b.csv and whose store holds a.csv's valid record relabelled as b.csv's, at b.csv's record path."""
    (_, body), *_ = world.records().items()
    unit = unit_of("b.csv")
    spec = spec_of("b.csv")
    world.units = [unit]
    world.bodies[unit["url"]] = csv_body(99)
    world.write_inputs({unit["snapshot_id"]: spec})
    forged = change(copy.deepcopy(body) | {"unit_key": mode.unit_key_of(unit, spec)})
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    return world


RELABELS: dict[str, Callable[[dict], dict]] = {
    "request_of_another_unit": lambda body: body,
    "another_source": lambda body: body | {"source_id": "CMS_OTHER"},
    "another_mode": lambda body: body | {"mode": "onc_mu_hospital"},
    "another_collection": lambda body: body | {"collection": "cms/other_collection"},
}


@pytest.mark.parametrize("relabel", sorted(RELABELS))
def test_a_record_relabelled_for_another_unit_is_refused_and_not_skipped(tmp_path: Path, relabel: str) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    forged_record_world(world, RELABELS[relabel])
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0, f"a relabelled record is not a skip: {result['counters']}")
    check(world.site.requests == asked, "a refused unit gets no request")
    check(len(result["units"]["refused"]) == 1 and result["units"]["refused"][0]["reason"], f"the unit is refused with its reason: {result['units']}")


def test_a_record_whose_data_object_comes_from_another_unit_is_refused(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv"])
    world.run()
    first, second = world.records().values()
    forged = record.build(
        key=first["unit_key"],
        source_id=first["source_id"],
        collection=first["collection"],
        mode=first["mode"],
        run_id="forger",
        code_sha256=CODE,
        bundle_sha256=BUNDLE,
        retrieved_at_utc=first["retrieved_at_utc"],
        receipt=first["receipt"],
        manifests=first["manifests"],
        data_objects=second["data_objects"],
    )
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    result = world.run()
    check(result["counters"]["skipped_complete"] == 1, f"only the untouched unit is a skip: {result['counters']}")
    check([item["unit_key"] for item in result["units"]["refused"]] == [first["unit_key"]], f"the forged unit is refused: {result['units']['refused']}")


def test_the_evidence_step_fails_a_unit_whose_completion_record_was_never_stored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(tmp_path, ["a.csv"])
    before = listed(world)
    deny_puts(world, monkeypatch, f"{ROOT}ingestion_units/")
    result = world.run()
    check(len(result["units"]["failed"]) == 1 and world.records() == {}, f"the unit failed and has no record: {result['units']}")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any(world.unit_key() in problem and "did not complete" in problem for problem in problems), f"the failed unit fails the evidence step: {problems}")


def held_world(tmp_path: Path) -> tuple[World, dict]:
    world = World(tmp_path, ["a.csv", "b.csv"])
    world.bodies[world.units[0]["url"]] = b"<html><body>Please sign in</body></html>"
    return world, world.run()


def refused_world(tmp_path: Path) -> tuple[World, dict]:
    world = World(tmp_path, ["a.csv"])
    world.run()
    key, body = next(iter(world.records().items()))
    body["data_objects"][0]["sha256"] = "f" * 64
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, encoded_json(body), fields)
    return world, world.run()


def keyed_world(tmp_path: Path) -> tuple[World, dict]:
    world = World(tmp_path, ["a.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    world.units[0]["mode"] = "bls_api_v2"
    for spec in specs.values():
        spec |= {"mode": "bls_api_v2", "plan_item": "b1"}
    world.write_inputs(specs)
    return world, world.run()


def unspecified_world(tmp_path: Path) -> tuple[World, dict]:
    world = World(tmp_path, ["a.csv"])
    world.write_inputs({})
    return world, world.run()


INCOMPLETE = {
    "failed_and_held": (held_world, "did not complete"),
    "refused": (refused_world, "did not complete"),
    "keys_off": (keyed_world, "was not attempted"),
    "spec_incomplete": (unspecified_world, "did not complete"),
}


@pytest.mark.parametrize("outcome", sorted(INCOMPLETE))
def test_the_evidence_step_fails_every_incomplete_unit_outcome(tmp_path: Path, outcome: str) -> None:
    build, expected = INCOMPLETE[outcome]
    world, result = build(tmp_path)
    problems = mode.check_run(storage(world.bucket), result, [])
    check(any(expected in problem for problem in problems), f"an incomplete outcome fails the bootstrap check with '{expected}': {problems}")


def test_the_evidence_step_names_a_held_unit(tmp_path: Path) -> None:
    world, result = held_world(tmp_path)
    problems = mode.check_run(storage(world.bucket), result, [])
    check(any("was not attempted" in problem and world.units[1]["snapshot_id"] in problem for problem in problems), f"the held unit is named: {problems}")


def test_the_evidence_step_rejects_an_object_this_run_did_not_record_writing(three: World) -> None:
    before = listed(three)
    result = three.run()
    plant(three.bucket, f"{DATASETS}stray/object.csv", b"id,value\n")
    problems = mode.check_run(storage(three.bucket), result, before)
    check(any("stray/object.csv" in problem and "unexpected" in problem for problem in problems), f"an object the run never recorded writing fails: {problems}")


def test_the_run_record_lists_the_units_it_skipped_and_the_evidence_step_reconciles_them(three: World) -> None:
    three.run()
    before = listed(three)
    result = three.run()
    keys = sorted(three.unit_key(index) for index in range(3))
    check(result["units"]["skipped_complete"] == keys, f"the run record names the units it skipped: {result['units']}")
    check(mode.check_run(storage(three.bucket), result, before) == [], "run two reconciles")
    missing = copy.deepcopy(result)
    missing["units"]["skipped_complete"].append("e" * 64)
    check(
        any("e" * 64 in problem for problem in mode.check_run(storage(three.bucket), missing, before)),
        "a unit the run claims it skipped, with no record, fails",
    )
    stale = copy.deepcopy(result)
    stale["units"]["skipped_recent_stale"] = ["e" * 64]
    check(
        any("e" * 64 in problem and "stale" in problem for problem in mode.check_run(storage(three.bucket), stale, before)),
        "a stale skip without a stale record fails",
    )


@contextmanager
def another_process() -> Iterator[None]:
    """A rival run is another process in production. The stand-in rival runs inside this one, so it takes the process back for the rival's duration."""
    mode.RUN_OWNER.release()
    try:
        yield
    finally:
        mode.RUN_OWNER.acquire()


def race_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, conflict: str) -> tuple[World, dict, list[str]]:
    """Two units. While the first unit's record is written, a rival run completes that unit, and the write then reports the conflict."""
    outer = World(tmp_path, ["a.csv", "b.csv"])
    rival = sibling(outer, "rival", ["a.csv"])
    rival.runs = 1
    original, own = outer.bucket.put_object, []
    state: dict[str, Any] = {"racing": False, "lost": False}

    def racing_put(**arguments: Any) -> dict:
        if state["racing"]:
            return original(**arguments)
        if arguments["Key"].startswith(f"{ROOT}ingestion_units/") and not state["lost"]:
            state["racing"] = True
            with another_process():
                rival_result = rival.run()
            state["racing"], state["lost"] = False, True
            state["rival"] = rival_result
            raise outer.bucket.missing("PutObject", conflict)
        answer = original(**arguments)
        own.append(arguments["Key"])
        return answer

    monkeypatch.setattr(outer.bucket, "put_object", racing_put)
    result = outer.run()
    return outer, result | {"rival": state["rival"]}, own


@pytest.mark.parametrize("conflict", ["PreconditionFailed", "ConditionalRequestConflict"])
def test_a_run_that_loses_the_completion_race_to_an_equivalent_record_completes_and_claims_no_creation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, conflict: str
) -> None:
    outer, result, own = race_world(tmp_path, monkeypatch, conflict)
    check(len(result["rival"]["units"]["completed"]) == 1, "the rival run completed the first unit")
    check(result["units"]["failed"] == [] and result["units"]["refused"] == [], f"the loser is not failed: {result['units']}")
    check(result["units"]["paused_sources"] == [] and result["units"]["paused_not_attempted"] == [], "the loser's source is not paused")
    check(len(result["units"]["completed"]) == 2 and len(outer.records()) == 2, f"both units are complete with one record each: {result['units']}")
    created = [key for key in own if not key.startswith((f"{ROOT}ingestion_intents/", f"{ROOT}ingestion_runs/"))]
    check(result["counters"]["objects_created"] == len(created), f"the loser claims only what it created: {result['counters']} {len(created)}")
    check(
        not any(key.startswith(f"{ROOT}ingestion_units/") and key.endswith(outer.unit_key() + "/") for key in own),
        "the loser created no record of the first unit",
    )


def test_a_lost_completion_race_whose_winner_cannot_be_read_retries_a_bounded_number_of_times_then_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path, ["a.csv", "b.csv"])
    slept: list[float] = []
    monkeypatch.setattr("time.sleep", lambda seconds: slept.append(seconds))
    original = world.bucket.put_object

    def conflict(**arguments: Any) -> dict:
        if arguments["Key"].startswith(f"{ROOT}ingestion_units/"):
            raise world.bucket.missing("PutObject", "ConditionalRequestConflict")
        return original(**arguments)

    monkeypatch.setattr(world.bucket, "put_object", conflict)
    result = world.run()
    reasons = [item["reason"] for item in result["units"]["failed"]]
    check(reasons == ["completion_conflict_unreadable"], f"a winner that never reads is a visible failure: {result['units']}")
    check(0 < len(slept) <= 6 and sum(slept) <= 60, f"the retries and their waits are bounded: {slept}")


def test_a_lost_completion_race_to_a_record_that_does_not_verify_is_refused(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    payload = record.payload_sha256([("a.csv", hashlib.sha256(csv_body(1)).hexdigest())])
    target = record.record_key(ROOT, world.unit_key(), payload)
    world.bucket.before_put[f"{ROOT}ingestion_units/"] = lambda: plant(world.bucket, target, b"{}")
    result = world.run()
    check(len(result["units"]["refused"]) == 1 and result["units"]["completed"] == [], f"a winner that does not verify is refused: {result['units']}")


def refused_as_unverified(result: dict, detail: str) -> None:
    """The one refused unit of the run ends with the fixed reason of a record that does not verify and keeps what was wrong with it as its detail. The code
    that the job's failure record names for it is ``evidence_record_unverified``, not ``evidence_other``."""
    from scripts.acquisition import publisher_run

    (item,) = result["units"]["refused"]
    check(item["reason"] == "record_unverified", f"the reason is the fixed one, not the text of the refusal: {item}")
    check(detail in item["detail"], f"the detail keeps what was wrong ({detail!r}): {item}")
    problems = mode.outcome_problems(result["units"])
    check(len(problems) == 1 and all(isinstance(problem, mode.Problem) for problem in problems), f"one problem with its sort: {problems}")
    codes = publisher_run.EvidenceCheckFailed("the evidence check found 1 problem in the run.", problems).failure_codes
    check(codes == ("check_error", "evidence_record_unverified"), f"Airflow gets the code of the sort: {codes}")


def test_a_lost_completion_race_to_a_record_bound_to_another_collection_is_refused_as_an_unverified_record(tmp_path: Path) -> None:
    outer = World(tmp_path, ["a.csv"])
    rival = sibling(outer, "rival", ["a.csv"])
    rival.runs = 1

    def win_with_another_collection() -> None:
        with another_process():
            rival.run()
        (key, body), *_ = outer.records().items()
        rewrite_record(outer, key, body | {"collection": "cms/other_collection"})

    outer.bucket.before_put[f"{ROOT}ingestion_units/"] = win_with_another_collection
    result = outer.run()
    check(result["units"]["completed"] == [] and result["units"]["failed"] == [], f"the loser neither completes nor fails: {result['units']}")
    refused_as_unverified(result, "collection")


def test_a_lost_completion_race_to_a_record_that_does_not_read_is_refused_as_an_unverified_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    payload = record.payload_sha256([("a.csv", hashlib.sha256(csv_body(1)).hexdigest())])
    target = record.record_key(ROOT, world.unit_key(), payload)
    world.bucket.before_put[f"{ROOT}ingestion_units/"] = lambda: plant(world.bucket, target, b"{}")
    refused_as_unverified(world.run(), "")


def test_a_reversion_to_a_record_bound_to_another_collection_is_refused_as_an_unverified_record(tmp_path: Path) -> None:
    world, _, _ = flipped_world(tmp_path)
    key, body = next((name, item) for name, item in world.records().items() if item["run_id"] == "run01")
    rewrite_record(world, key, body | {"collection": "cms/other_collection"})
    refused_as_unverified(world.run(recheck=True), "collection")


def test_a_recheck_that_meets_a_newest_record_bound_to_another_collection_is_refused_as_an_unverified_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run(recheck=True)
    (key, body), *_ = world.records().items()
    rewrite_record(world, key, body | {"collection": "cms/other_collection"})
    refused_as_unverified(world.run(recheck=True), "collection")


def test_the_proof_run_fails_the_evidence_step_when_a_state_object_appears_beside_its_run_record(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    before = listed(world)
    result = world.run()
    plant(world.bucket, f"{ROOT}ingestion_runs/run02/state/000001.json", b"{}")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any("state/000001.json" in problem for problem in problems), f"a state version the run did not write fails: {problems}")


def test_the_counters_keep_a_successful_create_through_a_failed_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(tmp_path, ["a.csv"])
    deny_puts(world, monkeypatch, f"{ROOT}cms/", nth=2)
    result = world.run()
    stored = {key for key in world.bucket.names() if kind_of(key) in {"data", "audit", "receipt", "manifest", "other"}}
    check(len(result["units"]["failed"]) == 1 and len(stored) >= 1, f"an object was stored before the failure: {sorted(stored)} {result['units']}")
    check(result["counters"]["objects_created"] == len(stored), f"the counter keeps the creates of a failed upload: {result['counters']} {sorted(stored)}")


def test_bytes_downloaded_are_the_response_bytes_read_whether_or_not_the_unit_succeeds(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv"])
    page = b"<html><body>Please sign in</body></html>"
    world.bodies[world.units[0]["url"]] = page
    failed = world.run()
    check(failed["counters"]["bytes_downloaded"] == len(page), f"a rejected response counts the bytes received: {failed['counters']}")
    folder = tmp_path / "fresh"
    folder.mkdir()
    fresh = World(folder, ["a.csv", "b.csv", "c.csv"])
    done = fresh.run()
    expected = sum(len(csv_body(number)) for number in (1, 2, 3))
    check(done["counters"]["bytes_downloaded"] == expected, f"a completed unit counts its response bytes only: {done['counters']} {expected}")


def test_the_byte_cap_stops_a_unit_whose_response_is_larger_than_its_estimate(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    body = b"id,value\n" + b"1,2\n" * 100
    world.bodies[world.units[0]["url"]] = body
    result = world.run(byte_cap=101)
    check(result["units"]["completed"] == [] and world.records() == {}, f"the unit does not complete past the cap: {result['units']}")
    check([item["reason"] for item in result["units"]["failed"]] == ["byte_cap_exceeded"], f"the failure is the cap: {result['units']['failed']}")
    check(result["counters"]["bytes_downloaded"] == 101 < len(body), f"no byte past the cap is read, and the bytes read are counted: {result['counters']}")


def test_a_source_pauses_when_its_first_unit_has_no_specification(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    del specs[world.units[0]["snapshot_id"]]
    world.write_inputs(specs)
    result = world.run()
    check([item["reason"] for item in result["units"]["failed"]] == ["spec_incomplete"], str(result["units"]))
    check(result["units"]["paused_sources"] == [SOURCE], f"the first unit's specification failure pauses its source: {result['units']}")
    check(
        result["units"]["paused_not_attempted"] == [world.units[1]["snapshot_id"]] and world.site.requests == 0,
        "the next unit is held and nothing is requested",
    )


def foreign_ledger_entry(world: World, monkeypatch: pytest.MonkeyPatch, number: int) -> None:
    """Another writer reserves one BLS request while this run reads a record."""
    original = world.bucket.head_object
    injected: list[bool] = []

    def another_writer(**arguments: Any) -> dict:
        if arguments["Key"].startswith(f"{ROOT}ingestion_") and not injected:
            injected.append(True)
            plant(world.bucket, f"{mode.task_role.BLS_LEDGER_PREFIX}{number:010d}.json", b"{}")
        return original(**arguments)

    monkeypatch.setattr(world.bucket, "head_object", another_writer)


def test_another_writers_ledger_entry_is_not_this_runs_and_fails_the_proof_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    before = listed(world)
    foreign_ledger_entry(world, monkeypatch, 1)
    result = world.run()
    check(result["counters"]["units_attempted"] == 0 and result["counters"]["bls_ledger_entries_added"] == 0, f"the run reserved nothing: {result['counters']}")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any("ledger" in problem for problem in problems), f"the proof run fails when the shared ledger changed: {problems}")


def test_another_writers_ledger_entry_does_not_fail_a_run_that_attempted_units(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(tmp_path, ["a.csv"])
    before = listed(world)
    foreign_ledger_entry(world, monkeypatch, 1)
    original = world.bucket.get_object

    def late_reader(**arguments: Any) -> dict:
        if arguments["Key"].startswith(f"{ROOT}ingestion_intents/"):
            plant(world.bucket, f"{mode.task_role.BLS_LEDGER_PREFIX}{2:010d}.json", b"{}")
        return original(**arguments)

    monkeypatch.setattr(world.bucket, "get_object", late_reader)
    result = world.run()
    check(
        result["counters"]["units_attempted"] == 1 and result["counters"]["bls_ledger_entries_added"] == 0,
        f"foreign entries are not this run's: {result['counters']}",
    )
    check(mode.check_run(storage(world.bucket), result, before) == [], "a run that attempted units tolerates a foreign reservation")


def bls_world(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, years: tuple[int, ...] = (2000,)) -> tuple[World, bytes, list[dict], dict]:
    """One BLS unit per year with the real BLS collector, contract, transport and storage path. Only the connection and the cloud clients are stand-ins."""
    import base64
    from types import SimpleNamespace

    from scripts.acquisition import bls_api_contract as contract
    from scripts.acquisition import bls_api_transport as bls
    from scripts.acquisition import task_role
    from scripts.acquisition.run_bls_api_e2e import fixture
    from scripts.acquisition.source_registry import canonical_hash, load_registry
    from scripts.acquisition.tests.test_task_keys import ENVIRONMENT, Cloud, Reply, connection_class

    batches: list[dict] = [{"series_ids": ["LAUCN010010000000003"], "start_year": year, "end_year": year} for year in years]
    for item in batches:
        item["id"] = contract.batch_id(item)
    plan = {
        "source_id": "BLS",
        "vintage": "2000-01-01",
        "endpoint": "https://api.bls.gov/publicAPI/v2/timeseries/data/",
        "credential_reference": "bls_api_key",
        "request_limit_24h": 450,
        "request_spacing_seconds": 0,
        "registry_sha256": canonical_hash(load_registry()),
        "references": [],
        "batches": batches,
        "model_eligible": False,
    }
    plan_path, versions = tmp_path / "bls_plan.json", tmp_path / "bls_versions.json"
    plan_path.write_bytes(encoded_json(plan))
    plan_path.with_suffix(".lock.json").write_bytes(encoded_json({"plan_sha256": canonical_hash(plan)}))
    versions.write_bytes(encoded_json({"versions": [{"code_sha256": contract.collector_code_hashes()}]}))
    monkeypatch.setattr(contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(contract, "VERSIONS_PATH", versions)
    folder = tmp_path / "world"
    folder.mkdir()
    world = World(folder, [f"{year}.csv" for year in years])
    world.units = [unit | {"mode": "bls_api_v2", "source_id": "BLS", "url": plan["endpoint"], "bytes": 1} for unit in world.units]
    world.write_inputs({unit["snapshot_id"]: {"mode": "bls_api_v2", "plan_item": item["id"]} for unit, item in zip(world.units, batches, strict=True)})
    payload = fixture(batches[0])
    sent: list[dict] = []
    monkeypatch.setattr(bls, "https_connection", connection_class(Reply(200, payload), sent))
    cloud = Cloud()

    def ledger_put(**arguments: Any) -> dict:
        body = arguments["Body"]
        arguments["Body"] = io.BytesIO(body)
        arguments["ChecksumSHA256"] = base64.b64encode(hashlib.sha256(body).digest()).decode()
        return world.bucket.put_object(**arguments)

    def factory(service: str, region: str) -> Any:
        if service == "s3":
            return SimpleNamespace(list_objects_v2=world.bucket.list_objects_v2, put_object=ledger_put)
        return cloud.factory(service, region)

    environment = ENVIRONMENT | {"DATA_BUCKET_NAME": BUCKET}

    def keys(handler: str) -> Any:
        return task_role.TaskKeys(handler, environment, factory, clock=lambda: BASE_TIME + datetime.timedelta(minutes=1))

    return world, payload, sent, {"task_keys": keys, "cache": {"plans:bls_api_v2": [plan]}}


def test_a_real_bls_unit_counts_its_direct_https_request_its_response_bytes_and_its_own_ledger_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world, payload, sent, fields = bls_world(tmp_path, monkeypatch)
    before = listed(world)
    result = world.run(**fields)
    check(len(result["units"]["completed"]) == 1, f"the real collector completed: {result['units']}")
    counters = result["counters"]
    check(len(sent) == 1 and counters["http_requests"] == 1, f"the direct request is counted: {len(sent)} {counters}")
    check(counters["bytes_downloaded"] == len(payload), f"the bytes are the response body, not the derived CSV: {counters} {len(payload)}")
    check(counters["bls_ledger_entries_added"] == 1, f"this run's own reservation is counted: {counters}")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(problems == [], f"the evidence step passes: {problems}")


@pytest.mark.parametrize(
    ("cell", "value", "message"),
    [
        ("year", ["2001"], "BLS year or period type changed"),
        ("period", ["2001"], "BLS year or period type changed"),
        ("latest", ["true"], "BLS latest marker type changed"),
        ("latest", None, "BLS latest marker type changed"),
        ("latest", 1, "BLS latest marker type changed"),
    ],
)
def test_a_bls_row_with_a_cell_of_another_type_ends_as_one_failed_unit_and_the_lane_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cell: str, value: Any, message: str
) -> None:
    from scripts.acquisition import bls_api_transport as bls
    from scripts.acquisition.run_bls_api_e2e import fixture
    from scripts.acquisition.tests.test_task_keys import Reply, connection_class

    world, _payload, sent, fields = bls_world(tmp_path, monkeypatch, (2000, 2001, 2002))

    class ByYear(Reply):
        def read(self, size: int = -1) -> bytes:
            asked = json.loads(sent[-1]["body"])
            year = int(asked["startyear"])
            document = json.loads(fixture({"series_ids": asked["seriesid"], "start_year": year, "end_year": year}))
            # The publisher marks the newest row of a series with the text "true".
            document["Results"]["series"][0]["data"][0] |= {"latest": "true"} | ({cell: value} if year == 2001 else {})
            return encoded_json(document)

    monkeypatch.setattr(bls, "https_connection", connection_class(ByYear(200, b""), sent))
    units = world.run(**fields)["units"]
    check([item["snapshot_id"] for item in units["failed"]] == [world.units[1]["snapshot_id"]], f"only the malformed unit failed: {units['failed']}")
    check(units["failed"][0]["detail"] == message, f"with the refusal of the contract: {units['failed']}")
    check(len(units["completed"]) == 2 and not units["paused_not_attempted"], f"the unit after it ran: {units}")


def test_a_hud_number_that_the_decimal_parser_refuses_ends_as_one_failed_unit_and_the_lane_goes_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition import hud_api_contract as contract
    from scripts.acquisition import hud_api_transport as hud
    from scripts.acquisition import task_role
    from scripts.acquisition.run_census_acs_tables_e2e import Reply, connection_class
    from scripts.acquisition.run_hud_api_e2e import encode, fixture
    from scripts.acquisition.source_registry import canonical_hash, load_registry

    tracked = read_json(contract.RANGE_PLAN_PATH)
    plan = tracked | {"request_spacing_seconds": 0, "batches": tracked["batches"][:3], "registry_sha256": canonical_hash(load_registry())}
    versions = tmp_path / "hud_versions.json"
    versions.write_bytes(encoded_json({"versions": [{"code_sha256": contract.collector_code_hashes()}]}))
    monkeypatch.setattr(contract, "VERSIONS_PATH", versions)
    monkeypatch.setattr(contract, "load_plans", lambda: [plan])
    monkeypatch.setattr(hud.api_keys, "checked_read", lambda _client, _name, _label: "a" * 24)

    def answer(path: str) -> Reply:
        asked = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(path).query))
        body = encode(fixture(year=asked["year"], quarter=asked["quarter"]))
        if asked["quarter"] == str(plan["batches"][1]["quarter"]):
            # Whole and valid JSON, which the key check before the contract accepts.
            body = body.replace(b'"bus_ratio": 1', b'"bus_ratio": 1e9999999999999999999999', 1)
        return Reply(200, body)

    monkeypatch.setattr(hud, "https_connection", connection_class(answer, []))
    folder = tmp_path / "world"
    folder.mkdir()
    world = World(folder, ["a.csv", "b.csv", "c.csv"])
    world.units = [unit | {"mode": "hud_api", "source_id": "HUD", "url": plan["endpoint"], "bytes": 1} for unit in world.units]
    batches = zip(world.units, plan["batches"], strict=True)
    world.write_inputs({unit["snapshot_id"]: {"mode": "hud_api", "plan_item": batch["id"]} for unit, batch in batches})
    units = world.run(task_keys=lambda name: task_role.TaskKeys(name, {"AWS_REGION": "us-west-2"}), cache={"plans:hud_api": [plan]})["units"]
    check([item["snapshot_id"] for item in units["failed"]] == [world.units[1]["snapshot_id"]], f"only the malformed unit failed: {units['failed']}")
    check(units["failed"][0]["detail"] == "HUD invalid JSON response", f"with the refusal of the contract: {units['failed']}")
    check(len(units["completed"]) == 2 and not units["paused_not_attempted"], f"the unit after it ran: {units}")


@pytest.mark.parametrize("module", mode.API_TRANSPORTS, ids=lambda module: module.__name__.rsplit(".", 1)[-1])
def test_every_direct_https_boundary_counts_one_request_per_send_and_is_restored_afterwards(module: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[str] = []

    class Connection:
        def request(self, method: str, path: str, **options: Any) -> None:
            sent.append(path)

    def stand_in(netloc: str, timeout: float) -> Connection:
        return Connection()

    monkeypatch.setattr(module, "https_connection", stand_in)
    observer = mode.Observer(byte_cap=10**9)
    with mode.observing(observer):
        module.https_connection("example.test", 5).request("GET", "/one")
        module.https_connection("example.test", 5).request("POST", "/two", body=b"x")
    check(observer.requests == 2 and sent == ["/one", "/two"], f"each send is counted once: {observer.requests} {sent}")
    check(module.https_connection is stand_in, "the module's own connection function is restored")


def hcai_world(tmp_path: Path, binding: str | None, source: str = "HCAI_UTIL") -> World:
    """A one-unit world whose unit is a reference document of the given source, as the held-source specifications are."""
    world = World(tmp_path, ["doc.pdf"])
    unit = world.units[0] | {"source_id": source}
    world.units = [unit]
    world.bodies[unit["url"]] = b"%PDF-1.7\nexample documentation\n%%EOF"
    spec = spec_of("doc.pdf")
    spec["expected_format"] = "pdf"
    spec["receipt_template"] |= {"role": "methodology", "source_id": source}
    if binding is not None:
        spec["release_binding"] = binding
    world.write_inputs({unit["snapshot_id"]: spec})
    return world


def test_a_held_source_unit_captures_through_its_release_binding(tmp_path: Path) -> None:
    world = hcai_world(tmp_path, "access_release")
    result = world.run()
    check(len(result["units"]["completed"]) == 1, f"the unit captured through the binding: {result['units']}")
    (only,) = world.records().values()
    receipt = json.loads(world.bucket.objects[only["receipt"]["key"]][1])
    expected = hashlib.sha256(s3_store.ACCESS_RELEASE_PATH.read_bytes()).hexdigest()
    bound = json.loads(receipt["lineage"]["extraction_or_query"]).get("access_release_sha256")
    check(bound == expected, f"the receipt binds the tracked release record: {bound}")


@pytest.mark.parametrize("case", ["unknown_binding", "binding_on_a_source_that_is_not_held"])
def test_a_spec_with_an_unusable_release_binding_is_refused_before_any_request(tmp_path: Path, case: str) -> None:
    world = hcai_world(tmp_path, "no_such_binding") if case == "unknown_binding" else hcai_world(tmp_path, "access_release", source=SOURCE)
    result = world.run()
    check([item["reason"] for item in result["units"]["failed"]] == ["spec_incomplete"] and world.site.requests == 0, f"{result['units']}")


def test_the_run_restores_the_shared_read_boundary_after_it_ends_and_after_a_crash(tmp_path: Path) -> None:
    from scripts.acquisition import redownload_controls

    shared = redownload_controls.read
    World(tmp_path, ["a.csv"]).run()
    check(redownload_controls.read is shared, "the read function is restored after a run")
    folder = tmp_path / "crash"
    folder.mkdir()
    crashing = World(folder, ["a.csv"])
    crashing.bucket.crash_on_prefix = f"{ROOT}ingestion_units/"
    with pytest.raises(Crash):
        crashing.run()
    check(redownload_controls.read is shared, "the read function is restored after a process death")


def test_a_later_unit_without_a_specification_fails_alone_and_does_not_pause_its_source(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv", "b.csv", "c.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    del specs[world.units[1]["snapshot_id"]]
    world.write_inputs(specs)
    result = world.run()
    check([item["reason"] for item in result["units"]["failed"]] == ["spec_incomplete"], str(result["units"]))
    check(
        len(result["units"]["completed"]) == 2 and result["units"]["paused_sources"] == [], f"only the unit without a specification failed: {result['units']}"
    )


def test_the_evidence_step_fails_a_stale_skip_older_than_the_retry_interval(tmp_path: Path) -> None:
    world, stale = stale_world(tmp_path)
    marked = next(item["LastModified"] for item in world.bucket.versions if item["Key"] == stale)
    before = listed(world)
    result = world.run(clock=lambda: marked + datetime.timedelta(hours=19))
    check(mode.check_run(storage(world.bucket), result, before) == [], "a stale record younger than the interval reconciles")
    late = result | {"started_at_utc": (marked + datetime.timedelta(hours=21)).isoformat()}
    check(any("stale" in problem for problem in mode.check_run(storage(world.bucket), late, before)), "a stale record older than the interval fails")


def test_a_put_through_the_bounded_call_is_journaled_like_any_other_create(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    journal = mode.Journal()
    journaled = mode.JournalStorage(storage(world.bucket), journal)
    path = tmp_path / "object.json"
    path.write_bytes(b"{}")
    arguments = [
        "--key",
        f"{ROOT}ingestion_runs/x/run.json",
        "--body",
        str(path),
        "--if-none-match",
        "*",
        "--checksum-sha256",
        "e30=",
    ]
    journaled.call_bounded("s3api", "put-object", [*arguments, "--checksum-algorithm", "SHA256", "--metadata", "{}"], timeout=5)
    journaled.call("s3api", "head-object", ["--key", f"{ROOT}ingestion_runs/x/run.json"])
    check(journal.keys == [f"{ROOT}ingestion_runs/x/run.json"], f"only the successful put is noted: {journal.keys}")


@pytest.mark.usefixtures("stand_in_modes")
def test_a_record_of_one_planned_item_is_refused_for_another_item_of_the_same_request(tmp_path: Path) -> None:
    world, page = api_world(tmp_path)
    adapters = {"hud_api": api_adapter(page)}
    world.run(adapters=adapters)
    (_, body), *_ = world.records().items()
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    for spec in specs.values():
        spec["plan_item"] = "batch_0002"
    world.write_inputs(specs)
    forged = body | {"unit_key": world.unit_key()}
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    asked = world.site.requests
    result = world.run(adapters=adapters)
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the other item's record is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1, f"the unit is refused: {result['units']}")


def rewrite_record(world: World, key: str, body: dict) -> None:
    """Replace a stored record's bytes in place, as a store edit would."""
    version, _, fields = world.bucket.objects[key]
    world.bucket.objects[key] = (version, record.encode(body), fields)


@pytest.mark.parametrize(("name", "value"), [("source_id", "CMS_OTHER"), ("mode", "onc_mu_hospital"), ("collection", "cms/other_collection")])
def test_a_record_that_names_another_source_mode_or_collection_than_its_unit_is_refused(tmp_path: Path, name: str, value: str) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    (key, body), *_ = world.records().items()
    rewrite_record(world, key, body | {name: value})
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"an edited record is not a skip: {result['counters']}")
    refused_as_unverified(result, name.split("_")[0])


def forge_manifest(world: World, key: str, body: dict, change: Callable[[dict], None]) -> None:
    """Store a changed copy of the record's manifest as a new object and point the record at it, as a forger who can write new objects would."""
    manifest = json.loads(world.bucket.objects[body["manifests"][0]["key"]][1])
    change(manifest)
    raw = encoded_json(manifest)
    digest = hashlib.sha256(raw).hexdigest()
    forged_key = f"{DATASETS}forged/manifest.json"
    answer = world.bucket.put_object(
        Bucket=BUCKET,
        ExpectedBucketOwner=ACCOUNT,
        Key=forged_key,
        Body=io.BytesIO(raw),
        IfNoneMatch="*",
        ChecksumSHA256=mode.base_text(digest),
        **TASK_PUT,
    )
    forged = {"key": forged_key, "version_id": answer["VersionId"], "sha256": digest, "byte_count": len(raw)}
    rewrite_record(world, key, body | {"manifests": [forged]})


def test_a_record_whose_manifest_lists_its_data_object_at_another_version_is_refused(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.run()
    (key, body), *_ = world.records().items()

    def relist(manifest: dict) -> None:
        for item in manifest["objects"]:
            if item["object"]["key"] == body["data_objects"][0]["key"]:
                item["object"]["version_id"] = "version_that_lists_another_copy"

    forge_manifest(world, key, body, relist)
    result = world.run()
    check(len(result["units"]["refused"]) == 1 and result["units"]["refused"][0]["reason"] == "record_unverified", f"the unit is refused: {result['units']}")
    check(any("not listed" in problem for problem in mode.verify_record(storage(world.bucket), key, ROOT)), "the manifest and the record disagree")


def test_a_record_whose_manifest_places_a_member_in_another_dataset_than_the_reviewed_map_is_refused(tmp_path: Path) -> None:
    world = archive_world(tmp_path)
    world.run()
    (key, body), *_ = world.records().items()

    def move(manifest: dict) -> None:
        for item in manifest["objects"]:
            if item.get("role") == "data" and "member_chain" in item:
                item["mapped_dataset_id"] = "moved_table"

    forge_manifest(world, key, body, move)
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the moved member is not a skip: {result['counters']}")
    check(
        len(result["units"]["refused"]) == 1 and "dataset folders" in result["units"]["refused"][0]["detail"],
        f"the refusal names the dataset folders: {result['units']}",
    )


def mmd_adapter(unit: dict, spec: dict, folder: Path, run: mode.CaptureRun, opener: Any) -> Path:
    """A collector stand-in that keeps the measure and year in the receipt lineage, as the real MMD collector does."""
    path = mode.capture_file(unit, spec, folder, run, opener)
    receipt = read_json(path)
    lineage = json.loads(receipt["lineage"]["extraction_or_query"]) | {"mode": spec["mode"]} | spec["mmd"]
    receipt["lineage"]["extraction_or_query"] = json.dumps(lineage)
    path.write_bytes(encoded_json(receipt))
    return path


@pytest.mark.usefixtures("stand_in_modes")
def test_a_record_of_one_mmd_year_is_refused_for_another_year(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    world.units[0]["mode"] = "mmd_api"
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    (spec,) = specs.values()
    spec |= {"mode": "mmd_api", "mmd": {"measure_id": "C258.07", "year": 2012}}
    world.write_inputs(specs)
    adapters = {"mmd_api": mmd_adapter}
    first = world.run(adapters=adapters)
    check(len(first["units"]["completed"]) == 1, f"the stand-in captured the unit: {first['units']}")
    (_, body), *_ = world.records().items()
    spec["mmd"]["year"] = 2013
    world.write_inputs(specs)
    forged = body | {"unit_key": world.unit_key()}
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    asked = world.site.requests
    result = world.run(adapters=adapters)
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the other year's record is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1, f"the unit is refused: {result['units']}")


def restated(body: dict, *, data: list | None = None, other: list | None = None) -> dict:
    """A record body with its data or other objects replaced, its payload digest recomputed and every other field kept."""
    return record.build(
        key=body["unit_key"],
        source_id=body["source_id"],
        collection=body["collection"],
        mode=body["mode"],
        run_id="forger",
        code_sha256=CODE,
        bundle_sha256=BUNDLE,
        retrieved_at_utc=body["retrieved_at_utc"],
        receipt=body["receipt"],
        manifests=body["manifests"],
        data_objects=body["data_objects"] if data is None else data,
        other_objects=body["other_objects"] if other is None else other,
    )


OMISSIONS: dict[str, Callable[[dict], dict]] = {
    "omits_all_its_data": lambda body: restated(body, data=[]),
    "omits_its_reference": lambda body: restated(body, other=[]),
    "renames_its_data": lambda body: restated(body, data=[body["data_objects"][0] | {"stored_file_name": "renamed.csv"}]),
    "relabels_its_reference_role": lambda body: restated(body, other=[body["other_objects"][0] | {"role": "methodology"}]),
}


@pytest.mark.parametrize("change", sorted(OMISSIONS))
def test_a_record_that_does_not_name_exactly_the_objects_its_manifest_lists_is_refused_and_not_skipped(tmp_path: Path, change: str) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": MEMBERS})
    world.bodies[world.units[0]["url"]] = archive(pdf(1), b"id,value\n1,2\n")
    world.run()
    ((_, body),) = world.records().items()
    check(len(body["data_objects"]) == 1 and len(body["other_objects"]) == 1, "the stored unit has one data object and one reference")
    forged = OMISSIONS[change](body)
    target = record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"])
    if target in world.bucket.objects:
        rewrite_record(world, target, forged)
    else:
        plant(world.bucket, target, record.encode(forged))
    before, asked = listed(world), world.site.requests
    check(any("manifests" in problem for problem in mode.verify_records(storage(world.bucket), ROOT)), f"the record check names the disagreement for {change}")
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the changed record is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1 and result["units"]["refused"][0]["reason"], f"the unit is refused with its reason: {result['units']}")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any("did not complete" in problem for problem in problems), f"the evidence step fails the refused unit: {problems}")


def test_a_reference_only_unit_completes_and_its_record_with_no_data_objects_is_skipped(tmp_path: Path) -> None:
    world = hcai_world(tmp_path, "access_release")
    first = world.run()
    check(len(first["units"]["completed"]) == 1, f"the reference-only unit completed: {first['units']}")
    (only,) = world.records().values()
    check(only["data_objects"] == [] and len(only["other_objects"]) >= 1, "the unit stores a reference and no data object")
    before, asked = listed(world), world.site.requests
    again = world.run()
    check(again["counters"]["skipped_complete"] == 1 and world.site.requests == asked, f"its record is a skip: {again['counters']}")
    check(mode.check_run(storage(world.bucket), again, before) == [], "the evidence step passes the reference-only unit")


def reviewed(change: Callable[[list[dict]], None]) -> Callable[[dict], None]:
    return lambda spec: change(spec["archive_members"])


def swap_roles(members: list[dict]) -> None:
    for item in members:
        item["role"] = "reference" if item["role"] == "data" else "data"


SELECTIONS: dict[str, Callable[[dict], None]] = {
    "data_member_to_another_table": reviewed(lambda members: members[0].update(dataset_id="different_table")),
    "reference_member_to_another_table": reviewed(lambda members: members[1].update(dataset_id="other_table")),
    "member_roles_swapped": reviewed(swap_roles),
}


@pytest.mark.parametrize("change", sorted(SELECTIONS))
def test_a_record_of_one_member_map_is_refused_for_another_member_map(tmp_path: Path, change: str) -> None:
    world = World(tmp_path, ["a.zip"], {"a.zip": MEMBERS})
    world.bodies[world.units[0]["url"]] = archive(pdf(1), b"id,value\n1,2\n")
    world.run()
    ((_, body),) = world.records().items()
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    SELECTIONS[change](specs[world.units[0]["snapshot_id"]])
    world.write_inputs(specs)
    forged = body | {"unit_key": world.unit_key()}
    check(forged["unit_key"] != body["unit_key"], "the reviewed member map is part of the requested identity")
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    before, asked = listed(world), world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the other member map's record is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1, f"the unit is refused: {result['units']}")
    check(any("did not complete" in problem for problem in mode.check_run(storage(world.bucket), result, before)), "the evidence step fails the refused unit")


def test_a_record_of_a_collector_unit_is_refused_for_a_unit_that_names_the_file_handler(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    data = onc_body()
    plan, plan_path = onc_locked(tmp_path, data)
    versions = tmp_path / "onc_versions.json"
    s3_store.write_once(versions, encoded_json({"versions": [{"code_sha256": onc_contract.collector_code_hashes()}]}))
    monkeypatch.setattr(onc_contract, "PLAN_PATH", plan_path)
    monkeypatch.setattr(onc_contract, "VERSIONS_PATH", versions)
    (tmp_path / "world").mkdir()
    world = World(tmp_path / "world", ["x.csv"])
    unit = world.units[0] | {"url": plan["url"], "source_id": onc_contract.SOURCE_ID, "mode": "onc_mu_hospital", "bytes": len(data)}
    world.units[0] = unit
    world.bodies.clear()
    world.bodies[plan["url"]] = data
    world.write_inputs({unit["snapshot_id"]: {"mode": "onc_mu_hospital", "plan_item": plan["id"], "stored_data_files": []}})
    check(len(world.run()["units"]["completed"]) == 1, "the real ONC collector completed the unit")
    ((_, body),) = world.records().items()
    receipt = json.loads(world.bucket.objects[body["receipt"]["key"]][1])
    check(json.loads(receipt["lineage"]["extraction_or_query"])["mode"] == "onc_mu_hospital", "the stored receipt names the collector handler")
    world.units[0] = unit | {"mode": "file"}
    spec = spec_of("x.csv")
    spec["receipt_template"]["source_id"] = onc_contract.SOURCE_ID
    world.write_inputs({unit["snapshot_id"]: spec})
    forged = body | {"unit_key": world.unit_key(), "mode": "file"}
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    before, asked = listed(world), world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the other handler's record is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1 and "handler" in result["units"]["refused"][0]["detail"], f"the refusal names the handler: {result['units']}")
    check(any("did not complete" in problem for problem in mode.check_run(storage(world.bucket), result, before)), "the evidence step fails the refused unit")


def extra_version(world: World, key: str) -> None:
    """Another version of a key, as a second write by anyone would list it."""
    existing = next(item for item in world.bucket.versions if item["Key"] == key)
    world.bucket.versions.append(existing | {"VersionId": "extra-unrecorded-version"})


@pytest.mark.parametrize("which", ["run_record_of_a_proof_run", "data_object_this_run_wrote"])
def test_an_extra_version_of_a_key_the_run_may_write_fails_the_evidence_step(tmp_path: Path, which: str) -> None:
    world = World(tmp_path, ["a.csv"])
    if which == "run_record_of_a_proof_run":
        world.run()
    before = listed(world)
    result = world.run()
    target = records_run_key(result) if which == "run_record_of_a_proof_run" else next(iter(world.records().values()))["data_objects"][0]["key"]
    check(mode.check_run(storage(world.bucket), result, before) == [], "the run passes before the extra version")
    extra_version(world, target)
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any(target in problem and "2 new versions" in problem for problem in problems), f"the second new version of {which} fails: {problems}")


def records_run_key(result: dict) -> str:
    return record.run_record_key(ROOT, result["run_id"])


def test_a_second_version_of_a_foreign_ledger_entry_fails_a_run_that_attempted_units(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    world = World(tmp_path, ["a.csv"])
    before = listed(world)
    foreign_ledger_entry(world, monkeypatch, 1)
    result = world.run()
    check(mode.check_run(storage(world.bucket), result, before) == [], "one foreign entry is tolerated in a run that attempted units")
    extra_version(world, f"{mode.task_role.BLS_LEDGER_PREFIX}{1:010d}.json")
    problems = mode.check_run(storage(world.bucket), result, before)
    check(any("2 new versions" in problem and "000001.json" in problem for problem in problems), f"a second version of the foreign entry fails: {problems}")


def test_a_second_run_in_the_process_is_refused_before_it_touches_anything_and_the_first_run_is_unharmed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first_folder, second_folder = tmp_path / "first", tmp_path / "second"
    first_folder.mkdir()
    second_folder.mkdir()
    first, second = World(first_folder, ["a.csv"]), World(second_folder, ["a.csv"])
    second.bodies[second.units[0]["url"]] = b"id,value\n" + b"1,2\n" * 100
    names = (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE)
    outside = {name: os.environ.get(name) for name in names}
    entered, release = threading.Event(), threading.Event()
    original_attempt, original_read = mode.attempt, redownload_controls.read
    original_connections = [(module, module.https_connection) for module in mode.API_TRANSPORTS]

    def held_attempt(run: mode.CaptureRun, *arguments: Any) -> Any:
        if run.run_id == "first":
            entered.set()
            check(release.wait(5), "the first run was released within its deadline")
        return original_attempt(run, *arguments)

    monkeypatch.setattr(mode, "attempt", held_attempt)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(first.run, run_id="first")
            check(entered.wait(5), "the first run reached its first unit")
            installed = (redownload_controls.read, [module.https_connection for module in mode.API_TRANSPORTS], {name: os.environ.get(name) for name in names})
            b = pool.submit(second.run, run_id="second", byte_cap=101)
            with pytest.raises(mode.RunInProgress):
                b.result(timeout=10)
            now = (redownload_controls.read, [module.https_connection for module in mode.API_TRANSPORTS], {name: os.environ.get(name) for name in names})
            check(now == installed, "the refused run changed no shared transport function or host variable")
            check(second.bucket.names() == set() and second.site.requests == 0, "the refused run stored and requested nothing")
            release.set()
            owner = a.result(timeout=10)
    finally:
        release.set()
        redownload_controls.read = original_read
        for module, original in original_connections:
            module.https_connection = original
    check(
        len(owner["units"]["completed"]) == 1 and owner["counters"]["bytes_downloaded"] == len(csv_body(1)),
        f"the first run's own accounting: {owner['counters']}",
    )
    check(mode.check_run(storage(first.bucket), owner, []) == [], "the first run passes its evidence step")
    check({name: os.environ.get(name) for name in names} == outside, "the host variables are restored after the first run")
    again = second.run(run_id="second")
    check(len(again["units"]["completed"]) == 1, f"the process is free again after the first run: {again['units']}")


def test_a_run_that_dies_releases_the_process_for_the_next_run(tmp_path: Path) -> None:
    (tmp_path / "crash").mkdir()
    crashing = World(tmp_path / "crash", ["a.csv"])
    crashing.bucket.crash_on_prefix = f"{ROOT}ingestion_units/"
    with pytest.raises(Crash):
        crashing.run()
    (tmp_path / "next").mkdir()
    check(len(World(tmp_path / "next", ["a.csv"]).run()["units"]["completed"]) == 1, "a later run is not refused after a process death")


def test_a_reviewed_redirect_a_unit_installs_does_not_outlive_the_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.acquisition import history_redirects

    shared = dict(transport.SIGNED_REDIRECT_ROUTES)
    installed: list[str] = []

    def install(source: str, target: str) -> None:
        installed.append(source)
        transport.SIGNED_REDIRECT_ROUTES[source] = target

    monkeypatch.setattr(history_redirects, "install_redirect", install)
    world = World(tmp_path, ["a.csv"])
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    (spec,) = specs.values()
    spec["reviewed_unsigned_redirect"] = "https://data.cms.gov/sites/default/files/synthetic/reviewed_target.csv"
    world.write_inputs(specs)
    check(len(world.run()["units"]["completed"]) == 1 and len(installed) == 1, f"the unit installed its reviewed redirect: {installed}")
    check(shared == transport.SIGNED_REDIRECT_ROUTES, "the reviewed redirect routes are the ones the process started with")


def archive_world(tmp_path: Path) -> World:
    world = World(tmp_path, ["a.zip"], {"a.zip": MEMBERS})
    world.bodies[world.units[0]["url"]] = archive(pdf(1), b"id,value\n1,2\n")
    return world


def test_a_stored_member_map_edited_in_place_differs_from_the_digest_its_manifest_lists(tmp_path: Path) -> None:
    world = archive_world(tmp_path)
    world.run()
    ((_, body),) = world.records().items()
    (inventory,) = [key for key in world.bucket.names() if key.endswith("archive_mapping.json")]
    version, stored, fields = world.bucket.objects[inventory]
    world.bucket.objects[inventory] = (version, encoded_json(json.loads(stored) | {"note": "edited after it was listed"}), fields)
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"an edited member map is not a skip: {result['counters']}")
    check(
        [item["unit_key"] for item in result["units"]["refused"]] == [body["unit_key"]] and "digest" in result["units"]["refused"][0]["detail"],
        f"the refusal names the digest: {result['units']}",
    )


@pytest.mark.parametrize("datasets", [2, 3])
def test_a_valid_archive_with_several_dataset_manifests_is_skipped_on_its_next_run(tmp_path: Path, datasets: int) -> None:
    members = [{"member_chain": [f"table{index}.csv"], "role": "data", "dataset_id": f"table{index}"} for index in range(datasets)]
    world = World(tmp_path, ["multi.zip"], {"multi.zip": members})
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as stored:
        for index in range(datasets):
            stored.writestr(f"table{index}.csv", f"id,value\n1,{index}\n".encode())
    world.bodies[world.units[0]["url"]] = body.getvalue()
    first = world.run()
    check(len(first["units"]["completed"]) == 1 and mode.check_run(storage(world.bucket), first, []) == [], f"run 1 completes: {first['units']}")
    ((_, record_body),) = world.records().items()
    check(len(record_body["manifests"]) == datasets, "each dataset folder has its own manifest, each listing the one member map")
    before, asked = listed(world), world.site.requests
    second = world.run()
    check(world.site.requests == asked and second["counters"]["skipped_complete"] == 1, f"run 2 skips the unit: {second['units']}")
    check(mode.check_run(storage(world.bucket), second, before) == [], "the evidence step passes run 2")


def test_a_manifest_that_lists_a_second_distinct_member_map_is_refused(tmp_path: Path) -> None:
    world = archive_world(tmp_path)
    world.run()
    ((key, body),) = world.records().items()

    def add(manifest: dict) -> None:
        (inventory,) = [item for item in manifest["objects"] if item.get("role") == "archive_inventory"]
        manifest["objects"].append(copy.deepcopy(inventory) | {"object": inventory["object"] | {"version_id": "another-version"}})

    forge_manifest(world, key, body, add)
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"a second member map is not a skip: {result['counters']}")
    check(len(result["units"]["refused"]) == 1, f"the unit is refused: {result['units']}")


@pytest.mark.parametrize("direction", ["map_dropped_from_the_specification", "map_added_to_the_specification"])
def test_a_record_stored_with_a_member_map_and_a_unit_without_one_do_not_match_in_either_direction(tmp_path: Path, direction: str) -> None:
    world = archive_world(tmp_path) if direction == "map_dropped_from_the_specification" else World(tmp_path, ["a.csv"])
    world.run()
    ((_, body),) = world.records().items()
    specs = read_json(tmp_path / "capture_specs.json")["specs"]
    (spec,) = specs.values()
    if direction == "map_dropped_from_the_specification":
        del spec["archive_members"]
    else:
        spec["archive_members"] = copy.deepcopy(MEMBERS)
    world.write_inputs(specs)
    forged = body | {"unit_key": world.unit_key()}
    check(forged["unit_key"] != body["unit_key"], "the member map is part of the requested identity")
    plant(world.bucket, record.record_key(ROOT, forged["unit_key"], forged["payload_sha256"]), record.encode(forged))
    asked = world.site.requests
    result = world.run()
    check(result["counters"]["skipped_complete"] == 0 and world.site.requests == asked, f"the other selection's record is not a skip: {result['counters']}")
    check(
        len(result["units"]["refused"]) == 1 and "member map" in result["units"]["refused"][0]["detail"], f"the refusal names the member map: {result['units']}"
    )


def test_the_evidence_step_fails_a_run_whose_record_and_writes_are_not_new_in_the_listing(three: World) -> None:
    result = three.run()
    problems = mode.check_run(storage(three.bucket), result, listed(three))
    check(any("the run record is not new" in problem for problem in problems), f"a run record already in the earlier listing is not new: {problems}")
    check(
        any("recorded write" in problem and "is not a new version" in problem for problem in problems),
        f"a recorded write already listed is not new: {problems}",
    )
