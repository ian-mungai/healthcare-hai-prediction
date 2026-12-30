"""A mapped collection without history under the bucket root is read from ``raw/``: the real driver and the real S3 reader over a versioned bucket stand-in.

The table map, the list of raw read collections, the retired list, the ownership groups and the bootstrap map are the tracked files, so a bucket that holds
only ``raw/`` meets every record that names an object of another bucket. The loader stand-in of the driver E2E replaces Spark.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import itertools
import json
import shutil
import sys
import types
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast

import pytest
from botocore.exceptions import ClientError

from orchestration import raw_lineage
from scripts.acquisition import completion_record
from scripts.lakehouse import bronze, bronze_pin, bronze_run
from scripts.lakehouse import run_bronze_run_e2e as e2e
from tests import test_bronze_completion_records as records
from tests.support import ROOT, check
from tests.test_bronze_loader_retry import harness

READ_RAW = "HAI_READ_RAW_ROOT"
WITHOUT_HISTORY = "HAI_RAW_WITHOUT_HISTORY"
FIELD = "raw_without_history"
CONFIG_FILES = ("bronze_tables.json", bronze.RAW_READ.name, bronze.RETIRED.name)
STAGED = (bronze_run.INVENTORY_FILE, bronze_run.REQUEST_FILE, bronze_run.STAGE_REPORT_FILE)
# One table of each format: the collection, the file it loads, the role and the dataset of that file. census/sahie and census/acs have entries in other
# records of the current bucket (the raw read list, the retired list), and the Illinois collection has no unit in the bootstrap map.
FORMATS: dict[str, tuple[str, str, str, str, str]] = {
    "csv": ("illinois_report_card_csv", "illinois/hospital_report_card", "report.csv", "data", "report"),
    "text_lines": ("cms_occupational_mix_text_lines", "cms/occupational_mix", "occupational_mix.txt", "data", "occmix"),
    "sheet_rows": ("rucc_sheet_rows", "usda/rural_urban_continuum", "codes.xlsx", "data", "rucc"),
    "sas": ("cms_ipps_sas", "cms/ipps", "impact.sas7bdat", "data", "ipps"),
    "pdf_rows": ("cms_hospitals_dictionaries", "cms/hospitals", "HOSPITAL_Data_Dictionary.pdf", "dictionary", "hospitals"),
    "csv_rows": ("acs_documents_csv", "census/acs", "shells.csv", "dictionary", "acs"),
    "json_variables": ("acs_documents_json", "census/acs", "variables.json", "dictionary", "acs"),
    "docx_rows": ("maryland_nurse_support_docx", "maryland/nurse_support", "report.docx", "data", "nurse_support"),
}
TABLES = sorted(entry[0] for entry in FORMATS.values())
CURRENT_INVENTORY = "128930915f446f0b78aa910c94f9a9067a01fab894d1cb284085f927ba2b55a8"  # the inventory of ``current_bucket`` before the setting existed
CURRENT_RECORD = "8d2c83f12de95fc5e00dbabc86c5473889c68aa41a1575bfdd63b583af958a88"  # the run record of ``current_bucket`` before the setting existed
RECORD = f"lakehouse/bronze_runs/{e2e.RUN}/check.json"


class Client(e2e.FakeClient):
    """The S3 client of a versioned bucket. ``cut_off`` answers a version listing without ``IsTruncated``, ``denied`` refuses the listing of a prefix
    and ``unread`` fails the read of a key."""

    def __init__(self) -> None:
        super().__init__()
        self.versions: dict[tuple[str, str], bytes] = {}
        self.hidden: set[str] = set()
        self.cut_off: Callable[[str], bool] = lambda _prefix: False
        self.denied: Callable[[str], bool] = lambda _prefix: False
        self.unread: Callable[[str], bool] = lambda _key: False
        self.listed: list[str] = []
        self.read: list[str] = []

    def store(self, key: str, data: bytes) -> str:
        version = f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}"
        self.versions[(key, version)] = data
        return version

    def get_paginator(self, operation: str) -> Any:
        check(operation == "list_object_versions", operation)
        return self

    def paginate(self, *, Bucket: str, Prefix: str) -> Iterator[dict[str, Any]]:
        self.listed.append(Prefix)
        if self.denied(Prefix):
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "stand-in"}}, "ListObjectVersions")
        found = [{"Key": key, "VersionId": version, "IsLatest": key not in self.hidden} for key, version in sorted(self.versions) if key.startswith(Prefix)]
        markers = [{"Key": key, "VersionId": "marker", "IsLatest": True} for key in sorted(self.hidden) if key.startswith(Prefix)]
        yield {"Versions": found, "DeleteMarkers": markers} | ({} if self.cut_off(Prefix) else {"IsTruncated": False})

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        self.read.append(arguments["Key"])
        if self.unread(arguments["Key"]):
            raise ClientError({"Error": {"Code": "SlowDown", "Message": "stand-in"}}, "GetObject")
        if "VersionId" in arguments:
            return {"Body": io.BytesIO(self.versions[(arguments["Key"], arguments["VersionId"])])}
        return super().get_object(**arguments)

    def download_file(self, Bucket: str, Key: str, Filename: str, ExtraArgs: dict[str, str]) -> None:
        Path(Filename).write_bytes(self.versions[(Key, ExtraArgs["VersionId"])])


def capture(
    client: Client,
    root: str,
    collection: str,
    dataset: str,
    file_name: str,
    data: bytes,
    role: str = "data",
    snapshot: str = "first",
    unit: str = "",
    source: str = "TEST",
) -> str:
    """Store one file, its manifest and, under ``raw/``, the completion record of its unit, as the capture writer does. Return the object key."""
    sha = hashlib.sha256(data).hexdigest()
    base = f"{root}{collection}/manifests/release_date=2026-01-01/{snapshot}/{dataset}"
    key = f"{root}{collection}/datasets/{dataset}/release_date=2026-01-01/{sha}/{file_name}"
    item = {"key": key, "version_id": client.store(key, data), "sha256": sha, "byte_count": len(data)}
    manifest = {"snapshot_id": snapshot, "source_id": source, "dataset_id": dataset, "release_id": "2026-01-01"}
    entry = {"role": role, "dataset_id": dataset, "object": {"bucket": e2e.BUCKET, **item}}
    bodies = {"receipt.json": b'{"kind":"receipt"}', "manifest.json": json.dumps(manifest | {"objects": [entry]}).encode()}
    stored = {
        name: {
            "key": f"{base}/{name}",
            "version_id": client.store(f"{base}/{name}", body),
            "sha256": hashlib.sha256(body).hexdigest(),
            "byte_count": len(body),
        }
        for name, body in bodies.items()
    }
    if root != "raw/":
        return key
    unit = unit or hashlib.sha256(f"{collection} {dataset} {file_name}".encode()).hexdigest()
    named = {"role": role, **item}
    triples = [["data", file_name, sha]] if role == "data" else []
    record = {
        "kind": completion_record.KIND,
        "schema_version": completion_record.SCHEMA_VERSION,
        "unit_key": unit,
        "payload_sha256": hashlib.sha256(completion_record.canonical(triples)).hexdigest(),
        "collection": collection,
        "source_id": source,
        "mode": "direct",
        "run_id": "bronze_aaaaaaaa",
        "code_sha256": "c" * 64,
        "bundle_sha256": "d" * 64,
        "retrieved_at_utc": "2026-11-01T10:00:00Z",
        "receipt": stored["receipt.json"],
        "manifests": [stored["manifest.json"]],
        "data_objects": [{**named, "stored_file_name": file_name}] if role == "data" else [],
        "other_objects": [] if role == "data" else [named],
    }
    client.store(f"raw/{completion_record.UNITS_FOLDER}{unit}/{record['payload_sha256']}.json", completion_record.canonical(record) + b"\n")
    return key


def raw_captures(client: Client) -> dict[str, str]:
    """One raw capture for the table of each format. Return the object key by table."""
    return {
        table: capture(client, "raw/", collection, dataset, name, f"synthetic {kind}".encode(), role)
        for kind, (table, collection, name, role, dataset) in FORMATS.items()
    }


class Run:
    """The driver over one versioned bucket, with the tracked configuration files in its code folder."""

    def __init__(self, case: e2e.Case) -> None:
        self.case, self.client = case, Client()
        cast(Any, e2e.STORAGE)[:] = [bronze.S3Storage.from_client(self.client)]
        for name, label in itertools.product(CONFIG_FILES, ("w", "dry")):
            shutil.copy(ROOT / "config/lakehouse" / name, case.work(label) / "code/config/lakehouse" / name)

    def stage(self) -> int:
        """The stage job, then what the launch hands to the phases: the staged files and the digests the preflight bound."""
        code = self.case.phase("stage", staged=True)
        if code == 0:
            for name in STAGED:
                e2e.STAGED[name] = self.client.puts[bronze_run.STAGE_KEY.format(run=e2e.RUN, name=name)]
            self.case.shas = (self.digest(bronze_run.REQUEST_FILE), self.digest(bronze_run.INVENTORY_FILE))
        return code

    @staticmethod
    def digest(name: str) -> str:
        return hashlib.sha256(e2e.STAGED[name]).hexdigest()

    @property
    def inventory(self) -> dict[str, Any]:
        document: dict[str, Any] = json.loads(e2e.STAGED[bronze_run.INVENTORY_FILE])
        return document

    @property
    def tables(self) -> list[str]:
        names: list[str] = json.loads(e2e.STAGED[bronze_run.REQUEST_FILE])["tables"]
        return names

    def chain(self, **options: Any) -> list[int]:
        return self.case.chain(tables=",".join(self.tables), staged=True, **options)

    def objects(self) -> dict[str, str]:
        return {row[0]: row[1] for row in self.inventory["objects"]}


@pytest.fixture
def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Run]:
    monkeypatch.setenv(READ_RAW, "true")
    monkeypatch.delenv(WITHOUT_HISTORY, raising=False)
    # The retired list of the current bucket names thousands of objects that no fixture holds. A case that needs the tracked list copies it.
    with e2e.patched(tmp_path) as case, contextlib.chdir(ROOT):
        yield Run(case)


def without_retired(run: Run) -> None:
    (run.case.work() / "code" / bronze.RETIRED).unlink()


# --- the current set: the new setting is off ---


def current_bucket(run: Run) -> dict[str, str]:
    """A bucket like the current one: one collection with root history only, one that also has a raw capture and one raw-only collection, none listed."""
    without_retired(run)
    return {
        "root": capture(run.client, "", "maryland/nurse_support", "nurse_support", "report.docx", b"root report"),
        "both": capture(run.client, "", "cms/ipps", "ipps", "impact.sas7bdat", b"root impact"),
        "ignored": capture(run.client, "raw/", "cms/ipps", "ipps", "impact.sas7bdat", b"raw impact", snapshot="second"),
        "raw_only": capture(run.client, "raw/", "illinois/hospital_report_card", "report", "report.csv", b"raw report"),
    }


def test_the_current_set_keeps_its_inventory_byte_for_byte_and_leaves_a_raw_only_collection_out(run: Run) -> None:
    keys = current_bucket(run)
    e2e.CLOCK[0] = 0
    check(run.stage() == 0, run.case.err)
    check(run.objects() == {"maryland_nurse_support_docx": keys["root"], "cms_ipps_sas": keys["both"]}, f"{run.objects()}")
    check(run.digest(bronze_run.INVENTORY_FILE) == CURRENT_INVENTORY, f"the inventory bytes changed: {run.digest(bronze_run.INVENTORY_FILE)}")
    check("illinois_report_card_csv" in json.loads(e2e.STAGED[bronze_run.REQUEST_FILE])["skipped_tables"], "the raw-only table is not left out")
    check(run.chain() == [0, 0, 0], run.case.err)
    record = hashlib.sha256(run.client.puts[RECORD]).hexdigest()
    check(record == CURRENT_RECORD, f"the run record bytes changed: {record}")


def test_the_current_set_refuses_an_empty_bucket_on_the_retired_list(run: Run) -> None:
    capture(run.client, "", "cms/ipps", "ipps", "impact.sas7bdat", b"root impact")
    check(run.stage() == 1 and "the retired list entry matches no manifest object" in run.case.err, run.case.err)


# --- a new bucket: the setting is on and no collection has history under the bucket root ---


def switched(run: Run, monkeypatch: pytest.MonkeyPatch) -> Run:
    monkeypatch.setenv(WITHOUT_HISTORY, "true")
    return run


def mapped() -> list[str]:
    return sorted({table["collection"] for table in json.loads((ROOT / bronze.TABLE_MAP).read_text())["tables"]})


def test_a_bucket_that_holds_only_raw_gives_a_complete_inventory_pin_load_and_check_for_each_format(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    check(run.objects() == keys and len(run.inventory["objects"]) == len(FORMATS), f"{run.objects()}")
    check(sorted(run.tables) == TABLES, f"the request names {run.tables}")
    check(run.inventory[FIELD] == mapped(), f"the inventory holds the decision for every mapped collection: {run.inventory.get(FIELD)}")
    check(run.chain(label="dry", extra=["--dry-run"]) == [0, 0, 0], run.case.err)
    plan = json.loads((run.case.work("dry") / "state" / e2e.RUN / bronze_run.PLAN_FILE).read_text())
    check(sorted((item["table"], item["key"]) for item in plan["objects"]) == sorted(keys.items()), "the dry run reads and hashes every raw object once")
    check(run.chain() == [0, 0, 0], run.case.err)
    record = json.loads(run.client.puts[RECORD])
    check(sorted((item["table"], item["key"]) for item in record["objects"]) == sorted(keys.items()), "the run record names every raw object once")
    check(record.get(FIELD) == mapped(), f"the run record holds the decision: {record.get(FIELD)}")
    raw_lineage.loaded_objects(record, RECORD, e2e.RUN)
    mirror = e2e.attempts()[-1]["mirror"]
    check(mirror["tables"]["acs_api_profile"] == e2e.bronze_mirror.left_out_outcome(("raw/",)), f"the hook lists another root: {mirror['tables']}")


def test_an_empty_bucket_stages_nothing_and_says_so(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    check(switched(run, monkeypatch).stage() == 1 and "the source inventory has no objects" in run.case.err, run.case.err)
    check(run.client.puts == {}, "nothing is staged")


def test_a_unit_of_the_bootstrap_map_loads_in_a_new_bucket(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    """The map names the current bucket's root capture of each bootstrap unit. In a new bucket the unit's own completion record has nothing to replace."""
    units = json.loads((ROOT / "config/lakehouse/bootstrap_predecessors.json").read_text())["units"]
    unit = next(item for item in units if item["collection"] == "cms/ipps")
    client = switched(run, monkeypatch).client
    key = capture(client, "raw/", "cms/ipps", "ipps", "impact.sas7bdat", b"impact", unit=unit["unit_sha256"], source=unit["source_id"])
    check(run.stage() == 0 and run.objects() == {"cms_ipps_sas": key}, run.case.err)
    run.client.listed.clear()
    check(run.stage() == 0, run.case.err)
    check(all(prefix.startswith("raw/") for prefix in run.client.listed), f"a retry looks for the root capture of the unit: {run.client.listed}")
    check(run.chain() == [0, 0, 0], run.case.err)


def test_a_collection_with_root_history_keeps_its_present_behavior_beside_one_without(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = current_bucket(switched(run, monkeypatch))
    check(run.stage() == 0, run.case.err)
    wanted = {"maryland_nurse_support_docx": keys["root"], "cms_ipps_sas": keys["both"], "illinois_report_card_csv": keys["raw_only"]}
    check(run.objects() == wanted, f"{run.objects()}")
    decided = set(run.inventory[FIELD])
    check(set(mapped()) - decided == {"maryland/nurse_support", "cms/ipps"}, f"{decided}")
    check(run.chain() == [0, 0, 0], run.case.err)


def test_the_run_record_holds_an_empty_decision(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every mapped collection of this bucket has a manifest under the root, so the run decides that it reads none from ``raw/`` alone."""
    current_bucket(switched(run, monkeypatch))
    for collection in mapped():
        manifest = {"snapshot_id": "none", "source_id": "TEST", "dataset_id": "none", "release_id": "2026-01-01", "objects": []}
        run.client.store(f"{collection}/manifests/none/manifest.json", json.dumps(manifest).encode())
    check(run.stage() == 0 and run.inventory[FIELD] == [], run.case.err)
    check(run.chain() == [0, 0, 0], run.case.err)
    record = json.loads(run.client.puts[RECORD])
    check(record.get(FIELD) == [], f"{sorted(record)}")
    raw_lineage.loaded_objects(record, RECORD, e2e.RUN)


@pytest.mark.parametrize("value", ["cms/ipps", [1], None, {"cms/ipps": 1}], ids=["a text", "a number", "null", "an object"])
def test_the_reader_of_the_run_record_refuses_a_malformed_decision(run: Run, monkeypatch: pytest.MonkeyPatch, value: Any) -> None:
    raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0 and run.chain() == [0, 0, 0], run.case.err)
    record = json.loads(run.client.puts[RECORD]) | {FIELD: value}
    with pytest.raises(raw_lineage.LineageRefused, match=f"{FIELD} is not a list of collection names"):
        raw_lineage.loaded_objects(record, RECORD, e2e.RUN)


# --- the decision is made once and stored ---


def test_every_later_step_and_a_retry_use_the_stored_decision_when_root_history_appears(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    first = dict(e2e.STAGED)
    run.client.listed.clear()
    capture(run.client, "", "maryland/nurse_support", "nurse_support", "report.docx", b"late root report")
    # This collection's table was left out, so the pin lists its sources again: it must list raw/ alone, as the stored decision says.
    capture(run.client, "", "census/sahie", "sahie", "sahie_2020.csv", b"late root sahie")
    check(run.stage() == 0 and dict(e2e.STAGED) == first, f"a retry of the stage keeps the decision: {run.case.err}")
    check(run.chain(label="dry", extra=["--dry-run"]) == [0, 0, 0], run.case.err)
    check(run.chain() == [0, 0, 0] and run.objects() == keys, run.case.err)
    roots = {prefix for prefix in run.client.listed if not prefix.startswith("raw/")}
    check(roots == set(), f"a later step listed the bucket root again: {sorted(roots)}")


def test_a_run_staged_before_the_setting_keeps_the_present_behavior_after_it(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    current_bucket(run)
    check(run.stage() == 0, run.case.err)
    switched(run, monkeypatch)
    check(run.stage() == 0 and FIELD not in run.inventory, run.case.err)
    check(run.chain() == [0, 0, 0], run.case.err)


def test_a_retry_with_the_setting_removed_keeps_the_stored_decision(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    """The tracked retired list names objects of another bucket: a retry that forgets the decision asks for them under the bucket root."""
    keys = raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    first = dict(e2e.STAGED)
    monkeypatch.delenv(WITHOUT_HISTORY)
    run.client.listed.clear()
    check(run.stage() == 0 and dict(e2e.STAGED) == first, f"the retry keeps the staged files: {run.case.err}")
    check(run.chain() == [0, 0, 0] and run.objects() == keys, run.case.err)
    check(all(prefix.startswith("raw/") for prefix in run.client.listed), f"a later step listed the bucket root: {run.client.listed}")


@pytest.mark.parametrize("on", [True, False], ids=["setting on", "setting off"])
def test_a_stage_that_cannot_read_what_is_staged_stops_before_it_decides(run: Run, monkeypatch: pytest.MonkeyPatch, on: bool) -> None:
    raw_captures(switched(run, monkeypatch).client)
    if not on:
        monkeypatch.delenv(WITHOUT_HISTORY)
    run.client.unread = lambda key: key.endswith(bronze_run.INVENTORY_FILE)
    with pytest.raises(ClientError, match="SlowDown"):
        run.stage()
    check(run.client.puts == {} and run.client.listed == [], f"nothing is discovered or staged: {run.client.listed}")


@pytest.mark.parametrize("failure", ["cut_off", "denied"])
def test_a_listing_that_fails_or_is_cut_off_is_an_error_and_never_no_history(run: Run, monkeypatch: pytest.MonkeyPatch, failure: str) -> None:
    raw_captures(switched(run, monkeypatch).client)
    setattr(run.client, failure, lambda prefix: prefix.startswith("cms/ipps/"))
    if failure == "denied":
        with pytest.raises(ClientError, match="AccessDenied"):
            run.stage()
    else:
        check(run.stage() == 1 and "cms/ipps/manifests/: a listing page does not say whether it is the last one" in run.case.err, run.case.err)
    check(run.client.puts == {}, "nothing is staged")


def test_a_root_folder_emptied_by_mistake_is_refused_and_not_switched(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    raw_captures(switched(run, monkeypatch).client)
    capture(run.client, "", "cms/ipps", "ipps", "impact.sas7bdat", b"root impact")
    run.client.hidden = {key for key, _ in run.client.versions if key.startswith("cms/ipps/")}
    check(run.stage() == 1 and "cms/ipps: every manifest under the bucket root is deleted" in run.case.err, run.case.err)
    check(run.client.puts == {}, "nothing is staged")


def test_a_root_object_that_is_no_manifest_is_no_history(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = raw_captures(switched(run, monkeypatch).client)
    run.client.store("cms/ipps/manifests/release_date=2026-01-01/first/ipps/receipt.json", b"{}")
    check(run.stage() == 0 and run.objects() == keys, run.case.err)


# --- the setting and the stored field ---


def test_the_setting_without_the_raw_read_is_refused(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    raw_captures(switched(run, monkeypatch).client)
    monkeypatch.delenv(READ_RAW)
    check(run.stage() == 1 and f"{WITHOUT_HISTORY} needs {READ_RAW}" in run.case.err, run.case.err)


def test_a_reader_that_brings_no_decision_is_refused_while_the_setting_is_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(READ_RAW, "true")
    monkeypatch.setenv(WITHOUT_HISTORY, "true")
    with pytest.raises(bronze.BronzeError, match="has not decided which collections it reads from raw/"):
        bronze.source_roots({bronze.RAW_READ.stem: []}, "cms/ipps")


def test_a_stored_decision_is_refused_where_raw_cannot_be_read(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    monkeypatch.delenv(READ_RAW)
    monkeypatch.delenv(WITHOUT_HISTORY)
    check(run.case.phase("pin", tables=",".join(run.tables), staged=True) == 1 and "this task cannot read raw/" in run.case.err, run.case.err)


BAD_FIELDS: dict[str, Any] = {
    "a_text": "cms/ipps",
    "a_number": [1],
    "an_object": {"cms/ipps": 1},
    "unsorted": ["cms/ipps", "census/acs"],
    "repeated": ["cms/ipps", "cms/ipps"],
    "unknown": ["cms/unknown"],
    "another_field": [],
}


@pytest.mark.parametrize("name", sorted(BAD_FIELDS))
def test_a_malformed_stored_decision_is_refused(run: Run, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    field = "another_field" if name == "another_field" else FIELD
    e2e.STAGED[bronze_run.INVENTORY_FILE] = json.dumps(run.inventory | {field: BAD_FIELDS[name]}).encode()
    request = json.loads(e2e.STAGED[bronze_run.REQUEST_FILE]) | {"inventory_sha256": run.digest(bronze_run.INVENTORY_FILE)}
    e2e.STAGED[bronze_run.REQUEST_FILE] = json.dumps(request).encode()
    run.case.shas = (run.digest(bronze_run.REQUEST_FILE), run.digest(bronze_run.INVENTORY_FILE))
    messages = {"unknown": "cms/unknown is not a collection of the table map", "another_field": "the source inventory needs exactly version, tables"}
    message = messages.get(name, f"{FIELD} is not a sorted list of collection names")
    check(run.case.phase("pin", tables=",".join(run.tables), staged=True) == 1 and message in run.case.err, run.case.err)


@pytest.mark.parametrize("target", ["real", "qualify"])
def test_the_owner_inventory_stores_the_decision_of_the_collections_its_role_may_list(run: Run, monkeypatch: pytest.MonkeyPatch, target: str) -> None:
    keys = raw_captures(switched(run, monkeypatch).client)
    if target == "qualify":  # the qualification role lists its one collection only
        run.client.denied = lambda prefix: not prefix.removeprefix("raw/").startswith(("maryland/nurse_support/", "ingestion_"))
    out = run.case.root / "staged"
    arguments = ["inventory", "--run", e2e.RUN, "--code", str(run.case.work() / "code"), "--bucket", e2e.BUCKET, "--target", target, "--out", str(out)]
    check(bronze_run.main([*arguments, "--tables", "maryland_nurse_support_docx"]) == 0, "the owner inventory is written")
    for name in STAGED:
        if (out / name).exists():
            e2e.STAGED[name] = (out / name).read_bytes()
    run.case.shas = (run.digest(bronze_run.REQUEST_FILE), run.digest(bronze_run.INVENTORY_FILE))
    check(run.inventory[FIELD] == (mapped() if target == "real" else ["maryland/nurse_support"]), f"{run.inventory[FIELD]}")
    check(run.chain(target=target) == [0, 0, 0], run.case.err)
    check(run.objects() == {"maryland_nurse_support_docx": keys["maryland_nurse_support_docx"]}, f"{run.objects()}")


MARYLAND = "maryland_nurse_support_docx"


class Owner:
    """The owner ``inventory`` phase of one run in one output folder, over a new bucket. ``files`` holds the bytes of every file of the folder."""

    def __init__(self, run: Run) -> None:
        self.run, self.out = run, run.case.root / "staged"

    def __call__(self, *extra: str, tables: str = MARYLAND, target: str = "real", name: str = e2e.RUN, bucket: str = e2e.BUCKET) -> tuple[int, str]:
        code = str(self.run.case.work() / "code")
        arguments = ["inventory", "--run", name, "--code", code, "--bucket", bucket, "--tables", tables, "--target", target, "--out", str(self.out)]
        with contextlib.redirect_stderr(io.StringIO()) as error:
            status = bronze_run.main([*arguments, *extra])
        return status, error.getvalue()

    @property
    def files(self) -> dict[str, bytes]:
        return {path.name: path.read_bytes() for path in self.out.iterdir()}

    def older_captures(self) -> None:
        """An older capture of the requested collection and of a left-out one, under the bucket root."""
        capture(self.run.client, "", "maryland/nurse_support", "nurse_support", "report.docx", b"older root report")
        capture(self.run.client, "", "cdc/places", "places", "rows.csv", b"older root places")


@pytest.fixture
def owner(run: Run, monkeypatch: pytest.MonkeyPatch) -> Owner:
    without_retired(run)
    raw_captures(switched(run, monkeypatch).client)
    return Owner(run)


@pytest.mark.parametrize("on", [True, False], ids=["setting on", "setting removed"])
@pytest.mark.parametrize(
    "lost", [(), (bronze_run.REQUEST_FILE,), (bronze_run.STAGE_REPORT_FILE, bronze_run.REQUEST_FILE)], ids=["done", "no request", "inventory only"]
)
def test_a_repeated_owner_run_keeps_its_inventory_when_an_older_capture_arrives(
    owner: Owner, monkeypatch: pytest.MonkeyPatch, lost: tuple[str, ...], on: bool
) -> None:
    status, error = owner()
    check(status == 0, error)
    first = owner.files
    check(set(STAGED) <= set(first), f"{sorted(first)}")
    for name in lost:
        (owner.out / name).unlink()
    owner.older_captures()
    if not on:
        monkeypatch.delenv(WITHOUT_HISTORY)
    status, error = owner()
    check(status == 0, error)
    changed = [name for name in first if owner.files.get(name) != first[name]]
    check(set(owner.files) == set(first) and changed == [], f"the repeated run changed {changed}")
    for name in STAGED:
        e2e.STAGED[name] = first[name]
    owner.run.case.shas = (owner.run.digest(bronze_run.REQUEST_FILE), owner.run.digest(bronze_run.INVENTORY_FILE))
    check(owner.run.chain() == [0, 0, 0], owner.run.case.err)


OTHER_REQUESTS: dict[str, dict[str, Any]] = {
    "tables": {"tables": "cms_ipps_sas"},
    "more_tables": {"tables": f"{MARYLAND},cms_ipps_sas"},
    "target": {"target": "qualify"},
    "dry_run": {"extra": ["--dry-run"]},
    "run": {"name": "bronze_ffffffff"},
    "bucket": {"bucket": "hai-other-bucket"},
}


@pytest.mark.parametrize("lost", [(), (bronze_run.STAGE_REPORT_FILE, bronze_run.REQUEST_FILE)], ids=["done", "inventory only"])
@pytest.mark.parametrize("name", sorted(OTHER_REQUESTS))
def test_an_owner_run_that_asks_for_something_else_in_the_same_folder_is_refused(owner: Owner, name: str, lost: tuple[str, ...]) -> None:
    status, error = owner()
    check(status == 0, error)
    for file in lost:
        (owner.out / file).unlink()
    first = owner.files
    owner.run.client.listed.clear()
    changed = dict(OTHER_REQUESTS[name])
    status, error = owner(*changed.pop("extra", []), **changed)
    check(status == 1 and "holds the staged files of another request" in error, f"exit {status}: {error}")
    check(owner.files == first and owner.run.client.listed == [], "nothing is overwritten or listed")


def test_an_owner_run_refuses_a_folder_whose_files_name_no_request(owner: Owner) -> None:
    owner.out.mkdir()
    (owner.out / bronze_run.INVENTORY_FILE).write_bytes(b"{}")
    status, error = owner()
    check(status == 1 and "holds the staged files of another request" in error, f"exit {status}: {error}")
    check(owner.files == {bronze_run.INVENTORY_FILE: b"{}"}, "nothing is overwritten")


@pytest.mark.parametrize("name", STAGED)
def test_a_repeated_owner_run_refuses_a_staged_file_that_differs_and_overwrites_nothing(owner: Owner, name: str) -> None:
    status, error = owner()
    check(status == 0, error)
    document = json.loads((owner.out / name).read_bytes())
    if name == bronze_run.STAGE_REPORT_FILE:
        document["skipped_count"] += 1
    elif name == bronze_run.REQUEST_FILE:
        document["dry_run"] = True
    else:
        document["documents"] = []
    (owner.out / name).write_text(json.dumps(document))
    first = owner.files
    status, error = owner()
    check(status == 1 and "differs from what this run would write" in error, f"exit {status}: {error}")
    check(owner.files == first, "nothing is overwritten")


@pytest.mark.parametrize("lost", [(bronze_run.REQUEST_FILE,), (bronze_run.STAGE_REPORT_FILE, bronze_run.REQUEST_FILE)], ids=["no request", "inventory only"])
def test_an_interrupted_owner_run_refuses_an_inventory_that_differs_from_the_one_it_wrote(owner: Owner, lost: tuple[str, ...]) -> None:
    status, error = owner()
    check(status == 0, error)
    for name in lost:
        (owner.out / name).unlink()
    inventory = owner.out / bronze_run.INVENTORY_FILE
    inventory.write_text(json.dumps({**json.loads(inventory.read_bytes()), "documents": []}))
    first = owner.files
    owner.run.client.listed.clear()
    status, error = owner()
    check(status == 1 and f"{bronze_run.INVENTORY_FILE} is there and differs from what this run would write" in error, f"exit {status}: {error}")
    check(owner.files == first and owner.run.client.listed == [], "nothing is overwritten or listed")


def test_an_owner_run_that_stopped_before_its_inventory_lists_the_sources_again(owner: Owner) -> None:
    status, error = owner()
    check(status == 0, error)
    first = owner.files
    for name in STAGED:
        (owner.out / name).unlink()
    owner.older_captures()
    status, error = owner()
    check(status == 0, error)
    check(owner.files[bronze_run.INVENTORY_FILE] != first[bronze_run.INVENTORY_FILE], "the new capture is listed")
    second = owner.files
    status, error = owner()
    check(status == 0 and owner.files == second, f"the finished run is repeatable: exit {status}: {error}")


def test_a_finished_owner_run_keeps_its_request_when_a_left_out_table_gets_a_capture(owner: Owner) -> None:
    status, error = owner()
    check(status == 0, error)
    first = owner.files
    capture(owner.run.client, "raw/", "census/sahie", "sahie", "sahie_2020.csv", b"new raw sahie")
    owner.run.client.listed.clear()
    status, error = owner()
    check(status == 0 and owner.files == first and owner.run.client.listed == [], f"exit {status}: {error} {owner.run.client.listed}")


def test_an_interrupted_owner_run_refuses_a_left_out_table_that_has_a_capture_now(owner: Owner) -> None:
    """The report of the first attempt names the table as absent. The repeated run lists it, finds a source and does not replace the report."""
    status, error = owner()
    check(status == 0, error)
    (owner.out / bronze_run.REQUEST_FILE).unlink()
    first = owner.files
    left_out = {item["table"] for item in json.loads(first[bronze_run.STAGE_REPORT_FILE])["skipped_tables"]}
    check("sahie" in left_out, f"{left_out}")
    capture(owner.run.client, "raw/", "census/sahie", "sahie", "sahie_2020.csv", b"new raw sahie")
    status, error = owner()
    check(status == 1 and f"{bronze_run.STAGE_REPORT_FILE} is there and differs from what this run would write" in error, f"exit {status}: {error}")
    check(owner.files == first, "nothing is overwritten")


def test_the_check_refuses_a_loader_that_used_another_decision(run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    raw_captures(switched(run, monkeypatch).client)
    check(run.stage() == 0, run.case.err)
    for phase in ("pin", "load"):
        check(run.case.phase(phase, tables=",".join(run.tables), staged=True) == 0, run.case.err)
    (path,) = (run.case.work() / "code" / bronze_run.REPORT_FOLDER).glob("report_*.json")
    report = json.loads(path.read_text())
    for changed in ({**report, FIELD: []}, {name: value for name, value in report.items() if name != FIELD}):
        path.write_text(json.dumps(changed))
        run.case.err = ""
        check(run.case.phase("check", tables=",".join(run.tables), staged=True) == 1 and "read other collections from raw/" in run.case.err, run.case.err)


# --- the loader itself (the real ``bronze.main`` with an inert Spark) ---


def loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, history: list[tuple[str, str, bool]], *, on: bool = True) -> types.SimpleNamespace:
    """The loader with a published generation that was loaded from ``raw/``, an unlisted collection and ``history`` as the version history of the root."""
    case = harness(tmp_path, monkeypatch)
    case.config[bronze.RAW_READ.stem] = []
    case.pinned["on"] = False
    case.asked = []

    def list_history(bucket: str, prefix: str) -> list[tuple[str, str, bool]]:
        case.asked.append(prefix)
        return history

    case.lake.list_history = list_history
    if on:
        monkeypatch.setenv(WITHOUT_HISTORY, "true")
    return case


def from_root(case: types.SimpleNamespace) -> None:
    """Make the published generation one that was loaded from the bucket root."""
    for row in case.state["rows"]:
        row["manifest_key"] = (row["manifest_key"] or "").removeprefix("raw/")


def test_a_loader_started_by_hand_decides_once_and_reports_the_decision(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = loader(tmp_path, monkeypatch, [])
    status, error = case.run()
    check(status == 0 and case.loads == [2], error)
    check(case.asked == [f"{records.COLLECTION}/manifests/"], f"the root history is listed once: {case.asked}")
    check(not any(prefix.startswith(records.COLLECTION) for prefix in case.lake.listed[case.marks["listed"] :]), "the bucket root is not read")
    (report,) = (tmp_path / "reports").glob("report_*.json")
    check(json.loads(report.read_text())[FIELD] == [records.COLLECTION], "the report names the collections read from raw/")


@pytest.mark.parametrize("on", [True, False], ids=["setting on", "setting removed"])
def test_a_loader_with_an_inventory_takes_the_decision_from_it_and_lists_no_history(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, on: bool) -> None:
    """The stage decided on a map of its own. The loader reads the table map afresh, so only the inventory can tell it the decision."""
    case = loader(tmp_path, monkeypatch, [(f"{records.COLLECTION}/manifests/late/manifest.json", "v1", False)], on=on)
    decided = {**case.config, FIELD: [records.COLLECTION]}
    case.inventory_file.write_bytes(bronze_pin.inventory_bytes(bronze_pin.build_inventory(case.lake, records.BUCKET, decided, records.BOTH)))
    records.capture(case.lake, root="", snapshot="CA__late", files=[("data", "data.csv", b"a\n1\n"), ("dictionary", "notes.csv", b"n\n1\n")])
    check(FIELD not in case.config, "the loader is handed the decision")
    status, error = case.invoke(["--tables", ",".join(records.BOTH), "--inventory", str(case.inventory_file)], records.BOTH)
    check(status == 0 and case.loads == [2] and case.asked == [], f"{error} {case.asked}")
    (report,) = (tmp_path / "reports").glob("report_*.json")
    check(json.loads(report.read_text()).get(FIELD) == [records.COLLECTION], "the report names the stored decision")


def test_root_history_that_appears_after_a_first_load_from_raw_is_refused_before_any_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = loader(tmp_path, monkeypatch, [(f"{records.COLLECTION}/manifests/late/manifest.json", "v1", False)])
    records.capture(case.lake, root="", snapshot="CA__late", files=[("data", "data.csv", b"a\n1\n"), ("dictionary", "notes.csv", b"n\n1\n")])
    status, error = case.run()
    check(status == 1 and f"{records.COLLECTION}: hospital_notes was loaded from raw/, and the bucket root now holds manifests" in error, error)
    check(case.writes == [] and case.loads == [], f"nothing is written: {case.writes}")


def test_a_load_does_not_switch_to_raw_when_the_published_captures_came_from_the_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = loader(tmp_path, monkeypatch, [])
    from_root(case)
    status, error = case.run()
    check(status == 1 and f"{records.COLLECTION}: hospital_notes was loaded from the bucket root, which now holds no manifest" in error, error)
    check(case.writes == [] and case.loads == [], f"nothing is written: {case.writes}")


def test_the_current_set_refuses_to_leave_out_a_published_table_whose_root_folder_is_empty(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = loader(tmp_path, monkeypatch, [], on=False)
    from_root(case)
    status, error = case.run(tables=["hospitals"], unsourced=("hospital_notes",))
    check(status == 1 and "hospital_notes: has published observations, so it cannot be left out of the load" in error, error)
    check(case.writes == [] and case.asked == [], "nothing is written and no history is listed")


# --- the fixed counts of the table map describe the captures under the current bucket's root ---


class Rows:
    """The rows of one bronze table as (file digest, row number), grouped by digest and aggregated as Spark does."""

    def __init__(self, rows: list[tuple[str, int]]) -> None:
        self.rows = rows
        self.columns = sorted(bronze.bronze_consumer_columns.load(bronze.CONSUMER_COLUMNS)["cms_hai_hospital"].columns or ())

    def groupBy(self, name: str) -> Rows:
        check(name == "_member_sha256", name)
        return self

    def agg(self, *columns: Any) -> Table:
        groups: dict[str, list[int]] = {}
        for digest, number in self.rows:
            groups.setdefault(digest, []).append(number)
        return Table([{"_member_sha256": digest} | {label: compute(numbers) for label, compute in columns} for digest, numbers in groups.items()])


class Table:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def count(self) -> int:
        return len(self.rows)

    def collect(self) -> list[dict[str, Any]]:
        return self.rows

    def agg(self, name: str) -> types.SimpleNamespace:
        return types.SimpleNamespace(collect=lambda: [[sum(row[name] for row in self.rows) or None]])


def aggregate(compute: Callable[[list[int]], int]) -> Any:
    return lambda _column: types.SimpleNamespace(alias=lambda label: (label, compute))


def verified(monkeypatch: pytest.MonkeyPatch, config: dict[str, Any], rows: dict[str, list[int]], keys: dict[str, str] | None = None) -> dict[str, Any]:
    """``bronze.verify`` of ``cms_hai_hospital`` with two pinned files, a and b, and a table that holds the row numbers ``rows`` of each file. ``keys`` gives
    a file the object key of another one."""
    functions = types.ModuleType("pyspark.sql.functions")
    functions.__dict__.update(max=aggregate(max), count=aggregate(len), countDistinct=aggregate(lambda numbers: len(set(numbers))), lit=lambda value: value)
    functions.__dict__.update(sum=lambda name: name)
    package = types.ModuleType("pyspark.sql")
    package.__dict__.update(functions=functions)
    for name, module in {"pyspark": types.ModuleType("pyspark"), "pyspark.sql": package, "pyspark.sql.functions": functions}.items():
        monkeypatch.setitem(sys.modules, name, module)
    frame = Rows([(name * 64, number) for name, numbers in rows.items() for number in numbers])
    spark = types.SimpleNamespace(table=lambda _name: frame, catalog=types.SimpleNamespace(tableExists=lambda _name: False))
    inputs = [{"table": "cms_hai_hospital", "object_key": key, "sha256": key * 64} for key in ("a", "b")]
    counts = {"cms_hai_hospital": {(keys or {}).get(name, name): (len(numbers), 1) for name, numbers in rows.items()}}
    result: dict[str, Any] = bronze.verify(spark, config, inputs, "bronze", counts)["cms_hai_hospital"]
    return result


WHOLE = {"a": [1, 2], "b": [1, 2, 3]}


def test_the_fixed_counts_hold_for_root_captures_and_the_pinned_files_replace_them_for_raw_ones(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(ROOT)
    config = bronze.load_table_map()
    present = verified(monkeypatch, config, WHOLE)
    check(present["passed"] is False and present["distinct_files_match_expected"] is False and present["distinct_rows_match_expected"] is False, f"{present}")
    new = verified(monkeypatch, {**config, FIELD: ["cms/hospitals"]}, WHOLE)
    check(new["passed"] is True and new["distinct_files_match_expected"] is True and new["file_rows_match_row_numbers"] is True, f"{new}")
    check("distinct_rows_match_expected" not in new and new["fixed_counts"] == "not applied: they count captures under the bucket root", f"{new}")
    other = verified(monkeypatch, {**config, FIELD: ["cms/ipps"]}, WHOLE)
    check(other == present, "the decision of another collection changes nothing")


BROKEN_TABLES: dict[str, tuple[dict[str, list[int]], str]] = {
    "a_file_loaded_twice": ({"a": [1, 2, 1, 2], "b": [1, 2, 3]}, "file_rows_match_row_numbers"),
    "one_row_twice_and_one_missing": ({"a": [1, 2], "b": [1, 3, 3]}, "file_rows_match_row_numbers"),
    "a_row_missing": ({"a": [1, 2], "b": [1, 3]}, "file_rows_match_row_numbers"),
    "a_file_missing": ({"a": [1, 2]}, "distinct_files_match_expected"),
    "another_file_in_its_place": ({"a": [1, 2], "c": [1, 2, 3]}, "distinct_files_match_expected"),
    "an_empty_table": ({}, "distinct_files_match_expected"),
}


@pytest.mark.parametrize("name", sorted(BROKEN_TABLES))
def test_a_table_read_from_raw_that_does_not_hold_each_pinned_file_once_is_refused(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    monkeypatch.chdir(ROOT)
    rows, failed = BROKEN_TABLES[name]
    result = verified(monkeypatch, {**bronze.load_table_map(), FIELD: ["cms/hospitals"]}, rows)
    check(result["passed"] is False and result.get(failed) is False, f"{result}")


def test_a_table_that_holds_other_bytes_under_a_pinned_key_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(ROOT)
    config = {**bronze.load_table_map(), FIELD: ["cms/hospitals"]}
    result = verified(monkeypatch, config, {"a": [1, 2], "c": [1, 2, 3]}, keys={"c": "b"})
    check(result["objects_match_inputs"] is True and result["file_rows_match_row_numbers"] is True, f"{result}")
    check(result["distinct_files_match_expected"] is False and result["passed"] is False, f"{result}")
