from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.lakehouse import bronze
from tests.support import check
from tests.test_bronze_completion_records import list_raw

BUCKET = "bucket"


class Storage:
    """Versioned objects in memory, standing in for S3."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put(self, key: str, data: bytes) -> str:
        version = f"v-{hashlib.sha256(key.encode() + data).hexdigest()[:12]}"
        self.objects[(key, version)] = data
        return version

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return sorted((key, version) for key, version in self.objects if key.startswith(prefix))

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        return self.list_keys(bucket, prefix)

    def get(self, bucket: str, key: str, version_id: str) -> bytes:
        return self.objects[(key, version_id)]

    def download(self, bucket: str, key: str, version_id: str, path: Path) -> None:
        path.write_bytes(self.objects[(key, version_id)])


class GrantedStorage(Storage):
    """Storage whose role may list only the given roots, like the submitted source-prefix policy. Any other list is AccessDenied."""

    def __init__(self, allow_raw: bool) -> None:
        super().__init__()
        self.allow_raw = allow_raw
        self.listed: list[str] = []

    def list_keys(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        self.listed.append(prefix)
        if prefix.startswith("raw/") and not self.allow_raw:
            raise PermissionError("AccessDenied: the role has no grant under raw/")
        return super().list_keys(bucket, prefix)

    def list_current(self, bucket: str, prefix: str) -> list[tuple[str, str]]:
        self.listed.append(prefix)
        if prefix.startswith("raw/") and not self.allow_raw:
            raise PermissionError("AccessDenied: the role has no grant under raw/")
        return Storage.list_keys(self, bucket, prefix)


def store(storage: Storage, root: str, snapshot: str, name: str, data: bytes) -> dict[str, str]:
    collection = f"{root}state/hospitals"
    digest = hashlib.sha256(data).hexdigest()
    key = f"{collection}/datasets/ca/release_date=2026-01-01/{digest}/{name}"
    version = storage.put(key, data)
    obj = {"role": "data", "dataset_id": "ca", "object": {"bucket": BUCKET, "key": key, "version_id": version, "sha256": digest, "byte_count": len(data)}}
    manifest = {"snapshot_id": snapshot, "source_id": "CA", "dataset_id": "ca", "release_id": "2026-01-01", "objects": [obj]}
    storage.put(f"{collection}/manifests/release_date=2026-01-01/{snapshot}/ca/manifest.json", json.dumps(manifest).encode())
    return {"key": key, "version_id": version}


def table_config(tmp_path: Path) -> dict:
    table = {"table": "hospitals", "group": "r", "collection": "state/hospitals", "member_pattern": "\\.csv$", "format": "csv"}
    path = tmp_path / "tables.json"
    path.write_text(json.dumps({"version": 1, "namespace": "bronze", "tables": [table]}))
    return bronze.load_table_map(path)


def test_bronze_reads_only_the_root_while_the_raw_capability_is_off(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("HAI_READ_RAW_ROOT", raising=False)
    storage = GrantedStorage(allow_raw=False)
    old = store(storage, "", "CA__old", "CA_file_001.csv", b"a,b\n1,2\n")
    store(storage, "raw/", "CA__new", "CA_file_002.csv", b"a,b\n3,4\n")
    inputs, _ = bronze.discover(storage, BUCKET, table_config(tmp_path), ["hospitals"])
    check([(item["key"], item["version_id"]) for item in inputs] == [(old["key"], old["version_id"])], "the root object loads with its exact key and version")
    check(not any(prefix.startswith("raw/") for prefix in storage.listed), "raw was never listed")


def test_bronze_lists_the_record_folder_once_the_capability_is_on_and_a_denied_list_is_not_swallowed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    list_raw(tmp_path, "state/hospitals")
    granted = GrantedStorage(allow_raw=True)
    store(granted, "", "CA__old", "CA_file_001.csv", b"a,b\n1,2\n")
    with pytest.raises(bronze.BronzeError, match="hospitals: 1 stored objects are named by no completion or stale record"):
        bronze.discover(granted, BUCKET, table_config(tmp_path), ["hospitals"])
    check("raw/ingestion_units/" in granted.listed, "the completion record folder is listed")
    denied = GrantedStorage(allow_raw=False)
    store(denied, "", "CA__old", "CA_file_001.csv", b"a,b\n1,2\n")
    with pytest.raises(PermissionError, match="AccessDenied"):
        bronze.discover(denied, BUCKET, table_config(tmp_path), ["hospitals"])


def test_a_collection_with_no_manifest_in_any_read_root_gives_no_inputs(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The pin step refuses a table without objects by name. run_bronze_run_e2e proves that through the real command for a real and a dry run."""
    monkeypatch.delenv("HAI_READ_RAW_ROOT", raising=False)
    storage = Storage()
    check(bronze.discover(storage, BUCKET, table_config(tmp_path), ["hospitals"])[0] == [], "no manifest gives no inputs")
    store(storage, "raw/", "CA__new", "CA_file_002.csv", b"a,b\n3,4\n")
    check(bronze.discover(storage, BUCKET, table_config(tmp_path), ["hospitals"])[0] == [], "a manifest under a root that is off gives no inputs")


def test_an_explicit_root_list_still_reads_a_table_held_in_both_roots_with_exact_keys_and_versions(tmp_path: Path) -> None:
    storage = Storage()
    old = store(storage, "", "CA__old", "CA_file_001.csv", b"a,b\n1,2\n")
    new = store(storage, "raw/", "CA__new", "CA_file_002.csv", b"a,b\n3,4\n")
    config = table_config(tmp_path)
    both = bronze.discover(storage, BUCKET, config, ["hospitals"], roots=("", "raw/"))[0]
    check(
        {(item["key"], item["version_id"]) for item in both} == {(old["key"], old["version_id"]), (new["key"], new["version_id"])},
        "both roots load with exact keys",
    )
    check({item["key"].startswith("raw/") for item in both} == {True, False}, "one input per root")
    only_old = bronze.discover(storage, BUCKET, config, ["hospitals"], roots=("",))[0]
    check([item["key"] for item in only_old] == [old["key"]], "a configured root list limits where bronze reads")


BAD_LISTS = {
    "missing": (None, "cannot be read"),
    "not_json": ("[", "is not JSON"),
    "an_object": ('{"collections": ["state/hospitals"]}', "is not a list of collection names"),
    "a_number": ("[1]", "is not a list of collection names"),
    "unsorted": ('["state/hospitals", "state/clinics"]', "state/clinics is out of order"),
    "duplicate": ('["state/hospitals", "state/hospitals"]', "state/hospitals is listed twice"),
    "unknown": ('["state/clinics", "state/hospitals"]', "state/clinics is not a collection of the table map"),
}


@pytest.mark.parametrize("name", sorted(BAD_LISTS))
def test_a_bad_list_of_raw_read_collections_is_refused_by_name_and_is_not_read_while_the_capability_is_off(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    text, reason = BAD_LISTS[name]
    if text is not None:
        (tmp_path / "raw_read_collections.json").write_text(text)
    storage = Storage()
    old = store(storage, "", "CA__old", "CA_file_001.csv", b"a,b\n1,2\n")
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    with pytest.raises(bronze.BronzeError, match="raw_read_collections.json") as caught:
        table_config(tmp_path)
    check(reason in str(caught.value), f"{name}: {caught.value}")
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    config = table_config(tmp_path)
    check([item["key"] for item in bronze.discover(storage, BUCKET, config, ["hospitals"])[0]] == [old["key"]], "the list plays no part while it is off")


def test_a_table_map_read_without_the_list_is_refused_once_the_capability_is_on(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "false")
    config = table_config(tmp_path)
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    with pytest.raises(bronze.BronzeError, match=r"read without raw_read_collections\.json"):
        bronze.discover(Storage(), BUCKET, config, ["hospitals"])


def test_the_tracked_list_of_raw_read_collections_passes_its_own_checks_against_the_tracked_table_map(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    config = bronze.load_table_map()
    listed = json.loads(bronze.RAW_READ.read_text())
    mapped = {table["collection"] for table in config["tables"]}
    both = {collection for collection in mapped if bronze.source_roots(config, collection) == (f"{collection}/", f"raw/{collection}/")}
    approved = ["cdc/social_vulnerability", "census/county_adjacency", "census/sahie", "census/saipe", "cms/provider_of_services"]
    approved += ["usda/rural_urban_commuting", "usda/rural_urban_continuum"]
    check(listed == approved, f"the list holds the seven approved collections: {listed}")
    check(both == set(listed) and both, f"exactly the listed collections are read under both roots: {sorted(both ^ set(listed))}")
    check(
        {bronze.source_roots(config, collection) for collection in mapped - both} == {(f"{collection}/",) for collection in mapped - both},
        "the others keep one",
    )
