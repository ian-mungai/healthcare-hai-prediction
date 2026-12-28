"""The record the bootstrap writes for a manual unit is the record bronze needs: it loads the unit's bucket-root capture, labelled stale, and refuses it
only when the capture cannot be read back."""

from __future__ import annotations

import base64
import datetime
import hashlib
from collections.abc import Collection
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import manual_stale
from scripts.acquisition.tests.test_capture_mode import Bucket
from scripts.acquisition.tests.test_task_owners import storage
from scripts.lakehouse import bootstrap_supersession, bronze
from tests.support import check
from tests.test_bronze_completion_records import COLLECTION, ROWS_OLD, Lake, capture, config, list_raw, refused

BUCKET = "bucket"
NOW = datetime.datetime(2026, 11, 18, 21, 0, 0, tzinfo=datetime.UTC)
UNIT: dict[str, Any] = {
    "snapshot_id": "CA__old",
    "source_id": "CA",
    "mode": "hud_xlsx",
    "url": "https://www.huduser.gov/apps/public/uspscrosswalk/home",
    "pages": 1,
}
RUN = "ingestion_0a1b2c3d"


@pytest.fixture(autouse=True)
def raw_read(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")
    list_raw(tmp_path, COLLECTION)
    monkeypatch.setattr(bootstrap_supersession, "PREDECESSORS", tmp_path / "absent_map.json")


def mirror(lake: Lake, skip: Collection[str] = frozenset()) -> Bucket:
    """The same versions in the task storage stand-in, with the SHA-256 checksum the storage step records for every stored object."""
    bucket = Bucket()
    for (key, version), body in lake.objects.items():
        if key not in skip:
            checksum = base64.b64encode(hashlib.sha256(body).digest()).decode()
            bucket.objects[key] = (version, body, {"ChecksumSHA256": checksum, "ServerSideEncryption": "AES256"})
    return bucket


def write_records(lake: Lake, bucket: Bucket, stored: dict[str, Any], tmp_path: Path) -> list[str]:
    """Run the bootstrap's writer over the task storage, then copy what it wrote into the lake bronze reads."""
    item = stored["objects"][0]
    spec = {
        "mode": "hud_xlsx",
        "stored_data_files": [item["stored_file_name"]],
        "last_capture": {
            "read_root": "",
            "artifacts": [
                {"role": "data", **{name: item[name] for name in ("key", "version_id", "sha256", "byte_count")}, "retrieved_at_utc": "2026-09-28T21:36:18Z"}
            ],
        },
    }
    settings = manual_stale.Settings(storage(bucket), "raw/", RUN, "c" * 64, "b" * 64, tmp_path / "scratch", lambda: NOW, lambda unit: COLLECTION)
    manual_stale.write([{**UNIT, "disposition": "approved_manual"}], {UNIT["snapshot_id"]: spec}, settings)
    written = sorted(key for key in bucket.objects if key.startswith("raw/ingestion_stale/"))
    for key in written:
        lake.put(key, bucket.objects[key][1])
    return written


def test_a_manual_units_bucket_root_capture_loads_as_stale_through_the_record_the_bootstrap_wrote(tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    bucket = mirror(lake)
    written = write_records(lake, bucket, old, tmp_path)
    inputs, _ = bronze.discover(lake, BUCKET, config(tmp_path), ["hospitals"])
    check(
        [(item["key"], item["freshness"], item["stale_reason"]) for item in inputs] == [(old["objects"][0]["key"], "stale", "manual_unit")], "loaded as stale"
    )
    check(inputs[0]["stale_record"]["key"] == written[0], "the loaded object names the stale record")


def test_a_manual_units_capture_that_cannot_be_read_back_stops_its_table_naming_the_unit_and_the_record(tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    bucket = mirror(lake, skip={old["objects"][0]["key"]})
    written = write_records(lake, bucket, old, tmp_path)
    check(
        refused(lambda: bronze.discover(lake, BUCKET, config(tmp_path), ["hospitals"]), "hospitals", "missing or unverified", written[0]),
        "an unverified capture is not loaded",
    )


def test_without_the_record_the_same_capture_stops_its_table_naming_the_collection(tmp_path: Path) -> None:
    lake = Lake()
    old = capture(lake, root="", snapshot="CA__old", files=[("data", "data.csv", ROWS_OLD)])
    check(
        refused(lambda: bronze.discover(lake, BUCKET, config(tmp_path), ["hospitals"]), "hospitals: 1 stored objects", old["objects"][0]["key"], COLLECTION),
        "no record, no load",
    )
