"""The HRSA shortage-area files: a new capture stores them as data that bronze selects, and the corrected captures of 2026-09-24 stay selected.

The first captures stored the two designation files as dictionaries, so a reviewed correction (``manifest_corrections.json``) gives their manifests the data
role. A new bucket has no such manifest, so the committed specification itself must store them as data.
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
import shutil
import zipfile
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import REPO_ROOT, read_json
from scripts.acquisition.tests.test_capture_mode import ROOT, Bucket, Site, World
from scripts.lakehouse import bronze
from tests.support import check
from tests.test_bronze_completion_records import Lake, list_raw
from tests.test_census_tables_bronze import ManifestStorage

BASELINE = REPO_ROOT / "config/acquisition/baseline_run"
CORRECTIONS = REPO_ROOT / "config/acquisition/manifest_corrections.json"
COLLECTION = "hrsa/shortage_areas"
FILES = {"hrsa_hpsa_detail": "BCD_HPSA_FCT_DET_PC.csv", "hrsa_mua_detail": "MUA_DET.csv"}
# The unit keys our stored records may already carry. A change of a unit's role or stored files must not rename the unit.
UNIT_KEYS = {
    "5ef0b8d517d54c64a51ce185cf65e63e": "6a7f7d5c4668631a79483dadd4da0eb21d7327253bd4286d941097f583eaa987",
    "5b7f60f5325f40598db743671c15f465": "0a89268d8ff9a06bdc5db77313259701bf020bc0376e62be85040381f6b319e8",
    "417f08630c344de0b8d88b50c4f5d1b2": "0a3672a87c043320a52110a220c569e14f0644ffa010f28ce6cac2ae5040c402",
    "23463041ba49431481b3aea38315d02c": "c0b62751ddc9ff2892c4f2f455495c6994bd763d5455565d7266f91b2081c90d",
}


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", ROOT)
    monkeypatch.setenv("HAI_READ_RAW_ROOT", "true")


def shortage_units() -> tuple[list[dict], dict[str, dict]]:
    """The committed units of the two sources, the two designation files and their two metadata workbooks, with their specifications."""
    units = [unit for unit in read_json(BASELINE / "queue.json")["queue"] if unit["source_id"] in {"HPSA", "MUA"}]
    specs = read_json(BASELINE / "capture_specs.json")["specs"]
    return units, {unit["snapshot_id"]: specs[unit["snapshot_id"]] for unit in units}


def minimal_workbook() -> bytes:
    """The smallest file the capture accepts as a workbook."""
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as archive:
        for name in ("[Content_Types].xml", "xl/workbook.xml"):
            archive.writestr(name, "<x/>")
    return body.getvalue()


def file_name(unit: dict) -> str:
    return unit["url"].rsplit("/", 1)[1]


class ShortageWorld(World):
    """The four committed units against a publisher stand-in that serves a small file for each."""

    def __init__(self, folder: Path) -> None:
        folder.mkdir()
        self.folder, self.bucket = folder, Bucket()
        self.units, specs = shortage_units()
        self.bodies = {unit["url"]: minimal_workbook() if file_name(unit).endswith(".XLSX") else b"HPSA Name,HPSA ID\nA,1\n" for unit in self.units}
        self.site = Site(self.bodies)
        self.write_inputs(specs)
        self.runs = 0


def table_map(folder: Path, *raw: str) -> dict[str, Any]:
    """The committed table map with ``raw`` as the collections that follow the ingestion records."""
    shutil.copyfile(bronze.TABLE_MAP, folder / "tables.json")
    list_raw(folder, *raw)
    return bronze.load_table_map(folder / "tables.json")


def test_a_new_capture_of_the_designation_files_is_data_that_bronze_selects_without_a_correction(tmp_path: Path) -> None:
    world = ShortageWorld(tmp_path / "world")
    result = world.run()
    failed = [(item["snapshot_id"], item["reason"]) for item in result["units"]["failed"]]
    check(failed == [], f"no unit fails: {failed}")
    stored = {
        item["stored_file_name"]: (item["role"], item["key"]) for body in world.records().values() for item in body["data_objects"] if item["role"] == "data"
    }
    check(sorted(stored) == sorted(FILES.values()), f"the completion records name the two designation files as data and nothing else: {stored}")
    inputs, _ = bronze.discover(ManifestStorage(world.bucket.objects), "bucket", table_map(tmp_path, COLLECTION), list(FILES))
    found = {item["table"]: item["key"] for item in inputs}
    check(found == {table: stored[name][1] for table, name in FILES.items()}, f"each table selects its own file: {found}")
    check(not any(b"supersedes" in body for key, (_, body, _) in world.bucket.objects.items() if key.endswith("/manifest.json")), "no manifest was corrected")


def corrected(first: bytes, correction: dict, issue: str, decision: str) -> dict:
    """The corrected manifest as the bucket holds it: the first one with the named roles changed, and the record of what it supersedes and why."""
    manifest, named = json.loads(first), correction["manifest"]
    for change in correction["changes"]:
        [item] = [item for item in manifest["objects"] if (item["object"]["key"], item["object"]["version_id"]) == (change["key"], change["version_id"])]
        check(item["role"] == change["from_role"], f"the first manifest has the old role: {item}")
        item["role"] = change["to_role"]
    record = {"issue": issue, "decision": decision, "reason": correction["reason"], "changes": correction["changes"]}
    return manifest | {"supersedes": {key: named[key] for key in ("key", "version_id", "sha256")}, "correction": record}


def corrected_lake() -> tuple[Lake, dict[str, tuple[str, str]]]:
    """The bucket-root captures of 2026-09-24 at their committed keys: each first manifest lists its file as a dictionary, and the committed correction is
    applied to it. Returns the lake and the object each table read before this change."""
    lake, wanted = Lake(), {}
    document = read_json(CORRECTIONS)
    for source in document["corrections"]:
        item = copy.deepcopy(source)
        change, named = item["changes"][0], item["manifest"]
        name = change["key"].rsplit("/", 1)[1]
        body = f"synthetic {name}\n".encode()
        lake.objects[(change["key"], change["version_id"])] = body
        snapshot = named["key"].split("capture_id=")[1].split("/")[0]
        target = {"bucket": "bucket", "key": change["key"], "version_id": change["version_id"]}
        entry = {"role": "dictionary", "dataset_id": "", "object": target | {"sha256": hashlib.sha256(body).hexdigest(), "byte_count": len(body)}}
        first = json.dumps({"snapshot_id": snapshot, "source_id": snapshot.split("__")[0], "release_id": "r", "objects": [entry]}).encode()
        named["sha256"] = hashlib.sha256(first).hexdigest()
        lake.objects[(named["key"], named["version_id"])] = first
        second = encoded_json(corrected(first, item, document["issue"], document["decision"]))
        lake.put(f"{named['key'].rsplit('/', 2)[0]}/{hashlib.sha256(second).hexdigest()}/manifest.json", second)
        wanted[next(table for table, file in FILES.items() if file == name)] = (change["key"], change["version_id"])
    return lake, wanted


def test_the_corrected_captures_of_our_bucket_stay_the_selected_objects() -> None:
    """A pin written before the specification changed: under the committed list of raw collections the two tables read the corrected bucket-root objects."""
    lake, wanted = corrected_lake()
    config = bronze.load_table_map()
    inputs, unselected = bronze.discover(lake, "bucket", config, list(FILES))
    check({item["table"]: (item["key"], item["version_id"]) for item in inputs} == wanted, f"the same two objects: {inputs}")
    check(unselected == [], f"the superseded manifests add nothing: {unselected}")


def test_the_four_shortage_area_units_keep_their_unit_keys() -> None:
    units, specs = shortage_units()
    found = {unit["snapshot_id"].rsplit("__", 1)[1]: mode.unit_key_of(unit, specs[unit["snapshot_id"]]) for unit in units}
    check(found == UNIT_KEYS, f"the units keep their keys: {found}")
