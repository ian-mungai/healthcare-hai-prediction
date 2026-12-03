"""The bootstrap queue's Socrata units, moved to the SODA3 export, through the real capture and into bronze's reader.

Socrata answers the retired route ``/api/views/<id>/rows.csv`` with HTTP 410 ``feature_deprecated``. The case runs the committed units and specifications
through the capture against a publisher stand-in that answers the retired route that way and serves the SODA3 export with the source's published header
(``tests/fixtures/socrata_export_headers.json``). Each data unit must store ``rows.csv``, which bronze's ``places`` and ``hhs_capacity_csv`` tables select,
and its header must give every column that bronze's consumers read.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.run_cms_owners_e2e import Response
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.tests.test_capture_mode import ROOT, Bucket, Site, World
from scripts.acquisition.tests.test_socrata_export_route import committed, moved_units, retired, soda3
from scripts.acquisition.tests.test_task_owners import storage
from scripts.lakehouse import bronze
from tests.support import check

HEADERS = Path("tests/fixtures/socrata_export_headers.json")
TABLES = Path("config/lakehouse/bronze_tables.json")
CONSUMERS = Path("config/lakehouse/bronze_consumer_columns.json")
GONE = b'{"code":"feature_deprecated","deprecatedAt":1791331200,"sunsetAt":1797897600}'
# The bronze table that reads each source's data file.
BRONZE_TABLE = {"PLACES": "places", "HHS": "hhs_capacity_csv"}


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", ROOT)


def body_of(unit: dict, spec: dict) -> bytes:
    """A small file with the source's published header: the data file of a data unit, a two-column dictionary for the PLACES dictionary unit."""
    if spec["receipt_template"].get("role", "data") != "data":
        return b"Measure,Short_Question_Text\nACCESS2,Health insurance\n"
    header = json.loads(HEADERS.read_text(encoding="utf-8"))["headers"][unit["source_id"]]
    return (",".join(header) + "\n" + ",".join(str(position) for position in range(len(header))) + "\n").encode()


def bronze_table(name: str) -> dict[str, Any]:
    found = [table for table in json.loads(TABLES.read_text(encoding="utf-8"))["tables"] if table["table"] == name]
    check(len(found) == 1, f"bronze has one table {name}")
    return found[0]


class SocrataWorld(World):
    """The committed Socrata units and their committed specifications, and a publisher that answers the retired route with HTTP 410 as Socrata does now."""

    def __init__(self, folder: Path) -> None:
        queue, specs = committed()
        by_dataset = moved_units(queue)
        self.folder, self.bucket = folder, Bucket()
        self.units = list(by_dataset.values())
        chosen = {unit["snapshot_id"]: specs["specs"][unit["snapshot_id"]] for unit in self.units}
        self.bodies = {soda3(dataset): body_of(unit, chosen[unit["snapshot_id"]]) for dataset, unit in by_dataset.items()}
        self.site = Site(self.bodies)
        for dataset in by_dataset:
            self.site.override[retired(dataset)] = Response(GONE, retired(dataset), 410, {"Content-Type": "application/json"})
        self.write_inputs(chosen)
        self.runs = 0


def test_the_eight_units_capture_through_the_soda3_export_and_store_the_file_bronze_reads(tmp_path: Path) -> None:
    world = SocrataWorld(tmp_path)
    result = world.run()
    failed = [(item["snapshot_id"], item["reason"]) for item in result["units"]["failed"]]
    check(failed == [], f"no unit fails: {failed}")
    check(sorted(world.site.asked) == sorted(world.bodies), f"one SODA3 request per unit and nothing else: {world.site.asked}")
    found = world.records()
    check(len(found) == len(world.units) == 8, f"one completion record per unit: {len(found)}")
    units = {world.unit_key(index): unit for index, unit in enumerate(world.units)}
    stored_names: Counter = Counter()
    for key, body in found.items():
        parsed = record.parse(encoded_json(body), key=key, root=ROOT)
        unit = units[parsed["unit_key"]]
        for item in parsed["data_objects"]:
            stored_names[item["stored_file_name"]] += 1
            table = bronze_table(BRONZE_TABLE[unit["source_id"]])
            check(bronze.select(table, "", item["stored_file_name"], unit["snapshot_id"]), f"{table['table']} selects the stored file of {unit['snapshot_id']}")
            local = tmp_path / f"{unit['snapshot_id']}.csv"
            local.write_bytes(world.bucket.objects[item["key"]][1])
            read = bronze.read_csv(local, None, table["encodings"], table)
            wanted = {name for name in json.loads(CONSUMERS.read_text(encoding="utf-8"))["tables"][table["table"]]["columns"] if not name.startswith("_")}
            missing = sorted(wanted - set(bronze.column_names(read["headers"])))
            check(missing == [], f"the stored header of {unit['snapshot_id']} gives every column bronze's consumers read: missing {missing}")
    check(stored_names["rows.csv"] == 7, f"the seven data units store rows.csv: {dict(stored_names)}")
    check(mode.verify_records(storage(world.bucket), ROOT) == [], "the evidence check passes")
