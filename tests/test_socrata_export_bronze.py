"""The bootstrap queue's Socrata units, moved to the SODA3 export, through the real capture and into bronze's reader.

Socrata answers the retired route ``/api/views/<id>/rows.csv`` with HTTP 410 ``feature_deprecated``. The case runs the committed units and specifications
through the capture against a publisher stand-in that answers the retired route that way and serves the SODA3 export with the source's published header
(``tests/fixtures/socrata_export_headers.json``). Each data unit must store ``rows.csv``, which bronze's ``places`` and ``hhs_capacity_csv`` tables select,
and its header must give every column that bronze's consumers read. The standalone storage command (``s3_store``) must store such a capture too: it reads
the default registry, which does not name the SODA3 address, so it resolves the capture's frozen queue route from the approved queue.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.capture import receipt_validator
from scripts.acquisition.run_cms_owners_e2e import Response
from scripts.acquisition.s3_store import encoded_json
from scripts.acquisition.source_registry import load_registry, read_json
from scripts.acquisition.tests.test_capture_mode import BUNDLE, CODE, ROOT, Bucket, Site, World
from scripts.acquisition.tests.test_s3_store import OUTPUTS, FakeS3
from scripts.acquisition.tests.test_socrata_export_route import BASELINE, committed, moved_units, retired, soda3
from scripts.acquisition.tests.test_task_owners import opener, storage
from scripts.acquisition.transport import CaptureError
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

    def local_receipt(self, dataset: str, monkeypatch: pytest.MonkeyPatch) -> Path:
        """One moved unit downloaded by the bootstrap capture's file path into a local folder, before any storage: the receipt a host run then stores. The
        run's preflight checks the inputs and, as ``capture_run`` does, the approved hosts file is set for the download."""
        unit = moved_units(committed()[0])[dataset]
        scratch = self.folder / "scratch"
        self.site.scratch = scratch
        run = mode.CaptureRun(
            queue_path=self.folder / "queue.json",
            specs_path=self.folder / "capture_specs.json",
            root=ROOT,
            run_id="local",
            storage=storage(self.bucket),
            opener=opener(self.site),
            scratch=scratch,
            code_sha256=CODE,
            bundle_sha256=BUNDLE,
            hosts=self.folder / "hosts.json",
            hosts_approval=self.folder / "hosts_approval.json",
        )
        mode.preflight(run)
        monkeypatch.setenv(transport.APPROVED_HOSTS_VARIABLE, str(run.hosts))
        monkeypatch.setenv(transport.APPROVED_HOSTS_APPROVAL_VARIABLE, str(run.hosts_approval))
        spec = read_json(self.folder / "capture_specs.json")["specs"][unit["snapshot_id"]]
        return mode.capture_file(unit, spec, self.folder / "local" / dataset, run, opener(self.site))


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


def display_rows(source: str) -> tuple[list[str], list[list[str]], list[list[str]]]:
    """The recorded header and two synthetic rows of SOURCE, as the old rows.csv wrote them and as the SODA3 export.csv writes them (project rule 25):
    thousands separators, a comma inside a text field and an empty field."""
    header = json.loads(HEADERS.read_text(encoding="utf-8"))["headers"][source]
    old = [[str(position) for position in range(len(header))] for _ in range(2)]
    old[0][0], old[1][-1] = "1463", ""
    new = [list(row) for row in old]
    new[0][0], new[1][0] = "1,463", "12, MAIN ST"
    old[1][0] = "12, MAIN ST"
    return header, old, new


def csv_text(header: list[str], rows: list[list[str]], quoted: bool) -> bytes:
    """A CSV body: every field quoted as the SODA3 export writes it, or quoted only where a field needs it, as the old rows.csv did."""

    def field(value: str) -> str:
        return '"' + value.replace('"', '""') + '"' if quoted or "," in value else value

    return "".join(",".join(field(value) for value in line) + "\n" for line in [header, *rows]).encode()


@pytest.mark.parametrize("source", ["PLACES", "HHS"])
def test_bronze_reads_the_quoted_export_with_the_columns_of_the_old_rows_csv(tmp_path: Path, source: str) -> None:
    """Compatibility check, not a regression case: bronze needed no change for the SODA3 export, so this passes on the base too (66f60fb). It
    shows that bronze's strict CSV reader gives the quoted export.csv the header, bronze columns, row count and unquoted texts of the old rows.csv."""
    table = bronze_table(BRONZE_TABLE[source])
    header, old_rows, new_rows = display_rows(source)
    read = {}
    for name, rows, quoted in (("old", old_rows, False), ("new", new_rows, True)):
        path, lines = tmp_path / f"{name}.csv", tmp_path / f"{name}.jsonl"
        path.write_bytes(csv_text(header, rows, quoted))
        found = bronze.read_csv(path, lines, table["encodings"], table)
        read[name] = (
            found["headers"],
            bronze.column_names(found["headers"]),
            found["rows"],
            [json.loads(line)["v"] for line in lines.read_text().splitlines()],
        )
    check(read["new"][:3] == read["old"][:3] == (header, bronze.column_names(header), 2), f"{source}: the same header, bronze columns and row count")
    check(read["new"][3] == new_rows and read["old"][3] == old_rows, f"{source}: bronze keeps each published text without its quotes: {read['new'][3][0][:3]}")


def test_the_storage_command_stores_a_soda3_capture_that_it_checks_against_the_default_registry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``s3_store`` passes the default registry, as its command line does. The capture names a frozen queue route, which the approved queue resolves."""
    receipt = SocrataWorld(tmp_path).local_receipt("swc5-untb", monkeypatch)
    lineage = json.loads(read_json(receipt)["lineage"]["extraction_or_query"])
    check(lineage["route_id"].startswith("frozen_queue_"), f"the default registry does not name the SODA3 address: {lineage['route_id']}")
    client = FakeS3()
    result = s3_store.upload_snapshot(receipt, [], client, OUTPUTS, load_registry(), receipt_validator())
    check(result["objects_created"] > 0, f"the capture is stored: {result}")
    stored = [key for key in client.objects if key.endswith("/rows.csv")]
    check(len(stored) == 1, f"the data file is stored as rows.csv: {sorted(client.objects)}")


def approved_queue_copy(folder: Path, damage: str) -> Path:
    """A copy of the approved queue without the swc5-untb unit and with a matching lock, or with the unit but a lock of other bytes."""
    document = json.loads((BASELINE / "queue.json").read_bytes())
    if damage == "unit_missing":
        dropped = moved_units(document)["swc5-untb"]["snapshot_id"]
        document["queue"] = [unit for unit in document["queue"] if unit["snapshot_id"] != dropped]
    body = json.dumps(document).encode()
    path = folder / "approved" / "queue.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(body)
    locked = body if damage == "unit_missing" else body + b"\n"
    path.with_name("queue.lock.json").write_text(json.dumps({"entries": len(document["queue"]), "queue_sha256": hashlib.sha256(locked).hexdigest()}))
    return path


@pytest.mark.parametrize("damage,refusal", [("unit_missing", "fingerprints differ"), ("lock_differs", "differs from its lock")])
def test_the_storage_command_refuses_a_frozen_queue_route_that_the_approved_queue_does_not_bind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damage: str, refusal: str
) -> None:
    receipt = SocrataWorld(tmp_path).local_receipt("swc5-untb", monkeypatch)
    queue = approved_queue_copy(tmp_path, damage)
    monkeypatch.setattr(s3_store, "APPROVED_QUEUE", queue, raising=False)
    monkeypatch.setattr(s3_store, "APPROVED_QUEUE_LOCK", queue.with_name("queue.lock.json"), raising=False)
    client = FakeS3()
    with pytest.raises(CaptureError, match=refusal):
        s3_store.upload_snapshot(receipt, [], client, OUTPUTS, load_registry(), receipt_validator())
    check(client.objects == {}, "nothing is stored")
