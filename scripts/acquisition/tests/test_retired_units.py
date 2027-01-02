"""Four units whose publisher address serves no data are out of the fresh-capture queue (project standard rule 26, owner Dec 4 2026).

Since Dec 3 2026 the Census web firewall answers https://www2.census.gov/programs-surveys/acs/summary_file/2020/prototype/README.txt with a 247-byte HTML
"Request Rejected" page, while the README's sibling in the same folder (ACS2020_Table_Shells.csv) still downloads. The run cases use the tracked queue and
specifications: the retired README is never requested and the sibling still completes, and a failed ACS unit still fails the evidence step. Since
Dec 2026 the same firewall answers the SAIPE 2023 file layout, and HealthData.gov ended its old addresses, which served the two HHS units. The
last case checks the record that the tracked queue keeps of each retirement.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition.source_registry import read_json
from scripts.acquisition.tests.test_capture_mode import BASELINE, ROOT, World
from scripts.acquisition.tests.test_task_owners import storage
from tests.support import check

RETIRED = "ACS__20260924T174922Z__9b86e6e61dd14780b970e560a0671e93"
RETIRED_URL = "https://www2.census.gov/programs-surveys/acs/summary_file/2020/prototype/README.txt"
SIBLING = "ACS__20260924T174905Z__616fd3e22f1f4eda879131d1b0400e5e"
# A page of the Census web firewall's form (247 bytes on Dec 4 2026); the support ID is made up.
REJECTED = (
    b"<html><head><title>Request Rejected</title></head><body>The requested URL was rejected. Please consult with your administrator.<br><br>"
    b"Your support ID is: 0000000000000000000<br><br><a href='javascript:history.back();'>[Go Back]</a></body></html>"
)
SHELLS = b"Table ID,Line,Indent,Stub\nB01001,1,0,Total:\n"


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", ROOT)


def prototype_world(folder: Path, sibling_body: bytes) -> World:
    """The tracked queue's units of the README's folder that the queue holds, with their tracked specifications. The publisher answers the README with the
    firewall's rejection page, as Census does now, and the table shells with SIBLING_BODY."""
    queue = read_json(BASELINE / "queue.json")["queue"]
    specs = read_json(BASELINE / "capture_specs.json")["specs"]
    world = World(folder, ["a.csv"])
    world.units = [dict(unit) for unit in queue if unit["snapshot_id"] in (RETIRED, SIBLING)]
    world.bodies.clear()
    world.bodies[RETIRED_URL] = REJECTED
    world.bodies[next(unit["url"] for unit in world.units if unit["snapshot_id"] == SIBLING)] = sibling_body
    world.write_inputs({unit["snapshot_id"]: specs[unit["snapshot_id"]] for unit in world.units})
    return world


def test_the_retired_readme_is_never_requested_and_its_folder_sibling_still_completes(tmp_path: Path) -> None:
    world = prototype_world(tmp_path, SHELLS)
    result = world.run()
    check(RETIRED_URL not in world.site.asked, f"the retired README is not requested: {world.site.asked}")
    check([item["snapshot_id"] for item in result["units"]["completed"]] == [SIBLING], f"the table shells complete: {result['units']}")
    problems = mode.check_run(storage(world.bucket), result, [])
    check(problems == [], f"the evidence step passes: {problems}")


def test_a_failed_acs_unit_still_fails_the_evidence_step(tmp_path: Path) -> None:
    world = prototype_world(tmp_path, REJECTED)
    result = world.run()
    check(SIBLING in [item["snapshot_id"] for item in result["units"]["failed"]], f"the table shells fail on the rejection page: {result['units']}")
    problems = mode.check_run(storage(world.bucket), result, [])
    check(any("did not complete" in problem for problem in problems), f"the evidence step fails the run: {problems}")


# The four retired units in the order of the record, each with its address and what its reason must say.
UNITS = {
    RETIRED: (RETIRED_URL, "Request Rejected"),
    "SAIPE__20261002T174141Z__3d2533d6648348529fa5e4a22526e70e": (
        "https://www2.census.gov/programs-surveys/saipe/technical-documentation/file-layouts/state-county/2023-estimate-layout.txt",
        "Request Rejected",
    ),
    "HHS__20260924T183908Z__75a81524d9344b1f9b93d4d9cf3fe5a5": ("https://healthdata.gov/api/v3/views/anag-cw7u/export.csv", "healthdata.endpoint.retired"),
    "HHS_CAPACITY__20261002T184717Z__c6f7d34fc1cd4018b17e9698f8838950": (
        "https://healthdata.gov/api/views/anag-cw7u/columns.json",
        "healthdata.endpoint.retired",
    ),
}


def test_the_tracked_bundle_records_each_retirement_with_its_address_reason_and_rule() -> None:
    queue, specs = read_json(BASELINE / "queue.json"), read_json(BASELINE / "capture_specs.json")
    check(
        not UNITS.keys() & {unit["snapshot_id"] for unit in queue["queue"]} and not UNITS.keys() & specs["specs"].keys(), "the units and their specs are gone"
    )
    record = queue["derived_from"]["retired_units"]
    check("rule 26 (owner Dec 4 2026)" in record["rule"], f"the record names the owner rule: {record['rule']}")
    units = {item["unit"]["snapshot_id"]: (item["unit"]["url"], item["reason"]) for item in record["units"]}
    check(list(units) == list(UNITS), f"the retired units in order: {list(units)}")
    for snapshot_id, (url, words) in UNITS.items():
        check(units[snapshot_id][0] == url and words in units[snapshot_id][1], f"the address and the reason are recorded: {units[snapshot_id]}")
