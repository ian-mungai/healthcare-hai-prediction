"""Four units whose publisher address serves no data leave the fresh-capture queue (project standard rule 26, owner Dec 4 2026), and nothing else does.

Since Dec 3 2026 the Census web firewall answers https://www2.census.gov/programs-surveys/acs/summary_file/2020/prototype/README.txt with a 247-byte HTML
"Request Rejected" page, while the README's sibling in the same folder (ACS2020_Table_Shells.csv) still downloads. The run cases use the tracked queue and
specifications: the retired README is never requested and the sibling still completes, and a failed ACS unit still fails the evidence step. Since
Dec 2026 the same firewall answers the SAIPE 2023 file layout, and HealthData.gov ended its old addresses, which served the two HHS units. The step
cases check ``retire_queue_units`` on the tracked bundle: its record, a second run that changes nothing and the queue before the step giving the tracked
bytes again.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from scripts.acquisition import capture_mode as mode
from scripts.acquisition import collection_layout, s3_store, transport
from scripts.acquisition.build_bootstrap_queue import budgets_with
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


def tracked_bytes() -> tuple[bytes, bytes]:
    return (BASELINE / "queue.json").read_bytes(), (BASELINE / "capture_specs.json").read_bytes()


def before_the_step(queue_bytes: bytes, specs_bytes: bytes, spec: dict) -> tuple[bytes, bytes]:
    """The tracked bundle with each recorded retirement undone: the unit back at its recorded place, its specification SPEC back, the counts as before."""
    from scripts.acquisition import retire_queue_units as step

    queue, specs = json.loads(queue_bytes), json.loads(specs_bytes)
    record = queue["derived_from"].pop(step.KEY)
    for item in reversed(record["units"]):  # each place was recorded after the earlier units had left
        queue["queue"].insert(item["index"], item["unit"])
        specs["specs"][item["unit"]["snapshot_id"]] = spec
    queue["budgets"] = budgets_with(queue["budgets"], [item["unit"] for item in record["units"]])
    queue["entries"] = len(queue["queue"])
    queue["dispositions"]["direct_download"] += len(record["units"])
    new_queue = step.encode(queue)
    specs["specs"] = dict(sorted(specs["specs"].items()))
    specs["units"] = len(specs["specs"])
    specs["queue_sha256"] = hashlib.sha256(new_queue).hexdigest()
    return new_queue, step.encode(specs)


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
README_SPEC = {
    "expected_format": "txt",
    "mode": "file",
    "stored_data_files": [],
    "receipt_template": {"role": "methodology"},
}


def test_the_tracked_bundle_records_each_retirement_with_its_address_reason_and_rule() -> None:
    from scripts.acquisition import retire_queue_units as step

    queue_bytes, specs_bytes = tracked_bytes()
    queue, specs = json.loads(queue_bytes), json.loads(specs_bytes)
    check(
        not UNITS.keys() & {unit["snapshot_id"] for unit in queue["queue"]} and not UNITS.keys() & specs["specs"].keys(), "the units and their specs are gone"
    )
    record = queue["derived_from"][step.KEY]
    check("rule 26 (owner Dec 4 2026)" in record["rule"], f"the record names the owner rule: {record['rule']}")
    units = {item["unit"]["snapshot_id"]: (item["unit"]["url"], item["reason"]) for item in record["units"]}
    check(list(units) == list(UNITS), f"the retired units in order: {list(units)}")
    for snapshot_id, (url, words) in UNITS.items():
        check(units[snapshot_id][0] == url and words in units[snapshot_id][1], f"the address and the reason are recorded: {units[snapshot_id]}")
    check(step.retire(queue_bytes, specs_bytes) == (queue_bytes, specs_bytes), "a second run of the step changes nothing")


def test_the_step_on_the_queue_before_it_gives_the_tracked_bundle_and_drops_only_the_named_units() -> None:
    from scripts.acquisition import retire_queue_units as step

    queue_bytes, specs_bytes = tracked_bytes()
    before_queue, before_specs = before_the_step(queue_bytes, specs_bytes, README_SPEC)
    after_queue, after_specs = step.retire(before_queue, before_specs)
    check(json.loads(after_queue) == json.loads(queue_bytes), "the step gives the tracked queue")
    check(json.loads(after_specs)["specs"] == json.loads(specs_bytes)["specs"], "the step gives the tracked specifications")
    before, after = json.loads(before_queue)["queue"], json.loads(after_queue)["queue"]
    check([unit for unit in before if unit["snapshot_id"] not in UNITS] == after, "every other unit stays, in order and byte equal")


def test_a_later_retirement_is_added_after_the_recorded_ones_and_keeps_their_record() -> None:
    """A step that names more units than the queue records takes out the new ones only: the recorded units keep their entry, place and reason."""
    from scripts.acquisition import retire_queue_units as step

    before_queue, before_specs = before_the_step(*tracked_bytes(), README_SPEC)
    first = {RETIRED: step.RETIREMENTS[RETIRED]}
    one_queue, one_specs = step.retire(before_queue, before_specs, first)
    check(step.retire(one_queue, one_specs) == tracked_bytes(), "one unit first and the others later give the tracked bundle")


@pytest.mark.parametrize("change", ["unknown_unit", "record_differs"])
def test_the_step_refuses_a_retirement_it_cannot_bind(change: str) -> None:
    from scripts.acquisition import retire_queue_units as step

    queue_bytes, specs_bytes = tracked_bytes()
    retirements = dict(step.RETIREMENTS)
    if change == "unknown_unit":
        retirements["ACS__20260101T000000Z__00000000000000000000000000000000"] = "not in the queue"
    else:
        retirements[RETIRED] = "another reason"
    with pytest.raises(ValueError):
        step.retire(queue_bytes, specs_bytes, retirements)


def test_a_rerun_after_the_queue_was_written_but_not_the_specifications_still_drops_the_readme_specification() -> None:
    """The step writes the queue before the specifications. If it stops between the two writes, the rerun finds the retirement recorded in the queue but
    the README's specification still present: it must still drop that specification, so the queue and the specifications name the same units."""
    from scripts.acquisition import retire_queue_units as step

    queue_bytes, specs_bytes = tracked_bytes()
    _, before_specs = before_the_step(queue_bytes, specs_bytes, README_SPEC)
    after_queue, after_specs = step.retire(queue_bytes, before_specs)
    check(after_queue == queue_bytes, "the recorded queue stays as it is")
    check(json.loads(after_specs)["specs"] == json.loads(specs_bytes)["specs"], "the README's specification is dropped on the rerun")


def test_the_step_refuses_specifications_that_name_other_units_than_the_queue() -> None:
    from scripts.acquisition import retire_queue_units as step

    queue_bytes, specs_bytes = tracked_bytes()
    specs = json.loads(specs_bytes)
    specs["specs"]["ACS__20260101T000000Z__00000000000000000000000000000000"] = README_SPEC
    with pytest.raises(ValueError, match="specification"):
        step.retire(queue_bytes, step.encode(specs))


@pytest.mark.parametrize("stop_at", ["queue.json", "capture_specs.json", "queue.lock.json", "publisher_hosts_scope.json"])
def test_a_stop_during_any_write_leaves_whole_files_and_the_rerun_gives_the_tracked_bundle(
    stop_at: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step stops while it writes STOP_AT: a direct write leaves half the new bytes on disk, and a write through a temporary file stops before the
    temporary file replaces STOP_AT. Every file must still parse afterwards, and a rerun must give the tracked bundle."""
    import os
    import shutil
    import sys

    from scripts.acquisition import retire_queue_units as step

    names = ["queue.json", "capture_specs.json", "queue.lock.json", "publisher_hosts_scope.json"]
    for name in names:
        shutil.copyfile(BASELINE / name, tmp_path / name)
    queue_bytes, specs_bytes = tracked_bytes()
    before_queue, before_specs = before_the_step(queue_bytes, specs_bytes, README_SPEC)
    (tmp_path / "queue.json").write_bytes(before_queue)
    (tmp_path / "capture_specs.json").write_bytes(before_specs)

    class Stopped(BaseException):
        """The process dies here."""

    real_write_bytes, real_replace = Path.write_bytes, os.replace

    def write_bytes(self: Path, data: bytes) -> int:
        if self.name == stop_at:
            real_write_bytes(self, data[: len(data) // 2])
            raise Stopped
        return real_write_bytes(self, data)

    def replace(source: str | Path, target: str | Path) -> None:
        if Path(target).name == stop_at:
            raise Stopped
        real_replace(source, target)

    with monkeypatch.context() as patch:
        patch.setattr(sys, "argv", ["retire_queue_units", "--root", str(tmp_path)])
        patch.setattr(Path, "write_bytes", write_bytes)
        patch.setattr(os, "replace", replace)
        with pytest.raises(Stopped):
            step.main()
    for name in names:
        json.loads((tmp_path / name).read_bytes())
    check(sorted(path.name for path in tmp_path.iterdir()) == sorted(names), f"no temporary file stays: {sorted(tmp_path.iterdir())}")
    monkeypatch.setattr(sys, "argv", ["retire_queue_units", "--root", str(tmp_path)])
    step.main()
    check((tmp_path / "queue.json").read_bytes() == queue_bytes, "the rerun gives the tracked queue")
    check((tmp_path / "capture_specs.json").read_bytes() == specs_bytes, "the rerun gives the tracked specifications")
    for name in ("queue.lock.json", "publisher_hosts_scope.json"):
        check((tmp_path / name).read_bytes() == (BASELINE / name).read_bytes(), f"the rerun gives the tracked {name}")
