"""The parallel capture design on the publisher job's lanes: the process plan, shared pauses of a split source, host slots, the worker pool and shares.

Every E2E case runs ``publisher_run.main`` with its production lane runner, so each process is a real child process, with the bucket and publisher stand-ins
of ``lane_stand_ins``. No AWS call and no request leaves the machine. Each run of this module writes its facts, peak memory included, to
``data/e2e/parallel_lanes/<UTC>_<pid>/run.json``.
"""

from __future__ import annotations

import json
import os
import platform
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode, lane_plan, lane_shared, publisher_lanes, publisher_run, redownload
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import lane_stand_ins
from scripts.acquisition.tests.test_capture_mode import World
from scripts.acquisition.tests.test_publisher_host_run import HTML
from scripts.acquisition.tests.test_publisher_lanes import LaneHost, fill, isolate, lane_lines, named_units, snapshots_of
from scripts.process import run_command, start
from tests.support import check

QUEUE = Path("config/acquisition/baseline_run/queue.json")
SPECS = Path("config/acquisition/baseline_run/capture_specs.json")
EVIDENCE: dict[str, Any] = {"cases": {}}
# Six MMD units that the three sub-lanes take two each, and a CMS source of the pool.
MMD_UNITS = [(f"mmd_{number}.csv", "MMD") for number in range(1, 7)] + [("cost_1.csv", "CMS_HCRIS_PUF")]
# Three sub-lanes of MMD and three pooled CMS sources, all on the capped host: six requesters for three slots.
SLOT_UNITS = [(f"mmd_{number}.csv", "MMD") for number in range(1, 7)] + [("cost_1.csv", "CMS_HCRIS_PUF"), ("gv_1.csv", "CMS_GV"), ("saipe_1.csv", "SAIPE")]
CMS_HOST = "data.cms.gov"


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    isolate(monkeypatch)


@pytest.fixture(scope="module", autouse=True)
def evidence() -> Iterator[None]:
    yield
    folder = REPO_ROOT / "data/e2e/parallel_lanes" / f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{os.getpid()}"
    folder.mkdir(parents=True, exist_ok=False)
    revision = run_command("git", ["rev-parse", "HEAD"], cwd=REPO_ROOT, check=True).stdout.strip()
    (folder / "run.json").write_text(
        json.dumps(
            EVIDENCE
            | {
                "feature": "parallel capture processes",
                "revision": revision,
                "platform": f"{platform.system()} {platform.machine()}",
                "python": platform.python_version(),
                "command": ".venv/bin/python -m pytest scripts/acquisition/tests/test_parallel_lanes.py",
                "limits": "synthetic queue of tiny files with a file-backed bucket and a publisher stand-in; not live S3, publishers or the ECS task",
            },
            indent=2,
        )
        + "\n"
    )


@pytest.fixture
def host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LaneHost:
    return LaneHost(tmp_path, monkeypatch, MMD_UNITS)


def tracked() -> tuple[list[dict], dict[str, Any], lane_plan.Settings]:
    units = json.loads(QUEUE.read_bytes())["queue"]
    return units, json.loads(SPECS.read_bytes())["specs"], lane_plan.load_settings(REPO_ROOT / "config/acquisition/capture_lanes.json")


def members(units: list[dict], process: lane_plan.Process) -> list[str]:
    return [unit["snapshot_id"] for unit in capture_mode.selected(units, frozenset(process.sources), process.part)]


def test_the_tracked_queue_plans_eight_processes_at_once_with_every_unit_in_exactly_one() -> None:
    units, specs, settings = tracked()
    found = lane_plan.plan(units, settings, specs)
    again = lane_plan.plan(units, settings, specs)
    check(found == again, "two plans of one queue are the same")
    fixed = [process for process in found if not process.pooled]
    pooled = [process for process in found if process.pooled]
    check([process.name for process in fixed] == ["mmd_1", "mmd_2", "mmd_3", "acs_1", "acs_2"], f"{[process.name for process in fixed]}")
    check(lane_plan.at_once(found, settings) == 8, f"three MMD sub-lanes, two ACS sub-lanes and three workers: {lane_plan.at_once(found, settings)}")
    active = [unit["snapshot_id"] for unit in units if unit["disposition"] in redownload.ACTIVE]
    every = [snapshot for process in found for snapshot in members(units, process)]
    check(sorted(every) == sorted(active) and len(every) == len(set(every)), "every active unit is in exactly one process")
    check(pooled[0].name == "bls", f"the source of the setting ``first`` starts first: {[process.name for process in pooled[:3]]}")
    manual = sorted({unit["source_id"] for unit in units if unit["disposition"] in redownload.ACTIVE and capture_mode.served_by_handler(unit)})
    check(manual == ["AHRQ_SYSTEM", "main-hai-pdc"], f"the manual unit handler serves these sources: {manual}")
    (together,) = [process for process in found if process.name == "manual"]
    check(list(together.sources) == manual, f"the manual pair is one job: {together.sources}")
    single = [process for process in pooled if process.name != "manual"]
    check(all(len(process.sources) == 1 and process.part is None for process in single), "every other source has a process of its own")
    check(len({process.sources[0] for process in single}) == len(single), "no source has two pooled processes")
    # Another source's units moving does not move a unit of a split source to another sub-lane.
    reduced = [unit for unit in units if unit["source_id"] != "BLS"]
    moved = {process.name: members(reduced, process) for process in lane_plan.plan(reduced, settings, specs) if process.part is not None}
    check(moved == {process.name: members(units, process) for process in fixed}, "the sub-lane split is stable when another source changes")
    sizes = sorted(len(members(units, process)) for process in fixed)
    check(sizes[0] > 0 and sizes[-1] - sizes[0] <= 150, f"each sub-lane holds a mix: {sizes}")
    EVIDENCE["cases"]["plan"] = {"processes": len(found), "at_once": 8, "pooled": len(pooled), "units_per_sub_lane": sizes}


def test_a_sub_lane_split_gives_each_unit_the_same_process_in_a_retry_and_never_more_processes_than_units() -> None:
    units, specs, settings = tracked()
    mmd = [unit for unit in units if unit["source_id"] == "MMD"]
    few = lane_plan.plan(mmd[:2], settings, specs)
    check([process.name for process in few] == ["mmd_1", "mmd_2"], f"two units get two sub-lanes: {[process.name for process in few]}")
    one = lane_plan.plan(mmd[:1], settings, specs)
    check([process.name for process in one] == ["mmd"] and one[0].part == (0, 1), f"one unit gets one process: {one}")
    check(members(mmd[:2], few[0]) == [mmd[0]["snapshot_id"]] and members(mmd[:2], few[1]) == [mmd[1]["snapshot_id"]], "positions modulo the count")


def test_the_settings_file_refuses_what_it_cannot_run(tmp_path: Path) -> None:
    good = json.loads((REPO_ROOT / "config/acquisition/capture_lanes.json").read_text(encoding="utf-8"))
    for name, document in {
        "unknown key": good | {"threads": 2},
        "missing key": {key: value for key, value in good.items() if key != "workers"},
        "zero workers": good | {"workers": 0},
        "text count": good | {"split": {"MMD": "3"}},
        "boolean count": good | {"workers": True},
        "bad host": good | {"host_slots": {"Data CMS": 3}},
        "bad source": good | {"first": ["../x"]},
    }.items():
        path = tmp_path / f"{name.replace(' ', '_')}.json"
        path.write_text(json.dumps(document), encoding="utf-8")
        with pytest.raises(lane_plan.PlanError):
            lane_plan.load_settings(path)
    (tmp_path / "broken.json").write_text("{", encoding="utf-8")
    with pytest.raises(lane_plan.PlanError):
        lane_plan.load_settings(tmp_path / "broken.json")
    check(
        lane_plan.load_settings(REPO_ROOT / "config/acquisition/capture_lanes.json").host_slots == {CMS_HOST: 3},
        "the tracked settings cap data.cms.gov at three",
    )


def test_the_disk_shares_of_the_tracked_queue_fit_and_a_smaller_disk_names_the_unit() -> None:
    units, specs, settings = tracked()
    found = lane_plan.plan(units, settings, specs)
    free = 30 * 2**30
    check(lane_plan.disk_problems(found, free, settings) == [], "30 GiB gives each of eight processes 3.75 GiB, which stages every unit")
    problems = lane_plan.disk_problems(found, 8 * 3 * 2**30, settings)
    largest = max(found, key=lambda process: process.largest_need)
    check(any(largest.largest_unit in text and f"process {largest.name}" in text for text in problems), f"a disk of 24 GiB names the unit: {problems[:2]}")
    EVIDENCE["cases"]["disk_shares"] = {
        "free_bytes": free,
        "share_bytes": free // 8,
        "largest_unit_need_bytes": largest.largest_need,
        "largest_unit_process": largest.name,
        "needs_by_process_gib": {process.name: round(process.largest_need / 2**30, 2) for process in found if process.largest_need > 2**31 + 2**30},
    }


def test_host_slots_hold_at_most_their_count_and_a_dead_process_frees_its_slot(tmp_path: Path) -> None:
    caps = {CMS_HOST: 3}
    held = [lane_shared.HostSlots(tmp_path, caps, 0.3) for _ in range(4)]
    for slots in held[:3]:
        slots.take(CMS_HOST)
    started = time.monotonic()
    with pytest.raises(lane_shared.SlotTimeout):
        held[3].take(CMS_HOST)
    check(0.25 < time.monotonic() - started < 3, "the fourth request waits its deadline and then fails")
    held[0].release()
    held[3].take(CMS_HOST)
    held[3].take("other.example")
    check(held[3].held is None, "a host that is not capped holds no slot, and taking it returns the earlier slot")
    for slots in held:
        slots.release()
    code = (
        "import sys, time\nfrom pathlib import Path\nfrom scripts.acquisition import lane_shared\n"
        "lane_shared.HostSlots(Path(sys.argv[1]), {sys.argv[2]: 3}, 5).take(sys.argv[2])\nPath(sys.argv[3]).touch()\ntime.sleep(60)\n"
    )
    marker = tmp_path / "held.marker"
    child = start([sys.executable, "-c", code, str(tmp_path), CMS_HOST, str(marker)], REPO_ROOT, os.environ, new_session=False)
    try:
        until = time.monotonic() + 30
        while not marker.exists() and time.monotonic() < until:
            time.sleep(0.05)
        check(marker.exists(), "the child holds a slot")
        three = [lane_shared.HostSlots(tmp_path, caps, 0.3) for _ in range(3)]
        three[0].take(CMS_HOST)
        three[1].take(CMS_HOST)
        with pytest.raises(lane_shared.SlotTimeout):
            three[2].take(CMS_HOST)
        child.kill()
        child.wait(timeout=10)
        three[2].take(CMS_HOST)
        check(three[2].held is not None, "the slot of the killed process is free")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=10)
        child.communicate(timeout=10)
    EVIDENCE["cases"]["slot_locks"] = {"cap": 3, "fourth_waits_then_times_out": True, "killed_process_frees_slot": True}


def test_a_hold_is_whole_or_absent_once_made_and_an_unreadable_one_pauses(tmp_path: Path) -> None:
    first, second = lane_shared.Holds(tmp_path, "mmd_1"), lane_shared.Holds(tmp_path, "mmd_2")
    check(second.find("MMD") is None, "no hold before one is made")
    first.make("MMD", "http_429", "2026-12-02T00:00:00+00:00")
    first.make("MMD", "other_reason")
    found = second.find("MMD")
    check(found is not None and found.reason == "http_429" and found.resume_at_utc == "2026-12-02T00:00:00+00:00" and found.by == "mmd_1", f"{found}")
    second.make("MMD", "spec_incomplete")
    check(second.find("MMD") == found, "a hold with a resume time wins over a plain pause")
    check(second.find("ACS") is None, "a hold on one source holds no other")
    (tmp_path / "MMD" / "mmd_3.json").write_text("{", encoding="utf-8")
    check(second.find("MMD") == found, "a broken file beside a good one does not hide the resume time")
    broken = lane_shared.Holds(tmp_path / "x", "mmd_1")
    (tmp_path / "x").mkdir()
    (tmp_path / "x" / "MMD").write_text("not a folder", encoding="utf-8")
    seen = broken.find("MMD")
    check(seen is not None and seen.reason == "hold_unreadable", f"a hold folder that cannot be read pauses the source: {seen}")
    with pytest.raises(ValueError, match="folder name"):
        first.make("../MMD", "x")


def holds_a_slot(observer: capture_mode.Observer) -> bool:
    return observer.slots is not None and observer.slots.held is not None


def test_a_connection_to_a_capped_host_takes_its_slot_before_it_is_made_and_returns_it_when_closed(tmp_path: Path) -> None:
    """Two observers stand for two processes of the run. A process sends one request at a time, so its own second connection returns the first's slot."""
    caps = {CMS_HOST: 1}
    first_process, second_process = (capture_mode.Observer(1000, lane_shared.HostSlots(tmp_path, caps, 0.2)) for _ in range(2))
    made: list[str] = []

    class Connection:
        def __init__(self, netloc: str) -> None:
            made.append(netloc)

        def request(self, *_arguments: Any, **_options: Any) -> None:
            return None

        def close(self) -> None:
            return None

    def connect(observer: capture_mode.Observer, host: str) -> Any:
        return capture_mode.observed_connection(observer, lambda netloc, _timeout: Connection(netloc))(host, 5)

    first = connect(first_process, CMS_HOST)
    first.request("GET", "/")
    with pytest.raises(capture_mode.ContractFailure, match="host_slot_timeout"):
        connect(second_process, CMS_HOST)
    check(made == [CMS_HOST] and first_process.requests == 1 and second_process.requests == 0, f"the second connection was never made: {made}")
    first.close()
    second = connect(second_process, CMS_HOST)
    first.close()
    check(holds_a_slot(second_process), "a late second close of the first connection returns no later slot")
    second.close()
    check(not holds_a_slot(second_process), "a closed connection returns its slot")
    # One process, two connections: the first one's late close returns the slot of the first and not the second's.
    older = connect(first_process, CMS_HOST)
    newer = connect(first_process, CMS_HOST)
    older.close()
    check(holds_a_slot(first_process), "a connection that is closed late returns its own slot only")
    newer.close()
    check(not holds_a_slot(first_process), "and the newer connection returns its own")
    connect(second_process, "api.census.gov").close()
    check(not holds_a_slot(second_process), "an uncapped host takes no slot")


def peak_open(shared: Path) -> int:
    """The most requests that were open at once at the publisher stand-in, from the lines it noted: +1 at each open and -1 at each end of a body."""
    path = shared / lane_stand_ins.OPEN
    open_now = peak = 0
    for line in path.read_text(encoding="utf-8").splitlines() if path.is_file() else []:
        open_now += int(line)
        peak = max(peak, open_now)
    return peak


@pytest.mark.parametrize("capped", [True, False], ids=["cap_of_three", "no_cap_plant"])
def test_the_capped_host_never_has_more_than_three_requests_open_with_mmd_sub_lanes_and_cms_workers_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], capped: bool
) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, SLOT_UNITS)
    lanes.settings(host_slots={CMS_HOST: 3} if capped else {})
    # Without a cap every process is held at its first request until all six sent theirs, so the stand-in sees them open together.
    lanes.plant(hold_seconds=0.3, **({} if capped else {"barrier": 6}))
    lanes.job()
    peak = peak_open(lanes.shared)
    out = capfd.readouterr().out
    check(len(lanes.keys("raw/ingestion_units/")) == len(SLOT_UNITS), "every unit was captured")
    if capped:
        check(peak == 3, f"three at once and never a fourth: {peak}")
    else:
        check(peak >= 4, f"the stand-in does see more than three when the cap is off: {peak}")
    lines = lane_lines(out)
    EVIDENCE["cases"][f"host_slots_{'capped' if capped else 'uncapped_plant'}"] = {"peak_open_requests": peak, "processes": len(lines)}


def test_the_pool_starts_the_source_of_the_setting_first_then_queue_order_each_source_in_its_own_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    names = [("cost_1.csv", "CMS_HCRIS_PUF"), ("gv_1.csv", "CMS_GV"), ("gv_2.csv", "CMS_GV"), ("bls_1.csv", "BLS"), ("saipe_1.csv", "SAIPE")]
    lanes = LaneHost(tmp_path, monkeypatch, names)
    lanes.settings(workers=1, first=["SAIPE"])
    lanes.job()
    sent = lanes.asked()
    order = [item["lane"] for item in sent]
    check(order == ["saipe", "cms_hcris_puf", "cms_gv", "cms_gv", "bls"], f"the first source, then queue order, one process after the other: {order}")
    pids = {lane: {item["pid"] for item in sent if item["lane"] == lane} for lane in set(order)}
    check(all(len(found) == 1 for found in pids.values()) and len(set().union(*pids.values())) == 4, f"each source ran in a process of its own: {pids}")
    EVIDENCE["cases"]["worker_pool_order"] = {"order": order, "workers": 1}


def test_a_pool_of_two_workers_never_runs_a_third_source_while_two_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    names = [("cost_1.csv", "CMS_HCRIS_PUF"), ("gv_1.csv", "CMS_GV"), ("bls_1.csv", "BLS"), ("saipe_1.csv", "SAIPE")]
    lanes = LaneHost(tmp_path, monkeypatch, names)
    lanes.settings(workers=2)
    lanes.plant(hold_seconds=0.5)
    lanes.job()
    check(peak_open(lanes.shared) <= 2, f"at most two requests were open: {peak_open(lanes.shared)}")
    check(peak_open(lanes.shared) == 2, "and two did run together")


@pytest.fixture
def mmd_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LaneHost:
    lanes = LaneHost(tmp_path, monkeypatch, MMD_UNITS)
    lanes.settings(host_slots={})
    return lanes


def after_the_hold(lanes: LaneHost, *names: str) -> dict[str, Any]:
    """The plant that keeps the first requests of the other two sub-lanes open until a hold on MMD exists."""
    return {"wait_for_hold": {"folder": str(lanes.workspace / "scratch" / "holds" / "MMD"), "urls": [lanes.url(name) for name in names]}}


def test_a_failed_first_unit_in_one_mmd_sub_lane_stops_the_other_two_before_their_next_unit(mmd_host: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes = mmd_host
    lanes.world.bodies[lanes.url("mmd_1.csv")] = HTML
    lanes.plant(**after_the_hold(lanes, "mmd_2.csv", "mmd_3.csv"))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    asked = sorted(item["url"] for item in lanes.asked())
    check(
        asked == sorted(lanes.url(name) for name in ("mmd_1.csv", "mmd_2.csv", "mmd_3.csv", "cost_1.csv")),
        f"each sub-lane asked its first unit and no more: {asked}",
    )
    found = lanes.run_record()
    check(len(found["units"]["failed"]) == 1 and found["units"]["failed"][0]["snapshot_id"] == lanes.snapshots("mmd_1.csv")[0], f"{found['units']['failed']}")
    check(snapshots_of(found["units"]["completed"]) == lanes.snapshots("mmd_2.csv", "mmd_3.csv", "cost_1.csv"), f"{found['units']['completed']}")
    check(found["units"]["paused_not_attempted"] == lanes.snapshots("mmd_4.csv", "mmd_5.csv", "mmd_6.csv"), f"every later MMD unit waits: {found['units']}")
    check(found["units"]["paused_sources"] == ["MMD"], f"one entry for the split source: {found['units']['paused_sources']}")
    check(len(list((lanes.workspace / "scratch" / "holds" / "MMD").iterdir())) == 1, "one hold file, made by the sub-lane that failed")
    EVIDENCE["cases"]["first_unit_fails_in_one_sub_lane"] = {"asked": len(asked), "paused_not_attempted": 3, "paused_sources": found["units"]["paused_sources"]}
    lane_lines(capfd.readouterr().out)


def test_a_rate_limit_in_one_mmd_sub_lane_holds_the_others_until_the_resume_time(mmd_host: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes = mmd_host
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), **after_the_hold(lanes, "mmd_2.csv", "mmd_3.csv"))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    asked = sorted(item["url"] for item in lanes.asked())
    check(asked == sorted(lanes.url(name) for name in ("mmd_1.csv", "mmd_2.csv", "mmd_3.csv", "cost_1.csv")), f"no sub-lane asked a second unit: {asked}")
    found = lanes.run_record()
    check([item["reason"] for item in found["units"]["failed"]] == ["http_429"], f"{found['units']['failed']}")
    check(found["units"]["paused_not_attempted"] == lanes.snapshots("mmd_4.csv", "mmd_5.csv", "mmd_6.csv"), f"{found['units']}")
    check(list(found["source_cooldowns"]) == ["MMD"] and found["units"]["paused_sources"] == ["MMD"], f"{found}")
    check(len(lanes.keys("raw/ingestion_cooldowns/MMD/")) == 1, "the one cooldown record of the run, saved by the sub-lane that was limited")
    hold = json.loads(next((lanes.workspace / "scratch" / "holds" / "MMD").iterdir()).read_text(encoding="utf-8"))
    check(hold["reason"] == "http_429" and hold["resume_at_utc"] == found["source_cooldowns"]["MMD"], f"the hold names the resume time: {hold}")
    EVIDENCE["cases"]["rate_limit_in_one_sub_lane"] = {"asked": len(asked), "cooldown_records": 1, "resume_at_utc": hold["resume_at_utc"]}
    lane_lines(capfd.readouterr().out)


def test_a_process_without_a_split_source_keeps_its_own_pause_and_makes_no_hold(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, [("cost_1.csv", "CMS_HCRIS_PUF"), ("cost_2.csv", "CMS_HCRIS_PUF"), ("mmd_1.csv", "MMD")])
    lanes.world.bodies[lanes.url("cost_1.csv")] = HTML
    lanes.plant()
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    found = lanes.run_record()
    check(
        found["units"]["paused_not_attempted"] == lanes.snapshots("cost_2.csv") and found["units"]["paused_sources"] == ["CMS_HCRIS_PUF"], f"{found['units']}"
    )
    check(not (lanes.workspace / "scratch" / "holds" / "CMS_HCRIS_PUF").exists(), "a whole-source process makes no hold")


def test_the_merged_record_of_split_processes_equals_the_record_of_one_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Six MMD units in three sub-lanes, one CMS unit and a second run of the same root: the merged record has the units, counters and state of one run."""
    lanes = LaneHost(tmp_path / "split", monkeypatch, MMD_UNITS)
    lanes.settings(host_slots={})
    lanes.job()
    merged = lanes.run_record()
    alone_folder = tmp_path / "alone"
    alone_folder.mkdir()
    world = World(alone_folder, ["a.csv"])
    fill(world, MMD_UNITS)
    alone = world.run()
    check(named_units(merged["units"]) == named_units(alone["units"]), f"the same units in the same order: {merged['units']} {alone['units']}")
    check(merged["counters"] == alone["counters"], f"the same counters: {merged['counters']} {alone['counters']}")
    check(len(merged["writes"]) == len(alone["writes"]), "the same writes, the state object included")
    state = lanes.stored(f"raw/ingestion_runs/{lanes.environment()['RUN_ID']}/state/000001.json")
    one = json.loads(world.bucket.objects["raw/ingestion_runs/run01/state/000001.json"][1])
    check(state == one, f"the same run state: {state} {one}")
    EVIDENCE["cases"]["merge_equals_one_run"] = {"units": len(MMD_UNITS), "counters": merged["counters"]}


def test_the_publisher_module_has_no_name_of_the_old_lane_layout() -> None:
    check(
        not hasattr(publisher_lanes, "OWN_LANES") and not hasattr(publisher_lanes, "split") and not hasattr(publisher_lanes, "byte_caps"),
        "obsolete names are gone",
    )
