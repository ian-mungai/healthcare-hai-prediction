"""The parallel capture design on the publisher job's lanes: the process plan, shared pauses of a split source, host slots, the worker pool and shares.

Every E2E case runs ``publisher_run.main`` with its production lane runner, so each process is a real child process, with the bucket and publisher stand-ins
of ``lane_stand_ins``. No AWS call and no request leaves the machine. Each run of this module writes its facts, peak memory included, to
``data/e2e/parallel_lanes/<UTC>_<pid>/run.json``.
"""

from __future__ import annotations

import io
import json
import os
import platform
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime
from email.message import Message
from pathlib import Path
from typing import Any, cast

import pytest

from scripts.acquisition import capture_mode, lane_plan, lane_shared, publisher_lanes, publisher_run, redownload, source_cooldown, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import lane_stand_ins
from scripts.acquisition.tests.test_capture_mode import World
from scripts.acquisition.tests.test_manual_host_run import free_space
from scripts.acquisition.tests.test_publisher_host_run import HTML
from scripts.acquisition.tests.test_publisher_lanes import LaneHost, fill, isolate, lane_lines, named_units, snapshots_of
from scripts.acquisition.tests.test_task_owners import Answer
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
    # With the cap, each request is held open until three are open at once (the first time), so the peak is three on any machine; a cap that lets only two
    # through fails visibly at the end of the wait. Without it every process is held at its first request until all six sent theirs.
    lanes.plant(hold_seconds=0.3, **({"open_gate": {"count": 3, "seconds": 30}} if capped else {"barrier": 6}))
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
    first_units = {lanes.url(name) for name in ("mmd_1.csv", "mmd_2.csv", "mmd_3.csv", "cost_1.csv")}
    # A peer whose first request had not gone out when the hold was written is refused at admission, so only the first units can have been asked.
    check(lanes.url("mmd_1.csv") in asked and set(asked) <= first_units, f"each sub-lane asked at most its first unit: {asked}")
    found = lanes.run_record()
    check(len(found["units"]["failed"]) == 1 and found["units"]["failed"][0]["snapshot_id"] == lanes.snapshots("mmd_1.csv")[0], f"{found['units']['failed']}")
    unsent = set(found["units"]["paused_not_attempted"])
    check(set(lanes.snapshots("mmd_4.csv", "mmd_5.csv", "mmd_6.csv")) <= unsent, f"every later MMD unit waits: {found['units']}")
    done = set(snapshots_of(found["units"]["completed"]))
    check(
        set(lanes.snapshots("mmd_2.csv", "mmd_3.csv")) <= unsent | done and lanes.snapshots("cost_1.csv")[0] in done,
        f"each peer's first unit has an outcome: {found['units']}",
    )
    check(found["units"]["paused_sources"] == ["MMD"], f"one entry for the split source: {found['units']['paused_sources']}")
    check(len(list((lanes.workspace / "scratch" / "holds" / "MMD").iterdir())) == 1, "one hold file, made by the sub-lane that failed")
    EVIDENCE["cases"]["first_unit_fails_in_one_sub_lane"] = {
        "asked": len(asked),
        "paused_not_attempted": len(unsent),
        "paused_sources": found["units"]["paused_sources"],
    }
    lane_lines(capfd.readouterr().out)


def test_a_rate_limit_in_one_mmd_sub_lane_holds_the_others_until_the_resume_time(mmd_host: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes = mmd_host
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), **after_the_hold(lanes, "mmd_2.csv", "mmd_3.csv"))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    asked = sorted(item["url"] for item in lanes.asked())
    first_units = {lanes.url(name) for name in ("mmd_1.csv", "mmd_2.csv", "mmd_3.csv", "cost_1.csv")}
    # A peer whose first request had not gone out when the hold was written is refused at admission, so only the first units can have been asked.
    check(lanes.url("mmd_1.csv") in asked and set(asked) <= first_units, f"no sub-lane asked a second unit: {asked}")
    found = lanes.run_record()
    check([item["reason"] for item in found["units"]["failed"]] == ["http_429"], f"{found['units']['failed']}")
    unsent = set(found["units"]["paused_not_attempted"])
    check(set(lanes.snapshots("mmd_4.csv", "mmd_5.csv", "mmd_6.csv")) <= unsent, f"every later MMD unit waits: {found['units']}")
    others = set(lanes.snapshots("mmd_2.csv", "mmd_3.csv"))
    check(
        all(snapshot in unsent or snapshot in snapshots_of(found["units"]["completed"]) for snapshot in others),
        f"each peer's first unit has an outcome: {found['units']}",
    )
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
    # A bootstrap run also lists the manual units' stale records, here none; the other lists are the ones a run alone gives.
    check(merged["units"].pop("manual_stale") == [], "no manual unit in this queue")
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


def add_to_the_lane_site(code: str) -> None:
    """Add code to the ``sitecustomize.py`` that every lane process runs first, after the stand-ins are installed."""
    site = Path(os.environ["PYTHONPATH"].split(os.pathsep)[0]) / "sitecustomize.py"
    with site.open("a", encoding="utf-8") as stream:
        stream.write(code)


COOLDOWN_WRITE_FAILS = """
import time
from botocore.exceptions import ClientError
from scripts.acquisition.tests import lane_stand_ins as rig

old_put = rig.SharedBucket.put_object

def delay_then_fail(self, **arguments):
    if rig.lane_name() == "mmd_1" and "/ingestion_cooldowns/MMD/" in arguments["Key"]:
        pending = self.folder / "cooldown_pending"
        pending.mkdir()
        (pending / "started.json").touch()
        until = time.monotonic() + 5
        while time.monotonic() < until:
            if any(name in (self.folder / rig.ASKED).read_text() for name in ("mmd_5.csv", "mmd_6.csv")):
                break
            time.sleep(0.02)
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
    return old_put(self, **arguments)

rig.SharedBucket.put_object = delay_then_fail
"""


def test_a_429_holds_the_peer_sub_lanes_before_its_cooldown_is_stored_and_keeps_the_hold_when_the_store_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The storage write of the cooldown is held open for five seconds and then fails. The peers' first replies end while it is open; neither may send its
    next request, whether the write is pending or has failed."""
    lanes = LaneHost(tmp_path, monkeypatch, MMD_UNITS[:6])
    lanes.settings(host_slots={})
    pending = lanes.shared / "cooldown_pending"
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), wait_for_hold={"folder": str(pending), "urls": [lanes.url("mmd_2.csv"), lanes.url("mmd_3.csv")]})
    add_to_the_lane_site(COOLDOWN_WRITE_FAILS)
    with pytest.raises(publisher_lanes.LanesEnded, match="mmd_1"):
        lanes.job()
    check((pending / "started.json").is_file(), "the cooldown write began")
    asked = sorted(item["url"].rsplit("/", 1)[-1] for item in lanes.asked())
    check(
        "mmd_1.csv" in asked and set(asked) <= {"mmd_1.csv", "mmd_2.csv", "mmd_3.csv"},
        f"no peer sent a second request while the write was pending or after it failed: {asked}",
    )
    check(not lanes.keys("raw/ingestion_cooldowns/MMD/"), "the cooldown was not stored")
    held = json.loads(next((lanes.workspace / "scratch" / "holds" / "MMD").iterdir()).read_text(encoding="utf-8"))
    check(held["reason"] == "http_429" and held["resume_at_utc"] is not None, f"the hold names the resume time and stays: {held}")
    failed = lanes.run_record()
    check(failed["status"] == "failed" and failed["failed_lanes"][0]["lane"] == "mmd_1", f"{failed.get('failed_lanes')}")
    EVIDENCE["cases"]["hold_before_the_cooldown_write"] = {"asked": asked}


TWO_DELAYS = """
from scripts.acquisition.tests import lane_stand_ins as rig

original = rig.SharedPublisher.https_open

def distinct_retry_after(self, request):
    response = original(self, request)
    if request.full_url.endswith("mmd_1.csv"):
        response.headers.replace_header("Retry-After", "300")
    if request.full_url.endswith("mmd_2.csv"):
        response.code = 429
        response.headers["Retry-After"] = "60"
    return response

rig.SharedPublisher.https_open = distinct_retry_after
"""


def test_two_concurrent_429s_leave_the_latest_stored_expiry_in_the_merged_record_and_in_the_hold(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, MMD_UNITS[:3])
    lanes.settings(host_slots={})
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), barrier=3)
    add_to_the_lane_site(TWO_DELAYS)
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    keys = lanes.keys("raw/ingestion_cooldowns/MMD/")
    check(len(keys) == 2 and len(lanes.asked()) == 3, f"both limited replies stored a cooldown: {sorted(keys)}")
    stored = source_cooldown.latest("raw/", "MMD", keys)
    merged = datetime.fromisoformat(lanes.run_record()["source_cooldowns"]["MMD"])
    check(stored is not None and abs((stored - merged).total_seconds()) < 1, f"merged {merged.isoformat()}, latest stored {stored}")
    EVIDENCE["cases"]["merged_cooldown_is_the_latest"] = {"merged": merged.isoformat(), "latest_stored": None if stored is None else stored.isoformat()}


def test_a_hold_with_several_resume_times_gives_the_latest_whatever_the_file_order(tmp_path: Path) -> None:
    early, late = lane_shared.Holds(tmp_path, "mmd_1"), lane_shared.Holds(tmp_path, "mmd_2")
    early.make("MMD", "http_429", "2026-12-02T00:01:00+00:00")
    late.make("MMD", "http_429", "2026-12-02T00:05:00+00:00")
    found = early.find("MMD")
    check(found is not None and found.resume_at_utc == "2026-12-02T00:05:00+00:00", f"the later resume time wins over the earlier file name: {found}")


class NoSocket(urllib.request.HTTPSHandler):
    """A publisher that gives no socket at the first open, as a connection timeout does, and a reply at the second."""

    def __init__(self) -> None:
        super().__init__()
        self.asked: list[str] = []

    def https_open(self, request: Any) -> Any:
        self.asked.append(request.full_url)
        if len(self.asked) == 1:
            raise urllib.error.URLError(TimeoutError())
        headers = Message()
        headers["Content-Type"] = "text/csv"
        return Answer(io.BytesIO(b"id,value\n1,2\n"), headers, request.full_url, 200)


def test_a_failed_open_returns_its_slot_before_the_retry_backoff_and_takes_one_again_for_the_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HAI_CAPTURE_ROOT")
    slots = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.15)
    rival = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.15)
    during_backoff: list[str] = []

    class TransportTime:
        monotonic = staticmethod(time.monotonic)

        @staticmethod
        def sleep(seconds: float) -> None:
            try:
                rival.take(CMS_HOST)
                during_backoff.append("free")
            except lane_shared.SlotTimeout:
                during_backoff.append("held")
            finally:
                rival.release()

    monkeypatch.setattr(transport, "time", TransportTime)
    observer = capture_mode.Observer(1000, slots)
    publisher = NoSocket()
    opener = capture_mode.CountingTransport(transport.ReviewedTransport(publisher), observer)
    with capture_mode.observing(observer):
        result = transport.download(
            f"https://{CMS_HOST}/unit.csv", tmp_path / "download", "unit.csv", "csv", "data", transport.Limits(attempts=2), opener=opener
        )
    check(result.complete and len(publisher.asked) == 2, f"the retry ran and succeeded: {publisher.asked}")
    check(during_backoff == ["free"], f"a second requester got the slot during the backoff: {during_backoff}")
    check(observer.requests == 2, f"both opens were counted: {observer.requests}")
    EVIDENCE["cases"]["failed_open_releases_its_slot"] = {"second_requester_during_backoff": during_backoff[0]}


def test_a_rerun_of_a_complete_root_is_not_refused_for_disk_and_sends_no_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, [("cost_1.csv", "CMS_HCRIS_PUF")])
    free_space(monkeypatch, 8 * 2**30)
    lanes.job()
    check(len(lanes.keys("raw/ingestion_units/")) == 1, "the first run completed its unit")
    lanes.plant()
    capfd.readouterr()
    free_space(monkeypatch, 2**29)
    lanes.job(run_id="ingestion_0a1b2c3e")
    check(lanes.asked() == [], f"no request: {lanes.asked()}")
    second = lanes.run_record("ingestion_0a1b2c3e")
    check(second["counters"]["skipped_complete"] == 1 and second["counters"]["http_requests"] == 0, f"{second['counters']}")
    EVIDENCE["cases"]["complete_root_rerun_on_a_small_disk"] = {"free_bytes": 2**29, "skipped_complete": 1, "requests": 0}


def test_a_unit_without_a_completion_record_is_still_refused_by_name_beside_a_complete_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, [("cost_1.csv", "CMS_HCRIS_PUF"), ("gv_1.csv", "CMS_GV")])
    free_space(monkeypatch, 16 * 2**30)
    lanes.job()
    gone = lanes.world.unit_key(1)
    with lanes.bucket.shared(write=True):
        for key in [key for key in lanes.bucket.objects if key.startswith(record.unit_prefix("raw/", gone))]:
            del lanes.bucket.objects[key]
        lanes.bucket.versions = [item for item in lanes.bucket.versions if not item["Key"].startswith(record.unit_prefix("raw/", gone))]
    lanes.plant()
    free_space(monkeypatch, 2**29)
    with pytest.raises(publisher_lanes.LaneError, match="unit CMS_GV__") as caught:
        lanes.job(run_id="ingestion_0a1b2c3e")
    check("CMS_HCRIS_PUF__" not in str(caught.value), f"the complete unit is not named: {caught.value}")
    check(lanes.asked() == [], "the plan failed before any request")


def test_the_plan_charges_staging_only_to_units_without_a_completion_record() -> None:
    units, specs, settings = tracked()
    mmd = [unit for unit in units if unit["source_id"] == "MMD"]
    every = lane_plan.plan(mmd, settings, specs)
    done = frozenset(unit["snapshot_id"] for unit in mmd)
    none_left = lane_plan.plan(mmd, settings, specs, done)
    check(all(process.largest_need > 0 for process in every) and all(process.largest_need == 0 for process in none_left), "complete units need no staging")
    check(
        [(process.name, process.units, process.recorded) for process in every] == [(process.name, process.units, process.recorded) for process in none_left],
        "the split is the same",
    )


def test_a_monthly_run_charges_staging_to_every_unit_because_it_downloads_each_one_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, [("cost_1.csv", "CMS_HCRIS_PUF")])
    free_space(monkeypatch, 8 * 2**30)
    lanes.job()
    lanes.plant()
    free_space(monkeypatch, 2**29)
    with pytest.raises(publisher_lanes.LaneError, match="unit CMS_HCRIS_PUF__"):
        lanes.job(run_id="ingestion_0a1b2c3e", PUBLISHER_RUN_KIND="monthly")
    check(lanes.asked() == [], "the plan failed before any request")


CLEANUP_DELAY = """
import json
import shutil
import time
from pathlib import Path
from scripts.acquisition.tests import lane_stand_ins as rig

real_remove = shutil.rmtree
shared = Path(SHARED_DIRECTORY)

def mark_429_unwind(folder, *args, **kwargs):
    path = Path(folder)
    if rig.lane_name() == "mmd_1" and path.parent.name == "lane_mmd_1" and len(path.name) == 64:
        pending = shared / "cleanup_pending"
        pending.mkdir(exist_ok=True)
        (pending / "started.json").touch()
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            lines = (shared / rig.ASKED).read_text().splitlines()
            asked = [json.loads(line) for line in lines]
            late = [item["url"].rsplit("/", 1)[-1] for item in asked if item["lane"] == "mmd_2"]
            if {"mmd_5.csv", "mmd_8.csv"} <= set(late):
                (pending / "before_hold.json").write_text(json.dumps(late))
                break
            time.sleep(0.02)
    return real_remove(folder, *args, **kwargs)

shutil.rmtree = mark_429_unwind
"""


def test_a_peer_sends_nothing_while_the_unit_of_a_429_is_cleaned_up(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The cleanup of the limited unit is held open for six seconds. The hold must exist before it begins, so the peer's next requests never go out."""
    lanes = LaneHost(tmp_path, monkeypatch, [(f"mmd_{number}.csv", "MMD") for number in range(1, 10)])
    lanes.settings(host_slots={})
    pending = lanes.shared / "cleanup_pending"
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), wait_for_hold={"folder": str(pending), "urls": [lanes.url("mmd_2.csv")]})
    add_to_the_lane_site(CLEANUP_DELAY.replace("SHARED_DIRECTORY", repr(str(lanes.shared))))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    check((pending / "started.json").is_file(), "the cleanup began")
    sent = (pending / "before_hold.json").read_text(encoding="utf-8") if (pending / "before_hold.json").is_file() else ""
    check(not sent, f"the peer sent requests during the cleanup, before the hold existed: {sent}")
    EVIDENCE["cases"]["no_peer_request_during_the_cleanup"] = {"late_requests": 0}


LOOKUP_DELAY = """
import time
from botocore.exceptions import ClientError
from scripts.acquisition import capture_mode
from scripts.acquisition.tests import lane_stand_ins as rig

original_list = rig.SharedBucket.list_objects_v2
original_put = rig.SharedBucket.put_object
original_save = capture_mode.save_cooldown

def delay_peer_after_gate(self, **args):
    if rig.lane_name() == "mmd_2" and args["Prefix"] == SECOND_PREFIX:
        marker = self.folder / "checked_gate"
        marker.mkdir(exist_ok=True)
        (marker / "started.json").touch()
        deadline = time.monotonic() + 6
        while not (self.folder / "put_failed").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
    return original_list(self, **args)

def fail_put(self, **args):
    if rig.lane_name() == "mmd_1" and args["Key"].startswith("raw/ingestion_cooldowns/MMD/"):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
    return original_put(self, **args)

def mark_failed(*args, **options):
    try:
        return original_save(*args, **options)
    except capture_mode.StorageError:
        from pathlib import Path
        (Path(SHARED_DIRECTORY) / "put_failed").touch()
        raise

rig.SharedBucket.list_objects_v2 = delay_peer_after_gate
rig.SharedBucket.put_object = fail_put
capture_mode.save_cooldown = mark_failed
"""


def test_a_peer_that_passed_its_hold_check_before_a_slow_lookup_sends_nothing_after_a_failed_cooldown_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lanes = LaneHost(tmp_path, monkeypatch, [(f"mmd_{number}.csv", "MMD") for number in range(1, 7)])
    lanes.settings(host_slots={})
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"), wait_for_hold={"folder": str(lanes.shared / "checked_gate"), "urls": [lanes.url("mmd_1.csv")]})
    prefix = f"raw/ingestion_units/{lanes.unit_key('mmd_5.csv')}/"
    add_to_the_lane_site(LOOKUP_DELAY.replace("SHARED_DIRECTORY", repr(str(lanes.shared))).replace("SECOND_PREFIX", repr(prefix)))
    with pytest.raises(publisher_lanes.LanesEnded, match="mmd_1"):
        lanes.job()
    check((lanes.shared / "put_failed").is_file(), "the cooldown save failed")
    check((lanes.workspace / "scratch" / "holds" / "MMD" / "mmd_1.json").is_file(), "the hold stands")
    check(
        not any(item["url"] == lanes.url("mmd_5.csv") for item in lanes.asked()), "the peer sent the request of the unit it looked up before the hold existed"
    )
    failed = lanes.run_record()
    check(lanes.snapshots("mmd_5.csv")[0] in failed["units"]["paused_not_attempted"], f"that unit is listed as not attempted: {failed['units']}")
    EVIDENCE["cases"]["no_peer_request_after_a_slow_lookup"] = {"asked": len(lanes.asked())}


def test_a_request_is_refused_at_admission_when_its_source_is_held_and_leaves_no_slot_or_count(tmp_path: Path) -> None:
    holds = lane_shared.Holds(tmp_path / "holds", "mmd_1")
    slots = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.2)
    observer = capture_mode.Observer(1000, slots, lane_shared.Holds(tmp_path / "holds", "mmd_2"))
    observer.source = "MMD"
    observer.sent(CMS_HOST)
    observer.finished()
    holds.make("MMD", "http_429", "2026-12-02T00:00:00+00:00")
    with pytest.raises(capture_mode.SourceHeld):
        observer.sent(CMS_HOST)
    check(observer.requests == 1 and slots.held is None, f"no request was counted and no slot is held: {observer.requests} {slots.held}")
    other = capture_mode.Observer(1000, None, lane_shared.Holds(tmp_path / "holds", "acs_1"))
    other.source = "ACS"
    other.sent()
    check(other.requests == 1, "a source with no hold sends")


def test_every_classification_of_a_429_writes_the_timed_hold_before_it_returns_and_the_stored_record_uses_the_same_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts.acquisition import collect_census_acs_api, collect_census_acs_detailed, collect_census_acs_tables, collect_hud_api, collect_mmd_api, rate_limit

    modules = {
        "adapt_census_api": collect_census_acs_api,
        "adapt_census_detailed": collect_census_acs_detailed,
        "adapt_census_tables": collect_census_acs_tables,
        "adapt_hud_api": collect_hud_api,
        "adapt_mmd": collect_mmd_api,
    }

    def limited(*_arguments: Any, **_options: Any) -> Any:
        raise rate_limit.RateLimited("90")

    monkeypatch.setattr(capture_mode, "planned_item", lambda *_arguments: ({}, {}))
    monkeypatch.setattr(capture_mode, "client_for", lambda *_arguments: None)
    for name, module in modules.items():
        monkeypatch.setattr(module, "execute", limited)
        holds = lane_shared.Holds(tmp_path / name, "mmd_1")
        run = capture_mode.CaptureRun(
            Path("q"),
            Path("s"),
            "raw/",
            "ingestion_0a1b2c3d",
            None,
            tmp_path / name / "scratch",
            "c" * 64,
            "b" * 64,
            holds=holds,
            clock=lambda: datetime(2026, 12, 2, tzinfo=UTC),
        )
        unit = {"source_id": "MMD", "snapshot_id": "MMD__x"}
        with pytest.raises(capture_mode.RateLimit) as caught:
            getattr(capture_mode, name)(unit, {"mmd": {"measure_id": "m", "year": 2023}}, tmp_path, run, None)
        found = holds.find("MMD")
        check(found is not None and found.reason == "http_429" and found.resume_at_utc is not None, f"{name} wrote no timed hold: {found}")
        until = caught.value.until
        check(
            found is not None and until is not None and found.resume_at_utc == until.isoformat(),
            f"{name}: the hold and the record's resume time differ: {found} {until}",
        )
    EVIDENCE["cases"]["hold_at_every_429_classification"] = {"adapters": sorted(modules)}


def test_a_refused_redirect_closes_its_reply_before_it_returns_the_host_slot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HAI_CAPTURE_ROOT")
    slots = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.04)
    reply = io.BytesIO(b"redirect")
    events: list[tuple[str, bool]] = []

    class Watching(capture_mode.Observer):
        def finished(self, generation: int | None = None) -> None:
            if self.slots is not None and self.slots.held is not None:
                events.append(("release", reply.closed))
            super().finished(generation)

    class Publisher(urllib.request.HTTPSHandler):
        def https_open(self, request: Any) -> Any:
            headers = Message()
            headers["Location"] = "https://elsewhere.invalid/no.csv"
            return Answer(reply, headers, request.full_url, 302)

    observer = Watching(1000, slots)
    opener = capture_mode.CountingTransport(transport.ReviewedTransport(Publisher()), observer)
    with capture_mode.observing(observer):
        result = transport.download(
            f"https://{CMS_HOST}/unit.csv", tmp_path / "download", "unit.csv", "csv", "data", transport.Limits(attempts=1), opener=opener
        )
    check(not result.complete, "the redirect was refused")
    check(events == [("release", True)], f"the slot was returned with the reply open: {events}")


def test_a_hold_that_is_not_an_object_pauses_the_source_and_a_zone_less_time_gives_way_to_an_aware_one(tmp_path: Path) -> None:
    holds = lane_shared.Holds(tmp_path, "mmd_1")
    holds.make("MMD", "http_429", "2026-12-02T00:05:00+00:00")
    (holds.folder_of("MMD") / "mmd_1.json").write_text("[]", encoding="utf-8")
    found = holds.find("MMD")
    check(found is not None and found.reason == "hold_unreadable", f"a hold file that is a list pauses the source: {found}")
    check(
        publisher_lanes.later_cooldown("2026-12-02T00:01:00", "2026-12-02T00:05:00+00:00") == "2026-12-02T00:05:00+00:00",
        "an aware time wins over a zone-less one",
    )
    check(publisher_lanes.later_cooldown("2026-12-02T00:05:00+00:00", "2026-12-02T00:01:00") == "2026-12-02T00:05:00+00:00", "in either order")
    check(publisher_lanes.later_cooldown("2026-12-02T00:01:00", "unreadable") == "2026-12-02T00:01:00", "two values that are no aware time keep the first")


def test_a_429_that_the_transport_would_retry_after_one_second_pauses_the_peers_at_once_and_ends_the_unit_as_limited(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first ask of ``mmd_1.csv`` gets HTTP 429 with Retry-After 1 and a second ask would get the file. The transport's own retry must not run: the
    hold with the resume time exists when the 429 is read, the peers' next requests (their first replies end 1.5 s later) are refused, and the unit ends as
    limited."""
    lanes = LaneHost(tmp_path, monkeypatch, [(f"mmd_{number}.csv", "MMD") for number in range(1, 7)])
    lanes.settings(host_slots={})
    lanes.plant(rate_limit_once_url=lanes.url("mmd_1.csv"), delay_urls={lanes.url("mmd_2.csv"): 1.5, lanes.url("mmd_3.csv"): 1.5})
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    asked = [item["url"].rsplit("/", 1)[-1] for item in lanes.asked()]
    check(asked.count("mmd_1.csv") == 1, f"the limited unit was not asked again: {asked}")
    check(set(asked) <= {"mmd_1.csv", "mmd_2.csv", "mmd_3.csv"}, f"no peer sent a request after the 429: {asked}")
    found = lanes.run_record()
    check([item["reason"] for item in found["units"]["failed"]] == ["http_429"], f"the unit ended as limited: {found['units']}")
    held = json.loads(next((lanes.workspace / "scratch" / "holds" / "MMD").iterdir()).read_text(encoding="utf-8"))
    check(held["reason"] == "http_429" and held["resume_at_utc"] == found["source_cooldowns"]["MMD"], f"the pause names the resume time: {held}")
    check(len(lanes.keys("raw/ingestion_cooldowns/MMD/")) == 1, "the cooldown record is stored")
    check(set(lanes.snapshots("mmd_4.csv", "mmd_5.csv", "mmd_6.csv")) <= set(found["units"]["paused_not_attempted"]), f"{found['units']}")
    EVIDENCE["cases"]["429_with_a_short_retry_after"] = {"asked": asked}


class FakeSocket:
    """A socket that notes the bytes sent through it and answers nothing."""

    def __init__(self) -> None:
        self.sent: list[bytes] = []

    def sendall(self, data: bytes) -> None:
        self.sent.append(bytes(data))

    def settimeout(self, _seconds: float | None) -> None:
        return None

    def makefile(self, *_arguments: Any, **_options: Any) -> io.BytesIO:
        return io.BytesIO(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")

    def close(self) -> None:
        return None


def connection_that_is_held_while_it_connects(holds: lane_shared.Holds, socket_: FakeSocket) -> Any:
    """A real ``http.client`` connection whose lazy connection setup (``connect``) is where a peer's hold appears, as a slow name lookup or handshake allows."""

    class Slowly(transport.PublicHTTPSConnection):
        def connect(self) -> None:
            holds.make("MMD", "http_429", "2026-12-02T00:00:00+00:00")
            self.sock = cast(Any, socket_)

    return Slowly


def test_a_hold_that_appears_while_the_connection_is_set_up_stops_the_direct_request_before_any_byte_and_returns_the_slot(tmp_path: Path) -> None:
    socket_ = FakeSocket()
    slots = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.2)
    observer = capture_mode.Observer(1000, slots, lane_shared.Holds(tmp_path / "holds", "mmd_2"))
    observer.source = "MMD"
    connection_class = connection_that_is_held_while_it_connects(lane_shared.Holds(tmp_path / "holds", "mmd_1"), socket_)
    with capture_mode.observing(observer):
        connect = capture_mode.observed_connection(observer, lambda netloc, timeout: connection_class(netloc, timeout=timeout))
        connection = connect(CMS_HOST, 5)
        with pytest.raises(capture_mode.SourceHeld):
            connection.request("GET", "/data-api/v1/mmd-tool/")
        connection.close()
    check(socket_.sent == [], f"no byte was sent: {socket_.sent}")
    check(observer.requests == 0 and observer.refused, f"the refused request is not counted: {observer.requests}")
    rival = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.2)
    rival.take(CMS_HOST)
    check(rival.held is not None, "the slot was returned")


def test_a_hold_that_appears_while_the_connection_is_set_up_stops_the_urllib_request_before_any_byte_and_returns_the_slot(tmp_path: Path) -> None:
    socket_ = FakeSocket()
    slots = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.2)
    observer = capture_mode.Observer(1000, slots, lane_shared.Holds(tmp_path / "holds", "mmd_2"))
    observer.source = "MMD"
    connection_class = connection_that_is_held_while_it_connects(lane_shared.Holds(tmp_path / "holds", "mmd_1"), socket_)

    class Publisher(urllib.request.HTTPSHandler):
        def https_open(self, request: Any) -> Any:
            return self.do_open(connection_class, request)

    opener = urllib.request.build_opener(*capture_mode.CountingTransport(transport.ReviewedTransport(Publisher()), observer).handlers)
    with capture_mode.observing(observer), pytest.raises(capture_mode.SourceHeld):
        opener.open(urllib.request.Request(f"https://{CMS_HOST}/unit.csv"), timeout=5)
    check(socket_.sent == [], f"no byte was sent: {socket_.sent}")
    check(observer.requests == 0 and observer.refused, f"the refused request is not counted: {observer.requests}")
    rival = lane_shared.HostSlots(tmp_path / "slots", {CMS_HOST: 1}, 0.2)
    rival.take(CMS_HOST)
    check(rival.held is not None, "the slot was returned")


def test_a_429_reply_on_the_direct_path_writes_the_timed_hold_when_the_reply_arrives(tmp_path: Path) -> None:
    class Limited(FakeSocket):
        def makefile(self, *_arguments: Any, **_options: Any) -> io.BytesIO:
            return io.BytesIO(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\n\r\n")

    socket_ = Limited()

    class Open(transport.PublicHTTPSConnection):
        def connect(self) -> None:
            self.sock = cast(Any, socket_)

    holds = lane_shared.Holds(tmp_path / "holds", "mmd_1")
    run = capture_mode.CaptureRun(Path("q"), Path("s"), "raw/", "ingestion_0a1b2c3d", None, tmp_path / "scratch", "c" * 64, "b" * 64, holds=holds)
    observer = capture_mode.Observer(1000, None, holds)
    observer.source = "MMD"
    observer.on_429 = lambda response: capture_mode.rate_limit_of(run, capture_mode.rate_limit.from_response(response), "MMD")
    with capture_mode.observing(observer):
        connection = capture_mode.observed_connection(observer, lambda netloc, timeout: Open(netloc, timeout=timeout))(CMS_HOST, 5)
        connection.request("GET", "/x")
        reply = connection.getresponse()
        check(reply.status == 429, "the stand-in answered 429")
        found = holds.find("MMD")
        check(found is not None and found.reason == "http_429" and found.resume_at_utc is not None, f"the hold exists when the reply is read: {found}")
        check(observer.limited is not None and observer.limited.until is not None, "the limit and its resume time are noted")
        connection.close()


def test_the_byte_point_check_is_installed_for_a_run_and_removed_after_it(tmp_path: Path) -> None:
    connection = transport.PublicHTTPSConnection
    names = ("putrequest", "send", "response_class")
    before = {name: connection.__dict__.get(name) for name in names}
    inherited = {name: getattr(connection, name) for name in names}
    with capture_mode.observing(capture_mode.Observer(1000)):
        check(all(getattr(connection, name) is not inherited[name] for name in names), "the checks are in place during the run")
    check({name: connection.__dict__.get(name) for name in names} == before, "the connection class has its own attributes back after the run")
    check(all(getattr(connection, name) is inherited[name] for name in names), "and it sends and reads replies as before")


def limit_noticing_run(tmp_path: Path) -> tuple[capture_mode.Observer, lane_shared.Holds]:
    holds = lane_shared.Holds(tmp_path / "holds", "mmd_1")
    run = capture_mode.CaptureRun(Path("q"), Path("s"), "raw/", "ingestion_0a1b2c3d", None, tmp_path / "scratch", "c" * 64, "b" * 64, holds=holds)
    observer = capture_mode.Observer(1000, None, holds)
    observer.source = "MMD"
    observer.on_429 = lambda response: capture_mode.rate_limit_of(run, capture_mode.rate_limit.from_response(response), "MMD")
    return observer, holds


def connection_whose_close_lets_a_peer_ask(tmp_path: Path, answers: list[str]) -> Any:
    """A real connection whose reply is HTTP 429 that closes the connection (``Connection: close``). While it closes, a peer sub-lane makes its final check."""
    peer = capture_mode.Observer(1000, None, lane_shared.Holds(tmp_path / "holds", "mmd_2"))
    peer.source = "MMD"

    class Closing(FakeSocket):
        def makefile(self, *_arguments: Any, **_options: Any) -> io.BytesIO:
            return io.BytesIO(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")

    class Connection(transport.PublicHTTPSConnection):
        def connect(self) -> None:
            self.sock = cast(Any, Closing())

        def close(self) -> None:
            try:
                peer.admit()
            except capture_mode.SourceHeld:
                answers.append("refused")
            else:
                answers.append("admitted")
            super().close()

    return Connection


def test_a_peer_that_checks_while_the_429_connection_closes_is_refused_on_the_direct_path(tmp_path: Path) -> None:
    answers: list[str] = []
    observer, _holds = limit_noticing_run(tmp_path)
    connection_class = connection_whose_close_lets_a_peer_ask(tmp_path, answers)
    with capture_mode.observing(observer):
        connection = capture_mode.observed_connection(observer, lambda netloc, timeout: connection_class(netloc, timeout=timeout))(CMS_HOST, 5)
        connection.request("GET", "/x")
        connection.getresponse()
        connection.close()
    check(answers and answers[0] == "refused", f"the peer's check while the connection closed: {answers}")


def test_a_peer_that_checks_while_the_429_connection_closes_is_refused_on_the_urllib_path(tmp_path: Path) -> None:
    answers: list[str] = []
    observer, _holds = limit_noticing_run(tmp_path)
    connection_class = connection_whose_close_lets_a_peer_ask(tmp_path, answers)

    class Publisher(urllib.request.HTTPSHandler):
        def https_open(self, request: Any) -> Any:
            return self.do_open(connection_class, request)

    opener = urllib.request.build_opener(*capture_mode.CountingTransport(transport.ReviewedTransport(Publisher()), observer).handlers)
    with capture_mode.observing(observer), pytest.raises(urllib.error.HTTPError):
        opener.open(urllib.request.Request(f"https://{CMS_HOST}/unit.csv"), timeout=5)
    check(answers and answers[0] == "refused", f"the peer's check while the connection closed: {answers}")


HOLD_WRITE_FAILS = """
from scripts.acquisition import lane_shared
from scripts.acquisition.tests import lane_stand_ins as rig

original_make = lane_shared.Holds.make
failures = []

def failing_make(self, *arguments, **options):
    if rig.lane_name() == "mmd_1" and len(failures) < FAILURES:
        failures.append(1)
        raise OSError("synthetic hold write failure")
    return original_make(self, *arguments, **options)

lane_shared.Holds.make = failing_make
"""


@pytest.mark.parametrize("failures", [99, 1], ids=["every_write_fails", "first_write_fails"])
def test_a_429_ends_its_unit_by_itself_when_the_hold_cannot_be_written_and_the_retry_would_succeed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failures: int
) -> None:
    """Retry-After 1, then the file. The hold write fails, so no file stops the retry: the lane's own note of the 429 must. The unit ends limited, the cooldown
    record is stored and the failed write surfaces as the lane's failure."""
    lanes = LaneHost(tmp_path, monkeypatch, [(f"mmd_{number}.csv", "MMD") for number in range(1, 7)])
    lanes.settings(host_slots={})
    lanes.plant(rate_limit_once_url=lanes.url("mmd_1.csv"))
    add_to_the_lane_site(HOLD_WRITE_FAILS.replace("FAILURES", str(failures)))
    with pytest.raises(publisher_lanes.LanesEnded, match="mmd_1"):
        lanes.job()
    asked = [item["url"].rsplit("/", 1)[-1] for item in lanes.asked() if item["lane"] == "mmd_1"]
    check(asked == ["mmd_1.csv"], f"the limited unit was not asked again and mmd_1 went no further: {asked}")
    check(len(lanes.keys("raw/ingestion_cooldowns/MMD/")) == 1, "the cooldown record is stored")
    failed = lanes.run_record()
    check([item["lane"] for item in failed["failed_lanes"]] == ["mmd_1"], f"the failed write surfaces as the lane's failure: {failed['failed_lanes']}")
    check(lanes.snapshots("mmd_1.csv")[0] not in snapshots_of(failed["units"]["completed"]), "the limited unit did not complete")
    EVIDENCE["cases"][f"429_when_the_hold_write_fails_{failures}"] = {"mmd_1_asked": asked}
