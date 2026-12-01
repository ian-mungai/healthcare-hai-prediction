"""The publisher job's capture run in source lanes: one lane process per source group, one merged run record, and the same checks as one run.

Each E2E case runs ``publisher_run.main`` with its production lane runner, so every lane is a real child process of ``scripts.acquisition.publisher_lanes``.
The bucket and the publisher are the stand-ins of ``lane_stand_ins``, which a generated ``sitecustomize.py`` installs in each lane. No AWS call and no request
leaves the machine. Each run of this module writes its lane lines, peak memory included, to ``data/e2e/publisher_lanes/<UTC>_<pid>/run.json``.
"""

from __future__ import annotations

import base64
import json
import os
import platform
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from scripts.acquisition import capture_mode, collection_layout, publisher_lanes, publisher_run, redownload, s3_store, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import lane_stand_ins
from scripts.acquisition.tests.test_capture_mode import World, csv_body, spec_of, unit_of
from scripts.acquisition.tests.test_publisher_host_run import RUN_ID, Host
from scripts.acquisition.tests.test_task_owners import opener, storage
from scripts.process import run_command
from tests.support import check

QUEUE = Path("config/acquisition/baseline_run/queue.json")
# Queue order mixes the lanes, so a merged list that kept lane order instead of queue order would differ from one run's.
UNITS = [
    ("mmd_1.csv", "MMD"),
    ("acs_1.csv", "ACS"),
    ("cost_1.csv", "CMS_HCRIS_PUF"),
    ("mmd_2.csv", "MMD"),
    ("acs_2.csv", "ACS"),
    ("gv_1.csv", "CMS_GV"),
]
SOURCES_OF_LANE = {"mmd": {"MMD"}, "acs": {"ACS"}, "other": {"CMS_HCRIS_PUF", "CMS_GV"}}
SECOND_RUN = "ingestion_0a1b2c3e"
EVIDENCE: dict[str, Any] = {"cases": {}}


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """The host run cases' isolation: the real collection routes, no approved hosts file left in the environment and the raw root."""
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")


@pytest.fixture(scope="module", autouse=True)
def evidence() -> Iterator[None]:
    """One record per run of this module: the revision, the platform and each case's lane lines."""
    yield
    folder = REPO_ROOT / "data/e2e/publisher_lanes" / f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{os.getpid()}"
    folder.mkdir(parents=True, exist_ok=False)
    revision = run_command("git", ["rev-parse", "HEAD"], cwd=REPO_ROOT, check=True).stdout.strip()
    changed = run_command("git", ["status", "--porcelain"], cwd=REPO_ROOT, check=True).stdout.splitlines()
    (folder / "run.json").write_text(
        json.dumps(
            EVIDENCE
            | {
                "feature": "publisher capture run in source lanes",
                "revision": revision,
                "uncommitted_paths": changed,
                "platform": f"{platform.system()} {platform.machine()}",
                "python": platform.python_version(),
                "command": ".venv/bin/python -m pytest scripts/acquisition/tests/test_publisher_lanes.py",
                "limits": "synthetic queue of tiny files with a file-backed bucket and a publisher stand-in; not live S3, publishers or the ECS task",
            },
            indent=2,
        )
        + "\n"
    )


def lane_units(names: list[tuple[str, str]]) -> tuple[list[dict], dict[str, dict], dict[str, bytes]]:
    units = [unit_of(name, source) for name, source in names]
    specs = {}
    for unit, (name, source) in zip(units, names, strict=True):
        spec = spec_of(name)
        specs[unit["snapshot_id"]] = spec | {"receipt_template": spec["receipt_template"] | {"source_id": source}}
    return units, specs, {unit["url"]: csv_body(number) for number, unit in enumerate(units, 1)}


def fill(world: World, names: list[tuple[str, str]]) -> None:
    """Give a capture mode world the lane cases' units of several sources."""
    world.units, specs, bodies = lane_units(names)
    world.bodies.clear()
    world.bodies.update(bodies)
    world.write_inputs(specs)


class LaneHost(Host):
    """The host of ``test_publisher_host_run`` with units of the three lanes, whose bucket and publisher the lane processes share through ``shared``."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        super().__init__(tmp_path, ["a.csv"])
        fill(self.world, UNITS)
        (self.bundle / "hosts.json").replace(self.bundle / "publisher_hosts_scope.json")
        self.write_manifest()
        self.relock()
        self.shared = tmp_path / "shared"
        self.shared.mkdir()
        self.bucket = lane_stand_ins.SharedBucket(self.shared)
        self.cloud.bucket = self.bucket
        self.plant()
        paths = tmp_path / "lane_site"
        paths.mkdir()
        (paths / "sitecustomize.py").write_text(
            f"from scripts.acquisition.tests import lane_stand_ins\n\nlane_stand_ins.install({str(self.shared)!r})\n", encoding="utf-8"
        )
        monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(paths), str(REPO_ROOT)]))
        self.monkeypatch = monkeypatch

    def plant(self, **faults: Any) -> None:
        """The publisher's bytes and the faults of the next run; a call without faults clears the earlier ones."""
        bodies = {url: base64.b64encode(body).decode() for url, body in self.world.bodies.items()}
        (self.shared / lane_stand_ins.CONTROL).write_text(json.dumps({"bodies": bodies} | faults), encoding="utf-8")
        (self.shared / lane_stand_ins.ASKED).unlink(missing_ok=True)

    def job(self, run_id: str = RUN_ID, **changes: str) -> None:
        self.monkeypatch.chdir(self.code)
        publisher_run.main(self.environment(RUN_ID=run_id, **changes), self.cloud.factory, opener(self.world.site))

    def asked(self) -> list[dict[str, Any]]:
        path = self.shared / lane_stand_ins.ASKED
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.is_file() else []

    def url(self, name: str) -> str:
        return next(unit["url"] for unit, (found, _) in zip(self.world.units, UNITS, strict=True) if found == name)

    def keys(self, prefix: str = "") -> set[str]:
        self.bucket.refresh()
        return self.bucket.names(prefix)

    def stored(self, key: str) -> dict[str, Any]:
        self.bucket.refresh()
        return dict(json.loads(self.bucket.objects[key][1]))

    def run_record(self, run_id: str = RUN_ID) -> dict[str, Any]:
        return self.stored(record.run_record_key("raw/", run_id))

    def unit_key(self, name: str) -> str:
        index = next(number for number, (found, _) in enumerate(UNITS) if found == name)
        return self.world.unit_key(index)


@pytest.fixture
def lanes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LaneHost:
    return LaneHost(tmp_path, monkeypatch)


def lane_lines(out: str) -> dict[str, dict[str, Any]]:
    """The job's one line for each lane."""
    found = [json.loads(line) for line in out.splitlines() if line.startswith("{") and '"lane"' in line]
    check(len({item["lane"] for item in found}) == len(found), f"one line per lane: {found}")
    return {item["lane"]: item for item in found}


def keep(case: str, lines: dict[str, dict[str, Any]], **facts: Any) -> None:
    EVIDENCE["cases"][case] = {"lanes": lines} | facts


def test_the_tracked_queue_splits_into_the_mmd_the_acs_and_the_other_lane() -> None:
    units = json.loads(QUEUE.read_bytes())["queue"]
    active = [unit for unit in units if unit["disposition"] in redownload.ACTIVE]
    lanes = publisher_lanes.split(units)
    check(list(lanes) == ["mmd", "acs", "other"], f"three lanes in a fixed order: {list(lanes)}")
    check(lanes["mmd"] == ("MMD",) and lanes["acs"] == ("ACS",), f"MMD and ACS each have their own lane: {lanes['mmd']} {lanes['acs']}")
    named = [source for sources in lanes.values() for source in sources]
    check(sorted(named) == sorted({unit["source_id"] for unit in active}), "every source with an active unit is in exactly one lane")
    manual = {unit["source_id"] for unit in active if capture_mode.served_by_handler(unit)}
    check(bool(manual) and manual <= set(lanes["other"]), f"one manual unit handler serves every manual source: {sorted(manual)}")
    caps = publisher_lanes.byte_caps(units, lanes, capture_mode.BYTE_CAP)
    check(sum(caps.values()) <= capture_mode.BYTE_CAP, f"the lanes' byte caps never add up to more than the run's cap: {caps}")
    expected = {name: sum(unit["bytes"] for unit in active if unit["source_id"] in sources) for name, sources in lanes.items()}
    check(all(caps[name] > expected[name] for name in lanes), f"each lane may download its recorded bytes: {caps} {expected}")


def test_a_source_with_a_manual_unit_goes_to_the_other_lane() -> None:
    """The manual unit handler spaces its requests and reads robots.txt within one process, so a lane of its own never splits it. The tracked queue has no
    such MMD unit, so no run reaches this."""
    units, _, _ = lane_units([("mmd_1.csv", "MMD"), ("acs_1.csv", "ACS")])
    units[0] |= {"disposition": "approved_manual", "mode": "hospital_archive"}
    check(publisher_lanes.split(units) == {"acs": ("ACS",), "other": ("MMD",)}, f"{publisher_lanes.split(units)}")


def test_a_run_below_its_byte_cap_gives_each_lane_a_share_and_one_above_it_divides_the_cap() -> None:
    units, _, _ = lane_units([("mmd_1.csv", "MMD"), ("acs_1.csv", "ACS")])
    lanes = publisher_lanes.split(units)
    check(publisher_lanes.byte_caps(units, lanes, 1000) == {"mmd": 500, "acs": 500}, "each lane's recorded bytes plus an equal share of the rest")
    check(publisher_lanes.byte_caps(units, lanes, 100) == {"mmd": 50, "acs": 50}, "a cap below the recorded bytes is divided in proportion")


def single_run(folder: Path) -> tuple[World, dict[str, Any]]:
    """The same units captured by one capture run in this process, the record the merged one must match."""
    folder.mkdir()
    world = World(folder, ["a.csv"])
    fill(world, UNITS)
    return world, world.run()


def named_units(units: dict[str, Any]) -> dict[str, Any]:
    return {
        name: [(item["unit_key"], item["source_id"], item["snapshot_id"], item["reason"]) if isinstance(item, dict) else item for item in items]
        for name, items in units.items()
    }


def test_three_lane_processes_run_at_once_and_merge_into_the_record_one_run_would_write(
    lanes: LaneHost, tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    lanes.plant(barrier=3)
    lanes.job()
    out = capfd.readouterr().out
    sent = lanes.asked()
    processes = {name: {item["pid"] for item in sent if item["lane"] == name} for name in SOURCES_OF_LANE}
    check(all(len(found) == 1 for found in processes.values()), f"each lane is one process: {processes}")
    check(len(set().union(*processes.values()) | {os.getpid()}) == 4, f"three child processes, none the job's own: {processes}")
    for name, sources in SOURCES_OF_LANE.items():
        wanted = [lanes.url(unit) for unit, source in UNITS if source in sources]
        check([item["url"] for item in sent if item["lane"] == name] == wanted, f"lane {name} asks for its sources' units in queue order: {sent}")
    check(lanes.world.site.asked == [], "the job's own process sends no unit request")
    folder = f"raw/ingestion_runs/{RUN_ID}/"
    check(
        lanes.keys(folder) == {f"{folder}run.json", f"{folder}state/000001.json", f"{folder}bootstrap.json"},
        f"one run record, one state object and the bootstrap record: {sorted(lanes.keys(folder))}",
    )
    merged = lanes.run_record()
    world, alone = single_run(tmp_path / "alone")
    check(set(merged) == set(alone), f"the same fields: {sorted(merged)} {sorted(alone)}")
    check(named_units(merged["units"]) == named_units(alone["units"]), f"the same units in the same order: {merged['units']} {alone['units']}")
    check(merged["counters"] == alone["counters"], f"the same counters: {merged['counters']} {alone['counters']}")
    check(len(merged["writes"]) == len(alone["writes"]) and f"{folder}state/000001.json" in merged["writes"], "the state object is a recorded write")
    state = lanes.stored(f"{folder}state/000001.json")
    one = json.loads(world.bucket.objects["raw/ingestion_runs/run01/state/000001.json"][1])
    check(state == one, f"the same run state: {state} {one}")
    lines = lane_lines(out)
    check(set(lines) == set(SOURCES_OF_LANE) and all(item["status"] == "finished" for item in lines.values()), f"{lines}")
    check(all(item["peak_memory_bytes"] > 0 for item in lines.values()), f"each lane reports its peak memory: {lines}")
    check({name: item["units"] for name, item in lines.items()} == {"mmd": 2, "acs": 2, "other": 2}, f"{lines}")
    unit_lines = [json.loads(line) for line in out.splitlines() if line.startswith("{") and '"plan_rebuild"' not in line and '"snapshot_id"' in line]
    check(sorted(item["snapshot_id"] for item in unit_lines) == sorted(unit["snapshot_id"] for unit in lanes.world.units), "each lane's unit lines")
    keep("three_lanes_merge", lines)


def test_a_rerun_of_a_complete_root_sends_no_request_from_any_lane(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.job()
    before = lanes.keys()
    lanes.plant()
    capfd.readouterr()
    lanes.job(SECOND_RUN)
    check(lanes.asked() == [], f"no lane sent a request: {lanes.asked()}")
    folder = f"raw/ingestion_runs/{SECOND_RUN}/"
    check(lanes.keys() - before == {f"{folder}run.json", f"{folder}bootstrap.json"}, f"only run objects: {sorted(lanes.keys() - before)}")
    second = lanes.run_record(SECOND_RUN)
    check(second["counters"]["units_attempted"] == 0 and second["counters"]["skipped_complete"] == len(UNITS), f"{second['counters']}")
    check(second["units"]["skipped_complete"] == sorted(lanes.world.unit_key(index) for index in range(len(UNITS))), "every unit is skipped, in key order")
    keep("rerun_of_a_complete_root", lane_lines(capfd.readouterr().out))


def test_a_failed_lane_fails_the_run_by_name_and_a_retry_downloads_only_its_unfinished_unit(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """The ACS lane dies after it stored its second unit's objects and before that unit's completion record; the other lanes finish."""
    dying = lanes.unit_key("acs_2.csv")
    lanes.plant(crash_lane="acs", crash_put_prefix=record.unit_prefix("raw/", dying))
    with pytest.raises(publisher_lanes.LaneError, match="lane acs exited with status 1") as caught:
        lanes.job()
    check("mmd" not in str(caught.value) and "other" not in str(caught.value), f"only the failed lane is named: {caught.value}")
    failed_out = capfd.readouterr().out
    check("the planted death of a lane" in failed_out, "the failed lane's traceback is in the job log")
    lines = lane_lines(failed_out)
    check({name: item["status"] for name, item in lines.items()} == {"mmd": "finished", "acs": "failed", "other": "finished"}, f"{lines}")
    check(lanes.keys(f"raw/ingestion_runs/{RUN_ID}/") == set(), "no run record, no state object and no bootstrap record of a failed run")
    finished = {key.split("/")[2] for key in lanes.keys("raw/ingestion_units/")}
    check(finished == {lanes.unit_key(name) for name, _ in UNITS if name != "acs_2.csv"}, "every other unit has its completion record")
    data = lanes.keys("raw/cms/")
    keep("failed_lane", lines, error=str(caught.value))
    lanes.plant()
    lanes.job()
    sent = [(item["lane"], item["url"]) for item in lanes.asked()]
    check(sent == [("acs", lanes.url("acs_2.csv"))], f"the retry of the same run ID downloads only the unit without a record: {sent}")
    retried = lanes.run_record()
    check(retried["counters"]["units_attempted"] == 1 and retried["counters"]["skipped_complete"] == len(UNITS) - 1, f"{retried['counters']}")
    check(retried["counters"]["intents_created"] == 0, "the retry stores under the intent of the dead attempt")
    check({key for key in lanes.keys("raw/cms/") if "/datasets/" in key} == {key for key in data if "/datasets/" in key}, "no second data object")
    keep("retry_after_a_failed_lane", lane_lines(capfd.readouterr().out))


def process_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def test_a_lane_past_the_job_deadline_is_stopped_and_named(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.plant(hang_url=lanes.url("mmd_1.csv"))
    allowed = 20
    began = time.monotonic()
    with pytest.raises(publisher_lanes.LaneError, match=r"lane mmd passed its deadline of \d+ s"):
        lanes.job(HAI_DEADLINE_UTC=str(int(time.time()) + publisher_lanes.DEADLINE_MARGIN + allowed))
    elapsed = time.monotonic() - began
    check(elapsed < allowed + 30, f"the wait ends at its deadline: {elapsed:.1f} s")
    (pid,) = {item["pid"] for item in lanes.asked() if item["lane"] == "mmd"}
    check(process_gone(pid), "the stopped lane process is gone")
    check(lanes.keys(f"raw/ingestion_runs/{RUN_ID}/") == set(), "no run record")
    check(len(lanes.keys("raw/ingestion_units/")) == 4, "the other lanes finished their units")
    keep("lane_past_its_deadline", lane_lines(capfd.readouterr().out), seconds=round(elapsed, 1))


@pytest.mark.parametrize(("deadline", "message"), [("0", "leaves no time"), ("soon", "not epoch seconds")])
def test_a_job_deadline_that_leaves_no_time_starts_no_lane(lanes: LaneHost, deadline: str, message: str) -> None:
    with pytest.raises(publisher_lanes.LaneError, match=message):
        lanes.job(HAI_DEADLINE_UTC=deadline)
    check(lanes.asked() == [] and lanes.keys() == set(), "no request and no object")


def test_a_rate_limit_in_one_lane_pauses_only_its_source_in_the_merged_record(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.plant(rate_limit_url=lanes.url("mmd_1.csv"))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found 2 problems"):
        lanes.job()
    found = lanes.run_record()
    check(found["units"]["paused_sources"] == ["MMD"] and list(found["source_cooldowns"]) == ["MMD"], f"{found}")
    check([item["reason"] for item in found["units"]["failed"]] == ["http_429"], f"{found['units']['failed']}")
    check(found["units"]["paused_not_attempted"] == [lanes.world.units[3]["snapshot_id"]], f"{found['units']}")
    check(len(found["units"]["completed"]) == 4, "the other lanes completed their units")
    check(len(lanes.keys("raw/ingestion_cooldowns/MMD/")) == 1, "one cooldown record")
    check(lanes.keys(f"raw/ingestion_runs/{RUN_ID}/bootstrap.json") == set(), "no bootstrap record of a run with a problem")
    keep("rate_limit_in_one_lane", lane_lines(capfd.readouterr().out))


def test_a_run_of_some_sources_captures_only_them_and_stores_no_run_record_or_state(tmp_path: Path) -> None:
    world = World(tmp_path, ["a.csv"])
    fill(world, UNITS)
    run = capture_mode.CaptureRun(
        queue_path=world.folder / "queue.json",
        specs_path=world.folder / "capture_specs.json",
        root="raw/",
        run_id="run01",
        storage=storage(world.bucket),
        opener=opener(world.site),
        scratch=world.folder / "scratch",
        code_sha256="c" * 64,
        bundle_sha256="b" * 64,
        hosts=world.folder / "hosts.json",
        hosts_approval=world.folder / "hosts_approval.json",
        sources=frozenset({"ACS"}),
    )
    found, state = capture_mode.capture_run(run)
    check([item["source_id"] for item in found["units"]["completed"]] == ["ACS", "ACS"], f"only the lane's sources: {found['units']}")
    check(sorted(world.site.asked) == sorted(world.units[index]["url"] for index in (1, 4)), f"{world.site.asked}")
    check(world.bucket.names("raw/ingestion_runs/") == set(), "a lane stores no run record and no run state")
    check(len(state["attempts"]) == 2 and state["bytes_downloaded"] > 0, f"the lane hands its state back: {state}")
