"""The publisher job's capture run in processes: sub-lanes of MMD and ACS, one process per other source, one merged run record, and the same checks as one run.

Each E2E case runs ``publisher_run.main`` with its production lane runner, so every process is a real child process of ``scripts.acquisition.publisher_lanes``.
The bucket and the publisher are the stand-ins of ``lane_stand_ins``, which a generated ``sitecustomize.py`` installs in each lane. No AWS call and no request
leaves the machine. Each run of this module writes its lane lines, peak memory included, to ``data/e2e/publisher_lanes/<UTC>_<pid>/run.json``.
"""

from __future__ import annotations

import base64
import contextlib
import dataclasses
import json
import logging
import os
import platform
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError

from scripts import phase_failure
from scripts.acquisition import capture_mode, collection_layout, lane_plan, publisher_lanes, publisher_run, s3_store, transport
from scripts.acquisition import completion_record as record
from scripts.acquisition.source_registry import REPO_ROOT
from scripts.acquisition.tests import lane_stand_ins
from scripts.acquisition.tests.test_capture_mode import World, csv_body, spec_of, unit_of
from scripts.acquisition.tests.test_manual_host_run import free_space
from scripts.acquisition.tests.test_publisher_host_run import RUN_ID, Host
from scripts.acquisition.tests.test_task_owners import opener, storage
from scripts.process import SESSION_VARIABLE, run_command, start
from tests.support import check

QUEUE = Path("config/acquisition/baseline_run/queue.json")
# Queue order mixes the processes, so a merged list that kept process order instead of queue order would differ from one run's. The production settings give
# this queue nine processes: three MMD and two ACS sub-lanes at once, and four pooled jobs of which the pool runs three at once (BLS first, then queue order).
UNITS = [
    ("mmd_1.csv", "MMD"),
    ("acs_1.csv", "ACS"),
    ("cost_1.csv", "CMS_HCRIS_PUF"),
    ("mmd_2.csv", "MMD"),
    ("acs_2.csv", "ACS"),
    ("gv_1.csv", "CMS_GV"),
    ("mmd_3.csv", "MMD"),
    ("bls_1.csv", "BLS"),
    ("saipe_1.csv", "SAIPE"),
]
# Each process and the units it asks for, in plan order; eight run at once.
PROCESSES = {
    "mmd_1": ["mmd_1.csv"],
    "mmd_2": ["mmd_2.csv"],
    "mmd_3": ["mmd_3.csv"],
    "acs_1": ["acs_1.csv"],
    "acs_2": ["acs_2.csv"],
    "bls": ["bls_1.csv"],
    "cms_hcris_puf": ["cost_1.csv"],
    "cms_gv": ["gv_1.csv"],
    "saipe": ["saipe_1.csv"],
}
AT_ONCE = 8
SECOND_RUN = "ingestion_0a1b2c3e"
MONTHLY_RUN = "ingestion_1a2b3c4d"
# Nine units that record 100 bytes each and send 289: the case of a run whose processes read past the cap together.
LARGE_BODY = b"id,value\n" + b"1,2\n" * 70
# What one synthetic unit needs free: twice its recorded 100 bytes and the 1 GiB of headroom.
UNIT_NEED = 2 * 100 + 2**30
MARKER = "synthetic-provider-value-4c1d"
EVIDENCE: dict[str, Any] = {"cases": {}}


def isolate(monkeypatch: pytest.MonkeyPatch) -> None:
    """The host run cases' isolation: the real collection routes, no approved hosts file left in the environment and the raw root."""
    monkeypatch.setattr(s3_store, "load_routes", collection_layout.load_routes)
    for name in (transport.APPROVED_HOSTS_VARIABLE, transport.APPROVED_HOSTS_APPROVAL_VARIABLE):
        monkeypatch.setenv(name, "placeholder")
        monkeypatch.delenv(name)
    monkeypatch.setenv("HAI_CAPTURE_ROOT", "raw/")


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    isolate(monkeypatch)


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
    """The host of ``test_publisher_host_run`` with the units of NAMES (``UNITS``), whose bucket and publisher the processes share through ``shared``."""

    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, names: list[tuple[str, str]] | None = None) -> None:
        super().__init__(tmp_path, ["a.csv"])
        self.names = names or UNITS
        fill(self.world, self.names)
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
        self.tmp_path = tmp_path
        # The production settings, with no host capped: a case that holds every process at its first request cannot run under a cap.
        self.settings(host_slots={})

    def settings(self, **changes: Any) -> None:
        """Write the settings of the next run: the tracked ones with CHANGES."""
        path = self.tmp_path / "capture_lanes.json"
        path.write_text(json.dumps(json.loads((REPO_ROOT / "config/acquisition/capture_lanes.json").read_text(encoding="utf-8")) | changes), encoding="utf-8")
        self.monkeypatch.setattr(lane_plan, "SETTINGS_PATH", path)

    def plant(self, **faults: Any) -> None:
        """The publisher's bytes and the faults of the next run; a call without faults clears the earlier ones."""
        bodies = {url: base64.b64encode(body).decode() for url, body in self.world.bodies.items()}
        (self.shared / lane_stand_ins.CONTROL).write_text(json.dumps({"bodies": bodies} | faults), encoding="utf-8")
        (self.shared / lane_stand_ins.ASKED).unlink(missing_ok=True)
        (self.shared / lane_stand_ins.STARTED).unlink(missing_ok=True)
        (self.shared / lane_stand_ins.IDENTITIES).unlink(missing_ok=True)

    def started(self) -> set[int]:
        """The processes the stand-ins were installed in since the last plant."""
        path = self.shared / lane_stand_ins.STARTED
        return {json.loads(line)["pid"] for line in path.read_text(encoding="utf-8").splitlines()} if path.is_file() else set()

    def job(self, run_id: str = RUN_ID, lane_runner: publisher_lanes.LaneRunner | None = None, **changes: str) -> None:
        self.monkeypatch.chdir(self.code)
        options: dict[str, Any] = {} if lane_runner is None else {"lane_runner": lane_runner}
        publisher_run.main(self.environment(RUN_ID=run_id, **changes), self.cloud.factory, opener(self.world.site), **options)

    def asked(self) -> list[dict[str, Any]]:
        path = self.shared / lane_stand_ins.ASKED
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.is_file() else []

    def url(self, name: str) -> str:
        return next(unit["url"] for unit, (found, _) in zip(self.world.units, self.names, strict=True) if found == name)

    def keys(self, prefix: str = "") -> set[str]:
        self.bucket.refresh()
        return self.bucket.names(prefix)

    def stored(self, key: str) -> dict[str, Any]:
        self.bucket.refresh()
        return dict(json.loads(self.bucket.objects[key][1]))

    def run_record(self, run_id: str = RUN_ID) -> dict[str, Any]:
        return self.stored(record.run_record_key("raw/", run_id))

    def unit_key(self, name: str) -> str:
        return self.world.unit_key(unit_number(name, self.names))

    def snapshots(self, *names: str) -> list[str]:
        return [self.world.units[unit_number(name, self.names)]["snapshot_id"] for name in names]


def unit_number(name: str, names: list[tuple[str, str]] = UNITS) -> int:
    return next(number for number, (found, _) in enumerate(names) if found == name)


def snapshots_of(entries: list[dict[str, Any]]) -> list[str]:
    return [item["snapshot_id"] for item in entries]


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


def test_a_source_with_a_manual_unit_goes_to_the_manual_job() -> None:
    """The manual unit handler spaces its requests and reads robots.txt within one process, so a source it serves is never split. The tracked queue has no
    such MMD unit, so no run reaches this."""
    units, _, _ = lane_units([("mmd_1.csv", "MMD"), ("acs_1.csv", "ACS")])
    units[0] |= {"disposition": "approved_manual", "mode": "hospital_archive"}
    found = lane_plan.plan(units, lane_plan.load_settings())
    check([(item.name, item.sources, item.pooled) for item in found] == [("acs", ("ACS",), False), ("manual", ("MMD",), True)], f"{found}")


def test_the_byte_ledger_never_lends_more_than_the_cap_and_takes_back_what_a_process_did_not_use() -> None:
    ledger = lane_plan.ByteLedger(1000, {"a": 100, "b": 100, "c": 100})
    first = ledger.start("a")
    check(first == 100 + 700 // 3, f"its recorded bytes and an equal part of the rest: {first}")
    second = ledger.start("b")
    check(second == 100 + (700 - 233) // 2 and ledger.committed() <= 1000, f"{second} {ledger.committed()}")
    ledger.end("a", 150)
    third = ledger.start("c")
    check(third == 100 + (700 - 233 - 233 + (first - 150)), f"the part process a did not use goes to the last process: {third}")
    check(ledger.committed() <= 1000, f"running shares and reserved bytes stay within the cap: {ledger.committed()}")
    over = lane_plan.ByteLedger(100, {"a": 150, "b": 50})
    check([over.start("a"), over.start("b")] == [75, 25], "recorded bytes above the cap divide it in proportion, and nothing is lent")
    lost = lane_plan.ByteLedger(1000, {"a": 100, "b": 100})
    share = lost.start("a")
    lost.end("a", None)
    check(lost.start("b") == 100 + (1000 - 200 - (share - 100)), "a process whose use is unknown keeps its whole share spent")
    check(lost.committed() + share <= 1000, "and the cap still holds")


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


def test_eight_processes_run_at_once_and_merge_into_the_record_one_run_would_write(lanes: LaneHost, tmp_path: Path, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.plant(barrier=AT_ONCE)
    lanes.job()
    out = capfd.readouterr().out
    sent = lanes.asked()
    processes = {name: {item["pid"] for item in sent if item["lane"] == name} for name in PROCESSES}
    check(all(len(found) == 1 for found in processes.values()), f"each process is one process: {processes}")
    check(len(set().union(*processes.values()) | {os.getpid()}) == len(PROCESSES) + 1, f"nine child processes, none the job's own: {processes}")
    for name, wanted_units in PROCESSES.items():
        check([item["url"] for item in sent if item["lane"] == name] == [lanes.url(unit) for unit in wanted_units], f"{name} asks for its units: {sent}")
    check(lanes.world.site.asked == [], "the job's own process sends no unit request")
    folder = f"raw/ingestion_runs/{RUN_ID}/"
    check(
        lanes.keys(folder) == {f"{folder}run.json", f"{folder}state/000001.json", f"{folder}bootstrap.json"},
        f"one run record, one state object and the bootstrap record: {sorted(lanes.keys(folder))}",
    )
    merged = lanes.run_record()
    world, alone = single_run(tmp_path / "alone")
    check(set(merged) == set(alone), f"the same fields: {sorted(merged)} {sorted(alone)}")
    # A bootstrap run also lists the manual units' stale records, here none; the other lists are the ones a run alone gives.
    manual_stale = merged["units"].pop("manual_stale")
    check(manual_stale == [], f"no manual unit in this queue: {manual_stale}")
    check(named_units(merged["units"]) == named_units(alone["units"]), f"the same units in the same order: {merged['units']} {alone['units']}")
    check(merged["counters"] == alone["counters"], f"the same counters: {merged['counters']} {alone['counters']}")
    check(len(merged["writes"]) == len(alone["writes"]) and f"{folder}state/000001.json" in merged["writes"], "the state object is a recorded write")
    state = lanes.stored(f"{folder}state/000001.json")
    one = json.loads(world.bucket.objects["raw/ingestion_runs/run01/state/000001.json"][1])
    check(state == one, f"the same run state: {state} {one}")
    lines = lane_lines(out)
    check(set(lines) == set(PROCESSES) and all(item["status"] == "finished" for item in lines.values()), f"{lines}")
    check(all(item["peak_memory_bytes"] > 0 for item in lines.values()), f"each process reports its peak memory: {lines}")
    check({name: item["units"] for name, item in lines.items()} == dict.fromkeys(PROCESSES, 1), f"{lines}")
    # The pool's last job also gets what the earlier ones returned, so only the processes that ran at once are held to the cap together.
    at_once = [item["byte_share"] for name, item in lines.items() if name != "saipe"]
    check(len(at_once) == AT_ONCE and sum(at_once) <= capture_mode.BYTE_CAP, f"the shares of the eight that ran at once stay within the cap: {lines}")
    unit_lines = [json.loads(line) for line in out.splitlines() if line.startswith("{") and '"plan_rebuild"' not in line and '"snapshot_id"' in line]
    check(sorted(item["snapshot_id"] for item in unit_lines) == sorted(unit["snapshot_id"] for unit in lanes.world.units), "each process's unit lines")
    keep("eight_processes_merge", lines)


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


def test_a_failed_lane_fails_the_run_by_name_and_a_new_run_downloads_only_its_unfinished_unit(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """The second ACS sub-lane dies after it stored its unit's objects and before that unit's completion record; the other processes finish."""
    dying = lanes.unit_key("acs_2.csv")
    lanes.plant(crash_lane="acs_2", crash_put_prefix=record.unit_prefix("raw/", dying))
    with pytest.raises(publisher_lanes.LaneError, match="lane acs_2 exited with status 1") as caught:
        lanes.job()
    check("mmd" not in str(caught.value) and "acs_1" not in str(caught.value), f"only the failed process is named: {caught.value}")
    failed_out = capfd.readouterr().out
    check({"capture_lane": "acs_2", "error_codes": ["unexpected_error"]} in error_lines(failed_out), f"the process says its category: {failed_out}")
    lines = lane_lines(failed_out)
    check({name: item["status"] for name, item in lines.items()} == {name: "failed" if name == "acs_2" else "finished" for name in PROCESSES}, f"{lines}")
    folder = f"raw/ingestion_runs/{RUN_ID}/"
    check(lanes.keys(folder) == {f"{folder}run.json", f"{folder}state/000001.json"}, f"a run record and no bootstrap record: {sorted(lanes.keys(folder))}")
    failed = lanes.run_record()
    check(failed["status"] == "failed" and failed["failed_lanes"] == [{"lane": "acs_2", "reason": "exited with status 1"}], f"{failed}")
    others = [name for name, _ in UNITS if name != "acs_2.csv"]
    check(snapshots_of(failed["units"]["completed"]) == lanes.snapshots(*others), f"{failed}")
    check(failed["units"]["paused_not_attempted"] == lanes.snapshots("acs_2.csv"), f"the dead process's unfinished unit: {failed['units']}")
    finished = {key.split("/")[2] for key in lanes.keys("raw/ingestion_units/")}
    check(finished == {lanes.unit_key(name) for name, _ in UNITS if name != "acs_2.csv"}, "every other unit has its completion record")
    data = lanes.keys("raw/cms/")
    keep("failed_lane", lines, error=str(caught.value))
    lanes.plant()
    lanes.job(SECOND_RUN)
    sent = [(item["lane"], item["url"]) for item in lanes.asked()]
    check(sent == [("acs_2", lanes.url("acs_2.csv"))], f"a new run downloads only the unit without a completion record: {sent}")
    retried = lanes.run_record(SECOND_RUN)
    check("status" not in retried and "failed_lanes" not in retried, f"a run that finished has no failed status: {sorted(retried)}")
    check(retried["counters"]["units_attempted"] == 1 and retried["counters"]["skipped_complete"] == len(UNITS) - 1, f"{retried['counters']}")
    check(retried["counters"]["intents_created"] == 0, "the new run stores under the intent of the dead attempt")
    check({key for key in lanes.keys("raw/cms/") if "/datasets/" in key} == {key for key in data if "/datasets/" in key}, "no second data object")
    keep("new_run_after_a_failed_lane", lane_lines(capfd.readouterr().out))


def test_a_failed_monthly_lane_leaves_a_failed_run_record_that_the_scheduled_retry_completes(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """A monthly run after the bootstrap, whose second ACS sub-lane dies after it found its unit changed and before that unit's record. The day 2 retry
    through the job's retry kind reads the failed record and downloads only the unit the dead process left without an outcome."""
    lanes.job()
    lanes.world.bodies[lanes.url("acs_2.csv")] = csv_body(99)
    lanes.plant(crash_lane="acs_2", crash_put_prefix=record.unit_prefix("raw/", lanes.unit_key("acs_2.csv")))
    with pytest.raises(publisher_lanes.LaneError, match="lane acs_2 exited with status 1"):
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    failed = lanes.run_record(MONTHLY_RUN)
    check(failed["status"] == "failed" and failed["failed_lanes"] == [{"lane": "acs_2", "reason": "exited with status 1"}], f"{failed}")
    unchanged = lanes.snapshots(*[name for name, _ in UNITS if name != "acs_2.csv"])
    check(snapshots_of(failed["units"]["unchanged"]) == unchanged, f"the finished processes keep their outcomes: {failed['units']}")
    check(failed["units"]["paused_not_attempted"] == lanes.snapshots("acs_2.csv"), f"{failed['units']}")
    capfd.readouterr()
    lanes.plant()
    retry = publisher_run.retry_run_id(MONTHLY_RUN, 2)
    lanes.job(retry, PUBLISHER_RUN_KIND="retry", PUBLISHER_ORIGINAL_RUN=MONTHLY_RUN, PUBLISHER_RETRY_DAY="2")
    sent = [(item["lane"], item["url"]) for item in lanes.asked()]
    check(sent == [("acs_2", lanes.url("acs_2.csv"))], f"the retry downloads only the unfinished unit: {sent}")
    retried = lanes.run_record(retry)
    check(snapshots_of(retried["units"]["changed"]) == lanes.snapshots("acs_2.csv") and "status" not in retried, f"{retried}")
    check(retried["counters"]["skipped_complete"] == len(UNITS) - 1, f"every finished unit is skipped: {retried['counters']}")
    keep("retry_of_a_failed_monthly_run", lane_lines(capfd.readouterr().out))


def waited(ready: Callable[[], bool], seconds: float) -> bool:
    """Whether ``ready`` became true within ``seconds``."""
    until = time.monotonic() + seconds
    while not ready():
        if time.monotonic() > until:
            return False
        time.sleep(0.05)
    return True


def process_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def test_a_process_past_the_job_deadline_is_stopped_and_named(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.plant(hang_url=lanes.url("mmd_1.csv"))
    allowed = 20
    began = time.monotonic()
    with pytest.raises(publisher_lanes.LaneError, match=r"lane mmd_1 passed its deadline of \d+ s"):
        lanes.job(HAI_DEADLINE_UTC=str(int(time.time()) + publisher_lanes.DEADLINE_MARGIN + allowed))
    elapsed = time.monotonic() - began
    check(elapsed < allowed + 30, f"the wait ends at its deadline: {elapsed:.1f} s")
    (pid,) = {item["pid"] for item in lanes.asked() if item["lane"] == "mmd_1"}
    check(process_gone(pid), "the stopped lane process is gone")
    failed = lanes.run_record()
    check(failed["status"] == "failed" and [item["lane"] for item in failed["failed_lanes"]] == ["mmd_1"], f"{failed}")
    check(failed["units"]["paused_not_attempted"] == lanes.snapshots("mmd_1.csv"), f"{failed['units']}")
    check(len(lanes.keys("raw/ingestion_units/")) == len(UNITS) - 1, "the other processes finished their units")
    keep("lane_past_its_deadline", lane_lines(capfd.readouterr().out), seconds=round(elapsed, 1))


@pytest.mark.parametrize(("deadline", "message"), [("0", "leaves no time"), ("soon", "not epoch seconds")])
def test_a_job_deadline_that_leaves_no_time_starts_no_lane(lanes: LaneHost, deadline: str, message: str) -> None:
    with pytest.raises(publisher_lanes.LaneError, match=message):
        lanes.job(HAI_DEADLINE_UTC=deadline)
    check(lanes.asked() == [] and lanes.keys() == set(), "no request and no object")


def test_a_rate_limit_of_one_source_pauses_only_it_in_the_merged_record(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.plant(rate_limit_url=lanes.url("bls_1.csv"))
    with pytest.raises(publisher_run.PublisherError, match="evidence check found 1 problem"):
        lanes.job()
    found = lanes.run_record()
    check(found["units"]["paused_sources"] == ["BLS"] and list(found["source_cooldowns"]) == ["BLS"], f"{found}")
    check([item["reason"] for item in found["units"]["failed"]] == ["http_429"], f"{found['units']['failed']}")
    check(len(found["units"]["completed"]) == len(UNITS) - 1, "the other processes completed their units")
    check(len(lanes.keys("raw/ingestion_cooldowns/BLS/")) == 1, "one cooldown record")
    check(lanes.keys(f"raw/ingestion_runs/{RUN_ID}/bootstrap.json") == set(), "no bootstrap record of a run with a problem")
    keep("rate_limit_of_one_source", lane_lines(capfd.readouterr().out))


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


@pytest.mark.parametrize("nested", [False, True], ids=["top_level", "in_the_step_session"])
@pytest.mark.parametrize("stop_with", [signal.SIGTERM, signal.SIGKILL], ids=["sigterm", "sigkill"])
def test_a_stopped_publisher_leaves_no_lane(lanes: LaneHost, stop_with: signal.Signals, nested: bool) -> None:
    """The publisher's own entry point as the leader of a session of its own, with the first MMD sub-lane held on a request that never answers. In the
    job container the step program (services/hai/task_step.py) starts it that way with SESSION_VARIABLE set, so each lane is a nested launch in a group of
    its own inside that session; without the variable each lane is a session of its own. The signal goes to the publisher's group, which no lane is in.
    Before SIGTERM that sub-lane is frozen: a frozen process runs no check of its own, so only the job's stop of its processes can end it. SIGKILL leaves the
    job nothing to run, so only a process's own check of its job can end it."""
    lanes.plant(hang_url=lanes.url("mmd_1.csv"))
    environment = {**os.environ, **lanes.environment()}
    environment.pop(SESSION_VARIABLE, None)
    if nested:
        environment[SESSION_VARIABLE] = "1"
    job = start([sys.executable, "-m", "scripts.acquisition.publisher_run"], lanes.code, environment, new_session=True)
    found: set[int] = set()
    try:
        check(waited(lambda: any(item["lane"] == "mmd_1" for item in lanes.asked()), 60), "the first MMD sub-lane sent its request")
        (held,) = {item["pid"] for item in lanes.asked() if item["lane"] == "mmd_1"}
        found = lanes.started() - {job.pid}
        check(held in found and os.getpgid(held) != os.getpgid(job.pid), "the lane is a process outside the job's group")
        if stop_with == signal.SIGTERM:
            os.kill(held, signal.SIGSTOP)
        os.killpg(os.getpgid(job.pid), stop_with)
        _, error = job.communicate(timeout=60)
        check(job.returncode == -stop_with, f"the job ends by the signal: {job.returncode} {error[-2000:]}")
        found |= lanes.started() - {job.pid}
        check(waited(lambda: all(process_gone(pid) for pid in found), 10), f"no lane is left: {sorted(pid for pid in found if not process_gone(pid))}")
    finally:
        for pid in (found | {job.pid}) - {os.getpid()}:
            if pid != job.pid or job.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        if job.returncode is None:
            job.communicate(timeout=30)
    EVIDENCE["cases"][f"publisher_stopped_by_{stop_with.name.lower()}"] = {"lanes_started": len(found), "lanes_left": 0}


def rewritten_jobs(monkeypatch: pytest.MonkeyPatch, change: Callable[[list[publisher_lanes.Job]], None]) -> None:
    """Run ``change`` after the job wrote its lanes' specifications and before it starts them."""
    written = publisher_lanes.write_jobs

    def then_change(*arguments: Any) -> list[publisher_lanes.Job]:
        jobs = written(*arguments)
        change(jobs)
        return jobs

    monkeypatch.setattr(publisher_lanes, "write_jobs", then_change)


def test_a_lane_whose_job_is_already_gone_sends_nothing(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch) -> None:
    """The specifications name another process as the job, as they would for a lane that starts after its job ended."""

    def orphaned(jobs: list[publisher_lanes.Job]) -> None:
        for job in jobs:
            job.spec.write_text(json.dumps(json.loads(job.spec.read_text(encoding="utf-8")) | {"parent": 1}), encoding="utf-8")

    rewritten_jobs(monkeypatch, orphaned)
    with pytest.raises(publisher_lanes.LaneError, match="lane mmd_1 exited with status 1"):
        lanes.job()
    check(len(lanes.started()) == len(PROCESSES) and lanes.asked() == [], f"every process started and none sent a request: {lanes.asked()}")
    check(not (lanes.shared / lane_stand_ins.IDENTITIES).exists(), "no lane made an AWS call")
    check(lanes.keys("raw/ingestion_units/") == set(), "no unit was captured")


def test_a_lane_that_cannot_write_its_result_keeps_the_outcome_of_every_unit_it_finished(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch) -> None:
    """The second ACS sub-lane captures its unit and then fails, because a folder stands where its result file goes."""

    def block(jobs: list[publisher_lanes.Job]) -> None:
        next(job for job in jobs if job.name == "acs_2").result.mkdir()

    rewritten_jobs(monkeypatch, block)
    with pytest.raises(publisher_lanes.LaneError, match="lane acs_2 exited with status 1"):
        lanes.job()
    failed = lanes.run_record()
    check(len(failed["units"]["completed"]) == len(UNITS) and failed["units"]["paused_not_attempted"] == [], f"{failed['units']}")


def test_specifications_written_after_the_cutoff_start_no_lane(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    cutoff = time.time() + 3

    def late(_jobs: list[publisher_lanes.Job]) -> None:
        time.sleep(max(0.0, cutoff - time.time()) + 0.5)

    rewritten_jobs(monkeypatch, late)
    with pytest.raises(publisher_lanes.LaneError, match="lane mmd_1 was not started: the job deadline cutoff had passed"):
        lanes.job(HAI_DEADLINE_UTC=str(cutoff + publisher_lanes.DEADLINE_MARGIN))
    check(lanes.started() == set() and lanes.asked() == [], f"no lane process started: {lanes.started()}")
    failed = lanes.run_record()
    check([item["lane"] for item in failed["failed_lanes"]] == list(PROCESSES), f"{failed}")
    check(failed["units"]["paused_not_attempted"] == lanes.snapshots(*[name for name, _ in UNITS]), f"{failed['units']}")
    check(lanes.keys("raw/ingestion_units/") == set(), "no unit was captured")
    keep("specifications_after_the_cutoff", lane_lines(capfd.readouterr().out))


def test_the_lanes_together_never_read_past_the_run_byte_cap(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    cap = 100 * len(UNITS)
    executed = publisher_lanes.execute
    monkeypatch.setattr(publisher_lanes, "execute", lambda run, *rest: executed(dataclasses.replace(run, byte_cap=cap), *rest))
    for url in lanes.world.bodies:
        lanes.world.bodies[url] = LARGE_BODY
    # One unit whose body fits its share, so at least one object is stored and the comparison below is never empty.
    small = csv_body(1)
    lanes.world.bodies[lanes.url("bls_1.csv")] = small
    # No Content-Length, so only the cap and not a length check can tell a cut body from a whole one.
    lanes.plant(no_content_length=True)
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job()
    found = lanes.run_record()
    check(found["counters"]["bytes_downloaded"] <= cap, f"the lanes together stay within the cap of {cap}: {found['counters']}")
    check({item["reason"] for item in found["units"]["failed"]} == {"byte_cap_exceeded"}, f"{found['units']['failed']}")
    # A peer sub-lane that a hold refuses before its request returns its whole share, which the last pooled job may then spend on a whole unit. Whatever is
    # stored is the whole body: each stored data object is the bytes the publisher sent.
    completed = len(found["units"]["completed"])
    check(completed < len(UNITS), f"the cap stopped most units: {completed}")
    lanes.bucket.refresh()
    stored = {key: lanes.bucket.objects[key][1] for key in lanes.keys("raw/") if "/datasets/" in key}
    check(len(stored) == completed, f"one data object for each completed unit: {len(stored)} {completed}")
    check(small in stored.values(), f"the small unit was stored whole: {[len(body) for body in stored.values()]}")
    check(
        all(body in (LARGE_BODY, small) for body in stored.values()),
        f"every stored object holds the bytes the publisher sent: {[len(body) for body in stored.values()]}",
    )
    keep("lanes_within_the_byte_cap", lane_lines(capfd.readouterr().out), cap=cap, bytes_downloaded=found["counters"]["bytes_downloaded"])


@pytest.mark.parametrize(
    ("free", "admitted"), [(AT_ONCE * UNIT_NEED, False), (AT_ONCE * UNIT_NEED + AT_ONCE, True)], ids=["share_equals_one_unit", "share_above_one_unit"]
)
def test_each_process_admits_units_into_its_share_of_the_free_disk(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, free: int, admitted: bool) -> None:
    """The job reports ``free`` bytes free; each process's own disk has far more. Eight processes run at once and each gets an eighth, so the plan is refused
    before any request when an eighth cannot stage a unit, and the processes together never admit more than the disk the job saw."""
    free_space(monkeypatch, free)
    if admitted:
        lanes.job()
        check(len(lanes.keys("raw/ingestion_units/")) == len(UNITS), "every unit fits an eighth of the disk")
        return
    with pytest.raises(publisher_lanes.LaneError, match=r"unit \S+ of process \S+ needs \d+ bytes free and the share of each process is \d+"):
        lanes.job()
    check(lanes.asked() == [] and lanes.keys("raw/") == set(), "the plan failed before any request or object")


def test_no_response_is_read_once_the_byte_cap_is_spent() -> None:
    """A read that fills the cap is refused, and no later read reaches a response. A run reaches the second part only through a later unit whose recorded size
    still fits, which the unit's admission refuses first."""
    observer, asked = capture_mode.Observer(byte_cap=10), []

    def read(_response: Any, size: int) -> bytes:
        asked.append(size)
        return b"x" * size

    for _ in range(2):
        with pytest.raises(capture_mode.ContractFailure, match="byte_cap_exceeded"):
            observer.read(read, None, 64)
    check(asked == [10] and observer.bytes == 10, f"one read of the bytes left and none after: {asked} {observer.bytes}")


def error_lines(out: str) -> list[dict[str, Any]]:
    """The fixed lines a lane writes when it fails."""
    return [json.loads(line) for line in out.splitlines() if line.startswith("{") and '"error_codes"' in line]


def test_no_provider_or_library_text_reaches_a_lane_log_or_the_job_log(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """Provider text in four places: the error of the first ACS sub-lane's identity call, a warning on standard error at each request, a plain write on the
    first MMD sub-lane's standard output and standard error written before each process opens its log."""
    lanes.plant(
        identity_error={"lane": "acs_1", "message": f"{MARKER}-identity"},
        stderr_noise=f"{MARKER}-warning",
        stdout_noise={"lane": "mmd_1", "message": f"{MARKER}-stdout"},
        startup_noise=f"{MARKER}-startup",
    )
    with pytest.raises(publisher_lanes.LaneError, match="lane acs_1 exited with status 1") as caught:
        lanes.job()
    captured = capfd.readouterr()
    folder = lanes.workspace / "scratch" / "lanes"
    sinks = {"job output": captured.out, "job error output": captured.err, "job error": str(caught.value)}
    sinks |= {path.name: path.read_text(encoding="utf-8") for path in folder.iterdir()}
    check("acs_1.log" in sinks, f"the process log was read: {sorted(sinks)}")
    check('"status": "completed"' in sinks["mmd_1.log"], "a process's own lines still reach its log")
    check(sorted(name for name, text in sinks.items() if MARKER in text) == [], f"{sorted(name for name, text in sinks.items() if MARKER in text)}")
    check(MARKER not in json.dumps(lanes.run_record()), "the stored run record holds none of it")
    check({"capture_lane": "acs_1", "error_codes": ["unexpected_error"]} in error_lines(captured.out), f"the process says its category: {captured.out}")
    withheld = {json.loads(line)["capture_lane"] for line in captured.out.splitlines() if '"withheld_startup_output_bytes"' in line}
    check(withheld == set(PROCESSES), f"the job says which process wrote before its log opened: {withheld}")
    keep("provider_text_withheld", lane_lines(captured.out))


def test_a_lane_that_ends_early_keeps_its_noted_outcomes_and_lists_every_other_unit_as_not_attempted(tmp_path: Path) -> None:
    """A skipped unit is noted by its unit key and a unit no handler runs is never attempted. The lane cases reach neither before a lane dies."""
    world = World(tmp_path, ["a.csv"])
    fill(world, UNITS)
    world.units[unit_number("mmd_2.csv")] |= {"disposition": "approved_manual", "mode": "hud_xlsx"}
    specs = json.loads((tmp_path / "capture_specs.json").read_text(encoding="utf-8"))["specs"]
    run = capture_mode.CaptureRun(
        queue_path=tmp_path / "queue.json",
        specs_path=tmp_path / "capture_specs.json",
        root="raw/",
        run_id="run01",
        storage=storage(world.bucket),
        scratch=tmp_path / "scratch",
        code_sha256="c" * 64,
        bundle_sha256="b" * 64,
        sources=frozenset(source for _, source in UNITS),
    )
    done = {"unit_key": "k" * 64, "source_id": "CMS_HCRIS_PUF", "snapshot_id": world.units[unit_number("cost_1.csv")]["snapshot_id"], "reason": None}
    progress: dict[str, dict[str, list]] = {"done": {"completed": [done], "skipped_complete": [world.unit_key(unit_number("acs_1.csv"))]}, "outside": {}}
    found, state = capture_mode.unfinished_run(run, world.units, specs, "d" * 64, progress, capture_mode.utc_now())
    ids = [unit["snapshot_id"] for unit in world.units]
    check(found["units"]["completed"] == [done] and found["units"]["skipped_complete"] == [world.unit_key(1)], f"{found['units']}")
    check(found["units"]["manual_not_attempted"] == [ids[3]], f"{found['units']}")
    check(found["units"]["paused_not_attempted"] == [ids[0], ids[4], ids[5], ids[6], ids[7], ids[8]], f"{found['units']}")
    check(found["counters"]["http_requests"] == 0 and found["writes"] == [] and state["attempts"] == {}, f"{found}")
    check(world.bucket.names() == set(), "building the record stores nothing")


def parent_job(lanes: LaneHost, **changes: str) -> tuple[int, str, str]:
    """The publisher's own entry point as a process of its own, as the job container runs it: its exit status, its output and its error output."""
    environment = {**os.environ, **lanes.environment(**changes)}
    environment.pop(SESSION_VARIABLE, None)
    job = start([sys.executable, "-m", "scripts.acquisition.publisher_run"], lanes.code, environment, new_session=True)
    try:
        output, error = job.communicate(timeout=120)
    finally:
        if job.returncode is None:
            job.kill()
            job.communicate(timeout=30)
    return job.returncode, output, error


@pytest.mark.parametrize("fault", ["identity_error", "client_error"])
@pytest.mark.parametrize("kind", ["bootstrap", "monthly"])
def test_no_provider_text_of_a_failure_in_the_job_itself_reaches_its_log_or_records(lanes: LaneHost, fault: str, kind: str) -> None:
    """Provider text in the job's own process: the error of its identity call or of its bucket client, a library's log record and a warning from the warnings
    module. A monthly run also tries to store its failed record, which the same fault stops."""
    if kind == "monthly":
        lanes.job()
    lanes.plant(
        **{fault: {"lane": "", "message": f"{MARKER}-{fault}"}},
        library_log={"lane": "", "message": f"{MARKER}-library"},
        library_warning={"lane": "", "message": f"{MARKER}-warning"},
    )
    run_id = MONTHLY_RUN if kind == "monthly" else SECOND_RUN
    status, output, error = parent_job(lanes, RUN_ID=run_id, PUBLISHER_RUN_KIND=kind)
    check(status == 1, f"the job fails: {status} {error[-1500:]}")
    lanes.bucket.refresh()
    sinks = {"job output": output, "job error output": error} | {
        key: body.decode("utf-8", errors="replace") for key, (_, body, _) in lanes.bucket.objects.items()
    }
    check(sorted(name for name, text in sinks.items() if MARKER in text) == [], f"{sorted(name for name, text in sinks.items() if MARKER in text)}")
    failures = [json.loads(line.removeprefix(phase_failure.MARKER)) for line in error.splitlines() if line.startswith(phase_failure.MARKER)]
    check([found["codes"] for found in failures] == [["unexpected_error"]], f"one failure line with the codes of the failure: {failures} {error[-1500:]}")
    check(lanes.keys(record.run_record_key("raw/", run_id)) == set(), "no run record without the task's identity and bucket")
    told = {"failed_run_record": "not_stored", "error_codes": ["unexpected_error"]}
    check((told in [json.loads(line) for line in output.splitlines() if '"failed_run_record"' in line]) == (kind == "monthly"), output)
    EVIDENCE["cases"][f"job_provider_text_{fault}_{kind}"] = {"exit_status": status, "codes": failures[0]["codes"]}


def test_a_failure_the_job_names_drops_any_provider_error_it_was_raised_from(monkeypatch: pytest.MonkeyPatch) -> None:
    """No path of the job raises its own error from a provider's, so only this case shows that none would carry one into the log."""

    def raising() -> None:
        try:
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": MARKER}}, "GetCallerIdentity")
        except ClientError as error:
            raise publisher_run.PublisherError("A fixed message.") from error

    monkeypatch.setattr(publisher_run, "main", raising)
    monkeypatch.setattr(logging.getLogger(), "handlers", list(logging.getLogger().handlers))
    with pytest.raises(publisher_run.PublisherError, match="A fixed message") as caught:
        publisher_run.job()
    shown = "".join(traceback.format_exception(caught.value))
    check(MARKER not in shown, f"the traceback shows no provider text: {shown}")


def test_a_failure_the_job_itself_names_keeps_its_fixed_message(lanes: LaneHost) -> None:
    """The job's own errors hold fixed words and names only, so their text stays in the log."""
    (lanes.seed / "mmd_browser_history/mmd_data.csv").write_bytes(b"changed")
    status, _, error = parent_job(lanes)
    check(status == 1 and "differs from the manifest" in error, f"{status} {error[-1500:]}")


def spoiled_seed(lanes: LaneHost, _monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, str], Callable[[], None]]:
    path = lanes.seed / "mmd_browser_history/mmd_data.csv"
    before = path.read_bytes()
    path.write_bytes(b"changed")

    def restore() -> None:
        path.write_bytes(before)

    return {}, restore


def no_time(_lanes: LaneHost, _monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, str], Callable[[], None]]:
    return {"HAI_DEADLINE_UTC": "0"}, lambda: None


def identity_fails_once(lanes: LaneHost, monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, str], Callable[[], None]]:
    answered = lanes.cloud.get_caller_identity
    calls: list[int] = []

    def once() -> dict:
        calls.append(1)
        if len(calls) == 1:
            raise ClientError({"Error": {"Code": "Throttling", "Message": "synthetic"}}, "GetCallerIdentity")
        return answered()

    monkeypatch.setattr(lanes.cloud, "get_caller_identity", once)
    return {}, lambda: None


@pytest.mark.parametrize(
    ("fault", "raised"),
    [(spoiled_seed, publisher_run.PublisherError), (no_time, publisher_lanes.LaneError), (identity_fails_once, ClientError)],
    ids=["seed_differs", "no_time_for_lanes", "identity_fails_once"],
)
def test_a_monthly_run_that_fails_before_its_lanes_leaves_a_failed_record_that_the_scheduled_retry_completes(
    lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], fault: Callable, raised: type[Exception]
) -> None:
    lanes.job()
    changes, restore = fault(lanes, monkeypatch)
    lanes.plant()
    capfd.readouterr()
    with pytest.raises(raised):
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly", **changes)
    failed_out = capfd.readouterr().out
    check(lanes.asked() == [], "no lane sent a request")
    restore()
    retry = publisher_run.retry_run_id(MONTHLY_RUN, 2)
    lanes.job(retry, PUBLISHER_RUN_KIND="retry", PUBLISHER_ORIGINAL_RUN=MONTHLY_RUN, PUBLISHER_RETRY_DAY="2")
    check('{"failed_run_record": "stored"}' in failed_out, f"the failed run says its record is stored: {failed_out}")
    failed = lanes.run_record(MONTHLY_RUN)
    check(failed["status"] == "failed" and failed["recheck"] is True and failed["root"] == "raw/", f"{failed}")
    reason = "the job failed before its lanes started"
    check(failed["failed_lanes"] == [{"lane": name, "reason": reason} for name in PROCESSES], f"{failed['failed_lanes']}")
    every = lanes.snapshots(*[name for name, _ in UNITS])
    check(failed["units"]["paused_not_attempted"] == every and failed["writes"] == [] and failed["counters"]["http_requests"] == 0, f"{failed}")
    check(lanes.keys(f"raw/ingestion_runs/{MONTHLY_RUN}/") == {record.run_record_key("raw/", MONTHLY_RUN)}, "only its run record")
    check(sorted(item["url"] for item in lanes.asked()) == sorted(lanes.world.bodies), f"the retry rechecks every unit: {lanes.asked()}")
    retried = lanes.run_record(retry)
    check(sorted(snapshots_of(retried["units"]["unchanged"])) == sorted(every) and "status" not in retried, f"{retried}")
    EVIDENCE["cases"][f"monthly_failed_before_its_lanes_{fault.__name__}"] = {"units_listed": len(every), "rechecked_by_the_retry": len(lanes.asked())}


def test_a_monthly_run_that_stored_its_record_keeps_it_when_it_fails_later(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """Its evidence check fails after the lanes' record is stored."""
    lanes.job()
    lanes.plant(rate_limit_url=lanes.url("bls_1.csv"))
    capfd.readouterr()
    with pytest.raises(publisher_run.PublisherError, match="evidence check found"):
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check('"failed_run_record"' not in capfd.readouterr().out, "no second record is tried")
    stored = lanes.run_record(MONTHLY_RUN)
    check("status" not in stored and len(stored["units"]["unchanged"]) == len(UNITS) - 1, f"the record of the processes stands: {stored}")


def test_a_bootstrap_run_that_fails_before_its_lanes_stores_no_record(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    lanes.job()
    capfd.readouterr()
    with pytest.raises(publisher_lanes.LaneError):
        lanes.job(SECOND_RUN, HAI_DEADLINE_UTC="0")
    check(lanes.keys(record.run_record_key("raw/", SECOND_RUN)) == set() and '"failed_run_record"' not in capfd.readouterr().out, "no record and no line")


def failing_save(monkeypatch: pytest.MonkeyPatch, name: str, *, failures: int, populated_only: bool = False) -> list[int]:
    """Make the first FAILURES calls of ``capture_mode.<name>`` raise ``OSError`` (only those with a state that holds attempts, for ``populated_only``). Returns
    the list that notes each call."""
    prior = getattr(capture_mode, name)
    calls: list[int] = []

    def fail(run: capture_mode.CaptureRun, found: dict[str, Any]) -> None:
        calls.append(1)
        if len(calls) <= failures and (not populated_only or found["attempts"]):
            raise OSError("synthetic storage failure")
        prior(run, found)

    monkeypatch.setattr(capture_mode, name, fail)
    return calls


@pytest.mark.parametrize(
    ("name", "populated_only", "failures"), [("save_state", True, 99), ("save_run_record", False, 1)], ids=["state_write_always", "record_write_once"]
)
def test_a_monthly_run_whose_outcomes_cannot_be_stored_keeps_them_so_the_retry_repeats_no_unit(
    lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str], name: str, populated_only: bool, failures: int
) -> None:
    """Every monthly check finishes and the lanes' outcomes are merged, then the write of the run's state fails every time, or the first write of its record."""
    lanes.job()
    prior = getattr(capture_mode, name)
    failing_save(monkeypatch, name, failures=failures, populated_only=populated_only)
    lanes.plant()
    capfd.readouterr()
    with pytest.raises(Exception) as caught:
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    out = capfd.readouterr().out
    monkeypatch.setattr(capture_mode, name, prior)
    check(len(lanes.asked()) == len(UNITS), f"the monthly run checked every unit: {lanes.asked()}")
    lanes.plant()
    retry = publisher_run.retry_run_id(MONTHLY_RUN, 2)
    lanes.job(retry, PUBLISHER_RUN_KIND="retry", PUBLISHER_ORIGINAL_RUN=MONTHLY_RUN, PUBLISHER_RETRY_DAY="2")
    check(lanes.asked() == [], f"the retry repeats no unit that the monthly run finished: {lanes.asked()}")
    kept = lanes.run_record(MONTHLY_RUN)
    check(kept["status"] == "failed" and kept["failed_lanes"] == [{"lane": "job", "reason": publisher_lanes.UNSTORED}], f"{kept}")
    check(len(kept["units"]["unchanged"]) == len(UNITS) and kept["units"]["paused_not_attempted"] == [], f"every outcome is kept: {kept['units']}")
    check(isinstance(caught.value, publisher_lanes.LanesEnded) and "kept in a run record" in str(caught.value), f"the failure says so: {caught.value!r}")
    check('"failed_run_record"' not in out, "no record of unattempted units is tried")
    check(lanes.run_record(retry)["counters"]["skipped_complete"] == len(UNITS), "the retry skips every unit")
    EVIDENCE["cases"][f"outcomes_kept_after_a_{name}_failure"] = {"units_kept": len(kept["units"]["unchanged"]), "retry_requests": 0}


def test_outcomes_that_cannot_be_stored_at_all_leave_no_record_and_no_record_of_unattempted_units(
    lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The record write fails twice, for the run and for the kept outcomes. A third write, the broad fallback's, would succeed, and must not be tried."""
    lanes.job()
    calls = failing_save(monkeypatch, "save_run_record", failures=2)
    lanes.plant()
    capfd.readouterr()
    with pytest.raises(Exception) as caught:
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check('"failed_run_record"' not in capfd.readouterr().out and len(calls) == 2, f"two writes and no fallback: {calls}")
    check(lanes.keys(record.run_record_key("raw/", MONTHLY_RUN)) == set(), "no run record")
    check(isinstance(caught.value, publisher_lanes.LanesEnded) and "No run record was stored" in str(caught.value), f"the failure says so: {caught.value!r}")


def test_a_failure_before_the_lanes_were_written_still_gets_the_record_of_unattempted_units(
    lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The specifications cannot be written, so no lane exists and no outcome does."""
    lanes.job()
    capfd.readouterr()
    monkeypatch.setattr(publisher_lanes, "write_jobs", lambda *_arguments: (_ for _ in ()).throw(OSError("synthetic write failure")))
    with pytest.raises(OSError, match="synthetic write failure"):
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check('{"failed_run_record": "stored"}' in capfd.readouterr().out, "the fallback stored its record")
    check(lanes.run_record(MONTHLY_RUN)["units"]["paused_not_attempted"] == lanes.snapshots(*[name for name, _ in UNITS]), "every unit is not attempted")


def test_a_launch_failure_after_the_lanes_were_written_keeps_what_the_lanes_noted(lanes: LaneHost, capfd: pytest.CaptureFixture[str]) -> None:
    """The first ACS sub-lane cannot be started, so the pool stops the others. Each lane's outcomes stand, and the lanes without a result are named."""

    def runner(spec: Path, environment: Mapping[str, str], cutoff: float) -> int:
        if spec.name.startswith("acs_1"):
            raise OSError("synthetic launch failure")
        return publisher_lanes.run_lane_process(spec, environment, cutoff)

    lanes.job()
    capfd.readouterr()
    with pytest.raises(Exception, match="lane acs_1 was stopped") as caught:
        lanes.job(MONTHLY_RUN, lane_runner=runner, PUBLISHER_RUN_KIND="monthly")
    check('"failed_run_record"' not in capfd.readouterr().out, "no record of unattempted units is tried")
    stored = lanes.run_record(MONTHLY_RUN)
    reasons = {item["lane"]: item["reason"] for item in stored["failed_lanes"]}
    check(stored["status"] == "failed" and reasons["acs_1"] == publisher_lanes.STOPPED, f"{stored['failed_lanes']}")
    named = [item["snapshot_id"] if isinstance(item, dict) else item for name, items in stored["units"].items() if name != "paused_sources" for item in items]
    wanted = lanes.snapshots(*[name for name, _ in UNITS])
    check(sorted(item for item in named if item in wanted) == sorted(wanted), f"each unit is in the record once: {stored['units']}")
    check(isinstance(caught.value, publisher_lanes.LanesEnded), f"{caught.value!r}")


def test_a_failure_after_every_lane_finished_still_fails_the_run_and_keeps_every_outcome(
    lanes: LaneHost, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The report of the third lane that ended fails, so every lane already left its result."""
    ended = publisher_lanes.failure_of
    calls: list[int] = []

    def failing_report(*arguments: Any) -> str | None:
        calls.append(1)
        if len(calls) == len(PROCESSES):
            raise OSError("synthetic report failure")
        return ended(*arguments)

    lanes.job()
    monkeypatch.setattr(publisher_lanes, "failure_of", failing_report)
    capfd.readouterr()
    with pytest.raises(publisher_lanes.LanesEnded, match="lane job was stopped"):
        lanes.job(MONTHLY_RUN, PUBLISHER_RUN_KIND="monthly")
    check('"failed_run_record"' not in capfd.readouterr().out, "no record of unattempted units is tried")
    stored = lanes.run_record(MONTHLY_RUN)
    check(stored["status"] == "failed" and [item["lane"] for item in stored["failed_lanes"]] == ["job"], f"{stored['failed_lanes']}")
    check(len(stored["units"]["unchanged"]) == len(UNITS) and stored["units"]["paused_not_attempted"] == [], f"every outcome is kept: {stored['units']}")


def test_no_text_of_a_thread_or_a_dropped_object_reaches_the_job_log(monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    """A background thread's error and an error in a finalizer go to the interpreter's own hooks, which print the exception text."""

    def failing_work() -> None:
        def work() -> None:
            raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": f"{MARKER}-thread"}}, "GetCallerIdentity")

        thread = threading.Thread(target=work)
        thread.start()
        thread.join()

        class Dropped:
            def __del__(self) -> None:
                raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": f"{MARKER}-dropped"}}, "GetCallerIdentity")

        Dropped()

    monkeypatch.setattr(publisher_run, "main", failing_work)
    monkeypatch.setattr(logging.getLogger(), "handlers", list(logging.getLogger().handlers))
    # The interpreter's own hooks, which print the text of an exception, in place of the test runner's, which collect it.
    monkeypatch.setattr(threading, "excepthook", threading.__excepthook__)
    monkeypatch.setattr(sys, "unraisablehook", sys.__unraisablehook__)
    try:
        publisher_run.job()
    finally:
        logging.captureWarnings(False)
    shown = capfd.readouterr()
    check(MARKER not in shown.out + shown.err, f"no provider text: {shown}")
    check('"thread_error"' in shown.out and '"unraisable_error"' in shown.out, f"each says its closed codes: {shown.out}")
