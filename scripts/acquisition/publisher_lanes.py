"""The publisher job's capture run in source lanes: one child process for each group of sources, then the one run record and state a single run would write.

The queue's active units are split by source, so every unit of a source is in one lane and its request spacing, pauses and cooldowns are those of one run. MMD
and ACS, the two sources with the most download time, each have a lane of their own, and every other source is in ``other``. A source with a unit that the
manual unit handler serves is also in ``other``, because the handler spaces its requests and reads robots.txt within one process. Each lane is a child process
of this module that runs capture mode over its sources (``capture_mode.capture_run``) in its own scratch folder, with its share of the run's byte cap. It
stores no run record or run state: it writes both to its result file, and its log lines reach the job log while it runs. When every lane ended, the job merges
the records and states in queue order and stores them (``capture_mode.store_run``). A lane that fails or passes the job deadline fails the job with the lane
named and no run record is stored. The remaining lanes still finish, and their completion records stand, so a retry downloads only the units without one.
"""

from __future__ import annotations

import json
import os
import resource
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, wait
from dataclasses import dataclass
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any

from scripts.acquisition import capture_mode, redownload, stored_mirror, task_role, transport
from scripts.process import LaunchPool, TimeoutExpired, run_command

LANE_MODULE = "scripts.acquisition.publisher_lanes"
OWN_LANES = {"MMD": "mmd", "ACS": "acs"}
OTHER_LANE = "other"
LANE_ORDER = ("mmd", "acs", OTHER_LANE)
DEADLINE_VARIABLE = "HAI_DEADLINE_UTC"
# The publisher job deadline of config/orchestration/direct_jobs.json, the bound of a run that names no deadline.
DEADLINE_SECONDS = 86400
# The time the job keeps before its deadline, to stop a lane and name it before the container's deadline program stops the whole job.
DEADLINE_MARGIN = 120
TAIL_SECONDS = 1.0
# The fields the manual unit handler adds to a run record.
MANUAL_FIELDS = ("stale_units", "missing_units", "robots", "manual_counts", "manual_http_requests", "manual_bytes_downloaded")
# The unit lists that hold unit keys or source IDs, which a run sorts; each other list is in queue order, the manual handler's units first.
SORTED_LISTS = frozenset({"skipped_complete", "skipped_recent_stale", "paused_sources"})

# Runs one lane's specification within a number of seconds and returns its exit status; past the bound it raises ``TimeoutExpired``.
LaneRunner = Callable[[Path, Mapping[str, str], float], int]


class LaneError(ValueError):
    """A lane did not finish, or the job could not start the lanes. The message names the lanes and holds only fixed text and numbers."""

    failure_codes = ("step_failed",)


@dataclass(frozen=True)
class Job:
    """One lane to run: its name and sources, how many active units it has, and its specification, log and result files."""

    name: str
    sources: tuple[str, ...]
    units: int
    spec: Path
    log: Path
    result: Path


def log_line(item: Mapping[str, Any]) -> None:
    sys.stdout.write(json.dumps(item, sort_keys=True) + "\n")
    sys.stdout.flush()


def active_units(units: Sequence[dict]) -> list[dict]:
    return [unit for unit in units if unit["disposition"] in redownload.ACTIVE]


def split(units: Sequence[dict]) -> dict[str, tuple[str, ...]]:
    """The sources of each lane that has an active unit, in ``LANE_ORDER``."""
    active = active_units(units)
    manual = {unit["source_id"] for unit in active if capture_mode.served_by_handler(unit)}
    found: dict[str, set[str]] = {}
    for source in {unit["source_id"] for unit in active}:
        found.setdefault(OTHER_LANE if source in manual else OWN_LANES.get(source, OTHER_LANE), set()).add(source)
    return {name: tuple(sorted(found[name])) for name in LANE_ORDER if name in found}


def byte_caps(units: Sequence[dict], lanes: Mapping[str, tuple[str, ...]], cap: int) -> dict[str, int]:
    """Each lane's share of the run's byte cap, so the lanes together never pass it: its recorded bytes and an equal part of the rest, or, when the recorded
    bytes pass the cap, a part of the cap in proportion to them."""
    recorded = {name: sum(unit["bytes"] for unit in active_units(units) if unit["source_id"] in sources) for name, sources in lanes.items()}
    total = sum(recorded.values())
    if total <= cap:
        return {name: size + (cap - total) // len(lanes) for name, size in recorded.items()}
    return {name: cap * size // total for name, size in recorded.items()}


def lane_seconds(environment: Mapping[str, str], now: float) -> float:
    """The time every lane has: what is left before the job deadline less the margin, or the job's whole deadline when the environment names none."""
    text = environment.get(DEADLINE_VARIABLE, "")
    if not text:
        return DEADLINE_SECONDS
    try:
        deadline = float(text)
    except ValueError:
        raise LaneError(f"{DEADLINE_VARIABLE} is not epoch seconds.") from None
    left = deadline - now - DEADLINE_MARGIN
    if not left > 0:
        raise LaneError(f"The job deadline leaves no time to run a lane: {DEADLINE_MARGIN} s of it are kept to stop the lanes.")
    return left


def write_jobs(run: capture_mode.CaptureRun, units: Sequence[dict], lanes: Mapping[str, tuple[str, ...]]) -> list[Job]:
    """Write each lane's specification and remove the log and result an earlier attempt in this workspace left."""
    folder = run.scratch / "lanes"
    folder.mkdir(parents=True, exist_ok=True)
    caps = byte_caps(units, lanes, run.byte_cap)
    jobs = []
    for name, sources in lanes.items():
        job = Job(
            name,
            sources,
            sum(unit["source_id"] in sources for unit in active_units(units)),
            folder / f"{name}.spec.json",
            folder / f"{name}.log",
            folder / f"{name}.result.json",
        )
        job.log.unlink(missing_ok=True)
        job.result.unlink(missing_ok=True)
        document = {
            "sources": list(sources),
            "queue": str(run.queue_path),
            "specs": str(run.specs_path),
            "hosts": str(run.hosts),
            "hosts_approval": str(run.hosts_approval),
            "seed": None if run.seed is None else str(run.seed),
            "root": run.root,
            "run_id": run.run_id,
            "code_sha256": run.code_sha256,
            "bundle_sha256": run.bundle_sha256,
            "recheck": run.recheck,
            "recheck_units": sorted(run.recheck_units),
            "byte_cap": caps[name],
            "stale_retry_seconds": run.stale_retry.total_seconds(),
            "keys": run.task_keys is not None,
            "scratch": str(run.scratch / f"lane_{name}"),
            "log": str(job.log),
            "result": str(job.result),
        }
        job.spec.write_text(json.dumps(document, sort_keys=True), encoding="utf-8")
        jobs.append(job)
    return jobs


class LogTail:
    """Writes the whole lines a lane added to its log file into the job log."""

    def __init__(self, path: Path) -> None:
        self.path, self.offset, self.partial = path, 0, b""

    def forward(self, *, final: bool = False) -> None:
        if self.path.is_file():
            with self.path.open("rb") as handle:
                handle.seek(self.offset)
                added = handle.read()
            self.offset += len(added)
            self.partial += added
        whole, newline, self.partial = self.partial.rpartition(b"\n")
        if newline:
            sys.stdout.write(whole.decode("utf-8", errors="replace") + "\n")
        if final and self.partial:
            sys.stdout.write(self.partial.decode("utf-8", errors="replace") + "\n")
            self.partial = b""
        sys.stdout.flush()


def run_lane_process(spec: Path, environment: Mapping[str, str], seconds: float) -> int:
    """One lane as a child Python process in the code root. The lane writes to its log file once it starts, so only what it wrote before that, an import error
    for one, comes back here. At the bound the launcher stops the lane's processes and raises ``TimeoutExpired``."""
    ended = run_command(sys.executable, ["-m", LANE_MODULE, str(spec)], cwd=Path.cwd(), env={**os.environ, **environment}, timeout=seconds, errors="replace")
    sys.stdout.write(ended.stdout + ended.stderr)
    sys.stdout.flush()
    return ended.returncode


def failure_of(ended: Future[int], job: Job, seconds: float) -> str | None:
    """Why a lane that ended did not finish, or None when it left its result."""
    try:
        status = ended.result()
    except TimeoutExpired:
        return f"passed its deadline of {seconds:.0f} s"
    if status:
        return f"exited with status {status}"
    return None if job.result.is_file() else "ended without a result"


def run_jobs(jobs: Sequence[Job], runner: LaneRunner, environment: Mapping[str, str], seconds: float, emit: Callable[[dict], None]) -> list[str]:
    """Run every lane at once, forward their logs while they run and report each as it ends. Returns what is wrong with the lanes that did not finish."""
    failures: list[str] = []
    tails = {job.name: LogTail(job.log) for job in jobs}
    began = time.monotonic()
    with LaunchPool(max_workers=len(jobs)) as pool:
        # Each runner is bounded by ``seconds``, so every future ends and this loop with it.
        pending = {pool.submit(runner, job.spec, environment, seconds): job for job in jobs}
        while pending:
            ended, _ = wait(pending, timeout=TAIL_SECONDS, return_when=FIRST_COMPLETED)
            for tail in tails.values():
                tail.forward()
            for future in ended:
                job = pending.pop(future)
                tails[job.name].forward(final=True)
                reason = failure_of(future, job, seconds)
                memory = None if reason else json.loads(job.result.read_text(encoding="utf-8"))["peak_memory_bytes"]
                emit(
                    {
                        "lane": job.name,
                        "sources": list(job.sources),
                        "units": job.units,
                        "status": "failed" if reason else "finished",
                        "seconds": round(time.monotonic() - began, 1),
                        "peak_memory_bytes": memory,
                    }
                    | ({"reason": reason} if reason else {})
                )
                if reason:
                    failures.append(f"lane {job.name} {reason}")
    return failures


def merge(parts: Sequence[tuple[dict, dict]], units: Sequence[dict], started_at_utc: str, finished_at_utc: str) -> tuple[dict, dict]:
    """The run record and run state of the whole run from each lane's: counters and bytes added, writes and unit lists joined in the order one run gives."""
    place = {unit["snapshot_id"]: (not capture_mode.served_by_handler(unit), number) for number, unit in enumerate(units)}
    records = [record for record, _ in parts]
    states = [state for _, state in parts]

    def joined(name: str) -> list:
        items = [item for record in records for item in record["units"][name]]
        if name in SORTED_LISTS:
            return sorted(items)
        return sorted(items, key=lambda item: place[item["snapshot_id"] if isinstance(item, dict) else item])

    merged = {name: value for name, value in records[0].items() if name not in (*MANUAL_FIELDS, "source_cooldowns")} | {
        "started_at_utc": started_at_utc,
        "finished_at_utc": finished_at_utc,
        "counters": {name: sum(record["counters"][name] for record in records) for name in capture_mode.COUNTERS},
        "writes": sorted(key for record in records for key in record["writes"]),
        "units": {name: joined(name) for name in records[0]["units"]},
    }
    cooling = {source: until for record in records for source, until in record.get("source_cooldowns", {}).items()}
    if cooling:
        merged["source_cooldowns"] = dict(sorted(cooling.items()))
    # Only the lane with the manual handler's sources has these fields (``split``).
    for record in records:
        merged |= {name: record[name] for name in MANUAL_FIELDS if name in record}
    state = {
        "attempts": {key: count for found in states for key, count in found["attempts"].items()},
        "bytes_downloaded": sum(found["bytes_downloaded"] for found in states),
        "paused_sources": merged["units"]["paused_sources"],
    }
    return merged, state


def execute(run: capture_mode.CaptureRun, environment: Mapping[str, str], emit: Callable[[dict], None], runner: LaneRunner) -> dict[str, Any]:
    """Capture the whole queue in source lanes, then store and return the one run record of the run."""
    units, _, _ = capture_mode.preflight(run)
    lanes = split(units)
    if not lanes:
        raise LaneError("The queue holds no active unit.")
    seconds = lane_seconds(environment, time.time())
    started = run.clock()
    jobs = write_jobs(run, units, lanes)
    failures = run_jobs(jobs, runner, environment, seconds, emit)
    if failures:
        raise LaneError(
            f"The capture run stopped: {'; '.join(failures)}. No run record was stored; a retry downloads only the units that have no verified "
            "completion record."
        )
    results = [json.loads(job.result.read_text(encoding="utf-8")) for job in jobs]
    record, state = merge([(found["record"], found["state"]) for found in results], units, started.isoformat(), run.clock().isoformat())
    return capture_mode.store_run(run, record, state)


def peak_memory_bytes() -> int:
    """The largest resident set of this process: VmHWM where the kernel shows it, because Linux carries a parent's peak into getrusage across exec."""
    try:
        status = Path("/proc/self/status").read_text(encoding="utf-8", errors="replace")
    except OSError:
        status = ""
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1]) * 1024
    used = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(used) if sys.platform == "darwin" else int(used) * 1024


def run_lane(
    spec_path: Path,
    environment: Mapping[str, str],
    factory: task_role.ClientFactory,
    opener: transport.ReviewedTransport | None,
    log: Callable[[dict], None],
) -> None:
    """Capture the units of one lane's sources and write the lane's run record, run state and peak memory to its result file."""
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    run = capture_mode.CaptureRun(
        queue_path=Path(spec["queue"]),
        specs_path=Path(spec["specs"]),
        root=spec["root"],
        run_id=spec["run_id"],
        storage=task_role.storage_from_environment(environment, factory),
        scratch=Path(spec["scratch"]),
        code_sha256=spec["code_sha256"],
        bundle_sha256=spec["bundle_sha256"],
        hosts=Path(spec["hosts"]),
        hosts_approval=Path(spec["hosts_approval"]),
        opener=opener,
        seed=None if spec["seed"] is None else Path(spec["seed"]),
        task_keys=partial(task_role.TaskKeys, environment=environment) if spec["keys"] else None,
        recheck=spec["recheck"],
        recheck_units=frozenset(spec["recheck_units"]),
        sources=frozenset(spec["sources"]),
        byte_cap=spec["byte_cap"],
        stale_retry=timedelta(seconds=spec["stale_retry_seconds"]),
        log=log,
    )
    record, state = capture_mode.capture_run(run)
    result = Path(spec["result"])
    written = result.with_name(result.name + ".part")
    written.write_text(json.dumps({"record": record, "state": state, "peak_memory_bytes": peak_memory_bytes()}), encoding="utf-8")
    written.replace(result)


def main() -> None:
    """The lane process: from its first line on, everything it writes goes to its log file, which the job forwards."""
    spec_path = Path(sys.argv[1])
    with Path(json.loads(spec_path.read_text(encoding="utf-8"))["log"]).open("a", encoding="utf-8") as handle:
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(handle.fileno(), sys.stdout.fileno())
        os.dup2(handle.fileno(), sys.stderr.fileno())
    run_lane(spec_path, os.environ, stored_mirror.default_client, None, log_line)


if __name__ == "__main__":
    main()
