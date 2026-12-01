"""The publisher job's capture run in source lanes: one child process for each group of sources, then the one run record and state a single run would write.

The queue's active units are split by source, so every unit of a source is in one lane and its request spacing, pauses and cooldowns are those of one run. MMD
and ACS, the two sources with the most download time, each have a lane of their own, and every other source is in ``other``. A source with a unit that the
manual unit handler serves is also in ``other``, because the handler spaces its requests and reads robots.txt within one process. Each lane is a child process
of this module that runs capture mode over its sources (``capture_mode.capture_run``) in its own scratch folder, with its share of the run's byte cap and of the
scratch volume's free space. It stores no run record or run state: it writes both to its result file, and its log lines reach the job log while it runs. When
every lane ended, the job merges the records and states in queue order and stores them (``capture_mode.store_run``).

Every lane ends by one cutoff on the monotonic clock, set when the job starts the capture: no lane starts after it, and one that reaches it is stopped. A lane
ends with the job: an interrupt or SIGTERM of the job stops every lane, and a lane whose job is gone ends itself, which covers a SIGKILL. A lane's log holds its
own JSON lines only, so no text of an exception or of a library, which could hold what a provider sent, reaches a log.

A lane that fails or passes the cutoff fails the job with the lane named. The other lanes still finish. The job first stores the run record with ``status``
``failed`` and ``failed_lanes``: each unit that a failed lane finished keeps its outcome, from the lane's progress file, and each other unit of that lane is
listed as not attempted. A retry of that run captures those units, and a new run skips every unit with a verified completion record. A failed lane's requests,
bytes and writes are unknown, so the record's counts of them cover the other lanes. When the lanes ended and their outcomes were merged but the run's state or
record cannot be stored, the job stores the merged outcomes in a failed record without the state, so a retry skips every unit that finished (``LanesEnded``).
The same holds when the launch of the lanes fails after their specifications were written: each lane with no result is named, and the job's broad record of
unattempted units (``publisher_run``) is left to failures before any lane exists.
"""

from __future__ import annotations

import json
import os
import resource
import shutil
import signal
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, wait
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import timedelta
from functools import partial
from pathlib import Path
from types import FrameType
from typing import Any, TextIO

from scripts import phase_failure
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
# How often a lane looks whether the job that started it is still its parent.
PARENT_CHECK_SECONDS = 0.2
# The fields the manual unit handler adds to a run record.
MANUAL_FIELDS = ("stale_units", "missing_units", "robots", "manual_counts", "manual_http_requests", "manual_bytes_downloaded")
# The unit lists that hold unit keys or source IDs, which a run sorts; each other list is in queue order, the manual handler's units first.
SORTED_LISTS = frozenset({"skipped_complete", "skipped_recent_stale", "paused_sources"})
# The reason a failed run record gives each lane of a run that failed before it started them, and the one it gives a run whose outcomes it keeps.
UNSTARTED = "the job failed before its lanes started"
UNSTORED = "its run state or record could not be stored"
STOPPED = "was stopped when the job's launch of the lanes failed"

# Runs one lane's specification until a cutoff of the monotonic clock and returns its exit status. It raises ``LaneNotStarted`` when asked at or after the
# cutoff and ``TimeoutExpired`` when the lane reaches it.
LaneRunner = Callable[[Path, Mapping[str, str], float], int]


class LaneError(ValueError):
    """A lane did not finish, or the job could not start the lanes. The message names the lanes and holds only fixed text and numbers."""

    failure_codes = ("step_failed",)


class LanesEnded(LaneError):
    """The lanes ended and their outcomes were merged, but a lane did not finish or the run's state or record could not be stored. The run record keeps the
    outcomes where the job could store one, so the job's broad record of unattempted units never replaces it."""


class LaneNotStarted(Exception):
    """The cutoff had passed before the lane's process could start, so none started."""


@dataclass(frozen=True)
class Job:
    """One lane to run: its name and sources, how many active units it has, and its specification, log, progress and result files."""

    name: str
    sources: tuple[str, ...]
    units: int
    spec: Path
    log: Path
    progress: Path
    result: Path


def write_line(stream: TextIO, item: Mapping[str, Any]) -> None:
    stream.write(json.dumps(item, sort_keys=True) + "\n")
    stream.flush()


def log_line(item: Mapping[str, Any]) -> None:
    write_line(sys.stdout, item)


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


def lane_cutoff(environment: Mapping[str, str], wall: float, monotonic: float) -> float:
    """The time of the monotonic clock by which every lane ends: what is left before the job deadline less the margin, or the job's whole deadline when the
    environment names none. WALL and MONOTONIC are the two clocks' readings now."""
    text = environment.get(DEADLINE_VARIABLE, "")
    if not text:
        return monotonic + DEADLINE_SECONDS
    try:
        deadline = float(text)
    except ValueError:
        raise LaneError(f"{DEADLINE_VARIABLE} is not epoch seconds.") from None
    left = deadline - wall - DEADLINE_MARGIN
    if not left > 0:
        raise LaneError(f"The job deadline leaves no time to run a lane: {DEADLINE_MARGIN} s of it are kept to stop the lanes.")
    return monotonic + left


def write_jobs(run: capture_mode.CaptureRun, units: Sequence[dict], lanes: Mapping[str, tuple[str, ...]]) -> list[Job]:
    """Write each lane's specification and remove the log, progress and result an earlier attempt in this workspace left. Each lane gets its share of the byte
    cap and an equal, fixed share of the scratch volume's free space as it is now, so the lanes together never pass the cap or admit more than the volume
    holds."""
    folder = run.scratch / "lanes"
    folder.mkdir(parents=True, exist_ok=True)
    caps = byte_caps(units, lanes, run.byte_cap)
    disk_share = shutil.disk_usage(folder).free // len(lanes)
    jobs = []
    for name, sources in lanes.items():
        job = Job(
            name,
            sources,
            sum(unit["source_id"] in sources for unit in active_units(units)),
            folder / f"{name}.spec.json",
            folder / f"{name}.log",
            folder / f"{name}.progress.json",
            folder / f"{name}.result.json",
        )
        for left in (job.log, job.progress, job.result):
            left.unlink(missing_ok=True)
        document = {
            "lane": name,
            "parent": os.getpid(),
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
            "disk_share": disk_share,
            "stale_retry_seconds": run.stale_retry.total_seconds(),
            "keys": run.task_keys is not None,
            "scratch": str(run.scratch / f"lane_{name}"),
            "log": str(job.log),
            "progress": str(job.progress),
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


def run_lane_process(spec: Path, environment: Mapping[str, str], cutoff: float) -> int:
    """One lane as a child Python process in the code root, which may run until the cutoff, a time of the monotonic clock. Asked at or after it, no process
    starts. At the cutoff the launcher stops the lane's processes and raises ``TimeoutExpired``. What a lane wrote before it opened its log comes back here, and
    only its size is logged, because it may hold anything."""
    seconds = cutoff - time.monotonic()
    if not seconds > 0:
        raise LaneNotStarted
    ended = run_command(sys.executable, ["-m", LANE_MODULE, str(spec)], cwd=Path.cwd(), env={**os.environ, **environment}, timeout=seconds, errors="replace")
    if written := ended.stdout + ended.stderr:
        log_line({"capture_lane": spec.name.removesuffix(".spec.json"), "withheld_startup_output_bytes": len(written.encode())})
    return ended.returncode


def failure_of(ended: Future[int], job: Job, allowed: float) -> str | None:
    """Why a lane that ended did not finish, or None when it left its result. ``allowed`` is the time that was left to the cutoff when the lanes started."""
    try:
        status = ended.result()
    except LaneNotStarted:
        return "was not started: the job deadline cutoff had passed"
    except TimeoutExpired:
        return f"passed its deadline of {allowed:.0f} s"
    if status:
        return f"exited with status {status}"
    return None if job.result.is_file() else "ended without a result"


@contextmanager
def stopping_on_sigterm(pool: LaunchPool) -> Iterator[None]:
    """Give SIGTERM the effect of an interrupt on POOL, which handles SIGINT only: the first one cancels it, so each lane's session is stopped, and later ones
    are held. Leave this after the pool: SIGTERM is then delivered again to the handler this replaced, whose default ends the process. A lane runs outside the
    job's process group, so a signal to that group reaches no lane."""
    received: list[int] = []

    def terminate(number: int, frame: FrameType | None) -> None:
        received.append(number)
        pool.interrupted(number, frame)

    previous = signal.signal(signal.SIGTERM, terminate)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL if previous is None else previous)
        if received:
            signal.raise_signal(signal.SIGTERM)


def run_jobs(jobs: Sequence[Job], runner: LaneRunner, environment: Mapping[str, str], cutoff: float, emit: Callable[[dict], None]) -> dict[str, str]:
    """Run every lane at once until the cutoff, forward their logs while they run and report each as it ends. Returns, in lane order, what is wrong with each
    lane that did not finish. An interrupt or SIGTERM of the job stops every lane."""
    failures: dict[str, str] = {}
    tails = {job.name: LogTail(job.log) for job in jobs}
    began = time.monotonic()
    pool = LaunchPool(max_workers=len(jobs))
    with stopping_on_sigterm(pool), pool:
        # Each runner ends at the cutoff, so every future ends and this loop with it.
        pending = {pool.submit(runner, job.spec, environment, cutoff): job for job in jobs}
        while pending:
            ended, _ = wait(pending, timeout=TAIL_SECONDS, return_when=FIRST_COMPLETED)
            for tail in tails.values():
                tail.forward()
            for future in ended:
                job = pending.pop(future)
                tails[job.name].forward(final=True)
                reason = failure_of(future, job, cutoff - began)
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
                    failures[job.name] = reason
    return {job.name: failures[job.name] for job in jobs if job.name in failures}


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


def marked_failed(record: Mapping[str, Any], failures: Mapping[str, str]) -> dict[str, Any]:
    """The run record of a run that failed: its status and each lane that did not finish, with why."""
    return {**record, "status": "failed", "failed_lanes": [{"lane": name, "reason": reason} for name, reason in failures.items()]}


def store_unstarted(run: capture_mode.CaptureRun) -> None:
    """Store the failed record of a run that failed before it started its lanes: every lane named and every unit of the queue it would capture listed as not
    attempted, so a retry of the run captures each one."""
    units, specs, queue_sha256 = capture_mode.load_inputs(run)
    record, state = capture_mode.unfinished_run(run, units, specs, queue_sha256, {}, run.clock())
    capture_mode.store_run(run, marked_failed(record, dict.fromkeys(split(units), UNSTARTED)), state)


def keep_outcomes(run: capture_mode.CaptureRun, record: Mapping[str, Any]) -> bool:
    """After the write of the run's state or record failed, store the merged outcomes in a failed run record of their own, without the run state, so a retry of
    the run skips every unit that finished. Whether it could."""
    kept = record if record.get("status") == "failed" else marked_failed(record, {"job": UNSTORED})
    try:
        capture_mode.store_run(run, dict(kept), {"attempts": {}, "bytes_downloaded": 0, "paused_sources": []})
    except Exception:
        return False
    return True


def execute(run: capture_mode.CaptureRun, environment: Mapping[str, str], emit: Callable[[dict], None], runner: LaneRunner) -> dict[str, Any]:
    """Capture the whole queue in source lanes, then store and return the one run record of the run. When a lane does not finish, the record is stored with the
    status ``failed`` and the job fails with the lanes named. Once the outcomes of the lanes are merged, a failed write of the run's state or record keeps them
    (``keep_outcomes``)."""
    cutoff = lane_cutoff(environment, time.time(), time.monotonic())
    units, specs, queue_sha256 = capture_mode.preflight(run)
    lanes = split(units)
    if not lanes:
        raise LaneError("The queue holds no active unit.")
    started = run.clock()
    jobs = write_jobs(run, units, lanes)
    try:
        failures = run_jobs(jobs, runner, environment, cutoff, emit)
    except Exception:
        # The pool stopped every lane that ran, so each lane with no result ended unfinished, and its progress file holds what it noted.
        failures = {job.name: STOPPED for job in jobs if not job.result.is_file()} or {"job": STOPPED}
    parts = []
    for job in jobs:
        if job.name in failures:
            progress = json.loads(job.progress.read_text(encoding="utf-8")) if job.progress.is_file() else {}
            lane = replace(run, sources=frozenset(job.sources))
            parts.append(capture_mode.unfinished_run(lane, units, specs, queue_sha256, progress, started))
        else:
            found = json.loads(job.result.read_text(encoding="utf-8"))
            parts.append((found["record"], found["state"]))
    record, state = merge(parts, units, started.isoformat(), run.clock().isoformat())
    if failures:
        record = marked_failed(record, failures)
    named = "; ".join(f"lane {name} {reason}" for name, reason in failures.items())
    try:
        stored = capture_mode.store_run(run, record, state)
    except Exception:
        kept = keep_outcomes(run, record)
        raise LanesEnded(
            f"The capture run's lanes ended{f' ({named})' if failures else ''}, but its run state or record could not be stored. "
            + (
                "Its outcomes are kept in a run record with the status failed, so a retry of the run skips every unit that finished."
                if kept
                else "No run record was stored."
            )
        ) from None
    if failures:
        raise LanesEnded(
            f"The capture run stopped: {named}. Its run record is stored with the status failed and these lanes named, and lists each unit they left without "
            "an outcome as not attempted, so a retry of the run captures those units. A new run skips every unit with a verified completion record."
        )
    return stored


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


def write_document(path: Path, document: Mapping[str, Any]) -> None:
    """Write a JSON file whole: a reader sees the earlier content or the new one."""
    written = path.with_name(path.name + ".part")
    written.write_text(json.dumps(document), encoding="utf-8")
    written.replace(path)


def note_lane_progress(path: Path, done: Mapping[str, list], outside: Mapping[str, list]) -> None:
    write_document(path, {"done": done, "outside": outside})


def run_lane(
    spec_path: Path,
    environment: Mapping[str, str],
    factory: task_role.ClientFactory,
    opener: transport.ReviewedTransport | None,
    log: Callable[[dict], None],
) -> None:
    """Capture the units of one lane's sources and note its progress as it goes, then write its run record, run state and peak memory to its result file."""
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
        disk_share=spec["disk_share"],
        progress=partial(note_lane_progress, Path(spec["progress"])),
        stale_retry=timedelta(seconds=spec["stale_retry_seconds"]),
        log=log,
    )
    record, state = capture_mode.capture_run(run)
    write_document(Path(spec["result"]), {"record": record, "state": state, "peak_memory_bytes": peak_memory_bytes()})


def end_with_parent(parent: int) -> None:
    """End this process as soon as the process PARENT is no longer its parent, so a job that is killed leaves no lane that would go on sending requests. It
    looks before it returns, so a lane whose job is already gone does nothing, and then at every ``PARENT_CHECK_SECONDS``."""

    def end_if_gone() -> None:
        if os.getppid() != parent:
            os._exit(1)

    def watch() -> None:
        while True:
            time.sleep(PARENT_CHECK_SECONDS)
            end_if_gone()

    end_if_gone()
    threading.Thread(target=watch, name="parent_watch", daemon=True).start()


def main() -> None:
    """The lane process. Its log is a stream of its own that only its emitter writes, with its own JSON lines, which the job forwards. Standard output and
    standard error go nowhere: the text an exception, a warning or a library's plain write holds can hold what a provider sent. A lane that fails writes its
    name and the fixed codes of its failure."""
    spec_path = Path(sys.argv[1])
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    with Path(spec["log"]).open("a", encoding="utf-8") as log, Path(os.devnull).open("w", encoding="utf-8") as nowhere:
        emit = partial(write_line, log)
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(nowhere.fileno(), sys.stdout.fileno())
        os.dup2(nowhere.fileno(), sys.stderr.fileno())
        end_with_parent(spec["parent"])
        try:
            run_lane(spec_path, os.environ, stored_mirror.default_client, None, emit)
        except BaseException as error:
            emit({"capture_lane": spec["lane"], "error_codes": phase_failure.record_for("ingest", error)["codes"]})
            raise SystemExit(1) from None


if __name__ == "__main__":
    main()
