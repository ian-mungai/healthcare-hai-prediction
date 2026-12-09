"""The publisher job's capture run in processes: sub-lanes of MMD and ACS, one process per other source, then the run's one record and state.

``lane_plan`` splits the queue's active units into processes. The sources named in the settings (MMD, ACS) run in several sub-lane processes, which start
with the job. Every other source runs in a process of its own, which a pool of ``workers`` processes at a time hands out, the sources of ``first`` before the
rest. The sources that the manual unit handler serves are one job. Each process is a child process of this module that runs capture mode over its units
(``capture_mode.capture_run``) in its own scratch folder. It stores no run record or run state: it writes both to its result file, and its log lines reach the
job log while it runs. When every process ended, the job merges the records and states in queue order and stores them (``capture_mode.store_run``). The
sub-lanes of one source merge into one source entry, and the paused sources and cooldowns of all processes are joined.

The parent holds the one byte ledger (``lane_plan.ByteLedger``): a process gets its share of the run's byte cap when it starts and returns the unused part
when it ends. The free scratch space is divided into one fixed share for each process that can run at once, and a plan with a unit that cannot be staged in
its process's share fails before any request, naming the unit. The sub-lanes of a split source share their pauses and cooldowns through hold files under the
job's scratch folder, and the settings can cap the requests open at once to a host through slot files there (``lane_shared``).

Every process ends by one cutoff on the monotonic clock, set when the job starts the capture: no process starts after it, and one that reaches it is stopped.
A process ends with the job: an interrupt or SIGTERM of the job stops every process, and a process whose job is gone ends itself, which covers a SIGKILL. A
process's log holds its own JSON lines only, so no text of an exception or of a library, which could hold what a provider sent, reaches a log.

A process that fails or passes the cutoff fails the job with the process named (its source, and its sub-lane number for a split source). The other processes
still finish, and the pool goes on with its jobs. The job first stores the run record with ``status`` ``failed`` and ``failed_lanes``: each unit that a failed
process finished keeps its outcome, from the process's progress file, and each other unit of it is listed as not attempted. A retry of that run captures those
units, and a new run skips every unit with a verified completion record. A failed process's requests, bytes and writes are unknown, so the record's counts of
them cover the other processes. When the processes ended and their outcomes were merged but the run's state or record cannot be stored, the job stores the
merged outcomes in a failed record without the state, so a retry skips every unit that finished (``LanesEnded``). The same holds when the launch of the
processes fails after their specifications were written: each process with no result is named, and the job's broad record of unattempted units
(``publisher_run``) is left to failures before any process exists.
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
from scripts.acquisition import capture_mode, lane_plan, lane_shared, manual_stale, stored_mirror, task_role, transport
from scripts.process import LaunchPool, TimeoutExpired, run_command

LANE_MODULE = "scripts.acquisition.publisher_lanes"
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
    """One process to run: its name and sources, how many active units it has, and its specification, log, progress and result files. ``part`` is the
    sub-lane of a split source, ``pooled`` is whether the pool hands the job out, and ``recorded`` is the bytes the queue records for its units."""

    name: str
    sources: tuple[str, ...]
    units: int
    spec: Path
    log: Path
    progress: Path
    result: Path
    part: tuple[int, int] | None = None
    pooled: bool = False
    recorded: int = 0


def write_line(stream: TextIO, item: Mapping[str, Any]) -> None:
    stream.write(json.dumps(item, sort_keys=True) + "\n")
    stream.flush()


def log_line(item: Mapping[str, Any]) -> None:
    write_line(sys.stdout, item)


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


def write_jobs(run: capture_mode.CaptureRun, processes: Sequence[lane_plan.Process], settings: lane_plan.Settings, disk_share: int, seconds: int) -> list[Job]:
    """Write each process's specification and remove the log, progress and result an earlier attempt in this workspace left, and the holds and slots of that
    attempt. Each process gets an equal, fixed share of the scratch volume's free space as it is now. The byte cap is written when the process starts."""
    folder = run.scratch / "lanes"
    folder.mkdir(parents=True, exist_ok=True)
    holds, slots = run.scratch / "holds", run.scratch / "slots"
    shutil.rmtree(holds, ignore_errors=True)
    holds.mkdir(parents=True, exist_ok=True)
    slots.mkdir(parents=True, exist_ok=True)
    jobs = []
    for process in processes:
        name = process.name
        job = Job(
            name,
            process.sources,
            process.units,
            folder / f"{name}.spec.json",
            folder / f"{name}.log",
            folder / f"{name}.progress.json",
            folder / f"{name}.result.json",
            process.part,
            process.pooled,
            process.recorded,
        )
        for left in (job.log, job.progress, job.result):
            left.unlink(missing_ok=True)
        document = {
            "lane": name,
            "parent": os.getpid(),
            "sources": list(process.sources),
            "part": None if process.part is None else list(process.part),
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
            "byte_cap": 0,
            "disk_share": disk_share,
            "stale_retry_seconds": run.stale_retry.total_seconds(),
            "keys": run.task_keys is not None,
            "manual_stale": run.manual_stale is not None,
            "scratch": str(run.scratch / f"lane_{name}"),
            "holds": str(holds) if process.part is not None else None,
            "slots": {"folder": str(slots), "caps": dict(settings.host_slots)} if settings.host_slots else None,
            "slot_seconds": seconds,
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


def start_job(job: Job, ledger: lane_plan.ByteLedger) -> int:
    """Give the process its share of the byte cap, which the ledger fixes now, in its specification (a read and write, so a change another step made to the
    specification stays). Returns the share."""
    share = ledger.start(job.name)
    document = json.loads(job.spec.read_text(encoding="utf-8"))
    job.spec.write_text(json.dumps(document | {"byte_cap": share}, sort_keys=True), encoding="utf-8")
    return share


def bytes_used(job: Job) -> int | None:
    """What a process that finished read, for the ledger; None when the job does not know."""
    try:
        found = json.loads(job.result.read_text(encoding="utf-8"))
        return int(found["state"]["bytes_downloaded"]) + int(found["record"].get("manual_bytes_downloaded", 0))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def run_jobs(
    jobs: Sequence[Job],
    runner: LaneRunner,
    environment: Mapping[str, str],
    cutoff: float,
    emit: Callable[[dict], None],
    ledger: lane_plan.ByteLedger,
    workers: int,
) -> dict[str, str]:
    """Run every sub-lane at once and the pooled jobs ``workers`` at a time until the cutoff, forward their logs while they run and report each as it ends.
    Returns, in plan order, what is wrong with each process that did not finish. A process that ends hands its job's place to the next pooled job. An
    interrupt or SIGTERM of the job stops every process."""
    failures: dict[str, str] = {}
    tails: dict[str, LogTail] = {}
    shares: dict[str, int] = {}
    began = time.monotonic()
    waiting = [job for job in jobs if job.pooled]
    first = [job for job in jobs if not job.pooled] + waiting[:workers]
    del waiting[:workers]
    pool = LaunchPool(max_workers=len(first))
    pending: dict[Future[int], Job] = {}

    def start(job: Job) -> None:
        shares[job.name] = start_job(job, ledger)
        tails[job.name] = LogTail(job.log)
        pending[pool.submit(runner, job.spec, environment, cutoff)] = job

    with stopping_on_sigterm(pool), pool:
        for job in first:
            start(job)
        # Each runner ends at the cutoff, so every future ends and this loop with it.
        while pending:
            ended, _ = wait(pending, timeout=TAIL_SECONDS, return_when=FIRST_COMPLETED)
            for tail in tails.values():
                tail.forward()
            for future in ended:
                job = pending.pop(future)
                tails.pop(job.name).forward(final=True)
                reason = failure_of(future, job, cutoff - began)
                memory = None if reason else json.loads(job.result.read_text(encoding="utf-8"))["peak_memory_bytes"]
                ledger.end(job.name, None if reason else bytes_used(job))
                emit(
                    {
                        "lane": job.name,
                        "sources": list(job.sources),
                        "units": job.units,
                        "status": "failed" if reason else "finished",
                        "seconds": round(time.monotonic() - began, 1),
                        "peak_memory_bytes": memory,
                        "byte_share": shares[job.name],
                    }
                    | ({"reason": reason} if reason else {})
                )
                if reason:
                    failures[job.name] = reason
                if job.pooled and waiting:
                    start(waiting.pop(0))
    return {job.name: failures[job.name] for job in jobs if job.name in failures}


def later_cooldown(first: str | None, second: str) -> str:
    """The later of two resume times of one source, which sub-lanes of a split source can each report. A value that is no aware time (``unreadable``, or a
    time with no zone) gives way to an aware one, so the merged record never advertises an earlier resume time than a stored one."""
    if first is None:
        return second
    times = [(found, text) for text in (first, second) if (found := lane_shared.aware_time(text)) is not None]
    return max(times)[1] if times else first


def merge(parts: Sequence[tuple[dict, dict]], units: Sequence[dict], started_at_utc: str, finished_at_utc: str) -> tuple[dict, dict]:
    """The run record and run state of the whole run from each lane's: counters and bytes added, writes and unit lists joined in the order one run gives."""
    place = {unit["snapshot_id"]: (not capture_mode.served_by_handler(unit), number) for number, unit in enumerate(units)}
    records = [record for record, _ in parts]
    states = [state for _, state in parts]

    def joined(name: str) -> list:
        items = [item for record in records for item in record["units"].get(name, [])]
        if name in SORTED_LISTS:
            return sorted(set(items)) if name == "paused_sources" else sorted(items)
        return sorted(items, key=lambda item: place[item["snapshot_id"] if isinstance(item, dict) else item])

    merged = {name: value for name, value in records[0].items() if name not in (*MANUAL_FIELDS, "source_cooldowns")} | {
        "started_at_utc": started_at_utc,
        "finished_at_utc": finished_at_utc,
        "counters": {name: sum(record["counters"][name] for record in records) for name in capture_mode.COUNTERS},
        "writes": sorted(key for record in records for key in record["writes"]),
        "units": {name: joined(name) for name in dict.fromkeys(name for record in records for name in record["units"])},
    }
    cooling: dict[str, str] = {}
    for record in records:
        for source, until in record.get("source_cooldowns", {}).items():
            cooling[source] = later_cooldown(cooling.get(source), until)
    if cooling:
        merged["source_cooldowns"] = dict(sorted(cooling.items()))
    # Only the process of the manual unit handler's sources has these fields.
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
    try:
        names = [process.name for process in lane_plan.plan(units, lane_plan.load_settings(), specs)]
    except lane_plan.PlanError:
        names = ["job"]
    capture_mode.store_run(run, marked_failed(record, dict.fromkeys(names, UNSTARTED)), state)


def keep_outcomes(run: capture_mode.CaptureRun, record: Mapping[str, Any]) -> bool:
    """After the write of the run's state or record failed, store the merged outcomes in a failed run record of their own, without the run state, so a retry of
    the run skips every unit that finished. Whether it could."""
    kept = record if record.get("status") == "failed" else marked_failed(record, {"job": UNSTORED})
    try:
        capture_mode.store_run(run, dict(kept), {"attempts": {}, "bytes_downloaded": 0, "paused_sources": []})
    except Exception:
        return False
    return True


def execute(
    run: capture_mode.CaptureRun,
    environment: Mapping[str, str],
    emit: Callable[[dict], None],
    runner: LaneRunner,
    settings_path: Path | None = None,
) -> dict[str, Any]:
    """Capture the whole queue in processes, then store and return the one run record of the run. When a lane does not finish, the record is stored with the
    status ``failed`` and the job fails with the lanes named. Once the outcomes of the lanes are merged, a failed write of the run's state or record keeps them
    (``keep_outcomes``)."""
    now = time.monotonic()
    cutoff = lane_cutoff(environment, time.time(), now)
    units, specs, queue_sha256 = capture_mode.preflight(run)
    try:
        settings = lane_plan.load_settings(settings_path or lane_plan.SETTINGS_PATH)
        processes = lane_plan.plan(units, settings, specs, capture_mode.recorded_units(run, units, specs))
        if not processes:
            raise LaneError("The queue holds no active unit.")
        run.scratch.mkdir(parents=True, exist_ok=True)
        free = shutil.disk_usage(run.scratch).free
        if problems := lane_plan.disk_problems(processes, free, settings):
            raise LaneError("The free disk space cannot stage a unit in its process's share: " + "; ".join(problems))
        ledger = lane_plan.ByteLedger(run.byte_cap, {process.name: process.recorded for process in processes})
    except lane_plan.PlanError as error:
        raise LaneError(str(error)) from None
    started = run.clock()
    jobs = write_jobs(run, processes, settings, free // lane_plan.at_once(processes, settings), max(1, int(cutoff - now)))
    try:
        failures = run_jobs(jobs, runner, environment, cutoff, emit, ledger, settings.workers)
    except Exception:
        # The pool stopped every lane that ran, so each lane with no result ended unfinished, and its progress file holds what it noted.
        failures = {job.name: STOPPED for job in jobs if not job.result.is_file()} or {"job": STOPPED}
    parts = []
    for job in jobs:
        if job.name in failures:
            progress = json.loads(job.progress.read_text(encoding="utf-8")) if job.progress.is_file() else {}
            lane = replace(run, sources=frozenset(job.sources), part=job.part)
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
        manual_stale=manual_stale.for_run if spec["manual_stale"] else None,
        sources=frozenset(spec["sources"]),
        part=None if spec["part"] is None else (spec["part"][0], spec["part"][1]),
        byte_cap=spec["byte_cap"],
        disk_share=spec["disk_share"],
        progress=partial(note_lane_progress, Path(spec["progress"])),
        stale_retry=timedelta(seconds=spec["stale_retry_seconds"]),
        log=log,
        holds=None if spec["holds"] is None else lane_shared.Holds(Path(spec["holds"]), spec["lane"]),
        slots=None if spec["slots"] is None else lane_shared.HostSlots(Path(spec["slots"]["folder"]), spec["slots"]["caps"], spec["slot_seconds"]),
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
