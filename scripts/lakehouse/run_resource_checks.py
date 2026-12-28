"""Check launch resource calculations through the real CLI and the launcher with synthetic host and Docker readings.

Run ``.venv/bin/python -m scripts.lakehouse.run_resource_checks``. Reports stay in data/e2e/resource_limits/.
Each case starts a launcher on a test registry with a fake Docker daemon (scripts/lakehouse/fake_docker.py) and synthetic ``sysctl``,
``vm_stat`` and ``ps`` commands on ``PATH``; no Docker daemon, catalog or AWS service is contacted. These process-level contracts and
configuration checks do not prove live container enforcement. Failure modes 526 to 543 are in plans/resource_limits_20261008/failure_modes.md.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from scripts.lakehouse.run_launcher_e2e import GIB, CaseFailure, Env, creates, host_tools
from scripts.process import TimeoutExpired, run_command

ROOT = Path(__file__).resolve().parents[2]
# The launcher's own default probe limit (10 s). The launcher E2E default of 2 s failed these scenarios when parallel load delayed the probe event.
PROBE_LIMIT = 10.0
# How long a scenario waits for a launcher that a loaded machine keeps from connecting to the fake daemon, and what the planner prints meanwhile.
START_PATIENCE = 90.0
DEGRADED = "memory budget: degraded:"
SERVICES = ("spark", "analytics", "analytics-dbt", "analytics-ui")


def delay_probe_events(env: Env, seconds: float) -> None:
    """Make the fake daemon deliver the probe container's events late, as a loaded machine does."""
    publish = env.daemon.publish

    def delayed(action: str, container: dict[str, Any], **extra: str) -> None:
        if "hai.probe" in container["Config"]["Labels"]:
            timer = threading.Timer(seconds, publish, args=(action, container), kwargs=extra)
            timer.daemon = True
            timer.start()
        else:
            publish(action, container, **extra)

    cast(Any, env.daemon).publish = delayed


def hold_probe_create(env: Env, seconds: float) -> None:
    """Make the fake daemon hold the create of the first probe container for SECONDS, as a loaded machine does. Its event is late by the same time."""
    gate = env.daemon.add_gate("create")

    def release_late() -> None:
        gate.wait_reached()
        time.sleep(seconds)
        gate.release()

    threading.Thread(target=release_late, name="late_probe_create", daemon=True).start()


def degraded(error: str) -> bool:
    """Whether the planner's own line says that the launcher is degraded. The client writes a line of its own before it when an exchange was slow."""
    return any(line.startswith(DEGRADED) for line in error.splitlines())


def ask(
    command: list[str],
    command_env: dict[str, str],
    patient: bool,
    patience: float = START_PATIENCE,
    start: Callable[[list[str], dict[str, str], float], Any] | None = None,
    timer: Any = time,
) -> list[Any]:
    """Every run of the planner that ended within PATIENCE seconds of the first start, and at least one: with none there is no answer to judge. A launcher whose
    start passed one of its limits says that it is degraded and connects again by itself, so PATIENT asks again while that is the answer. The last run is the
    answer, whatever it says. START stands in for the real run of the planner."""
    until = timer.monotonic() + patience
    runs: list[Any] = []
    while (left := until - timer.monotonic()) > 0:
        try:
            run = start(command, command_env, left) if start else run_command(sys.executable, command, cwd=ROOT, env=command_env, timeout=left)
        except TimeoutExpired:
            break
        if timer.monotonic() > until:
            break
        runs.append(run)
        if not patient or run.returncode == 0 or not degraded(run.stderr):
            break
        timer.sleep(0.2)
    if not runs:
        raise CaseFailure(f"the planner gave no answer within {patience:g} seconds")
    return runs


def scenario(
    report: Path,
    name: str,
    *,
    mac_gib: int = 64,
    vm_gib: int = 2,
    host_cpus: str = "20",
    docker_cpus: int = 16,
    total: int = 32 * GIB,
    usage: int | None = 3 * GIB,
    probe_delay: float = 0.0,
    create_delay: float = 0.0,
    never_acknowledge: bool = False,
    timings: dict[str, float] | None = None,
) -> tuple[dict[str, Any], Env, dict[str, str]]:
    """Run the launch planner twice against synthetic readings; returns the results, the environment (still open) and the command environment."""
    env = Env(name, report, timings={"probe_timeout": PROBE_LIMIT, **(timings or {})})
    env.daemon.mem_total = total
    env.daemon.suppress_probe_events = never_acknowledge
    if probe_delay:
        delay_probe_events(env, probe_delay)
    if create_delay:
        hold_probe_create(env, create_delay)
    env.daemon.cpus = docker_cpus
    if usage is not None:
        env.daemon.create_rogue("other_project", {}, running=True)
        env.daemon.usage["other_project"] = usage
    binary = env.work / "bin"
    host_tools(binary, mac_gib=mac_gib, vm_gib=vm_gib, host_cpus=host_cpus)
    command_env = {**os.environ, "PATH": str(binary) + os.pathsep + os.environ["PATH"]}
    command = ["-m", "scripts.lakehouse.memory_budget_cli", "--launch-json", "--test-registry", str(env.registry)]
    asked = [ask(command, command_env, patient=not never_acknowledge) for _ in range(2)]
    (env.work / "process.log").write_text("\n".join(f"exit={run.returncode}\n{run.stdout}{run.stderr}" for runs in asked for run in runs))
    first, second = asked[0][-1], asked[1][-1]
    payload = json.loads(first.stdout) if first.returncode == 0 else None
    result = {"exit": first.returncode, "error": first.stderr, "payload": payload, "repeat_equal": first.stdout == second.stdout}
    result["degraded_first"] = len(asked[0]) > 1
    return result, env, command_env


def probe_refusal_holds(observed: dict[str, Any], env: Env, wait_seconds: float = 15) -> bool:
    """A probe that is never acknowledged refuses the plan, and the evidence is what the launcher recorded, not the wording of its message.

    The launcher records each probe as an attempt with a ``probe`` field, and an acknowledged probe carries the ``probe_done`` cancel intent and is followed
    by a scan (the ``GET /volumes`` call). So the refusal holds when the CLI failed with no plan, a probe attempt exists and none was acknowledged, and no
    scan ran. The text of the error changes while the launcher closes its own stream (``not acknowledged`` or ``the event stream dropped``), so only its
    stable prefix is read. On a busy machine the client writes a line about a slow exchange before it.
    """

    def probes() -> list[dict[str, Any]]:
        return [attempt for attempt in env.state()["attempts"].values() if attempt.get("probe")]

    try:
        env.wait(probes, wait_seconds, "the probe attempt is recorded")
    except CaseFailure:
        return False
    refused = observed["exit"] != 0 and observed["payload"] is None and degraded(observed["error"])
    acknowledged = any((attempt.get("cancel_intent") or {}).get("reason") == "probe_done" for attempt in probes())
    return refused and not acknowledged and not env.daemon.calls_matching("GET", "/volumes")


def probe_refusal_contracts(out: Path) -> dict[str, bool]:
    """The refusal of an unacknowledged probe holds, and the same check refuses to pass a launcher that serves a plan after an acknowledged probe."""
    observed, env, _ = scenario(out, "probe_never_acknowledged", never_acknowledge=True, timings={"probe_timeout": 1.5, "slow_exchange": 0.001})
    refused = probe_refusal_holds(observed, env)
    env.close()
    # The planted defect: a launcher that serves the plan, as one that ignored the missed probe would.
    served, served_env, _ = scenario(out, "probe_acknowledged_plan_is_served")
    caught = served["exit"] == 0 and not probe_refusal_holds(served, served_env, wait_seconds=1)
    served_env.close()
    return {"probe_never_acknowledged": refused, "probe_refusal_check_catches_a_served_plan": caught}


class PlannedRuns:
    """A clock and a process starter for ``ask``: each planned run takes its seconds, ends with its code and is handed over some seconds after it ended. A run
    that would pass the limit it was given is stopped there, as ``run_command`` stops it."""

    def __init__(self, *plan: tuple[float, int, str, float]) -> None:
        self.plan = list(plan)
        self.now = 0.0
        self.limits: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds

    def start(self, command: list[str], command_env: dict[str, str], timeout: float) -> SimpleNamespace:
        self.limits.append(round(timeout, 6))
        seconds, code, error, handover = self.plan.pop(0)
        self.now += min(seconds, timeout)
        if seconds > timeout:
            raise TimeoutExpired(command, timeout)
        self.now += handover
        return SimpleNamespace(returncode=code, stderr=error)


def repeated_question_contracts() -> dict[str, bool]:
    """What ``ask`` does with a planner that answers, hangs or answers late: the exit codes it returns (None when it says that there was no answer), the limit
    that it gives each run and the time at which it ends."""
    says_degraded = f"{DEGRADED} no connection"
    slow, good, hung = (1.0, 1, says_degraded, 0.0), (2.0, 0, "", 0.0), (300.0, 0, "", 0.0)

    def asked(*plan: tuple[float, int, str, float], patience: float, patient: bool = True) -> tuple[list[int] | None, list[float], float]:
        runs = PlannedRuns(*plan)
        try:
            codes: list[int] | None = [run.returncode for run in ask([], {}, patient, patience, runs.start, runs)]
        except CaseFailure:
            codes = None
        return codes, runs.limits, round(runs.now, 6)

    return {
        "a_degraded_planner_is_asked_again": asked(slow, good, patience=90.0) == ([1, 0], [90.0, 88.8], 3.2),
        "a_planner_that_stays_degraded_ends_at_the_patience": asked(slow, slow, slow, patience=3.0) == ([1, 1], [3.0, 1.8, 0.6], 3.0),
        "a_good_answer_at_the_patience_counts": asked((5.0, 0, says_degraded, 0.0), patience=5.0) == ([0], [5.0], 5.0),
        "a_hung_later_run_ends_at_the_patience": asked(slow, hung, patience=5.0) == ([1], [5.0, 3.8], 5.0),
        "a_hung_first_run_is_no_answer": asked(hung, patience=5.0) == (None, [5.0], 5.0),
        "a_late_first_answer_is_no_answer": asked((1.0, 0, "", 5.0), patience=5.0) == (None, [5.0], 6.0),
        "a_late_later_answer_does_not_count": asked(slow, (1.0, 0, "", 5.0), patience=5.0) == ([1], [5.0, 3.8], 7.2),
        "no_run_starts_after_the_patience": asked((4.9, 1, says_degraded, 0.0), patience=5.0) == ([1], [5.0], 5.1),
        "another_error_is_not_asked_again": asked((1.0, 1, "no plan", 0.0), patience=5.0) == ([1], [5.0], 1.0),
        "an_impatient_question_is_asked_once": asked(slow, patience=5.0, patient=False) == ([1], [5.0], 1.0),
    }


def main() -> int:
    """Retain repeatable results and return nonzero for any broken launch contract."""
    out = ROOT / "data/e2e/resource_limits" / datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    out.mkdir(parents=True)
    cases: dict[str, tuple[dict[str, Any], dict[str, str]]] = {
        # Each allocation is 75% of the free figure: Docker free 32 - 3 - 8 = 21 GiB gives 15.75 GiB.
        "docker_cap": ({}, {"JOB_MEMORY_LIMIT": str(21 * GIB * 75 // 100), "DUCKDB_MEMORY_LIMIT": "13GB", "SPARK_JOB_MEMORY": "14g", "JOB_THREADS": "16"}),
        "mac_cap": (
            {"mac_gib": 10, "docker_cpus": 8},
            {"JOB_MEMORY_LIMIT": str(6 * GIB), "DUCKDB_MEMORY_LIMIT": "5GB", "SPARK_JOB_MEMORY": "5g", "JOB_THREADS": "8"},
        ),
        "vm_at_cap": (
            {"mac_gib": 3, "vm_gib": 32, "host_cpus": "6"},
            {"JOB_MEMORY_LIMIT": str(21 * GIB * 75 // 100), "DUCKDB_MEMORY_LIMIT": "13GB", "SPARK_JOB_MEMORY": "14g", "JOB_THREADS": "6"},
        ),
        # Mac free 8 - 2 = 6 GiB gives 4.5 GiB, above the 4 GiB container floor.
        "container_floor": (
            {"mac_gib": 8},
            {"JOB_MEMORY_LIMIT": str(9 * GIB // 2), "DUCKDB_MEMORY_LIMIT": "3GB", "SPARK_JOB_MEMORY": "4g", "JOB_THREADS": "16"},
        ),
        # [543] Memory the VM already holds and no container uses is reusable: 6 + (14 - 1 - 2) - 2 = 15 GiB free, 11.25 GiB allocated.
        "vm_holds_memory": (
            {"mac_gib": 6, "vm_gib": 14, "usage": 1 * GIB},
            {"JOB_MEMORY_LIMIT": str(45 * GIB // 4), "DUCKDB_MEMORY_LIMIT": "9GB", "SPARK_JOB_MEMORY": "10g", "JOB_THREADS": "16"},
        ),
    }
    results: dict[str, bool] = {}
    for name, (inputs, expected) in cases.items():
        observed, env, _ = scenario(out, name, **inputs)
        env.close()
        results[name] = observed["exit"] == 0 and observed["payload"].get("environment") == expected
        results[name + "_repeat"] = observed["exit"] == 0 and observed["repeat_equal"]
    failures: dict[str, tuple[dict[str, Any], str]] = {
        "below_floor": ({"mac_gib": 5}, "free for DuckDB or Spark"),
        # Free 6 - 2 = 4 GiB meets the floor but its 75% (3 GiB) does not.
        "cap_below_floor": ({"mac_gib": 6}, "after the 75% allocation cap"),
        "bad_total": ({"total": 0}, "Docker memory"),
        # The probe's acknowledgment arrives 3 s late, as under the gate's parallel load: the Docker memory error must still be the one reported.
        "bad_total_slow_probe": ({"total": 0, "probe_delay": 3.0}, "Docker memory"),
        # The probe's create is held past the 3 s limit of the test launcher, which degrades it: the Docker memory error must still be the one reported.
        "bad_total_slow_start": ({"total": 0, "create_delay": 4.0}, "Docker memory"),
        "zero_docker_cpus": ({"docker_cpus": 0}, "CPU count"),
        "invalid_host_cpus": ({"host_cpus": "invalid"}, "CPU count"),
    }
    for name, (inputs, error) in failures.items():
        observed, env, _ = scenario(out, name, **inputs)
        env.close()
        results[name] = observed["exit"] != 0 and error in observed["error"] and observed["payload"] is None
        if name == "bad_total_slow_start":
            results["slow_start_degrades_before_it_answers"] = observed["degraded_first"]
    results.update(repeated_question_contracts())
    results.update(probe_refusal_contracts(out))
    # PyYAML ships no type hints; this matches the repository's existing safe-loader convention.
    compose = importlib.import_module("yaml").safe_load((ROOT / "docker-compose.yaml").read_text())
    for name in SERVICES:
        service = compose["services"][name]
        results[name + "_container_limit"] = service.get("mem_limit") == "${JOB_MEMORY_LIMIT:?run through a lakehouse launch script}"
        results[name + "_threads_passed"] = "JOB_THREADS" in service.get("environment", {})
    profiles = (ROOT / "dbt/profiles.yml").read_text()
    results["dbt_parallelism_computed"] = "env_var('JOB_THREADS')" in profiles and "threads: 4" not in profiles
    results["spark_parallelism_computed"] = "local[4]" not in (ROOT / "scripts/lakehouse/session.py").read_text()
    results.update(launch_contracts(out))
    results.update(cap_and_deadline_contracts())
    results.update(queued_wait_contracts())
    results.update(linux_host_contracts(out))
    result = {
        "scope": "Real planner CLI and launcher, synthetic host readings, a fake Docker daemon and source configuration checks; no live container enforcement",
        "command": ".venv/bin/python -m scripts.lakehouse.run_resource_checks",
        "head": run_command("git", ["rev-parse", "HEAD"], cwd=ROOT).stdout.strip(),
        "python": sys.version.split()[0],
        "input_hash": hashlib.sha256(json.dumps({"cases": cases, "failures": failures}, sort_keys=True).encode()).hexdigest(),
        "source_hashes": {
            path: hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
            for path in (
                "scripts/lakehouse/memory_budget.py",
                "scripts/lakehouse/memory_budget_cli.py",
                "orchestration/launcher.py",
                "docker-compose.yaml",
                "dbt/profiles.yml",
            )
        },
        "results": results,
        "passed": sum(results.values()),
        "total": len(results),
    }
    (out / "report.json").write_text(json.dumps(result, indent=2) + "\n")
    sys.stdout.write(f"Resource contracts: {result['passed']}/{result['total']}; {out.relative_to(ROOT)}/report.json\n")
    return 0 if all(results.values()) else 1


def cap_and_deadline_contracts() -> dict[str, bool]:
    """The allocation cap and the memory wait deadline with stand-in figures; no process, Docker or host reading."""
    from scripts.lakehouse import memory_budget as mb

    budget = mb.compute(32 * GIB, [3 * GIB])
    plan = mb.LaunchPlan(budget, 16)
    pool = mb.pool_plan(plan, 2)
    reserve = mb.Budget(total=32 * GIB, used_by_containers=0, headroom=mb.HEADROOM, growth_reserve=40 * GIB)
    deadline = mb.MEMORY_WAIT_DEADLINE
    failure = mb.wait_failure(100.0, 100.0 + deadline, deadline, 2 * GIB, 6 * GIB)
    return {
        "cap_is_a_named_share_of_free": mb.ALLOCATION_SHARE_PERCENT == 75 and budget.free == 21 * GIB and budget.allocation == 21 * GIB * 75 // 100,
        "cap_never_exceeds_free": all(
            mb.Budget(32 * GIB, 0, mb.HEADROOM, growth_reserve=n).allocation <= mb.Budget(32 * GIB, 0, mb.HEADROOM).free for n in (0, GIB)
        ),
        "cap_of_a_negative_free_figure_stays_below_the_floor": reserve.free < 0 and reserve.allocation < mb.FLOOR,
        "plan_record_names_the_cap": budget.record()["allocation"] == budget.allocation and budget.record()["allocation_share_percent"] == 75,
        "pool_shares_split_the_capped_allocation": pool["record"]["share"] == budget.allocation // 2 and 2 * pool["record"]["share"] <= budget.allocation,
        "wait_deadline_is_positive_and_named": deadline > 0,
        "wait_before_the_deadline_goes_on": mb.wait_failure(100.0, 100.0 + deadline - 1, deadline, 2 * GIB, 6 * GIB) is None,
        "wait_at_the_deadline_names_cause_figures_and_deadline": failure is not None
        and "memory did not return within" in failure
        and "2.0 GiB free" in failure
        and "6.0 GiB needed" in failure,
        "wait_with_a_clock_set_back_does_not_expire": mb.wait_failure(100.0, 50.0, deadline, 2 * GIB, 6 * GIB) is None,
    }


def linux_host_contracts(folder: Path) -> dict[str, bool]:
    """The plan on a Linux host such as a hosted runner, which has neither ``vm_stat`` nor ``hw.ncpu``, with stand-in readings.

    Every program but ``ps`` is absent, so a plan proves that no macOS program ran.
    """
    import shutil
    from types import SimpleNamespace
    from unittest import mock

    from scripts.lakehouse import memory_budget as mb

    def program(name: str, *_: Any, **__: Any) -> Any:
        if name != "ps":
            raise FileNotFoundError(name)
        return SimpleNamespace(returncode=0, stdout="1024 systemd\n", stderr="")

    def plan(meminfo: str | bytes | None, cpus: int | None = 4, vm_stat: str | None = None) -> Any:
        source = folder / "meminfo"
        source.unlink(missing_ok=True)
        if meminfo is not None:
            source.write_bytes(meminfo if isinstance(meminfo, bytes) else meminfo.encode())
        reader = mb.DockerReader(total_memory=lambda: 16 * GIB, cpu_count=lambda: 8, usage_by_name=dict)
        with (
            mock.patch.object(sys, "platform", "linux"),
            mock.patch.object(shutil, "which", return_value=vm_stat),
            mock.patch.object(mb, "MEMINFO", source, create=True),
            mock.patch.object(mb, "run_command", program),
            mock.patch.object(os, "cpu_count", return_value=cpus),
        ):
            try:
                return mb.launch_plan(reader)
            except (mb.BudgetError, OSError) as error:
                return error

    def refused(outcome: Any, text: str) -> bool:
        return isinstance(outcome, mb.BudgetError) and text in str(outcome)

    ample = plan(f"MemTotal: {16 * GIB // 1024} kB\nMemFree: 1 kB\nMemAvailable: {14 * GIB // 1024} kB\n")
    capped = plan(f"MemAvailable:   {8 * GIB // 1024} kB\n")
    return {
        "linux_plan_reads_the_available_memory_and_the_cpu_count": isinstance(ample, mb.LaunchPlan)
        and (ample.budget.mac_available, ample.budget.allocation, ample.threads) == (14 * GIB, 6 * GIB, 4),
        "linux_available_memory_caps_the_plan": isinstance(capped, mb.LaunchPlan) and capped.budget.allocation == 9 * GIB // 2,
        "linux_short_memory_is_refused": refused(plan(f"MemAvailable: {5 * GIB // 1024} kB\n"), "free for DuckDB or Spark"),
        "linux_reading_without_the_figure_is_refused": refused(plan("MemFree: 100 kB\n"), "MemAvailable"),
        "linux_reading_in_another_unit_is_refused": refused(plan("MemAvailable: 100 MB\n"), "MemAvailable"),
        "linux_figure_on_the_next_line_is_refused": refused(plan(f"MemAvailable:\n{14 * GIB // 1024} kB\n"), "MemAvailable"),
        "linux_two_figures_are_refused": refused(plan(f"MemAvailable: {14 * GIB // 1024} kB\nMemAvailable: {10 * GIB // 1024} kB\n"), "MemAvailable"),
        "linux_figure_beside_a_malformed_one_is_refused": all(
            refused(plan(f"MemAvailable: {14 * GIB // 1024} kB\n{other}\n"), "MemAvailable")
            for other in ("MemAvailable:\n5 kB", "MemAvailable: 5 MB", "MemAvailable:")
        ),
        "linux_reading_that_is_no_text_is_refused": refused(plan(b"MemAvailable: \xff kB\n"), "meminfo"),
        "linux_refusal_does_not_name_a_mac": "Mac" not in str(plan(f"MemAvailable: {5 * GIB // 1024} kB\n")),
        "linux_unreadable_source_is_refused": refused(plan(None), "meminfo"),
        "linux_unknown_cpu_count_is_refused": refused(plan(f"MemAvailable: {14 * GIB // 1024} kB\n", cpus=None), "CPU count"),
        "vm_stat_on_the_path_is_used_on_linux_too": isinstance(plan("MemAvailable: 1 kB\n", vm_stat="/test/vm_stat"), FileNotFoundError),
    }


def queued_wait_contracts() -> dict[str, bool]:
    """The persisted memory wait deadline on queued ticks and readings, called on the launcher's methods with a stand-in launcher and clock."""
    from contextlib import contextmanager
    from types import SimpleNamespace
    from unittest import mock

    from orchestration import launcher as lx

    def queued(**extra: Any) -> dict[str, Any]:
        record: dict[str, Any] = {
            "id": "at_1",
            "phase": "queued",
            "owner": "alloc:al_1",
            "template": "fixture_init",
            "params": {},
            "args": [],
            "cancel_intent": None,
            "timeout_intent": None,
            "capacity_pending": True,
            "deadline_utc": 9000.0,
            "memory_wait_since": 1000.0,
            "memory_wait_free": 2 * GIB,
            "memory_wait_need": 18 * GIB,
        }
        return {key: value for key, value in (record | extra).items() if value is not None or key in ("cancel_intent", "timeout_intent")}

    def stand_in(state: dict[str, Any], degraded: bool = True) -> Any:
        launcher: Any = SimpleNamespace(
            timings=SimpleNamespace(memory_wait=600.0), docker_ok=not degraded, status="degraded" if degraded else "serving", dirty=set(), CAPACITY_RETRY=2.0
        )
        launcher.admissible = lambda *_: True
        launcher.mac_write_problem = lambda *_: None
        launcher.intent_reason = lambda a, default="exited": lx.Launcher.intent_reason(launcher, a, default)
        launcher.finish_attempt = lambda _state, a, reason, detail="": a.update({"phase": "ended", "reason": reason, "detail": detail})
        launcher.memory_wait_expired = lambda *args: getattr(lx.Launcher, "memory_wait_expired", lambda *_: False)(launcher, *args)

        @contextmanager
        def tx(write: bool = True) -> Any:
            yield state

        launcher.tx = tx
        launcher.capacity_cleared = lambda *args: lx.Launcher.capacity_cleared(launcher, *args)
        return launcher

    def tick(a: dict[str, Any], now: float, degraded: bool = True) -> dict[str, Any]:
        with mock.patch.object(time, "time", return_value=now):
            state = {"attempts": {a["id"]: a}, "allocations": {"al_1": {"workers": 1, "environment": {}}}}
            lx.Launcher.advance_queued(stand_in(state, degraded), state, a, [])
        return a

    def reading(a: dict[str, Any], now: float, outcome: str, value: Any) -> dict[str, Any]:
        launcher = stand_in({"attempts": {a["id"]: a}})
        launcher.CAPACITY_RETRY = 2.0
        with mock.patch.object(time, "time", return_value=now):
            lx.Launcher.on_capacity(launcher, f"capacity:{a['id']}", outcome, value)
        return a

    short = {"ok": False, "error": None, "free": 2 * GIB, "own": 0, "running": 1, "share": 18 * GIB}
    late = tick(queued(), 1601.0)
    on_time = tick(queued(), 1599.0)
    cutoff = tick(queued(deadline_utc=1601.0), 1601.0)
    serving = tick(queued(), 1601.0, degraded=False)
    failed = reading(queued(), 1601.0, "docker", RuntimeError("worker failed"))
    late_ok = reading(queued(), 1601.0, "ok", {"ok": True, "error": None, "free": 20 * GIB, "own": 0, "running": 0, "share": 18 * GIB})
    early_ok = reading(queued(), 1599.0, "ok", {"ok": True, "error": None, "free": 20 * GIB, "own": 0, "running": 0, "share": 18 * GIB})
    first = reading(queued(memory_wait_since=None, memory_wait_free=None, memory_wait_need=None), 1500.0, "ok", short)
    again = reading(queued(), 1599.0, "ok", short)
    late_short = reading(queued(), 1601.0, "ok", short)
    return {
        "tick_ends_an_expired_wait_before_the_pending_and_degraded_guards": late["phase"] == "ended" and late["reason"] == "create_failed",
        "tick_text_names_memory_the_deadline_and_the_stored_figures": "memory did not return within 600 s: 2.0 GiB free, 18.0 GiB needed"
        in late.get("detail", ""),
        "tick_ends_an_expired_wait_while_serving": serving["phase"] == "ended" and serving["reason"] == "create_failed",
        "tick_keeps_a_wait_before_the_deadline": on_time["phase"] == "queued",
        "start_cutoff_still_comes_first": cutoff["phase"] == "ended" and cutoff["reason"] == "timeout",
        "worker_error_cannot_bypass_the_deadline": failed["phase"] == "ended" and failed["reason"] == "create_failed",
        "late_success_ends_the_attempt_and_keeps_the_clock": late_ok["phase"] == "ended"
        and late_ok["reason"] == "create_failed"
        and "capacity_at" not in late_ok
        and late_ok["memory_wait_since"] == 1000.0,
        "success_before_the_deadline_clears_the_clock": early_ok["phase"] == "queued" and "memory_wait_since" not in early_ok and "capacity_at" in early_ok,
        "first_short_reading_starts_the_clock_and_stores_figures": first["memory_wait_since"] == 1500.0
        and first["memory_wait_free"] == 2 * GIB
        and first["memory_wait_need"] == 18 * GIB,
        "later_short_reading_keeps_the_first_start": again["memory_wait_since"] == 1000.0 and again["phase"] == "queued",
        "short_reading_after_the_deadline_ends_the_attempt": late_short["phase"] == "ended" and late_short["reason"] == "create_failed",
    }


def launch_contracts(folder: Path) -> dict[str, bool]:
    """Exercise the launch scripts and attempts with synthetic metrics: the plan reaches the container, stale settings do not [534] [538]."""
    results: dict[str, bool] = {}
    for name in ("dbt", "query", "ui"):
        text = (ROOT / f"scripts/lakehouse/{name}.sh").read_text()
        results[f"{name}_script_is_a_launcher_client"] = (
            "docker" not in text.replace("Docker", "").lower().replace("no docker command", "") and "orchestration.launcher" in text
        )
    observed, env, command_env = scenario(folder, "launches")
    expected = {"cap": str(21 * GIB * 75 // 100), "engine": "13GB", "threads": "16"}
    stale = {**command_env, "JOB_MEMORY_LIMIT": "1", "DUCKDB_MEMORY_LIMIT": "1GB", "JOB_THREADS": "999"}
    case_folder, _ = env.case_folders("rc")
    params = [
        f"case_host={json.dumps(str(case_folder))}",
        'case_container="/workspace/out/rc"',
        'database="/workspace/out/rc/f.duckdb"',
        'sql_file="/workspace/out/rc/b.sql"',
    ]
    arguments = ["-m", "orchestration.launcher", "--test-registry", str(env.registry), "run", "--template", "fixture_init", "--launch-id", "plan"]
    for param in params:
        arguments += ["--param", param]
    launched = run_command(sys.executable, arguments, cwd=ROOT, env=stale, timeout=120)
    body = (
        env.daemon.create_bodies[next(name for name in env.daemon.create_bodies if "-plan-" in name)]
        if creates(env, "-plan-")
        else {"Env": [], "HostConfig": {}}
    )
    container_env = dict(item.split("=", 1) for item in body["Env"])
    results["plan_reaches_the_container"] = (
        launched.returncode == 0
        and str(body["HostConfig"].get("Memory")) == expected["cap"]
        and container_env.get("DUCKDB_MEMORY_LIMIT") == expected["engine"]
        and container_env.get("JOB_THREADS") == expected["threads"]
    )
    results["staging_launch_overrides_stale_settings"] = container_env.get("DUCKDB_MEMORY_LIMIT") != "1GB" and container_env.get("JOB_THREADS") != "999"
    env.close()
    low, env_low, low_env = scenario(folder, "low_memory", mac_gib=5)
    del low
    blocked = run_command(
        sys.executable,
        [*arguments[:5], "run", "--template", "fixture_init", "--launch-id", "blocked", "--param", params[0]],
        cwd=ROOT,
        env=low_env,
        timeout=120,
    )
    blocked_args = ["-m", "orchestration.launcher", "--test-registry", str(env_low.registry), "run", "--template", "fixture_init", "--launch-id", "blocked"]
    blocked = run_command(sys.executable, blocked_args, cwd=ROOT, env=low_env, timeout=120)
    results["low_memory_never_launches"] = (
        blocked.returncode != 0 and not blocked.stdout and "free for DuckDB or Spark" in blocked.stderr and not creates(env_low, "-blocked-")
    )
    # A low reading must not prevent stopping the catalog (the old stack's stop needs no new budget) [535].
    stopped = run_command(
        sys.executable, ["-m", "scripts.lakehouse.catalog", "--test-registry", str(env_low.registry), "down"], cwd=ROOT, env=low_env, timeout=120
    )
    results["old_stack_down_needs_no_new_budget"] = stopped.returncode == 0
    env_low.close()
    return results


if __name__ == "__main__":
    raise SystemExit(main())
