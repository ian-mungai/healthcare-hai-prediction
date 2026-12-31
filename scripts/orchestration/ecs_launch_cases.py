"""The failing-first matrix of the direct ECS launch core, against the fake ECS API, the fake log API and an in-memory write-once bucket.

Isolation is justified because the matrix has to make the cloud fail on cue (a lost reply, a refused call, a stop that does not finish) and move time by
minutes. Every case drives the real ``Launcher`` and the real ``S3LaunchStore``. A "restart" is a second ``Launcher`` over the same cloud and bucket.
Each case builds its own rig, so cases run in any order.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import re
import threading
from collections.abc import Callable
from dataclasses import asdict, replace
from functools import partial
from pathlib import Path
from typing import Any

from botocore.exceptions import ReadTimeoutError

from orchestration import ecs_launch, promotion_chain, training_contract
from orchestration.ecs_adapter import EcsAdapter, EcsSettings, FamilyNames, SendWithheld, TaskRefused, TaskReport
from orchestration.ecs_launch import (
    CANCEL_EXIT,
    DEADLINE_STOP,
    FIELDS,
    FIT_WAIT_SECONDS,
    SETTLE_MARGIN_SECONDS,
    CleanupFailed,
    EcsFitProbe,
    FamilyBusy,
    HostStopProof,
    HostStopSettler,
    JobSpec,
    Launch,
    Launcher,
    LaunchError,
    LaunchRefused,
    LaunchUnavailable,
    RecordStoreUnavailable,
    Resources,
    S3LaunchStore,
    StopFailed,
    iso,
    launch_record_prefix,
)
from orchestration.training_contract import HAI_TYPES, model_drift_run_id, model_features_run_id, trained_run_id
from scripts.orchestration.ecs_fake import ACCOUNT, CLUSTER, FakeLogs, SdkStub, client_error
from scripts.orchestration.ecs_launch_fake import START_TIME, FakeClock, FakeLaunchBucket, RevisionEcs, damaged_records

ROOT = Path(__file__).resolve().parents[2]
RUN = "gold_abcdef01"
OTHER_RUN = "silver_abcdef02"
BUCKET = "example-private-bucket"
PREFIX = launch_record_prefix()
SETTINGS = EcsSettings(
    cluster=CLUSTER,
    names=FamilyNames.deployment("example", "dev"),
    project_tag="example",
    log_group="example_jobs_dev",
    families=frozenset({"gold", "drift"}),
    host_capacity_provider="stand-in_host",
)
NEED = Resources(cpu_units=3072, memory_mib=16384, scratch_bytes=100 * 2**30)
BOUND = {"code_digest": "a" * 64, "request_hash": "b" * 64, "input_run": "silver_12345678"}
ENVIRONMENT = {"gold": {"RUN_ID": RUN}, "verify": {"RUN_ID": RUN}}
# The revision of each family's host definition that the preflight checked (registered as revision 1 by every rig).
REVISIONS = {family: f"arn:aws:ecs:stand-in-region:{ACCOUNT}:task-definition/example_job_{family}_host_dev:1" for family in ("gold", "drift")}
EVENT_ORDER = ("intent", "started", "end")
THROTTLE = client_error("ThrottlingException", "DescribeTasks")


class Interrupted(BaseException):
    """The process ends while it waits, as when the scheduler is restarted."""


class Rig:
    """One stand-in cloud, bucket and clock. ``launcher`` makes a new process over them."""

    def __init__(self) -> None:
        self.ecs, self.logs = RevisionEcs(), FakeLogs()
        for family in REVISIONS:
            self.ecs.register(f"example_job_{family}_host_dev", NEED.memory_mib, None)
        self.bucket = FakeLaunchBucket(BUCKET, f"{PREFIX}/")
        self.time = FakeClock()
        self.ecs.clock = lambda: self.time.now
        self.adapter = EcsAdapter(self.ecs, self.logs, SETTINGS)
        self.scratch_free = 2 * NEED.scratch_bytes

    def launcher(self, cleanup: Callable[[JobSpec], None] | None = None, scratch_usage: Callable[[], dict[str, int]] | None = None) -> Launcher:
        probe = EcsFitProbe(self.ecs, CLUSTER, lambda: self.scratch_free)
        return Launcher(self.adapter, S3LaunchStore(self.bucket, BUCKET, PREFIX), probe, self.time.clock(), cleanup, scratch_usage)

    def key(self, attempt: int, event: str, job: str = "gold") -> str:
        return f"{PREFIX}/{RUN}/{job}/{attempt:02d}/{event}.json"

    def claim_key(self, job: str = "gold") -> str:
        return f"{PREFIX}/{RUN}/{job}/claim.json"

    def decision_key(self, job: str = "gold") -> str:
        return f"{PREFIX}/{RUN}/{job}/decision.json"

    def events(self, attempt: int) -> list[str]:
        return [event for event in EVENT_ORDER if self.key(attempt, event) in self.bucket.objects]

    def record(self, attempt: int, event: str) -> dict[str, Any]:
        return dict(json.loads(self.bucket.objects[self.key(attempt, event)]))

    def task_arns(self) -> list[str]:
        return sorted(self.ecs.tasks)


class BrokenLogs(FakeLogs):
    """A log service that throttles every call."""

    def get_log_events(self, **arguments: Any) -> dict[str, Any]:
        raise client_error("ThrottlingException", "GetLogEvents")


def task_id(key: str) -> str:
    """The ID the fake gives the task started for a job key: the last part of its ARN and of its log stream name."""
    token = hashlib.sha256(key.encode()).hexdigest()
    return hashlib.sha256(token.encode()).hexdigest()[:32]


def spec(attempt: int = 1, **changes: Any) -> JobSpec:
    base = JobSpec(
        run_id=RUN,
        job="gold",
        attempt=attempt,
        environment=ENVIRONMENT,
        bound=BOUND,
        deadline_seconds=3600,
        need=NEED,
        acceptance=("verify",),
        log_container="gold",
        log_prefix="gold",
        task_definition=REVISIONS["gold"],
    )
    changes.setdefault("task_definition", REVISIONS.get(str(changes.get("job", "gold")), REVISIONS["gold"]))
    return replace(base, **changes)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


# Any arguments: MyPy rejects a lambda that binds a loop variable as a default (B023) against Callable[[], Any].
def refuses(error: type[BaseException], action: Callable[..., Any]) -> BaseException:
    try:
        action()
    except error as caught:
        return caught
    raise AssertionError(f"expected {error.__name__}")


def die_while_running(rig: Rig, job: JobSpec) -> str:
    """A process that launches the task and then dies: the task keeps running and the records stay."""
    launcher = rig.launcher()
    launch = launcher.attach(job)
    launcher.start(launch)
    require(launch.arn is not None, "the task did not start")
    return str(launch.arn)


def gold_tasks(rig: Rig) -> list[str]:
    """The ARNs of the tasks started for the gold job, whatever their state."""
    return [arn for arn, task in rig.ecs.tasks.items() if "job_gold" in str(task["taskDefinitionArn"])]


def stopped_decoys(rig: Rig, count: int) -> None:
    """Tasks of other jobs that have already stopped, so a lookup of stopped tasks has to read past them."""
    for number in range(count):
        arn = rig.adapter.start("drift", f"2026110{number + 1}T090000Z-1111111{number}:drift:1", {"drift": {"RUN_ID": "x"}})
        rig.ecs.finish(arn)


def blind_and_broken(rig: Rig, how: str) -> None:
    """Make the cloud fail the way the reviewer's probes did, right after a RunTask whose reply was lost. The lookups are throttled in every variant."""
    task = gold_tasks(rig)[0]
    rig.ecs.faults["list_tasks"] = [client_error("ThrottlingException", "ListTasks")] * 500
    if how == "probe_denied":
        rig.ecs.faults["list_container_instances"] = [client_error("AccessDeniedException", "ListContainerInstances")] * 500
    elif how == "runtask_denied":
        rig.ecs.finish(task)
        rig.ecs.faults["list_tasks"] = [client_error("ThrottlingException", "ListTasks")]
        rig.ecs.faults["run_task"] = [client_error("AccessDeniedException", "RunTask")] * 500
    elif how == "no_room":
        rig.ecs.finish(task)
        rig.ecs.faults["list_tasks"] = [client_error("ThrottlingException", "ListTasks"), None] * 300
        rig.ecs.host_full = True
        rig.ecs.forget_stopped_tokens = True
    elif how == "cancel_requested":
        with contextlib.suppress(LaunchUnavailable):
            rig.launcher().cancel(RUN, "gold", 1)


def no_terminal_outcome_while_a_launch_may_be_live() -> None:
    for how in ("probe_denied", "runtask_denied", "no_room", "cancel_requested"):
        rig = Rig()
        rig.ecs.hold = True
        rig.ecs.lose_reply_once = True

        def inject(now: float, rig: Rig = rig, how: str = how) -> None:
            rig.time.on_sleep = None
            blind_and_broken(rig, how)

        rig.time.on_sleep = inject
        error = refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
        require("end" not in rig.events(1), f"{how}: a terminal outcome was recorded while a task may be live: {rig.events(1)}")
        require(len(gold_tasks(rig)) == 1, f"{how}: {len(gold_tasks(rig))} tasks, error: {error}")
        rig.ecs.faults.clear()
        rig.ecs.host_full = False
        rig.ecs.forget_stopped_tokens = False
        rig.ecs.hold = False
        rig.time.on_sleep = None
        done = rig.launcher().run(spec())
        require(len(gold_tasks(rig)) == 1 and "end" in rig.events(1), f"{how}: the next call finds the task and settles the launch: {done}")


def aged_recovery_never_replays_runtask() -> None:
    rig = Rig()
    rig.ecs.token_ttl, rig.ecs.purge_after = 900.0, 3600.0
    rig.ecs.lose_reply_once = True
    rig.time.on_sleep = lambda now: (_ for _ in ()).throw(Interrupted())
    refuses(Interrupted, partial(rig.launcher().run, spec()))
    arn = gold_tasks(rig)[0]
    rig.ecs.finish(arn)
    rig.time.on_sleep = None
    rig.time.now += 7200
    runs = rig.ecs.count("run_task")
    error = refuses(LaunchUnavailable, partial(rig.launcher().run, spec(2)))
    require(
        "next launch of the family settles it" in str(error) and "owner" not in str(error),
        f"the message names the automatic settle: {error}",
    )
    require(rig.ecs.count("run_task") == runs and len(gold_tasks(rig)) == 1, "no RunTask is repeated after the window, the token life and what ECS remembers")
    require("end" not in rig.events(1), "the unresolved launch is not closed, however old it is")


def claim_that_sent_nothing_an_hour_later() -> None:
    rig = Rig()
    rig.bucket.put_faults["intent.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
    require(rig.ecs.count("run_task") == 0, "the first call claimed and sent nothing")
    rig.time.now += 3600
    done = rig.launcher().run(spec())
    require(done.outcome == "failed_closed" and "no task was started" in done.reason, f"a claim that never sent anything is closed: {done}")
    require(rig.ecs.count("run_task") == 0, "and nothing is launched an hour later")
    retry = rig.launcher().run(spec(2))
    require(retry.outcome == "failed_closed" and retry.adopted and rig.ecs.count("run_task") == 0, f"a retry reports it: {retry}")


def cancel_before_runtask_is_accepted() -> None:
    rig = Rig()
    rig.ecs.hold = True
    seen: dict[str, str] = {}

    def cancel_midway(phase: str) -> None:
        if phase == "before":
            rig.ecs.run_task_hook = None
            try:
                rig.launcher().cancel(RUN, "gold", 1)
            except LaunchUnavailable as error:
                seen["cancel"] = str(error)

    rig.ecs.run_task_hook = cancel_midway
    done = rig.launcher().run(spec())
    require("unresolved" in seen.get("cancel", ""), f"a cancel with a RunTask outstanding stays unresolved: {seen}")
    require(done.outcome == "cancelled" and len(gold_tasks(rig)) == 1, f"the launching call sees the cancel: {done}")
    require(rig.ecs.tasks[gold_tasks(rig)[0]]["lastStatus"] == "STOPPED", "and stops the task it just started")
    require(rig.record(1, "end")["outcome"] == "cancelled" and rig.record(1, "end")["task_arn"] == gold_tasks(rig)[0], "cancelled is recorded with the ARN")
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    outcome: dict[str, Any] = {}

    def cancel_while_waiting(now: float) -> None:
        rig.time.on_sleep = None
        outcome["cancel"] = rig.launcher().cancel(RUN, "gold", 1)
        rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}

    rig.time.on_sleep = cancel_while_waiting
    done = rig.launcher().run(spec())
    require(done.outcome == "cancelled" and outcome["cancel"].outcome == "cancelled", f"a cancel during the wait for room: {done}")
    require(rig.ecs.count("run_task") == 0, "stops the launch before it sends anything")


def recovery_enforces_the_claim_needs() -> None:
    rig = Rig()
    rig.bucket.put_faults["intent.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
    rig.scratch_free = 10
    done = rig.launcher().run(spec(2))
    require(rig.ecs.count("run_task") == 0, "a recovering attempt must not launch 100 GiB of scratch into 10 bytes")
    require(done.outcome == "failed_closed" and "scratch_bytes" in done.reason, f"it reports the fit failure: {done}")


def joined_attempts_report_the_owners_outcome() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    second = rig.launcher()
    joined = second.attach(spec(2))
    second.start(joined)
    cancelled = rig.launcher().cancel(RUN, "gold", 2)
    require(cancelled.outcome == "cancelled", f"cancel by the joined attempt: {cancelled}")
    require(rig.record(1, "end")["outcome"] == "cancelled" and rig.record(2, "end")["outcome"] == "cancelled", "the owner's end record is finalized with it")
    later = rig.launcher().run(spec(3))
    require(later.outcome == "cancelled" and later.adopted and rig.ecs.count("run_task") == 1, f"every later attempt reports the same outcome: {later}")
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    second = rig.launcher()
    second.start(second.attach(spec(2)))
    rig.ecs.hold = False
    require(rig.launcher().run(spec(1)).ok, "the owner finishes first")
    stops = rig.ecs.count("stop_task")
    late = rig.launcher().cancel(RUN, "gold", 2)
    require(
        late.outcome == "succeeded" and late.adopted and rig.ecs.count("stop_task") == stops,
        f"a late cancel reports the owner's outcome and stops nothing: {late}",
    )
    require(rig.record(2, "end")["outcome"] == "succeeded", "and records it")
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    second = rig.launcher()
    joined = second.attach(spec(2))
    second.start(joined)
    rig.ecs.hold = False
    require(rig.launcher().run(spec(1)).ok, "the owner finishes and records success")
    joined.report = TaskReport("failed", 137, DEADLINE_STOP, (("gold", 137),), stop_code="UserInitiated")
    verdict = second.conclude(joined)
    require(
        verdict.outcome == "succeeded" and rig.record(2, "end")["outcome"] == "succeeded",
        f"a joined attempt that decided on a timeout too late reports the owner's success: {verdict}",
    )


def concurrent_recoverers_one_sends_one_closes() -> None:
    """The owner waits for room with its own view of the claim while a second caller sends. A gate pauses the owner at 585 seconds. It runs again while
    the sender's RunTask call is in flight and the window has ended, and must neither close nor send. Gates last at most 10 seconds and the thread is joined."""
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    paused, resume = threading.Event(), threading.Event()
    result: dict[str, Any] = {}

    def pause_owner(now: float) -> None:
        if now - START_TIME >= 585 and not paused.is_set():
            paused.set()
            if not resume.wait(10):
                raise AssertionError("the owner was never resumed")

    def owner() -> None:
        try:
            result["owner"] = rig.launcher().run(spec(1))
        except BaseException as error:
            result["owner"] = error

    rig.time.on_sleep = pause_owner
    thread = threading.Thread(target=owner)
    thread.start()
    require(paused.wait(10), "the owner never reached 585 seconds")
    rig.time.on_sleep = None
    rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}

    def owner_runs_during_the_send(phase: str) -> None:
        if phase == "before":
            rig.ecs.run_task_hook = None
            rig.time.now += 40
            resume.set()
            thread.join(10)
            result["events_during"] = rig.events(1)

    rig.ecs.run_task_hook = owner_runs_during_the_send
    sender = rig.launcher()
    joined = sender.attach(spec(2))
    sender.start(joined)
    require(not thread.is_alive(), "the owner did not finish")
    require(isinstance(result["owner"], LaunchUnavailable), f"the owner must leave the launch unresolved while a send is in flight: {result['owner']}")
    require("end" not in result["events_during"], f"and record nothing: {result['events_during']}")
    require(len(gold_tasks(rig)) == 1 and joined.arn == gold_tasks(rig)[0], "the sender's task lands and is the only one")
    require("end" not in rig.events(1), "no terminal outcome exists while the task is live")


def race_of_a_closer(moment: str) -> None:
    rig = Rig()
    rig.bucket.put_faults["intent.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
    rig.time.now += 700
    claim = json.loads(rig.bucket.objects[rig.claim_key()])
    sender = Launch(spec(2))

    def sender_wins(key: str) -> None:
        rig.bucket.read_hook = rig.bucket.write_hook = None
        require(rig.launcher().win_send(sender, claim), "the sender takes the send token")

    if moment == "after_the_decision_read":
        rig.bucket.read_hook = lambda key: sender_wins(key) if key.endswith("/cancel.json") else None
    else:
        rig.bucket.write_hook = lambda key: sender_wins(key) if key.endswith("/decision.json") else None
    error = refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
    require("unresolved" in str(error), f"{moment}: a closer that lost the race leaves the launch unresolved: {error}")
    stands = json.loads(rig.bucket.objects[rig.decision_key()])["decision"] == "send"
    require(rig.events(1) in ([], ["intent"]) and stands, f"{moment}: the send token stands and nothing is closed")


def closer_loses_to_a_sender_that_wins_in_between() -> None:
    race_of_a_closer("after_the_decision_read")
    race_of_a_closer("at_the_close_write")


def stale_listing_blocks_recovery_and_cancel() -> None:
    for action in ("recover", "cancel"):
        rig = Rig()
        rig.ecs.hold = True
        rig.ecs.visible_delay = 720.0
        rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
        refuses(LaunchUnavailable, partial(rig.launcher().run, spec()))
        require(len(gold_tasks(rig)) == 1, f"{action}: the first call sent one task")
        rig.time.now += 700
        if action == "recover":
            error = refuses(LaunchUnavailable, partial(rig.launcher().run, spec(2)))
        else:
            error = refuses(LaunchUnavailable, partial(rig.launcher().cancel, RUN, "gold", 1))
        require("unresolved" in str(error), f"{action}: an empty listing proves nothing: {error}")
        require("end" not in rig.events(1) and len(gold_tasks(rig)) == 1, f"{action}: no terminal outcome while the task provisions: {rig.events(1)}")
        require(rig.ecs.count("run_task") == 1, f"{action}: and no second task")
        gate = refused_gate(rig)
        require(
            "end" not in rig.events(1) and rig.ecs.count("stop_task") == 0 and len(gold_tasks(rig)) == 1,
            f"{action}: a new run's gate closed the launch beside its hidden task: {gate}",
        )
        rig.time.now += 100
        if action == "recover":
            rig.ecs.hold = False
            done = rig.launcher().run(spec(2))
            require(done.ok and len(gold_tasks(rig)) == 1, f"{action}: once the task is listed it is joined: {done}")
        else:
            done = rig.launcher().cancel(RUN, "gold", 1)
            require(
                done.outcome == "cancelled" and rig.ecs.tasks[gold_tasks(rig)[0]]["lastStatus"] == "STOPPED", f"{action}: found, stopped, then recorded: {done}"
            )


def counts(rig: Rig, operation: str) -> bool:
    """False for the family gate's task listings (by family), which run before the claim; the discovery listing of a send asks by its identity."""
    return operation != "list_tasks" or "startedBy" in rig.ecs.calls[-1][1]


def send_is_withheld_after_the_reads() -> None:
    def run_with(operation: str, nth: int, interfere: Callable[[Rig], None], low_room: bool = False) -> tuple[Rig, Any]:
        rig = Rig()
        if low_room:
            rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}
        seen = {"count": 0}

        def hook(name: str) -> None:
            if name == operation and counts(rig, name):
                seen["count"] += 1
                if seen["count"] == nth:
                    rig.ecs.call_hook = None
                    interfere(rig)

        rig.ecs.call_hook = hook
        return rig, rig.launcher().run(spec())

    def cancel_now(rig: Rig) -> None:
        with contextlib.suppress(LaunchUnavailable):
            rig.launcher().cancel(RUN, "gold", 1)

    def window_over(rig: Rig) -> None:
        rig.time.now += 700

    rig, done = run_with("describe_container_instances", 1, cancel_now)
    require(rig.ecs.count("run_task") == 0 and done.outcome == "cancelled", f"a cancel during the capacity read withholds the send: {done}")
    rig, done = run_with("list_tasks", 1, cancel_now)
    require(rig.ecs.count("run_task") == 0 and done.outcome == "cancelled", f"a cancel during the discovery read withholds the send: {done}")
    rig, done = run_with("list_tasks", 1, window_over)
    require(rig.ecs.count("run_task") == 0 and done.outcome == "failed_closed", f"the window ending during the discovery read withholds the send: {done}")
    rig, done = run_with("describe_container_instances", 1, window_over)
    require(rig.ecs.count("run_task") == 0 and done.outcome == "failed_closed", f"the window ending during the capacity read withholds the send: {done}")
    rig = Rig()
    rig.ecs.host_full = True
    reads = {"room": 0}

    def cancel_on_second_room_read(name: str) -> None:
        if name == "describe_container_instances":
            reads["room"] += 1
            if reads["room"] == 2:
                rig.ecs.call_hook = None
                cancel_now(rig)

    rig.ecs.call_hook = cancel_on_second_room_read
    done = rig.launcher().run(spec())
    require(done.outcome == "cancelled" and rig.ecs.count("run_task") == 1, f"a repeat after a capacity answer is guarded after the capacity read: {done}")
    rig = Rig()
    rig.ecs.host_full = True
    calls = {"list": 0}

    def cancel_on_repeat(name: str) -> None:
        if name == "list_tasks" and counts(rig, name):
            calls["list"] += 1
            if calls["list"] == 2:
                rig.ecs.call_hook = None
                cancel_now(rig)

    rig.ecs.call_hook = cancel_on_repeat
    done = rig.launcher().run(spec())
    require(
        done.outcome == "cancelled" and rig.ecs.count("run_task") == 1, f"a repeat after a capacity answer is guarded too: {done}, {rig.ecs.count('run_task')}"
    )


def suspended_sender_never_cancelled_while_the_send_may_land() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.visible_delay = 720.0
    seen: dict[str, Any] = {}

    def cancel_while_suspended(phase: str) -> None:
        if phase == "before":
            rig.ecs.run_task_hook = None
            try:
                rig.launcher().cancel(RUN, "gold", 1)
            except LaunchUnavailable as error:
                seen["error"] = str(error)
            seen["events"] = rig.events(1)
            seen["decision"] = rig.bucket.objects.get(f"{PREFIX}/{RUN}/gold/decision.json", b"")
            try:
                rig.launcher().run(spec(1, run_id=OTHER_RUN))
            except FamilyBusy as error:
                seen["gate"] = str(error)
            seen["gate_events"] = rig.events(1)

    rig.ecs.run_task_hook = cancel_while_suspended
    stopping = outcome_or_error(partial(rig.launcher().run, spec()))
    require("unresolved" in seen.get("error", ""), f"the cancel cannot close while the send may land: {seen}")
    require("end" not in seen["events"] and b'"send"' in seen["decision"], f"nothing was recorded as cancelled at that moment: {seen}")
    require("gate" in seen and "end" not in seen["gate_events"], f"a new run's gate was admitted or closed the launch while the send may land: {seen}")
    require(isinstance(stopping, LaunchUnavailable) and rig.ecs.count("stop_task") == 1, f"the sender stops the task it started: {stopping!r}")
    require("end" not in rig.events(1), "ECS does not describe the task yet, so the stop is not confirmed and nothing is recorded")
    rig.time.now += 720
    done = rig.launcher().cancel(RUN, "gold", 1)
    require(done.outcome == "cancelled" and rig.ecs.tasks[gold_tasks(rig)[0]]["lastStatus"] == "STOPPED", f"once the task is described STOPPED: {done}")
    require(rig.record(1, "end")["task_arn"] == gold_tasks(rig)[0], "and cancelled is recorded with the ARN of that task")


def launch_failure() -> None:
    rig = Rig()
    rig.ecs.faults["run_task"] = [client_error("AccessDeniedException", "RunTask")]
    first = rig.launcher().run(spec())
    require(first.outcome == "failed_closed" and not first.ok and "AccessDeniedException" in first.reason, f"refused launch: {first}")
    require(rig.events(1) == ["intent", "end"], f"a refused launch records an intent and an end only: {rig.events(1)}")
    again = rig.launcher().run(spec())
    require(again == first and rig.ecs.count("run_task") == 1, "a rerun of the attempt must return the recorded failure and not call RunTask")
    retry = rig.launcher().run(spec(2))
    require(retry.outcome == first.outcome and retry.reason == first.reason and retry.adopted, f"a retry reports the closed launch: {retry}")
    require(rig.ecs.count("run_task") == 1, "and launches nothing")


def failed_attempt_is_terminal() -> None:
    rig = Rig()
    rig.ecs.plan = {"gold": 3}
    first = rig.launcher().run(spec())
    require(first.outcome == "failed" and first.exit_code == 3, f"first attempt: {first}")
    runs = rig.ecs.count("run_task")
    retry = rig.launcher().run(spec(2))
    require(retry.outcome == "failed" and retry.exit_code == 3 and retry.adopted and not retry.ok, f"a retry reports the earlier failure: {retry}")
    require(rig.ecs.count("run_task") == runs and rig.events(2) == [], "a retry after a failure launches nothing and records nothing")
    rig.ecs.plan = {}
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(fresh.ok and rig.ecs.count("run_task") == runs + 1, f"trying again needs a new run, and a new run launches: {fresh}")
    rig = Rig()
    rig.ecs.hold = True
    first = rig.launcher().run(spec(deadline_seconds=100))
    retry = rig.launcher().run(spec(2))
    require(first.outcome == "timeout" and retry.outcome == "timeout" and retry.adopted, f"a timeout is terminal too: {retry}")
    require(rig.ecs.count("run_task") == 1 and rig.events(2) == [], "a retry after a timeout launches nothing")
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    first = rig.launcher().run(spec())
    rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}
    retry = rig.launcher().run(spec(2))
    require(first.outcome == "failed_closed" and retry.outcome == "failed_closed" and retry.adopted, f"a launch that did not fit is terminal too: {retry}")
    require(rig.ecs.count("run_task") == 0, "a retry after a fit failure launches nothing")
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    cancelled = rig.launcher().cancel(RUN, "gold", 1)
    retry = rig.launcher().run(spec(2))
    require(cancelled.outcome == "cancelled" and retry.outcome == "cancelled" and rig.ecs.count("run_task") == 1, f"a cancel is terminal too: {retry}")


def lost_reply() -> None:
    rig = Rig()
    rig.ecs.lose_reply_once = True
    done = rig.launcher().run(spec())
    require(done.ok and len(rig.task_arns()) == 1 and rig.ecs.count("run_task") == 1, f"lost reply inside one process: {done}, {rig.task_arns()}")
    rig = Rig()
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(rig.events(1) == ["intent"] and len(rig.task_arns()) == 1, "the task runs but only the intent is recorded")
    done = rig.launcher().run(spec())
    require(done.ok and len(rig.task_arns()) == 1 and rig.ecs.count("run_task") == 1, f"adoption after a restart: {done}")
    require(rig.events(1) == ["intent", "started", "end"] and rig.record(1, "started")["task_arn"] == rig.task_arns()[0], "started names the adopted task")


def restart_same_attempt() -> None:
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    started = rig.record(1, "started")
    rig.time.now += 600
    rig.ecs.hold = False
    done = rig.launcher().run(spec())
    require(done.ok and done.task_arn == arn and rig.ecs.count("run_task") == 1, f"reattach after a restart: {done}")
    require(rig.record(1, "started") == started, "the started record is never rewritten")


def restart_next_attempt() -> None:
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    first = rig.record(1, "started")
    rig.time.now += 600
    rig.ecs.hold = False
    done = rig.launcher().run(spec(2))
    require(done.ok and done.task_arn == arn and rig.ecs.count("run_task") == 1 and len(rig.task_arns()) == 1, f"attempt 2 reattaches: {done}")
    second = rig.record(2, "started")
    require(second["task_arn"] == arn and second["job_started_at"] == first["job_started_at"], f"attempt 2 keeps the task and its start time: {second}")
    require(rig.record(2, "intent")["reattached_from"] == 1, "the intent of attempt 2 names the attempt it reattached to")
    require(rig.record(1, "end")["outcome"] == "succeeded", "the attempt that joined also ends the launch it joined")


def completion_before_recovery() -> None:
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.finish(arn)
    require(rig.ecs.list_tasks(cluster=CLUSTER, startedBy=rig.ecs.tasks[arn]["startedBy"])["taskArns"] == [], "a stopped task is invisible to list_tasks")
    done = rig.launcher().run(spec())
    require(done.ok and rig.events(1) == ["intent", "started", "end"] and rig.ecs.count("run_task") == 1, f"recovery through the recorded ARN: {done}")
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.finish(arn)
    adopted = rig.launcher().run(spec(2))
    require(adopted.ok and adopted.adopted and rig.ecs.count("run_task") == 1, f"a finished success is adopted, not relaunched: {adopted}")
    require(rig.events(1) == ["intent", "started", "end"], "the earlier attempt's end is recovered and recorded")
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.finish(arn, {"gold": 3})
    rig.ecs.hold = False
    retry = rig.launcher().run(spec(2))
    require(retry.outcome == "failed" and retry.exit_code == 3 and retry.adopted, f"the failure that ended in the cloud is recovered and reported: {retry}")
    require(rig.ecs.count("run_task") == 1 and rig.events(2) == [], "a retry after a failure launches nothing")
    require(rig.record(1, "end")["outcome"] == "failed" and rig.record(1, "end")["exit_code"] == 3, "the failure of attempt 1 is recorded")


def earlier_success_adopted() -> None:
    rig = Rig()
    first = rig.launcher().run(spec())
    second = rig.launcher().run(spec(2))
    require(second.ok and second.adopted and second.task_arn == first.task_arn, f"a recorded success is adopted by the next attempt: {second}")
    require(rig.ecs.count("run_task") == 1 and rig.events(2) == [], "no task and no record for the adopting attempt")


def corrupt_record() -> None:
    rig = Rig()
    rig.bucket.objects[rig.key(1, "intent")] = b'{"event": "intent"}'
    error = refuses(LaunchError, lambda: rig.launcher().run(spec()))
    require(not isinstance(error, LaunchRefused | LaunchUnavailable) and "invalid" in str(error), f"a damaged record stops the launch loudly: {error}")
    require(rig.ecs.count("run_task") == 0, "nothing launches on a damaged history")


def fit_probe_refused() -> None:
    rig = Rig()
    rig.ecs.faults["describe_container_instances"] = [client_error("AccessDeniedException", "DescribeContainerInstances")]
    done = rig.launcher().run(spec())
    require(
        done.outcome == "failed_closed" and "fit_probe_refused" in done.reason and rig.ecs.count("run_task") == 0, f"a refused fit probe fails closed: {done}"
    )


def unresolved_launch_task_finished() -> None:
    rig = Rig()
    rig.ecs.forget_stopped_tokens = True
    rig.ecs.list_page = 2
    stopped_decoys(rig, 5)
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(rig.events(1) == ["intent"] and len(gold_tasks(rig)) == 1, f"the task runs but only the intent is recorded: {rig.events(1)}")
    arn = gold_tasks(rig)[0]
    rig.ecs.finish(arn)
    rig.ecs.hold = False
    rig.time.now += 300
    done = rig.launcher().run(spec(2))
    require(done.ok and done.adopted, f"the finished task of the unresolved launch is adopted: {done}")
    require(len(gold_tasks(rig)) == 1, f"a second task was started beside the first: {len(gold_tasks(rig))}")
    require(rig.record(1, "started")["task_arn"] == arn and rig.record(1, "end")["outcome"] == "succeeded", "the unresolved launch is resolved in the records")
    require(rig.record(1, "started")["job_started_at"] == iso(START_TIME), "the task starts when ECS created it, not when the recovery ran")


def ambiguous_replies_stay_unresolved() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.lose_reply_once = True

    def break_the_lookups(now: float) -> None:
        rig.time.on_sleep = None
        rig.ecs.faults["list_tasks"] = [client_error("ThrottlingException", "ListTasks")] * 500
        rig.ecs.faults["run_task"] = [ReadTimeoutError(endpoint_url="https://ecs.invalid")] * 500

    rig.time.on_sleep = break_the_lookups
    begin = rig.time.now
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(rig.time.now - begin >= 600, "the launch waits its 10 minutes before it gives up")
    require(rig.events(1) == ["intent"] and len(gold_tasks(rig)) == 1, f"an unknown reply must not become a failure record: {rig.events(1)}")
    rig.ecs.faults.clear()
    rig.ecs.hold = False
    done = rig.launcher().run(spec())
    require(done.ok and len(gold_tasks(rig)) == 1, f"the next call finds the accepted task: {done}")
    require(rig.events(1) == ["intent", "started", "end"], "the launch is resolved by a lookup")


def concurrent_attempts_one_task() -> None:
    rig = Rig()
    rig.ecs.hold = True
    first, second = rig.launcher(), rig.launcher()
    a, b = first.attach(spec(1)), second.attach(spec(2))
    first.start(a)
    second.start(b)
    require(len(gold_tasks(rig)) == 1, f"two callers that both saw an empty history started {len(gold_tasks(rig))} tasks")
    require(a.arn is not None and b.arn == a.arn, "the second caller joins the task of the first")
    require(rig.record(2, "intent")["reattached_from"] == 1, "recorded as a reattachment")
    rig.ecs.hold = False
    first.wait(a)
    second.wait(b)
    require(first.conclude(a).ok and second.conclude(b).ok, "both callers see the job end well")


def concurrent_loser_bindings_refused() -> None:
    rig = Rig()
    rig.ecs.hold = True
    first, second = rig.launcher(), rig.launcher()
    a, b = first.attach(spec(1)), second.attach(spec(1, bound={**BOUND, "request_hash": "e" * 64}))
    first.start(a)
    runs = rig.ecs.count("run_task")
    error = refuses(LaunchRefused, lambda: second.start(b))
    require("request_hash" in str(error), f"the refusal names the changed input: {error}")
    require(rig.ecs.count("run_task") == runs and len(gold_tasks(rig)) == 1 and b.arn is None, "the loser takes no ECS action")


def capacity_wait_rechecks_identity() -> None:
    rig = Rig()
    rig.ecs.forget_stopped_tokens = True
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    seen: dict[str, Any] = {}

    def other_caller_runs(now: float) -> None:
        rig.time.on_sleep = None
        rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}
        seen["other"] = rig.launcher().run(spec(2))

    rig.time.on_sleep = other_caller_runs
    done = rig.launcher().run(spec(1))
    require(seen["other"].ok and done.ok, f"both callers end well: {seen.get('other')} {done}")
    require(len(gold_tasks(rig)) == 1, f"the waiting caller started a task after the other one had run and finished: {len(gold_tasks(rig))}")


def restart_keeps_job_start() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec(deadline_seconds=600)))
    rig.time.now += 500
    launcher = rig.launcher()
    launch = launcher.attach(spec(deadline_seconds=600))
    launcher.start(launch)
    require(rig.record(1, "started")["job_started_at"] == iso(START_TIME), f"a recovery must not restart the job clock: {rig.record(1, 'started')}")
    begin = rig.time.now
    launcher.wait(launch)
    done = launcher.conclude(launch)
    require(done.outcome == "timeout" and rig.time.now - begin < 130, f"the deadline counts from the original start: {done}, {rig.time.now - begin}")


def fit_deadline_survives_restart() -> None:
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}

    def die(now: float) -> None:
        if now - START_TIME >= 300:
            raise Interrupted

    rig.time.on_sleep = die
    refuses(Interrupted, lambda: rig.launcher().run(spec()))
    rig.time.on_sleep = None
    done = rig.launcher().run(spec())
    require(done.outcome == "failed_closed" and "does_not_fit" in done.reason, f"fit report: {done}")
    require(rig.time.now - START_TIME < 600 + 30, f"the 10 minutes count from the claim, not from the restart: {rig.time.now - START_TIME}")


def duplicate() -> None:
    rig = Rig()
    first = rig.launcher().run(spec())
    writes = rig.bucket.count("put_object")
    objects = dict(rig.bucket.objects)
    second = rig.launcher().run(spec())
    require(first.ok and second == first, f"same outcome: {first} {second}")
    require(rig.ecs.count("run_task") == 1 and len(rig.task_arns()) == 1, "one task")
    require(rig.bucket.count("put_object") == writes and rig.bucket.objects == objects, "a repeat writes nothing")


def overlap_refused() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    objects = dict(rig.bucket.objects)
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec(2, bound={**BOUND, "code_digest": "c" * 64})))
    require("code_digest" in str(error), f"the refusal names the changed input: {error}")
    require(rig.ecs.count("run_task") == 1 and rig.bucket.objects == objects, "nothing is launched or recorded beside the live task")


def overlap_unknown() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    rig.ecs.faults["describe_tasks"] = [THROTTLE]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec(2)))
    require(rig.ecs.count("run_task") == 1 and rig.events(2) == [], "an unknown earlier task blocks the new attempt")
    rig.ecs.hold = False
    done = rig.launcher().run(spec(2))
    require(done.ok and rig.ecs.count("run_task") == 1, f"the next call reattaches: {done}")


def overlap_intent_only() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    rig.ecs.hold = False
    done = rig.launcher().run(spec(2))
    require(done.ok and rig.ecs.count("run_task") == 1 and len(rig.task_arns()) == 1, f"the task of an intent without started is found by identity: {done}")
    require(rig.record(2, "started")["task_arn"] == rig.task_arns()[0], "attempt 2 is bound to that task")


def changed_inputs() -> None:
    rig = Rig()
    require(rig.launcher().run(spec()).ok, "first attempt")
    objects, runs = dict(rig.bucket.objects), rig.ecs.count("run_task")
    for name in BOUND:
        other = {**BOUND, name: "d" * len(BOUND[name])}
        error = refuses(LaunchRefused, partial(rig.launcher().run, spec(2, bound=other)))
        require(name in str(error), f"{name} must be named: {error}")
    require(rig.ecs.count("run_task") == runs and rig.bucket.objects == objects, "a refused attempt records nothing and calls nothing")


def validation_failure() -> None:
    rig = Rig()
    wrong_type: dict[str, Any] = {"gold": {"RUN_ID": 3}}
    bad = [
        spec(run_id="not-a-run"),
        spec(job="train"),
        spec(job="Gold"),
        spec(attempt=0),
        spec(deadline_seconds=0),
        spec(bound={"code_digest": "a", "request_hash": "b"}),
        spec(bound={**BOUND, "input_run": ""}),
        spec(bound={**BOUND, "extra": "x"}),
        spec(need=Resources(-1, 1, 1)),
        spec(environment=wrong_type),
        spec(task_definition=""),
        spec(task_definition="example_job_gold_host_dev"),
        spec(task_definition=REVISIONS["drift"]),
        spec(task_definition=REVISIONS["gold"].replace(":1", ":1x")),
        spec(task_definition=REVISIONS["gold"].replace("_gold_host", "_gold")),
    ]
    for item in bad:
        refuses(LaunchRefused, partial(rig.launcher().run, item))
    require(not rig.ecs.calls and not rig.bucket.calls, "a refused request reaches neither the cloud nor the bucket")


def runs_the_checked_revision() -> None:
    """Host launch capacity binding: the task runs the exact revision the preflight checked, never the family name, so a revision
    registered after the check cannot run in its place."""
    rig = Rig()
    rig.ecs.register("example_job_gold_host_dev", NEED.memory_mib, None)  # a later revision, now the latest active one
    done = rig.launcher().run(spec())
    require(done.ok, f"the checked revision did not run: {done}")
    require(rig.ecs.sent == [REVISIONS["gold"]], f"RunTask did not name the checked revision: {rig.ecs.sent}")


def acceptance_missing() -> None:
    rig = Rig()
    rig.ecs.omit = {"verify"}
    done = rig.launcher().run(spec())
    require(done.outcome == "failed" and done.exit_code == 125 and "acceptance_check_missing:verify" in done.reason, f"missing container: {done}")
    require(rig.record(1, "end")["exit_code"] == 125, "the end record carries it")
    rig = Rig()
    rig.ecs.plan = {"verify": 2}
    done = rig.launcher().run(spec())
    require(done.outcome == "failed" and done.exit_code == 2, f"failing acceptance container: {done}")


def guard_exit_ignored() -> None:
    rig = Rig()
    rig.ecs.plan = {"guard": 1}
    done = rig.launcher().run(spec(environment={**ENVIRONMENT, "guard": {"RUN_ID": RUN}}))
    require(done.ok, f"the guard's exit code says nothing about the job: {done}")
    rig = Rig()
    rig.ecs.plan = {"gold": 4, "guard": 0}
    done = rig.launcher().run(spec(environment={**ENVIRONMENT, "guard": {"RUN_ID": RUN}}))
    require(done.outcome == "failed" and done.exit_code == 4, f"a failed phase fails the job: {done}")


def timeout() -> None:
    rig = Rig()
    rig.ecs.hold = True
    begin = rig.time.now
    done = rig.launcher().run(spec(deadline_seconds=100))
    require(done.outcome == "timeout" and done.exit_code == 124, f"timeout: {done}")
    require(100 < rig.time.now - begin < 100 + 30, f"the wait ends at the deadline: {rig.time.now - begin}")
    task = rig.ecs.tasks[rig.task_arns()[0]]
    require(task["lastStatus"] == "STOPPED" and task["stopCode"] == "UserInitiated", "the task was stopped")
    require(rig.record(1, "end")["outcome"] == "timeout", "recorded")


def timeout_after_restart() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec(deadline_seconds=300))
    rig.time.now += 500
    begin = rig.time.now
    done = rig.launcher().run(spec(deadline_seconds=100000))
    require(done.outcome == "timeout", f"the deadline counts from the recorded start and the recorded deadline: {done}")
    require(rig.time.now - begin < 30, "no further waiting after the restart")


def deadline_from_ledger() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec(deadline_seconds=200))
    begin = rig.time.now
    done = rig.launcher().run(spec(2, deadline_seconds=100000))
    require(done.outcome == "timeout" and rig.time.now - begin < 200 + 30, f"attempt 2 keeps the deadline of the task it joined: {done}")
    require(rig.record(2, "intent")["deadline_seconds"] == 200, "recorded with the original deadline")
    later = rig.launcher().run(spec(3))
    require(later.outcome == "timeout" and later.adopted and rig.ecs.count("run_task") == 1, f"a later attempt reports the timeout, not a stop code: {later}")


def stop_unconfirmed() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.stop_lag = 10**6
    refuses(StopFailed, lambda: rig.launcher().run(spec(deadline_seconds=10)))
    require("end" not in rig.events(1) and rig.events(1) == ["intent", "started"], f"nothing recorded after an unconfirmed stop: {rig.events(1)}")
    require(rig.ecs.count("stop_task") == 1, "one stop request")
    waited = sum(rig.time.slept)
    require(120 <= waited < 120 + 10 + 60, f"the stop wait is bounded at 120 s: {waited}")
    rig.ecs.stop_lag = 0
    done = rig.launcher().run(spec(deadline_seconds=10))
    require(done.outcome == "timeout" and rig.events(1) == ["intent", "started", "end"], f"the stop can be repeated: {done}")


def stop_refused() -> None:
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.faults["stop_task"] = [client_error("AccessDeniedException", "StopTask")]
    refuses(StopFailed, lambda: rig.launcher().run(spec(deadline_seconds=10)))
    require(rig.events(1) == ["intent", "started"], "nothing recorded after a refused stop")
    done = rig.launcher().run(spec(deadline_seconds=10))
    require(done.outcome == "timeout", f"the stop can be repeated: {done}")


def cancel() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    done = rig.launcher().cancel(RUN, "gold", 1)
    require(done.outcome == "cancelled" and done.exit_code == 143, f"cancel: {done}")
    require(rig.ecs.tasks[rig.task_arns()[0]]["lastStatus"] == "STOPPED", "stopped and confirmed")
    require(rig.launcher().cancel(RUN, "gold", 1) == done, "a second cancel returns the record")


def failure_kept_through_cleanup() -> None:
    cleaned: list[str] = []
    rig = Rig()
    rig.ecs.plan = {"gold": 3}
    rig.logs.streams[f"gold/gold/{task_id(spec().key)}"] = ["phase gold failed"]
    done = rig.launcher(lambda job: cleaned.append(job.key)).run(spec())
    require(done.outcome == "failed" and done.exit_code == 3 and not cleaned, f"a failed job is not cleaned: {done}, {cleaned}")
    require(done.logs == "phase gold failed", f"the log tail comes with the failure: {done.logs!r}")
    again = rig.launcher(lambda job: cleaned.append(job.key)).run(spec())
    require(again == done and not cleaned and rig.ecs.count("run_task") == 1, "the failure is returned again, still without cleanup")
    rig = Rig()
    done = rig.launcher(lambda job: cleaned.append(job.key)).run(spec())
    require(done.ok and cleaned == [spec().key], f"a good job is cleaned once: {done}, {cleaned}")
    rig.launcher(lambda job: cleaned.append(job.key)).run(spec())
    require(cleaned == [spec().key], "a repeat does not clean again")

    def broken(job: JobSpec) -> None:
        raise CleanupFailed("scratch busy")

    rig = Rig()
    done = rig.launcher(broken).run(spec())
    require(done.ok and "scratch busy" in done.cleanup_note and rig.record(1, "end")["outcome"] == "succeeded", f"cleanup failure keeps the outcome: {done}")
    rig = Rig()
    rig.ecs.plan = {"gold": 3}
    rig.adapter = EcsAdapter(rig.ecs, BrokenLogs(), SETTINGS)
    done = rig.launcher().run(spec())
    require(done.outcome == "failed" and done.exit_code == 3 and done.logs == "", f"a log failure keeps the outcome: {done}")


def does_not_fit() -> None:
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    begin = rig.time.now
    done = rig.launcher().run(spec())
    waited = rig.time.now - begin
    require(done.outcome == "failed_closed" and "does_not_fit" in done.reason and "cpu_units" in done.reason, f"fit report: {done}")
    require("3072" in done.reason and "1024" in done.reason, f"the report shows needed and free: {done.reason}")
    require(600 <= waited < 600 + 20, f"the wait is the 10 minutes: {waited}")
    require(rig.ecs.count("run_task") == 0 and rig.events(1) == ["intent", "end"], "nothing started, nothing on another provider")
    rig = Rig()
    rig.scratch_free = 10
    done = rig.launcher().run(spec())
    require(done.outcome == "failed_closed" and "scratch_bytes" in done.reason, f"scratch is checked: {done}")
    rig = Rig()
    rig.ecs.host_full = True
    done = rig.launcher().run(spec())
    require(
        done.outcome == "failed_closed" and "RESOURCE:CPU" in done.reason and rig.ecs.count("run_task") > 1,
        f"RunTask capacity answers are retried then reported: {done}",
    )


def fits_after_wait() -> None:
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    begin = rig.time.now

    def free_up(now: float) -> None:
        if now - begin >= 100:
            rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}

    rig.time.on_sleep = free_up
    done = rig.launcher().run(spec())
    require(done.ok and sum(rig.time.slept) < 600, f"a job that fits later runs: {done}")


def intent_before_runtask() -> None:
    rig = Rig()
    rig.bucket.faults["put_object"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(rig.ecs.count("run_task") == 0, "no task without a recorded intent")
    require(rig.launcher().run(spec()).ok, "the next call works")


def put_reply_lost() -> None:
    rig = Rig()
    rig.bucket.lose_reply_once = True
    done = rig.launcher().run(spec())
    require(
        done.ok and rig.events(1) == ["intent", "started", "end"] and rig.ecs.count("run_task") == 1, f"a write whose reply was lost counts as written: {done}"
    )


def store_scope() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    rig.ecs.hold = False
    done = rig.launcher().run(spec(3))
    require(done.ok, f"records read by key across a gap in the attempts: {done}")
    require(rig.launcher().run(spec(3)) == done, "a repeat reads the records and returns the outcome")
    operations = {name for name, _ in rig.bucket.calls}
    require(operations <= {"put_object", "get_object", "list_objects_v2"}, f"no delete or other call: {operations}")
    listings = [arguments for name, arguments in rig.bucket.calls if name == "list_objects_v2"]
    require(
        len(listings) == 1 and set(listings[0]) <= {"Bucket", "Prefix", "ContinuationToken"} and listings[0]["Prefix"] == f"{PREFIX}/families/gold/",
        f"the one listing is the family index of the job, before the claim: {listings}",
    )
    for name, arguments in rig.bucket.calls:
        if name == "list_objects_v2":
            continue
        key = arguments["Key"]
        pattern = rf"{re.escape(PREFIX)}/({RUN}/gold/([0-9]{{2}}/(intent|started|end)|claim|decision|cancel)|families/gold/{RUN}|absent-probe)\.json"
        require(re.fullmatch(pattern, key) is not None, f"{name} {key} is not a launch record key")
        require(
            name != "put_object" or arguments.get("IfNoneMatch") == "*" or ("IfMatch" in arguments and key.endswith("/decision.json")),
            "every write is conditional",
        )


def read_denied_is_loud() -> None:
    rig = Rig()
    rig.bucket.deny_reads = True
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec()))
    require("404" in str(error), f"a role that cannot read its records is named: {error}")
    require(rig.ecs.count("run_task") == 0 and rig.bucket.count("put_object") == 0, "nothing launches and nothing is written when the history cannot be read")


def role_without_list_refuses() -> None:
    rig = Rig()
    rig.bucket.absent_reads_denied = True
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec()))
    require("ListBucket" in str(error) and "404" in str(error), f"the refusal names the missing grant: {error}")
    require(rig.ecs.count("run_task") == 0 and rig.bucket.count("put_object") == 0, "a role that cannot tell a missing record from a denied one starts nothing")


def selective_denial_refuses() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    writes, runs = rig.bucket.count("put_object"), rig.ecs.count("run_task")
    rig.bucket.deny_keys = {rig.key(1, "intent"), rig.key(1, "started"), rig.key(1, "end")}
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec(2)))
    require("cannot be read" in str(error), f"the refusal says the history cannot be read: {error}")
    require(len(gold_tasks(rig)) == 1 and rig.ecs.count("run_task") == runs, "no second task starts beside a task whose records cannot be read")
    require(rig.bucket.count("put_object") == writes, "nothing is written for the refused attempt")
    rig.bucket.deny_keys = {rig.key(1, "intent")}
    refuses(LaunchRefused, lambda: rig.launcher().run(spec(2)))
    refuses(LaunchRefused, lambda: rig.launcher().run(spec(1)))
    require(len(gold_tasks(rig)) == 1 and rig.bucket.count("put_object") == writes, "one denied record is enough to block both the retry and the owner's rerun")
    rig.bucket.deny_keys = set()
    rig.ecs.hold = False
    done = rig.launcher().run(spec(2))
    require(done.ok and len(gold_tasks(rig)) == 1, f"once the history can be read the retry reattaches: {done}")


def authority_unreadable_refuses() -> None:
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    rig.bucket.deny_keys = {rig.claim_key()}
    for attempt in (1, 2):
        error = refuses(LaunchRefused, partial(rig.launcher().run, spec(attempt)))
        require("cannot be read" in str(error), f"attempt {attempt}: {error}")
    require(len(gold_tasks(rig)) == 1, "no second task")
    rig = Rig()
    rig.bucket.deny_keys = {rig.claim_key()}
    refuses(LaunchRefused, lambda: rig.launcher().run(spec()))
    require(rig.ecs.count("run_task") == 0, "a denied read of the authority is not a missing authority: nothing starts")


def record_prefix_from_configuration() -> None:
    configured = json.loads((ROOT / "config" / "orchestration" / "ecs_launch.json").read_text())["record_prefix"]
    require(launch_record_prefix() == configured.strip("/") and configured.endswith("/"), f"the prefix comes from the configuration file: {configured}")
    rig = Rig()
    require(rig.launcher().run(spec()).ok, "the rig works with the configured prefix only")
    require(all(key.startswith(configured) for key in rig.bucket.objects), f"every record is under {configured}: {list(rig.bucket.objects)}")


def ecs_away(rig: Rig, until: float, end_at: float | None = None, exits: dict[str, int] | None = None) -> None:
    """DescribeTasks answers nothing from now until ``until`` seconds after the start of the job. The task runs on and ends by itself at ``end_at`` with the
    container exit codes ``exits``; without ``end_at`` it never ends by itself."""
    rig.ecs.hold = True
    rig.ecs.faults["describe_tasks"] = [THROTTLE] * 10**5

    def tick(now: float) -> None:
        (arn,) = rig.task_arns()
        if end_at is not None and now - START_TIME >= end_at and rig.ecs.tasks[arn]["lastStatus"] != "STOPPED":
            rig.ecs.finish(arn, exits)
        if now - START_TIME >= until:
            rig.ecs.faults["describe_tasks"] = []

    rig.time.on_sleep = tick


def poll_errors() -> None:
    """ECS that does not answer never ends the wait before the deadline of the job, however many polls in a row fail, and the end record then says how the job
    itself ended, also when it ended while ECS was away and when ECS came back only after the deadline."""
    ends: tuple[tuple[dict[str, int] | None, str, int], ...] = ((None, "succeeded", 0), ({"gold": 3}, "failed", 3))
    for until, end_at in ((30, 20), (42, 20), (1800, 60), (3500, 3000), (3615, 3000)):
        for exits, outcome, code in ends:
            rig = Rig()
            ecs_away(rig, until, end_at, exits)
            done = rig.launcher().run(spec())
            where = f"ECS away for {until} s, the job ended after {end_at} s with {exits}"
            require((done.outcome, done.exit_code) == (outcome, code), f"{where}: {done}")
            require(rig.record(1, "end")["outcome"] == outcome and rig.ecs.count("stop_task") == 0, f"{where}: {rig.record(1, 'end')}")
            require(rig.ecs.count("run_task") == 1 and rig.time.now - START_TIME < until + 30, f"{where}: it ended after {rig.time.now - START_TIME} s")
    rig = Rig()
    ecs_away(rig, 3615)
    done = rig.launcher().run(spec())
    require(done.outcome == "timeout" and rig.ecs.count("stop_task") == 1, f"a task that still runs when ECS answers after the deadline is stopped: {done}")
    rig = Rig()
    ecs_away(rig, 10**6, 3000)
    error = refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    waited = rig.time.now - START_TIME
    require(3600 < waited < 3600 + 60 and "times in a row" in str(error), f"the wait ends at the deadline of the job, not after {waited} s: {error}")
    require(rig.events(1) == ["intent", "started"] and rig.ecs.count("stop_task") == 0, f"an unread task has no outcome and no stop: {rig.events(1)}")
    rig.ecs.faults["describe_tasks"] = []
    require(rig.launcher().run(spec()).ok and rig.ecs.count("run_task") == 1, "a later call records how the task ended")


def an_undescribed_task_is_waited_for_like_any_failed_read() -> None:
    """An answer that describes no task says nothing about it, however often it comes. A task that runs and ends after 200 such answers is recorded by its own
    exit codes. One that ECS never describes again ends the wait after its deadline, with no outcome and no stop, and a later call reattaches to it."""
    ends: tuple[tuple[dict[str, int | None], str, int], ...] = (({}, "succeeded", 0), ({"gold": 3}, "failed", 3))
    for exits, outcome, code in ends:
        rig = Rig()
        rig.ecs.plan = exits
        rig.ecs.describe_overrides = [EMPTY_DESCRIPTION] * 200
        done = rig.launcher().run(spec())
        require((done.outcome, done.exit_code) == (outcome, code), f"the task that ended with {exits}: {done}")
        end = rig.record(1, "end")
        require((end["outcome"], end["exit_code"]) == (outcome, code) and rig.ecs.count("stop_task") == 0, f"the record of {exits}: {end}")
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.describe_overrides = [EMPTY_DESCRIPTION] * 10**4
    error = refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    waited = rig.time.now - START_TIME
    require("task_not_described" in str(error) and 3600 < waited < 3600 + 60, f"after {waited} s: {error}")
    require(rig.events(1) == ["intent", "started"] and rig.ecs.count("stop_task") == 0, f"a forgotten task has no outcome: {rig.events(1)}")
    rig.ecs.describe_overrides = []
    rig.ecs.finish(rig.task_arns()[0])
    require(rig.launcher().run(spec(2)).ok and rig.ecs.count("run_task") == 1, "a new attempt reattaches and records its end once the task is described")


def a_task_that_stops_by_itself_past_its_deadline_is_not_stopped_again() -> None:
    """A task that is already on its way to STOPPED when its deadline is found passed is watched to its end, without a stop, and its own exit codes are
    recorded. One that an earlier call had stopped for the deadline is still a timeout. One that never reaches STOPPED ends the wait with nothing
    recorded."""
    own, ours = ("Essential container in task exited", "EssentialContainerExited"), (DEADLINE_STOP, "UserInitiated")
    ends: tuple[tuple[dict[str, int | None], tuple[str, str], str, int], ...] = (
        ({}, own, "succeeded", 0),
        ({"gold": 3}, own, "failed", 3),
        ({"gold": 3}, ("maintenance deadline reached", "UserInitiated"), "failed", 3),
        ({"gold": 137}, ours, "timeout", 124),
    )
    for status in ("DEACTIVATING", "STOPPING", "DEPROVISIONING"):
        for exits, (reason, stop_code), outcome, code in ends:
            rig = Rig()
            rig.ecs.hold = True

            def tick(
                now: float, rig: Rig = rig, status: str = status, exits: dict[str, int | None] = exits, why: tuple[str, str] = (reason, stop_code)
            ) -> None:
                (arn,) = rig.task_arns()
                task = rig.ecs.tasks[arn]
                if now - START_TIME >= 3650 and task["lastStatus"] != "STOPPED":
                    rig.ecs.finish(arn, exits)
                    task.update(stoppedReason=why[0], stopCode=why[1])
                elif now - START_TIME >= 3590 and task["lastStatus"] != "STOPPED":
                    task["lastStatus"] = status

            rig.time.on_sleep = tick
            done = rig.launcher().run(spec())
            where = f"{status}, ended with {exits} ({reason})"
            require(rig.ecs.count("stop_task") == 0, f"{where}: it was stopped again")
            require((done.outcome, done.exit_code) == (outcome, code), f"{where}: {done}")
            require(rig.record(1, "end")["outcome"] == outcome, f"{where}: {rig.record(1, 'end')}")
    rig = Rig()
    rig.ecs.hold = True

    def stuck(now: float) -> None:
        rig.ecs.tasks[rig.task_arns()[0]]["lastStatus"] = "DEACTIVATING"

    rig.time.on_sleep = stuck
    refuses(StopFailed, lambda: rig.launcher().run(spec()))
    require(rig.time.now - START_TIME < 3600 + 180 and rig.events(1) == ["intent", "started"], f"{rig.time.now - START_TIME} s: {rig.events(1)}")


def sdk_launcher(rig: Rig, stub: SdkStub) -> tuple[Launcher, list[str]]:
    """A launcher whose ECS adapter is built as production builds it, over real botocore clients with scripted HTTP answers. The host room still comes
    from the fake cluster. ``order`` lists every guard call and every RunTask request that reached the HTTP layer, in order."""
    probe = EcsFitProbe(rig.ecs, CLUSTER, lambda: rig.scratch_free)
    order: list[str] = []
    launcher = GuardCounting(EcsAdapter.from_session(stub, SETTINGS), S3LaunchStore(rig.bucket, BUCKET, PREFIX), probe, rig.time.clock())
    launcher.order = order
    stub.on_send = lambda operation: order.append(operation) if operation == "RunTask" else None
    return launcher, order


class GuardCounting(Launcher):
    """The real launcher that also notes each guard call in ``order``."""

    order: list[str]

    def guard(self, run_id: str, job: str, end: float) -> None:
        self.order.append("guard")
        super().guard(run_id, job, end)


def outcome_or_error(action: Callable[[], Any]) -> Any:
    try:
        return action()
    except Exception as error:
        return error


def every_send_guarded(order: list[str]) -> bool:
    return all(index > 0 and order[index - 1] == "guard" for index, item in enumerate(order) if item == "RunTask")


SDK_TASK = {"taskArn": f"arn:aws:ecs:us-east-1:{ACCOUNT}:task/{CLUSTER}/{'c' * 32}", "lastStatus": "PROVISIONING", "containers": []}
SDK_NOT_LISTED: dict[str, list[Any]] = {"ListTasks": [{"taskArns": []}]}  # ECS documents no listing guarantee: the accepted task is not listed yet


def sdk_retries_never_hide_an_accepted_send() -> None:
    """The review's probe on the real SDK: the first RunTask request creates the task and its reply is lost (ReadTimeoutError). An SDK retry would send again
    and could answer AccessDeniedException, which reads as a definite refusal and closes the claim with no ARN while the task provisions."""
    rig = Rig()
    stub = SdkStub({**SDK_NOT_LISTED, "RunTask": [ReadTimeoutError(endpoint_url="https://ecs.stand-in.invalid"), ("AccessDeniedException", 400)]})
    launcher, order = sdk_launcher(rig, stub)
    result = outcome_or_error(partial(launcher.run, spec()))
    require(isinstance(result, LaunchUnavailable) and "unresolved" in str(result), f"a send that may have reached ECS keeps the launch unresolved: {result!r}")
    require("end" not in rig.events(1), f"no terminal outcome while the accepted task provisions: {rig.events(1)}")
    require(json.loads(rig.bucket.objects[rig.decision_key()])["decision"] == "send", "the send token is never handed back after an unknown reply")
    require(every_send_guarded(order), f"each RunTask request is preceded by its own guard call: {order}")
    again = outcome_or_error(partial(sdk_launcher(rig, stub)[0].run, spec(2)))
    require(isinstance(again, LaunchUnavailable) and "end" not in rig.events(1), f"a later caller keeps the uncertainty too: {again!r}")


def sdk_sends_only_through_the_guard() -> None:
    """Each request that reaches ECS is preceded by a guard call: no SDK retry resends after a durable cancel or after the end of the window."""
    rig = Rig()
    stub = SdkStub({**SDK_NOT_LISTED, "RunTask": [ReadTimeoutError(endpoint_url="https://ecs.stand-in.invalid"), {"tasks": [SDK_TASK], "failures": []}]})
    launcher, order = sdk_launcher(rig, stub)
    after_cancel: list[str] = []

    def cancel_during_the_first_send(operation: str) -> None:
        if operation != "RunTask":
            return
        order.append(operation)
        if rig.bucket.objects.get(f"{PREFIX}/{RUN}/gold/cancel.json") is not None:
            after_cancel.append(operation)
            return
        with contextlib.suppress(LaunchUnavailable):
            rig.launcher().cancel(RUN, "gold", 1)

    stub.on_send = cancel_during_the_first_send
    result = outcome_or_error(partial(launcher.run, spec()))
    require(after_cancel == [], f"no RunTask request after a durable cancel: {after_cancel}, order {order}")
    require(isinstance(result, LaunchUnavailable) and "end" not in rig.events(1), f"the cancel cannot close a launch whose send may have landed: {result!r}")
    require(every_send_guarded(order), f"each RunTask request is preceded by its own guard call: {order}")
    rig = Rig()
    rig.ecs.instance_free = {"CPU": 1024, "MEMORY": 31000}
    stub = SdkStub({**SDK_NOT_LISTED, "RunTask": [ReadTimeoutError(endpoint_url="https://ecs.stand-in.invalid"), ("AccessDeniedException", 400)]})
    launcher, order = sdk_launcher(rig, stub)
    ages: list[float] = []

    def room_at_599(now: float) -> None:
        if now - START_TIME >= 585:
            rig.time.on_sleep = None
            rig.time.now = START_TIME + 599
            rig.ecs.instance_free = {"CPU": 4096, "MEMORY": 31000}

    def two_seconds_per_send(operation: str) -> None:
        if operation == "RunTask":
            order.append(operation)
            ages.append(rig.time.now - START_TIME)
            rig.time.now += 2

    rig.time.on_sleep = room_at_599
    stub.on_send = two_seconds_per_send
    result = outcome_or_error(partial(launcher.run, spec()))
    require(ages == [599.0], f"one request at claim age 599 s and none after the 600 s window: {ages}")
    require(isinstance(result, LaunchUnavailable) and "end" not in rig.events(1), f"the unknown reply keeps the launch unresolved: {result!r}")
    require(order.count("guard") >= order.count("RunTask") and every_send_guarded(order), f"each request is preceded by a guard call: {order}")


EMPTY_DESCRIPTION: dict[str, Any] = {"tasks": [], "failures": [{"arn": "stand-in", "reason": "MISSING"}]}


def empty_description_is_never_an_outcome() -> None:
    """ECS documents no guarantee that a task it created is described. A reply that names no task, or has no task list at all, is no evidence: the launch
    stays unresolved, and a failed, timed-out or cancelled outcome needs the task shown STOPPED."""
    rig = Rig()
    rig.ecs.describe_overrides = [EMPTY_DESCRIPTION, {}]
    done = rig.launcher().run(spec())
    require(done.ok and rig.record(1, "end")["outcome"] == "succeeded", f"a running task with an empty description is watched until it ends: {done}")
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.describe_overrides = [EMPTY_DESCRIPTION]
    error = refuses(LaunchUnavailable, partial(rig.launcher().run, spec(2)))
    require("end" not in rig.events(1) and rig.events(2) == [], f"another attempt records no outcome for an undescribed task: {rig.events(1)}, {error}")
    require(rig.ecs.tasks[arn]["lastStatus"] != "STOPPED" and rig.ecs.count("run_task") == 1, "the task keeps running and nothing else starts")
    rig.ecs.hold = False
    require(rig.launcher().run(spec(2)).ok, "once the task is described it is joined and settled")
    for reply in (EMPTY_DESCRIPTION, {}):
        rig = Rig()
        rig.ecs.hold = True
        rig.ecs.stop_lag = 3
        arn = die_while_running(rig, spec())
        rig.ecs.describe_overrides = [reply]
        refuses(LaunchUnavailable, partial(rig.launcher().cancel, RUN, "gold", 1))
        require("end" not in rig.events(1) and rig.ecs.tasks[arn]["lastStatus"] != "STOPPED", f"{reply}: a stop that is not shown STOPPED records nothing")
        cancelled = rig.launcher().cancel(RUN, "gold", 1)
        require(
            cancelled.outcome == "cancelled" and rig.ecs.tasks[arn]["lastStatus"] == "STOPPED",
            f"cancelled is recorded only after the task is shown STOPPED: {cancelled}, {rig.ecs.tasks[arn]['lastStatus']}",
        )
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.stop_lag = 3
    launcher = rig.launcher()
    launch = launcher.attach(spec(deadline_seconds=60))
    launcher.start(launch)
    rig.time.now += 120
    rig.ecs.describe_overrides = [None, {}]
    refuses(LaunchUnavailable, partial(launcher.wait, launch))
    require(launch.report is None and "end" not in rig.events(1), "a deadline stop that is not shown STOPPED records nothing")
    launcher.wait(launch)
    require(rig.ecs.tasks[str(launch.arn)]["lastStatus"] == "STOPPED", "a timeout is recorded only after the stopped task is shown STOPPED")
    require(launcher.conclude(launch).outcome == "timeout", "and then it is a timeout")


# The ways a launcher call meets the task of the first attempt that stopped while no launcher watched it.
SETTLES: dict[str, Callable[[Rig], Any]] = {
    "the same attempt": lambda rig: rig.launcher().run(spec()),
    "a new attempt": lambda rig: rig.launcher().run(spec(2)),
    "the gate of another run": lambda rig: rig.launcher().run(spec(1, run_id=OTHER_RUN)),
    "a cancel": lambda rig: rig.launcher().cancel(RUN, "gold", 1),
}


def stopped_unwatched(rig: Rig, exits: dict[str, int | None], reason: str = "", stop_code: str = "UserInitiated", started: bool = True) -> None:
    """The first attempt launches a task, stops it for its deadline and dies before the task is shown STOPPED. The task then ends with ``exits``. ECS shows
    the reason that the launcher sent, or ``reason``. Without ``started`` the launch records hold no task."""
    rig.ecs.hold, rig.ecs.stop_lag = True, 10**6

    def die(now: float) -> None:
        if rig.ecs.count("stop_task"):
            raise Interrupted

    rig.time.on_sleep = die
    refuses(Interrupted, lambda: rig.launcher().run(spec()))
    rig.time.on_sleep = None
    (arn,) = rig.task_arns()
    (sent,) = [arguments["reason"] for operation, arguments in rig.ecs.calls if operation == "stop_task"]
    rig.ecs.finish(arn, exits)
    rig.ecs.tasks[arn].update(stoppedReason=reason or sent, stopCode=stop_code)
    rig.ecs.hold, rig.ecs.stop_lag = False, 0
    if not started:
        del rig.bucket.objects[rig.key(1, "started")]


def a_deadline_stop_is_a_timeout_whoever_finds_the_stopped_task() -> None:
    """A task that the launcher stopped for its deadline is a timeout with the exit code of a timeout, whatever its containers exited with, also when the
    launcher that sent the stop died and a later call, of any kind, finds the task STOPPED."""
    ends: tuple[dict[str, int | None], ...] = ({}, {"gold": 137}, {"gold": 143, "verify": None}, {"gold": 3})
    for exits in ends:
        for how, settle in SETTLES.items():
            for started, requested in ((True, False), (False, False), (True, True), (False, True)):
                rig = Rig()
                stopped_unwatched(rig, exits, started=started)
                if requested:  # by a caller that died before it recorded the end
                    rig.launcher().put("cancel", 1, {"run_id": RUN, "job": "gold"}, reason="cancel")
                settle(rig)
                end = rig.record(1, "end")
                where = f"{how}, ended with {exits}, task recorded: {started}, cancel requested: {requested}"
                require((end["outcome"], end["exit_code"], end["reason"]) == ("timeout", 124, "deadline") and "failure" not in end, f"{where}: {end}")
    rig = Rig()
    stopped_unwatched(rig, {}, started=False)
    rig.ecs.visible_delay = rig.time.now - START_TIME + 100
    launcher = rig.launcher()
    launch = launcher.attach(spec())
    require(launch.claim is not None and launch.arn is None, "the task is not listed yet")
    refuses(LaunchUnavailable, lambda: rig.launcher().cancel(RUN, "gold", 1))
    rig.time.now += 200
    launcher.start(launch)
    require(launch.outcome is not None and launch.outcome.outcome == "timeout", f"a start that finds a cancel request and the stopped task: {launch.outcome}")


def only_the_deadline_stop_of_the_launcher_is_a_timeout() -> None:
    """A stop by somebody else, with a reason that only holds the word, and a task that ended by itself keep the outcome of the task, whoever finds it. So
    does a task with the launcher's reason but another stop code."""
    others = (("maintenance deadline reached", "UserInitiated"), (f"{DEADLINE_STOP}.", "UserInitiated"), ("", "EssentialContainerExited"))
    for reason, stop_code in others:
        for how, settle in SETTLES.items():
            rig = Rig()
            stopped_unwatched(rig, {"gold": 3}, reason, stop_code)
            settle(rig)
            end = rig.record(1, "end")
            wanted = ("cancelled", CANCEL_EXIT) if how == "a cancel" else ("failed", 3)
            require((end["outcome"], end["exit_code"]) == wanted, f"{how}, stopped as {reason!r} ({stop_code}): {end}")


def the_end_that_ecs_recorded_wins_over_a_late_deadline_stop() -> None:
    """The task ends between the read that shows it running past its deadline and the stop for that deadline, so the stop changes nothing. The end record says
    how it ended: by itself, or by the cancel of another caller."""
    ends: tuple[tuple[dict[str, int | None] | None, str, int], ...] = (({}, "succeeded", 0), ({"gold": 3}, "failed", 3), (None, "cancelled", CANCEL_EXIT))
    for exits, outcome, code in ends:
        rig = Rig()
        rig.ecs.hold = True

        def first(operation: str, rig: Rig = rig, exits: dict[str, int | None] | None = exits) -> None:
            if operation != "stop_task":
                return
            rig.ecs.call_hook = None
            (arn,) = rig.task_arns()
            if exits is not None:
                rig.ecs.finish(arn, exits)
                return
            launcher = rig.launcher()
            launcher.put("cancel", 1, {"run_id": RUN, "job": "gold"}, reason="cancel")
            launcher.confirm_stop(arn, "cancel")

        rig.ecs.call_hook = first
        done = rig.launcher().run(spec())
        require((done.outcome, done.exit_code) == (outcome, code), f"the task ended with {exits} just before the stop: {done}")


THIRD_RUN = "silver_abcdef03"


def family_key(run: str, job: str = "gold") -> str:
    return f"{PREFIX}/families/{job}/{run}.json"


def claim_of(rig: Rig, run: str, job: str = "gold") -> bool:
    return f"{PREFIX}/{run}/{job}/claim.json" in rig.bucket.objects


def family_busy_while_a_task_of_the_family_runs() -> None:
    """The host keeps one scratch folder per family, so a run of a family never starts beside a running task of the family's
    host definition. The refusal comes before the claim, so the refused run is not burned and launches once the family is free."""
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    error = refuses(FamilyBusy, lambda: rig.launcher().run(spec(1, run_id=OTHER_RUN)))
    require("has not stopped" in str(error) and "example_job_gold_host_dev" in str(error), f"the refusal names the unstopped task of the family: {error}")
    require(not claim_of(rig, OTHER_RUN) and family_key(OTHER_RUN) not in rig.bucket.objects, "the refused run was claimed or indexed, so it is burned")
    require(rig.ecs.count("run_task") == 1, "a second task of the family was started")
    rig.ecs.hold = False
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn)
    rig.launcher().run(spec())
    done = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(done.ok and claim_of(rig, OTHER_RUN), f"the refused run did not launch once the family was free: {done}")


def stopped_task_found_and_ended() -> None:
    """A claimed launch of the family that has no end record may have a task the records do not show (a lost reply on the started record). When a new run
    of the family meets it, the gate settles it first: it finds the stopped task by identity, judges it with the acceptance judge, records the outcome the task
    had (a passed task is ``succeeded``, never ``cancelled``) and the new run launches. No wait."""
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(family_key(RUN) in rig.bucket.objects and "end" not in rig.events(1), "the claimed launch is not unfinished")
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn)
    rig.ecs.hold = False
    done = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(done.ok and claim_of(rig, OTHER_RUN), f"the new run was not admitted after the stopped task of the unfinished launch was found: {done}")
    ended = rig.record(1, "end")
    require(ended["outcome"] == "succeeded" and ended["task_arn"] in rig.ecs.tasks, "the unfinished launch did not end with the outcome of its task")
    require(f"{PREFIX}/{RUN}/gold/cancel.json" not in rig.bucket.objects, "a task that ended on its own was recorded as cancelled")


def stopped_task_that_failed_ends_failed() -> None:
    """The unfinished launch's task stopped with a failing container: the gate records ``failed`` with the task's exit code, never ``cancelled``, and the new
    run launches. The failed outcome then shows as the training's real result."""
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn, {rig.ecs.tasks[arn]["containers"][0]["name"]: 3})
    rig.ecs.hold = False
    done = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    ended = rig.record(1, "end")
    require(done.ok and ended["outcome"] == "failed" and ended["exit_code"] != 0, "a failed task was not recorded as failed before the new run")
    require(f"{PREFIX}/{RUN}/gold/cancel.json" not in rig.bucket.objects, "a task that failed on its own was recorded as cancelled")


def a_refused_task_lookup_at_the_gate_takes_the_cancel_path() -> None:
    """A launch with no started record whose task stopped, and a gate whose lookup of that task is refused (a denied call, not a temporary one): the gate goes
    on to the cancel of ``auto_settle`` as it does for a temporary failure. The cancel is recorded, the stop is confirmed and the new run is admitted."""
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn)
    rig.ecs.hold = False
    rig.ecs.faults["list_tasks"] = [None, None, client_error("AccessDeniedException", "ListTasks")]
    try:
        fresh: Any = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    except TaskRefused:
        fresh = None
    require(f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects, "the refused lookup skipped the cancel of the unfinished launch")
    require(fresh is not None and fresh.ok and claim_of(rig, OTHER_RUN), "the new run was not admitted after the cancel path settled the launch")
    require(rig.record(1, "end")["outcome"] == "cancelled", "the cancel path did not end the unfinished launch")


def a_refused_task_read_at_the_gate_takes_the_cancel_path() -> None:
    """A launch with a saved task that stopped, and a gate whose first read of that task is refused after a clean family listing: the stop is issued, the cancel
    request is recorded and the new run is admitted, as on the cancel path of a temporary read failure."""
    rig = Rig()
    stopped_saved_launch(rig)
    rig.ecs.hold = False
    rig.ecs.faults["describe_tasks"] = [None, client_error("AccessDeniedException", "DescribeTasks")]
    try:
        fresh: Any = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    except TaskRefused:
        fresh = None
    require(rig.ecs.count("stop_task") >= 1, "the refused read skipped the stop")
    require(f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects, "the refused read skipped the cancel request")
    require(fresh is not None and fresh.ok, "the new run was not admitted after the cancel path settled the launch")
    require(rig.record(1, "end")["outcome"] == "cancelled", "the cancel path did not end the unfinished launch")


def an_explicit_cancel_cut_short_is_settled_as_cancelled() -> None:
    """An explicit cancel stops the task and its end write times out: the cancel request is durable. The next run's gate judges the stopped task, which did not
    pass, and settles the launch as cancelled with the exit code of a cancel, not as the failure that the stop looks like. A retried cancel then returns the
    cancelled outcome."""
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    rig.bucket.put_faults["end.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().cancel(RUN, "gold", 1))
    require(f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects and "end" not in rig.events(1), "the cut short cancel left no durable request or ended")
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    ended = rig.record(1, "end")
    require(fresh.ok and ended["outcome"] == "cancelled" and ended["exit_code"] == CANCEL_EXIT, "the next run did not settle the cancelled launch as cancelled")
    require(rig.launcher().cancel(RUN, "gold", 1).outcome == "cancelled", "a retried cancel did not return the cancelled outcome")


def a_task_that_passed_beside_a_cancel_request_stays_succeeded() -> None:
    """A cancel request exists but the task passed before any stop reached it: the next run's gate records the judged success, not a cancel."""
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    claim = rig.launcher().store.run_record(RUN, "gold", "claim")
    if claim is None:
        raise AssertionError("the launch has no claim")
    rig.launcher().put("cancel", 1, claim, reason="cancel")
    rig.ecs.finish(arn)
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(fresh.ok and rig.record(1, "end")["outcome"] == "succeeded", "a task that passed beside a cancel request was not recorded as succeeded")


def a_task_stopped_by_hand_ends_failed() -> None:
    """A task that was stopped from outside, with no cancel request, is judged as the task it was: the next run's gate records it as failed with the exit
    code of the stop, and no cancel record exists."""
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.adapter.stop(arn, "stopped by hand")
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    ended = rig.record(1, "end")
    require(fresh.ok and ended["outcome"] == "failed" and ended["exit_code"] == 137, "a task stopped by hand was not recorded as failed")
    require(f"{PREFIX}/{RUN}/gold/cancel.json" not in rig.bucket.objects, "a task stopped by hand gained a cancel request")


def open_window_gold(rig: Rig) -> None:
    """A launch whose sender holds the send token with no task and is interrupted inside its send window, as a restarted scheduler leaves it."""
    rig.ecs.faults["run_task"] = [ReadTimeoutError(endpoint_url="https://ecs.invalid")]
    launcher = rig.launcher()
    launch = launcher.attach(spec())
    rig.time.on_sleep = lambda now: (_ for _ in ()).throw(Interrupted())
    with contextlib.suppress(Interrupted):
        launcher.start(launch)
    rig.time.on_sleep = None
    require(
        not gold_tasks(rig) and rig.decision_key() in rig.bucket.objects and "end" not in rig.events(1),
        "the stand-in sender did not hold the send token without a task",
    )


def refused_gate(rig: Rig, run: str = OTHER_RUN) -> BaseException:
    """The new run's launch, refused at the gate with nothing claimed or started."""
    sent = rig.ecs.count("run_task")
    try:
        rig.launcher().run(spec(1, run_id=run))
    except FamilyBusy as busy:
        error: BaseException = busy
    except Exception as other:
        raise AssertionError(f"the gate did not refuse the new run with FamilyBusy, it raised {other!r}") from None
    else:
        raise AssertionError("the gate admitted the new run beside the unfinished launch, and it finished")
    require(not claim_of(rig, run) and family_key(run) not in rig.bucket.objects, "the refused run was claimed or indexed, so it is burned")
    require(rig.ecs.count("run_task") == sent, "a task started beside the unfinished launch")
    return error


def settle_refused_while_the_send_window_is_open() -> None:
    """No task is found and the send window of the unfinished launch is open: a sender may still send, so the new run is refused with the reason. The cancel
    is recorded, so no sender sends after its next check, and the launch has no end record."""
    rig = Rig()
    open_window_gold(rig)
    error = refused_gate(rig)
    require(RUN in str(error) and "was not claimed" in str(error), f"the refusal does not name the launch and that the run was not claimed: {error}")
    require(rig.claim_key() in rig.bucket.objects and f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects, "the cancel request was not recorded")
    require("end" not in rig.events(1), "the launch ended inside its send window")


def settle_refused_while_a_family_task_is_not_stopped() -> None:
    """The send window is over, but a task of the family's host definition does not show STOPPED: the new run is refused, and the settle ends no launch beside
    such a task."""
    rig = Rig()
    unresolved_gold(rig)
    rig.time.now += 700
    rig.ecs.hold = True
    other = rig.adapter.start("gold", "gold_99999999:gold:1", ENVIRONMENT)
    error = refused_gate(rig)
    require(other in str(error) and "end" not in rig.events(1), f"the launch ended beside an unstopped task: {error}")
    refuses(FamilyBusy, lambda: rig.launcher().auto_settle(RUN, "gold"))
    require("end" not in rig.events(1), "the settle ended a launch beside an unstopped task")


def window_and_empty_listing_never_end_an_unknown_send() -> None:
    """A RunTask call may have been sent and no task is found. The send window being over and an empty family listing prove nothing (a task can be hidden
    by ECS's listing delay, and a request can still be in flight), so the gate refuses every new run, at any age, records no end and starts nothing."""
    rig = Rig()
    open_window_gold(rig)
    for elapsed in (700, 7200, 86400):
        rig.time.now += elapsed
        error = refused_gate(rig)
        require(RUN in str(error) and "was not claimed" in str(error), f"after {elapsed} s the refusal does not name the launch: {error}")
        require("end" not in rig.events(1), f"after {elapsed} s the window and an empty listing ended the launch")
    require(rig.ecs.count("stop_task") == 0 and not gold_tasks(rig), "nothing was stopped or started")


def settle_is_idempotent_when_the_task_is_found() -> None:
    """A second settle of an ended launch returns the recorded outcome and writes nothing."""
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn)
    rig.ecs.hold = False
    first = rig.launcher().auto_settle(RUN, "gold")
    require(first.outcome == "succeeded" and first.task_arn in rig.ecs.tasks, "the settle did not end the launch with the outcome of its found task")
    stored = dict(rig.bucket.objects)
    second = rig.launcher().auto_settle(RUN, "gold")
    require(second == first and dict(rig.bucket.objects) == stored, f"a repeated settle changed the records or the outcome: {second}")
    require(
        rig.launcher().run(spec(1, run_id=OTHER_RUN)).ok
        and dict(rig.bucket.objects)[f"{PREFIX}/{RUN}/gold/01/end.json"] == stored[f"{PREFIX}/{RUN}/gold/01/end.json"],
        "a new launch changed the settled records",
    )


def two_new_launches_settle_at_most_once() -> None:
    """Two new runs of the family meet the same unfinished launch, whose task is found. The second starts its gate while the first writes the end record: the
    end record is write-once, so one end stands, the other caller reads it, and both gates pass."""
    rig = Rig()
    rig.ecs.hold = True
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    for arn in gold_tasks(rig):
        rig.ecs.finish(arn)
    rig.ecs.hold = False
    end_key = f"{PREFIX}/{RUN}/gold/01/end.json"
    seen: dict[str, Any] = {}

    def second_gate_runs_first(key: str) -> None:
        if key == end_key and "second" not in seen:
            rig.bucket.write_hook = None
            rig.launcher().require_family_free(spec(1, run_id=THIRD_RUN))
            seen["second"] = True
            seen["written"] = dict(json.loads(rig.bucket.objects[end_key]))

    rig.bucket.write_hook = second_gate_runs_first
    first = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(first.ok and "second" in seen, f"the first new run was not admitted, or the second gate never ran: {first}")
    ends = [key for key in rig.bucket.objects if key.startswith(f"{PREFIX}/{RUN}/gold/") and key.endswith("/end.json")]
    require(ends == [end_key] and json.loads(rig.bucket.objects[end_key]) == seen["written"], f"the launch was settled more than once: {ends}")
    require(
        not any(key.startswith(f"{PREFIX}/{RUN}/gold/") and key.endswith("cancel.json") for key in rig.bucket.objects),
        "a task that ended on its own was cancelled",
    )
    third = rig.launcher().run(spec(1, run_id=THIRD_RUN))
    require(third.ok, f"the second new run was not admitted after the first finished: {third}")


def hidden_task_never_admits_a_new_run() -> None:
    """The stale-listing fixture followed by a new run: the first launch's started record is lost and ECS lists none of the family's tasks for 720 s. At
    700 s the new run is refused, the old task is neither closed nor doubled. Once ECS lists the task the gate names it, and after it stops the launch ends
    with it and the new run follows."""
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.visible_delay = 720.0
    rig.bucket.put_faults["started.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    old = gold_tasks(rig)[0]
    rig.time.now += 700
    refused_gate(rig)
    active = [arn for arn in gold_tasks(rig) if rig.ecs.tasks[arn]["lastStatus"] != "STOPPED"]
    require(
        active == [old] and "end" not in rig.events(1) and rig.ecs.count("stop_task") == 0, f"the old launch was closed or a second task is active: {active}"
    )
    rig.time.now += 100
    listed = refused_gate(rig)
    require(old in str(listed) and "end" not in rig.events(1), f"once ECS lists the task the gate names it and still waits for it to stop: {listed}")
    rig.ecs.finish(old)
    rig.ecs.hold, rig.ecs.visible_delay = False, 0.0
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    ended = rig.record(1, "end")
    require(fresh.ok and ended["outcome"] == "succeeded" and ended["task_arn"] == old, "the stopped task was not found and judged before the new run")


def names_the_blocking_launch(rig: Rig, error: BaseException, arn: str) -> None:
    """The refusal carries what an operator needs to find the old launch: its run, job and attempt, the saved task ARN and the task identity."""
    tag = rig.adapter.identity(f"{RUN}:gold:1")
    missing = [part for part in (RUN, "gold", "attempt 1", arn, tag) if part not in str(error)]
    require(not missing, f"the refusal does not name {missing}: {error}")


def saved_task_that_ecs_forgot_blocks_the_gate_with_its_identity() -> None:
    """A launch saved its started record and its sender died. The task stopped and ECS no longer describes it (3,601 s after STOPPED, a boundary the service
    permits). The stop cannot be confirmed, so no end record is written, and the gate refuses every new run, at any age, with the launch's identity."""
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.finish(arn)
    rig.ecs.purge_after = 3600.0
    rig.time.now += 3601
    for elapsed in (0, 24 * 3600):
        rig.time.now += elapsed
        error = refused_gate(rig)
        names_the_blocking_launch(rig, error, arn)
        require("end" not in rig.events(1) and rig.events(1) == ["intent", "started"], f"a launch with a task ECS forgot was closed: {rig.events(1)}")


def saved_task_with_an_endless_listing_delay_blocks_the_gate_with_its_identity() -> None:
    """A launch saved its started record and its sender died. ECS never describes the task, so its stop is never confirmed: the gate refuses every new run,
    at any age, with the launch's identity, and writes no end record."""
    rig = Rig()
    rig.ecs.hold = True
    rig.ecs.visible_delay = float("inf")
    arn = die_while_running(rig, spec())
    for elapsed in (700, 24 * 3600):
        rig.time.now += elapsed
        error = refused_gate(rig)
        names_the_blocking_launch(rig, error, arn)
        require("end" not in rig.events(1) and rig.ecs.count("stop_task") >= 1, f"the launch was closed without a confirmed stop: {rig.events(1)}")


def temporary_record_failure_at_the_gate(kind: str) -> None:
    """A record-store failure while the gate settles an unfinished launch is temporary: the refusal keeps the old launch's identity, says it may be temporary
    and names no cancel or stop state that did not happen, the new run is neither claimed nor does the old launch end, and the same call succeeds once the
    store answers. A task that stopped is judged and its end record written (``end_write_timeout``, outcome ``succeeded``). The cancel record belongs to a
    launch whose task still runs, which a direct settle cancels (``cancel_write_*``, outcome ``cancelled``)."""
    rig = Rig()
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    judged = kind == "end_write_timeout"
    if judged:
        rig.ecs.finish(arn)
    suffix = "end.json" if judged else "cancel.json"
    fault: Exception = client_error("SlowDown", "PutObject") if kind == "cancel_write_throttle" else ReadTimeoutError(endpoint_url="https://s3.invalid")
    rig.bucket.put_faults[suffix] = [fault]

    def settle() -> Any:
        return rig.launcher().run(spec(1, run_id=OTHER_RUN)) if judged else rig.launcher().auto_settle(RUN, "gold")

    try:
        settle()
    except FamilyBusy as busy:
        raise AssertionError(f"{kind}: a temporary record failure was reported as a family refusal: {busy}") from None
    except LaunchUnavailable as error:
        text = str(error)
    else:
        raise AssertionError(f"{kind}: the injected record failure did not reach the caller")
    named = all(part in text for part in (RUN, "gold", "attempt 1", arn, rig.adapter.identity(f"{RUN}:gold:1"), "temporary"))
    require(named, f"{kind}: the refusal does not name the run, job, attempt, task, identity and the retry")
    require("could not be confirmed" not in text, f"{kind}: the refusal blames the stop of a task that is not in doubt")
    cancelled = f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects
    require(cancelled or "cancel is recorded" not in text, f"{kind}: the refusal claims a cancel that was never recorded")
    require("end" not in rig.events(1) and not claim_of(rig, OTHER_RUN), f"{kind}: a failed recovery ended the launch or claimed the new run")
    rig.ecs.hold = False
    settled = settle()
    wanted = "succeeded" if judged else "cancelled"
    require(
        rig.record(1, "end")["outcome"] == wanted and (judged and settled.ok or not judged), f"{kind}: the same call did not settle the old launch as {wanted}"
    )


def cancel_write_timeout_is_temporary_at_a_direct_settle() -> None:
    temporary_record_failure_at_the_gate("cancel_write_timeout")


def cancel_write_throttle_is_temporary_at_a_direct_settle() -> None:
    temporary_record_failure_at_the_gate("cancel_write_throttle")


def end_write_timeout_is_temporary_at_the_gate() -> None:
    temporary_record_failure_at_the_gate("end_write_timeout")


def one_read_timeout(rig: Rig, matches: Callable[[str], bool]) -> None:
    """Make the first read of a record key that ``matches`` time out, once."""

    def timeout(key: str) -> None:
        if matches(key):
            rig.bucket.read_hook = None
            raise ReadTimeoutError(endpoint_url="https://s3.invalid")

    rig.bucket.read_hook = timeout


def stopped_saved_launch(rig: Rig) -> str:
    """A launch with a saved started record whose sender died and whose task stopped."""
    rig.ecs.hold = True
    arn = die_while_running(rig, spec())
    rig.ecs.finish(arn)
    return arn


def started_read_timeout_inside_the_settle_keeps_the_identity() -> None:
    """The gate has read the old launch's records and a later read of its saved task record, inside the settle, times out once: the refusal still names the old
    launch with its saved task, says it may be temporary, ends nothing, and the same call then settles the launch and launches the run."""
    rig = Rig()
    arn = stopped_saved_launch(rig)
    reads: list[str] = []

    def second_started_read(key: str) -> None:
        if key == rig.key(1, "started"):
            reads.append(key)
            if len(reads) == 2:
                rig.bucket.read_hook = None
                raise ReadTimeoutError(endpoint_url="https://s3.invalid")

    rig.bucket.read_hook = second_started_read
    try:
        rig.launcher().run(spec(1, run_id=OTHER_RUN))
    except FamilyBusy as busy:
        raise AssertionError(f"a temporary record read was reported as a family refusal: {busy}") from None
    except LaunchUnavailable as error:
        text = str(error)
    else:
        raise AssertionError("the injected read failure did not reach the caller")
    missing = [part for part in (RUN, "gold", "attempt 1", arn, rig.adapter.identity(f"{RUN}:gold:1"), "temporary") if part not in text]
    require(not missing, f"the refusal does not name {missing}: {text}")
    require("end" not in rig.events(1) and not claim_of(rig, OTHER_RUN), "a failed read ended the launch or claimed the new run")
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(fresh.ok and rig.record(1, "end")["outcome"] == "succeeded", "the same call did not settle the old launch and launch the run")


def claim_read_timeout_of_a_direct_settle_names_the_launch() -> None:
    """A direct settle whose first read fails has no attempt to name, but it names the run and job and says the failure may be temporary."""
    rig = Rig()
    stopped_saved_launch(rig)
    one_read_timeout(rig, lambda key: key == rig.claim_key())
    error = refuses(LaunchUnavailable, lambda: rig.launcher().auto_settle(RUN, "gold"))
    text = str(error)
    require(RUN in text and "gold" in text and "temporary" in text, f"the refusal does not name the launch and the retry: {text}")
    require("end" not in rig.events(1), "a failed read ended the launch")


def event_read_timeout_inside_the_handler_keeps_the_identity() -> None:
    """ECS forgot the saved task, so the stop cannot be confirmed, and the diagnostic read of the old launch's records then times out once: the refusal still
    names the old launch and says it may be temporary."""
    rig = Rig()
    stopped_saved_launch(rig)
    rig.ecs.purge_after = 3600.0
    rig.time.now += 3601

    def arm_after_the_stop(operation: str) -> None:
        if operation == "stop_task":
            rig.ecs.call_hook = None
            one_read_timeout(rig, lambda key: key == rig.key(1, "intent"))

    rig.ecs.call_hook = arm_after_the_stop
    try:
        rig.launcher().run(spec(1, run_id=OTHER_RUN))
    except FamilyBusy as busy:
        raise AssertionError(f"a temporary record read was reported as a family refusal: {busy}") from None
    except LaunchUnavailable as error:
        text = str(error)
    else:
        raise AssertionError("the injected read failure did not reach the caller")
    missing = [part for part in (RUN, "gold", "attempt 1", rig.adapter.identity(f"{RUN}:gold:1"), "temporary") if part not in text]
    require(not missing, f"the refusal does not name {missing}: {text}")
    require("end" not in rig.events(1) and not claim_of(rig, OTHER_RUN), "a failed read ended the launch or claimed the new run")


def end_readback_timeout_does_not_deny_a_written_end() -> None:
    """The end record is written after the stop is confirmed and its read back times out once. The message must not say that the launch has no end record or
    that nothing was ended, and the same call then reads the end and launches the run."""
    rig = Rig()
    stopped_saved_launch(rig)
    end_key = rig.key(1, "end")
    one_read_timeout(rig, lambda key: key == end_key and key in rig.bucket.objects)
    try:
        rig.launcher().run(spec(1, run_id=OTHER_RUN))
    except LaunchUnavailable as error:
        text = str(error)
    else:
        raise AssertionError("the injected read failure did not reach the caller")
    require("end" in rig.events(1), "the end record was not written before the readback failed")
    require("has no end record" not in text and "Nothing was ended" not in text, f"the message denies the end record that exists: {text}")
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(fresh.ok and rig.record(1, "end")["outcome"] == "succeeded", "the same call did not read the end and launch the run")


def late_send_never_admits_a_new_run() -> None:
    """A sender passes its guard at 599 s and its RunTask request is in flight when the window ends at 600 s. At 601 s a new run's gate is refused and the old
    launch is not closed. The request then creates its task and the sender crashes before the started record: the gate names that task and waits until ECS shows
    it STOPPED, then the gate finds the task by identity, judges it, records the end, and only then the new run launches."""
    rig = Rig()
    rig.ecs.hold = True
    seen: dict[str, Any] = {}

    def discovery_near_window_end(operation: str) -> None:
        if operation == "list_tasks" and "startedBy" in rig.ecs.calls[-1][1]:
            rig.ecs.call_hook = None
            rig.time.now += 599

    def crash_after_acceptance(phase: str) -> None:
        if phase == "after":
            raise Interrupted()

    def send_lands_after_the_gate(phase: str) -> None:
        if phase != "before":
            return
        rig.ecs.run_task_hook = None
        rig.time.now += 2
        try:
            rig.launcher().run(spec(1, run_id=OTHER_RUN))
        except FamilyBusy as error:
            seen["gate"] = str(error)
        seen["events"] = rig.events(1)
        rig.ecs.run_task_hook = crash_after_acceptance

    rig.ecs.run_task_hook = send_lands_after_the_gate
    rig.ecs.call_hook = discovery_near_window_end
    refuses(Interrupted, lambda: rig.launcher().run(spec()))
    rig.ecs.run_task_hook = None
    require("gate" in seen and "end" not in seen["events"], f"a new run was admitted, or the launch was closed, while the send was in flight: {seen}")
    active = [arn for arn in gold_tasks(rig) if rig.ecs.tasks[arn]["lastStatus"] != "STOPPED"]
    require(len(active) == 1 and "started" not in rig.events(1), f"the in-flight send did not leave exactly one task without a started record: {active}")
    listed = refused_gate(rig)
    require(active[0] in str(listed) and "end" not in rig.events(1), f"the task that landed in flight is not named by the gate: {listed}")
    rig.ecs.finish(active[0])
    rig.ecs.hold = False
    fresh = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(
        fresh.ok and rig.record(1, "end")["outcome"] == "succeeded" and rig.record(1, "end")["task_arn"] == active[0],
        "the task was not found and judged before the new run",
    )


def family_gate_reads_or_refuses() -> None:
    """A gate that cannot read the cloud or the index never reads as free: the run is refused unclaimed."""
    rig = Rig()
    rig.ecs.faults["list_tasks"] = [client_error("ThrottlingException", "ListTasks")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 0, "a run started without reading the family's tasks")
    rig = Rig()
    rig.bucket.faults["list_objects_v2"] = [client_error("SlowDown", "ListObjectsV2")]
    refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 0, "a run started without reading the family index")
    rig = Rig()
    rig.bucket.faults["list_objects_v2"] = [client_error("AccessDenied", "ListObjectsV2")]
    refuses(LaunchRefused, lambda: rig.launcher().run(spec()))
    require(not claim_of(rig, RUN), "a run started on a family index it may not list")


def family_gate_spares_other_families_and_its_own_run() -> None:
    """Another family's running task never closes this family, and a retry of a claimed run settles its own launch instead of meeting its own index."""
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(
        rig,
        spec(
            job="drift",
            environment={"drift": {"RUN_ID": RUN}},
            acceptance=(),
            log_container="drift",
            log_prefix="drift",
            need=Resources(cpu_units=512, memory_mib=1024, scratch_bytes=1),
        ),
    )
    launcher = rig.launcher()
    launch = launcher.attach(spec())
    launcher.start(launch)
    require(launch.arn is not None and claim_of(rig, RUN), "a running drift task closed the gold family")
    again = rig.launcher()
    repeat = again.attach(spec(2))
    again.start(repeat)
    require(repeat.arn == launch.arn and rig.ecs.count("run_task") == 2, "a retry of the same run met its own index instead of joining its task")
    require(
        sorted(key for key in rig.bucket.objects if "/families/" in key) == sorted([family_key(RUN), family_key(RUN, "drift")]),
        "the index is not one key per run",
    )
    require(json.loads(rig.bucket.objects[family_key(RUN)])["attempt"] == 1, "the index does not name the claimed attempt")
    require(not claim_of(rig, THIRD_RUN), "a run that was never asked for was claimed")


def family_busy_while_a_task_of_the_family_is_stopping() -> None:
    """A stopping task (desired status STOPPED, containers still running) still writes to the family's scratch folder, so the gate admits a new run only
    when every listed task of the family's host definition shows last status STOPPED. The task here was not started by the launcher,
    so only the cloud shows it."""
    rig = Rig()
    rig.ecs.stop_lag = 3
    arn = rig.adapter.start("gold", "gold_99999999:gold:1", ENVIRONMENT)
    rig.ecs.stop_task(cluster=CLUSTER, task=arn, reason="owner stop")
    require(rig.ecs.tasks[arn]["desiredStatus"] == "STOPPED" and rig.ecs.tasks[arn]["lastStatus"] != "STOPPED", "the stand-in task is not stopping")
    error = refuses(FamilyBusy, lambda: rig.launcher().run(spec()))
    require(arn in str(error) and "has not stopped" in str(error), f"the refusal does not name the stopping task: {error}")
    require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 1, "a run was claimed or started beside a stopping task of its family")
    while rig.ecs.tasks[arn]["lastStatus"] != "STOPPED":
        rig.ecs.describe_tasks(cluster=CLUSTER, tasks=[arn])
    done = rig.launcher().run(spec())
    require(done.ok, f"the run did not launch once the stopping task showed STOPPED: {done}")


def family_index_write_with_a_lost_reply() -> None:
    """The family index write can lose its reply; the store then reads the entry back, and one that is no index entry of this run refuses the claim."""
    rig = Rig()
    rig.bucket.lose_reply_once = True
    done = rig.launcher().run(spec())
    require(done.ok and family_key(RUN) in rig.bucket.objects, f"a lost reply of the index write stopped the launch: {done}")
    rig = Rig()
    rig.bucket.objects[family_key(RUN)] = b'{"event": "family"}'
    rig.bucket.faults["put_object"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    error = refuses(LaunchError, lambda: rig.launcher().run(spec()))
    require(family_key(RUN) in str(error) and not claim_of(rig, RUN), f"a malformed index entry was accepted or the run was claimed: {error}")


LEGACY_RUN = "20261111T224035Z-3f1a9c7d"


def legacy_history(rig: Rig, run: str = LEGACY_RUN, ended: bool = True, send_token: bool = False) -> None:
    """The records of an earlier gold run under the stamp run ID of before the run ID redesign, as the live family index holds them."""
    base = {"schema_version": 1, "job": "gold", "run_id": run, "attempt": 1, "at": iso(START_TIME)}
    claim = {**base, "event": "claim", "bound": BOUND, "deadline_seconds": 3600, "acceptance": ["verify"], "need": asdict(NEED)}
    records = {family_key(run): {**base, "event": "family"}, f"{PREFIX}/{run}/gold/claim.json": claim}
    if ended:
        records[f"{PREFIX}/{run}/gold/01/end.json"] = {**base, "event": "end", "outcome": "succeeded", "exit_code": 0, "reason": "", "task_arn": "arn:stand-in"}
    if send_token:
        records[f"{PREFIX}/{run}/gold/decision.json"] = {**base, "event": "decision", "decision": "send", "holder": "earlier-process"}
    rig.bucket.objects |= {key: json.dumps(record, sort_keys=True).encode() for key, record in records.items()}


def legacy_run_ids_in_the_family_index_are_history() -> None:
    """The live family index holds runs of the stamp form (``20261111T224035Z-3f1a9c7d``) that ended before the run ID redesign. They are history to read: a
    new run of the family launches beside them, and their records are not written again."""
    rig = Rig()
    legacy_history(rig)
    history = dict(rig.bucket.objects)
    done = rig.launcher().run(spec())
    require(done.ok and claim_of(rig, RUN), f"an ended run of the stamp form in the family index refused the launch: {done}")
    require(all(rig.bucket.objects[key] == value for key, value in history.items()), "a launch changed the records of the historical run")
    require(
        sorted(key for key in rig.bucket.objects if "/families/" in key) == sorted([family_key(LEGACY_RUN), family_key(RUN)]),
        "the index is not one key per run",
    )


def legacy_history_that_cannot_be_read_still_refuses() -> None:
    """A listed historical run whose records cannot be read refuses with the reason, and the new run is not claimed."""
    rig = Rig()
    legacy_history(rig)
    rig.bucket.objects[f"{PREFIX}/{LEGACY_RUN}/gold/claim.json"] = b"not json"
    error = refuses(LaunchError, lambda: rig.launcher().run(spec()))
    require(LEGACY_RUN in str(error) and "is not JSON" in str(error), f"the refusal does not name the unreadable historical claim: {error}")
    require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 0, "a run launched on a historical claim it could not read")
    rig = Rig()
    legacy_history(rig)
    denied = f"{PREFIX}/{LEGACY_RUN}/gold/claim.json"
    rig.bucket.deny_keys.add(denied)
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec()))
    require(denied in str(error) and "AccessDenied" in str(error), f"the refusal does not name the denied historical claim and its code: {error}")
    require(
        not claim_of(rig, RUN) and family_key(RUN) not in rig.bucket.objects and rig.ecs.count("run_task") == 0,
        f"a run launched on history it may not read: {error}",
    )


def legacy_launch_without_an_end_blocks_the_family() -> None:
    """A historical launch that may have sent a task and has no end record is not skipped for its form: the gate settles it as for any run and refuses with
    its reason while no task of it is found."""
    rig = Rig()
    legacy_history(rig, ended=False, send_token=True)
    error = refuses(FamilyBusy, lambda: rig.launcher().run(spec()))
    require(LEGACY_RUN in str(error) and "was not claimed" in str(error), f"the refusal does not name the historical launch: {error}")
    require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 0, "a run launched beside a historical launch that may be live")


def family_index_keys_of_neither_form_refuse() -> None:
    """Only the redesigned run ID form and the stamp form of before it are listed history: any other key stops the launch, whatever else the index holds."""
    for name in (
        "20261111T224035Z-3f1a9c7",
        "20261111T224035Z-3F1A9C7D",
        "20261111T224035-3f1a9c7d",
        "x20261111T224035Z-3f1a9c7d",
        "20261111T224035Z-3f1a9c7d0",
        "gold_abcdef0",
        "gold_abcdef01x",
        "silver-abcdef01",
        "not-a-run",
        "",
    ):
        rig = Rig()
        legacy_history(rig)
        rig.bucket.objects[family_key(name)] = b"{}"
        error = refuses(LaunchRefused, partial(rig.launcher().run, spec()))
        require("unexpected key" in str(error) and family_key(name) in str(error), f"the key {name!r} was not refused by its key: {error}")
        require(not claim_of(rig, RUN) and rig.ecs.count("run_task") == 0, f"a run launched with the key {name!r} in the family index")


def stamp_form_launch_never_starts_below_attach() -> None:
    """``attach`` is not the only way in: a launch of a stamp-form run that reaches ``start`` or ``admit`` directly is refused before its first record, its
    family index entry or any call of the cloud, and the gate settles no other run for it."""
    for step in ("start", "admit"):
        rig = Rig()
        legacy_history(rig, ended=False)
        before = dict(rig.bucket.objects)
        launcher = rig.launcher()
        launch = Launch(spec(run_id=LEGACY_RUN))
        refuses(LaunchRefused, partial(getattr(launcher, step), launch))
        require(rig.bucket.objects == before and rig.ecs.count("run_task") == 0, f"{step} wrote a record or started a task for a stamp-form run")
        require(not rig.ecs.calls, f"{step} called the cloud for a stamp-form run: {rig.ecs.calls[:2]}")


def stamp_form_run_never_claims() -> None:
    """The stamp form is history only: a new launch with a stamp run ID is refused as a malformed request, before any record or cloud call."""
    rig = Rig()
    error = refuses(LaunchRefused, lambda: rig.launcher().run(spec(run_id=LEGACY_RUN)))
    require("run_id" in str(error), f"the refusal does not name the run ID: {error}")
    require(not rig.ecs.calls and not rig.bucket.calls and not rig.bucket.objects, "a stamp-form run reached the cloud or wrote a record")


def unresolved_gold(rig: Rig) -> None:
    """A launch whose every RunTask call lost its reply before ECS created anything: the send token is held, no task exists, and the launch stays
    unresolved after its window."""
    rig.ecs.faults["run_task"] = [ReadTimeoutError(endpoint_url="https://ecs.invalid")] * 200
    error = refuses(LaunchUnavailable, lambda: rig.launcher().run(spec()))
    require(
        "next launch of the family settles it" in str(error) and "owner" not in str(error), f"the unresolved launch does not name the automatic settle: {error}"
    )
    rig.ecs.faults["run_task"] = []
    require(not gold_tasks(rig) and "end" not in rig.events(1), "the stand-in launch is not unresolved")


LATE = FIT_WAIT_SECONDS + SETTLE_MARGIN_SECONDS + 1  # seconds after the claim at which no request that passed its guard can still be in flight
FAMILIES = frozenset({"gold", "drift"})


def host_proof(rig: Rig, **changes: Any) -> HostStopProof:
    """What the host session read just now: the group at 0 with no instance, no ACTIVE container instance (read after the group) and no unstopped task."""
    now = rig.time.now
    base = HostStopProof(
        desired_capacity=0,
        group_instances=0,
        group_read_at=now,
        active_container_instances=0,
        instances_read_at=now + 1,
        tasks_read_at=now + 1,
        busy_jobs=frozenset(),
    )
    return replace(base, **changes)


def settler(rig: Rig, reread: Callable[[], HostStopProof | None] | None = None, shift: float = 0.0) -> HostStopSettler:
    """A settler whose fresh proof, read again just before an end write, is a proof of the host as it is now unless ``reread`` says otherwise."""
    clock = rig.time.clock()
    clock.wall = lambda: rig.time.now + shift
    return HostStopSettler(S3LaunchStore(rig.bucket, BUCKET, PREFIX), clock, FAMILIES, reread or (lambda: host_proof(rig)))


def settle_gold(rig: Rig, proof: HostStopProof) -> list[Any]:
    return list(settler(rig).settle_family("gold", proof))


def host_stop_settles_a_saved_task_that_ecs_forgot() -> None:
    """The launch whose saved task ECS no longer describes stays unresolved at the gate, and a host stop that verifies no
    instance settles it as cancelled, once, so the next launch of the family is admitted."""
    rig = Rig()
    arn = stopped_saved_launch(rig)
    rig.ecs.purge_after = 3600.0
    rig.time.now += 3601
    error = refused_gate(rig)
    require("host stop" in str(error), f"the refusal does not tell that a host stop settles the launch: {error}")
    results = settle_gold(rig, host_proof(rig))
    require(len(results) == 1 and results[0].status == "settled", f"the stale launch was not settled: {results}")
    require(
        (results[0].run_id, results[0].job, results[0].attempt, results[0].saved_task) == (RUN, "gold", 1, arn),
        f"the result does not name the launch: {results}",
    )
    end = rig.record(1, "end")
    require(end["outcome"] == "cancelled" and end["task_arn"] == arn and "host" in end["reason"], f"the end record is wrong: {end}")
    require("in flight" not in end["reason"] and "no RunTask" not in end["reason"], f"the end reason claims what the proof does not show: {end['reason']}")
    cancel = json.loads(rig.bucket.objects[f"{PREFIX}/{RUN}/gold/cancel.json"])
    require(cancel["event"] == "cancel", f"the cancel record is wrong: {cancel}")  # the gate's refusal wrote one first; a cancel already there stands
    refuses(SendWithheld, lambda: rig.launcher().guard(RUN, "gold", rig.time.now + 3600))  # a sender that gets a late reply sees the cancel at its next check
    writes = rig.bucket.count("put_object")
    require(settle_gold(rig, host_proof(rig)) == [] and rig.bucket.count("put_object") == writes, "a second settle wrote or reported something")
    rig.ecs.hold = False
    done = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(done.ok and claim_of(rig, OTHER_RUN), f"the next launch of the family was not admitted: {done}")


def host_stop_settles_an_unknown_send_after_the_window_and_margin() -> None:
    """A launch that holds the send token with no task is cancelled by the host stop only when its claim is older than the send window plus the margin: a
    request that passed its guard cannot be in flight any more."""
    rig = Rig()
    open_window_gold(rig)
    for elapsed in (600, 1199):
        rig.time.now = START_TIME + elapsed
        results = settle_gold(rig, host_proof(rig))
        require(len(results) == 1 and results[0].status == "unresolved", f"after {elapsed} s the launch was not left unresolved: {results}")
        require("end" not in rig.events(1) and results[0].saved_task == "", f"after {elapsed} s an end was recorded: {rig.events(1)}")
        require(f"{int(FIT_WAIT_SECONDS + SETTLE_MARGIN_SECONDS)}" in results[0].reason, f"the reason does not give the needed age: {results[0].reason}")
    rig.time.now = START_TIME + LATE
    results = settle_gold(rig, host_proof(rig))
    require(len(results) == 1 and results[0].status == "settled", f"the retry after the margin did not settle it: {results}")
    end = rig.record(1, "end")
    require(end["outcome"] == "cancelled" and end["task_arn"] == "", f"the end record is wrong: {end}")
    require(
        json.loads(rig.bucket.objects[f"{PREFIX}/{RUN}/gold/cancel.json"])["reason"] == end["reason"], "the cancel request does not carry the host stop reason"
    )
    done = rig.launcher().run(spec(1, run_id=OTHER_RUN))
    require(done.ok, f"the next launch of the family was not admitted: {done}")


def host_stop_needs_every_part_of_the_proof() -> None:
    """A group with capacity, an ACTIVE container instance, a container instance listing read before the group, an unstopped task of the family and an old
    proof each leave the launch unresolved with no end record. A task of another family does not."""
    rig = Rig()
    open_window_gold(rig)
    rig.time.now = START_TIME + LATE
    now = rig.time.now
    weak = {
        "group has an instance": host_proof(rig, group_instances=1),
        "group wants capacity": host_proof(rig, desired_capacity=1),
        "container instance is ACTIVE": host_proof(rig, active_container_instances=1),
        "instances read before the group": host_proof(rig, instances_read_at=now - 1),
        "a task of the family is not stopped": host_proof(rig, busy_jobs=frozenset({"gold"})),
    }
    for label, proof in weak.items():
        results = settle_gold(rig, proof)
        require(len(results) == 1 and results[0].status == "unresolved", f"{label}: the launch was not left unresolved: {results}")
        require("end" not in rig.events(1), f"{label}: an end was recorded")
    read = host_proof(rig)
    rig.time.now += 3600
    results = settle_gold(rig, read)
    require(len(results) == 1 and results[0].status == "unresolved" and "ago" in results[0].reason, f"an expired proof settled the launch: {results}")
    require("end" not in rig.events(1), "an end was recorded on an expired proof")
    rig.time.now -= 3600
    results = settle_gold(rig, host_proof(rig, busy_jobs=frozenset({"drift"})))
    require(len(results) == 1 and results[0].status == "settled", f"a task of another family held the launch: {results}")


def host_stop_never_changes_an_ended_launch() -> None:
    """A launch with an end record is never touched, and two settles that read the launch before either wrote read the one end record."""
    rig = Rig()
    rig.launcher().run(spec())
    ended = dict(rig.bucket.objects)
    rig.time.now += 7200
    require(settle_gold(rig, host_proof(rig)) == [] and rig.bucket.objects == ended, "an ended launch was settled or changed")
    other = Rig()
    open_window_gold(other)
    other.time.now = START_TIME + LATE
    claim = other.bucket.objects[other.claim_key()]
    first, second = settler(other), settler(other, shift=5.0)  # the second one's end record would carry another time
    proof = host_proof(other)
    stale: dict[str, dict[str, Any]] = {}
    one = first.settle_launch(json.loads(claim), stale, proof)
    two = second.settle_launch(json.loads(claim), stale, proof)
    ends = [key for key in other.bucket.objects if key.endswith("/end.json")]
    require(len(ends) == 1 and one.status == "settled" and two.status == "settled", f"two settles did not read one end record: {ends} {one} {two}")
    require(two.ended_at == one.ended_at == other.record(1, "end")["at"], f"the second settle reported its own record, not the standing one: {one} {two}")


def host_stop_ended_by_another_is_reported_as_theirs() -> None:
    """An end record that stands from another caller (a success, or an operator's cancel) is reported with its own outcome and reason, never as a host
    stop cancel, and it is not changed."""
    ends: tuple[tuple[str, dict[str, Any]], ...] = (
        ("a success", {"outcome": "succeeded", "exit_code": 0, "reason": "done", "task_arn": "task-x"}),
        ("an operator cancel", {"outcome": "cancelled", "exit_code": 143, "reason": "cancel", "task_arn": ""}),
    )
    for label, end in ends:
        rig = Rig()
        open_window_gold(rig)
        rig.time.now = START_TIME + LATE
        claim = json.loads(rig.bucket.objects[rig.claim_key()])
        rig.bucket.objects[rig.key(1, "end")] = json.dumps(
            {"schema_version": 1, "event": "end", "run_id": RUN, "job": "gold", "attempt": 1, "at": iso(START_TIME), **end}
        ).encode()
        before = rig.bucket.objects[rig.key(1, "end")]
        result = settler(rig).settle_launch(claim, {}, host_proof(rig))
        require(result.status == "ended_by_other" and end["reason"] in result.reason and end["outcome"] in result.reason, f"{label}: reported as {result}")
        require(rig.bucket.objects[rig.key(1, "end")] == before, f"{label}: the standing end record was changed")


def host_stop_revalidates_the_host_before_every_end_write() -> None:
    """The proof is read once, and the scan of the records takes time: a host that comes up before the end write, a container instance, a task of the
    family or a proof that has aged each stop the write, and nothing is recorded."""
    rig = Rig()
    open_window_gold(rig)
    rig.time.now = START_TIME + LATE
    now = rig.time.now
    changed = {
        "the group wants capacity": host_proof(rig, desired_capacity=1),
        "the group has an instance": host_proof(rig, group_instances=1),
        "a container instance is ACTIVE": host_proof(rig, active_container_instances=1),
        "a task of the family is not stopped": host_proof(rig, busy_jobs=frozenset({"gold"})),
        "the fresh proof was read long ago": host_proof(rig, group_read_at=now - 3600, instances_read_at=now - 3599, tasks_read_at=now - 3599),
    }
    writes = rig.bucket.count("put_object")
    for label, fresh in changed.items():
        results = settle_gold_with(rig, host_proof(rig), partial(returns, fresh))
        require(len(results) == 1 and results[0].status == "unresolved", f"{label}: the launch was not left unresolved: {results}")
        require(rig.bucket.count("put_object") == writes and "end" not in rig.events(1), f"{label}: a record was written")
    results = settle_gold_with(rig, host_proof(rig), lambda: None)
    require(len(results) == 1 and results[0].status == "unresolved" and rig.bucket.count("put_object") == writes, f"a host that shows capacity: {results}")
    results = settle_gold_with(rig, host_proof(rig), lambda: host_proof(rig))
    require(len(results) == 1 and results[0].status == "settled", f"the quiet host did not settle: {results}")


def host_stop_writes_the_cancel_before_the_end() -> None:
    """The durable cancel request is in the store when the first end write starts, so a sender with a late reply sees it before the end is visible."""
    rig = Rig()
    open_window_gold(rig)
    rig.time.now = START_TIME + LATE
    seen: list[tuple[str, bool]] = []

    def watch(key: str) -> None:
        seen.append((key.rsplit("/", 1)[-1], f"{PREFIX}/{RUN}/gold/cancel.json" in rig.bucket.objects))

    rig.bucket.write_hook = watch
    results = settle_gold(rig, host_proof(rig))
    ends = [present for name, present in seen if name == "end.json"]
    require(len(results) == 1 and results[0].status == "settled", f"the launch was not settled: {results}")
    require(bool(ends) and all(ends), f"an end write started before the cancel request was stored: {seen}")


def host_stop_reports_an_unverifiable_family_as_such() -> None:
    """When ECS lists a task it cannot identify, the reason says the family could not be verified, not that a task of the family was found."""
    rig = Rig()
    open_window_gold(rig)
    rig.time.now = START_TIME + LATE
    unverified = host_proof(rig, busy_jobs=frozenset({"gold", "drift"}), unverified=True)
    results = settle_gold(rig, unverified)
    require(len(results) == 1 and results[0].status == "unresolved", f"an unverifiable family settled: {results}")
    require("could not be verified" in results[0].reason and "not STOPPED" not in results[0].reason, f"the reason is wrong: {results[0].reason}")
    results = settle_gold(rig, host_proof(rig, busy_jobs=frozenset({"gold"})))
    require("not STOPPED" in results[0].reason and "verified" not in results[0].reason, f"a found task is reported wrongly: {results[0].reason}")


def returns(proof: HostStopProof) -> HostStopProof:
    return proof


def settle_gold_with(rig: Rig, proof: HostStopProof, reread: Callable[[], HostStopProof | None]) -> list[Any]:
    return list(settler(rig, reread).settle_family("gold", proof))


class RepeatingListing(FakeLaunchBucket):
    """A bucket whose listing answers one page and the same continuation token for ever."""

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        return {"Contents": [{"Key": f"{PREFIX}/families/gold/{RUN}.json"}], "IsTruncated": True, "NextContinuationToken": "same"}


def family_index_listing_never_follows_a_repeated_token() -> None:
    """A listing that answers the same continuation token again would loop for ever: the store refuses it."""
    refuses(LaunchRefused, lambda: S3LaunchStore(RepeatingListing(BUCKET, f"{PREFIX}/"), BUCKET, PREFIX).family_runs("gold"))


def host_stop_settle_survives_a_record_store_failure() -> None:
    """The record store fails while the end is written: the settle raises the temporary error, no end is recorded, and the same call settles the launch."""
    rig = Rig()
    open_window_gold(rig)
    rig.time.now = START_TIME + LATE
    rig.bucket.put_faults["end.json"] = [ReadTimeoutError(endpoint_url="https://s3.invalid")]
    refuses(RecordStoreUnavailable, lambda: settle_gold(rig, host_proof(rig)))
    require("end" not in rig.events(1), "an end was recorded although its write failed")
    results = settle_gold(rig, host_proof(rig))
    require(len(results) == 1 and results[0].status == "settled" and rig.record(1, "end")["outcome"] == "cancelled", f"the retry did not settle: {results}")


GIB = 2**30


def fit_credits_the_family_own_idle_scratch() -> None:
    """The task's first container empties the launching family's own scratch folder, and the gate has shown the family
    idle, so admission counts the bytes in that folder as free. The host's free space alone is short here."""
    rig = Rig()
    rig.scratch_free = NEED.scratch_bytes - 10 * GIB
    done = rig.launcher(scratch_usage=lambda: {"gold": 20 * GIB, "silver": 0}).run(spec())
    require(done.ok and rig.ecs.count("run_task") == 1, f"the family's own reclaimable scratch was not counted: {done}")


def fit_never_credits_another_family_and_names_it() -> None:
    """Another family's leftovers are not this task's to empty: they still block, and the fit report names each family that holds scratch."""
    rig = Rig()
    rig.scratch_free = NEED.scratch_bytes - 10 * GIB
    done = rig.launcher(scratch_usage=lambda: {"gold": 0, "silver": 30 * GIB, "drift": 5 * GIB, "train": 0}).run(spec())
    require(done.outcome == "failed_closed" and rig.ecs.count("run_task") == 0, f"another family's scratch was counted as free: {done}")
    require("silver" in done.reason and "drift" in done.reason and "train" not in done.reason, f"the fit report does not name the holders: {done.reason}")


def fit_without_a_usage_reader_counts_free_space_only() -> None:
    """Without a usage reader (a caller that cannot see the scratch folders) the free space alone decides, as before."""
    rig = Rig()
    rig.scratch_free = NEED.scratch_bytes - 10 * GIB
    done = rig.launcher().run(spec())
    require(done.outcome == "failed_closed" and "scratch_bytes" in done.reason, f"a short host was admitted without evidence of reclaimable scratch: {done}")


TRAINED_BASE = "features_abcdef01"


def written_records() -> dict[str, tuple[Rig, str]]:
    """One record of each form of the table as its real writer left it, in the bucket that holds it: the rig and the key, by form."""
    scope = {"population": "primary", "hai_types": ["HAI_1"], "mlflow": "aws", "base_run": None, "features_run": None}
    joined, closed = Rig(), Rig()
    joined.ecs.hold = True
    die_while_running(joined, spec(scope=scope))
    arn = die_while_running(joined, spec(2, scope=scope))
    joined.ecs.finish(arn, {"gold": 3})
    joined.ecs.hold = False
    require(joined.launcher().run(spec(2, scope=scope)).outcome == "failed", "the joined task did not fail")
    closed.scratch_free = 0
    launcher = closed.launcher()
    launcher.admit(launcher.attach(spec()))
    require(launcher.cancel(RUN, "gold", 1).outcome == "cancelled", "the launch without a task was not cancelled")
    store, at = S3LaunchStore(closed.bucket, BUCKET, PREFIX), iso(START_TIME)
    drift, trained = model_drift_run_id(model_features_run_id(TRAINED_BASE, "m1")), trained_run_id(TRAINED_BASE, "m1")
    store.put_once(promotion_chain.reservation_record(trained, "train_m1", {"base_run": TRAINED_BASE}, drift, at))
    store.put_once(promotion_chain.verdict_record(TRAINED_BASE, dict.fromkeys(HAI_TYPES, "m1"), ["HAI_1"], drift, at))
    return {
        "family": (joined, family_key(RUN)),
        "claim": (joined, joined.claim_key()),
        "send": (joined, joined.decision_key()),
        "intent": (joined, joined.key(2, "intent")),
        "started": (joined, joined.key(1, "started")),
        "end": (joined, joined.key(1, "end")),
        "close": (closed, closed.decision_key()),
        "cancel": (closed, f"{PREFIX}/{RUN}/gold/cancel.json"),
        "reservation": (closed, store.run_key(trained, "train_m1", "reservation")),
        "verdict": (closed, store.run_key(TRAINED_BASE, "drift", "verdict")),
    }


def every_field_of_every_stored_record_is_checked() -> None:
    """The real writers write exactly the fields of the table. Then each field, at every depth, is removed, true, null and of another kind, one at a time, and
    a field of no writer is added: each time the read stops with the key of the record, the name of the field and what to do. So does a decision whose event is
    the name of its form, and a record under the key of another run stops with that key. The undamaged record is read before and after, and also without each of
    its optional fields."""
    records = written_records()
    require(set(records) == set(FIELDS), f"the forms of the table without a written record: {set(FIELDS) ^ set(records)}")
    problems = []
    for form, (rig, key) in records.items():
        store = S3LaunchStore(rig.bucket, BUCKET, PREFIX)
        read = partial(store.get, key)
        record = json.loads(rig.bucket.objects[key])
        retired = {"origin": {"dag": "model_promotion_dag"}} if form == "claim" else {}
        problems += [f"{form}: the writer's fields are not those of the table: {odd}" for odd in [set(FIELDS[form]) ^ set(record | retired)] if odd]
        record |= retired
        rig.bucket.objects[key] = json.dumps(record).encode()
        require(read() is not None, f"{form}: the undamaged record is not read")
        for name in (name for name, field in FIELDS[form].items() if field.optional):
            rig.bucket.objects[key] = json.dumps({held: value for held, value in record.items() if held != name}).encode()
            require(read() is not None, f"{form}: a record without its optional {name} is not read")
        renamed = [("the name of its form", "event", {**record, "event": form})] if form != record["event"] else []
        for label, name, damaged in [*damaged_records(record, FIELDS[form]), *renamed]:
            rig.bucket.objects[key] = json.dumps(damaged).encode()
            try:
                read()
            except LaunchError as error:
                advice = "If another version of this code wrote it, run the version that wrote it or a later one, then retry"
                whole = str(error) == f"launch record {key} is invalid ({name}). {advice}"
                problems += [] if whole else [f"{form} {name}: {label}: the refusal is not its own: {error}"]
            else:
                problems.append(f"{form} {name}: {label} was read")
        rig.bucket.objects[key] = json.dumps(record).encode()
        require(read() is not None, f"{form}: the restored record is not read")
        elsewhere = key.replace(record["run_id"], "gold_abcdef98")
        rig.bucket.objects[elsewhere] = rig.bucket.objects[key]
        refusal = refuses(LaunchError, partial(store.get, elsewhere))
        require(elsewhere in str(refusal), f"{form}: the refusal of a record of another run does not name its key: {refusal}")
    require(not problems, f"{len(problems)} fields are not checked: " + "; ".join(problems))


def every_open_object_names_its_rule() -> None:
    """A field that the table leaves open names a function that checks what it holds, or says that nothing reads it."""
    for form, fields in FIELDS.items():
        for name, field in fields.items():
            known = field.checked_by == "no reader" or callable(getattr(ecs_launch, field.checked_by, getattr(training_contract, field.checked_by, None)))
            require(known if field.kind is dict else not field.checked_by, f"{form} {name} is open and names no rule: {field.checked_by!r}")


def damaged_records_stop_a_launch() -> None:
    """The two records that a launch acts on: a claim whose needed memory is true, which every host has free, and a joined attempt whose owner is true, which
    reads as attempt 1. Neither launches, joins or records anything."""
    source = Rig()
    require(source.launcher().run(spec()).ok, "the launch that wrote the claim did not pass")
    claim = json.loads(source.bucket.objects[source.claim_key()])
    rig = Rig()
    rig.bucket.objects[rig.claim_key()] = json.dumps({**claim, "need": {**claim["need"], "memory_mib": True}}).encode()
    error = refuses(LaunchError, lambda: rig.launcher().run(spec()))
    require(rig.claim_key() in str(error) and "(need.memory_mib)" in str(error), f"the refusal does not name the needed memory: {error}")
    require(rig.ecs.count("run_task") == 0 and rig.events(1) == [], "a launch started or recorded something on a damaged claim")
    rig = Rig()
    rig.ecs.hold = True
    die_while_running(rig, spec())
    die_while_running(rig, spec(2))
    rig.bucket.objects[rig.key(2, "intent")] = json.dumps({**rig.record(2, "intent"), "reattached_from": True}).encode()
    error = refuses(LaunchError, lambda: rig.launcher().attach(spec(2)))
    require(rig.key(2, "intent") in str(error) and "(reattached_from)" in str(error), f"the refusal does not name the owner: {error}")


def records_of_every_earlier_writer_are_read() -> None:
    """The store keeps the records of every earlier version. Each form that one of them wrote, copied here as that version wrote it, is read unchanged, and a
    new run of the family launches beside that history, whether the old run has the stamp form of a run ID or the present one."""
    for run in (LEGACY_RUN, "gold_abcdef99"):
        base = {"schema_version": 1, "run_id": run, "job": "gold", "attempt": 1, "at": iso(START_TIME)}
        order = {"bound": BOUND, "deadline_seconds": 3600, "acceptance": ["verify"], "need": asdict(NEED)}
        ended = {**base, "event": "end", "outcome": "failed", "exit_code": 1, "reason": "Essential container in task exited", "task_arn": "arn:stand-in"}
        closed = {"outcome": "failed_closed", "exit_code": 1, "reason": "no task was started within the launch window"}
        failure = {"v": 1, "phase": "publish", "codes": ["phase_failed"], "facts": {"exit_code": 1}, "container": "publish", "source": "task"}
        origin = {"origin": {"dag": "model_promotion_dag", "chain": "canary"}}
        forms: dict[str, tuple[str, dict[str, Any]]] = {
            "an index entry": (family_key(run), {**base, "event": "family"}),
            "a claim before scopes": (f"{run}/gold/claim.json", {**base, "event": "claim", **order}),
            "a claim with an origin": (f"{run}/gold/claim.json", {**base, "event": "claim", **order, **origin}),
            "a claim with a scope": (f"{run}/gold/claim.json", {**base, "event": "claim", **order, "scope": {"population": "primary", "base_run": None}}),
            "a send": (f"{run}/gold/decision.json", {**base, "event": "decision", "decision": "send", "holder": "earlier-process"}),
            "a close": (f"{run}/gold/decision.json", {**base, "event": "decision", "decision": "close", **closed}),
            "a cancel": (f"{run}/gold/cancel.json", {**base, "event": "cancel", "reason": "cancel"}),
            "an intent": (f"{run}/gold/01/intent.json", {**base, "event": "intent", **order}),
            "a joined intent": (f"{run}/gold/02/intent.json", {**base, "attempt": 2, "event": "intent", **order, "reattached_from": 1}),
            "a start": (f"{run}/gold/01/started.json", {**base, "event": "started", "task_arn": "arn:stand-in", "job_started_at": iso(START_TIME)}),
            "an end before failure records": (f"{run}/gold/01/end.json", ended),
            "an end with a failure record": (f"{run}/gold/01/end.json", {**ended, "failure": failure}),
        }
        rig = Rig()
        store = S3LaunchStore(rig.bucket, BUCKET, PREFIX)
        for label, (name, record) in forms.items():
            key = name if name.startswith(PREFIX) else f"{PREFIX}/{name}"
            rig.bucket.objects[key] = json.dumps(record, sort_keys=True).encode()
            require(store.get(key) == record, f"{label} of {run} is not read as it was written")
        require(rig.launcher().run(spec()).ok, f"a new run does not launch beside the history of {run}")
    rig, base_run = Rig(), TRAINED_BASE
    drift, trained = model_drift_run_id(model_features_run_id(base_run, "m6")), trained_run_id(base_run, "m1")
    scope = {"model": "m1", "population": "primary", "hai_types": ["HAI_1"], "mlflow": "aws", "base_run": base_run, "features_run": "features_ols_abcdef01"}
    record = {"schema_version": 1, "event": "reservation", "run_id": trained, "job": "train_m1", "at": iso(START_TIME), "scope": scope, "drift_run": drift}
    key = f"{PREFIX}/{trained}/train_m1/reservation.json"
    rig.bucket.objects[key] = json.dumps(record, sort_keys=True).encode()
    require(S3LaunchStore(rig.bucket, BUCKET, PREFIX).get(key) == record, "a reservation that another model's drift run wrote is not read")


CASES: dict[str, Callable[[], None]] = {
    "every_field_of_every_stored_record_is_checked": every_field_of_every_stored_record_is_checked,
    "every_open_object_names_its_rule": every_open_object_names_its_rule,
    "damaged_records_stop_a_launch": damaged_records_stop_a_launch,
    "records_of_every_earlier_writer_are_read": records_of_every_earlier_writer_are_read,
    "host_stop_settles_a_saved_task_that_ecs_forgot": host_stop_settles_a_saved_task_that_ecs_forgot,
    "host_stop_settles_an_unknown_send_after_the_window_and_margin": host_stop_settles_an_unknown_send_after_the_window_and_margin,
    "host_stop_needs_every_part_of_the_proof": host_stop_needs_every_part_of_the_proof,
    "host_stop_never_changes_an_ended_launch": host_stop_never_changes_an_ended_launch,
    "host_stop_settle_survives_a_record_store_failure": host_stop_settle_survives_a_record_store_failure,
    "host_stop_ended_by_another_is_reported_as_theirs": host_stop_ended_by_another_is_reported_as_theirs,
    "host_stop_revalidates_the_host_before_every_end_write": host_stop_revalidates_the_host_before_every_end_write,
    "host_stop_writes_the_cancel_before_the_end": host_stop_writes_the_cancel_before_the_end,
    "host_stop_reports_an_unverifiable_family_as_such": host_stop_reports_an_unverifiable_family_as_such,
    "family_index_listing_never_follows_a_repeated_token": family_index_listing_never_follows_a_repeated_token,
    "fit_credits_the_family_own_idle_scratch": fit_credits_the_family_own_idle_scratch,
    "fit_never_credits_another_family_and_names_it": fit_never_credits_another_family_and_names_it,
    "fit_without_a_usage_reader_counts_free_space_only": fit_without_a_usage_reader_counts_free_space_only,
    "family_busy_while_a_task_of_the_family_is_stopping": family_busy_while_a_task_of_the_family_is_stopping,
    "family_index_write_with_a_lost_reply": family_index_write_with_a_lost_reply,
    "legacy_run_ids_in_the_family_index_are_history": legacy_run_ids_in_the_family_index_are_history,
    "legacy_history_that_cannot_be_read_still_refuses": legacy_history_that_cannot_be_read_still_refuses,
    "legacy_launch_without_an_end_blocks_the_family": legacy_launch_without_an_end_blocks_the_family,
    "family_index_keys_of_neither_form_refuse": family_index_keys_of_neither_form_refuse,
    "stamp_form_run_never_claims": stamp_form_run_never_claims,
    "stamp_form_launch_never_starts_below_attach": stamp_form_launch_never_starts_below_attach,
    "stopped_task_found_and_ended": stopped_task_found_and_ended,
    "stopped_task_that_failed_ends_failed": stopped_task_that_failed_ends_failed,
    "a_refused_task_lookup_at_the_gate_takes_the_cancel_path": a_refused_task_lookup_at_the_gate_takes_the_cancel_path,
    "a_refused_task_read_at_the_gate_takes_the_cancel_path": a_refused_task_read_at_the_gate_takes_the_cancel_path,
    "an_explicit_cancel_cut_short_is_settled_as_cancelled": an_explicit_cancel_cut_short_is_settled_as_cancelled,
    "a_task_that_passed_beside_a_cancel_request_stays_succeeded": a_task_that_passed_beside_a_cancel_request_stays_succeeded,
    "a_task_stopped_by_hand_ends_failed": a_task_stopped_by_hand_ends_failed,
    "settle_refused_while_the_send_window_is_open": settle_refused_while_the_send_window_is_open,
    "settle_refused_while_a_family_task_is_not_stopped": settle_refused_while_a_family_task_is_not_stopped,
    "window_and_empty_listing_never_end_an_unknown_send": window_and_empty_listing_never_end_an_unknown_send,
    "settle_is_idempotent_when_the_task_is_found": settle_is_idempotent_when_the_task_is_found,
    "hidden_task_never_admits_a_new_run": hidden_task_never_admits_a_new_run,
    "late_send_never_admits_a_new_run": late_send_never_admits_a_new_run,
    "started_read_timeout_inside_the_settle_keeps_the_identity": started_read_timeout_inside_the_settle_keeps_the_identity,
    "claim_read_timeout_of_a_direct_settle_names_the_launch": claim_read_timeout_of_a_direct_settle_names_the_launch,
    "event_read_timeout_inside_the_handler_keeps_the_identity": event_read_timeout_inside_the_handler_keeps_the_identity,
    "end_readback_timeout_does_not_deny_a_written_end": end_readback_timeout_does_not_deny_a_written_end,
    "cancel_write_timeout_is_temporary_at_a_direct_settle": cancel_write_timeout_is_temporary_at_a_direct_settle,
    "cancel_write_throttle_is_temporary_at_a_direct_settle": cancel_write_throttle_is_temporary_at_a_direct_settle,
    "end_write_timeout_is_temporary_at_the_gate": end_write_timeout_is_temporary_at_the_gate,
    "saved_task_that_ecs_forgot_blocks_the_gate_with_its_identity": saved_task_that_ecs_forgot_blocks_the_gate_with_its_identity,
    "saved_task_with_an_endless_listing_delay_blocks_the_gate_with_its_identity": saved_task_with_an_endless_listing_delay_blocks_the_gate_with_its_identity,
    "two_new_launches_settle_at_most_once": two_new_launches_settle_at_most_once,
    "family_busy_while_a_task_of_the_family_runs": family_busy_while_a_task_of_the_family_runs,
    "family_gate_reads_or_refuses": family_gate_reads_or_refuses,
    "family_gate_spares_other_families_and_its_own_run": family_gate_spares_other_families_and_its_own_run,
    "no_terminal_outcome_while_a_launch_may_be_live": no_terminal_outcome_while_a_launch_may_be_live,
    "aged_recovery_never_replays_runtask": aged_recovery_never_replays_runtask,
    "claim_that_sent_nothing_an_hour_later": claim_that_sent_nothing_an_hour_later,
    "cancel_before_runtask_is_accepted": cancel_before_runtask_is_accepted,
    "recovery_enforces_the_claim_needs": recovery_enforces_the_claim_needs,
    "joined_attempts_report_the_owners_outcome": joined_attempts_report_the_owners_outcome,
    "concurrent_recoverers_one_sends_one_closes": concurrent_recoverers_one_sends_one_closes,
    "closer_loses_to_a_sender_that_wins_in_between": closer_loses_to_a_sender_that_wins_in_between,
    "stale_listing_blocks_recovery_and_cancel": stale_listing_blocks_recovery_and_cancel,
    "send_is_withheld_after_the_reads": send_is_withheld_after_the_reads,
    "suspended_sender_never_cancelled_while_the_send_may_land": suspended_sender_never_cancelled_while_the_send_may_land,
    "launch_failure": launch_failure,
    "failed_attempt_is_terminal": failed_attempt_is_terminal,
    "lost_reply": lost_reply,
    "restart_same_attempt": restart_same_attempt,
    "restart_next_attempt": restart_next_attempt,
    "completion_before_recovery": completion_before_recovery,
    "unresolved_launch_task_finished": unresolved_launch_task_finished,
    "ambiguous_replies_stay_unresolved": ambiguous_replies_stay_unresolved,
    "concurrent_attempts_one_task": concurrent_attempts_one_task,
    "concurrent_loser_bindings_refused": concurrent_loser_bindings_refused,
    "capacity_wait_rechecks_identity": capacity_wait_rechecks_identity,
    "restart_keeps_job_start": restart_keeps_job_start,
    "fit_deadline_survives_restart": fit_deadline_survives_restart,
    "duplicate": duplicate,
    "earlier_success_adopted": earlier_success_adopted,
    "corrupt_record": corrupt_record,
    "fit_probe_refused": fit_probe_refused,
    "overlap_refused": overlap_refused,
    "overlap_unknown": overlap_unknown,
    "overlap_intent_only": overlap_intent_only,
    "changed_inputs": changed_inputs,
    "validation_failure": validation_failure,
    "runs_the_checked_revision": runs_the_checked_revision,
    "acceptance_missing": acceptance_missing,
    "guard_exit_ignored": guard_exit_ignored,
    "timeout": timeout,
    "timeout_after_restart": timeout_after_restart,
    "deadline_from_ledger": deadline_from_ledger,
    "stop_unconfirmed": stop_unconfirmed,
    "stop_refused": stop_refused,
    "cancel": cancel,
    "failure_kept_through_cleanup": failure_kept_through_cleanup,
    "does_not_fit": does_not_fit,
    "fits_after_wait": fits_after_wait,
    "intent_before_runtask": intent_before_runtask,
    "put_reply_lost": put_reply_lost,
    "store_scope": store_scope,
    "read_denied_is_loud": read_denied_is_loud,
    "role_without_list_refuses": role_without_list_refuses,
    "selective_denial_refuses": selective_denial_refuses,
    "authority_unreadable_refuses": authority_unreadable_refuses,
    "record_prefix_from_configuration": record_prefix_from_configuration,
    "poll_errors": poll_errors,
    "an_undescribed_task_is_waited_for_like_any_failed_read": an_undescribed_task_is_waited_for_like_any_failed_read,
    "a_task_that_stops_by_itself_past_its_deadline_is_not_stopped_again": a_task_that_stops_by_itself_past_its_deadline_is_not_stopped_again,
    "a_deadline_stop_is_a_timeout_whoever_finds_the_stopped_task": a_deadline_stop_is_a_timeout_whoever_finds_the_stopped_task,
    "only_the_deadline_stop_of_the_launcher_is_a_timeout": only_the_deadline_stop_of_the_launcher_is_a_timeout,
    "the_end_that_ecs_recorded_wins_over_a_late_deadline_stop": the_end_that_ecs_recorded_wins_over_a_late_deadline_stop,
    "sdk_retries_never_hide_an_accepted_send": sdk_retries_never_hide_an_accepted_send,
    "sdk_sends_only_through_the_guard": sdk_sends_only_through_the_guard,
    "empty_description_is_never_an_outcome": empty_description_is_never_an_outcome,
}
