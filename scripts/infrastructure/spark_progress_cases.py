"""Cases for the Spark progress pushes of the bronze job: a fake status tracker stands in for Spark's, and a loopback Pushgateway receives the pushes.

The real tracker is checked in the lakehouse image by the evidence run in data/local_keep (a local session, one failing job, the same reporter). These cases
cover the counting, the closed labels, the end of the reporter with a slow tracker or a slow gateway, and the rule that a read or push failure never reaches
the job. No AWS service is contacted and every thread ends.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace

from scripts import metrics_push
from scripts.infrastructure.metrics_push_cases import DripGateway, StandIn, quiet
from scripts.lakehouse import spark_progress

RUNNING = ("bronze", "spark", "running")
SUCCEEDED = ("bronze", "spark", "succeeded")
FAILED = ("bronze", "spark", "failed")
UNKNOWN = ("bronze", "spark", "unknown")
BUDGET = 2.0
MARGIN = 0.4
NAMES = (
    "hai_spark_stages_active",
    "hai_spark_tasks_running",
    "hai_spark_tasks_completed",
    "hai_spark_tasks_failed",
    "hai_spark_jobs_running",
    "hai_spark_jobs_completed",
    "hai_spark_jobs_failed",
    "hai_spark_poll_timestamp_seconds",
)


@dataclass
class Job:
    status: str
    stageIds: list[int]


@dataclass
class Stage:
    numTasks: int
    numActiveTasks: int = 0
    numCompletedTasks: int = 0
    numFailedTasks: int = 0


@dataclass
class FakeTracker:
    jobs: dict[int, Job] = field(default_factory=dict)
    stages: dict[int, Stage] = field(default_factory=dict)
    fail: bool = False
    stage_reads: list[int] = field(default_factory=list)
    answers: threading.Event = field(default_factory=threading.Event)
    waiting: threading.Event = field(default_factory=threading.Event)

    def __post_init__(self) -> None:
        self.answers.set()

    def getJobIdsForGroup(self, jobGroup: str | None = None) -> list[int]:
        if not self.answers.is_set():
            self.waiting.set()
            self.answers.wait(timeout=8)
        if self.fail:
            raise RuntimeError("py4j gone")
        return sorted(self.jobs)

    def getJobInfo(self, jobId: int) -> Job | None:
        return self.jobs.get(jobId)

    def getStageInfo(self, stageId: int) -> Stage | None:
        self.stage_reads.append(stageId)
        return self.stages.get(stageId)

    def getActiveStageIds(self) -> list[int]:
        return [stage for job in self.jobs.values() if job.status == "RUNNING" for stage in job.stageIds if self.stages.get(stage, Stage(0)).numActiveTasks > 0]

    def getActiveJobsIds(self) -> list[int]:
        return [job for job, info in self.jobs.items() if info.status == "RUNNING"]


def scenario() -> FakeTracker:
    return FakeTracker(
        jobs={0: Job("SUCCEEDED", [0]), 1: Job("FAILED", [1]), 2: Job("RUNNING", [2, 3])},
        stages={0: Stage(4, 0, 4, 0), 1: Stage(2, 0, 1, 1), 2: Stage(8, 3, 4, 0), 3: Stage(8)},
    )


def succeeding() -> FakeTracker:
    return FakeTracker(jobs={0: Job("SUCCEEDED", [0])}, stages={0: Stage(4, 0, 4, 0)})


def until(condition: Callable[[], bool], seconds: float = 5.0) -> bool:
    deadline = time.monotonic() + seconds
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


def reporter_for(url: str, tracker: FakeTracker, interval: float = 0.05, request: float = BUDGET) -> spark_progress.Reporter:
    return spark_progress.Reporter(
        metrics_push.Pusher(url, "bronze", "spark", request_timeout=request, total_timeout=BUDGET), spark_progress.Progress(tracker), interval=interval
    )


def timed_stop(reporter: spark_progress.Reporter) -> tuple[float, str]:
    """The seconds that ``stop`` took and what it wrote to standard error."""
    started = time.monotonic()
    _, text = quiet(reporter.stop)
    return time.monotonic() - started, text


def values(samples: list[metrics_push.Sample]) -> dict[str, float]:
    return {sample.name: sample.value for sample in samples}


def counts_come_from_the_status_tracker(root: Path) -> dict[str, bool]:
    found = values(spark_progress.Progress(scenario()).poll())
    return {
        "one stage is active": found["hai_spark_stages_active"] == 1,
        "the running tasks are those of the active stages": found["hai_spark_tasks_running"] == 3,
        "completed tasks add up over every stage of every job": found["hai_spark_tasks_completed"] == 9,
        "failed tasks add up over every stage of every job": found["hai_spark_tasks_failed"] == 1,
        "one job runs, one succeeded and one failed": (found["hai_spark_jobs_running"], found["hai_spark_jobs_completed"], found["hai_spark_jobs_failed"])
        == (1, 1, 1),
        "the poll time is exposed so a stale group shows": found["hai_spark_poll_timestamp_seconds"] > 1_000_000_000,
        "the metrics are exactly the catalog's": set(found) == set(NAMES),
    }


def counts_never_fall_when_spark_forgets_a_job(root: Path) -> dict[str, bool]:
    tracker = scenario()
    progress = spark_progress.Progress(tracker)
    progress.poll()
    tracker.jobs[2] = Job("SUCCEEDED", [2, 3])
    tracker.stages[2] = Stage(8, 0, 8, 0)
    tracker.stages[3] = Stage(8, 0, 8, 0)
    second = values(progress.poll())
    tracker.jobs.clear()
    tracker.stages.clear()
    third = values(progress.poll())
    return {
        "a finished job moves from running to completed": second["hai_spark_jobs_completed"] == 2 and second["hai_spark_jobs_running"] == 0,
        "tasks of a stage that finished between two polls are counted": second["hai_spark_tasks_completed"] == 4 + 1 + 8 + 8,
        "forgotten jobs and stages do not lower the totals": third["hai_spark_jobs_completed"] == 2
        and third["hai_spark_tasks_completed"] == 21
        and third["hai_spark_tasks_failed"] == 1,
        "nothing runs once the tracker is empty": third["hai_spark_stages_active"] == 0 and third["hai_spark_tasks_running"] == 0,
    }


def settled_jobs_are_not_read_again(root: Path) -> dict[str, bool]:
    tracker = scenario()
    progress = spark_progress.Progress(tracker)
    progress.poll()
    tracker.stage_reads.clear()
    progress.poll()
    return {"only the unfinished job's stages are read on the next poll": sorted(set(tracker.stage_reads)) == [2, 3]}


def a_read_failure_raises_only_to_the_reporter(root: Path) -> dict[str, bool]:
    tracker = scenario()
    tracker.fail = True
    try:
        spark_progress.Progress(tracker).poll()
        raised = False
    except RuntimeError:
        raised = True
    return {"the poll raises so the reporter can log it": raised}


def reporter_pushes_the_running_group_then_the_final_one(root: Path) -> dict[str, bool]:
    tracker = scenario()
    with StandIn() as stand_in:
        reporter = spark_progress.Reporter(metrics_push.Pusher(stand_in.url, "bronze", "spark"), spark_progress.Progress(tracker), interval=0.05)
        reporter.start()
        deadline = time.monotonic() + 5
        while RUNNING not in stand_in.groups and time.monotonic() < deadline:
            time.sleep(0.02)
        running = set(stand_in.names(RUNNING))
        quiet(reporter.stop)
        again, _ = quiet(reporter.stop)
    return {
        "the running group carries the progress metrics": running == set(NAMES),
        "the final group replaces it": set(stand_in.groups) == {FAILED},
        "the final outcome is failed when a Spark job failed": stand_in.value(FAILED, "hai_spark_jobs_failed") == 1.0
        and stand_in.value(FAILED, "hai_spark_tasks_completed") == 9.0,
        "stop is safe to call twice": again is None,
        "the thread has ended": not any(thread.name == "spark_progress" for thread in threading.enumerate()),
    }


def a_run_without_failures_ends_succeeded(root: Path) -> dict[str, bool]:
    tracker = succeeding()
    with StandIn() as stand_in:
        reporter = spark_progress.Reporter(metrics_push.Pusher(stand_in.url, "bronze", "spark"), spark_progress.Progress(tracker), interval=0.05)
        reporter.start()
        time.sleep(0.2)
        quiet(reporter.stop)
    return {"the final group is succeeded": set(stand_in.groups) == {SUCCEEDED}}


def grouping_keys_are_job_phase_and_outcome_only(root: Path) -> dict[str, bool]:
    tracker = scenario()
    with StandIn() as stand_in:
        reporter = spark_progress.Reporter(metrics_push.Pusher(stand_in.url, "bronze", "spark"), spark_progress.Progress(tracker), interval=0.05)
        reporter.start()
        time.sleep(0.2)
        quiet(reporter.stop)
    paths = {path for _, path in stand_in.requests}
    return {
        "every request path is the three closed keys": paths
        <= {f"/metrics/job/bronze/phase/spark/outcome/{outcome}" for outcome in ("running", "succeeded", "failed")},
        "no label or key carries a run ID": all("2026" not in body for body in stand_in.groups.values()),
    }


def an_unreachable_gateway_never_fails_the_job(root: Path) -> dict[str, bool]:
    with StandIn() as stand_in:
        url = stand_in.url
    reporter = spark_progress.Reporter(
        metrics_push.Pusher(url, "bronze", "spark", request_timeout=0.5, total_timeout=1.0), spark_progress.Progress(scenario()), interval=0.05
    )
    started = time.monotonic()

    def run_reporter() -> None:
        reporter.start()
        time.sleep(0.3)
        reporter.stop()

    _, text = quiet(run_reporter)
    return {
        "stop returns quickly": time.monotonic() - started < 4.0,
        "the failure is named, and not once per heartbeat": 1 <= text.count("event=metrics_push_failed") <= 4,
    }


def a_failing_tracker_is_logged_once_and_the_reporter_goes_on(root: Path) -> dict[str, bool]:
    tracker = scenario()
    tracker.fail = True
    with StandIn() as stand_in:
        reporter = spark_progress.Reporter(metrics_push.Pusher(stand_in.url, "bronze", "spark"), spark_progress.Progress(tracker), interval=0.05)

        def run_reporter() -> None:
            reporter.start()
            time.sleep(0.4)

        stream_text = quiet(run_reporter)[1]
        tracker.fail = False
        deadline = time.monotonic() + 5
        while RUNNING not in stand_in.groups and time.monotonic() < deadline:
            time.sleep(0.02)
        recovered = RUNNING in stand_in.groups
        quiet(reporter.stop)
    return {
        "a failing read is named once": stream_text.count("event=spark_progress_failed") == 1,
        "nothing stale is pushed while the read fails, and pushing resumes after": recovered,
    }


def start_only_for_bronze_with_an_address(root: Path) -> dict[str, bool]:
    spark = SimpleNamespace(sparkContext=SimpleNamespace(statusTracker=scenario), stop=lambda: None)
    no_tracker_spark = SimpleNamespace(sparkContext=SimpleNamespace())

    with StandIn() as stand_in:
        good = {"PUSHGATEWAY_URL": stand_in.url, "HAI_JOB": "bronze"}
        started = spark_progress.maybe_start(spark, good, interval=60)
        other_job = spark_progress.maybe_start(spark, {**good, "HAI_JOB": "gold"}, interval=60)
        no_address = spark_progress.maybe_start(spark, {"HAI_JOB": "bronze"}, interval=60)
        no_tracker, text = quiet(lambda: spark_progress.maybe_start(no_tracker_spark, good, interval=60))
        if started is not None:
            quiet(started.stop)
    return {
        "bronze with an address starts a reporter": started is not None,
        "another job starts none, because only bronze is in scope": other_job is None,
        "no address starts none": no_address is None,
        "a session without a status tracker starts none and says so": no_tracker is None and "event=spark_progress_skipped" in text,
    }


def the_final_push_of_a_session_ends_within_the_budget(root: Path) -> dict[str, bool]:
    tracker = scenario()
    with DripGateway() as gateway:
        reporter = spark_progress.Reporter(
            metrics_push.Pusher(gateway.url, "bronze", "spark", request_timeout=1.0, total_timeout=1.5), spark_progress.Progress(tracker), interval=0.05
        )
        reporter.start()
        time.sleep(0.3)
        started = time.monotonic()
        quiet(reporter.stop)
        elapsed = time.monotonic() - started
    return {
        "stop ends within the total budget of the pusher, plus a margin, although every request is answered one byte at a time": elapsed < 2.3,
        "the thread has ended": not any(thread.name == "spark_progress" for thread in threading.enumerate()),
    }


def a_slow_final_read_ends_in_an_unknown_outcome(root: Path) -> dict[str, bool]:
    tracker = succeeding()
    with StandIn() as stand_in:
        reporter = reporter_for(stand_in.url, tracker, interval=30.0)
        reporter.start()
        succeeded_before = until(lambda: RUNNING in stand_in.groups) and stand_in.value(RUNNING, "hai_spark_jobs_completed") == 1.0
        tracker.answers.clear()
        elapsed, text = timed_stop(reporter)
        groups, requests, blocked = dict(stand_in.groups), list(stand_in.requests), reporter.is_alive()
        tracker.answers.set()
        ended = until(lambda: not reporter.is_alive())
        later = (dict(stand_in.groups), list(stand_in.requests))
    return {
        "an earlier read saw only success": succeeded_before,
        "stop ends inside the push budget": elapsed < BUDGET + MARGIN,
        "the outcome is unknown and never succeeded": set(groups) == {UNKNOWN},
        "the unknown group holds the time of the attempt and no count of an older read": stand_in.names(UNKNOWN) == {"hai_spark_poll_timestamp_seconds"},
        "the reason is named": text.count("event=spark_progress_unknown") == 1 and "did not end in time" in text,
        "the reader that is still blocked is a daemon thread": blocked and reporter.daemon,
        "the read that ends later publishes nothing": ended and later == (groups, requests),
    }


def a_slow_periodic_read_that_ends_after_stop_publishes_nothing(root: Path) -> dict[str, bool]:
    tracker = succeeding()
    with StandIn() as stand_in:
        reporter = reporter_for(stand_in.url, tracker)
        reporter.start()
        ran = until(lambda: RUNNING in stand_in.groups)
        tracker.answers.clear()
        blocked = tracker.waiting.wait(timeout=5)
        elapsed, _ = timed_stop(reporter)
        groups, requests = dict(stand_in.groups), list(stand_in.requests)
        tracker.answers.set()
        ended = until(lambda: not reporter.is_alive())
        later = (dict(stand_in.groups), list(stand_in.requests))
    return {
        "a periodic read was in progress when stop was called": ran and blocked,
        "stop ends inside the push budget": elapsed < BUDGET + MARGIN,
        "the outcome is unknown": set(groups) == {UNKNOWN},
        "the periodic read that ends later does not make the running group again": ended and later == (groups, requests),
    }


def a_late_periodic_read_that_fails_writes_nothing(root: Path) -> dict[str, bool]:
    tracker = succeeding()
    with StandIn() as stand_in:
        reporter = reporter_for(stand_in.url, tracker)
        reporter.start()
        ran = until(lambda: RUNNING in stand_in.groups)
        tracker.answers.clear()
        blocked = tracker.waiting.wait(timeout=5)
        quiet(reporter.stop)
        tracker.fail = True

        def release() -> bool:
            tracker.answers.set()
            return until(lambda: not reporter.is_alive())

        ended, text = quiet(release)
    return {
        "a periodic read was in progress when stop was called": ran and blocked,
        "the read that fails after stop writes no line while the process ends": ended and text == "",
    }


def a_periodic_push_in_flight_at_stop_leaves_no_running_group(root: Path) -> dict[str, bool]:
    with StandIn() as stand_in:
        stand_in.open.clear()
        reporter = reporter_for(stand_in.url, succeeding(), interval=30.0)
        reporter.start()
        in_flight = stand_in.arrived.wait(timeout=5) and stand_in.groups == {}

        def let_it_pass() -> None:
            reporter.stopped.wait(timeout=5)
            until(lambda: len(stand_in.requests) > 2, seconds=BUDGET * 0.6)
            stand_in.open.set()

        release = threading.Thread(target=let_it_pass)
        release.start()
        elapsed, _ = timed_stop(reporter)
        release.join(timeout=5)
        ended = until(lambda: not reporter.is_alive())
    return {
        "the gateway held a push of the running group when stop was called": in_flight,
        "stop ends inside the push budget": elapsed < BUDGET + MARGIN,
        "the push and the reporter end": ended and not release.is_alive(),
        "the running group does not come back": RUNNING not in stand_in.groups and len(stand_in.groups) == 1,
    }


def a_push_that_the_gateway_applies_after_its_deadline_is_older_than_the_final_group(root: Path) -> dict[str, bool]:
    """No client can take back a request that the gateway still holds. The panels of the running load compare the poll times, so such a group stays blank."""
    with StandIn() as stand_in:
        stand_in.open.clear()
        reporter = reporter_for(stand_in.url, succeeding(), interval=30.0, request=BUDGET * 0.2)
        reporter.start()
        held = stand_in.arrived.wait(timeout=5) and until(lambda: not reporter.pushing.locked())
        elapsed, _ = timed_stop(reporter)
        before = set(stand_in.groups)
        stand_in.open.set()
        late = until(lambda: RUNNING in stand_in.groups)
        poll = "hai_spark_poll_timestamp_seconds"
        last = next((stand_in.value(key, poll) for key in stand_in.groups if key != RUNNING), None)
        stale = stand_in.value(RUNNING, poll)
    return {
        "the gateway held a push of the running group past the end of stop": held and before == {SUCCEEDED} and elapsed < BUDGET + MARGIN,
        "that push made the running group again": late,
        "its poll time is older than the one of the final group": last is not None and stale is not None and stale < last,
    }


def a_final_read_that_fails_ends_in_an_unknown_outcome(root: Path) -> dict[str, bool]:
    tracker = succeeding()
    with StandIn() as stand_in:
        reporter = reporter_for(stand_in.url, tracker, interval=30.0)
        reporter.start()
        ran = until(lambda: RUNNING in stand_in.groups)
        tracker.fail = True
        elapsed, text = timed_stop(reporter)
    return {
        "an earlier read saw only success": ran,
        "stop does not wait for a tracker that raises": elapsed < BUDGET * 0.4,
        "the outcome is unknown and never succeeded": set(stand_in.groups) == {UNKNOWN},
        "the reason is named once": text.count("event=spark_progress_unknown") == 1 and "py4j gone" in text,
    }


def a_second_stop_sends_nothing(root: Path) -> dict[str, bool]:
    with StandIn() as stand_in:
        reporter = reporter_for(stand_in.url, succeeding())
        reporter.start()
        ran = until(lambda: RUNNING in stand_in.groups)
        quiet(reporter.stop)
        groups, requests = dict(stand_in.groups), list(stand_in.requests)
        elapsed, text = timed_stop(reporter)
    return {
        "the first stop ends the run as succeeded": ran and set(groups) == {SUCCEEDED},
        "the second stop returns at once, writes nothing and sends nothing": elapsed < MARGIN
        and text == ""
        and (dict(stand_in.groups), list(stand_in.requests)) == (groups, requests),
    }


def the_final_read_comes_before_the_session_stops(root: Path) -> dict[str, bool]:
    """Spark empties its status store when the session stops, so a read after that sees no job that ended since the last periodic read."""
    tracker = succeeding()
    order: list[str] = []

    def stop_session() -> None:
        order.append("session stopped")
        tracker.jobs.clear()
        tracker.stages.clear()

    spark = SimpleNamespace(sparkContext=SimpleNamespace(statusTracker=lambda: tracker), stop=stop_session)
    with StandIn() as stand_in:
        reporter = spark_progress.maybe_start(spark, {"PUSHGATEWAY_URL": stand_in.url, "HAI_JOB": "bronze"}, interval=30.0)
        ran = until(lambda: RUNNING in stand_in.groups)
        tracker.jobs[1] = Job("FAILED", [1])
        tracker.stages[1] = Stage(2, 0, 1, 1)
        saved = spark.stop
        quiet(saved)
        quiet(saved)
        quiet(spark.stop)
        if reporter is not None:
            quiet(reporter.stop)
    return {
        "an earlier read saw only success": ran,
        "a Spark job that failed after the last periodic read makes the outcome failed": set(stand_in.groups) == {FAILED}
        and stand_in.value(FAILED, "hai_spark_jobs_failed") == 1.0,
        "three stops of the session, two of them through a saved reference, and the exit of the process stop it once": order == ["session stopped"],
    }


def an_unreachable_gateway_still_stops_the_session(root: Path) -> dict[str, bool]:
    with StandIn() as stand_in:
        url = stand_in.url
    order: list[str] = []
    spark = SimpleNamespace(sparkContext=SimpleNamespace(statusTracker=succeeding), stop=lambda: order.append("session stopped"))

    def session() -> None:
        spark_progress.maybe_start(spark, {"PUSHGATEWAY_URL": url, "HAI_JOB": "bronze"}, interval=30.0)
        spark.stop()

    _, text = quiet(session)
    return {
        "the failed push is named": "event=metrics_push_failed" in text,
        "the session is stopped and nothing is raised into the job": order == ["session stopped"],
    }


def catalog_and_phase_table_know_the_spark_group(root: Path) -> dict[str, bool]:
    return {
        "every metric is in the push catalog with no label": all(name in metrics_push.CATALOG and metrics_push.CATALOG[name][1] == () for name in NAMES),
        "spark is a phase of the bronze family": "spark" in metrics_push.JOB_PHASES["bronze"],
    }


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "spark_counts_come_from_the_status_tracker": counts_come_from_the_status_tracker,
    "spark_counts_never_fall_when_spark_forgets_a_job": counts_never_fall_when_spark_forgets_a_job,
    "spark_settled_jobs_are_not_read_again": settled_jobs_are_not_read_again,
    "spark_a_read_failure_raises_only_to_the_reporter": a_read_failure_raises_only_to_the_reporter,
    "spark_reporter_pushes_the_running_group_then_the_final_one": reporter_pushes_the_running_group_then_the_final_one,
    "spark_a_run_without_failures_ends_succeeded": a_run_without_failures_ends_succeeded,
    "spark_grouping_keys_are_job_phase_and_outcome_only": grouping_keys_are_job_phase_and_outcome_only,
    "spark_an_unreachable_gateway_never_fails_the_job": an_unreachable_gateway_never_fails_the_job,
    "spark_a_failing_tracker_is_logged_once_and_the_reporter_goes_on": a_failing_tracker_is_logged_once_and_the_reporter_goes_on,
    "spark_start_only_for_bronze_with_an_address": start_only_for_bronze_with_an_address,
    "spark_the_final_push_of_a_session_ends_within_the_budget": the_final_push_of_a_session_ends_within_the_budget,
    "spark_a_slow_final_read_ends_in_an_unknown_outcome": a_slow_final_read_ends_in_an_unknown_outcome,
    "spark_a_slow_periodic_read_that_ends_after_stop_publishes_nothing": a_slow_periodic_read_that_ends_after_stop_publishes_nothing,
    "spark_a_late_periodic_read_that_fails_writes_nothing": a_late_periodic_read_that_fails_writes_nothing,
    "spark_a_periodic_push_in_flight_at_stop_leaves_no_running_group": a_periodic_push_in_flight_at_stop_leaves_no_running_group,
    "spark_a_push_applied_after_its_deadline_is_older_than_the_final_group": (a_push_that_the_gateway_applies_after_its_deadline_is_older_than_the_final_group),
    "spark_a_final_read_that_fails_ends_in_an_unknown_outcome": a_final_read_that_fails_ends_in_an_unknown_outcome,
    "spark_a_second_stop_sends_nothing": a_second_stop_sends_nothing,
    "spark_the_final_read_comes_before_the_session_stops": the_final_read_comes_before_the_session_stops,
    "spark_an_unreachable_gateway_still_stops_the_session": an_unreachable_gateway_still_stops_the_session,
    "spark_catalog_and_phase_table_know_the_spark_group": catalog_and_phase_table_know_the_spark_group,
}
