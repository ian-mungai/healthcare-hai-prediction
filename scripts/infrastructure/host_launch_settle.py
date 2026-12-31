"""The host session's settle of launches (``orchestration/ecs_launch.py`` rule 11).

When the host is shown stopped, every claimed launch of the job families with no end record is ended as ``cancelled``: the family gate alone keeps such a
launch unresolved for good when ECS no longer describes its saved task. ``HostLaunchSettle.run`` reads the proof (host group at desired capacity 0 with no
instance, then no ACTIVE container instance in the cluster, then no task of a job host definition that ECS does not show STOPPED) and gives it to
``HostStopSettler``, which also needs the claim to be older than the RunTask send window plus a margin. Each launch is reported as a step line by run, job and
attempt, with the last 8 characters of a saved task ID, never an ARN. Every reply the proof reads is checked against a strict shape (``SHAPES`` and
``validated`` of ``ecs_answers``), and a mismatch builds no proof. The proof is read again immediately before each end write, a task that ECS lists and does not
identify holds every family, and the whole settle has one deadline (``SETTLE_SECONDS``). A failure is reported and never raised: the host-off stays
complete and reported, and the next stop or start repeats the settle.

The jobs are those of the job catalog (``load_tables``), the set the family gate and ``Launcher.validate`` use, so every family whose gate can be blocked is
visited, with one list of its family index. The launch records are read and written through the session's AWS CLI (``CliS3Client``), the same way the session
keeps its code run record: no new process kind. The Mac user's S3 policy already allows this: ``ManageLakehouseTables`` (get and put under ``lakehouse/``) and
``ReadAndManageApprovedBucketConfiguration`` (``ListBucket``, so an absent record answers NoSuchKey) in
``infra/iam/policies/healthcare_hai_prediction_s3_policy.json``.
"""

from __future__ import annotations

import io
import re
import sys
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError, EndpointConnectionError

from orchestration.ecs_launch import Clock, HostStopProof, HostStopSettler, LaunchError, S3LaunchStore, SettleResult, launch_record_prefix
from scripts import s3_listing
from scripts.infrastructure.ecs_answers import is_int, validated
from scripts.infrastructure.host_session import ARN_TEXT, AwsCallFailed, HostSessionError, Session, TerminationRequested
from scripts.infrastructure.render_project_config import REPO_ROOT

UNCONFIRMED_CODES = frozenset({"request_unconfirmed", "invalid_response"})
TASK_ID_LENGTH = 8
SHOWN_LIMIT = 300
SETTLE_SECONDS = 900  # one deadline for the whole settle: every proof read, record read and write counts against it
ENDED_STATES = frozenset({"STOPPED", "DELETED"})  # a task in either state runs no container


class CliS3Client:
    """The three S3 calls of ``S3LaunchStore`` (``get_object``, ``put_object``, ``list_objects_v2``) over the session's AWS CLI calls on its data bucket. An
    S3 answer with an error code becomes a ``ClientError`` with that code; a call with no confirmed answer becomes a ``BotoCoreError``, as the store expects.
    A read whose file is missing or does not have the ``ContentLength`` of its reply has no confirmed answer either. A listing page that does not say whether
    it is the last one, or a truncated one that names no next token, raises ``HostSessionError`` before the store reads
    it (``s3_listing.following``)."""

    def __init__(self, session: Session) -> None:
        self.session = session

    def call(self, operation: str, arguments: list[str]) -> dict[str, Any]:
        try:
            return self.session.call("s3api", operation, arguments)
        except AwsCallFailed as error:
            if error.code in UNCONFIRMED_CODES:
                raise EndpointConnectionError(endpoint_url="aws-cli") from None
            raise ClientError({"Error": {"Code": error.code}}, operation) from None

    def get_object(self, **arguments: Any) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="launch_record_") as folder:
            target = Path(folder) / "record"
            reply = self.call("get-object", ["--key", arguments["Key"], str(target)])
            length = reply.get("ContentLength")
            try:
                body = target.read_bytes()
            except OSError:
                raise EndpointConnectionError(endpoint_url="aws-cli") from None
            if not is_int(length) or len(body) != length:
                raise EndpointConnectionError(endpoint_url="aws-cli")
            return {"Body": io.BytesIO(body), "ETag": reply.get("ETag", "")}

    def put_object(self, **arguments: Any) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="launch_record_") as folder:
            body = Path(folder) / "record"
            body.write_bytes(arguments["Body"])
            options = ["--key", arguments["Key"], "--body", str(body), "--content-type", "application/json"]
            for name, option in (
                ("IfNoneMatch", "--if-none-match"),
                ("IfMatch", "--if-match"),
                ("ServerSideEncryption", "--server-side-encryption"),
                ("SSEKMSKeyId", "--ssekms-key-id"),
            ):
                if name in arguments:
                    options += [option, arguments[name]]
            if arguments.get("BucketKeyEnabled"):
                options.append("--bucket-key-enabled")
            return self.call("put-object", options)

    def list_objects_v2(self, **arguments: Any) -> dict[str, Any]:
        options = ["--prefix", arguments["Prefix"], "--no-paginate"]
        if "ContinuationToken" in arguments:
            options += ["--continuation-token", arguments["ContinuationToken"]]
        reply = self.call("list-objects-v2", options)
        prefix = arguments["Prefix"]
        s3_listing.following(reply, s3_listing.OBJECTS, lambda reason: HostSessionError(f"the launch record listing of {prefix} is refused: {reason}"))
        return reply


def chained_signal(error: BaseException, active: BaseException | None = None) -> BaseException | None:
    """The SIGINT or SIGTERM that an error is chained from, through its causes and contexts, or None. An error that carries a signal (the AWS runner raises
    ``LaunchesNotStopped`` from an interrupt) is that signal: the settle never hides it. The walk stops at ``active``, the exception that was already being
    handled when the settle began (the cleanup of a failed command): that one is what the caller raises already, and it must not relabel a later failure."""
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and current is not active and id(current) not in seen:
        if isinstance(current, KeyboardInterrupt | TerminationRequested):
            return current
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return None


def jobs_of_catalog() -> list[str]:
    """The jobs of the job catalog: the families the launch gate knows."""
    from orchestration.ecs_preflight import load_tables

    return sorted(load_tables(REPO_ROOT)[0]["jobs"])


def host_group(session: Session) -> dict[str, Any]:
    """The host group with its desired capacity and its instances. A reply of another shape or of another group raises ``HostSessionError``."""
    reply = session.call("autoscaling", "describe-auto-scaling-groups", ["--auto-scaling-group-names", session.names.group])
    group = validated(validated(reply, "groups", HostSessionError)["AutoScalingGroups"][0], "group", HostSessionError)
    if group["AutoScalingGroupName"] != session.names.group:
        raise HostSessionError("the host group reply names another group")
    return group


def active_container_instances(session: Session) -> int:
    """How many container instances of the cluster ECS lists as ACTIVE. A listing that was not read to its end raises ``HostSessionError``."""
    listing = validated(
        session.call("ecs", "list-container-instances", ["--cluster", session.names.cluster, "--status", "ACTIVE"]), "container_instances", HostSessionError
    )
    if "nextToken" in listing:
        raise HostSessionError("the container instance listing was not read to its end")
    return len(listing["containerInstanceArns"])


class HostLaunchSettle:
    """Reads the proof that the host is stopped and settles the launches of every job family on it, reporting through the session's steps."""

    def __init__(self, session: Session, jobs: Callable[[], Sequence[str]] = jobs_of_catalog) -> None:
        self.session = session
        self.jobs = jobs

    def read_proof(self, jobs: Sequence[str]) -> HostStopProof | None:
        """The proof, or None when the host group shows capacity (the host is not stopped). Every reply is checked by ``validated`` before it is used, and a
        mismatch raises ``HostSessionError``: no proof is built from a reply that is not what the proof expects."""
        session = self.session
        group = host_group(session)
        group_read_at = session.clock.wall()
        if group["DesiredCapacity"] != 0 or group["Instances"]:
            return None
        active = active_container_instances(session)
        instances_read_at = session.clock.wall()
        busy, unverified = self.busy_jobs(jobs)
        return HostStopProof(0, 0, group_read_at, active, instances_read_at, session.clock.wall(), busy, unverified)

    def busy_jobs(self, jobs: Sequence[str]) -> tuple[frozenset[str], bool]:
        """The jobs with a task that ECS does not show STOPPED, and whether ECS listed a task it could not identify. The discovery is strict: a listed task
        that is not described (a failure entry, such as a PROVISIONING task that DescribeTasks reports MISSING), a task whose group differs from its task
        definition family and a task of a family that is not the host definition of a known job each make every job busy and the result unverified, because
        the family of that task is not known. This differs from the cleanup helper of ``aws_tasks``, which drops a MISSING task because its callers stop
        tasks and a task that is gone needs no stop."""
        from scripts.infrastructure.aws_tasks import DESCRIBE_LIMIT

        session = self.session
        if session.job_names is None:
            raise HostSessionError("the session has no job task family names")
        definitions = {session.job_names.of(job): job for job in jobs}
        services = set(session.names.services.values())  # a project service task holds no job family's scratch folder
        arns = self.listed_tasks()
        busy: set[str] = set()
        unknown = False
        for start in range(0, len(arns), DESCRIBE_LIMIT):
            chunk = arns[start : start + DESCRIBE_LIMIT]
            reply = validated(
                session.call("ecs", "describe-tasks", ["--cluster", session.names.cluster, "--tasks", *chunk]), "task_description", HostSessionError
            )
            tasks = [validated(item, "task", HostSessionError) for item in reply["tasks"]]
            described = {task["taskArn"] for task in tasks}
            failed = {item.get("arn") for item in reply["failures"] if isinstance(item, dict)}
            if not described <= set(chunk) or not set(chunk) <= described | failed:
                raise HostSessionError("the task description does not account for the listed tasks")
            unknown = unknown or bool(reply["failures"])
            for task in tasks:
                if task["lastStatus"] in ENDED_STATES:
                    continue
                family = task["taskDefinitionArn"].rsplit("/", 1)[-1].rsplit(":", 1)[0]  # the shape check has shown that it is a full task definition ARN
                if family in services and family not in definitions and task["group"] == f"service:{family}":
                    continue  # a service task: Terraform names each service and its task definition alike, and no job host definition has that family
                if family not in definitions or task["group"] != f"family:{family}":
                    unknown = True
                else:
                    busy.add(definitions[family])
        return (frozenset(jobs), True) if unknown else (frozenset(busy), False)

    def listed_tasks(self) -> list[str]:
        """Every task ARN of the cluster with either desired status, each page checked by ``validated``. A repeated page token and too many pages raise: a
        listing that is not read to its end is no evidence that no task runs."""
        from scripts.infrastructure.aws_tasks import DESIRED_STATUSES, MAX_PAGES

        session = self.session
        arns: dict[str, None] = {}
        for desired in DESIRED_STATUSES:
            token: str | None = None
            seen: set[str] = set()
            for _ in range(MAX_PAGES):
                options = ["--cluster", session.names.cluster, "--desired-status", desired, "--no-paginate"]
                page = validated(session.call("ecs", "list-tasks", [*options, "--next-token", token] if token else options), "task_page", HostSessionError)
                arns |= dict.fromkeys(page["taskArns"])
                token = page.get("nextToken")
                if token is None:
                    break
                if token in seen:
                    raise HostSessionError("ECS repeated a page token of the task listing")
                seen.add(token)
            else:
                raise HostSessionError(f"the task listing has more than {MAX_PAGES} pages")
        return list(arns)

    def run(self, point: str) -> None:
        """Settle at ``point`` (``stop`` after a verified host-off, ``start`` before the capacity is raised). Reports every result, and any failure, as a step,
        and raises nothing but a signal: the settle is optional, so the host-off or the start goes on whatever the AWS runner or the stores raise. The whole
        settle has one deadline (``SETTLE_SECONDS``) that every AWS call counts against."""
        session = self.session
        active = sys.exc_info()[1]
        outer, begin = session.deadline, session.clock.now()
        session.deadline = begin + SETTLE_SECONDS if outer is None else min(begin + SETTLE_SECONDS, outer)
        try:
            self.settle(point)
        except (KeyboardInterrupt, TerminationRequested):
            raise
        except Exception as error:
            signal_error = chained_signal(error, active)
            if signal_error is not None:
                raise signal_error from None
            session.step("launch_settle_failed", f"{type(error).__name__}: {self.shown(error)}; the next stop or start repeats the settle")
        finally:
            session.deadline = outer

    def settle(self, point: str) -> None:
        session = self.session
        bucket = session.names.code_record_bucket
        if not bucket:
            session.step("launch_settle_skipped", "the session names no data bucket, so the launch records cannot be read")
            return
        jobs = list(self.jobs())
        proof = self.read_proof(jobs)
        if proof is None:
            if point != "start":
                session.step("launch_settle_skipped", "the host group shows capacity, so the host is not stopped")
            return
        store = S3LaunchStore(CliS3Client(session), bucket, launch_record_prefix())
        settler = HostStopSettler(store, Clock(wall=session.clock.wall), jobs, lambda: self.read_proof(jobs))
        settled = unresolved = failed = 0
        for job in jobs:
            try:
                for result in settler.settle_family(job, proof):
                    settled, unresolved = settled + (result.status == "settled"), unresolved + (result.status == "unresolved")
                    self.report(result)
            except (LaunchError, ClientError, EndpointConnectionError, HostSessionError) as error:
                failed += 1
                session.step("launch_settle_failed", f"{job}: {self.shown(error)}; the next stop or start repeats the settle")
        done = f"{settled} launch(es) cancelled, {unresolved} still unresolved"
        if failed:
            session.step("launch_settle_incomplete", f"{done}; {failed} job family(ies) not read to the end, so a launch may still be unresolved")
        else:
            session.step("launch_settle", done)

    def report(self, result: SettleResult) -> None:
        who = f"{result.run_id} {result.job} attempt {result.attempt}"
        task = f", saved task {result.saved_task[-TASK_ID_LENGTH:]}" if result.saved_task else ""
        name = {"settled": "launch_settled", "unresolved": "launch_unresolved"}.get(result.status, "launch_ended")
        detail = "cancelled: the host is stopped" if result.status == "settled" else self.shown(result.reason)
        self.session.step(name, f"{who}{task}: {detail}")

    @staticmethod
    def shown(text: object) -> str:
        """A failure text for the report: no ARN, and a limit on its length."""
        return ARN_TEXT.sub("<arn>", re.sub(r"\s+", " ", str(text)))[:SHOWN_LIMIT]
