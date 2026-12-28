"""The state of the AWS catalog setup job, kept where the job runs: write-once S3 records, a leased lock per principal and the host launch hold.

The setup runs as a one-off task on the host, so it has no checkout folder to keep local state in. Three things lived there and live here now:

- The namespace approvals are write-once objects ``<prefix>/approvals/<identity>.json``, created with ``IfNoneMatch="*"``. A second approval for the same
  identity never replaces the first.
- The lock of one principal (P11) is the lease object ``<prefix>/locks/<role>.json`` (``scripts.lakehouse.object_lease``). It is created with
  ``IfNoneMatch="*"``, replaced only with ``IfMatch`` on the version that was read (after its own expiry) and released by writing its expiry as zero at the
  version this run holds. Its expiry is the step's absolute deadline plus the longest a pair write past that deadline is awaited, so a lease that has
  expired belongs to a run that can no longer change anything. A crashed task leaves its lease; the next run waits for it, at most to the end of its own
  wait bound, then refuses with the expiry time.
- The mark of an unconfirmed pair write is the object ``<prefix>/pending/<role>.json``, which holds the time until which the write may still commit.
- The launch hold (P5) is the services apply lock parameter, which every host launch honours. The setup creates it without overwrite with a token that
  ``services_apply resolve`` accepts, waits the longest time a launch admitted before the hold can still need to reach RunTask, proves that no job task of
  the project is without a confirmed end (a task ECS cannot describe is unknown, and unknown is never safe), and deletes the hold only with its own token.
  After a pair write that may still commit the hold stays, so no job starts on an unknown pair. A services apply that holds the parameter stops the setup.

Every request is bounded by the step's absolute deadline: each client is built with connect and read timeouts that are no longer than the time left, and no
call starts after the deadline. The writes that undo or mark something (lease release, pending mark, hold release) take their own short window instead.

Nothing here holds a secret: records and parameters name identities, roles, times and random tokens only.
"""

from __future__ import annotations

import contextlib
import json
import socket
import sys
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError, ConnectTimeoutError, ReadTimeoutError

from orchestration.ecs_adapter import FamilyNames
from scripts import data_key
from scripts.infrastructure.aws_answers import (
    MalformedAnswer,
    body_bytes,
    error_code,
    mapping,
    member,
    members,
    next_token,
    optional_member,
    refusal_code,
    refused,
)
from scripts.infrastructure.secret_store import answer_text, lock_token, shown_holder
from scripts.lakehouse import object_lease
from scripts.lakehouse.object_lease import utc

PREFIX = "lakehouse/catalog_setup"
POLL_SECONDS = 0.2
# The longest a pair write past its deadline may still commit: botocore's own bound for one call (secret_store.CLIENT_OPTIONS) plus the wait for it.
WRITE_MAY_COMMIT_SECONDS = 90.0
CONNECT_SECONDS = 5.0
READ_SECONDS = 10.0
# The wait after the hold is taken. A launch that read the hold as clear within orchestration.ecs_preflight.SEND_AUTHORIZATION_SECONDS (10 s) before it was set
# can still send RunTask, which orchestration.ecs_adapter.send_config answers within 5 s to connect and 10 s to read: 25 s in all. This is the 30 s that
# scripts.infrastructure.services_apply.HOLD_SETTLE_SECONDS waits for the same window; the E2E compares all four numbers.
DRAIN_SECONDS = 30.0
# ECS lists and describes tasks with eventual consistency, so a task that cannot be described yet is unknown, not ended.
UNKNOWN_WAIT_SECONDS = 30.0
UNKNOWN_POLL_SECONDS = 2.0
# The window of a write that undoes or marks something and so must run even when the step deadline has passed.
RELEASE_SECONDS = 10.0
DESCRIBE_LIMIT = 100
MAX_PAGES = 50
GROUP_PREFIX = "family:"
TERMINAL = ("STOPPED", "DELETED")
DESIRED_STATUSES = ("RUNNING", "STOPPED")
MISSING_CODES = ("NoSuchKey", "404", "NotFound")
REFUSED_CODES = ("PreconditionFailed", "412", "ConditionalRequestConflict", "409")
TIMEOUTS = (ConnectTimeoutError, ReadTimeoutError)
HOLD_HOLDER = "catalog-setup"
RESOLVE = "services_apply resolve --statement '<what you checked>' --token"
Clock = Callable[[], float]
Clients = Callable[[str, float], Any]


class StateError(object_lease.StoreError):
    """A state step failed; ``code`` names the step and the message holds no value. ``unconfirmed`` is true when a write may still have happened."""

    def __init__(self, code: str, message: str, *, unconfirmed: bool = False) -> None:
        super().__init__(message)
        self.code, self.unconfirmed = code, unconfirmed


def write_error(code: str, what: str, error: Exception) -> StateError:
    """The error of a failed write. Only a refusal of S3 and a request that was never sent show that nothing was written."""
    if refused(error):
        return StateError(code, f"{what} failed ({error_code(error)})")
    return StateError(code, f"{what} is unconfirmed ({error_code(error)})", unconfirmed=True)


def version_of(reply: dict[str, Any], key: str, *, unconfirmed: bool) -> str:
    """The version (ETag) in the answer of a read or a write. Without it no later write can name the version that it replaces."""
    found = reply.get("ETag")
    if not isinstance(found, str) or not found:
        raise StateError("state", f"{key} was answered without its version", unconfirmed=unconfirmed)
    return found


def client_options(left: float) -> dict[str, Any]:
    """The botocore options of one call: connect and read limits that are no longer than the time left, and one attempt."""
    return {"connect_timeout": min(CONNECT_SECONDS, left), "read_timeout": min(READ_SECONDS, left), "retries": {"total_max_attempts": 1, "mode": "standard"}}


class Deadline:
    """One absolute deadline on a monotonic clock."""

    def __init__(self, end: float, clock: Clock = time.monotonic) -> None:
        self.end, self.clock = end, clock

    @classmethod
    def after(cls, seconds: float, clock: Clock = time.monotonic) -> Deadline:
        return cls(clock() + seconds, clock)

    def seconds_left(self) -> float:
        return self.end - self.clock()

    def left(self, what: str) -> float:
        """The seconds left; a call that would start after the deadline raises instead."""
        left = self.seconds_left()
        if left <= 0:
            raise StateError("deadline", f"{what} would start after the step deadline")
        return left


def hang_up(body: Any) -> None:
    """Interrupt a read that is blocked on a response body. ``close`` waits for the blocked read, so the socket under the body is shut first (the path
    through the SDK's streaming body and urllib3 is the only way to reach it), and the body is then closed without waiting."""
    with contextlib.suppress(Exception):
        body._raw_stream._fp.fp.raw._sock.shutdown(socket.SHUT_RDWR)
    threading.Thread(target=body.close, name="body-close", daemon=True).start()


def run_bounded[T](call: Callable[[], T], window: Deadline, what: str, *, abort: Callable[[], None] | None = None) -> T:
    """Run ``call`` and return when it ends or when ``window`` ends, whichever comes first. A socket timeout bounds one read, not the whole exchange: a peer
    that sends a few bytes inside every read timeout, a client that is still being set up and a credential refresh all outlast it. At the deadline ``abort``
    (the close of a body) is run and the call raises with ``unconfirmed`` set, because the work may still finish; the abandoned thread ends with its own
    socket timeouts."""
    left = window.left(what)
    results: list[T] = []
    failures: list[BaseException] = []
    finished = threading.Event()

    def work() -> None:
        try:
            results.append(call())
        except BaseException as error:
            failures.append(error)
        finally:
            finished.set()

    threading.Thread(target=work, name="bounded-call", daemon=True).start()
    if not finished.wait(left):
        if abort is not None:
            with contextlib.suppress(Exception):
                abort()
        raise StateError("deadline", f"{what} got no answer before the deadline", unconfirmed=True)
    if failures:
        raise failures[0]
    return results[0]


class CatalogState:
    """The S3 records of the setup. ``clients(service, seconds_left)`` gives an S3 client of the job's task role whose timeouts fit the time left;
    ``clock`` is wall-clock seconds and ``monotonic`` the clock of the deadlines."""

    def __init__(
        self,
        clients: Clients,
        bucket: str,
        *,
        deadline: Deadline | None = None,
        clock: Clock = time.time,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Clock = time.monotonic,
    ) -> None:
        self.clients, self.bucket, self.deadline, self.clock, self.sleep, self.monotonic = clients, bucket, deadline, clock, sleep, monotonic

    def bounded(self, deadline: Deadline) -> CatalogState:
        """The same records with every call held to the absolute deadline."""
        return CatalogState(self.clients, self.bucket, deadline=deadline, clock=self.clock, sleep=self.sleep, monotonic=self.monotonic)

    def own_window(self) -> Deadline:
        return Deadline.after(RELEASE_SECONDS, self.monotonic)

    def bound(self, window: Deadline | None = None) -> Deadline:
        found = window or self.deadline
        if found is None:
            raise StateError("deadline", "the state was used without a step deadline")
        return found

    def call(self, operation: str, *, window: Deadline | None = None, **arguments: Any) -> Any:
        """One S3 call within the step deadline, or within ``window`` for a write that undoes or marks something. A call that gets no answer in time
        raises with ``unconfirmed`` set. The failure of the call is named where the call runs, so an exception that interrupts the wait for it (the alarm of a
        task deadline) reaches the caller as it is."""
        bound = self.bound(window)
        left = bound.left(operation)

        def ask() -> dict[str, Any]:
            try:
                return mapping(getattr(self.clients("s3", left), operation)(Bucket=self.bucket, **arguments))
            except TIMEOUTS:
                raise StateError("deadline", f"{operation} got no answer before the step deadline", unconfirmed=True) from None
            except (ClientError, BotoCoreError, StateError):
                raise
            except Exception as error:  # an answer that the client cannot parse: the work may be done
                raise StateError("state", f"{operation} got an unreadable answer ({type(error).__name__})", unconfirmed=True) from None

        return run_bounded(ask, bound, operation)

    def key(self, kind: str, name: str) -> str:
        return f"{PREFIX}/{kind}/{name}.json"

    def read(self, key: str) -> tuple[dict[str, Any], str] | None:
        """The record and its version, or None when S3 answers that the key is absent. A denied or failed read is never read as absent. A read that gets no
        answer leaves no write behind, so its error is not ``unconfirmed``."""

        def body() -> bytes:
            try:
                return body_bytes(reply)
            except Exception as error:
                raise StateError("state", f"reading {key} failed ({error_code(error)})") from None

        try:
            reply = self.call("get_object", Key=key)
            data = run_bounded(body, self.bound(), f"reading {key}", abort=lambda: hang_up(reply["Body"]))
        except StateError as error:
            raise StateError(error.code, str(error)) from None
        except (ClientError, BotoCoreError) as error:
            if refusal_code(error) in MISSING_CODES:
                return None
            raise StateError("state", f"reading {key} failed ({error_code(error)})") from None
        try:
            document = json.loads(data)
        except (ValueError, RecursionError):
            raise StateError("state", f"{key} is not a record") from None
        if not isinstance(document, dict):
            raise StateError("state", f"{key} is not a record")
        return document, version_of(reply, key, unconfirmed=False)

    def create(self, key: str, document: dict[str, Any]) -> str | None:
        """Create the record only while the key is absent: its version, or None when it exists. A connection that is lost after it was made
        can hide a write that landed, so that error is ``unconfirmed`` (``write_error``), here and in ``replace``."""
        try:
            reply = self.call("put_object", Key=key, Body=json.dumps(document, sort_keys=True).encode(), IfNoneMatch="*", **data_key_arguments())
        except (ClientError, BotoCoreError) as error:
            if refusal_code(error) in REFUSED_CODES:
                return None
            raise write_error("state", f"writing {key}", error) from None
        return version_of(reply, key, unconfirmed=True)

    def replace(self, key: str, document: dict[str, Any], version: str, *, window: Deadline | None = None) -> str | None:
        """Replace the record only while it is still at this version: the new version, or None when another run replaced it since."""
        try:
            reply = self.call("put_object", window=window, Key=key, Body=json.dumps(document, sort_keys=True).encode(), IfMatch=version, **data_key_arguments())
        except (ClientError, BotoCoreError) as error:
            if refusal_code(error) in (*REFUSED_CODES, *MISSING_CODES):
                return None
            raise write_error("state", f"writing {key}", error) from None
        return version_of(reply, key, unconfirmed=True)

    def forget(self, key: str) -> None:
        """Delete a record only this run writes (a pending mark); a failed delete leaves a mark that expires by its own time."""
        with contextlib.suppress(ClientError, BotoCoreError, StateError):
            self.call("delete_object", window=self.own_window(), Key=key)

    def approval(self, identity: str) -> dict[str, Any] | None:
        found = self.read(self.key("approvals", identity))
        return None if found is None else found[0]

    def record_approval(self, identity: str, document: dict[str, Any]) -> None:
        """Store the approval once. The same approval again is accepted; another one for the same identity is refused."""
        if self.create(self.key("approvals", identity), {**document, "recorded_at_utc": utc(self.clock())}) is not None:
            return
        found = self.approval(identity)
        if found is None or {name: found.get(name) for name in document} != document:
            raise StateError("approval", f"{identity} already has another recorded namespace approval; it is never replaced")

    @contextlib.contextmanager
    def lease(self, role: str, *, wait: float, hold: float) -> Iterator[None]:
        """Hold the principal's lock for at most ``hold`` seconds, waiting at most ``wait`` seconds for it (P11).

        The lease is one object that only conditional writes change: it is created while absent, and an expired or released lease is replaced at the
        exact version that was read, so of two runs that read the same expired lease one wins. Release writes the expiry as zero at the version this run
        holds; it is never deleted, because a delete has no version condition on a general-purpose bucket.
        """
        try:
            held = object_lease.acquire(
                self,
                self.key("locks", role),
                {},
                expiry=lambda: self.clock() + hold,
                wait=wait,
                clock=self.clock,
                sleep=self.sleep,
                poll=POLL_SECONDS,
                pause=POLL_SECONDS,
            )
        except object_lease.LeaseBusy as busy:
            until = f"; its lease ends {busy.holder.get('expires_utc', 'at an unknown time')}" if busy.holder is not None else ""
            raise StateError("credentials", f"another update of principal {role} did not finish within {wait:g} s{until}") from None
        try:
            yield
        finally:
            # A lease that cannot be released expires by itself; the result of the step is not hidden by it.
            with contextlib.suppress(StateError):
                object_lease.release(self, held, window=self.own_window())

    def refuse_pending_write(self, role: str) -> None:
        """Stop while an earlier pair write of the principal may still commit: its mark stays until the write ends or its time has passed."""
        key = self.key("pending", role)
        try:
            found = self.read(key)
        except StateError:
            raise StateError("credentials", f"the pending-write mark of principal {role} cannot be read; no pair change is safe until it is resolved") from None
        if found is None:
            return
        until = found[0].get("until")
        if not isinstance(until, int | float) or isinstance(until, bool):
            raise StateError("credentials", f"the pending-write mark of principal {role} names no time; no pair change is safe until it is resolved")
        if until > self.clock():
            raise StateError("credentials", f"an earlier pair write of principal {role} may still commit until {utc(until)}; rerun after that")
        self.forget(key)

    def pending(self, role: str) -> PendingMark:
        return PendingMark(self, role)


def data_key_arguments() -> dict[str, Any]:
    """What a ``put_object`` of a setup record adds to name the data key. The bucket policy denies a write without it, so a task with no key fails here."""
    try:
        return data_key.put_arguments()
    except data_key.DataKeyError as error:
        raise StateError("state", f"the record cannot be written: {error}") from None


@dataclass(frozen=True)
class PendingMark:
    """The mark of one principal's unconfirmed pair write: ``set`` before the locks go, ``clear`` when the write ends. Both run in their own window,
    because the mark is written exactly when the step deadline has passed."""

    state: CatalogState
    role: str

    def set(self) -> None:
        key, until = self.state.key("pending", self.role), self.state.clock() + WRITE_MAY_COMMIT_SECONDS
        try:
            self.state.call(
                "put_object",
                window=self.state.own_window(),
                Key=key,
                Body=json.dumps({"until": until, "until_utc": utc(until)}).encode(),
                **data_key_arguments(),
            )
        except (ClientError, BotoCoreError) as error:
            raise write_error("credentials", f"writing the pending-write mark of principal {self.role}", error) from None

    def clear(self) -> None:
        self.state.forget(self.state.key("pending", self.role))


@dataclass(frozen=True)
class LaunchSpec:
    """What the launch guard names: the lock parameter, the cluster and the family names of the project's job tasks."""

    lock_parameter: str
    cluster: str
    names: FamilyNames


@dataclass
class Hold:
    """The launch hold this run took. ``keep`` leaves it in place after the step, for a pair write that may still commit."""

    token: str
    kept: bool = False

    def keep(self) -> None:
        self.kept = True


def new_token() -> str:
    """A hold token in the form ``services_apply resolve`` accepts."""
    return lock_token(HOLD_HOLDER)


class LaunchGuard:
    """The host launch hold and the proof that no job task of the project is live (P5)."""

    def __init__(
        self,
        clients: Clients,
        spec: LaunchSpec,
        *,
        drain: float = DRAIN_SECONDS,
        clock: Clock = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.clients, self.spec, self.drain, self.clock, self.sleep = clients, spec, drain, clock, sleep

    def call(self, service: str, operation: str, window: Deadline, **arguments: Any) -> Any:
        left = window.left(f"{service} {operation}")
        try:
            return mapping(run_bounded(lambda: getattr(self.clients(service, left), operation)(**arguments), window, f"{service} {operation}"))
        except TIMEOUTS:
            raise StateError("writer_try", f"{service} {operation} got no answer before its bound", unconfirmed=True) from None
        except (ClientError, BotoCoreError, StateError):
            raise
        except Exception as error:  # an answer that the client cannot parse: the work may be done
            raise StateError("writer_try", f"{service} {operation} got an unreadable answer ({type(error).__name__})", unconfirmed=True) from None

    @contextlib.contextmanager
    def no_live_writer_try(self, deadline: Deadline) -> Iterator[Hold]:
        """Hold the launch hold, wait for every launch admitted before it, and stop unless every job task of the project is confirmed ended.

        The deadline must leave room for the whole wait, or nothing is taken. The hold is released at the end unless the caller keeps it.
        """
        self.require_room(deadline)
        hold = Hold(new_token())
        self.take(hold.token, deadline)
        try:
            self.sleep(self.drain)
            self.prove_no_live_task(deadline)
            yield hold
        finally:
            failing = sys.exc_info()[0] is not None
            if not hold.kept:
                try:
                    self.release(hold.token)
                except StateError as error:
                    if not failing:
                        raise
                    sys.stderr.write(f"aws catalog setup: {error}\n")

    def require_room(self, deadline: Deadline) -> None:
        """Refuse a step whose deadline leaves no time for the wait after the hold, before the step changes anything."""
        if deadline.seconds_left() <= self.drain:
            raise StateError("writer_try", "the step deadline leaves no time to wait for the launches admitted before the hold, so nothing was changed")

    def take(self, token: str, deadline: Deadline) -> None:
        """Create the hold without overwrite. An answer that never came, or a connection that broke, leaves it unknown whether the hold exists, so the
        hold is released by its token before the step stops."""
        try:
            self.call("ssm", "put_parameter", deadline, Name=self.spec.lock_parameter, Value=token, Type="String", Overwrite=False)
        except ClientError as error:
            if refusal_code(error) != "ParameterAlreadyExists":
                raise StateError(
                    "writer_try", f"taking the host launch hold failed ({error_code(error)}); if it exists, clear it with {RESOLVE} {token}"
                ) from None
            raise StateError("writer_try", self.held_by_another(deadline)) from None
        except (BotoCoreError, StateError) as error:
            if isinstance(error, StateError) and not error.unconfirmed:
                raise
            with contextlib.suppress(StateError):
                self.release(token)
            raise StateError(
                "writer_try", f"taking the host launch hold got no answer; if it exists, clear it with {RESOLVE} {token}", unconfirmed=True
            ) from None

    def confirm(self, token: str, deadline: Deadline) -> None:
        """Refuse unless the hold still has this token. A pair write runs this just before it sends the value."""
        try:
            held = answer_text(self.call("ssm", "get_parameter", deadline, Name=self.spec.lock_parameter))
        except (ClientError, BotoCoreError) as error:
            raise StateError("writer_try", f"the host launch hold could not be read before a pair write ({error_code(error)}), so nothing is written") from None
        if held is None:
            raise StateError("writer_try", "the host launch hold was answered without a text value before a pair write, so nothing is written")
        if held != token:
            raise StateError("writer_try", "another holder has the host launch hold, so the pair is not written; rerun the step after that holder ends")

    def held_by_another(self, deadline: Deadline) -> str:
        holder = "an unreadable value"
        with contextlib.suppress(ClientError, BotoCoreError, StateError):
            holder = shown_holder(answer_text(self.call("ssm", "get_parameter", deadline, Name=self.spec.lock_parameter)))
        if holder.startswith(f"{HOLD_HOLDER}:"):
            leftover = f"a catalog setup holds or left the host launch hold ({holder})"
            return f"{leftover}; if no catalog setup task runs, confirm that and clear it with {RESOLVE} {holder}"
        return f"a services apply holds the host launch hold ({holder}), so no live writer try can be ruled out"

    def release(self, token: str) -> None:
        """Delete the hold only while it still holds this token, in its own window."""
        window = Deadline.after(RELEASE_SECONDS, self.clock)
        try:
            held = answer_text(self.call("ssm", "get_parameter", window, Name=self.spec.lock_parameter))
            if held is None:
                raise StateError("writer_try", "the host launch hold was answered without a text value")
            if held == token:
                self.call("ssm", "delete_parameter", window, Name=self.spec.lock_parameter)
        except ClientError as error:
            if refusal_code(error) == "ParameterNotFound":
                return
            raise StateError(
                "writer_try", f"the host launch hold stays; confirm that no catalog setup task runs, then clear it with {RESOLVE} {token}"
            ) from None
        except (BotoCoreError, StateError):
            raise StateError(
                "writer_try", f"the host launch hold stays; confirm that no catalog setup task runs, then clear it with {RESOLVE} {token}"
            ) from None

    def prove_no_live_task(self, deadline: Deadline) -> None:
        """Stop while a job task is live; wait, within a bound, for tasks ECS cannot confirm; stop when they stay unconfirmed."""
        end = self.clock() + UNKNOWN_WAIT_SECONDS
        while True:
            live, unknown = self.scan(deadline)
            if live:
                raise StateError("writer_try", f"{live} job task(s) of the project have no confirmed end; rerun after they end")
            if not unknown:
                return
            if self.clock() >= end:
                raise StateError("writer_try", f"{unknown} job task(s) of the project could not be confirmed ended, so no live writer try can be ruled out")
            self.sleep(UNKNOWN_POLL_SECONDS)

    def scan(self, deadline: Deadline) -> tuple[int, int]:
        """The job tasks of the project that are not ended and the tasks whose state cannot be confirmed, whatever their desired status."""
        arns: dict[str, None] = {}
        try:
            for desired in DESIRED_STATUSES:
                token: str | None = None
                for _ in range(MAX_PAGES):
                    page = self.call("ecs", "list_tasks", deadline, cluster=self.spec.cluster, desiredStatus=desired, **({"nextToken": token} if token else {}))
                    arns |= dict.fromkeys(members(page, "taskArns", str))
                    token = next_token(page)
                    if token is None:
                        break
                else:
                    raise StateError("writer_try", f"list-tasks has more than {MAX_PAGES} pages, so no live writer try can be ruled out")
            names = list(arns)
            live = unknown = 0
            for start in range(0, len(names), DESCRIBE_LIMIT):
                chunk = names[start : start + DESCRIBE_LIMIT]
                described = self.call("ecs", "describe_tasks", deadline, cluster=self.spec.cluster, tasks=chunk)
                tasks, failures = members(described, "tasks", dict), members(described, "failures", dict)
                answered = [member(task, "taskArn", str) for task in tasks] + [member(failure, "arn", str) for failure in failures]
                unknown += len(failures) + sum(1 for arn in chunk if arn not in answered)
                for task in tasks:
                    kind = self.kind(task)
                    ended = member(task, "lastStatus", str) in TERMINAL
                    if kind == "job" and not ended:
                        live += 1
                    elif kind is None and not ended:
                        unknown += 1
        except (ClientError, BotoCoreError) as error:
            raise StateError("writer_try", f"listing the job tasks failed ({error_code(error)}), so no live writer try can be ruled out") from None
        except MalformedAnswer as error:  # an empty list is the proof that no task runs, so nothing malformed may read as one
            raise StateError("writer_try", f"listing the job tasks failed ({error}), so no live writer try can be ruled out") from None
        return live, unknown

    def kind(self, task: dict[str, Any]) -> str | None:
        """``job`` for a task of a project job family, ``other`` for any other task, None when the task names neither group nor definition (ECS leaves out a
        member of a task that has no value for it)."""
        group, definition = optional_member(task, "group", str) or "", optional_member(task, "taskDefinitionArn", str) or ""
        grouped = group.removeprefix(GROUP_PREFIX) if group.startswith(GROUP_PREFIX) else ""
        defined = definition.rsplit("/", 1)[-1].rsplit(":", 1)[0] if "/" in definition else ""
        if self.spec.names.job_of(grouped) is not None or self.spec.names.job_of(defined) is not None:
            return "job"
        return "other" if grouped or defined else None
