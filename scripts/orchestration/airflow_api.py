"""A small client of the Airflow 3 REST API for the host, used by the supervisor's reconciliation and the transform DAG's E2E runner.

The host holds the session's JWT secret (the supervisor wrote it under the ignored ``data/orchestration/`` folder), so it signs its own short-lived token for
the API server, which listens on the loopback only. No password file is read: the generated simple-auth passwords live inside the container. The token is
never logged and never leaves this process except in the ``Authorization`` header of a request to the loopback API port.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import http.client
import json
import re
import socket
import threading
import time
from datetime import timedelta
from typing import Any

from scripts.lakehouse.date_header import http_date

TOKEN_SECONDS = 600
AUDIENCE = "apache-airflow"
TERMINAL_RUN_STATES = ("success", "failed")
PAGE_SIZE = 100
TASK_LIMIT = 200
# Airflow 3.4.1 (apache_airflow_core, airflow/api_fastapi): the run listing filters updated_at by <name>_gte (common/parameters/range.py:191, routes/public/
# dag_run.py:534), a column set on insert and on every update (models/dagrun.py:313). The audit log row's ID (models/log.py:67, an integer primary key that
# the database assigns on insert) is its order: the listing sorts by it (event_logs.py:130 and 142, order_by event_log_id, a leading "-" for descending:
# common/parameters/sort.py:122-131), and no filter bounds it (the filters of event_logs.py:161-186 name no ID); rows with no time are never listed (:251)
RUNS_WINDOW = "updated_at_gte"
WINDOW_FORM = "%Y-%m-%dT%H:%M:%SZ"
# Airflow 3.4.1 (core_api/datamodels/dag_run.py:190, task_instances.py:127): a listing's reply holds its rows and total_entries, and, for the cursor mode, these
# three members, which an offset request leaves null: a total_entries_limit caps the total, a next_cursor names a next page and a previous_cursor a previous one
CURSOR_MEMBERS = ("total_entries_limit", "next_cursor", "previous_cursor")
TASK_ID = re.compile(r"[A-Za-z0-9_.-]{1,250}")  # Airflow's task key (validate_key: KEY_REGEX, at most 250 characters), ASCII only
TASK_STATES = frozenset(  # Airflow's TaskInstanceState; None is a task instance the scheduler has not yet set (airflow.utils.state)
    {
        "removed",
        "scheduled",
        "queued",
        "running",
        "success",
        "restarting",
        "failed",
        "up_for_retry",
        "up_for_reschedule",
        "upstream_failed",
        "skipped",
        "deferred",
        "awaiting_input",
    }
)


class NamedTwice(ValueError):
    """A JSON object of an answer names one key twice."""


def unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise NamedTwice("a key is named twice")
    return found


class AirflowApiError(Exception):
    """The API answered with a status the caller did not expect, or could not be reached."""


class PartialListing(AirflowApiError):
    """A listing that could not be shown complete on its one page, with ``rows``: every row of that page, as the API answered them."""

    def __init__(self, message: str, rows: list[Any]) -> None:
        super().__init__(message)
        self.rows = rows


def another_page(page: dict[str, Any], key: str, *, whole: bool = True) -> str | None:
    """Why an Airflow listing's reply, the first page of an offset request, does not show its listing whole, or None. The reply holds its rows (``key``)
    and ``total_entries`` and no other member except the cursor mode's three, which stay null: a cursor, a capped total or a member of no listing model
    (a next link) names another page or another pagination mode. The reply's total is a whole number (not a bool) equal to its row count; with ``whole``
    False, a total above the row count is allowed (the caller proves what the page reaches) and a total below it is still refused."""
    rows, total = page.get(key), page.get("total_entries")
    if set(page) - {key, "total_entries", *CURSOR_MEMBERS}:
        return "its reply holds a member that no listing page has"
    if any(page.get(name) is not None for name in CURSOR_MEMBERS):
        return "its reply names a cursor or a capped total"
    if type(total) is not int or not isinstance(rows, list):
        return "its reply holds no row list or no whole total"
    if total == len(rows) or (not whole and total > len(rows)):
        return None
    return f"its reply names {total} rows and its one page holds {len(rows)}"


def unreached(rows: list[Any], after_id: int) -> str | None:
    """Why a page of an audit log listing sorted newest first does not show every row whose ID is above ``after_id``, or None. Every row names its ID (a
    whole number, not a bool), the IDs fall strictly from row to row (a page in any other order is no newest page) and the oldest row on the page is at or
    below ``after_id``: a row above ``after_id`` that the page does not hold would be older than the page's oldest row."""
    named = [row.get("event_log_id") if isinstance(row, dict) else None for row in rows]
    ids = [item for item in named if type(item) is int]
    if not ids or len(ids) != len(named):
        return "its page holds no row or a row that names no ID"
    if any(newer <= older for newer, older in zip(ids, ids[1:], strict=False)):
        return "its rows do not fall by ID from the newest"
    return None if ids[-1] <= after_id else "its page does not reach the last row that the plan saw"


def window_of(dates: list[str] | None) -> str | None:
    """The window start that one reply's Date headers give: the single Date header's time less one second (the header has whole seconds), as the
    ``YYYY-MM-DDTHH:MM:SSZ`` that the window filters take; None when the reply holds none, more than one or one that ``http_date`` refuses."""
    moment = http_date(dates[0]) if dates and len(dates) == 1 else None
    return None if moment is None else (moment - timedelta(seconds=1)).strftime(WINDOW_FORM)


def abort_connection(connection: socket.socket, expired: threading.Event) -> None:
    expired.set()
    with contextlib.suppress(OSError):
        connection.shutdown(socket.SHUT_RDWR)


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def sign_token(secret: str, user: str = "admin", role: str = "ADMIN", seconds: int = TOKEN_SECONDS) -> str:
    now = int(time.time())
    header = b64(json.dumps({"alg": "HS512", "typ": "JWT"}, separators=(",", ":")).encode())
    claims = b64(
        json.dumps({"sub": user, "role": role, "teams": [], "aud": AUDIENCE, "iat": now, "nbf": now - 5, "exp": now + seconds}, separators=(",", ":")).encode()
    )
    signature = hmac.new(secret.encode(), f"{header}.{claims}".encode(), hashlib.sha512).digest()
    return f"{header}.{claims}.{b64(signature)}"


class AirflowApi:
    """Requests to ``http://127.0.0.1:<port>/api/v2`` with a token signed by the session's JWT secret.

    ``deadline`` is an optional ``time.monotonic()`` time that bounds the whole read. A request that would start after it raises ``AirflowApiError``.
    A request that starts before it ends at the deadline whatever its state: a timer shuts the socket down, so a connect, a header or a body that keeps
    arriving in small groups cannot outlast it, and the request's socket is closed. A response that completes after the deadline is an error too.
    """

    def __init__(self, port: int, jwt_secret: str, timeout: float = 30.0, deadline: float | None = None) -> None:
        self.port = port
        self._secret = jwt_secret
        self.timeout = timeout
        self.deadline = deadline
        self.replied = False
        self.first_window: str | None = None
        self.readings: list[tuple[str | None, float]] = []

    def window_start(self) -> str | None:
        """The Airflow server's own time, as the start of a window: the Date header of the first reply this client received, less one second (``window_of``).
        None before any reply, and when that reply gave no usable Date. The local clock plays no part: a row that the server changed after that reply is at or
        after this time on the server's own clock."""
        return self.first_window

    def clock_readings(self) -> list[dict[str, Any]]:
        """Every reply this client received, in order: its Date header's text (None when the reply held none or more than one) and this machine's wall
        clock (epoch seconds) when its headers came. Whether the two clocks agree is for the reader to decide: this client trusts neither."""
        return [{"date": date, "local": local} for date, local in self.readings]

    def __repr__(self) -> str:
        return f"AirflowApi(127.0.0.1:{self.port})"

    def request(self, method: str, path: str, body: dict[str, Any] | None = None, expect: tuple[int, ...] = (200,)) -> Any:
        timeout = self.timeout
        if self.deadline is not None:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise AirflowApiError(f"{method} {path}: the deadline of the read passed")
            timeout = min(timeout, remaining)
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        expired = threading.Event()
        watchdog = None
        headers = {"Authorization": f"Bearer {sign_token(self._secret)}", "Content-Type": "application/json"}
        try:
            connection.connect()
            if self.deadline is not None and connection.sock is not None:
                watchdog = threading.Timer(max(self.deadline - time.monotonic(), 0.0), abort_connection, (connection.sock, expired))
                watchdog.daemon = True
                watchdog.start()
            connection.request(method, f"/api/v2{path}", body=None if body is None else json.dumps(body).encode(), headers=headers)
            response = connection.getresponse()
            dates = response.headers.get_all("Date")
            self.readings.append((dates[0] if dates is not None and len(dates) == 1 else None, time.time()))
            if not self.replied:
                self.replied, self.first_window = True, window_of(dates)
            status, raw = response.status, response.read()
        except (OSError, http.client.HTTPException) as error:
            late = expired.is_set() or (self.deadline is not None and time.monotonic() >= self.deadline)
            raise AirflowApiError(f"{method} {path}: {'the deadline of the read passed' if late else type(error).__name__}") from None
        finally:
            if watchdog is not None:
                watchdog.cancel()
            connection.close()
        if expired.is_set() or (self.deadline is not None and time.monotonic() >= self.deadline):
            raise AirflowApiError(f"{method} {path}: the deadline of the read passed")
        if status not in expect:
            raise AirflowApiError(f"{method} {path}: status {status}: {raw.decode(errors='replace')[:300]}")
        try:
            return json.loads(raw, object_pairs_hook=unique_pairs) if raw else None
        except NamedTwice:
            raise AirflowApiError(f"{method} {path}: the answer has a key named twice") from None
        except (ValueError, RecursionError):  # not UTF-8, not JSON or nested past the decoder: no answer was read
            raise AirflowApiError(f"{method} {path}: the answer is not JSON") from None

    def dag(self, dag_id: str) -> dict[str, Any] | None:
        """The DAG's record, or None while the DAG processor has not parsed it."""
        try:
            found: dict[str, Any] = self.request("GET", f"/dags/{dag_id}")
        except AirflowApiError as error:
            if "status 404" in str(error):
                return None
            raise
        return found

    def import_errors(self) -> list[dict[str, Any]]:
        """The DAG files the DAG processor could not import."""
        found: list[dict[str, Any]] = self.request("GET", "/importErrors")["import_errors"]
        return found

    def unpause(self, dag_id: str) -> None:
        """Let the scheduler run the DAG's runs (DAGs start paused)."""
        self.request("PATCH", f"/dags/{dag_id}", {"is_paused": False})

    def pause(self, dag_id: str) -> None:
        """Stop the scheduler from starting the DAG's runs and tasks; a queued run stays queued until it is marked or the DAG is unpaused."""
        self.request("PATCH", f"/dags/{dag_id}", {"is_paused": True})

    def trigger(self, dag_id: str, dag_run_id: str, conf: dict[str, Any], note: str | None = None) -> dict[str, Any]:
        """Start a manual run with a run ID and a configuration. A ``note`` is stored on the run, and a run read returns it."""
        body: dict[str, Any] = {"dag_run_id": dag_run_id, "logical_date": None, "conf": conf}
        if note is not None:
            body["note"] = note
        started: dict[str, Any] = self.request("POST", f"/dags/{dag_id}/dagRuns", body)
        return started

    def run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        """A DAG run's record; ``state`` is queued, running, success or failed, and ``note`` is the note the run was started with, if any."""
        found: dict[str, Any] = self.request("GET", f"/dags/{dag_id}/dagRuns/{dag_run_id}")
        return found

    def task_states(self, dag_id: str, dag_run_id: str) -> dict[str, str | None]:
        """The state of every task instance of a run, by task ID, or by ``task_id[index]`` for an instance of a mapped task. ``AirflowApiError`` when the
        answer does not list every task instance on its one page (``another_page``), holds more than the limit it was asked for, holds no row (Airflow makes a
        run's task instances with the run), holds a row that is not an object of the asked DAG and run, a task ID of Airflow's key form, a map index (-1 for
        an instance that is not mapped) and a ``state`` member that is null or a state of ``TASK_STATES`` (a row with no ``state`` member is malformed), or
        names one task instance twice (checked on the raw rows)."""
        page = self.request("GET", f"/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances?limit={TASK_LIMIT}")
        found = page.get("task_instances") if isinstance(page, dict) else None
        if not isinstance(found, list) or len(found) > TASK_LIMIT or another_page(page, "task_instances") is not None:
            raise AirflowApiError(f"the task list of run {dag_run_id} is incomplete")
        if not found:
            raise AirflowApiError(f"the task list of run {dag_run_id} is empty")
        if any(not isinstance(item, dict) or item.get("dag_id") != dag_id or item.get("dag_run_id") != dag_run_id for item in found):
            raise AirflowApiError(f"the task list of run {dag_run_id} holds a row that is not of its DAG and run")
        if any(not isinstance(item.get("task_id"), str) or not TASK_ID.fullmatch(item["task_id"]) for item in found):
            raise AirflowApiError(f"the task list of run {dag_run_id} holds a row without a task ID of its form")
        if any(type(item.get("map_index")) is not int or item["map_index"] < -1 for item in found):
            raise AirflowApiError(f"the task list of run {dag_run_id} holds a row without a map index")
        if any("state" not in item or not (item["state"] is None or (isinstance(item["state"], str) and item["state"] in TASK_STATES)) for item in found):
            raise AirflowApiError(f"the task list of run {dag_run_id} holds a row with no task state of its set")
        states = {item["task_id"] + (f"[{item['map_index']}]" if item["map_index"] >= 0 else ""): item["state"] for item in found}
        if len(states) != len(found):  # a task instance is read once: a repeated one is refused, never collapsed
            raise AirflowApiError(f"the task list of run {dag_run_id} names one task instance twice")
        return states

    def mark_failed(self, dag_id: str, dag_run_id: str) -> None:
        """Mark a DAG run failed by hand."""
        self.request("PATCH", f"/dags/{dag_id}/dagRuns/{dag_run_id}", {"state": "failed"})

    def clear(self, dag_id: str, dag_run_id: str, task_ids: list[str]) -> None:
        """Clear task instances of a run so the scheduler runs them again (a new try)."""
        self.request(
            "POST",
            f"/dags/{dag_id}/clearTaskInstances",
            {"dry_run": False, "dag_run_id": dag_run_id, "task_ids": task_ids, "only_failed": False, "reset_dag_runs": True},
        )

    def runs(self, dag_id: str, states: tuple[str, ...] = (), since: str | None = None) -> list[dict[str, Any]]:
        """The DAG's runs, newest first, optionally only those in the given states and only those changed at or after ``since`` (a UTC time), read from the
        listing's one page.

        ``AirflowApiError`` when the listing cannot be shown complete on its one page (``page``). Every row is returned as the API answered it, a
        malformed or repeated one included: its reader judges each row.
        """
        query = ["order_by=-run_after", *[f"state={state}" for state in states], *([] if since is None else [f"{RUNS_WINDOW}={since}"])]
        return self.page(f"/dags/{dag_id}/dagRuns", query, "dag_runs", f"the DAG run listing of {dag_id}")

    def events(self, pattern: str, after_id: int = 0) -> list[dict[str, Any]]:
        """The rows of the audit log (``eventLogs``) whose event name holds ``pattern``, newest first by ID, read from the listing's one page: every row whose
        ID is above ``after_id``, and the rows below it that the page holds. Rows are placed by the log's own ID, which the database assigns in order on insert
        and never by their time, so a clock that stepped back changes nothing. The page is whole when its total is its row count, or when its oldest row is
        at or below ``after_id`` (``unreached``: every row above it is then on the page); otherwise ``PartialListing``. A pause or an unpause through the API
        is a ``patch_dag`` row (``patch_dags`` or ``bulk_dags`` for many DAGs at once)."""
        if type(after_id) is not int or after_id < 0:
            raise AirflowApiError("the audit log's last row ID is a whole number of 0 or more")
        query = [f"event_pattern={pattern}", "order_by=-event_log_id"]
        return self.page("/eventLogs", query, "event_logs", f"the event log for {pattern}", after_id)

    def newest_event_id(self) -> int:
        """The ID of the newest row of the audit log, whatever its event, or 0 when the log holds no row. ``AirflowApiError`` when the answer is not one
        row (or none) with the whole total of a listing, or names a row without an ID of 1 or more."""
        page = self.request("GET", "/eventLogs?limit=1&order_by=-event_log_id")
        rows = page.get("event_logs") if isinstance(page, dict) else None
        if not isinstance(rows, list) or len(rows) > 1 or another_page(page, "event_logs", whole=False) is not None:
            raise AirflowApiError("the newest row of the audit log was not read")
        if not rows:
            if page["total_entries"] != 0:
                raise AirflowApiError("the newest row of the audit log was not read")
            return 0
        newest = rows[0].get("event_log_id") if isinstance(rows[0], dict) else None
        if type(newest) is not int or newest < 1:
            raise AirflowApiError("the newest row of the audit log names no ID")
        return newest

    def page(self, path: str, query: list[str], key: str, what: str, after_id: int | None = None) -> list[Any]:
        """Every row of a listing whose one page holds ``key`` and ``total_entries``, as the API answered it: a row that is not an object, lacks its ID or
        repeats another row's ID is returned, never dropped, so its reader counts it as one unread row. The listing is never followed past its first page:
        a page that names another page by any signal (``another_page``: a cursor, a capped total, a total that is not its row count, a member of no listing
        model, no whole total) raises ``PartialListing`` with the page's rows, so a reader can still judge them; a page of more rows than its limit answers
        no request that was sent, so it raises with no rows, as does a failed request or a page with no row list. With ``after_id`` (an audit log page
        sorted newest first) a total above the page's rows is allowed when the page reaches ``after_id`` (``unreached``)."""
        try:
            page = self.request("GET", f"{path}?{'&'.join([f'limit={PAGE_SIZE}', *query])}")
        except ValueError:
            raise PartialListing(f"a page of {what} is not JSON", []) from None
        except AirflowApiError as error:
            raise PartialListing(str(error), []) from None
        listed = page.get(key) if isinstance(page, dict) else None
        if not isinstance(listed, list):
            raise PartialListing(f"{what} has no row list", [])
        if len(listed) > PAGE_SIZE:
            raise PartialListing(f"a page of {what} holds more rows than its limit", [])
        if (why := another_page(page, whole=after_id is None, key=key)) is not None:
            raise PartialListing(f"{what}: {why}", listed)
        if after_id is not None and page["total_entries"] > len(listed) and (why := unreached(listed, after_id)) is not None:
            raise PartialListing(f"{what}: {why}", listed)
        return listed
