"""Prepare a freshly started OpenMetadata server for the ingestion steps of the catalog task.

Runs in the ingestion image as ``python openmetadata_bootstrap.py``. It waits for the server within a deadline, replaces the default administrator password with
the one from the secret store (``OM_ADMIN_PASSWORD``, injected by the task definition), and writes the ingestion bot's token to an owner-only file. A rerun
changes nothing when the new password already works. On any failure it writes the abort file, which the deadline wrapper of the long-lived containers
watches, so a task with no usable server stops at once instead of running until its deadline. The routes are the ones of the OpenMetadata REST API as the
author knew them and are unproven against a real release. Output names steps and never prints a password or a token.
The deadline of a run (``Deadline``, ``Server``) and the reading of a whole catalog list (``whole_list``) are here for the other OpenMetadata scripts too, which
the persistent bootstrap task loads beside itself without the repository on its import path. So this module uses the standard library only.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import re
import signal
import string
import sys
import time
import urllib.parse
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

ADMIN_EMAIL = "admin@example.org"
FACTORY_LOGIN_VALUE = "admin"
REQUEST_SECONDS = 10
LATE_ALARM_SECONDS = 1.0
DETAIL_LIMIT = 300
# OpenMetadata 2.0.7 PasswordUtil.validatePassword (Passay 1.6.6): 8 to 56 characters, no white space, one upper case letter, one lower case letter,
# one digit and one special character; the ASCII specials of Passay's EnglishCharacterData.Special are string.punctuation.
POLICY_TEXT = (
    "the OpenMetadata password policy (8 to 56 characters, no white space, one upper case letter, one lower case letter, one digit and one special character)"
)


def call(method: str, url: str, body: Mapping[str, Any] | None = None, session: str = "") -> tuple[int, Any]:
    """Send one JSON request to a plain-HTTP address and return the status and parsed body. Status 0 means the server did not answer.

    A body that is not JSON (the server answers a changed password with the plain text ``Password Updated Successfully``) comes back as ``{"message": text}``.
    """
    parts = urllib.parse.urlsplit(url)
    headers = {"Content-Type": "application/json"}
    if session:
        headers["Authorization"] = f"Bearer {session}"
    connection = http.client.HTTPConnection(parts.hostname or "", parts.port, timeout=REQUEST_SECONDS)
    try:
        connection.request(method, parts.path + (f"?{parts.query}" if parts.query else ""), json.dumps(body) if body is not None else None, headers)
        reply = connection.getresponse()
        raw = reply.read()
        status = reply.status
    except (OSError, http.client.HTTPException):
        return 0, {}
    finally:
        connection.close()
    try:
        return status, json.loads(raw) if raw else {}
    except ValueError:
        return status, {"message": raw.decode("utf-8", "replace")}


def refusal_detail(status: int, reply: Any, *secrets: str) -> str:
    """Name the HTTP status and the server's message of a refused request; the given secrets are blanked and the text is cut short."""
    message = reply.get("message") if isinstance(reply, dict) else None
    text = " ".join(str(message).split())[:DETAIL_LIMIT] if message else "no message"
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return f"HTTP {status}: {text}" if status else "no answer from the server"


def password_problem(value: str) -> str:
    """Return a sentence that names the policy when the server would refuse ``value`` as a new administrator password, otherwise an empty string."""
    fine = (
        8 <= len(value) <= 56
        and re.search(r"\s", value) is None
        and any(character in string.ascii_uppercase for character in value)
        and any(character in string.ascii_lowercase for character in value)
        and any(character in string.digits for character in value)
        and any(character in string.punctuation for character in value)
    )
    return "" if fine else f"the stored administrator password breaks {POLICY_TEXT}; replace the stored parameter with a password that meets it"


def login(base: str, secret: str) -> str:
    """Return the session token of the administrator, or an empty string when the login is refused."""
    encoded = base64.b64encode(secret.encode()).decode()
    status, reply = call("POST", f"{base}/v1/users/login", {"email": ADMIN_EMAIL, "password": encoded})
    return str(reply.get("accessToken", "")) if status == 200 else ""


class DeadlinePassed(RuntimeError):
    """No time of the run is left."""


class CutOff(BaseException):
    """The timer of a request ran out. It is no Exception, so that no library under the request takes it for a network error and tries again."""


class ListFailed(RuntimeError):
    """A list of the catalog could not be read as one whole list."""


class ListChanged(ListFailed):
    """A list changed between two pages, so what was read is not one whole list."""


class Deadline:
    """The time that all requests of one run share. It sets a timer signal, so it works in the main thread only."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.limit = time.monotonic() + seconds

    def remaining(self) -> float:
        """The seconds left of the run. Raises DeadlinePassed when none is left."""
        left = self.limit - time.monotonic()
        if left <= 0:
            raise DeadlinePassed(f"no time is left of the {self.seconds} seconds of this run")
        return left

    def request(self, send: Callable[..., Any], *arguments: Any) -> Any:
        """The answer of one request to any service. It raises DeadlinePassed when no time is left, when the deadline cuts it and when it ends too late. The
        timer can end between any two steps, so all steps with the timer on are in this one function and not in a context manager. Under the default handler an
        alarm ends the process, and macOS can deliver the alarm of an ended timer a moment after the timer is off. So the earlier handler comes back only
        when no alarm is open: a late one is waited for, one that the request blocked is taken, and for one that did not come the harmless handler stays. A
        blocked alarm cannot hold a deadline, so then nothing is sent."""
        timing = came = False
        unused = 0.0

        def cut(_number: int, _frame: Any) -> None:
            nonlocal timing, came
            came = True
            if timing:
                timing = False
                raise CutOff

        if signal.SIGALRM in signal.pthread_sigmask(signal.SIG_BLOCK, []):
            raise DeadlinePassed("the alarm signal is blocked, so nothing can hold the deadline of this run")
        left = self.remaining()
        earlier = signal.signal(signal.SIGALRM, cut)
        try:
            try:
                timing = True
                signal.setitimer(signal.ITIMER_REAL, left)
                answer = send(*arguments)
            finally:
                timing = False
                unused, _ = signal.setitimer(signal.ITIMER_REAL, 0)
                latest = time.monotonic() + LATE_ALARM_SECONDS
                while not unused and not came and time.monotonic() < latest:
                    time.sleep(0.001)
                if signal.SIGALRM in signal.sigpending():
                    came = signal.sigwait({signal.SIGALRM}) == signal.SIGALRM
        except CutOff:
            raise DeadlinePassed(f"no time is left of the {self.seconds} seconds of this run") from None
        finally:
            if unused or came:
                signal.signal(signal.SIGALRM, earlier)
        self.remaining()
        return answer

    def pause(self, seconds: float) -> None:
        """Wait before the next request, at most until the deadline."""
        time.sleep(min(seconds, self.remaining()))
        self.remaining()


class Server(Deadline):
    """The OpenMetadata server of one run and the deadline that all requests of the run share."""

    def __init__(self, api: str, seconds: int) -> None:
        super().__init__(seconds)
        self.api, self.session = api, ""

    def call(self, method: str, route: str, body: Mapping[str, Any] | None = None) -> tuple[int, Any]:
        """The status and the body of one answer of ``route``, as the session that logged in."""
        return self.request(call, method, f"{self.api}{route}", body, self.session)

    def login(self, secret: str) -> bool:
        """Log in as the administrator for the next requests. The answer is False when the login is refused."""
        self.session = self.request(login, self.api, secret)
        return bool(self.session)

    def wait_until_healthy(self, poll_seconds: float) -> None:
        """Wait for the server. Raises DeadlinePassed with the reason when it is not healthy at the deadline, also when it answers too late."""
        try:
            while self.call("GET", "/v1/system/version")[0] != 200:
                self.pause(poll_seconds)
        except DeadlinePassed:
            raise DeadlinePassed(f"the server was not healthy within {self.seconds} seconds") from None

    def sign_in(self, secret: str, poll_seconds: float) -> bool:
        """Wait for the server and log in with the stored administrator password, which first replaces the factory one. The answer is whether it was replaced.
        Raises RuntimeError with the reason."""
        self.wait_until_healthy(poll_seconds)
        if self.login(secret):
            return False
        if not self.login(FACTORY_LOGIN_VALUE):
            raise RuntimeError("neither the stored administrator password nor the default one logs in")
        problem = password_problem(secret)
        if problem:
            raise RuntimeError(problem)
        # OpenMetadata 2.0.7 UserResource: POST /v1/users/login Base64-decodes the password (login encodes it); PUT /v1/users/changePassword passes the
        # ChangePasswordRequest fields to BasicAuthenticator.changeUserPwdWithOldPwd as they are, so these three fields are plain text.
        body = {"username": "admin", "oldPassword": FACTORY_LOGIN_VALUE, "newPassword": secret, "confirmPassword": secret, "requestType": "SELF"}
        status, reply = self.call("PUT", "/v1/users/changePassword", body)
        if status != 200:
            raise RuntimeError(f"the administrator password change was refused ({refusal_detail(status, reply, secret)})")
        if not self.login(secret):
            raise RuntimeError("the new administrator password does not log in")
        return True


def whole_number(answer: Any, *path: str) -> int | None:
    """The count at a path of an answer, or None when the answer holds no whole number of at least 0 there."""
    for key in path:
        answer = answer.get(key) if isinstance(answer, dict) else None
    return answer if type(answer) is int and answer >= 0 else None


def named(item: Any) -> bool:
    """Whether an entry of a catalog list has the two names that every entity of the catalog has."""
    return isinstance(item, dict) and all(isinstance(item.get(key), str) and item[key] for key in ("name", "fullyQualifiedName"))


def read_list(page_at: Callable[[str], Any], what: str) -> list[dict[str, Any]]:
    """Every item of a catalog list, read once page by page. ``page_at`` returns the page that the given query part names (empty for the first page), or None
    when it was refused. Raises ListFailed when a page is not one or an entry has not its names and ListChanged when the pages do not belong to one list: the
    server continues after the last name of a page, so an item that is added or deleted meanwhile changes the total or the count."""
    items: list[dict[str, Any]] = []
    cursors: set[str] = set()
    expected: int | None = None
    after = ""
    while True:
        page = page_at(after)
        total = whole_number(page, "paging", "total")
        if total is None or not isinstance(page.get("data"), list):
            raise ListFailed(f"{what} could not be read")
        expected = total if expected is None else expected
        if total != expected:
            raise ListChanged(f"a page states a total of {total} after a total of {expected}")
        found = page["data"]
        if not all(named(item) for item in found):
            raise ListFailed(f"{what} holds an entry without its names")
        items.extend(found)
        cursor = str(page["paging"].get("after") or "")
        if not cursor:
            break
        if not found or len(items) >= total or cursor in cursors:
            raise ListChanged(f"another page follows after {len(items)} names of a total of {total}")
        cursors.add(cursor)
        after = f"&after={urllib.parse.quote(cursor, safe='')}"
    different = len({item["fullyQualifiedName"] for item in items})
    if len(items) != total or different != total:
        raise ListChanged(f"{different} different names for a total of {total}")
    return items


def whole_list(page_at: Callable[[str], Any], what: str) -> list[dict[str, Any]]:
    """``read_list``, read once more when the list changed while it was read. A second change raises ListFailed."""
    try:
        return read_list(page_at, what)
    except ListChanged:
        try:
            return read_list(page_at, what)
        except ListChanged as error:
            raise ListFailed(f"{what} changed or is not complete in two readings: {error}") from None


def write_private(path: Path, text: str) -> None:
    """Write a file that only its owner can read, replacing an earlier one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(text)


def main(argv: list[str], env: Mapping[str, str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://127.0.0.1:8585/api")
    parser.add_argument("--token-file", type=Path, default=Path("/run/om/ingestion_token"))
    parser.add_argument("--abort-file", type=Path, default=Path("/run/om/abort"))
    parser.add_argument("--deadline-seconds", type=int, default=1200)
    parser.add_argument("--poll-seconds", type=int, default=5)
    options = parser.parse_args(argv)
    environment = os.environ if env is None else env

    def fail(reason: str) -> int:
        sys.stderr.write(f"openmetadata_bootstrap: {reason}\n")
        write_private(options.abort_file, f"bootstrap failed: {reason}\n")
        return 1

    new_secret = environment.get("OM_ADMIN_PASSWORD", "")
    if not new_secret:
        return fail("OM_ADMIN_PASSWORD is not set")
    try:
        server = Server(options.base, options.deadline_seconds)
        server.sign_in(new_secret, options.poll_seconds)
        status, bot = server.call("GET", "/v1/bots/name/ingestion-bot")
        user = (bot.get("botUser") or {}).get("id") if status == 200 else None
        if not user:
            return fail("the ingestion bot was not found")
        status, mechanism = server.call("GET", f"/v1/users/auth-mechanism/{user}")
    except RuntimeError as error:
        return fail(str(error))
    token = (mechanism.get("config") or {}).get("JWTToken") if status == 200 else None
    if not token:
        return fail("the ingestion bot has no token")
    write_private(options.token_file, str(token) + "\n")
    sys.stdout.write("openmetadata_bootstrap: ready\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
