"""Prepare the persistent OpenMetadata server for its callers: set the administrator password and issue one bot token per caller into Parameter Store.

Runs in the ingestion image as the one-shot ``openmetadata_bootstrap`` host task: ``python openmetadata_persistent_bootstrap.py``.
It reads ``OM_API``, ``OM_ADMIN_PASSWORD`` (injected from Parameter Store by the task definition), ``OM_BOT_PARAMETERS``
(a JSON object that names the token parameter of the callers lineage and ingestion) and ``DATA_KEY_ARN`` (the key that a token is written with).
It waits for the server within a deadline, replaces the factory administrator password, makes sure each caller has a bot with its role,
writes each bot's token straight to that caller's SecureString parameter, and turns ``autoCreateEntities`` off in the OpenLineage settings
(the OpenLineage API then resolves only tables the Glue connector cataloged and never invents a table or a pipeline).
OpenMetadata 2.0.7 keeps those settings in its database (``openLineageSettings``, seeded on first start with ``autoCreateEntities`` true by
SettingsCache), not in a configuration file, so the bootstrap reads ``GET /v1/system/settings/openLineageSettings`` and writes
``PUT /v1/system/settings`` only when the value is not already false; the other OpenLineage settings keep the server's values.
After a restore of the database the search index can be empty while the catalog holds tables, so the bootstrap also starts one search reindex
(``POST /v1/apps/trigger/SearchIndexingApplication`` with ``recreateIndex`` true) when the table count is above 0 and the table search index has no
document or does not exist. A filled index and an empty catalog start nothing, so a rerun changes nothing.
It then waits until the index holds at least as many documents as the catalog has tables, and prints one line on every run that ends the wait well:
``tables=<N> documents=<M> names_sha256=<digest>``. The digest is the SHA-256 of the sorted full table names, each with a line end, so the lines of two runs
show whether both found the same tables. The line holds no name. An index that is not complete at the deadline fails the run.
A table list that changes while it is read is read once more. A search answer that names a timeout or a failed shard is never a count.
Every request of the run shares one deadline, ``DEADLINE_SECONDS`` after the start of the script. A timer cuts the request that is still running then, also when
its answer arrives in slow pieces or the AWS SDK repeats it, and a success after the deadline is refused.
``host_session`` waits ``OPENMETADATA_BOOTSTRAP_SECONDS`` (1500) for the whole one-shot, and one of its AWS calls can take 180 seconds. The listing of the
tasks and three launches (two whose reply is lost) take up to 720 before the script starts. After it ends, a read of the task that began before, the pause of
6 and the read that shows the stop take up to 366. With 300 for the script, 114 are left for the start of the container.
``host_session`` then still reads the exit code of a script that failed at its own deadline.
A rerun changes nothing when everything is current. A token that differs from its parameter is written again.
It also retires the bots that earlier releases created for callers that no longer exist (``RETIRED_CALLERS``): it revokes the token and deletes the bot and
its user. It touches a bot only when its name is exactly ``<caller>-bot`` and its user is the bot user this script creates (same name, ``<name>@example.org``,
``isBot``, and ``isAdmin`` reported false); any other user of that name is left and reported. A user lookup that fails fails the run. A bot that is gone while
its user remains (a deletion that stopped half way) is finished on the next run by the same checks. An absent bot and user are a no-op. The token parameter of a
retired caller is not deleted here, because the task role may only read and write the parameters of the current callers: the owner deletes it.
Exit codes: 0 done, 1 a step failed (the message names the caller or the class of the error), 2 the configuration was refused before any call.
Output names steps and callers and never prints a password or a token.
The routes and the role names are the ones of the OpenMetadata REST API as the author knew them and are unproven against release 2.0.7.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib
import importlib.util
import json
import os
import re
import signal
import sys
import time
import urllib.parse
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

try:
    base = importlib.import_module("scripts.infrastructure.openmetadata_bootstrap")
    sdk_logs = importlib.import_module("scripts.sdk_logs")
    data_key = importlib.import_module("scripts.data_key")
except ImportError:
    base = importlib.import_module("openmetadata_bootstrap")

    def beside(name: str) -> Any:
        """The task runs this file by its path, so the repository root is not on the import path: load a standard-library-only module of the checkout."""
        spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parents[1] / f"{name}.py")
        if spec is None or spec.loader is None:
            raise ImportError(f"{name}.py is not in the checkout") from None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    sdk_logs, data_key = beside("sdk_logs"), beside("data_key")

CALLER_ROLES = {"lineage": "IngestionBotRole", "ingestion": "IngestionBotRole"}
RETIRED_CALLERS = ("comparison",)
DEADLINE_SECONDS = 300
STORE_ATTEMPTS = 2
TABLE_PAGE = 100
PARAMETER_PATTERN = re.compile(r"^/(?:[A-Za-z0-9_]+/){0,14}[A-Za-z0-9_]+$")


class ParameterMissing(Exception):
    """The parameter does not exist yet."""


class DeadlinePassed(RuntimeError):
    """No time of the run is left."""


class CutOff(BaseException):
    """The timer of a request ran out. It is no Exception, so that no library under the request takes it for a network error and tries again."""


class ListChanged(RuntimeError):
    """The table list changed between two pages, so what was read is not one whole list."""


class Server:
    """The OpenMetadata server of one run and the deadline that all requests of the run share. It sets a timer signal, so it works in the main thread only."""

    def __init__(self, api: str, seconds: int) -> None:
        self.api, self.seconds, self.session = api, seconds, ""
        self.limit = time.monotonic() + seconds

    def remaining(self) -> float:
        """The seconds left of the run. Raises DeadlinePassed when none is left."""
        left = self.limit - time.monotonic()
        if left <= 0:
            raise DeadlinePassed(f"no time is left of the {self.seconds} seconds of this run")
        return left

    @contextlib.contextmanager
    def request(self) -> Iterator[None]:
        """Run one request to any service. It raises DeadlinePassed when no time is left, when the deadline cuts it and when it ends too late."""

        def cut(_number: int, _frame: Any) -> None:
            raise CutOff

        left = self.remaining()
        earlier = signal.signal(signal.SIGALRM, cut)
        try:
            signal.setitimer(signal.ITIMER_REAL, left)
            try:
                yield
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
        except CutOff:
            raise DeadlinePassed(f"no time is left of the {self.seconds} seconds of this run") from None
        finally:
            signal.signal(signal.SIGALRM, earlier)
        self.remaining()

    def call(self, method: str, route: str, body: Mapping[str, Any] | None = None) -> tuple[int, Any]:
        """The status and the body of one answer of ``route``, as the session that logged in."""
        with self.request():
            answer: tuple[int, Any] = base.call(method, f"{self.api}{route}", body, self.session)
        return answer

    def login(self, secret: str) -> bool:
        """Log in as the administrator for the next requests. The answer is False when the login is refused."""
        with self.request():
            self.session = base.login(self.api, secret)
        return bool(self.session)

    def pause(self, seconds: float) -> None:
        """Wait before the next request, at most until the deadline."""
        time.sleep(min(seconds, self.remaining()))
        self.remaining()


def read_parameter(ssm: Any, name: str) -> str | None:
    """The decrypted value of a parameter, or None when it does not exist. Raises RuntimeError with a fixed reason when the answer holds no value."""
    try:
        with sdk_logs.quiet_sdk_logs():
            answer = ssm.get_parameter(Name=name, WithDecryption=True)
    except ParameterMissing:
        return None
    except Exception as error:
        if type(error).__name__ == "ParameterNotFound":
            return None
        raise
    parameter = answer.get("Parameter") if isinstance(answer, dict) else None
    value = parameter.get("Value") if isinstance(parameter, dict) else None
    if not isinstance(value, str):
        raise RuntimeError("the stored token was answered without a text value")
    return value


def write_parameter(ssm: Any, name: str, value: str, environ: Mapping[str, str] | None = None) -> None:
    """Replace the SecureString parameter with the value, on the data key: a write that names no key would move it to the AWS managed key."""
    with sdk_logs.quiet_sdk_logs():
        ssm.put_parameter(Name=name, Value=value, Type="SecureString", Tier="Standard", Overwrite=True, **data_key.parameter_arguments(environ))


def bot_names(raw: str) -> dict[str, str] | None:
    """The token parameter of each caller, or None when the setting is not exactly one distinct absolute parameter path for each known caller."""
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(parsed, dict) or set(parsed) != set(CALLER_ROLES):
        return None
    values = list(parsed.values())
    if not all(isinstance(value, str) and PARAMETER_PATTERN.fullmatch(value) for value in values) or len(set(values)) != len(values):
        return None
    return {caller: str(parsed[caller]) for caller in CALLER_ROLES}


def ensure_bot(server: Server, caller: str) -> str:
    """The token of the caller's bot. A missing bot, with its user and role, is created. Raises RuntimeError with a fixed reason when a step is refused."""
    name = f"{caller}-bot"
    status, bot = server.call("GET", f"/v1/bots/name/{name}")
    user = (bot.get("botUser") or {}).get("id") if status == 200 else None
    if not user:
        role_status, role = server.call("GET", f"/v1/roles/name/{CALLER_ROLES[caller]}")
        if role_status != 200 or not role.get("id"):
            raise RuntimeError("the role of the bot was not found")
        body = {
            "name": name,
            "email": f"{name}@example.org",
            "isBot": True,
            "roles": [role["id"]],
            "authenticationMechanism": {"authType": "JWT", "config": {"JWTTokenExpiry": "Unlimited"}},
        }
        created_status, created = server.call("PUT", "/v1/users", body)
        user = created.get("id") if created_status in (200, 201) else None
        if not user:
            raise RuntimeError("the bot user was refused")
        if server.call("PUT", "/v1/bots", {"name": name, "botUser": name})[0] not in (200, 201):
            raise RuntimeError("the bot was refused")
    status, mechanism = server.call("GET", f"/v1/users/auth-mechanism/{user}")
    token = (mechanism.get("config") or {}).get("JWTToken") if status == 200 else None
    if not token:
        raise RuntimeError("the bot has no token")
    return str(token)


def not_ours(user: Mapping[str, Any], name: str) -> str | None:
    """Why a user must not be retired, or None when it is the bot user this script creates and it is not an administrator."""
    if user.get("name") != name or user.get("email") != f"{name}@example.org" or user.get("isBot") is not True:
        return "left: the user was not created by this project"
    if user.get("isAdmin") is not False:
        return "left: the user is an administrator or its administrator status is not confirmed"
    return None


def read_user(server: Server, route: str) -> dict[str, Any] | None:
    """The user record of a route, or None when there is no such user. Raises RuntimeError when the read fails, so a lookup error never counts as a result."""
    status, user = server.call("GET", f"/v1/users/{route}")
    if status == 404:
        return None
    if status != 200 or not isinstance(user, dict):
        raise RuntimeError("the bot user could not be read")
    return user


def retire_user(server: Server, user_id: str) -> None:
    """Revoke the token of a verified bot user and delete the user. Raises RuntimeError with a fixed reason when a step is refused."""
    if server.call("PUT", "/v1/users/revokeToken", {"id": user_id})[0] != 200:
        raise RuntimeError("the token was not revoked")
    if server.call("DELETE", f"/v1/users/{user_id}?hardDelete=true")[0] not in (200, 404):
        raise RuntimeError("the user was not deleted")


def retire_bot(server: Server, caller: str) -> str:
    """Retire the project's bot of a caller that no longer exists; return ``absent``, ``retired`` or ``left: <reason>``.

    Raises RuntimeError with a fixed reason when a read or a step fails, so a run never reports success without having checked the user.

    The bot and its user are touched only when the user is the bot user ``ensure_bot`` creates and is not an administrator. A bot that is gone while its
    user remains (a deletion that stopped half way) is finished by the same checks.
    """
    name = f"{caller}-bot"
    status, bot = server.call("GET", f"/v1/bots/name/{name}")
    if status == 404:
        user = read_user(server, f"name/{name}")
        if user is None:
            return "absent"
        reason = not_ours(user, name)
        if reason or not user.get("id"):
            return reason or "left: the user has no identity"
        retire_user(server, str(user["id"]))
        return "retired"
    if status != 200 or not isinstance(bot, dict):
        raise RuntimeError("the bot could not be read")
    bot_id = bot.get("id")
    user_id = (bot.get("botUser") or {}).get("id")
    if not bot_id or not user_id:
        return "left: the bot has no user to check"
    user = read_user(server, str(user_id))
    if user is None:
        raise RuntimeError("the bot user could not be read")
    reason = not_ours(user, name)
    if reason:
        return reason
    if server.call("PUT", "/v1/users/revokeToken", {"id": user_id})[0] != 200:
        raise RuntimeError("the token was not revoked")
    if server.call("DELETE", f"/v1/bots/{bot_id}?hardDelete=true")[0] not in (200, 404):
        raise RuntimeError("the bot was not deleted")
    if server.call("DELETE", f"/v1/users/{user_id}?hardDelete=true")[0] not in (200, 404):
        raise RuntimeError("the user was not deleted")
    return "retired"


def lineage_settings(server: Server) -> str:
    """Turn autoCreateEntities off in the server's OpenLineage settings; return ``changed`` or ``current``. Raises RuntimeError when refused."""
    status, current = server.call("GET", "/v1/system/settings/openLineageSettings")
    value = current.get("config_value") if status == 200 and isinstance(current, dict) else None
    if not isinstance(value, dict):
        raise RuntimeError("the OpenLineage settings could not be read")
    if value.get("autoCreateEntities") is False:
        return "current"
    body = {"config_type": "openLineageSettings", "config_value": {**value, "autoCreateEntities": False}}
    if server.call("PUT", "/v1/system/settings", body)[0] != 200:
        raise RuntimeError("the OpenLineage settings change was refused")
    return "changed"


def whole_number(answer: Any, *path: str) -> int | None:
    """The count at a path of an answer, or None when the answer holds no whole number of at least 0 there."""
    for key in path:
        answer = answer.get(key) if isinstance(answer, dict) else None
    return answer if type(answer) is int and answer >= 0 else None


def read_tables(server: Server) -> list[str]:
    """The full name of every table of the catalog, read once page by page. Raises RuntimeError when a page is refused and ListChanged when the pages do not
    belong to one list: the server continues after the last name of a page, so a table that is added or deleted meanwhile changes the total or the count."""
    names: list[str] = []
    cursors: set[str] = set()
    expected: int | None = None
    after = ""
    while True:
        status, page = server.call("GET", f"/v1/tables?limit={TABLE_PAGE}{after}")
        total = whole_number(page, "paging", "total") if status == 200 else None
        if total is None or not isinstance(page.get("data"), list):
            raise RuntimeError("the table list could not be read")
        expected = total if expected is None else expected
        if total != expected:
            raise ListChanged(f"a page states a total of {total} after a total of {expected}")
        found = [item["fullyQualifiedName"] for item in page["data"] if isinstance(item, dict) and isinstance(item.get("fullyQualifiedName"), str)]
        names.extend(found)
        cursor = str(page["paging"].get("after") or "")
        if not cursor:
            break
        if not found or len(names) >= total or cursor in cursors:
            raise ListChanged(f"another page follows after {len(names)} names of a total of {total}")
        cursors.add(cursor)
        after = f"&after={urllib.parse.quote(cursor, safe='')}"
    if len(names) != total or len(set(names)) != total:
        raise ListChanged(f"{len(set(names))} different names for a total of {total}")
    return names


def table_names(server: Server) -> list[str]:
    """The full name of every table of the catalog. A list that changed while it was read is read once more, because a metadata run may add a table at any time
    and a failed run costs a new deployment of every service. A second change fails the run."""
    try:
        return read_tables(server)
    except ListChanged:
        try:
            return read_tables(server)
        except ListChanged as error:
            raise RuntimeError(f"the table list changed or is not complete in two readings: {error}") from None


def names_digest(names: list[str]) -> str:
    """The SHA-256 of the sorted names, each with a line end."""
    return hashlib.sha256("".join(f"{name}\n" for name in sorted(names)).encode()).hexdigest()


def partial_answer(found: Any) -> str:
    """Why a search answer does not cover the whole index, or an empty string. An answer without these fields is taken as whole: the server may omit them."""
    if not isinstance(found, dict):
        return ""
    if found.get("timed_out") not in (None, False):
        return "the search timed out"
    shards = found.get("_shards")
    if shards is None:
        return ""
    total, successful = whole_number(shards, "total"), whole_number(shards, "successful")
    unanswered = total is not None and successful is not None and successful < total
    if not isinstance(shards, dict) or shards.get("failed") not in (None, 0) or shards.get("failures") or unanswered:
        return "a shard of the index failed"
    return ""


def search_documents(server: Server) -> tuple[int | None, str]:
    """The documents of the table search index, 0 when the index does not exist. They are None when the search is refused or covers only a part of the index,
    and the text then says why. Raises RuntimeError when a whole answer holds no count, so an unexpected answer never counts as an empty index."""
    status, found = server.call("GET", "/v1/search/query?q=*&index=table_search_index&from=0&size=0")
    if status not in (200, 404):
        return None, f"HTTP {status}" if status else "no answer"
    if partial := partial_answer(found):
        return None, partial
    if status == 404:
        return 0, ""
    documents = whole_number(found, "hits", "total", "value")
    if documents is None:
        raise RuntimeError("the search index could not be read")
    return documents, ""


def search_reindex(server: Server, tables: int) -> str:
    """Start one search reindex when the catalog has tables and the table search index is empty. Return ``reindex started``, ``index current``,
    ``index incomplete`` (an earlier reindex can still run) or ``nothing to index``. The reindex runs on the server after the call returns.
    Raises RuntimeError when the index cannot be read as a whole or the start is refused."""
    if tables == 0:
        return "nothing to index"
    documents, refusal = search_documents(server)
    if documents is None:
        raise RuntimeError(f"the search index could not be read ({refusal})")
    if documents > 0:
        return "index current" if documents >= tables else "index incomplete"
    if server.call("POST", "/v1/apps/trigger/SearchIndexingApplication", {"recreateIndex": True, "entities": ["all"]})[0] != 200:
        raise RuntimeError("the reindex was refused")
    return "reindex started"


def complete_index(server: Server, tables: int, poll_seconds: float) -> int:
    """Wait until the table search index holds at least ``tables`` documents and return their number. A refused or partial search is asked again, because an
    index that is being rebuilt can give one. Raises RuntimeError at the deadline or when a whole answer holds no count."""
    held = "was not read"
    try:
        while True:
            documents, refusal = search_documents(server)
            if documents is not None and documents >= tables:
                return documents
            held = f"could not be read ({refusal})" if documents is None else f"held {documents} documents"
            server.pause(poll_seconds)
    except DeadlinePassed:
        reason = f"the table search index {held} for {tables} tables, not complete within {server.seconds} seconds of the start of this run"
        raise DeadlinePassed(reason) from None


def sign_in(server: Server, secret: str, poll_seconds: float) -> None:
    """Wait for the server and log in with the stored administrator password, which first replaces the factory one. Raises RuntimeError with the reason."""
    try:
        while server.call("GET", "/v1/system/version")[0] != 200:
            server.pause(poll_seconds)
    except DeadlinePassed:
        raise DeadlinePassed(f"the server was not healthy within {server.seconds} seconds") from None
    if server.login(secret):
        return
    if not server.login(base.FACTORY_LOGIN_VALUE):
        raise RuntimeError("neither the stored administrator password nor the default one logs in")
    problem = base.password_problem(secret)
    if problem:
        raise RuntimeError(problem)
    # OpenMetadata 2.0.7 UserResource: POST /v1/users/login Base64-decodes the password (base.login encodes it); PUT /v1/users/changePassword passes the
    # ChangePasswordRequest fields to BasicAuthenticator.changeUserPwdWithOldPwd as they are, so these three fields are plain text.
    body = {"username": "admin", "oldPassword": base.FACTORY_LOGIN_VALUE, "newPassword": secret, "confirmPassword": secret, "requestType": "SELF"}
    status, reply = server.call("PUT", "/v1/users/changePassword", body)
    if status != 200:
        raise RuntimeError(f"the administrator password change was refused ({base.refusal_detail(status, reply, secret)})")
    if not server.login(secret):
        raise RuntimeError("the new administrator password does not log in")
    sys.stdout.write("openmetadata_persistent_bootstrap: administrator password replaced\n")


def parameter_store(region: str | None) -> Any:
    """The Parameter Store client of the run. Making it can already ask the credential service of the task. Its time limits are those of the other requests, so
    a silent call is tried once more before the deadline."""
    import boto3
    from botocore.config import Config

    limits = Config(connect_timeout=base.REQUEST_SECONDS, read_timeout=base.REQUEST_SECONDS, retries={"total_max_attempts": STORE_ATTEMPTS, "mode": "standard"})
    return boto3.client("ssm", region_name=region, config=limits)


def main(argv: list[str], env: Mapping[str, str] | None = None, ssm: Any = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deadline-seconds", type=int, default=DEADLINE_SECONDS)
    parser.add_argument("--poll-seconds", type=int, default=5)
    options = parser.parse_args(argv)
    environment = os.environ if env is None else env

    def fail(reason: str, code: int = 1) -> int:
        sys.stderr.write(f"openmetadata_persistent_bootstrap: {reason}\n")
        return code

    api = environment.get("OM_API", "")
    secret = environment.get("OM_ADMIN_PASSWORD", "")
    parameters = bot_names(environment.get("OM_BOT_PARAMETERS", ""))
    if not api or not secret:
        return fail("OM_API and OM_ADMIN_PASSWORD must be set", 2)
    if parameters is None:
        return fail("OM_BOT_PARAMETERS must name one distinct absolute parameter for each of the callers lineage and ingestion", 2)
    try:
        data_key.data_key(environment)
    except data_key.DataKeyError as error:
        return fail(str(error), 2)
    server = Server(api, options.deadline_seconds)
    try:
        sign_in(server, secret, options.poll_seconds)
        if ssm is None:
            with server.request():
                ssm = parameter_store(environment.get("AWS_REGION"))
    except RuntimeError as error:
        return fail(str(error))
    failed: list[str] = []
    for caller, name in parameters.items():
        try:
            token = ensure_bot(server, caller)
            with server.request():
                stored = read_parameter(ssm, name)
            if stored != token:
                with server.request():
                    write_parameter(ssm, name, token, environment)
                sys.stdout.write(f"openmetadata_persistent_bootstrap: {caller} token written\n")
            else:
                sys.stdout.write(f"openmetadata_persistent_bootstrap: {caller} token current\n")
        except RuntimeError as error:
            failed.append(f"{caller} ({error})")
        except Exception as error:
            failed.append(f"{caller} ({type(error).__name__})")
    for caller in (caller for caller in RETIRED_CALLERS if caller not in CALLER_ROLES):
        try:
            sys.stdout.write(f"openmetadata_persistent_bootstrap: {caller} bot {retire_bot(server, caller)}\n")
        except RuntimeError as error:
            failed.append(f"{caller} retirement ({error})")
        except Exception as error:
            failed.append(f"{caller} retirement ({type(error).__name__})")
    try:
        sys.stdout.write(f"openmetadata_persistent_bootstrap: OpenLineage settings {lineage_settings(server)}\n")
    except RuntimeError as error:
        failed.append(f"OpenLineage settings ({error})")
    try:
        names = table_names(server)
        sys.stdout.write(f"openmetadata_persistent_bootstrap: search {search_reindex(server, len(names))}\n")
        documents = complete_index(server, len(names), options.poll_seconds)
        sys.stdout.write(f"openmetadata_persistent_bootstrap: tables={len(names)} documents={documents} names_sha256={names_digest(names)}\n")
    except RuntimeError as error:
        failed.append(f"search reindex ({error})")
    if failed:
        return fail(f"failed for: {'; '.join(failed)}")
    sys.stdout.write("openmetadata_persistent_bootstrap: ready\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
