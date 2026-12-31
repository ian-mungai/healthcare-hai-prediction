"""Exercise the bootstrap of the persistent OpenMetadata service offline, against a stateful HTTP stand-in and an in-memory Parameter Store.

The stand-in models the OpenMetadata REST routes the bootstrap calls, as the author knew them:
the routes of the finite catalog task's bootstrap plus bot creation.
It is not the real server, so these cases prove the script's own behavior: password change, one bot and one token parameter per caller, no value in the output,
reruns that change nothing, and visible failure. Nothing reaches AWS or Docker. The runner writes one report per run.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import io
import json
import os
import signal
import socket
import sys
import threading
import time
import urllib.parse
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import FrameType
from typing import Any
from unittest import mock

import boto3

from scripts.infrastructure import openmetadata_persistent_bootstrap as bootstrap
from scripts.infrastructure.openmetadata_bootstrap import ADMIN_EMAIL

ROOT = Path(__file__).resolve().parents[2]
ADMIN_VALUE = "Synthetic-Admin-1!"
FACTORY_VALUE = "admin"
DATA_KEY = "arn:aws:kms:us-west-2:111111111111:key/00000000-0000-0000-0000-000000000000"
PARAMETERS = {
    "lineage": "/example/openmetadata_bot_lineage",
    "ingestion": "/example/openmetadata_bot_ingestion",
}
OBSERVED: dict[str, Any] = {}
# The caller that earlier releases created and this release retires, with the token parameter those releases wrote for it.
RETIRED_BOT = "comparison-bot"
RETIRED_PARAMETER = "/example/retired_caller_token"


def bot_id(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "bot:" + name))


def require(condition: object, message: object) -> None:
    if not condition:
        raise AssertionError(message)


class FakeParameterStore:
    """The two Parameter Store calls the bootstrap makes, kept in memory, with an optional injected failure."""

    def __init__(self) -> None:
        self.values: dict[str, str] = {}
        self.writes: list[tuple[str, str, bool]] = []
        self.fail_put = False
        self.read_seconds = 0.0

    def get_parameter(self, **kwargs: Any) -> dict[str, Any]:
        require(kwargs.get("WithDecryption") is True, "a SecureString parameter was read without decryption")
        name = kwargs["Name"]
        time.sleep(self.read_seconds)
        if name not in self.values:
            raise bootstrap.ParameterMissing(name)
        return {"Parameter": {"Name": name, "Value": self.values[name]}}

    def put_parameter(self, **kwargs: Any) -> dict[str, Any]:
        if self.fail_put:
            raise PermissionError("AccessDeniedException")
        require(kwargs.get("Type") == "SecureString" and kwargs.get("Overwrite") is True, "a token parameter must be a SecureString written with overwrite")
        require(kwargs.get("KeyId") == DATA_KEY, "a token parameter must be written with the data key")
        self.values[kwargs["Name"]] = kwargs["Value"]
        self.writes.append((kwargs["Name"], hashlib.sha256(kwargs["Value"].encode()).hexdigest(), True))
        return {"Version": len(self.writes)}


class FakeServer:
    """State and switches of the OpenMetadata stand-in."""

    def __init__(self) -> None:
        self.admin = FACTORY_VALUE
        self.healthy_after = 0
        self.version_calls = 0
        self.bots: dict[str, str] = {}
        self.users: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, str]] = []
        self.refuse_bot: str | None = None
        self.refuse_delete = False
        self.fail_user_read = False
        self.malformed_bot = False
        self.fail_once: str | None = None
        self.revoked: list[str] = []
        self.missing_role: str | None = None
        self.password_changes = 0
        # OpenMetadata 2.0.7 seeds openLineageSettings in its database on first start (SettingsCache) with these values; no config file sets them.
        self.openlineage: dict[str, Any] = {
            "enabled": True,
            "autoCreateEntities": True,
            "defaultPipelineService": "openlineage",
            "eventTypeFilter": ["COMPLETE"],
        }
        self.refuse_settings = False
        self.settings_writes = 0
        self.password_refusal: tuple[int, str] | None = None
        # The catalogued tables and the documents of the table search index: None makes the index answer 404 as OpenSearch does for an index it does not have.
        self.tables = 0
        self.index_docs: int | None = 0
        # How many searches after the start of a reindex still see an empty index: None means that the reindex never fills it.
        self.searches_until_filled: int | None = 0
        self.page_size = 5
        self.reverse_tables = False
        self.list_changes: dict[str, Any] = {}
        self.list_reads = 0
        # The tables of the catalog from the read of the given number on, in place of the first ``tables`` ones.
        self.list_edits: dict[int, list[str]] = {}
        self.edited: list[str] | None = None
        # The tables that every page after the first one shows, so the list changes in each reading.
        self.later_pages: list[str] | None = None
        # The seconds that a request of a path waits for its answer, and the seconds over which the answer of a path is sent in small pieces.
        self.slow: dict[str, float] = {}
        self.trickle: dict[str, float] = {}
        self.closing = threading.Event()
        # The answers of the next searches, in order, in place of the index's own.
        self.search_answers: list[tuple[int, Any]] = []
        self.searches = 0
        self.refuse_trigger = False
        self.unreadable_count = False
        self.triggers: list[dict[str, Any]] = []


def table_names(count: int) -> list[str]:
    return [f"example_service.example_database.gold.table_{number:04d}" for number in range(count)]


def tables_page(state: FakeServer, query: dict[str, list[str]]) -> dict[str, Any]:
    """One page of the table list, ordered by name: at most ``page_size`` tables and, while more follow, the cursor of the next page, which names the last table
    of this one. A table that is added or deleted between two pages therefore moves no other table over the cursor."""
    state.list_reads += 1
    state.edited = state.list_edits.get(state.list_reads, state.edited)
    held = table_names(state.tables) if state.edited is None else state.edited
    if "after" in query and state.later_pages is not None:
        held = state.later_pages
    names = sorted(held, reverse=state.reverse_tables)
    if "after" in query:
        cursor = query["after"][0].removeprefix("next+&")
        names = [name for name in names if (name < cursor if state.reverse_tables else name > cursor)]
    shown = names[: min(int(query["limit"][0]), state.page_size)]
    paging: dict[str, Any] = {"total": len(held)}
    if len(shown) < len(names):
        paging["after"] = f"next+&{shown[-1]}"
    page = {"data": [{"name": name.rsplit(".", 1)[1], "fullyQualifiedName": name} for name in shown], "paging": paging}
    return {**page, **state.list_changes} if state.list_reads <= 50 else {"data": [], "paging": {"total": 0}}


def search_answer(state: FakeServer) -> tuple[int, Any]:
    """The answer of the table search: the documents of the index, which a started reindex fills after ``searches_until_filled`` searches."""
    state.searches += 1
    if state.search_answers:
        return state.search_answers.pop(0)
    if state.triggers and state.searches_until_filled is not None:
        if state.searches_until_filled == 0:
            state.index_docs, state.searches_until_filled = state.tables if state.edited is None else len(state.edited), None
        else:
            state.searches_until_filled -= 1
    if state.index_docs is None:
        return 404, {}
    return 200, {"hits": {"total": {"value": state.index_docs, "relation": "eq"}, "hits": []}}


@contextlib.contextmanager
def open_metadata() -> Iterator[tuple[FakeServer, str]]:
    state = FakeServer()
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: Any) -> None:
            """Keep synthetic requests out of the console."""

        def reply(self, status: int, body: Any = None) -> None:
            data = json.dumps(body or {}).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            seconds = next((value for path, value in state.trickle.items() if self.path.startswith(path)), 0)
            if not seconds:
                self.wfile.write(data)
                return
            pieces = int(seconds / 0.2)
            for number in range(pieces):
                self.wfile.write(data[len(data) * number // pieces : len(data) * (number + 1) // pieces])
                state.closing.wait(0.2)

        def handle_one_request(self) -> None:
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):  # a client that stopped waiting
                super().handle_one_request()

        def reply_text(self, status: int, text: str) -> None:
            data = text.encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(length)) if length else {}

        def authorized(self) -> bool:
            return self.headers.get("Authorization") == "Bearer admin-session"

        def do_GET(self) -> None:
            state.closing.wait(next((value for path, value in state.slow.items() if self.path.startswith(path)), 0))
            with lock:
                state.calls.append(("GET", self.path))
                if self.path == "/api/v1/system/version":
                    state.version_calls += 1
                    return self.reply(200 if state.version_calls > state.healthy_after else 503)
                if not self.authorized():
                    return self.reply(401)
                if self.path == "/api/v1/system/settings/openLineageSettings":
                    return self.reply(200, {"config_type": "openLineageSettings", "config_value": dict(state.openlineage)})
                if self.path.startswith("/api/v1/tables?"):
                    query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                    return self.reply(500) if state.unreadable_count else self.reply(200, tables_page(state, query))
                if self.path.startswith("/api/v1/search/query?"):
                    return self.reply(*search_answer(state))
                if self.path.startswith("/api/v1/roles/name/"):
                    name = self.path.rsplit("/", 1)[1]
                    return self.reply(404) if name == state.missing_role else self.reply(200, {"id": str(uuid.uuid5(uuid.NAMESPACE_DNS, name)), "name": name})
                if self.path.startswith("/api/v1/bots/name/"):
                    name = self.path.rsplit("/", 1)[1]
                    return (
                        self.reply(200, {"id": bot_id(name), "name": name, "botUser": "unexpected" if state.malformed_bot else {"id": state.bots[name]}})
                        if name in state.bots
                        else self.reply(404)
                    )
                if self.path.startswith("/api/v1/users/") and "/auth-mechanism/" not in self.path:
                    if state.fail_user_read:
                        return self.reply(503)
                    target = self.path.split("?", 1)[0].rsplit("/", 1)[1]
                    if self.path.startswith("/api/v1/users/name/"):
                        found = state.users.get(target)
                    else:
                        found = next((item for item in state.users.values() if item["id"] == target), None)
                    shown = ("id", "name", "email", "isBot", "isAdmin")
                    return self.reply(200, {key: found[key] for key in shown if key in found}) if found else self.reply(404)
                if self.path.startswith("/api/v1/users/auth-mechanism/"):
                    user_id = self.path.rsplit("/", 1)[1]
                    user = next((item for item in state.users.values() if item["id"] == user_id), None)
                    return self.reply(200, {"authType": "JWT", "config": {"JWTToken": user["token"]}}) if user else self.reply(404)
            self.reply(404)

        def do_POST(self) -> None:
            with lock:
                state.calls.append(("POST", self.path))
                if self.path == "/api/v1/users/login":
                    request = self.body()
                    secret = base64.b64decode(request["password"]).decode()
                    if request["email"] == ADMIN_EMAIL and secret == state.admin:
                        return self.reply(200, {"accessToken": "admin-session"})
                    return self.reply(401)
                if self.path == "/api/v1/apps/trigger/SearchIndexingApplication":
                    if not self.authorized():
                        return self.reply(401)
                    request = self.body()
                    if state.refuse_trigger:
                        return self.reply(403)
                    require(request.get("recreateIndex") is True, "the reindex must recreate the index")
                    state.triggers.append(request)
                    return self.reply(200)
            self.reply(404)

        def do_PUT(self) -> None:
            with lock:
                state.calls.append(("PUT", self.path))
                if not self.authorized():
                    return self.reply(401)
                request = self.body()
                if self.path == "/api/v1/system/settings":
                    if state.refuse_settings:
                        return self.reply(403)
                    require(request.get("config_type") == "openLineageSettings", f"only the OpenLineage settings may change: {request.get('config_type')}")
                    state.openlineage = dict(request["config_value"])
                    state.settings_writes += 1
                    return self.reply(200, request)
                if self.path == "/api/v1/users/revokeToken":
                    if state.refuse_delete:
                        return self.reply(403)
                    if state.fail_once == "revoke":
                        state.fail_once = None
                        return self.reply(503)
                    require(any(item["id"] == request.get("id") for item in state.users.values()), "a token revocation must name a known user")
                    state.revoked.append(str(request["id"]))
                    return self.reply(200, {})
                if self.path == "/api/v1/users/changePassword":
                    # UserResource.changeUserPassword of 2.0.7 answers a success with the plain text below, not JSON, and a refusal with {"code", "message"}.
                    if state.password_refusal is not None:
                        return self.reply(state.password_refusal[0], {"code": state.password_refusal[0], "message": state.password_refusal[1]})
                    if request["oldPassword"] != state.admin or request["newPassword"] != request["confirmPassword"]:
                        return self.reply(400, {"code": 400, "message": "Old Password is not correct"})
                    state.admin = request["newPassword"]
                    state.password_changes += 1
                    return self.reply_text(200, "Password Updated Successfully")
                if self.path == "/api/v1/users":
                    require(request.get("isBot") is True and request["authenticationMechanism"]["authType"] == "JWT", "a bot user must be a JWT bot")
                    require(request["email"] == f"{request['name']}@example.org", "a bot email is on the reserved domain the server is configured with")
                    require(request["authenticationMechanism"]["config"]["JWTTokenExpiry"] == "Unlimited", "a bot token must not expire silently")
                    require(request.get("roles") and len(request["roles"]) == 1, "a bot user needs exactly one role")
                    existing = state.users.get(request["name"])
                    if existing is None:
                        digest = hashlib.sha256(f"{request['name']}-token-material".encode()).hexdigest()
                        existing = {
                            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, request["name"])),
                            "token": f"synthetic.{digest}.jwt",
                            "name": request["name"],
                            "email": request["email"],
                            "isBot": True,
                            "isAdmin": False,
                        }
                        state.users[request["name"]] = existing
                    return self.reply(200, {"id": existing["id"], "name": request["name"]})
                if self.path == "/api/v1/bots":
                    if request["name"] == state.refuse_bot:
                        return self.reply(403)
                    state.bots[request["name"]] = state.users[request["botUser"]]["id"]
                    return self.reply(200, {"name": request["name"]})
            self.reply(404)

        def do_DELETE(self) -> None:
            with lock:
                state.calls.append(("DELETE", self.path))
                if not self.authorized():
                    return self.reply(401)
                if state.refuse_delete:
                    return self.reply(403)
                route, _, query = self.path.partition("?")
                if state.fail_once == "delete_" + route.rsplit("/", 2)[1][:-1]:
                    state.fail_once = None
                    return self.reply(503)
                require(query == "hardDelete=true", "a retired bot and user are deleted for good")
                _, _, kind, target = route.rsplit("/", 3)
                if kind == "bots":
                    name = next((item for item in state.bots if bot_id(item) == target), None)
                    if name is None:
                        return self.reply(404)
                    del state.bots[name]
                    return self.reply(200, {})
                if kind == "users":
                    name = next((key for key, item in state.users.items() if item["id"] == target), None)
                    if name is None:
                        return self.reply(404)
                    del state.users[name]
                    return self.reply(200, {})
            self.reply(404)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, name="om_standin")
    thread.start()
    try:
        yield state, f"http://127.0.0.1:{server.server_port}/api"
    finally:
        state.closing.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        require(not thread.is_alive(), "the OpenMetadata stand-in did not stop")


def environment(base: str, **changes: str | None) -> dict[str, str]:
    values = {
        "OM_API": base,
        "OM_ADMIN_PASSWORD": ADMIN_VALUE,
        "OM_BOT_PARAMETERS": json.dumps(PARAMETERS),
        "AWS_REGION": "us-west-2",
        "DATA_KEY_ARN": DATA_KEY,
    }
    for name, value in changes.items():
        if value is None:
            values.pop(name, None)
        else:
            values[name] = value
    return values


def run(env: dict[str, str], store: FakeParameterStore, *extra: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = bootstrap.main(["--deadline-seconds", "3", "--poll-seconds", "0", *extra], env=env, ssm=store)
    return code, out.getvalue(), err.getvalue()


def assert_no_values(*texts: str) -> None:
    for text in texts:
        for value in (ADMIN_VALUE, FACTORY_VALUE + "-", "synthetic."):
            require(value not in text, "a password or a token reached the output")


def fresh_start() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        code, out, err = run(environment(base), store)
        require(code == 0, f"a fresh start failed: {err}")
        require(
            not [call for call in state.calls if call[0] == "DELETE" or call[1].endswith("/revokeToken")], "a bot that is absent must be a no-op, not a request"
        )
        require(state.admin == ADMIN_VALUE and state.password_changes == 1, "the factory password was not replaced exactly once")
        require(sorted(state.bots) == ["ingestion-bot", "lineage-bot"], f"wrong bots: {sorted(state.bots)}")
        require(set(store.values) == set(PARAMETERS.values()), "every caller needs its own token parameter")
        require(len(set(store.values.values())) == 2, "two callers received the same token")
        require(state.openlineage["autoCreateEntities"] is False, "the OpenLineage API must not create tables or pipelines for unknown datasets")
        require(
            {key: value for key, value in state.openlineage.items() if key != "autoCreateEntities"}
            == {"enabled": True, "defaultPipelineService": "openlineage", "eventTypeFilter": ["COMPLETE"]},
            f"the other OpenLineage settings must stay as the server had them: {state.openlineage}",
        )
        for caller, name in PARAMETERS.items():
            require(store.values[name] == state.users[f"{caller}-bot"]["token"], f"{caller} parameter does not hold its own bot token")
        assert_no_values(out, err)
        OBSERVED["fresh_start"] = {"bots": sorted(state.bots), "parameters_written": len(store.writes), "password_changes": state.password_changes}


def rerun_changes_nothing() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        require(run(environment(base), store)[0] == 0, "the first run failed")
        writes, calls = list(store.writes), len(state.calls)
        code, out, err = run(environment(base), store)
        require(code == 0, f"the rerun failed: {err}")
        require(store.writes == writes, "a rerun wrote a parameter although every value was current")
        require(state.password_changes == 1, "a rerun changed the administrator password again")
        mutating = [call for call in state.calls[calls:] if call[0] in ("PUT",)]
        require(mutating == [], f"a rerun sent a change request: {mutating}")
        assert_no_values(out, err)
        OBSERVED["rerun"] = {"extra_writes": 0, "extra_changes": 0}


def stale_parameter_is_repaired() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        run(environment(base), store)
        store.values[PARAMETERS["ingestion"]] = "stale-value"
        before = len(store.writes)
        code, _out, err = run(environment(base), store)
        require(code == 0, f"the repair run failed: {err}")
        require(
            len(store.writes) == before + 1 and store.values[PARAMETERS["ingestion"]] == state.users["ingestion-bot"]["token"],
            "the stale token was not replaced alone",
        )
        OBSERVED["stale_parameter"] = {"rewritten": ["ingestion"]}


def server_that_never_starts_fails_in_time() -> None:
    with open_metadata() as (state, base):
        state.healthy_after = 10_000
        store = FakeParameterStore()
        code, _out, err = run(environment(base), store, "--deadline-seconds", "1")
        require(code == 1 and "not healthy within" in err, f"an unhealthy server must fail visibly: {code} {err}")
        require(store.writes == [] and state.password_changes == 0, "nothing may be written while the server is down")
        OBSERVED["unhealthy_server"] = {"exit": code}


def refused_configuration_changes_nothing() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        cases = {
            "no admin password": environment(base, OM_ADMIN_PASSWORD=None),
            "parameters not json": environment(base, OM_BOT_PARAMETERS="lineage"),
            "unknown caller": environment(base, OM_BOT_PARAMETERS=json.dumps({**PARAMETERS, "extra": "/example/x"})),
            "removed caller": environment(base, OM_BOT_PARAMETERS=json.dumps({**PARAMETERS, "comparison": "/example/x"})),
            "missing caller": environment(base, OM_BOT_PARAMETERS=json.dumps({"lineage": PARAMETERS["lineage"]})),
            "shared parameter": environment(base, OM_BOT_PARAMETERS=json.dumps({**PARAMETERS, "ingestion": PARAMETERS["lineage"]})),
            "no data key": environment(base, DATA_KEY_ARN=None),
            "a stack without the data key": environment(base, DATA_KEY_ARN="-"),
            "relative parameter": environment(base, OM_BOT_PARAMETERS=json.dumps({**PARAMETERS, "lineage": "lineage"})),
        }
        for name, env in cases.items():
            code, _out, err = run(env, store)
            require(code == 2, f"{name}: expected exit 2, got {code} ({err})")
        require(state.calls == [] and store.writes == [], "a refused configuration reached the server or the store")
        OBSERVED["refused_configuration"] = sorted(cases)


def refused_bot_fails_but_others_finish() -> None:
    with open_metadata() as (state, base):
        state.refuse_bot = "ingestion-bot"
        store = FakeParameterStore()
        code, _out, err = run(environment(base), store)
        require(code == 1 and "ingestion" in err, f"a refused bot must fail visibly and name the caller: {code} {err}")
        require(PARAMETERS["ingestion"] not in store.values, "a token was written for a bot that was never created")
        require(PARAMETERS["lineage"] in store.values, "one refused bot stopped the other")
        assert_no_values(err)
        OBSERVED["refused_bot"] = {"exit": code}


def missing_role_fails_visibly() -> None:
    with open_metadata() as (state, base):
        state.missing_role = "IngestionBotRole"
        store = FakeParameterStore()
        code, _out, err = run(environment(base), store)
        require(code == 1 and "lineage" in err and "role" in err, f"a missing role must fail and name the caller: {code} {err}")
        require(not store.values, "a token was written for a caller without its role")
        OBSERVED["missing_role"] = {"exit": code}


def store_failure_names_only_the_class() -> None:
    with open_metadata() as (_state, base):
        store = FakeParameterStore()
        store.fail_put = True
        code, out, err = run(environment(base), store)
        require(code == 1 and "PermissionError" in err, f"a store failure must fail with its class: {code} {err}")
        assert_no_values(out, err)
        OBSERVED["store_failure"] = {"exit": code}


def wrong_stored_password_with_changed_factory_value_fails() -> None:
    with open_metadata() as (state, base):
        state.admin = "someone-changed-it"
        store = FakeParameterStore()
        code, _out, err = run(environment(base), store)
        require(code == 1 and "neither" in err, f"an unknown administrator password must fail visibly: {code} {err}")
        require(store.writes == [] and state.password_changes == 0, "nothing may change when no login works")
        OBSERVED["unknown_admin_password"] = {"exit": code}


def openlineage_settings_refusal_fails_visibly() -> None:
    with open_metadata() as (state, base):
        state.refuse_settings = True
        store = FakeParameterStore()
        code, out, err = run(environment(base), store)
        require(code == 1 and "OpenLineage settings" in err, f"a refused settings change must fail and say so: {code} {err}")
        require(set(store.values) == set(PARAMETERS.values()), "the bot tokens are still issued when only the settings change is refused")
        require(state.openlineage["autoCreateEntities"] is True, "the stand-in kept its seeded value")
        assert_no_values(out, err)


def openlineage_settings_already_off_are_left_alone() -> None:
    with open_metadata() as (state, base):
        state.openlineage["autoCreateEntities"] = False
        code, _, err = run(environment(base), FakeParameterStore())
        require(code == 0 and state.settings_writes == 0, f"settings that are already right must not be written: {state.settings_writes} {err}")


def reindex_starts_when_tables_exist_and_the_index_is_empty() -> None:
    with open_metadata() as (state, base):
        state.tables = 12
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0, f"a restored catalog with an empty index failed: {err}")
        require(len(state.triggers) == 1 and state.index_docs == 12, f"one reindex must run: {state.triggers}")
        require("search reindex started" in out, f"the output must say the reindex started: {out}")
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and len(state.triggers) == 1 and "search index current" in out, f"a rerun must not index again: {len(state.triggers)} {out}")
        assert_no_values(out, err)


def reindex_treats_a_missing_index_as_empty() -> None:
    with open_metadata() as (state, base):
        state.tables, state.index_docs = 3, None
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and len(state.triggers) == 1, f"a missing index must be rebuilt: {code} {err} {state.triggers}")


def reindex_is_not_started_without_tables() -> None:
    with open_metadata() as (state, base):
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and state.triggers == [] and "nothing to index" in out, f"an empty catalog needs no reindex: {out} {err}")


def reindex_is_not_started_when_the_index_has_documents() -> None:
    with open_metadata() as (state, base):
        state.tables, state.index_docs = 12, 12
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and state.triggers == [], f"a filled index is left alone: {err} {state.triggers}")


def reindex_refusal_fails_visibly_after_the_tokens_are_issued() -> None:
    with open_metadata() as (state, base):
        state.tables, state.refuse_trigger = 5, True
        store = FakeParameterStore()
        code, out, err = run(environment(base), store)
        require(code == 1 and "search reindex" in err, f"a refused reindex must fail and say so: {code} {err}")
        require(set(store.values) == set(PARAMETERS.values()), "the bot tokens are still issued when only the reindex is refused")
        assert_no_values(out, err)


def unreadable_table_count_fails_visibly() -> None:
    with open_metadata() as (state, base):
        state.unreadable_count = True
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 1 and "search reindex" in err and state.triggers == [], f"an unreadable count must fail without a reindex: {code} {err}")


# printf '%s\\n' <the 12 names of table_names(12)> | LC_ALL=C sort | shasum -a 256
TWELVE_TABLES_SHA256 = "8660773cefa693f1f062b528e1d1ad3b5114c0df29acb06ed9828804c6b36bbd"
NO_TABLES_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def index_lines(out: str) -> list[str]:
    """The lines of a run that state the proven search index."""
    return [line for line in out.splitlines() if "names_sha256=" in line]


def index_line(tables: int, documents: int, digest: str) -> str:
    return f"openmetadata_persistent_bootstrap: tables={tables} documents={documents} names_sha256={digest}"


def the_index_line_follows_the_filled_index() -> None:
    with open_metadata() as (state, base):
        state.tables, state.searches_until_filled = 12, 3
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0, f"a reindex that fills the index must pass: {err}")
        require(state.searches >= 5 and len(state.triggers) == 1, f"the run must wait for the one reindex: {state.searches} searches, {state.triggers}")
        require(index_lines(out) == [index_line(12, 12, TWELVE_TABLES_SHA256)], f"one line must state both counts and the digest: {out}")
        require(out.index("search reindex started") < out.index("names_sha256="), f"the start of the reindex is reported before the wait: {out}")
        state.reverse_tables, state.page_size = True, 7
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and len(state.triggers) == 1, f"a rerun on a filled index must pass and start nothing: {code} {err}")
        require(index_lines(out) == [index_line(12, 12, TWELVE_TABLES_SHA256)], f"the line must not depend on the order or the pages of the list: {out}")
        state.index_docs = 14
        code, out, err = run(environment(base), FakeParameterStore())
        require(
            index_lines(out) == [index_line(12, 14, TWELVE_TABLES_SHA256)], f"the line must show the documents of the index, not of the catalog: {out} {err}"
        )
        state.tables = state.index_docs = 13
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and "tables=13 documents=13" in out and TWELVE_TABLES_SHA256 not in out, f"another table must change the line: {out} {err}")
        require("example_service" not in out + err, f"the output holds counts and a digest, never a name: {out} {err}")
        OBSERVED["index_line"] = {"tables": 12, "names_sha256": TWELVE_TABLES_SHA256}


def an_index_that_stays_empty_fails_at_the_deadline() -> None:
    for label, documents, held in (("empty", 0, "0 documents"), ("missing", None, "0 documents"), ("partial", 4, "4 documents")):
        with open_metadata() as (state, base):
            state.tables, state.index_docs, state.searches_until_filled = 12, documents, None
            store = FakeParameterStore()
            started = time.monotonic()
            code, out, err = run(environment(base), store, "--deadline-seconds", "1")
            elapsed = time.monotonic() - started
            require(code == 1 and 1 <= elapsed < 10, f"{label}: the run must fail at its deadline: exit {code} after {elapsed:.1f} s")
            require("the table search index" in err and "within 1 seconds" in err, f"{label}: the error must say what it waited for and how long: {err}")
            require("12 tables" in err and held in err, f"{label}: the error must hold both counts: {err}")
            require(index_lines(out) == [] and "ready" not in out, f"{label}: an index that is not complete has no line: {out}")
            require(len(state.triggers) == (0 if documents else 1), f"{label}: only an empty index is indexed again: {state.triggers}")
            require(set(store.values) == set(PARAMETERS.values()), f"{label}: the bot tokens are issued before the wait")
            assert_no_values(out, err)
    OBSERVED["index_deadline"] = {"exit": 1}


def an_earlier_reindex_that_still_runs_is_awaited() -> None:
    with open_metadata() as (state, base):
        state.tables = state.index_docs = 12
        state.search_answers = [search_total(4), search_total(9)]
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and state.triggers == [], f"a partly filled index must be awaited, not indexed again: {code} {err} {state.triggers}")
        require(index_lines(out) == [index_line(12, 12, TWELVE_TABLES_SHA256)], f"the line must hold the final count: {out}")
        require("index current" not in out, f"a partly filled index is not current: {out}")


def a_catalog_without_tables_states_zero_counts() -> None:
    for documents in (0, None, 4):
        with open_metadata() as (state, base):
            state.index_docs = documents
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 0 and state.triggers == [], f"a catalog without tables must pass and index nothing: {code} {err}")
            require(
                index_lines(out) == [index_line(0, documents or 0, NO_TABLES_SHA256)], f"the line must state no table and the documents of the index: {out}"
            )


def search_total(value: Any) -> tuple[int, Any]:
    return 200, {"hits": {"total": {"value": value, "relation": "eq"}, "hits": []}}


UNEXPECTED_SEARCH_ANSWERS: dict[str, tuple[int, Any]] = {
    "no hits": (200, {"took": 1}),
    "hits is a list": (200, {"hits": ["x"]}),
    "a bare total": (200, {"hits": {"total": 0}}),
    "a total in text": search_total("0"),
    "a total that is not a number": search_total(False),
    "a negative total": search_total(-1),
    "no total": search_total(None),
    "a list": (200, ["x"]),
}


def an_unexpected_search_answer_is_never_a_count_of_zero() -> None:
    for label, answer in UNEXPECTED_SEARCH_ANSWERS.items():
        for tables in (12, 0):
            with open_metadata() as (state, base):
                state.tables, state.search_answers = tables, [answer]
                code, out, err = run(environment(base), FakeParameterStore())
                require(code == 1 and "search index could not be read" in err, f"{label}, {tables} tables: the run must fail and say so: {code} {err}")
                require(
                    state.triggers == [] and index_lines(out) == [], f"{label}, {tables} tables: it must not count as an empty index: {state.triggers} {out}"
                )
        with open_metadata() as (state, base):
            state.tables, state.search_answers = 12, [search_total(0), answer]
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 1 and "search index could not be read" in err, f"{label} during the wait: the run must fail and say so: {code} {err}")
            require(index_lines(out) == [], f"{label} during the wait: no line may be printed: {out}")
    for status in (401, 500, 503):
        with open_metadata() as (state, base):
            state.tables, state.search_answers = 12, [(status, {})]
            code, out, err = run(environment(base), FakeParameterStore())
            require(
                code == 1 and state.triggers == [] and index_lines(out) == [], f"HTTP {status} must not count as an empty index: {code} {err} {state.triggers}"
            )
    OBSERVED["unexpected_search_answers"] = sorted(UNEXPECTED_SEARCH_ANSWERS)


def a_search_that_is_refused_during_the_reindex_is_asked_again() -> None:
    with open_metadata() as (state, base):
        state.tables, state.search_answers = 12, [search_total(0), (503, {}), (500, {})]
        code, out, err = run(environment(base), FakeParameterStore())
        require(
            code == 0 and index_lines(out) == [index_line(12, 12, TWELVE_TABLES_SHA256)], f"a short refusal during the reindex must be passed: {code} {err}"
        )
    with open_metadata() as (state, base):
        state.tables, state.search_answers = 12, [search_total(0), *[(503, {})] * 100_000]
        code, out, err = run(environment(base), FakeParameterStore(), "--deadline-seconds", "1")
        require(code == 1 and "within 1 seconds" in err and "12 tables" in err, f"a search that stays refused must fail at the deadline: {code} {err}")
        require("0 documents" not in err and "HTTP 503" in err and index_lines(out) == [], f"a refused search is not a count of zero: {err} {out}")


def an_incomplete_table_list_fails_without_a_line() -> None:
    changes: dict[str, dict[str, Any]] = {
        "a total above the list": {"paging": {"total": 13}},
        "a total below the list": {"paging": {"total": 2}},
        "no paging": {"paging": None},
        "a total in text": {"paging": {"total": "12"}},
        "no list": {"data": None},
        "a table without a full name": {"data": [{"name": "x"}], "paging": {"total": 1}},
        "an entry that is no table": {"data": ["x"], "paging": {"total": 1}},
        "an entry beside a table that is no table": {"data": [{"name": "d", "fullyQualifiedName": "a.b.c.d"}, "x"], "paging": {"total": 1}},
        "an empty full name": {"data": [{"name": "x", "fullyQualifiedName": ""}], "paging": {"total": 1}},
        "a cursor that never ends": {"data": [{"name": "d", "fullyQualifiedName": "a.b.c.d"}], "paging": {"total": 12, "after": "next+&0"}},
        "an empty page with a cursor": {"data": [], "paging": {"total": 12, "after": "next+&0"}},
    }
    for label, change in changes.items():
        with open_metadata() as (state, base):
            state.tables, state.page_size, state.list_changes = 12, 100, change
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 1 and "table list" in err, f"{label}: the run must fail and name the table list: {code} {err}")
            require(index_lines(out) == [] and state.triggers == [], f"{label}: nothing may be stated or started: {out} {state.triggers}")
            most = 2 if label == "an empty page with a cursor" else 4
            require(state.list_reads <= most, f"{label}: the list is read at most twice, and no page after a useless one: {state.list_reads} pages")


def names_sha256(names: list[str]) -> str:
    return hashlib.sha256("".join(f"{name}\n" for name in sorted(names)).encode()).hexdigest()


def a_table_list_that_changes_between_two_pages_is_read_again() -> None:
    first, second, third, fourth, fifth = tables = table_names(5)
    later, last = table_names(7)[5:]
    changes = {
        "a table that was read is deleted": [second, third, fourth, fifth],
        "a table that was not read is deleted": [first, second, fourth, fifth],
        "a table is added after the cursor": [*tables, later],
        "a table is added before the cursor": [first + "_new", *tables],
        "one is deleted and one is added": [second, third, fourth, fifth, later],
        "two are deleted and two are added": [third, fourth, fifth, later, last],
    }
    for label, changed in changes.items():
        with open_metadata() as (state, base):
            state.tables, state.page_size, state.list_edits = 5, 2, {2: changed}
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 0, f"{label}: one change must not fail the run: {code} {err}")
            require(
                index_lines(out) == [index_line(len(changed), len(changed), names_sha256(changed))], f"{label}: the line must hold the whole new list: {out}"
            )
        with open_metadata() as (state, base):
            state.tables, state.page_size, state.later_pages = 5, 2, changed
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 1 and "table list changed" in err, f"{label}: a list that changes in both readings must fail and say so: {code} {err}")
            require(index_lines(out) == [] and state.triggers == [], f"{label}: nothing may be stated or started: {out} {state.triggers}")
    with open_metadata() as (state, base):
        state.tables, state.page_size, state.later_pages = 4, 2, [third, fourth, fifth, later]
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 1 and index_lines(out) == [], f"a cursor after the last expected table must be refused: {code} {out} {err}")
        require(state.list_reads == 4, f"the reading ends at that cursor: {state.list_reads} pages")
    OBSERVED["changed_table_list"] = sorted(changes)


def timed(env: dict[str, str], *extra: str) -> tuple[int, str, str, float]:
    started = time.monotonic()
    code, out, err = run(env, FakeParameterStore(), "--deadline-seconds", "1", *extra)
    return code, out, err, time.monotonic() - started


def a_success_after_the_deadline_is_refused() -> None:
    with open_metadata() as (state, base):
        state.tables, state.searches_until_filled = 12, 1
        code, out, err, elapsed = timed(environment(base), "--poll-seconds", "20")
        require(code == 1 and index_lines(out) == [] and "ready" not in out, f"an index that is seen after the deadline is too late: {code} {out}")
        require("within 1 seconds" in err and "0 documents" in err and "12 tables" in err, f"the error must hold the last counts: {err}")
        require(elapsed < 10, f"the pause must end at the deadline: {elapsed:.1f} s")
    with open_metadata() as (state, base):
        state.healthy_after = 1
        code, out, err, elapsed = timed(environment(base), "--poll-seconds", "20")
        require(code == 1 and "not healthy within 1 seconds" in err and elapsed < 10, f"a server that answers after the deadline: {code} {elapsed:.1f} s {err}")
        require(state.password_changes == 0, "nothing may change after the deadline")
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        store.read_seconds = 1.2
        code, out, err = run(environment(base), store, "--deadline-seconds", "1")
        require(code == 1 and store.writes == [], f"no token may be written after the deadline: {code} {store.writes}")
        require("lineage (no time is left of the 1 seconds of this run)" in err, f"the error must name the caller and the time limit: {err}")
    paths = {
        "the server version": "/api/v1/system/version",
        "a bot": "/api/v1/bots/name/",
        "the lineage settings": "/api/v1/system/settings/",
        "the table list": "/api/v1/tables?",
        "the search": "/api/v1/search/query?",
    }
    for label, path in paths.items():
        with open_metadata() as (state, base):
            state.tables, state.index_docs, state.slow = 12, 12, {path: 8}
            code, out, err, elapsed = timed(environment(base))
            require(code == 1 and "ready" not in out and index_lines(out) == [], f"{label} does not answer: the run must fail: {code} {out}")
            require("1 seconds" in err and elapsed < 6, f"{label} does not answer: the request must end at the deadline: {elapsed:.1f} s {err}")
        with open_metadata() as (state, base):
            state.tables, state.index_docs, state.trickle = 12, 12, {path: 8}
            code, out, err, elapsed = timed(environment(base))
            require(code == 1 and "ready" not in out and index_lines(out) == [], f"{label} answers in slow pieces: the run must fail: {code} {out}")
            require("1 seconds" in err and elapsed < 6, f"{label} answers in slow pieces: the reading must end at the deadline: {elapsed:.1f} s {err}")
    OBSERVED["late_success"] = sorted(paths)


@contextlib.contextmanager
def slow_parameter_store(slow_reads: bool) -> Iterator[tuple[str, list[tuple[str, float]]]]:
    """The address of a Parameter Store that holds no token and never answers a write, or a read when ``slow_reads``, and the calls that it received."""
    calls: list[tuple[str, float]] = []
    closing = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: Any) -> None:
            """Keep synthetic requests out of the console."""

        def do_POST(self) -> None:
            action = str(self.headers.get("X-Amz-Target")).rpartition(".")[2]
            calls.append((action, time.monotonic()))
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if slow_reads or action == "PutParameter":
                closing.wait(30)
                return
            data = json.dumps({"__type": "ParameterNotFound"}).encode()
            self.send_response(400)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, name="parameter_standin")
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", calls
    finally:
        closing.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        require(not thread.is_alive(), "the Parameter Store stand-in did not stop")


def a_timer_that_ends_at_any_step_of_a_request_is_a_passed_deadline() -> None:
    """The alarm of the timer can come between any two steps of the code around a request, and also just after the timer was turned off. Each run sends it at
    the next step, until a run has no step left. The caller gets the answer or the one error of a passed deadline each time, never the alarm itself."""

    def ended_at(wanted: int) -> tuple[str, str]:
        steps, ended = 0, ""

        def trace(frame: FrameType, event: str, _value: Any) -> Any:
            nonlocal steps, ended
            frame.f_trace_opcodes = True
            if event == "opcode" and not ended and signal.getsignal(signal.SIGALRM) is not before:
                steps += 1
                if steps == wanted:
                    ended = "on" if signal.getitimer(signal.ITIMER_REAL)[0] > 0 else "off"
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    signal.raise_signal(signal.SIGALRM)
            return trace

        server, earlier = bootstrap.base.Server("http://127.0.0.1:9/api", 60), sys.gettrace()
        sys.settrace(trace)
        try:
            server.call("GET", "/v1/system/version")
            outcome = "an answer"
        except BaseException as error:
            outcome = type(error).__name__
        finally:
            sys.settrace(earlier)
        require(signal.getitimer(signal.ITIMER_REAL)[0] == 0, f"step {wanted}: a timer is still running")
        return ended, outcome

    def before(_number: int, _frame: FrameType | None) -> None:
        """A handler that another part of the process set."""

    first, wrong, outcomes, step, ended = signal.signal(signal.SIGALRM, before), {}, set(), 0, "on"
    try:
        with mock.patch.object(bootstrap.base, "call", lambda *_arguments: (200, {})):
            while ended:
                step += 1
                ended, outcome = ended_at(step)
                outcomes.add((ended, outcome))
                if outcome not in ("DeadlinePassed", "an answer"):
                    wrong[step] = (ended, outcome)
            require(wrong == {}, f"of {step - 1} steps these did not end as expected: {wrong}")
            require({("on", "DeadlinePassed"), ("off", "an answer")} <= outcomes, f"the alarm must come with the timer on and after it: {outcomes}")
            require(signal.getsignal(signal.SIGALRM) is before, "the earlier handler of the alarm must be back")
            for earlier in (signal.SIG_DFL, signal.SIG_IGN):
                signal.signal(signal.SIGALRM, earlier)
                require(bootstrap.base.Server("http://127.0.0.1:9/api", 60).call("GET", "/v1/system/version") == (200, {}), f"a request after {earlier!r}")
                require(signal.getsignal(signal.SIGALRM) == earlier, f"{earlier!r} must be back, not {signal.getsignal(signal.SIGALRM)}")
    finally:
        signal.signal(signal.SIGALRM, first)


def an_alarm_that_is_due_when_the_answer_is_back_is_taken_before_the_earlier_handler() -> None:
    """The system can deliver the alarm of a timer that has ended a moment after the timer is off. Under the default handler that alarm ends the process."""

    def request(*, due: bool, delay: float | None) -> tuple[str, bool, float]:
        """One request whose timer is ``due`` when it is turned off and whose alarm comes ``delay`` seconds later, or never."""
        real, came = signal.setitimer, threading.Event()

        def alarm() -> None:
            came.set()
            os.kill(os.getpid(), signal.SIGALRM)

        def set_timer(which: int, seconds: float, interval: float = 0.0) -> tuple[float, float]:
            left = real(which, seconds, interval)
            if seconds or not due:
                return left
            if delay is not None:
                threading.Timer(delay, alarm).start()
            return (0.0, 0.0)

        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        with mock.patch.object(bootstrap.base, "call", lambda *_arguments: (200, {})), mock.patch.object(signal, "setitimer", set_timer):
            started = time.monotonic()
            try:
                bootstrap.base.Server("http://127.0.0.1:9/api", 60).call("GET", "/v1/system/version")
                outcome = "an answer"
            except bootstrap.base.DeadlinePassed:
                outcome = "DeadlinePassed"
            took = time.monotonic() - started
        back = signal.getsignal(signal.SIGALRM) == signal.SIG_DFL
        require(back == (not due or delay is not None), f"the default handler is back when no alarm is open, and only then: due {due}, delay {delay}")
        return outcome, came.is_set(), took

    first = signal.getsignal(signal.SIGALRM)
    try:
        outcome, came, took = request(due=True, delay=0.05)
        require((outcome, came) == ("an answer", True), f"the late alarm is waited for and taken: {outcome}, came {came}")
        require(took < bootstrap.base.LATE_ALARM_SECONDS, f"the wait ends with the alarm, not after {took:.1f} s")
        outcome, _, took = request(due=True, delay=None)
        require(outcome == "an answer" and took < 5, f"an alarm that never comes does not hold the run: {outcome} after {took:.1f} s")
        os.kill(os.getpid(), signal.SIGALRM)
        outcome, _, took = request(due=False, delay=None)
        require(outcome == "an answer" and took < 0.5, f"a timer that had time left gives no alarm to wait for: {outcome} after {took:.1f} s")
    finally:
        signal.signal(signal.SIGALRM, first)


def a_blocked_alarm_never_ends_the_process() -> None:
    """A blocked alarm cannot hold a deadline, so no request is sent. An alarm that the request itself blocked is taken before the earlier handler is back."""
    sent = []

    def send(*, blocks: bool) -> str:
        sent.append(blocks)
        if blocks:
            signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
            time.sleep(0.4)
        return "an answer"

    first = signal.signal(signal.SIGALRM, signal.SIG_DFL)
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, [])
    try:
        for blocked in (True, False):
            signal.pthread_sigmask(signal.SIG_BLOCK if blocked else signal.SIG_UNBLOCK, {signal.SIGALRM})
            try:
                outcome = bootstrap.base.Deadline(0.2).request(lambda blocked=blocked: send(blocks=not blocked))
            except bootstrap.base.DeadlinePassed as error:
                outcome = str(error)
            require(signal.SIGALRM not in signal.sigpending(), f"no alarm is left: blocked before {blocked}")
            require(
                signal.getsignal(signal.SIGALRM) == signal.SIG_DFL and signal.getitimer(signal.ITIMER_REAL)[0] == 0, "the handler and the timer are as before"
            )
            require(("blocked" in outcome) == blocked and outcome != "an answer", f"blocked before {blocked}: {outcome}")
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGALRM})
        require(sent == [True], f"no request is sent under a blocked alarm: {sent}")
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
        signal.signal(signal.SIGALRM, first)


def a_parameter_store_that_never_answers_ends_with_the_deadline() -> None:
    synthetic = {"AWS_ACCESS_KEY_ID": "synthetic", "AWS_SECRET_ACCESS_KEY": "synthetic"}
    for slow_reads, last_call in ((True, "GetParameter"), (False, "PutParameter")):
        with open_metadata() as (state, base), slow_parameter_store(slow_reads) as (address, calls):
            settings = {**synthetic, "AWS_ENDPOINT_URL_SSM": address}
            with mock.patch.dict(os.environ, settings), contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
                os.environ.pop("AWS_PROFILE", None)
                started = time.monotonic()
                code = bootstrap.main(["--deadline-seconds", "2", "--poll-seconds", "0"], env=environment(base))
                elapsed = time.monotonic() - started
            require(code == 1 and "lineage (no time is left of the 2 seconds" in err.getvalue(), f"{last_call}: the run must name the caller: {err.getvalue()}")
            require("token" not in out.getvalue() and "ready" not in out.getvalue(), f"{last_call}: no token counts as written: {out.getvalue()}")
            require(elapsed < 6, f"{last_call}: a silent Parameter Store must not hold the run: {elapsed:.1f} s")
            require(calls and calls[-1][0] == last_call, f"{last_call}: the store must have received the call: {calls}")
            late = [name for name, moment in calls if moment - started > 2.2]
            require(late == [], f"{last_call}: a call was sent after the deadline: {late}")


def every_connection_opens_under_the_timer() -> None:
    """A whole first run with the real AWS SDK, which also asks the credential service of the task: no connection may open while no timer is set."""
    calls: list[str] = []
    stored: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: Any) -> None:
            """Keep synthetic requests out of the console."""

        def answer(self, status: int, body: Any) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            calls.append("credentials")
            self.answer(200, {"AccessKeyId": "synthetic", "SecretAccessKey": "synthetic", "Token": "synthetic", "Expiration": "2099-01-01T00:00:00Z"})

        def do_POST(self) -> None:
            action = str(self.headers.get("X-Amz-Target")).rpartition(".")[2]
            calls.append(action)
            request = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
            if action == "GetParameter":
                self.answer(400, {"__type": "ParameterNotFound"})
                return
            stored[request["Name"]] = request["Value"]
            self.answer(200, {"Version": 1})

    connect = socket.socket.connect
    opened: list[bool] = []

    def watched(self: socket.socket, address: Any) -> None:
        if threading.current_thread() is threading.main_thread():
            opened.append(signal.getitimer(signal.ITIMER_REAL)[0] > 0)
        connect(self, address)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, name="aws_standin")
    thread.start()
    address = f"http://127.0.0.1:{server.server_port}"
    settings = {"AWS_ENDPOINT_URL_SSM": address, "AWS_CONTAINER_CREDENTIALS_FULL_URI": f"{address}/credentials"}
    try:
        with (
            open_metadata() as (state, base),
            mock.patch.dict(os.environ, settings),
            mock.patch.object(boto3, "DEFAULT_SESSION", None),  # the session of an earlier case keeps the credentials of that case
            mock.patch.object(socket.socket, "connect", watched),
        ):
            for name in ("AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"):
                os.environ.pop(name, None)
            os.environ["AWS_CONFIG_FILE"] = os.environ["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
            state.tables, state.searches_until_filled = 12, 0
            with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()) as err:
                code = bootstrap.main(["--deadline-seconds", "20", "--poll-seconds", "0"], env=environment(base))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    require(code == 0 and "ready" in out.getvalue(), f"the run must pass: {code} {err.getvalue()}")
    require(set(stored) == set(PARAMETERS.values()) and "credentials" in calls, f"the run must read its credentials and write both tokens: {calls}")
    require(len(opened) > len(calls), f"the connections to both services must have been seen: {len(opened)}")
    require(all(opened), f"{opened.count(False)} of {len(opened)} connections opened without a timer")


def partial_answer(value: int, status: int = 200, **fields: Any) -> tuple[int, Any]:
    return status, {**search_total(value)[1], **fields}


def a_partial_search_answer_is_never_read_as_a_full_one() -> None:
    partial: dict[str, dict[str, Any]] = {
        "a timeout": {"timed_out": True},
        "a failed shard": {"timed_out": False, "_shards": {"total": 2, "successful": 1, "skipped": 0, "failed": 1}},
        "a failed shard without the other counts": {"_shards": {"failed": 1}},
        "a list of failures without a count": {"_shards": {"failures": [{"shard": 0}]}},
        "a timeout in an answer for a missing index": {"status": 404, "timed_out": True},
        "a failed shard in an answer for a missing index": {"status": 404, "_shards": {"failed": 1}},
        "a shard that did not answer": {"_shards": {"total": 2, "successful": 1, "skipped": 0, "failed": 0}},
    }
    for label, fields in partial.items():
        with open_metadata() as (state, base):
            state.tables, state.index_docs, state.search_answers = 12, 12, [partial_answer(0, **fields)]
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 1 and state.triggers == [], f"{label} before a reindex: the run must fail and start none: {code} {state.triggers}")
            require("search index could not be read" in err and index_lines(out) == [], f"{label} before a reindex: the error must say so: {err} {out}")
        with open_metadata() as (state, base):
            state.tables, state.search_answers = 12, [search_total(0), partial_answer(12, **fields), partial_answer(3, **fields)]
            code, out, err = run(environment(base), FakeParameterStore())
            require(code == 0 and state.searches == 4, f"{label} during the wait: the search must be asked again: {state.searches} searches, {code} {err}")
            require(index_lines(out) == [index_line(12, 12, TWELVE_TABLES_SHA256)], f"{label} during the wait: the line holds the full answer: {out}")
        with open_metadata() as (state, base):
            state.tables, state.search_answers = 12, [search_total(0), *[partial_answer(12, **fields)] * 100_000]
            code, out, err = run(environment(base), FakeParameterStore(), "--deadline-seconds", "1")
            require(code == 1 and "could not be read" in err and "12 tables" in err, f"{label} until the deadline: the run must fail and say so: {code} {err}")
            require(index_lines(out) == [], f"{label} until the deadline: no line may be printed: {out}")
    with open_metadata() as (state, base):
        state.tables = 12
        whole: dict[str, Any] = {"timed_out": False, "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0}}
        state.search_answers = [partial_answer(0, **whole), partial_answer(12, **whole)]
        code, out, err = run(environment(base), FakeParameterStore())
        require(code == 0 and state.searches == 2 and len(state.triggers) == 1, f"a full answer with these fields is accepted: {code} {err}")
    OBSERVED["partial_search_answers"] = sorted(partial)


def refused_password_change_shows_status_and_server_message() -> None:
    with open_metadata() as (state, base):
        state.password_refusal = (
            400,
            f"Password must be of minimum 8 characters, with one special, one Upper, one lower case character, and one Digit. {ADMIN_VALUE}",
        )
        store = FakeParameterStore()
        code, out, err = run(environment(base), store)
        require(code == 1 and "administrator password change was refused" in err, f"a refused change must fail and say so: {code} {err}")
        require("HTTP 400" in err and "Password must be of minimum 8 characters" in err, f"the status and the server's reason must be shown: {err}")
        require(state.password_changes == 0 and store.writes == [], "nothing may change after a refused password change")
        assert_no_values(out, err)
        OBSERVED["refused_password_change"] = {"exit": code, "stderr_has_status": True}


def stored_password_outside_the_server_policy_is_refused_first() -> None:
    bad = {
        "longer than 56 characters": "Aa1!" + "x" * 53,
        "shorter than 8 characters": "Aa1!xyz",
        "no special character": "Aa1" + "x" * 20,
        "no digit": "Aa!" + "x" * 20,
        "no upper case letter": "aa1!" + "x" * 20,
        "no lower case letter": "AA1!" + "X" * 20,
        "white space": "Aa1! " + "x" * 20,
    }
    for name, value in bad.items():
        with open_metadata() as (state, base):
            store = FakeParameterStore()
            code, out, err = run(environment(base, OM_ADMIN_PASSWORD=value), store)
            require(code == 1 and "OpenMetadata password policy" in err and "8 to 56" in err, f"{name}: the policy must be named: {code} {err}")
            require(not [call for call in state.calls if call[0] == "PUT"] and state.password_changes == 0, f"{name}: no change request may be sent")
            require(store.writes == [], f"{name}: nothing may be written")
            require(value not in out + err, f"{name}: the password reached the output")
    with open_metadata() as (state, base):
        state.admin = "Aa1!" + "x" * 53
        code, _out, err = run(environment(base, OM_ADMIN_PASSWORD=state.admin), FakeParameterStore())
        require(code == 0, f"a stored password that already logs in is never judged by the policy: {err}")
    with open_metadata() as (state, base):
        value = "Aa1!" + "x" * 52
        code, _out, err = run(environment(base, OM_ADMIN_PASSWORD=value), FakeParameterStore())
        require(code == 0 and state.admin == value, f"a 56-character password is within the policy: {err}")
    OBSERVED["password_policy"] = sorted(bad)


def seed_bot(
    state: FakeServer, name: str, *, email: str | None = None, admin: bool | None = False, store: FakeParameterStore | None = None, parameter: str = ""
) -> None:
    """A bot and its user as an earlier run or someone else left them; with a store and a parameter, also the token parameter an earlier run wrote."""
    user: dict[str, Any] = {
        "id": str(uuid.uuid5(uuid.NAMESPACE_URL, name)),
        "token": f"synthetic.{hashlib.sha256(name.encode()).hexdigest()}.jwt",
        "name": name,
        "email": email or f"{name}@example.org",
        "isBot": True,
    }
    if admin is not None:
        user["isAdmin"] = admin
    state.users[name] = user
    state.bots[name] = user["id"]
    if store is not None and parameter:
        store.values[parameter] = user["token"]


def retirements(state: FakeServer, since: int = 0) -> list[tuple[str, str]]:
    return [call for call in state.calls[since:] if call[0] == "DELETE" or call[1].endswith("/revokeToken")]


def retired_bot_is_removed_on_upgrade() -> None:
    require(RETIRED_BOT.removesuffix("-bot") not in bootstrap.CALLER_ROLES, "the bootstrap still creates a bot for the retired caller")
    require(
        (RETIRED_BOT.removesuffix("-bot"),) == bootstrap.RETIRED_CALLERS,
        f"the bootstrap retires more or fewer callers than the one: {bootstrap.RETIRED_CALLERS}",
    )
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        code, _out, err = run(environment(base), store)
        require(code == 0, f"the current callers failed first: {err}")
        seed_bot(state, RETIRED_BOT, store=store, parameter=RETIRED_PARAMETER)
        require(sorted(state.bots) == [RETIRED_BOT, "ingestion-bot", "lineage-bot"], "the earlier release left three bots")
        code, out, err = run(environment(base), store)
        require(code == 0, f"the upgrade run failed: {code} {err}")
        require(sorted(state.bots) == ["ingestion-bot", "lineage-bot"], f"the retired bot is still there: {sorted(state.bots)}")
        require(sorted(state.users) == ["ingestion-bot", "lineage-bot"], f"the retired bot user is still there: {sorted(state.users)}")
        require(len(state.revoked) == 1 and state.revoked[0] == str(uuid.uuid5(uuid.NAMESPACE_URL, RETIRED_BOT)), "the retired token was not revoked")
        require([call[0] for call in retirements(state)] == ["PUT", "DELETE", "DELETE"], f"revoke, then delete the bot and its user: {retirements(state)}")
        require(RETIRED_PARAMETER in store.values, "the bootstrap role cannot delete a parameter; that is an owner step")
        require("retired" in out and "comparison" in out, f"the run must say what it retired: {out}")
        assert_no_values(out, err)
        seen = len(state.calls)
        code, out, err = run(environment(base), store)
        require(code == 0 and retirements(state, seen) == [], f"a rerun must retire nothing: {retirements(state, seen)}")
        OBSERVED["retired_bot"] = {"bots_after": sorted(state.bots), "requests": [call[0] for call in retirements(state)]}


def foreign_bots_are_left_alone() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, "airflow-bot", email="airflow-bot@other.example")
        seed_bot(state, RETIRED_BOT + "-extra")
        before = sorted(state.bots)
        code, out, err = run(environment(base), store)
        require(code == 0, f"foreign bots must not fail a run: {err}")
        require(retirements(state) == [] and set(before) <= set(state.bots), f"a foreign bot was touched: {retirements(state)}")
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, RETIRED_BOT, email="someone@other.example")
        code, out, err = run(environment(base), store)
        require(
            code == 0 and RETIRED_BOT in state.bots and RETIRED_BOT in state.users, f"a bot with this name that the project did not create must stay: {err}"
        )
        require(retirements(state) == [], f"nothing may be revoked or deleted: {retirements(state)}")
        require("left" in out, f"the run must say it left the bot: {out}")
        OBSERVED["foreign_bots"] = {"requests": 0}


def refused_retirement_fails_visibly_but_others_finish() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, RETIRED_BOT, store=store, parameter=RETIRED_PARAMETER)
        state.refuse_delete = True
        code, out, err = run(environment(base), store)
        require(code == 1 and "comparison" in err, f"a refused retirement must fail and name the caller: {code} {err}")
        require(RETIRED_BOT in state.bots, "a refused retirement must leave the bot where it is")
        require(PARAMETERS["lineage"] in store.values and PARAMETERS["ingestion"] in store.values, "a refused retirement stopped the other callers")
        assert_no_values(out, err)
        OBSERVED["refused_retirement"] = {"exit": code}


def retirement_is_refused_for_an_administrator_or_unconfirmed_user() -> None:
    for label, admin in (("administrator", True), ("administrator status not reported", None)):
        with open_metadata() as (state, base):
            store = FakeParameterStore()
            seed_bot(state, RETIRED_BOT, admin=admin, store=store, parameter=RETIRED_PARAMETER)
            code, out, err = run(environment(base), store)
            require(code == 0, f"{label}: a refusal to retire is not a failure of the run: {err}")
            require(retirements(state) == [], f"{label}: nothing may be revoked or deleted: {retirements(state)}")
            require(RETIRED_BOT in state.bots and RETIRED_BOT in state.users, f"{label}: the bot and its user must stay")
            require("left" in out and "administrator" in out, f"{label}: the run must say why it left the bot: {out}")
            assert_no_values(out, err)
    OBSERVED["administrator_user"] = {"requests": 0}


def failed_user_read_fails_the_run_and_changes_nothing() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, RETIRED_BOT, store=store, parameter=RETIRED_PARAMETER)
        state.fail_user_read = True
        code, out, err = run(environment(base), store)
        require(code == 1 and "comparison" in err and "read" in err, f"a failed lookup must fail the run and name the caller: {code} {err}")
        require("ready" not in out, f"the run must not report ready: {out}")
        require(retirements(state) == [] and RETIRED_BOT in state.bots and RETIRED_BOT in state.users, "nothing may change after a failed lookup")
        require(PARAMETERS["lineage"] in store.values and PARAMETERS["ingestion"] in store.values, "a failed lookup stopped the other callers")
        state.fail_user_read = False
        code, out, err = run(environment(base), store)
        require(code == 0 and sorted(state.bots) == ["ingestion-bot", "lineage-bot"], f"the next run must finish the retirement: {code} {err}")
        OBSERVED["failed_user_read"] = {"exit": 1}


def every_failed_retirement_step_recovers_on_the_next_run() -> None:
    after_failure = {
        "revoke": (True, True),
        "delete_bot": (True, True),
        "delete_user": (False, True),
    }
    for step, (bot_stays, user_stays) in after_failure.items():
        with open_metadata() as (state, base):
            store = FakeParameterStore()
            seed_bot(state, RETIRED_BOT, store=store, parameter=RETIRED_PARAMETER)
            state.fail_once = step
            code, _out, err = run(environment(base), store)
            require(code == 1 and "comparison" in err, f"{step}: the failed step must fail the run: {code} {err}")
            require(
                (RETIRED_BOT in state.bots) == bot_stays and (RETIRED_BOT in state.users) == user_stays,
                f"{step}: unexpected state {sorted(state.bots)} {sorted(state.users)}",
            )
            code, out, err = run(environment(base), store)
            require(code == 0, f"{step}: the rerun failed: {err}")
            require(
                sorted(state.bots) == ["ingestion-bot", "lineage-bot"] and sorted(state.users) == ["ingestion-bot", "lineage-bot"],
                f"{step}: not retired after the rerun",
            )
            seen = len(state.calls)
            code, _out, _err = run(environment(base), store)
            require(code == 0 and retirements(state, seen) == [], f"{step}: a further rerun must send nothing")
    OBSERVED["recovery_steps"] = sorted(after_failure)


def an_unexpected_bot_answer_fails_the_run_with_its_class() -> None:
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, RETIRED_BOT, store=store, parameter=RETIRED_PARAMETER)
        state.malformed_bot = True
        code, out, err = run(environment(base), store)
        require(code == 1 and "comparison" in err and "AttributeError" in err, f"an unexpected answer must fail the run with its class: {code} {err}")
        require(retirements(state) == [] and RETIRED_BOT in state.users, "nothing may change after an unexpected answer")
        require(PARAMETERS["lineage"] in store.values, "an unexpected answer stopped the other callers")


def an_orphaned_user_is_checked_like_a_bot_user_before_it_is_deleted() -> None:
    for label, kwargs in (
        ("foreign email", {"email": "someone@other.example"}),
        ("administrator", {"admin": True}),
        ("no administrator evidence", {"admin": None}),
    ):
        with open_metadata() as (state, base):
            store = FakeParameterStore()
            seed_bot(state, RETIRED_BOT, **kwargs)
            del state.bots[RETIRED_BOT]
            code, out, err = run(environment(base), store)
            require(code == 0 and "left" in out, f"{label}: an orphan that is not the project's must be left: {code} {out} {err}")
            require(retirements(state) == [] and RETIRED_BOT in state.users, f"{label}: nothing may be revoked or deleted")
    with open_metadata() as (state, base):
        store = FakeParameterStore()
        seed_bot(state, RETIRED_BOT)
        del state.bots[RETIRED_BOT]
        state.fail_user_read = True
        code, out, err = run(environment(base), store)
        require(code == 1 and "comparison" in err and "ready" not in out, f"a failed orphan lookup must fail the run: {code} {err}")
        require(RETIRED_BOT in state.users and retirements(state) == [], "nothing may change after a failed orphan lookup")


CASES: dict[str, Callable[[], None]] = {
    "retirement_is_refused_for_an_administrator_or_unconfirmed_user": retirement_is_refused_for_an_administrator_or_unconfirmed_user,
    "failed_user_read_fails_the_run_and_changes_nothing": failed_user_read_fails_the_run_and_changes_nothing,
    "every_failed_retirement_step_recovers_on_the_next_run": every_failed_retirement_step_recovers_on_the_next_run,
    "an_orphaned_user_is_checked_like_a_bot_user_before_it_is_deleted": an_orphaned_user_is_checked_like_a_bot_user_before_it_is_deleted,
    "an_unexpected_bot_answer_fails_the_run_with_its_class": an_unexpected_bot_answer_fails_the_run_with_its_class,
    "retired_bot_is_removed_on_upgrade": retired_bot_is_removed_on_upgrade,
    "foreign_bots_are_left_alone": foreign_bots_are_left_alone,
    "refused_retirement_fails_visibly_but_others_finish": refused_retirement_fails_visibly_but_others_finish,
    "fresh_start": fresh_start,
    "refused_password_change_shows_status_and_server_message": refused_password_change_shows_status_and_server_message,
    "stored_password_outside_the_server_policy_is_refused_first": stored_password_outside_the_server_policy_is_refused_first,
    "openlineage_settings_refusal_fails_visibly": openlineage_settings_refusal_fails_visibly,
    "openlineage_settings_already_off_are_left_alone": openlineage_settings_already_off_are_left_alone,
    "reindex_starts_when_tables_exist_and_the_index_is_empty": reindex_starts_when_tables_exist_and_the_index_is_empty,
    "reindex_treats_a_missing_index_as_empty": reindex_treats_a_missing_index_as_empty,
    "reindex_is_not_started_without_tables": reindex_is_not_started_without_tables,
    "reindex_is_not_started_when_the_index_has_documents": reindex_is_not_started_when_the_index_has_documents,
    "reindex_refusal_fails_visibly_after_the_tokens_are_issued": reindex_refusal_fails_visibly_after_the_tokens_are_issued,
    "unreadable_table_count_fails_visibly": unreadable_table_count_fails_visibly,
    "the_index_line_follows_the_filled_index": the_index_line_follows_the_filled_index,
    "an_index_that_stays_empty_fails_at_the_deadline": an_index_that_stays_empty_fails_at_the_deadline,
    "an_earlier_reindex_that_still_runs_is_awaited": an_earlier_reindex_that_still_runs_is_awaited,
    "a_catalog_without_tables_states_zero_counts": a_catalog_without_tables_states_zero_counts,
    "an_unexpected_search_answer_is_never_a_count_of_zero": an_unexpected_search_answer_is_never_a_count_of_zero,
    "a_search_that_is_refused_during_the_reindex_is_asked_again": a_search_that_is_refused_during_the_reindex_is_asked_again,
    "an_incomplete_table_list_fails_without_a_line": an_incomplete_table_list_fails_without_a_line,
    "a_table_list_that_changes_between_two_pages_is_read_again": a_table_list_that_changes_between_two_pages_is_read_again,
    "a_success_after_the_deadline_is_refused": a_success_after_the_deadline_is_refused,
    "a_timer_that_ends_at_any_step_of_a_request_is_a_passed_deadline": a_timer_that_ends_at_any_step_of_a_request_is_a_passed_deadline,
    "an_alarm_that_is_due_is_taken_first": an_alarm_that_is_due_when_the_answer_is_back_is_taken_before_the_earlier_handler,
    "a_blocked_alarm_never_ends_the_process": a_blocked_alarm_never_ends_the_process,
    "a_parameter_store_that_never_answers_ends_with_the_deadline": a_parameter_store_that_never_answers_ends_with_the_deadline,
    "every_connection_opens_under_the_timer": every_connection_opens_under_the_timer,
    "a_partial_search_answer_is_never_read_as_a_full_one": a_partial_search_answer_is_never_read_as_a_full_one,
    "rerun_changes_nothing": rerun_changes_nothing,
    "stale_parameter_is_repaired": stale_parameter_is_repaired,
    "server_that_never_starts_fails_in_time": server_that_never_starts_fails_in_time,
    "refused_configuration_changes_nothing": refused_configuration_changes_nothing,
    "refused_bot_fails_but_others_finish": refused_bot_fails_but_others_finish,
    "missing_role_fails_visibly": missing_role_fails_visibly,
    "store_failure_names_only_the_class": store_failure_names_only_the_class,
    "wrong_stored_password_with_changed_factory_value_fails": wrong_stored_password_with_changed_factory_value_fails,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", action="append", choices=sorted(CASES))
    parser.add_argument("--output-root", type=Path, default=ROOT / "data/e2e/openmetadata_persistent")
    args = parser.parse_args()
    output = args.output_root / datetime.now(UTC).strftime("%Y%m%dT%H%M%S_%fZ")
    output.mkdir(parents=True)
    sources = [
        ROOT / "scripts/infrastructure" / name
        for name in ("openmetadata_persistent_bootstrap.py", "openmetadata_bootstrap.py", "run_openmetadata_persistent_e2e.py")
    ]
    results = []
    for name in args.case or CASES:
        try:
            CASES[name]()
        except (AssertionError, OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError) as error:
            results.append({"case": name, "pass": False, "error": f"{type(error).__name__}: {error}"})
        else:
            results.append({"case": name, "pass": True})
    report = {
        "created_at": datetime.now(UTC).isoformat(),
        "command": [sys.executable, "-m", "scripts.infrastructure.run_openmetadata_persistent_e2e", *sys.argv[1:]],
        "environment": {"python": sys.version.split()[0], "platform": sys.platform},
        "input_fixtures": "synthetic passwords and bot names in this file",
        "boundary": (
            "loopback HTTP stand-in of the OpenMetadata routes as the author knew them and an in-memory Parameter Store; "
            "no real OpenMetadata, AWS or Docker; routes and role names unproven against 2.0.7"
        ),
        "observed": OBSERVED,
        "cases": results,
        "pass": all(row["pass"] for row in results),
        "source_sha256": {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in sources},
        "cleanup": "no services started; the stand-in server and its thread were joined",
    }
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    sys.stdout.write(json.dumps({"pass": report["pass"], "report": str(output / "report.json"), "cases": results}) + "\n")
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
