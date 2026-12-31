"""Offline cases for the Parameter Store module and the Terraform names, against a loopback stand-in; no AWS service is contacted.

Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.secret_store_cases [--root <folder>]``. The cases are
one process, take seconds and start no container. ``scripts/infrastructure/run_secret_store_e2e.py`` runs them and keeps the report.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import functools
import importlib.util
import io
import json
import logging
import os
import re
import shutil
import socket
import stat
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from botocore.exceptions import ClientError

from scripts.infrastructure import render_project_config, secret_store
from scripts.infrastructure.mlflow_auth_stand_in import MlflowAuthStandIn
from scripts.infrastructure.secret_metadata_structure import reviewed_structure
from scripts.infrastructure.secret_store_stand_in import ACCOUNT, MANAGED_KEY, StandIn, StandInHandler
from scripts.project_names import DEFAULT_PROJECT

REPO_ROOT = Path(__file__).resolve().parents[2]
SECRET_RESOURCE = re.compile(r'^\s*(resource|data|ephemeral)\s+"(aws_secretsmanager_[a-z_]*|aws_ssm_parameter[a-z_]*)"', re.MULTILINE)
NAME = secret_store.POSTGRES_PASSWORD
DATA_KEY = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-1111-2222-3333-444455556666"
STALL_SECONDS = 30.0
WATCHDOG_SECONDS = 4.0  # a hold that a case forgot ends by itself after this long, and the case records that it did
# A check that loses the socket of a closing response ends about FIRST_BYTE_SECONDS after its deadline (the next read times out that long after the first byte).
# A check that holds its deadline ends 0.0003 to 0.0021 s after it (40 runs under load). The allowance lies between the two.
FIRST_BYTE_SECONDS = 0.35
DEADLINE_ALLOWANCE = 0.2

Case = Callable[[Path], dict[str, bool]]


STREAM_CHUNK = 1024 * 1024
SCAN_SECONDS = 120.0
SKIPPED_FOLDERS = (".git", ".venv", ".tools", "node_modules", ".terraform")


def read_status(path: Path, needles: list[bytes], deadline: float) -> str:
    """Read one regular file in chunks and say what was found: ``found``, ``clean``, ``skipped`` (no longer a regular file), ``changed`` or ``unfinished``.

    The open never waits (a named pipe with no writer would block an ordinary open for ever) and never follows a link, and it checks the kind and the size again
    on the descriptor. A file that grows past the size it had at the open, or a read that passes the deadline, ends as incomplete, so no read is unbounded.
    """
    overlap = max(len(needle) for needle in needles) - 1
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode):
            return "skipped"
        tail, total = b"", 0
        while True:
            if time.monotonic() > deadline:
                return "unfinished"
            chunk = handle.read(STREAM_CHUNK)
            if not chunk:
                return "clean"
            total += len(chunk)
            window = tail + chunk
            if any(needle in window for needle in needles):
                return "found"
            if total > info.st_size:
                return "changed"
            tail = window[-overlap:] if overlap else b""


def link_not_covered(path: Path, roots: list[Path]) -> bool:
    """Whether a link points at an existing target that no scan root holds, so the scan reads it through no root."""
    target = path.resolve()
    return target.exists() and not any(target.is_relative_to(root) for root in roots)


def files_holding(values: Iterable[str], roots: Iterable[Path], since: float, seconds: float = SCAN_SECONDS, report_links: bool = True) -> list[str]:
    """Every regular file under the roots written since ``since`` whose bytes hold one of the values, read in chunks whatever its size.

    The result also names what the scan could not cover, each with its reason, so that an empty result means a complete scan: a link made since ``since``
    to a target outside the roots (unless ``report_links`` is false, for a folder that other runs share), a file that changed while it was read and a scan
    that passed its
    ``seconds`` deadline. A pipe, a device or a link is never opened.
    """
    needles = [value.encode() for value in values if len(value) > 8]
    if not needles:
        return []
    found: list[str] = []
    scanned = [Path(root) for root in roots]
    resolved = [root.resolve() for root in scanned]
    deadline = time.monotonic() + seconds
    unfinished = f"{', '.join(str(root) for root in scanned)}: not finished: the scan passed its deadline"
    for root in scanned:
        for folder, names, files in os.walk(root):
            names[:] = [name for name in names if name not in SKIPPED_FOLDERS]
            for name in [*names, *files]:
                if time.monotonic() > deadline:
                    return [*found, unfinished]
                path = Path(folder) / name
                try:
                    info = path.lstat()
                    if info.st_mtime < since:
                        continue
                    if stat.S_ISLNK(info.st_mode):
                        if report_links and link_not_covered(path, resolved):
                            found.append(f"{path}: not covered: a link to a target outside the scan roots")
                        continue
                    if not stat.S_ISREG(info.st_mode):
                        continue
                    status = read_status(path, needles, deadline)
                except OSError:
                    continue
                if status == "found":
                    found.append(str(path))
                elif status in ("changed", "unfinished"):
                    found.append(f"{path}: {status if status == 'changed' else 'not finished'}: the read did not complete")
                if status == "unfinished":
                    return found
    return [*found, unfinished] if time.monotonic() > deadline else found


def refusal(call: Callable[[], Any]) -> str | None:
    """The text of the secret-store error a call raises, or ``None`` when it succeeds."""
    try:
        call()
    except secret_store.SecretStoreError as error:
        return str(error)
    return None


def secrets_only(simulated: Callable[..., Any], real: Callable[..., Any]) -> Callable[..., Any]:
    """A put that behaves as ``simulated`` for a secret and as the service does for the apply lock."""
    return lambda **arguments: real(**arguments) if arguments["Name"] == secret_store.APPLY_LOCK else simulated(**arguments)


def store_behaviour(root: Path) -> dict[str, bool]:
    """First use creates, a rerun changes nothing, each write is read back, a missing permission names the secret and no value is in any message."""
    began = time.time() - 1
    sentinel = "sentinel-" + os.urandom(8).hex()
    shared_name = secret_store.SHARED[0]
    printed = io.StringIO()
    with StandIn(shared={shared_name: sentinel + "-shared"}) as stand_in, contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
        store = secret_store.open_store(root, stand_in.endpoint)
        value, created = store.ensure(NAME, lambda: sentinel)
        writes_first = stand_in.writes()
        again, created_again = store.ensure(NAME, lambda: "must-not-be-used")
        writes_rerun = stand_in.writes()
        plain_read = store.get(NAME)
        store.put(secret_store.AIRFLOW_JWT_SECRET, sentinel + "-one")
        store.put(secret_store.AIRFLOW_JWT_SECRET, sentinel + "-two")
        missing = refusal(lambda: store.get(secret_store.REDIS_PASSWORD))
        before_wrong = len(stand_in.log)
        wrong = refusal(lambda: store.put("other/name", sentinel))
        wrong_read = refusal(lambda: store.find("other/name"))
        dash_name = refusal(lambda: store.find("healthcare-hai-prediction/postgres-password"))
        no_slash = refusal(lambda: store.find(secret_store.PREFIX.strip("/") + "/postgres_password"))
        read_only_write = refusal(lambda: store.put(secret_store.AIRFLOW_ADMIN, sentinel))
        shared_write = refusal(lambda: store.put(shared_name, sentinel))
        empty_value = refusal(lambda: store.put(NAME, ""))
        oversize_value = refusal(lambda: store.put(NAME, "x" * (secret_store.MAX_VALUE_BYTES + 1)))
        requests_for_wrong = len(stand_in.log) - before_wrong
        stand_in.values[secret_store.AIRFLOW_ADMIN] = sentinel + "-admin"
        admin_read = store.get(secret_store.AIRFLOW_ADMIN)
        before_shared = len(stand_in.log)
        shared_value = store.get(shared_name)
        shared_requests = [action for action, _ in stand_in.log[before_shared:]]
        stand_in.denied.add("CreateParameter")
        denied_create = refusal(lambda: store.ensure(secret_store.POLARIS_ROOT_SECRET, lambda: sentinel + "-denied"))
        stand_in.denied.clear()
        stand_in.denied.add("GetParameter")
        denied_read = refusal(lambda: store.get(NAME))
        stand_in.denied.clear()
        real_put = store.writer.put_parameter

        def racing(**arguments: Any) -> Any:
            stand_in.values[arguments["Name"]] = "winner-" + sentinel
            return real_put(**arguments)

        store.writer.put_parameter = secrets_only(racing, real_put)
        raced, raced_created = store.ensure(secret_store.POLARIS_READER_CLIENT_ID, lambda: "loser-" + sentinel)

        def altering(**arguments: Any) -> Any:
            return real_put(**{**arguments, "Value": arguments["Value"] + "-altered"})

        store.writer.put_parameter = secrets_only(altering, real_put)
        readback = refusal(lambda: store.put(secret_store.POLARIS_GOLD_CLIENT_ID, sentinel + "-readback"))
        retyped_name = next(name for name in secret_store.MANAGED if name not in stand_in.values)

        def retyping(**arguments: Any) -> Any:
            reply = real_put(**arguments)
            with stand_in.lock:
                stand_in.types[arguments["Name"]] = "String"
            return reply

        store.writer.put_parameter = secrets_only(retyping, real_put)
        retyped = refusal(lambda: store.put(retyped_name, sentinel + "-retyped"))
        store.writer.put_parameter = real_put
        written_types = {(item["type"], item["tier"]) for item in stand_in.writes_seen}
        stored_names = set(stand_in.values)
        refused_endpoint = refusal(lambda: secret_store.open_store(root, "http://example.org:4566"))
        ignores_endpoint_settings = secret_store.CLIENT_OPTIONS.get("ignore_configured_endpoint_urls") is True and secret_store.client_config() is not None
        messages = [
            str(text)
            for text in (
                missing,
                wrong,
                wrong_read,
                denied_create,
                denied_read,
                refused_endpoint,
                read_only_write,
                shared_write,
                empty_value,
                oversize_value,
                readback,
            )
        ]
    return {
        "first use creates the secret with the generated value": created and value == sentinel and writes_first == 1,
        "a rerun reads the stored value and changes nothing": not created_again and again == sentinel and writes_rerun == writes_first,
        "a read asks for decryption and returns the plain value": plain_read == sentinel and not plain_read.startswith("AQECAH"),
        "a new value replaces the old one": stand_in.values[secret_store.AIRFLOW_JWT_SECRET] == sentinel + "-two",
        "a missing secret fails and names it": missing is not None and secret_store.REDIS_PASSWORD in missing,
        "a name outside the managed names, a dash name and a name without the leading slash are refused before any request": wrong is not None
        and wrong_read is not None
        and dash_name is not None
        and no_slash is not None
        and requests_for_wrong == 0,
        "the Airflow administrator password is read and never written": admin_read == sentinel + "-admin" and read_only_write is not None,
        "a shared key is read from Secrets Manager and never written": shared_value == sentinel + "-shared"
        and shared_requests == ["GetSecretValue"]
        and shared_write is not None
        and shared_name not in stand_in.values,
        "an empty or oversized value is refused before any request": empty_value is not None and oversize_value is not None and requests_for_wrong == 0,
        "a missing create permission fails visibly and names the secret and the action": denied_create is not None
        and secret_store.POLARIS_ROOT_SECRET in denied_create
        and "creating" in denied_create,
        "a missing read permission fails visibly and names the secret": denied_read is not None and NAME in denied_read,
        "a concurrent create leaves the winner's value": not raced_created and raced == "winner-" + sentinel,
        "a write that the service stores differently is caught by the readback": readback is not None
        and secret_store.POLARIS_GOLD_CLIENT_ID in readback
        and "readback" in readback,
        "a write that the service stores as String is refused by the type readback and names the secret": retyped is not None
        and retyped_name in retyped
        and "String" in retyped.replace("SecureString", "")
        and sentinel not in retyped,
        "every write is a SecureString on the standard tier": written_types == {("SecureString", "Standard")},
        "the client allows two requests in all, not two retries": secret_store.CLIENT_OPTIONS["retries"] == {"total_max_attempts": 2, "mode": "standard"},
        "only managed names reach the stand-in": stored_names <= set(secret_store.MANAGED) | set(secret_store.READ_ONLY),
        "an endpoint off the loopback address is refused": refused_endpoint is not None,
        "the client ignores endpoint URLs from the environment and the AWS files": ignores_endpoint_settings,
        "no message holds a secret value": not any(sentinel in message for message in messages),
        "nothing is printed": printed.getvalue() == "",
        "no file under the scratch folder or the repository holds a secret value": not files_holding(
            [sentinel, "winner-" + sentinel], [Path(tempfile.gettempdir()), root], began, report_links=False
        ),
    }


def secrets_are_written_with_the_data_key(root: Path) -> dict[str, bool]:
    """With ``DATA_KEY_ARN`` set, every setup path writes its secret with the data key, a create and an overwrite alike. The store writes under the AWS managed
    key only when the setting names its alias. A setting that is missing or anything else is refused before any request, and no refusal holds a value."""
    from scripts.infrastructure import mlflow_reader_setup, openmetadata_persistent_bootstrap
    from scripts.lakehouse.aws_catalog_setup import PairVault

    sentinel = "keyed-" + os.urandom(8).hex()
    reader, token = secret_store.PREFIX + "mlflow_metadata_reader_password", secret_store.PREFIX + "openmetadata_bot_lineage"
    checks: dict[str, bool] = {}

    def written(stand_in: StandIn, call: Callable[[], object]) -> list[str]:
        start = len(stand_in.writes_seen)
        call()
        return [item["key"] for item in stand_in.writes_seen[start:]]

    with StandIn() as stand_in, mock.patch.dict(os.environ, {"DATA_KEY_ARN": DATA_KEY}):
        store = secret_store.open_store(root, stand_in.endpoint)
        paths: dict[str, Callable[[], object]] = {
            "a create": lambda: store.ensure(NAME, lambda: sentinel),
            "an overwrite": lambda: store.put(NAME, sentinel + "-two"),
            "the vault of the Polaris pairs": lambda: PairVault(store.parameters, project=store.project).put(
                secret_store.PREFIX + "aws_polaris_gold_client_id", sentinel
            ),
            "the MLflow reader setup": lambda: mlflow_reader_setup.stored_reader_login(store.parameters, reader, store.project),
            "the OpenMetadata bootstrap": lambda: openmetadata_persistent_bootstrap.write_parameter(store.parameters, token, sentinel),
        }
        for label, call in paths.items():
            checks[f"{label} names the data key"] = written(stand_in, call) == [DATA_KEY]
    with StandIn() as stand_in, mock.patch.dict(os.environ):
        os.environ["DATA_KEY_ARN"] = MANAGED_KEY
        store = secret_store.open_store(root, stand_in.endpoint)
        checks["the store writes under the AWS managed key when the setting names it"] = written(stand_in, lambda: store.put(NAME, sentinel)) == [MANAGED_KEY]
        for setting in (None, "", "-", "alias/another", DATA_KEY.rpartition("/")[2]):
            os.environ.pop("DATA_KEY_ARN", None)
            if setting is not None:
                os.environ["DATA_KEY_ARN"] = setting
            before = stand_in.requests()
            refused = refusal(lambda: store.put(NAME, sentinel + "-refused")) or ""
            checks[f"{setting} is refused before any request and the refusal holds no value"] = (
                "DATA_KEY_ARN" in refused and NAME in refused and sentinel not in refused and stand_in.requests() == before
            )
    return checks


def store_races(root: Path) -> dict[str, bool]:
    """Two initializers get one value; a loser waits for the winner and never writes; a winner that never shows its value ends the wait at the deadline."""
    sentinel = "race-" + os.urandom(8).hex()
    with StandIn() as stand_in:
        store = secret_store.open_store(root, stand_in.endpoint)
        barrier = threading.Barrier(2)
        returned: dict[str, tuple[str, bool]] = {}
        real_put = store.writer.put_parameter

        def meet(**arguments: Any) -> Any:
            with contextlib.suppress(threading.BrokenBarrierError):
                barrier.wait(timeout=5)
            return real_put(**arguments)

        store.writer.put_parameter = secrets_only(meet, real_put)

        def initialize(label: str) -> None:
            returned[label] = store.ensure(NAME, lambda: f"{sentinel}-{label}")

        threads = [threading.Thread(target=initialize, args=(label,)) for label in ("one", "two")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        stored = stand_in.values.get(NAME)
        creates = [entry for entry in stand_in.changed() if entry[1] == NAME]
        values = {value for value, _ in returned.values()}
        created_flags = sorted(flag for _, flag in returned.values())

        slow = secret_store.POLARIS_ROOT_SECRET
        timers: list[threading.Timer] = []

        def collide_late(**arguments: Any) -> Any:
            timers.append(threading.Timer(0.6, lambda: stand_in.values.__setitem__(slow, "late-" + sentinel)))
            timers[0].start()
            raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "exists"}}, "PutParameter")

        store.writer.put_parameter = secrets_only(collide_late, real_put)
        began = time.monotonic()
        waited, waited_created = store.ensure(slow, lambda: "must-not-be-used", wait=5)
        waited_seconds = time.monotonic() - began
        for timer in timers:
            timer.join(timeout=5)

        stuck = secret_store.POLARIS_READER_CLIENT_ID

        def collide(**arguments: Any) -> Any:
            raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "exists"}}, "PutParameter")

        store.writer.put_parameter = secrets_only(collide, real_put)
        changes_before = len(stand_in.changed())
        began = time.monotonic()
        never = refusal(lambda: store.ensure(stuck, lambda: sentinel + "-never", wait=0.6))
        never_seconds = time.monotonic() - began
        never_wrote = len(stand_in.changed()) == changes_before and stuck not in stand_in.values
        plain = next(name for name in secret_store.MANAGED if name not in stand_in.values and name not in (NAME, slow, stuck))

        def collide_plain(**arguments: Any) -> Any:
            with stand_in.lock:
                stand_in.values[plain], stand_in.types[plain] = "plain-" + sentinel, "String"
            raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "exists"}}, "PutParameter")

        store.writer.put_parameter = secrets_only(collide_plain, real_put)
        plain_winner = refusal(lambda: store.ensure(plain, lambda: sentinel + "-plain", wait=0.6))
        store.writer.put_parameter = real_put
    return {
        "two initializers return one value": len(values) == 1 and stored in values,
        "exactly one initializer created the secret and the stored value is the one returned": created_flags == [False, True] and len(creates) == 1,
        "a loser waits for the winner's value and returns it without writing": waited == "late-" + sentinel
        and not waited_created
        and 0.5 <= waited_seconds < 4,
        "a winner that never shows a value ends the wait at the deadline and nothing is written": never is not None
        and secret_store.POLARIS_READER_CLIENT_ID in never
        and 0.5 <= never_seconds < 4
        and never_wrote,
        "a winner stored as String is refused and named with its type, and its value is not returned": plain_winner is not None
        and plain in plain_winner
        and "String" in plain_winner.replace("SecureString", "")
        and sentinel not in plain_winner,
    }


HOLDER = "other-host:4242:20261224T220000Z:0badc0de"  # an apply lock value in the token shape, not a credential
RESOLVE = "services_apply resolve"


def write_refusal(root: Path, stand_in: StandIn, write: Callable[[secret_store.SecretStore], Any]) -> str | None:
    """The refusal of one write through a new store on the stand-in, or ``None`` when it succeeds."""
    store = secret_store.open_store(root, stand_in.endpoint)
    return refusal(lambda: write(store))


def store_apply_lock(root: Path) -> dict[str, bool]:
    """A secret is written only under the services apply lock: its writer takes the lock first, checks it just before the write and keeps it through the write.

    The other holder acts inside the stand-in, just before the request that the case names is carried out, so each window is hit exactly.
    """
    sentinel = "locked-" + os.urandom(8).hex()
    name = secret_store.AIRFLOW_JWT_SECRET
    checks: dict[str, bool] = {}
    default = secret_store.launch_hold_names(root / secret_store.VARIABLES)["SERVICES_APPLY_LOCK_PARAMETER_NAME"]
    checks["the lock is the parameter that the services apply command creates"] = default == secret_store.APPLY_LOCK
    for label, write in (
        ("a put", lambda store: store.put(name, sentinel)),
        ("a create", lambda store: store.ensure(name, lambda: sentinel, wait=1.0)),
    ):
        with StandIn() as stand_in:
            store = secret_store.open_store(root, stand_in.endpoint)
            write(store)
            checks[f"{label} takes the lock, writes and gives the lock back"] = (
                stand_in.values.get(name) == sentinel and stand_in.apply_lock is None and stand_in.lock_requests[:1] == ["CreateLock"]
            )
        with StandIn() as stand_in:
            stand_in.apply_lock = HOLDER
            refused = write_refusal(root, stand_in, write) or ""
            checks[f"{label} is refused while another holder has the lock, and names the holder and the command that clears it"] = (
                name in refused and HOLDER in refused and RESOLVE in refused and not stand_in.values and stand_in.apply_lock == HOLDER
            )
        with StandIn() as stand_in:
            taken: list[bool] = []

            def take(stand_in: StandIn = stand_in, taken: list[bool] = taken) -> None:
                taken.append(stand_in.take_lock(HOLDER))

            stand_in.before = {"OverwriteParameter": take, "CreateParameter": take}
            write_refusal(root, stand_in, write)
            checks[f"a holder that takes the lock between the lock read of {label} and its write is refused"] = taken == [False]
        with StandIn() as stand_in:

            def replace(stand_in: StandIn = stand_in) -> None:
                stand_in.apply_lock = HOLDER

            stand_in.before = {"ReadLock": replace}
            refused = write_refusal(root, stand_in, write) or ""
            checks[f"{label} whose lock another holder replaced before the write is refused and leaves that lock"] = (
                name in refused and "lock" in refused and not stand_in.values and stand_in.apply_lock == HOLDER
            )
    return checks | store_lock_answers(root, name, sentinel) | store_lock_recovery(root, name, sentinel)


def store_lock_answers(root: Path, name: str, sentinel: str) -> dict[str, bool]:
    """A lock create, a secret write and a lock delete that get no answer keep the token and name it with its command; none of them is sent twice."""
    checks: dict[str, bool] = {}
    with StandIn() as stand_in:
        stand_in.server_errors = {"CreateLock"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        token = re.search(r"--token '([^']+)'", refused)
        checks["a lock create without an answer is sent once and names its token and the command"] = (
            stand_in.lock_requests.count("CreateLock") == 1 and RESOLVE in refused and token is not None and not stand_in.values
        )
    with StandIn() as stand_in:
        stand_in.lose_replies = {"CreateLock"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a lock create whose answer is lost names the token that the lock holds, and writes nothing"] = (
            stand_in.apply_lock is not None and stand_in.apply_lock in refused and RESOLVE in refused and not stand_in.values
        )
    for fault in ("server_errors", "lose_replies"):
        with StandIn() as stand_in:
            setattr(stand_in, fault, {"PutParameter"})
            refused = write_refusal(root, stand_in, lambda store: store.put(name, sentinel)) or ""
            checks[f"a secret write without an answer ({fault}) is sent once, keeps the lock and names its token"] = (
                stand_in.writes() == 1 and stand_in.apply_lock is not None and stand_in.apply_lock in refused and RESOLVE in refused and sentinel not in refused
            )
    with StandIn() as stand_in:
        stand_in.server_errors = {"DeleteLock"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a lock delete without an answer is sent once and names the token that stays"] = (
            stand_in.lock_requests.count("DeleteLock") == 1 and stand_in.apply_lock is not None and stand_in.apply_lock in refused and RESOLVE in refused
        )
    for action, code in (
        ("CreateLock", "ParameterAlreadyExists"),
        ("ReadLock", "ParameterNotFound"),
        ("CreateParameter", "ParameterAlreadyExists"),
        ("DeleteLock", "ParameterNotFound"),
    ):
        with StandIn() as stand_in:
            stand_in.server_errors, stand_in.server_codes = {action}, {action: code}
            refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).ensure(name, lambda: sentinel, wait=5.0)) or ""
            first = stand_in.lock_tokens[0] if stand_in.lock_tokens else "no lock was created"
            checks[f"{code} in a server error to {action} proves nothing: the first try ends and names its token"] = (
                len(stand_in.lock_tokens) == 1 and first in refused and RESOLVE in refused and (action == "CreateLock" or stand_in.apply_lock == first)
            )
    with StandIn() as stand_in:
        stand_in.server_errors, stand_in.server_codes = {"GetParameter"}, {"GetParameter": "ParameterNotFound"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).ensure(name, lambda: sentinel, wait=5.0)) or ""
        checks["ParameterNotFound in a server error to a read does not make a secret absent"] = bool(refused) and not stand_in.lock_tokens
    with StandIn() as stand_in, mock.patch.object(secret_store, "COLLISION_WAIT_SECONDS", 0.1):
        stand_in.apply_lock = "secret-store:1:20261224T220000Z:0badc0de"
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a put starts no new try that would end its waiting time"] = len(stand_in.lock_tokens) == 1 and "another secret write" in refused
    real_sleep = time.sleep
    late = SimpleNamespace(monotonic=time.monotonic, sleep=lambda seconds: real_sleep(seconds + 0.3))
    with StandIn() as stand_in, mock.patch.multiple(secret_store, COLLISION_WAIT_SECONDS=0.5, COLLISION_POLL_SECONDS=0.25, time=late):
        stand_in.apply_lock = "secret-store:1:20261224T220000Z:0badc0de"
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a put that wakes after its waiting time starts no new try"] = len(stand_in.lock_tokens) == 1 and "another secret write" in refused
    with StandIn() as stand_in:
        stand_in.apply_lock = "secret-store:1:20261224T220000Z:0badc0de"
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).ensure(name, lambda: sentinel, wait=1.0)) or ""
        checks["a create that waited for the lock to its end names the holder"] = "another secret write" in refused and stand_in.apply_lock in refused
    with StandIn() as stand_in:
        stand_in.denied = {"PutParameter"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a refused secret write gives the lock back"] = "AccessDeniedException" in refused and stand_in.apply_lock is None
    with StandIn() as stand_in:
        stand_in.throttled = {"CreateLock", "OverwriteParameter", "DeleteLock"}
        refused_text = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel))
        checks["a write whose requests are throttled is tried again as a whole and ends"] = (
            refused_text is None and stand_in.values.get(name) == sentinel and stand_in.apply_lock is None
        )
        checks["every try after a throttling answer creates the lock with a token of its own"] = len(set(stand_in.lock_tokens)) == len(stand_in.lock_tokens) > 1
    for action in ("CreateLock", "OverwriteParameter", "DeleteLock"):
        with StandIn() as stand_in:
            stand_in.throttled, stand_in.throttle_status = {action}, 500
            refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
            sent = stand_in.writes() if action == "OverwriteParameter" else stand_in.lock_requests.count(action)
            checks[f"a throttling code in a server error is no refusal: {action} is sent once and the error names the token"] = (
                sent == 1 and "ThrottlingException" in refused and RESOLVE in refused and "--token" in refused
            )
    with StandIn() as stand_in:
        stand_in.throttled = {"OverwriteParameter"}

        def next_create_finds_a_holder(stand_in: StandIn = stand_in) -> None:
            stand_in.before["CreateLock"] = lambda: setattr(stand_in, "apply_lock", HOLDER)

        stand_in.before["OverwriteParameter"] = next_create_finds_a_holder
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["after a throttled secret write a new holder of the lock is respected"] = (
            stand_in.writes() == 1 and "holds the services apply lock" in refused and stand_in.apply_lock == HOLDER and not stand_in.values
        )
    with StandIn() as stand_in:
        stand_in.throttled = {"DeleteLock"}

        def next_read_finds_a_holder(stand_in: StandIn = stand_in) -> None:
            stand_in.before["ReadLock"] = lambda: setattr(stand_in, "apply_lock", HOLDER)

        stand_in.before["DeleteLock"] = next_read_finds_a_holder
        refused_text = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel))
        checks["after a throttled lock delete a new holder of the lock keeps it"] = (
            refused_text is None and stand_in.apply_lock == HOLDER and stand_in.lock_requests.count("DeleteLock") == 1
        )
    with StandIn() as stand_in:
        stand_in.apply_lock = "foreign-value-of-another-form"
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel)) or ""
        checks["a lock value without the token form is not repeated and gets no resolve command"] = (
            "unknown form" in refused and "foreign-value" not in refused and "--token" not in refused and not stand_in.values
        )
    with StandIn() as stand_in:
        stand_in.stalled = {"CreateParameter"}
        refused = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).ensure(name, lambda: sentinel, wait=1.0)) or ""
        checks["a create abandoned at its deadline keeps the lock and names its token"] = (
            "did not finish within" in refused and stand_in.apply_lock is not None and stand_in.apply_lock in refused and RESOLVE in refused
        )
    for label, method in (("taken", "put_parameter"), ("given back", "delete_parameter")):
        with StandIn() as stand_in:
            store = secret_store.open_store(root, stand_in.endpoint)
            whole = getattr(store.writer, method)
            asked: list[str] = []

            def interrupted(whole: Any = whole, asked: list[str] = asked, stand_in: StandIn = stand_in, **request: Any) -> None:
                if request["Name"] == secret_store.APPLY_LOCK:
                    asked.append(request.get("Value") or stand_in.apply_lock or "no lock")
                    raise KeyboardInterrupt
                whole(**request)

            shown = io.StringIO()
            with mock.patch.object(store.writer, method, interrupted), contextlib.redirect_stderr(shown), contextlib.suppress(KeyboardInterrupt):
                store.put(name, sentinel)
            checks[f"an interrupt while the lock is {label} names the token"] = RESOLVE in shown.getvalue() and len(asked) == 1 and asked[0] in shown.getvalue()
    with StandIn() as stand_in:
        stand_in.stalled = {"CreateParameter"}
        store, shown = secret_store.open_store(root, stand_in.endpoint), io.StringIO()
        whole_within = secret_store.within

        def interrupted_wait(seconds: float, call: Any, what: str, end: float | None = None) -> Any:
            if not what.startswith("creating"):
                return whole_within(seconds, call, what, end)
            with contextlib.suppress(secret_store.CallAbandoned):
                whole_within(1.0, call, what, end)
            raise KeyboardInterrupt

        with mock.patch.object(secret_store, "within", interrupted_wait), contextlib.redirect_stderr(shown), contextlib.suppress(KeyboardInterrupt):
            store.ensure(name, lambda: sentinel, wait=5.0)
        checks["an interrupt while a create runs in its own thread names the token of its lock"] = (
            stand_in.apply_lock is not None and stand_in.apply_lock in shown.getvalue() and RESOLVE in shown.getvalue()
        )
    return checks


def store_lock_recovery(root: Path, name: str, sentinel: str) -> dict[str, bool]:
    """Two secret writers take turns, and ``services_apply resolve`` gives back the lock of a secret write that stopped, without services or a hold change."""
    from scripts.infrastructure import services_apply

    checks: dict[str, bool] = {}
    for label, write in (("put", lambda store: store.put(name, sentinel)), ("ensure", lambda store: store.ensure(name, lambda: sentinel, wait=5.0))):
        with StandIn() as stand_in:
            stand_in.apply_lock = "secret-store:1:20261224T220000Z:0badc0de"

            def give_back(stand_in: StandIn = stand_in) -> None:
                stand_in.apply_lock = None

            timer = threading.Timer(0.5, give_back)
            timer.start()
            refused = write_refusal(root, stand_in, write)
            timer.join(timeout=5)
            checks[f"{label} waits for the lock of another secret write"] = refused is None and stand_in.values.get(name) == sentinel
    with StandIn() as stand_in:
        stand_in.lose_replies = {"PutParameter"}
        refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(name, sentinel))
        token = stand_in.apply_lock or ""
        hold = {"value": "held by services_apply"}

        def services() -> bool:
            raise render_project_config.ConfigurationError("the services stack has no outputs")

        def delete() -> None:
            stand_in.apply_lock = None

        steps = services_apply.Steps(
            put=lambda value: hold.update(value=value),
            get=lambda: hold["value"],
            stable=services,
            report=lambda line: None,
            lock=services_apply.LockStore(create=lambda value: None, get=lambda: stand_in.apply_lock, delete=delete),
        )
        try:
            steps.resolve("checked the secret", token)
            resolved = True
        except (services_apply.ServicesApplyError, render_project_config.ConfigurationError):
            resolved = False
        checks["resolve gives back the lock of a stopped secret write before any services stack exists and leaves the hold as it was"] = (
            resolved and bool(token) and stand_in.apply_lock is None and hold["value"] == "held by services_apply"
        )
    return checks


def store_late_winner(root: Path) -> dict[str, bool]:
    """A read of the winner's value still unanswered when the wait ends is refused, its late answer is not accepted and no read starts after the wait.

    The read is held until the case releases it. The refusal must be the call helper's own "did not finish within" error, raised while the read is in flight and
    still held: a release by the watchdog (a hold that ended on its own) fails the case, so a caller that waited for the answer cannot pass.
    """
    sentinel = "late-" + os.urandom(8).hex()
    name = secret_store.POLARIS_ROOT_SECRET
    with StandIn(shared={}) as stand_in:
        store = secret_store.open_store(root, stand_in.endpoint)
        real_get, real_put = store.parameters.get_parameter, store.writer.put_parameter
        reads: list[int] = []
        blocked, release = threading.Event(), threading.Event()
        watchdog_fired: list[bool] = []

        def collide(**arguments: Any) -> Any:
            raise ClientError({"Error": {"Code": "ParameterAlreadyExists", "Message": "exists"}}, "PutParameter")

        def held_get(**arguments: Any) -> Any:
            if arguments["Name"] == secret_store.APPLY_LOCK:
                return real_get(**arguments)
            reads.append(len(reads) + 1)
            if len(reads) > 1:
                blocked.set()
                if not release.wait(timeout=WATCHDOG_SECONDS):
                    watchdog_fired.append(True)
                stand_in.values[name] = sentinel
            return real_get(**arguments)

        store.writer.put_parameter, store.parameters.get_parameter = secrets_only(collide, real_put), held_get
        try:
            late = refusal(lambda: store.ensure(name, lambda: "must-not-be-used", wait=1.0))
            refused_while_held = not release.is_set() and not watchdog_fired
            arrived = blocked.is_set()
        finally:
            release.set()
        for thread in threading.enumerate():
            if thread.name == "secret-call":
                thread.join(timeout=WATCHDOG_SECONDS + 2)
        store.writer.put_parameter, store.parameters.get_parameter = real_put, real_get
    return {
        "a read that is still unanswered at the end of the wait is refused with the deadline error, naming the secret, and its value is not returned": late
        is not None
        and name in late
        and "did not finish within" in late
        and sentinel not in late,
        "the call refuses while that read is in flight and still held, before the case or the watchdog releases it": refused_while_held and arrived,
        "no read starts after the wait is spent": reads == [1, 2],
    }


def store_deadline(root: Path) -> dict[str, bool]:
    """A stalled fetch returns at the deadline naming each unread secret, and a healthy fetch returns every value."""
    sentinel = "fetch-" + os.urandom(8).hex()
    names = [secret_store.POSTGRES_PASSWORD, secret_store.POLARIS_ROOT_SECRET, secret_store.REDIS_PASSWORD]
    with StandIn({names[0]: sentinel + "-a", names[1]: sentinel + "-b"}) as stand_in:
        healthy = secret_store.fetch_all(root, stand_in.endpoint, names, 10)
        stand_in.stalled.add("GetParameter")
        began = time.monotonic()
        stalled = secret_store.fetch_all(root, stand_in.endpoint, names, 1.0)
        stalled_seconds = time.monotonic() - began
        stand_in.released.set()
    unreadable = secret_store.fetch_all(root, "http://example.org:4566", names, 5)
    return {
        "a healthy fetch returns every present value and marks the missing one": healthy[names[0]] == sentinel + "-a"
        and healthy[names[1]] == sentinel + "-b"
        and isinstance(healthy[names[2]], secret_store.SecretMissing),
        "a stalled fetch returns at the deadline": 0.9 <= stalled_seconds < 3,
        "a stalled fetch names every unread secret and holds no value": all(
            isinstance(stalled[name], secret_store.SecretStoreError) and name in str(stalled[name]) for name in names
        ),
        "a failure to set up the client is reported for every name": all(isinstance(unreadable[name], secret_store.SecretStoreError) for name in names),
    }


def regular_text(path: Path) -> str | None:
    """The text of a regular file, or ``None`` for a link, a pipe or any other kind of entry, none of which is opened for a wait or followed."""
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as handle:
            return handle.read().decode() if stat.S_ISREG(os.fstat(handle.fileno()).st_mode) else None
    except OSError:
        return None


def source_offenders(root: Path, partial: bool = False) -> list[str]:
    """The Terraform files that declare a secret or a parameter; only a data source of a public AWS parameter (``/aws/service/...``) and the secret metadata
    module and root, each exactly as reviewed (``secret_metadata_structure``), are no offender. The reviewed files must all be there, except in a fixture tree
    that asks for ``partial``."""
    exact, structural = reviewed_structure(root, partial)
    found = sorted(structural)
    if (root / "infra").is_symlink():
        return found
    for path in sorted((root / "infra").rglob("*.tf")):
        if ".terraform" in path.parts:
            continue
        text = regular_text(path)
        if text is None:
            found.append(f"{path.relative_to(root)} (not a regular file)")
            continue
        if path.relative_to(root).as_posix() in exact:
            continue
        for match in SECRET_RESOURCE.finditer(text):
            body = text[match.end() : text.find("\n}", match.end())]
            if match.group(2) == "aws_ssm_parameter" and match.group(1) == "data" and re.search(r'^\s*name\s*=\s*"/aws/service/', body, re.MULTILINE):
                continue
            found.append(str(path.relative_to(root)))
    return found


def variable_defaults(root: Path, names: Iterable[str]) -> list[str | None]:
    """The default of each named variable in ``infra/iam/variables.tf``, or ``None`` when it has none."""
    text = (root / secret_store.VARIABLES).read_text()
    return [(found.group(1) if (found := re.search(rf'variable "{name}" \{{[^}}]*?default\s*=\s*"([^"]*)"', text, re.DOTALL)) else None) for name in names]


def a_parameter_resource_is_always_an_offender() -> bool:
    """The services stack manages no parameter: a plain String parameter resource there is an offender like any other."""
    block = 'resource "aws_ssm_parameter" "managed_value" {\n  name = "/healthcare_hai_prediction/managed_value"\n  type = "String"\n  value = "1"\n}\n'
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        (root / "infra/services").mkdir(parents=True)
        (root / "infra/services/main.tf").write_text(block)
        return source_offenders(root, partial=True) == ["infra/services/main.tf"]


REVIEWED_FILES = (
    "infra/modules/secret_metadata/main.tf",
    "infra/modules/secret_metadata/variables.tf",
    "infra/modules/secret_metadata/versions.tf",
    "infra/secrets/main.tf",
    "infra/secrets/variables.tf",
    "infra/secrets/versions.tf",
    "infra/secrets/outputs.tf",
)


def metadata_module_cases() -> dict[str, bool]:
    """The secret metadata module and its one root are the only declarers the source check accepts, each exactly as reviewed: any other token, block, file or
    call of the module is an offender, however it is written (a comment before an argument, a variable copied through a local, a second module call)."""
    reviewed = {name: (REPO_ROOT / name).read_text() for name in REVIEWED_FILES}
    module = "infra/modules/secret_metadata/main.tf"
    root_main = "infra/secrets/main.tf"

    def offenders_of(changes: dict[str, str | None]) -> set[str]:
        """The offenders of the reviewed tree after the changes (a path with ``None`` is removed)."""
        files = {**reviewed, **changes}
        with tempfile.TemporaryDirectory() as folder:
            for name, text in files.items():
                if text is not None:
                    target = Path(folder) / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(text)
            return set(source_offenders(Path(folder)))

    def linked_offenders(link: str) -> set[str]:
        """The offenders of the reviewed tree after ``link`` is made a symbolic link to a file outside the tree."""
        with tempfile.TemporaryDirectory() as folder:
            for name, text in reviewed.items():
                target = Path(folder) / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(text)
            outside = Path(folder) / "outside.txt"
            outside.write_text('{"resource": {}}')
            path = Path(folder) / link
            path.parent.mkdir(parents=True, exist_ok=True)
            path.unlink(missing_ok=True)
            path.symlink_to(outside)
            return {item.removesuffix(" (not a regular file)") for item in source_offenders(Path(folder))}

    def linked_directory_offenders(directory: str) -> set[str]:
        """The offenders of the reviewed tree after ``directory`` is made a symbolic link to a copy of itself that holds one more Terraform file."""
        with tempfile.TemporaryDirectory() as folder:
            for name, text in reviewed.items():
                target = Path(folder) / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(text)
            copy = Path(folder) / "elsewhere" / directory.replace("/", "_")
            shutil.copytree(Path(folder) / directory, copy)
            (copy / "extra.tf").write_text('resource "terraform_data" "x" {\n  input = "y"\n}\n')
            shutil.rmtree(Path(folder) / directory)
            (Path(folder) / directory).symlink_to(copy, target_is_directory=True)
            return {item.removesuffix(" (not a regular file)") for item in source_offenders(Path(folder))}

    def opened_behind_a_linked_infra() -> tuple[set[str], list[str]]:
        """The offenders of a tree whose ``infra`` is a symbolic link, and every file behind the link that either checker pass opened."""
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / "tree"
            root.mkdir()
            outside = Path(folder).resolve() / "elsewhere"
            for name, text in {**reviewed, "infra/services/outside.tf.json": '{"locals": {}}', "infra/services/outside.tf": "locals {}\n"}.items():
                target = outside / name.removeprefix("infra/")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(text)
            (root / "infra").symlink_to(outside, target_is_directory=True)
            opened: list[str] = []
            real_read_text, real_open = Path.read_text, os.open

            def note(path: object) -> None:
                resolved = Path(str(path)).resolve()
                if resolved.is_relative_to(outside) and resolved.is_file():
                    opened.append(resolved.name)

            def recording_read_text(path: Path, *arguments: Any, **options: Any) -> str:
                note(path)
                return real_read_text(path, *arguments, **options)

            def recording_open(path: Any, *arguments: Any, **options: Any) -> int:
                note(path)
                return real_open(path, *arguments, **options)

            with mock.patch.object(Path, "read_text", recording_read_text), mock.patch.object(os, "open", recording_open):
                offenders = set(source_offenders(root))
            return offenders, opened

    behind_offenders, behind_opened = opened_behind_a_linked_infra()
    extra_call = reviewed[root_main] + (
        '\nmodule "other" {\n  source = "../modules/secret_metadata"\n  secret_names = { x = "/healthcare_hai_prediction/x" }\n'
        '  project_name = "healthcare_hai_prediction"\n  aws_region = "us-west-2"\n  expected_account_id = "111111111111"\n}\n'
    )
    return {
        "a linked infra folder is the offender": behind_offenders == {"infra"},
        "no file behind a linked infra folder is opened by either checker pass": behind_opened == [],
        "the reviewed tree is no offender": offenders_of({}) == set(),
        "a tree with neither the module nor the root names every reviewed file": offenders_of(dict.fromkeys(REVIEWED_FILES)) == set(REVIEWED_FILES),
        "a tree without the root names every file of the root": offenders_of({name: None for name in REVIEWED_FILES if name.startswith("infra/secrets/")})
        == {name for name in REVIEWED_FILES if name.startswith("infra/secrets/")},
        "a tree without the module names every file of the module": offenders_of({name: None for name in REVIEWED_FILES if name.startswith("infra/modules/")})
        == {name for name in REVIEWED_FILES if name.startswith("infra/modules/")},
        "the same module in another folder is an offender": offenders_of({"infra/services/secret_metadata.tf": reviewed[module]})
        == {"infra/services/secret_metadata.tf"},
        "the module with a value argument is an offender": offenders_of(
            {module: reviewed[module].replace("value_wo_version = 1", 'value_wo_version = 1\n  value = "x"')}
        )
        == {module},
        "the module with an insecure value argument is an offender": offenders_of(
            {module: reviewed[module].replace("value_wo_version = 1", 'value_wo_version = 1\n  insecure_value = "x"')}
        )
        == {module},
        "an argument behind a block comment on the same line is an offender": offenders_of(
            {module: reviewed[module].replace("value_wo_version = 1", 'value_wo_version = 1\n  /* reviewed */ insecure_value = "x"')}
        )
        == {module},
        "an argument after a hash comment line is an offender": offenders_of(
            {module: reviewed[module].replace("value_wo_version = 1", 'value_wo_version = 1\n  # reviewed\n  value = "x"')}
        )
        == {module},
        "a variable copied through a local into another resource is an offender": offenders_of(
            {module: reviewed[module] + '\nlocals {\n  copy = var.secret_names\n}\n\nresource "terraform_data" "copy" {\n  input = local.copy\n}\n'}
        )
        == {module},
        "the module with a secret data source added is an offender": offenders_of(
            {module: reviewed[module] + '\ndata "aws_secretsmanager_secret_version" "x" {}\n'}
        )
        == {module},
        "the module without the ephemeral read is an offender": offenders_of(
            {module: reviewed[module].replace("ephemeral.aws_ssm_parameter.secret[each.key].value", '"literal"')}
        )
        == {module},
        "another file in the module folder is an offender": offenders_of(
            {"infra/modules/secret_metadata/extra.tf": 'resource "terraform_data" "x" {\n  input = "y"\n}\n'}
        )
        == {"infra/modules/secret_metadata/extra.tf"},
        "a changed variable file of the module is an offender": offenders_of(
            {"infra/modules/secret_metadata/variables.tf": reviewed["infra/modules/secret_metadata/variables.tf"] + 'variable "extra" {\n  type = string\n}\n'}
        )
        == {"infra/modules/secret_metadata/variables.tf"},
        "a second call of the module in its root is an offender": offenders_of({root_main: extra_call}) == {root_main},
        "a call of the module from another root is an offender": offenders_of({"infra/services/leak.tf": reviewed[root_main]}) == {"infra/services/leak.tf"},
        "a call of the module from another root with a variable is an offender": offenders_of(
            {"infra/services/leak.tf": 'module "m" {\n  source = "../modules/secret_metadata"\n}\n'}
        )
        == {"infra/services/leak.tf"},
        "a JSON file with a duplicated member is an offender": offenders_of(
            {"infra/services/leak.tf.json": '{"output": {"a": {"value": 1}}, "output": {"leak": {"value": 2}}}'}
        )
        == {"infra/services/leak.tf.json"},
        "a JSON file with a duplicated nested member is an offender": offenders_of({"infra/services/leak.tf.json": '{"locals": {"x": 1, "x": 2}}'})
        == {"infra/services/leak.tf.json"},
        "the root folder replaced by a link to a copy with an extra file is an offender": bool(linked_directory_offenders("infra/secrets")),
        "the module folder replaced by a link to a copy with an extra file is an offender": bool(linked_directory_offenders("infra/modules/secret_metadata")),
        "a root without its output file is an offender": offenders_of({"infra/secrets/outputs.tf": None}) == {"infra/secrets/outputs.tf"},
        "a module without its variable file is an offender": offenders_of({"infra/modules/secret_metadata/variables.tf": None})
        == {"infra/modules/secret_metadata/variables.tf"},
        "a JSON file that escapes the parameter kind is an offender": offenders_of(
            {"infra/services/leak.tf.json": '{"data": {"aws\\u005fssm\\u005fparameter": {"x": {"name": "/healthcare_hai_prediction/postgres_password"}}}}'}
        )
        == {"infra/services/leak.tf.json"},
        "a JSON file that escapes the module name is an offender": offenders_of(
            {"infra/services/leak.tf.json": '{"module": {"m": {"source": "../modules/secret\\u005fmetadata"}}}'}
        )
        == {"infra/services/leak.tf.json"},
        "a symbolic link named like a Terraform JSON file is an offender": linked_offenders("infra/services/leak.tf.json") == {"infra/services/leak.tf.json"},
        "a symbolic link named like a Terraform file is an offender": linked_offenders("infra/services/leak.tf") == {"infra/services/leak.tf"},
        "a symbolic link in the module folder is an offender": linked_offenders("infra/modules/secret_metadata/extra.tf.json")
        == {"infra/modules/secret_metadata/extra.tf.json"},
        "a symbolic link in place of a reviewed file is an offender": linked_offenders("infra/secrets/outputs.tf") == {"infra/secrets/outputs.tf"},
        "a changed import block of the root is an offender": offenders_of(
            {root_main: reviewed[root_main].replace("to = module.secret_metadata", "to = module.other")}
        )
        == {root_main},
        "a JSON file in the module folder is an offender": offenders_of(
            {"infra/modules/secret_metadata/extra.tf.json": '{"resource": {"terraform_data": {"x": {}}}}'}
        )
        == {"infra/modules/secret_metadata/extra.tf.json"},
        "a JSON file that declares a parameter anywhere is an offender": offenders_of(
            {"infra/services/leak.tf.json": '{"resource": {"aws_ssm_parameter": {"x": {"name": "/a", "type": "String", "value": "y"}}}}'}
        )
        == {"infra/services/leak.tf.json"},
        "a JSON file that calls the module anywhere is an offender": offenders_of(
            {"infra/services/leak.tf.json": '{"module": {"m": {"source": "../modules/secret_metadata"}}}'}
        )
        == {"infra/services/leak.tf.json"},
        "a JSON file in the root folder is an offender": offenders_of({"infra/secrets/extra.tf.json": '{"output": {"x": {"value": "1"}}}'})
        == {"infra/secrets/extra.tf.json"},
        "another file in the root folder is an offender": offenders_of({"infra/secrets/extra.tf": 'resource "terraform_data" "x" {\n  input = "y"\n}\n'})
        == {"infra/secrets/extra.tf"},
        "an override file in the root folder is an offender": offenders_of({"infra/secrets/main_override.tf": 'provider "aws" {\n  region = "x"\n}\n'})
        == {"infra/secrets/main_override.tf"},
        "an output added to the root is an offender": offenders_of(
            {root_main: reviewed[root_main] + '\noutput "leak" {\n  value = module.secret_metadata\n}\n'}
        )
        == {root_main},
        "a resource added to the root is an offender": offenders_of({root_main: reviewed[root_main] + '\nresource "terraform_data" "x" {\n  input = "y"\n}\n'})
        == {root_main},
        "a data source added to the root is an offender": offenders_of({root_main: reviewed[root_main] + '\ndata "aws_caller_identity" "x" {}\n'})
        == {root_main},
        "a second provider of the root is an offender": offenders_of({root_main: reviewed[root_main] + '\nprovider "aws" {\n  alias = "other"\n}\n'})
        == {root_main},
        "a changed provider of the root is an offender": offenders_of(
            {root_main: reviewed[root_main].replace("allowed_account_ids", "insecure = true\n  allowed_account_ids")}
        )
        == {root_main},
        "a local of the root that is not a variable is an offender": offenders_of(
            {root_main: reviewed[root_main].replace("secret_names = {", 'secret_names = {\n    x = "/healthcare_hai_prediction/x"', 1)}
        )
        == {root_main},
        "a changed output file of the root is an offender": offenders_of(
            {"infra/secrets/outputs.tf": reviewed["infra/secrets/outputs.tf"] + 'output "leak" {\n  value = 1\n}\n'}
        )
        == {"infra/secrets/outputs.tf"},
        "a changed version file of the root is an offender": offenders_of(
            {"infra/secrets/versions.tf": reviewed["infra/secrets/versions.tf"] + "terraform {\n  experiments = []\n}\n"}
        )
        == {"infra/secrets/versions.tf"},
        "a resource in the variable file of the root is an offender": offenders_of(
            {"infra/secrets/variables.tf": reviewed["infra/secrets/variables.tf"] + 'resource "terraform_data" "x" {\n  input = "y"\n}\n'}
        )
        == {"infra/secrets/variables.tf"},
    }


def terraform_names(root: Path) -> dict[str, bool]:
    """The module's names equal the Terraform defaults, every name is a slash path with underscores, and no Terraform file declares a secret or a parameter."""
    declared = secret_store.terraform_defaults(root)
    offenders = source_offenders(root)
    family = ("aws_secretsmanager_secret", "aws_secretsmanager_secret_version", "aws_secretsmanager_random_password", "aws_secretsmanager_secrets")
    parameters = ("aws_ssm_parameter", "aws_ssm_parameters_by_path")
    shared_defaults = variable_defaults(root, ("census_secret_name", "bls_secret_name", "hud_secret_name", "jev_secret_name", "dhi_token_secret_name"))
    ordered = (*secret_store.MANAGED, *secret_store.READ_ONLY)
    return {
        "the source check matches every kind of block of the Secrets Manager and Parameter Store types": all(
            SECRET_RESOURCE.search(f'{kind} "{name}" "x" {{}}') for kind in ("resource", "data", "ephemeral") for name in (*family, *parameters)
        ),
        "the variable defaults equal the module's managed names in order": declared == list(secret_store.MANAGED),
        "the managed names and the read-only name are all different": len(set(ordered)) == len(ordered),
        "the policy files grant the module's names: five shared secrets read only, one parameter too, the managed ones also written": secret_store.policy_names(
            root / secret_store.VARIABLES
        )
        == {
            "SHARED_SECRET_NAME": sorted(secret_store.SHARED),
            "API_KEY_SECRET_NAME": sorted(name for name in secret_store.SHARED if name != "dhi_token"),
            "READ_PARAMETER_NAME": sorted(ordered),
            "MANAGED_PARAMETER_NAME": sorted(secret_store.MANAGED),
        },
        "every name is a slash path under the project prefix with underscores": all(
            re.fullmatch(r"/healthcare_hai_prediction/[a-z0-9_]+", name) for name in ordered
        ),
        "the shared secrets keep their Secrets Manager names and are not parameters": sorted(name or "" for name in shared_defaults)
        == sorted(secret_store.SHARED)
        and not any(name.startswith("/") for name in secret_store.SHARED),
        "no Terraform file declares a secret, a secret version, a parameter or a secret data source": not offenders,
        "a parameter resource in the services stack is an offender, with no exemption by name": a_parameter_resource_is_always_an_offender(),
        **metadata_module_cases(),
    }


def clean_plan() -> dict[str, Any]:
    """The part of ``terraform show -json`` of a plan for the IAM stack that matters here: no secret resource, in every section the JSON has."""
    user = {"address": "aws_iam_user.project", "mode": "managed", "type": "aws_iam_user", "name": "project"}
    policy = {"address": "aws_iam_policy.secrets", "mode": "managed", "type": "aws_iam_policy", "name": "secrets"}
    return {
        "complete": True,
        "errored": False,
        "resource_changes": [{**user, "change": {"actions": ["create"]}}, {**policy, "change": {"actions": ["create"]}}],
        "planned_values": {"root_module": {"resources": [user, policy], "child_modules": [{"address": "module.one", "resources": []}]}},
        "prior_state": {"values": {"root_module": {"resources": []}}},
        "configuration": {"root_module": {"resources": [user, policy], "module_calls": {}}},
    }


def plan_refusal(plan: dict[str, Any]) -> str | None:
    """The text with which the saved-plan resource check refuses a plan, or ``None`` when it accepts it."""
    try:
        render_project_config.verify_plan_resources(plan)
    except render_project_config.ConfigurationError as error:
        return str(error)
    return None


def saved_plan(root: Path) -> dict[str, bool]:
    """The saved-plan check accepts a plan without Secrets Manager or Parameter Store objects and rejects every type of those families it meets."""
    secret = {"address": "aws_secretsmanager_secret.planted", "mode": "managed", "type": "aws_secretsmanager_secret", "name": "planted"}
    version = {"address": "aws_secretsmanager_secret_version.planted", "mode": "managed", "type": "aws_secretsmanager_secret_version", "name": "planted"}
    reading = {"address": "data.aws_secretsmanager_secret_version.planted", "mode": "data", "type": "aws_secretsmanager_secret_version", "name": "planted"}
    with_resource = clean_plan()
    with_resource["resource_changes"].append({**secret, "change": {"actions": ["create"]}})
    with_version = clean_plan()
    with_version["planned_values"]["root_module"]["child_modules"][0]["resources"].append(version)
    with_data = clean_plan()
    with_data["configuration"]["root_module"]["resources"].append(reading)
    with_data_state = clean_plan()
    with_data_state["prior_state"]["values"]["root_module"]["resources"].append(reading)
    password = {"address": "data.aws_secretsmanager_random_password.planted", "mode": "data", "type": "aws_secretsmanager_random_password", "name": "planted"}
    with_password = clean_plan()
    with_password["configuration"]["root_module"]["resources"].append(password)
    private = f"{secret_store.PREFIX}postgres_password"
    parameter = {"address": "aws_ssm_parameter.planted", "mode": "managed", "type": "aws_ssm_parameter", "name": "planted"}
    with_parameter = clean_plan()
    with_parameter["resource_changes"].append({**parameter, "change": {"actions": ["create"], "after": {"name": private}}})
    with_value = clean_plan()
    with_value["planned_values"]["root_module"]["resources"].append({**parameter, "values": {"name": private, "type": "SecureString"}})
    parameter_read = {"address": "data.aws_ssm_parameter.planted", "mode": "data", "type": "aws_ssm_parameter", "name": "planted"}
    read_private = clean_plan()
    read_private["configuration"]["root_module"]["resources"].append({**parameter_read, "expressions": {"name": {"constant_value": private}}})
    read_state = clean_plan()
    read_state["prior_state"]["values"]["root_module"]["resources"].append({**parameter_read, "values": {"name": private}})
    read_unnamed = clean_plan()
    read_unnamed["configuration"]["root_module"]["resources"].append({**parameter_read, "expressions": {"name": {"references": ["var.name"]}}})
    by_path = clean_plan()
    by_path["configuration"]["root_module"]["resources"].append(
        {"address": "data.aws_ssm_parameters_by_path.planted", "mode": "data", "type": "aws_ssm_parameters_by_path", "name": "planted"}
    )
    ephemeral = clean_plan()
    ephemeral["configuration"]["root_module"]["resources"].append(
        {"address": "ephemeral.aws_ssm_parameter.planted", "mode": "ephemeral", "type": "aws_ssm_parameter", "name": "planted"}
    )
    public = {"address": "data.aws_ssm_parameter.ecs_ami", "mode": "data", "type": "aws_ssm_parameter", "name": "ecs_ami"}
    public_name = "/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"
    with_public = clean_plan()
    with_public["configuration"]["root_module"]["resources"].append({**public, "expressions": {"name": {"constant_value": public_name}}})
    with_public["prior_state"]["values"]["root_module"]["resources"].append({**public, "values": {"name": public_name}})
    with_public["resource_changes"].append({**public, "change": {"actions": ["read"], "after": {"name": public_name}}})
    public_managed = clean_plan()
    public_managed["resource_changes"].append({**parameter, "change": {"actions": ["create"], "after": {"name": public_name}}})
    refusals = [plan_refusal(plan) for plan in (with_resource, with_version, with_data, with_data_state, with_password)]
    parameter_refusals = [
        plan_refusal(plan) for plan in (with_parameter, with_value, read_private, read_state, read_unnamed, by_path, ephemeral, public_managed)
    ]
    return {
        "a plan without Secrets Manager or Parameter Store objects is accepted": plan_refusal(clean_plan()) is None,
        "a plan that adds a secret resource is refused and names it": refusals[0] is not None and "aws_secretsmanager_secret.planted" in refusals[0],
        "a plan that adds a secret version inside a module is refused": refusals[1] is not None and "aws_secretsmanager_secret_version.planted" in refusals[1],
        "a plan that reads a secret through a data source is refused": refusals[2] is not None
        and "data.aws_secretsmanager_secret_version.planted" in refusals[2],
        "a data source only in the prior state is refused": refusals[3] is not None,
        "a plan with the random password data source is refused and names it": refusals[4] is not None
        and "data.aws_secretsmanager_random_password.planted" in refusals[4],
        "a plan that adds a parameter resource is refused and names it": parameter_refusals[0] is not None
        and "aws_ssm_parameter.planted" in parameter_refusals[0],
        "a parameter value held in the planned values is refused": parameter_refusals[1] is not None,
        "a plan that reads a project parameter through a data source is refused, in the configuration and in the prior state": parameter_refusals[2] is not None
        and parameter_refusals[3] is not None,
        "a parameter data source whose name is not a literal is refused": parameter_refusals[4] is not None,
        "a parameters-by-path data source and an ephemeral parameter are refused": parameter_refusals[5] is not None and parameter_refusals[6] is not None,
        "a public AWS parameter data source in every section is accepted": plan_refusal(with_public) is None,
        "a managed parameter under the public AWS path is refused": parameter_refusals[7] is not None,
    }


ADMIN_NAME = secret_store.PREFIX + "openmetadata_admin_password"
DB_NAME = secret_store.PREFIX + "openmetadata_db_password"
ADMIN_POLICY = (r"[A-Z]", r"[a-z]", r"[0-9]", r"[^A-Za-z0-9]")
# PasswordUtil.java of OpenMetadata 2.0.7, lines 38 to 48: 8 to 56 characters, no white space, one upper case letter, one lower case letter, one digit
# and one special character. Line 83 lists the specials its own generator uses. The setup keeps to that list, because the validator library's set is unread.
OM_SPECIALS = "!@#$%^&*()_+"


def meets_admin_policy(value: str) -> bool:
    """OpenMetadata 2.0.7's rule for a new administrator password, with the special characters limited to those its own generator uses."""
    return (
        8 <= len(value) <= 56
        and re.search(r"\s", value) is None
        and all(re.search(pattern, value) for pattern in ADMIN_POLICY)
        and all(character in OM_SPECIALS for character in value if not character.isalnum())
    )


def openmetadata_passwords(root: Path) -> dict[str, bool]:
    """The setup creates the catalog's two passwords once, straight into Parameter Store, and a rerun or a partial store changes only what is absent."""
    from scripts.infrastructure import openmetadata_secrets

    began = time.time() - 1
    printed = io.StringIO()

    def run(stand_in: StandIn) -> tuple[int, str]:
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            code = openmetadata_secrets.main(["--root", str(root)], endpoint=stand_in.endpoint)
        printed.write(buffer.getvalue())
        return code, buffer.getvalue()

    with StandIn() as fresh:
        first, first_output = run(fresh)
        admin, database = fresh.values.get(ADMIN_NAME, ""), fresh.values.get(DB_NAME, "")
        writes_first = fresh.writes()
        second, second_output = run(fresh)
        writes_rerun = fresh.writes()
        stored_names = set(fresh.values)
        written_types = {(item["type"], item["tier"]) for item in fresh.writes_seen}
    with StandIn(values={ADMIN_NAME: "kept-" + os.urandom(6).hex()}) as partial:
        kept = partial.values[ADMIN_NAME]
        partial_exit, partial_output = run(partial)
        partial_changes = [entry for entry in partial.changed() if entry[1] in (ADMIN_NAME, DB_NAME)]
        partial_db = partial.values.get(DB_NAME, "")
        partial_admin = partial.values[ADMIN_NAME]
    with StandIn(denied={"CreateParameter"}) as denied:
        denied_exit, denied_text = run(denied)
        denied_values = dict(denied.values)
    with StandIn() as outside:
        outside_store = secret_store.open_store(root, outside.endpoint)
        default_refuses = refusal(lambda: outside_store.put(ADMIN_NAME, "x" * 12))
        outside_writes = outside.writes()
    secrets_seen = [value for value in (admin, database, kept, partial_db) if value]
    return {
        "a first run exits zero and creates both passwords": first == 0 and bool(admin) and bool(database) and writes_first == 2,
        "the administrator password meets the OpenMetadata password rule": meets_admin_policy(admin),
        "300 more generated administrator passwords all meet the OpenMetadata password rule": all(
            meets_admin_policy(openmetadata_secrets.new_admin_password()) for _ in range(300)
        ),
        "the two passwords differ, and the database password is long and holds only letters, digits, dash and underscore": admin != database
        and re.fullmatch(r"[A-Za-z0-9_-]{32,}", database) is not None,
        "a rerun exits zero and writes nothing": second == 0 and writes_rerun == writes_first,
        "only the two catalog names reach the store, as SecureString on the standard tier": stored_names == {ADMIN_NAME, DB_NAME}
        and written_types == {("SecureString", "Standard")},
        "a store that holds one password keeps it and creates only the other": partial_exit == 0
        and partial_admin == kept
        and partial_changes == [("CreateParameter", DB_NAME)]
        and bool(partial_db),
        "a missing create permission fails visibly, names the secret and creates nothing": denied_exit != 0
        and ADMIN_NAME in denied_text
        and "creating" in denied_text
        and not denied_values,
        "the default store still refuses to write a catalog name": default_refuses is not None and outside_writes == 0,
        "the output names each secret as created, then as present, and shows no value": f"{ADMIN_NAME}: created" in first_output
        and f"{DB_NAME}: created" in first_output
        and f"{ADMIN_NAME}: present" in second_output
        and f"{DB_NAME}: present" in second_output
        and f"{ADMIN_NAME}: present" in partial_output
        and f"{DB_NAME}: created" in partial_output
        and not any(value in printed.getvalue() for value in secrets_seen),
        "no file under the scratch folder or the repository holds a password": not files_holding(
            secrets_seen, [Path(tempfile.gettempdir()), root], began, report_links=False
        ),
    }


GAP = re.compile(r": (?:not covered|not finished|changed):")


def scan_secret_values(values: Iterable[str], folder: Path, since: float) -> tuple[list[str], list[str]]:
    """The files of ``folder`` that hold one of the values, and, apart from them, what the scan could not cover (a read that did not finish, a file that changed
    while it was read, a link to a target outside the folder). An incomplete scan is no match, and a match is never hidden by a gap."""
    reports = files_holding(values, [folder], since, report_links=True)
    return [item for item in reports if not GAP.search(item)], [item for item in reports if GAP.search(item)]


def external_secrets(root: Path) -> dict[str, bool]:
    """The bootstrap step asks for the Docker ID and the five secret names, never a value; keeps its answers in the checkout's own .env, which it never replaces
    through a link and never takes from another place; follows the order record, render, apply, check; checks with read-only calls that each named secret exists
    and can be read by the project profile; and stops with the missing names and the steps to create them by hand."""
    from scripts.infrastructure import external_secrets as tool

    began = time.time() - 1
    values = {
        name: "synthetic-" + os.urandom(10).hex()
        for name in ("dhi_token", "bls_api_key", "census_api_key", "hud_api_key", "jev_api_key", "team/bls_key", "b" * 60)
    }
    docker_id = "owner" + os.urandom(3).hex()
    other_lines = "# a comment that stays\nAWS_REGION=us-west-2\nPROJECT_NAME=example_project\n"
    asked: list[str] = []

    def answers(chosen: dict[str, str]) -> Callable[[str], str]:
        def ask(prompt: str) -> str:
            asked.append(prompt)
            return next((answer for key, answer in chosen.items() if tool.LABELS[key] in prompt), "")

        return ask

    def checkout(parent: Path, name: str, rendered: dict[str, str] | None) -> Path:
        """A scratch checkout: the variables file of the IAM stack as the repository holds it and, unless ``rendered`` is None, the rendered inputs."""
        folder = parent / name
        (folder / "infra" / "iam").mkdir(parents=True)
        shutil.copy(root / "infra" / "iam" / "variables.tf", folder / "infra" / "iam" / "variables.tf")
        if rendered is not None:
            (folder / "infra" / "deployment.auto.tfvars.json").write_text(
                json.dumps({"aws_profile": "example_dev", "aws_region": "us-west-2", "project_name": DEFAULT_PROJECT}), encoding="utf-8"
            )
            (folder / "infra" / "iam" / "deployment.auto.tfvars.json").write_text(json.dumps(rendered), encoding="utf-8")
        return folder

    def run(stand_in: StandIn, folder: Path, ask: Callable[[str], str] | None, extra: list[str] | None = None) -> tuple[int, str]:
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            try:
                code = tool.main(["--root", str(folder), *(extra or [])], endpoint=stand_in.endpoint, ask=ask)
            except SystemExit as stop:
                code = int(stop.code) if isinstance(stop.code, int) else 1
        return code, buffer.getvalue()

    chosen = {"DHI_USERNAME": docker_id, "BLS_SECRET_NAME": "team/bls_key"}
    custom = {"bls_secret_name": "team/bls_key"}
    with tempfile.TemporaryDirectory(prefix="external_secrets_cases_") as scratch_name:
        scratch = Path(scratch_name)
        main_root = checkout(scratch, "main", custom)
        env = main_root / ".env"
        env.write_text(other_lines, encoding="utf-8")
        env.chmod(0o600)
        with StandIn(shared=values) as full:
            first, first_output = run(full, main_root, answers(chosen))
            asked_first, written = list(asked), env.read_text(encoding="utf-8")
            first_requests, first_writes = full.requests(), full.writes()
            asked.clear()
            second, second_output = run(full, main_root, answers({}))
            asked_second, rewritten, second_mode = list(asked), env.read_text(encoding="utf-8"), stat.S_IMODE(env.stat().st_mode)
            asked.clear()
        settings = dict(render_project_config.dotenv_values(env))
        with StandIn(shared={name: value for name, value in values.items() if name != "team/bls_key"}) as missing:
            absent_exit, absent_output = run(missing, main_root, answers({}))
            absent_env = env.read_text(encoding="utf-8")
        with StandIn(shared=values, denied={"GetSecretValue"}) as denied:
            denied_exit, denied_output = run(denied, main_root, answers({}))
        before = env.read_bytes()
        refused: dict[str, tuple[int, str, int]] = {}
        for label, typed in (
            ("a wildcard", {"JEV_SECRET_NAME": "jev_*"}),
            ("a space", {"HUD_SECRET_NAME": "hud api key"}),
            ("an ARN", {"CENSUS_SECRET_NAME": "arn:aws:secretsmanager:us-west-2:111111111111:secret:x"}),
            ("a repeated name", {"JEV_SECRET_NAME": "hud_api_key"}),
            ("a Docker ID in capitals", {"DHI_USERNAME": "Owner"}),
            ("a name of 61 characters", {"JEV_SECRET_NAME": "j" * 61}),
        ):
            with StandIn(shared=values) as stand_in:
                asked.clear()
                code, text = run(stand_in, main_root, answers(typed))
                refused[label] = (code, text, len(stand_in.requests()))
        unchanged_after_refusals = env.read_bytes() == before
        longest_root = checkout(scratch, "longest", {"bls_secret_name": "b" * 60})
        with StandIn(shared=values) as stand_in:
            asked.clear()
            longest_exit, _ = run(stand_in, longest_root, answers({"DHI_USERNAME": docker_id, "BLS_SECRET_NAME": "b" * 60}))
        longest_written = dict(render_project_config.dotenv_values(longest_root / ".env")).get("BLS_SECRET_NAME") == "b" * 60
        # A name that is the default of another setting collides when that setting is unset: the settings are checked after the defaults are taken.
        collide_root = checkout(scratch, "collide", {})
        with StandIn(shared=values) as stand_in:
            asked.clear()
            collide_exit, collide_output = run(stand_in, collide_root, answers({"DHI_USERNAME": docker_id, "DHI_TOKEN_SECRET_NAME": "bls_api_key"}))
            collide_calls = len(stand_in.requests())
        # A quoted value may hold lines that look like settings. They belong to that value: the step changes parsed assignments only, leaves every other record
        # byte for byte and reads .env back with the project's reader before it reports success.
        note = b'NOTE="line one\nDHI_USERNAME=embedded\nBLS_SECRET_NAME=inside\nline three"\n'
        unrelated = b"# a comment with BLS_SECRET_NAME=in_a_comment\r\nexport OTHER='kept as typed'   # trailing comment\r\n\nSPACED = two words\n"
        multiline_root = checkout(scratch, "multiline", {"bls_secret_name": "team/bls_key"})
        multiline_env = multiline_root / ".env"
        multiline_env.write_bytes(note + unrelated + b"BLS_SECRET_NAME=old_bls_name\n")
        with StandIn(shared=values) as stand_in:
            asked.clear()
            multiline_exit, _ = run(stand_in, multiline_root, answers(chosen))
        multiline_bytes = multiline_env.read_bytes()
        multiline_settings = dict(render_project_config.dotenv_values(multiline_env, interpolate=False))
        with StandIn(shared=values) as stand_in:
            asked.clear()
            multiline_again, _ = run(stand_in, multiline_root, answers({}))
        multiline_rerun = multiline_env.read_bytes()
        # A UTF-8 file may start with a byte-order mark. The dotenv parser leaves the mark out of its records, so the step keeps it apart and writes it back.
        mark = b"\xef\xbb\xbf"
        marked_root = checkout(scratch, "marked", {"bls_secret_name": "team/bls_key"})
        marked_env = marked_root / ".env"
        marked_env.write_bytes(mark + b"BLS_SECRET_NAME=old_bls_name\nAWS_REGION=us-west-2\n")
        with StandIn(shared=values) as stand_in:
            asked.clear()
            marked_exit, _ = run(stand_in, marked_root, answers(chosen))
        marked_bytes = marked_env.read_bytes()
        with StandIn(shared=values) as stand_in:
            asked.clear()
            marked_again, _ = run(stand_in, marked_root, answers({} if marked_exit == 0 else chosen))
        marked_rerun = marked_env.read_bytes()
        unread_root = checkout(scratch, "unread", {"bls_secret_name": "team/bls_key"})
        (unread_root / ".env").write_text(other_lines, encoding="utf-8")
        with StandIn(shared=values) as stand_in, mock.patch.object(Path, "replace", lambda self, target: None):
            asked.clear()
            unread_exit, unread_output = run(stand_in, unread_root, answers(chosen))
            unread_calls = len(stand_in.requests())
        blank_root = checkout(scratch, "blank", {})
        with StandIn(shared=values) as nobody:
            asked.clear()
            blank_exit, blank_output = run(nobody, blank_root, answers({}))
            blank_calls, blank_exists = len(nobody.requests()), (blank_root / ".env").exists()
        with StandIn(shared=values) as silent, mock.patch.object(sys.stdin, "isatty", return_value=False):
            asked.clear()
            no_terminal_exit, no_terminal_output = run(silent, blank_root, None)
        blank_still_absent = not (blank_root / ".env").exists()
        created_root = checkout(scratch, "created", {})
        with StandIn(shared=values) as creator:
            asked.clear()
            created_exit, _ = run(creator, created_root, answers({"DHI_USERNAME": docker_id}))
        created_mode = stat.S_IMODE((created_root / ".env").stat().st_mode) if (created_root / ".env").exists() else 0
        kept_root = checkout(scratch, "kept", {})
        (kept_root / ".env").write_text(other_lines, encoding="utf-8")
        (kept_root / ".env").chmod(0o640)
        with StandIn(shared=values) as keeper:
            asked.clear()
            kept_exit, _ = run(keeper, kept_root, answers({"DHI_USERNAME": docker_id}))
        kept_mode = stat.S_IMODE((kept_root / ".env").stat().st_mode)
        typed_root = checkout(scratch, "typed", {})
        with StandIn(shared=values) as prompted, mock.patch.object(sys.stdin, "isatty", return_value=True):
            with mock.patch("builtins.input", side_effect=[docker_id, "", "", "", "", ""]) as plain, mock.patch("getpass.getpass") as hidden:
                default_exit, _ = run(prompted, typed_root, None)
            plain_prompts, hidden_calls = [call.args[0] for call in plain.call_args_list], hidden.call_count
        # An external file is never updated: the option that named one is gone, and the file that it named stays as it was.
        outside = scratch / "outside.env"
        outside.write_text("KEEP=this\n", encoding="utf-8")
        outside_before = outside.read_bytes()
        outside_root = checkout(scratch, "outside_option", {})
        with StandIn(shared=values) as stray:
            asked.clear()
            outside_exit, outside_output = run(stray, outside_root, answers(chosen), ["--env-file", str(outside)])
            outside_calls = len(stray.requests())
        outside_untouched = outside.read_bytes() == outside_before and not (outside_root / ".env").exists()
        # A link at .env is refused, not followed and not replaced; a link at the checkout is refused, and nothing is written behind it.
        target = scratch / "link_target.env"
        target.write_text("KEEP=target\n", encoding="utf-8")
        target_before = target.read_bytes()
        linked_env_root = checkout(scratch, "linked_env", {})
        (linked_env_root / ".env").symlink_to(target)
        with StandIn(shared=values) as stand_in:
            asked.clear()
            linked_env_exit, linked_env_output = run(stand_in, linked_env_root, answers(chosen))
            linked_env_calls = len(stand_in.requests())
        still_a_link = (linked_env_root / ".env").is_symlink() and target.read_bytes() == target_before
        real_root = checkout(scratch, "real_checkout", {})
        link_root = scratch / "link_to_checkout"
        link_root.symlink_to(real_root, target_is_directory=True)
        with StandIn(shared=values) as stand_in:
            asked.clear()
            linked_root_exit, linked_root_output = run(stand_in, link_root, answers(chosen))
            linked_root_calls = len(stand_in.requests())
        nothing_behind_the_link = not (real_root / ".env").exists()
        # The order: with no rendered inputs the step records the names, then stops with the order and no call; so it does with inputs of other names.
        unrendered_root = checkout(scratch, "unrendered", None)
        with StandIn(shared=values) as stand_in:
            asked.clear()
            unrendered_exit, unrendered_output = run(stand_in, unrendered_root, answers(chosen))
            unrendered_calls = len(stand_in.requests())
        unrendered_settings = dict(render_project_config.dotenv_values(unrendered_root / ".env")) if (unrendered_root / ".env").exists() else {}
        stale_root = checkout(scratch, "stale", {"bls_secret_name": "old_bls_name"})
        with StandIn(shared=values) as stand_in:
            asked.clear()
            stale_exit, stale_output = run(stand_in, stale_root, answers(chosen))
            stale_calls = len(stand_in.requests())
        everything = "".join(
            [first_output, second_output, absent_output, denied_output, blank_output, no_terminal_output, outside_output, linked_env_output, linked_root_output]
            + [unrendered_output, stale_output, *(text for _, text, _ in refused.values())]
        )
        secrets_seen = list(values.values())
        matches, gaps = scan_secret_values(secrets_seen, scratch, began)
    kinds = {action for action, _ in first_requests}
    return {
        "a first run exits zero and asks once for the Docker ID and once for each of the five secret names": first == 0 and len(asked_first) == 6,
        "each prompt shows the committed default name as the answer to keep and asks for a name, not a value": all(
            default in prompt
            for default, prompt in zip(("", "dhi_token", "bls_api_key", "census_api_key", "hud_api_key", "jev_api_key"), asked_first, strict=True)
        )
        and not any(value in prompt for value in secrets_seen for prompt in asked_first),
        "the prompt of the Docker ID says that it names a person and stays out of public logs, and never calls it not a secret": "names a person"
        in asked_first[0]
        and "public logs" in asked_first[0]
        and "not a secret" not in asked_first[0],
        "the six settings are written to .env, the typed ones and the kept defaults, and every other line is untouched": settings
        == {
            "AWS_REGION": "us-west-2",
            "PROJECT_NAME": "example_project",
            "DHI_USERNAME": docker_id,
            "DHI_TOKEN_SECRET_NAME": "dhi_token",
            "BLS_SECRET_NAME": "team/bls_key",
            "CENSUS_SECRET_NAME": "census_api_key",
            "HUD_SECRET_NAME": "hud_api_key",
            "JEV_SECRET_NAME": "jev_api_key",
        }
        and written.startswith(other_lines),
        "the step makes only read calls: one GetSecretValue for each of the five names and no write of any kind": kinds == {"GetSecretValue"}
        and sorted(name for _, name in first_requests) == sorted(["dhi_token", "team/bls_key", "census_api_key", "hud_api_key", "jev_api_key"])
        and first_writes == 0,
        "no hidden prompt is used, because no answer is a value": hidden_calls == 0 and default_exit == 0 and len(plain_prompts) == 6,
        "a rerun shows each current value as the answer to keep, keeps all of them and changes nothing in .env": second == 0
        and len(asked_second) == 6
        and "team/bls_key" in asked_second[2]
        and docker_id in asked_second[0]
        and rewritten == written,
        ".env keeps its mode: an existing 0600 and 0640 file stays as it was, and a new file is owner only": second_mode == 0o600
        and kept_exit == 0
        and kept_mode == 0o640
        and created_exit == 0
        and created_mode == 0o600,
        "a named secret that does not exist stops the step with its name, the readable names and the steps to create it by hand": absent_exit != 0
        and "team/bls_key: missing" in absent_output
        and "dhi_token: readable" in absent_output
        and "by hand" in absent_output
        and "Plaintext" in absent_output
        and absent_env == rewritten,
        "a secret the project profile cannot read stops the step and names it with the error code": denied_exit != 0
        and "dhi_token: not readable (AccessDeniedException)" in denied_output
        and "team/bls_key: not readable (AccessDeniedException)" in denied_output,
        "a wildcard, a space, an ARN, a repeated name, a bad Docker ID, and 61 characters are each refused with no call": all(
            code != 0 and calls == 0 for code, _, calls in refused.values()
        )
        and unchanged_after_refusals,
        "a refusal names the setting and echoes no rejected value": all(
            key in text
            for key, (_, text, _) in zip(
                ("JEV_SECRET_NAME", "HUD_SECRET_NAME", "CENSUS_SECRET_NAME", "JEV_SECRET_NAME", "DHI_USERNAME", "JEV_SECRET_NAME"),
                refused.values(),
                strict=True,
            )
        )
        and not any(
            bad in text for bad, (_, text, _) in zip(("jev_*", "hud api key", "arn:aws", "hud_api_key", "Owner", "j" * 61), refused.values(), strict=True)
        ),
        "a name that is the default of an unset setting is refused, names both settings, echoes no name and makes no call and writes no .env": collide_exit != 0
        and "DHI_TOKEN_SECRET_NAME" in collide_output
        and "BLS_SECRET_NAME" in collide_output
        and "bls_api_key" not in collide_output
        and collide_calls == 0
        and not (collide_root / ".env").exists(),
        "a line that looks like a setting inside a quoted value is part of that value, and the six settings read back as answered": multiline_exit == 0
        and multiline_settings
        == {
            "NOTE": "line one\nDHI_USERNAME=embedded\nBLS_SECRET_NAME=inside\nline three",
            "OTHER": "kept as typed",
            "SPACED": "two words",
            "DHI_USERNAME": docker_id,
            "DHI_TOKEN_SECRET_NAME": "dhi_token",
            "BLS_SECRET_NAME": "team/bls_key",
            "CENSUS_SECRET_NAME": "census_api_key",
            "HUD_SECRET_NAME": "hud_api_key",
            "JEV_SECRET_NAME": "jev_api_key",
        },
        "every other record stays byte for byte, with its ending, quoting and comments, and a rerun changes nothing": multiline_bytes.startswith(
            note + unrelated + b"BLS_SECRET_NAME=team/bls_key\n"
        )
        and multiline_again == 0
        and multiline_rerun == multiline_bytes,
        "a .env that starts with a byte-order mark is updated, with the mark kept once at the start and the settings read back as answered": marked_exit == 0
        and marked_bytes
        == mark
        + b"BLS_SECRET_NAME=team/bls_key\nAWS_REGION=us-west-2\n"
        + f"DHI_USERNAME={docker_id}\n".encode()
        + b"DHI_TOKEN_SECRET_NAME=dhi_token\nCENSUS_SECRET_NAME=census_api_key\nHUD_SECRET_NAME=hud_api_key\nJEV_SECRET_NAME=jev_api_key\n",
        "a rerun on a .env with a byte-order mark keeps every byte": marked_exit == 0 and marked_again == 0 and marked_rerun == marked_bytes,
        "a .env that does not read back as answered stops the step, names the settings, makes no call and reports no success": unread_exit != 0
        and "DHI_USERNAME" in unread_output
        and "read back" in unread_output
        and "written" not in unread_output
        and "readable" not in unread_output
        and unread_calls == 0,
        "a name of exactly 60 characters is accepted and written to .env": longest_exit == 0 and longest_written,
        "a first run with no Docker ID typed is refused, names the setting, makes no call and creates no .env": blank_exit != 0
        and "DHI_USERNAME" in blank_output
        and blank_calls == 0
        and not blank_exists,
        "without a terminal the step ends before any call": no_terminal_exit != 0 and "terminal" in no_terminal_output and blank_still_absent,
        "the step takes no other .env than the checkout's own: --env-file is refused and the file it named is not touched": outside_exit != 0
        and outside_untouched
        and outside_calls == 0,
        "a .env that is a link is refused with a message, is not followed, replaced or written, and no call is made": linked_env_exit != 0
        and "symbolic link" in linked_env_output
        and still_a_link
        and linked_env_calls == 0,
        "a checkout folder that is a link is refused, and nothing is written behind the link": linked_root_exit != 0
        and "symbolic link" in linked_root_output
        and nothing_behind_the_link
        and linked_root_calls == 0,
        "without rendered inputs the step records the names, makes no call and says the order in four steps with the render command": unrendered_exit != 0
        and unrendered_calls == 0
        and unrendered_settings.get("BLS_SECRET_NAME") == "team/bls_key"
        and "render_project_config" in unrendered_output
        and all(f"{number}." in unrendered_output for number in (1, 2, 3, 4))
        and "the image push role only the Docker read token" in unrendered_output
        and "Traceback" not in unrendered_output,
        "rendered inputs that hold other names than .env stop the step, name the setting and make no call": stale_exit != 0
        and stale_calls == 0
        and "BLS_SECRET_NAME" in stale_output
        and "render_project_config" in stale_output
        and "old_bls_name" not in stale_output,
        "no output holds a secret value or the Docker ID": not any(value in everything for value in (*secrets_seen, docker_id)),
        "no file in the scratch folder of the run holds a secret value": not matches,
        "the scan of the scratch folder covered every file": not gaps,
    }


def model_api_redis_password(root: Path) -> dict[str, bool]:
    """The tool for the model API's Redis user password writes it once into Parameter Store, prints and keeps it nowhere, and never overwrites it."""
    from scripts.infrastructure import create_model_api_redis_password as tool

    began = time.time() - 1
    name = secret_store.MODEL_API_REDIS_PASSWORD
    first, second, denied_text = io.StringIO(), io.StringIO(), io.StringIO()
    with tempfile.TemporaryDirectory(prefix="redis_password_cases_") as scratch, StandIn(shared={}) as stand_in:
        with contextlib.redirect_stdout(first), contextlib.redirect_stderr(first):
            code_first = tool.run(root, stand_in.endpoint)
        stored = stand_in.values.get(name, "")
        writes_first = stand_in.writes()
        with contextlib.redirect_stdout(second), contextlib.redirect_stderr(second):
            code_second = tool.run(root, stand_in.endpoint)
        stand_in.values[name] = "kept-" + os.urandom(4).hex()
        kept = stand_in.values[name]
        with contextlib.redirect_stdout(second), contextlib.redirect_stderr(second):
            tool.run(root, stand_in.endpoint)
        unchanged_after_rerun = stand_in.values[name] == kept and stand_in.writes() == writes_first
        del stand_in.values[name]
        stand_in.denied.add("CreateParameter")
        with contextlib.redirect_stdout(denied_text), contextlib.redirect_stderr(denied_text):
            code_denied = tool.run(root, stand_in.endpoint)
        stand_in.denied.clear()
        written_types = {(item["type"], item["tier"]) for item in stand_in.writes_seen}
        leaked_files = files_holding([stored], [Path(scratch), root / "data"], began) if stored else ["unchecked"]
    printed = first.getvalue() + second.getvalue() + denied_text.getvalue()
    return {
        "the first run creates the parameter and exits 0": code_first == 0 and bool(stored) and writes_first == 1,
        "the generated password is long and random": len(stored) >= 32 and stored == stored.strip() and tool.secret_store.is_fernet_key(stored) is False,
        "it is a SecureString on the standard tier": written_types == {("SecureString", "Standard")},
        "a second run exits 0, changes nothing and says so": code_second == 0 and "already exists" in second.getvalue() and unchanged_after_rerun,
        "a denied create exits 1 and names the secret": code_denied == 1 and name in denied_text.getvalue(),
        "no output holds the value": bool(stored) and stored not in printed and kept not in printed,
        "no file written since the run holds the value": leaked_files == [],
        "the tool names exactly the model API Redis parameter": tool.NAME == name == secret_store.PREFIX + "model_api_redis_password",
    }


def password_tool(root: Path, tool: Any, name: str, group: tuple[str, ...] | None = None) -> dict[str, bool]:
    """The tool for one service password writes it once into Parameter Store, prints and keeps it nowhere, and never overwrites it."""

    began = time.time() - 1
    first, second, denied_text = io.StringIO(), io.StringIO(), io.StringIO()
    with tempfile.TemporaryDirectory(prefix="password_tool_cases_") as scratch, StandIn(shared={}) as stand_in:
        with contextlib.redirect_stdout(first), contextlib.redirect_stderr(first):
            code_first = tool.run(root, stand_in.endpoint)
        stored = stand_in.values.get(name, "")
        writes_first = stand_in.writes()
        with contextlib.redirect_stdout(second), contextlib.redirect_stderr(second):
            code_second = tool.run(root, stand_in.endpoint)
        stand_in.values[name] = "kept-" + os.urandom(4).hex()
        kept = stand_in.values[name]
        with contextlib.redirect_stdout(second), contextlib.redirect_stderr(second):
            tool.run(root, stand_in.endpoint)
        unchanged_after_rerun = stand_in.values[name] == kept and stand_in.writes() == writes_first
        del stand_in.values[name]
        stand_in.denied.add("CreateParameter")
        with contextlib.redirect_stdout(denied_text), contextlib.redirect_stderr(denied_text):
            code_denied = tool.run(root, stand_in.endpoint)
        stand_in.denied.clear()
        written_types = {(item["type"], item["tier"]) for item in stand_in.writes_seen}
        leaked_files = files_holding([stored], [Path(scratch), root / "data"], began) if stored else ["unchecked"]
    printed = first.getvalue() + second.getvalue() + denied_text.getvalue()
    return {
        "the first run creates the parameter and exits 0": code_first == 0 and bool(stored) and writes_first == 1,
        "the generated password is long and random": len(stored) >= 32 and stored == stored.strip() and tool.secret_store.is_fernet_key(stored) is False,
        "it is a SecureString on the standard tier": written_types == {("SecureString", "Standard")},
        "a second run exits 0, changes nothing and says so": code_second == 0 and "already exists" in second.getvalue() and unchanged_after_rerun,
        "a denied create exits 1 and names the secret": code_denied == 1 and name in denied_text.getvalue(),
        "no output holds the value": bool(stored) and stored not in printed and kept not in printed,
        "no file written since the run holds the value": leaked_files == [],
        "the tool names exactly its one parameter": name == tool.NAME
        and name.startswith(secret_store.PREFIX)
        and name in (secret_store.MANAGED if group is None else group),
    }


def redis_exporter_password(root: Path) -> dict[str, bool]:
    from scripts.infrastructure import create_redis_exporter_password as tool

    return password_tool(root, tool, secret_store.REDIS_EXPORTER_PASSWORD)


def postgres_exporter_password(root: Path) -> dict[str, bool]:
    from scripts.infrastructure import create_postgres_exporter_password as tool

    return password_tool(root, tool, secret_store.POSTGRES_EXPORTER_PASSWORD)


def polaris_db_password(root: Path) -> dict[str, bool]:
    from scripts.infrastructure import create_polaris_db_password as tool

    return password_tool(root, tool, secret_store.POLARIS_DB_PASSWORD)


def airflow_admin_password(root: Path) -> dict[str, bool]:
    """The Airflow administrator password is created once by its tool; no service reads it and the default store still refuses to write it."""
    from scripts.infrastructure import create_airflow_admin_password as tool

    checks = password_tool(root, tool, secret_store.AIRFLOW_ADMIN, group=secret_store.READ_ONLY)
    with StandIn(shared={}) as stand_in:
        default_refuses = refusal(lambda: secret_store.open_store(root, stand_in.endpoint).put(secret_store.AIRFLOW_ADMIN, "x" * 44))
        refused_writes = stand_in.writes()
    return {**checks, "a store opened without the tool's permission still refuses to write the name": default_refuses is not None and refused_writes == 0}


def adopted_password_writers(root: Path) -> dict[str, bool]:
    """Force a competing create at the first put. Neither setup tool may replace its winner or a present password."""
    from scripts.infrastructure import create_airflow_admin_password, openmetadata_secrets

    checks = {}
    for names, tool, message in (
        (openmetadata_secrets.NAMES, lambda endpoint: openmetadata_secrets.main(["--root", str(root)], endpoint), "present"),
        ((secret_store.AIRFLOW_ADMIN,), lambda endpoint: create_airflow_admin_password.run(root, endpoint), "already exists, left unchanged"),
    ):
        winners = {name: "Synthetic-winner-" + name.rsplit("/", 1)[1] for name in names}
        with StandIn(winners) as present:
            code, text = captured(functools.partial(tool, present.endpoint))
            checks[f"{names[0]} present"] = (
                code == 0 and present.writes() == 0 and present.values == winners and all(f"{name}: {message}" in text for name in names)
            )
        with StandIn() as race:
            race.server.RequestHandlerClass = CompetingCreator
            code, text = captured(functools.partial(tool, race.endpoint))
            checks[f"{names[0]} competing create"] = (
                code == 0
                and race.values == winners
                and sorted(name for action, name in race.requests() if action == "PutParameter") == sorted(names)
                and not race.changed()
                and all(f"{name}: {message}" in text for name in names)
            )
    return checks


class CompetingCreator(StandInHandler):
    def put_parameter(self, stand_in: StandIn, name: str, request: dict[str, Any], overwrite: bool) -> None:
        stand_in.values[name] = "Synthetic-winner-" + name.rsplit("/", 1)[1]
        if request.get("Overwrite") is not False:
            self.refuse("ValidationException", "expected an explicit non-overwriting create")
            return
        super().put_parameter(stand_in, name, request, overwrite)


def adopted_writes_refused(root: Path) -> dict[str, bool]:
    from scripts.infrastructure import openmetadata_secrets

    names = (
        *openmetadata_secrets.NAMES,
        secret_store.AIRFLOW_ADMIN,
        *(secret_store.PREFIX + name for name in ("mlflow_metadata_reader_password", "openmetadata_bot_lineage", "openmetadata_bot_ingestion")),
    )
    with StandIn() as target:
        store = secret_store.open_store(root, target.endpoint)
        checks = {}
        for name in names:
            error = refusal(functools.partial(store.put, name, "Synthetic-value"))
            checks[name] = error == f"{name} is not a managed secret name" and name not in secret_store.MANAGED
        return {**checks, "no requests": not target.requests()}


class RecordedLogs(logging.Handler):
    """Keeps the text of every log record that reaches the root logger at any level."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


def captured(call: Callable[[], int]) -> tuple[int, str]:
    """The exit code of a tool call and everything it printed or logged, standard error included."""
    handler, logger, level, output = RecordedLogs(), logging.getLogger(), logging.getLogger().level, io.StringIO()
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)
    try:
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            code = call()
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
    return code, output.getvalue() + "\n".join(handler.lines)


def secret_writes_stay_out_of_debug_logs(root: Path) -> dict[str, bool]:
    """With the root logger at DEBUG, no write path of a secret puts its value in a log record; the values are synthetic markers, never a real secret."""
    from scripts.infrastructure import (
        create_airflow_admin_password,
        create_model_api_redis_password,
        create_polaris_db_password,
        mlflow_reader_setup,
        openmetadata_persistent_bootstrap,
        openmetadata_secrets,
    )

    def marker(label: str) -> str:
        return f"marker-{label}-" + os.urandom(8).hex()

    def logged(call: Callable[[], Any]) -> str:
        return captured(lambda: call() and 0)[1]

    one, two, three, collided, token, control = marker("put"), marker("ensure"), marker("send"), marker("collide"), marker("token"), marker("control")
    with StandIn(shared={}) as stand_in:
        store = secret_store.open_store(root, stand_in.endpoint)
        control_text = logged(lambda: store.parameters.put_parameter(Name=NAME, Value=control, Type="SecureString", Overwrite=True))
        put_text = logged(lambda: store.put(secret_store.AIRFLOW_JWT_SECRET, one))
        ensure_text = logged(lambda: store.ensure(secret_store.POLARIS_ROOT_SECRET, lambda: two))
        send_text = logged(lambda: store.send(secret_store.POSTGRES_EXPORTER_PASSWORD, three, overwrite=False))
        collision_text = logged(lambda: store.send(secret_store.POSTGRES_EXPORTER_PASSWORD, collided, overwrite=False))
        token_text = logged(
            lambda: openmetadata_persistent_bootstrap.write_parameter(
                store.parameters, secret_store.PREFIX + "openmetadata_bot_lineage", token, {"DATA_KEY_ARN": DATA_KEY}
            )
        )
        reader_text = logged(lambda: mlflow_reader_setup.stored_reader_login(store.parameters, secret_store.PREFIX + "mlflow_reader_password", store.project))
        reader_value = stand_in.values.get(secret_store.PREFIX + "mlflow_reader_password", "")
        token_read_text = logged(lambda: openmetadata_persistent_bootstrap.read_parameter(store.parameters, secret_store.PREFIX + "openmetadata_bot_lineage"))
    with StandIn(shared={}) as stand_in:
        redis_text = captured(lambda: create_model_api_redis_password.run(root, stand_in.endpoint))[1]
        redis_value = stand_in.values.get(create_model_api_redis_password.NAME, "")
    with StandIn(shared={}) as stand_in:
        om_text = captured(lambda: openmetadata_secrets.main(["--root", str(root)], stand_in.endpoint))[1]
        om_values = [stand_in.values.get(name, "") for name in openmetadata_secrets.NAMES]
    with StandIn(shared={}) as stand_in:
        redis_exporter_text = captured(lambda: redis_exporter_password_run(root, stand_in.endpoint))[1]
        redis_exporter_value = stand_in.values.get(secret_store.REDIS_EXPORTER_PASSWORD, "")
        postgres_exporter_text = captured(lambda: postgres_exporter_password_run(root, stand_in.endpoint))[1]
        postgres_exporter_value = stand_in.values.get(secret_store.POSTGRES_EXPORTER_PASSWORD, "")
        polaris_db_text = captured(lambda: create_polaris_db_password.run(root, stand_in.endpoint))[1]
        polaris_db_value = stand_in.values.get(create_polaris_db_password.NAME, "")
    with StandIn(shared={}) as stand_in:
        admin_text = captured(lambda: create_airflow_admin_password.run(root, stand_in.endpoint))[1]
        admin_value = stand_in.values.get(secret_store.AIRFLOW_ADMIN, "")
    script = root / "scripts" / "infrastructure" / "openmetadata_persistent_bootstrap.py"
    spec = importlib.util.spec_from_file_location("bootstrap_run_by_path", script)
    if spec is None or spec.loader is None:
        raise RuntimeError("the bootstrap file cannot be loaded by path")
    plain_script = importlib.util.module_from_spec(spec)
    with (
        mock.patch.dict(sys.modules, {"scripts.sdk_logs": None, "scripts.infrastructure.openmetadata_bootstrap": None}),
        mock.patch.object(sys, "path", [str(script.parent), *sys.path]),
    ):
        spec.loader.exec_module(plain_script)
    return {
        "the unguarded control shows its marker, so the check can see a leak": control in control_text,
        "put keeps its value out of the log": one not in put_text,
        "an ensure that creates keeps its value out of the log": two not in ensure_text,
        "a create that succeeds keeps its value out of the log": three not in send_text,
        "a create that collides keeps its value out of the log": collided not in collision_text,
        "the Redis password for the model API stays out of the log": len(redis_value) >= 32 and redis_value not in redis_text,
        "the OpenMetadata passwords stay out of the log": all(len(value) >= 32 and value not in om_text for value in om_values),
        "the Redis exporter password stays out of the log": len(redis_exporter_value) >= 32 and redis_exporter_value not in redis_exporter_text,
        "the Postgres exporter password stays out of the log": len(postgres_exporter_value) >= 32 and postgres_exporter_value not in postgres_exporter_text,
        "the database password of the Polaris service stays out of the log": len(polaris_db_value) >= 32 and polaris_db_value not in polaris_db_text,
        "the Airflow administrator password stays out of the log": len(admin_value) >= 32 and admin_value not in admin_text,
        "an OpenMetadata bot token write and read stay out of the log": token not in token_text and token not in token_read_text,
        "the MLflow reader password stays out of the log": len(reader_value) >= 32 and reader_value not in reader_text,
        "the bootstrap, run as a plain script without the repository root on the import path, still loads the guard and the key helper": (
            plain_script.sdk_logs.__name__,
            plain_script.data_key.__name__,
        )
        == ("sdk_logs", "data_key"),
    }


def redis_exporter_password_run(root: Path, endpoint: str) -> int:
    from scripts.infrastructure import create_redis_exporter_password as tool

    return tool.run(root, endpoint)


def postgres_exporter_password_run(root: Path, endpoint: str) -> int:
    from scripts.infrastructure import create_postgres_exporter_password as tool

    return tool.run(root, endpoint)


def serving_secrets_store(root: Path) -> dict[str, bool]:
    """The serving secrets tool creates each Parameter Store value once, keeps the model API key hashes consistent with the two API keys, adds the replay
    key's entry to hashes that lack it and never replaces a key or an entry."""
    from scripts.infrastructure import create_serving_secrets as tool
    from scripts.serving import keys

    began = time.time() - 1
    prefix = secret_store.PREFIX
    grafana, page_key, replay_key, hashes, user, credential = (
        secret_store.GRAFANA_ADMIN_PASSWORD,
        secret_store.STREAMLIT_MODEL_API_KEY,
        secret_store.CANARY_REPLAY_MODEL_API_KEY,
        secret_store.MODEL_API_KEY_HASHES,
        secret_store.MODEL_API_MLFLOW_USER,
        secret_store.MODEL_API_MLFLOW_CREDENTIAL,
    )
    six = {grafana, page_key, replay_key, hashes, user, credential}
    other = keys.hash_key("another-caller-" + os.urandom(4).hex())
    with tempfile.TemporaryDirectory(prefix="serving_secrets_cases_") as scratch, StandIn(shared={}) as stand_in:
        first_code, first = captured(lambda: tool.run(root, stand_in.endpoint))
        stored = dict(stand_in.values)
        first_changes, first_writes = stand_in.changed(), stand_in.writes()
        second_code, second = captured(lambda: tool.run(root, stand_in.endpoint))
        rerun_quiet = stand_in.writes() == first_writes and stand_in.values == stored
        never_read_admin = all(name != secret_store.MLFLOW_ADMIN_PASSWORD for _, name in stand_in.requests())
        written_types = {(item["type"], item["tier"]) for item in stand_in.writes_seen}
        seen = [stored.get(grafana, ""), stored.get(page_key, ""), stored.get(replay_key, ""), stored.get(credential, "")]
        leaked = files_holding([value for value in seen if value], [Path(scratch), root / "data"], began) if all(seen) else ["unchecked"]
        try:
            ring = keys.KeyRing.from_hashes(json.loads(stored[hashes]))
            ring_names_both = (ring.identify(stored[page_key]), ring.identify(stored[replay_key])) == ("streamlit", "canary_replay")
        except (KeyError, ValueError, keys.KeyRingInvalid):
            ring_names_both = False
    with StandIn(values={hashes: json.dumps({"other": other})}, shared={}) as stand_in:
        missing_code, missing = captured(lambda: tool.run(root, stand_in.endpoint))
        missing_kept = stand_in.values[hashes] == json.dumps({"other": other}) and not {page_key, replay_key} & set(stand_in.values)
        independent_created = {grafana, user, credential} <= set(stand_in.values)
    wrong_hashes = json.dumps({"streamlit": other})
    with StandIn(values={hashes: wrong_hashes, page_key: "page-key-" + os.urandom(4).hex()}, shared={}) as stand_in:
        kept_key = stand_in.values[page_key]
        wrong_code, wrong = captured(lambda: tool.run(root, stand_in.endpoint))
        wrong_kept = stand_in.values[hashes] == wrong_hashes and stand_in.values[page_key] == kept_key and replay_key not in stand_in.values
    before = {"other": other, "streamlit": keys.hash_key("page-key-fixed")}
    page_only = {hashes: json.dumps(before), page_key: "page-key-fixed"}
    with StandIn(values=page_only, shared={}) as stand_in:
        added_code, added = captured(lambda: tool.run(root, stand_in.endpoint))
        added_key, added_hashes = stand_in.values.get(replay_key, ""), json.loads(stand_in.values[hashes])
        added_changes = [change for change in stand_in.changed() if change[1] in (page_key, replay_key, hashes)]
        added_values = dict(stand_in.values)
        added_again_code, added_again = captured(lambda: tool.run(root, stand_in.endpoint))
        added_quiet = stand_in.values == added_values
    with StandIn(values={**page_only, replay_key: "replay-key-stored"}, shared={}) as stand_in:
        resumed_code, _ = captured(lambda: tool.run(root, stand_in.endpoint))
        resumed_hashes, resumed_key = json.loads(stand_in.values[hashes]), stand_in.values[replay_key]
    entry_only = {**page_only, hashes: json.dumps({**before, "canary_replay": other})}
    with StandIn(values=entry_only, shared={}) as stand_in:
        entry_code, entry = captured(lambda: tool.run(root, stand_in.endpoint))
        entry_kept = stand_in.values[hashes] == entry_only[hashes] and replay_key not in stand_in.values
    with StandIn(values={**entry_only, replay_key: "replay-key-stored"}, shared={}) as stand_in:
        differs_code, differs = captured(lambda: tool.run(root, stand_in.endpoint))
        differs_kept = stand_in.values[hashes] == entry_only[hashes] and stand_in.values[replay_key] == "replay-key-stored"
    with StandIn(values=page_only, denied={"OverwriteParameter"}, shared={}) as stand_in:
        refused_code, refused = captured(lambda: tool.run(root, stand_in.endpoint))
        refused_kept, refused_key = stand_in.values[hashes] == page_only[hashes], stand_in.values.get(replay_key, "")
        stand_in.denied.clear()
        repaired_code, _ = captured(lambda: tool.run(root, stand_in.endpoint))
        repaired = json.loads(stand_in.values[hashes]) == {**before, "canary_replay": keys.hash_key(refused_key or "-")}
    with StandIn(values={page_key: "page-key-only"}, shared={}) as stand_in:
        late_code, _ = captured(lambda: tool.run(root, stand_in.endpoint))
        late_hashes = json.loads(stand_in.values.get(hashes, "{}"))
        late_kept = stand_in.values[page_key] == "page-key-only"
    with StandIn(values={hashes: "not json"}, shared={}) as stand_in:
        garbled_code, garbled = captured(lambda: tool.run(root, stand_in.endpoint))
        garbled_kept = stand_in.values[hashes] == "not json"
    with StandIn(denied={"CreateParameter"}, shared={}) as stand_in:
        denied_code, denied = captured(lambda: tool.run(root, stand_in.endpoint))
        denied_values = dict(stand_in.values)
    options = {option for action in tool.parser()._actions for option in action.option_strings}
    return {
        "the first run exits 0 and creates the six values with one create each": first_code == 0
        and set(stored) == six
        and first_changes == [("CreateParameter", name) for _, name in first_changes]
        and {name for _, name in first_changes} == six
        and first_writes == 6,
        "every value is a SecureString on the standard tier": written_types == {("SecureString", "Standard")},
        "the Grafana password, the two API keys and the credential are different long random values": len(set(seen)) == 4
        and all(len(value) >= 32 for value in seen),
        "the replay key has the form that the canary phase accepts": re.fullmatch(r"[A-Za-z0-9_-]{16,256}", stored.get(replay_key, "")) is not None,
        "the MLflow user value is model_api": stored.get(user) == "model_api" == tool.MLFLOW_USER_VALUE,
        "the key hashes hold the SHA-256 of the two stored keys, and the key ring names each caller": json.loads(stored.get(hashes, "{}"))
        == {"streamlit": keys.hash_key(stored.get(page_key, "-")), "canary_replay": keys.hash_key(stored.get(replay_key, "-"))}
        and ring_names_both,
        "a second run exits 0, writes nothing and says present for each value": second_code == 0
        and rerun_quiet
        and all(f"{name}: present" in second for name in six),
        "the first run says created for each value": all(f"{name}: created" in first for name in six),
        "a run without an MLflow address never reads the MLflow administrator password": never_read_admin,
        "no output or log line holds a generated value": all(seen) and not any(value in first + second for value in seen),
        "no file written since the run holds a generated value": leaked == [],
        "hashes without a streamlit entry and no page key: exit 1, named, nothing overwritten, no page key created": missing_code == 1
        and hashes in missing
        and "streamlit" in missing
        and missing_kept,
        "a refusal does not stop the independent values from being created": independent_created,
        "hashes with another streamlit hash: exit 1, names the hashes, the hashes and the key stay": wrong_code == 1
        and hashes in wrong
        and "streamlit" in wrong
        and wrong_kept,
        "an account with the page key and its hash gains the replay key and one entry, and every other entry and the page key stay": added_code == 0
        and added_hashes == {**before, "canary_replay": keys.hash_key(added_key)}
        and added_values[page_key] == "page-key-fixed"
        and added_changes == [("CreateParameter", replay_key), ("OverwriteParameter", hashes)]
        and f"{replay_key}: created" in added
        and f"{hashes}: canary_replay added" in added,
        "a second run on that account changes nothing": added_again_code == 0 and added_quiet and f"{hashes}: present" in added_again,
        "a replay key whose entry is missing gets the entry of the stored key and stays": resumed_code == 0
        and resumed_key == "replay-key-stored"
        and resumed_hashes == {**before, "canary_replay": keys.hash_key("replay-key-stored")},
        "a canary_replay entry without its key: exit 1, named, unchanged, no key created": entry_code == 1 and replay_key in entry and entry_kept,
        "a canary_replay entry of another key: exit 1, named, both unchanged": differs_code == 1 and replay_key in differs and differs_kept,
        "a refused write of the hashes: exit 1, named, the old hashes stay and the next run finishes with the same key": refused_code == 1
        and hashes in refused
        and refused_kept
        and bool(refused_key)
        and repaired_code == 0
        and repaired,
        "no message holds the replay key or its hash": bool(added_key)
        and not any(value in added + refused + differs + entry for value in (added_key, keys.hash_key(added_key), "replay-key-stored", other)),
        "a page key without hashes gets hashes made from that key and the key stays": late_code == 0
        and late_hashes.get("streamlit") == keys.hash_key("page-key-only")
        and set(late_hashes) == {"streamlit", "canary_replay"}
        and late_kept,
        "hashes that are not a JSON object of key identifiers: exit 1, named, unchanged": garbled_code == 1 and hashes in garbled and garbled_kept,
        "a denied create exits 1, names a secret and stores nothing": denied_code == 1 and prefix in denied and not denied_values,
        "the command line has no option that takes a secret": options <= {"-h", "--help", "--root", "--hai-types", "--preparation-inputs", "--mlflow-url"},
    }


def free_loopback_address() -> str:
    """A loopback address that nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return f"http://127.0.0.1:{probe.getsockname()[1]}"


def serving_secrets_mlflow(root: Path) -> dict[str, bool]:
    """The tool calls the shared account check after the secrets: user and READ grants made, a wrong password and DENY refused, deadline kept."""
    from scripts.infrastructure import create_serving_secrets as tool

    began = time.time() - 1
    admin = "admin-" + os.urandom(8).hex()
    types = ("HAI_1", "HAI_2")
    admin_name, credential_name, user_name = secret_store.MLFLOW_ADMIN_PASSWORD, secret_store.MODEL_API_MLFLOW_CREDENTIAL, secret_store.MODEL_API_MLFLOW_USER
    served = "model_api"
    model_1, model_2, experiment_1, experiment_2 = "hai_model_HAI_1", "hai_model_HAI_2", "hai_training_HAI_1", "hai_training_HAI_2"
    grant_model_1, grant_experiment_1 = (served, "registered_model", model_1), (served, "experiment", "7")
    grant_model_2 = (served, "registered_model", model_2)
    routes = {
        ("GET", "/api/2.0/mlflow/experiments/search"),
        ("GET", "/api/2.0/mlflow/users/get"),
        ("POST", "/api/2.0/mlflow/users/create"),
        ("GET", "/api/2.0/mlflow/registered-models/search"),
        ("GET", "/api/2.0/mlflow/registered-models/get"),
        ("GET", "/api/2.0/mlflow/experiments/get-by-name"),
        ("GET", "/api/3.0/mlflow/users/permissions/get"),
        ("GET", "/api/3.0/mlflow/users/permissions/list"),
        ("POST", "/api/3.0/mlflow/users/permissions/grant"),
    }
    with (
        tempfile.TemporaryDirectory(prefix="serving_mlflow_cases_") as scratch,
        StandIn(values={admin_name: admin}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active"), experiment_2: ("8", "deleted")}) as server,
    ):
        server.default_permission = "NO_PERMISSIONS"
        first_code, first = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        credential = store.values.get(credential_name, "")
        first_grants = dict(server.grants)
        first_users = list(server.created_users)
        first_routes = {(method, address.partition("?")[0]) for method, address in server.log}
        create_bodies = [(kind, names) for path, kind, names in server.bodies if path == "/api/2.0/mlflow/users/create"]
        in_address = any(admin in address or credential in address for _, address in server.log)
        password_sent = server.users.get(served) == credential
        second_code, second = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        rerun_quiet = server.created_users == first_users and server.grants == first_grants
        server.models.add(model_2)
        server.experiments[experiment_2] = ("8", "active")
        third_code, third = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        later_grants = {(served, "experiment", "8")}
        late_ok = third_code == 0 and later_grants <= set(server.grants) and {key for key in server.grants if key not in later_grants} == set(first_grants)
        server.grants[grant_model_1] = "EDIT"
        edit_before = dict(server.grants)
        edit_code, edit = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        edit_kept = server.grants == edit_before
        server.grants[grant_model_1] = "READ"
        server.grants[grant_experiment_1] = "DENY"
        deny_code, deny = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        deny_kept = server.grants[grant_experiment_1] == "DENY"
        removed_after_all = list(server.removed_hits)
        leaked = files_holding([admin, credential], [Path(scratch), root / "data"], began) if credential else ["unchecked"]
    with (
        StandIn(values={admin_name: admin}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active")}) as server,
    ):
        read_code, read = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
        read_ok = read_code == 0 and server.grants == {} and "mlflow_user: ready" in read and f"user created {served}" in read
    other_password = "another-" + os.urandom(8).hex()
    with (
        StandIn(values={admin_name: admin}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active")}) as server,
    ):
        server.users[served] = other_password
        mismatch_code, mismatch = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
        mismatch_ok = (
            mismatch_code == 1
            and server.users[served] == other_password
            and store.values.get(credential_name) not in (None, other_password)
            and server.grants == {}
            and "not overwritten" in mismatch
            and "mlflow_user: ready" not in mismatch
            and other_password not in mismatch
            and store.values.get(credential_name, "-") not in mismatch
        )
    with (
        StandIn(values={admin_name: admin, user_name: served, credential_name: other_password + "-stored"}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active")}) as server,
    ):
        server.users[served] = other_password
        stored_code, stored = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
        stored_ok = stored_code == 1 and server.users[served] == other_password and server.grants == {} and "mlflow_user: ready" not in stored
    with (
        StandIn(values={admin_name: admin}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active")}) as server,
    ):
        server.users[served] = "x"
        server.slow_body_seconds = 0.03
        check = tool.account_check(root)
        run_seconds = check.RUN_SECONDS
        check.RUN_SECONDS = 0.6
        began_slow = time.monotonic()
        try:
            slow_code, slow = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
        finally:
            check.RUN_SECONDS = run_seconds
        slow_seconds = time.monotonic() - began_slow
        slow_ok = slow_code == 1 and slow_seconds < 3.0 and "deadline" in slow and "mlflow_user: ready" not in slow
    with (
        StandIn(values={admin_name: admin, user_name: served, credential_name: "stored-" + admin}, shared={}) as store,
        MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "deleted")}) as server,
    ):
        server.users[served] = store.values[credential_name]
        server.grants[grant_experiment_1] = "DENY"
        trash_code, trash = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
        trash_ok = (
            trash_code == 1 and server.grants[grant_experiment_1] == "DENY" and experiment_1 in trash and "DENY" in trash and "mlflow_user: ready" not in trash
        )
    stalls: list[bool] = []
    for http11, setup_delay in ((False, 0.0), (True, 0.0), (False, 0.3), (True, 0.3)):
        with (
            StandIn(values={admin_name: admin, user_name: served, credential_name: "stored-" + admin}, shared={}) as store,
            MlflowAuthStandIn(admin, models={model_1}, experiments={experiment_1: ("7", "active")}) as server,
        ):
            server.users[served] = store.values[credential_name]
            server.stall_path, server.stall_http11, server.stall_seconds = "/api/3.0/mlflow/users/permissions/get", http11, STALL_SECONDS
            server.first_byte_seconds = FIRST_BYTE_SECONDS
            check = tool.account_check(root)
            run_seconds, ensure_account = check.RUN_SECONDS, check.ensure_account
            check.RUN_SECONDS = 0.4
            interval: dict[str, float] = {}

            def measured(*arguments: Any, _ensure: Callable[..., Any] = ensure_account, _interval: dict[str, float] = interval) -> Any:
                """The shared account check, with the absolute deadline it was given and the moment it ended; setup time is outside both."""
                _interval["deadline"] = arguments[5]
                try:
                    return _ensure(*arguments)
                finally:
                    _interval["ended"] = time.monotonic()

            try:
                with (
                    mock.patch.object(check, "ensure_account", measured),
                    mock.patch.object(secret_store, "open_store", slow_open(secret_store.open_store, setup_delay)),
                ):
                    stall_code, stall = captured(lambda: tool.run(root, store.endpoint, server.url, ("HAI_1",)))
            finally:
                check.RUN_SECONDS = run_seconds
            late = interval.get("ended", 0.0) - interval.get("deadline", 0.0)
            stalls.append(
                stall_code == 1
                and "deadline" in stall
                and "mlflow_user: ready" not in stall
                and 0.0 <= late < DEADLINE_ALLOWANCE
                and not server.release.is_set()
            )
    with StandIn(shared={}) as store, MlflowAuthStandIn(admin) as server:
        no_admin_code, no_admin = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        no_admin_quiet = server.log == []
    with StandIn(values={admin_name: "not-" + admin}, shared={}) as store, MlflowAuthStandIn(admin) as server:
        wrong_code, wrong = captured(lambda: tool.run(root, store.endpoint, server.url, types))
        wrong_text_clean = admin not in wrong and "not-" + admin not in wrong and "401" in wrong
    refused_addresses = (
        "http://10.0.0.5:5000",
        "https://mlflow.example.invalid",
        "http://user:pass@127.0.0.1:5000",
        "http://127.0.0.1.evil.example:5000",
        "ftp://127.0.0.1:5000",
    )
    refused: list[bool] = []
    for address in refused_addresses:
        with StandIn(values={admin_name: admin}, shared={}) as store:
            code, text = captured(functools.partial(tool.run, root, store.endpoint, address, types))
            refused.append(code == 1 and "loopback" in text and admin not in text and all(name != admin_name for _, name in store.requests()))
    with StandIn(values={admin_name: admin}, shared={}) as store:
        down_address = free_loopback_address()
        down_code, down = captured(lambda: tool.run(root, store.endpoint, down_address, types))
        bad_type_code, bad_type = captured(lambda: tool.run(root, store.endpoint, free_loopback_address(), ("HAI_9",)))
    with MlflowAuthStandIn(admin) as server:
        old_route_answered = old_route_status(server.url, admin) == (404, True) and len(server.removed_hits) == 1
    with tempfile.TemporaryDirectory(prefix="serving_types_cases_") as folder:
        inputs = Path(folder) / "services.json"
        inputs.write_text(
            json.dumps({"schema_version": 1, "root": "services", "variables": {"model_api_hai_types": "HAI_1,HAI_2", "streamlit_hai_types": "HAI_1"}})
        )
        from_file = tool.served_types(None, inputs, {})
        flat = Path(folder) / "flat.json"
        flat.write_text(json.dumps({"model_api_hai_types": "HAI_1,HAI_2"}))
        envelope = {"schema_version": 1, "root": "services"}

        def written(name: str, text: str) -> Path:
            path = Path(folder) / name
            path.write_text(text)
            return path

        def reviewed(name: str, variables: dict[str, Any]) -> Path:
            return written(name, json.dumps({**envelope, "variables": variables}))

        default_text = secret_store.terraform_variables(root / "infra/services/model_api.tf")["model_api_hai_types"]
        # A reviewed file without the setting serves the default that the services stack declares (the schema requires no setting).
        from_empty = tool.served_types(None, reviewed("empty.json", {}), {})
        from_other = tool.served_types(None, reviewed("other.json", {"streamlit_hai_types": "HAI_1", "model_api_enabled": True}), {})
        not_json = written("not_json.json", "[")
        duplicate_setting = written(
            "duplicate_setting.json",
            '{"schema_version": 1, "root": "services", "variables": {"model_api_hai_types": "HAI_1", "model_api_hai_types": "HAI_2"}}',
        )
        duplicate_envelope = written("duplicate_envelope.json", '{"schema_version": 1, "root": "services", "root": "services", "variables": {}}')
        file_refused = [
            refusal_of(functools.partial(tool.served_types, None, path, {}))
            for path in (
                written("flat.json", json.dumps({"model_api_hai_types": "HAI_1,HAI_2"})),
                not_json,
                reviewed("unknown_setting.json", {"model_api_hai_types": "HAI_1", "no_such_setting": 1}),
                reviewed("empty_value.json", {"model_api_hai_types": ""}),
                reviewed("bad_value.json", {"model_api_hai_types": "HAI_9"}),
                reviewed("repeated_type.json", {"model_api_hai_types": "HAI_1,HAI_1"}),
                written("null_value.json", json.dumps({**envelope, "variables": {"model_api_hai_types": None}})),
                written("array.json", "[]"),
                Path(folder) / "absent.json",
            )
        ]
        duplicate_refused = [refusal_of(functools.partial(tool.served_types, None, path, {})) for path in (duplicate_setting, duplicate_envelope)]
        from_flag = tool.served_types("HAI_3", inputs, {"MODEL_API_HAI_TYPES": "HAI_4"})
        from_environment = tool.served_types(None, None, {"MODEL_API_HAI_TYPES": "HAI_4,HAI_5"})
        bad_inputs: list[tuple[str | None, Path | None, dict[str, str]]] = [(None, None, {}), ("HAI_9", None, {}), ("HAI_1,HAI_1", None, {}), ("", None, {})]
        types_refused = [refusal_of(functools.partial(tool.served_types, *arguments)) for arguments in bad_inputs]
    tool_source = Path(tool.__file__).read_text()
    return {
        "the first run exits 0 and creates the MLflow user with the stored credential": first_code == 0
        and first_users == [served]
        and bool(credential)
        and password_sent,
        "READ is granted on each served model, also before it is registered, and on each active experiment by its ID": first_grants
        == {grant_model_1: "READ", grant_model_2: "READ", grant_experiment_1: "READ"},
        "only an experiment in the trash is reported pending": first.count("pending") == 1 and f"{experiment_2} pending" in first,
        "the output names each granted object and ends with ready": f"READ on registered model {model_1} granted" in first
        and f"READ on experiment {experiment_1} granted" in first
        and "mlflow_user: ready" in first,
        "only the 3.17 routes and the lookups of the shared check were called": first_routes <= routes
        and ("POST", "/api/3.0/mlflow/users/permissions/grant") in first_routes,
        "the removed per-object permission routes were never called": removed_after_all == [] and old_route_answered,
        "the credential travels in a JSON body and never in an address": create_bodies == [("application/json", ("password", "username"))] and not in_address,
        "no output, log line or file holds the administrator password or the credential": bool(credential)
        and not any(secret in first + second + third + edit + deny + mismatch + stored + slow for secret in (admin, credential, other_password))
        and leaked == [],
        "a rerun exits 0, creates no user, changes no grant and says current and already": second_code == 0
        and rerun_quiet
        and f"user current {served}" in second
        and f"READ on registered model {model_1} already" in second,
        "after an experiment left the trash a rerun grants it and leaves the first grants": late_ok,
        "an existing grant of another permission is reported and left unchanged, with exit 0": edit_code == 0
        and edit_kept
        and f"EDIT on registered model {model_1} kept" in edit,
        "an explicit DENY refuses with exit 1, names the object, stays and is never reported ready": deny_code == 1
        and deny_kept
        and experiment_1 in deny
        and "DENY" in deny
        and "mlflow_user: ready" not in deny,
        "a server default of READ is accepted without any grant row and the account is ready": read_ok,
        "an existing user with another password than the stored credential exits 1, changes no password and no grant and is never reported ready": mismatch_ok,
        "the same refusal holds when the credential parameter already existed": stored_ok,
        "a slow answer body ends at the run deadline with exit 1 and no ready line": slow_ok,
        "an explicit DENY on a deleted experiment refuses with exit 1, names it, stays and is never reported ready": trash_ok,
        "a closing response that stalls after one byte, as HTTP/1.0 and HTTP/1.1, also after a slow store start, ends at its own deadline": stalls
        == [True] * 4,
        "a missing administrator parameter exits 1, names it and calls no MLflow route": no_admin_code == 1 and admin_name in no_admin and no_admin_quiet,
        "a wrong administrator password exits 1 with the status and without any password": wrong_code == 1 and wrong_text_clean,
        "an address off the loopback, with a user, or with another scheme exits 1 before the administrator parameter is read": len(refused)
        == len(refused_addresses)
        and all(refused),
        "an MLflow server that is not there exits 1 within the deadline and names the address": down_code == 1 and down_address.removeprefix("http://") in down,
        "an unsupported served type exits 1 before any request": bad_type_code == 1 and "HAI_9" in bad_type,
        "the served types come from the flag, then the services input file, then the environment": from_file == ("HAI_1", "HAI_2")
        and from_flag == ("HAI_3",)
        and from_environment == ("HAI_4", "HAI_5"),
        "no served type, an unknown one, a repeat and an empty list are refused": all(message is not None for message in types_refused),
        "the services input file is read under variables; a flat or invalid file, a bad value, bad JSON and a missing file are refused": from_file
        == ("HAI_1", "HAI_2")
        and all(message is not None for message in file_refused),
        "a reviewed file without the setting serves the default of the services stack": tuple(default_text.split(",")) == from_empty == from_other
        and default_text == "HAI_1",
        "a repeated JSON member, in the variables or in the envelope, is refused as the deployment reader refuses it, without echoing a value": all(
            message is not None and "duplicate" in message and "HAI_2" not in message for message in duplicate_refused
        ),
        "the tool holds no account or grant logic of its own": not hasattr(tool, "MlflowAuth")
        and "users/permissions" not in tool_source
        and "users/create" not in tool_source
        and "http.client" not in tool_source,
    }


def slow_open(open_store: Callable[..., Any], seconds: float) -> Callable[..., Any]:
    """``secret_store.open_store`` after a pause, as a slow start of the store before the account check."""

    def opened(*arguments: Any, **options: Any) -> Any:
        time.sleep(seconds)
        return open_store(*arguments, **options)

    return opened


def refusal_of(call: Callable[[], Any]) -> str | None:
    """The text of the tool's refusal, or ``None`` when the call succeeds."""
    from scripts.infrastructure import create_serving_secrets as tool

    try:
        call()
    except tool.ServingSecretsError as error:
        return str(error)
    return None


def old_route_status(url: str, admin: str) -> tuple[int, bool]:
    """The status and HTML flag of one call to a per-object permission route that MLflow 3.17.2 removed, so a case knows the stand-in would show a call."""
    import http.client

    token = base64.b64encode(f"admin:{admin}".encode()).decode()
    connection = http.client.HTTPConnection("127.0.0.1", int(url.rpartition(":")[2]), timeout=5)
    try:
        connection.request("GET", "/api/2.0/mlflow/registered-models/permissions/get?name=x", headers={"Authorization": "Basic " + token})
        answer = connection.getresponse()
        return answer.status, answer.read().startswith(b"<!doctype html>")
    finally:
        connection.close()


def release_pipe(pipe: Path, seconds: float = 5.0) -> None:
    """Open the write end of a pipe so that a reader blocked on it returns; give up after ``seconds`` when no reader is waiting."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            os.close(os.open(pipe, os.O_WRONLY | os.O_NONBLOCK))
            return
        except OSError:
            time.sleep(0.05)


def scan_with_pipe(root: Path) -> dict[str, bool]:
    """A scan for a secret value meets a named pipe that nobody writes to, ends at its deadline without opening it and still reads the files beside it."""
    needle = "pipe-" + os.urandom(8).hex()
    found: list[list[str]] = []
    with tempfile.TemporaryDirectory(prefix="pipe_scan_cases_") as scratch:
        folder = Path(scratch)
        (folder / "holds.txt").write_text(needle)
        os.mkfifo(folder / "pipe")
        scan = threading.Thread(target=lambda: found.append(files_holding([needle], [folder], 0.0)), name="pipe-scan", daemon=True)
        scan.start()
        scan.join(timeout=5)
        ended = not scan.is_alive()
        if not ended:
            release_pipe(folder / "pipe")
            scan.join(timeout=5)
        holder = str(folder / "holds.txt")
    return {
        "a scan ends at its deadline although the folder holds a named pipe with no writer": ended,
        "the scan still reads the regular file beside the pipe": found == [[holder]],
    }


def grown_size(real: Callable[[int], os.stat_result], small: int) -> Callable[[int], os.stat_result]:
    """An ``os.fstat`` that tells a regular file's size as ``small`` bytes: the file then grows past it between the look and the read."""

    def fstat(descriptor: int) -> os.stat_result:
        info = real(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size <= small:
            return info
        fields = list(tuple(info))
        fields[stat.ST_SIZE] = small
        return os.stat_result(tuple(fields))

    return fstat


def scan_coverage(root: Path) -> dict[str, bool]:
    """A scan for a secret value reads a file of any size, names a link it cannot cover and bounds every read; a Terraform input that is no file is refused."""
    needle = "cover-" + os.urandom(8).hex()
    mebibyte = 1024 * 1024
    with tempfile.TemporaryDirectory(prefix="scan_coverage_cases_") as scratch, tempfile.TemporaryDirectory(prefix="scan_outside_cases_") as outside:
        folder, elsewhere = Path(scratch), Path(outside)
        began = time.time() - 1
        large = folder / "large.bin"
        with large.open("wb") as handle:
            handle.seek(9 * mebibyte)
            handle.write(needle.encode())
        straddling = folder / "straddling.bin"
        with straddling.open("wb") as handle:
            handle.seek(mebibyte - len(needle) // 2)
            handle.write(needle.encode())
            handle.seek(3 * mebibyte)
            handle.write(b"end")
        (elsewhere / "held.txt").write_text(needle)
        (folder / "link_to_file").symlink_to(elsewhere / "held.txt")
        (folder / "link_to_folder").symlink_to(elsewhere, target_is_directory=True)
        (folder / "inside_target.txt").write_text("nothing")
        (folder / "link_inside").symlink_to(folder / "inside_target.txt")
        growing = Path(scratch) / "growing"
        growing.mkdir()
        (growing / "grows.bin").write_bytes(b"x" * (2 * mebibyte) + needle.encode())
        names = {"large": str(large), "straddling": str(straddling)}
        found = files_holding([needle], [folder], began)
        with mock.patch("os.fstat", grown_size(os.fstat, 10)):
            grown = files_holding([needle], [growing], began)
        late = files_holding([needle], [folder], time.time() + 1)
        unbounded = files_holding([needle], [folder], began, seconds=0.0)
        skipped_only = files_holding([needle], [folder], time.time() + 1, seconds=0.0)
        empty = Path(scratch) / "empty"
        empty.mkdir()
        nothing = files_holding([needle], [empty], began, seconds=0.0)
        pipe_tree = Path(scratch) / "tf_tree"
        (pipe_tree / "infra").mkdir(parents=True)
        os.mkfifo(pipe_tree / "infra" / "main.tf")
        offenders: list[list[str]] = []
        reader = threading.Thread(target=lambda: offenders.append(source_offenders(pipe_tree, partial=True)), name="tf-pipe", daemon=True)
        reader.start()
        reader.join(timeout=5)
        reader_ended = not reader.is_alive()
        if not reader_ended:
            release_pipe(pipe_tree / "infra" / "main.tf")
            reader.join(timeout=5)
        listed = offenders[0] if offenders else []
    return {
        "a regular file over 8 MiB that holds the value is found": names["large"] in found,
        "a value across a read boundary of a large file is found": names["straddling"] in found,
        "a link to a file outside the scan roots is named as not covered": any("link_to_file" in item and "not covered" in item for item in found),
        "a link to a folder outside the scan roots is named as not covered": any("link_to_folder" in item and "not covered" in item for item in found),
        "a link to a file inside the scan roots is no report": not any("link_inside" in item for item in found),
        "a link older than the run's start is no report": not any("not covered" in item for item in late),
        "a file that grew past the size it had at its look is reported as changed": any("grows.bin" in item and "changed" in item for item in grown),
        "a scan past its deadline reports itself unfinished": any("not finished" in item for item in unbounded),
        "a scan inside its deadline reports nothing unfinished": not any("not finished" in item for item in found),
        "a scan past its deadline over entries that are all skipped reports itself unfinished": any("not finished" in item for item in skipped_only),
        "a scan past its deadline over an empty folder reports itself unfinished": any("not finished" in item for item in nothing),
        "a Terraform input that is a named pipe ends the source check at its deadline": reader_ended,
        "a Terraform input that is a named pipe is an offender, not skipped": listed == ["infra/main.tf (not a regular file)"],
    }


CASES: dict[str, Case] = {
    "store_behaviour": store_behaviour,
    "secrets_are_written_with_the_data_key": secrets_are_written_with_the_data_key,
    "store_races": store_races,
    "store_late_winner": store_late_winner,
    "store_apply_lock": store_apply_lock,
    "store_deadline": store_deadline,
    "terraform_names": terraform_names,
    "saved_plan": saved_plan,
    "openmetadata_passwords": openmetadata_passwords,
    "external_secrets": external_secrets,
    "model_api_redis_password": model_api_redis_password,
    "redis_exporter_password": redis_exporter_password,
    "postgres_exporter_password": postgres_exporter_password,
    "polaris_db_password": polaris_db_password,
    "airflow_admin_password": airflow_admin_password,
    "adopted_password_writers": adopted_password_writers,
    "adopted_writes_refused": adopted_writes_refused,
    "secret_writes_stay_out_of_debug_logs": secret_writes_stay_out_of_debug_logs,
    "serving_secrets_store": serving_secrets_store,
    "serving_secrets_mlflow": serving_secrets_mlflow,
    "scan_with_pipe": scan_with_pipe,
    "scan_coverage": scan_coverage,
}


def run_case(function: Callable[[Path], dict[str, bool]], root: Path) -> dict[str, bool]:
    """The checks of one case. An exit that a case raises is a failed check, so it never ends the run with its own status."""
    try:
        return function(root)
    except SystemExit as stopped:
        return {f"the case ended with an exit of status {stopped.code}": False}


def main(argv: list[str] | None = None) -> int:
    """Run every case, print one line per check and write nothing."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="the repository folder to check")
    parser.add_argument("--json", action="store_true", help="print the results as JSON")
    arguments = parser.parse_args(sys.argv[1:] if argv is None else argv)
    results = {name: run_case(function, arguments.root) for name, function in CASES.items()}
    if arguments.json:
        sys.stdout.write(json.dumps(results, indent=2, sort_keys=True) + "\n")
    else:
        for name, checks in results.items():
            for check, ok in checks.items():
                sys.stdout.write(f"{'PASS' if ok else 'FAIL'} {name}: {check}\n")
    return 0 if all(all(checks.values()) for checks in results.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
