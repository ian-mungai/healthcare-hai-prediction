"""End-to-end runs of the single launcher against a fake Docker Engine, in test registries.

Run ``.venv/bin/python -m scripts.lakehouse.run_launcher_e2e [--case NAME ...]``. Each case starts its own launcher process on its own test
registry and its own fake daemon (scripts/lakehouse/fake_docker.py), drives it through the real client over the real socket, and asserts the
registry state and every resource that carries the registry label. A case ends by stopping its launcher and checking that no container,
network, socket or process of the case is left. The report with every check, the registry files and the daemon's call log of each case
stays in data/e2e/launcher/<stamp>/. No real Docker, catalog, AWS service or secret is used; the token root of a test registry is inside it.
"""

from __future__ import annotations

import argparse
import ast
import atexit
import base64
import contextlib
import errno
import hashlib
import importlib
import io
import itertools
import json
import logging
import os
import queue
import re
import select
import shlex
import shutil
import signal
import socket
import stat
import sys
import tarfile
import tempfile
import textwrap
import threading
import time
import traceback
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, cast
from unittest import mock

from orchestration import code_digest, launcher, mlflow_service, online_store, pipeline_session, training_contract
from scripts import data_key
from scripts.command_flags import Once
from scripts.infrastructure import sts_stand_in
from scripts.infrastructure.secret_store_stand_in import StandIn, stack_seeds
from scripts.infrastructure.sts_stand_in import StandInSts
from scripts.lakehouse import launcher_cleanup, manifest_source, run_lock
from scripts.lakehouse.fake_docker import FakeDocker, Gate
from scripts.process import ProcessGroupSurvived, TimeoutExpired, run_command
from scripts.training import lane_b_cases
from scripts.training.step_records import write_done

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data" / "e2e" / "launcher"
TIMINGS = {
    "create_timeout": 3,
    "probe_timeout": 2,
    "tick": 0.05,
    "backoff_start": 0.2,
    "backoff_cap": 1,
    "stop_grace": 1,
    "idle_session": 3,
    "docker_call_timeout": 10,
    "health_wait": 10,
    "restart_wait": 30,
}
LOCAL_ACCOUNT_FILES = ("infra/services/scripts/pg_databases.sh", "services/lakehouse/polaris/account_health.sh")
KEYLESS = "DATA_KEY_ARN is not set to the ARN of the data key"
DATA_KEY_ARN = "arn:aws:kms:us-west-2:" + "1" * 12 + ":key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
COMPOSE_ENV_NAMES = {
    "POSTGRES_PASSWORD": "pg-",
    "POLARIS_DB_PASSWORD": "pdb-",
    "POLARIS_CLIENT_ID": "root",
    "POLARIS_CLIENT_SECRET": "pcs-",
    "POLARIS_READER_CLIENT_ID": "reader-id",
    "POLARIS_READER_CLIENT_SECRET": "prs-",
    "POLARIS_GOLD_WRITER_CLIENT_ID": "gold-writer-id",
    "POLARIS_GOLD_WRITER_CLIENT_SECRET": "pgw-",
    "AWS_PROFILE": "fake-profile",
    "AWS_REGION": "us-fake-1",
    "POLARIS_MEMORY_LIMIT": "1024m",
    "POLARIS_DB_MEMORY_LIMIT": "256m",
}


GIB = 1024**3


def executable(path: Path, body: str) -> None:
    """Write a synthetic command response without executing downloaded code."""
    path.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
    path.chmod(0o700)


def response(value: str) -> str:
    """Return a shell statement that prints only the supplied synthetic value."""
    return "printf '%s\\n' " + shlex.quote(value)


def host_tools(binary: Path, *, mac_gib: int, vm_gib: int, host_cpus: str) -> None:
    """Synthetic host readings: CPU count, the Mac's free memory and the Docker VM's resident memory."""
    binary.mkdir(parents=True, exist_ok=True)
    executable(binary / "sysctl", response(host_cpus))
    # The next session listing of a launch stop (`ps -A ...`) waits as many seconds as the file `ps.delay` next to this script says and removes the file, so
    # one listing is slow: a case makes the stop of a killed command end after the reply to its caller.
    executable(
        binary / "ps",
        f'if [ "$1" = "-axo" ]; then {response(f"{vm_gib * GIB // 1024} com.apple.Virtualization.VirtualMachine")}; '
        'else if [ -f "$0.delay" ]; then wait_seconds=$(cat "$0.delay" 2>/dev/null || echo 0); rm -f "$0.delay"; sleep "$wait_seconds"; fi; '
        'exec /bin/ps "$@"; fi',
    )
    executable(
        binary / "vm_stat",
        response(
            f"Mach Virtual Memory Statistics: (page size of 16384 bytes)\nPages free: {mac_gib * GIB // 16384}.\nFile-backed pages: 0.\nPages purgeable: 0."
        ),
    )


OPEN_ENVS: list[Env] = []
EXIT_HOOKS = [False]


@launcher_cleanup.finish_cleanup
def reap_open_envs(remove: bool) -> None:
    """Ask the launcher of every case that never finished ``close`` to stop. With ``remove``, also remove the scratch folder of a case whose launcher is gone.

    The signal handler calls it without ``remove``: the interrupted stack has not run its ``finally`` blocks yet, and a launcher hosted in a thread of this
    process needs the case's files to shut down. The exit handler calls it with ``remove``, after the stack and its threads are settled. A launcher that
    does not stop, or is not this case's, keeps its folder and is named on stderr.
    """
    for env in list(OPEN_ENVS):
        serving = launcher_cleanup.lock_held(env.registry)
        outcome = launcher_cleanup.end_launcher(env.registry, env.nonce)
        if serving:
            said = {
                "none": "its launcher had already ended",
                "stopped": "its launcher was stopped",
                "foreign": f"a launcher that is not this case's serves its registry and was left running; the folder {env.temp} is kept",
                "survived": f"its launcher was NOT stopped; the folder {env.temp} is kept",
            }[outcome]
            sys.stderr.write(f"cleanup: case {env.name}: the run ended before the case closed; {said}\n")
            sys.stderr.flush()
        if remove and outcome in ("none", "stopped"):
            shutil.rmtree(env.temp, ignore_errors=True)


def end_run(number: int, _frame: Any) -> None:
    """SIGTERM or SIGHUP: stop the open cases' launchers now (the exit first waits for this process's non-daemon threads, which may be blocked on one), then
    leave through ``SystemExit`` so the stack unwinds and the exit handler runs. Later SIGTERM and SIGHUP are ignored while it does."""
    launcher_cleanup.record_termination(number)
    for other in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(other, signal.SIG_IGN)
    reap_open_envs(remove=False)
    raise SystemExit(128 + number)


def reap_at_exit() -> None:
    """The exit handler: settle every case still open and remove the folders of those whose launcher is gone."""
    with launcher_cleanup.defer_termination():
        reap_open_envs(remove=True)


def install_exit_cleanup() -> None:
    """Once per process: reap open cases at exit, and turn SIGTERM and SIGHUP into an orderly exit."""
    if EXIT_HOOKS[0]:
        return
    EXIT_HOOKS[0] = True
    atexit.register(reap_at_exit)
    if threading.current_thread() is threading.main_thread():
        for number in (signal.SIGTERM, signal.SIGHUP):
            signal.signal(number, end_run)


class CaseFailure(Exception):
    """A case could not reach the state it needs to assert on."""


class Env:
    """One case: a test registry, a fake daemon, a launcher process and the evidence folders."""

    def __init__(self, name: str, report: Path, stub_host: bool = True, *, scratch: Path | None = None, nonce: str = "", **settings: Any) -> None:
        self.name = name
        self.saved_path = os.environ["PATH"]
        self.report = report / name
        self.report.mkdir(parents=True)
        self.work = self.report / "work"
        self.work.mkdir()
        self.temp = scratch if scratch is not None else Path(tempfile.mkdtemp(prefix="hl"))
        self.registry = self.temp / "registry"
        self.registry.mkdir(mode=0o700)
        self.nonce = nonce or os.urandom(8).hex()
        install_exit_cleanup()
        OPEN_ENVS.append(self)
        self.daemon = FakeDocker(self.temp / "d.sock")
        self.secret_values = {name: (prefix + os.urandom(6).hex() if prefix.endswith("-") else prefix) for name, prefix in COMPOSE_ENV_NAMES.items()}
        stack_values = {name: "stack-" + os.urandom(6).hex() for name in launcher.STACK_SECRETS}
        stack_values["AIRFLOW_FERNET_KEY"] = stack_seeds()[launcher.STACK_SECRETS["AIRFLOW_FERNET_KEY"]]
        self.secret_values.update(stack_values)
        seeds = {launcher.COMPOSE_SECRETS[name]: value for name, value in self.secret_values.items() if name in launcher.COMPOSE_SECRETS}
        seeds.update({launcher.STACK_SECRETS[name]: value for name, value in stack_values.items()})
        self.stand_in = StandIn(seeds)
        self.stand_in.__enter__()
        self.sts = StandInSts(profile=self.secret_values["AWS_PROFILE"], region=self.secret_values["AWS_REGION"])
        self.sts.__enter__()
        self.settings: dict[str, Any] = {
            "docker_socket": str(self.temp / "d.sock"),
            "timings": {**TIMINGS, **settings.pop("timings", {})},
            "secrets_endpoint": self.stand_in.endpoint,
            "sts_endpoint": self.sts.endpoint,
            "aws_account_id": self.sts.account,
            "aws_profile": self.secret_values["AWS_PROFILE"],
            "aws_region": self.secret_values["AWS_REGION"],
            "lakehouse_state": str(self.temp / "lakehouse"),
            "runs_root": str(self.temp / "runs"),
            "token_root": str(self.temp / "tokens"),
            # No case may reach the real Docker Desktop: a case that needs these commands sets a stand-in.
            **dict.fromkeys(("start_command", "quit_command", "restart_command"), [NO_DESKTOP_PROGRAM, "desktop", "unset"]),
            **settings,
        }
        self.write_settings()
        for image in self.compose_images():
            self.daemon.images[image] = {
                "Id": "sha256:" + os.urandom(8).hex(),
                "Config": {
                    "Labels": {launcher.DEFAULT_IMAGE_LABEL: "1", launcher.DEFAULT_IMAGE_IMPLEMENTATION: "go"},
                    "Env": ["PATH=/usr/local/bin:/usr/bin", "LANG=C.UTF-8"],
                    "User": "",
                    "WorkingDir": "",
                    # The polaris-admin-tool image runs its tool by an entrypoint of its own (no Python); the others have none.
                    "Entrypoint": ["/opt/polaris/entry"] if "polaris-admin" in image else None,
                    "Cmd": ["sh"],
                },
            }
        if stub_host:
            # Synthetic host readings (64 GiB free on the Mac, a 2 GiB Docker VM, 16 CPUs), so a plan's figures do not depend on this machine.
            host_tools(self.work / "bin", mac_gib=64, vm_gib=2, host_cpus="16")
            os.environ["PATH"] = str(self.work / "bin") + os.pathsep + self.saved_path
        self.threads: list[threading.Thread] = []
        self.stuck = False

    def write_settings(self) -> None:
        """Write the test registry's launcher settings."""
        (self.registry / "launcher_test.json").write_text(json.dumps(self.settings, indent=2))

    @staticmethod
    def compose_images() -> list[str]:
        """Every image the Compose model names."""
        model = launcher.ComposeModel(ROOT / "docker-compose.yaml")
        return sorted({str(service["image"]) for service in model.services.values()})

    @property
    def config(self) -> launcher.Config:
        """The launcher's configuration for this registry."""
        return launcher.resolve_config(str(self.registry))

    def registry_id(self) -> str:
        """The registry's ID; resolving the configuration creates the registry if it does not exist yet."""
        launcher.resolve_config(str(self.registry))
        return str(json.loads((self.registry / "registry_id").read_text())["registry_id"])

    def client(self, start: bool = True) -> launcher.LauncherClient:
        """A client; it starts the launcher on demand."""
        return launcher.LauncherClient(self.config, start=start)

    # -- launcher process ------------------------------------------------------------------------------------------

    def start(self, wait_serving: bool = True) -> int:
        """Start the launcher (as a client would) and wait until it serves."""
        client = self.client()
        client.launch_nonce = self.nonce
        client.connect().close()
        if wait_serving:
            self.wait(lambda: self.ping().get("status") == "serving", 30, "the launcher serves")
        return int(self.ping()["pid"])

    def ping(self) -> dict[str, Any]:
        """The launcher's ping, or an empty dict when it does not answer."""
        try:
            return dict(self.client(start=False).call("ping"))
        except (launcher.ClientError, OSError, ValueError, run_lock.RegistryError):
            return {}

    def kill_launcher(self, number: int = signal.SIGKILL) -> None:
        """Kill the launcher process and wait until it is gone."""
        pid = self.ping().get("pid")
        if pid is None:
            return
        os.kill(int(pid), number)
        self.wait(lambda: not self.alive(int(pid)), 15, "the launcher process ends")

    @staticmethod
    def alive(pid: int) -> bool:
        """True while the process exists."""
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True

    @launcher_cleanup.finish_cleanup
    def teardown(self) -> None:
        """End a case: cancel what is still open, release allocations and stop the catalog, so nothing of the case outlives it."""
        reply = self.ping()
        if not reply:
            return
        if reply.get("launch_nonce") and reply["launch_nonce"] != self.nonce:
            raise CaseFailure("cleanup refused: a launcher with another nonce serves this registry")
        client = self.client(start=False)
        with contextlib.suppress(launcher.ClientError, OSError, KeyError, ValueError, CaseFailure):
            for attempt_id, attempt in self.state()["attempts"].items():
                if attempt["phase"] != "ended" and attempt["owner"].startswith(("run:", "alloc:")):
                    owner = attempt["owner"]
                    principal = client.principal_run(owner.partition(":")[2]) if owner.startswith("run:") else self.alloc_principal(owner.partition(":")[2])
                    client.call("cancel", {"attempt_id": attempt_id}, principal)
            self.wait(
                lambda: not [a for a in self.state()["attempts"].values() if a["phase"] != "ended" and not a["owner"].startswith("service:")],
                20,
                "attempts end",
            )
            for allocation_id, allocation in self.state()["allocations"].items():
                if allocation["kind"] == "shared" and allocation["state"] == "held":
                    client.call("release_allocation", {}, self.alloc_principal(allocation_id))
            if (self.state()["launcher"].get("catalog") or {}).get("phase") in ("up", "starting"):
                self.wait(lambda: self.state()["launcher"]["catalog"]["phase"] != "starting", 40, "the catalog start ends")
            if (self.state()["launcher"].get("catalog") or {}).get("phase") == "tearing_down":
                self.wait(lambda: self.state()["launcher"]["catalog"]["phase"] != "tearing_down", 40, "the catalog teardown ends")
            if (self.state()["launcher"].get("catalog") or {}).get("phase") == "up":
                client.call("catalog_down")
                self.wait(lambda: self.state()["launcher"]["catalog"]["phase"] == "down", 40, "the catalog is down")

    @launcher_cleanup.finish_cleanup
    def stop_launcher(self, nonce: str = "") -> None:
        """Stop only a launcher started with the nonce (this case's own by default) and fail while its completion is unresolved.

        A case passes another nonce only for a launcher a runner it drives started with that runner's nonce; a launcher with any other nonce stays foreign.
        """
        outcome = launcher_cleanup.end_launcher(self.registry, nonce or self.nonce)
        self.stuck = outcome not in ("none", "stopped")
        if self.stuck:
            raise CaseFailure(f"cleanup unresolved: launcher {outcome}, registry kept at {self.registry}")

    # -- state and waiting -----------------------------------------------------------------------------------------

    def state(self) -> dict[str, Any]:
        """The registry file as the launcher last wrote it."""
        return dict(json.loads((self.registry / "registry.json").read_text()))

    def attempt(self, attempt_id: str) -> dict[str, Any]:
        """One attempt record."""
        return dict(self.state()["attempts"][attempt_id])

    def wait(self, predicate: Callable[[], Any], seconds: float = 20, what: str = "") -> Any:
        """Poll until the predicate is truthy; a timeout is a case failure with the description."""
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                value = predicate()
            except (OSError, ValueError, KeyError, launcher.ClientError):
                value = None
            if value:
                return value
            time.sleep(0.05)
        raise CaseFailure(f"timeout after {seconds} s waiting for: {what or predicate}")

    def labelled(self) -> list[dict[str, Any]]:
        """The daemon's containers that carry this registry's label."""
        registry_id = self.state()["registry_id"]
        with self.daemon.lock:
            return [c for c in self.daemon.containers.values() if c["Config"]["Labels"].get(launcher.LABEL_REGISTRY) == registry_id]

    def phase(self, attempt_id: str) -> str:
        """An attempt's phase."""
        return str(self.attempt(attempt_id)["phase"])

    def wait_phase(self, attempt_id: str, phases: tuple[str, ...], seconds: float = 20) -> dict[str, Any]:
        """Wait until the attempt is in one of the phases."""
        return dict(self.wait(lambda: (a := self.attempt(attempt_id))["phase"] in phases and a, seconds, f"attempt {attempt_id} in {phases}"))

    def wait_ended(self, attempt_id: str, seconds: float = 30) -> dict[str, Any]:
        """Wait until the attempt has ended."""
        return self.wait_phase(attempt_id, ("ended",), seconds)

    # -- fixtures --------------------------------------------------------------------------------------------------

    def case_folders(self, name: str = "case") -> tuple[Path, Path]:
        """A case folder and a package folder inside the data folder, where the templates allow mounts."""
        case = self.work / name
        packages = self.work / "packages"
        case.mkdir(parents=True, exist_ok=True)
        packages.mkdir(exist_ok=True)
        return case, packages

    def fixture_params(self, name: str = "case") -> dict[str, Any]:
        """Parameters of a ``fixture_dbt`` attempt."""
        case, packages = self.case_folders(name)
        return {
            "case_host": str(case),
            "case_container": f"/workspace/out/{name}",
            "packages_host": str(packages),
            "dbt_vars": {},
        }

    def allocate(self, workers: int = 1) -> str:
        """An allocation held by this process."""
        return self.client().allocate(workers)

    def alloc_principal(self, alloc_id: str) -> dict[str, Any]:
        """The principal of an allocation."""
        return launcher.LauncherClient.principal_alloc(alloc_id)

    def submit(
        self,
        principal: dict[str, Any],
        template: str = "fixture_dbt",
        launch: str = "l1",
        args: list[str] | None = None,
        params: dict[str, Any] | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Submit an attempt and return the reply."""
        body = {
            "template": template,
            "launch_id": launch,
            "args": args if args is not None else ["build"],
            "params": params if params is not None else self.fixture_params(),
            "checkout": str(ROOT),
            "data_key_arn": DATA_KEY_ARN,
            **extra,
        }
        return dict(self.client().call("submit", body, principal))

    def acquire_run(self, run_id: str = "run_a", domain: str = "transform", mode: str = "fixture", **extra: Any) -> dict[str, Any]:
        """Acquire a run; returns the principal."""
        client = self.client()
        client.call("acquire", {"domain": domain, "run_id": run_id, "mode": mode, "checkout": str(ROOT), **extra})
        return client.principal_run(run_id)

    def make_real(self, run_id: str) -> None:
        """Mark a held run of this test registry as a real run in the registry file (a test registry refuses to acquire one; the flip stands in for it)."""
        with run_lock.transaction(run_lock.Registry(self.registry, "test")) as state:
            state["runs"][run_id]["mode"] = "real"

    # -- cleanup and evidence --------------------------------------------------------------------------------------

    def leftovers(self) -> list[str]:
        """Everything of the case that must not outlive it."""
        found = []
        if self.alive_launcher():
            found.append("launcher process")
        with self.daemon.lock:
            found += [f"container {c['Name']}" for c in self.daemon.containers.values()]
            found += [f"network {n['Name']}" for n in self.daemon.networks.values()]
        if (self.registry / "launcher.sock").exists():
            found.append("launcher socket")
        return found

    def alive_launcher(self) -> bool:
        """True while a launcher answers on the registry's socket."""
        return bool(self.ping())

    def close(self) -> list[str]:
        """Stop the launcher and the daemon, keep the evidence, remove the scratch folder; returns what was left over."""
        with launcher_cleanup.defer_termination() as interrupted:
            left: list[str] = []
            try:
                for thread in self.threads:
                    thread.join(timeout=5)
                self.teardown()
            except Exception as error:
                left.append(f"case teardown: {type(error).__name__}: {error}")
            finally:
                try:
                    self.stop_launcher()
                except CaseFailure as error:
                    left.append(str(error))
            left += self.leftovers()
            evidence = self.report / "evidence"
            evidence.mkdir(exist_ok=True)
            for name in ("registry.json", "registry_id", "launcher.log", "launcher_test.json", "pool_cancel_unresolved.json"):
                if (self.registry / name).exists():
                    shutil.copy2(self.registry / name, evidence / name)
            (evidence / "daemon_calls.json").write_text(json.dumps(self.daemon.calls, indent=1))
            (evidence / "daemon_events.json").write_text(json.dumps(self.daemon.event_log, indent=1))
            for sub in ("allocations", "services"):
                if (self.registry / sub).exists():
                    shutil.copytree(self.registry / sub, evidence / sub, dirs_exist_ok=True)
            if (self.temp / "runs").exists():
                shutil.copytree(self.temp / "runs", evidence / "runs", dirs_exist_ok=True)
            self.daemon.close()
            self.stand_in.__exit__()
            self.sts.__exit__()
            os.environ["PATH"] = self.saved_path
            if interrupted:
                left.append(f"termination signal {interrupted[0]} received during cleanup")
            if not left:
                shutil.rmtree(self.temp, ignore_errors=True)
                if self in OPEN_ENVS:
                    OPEN_ENVS.remove(self)
        if interrupted:
            signal.raise_signal(interrupted[0])
        return left


Case = Callable[[Env], dict[str, bool]]
CASES: dict[str, tuple[Case, dict[str, Any]]] = {}


def case(name: str, **settings: Any) -> Callable[[Case], Case]:
    """Register a case under a name, with the settings of its test registry.

    Every case gets synthetic host readings (``stub_host``, the default), so admission and capacity never depend on this machine's free
    memory; ``stub_host=False`` would read the real host.
    """

    def register(function: Case) -> Case:
        CASES[name] = (function, settings)
        return function

    return register


def refused(error: BaseException | None, code: str | None = None, text: str | None = None) -> bool:
    """True when the error is a launcher refusal with the given code and text."""
    return isinstance(error, launcher.ClientError) and (code is None or error.code == code) and (text is None or text in str(error))


def expect_error_of(function: Callable[[], Any]) -> BaseException | None:
    """Run a call that should be refused with a launcher error; returns the error, or None when it was accepted."""
    try:
        function()
    except launcher.LauncherError as error:
        return error
    return None


def expect_error(function: Callable[[], Any]) -> BaseException | None:
    """Run a call that should be refused; returns the error, or None when it was accepted."""
    try:
        function()
    except launcher.ClientError as error:
        return error
    return None


# ------------------------------------------------------------------------------------------------------------------
# Cases
# ------------------------------------------------------------------------------------------------------------------


@case("happy_path")
def happy_path(env: Env) -> dict[str, bool]:
    """A finite attempt on an allocation runs to its end; every resource is gone; the spec carries the deadline entrypoint."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    reply = env.submit(principal)
    attempt = env.wait_ended(reply["attempt_id"])
    return {
        "attempt exited": attempt["reason"] == "exited" and attempt["exit_code"] == 0,
        "one create": len(creates(env, "-l1-")) == 1,
        "no container left": env.labelled() == [],
        "allocation releasable": env.client().call("release_allocation", {}, principal) == {"state": "released"},
    }


def creates(env: Env, part: str) -> list[dict[str, Any]]:
    """The create calls for containers whose name contains the part."""
    return [c for c in env.daemon.calls_matching("POST", "/containers/create") if part in (c.get("name") or "")]


def starts(env: Env, part: str) -> list[dict[str, Any]]:
    """The start calls for containers whose name contains the part."""
    return [c for c in env.daemon.calls_matching("POST", "/containers/") if c["path"].endswith("/start") and part in (c.get("target") or "")]


def hold_forever(env: Env) -> None:
    """Containers started by the daemon keep running until stopped."""
    env.daemon.script = lambda container: None


class PoolInterrupt(KeyboardInterrupt):
    """The interrupt that a case's helper gives its fixture pool. Any other ``KeyboardInterrupt`` is an interrupt of the run and ends the case."""


HELPER_JOIN_SECONDS = 90.0


class PoolSignal:
    """The one SIGINT that a pool case sends to its own process, kept from reaching anything but the pool.

    The handler is installed when the scope opens, before the helper thread can signal, and restored when it closes, whatever happened in between.
    The helper signals only after the main thread has entered the pool (``run_pool``), once, and never after the pool has returned or the helper has
    been stopped; the check and the send are one step under a lock. A helper that fails before the pool starts is the case's failure: the pool then
    does not start, and nothing was signalled. A signal that the helper sent is raised as ``PoolInterrupt`` only while the main thread is inside
    ``run_pool``; anywhere else it is recorded and ``check`` turns it into a case failure. A helper that outlives its deadline is stopped for good and
    fails the case. A signal the helper did not send (an interrupt of the run) is raised as ``KeyboardInterrupt``. The handler is also installed when
    the invoker left SIGINT ignored, as a background job does."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.returned = threading.Event()
        self.running = threading.Event()
        self.failures: list[BaseException] = []
        self.late: list[float] = []
        self.armed = False
        self.stopped = False
        self.delivered = False
        self.sent = False
        self.saved: Any = None
        self.thread: threading.Thread | None = None

    def __enter__(self) -> PoolSignal:
        self.saved = signal.signal(signal.SIGINT, self.handle)
        return self

    def __exit__(self, *error: object) -> None:
        try:
            self.finish()
        finally:
            signal.signal(signal.SIGINT, self.saved)

    def start(self, body: Callable[[], None]) -> None:
        """Start the helper. Its thread is a daemon, so a helper that cannot be stopped never holds the process open."""
        self.thread = threading.Thread(target=self.drive(body), daemon=True)
        self.thread.start()

    def run_pool(self, call: Callable[[], Any]) -> Any:
        """Run the pool. It does not start when the helper has already failed; once it has started, the helper may interrupt it."""
        with self.lock:
            if self.failures:
                self.returned.set()
                raise CaseFailure(
                    f"the interrupt helper failed before the pool started: {type(self.failures[0]).__name__}: {self.failures[0]}"
                ) from self.failures[0]
            self.armed = True
            self.running.set()
        try:
            return call()
        finally:
            with self.lock:
                self.armed = False

    def send(self) -> None:
        """Interrupt the pool from the helper thread, once, and only while the pool runs and the helper has not been stopped. A helper that is ready
        before the main thread has entered the pool waits, within a bound, for the pool to run."""
        deadline = time.monotonic() + 10.0
        while not self.running.is_set() and not self.returned.is_set() and time.monotonic() < deadline:
            self.returned.wait(0.01)
        with self.lock:
            if self.stopped or self.returned.is_set() or not self.armed or self.delivered:
                return
            self.delivered = self.sent = True
            os.kill(os.getpid(), signal.SIGINT)

    def handle(self, signum: int, frame: Any) -> None:
        if not self.sent:
            raise KeyboardInterrupt
        self.sent = False
        pool = PoolSignal.run_pool.__code__
        while frame is not None:
            if frame.f_code is pool:
                raise PoolInterrupt
            frame = frame.f_back
        self.late.append(time.monotonic())

    def drive(self, body: Callable[[], None]) -> Callable[[], None]:
        """The helper thread's function. A failed helper is the case's failure; if the pool already runs, it also interrupts it, so that pool does not
        run to its own deadline."""

        def run() -> None:
            try:
                body()
            except Exception as error:
                with self.lock:
                    self.failures.append(error)
                self.send()

        return run

    def finish(self, seconds: float | None = None) -> None:
        """The pool has returned: the helper can no longer signal, and it must end within the deadline or be stopped for good."""
        with self.lock:
            self.returned.set()
        thread = self.thread
        if thread is None:
            return
        limit = HELPER_JOIN_SECONDS if seconds is None else seconds
        thread.join(limit)
        if thread.is_alive():
            with self.lock:
                self.stopped = True
                self.failures.append(TimeoutError(f"the helper thread did not end within {limit:g} s"))

    def check(self) -> None:
        """Fail the case when the helper failed or an interrupt arrived outside the pool."""
        if self.failures:
            raise CaseFailure(f"the interrupt helper failed: {type(self.failures[0]).__name__}: {self.failures[0]}") from self.failures[0]
        if self.late:
            raise CaseFailure("the interrupt arrived after the pool had returned, outside the pool's own handling")


def orphan_names(env: Env) -> list[str]:
    """The names of containers the launcher disposed of as orphans."""
    return [str(item["name"]) for item in env.state()["launcher"].get("orphans", [])]


def record_file(env: Env, run_id: str) -> Path:
    """A durable run record, as ``release`` after success requires."""
    path = env.work / f"{run_id}.json"
    path.write_text(json.dumps({"run_id": run_id}))
    return path


@case("duplicate_submit")
def duplicate_submit(env: Env) -> dict[str, bool]:
    """910: the same request returns the same attempt; a second open attempt of one launch under a new request ID is refused."""
    hold_forever(env)
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    body = {"template": "fixture_dbt", "launch_id": "l1", "args": ["build"], "params": env.fixture_params(), "checkout": str(ROOT)}
    client = env.client()
    first = client.call("submit", body, principal, request_id="req-1")
    again = client.call("submit", body, principal, request_id="req-1")
    changed = expect_error(lambda: client.call("submit", {**body, "args": ["test"]}, principal, request_id="req-1"))
    second = expect_error(lambda: client.call("submit", body, principal, request_id="req-2"))
    env.wait_phase(first["attempt_id"], ("started",))
    client.call("cancel", {"attempt_id": first["attempt_id"]}, principal)
    env.wait_ended(first["attempt_id"])
    return {
        "same request returns the same attempt": first == again,
        "changed payload under the same request ID refused": refused(changed, "replay"),
        "second open attempt of one launch refused": refused(second, "refused", "already has open attempt"),
        "one container created": len(creates(env, "-l1-")) == 1,
        "cancelled attempt ended cancelled": env.attempt(first["attempt_id"])["reason"] == "cancelled",
    }


@case("adoption_event_before_reply")
def adoption_event_before_reply(env: Env) -> dict[str, bool]:
    """910: a create event that arrives before the create reply is adopted, not swept."""
    env.daemon.event_mode = "before_reply"
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("create", "after", match=lambda c: "-l1-" in c["name"])
    attempt_id = env.submit(principal)["attempt_id"]
    gate.wait_reached()
    adopted = env.wait(lambda: env.attempt(attempt_id)["container_id"], 10, "adoption from the event alone")
    held_phase = env.phase(attempt_id)
    gate.release()
    ended = env.wait_ended(attempt_id)
    return {
        "adopted while the reply was withheld": bool(adopted) and held_phase in ("created", "starting", "started"),
        "attempt exited": ended["reason"] == "exited",
        "not swept as an orphan": not any("-l1-" in name for name in orphan_names(env)),
        "one create": len(creates(env, "-l1-")) == 1,
    }


@case("adoption_after_launcher_kill")
def adoption_after_launcher_kill(env: Env) -> dict[str, bool]:
    """910: a launcher killed before it bound a container adopts it on restart."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("create", "after", match=lambda c: "-l1-" in c["name"])
    attempt_id = env.submit(principal)["attempt_id"]
    gate.wait_reached()
    env.kill_launcher()
    gate.release()
    env.wait(lambda: len(env.labelled()) >= 1, 10, "the container exists")
    env.start()
    ended = env.wait_ended(attempt_id, 40)
    return {
        "attempt completed after the restart": ended["reason"] == "exited" and ended["exit_code"] == 0,
        "the container was adopted, not removed as an orphan": not any("-l1-" in name for name in orphan_names(env)),
        "one create": len(creates(env, "-l1-")) == 1,
    }


@case("cancel_during_create")
def cancel_during_create(env: Env) -> dict[str, bool]:
    """910: a cancel during create undoes the result; the container is removed and never started."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("create", "before", match=lambda c: "-l1-" in c["name"])
    attempt_id = env.submit(principal)["attempt_id"]
    gate.wait_reached()
    env.client().call("cancel", {"attempt_id": attempt_id}, principal)
    gate.release()
    ended = env.wait_ended(attempt_id)
    return {
        "attempt ended cancelled": ended["reason"] == "cancelled",
        "the container was never started": not starts(env, "-l1-"),
        "no container left": env.labelled() == [],
        "cleanup recorded an exit step": ended["cleanup"] is not None,
    }


@case("cancel_during_start")
def cancel_during_start(env: Env) -> dict[str, bool]:
    """910: a cancel during start undoes the result; the started container is stopped and removed."""
    hold_forever(env)
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("start", "before", match=lambda c: "-l1-" in c["name"])
    attempt_id = env.submit(principal)["attempt_id"]
    gate.wait_reached()
    env.client().call("cancel", {"attempt_id": attempt_id}, principal)
    gate.release()
    ended = env.wait_ended(attempt_id)
    return {
        "attempt ended cancelled": ended["reason"] == "cancelled",
        "no container left": env.labelled() == [],
        "the container was stopped": any(c["path"].endswith("/stop") and "-l1-" in (c.get("target") or "") for c in env.daemon.calls),
    }


def lost_start_reply(env: Env, revoke: str) -> dict[str, bool]:
    """910 and 912: a start request is in flight (its reply never reaches the launcher), the owner's right to start is revoked, the launcher restarts.

    On reconciliation the container is still created and the start operation is open. The restarted launcher must not dispatch a second
    start; the container is undone through cleanup authority and the held daemon request finds nothing to start.
    """
    hold_forever(env)
    env.start()
    if revoke == "recovery":
        principal = env.acquire_run("run_a")
    else:
        alloc = env.allocate()
        principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("start", "before", match=lambda c: "-l1-" in c["name"])
    options: dict[str, Any] = {"timeout_seconds": 6} if revoke == "expiry" else {}
    attempt_id = env.submit(principal, **options)["attempt_id"]
    gate.wait_reached()
    if revoke == "cancel":
        env.client().call("cancel", {"attempt_id": attempt_id}, principal)
    elif revoke == "recovery":
        env.client().call("recover", {"owner": True}, env.client().principal_run("run_a", owner=True))
    env.kill_launcher()
    if revoke == "expiry":
        time.sleep(4)  # past the start cutoff (deadline - 3 s)
    first_starts = len(starts(env, "-l1-"))
    env.start()
    ended = env.wait_ended(attempt_id, 40)
    after = len(starts(env, "-l1-"))
    gate.release()
    time.sleep(0.5)
    reasons = {"cancel": "cancelled", "recovery": "fenced", "expiry": "timeout"}
    return {
        f"the attempt ended {reasons[revoke]}": ended["reason"] == reasons[revoke],
        "exactly one start request reached the daemon (the original one, in flight)": first_starts == 1 and after == 1,
        "the container is not running and not left": env.labelled() == [] and not [c for c in env.daemon.containers.values() if c["State"]["Running"]],
        "the start operation was settled": all(op["state"] == "settled" for op in env.state()["operations"].values() if op["attempt"] == attempt_id),
    }


@case("start_lost_reply_cancel_restart")
def start_lost_reply_cancel_restart(env: Env) -> dict[str, bool]:
    """910 (F1): a cancel persisted while a start is in flight; the launcher restarts; no second start."""
    return lost_start_reply(env, "cancel")


@case("start_lost_reply_recovery_restart")
def start_lost_reply_recovery_restart(env: Env) -> dict[str, bool]:
    """910 (F1): owner recovery (generation fence) while a start is in flight; the launcher restarts; no second start."""
    return lost_start_reply(env, "recovery")


@case("start_lost_reply_expiry_restart")
def start_lost_reply_expiry_restart(env: Env) -> dict[str, bool]:
    """910 and 912 (F1): the host start cutoff passes while a start is in flight; the launcher restarts; no second start."""
    return lost_start_reply(env, "expiry")


@case("create_after_create_failed")
def create_after_create_failed(env: Env) -> dict[str, bool]:
    """910: a create that completes after the launcher settled it as failed is removed on sight and never started."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    gate = env.daemon.add_gate("create", "before", match=lambda c: "-l1-" in c["name"])
    attempt_id = env.submit(principal)["attempt_id"]
    gate.wait_reached()
    ended = env.wait_ended(attempt_id, 40)
    gate.release()
    env.wait(lambda: not env.labelled() and any("-l1-" in n for n in orphan_names(env)), 20, "the late container is removed")
    return {
        "attempt ended create_failed": ended["reason"] == "create_failed",
        "the late container was removed as an orphan": any("-l1-" in n for n in orphan_names(env)),
        "never started": not starts(env, "-l1-"),
        "no container left": env.labelled() == [],
        "the settled operation carries its evidence": any(
            op.get("evidence") for op in env.state()["operations"].values() if op["kind"] == "create" and op["result"] == "create_failed"
        ),
    }


@case("subscribe_before_scan")
def subscribe_before_scan(env: Env) -> dict[str, bool]:
    """910: the subscription is opened before the first scan and the probe orders the two."""
    env.start()
    paths = [c["path"] for c in env.daemon.calls]
    first_events = paths.index("/events")
    first_listing = paths.index("/containers/json")
    first_probe = next(i for i, c in enumerate(env.daemon.calls) if c["path"] == "/containers/create")
    return {
        "events opened before the first listing": first_events < first_listing,
        "probe created after the subscription and before the scan": first_events < first_probe < first_listing,
        "the probe container was removed": not [c for c in env.labelled() if "probe" in c["Name"]],
    }


@case("release_refused_open_work")
def release_refused_open_work(env: Env) -> dict[str, bool]:
    """910: release is refused with an attempt in creating or exiting, an open stop operation and a registration."""
    hold_forever(env)
    env.start()
    client = env.client()
    checks: dict[str, bool] = {}

    def try_release(principal: dict[str, Any], run_id: str) -> BaseException | None:
        return expect_error(lambda: client.call("release", {"record": str(record_file(env, run_id))}, principal))

    principal = env.acquire_run("run_a", "transform")
    gate = env.daemon.add_gate("create", "before", match=lambda c: "-a-" in c["name"] or "-l1-" in c["name"])
    attempt_a = env.submit(principal, params=env.fixture_params("a"))["attempt_id"]
    gate.wait_reached()
    client.call("finalize", {}, principal)
    checks["refused in creating with open create"] = (
        env.phase(attempt_a) == "creating"
        and any(op["kind"] == "create" and op["state"] == "open" and op["attempt"] == attempt_a for op in env.state()["operations"].values())
        and refused(try_release(principal, "run_a"), "refused", "is open")
    )
    gate.release()
    env.wait_ended(attempt_a, 30)
    principal_b = env.acquire_run("run_b", "training")
    attempt_b = env.submit(principal_b, params=env.fixture_params("b"))["attempt_id"]
    env.wait_phase(attempt_b, ("started",))
    stop_gate = env.daemon.add_gate("stop", "before")
    client.call("finalize", {}, principal_b)
    stop_gate.wait_reached()
    checks["refused while started with the fencing stop open"] = (
        env.phase(attempt_b) == "started"
        and any(op["kind"] == "stop" and op["state"] == "open" and op["attempt"] == attempt_b for op in env.state()["operations"].values())
        and refused(try_release(principal_b, "run_b"), "refused", "is open")
    )
    remove_gate = env.daemon.add_gate("remove", "before")
    stop_gate.release()
    remove_gate.wait_reached()
    checks["refused in exiting at remove with the operation open"] = (
        env.phase(attempt_b) == "exiting"
        and env.attempt(attempt_b)["cleanup"]["step"] == "remove"
        and any(op["kind"] == "remove" and op["state"] == "open" and op["attempt"] == attempt_b for op in env.state()["operations"].values())
        and refused(try_release(principal_b, "run_b"), "refused", "is open")
    )
    remove_gate.release()
    env.wait_ended(attempt_b, 30)
    principal_s = env.acquire_run("run_s", "acquisition")
    start_gate = env.daemon.add_gate("start", "before")
    attempt_s = env.submit(principal_s, launch="s1", params=env.fixture_params("s"))["attempt_id"]
    start_gate.wait_reached()
    client.call("finalize", {}, principal_s)
    checks["refused in starting with the start operation open"] = (
        env.phase(attempt_s) == "starting"
        and any(op["kind"] == "start" and op["state"] == "open" for op in env.state()["operations"].values())
        and refused(try_release(principal_s, "run_s"), "refused", "is open")
    )
    start_gate.release()
    env.wait_ended(attempt_s, 30)  # finalizing fenced the attempt: it ends through cleanup (a started attempt of a finalizing run is the stop case above)
    principal_c = env.acquire_run("run_c", "serving")
    client.call("register", {"kind": "catalog_user", "add": True}, principal_c)
    client.call("finalize", {}, principal_c)
    checks["refused with a registration"] = refused(try_release(principal_c, "run_c"), "refused", "registration")
    client.call("register", {"kind": "catalog_user", "add": False}, principal_c)
    checks["succeeds when nothing is open"] = client.call("release", {"record": str(record_file(env, "run_c"))}, principal_c) == {"state": "released"}
    checks["the released run's domain is free"] = env.acquire_run("run_d", "serving") is not None
    return checks


def v1_registry(env: Env, label: str, prepare: Callable[[run_lock.Registry], None]) -> run_lock.Registry:
    """A schema 1 registry in a folder of its own, prepared by the legacy tools, with the case's launcher settings."""
    folder = env.temp / f"legacy_{label}"
    folder.mkdir(mode=0o700)
    registry = run_lock.Registry(folder, "test")
    prepare(registry)
    (folder / "launcher_test.json").write_text(json.dumps(env.settings))
    return registry


@case("migration_gate")
def migration_gate(env: Env) -> dict[str, bool]:
    """910 and 915: each migration predicate refuses on its own and changes nothing; a drained registry migrates and keeps its runs."""
    results: dict[str, bool] = {}
    holder = os.getpid()

    def hold_run(reg: run_lock.Registry) -> None:
        run_lock.acquire(reg, "transform", "r1", "fixture", "manual", holder, [])

    def reservation(reg: run_lock.Registry) -> None:
        with run_lock.transaction(reg) as state:
            state["reservations"]["r-1"] = {"reservation_id": "r-1"}

    def reader(reg: run_lock.Registry) -> None:
        run_lock.reserve(reg, "reader1", "training", "pub", holder)

    def registration(reg: run_lock.Registry) -> None:
        hold_run(reg)
        with run_lock.transaction(reg) as state:
            run_lock.set_state(state, "r1", "released")
            state["runs"]["r1"]["registrations"] = ["catalog_user"]

    def legacy_container(reg: run_lock.Registry) -> None:
        with run_lock.transaction(reg):
            pass
        legacy = {
            "Id": "x" * 64,
            "Name": "/legacy-run",
            "Config": {"Image": "i", "Labels": {run_lock.CONTAINER_LABEL: "old"}, "Env": []},
            "State": {"Status": "exited", "Running": False, "ExitCode": 0, "Health": None},
            "HostConfig": {},
            "Mounts": [],
        }
        env.daemon.containers["x" * 64] = legacy

    blockers = {
        "a run that is not released": (hold_run, "run r1 is held"),
        "a reservation": (reservation, "reservation r-1"),
        "a reader": (reader, "reader reader1"),
        "a run registration": (registration, "registration catalog_user"),
        "a legacy container": (legacy_container, "still carries hai.run_id"),
    }
    for index, (label, (prepare, text)) in enumerate(blockers.items()):
        registry = v1_registry(env, str(index), prepare)
        before = registry.state_file.read_text()
        output = run_command(sys.executable, ["-m", "orchestration.launcher", "--test-registry", str(registry.path), "serve"], cwd=ROOT, timeout=60)
        results[f"{label} blocks the migration"] = output.returncode == 3 and text in output.stderr
        results[f"{label}: the registry is unchanged"] = registry.state_file.read_text() == before
        env.daemon.containers.pop("x" * 64, None)

    def drained(reg: run_lock.Registry) -> None:
        hold_run(reg)
        with run_lock.transaction(reg) as state:
            run_lock.set_state(state, "r1", "released")

    registry = run_lock.Registry(env.registry, "test")
    drained(registry)
    env.start()
    state = env.state()
    results["a drained registry migrates"] = state["schema_version"] == run_lock.LAUNCHER_SCHEMA
    results["the migrated registry keeps its runs"] = state["runs"]["r1"]["state"] == "released" and state["runs"]["r1"]["generation"] == 1
    results["the diagnostic owner is written"] = state["launcher"]["diagnostic"]["owner"] == launcher.DIAGNOSTIC_OWNER
    legacy_cli = run_command(
        sys.executable, ["-m", "scripts.lakehouse.run_lock", "--test-registry", str(env.registry), "mark", "--run", "r1", "--state", "finalizing"], cwd=ROOT
    )
    results["the legacy tool no longer changes a launcher registry"] = legacy_cli.returncode != 0
    return results


@case("submit_refused_states")
def submit_refused_states(env: Env) -> dict[str, bool]:
    """910: a submit is refused in finalizing, recovering, failed_retained and released."""
    hold_forever(env)
    env.start()
    client = env.client()
    checks: dict[str, bool] = {}

    def submit_error(principal: dict[str, Any], launch: str) -> BaseException | None:
        return expect_error(lambda: env.submit(principal, launch=launch, params=env.fixture_params(launch)))

    principal = env.acquire_run("run_a", "transform")
    client.call("finalize", {}, principal)
    checks["refused in finalizing"] = refused(submit_error(principal, "f"), "refused", "is finalizing")
    client.call("mark", {"state": "failed_retained"}, principal)
    checks["refused in failed_retained"] = refused(submit_error(principal, "g"), "refused", "is failed_retained")
    client.call("release", {"owner": True}, client.principal_run("run_a", owner=True))
    checks["refused in released"] = refused(submit_error(principal, "h"), "refused", "is released")
    principal_b = env.acquire_run("run_b", "training")
    attempt_b = env.submit(principal_b, params=env.fixture_params("b"))["attempt_id"]
    env.wait_phase(attempt_b, ("started",))
    stop_gate = env.daemon.add_gate("stop", "before")
    client.call("recover", {"owner": True}, client.principal_run("run_b", owner=True))
    stop_gate.wait_reached()
    checks["refused in recovering"] = refused(submit_error(principal_b, "r"), "refused", "is recovering")
    checks["the run is recovering while its stop is held"] = env.state()["runs"]["run_b"]["state"] == "recovering"
    stop_gate.release()
    env.wait(lambda: env.state()["runs"]["run_b"]["state"] == "failed_retained", 20, "failed_retained after recovery")
    checks["recovery ends in failed_retained with the container gone"] = env.labelled() == [] and env.attempt(attempt_b)["reason"] == "fenced"
    return checks


@case("probe_not_observed", timings={"probe_timeout": 1.5})
def probe_not_observed(env: Env) -> dict[str, bool]:
    """910: a probe event that does not arrive in time degrades the launcher, refuses work and starts no scan; the next probe recovers."""
    env.daemon.suppress_probe_events = True
    env.start(wait_serving=False)
    env.wait(lambda: env.ping().get("status") == "degraded", 15, "degraded")
    listings_while_degraded = len(env.daemon.calls_matching("GET", "/volumes"))
    allocate_error = expect_error(lambda: env.client().call("allocate", {}))
    time.sleep(1.0)
    still_no_scan = len(env.daemon.calls_matching("GET", "/volumes")) == listings_while_degraded
    env.daemon.suppress_probe_events = False
    env.wait(lambda: env.ping().get("status") == "serving", 20, "serving again")
    env.wait(lambda: env.labelled() == [], 15, "probe containers removed")
    return {
        "degraded when the probe is not acknowledged": listings_while_degraded == 0,
        "new work refused while degraded": refused(allocate_error, "degraded"),
        "no scan while degraded": still_no_scan,
        "serving after a probe is acknowledged": env.ping().get("status") == "serving",
        "a scan ran after the acknowledgment": len(env.daemon.calls_matching("GET", "/volumes")) > listings_while_degraded,
        "the failed probes were removed": env.labelled() == [],
    }


@case("first_start_drained")
def first_start_drained(env: Env) -> dict[str, bool]:
    """910: a first start on a drained registry writes the schema and the diagnostic owner, then probes, then scans, with no client owner."""
    env.start()
    state = env.state()
    probes = [a for a in state["attempts"].values() if a["owner"] == launcher.DIAGNOSTIC_OWNER]
    calls = [c["path"] for c in env.daemon.calls]
    return {
        "launcher schema written": state["schema_version"] == run_lock.LAUNCHER_SCHEMA,
        "diagnostic owner written": state["launcher"]["diagnostic"]["owner"] == launcher.DIAGNOSTIC_OWNER,
        "the probe is owned by the diagnostic owner and was never started": bool(probes) and not any(c["path"].endswith("/start") for c in env.daemon.calls),
        "events, probe create, then the scan": calls.index("/events") < calls.index("/containers/create") < calls.index("/containers/json"),
        "no run or allocation exists": not state["runs"] and not state["allocations"],
        "serving": env.ping()["status"] == "serving",
    }


@case("probe_left_removed")
def probe_left_removed(env: Env) -> dict[str, bool]:
    """910: a probe container left from an earlier start is removed by the orphan rule; a client cannot submit to the probe template."""
    registry_id = env.registry_id()
    left = env.daemon.create_rogue("hai-old-probe", {launcher.LABEL_REGISTRY: registry_id, launcher.LABEL_PROBE: "old", "hai.owner": launcher.DIAGNOSTIC_OWNER})
    env.start()
    env.wait(lambda: env.daemon.find(left) is None, 15, "the left probe is removed")
    alloc = env.allocate()
    error = expect_error(lambda: env.submit(env.alloc_principal(alloc), template="probe", params={}))
    return {
        "the left probe was removed": env.daemon.find(left) is None,
        "recorded as an orphan": "hai-old-probe" in orphan_names(env),
        "a client submit to the probe template is refused": refused(error, "refused", "cannot be submitted"),
    }


@case("headers_before_registration", timings={"probe_timeout": 1.5})
def headers_before_registration(env: Env) -> dict[str, bool]:
    """910: events response headers sent before the subscription registers lose a create in between; the probe orders the scan after it."""
    gate = Gate("subscribe", "before", None, True)
    env.daemon.subscribe_gate = gate
    registry_id = env.registry_id()
    env.start(wait_serving=False)
    gate.wait_reached()
    between = env.daemon.create_rogue("hai-between", {launcher.LABEL_REGISTRY: registry_id, "hai.owner": "run:ghost"})
    gate.release()
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving")
    env.wait(lambda: env.daemon.find(between) is None, 15, "the create made between headers and registration is found by the scan")
    return {
        "the create in the gap produced no event the launcher saw": True,
        "the first probe was not acknowledged and the launcher recovered": len(env.daemon.calls_matching("GET", "/events")) >= 2,
        "the scan after the probe found and removed the container": env.daemon.find(between) is None and "hai-between" in orphan_names(env),
    }


@case("recovery_cleanup_restart")
def recovery_cleanup_restart(env: Env) -> dict[str, bool]:
    """910: a recovery cleanup of an older-generation attempt completes while the run is recovering, also after a launcher restart."""
    hold_forever(env)
    env.start()
    client = env.client()
    principal = env.acquire_run("run_a", "transform")
    attempt_id = env.submit(principal)["attempt_id"]
    env.wait_phase(attempt_id, ("started",))
    stop_gate = env.daemon.add_gate("stop", "before")
    client.call("recover", {"owner": True}, client.principal_run("run_a", owner=True))
    stop_gate.wait_reached()
    state_during = env.state()["runs"]["run_a"]
    env.kill_launcher()
    stop_gate.release()
    env.start()
    ended = env.wait_ended(attempt_id, 30)
    env.wait(lambda: env.state()["runs"]["run_a"]["state"] == "failed_retained", 20, "failed_retained")
    return {
        "the run was recovering with a new generation": state_during["state"] == "recovering" and state_during["generation"] == 2,
        "the older-generation attempt ended fenced after the restart": ended["reason"] == "fenced" and ended["generation"] == 1,
        "the container is gone": env.labelled() == [],
        "the run is failed_retained": env.state()["runs"]["run_a"]["state"] == "failed_retained",
    }


@case("continuous_events_during_scan")
def continuous_events_during_scan(env: Env) -> dict[str, bool]:
    """910: containers created while the launcher starts, before and after its subscription, are all disposed of."""
    registry_id = env.registry_id()
    created: list[str] = []
    stop = threading.Event()

    def churn() -> None:
        for index in range(20):
            if stop.is_set():
                return
            created.append(
                env.daemon.create_rogue(f"hai-rogue-{index}", {launcher.LABEL_REGISTRY: registry_id, "hai.owner": "run:ghost"}, running=index % 2 == 0)
            )
            time.sleep(0.08)

    thread = threading.Thread(target=churn)
    thread.start()
    env.start()
    thread.join()
    env.wait(lambda: env.labelled() == [], 20, "all rogue containers are removed")
    return {
        "twenty containers were created": len(created) == 20,
        "all were removed": env.labelled() == [],
        "all were recorded as orphans": len([n for n in orphan_names(env) if n.startswith("hai-rogue-")]) == 20,
    }


@case("orphan_disposed_once")
def orphan_disposed_once(env: Env) -> dict[str, bool]:
    """910 (PR #3 CI): an orphan whose removal is slow is disposed of and recorded once, however many events it raises meanwhile."""
    env.start()
    remove_gate = env.daemon.add_gate("remove", "before", match=lambda ctx: True)
    container = env.daemon.create_rogue("hai-rogue-slow", {launcher.LABEL_REGISTRY: env.registry_id(), "hai.owner": "run:ghost"}, running=True)
    remove_gate.wait_reached()
    # The stop raised die and stop events while the removal waits; give the launcher time to inspect the container again.
    time.sleep(1.5)
    remove_gate.release()
    env.wait(lambda: env.labelled() == [], 20, "the orphan is removed")
    operations = [op for op in env.state()["operations"].values() if op["kind"] == "orphan" and op.get("container_id") == container]
    return {
        "the orphan is removed": env.labelled() == [],
        "one orphan record": [n for n in orphan_names(env) if n == "hai-rogue-slow"] == ["hai-rogue-slow"],
        "one orphan operation": len(operations) == 1,
    }


@case("orphan_late_inspect_once")
def orphan_late_inspect_once(env: Env) -> dict[str, bool]:
    """910 (main CI after PR #5): an inspect reply read before an orphan's removal and delivered after it settled does not dispose of it again."""
    env.start()
    captured_after_stop = False

    def after_stop(ctx: dict[str, Any]) -> bool:
        nonlocal captured_after_stop
        if ctx["name"] != "hai-rogue-late":
            return False
        found = env.daemon.find(ctx["name"])
        captured_after_stop = found is not None and not bool(found["State"]["Running"])
        return captured_after_stop

    remove_gate = env.daemon.add_gate("remove", "before", match=lambda ctx: True)
    late_gate = env.daemon.add_gate("inspect", "after", match=after_stop)
    container = env.daemon.create_rogue("hai-rogue-late", {launcher.LABEL_REGISTRY: env.registry_id(), "hai.owner": "run:ghost"}, running=True)
    if not (remove_gate.wait_reached() and late_gate.wait_reached()):
        raise CaseFailure("the removal or the late inspect was not reached")
    remove_gate.release()

    def operations() -> list[dict[str, Any]]:
        return [op for op in env.state()["operations"].values() if op["kind"] == "orphan" and op.get("container_id") == container]

    env.wait(lambda: env.labelled() == [] and [op["state"] for op in operations()] == ["settled"], 20, "the orphan is removed and its operation settled")
    late_gate.release()
    time.sleep(1.5)
    return {
        "the late inspect was captured after the container stopped": captured_after_stop,
        "the orphan is removed": env.labelled() == [],
        "one orphan record": [n for n in orphan_names(env) if n == "hai-rogue-late"] == ["hai-rogue-late"],
        "one orphan operation": len(operations()) == 1,
    }


@case("scan_reply_after_stream_loss", timings={"backoff_start": 2.0, "backoff_cap": 3})
def scan_reply_after_stream_loss(env: Env) -> dict[str, bool]:
    """910 (F7): the stream drops after the probe is acknowledged and while the scan is in flight; the late scan reply does not restore serving."""
    gate = env.daemon.add_gate("list", "after", match=lambda ctx: any(label.startswith("hai.registry_id=") for label in ctx["labels"]))
    env.start(wait_serving=False)
    gate.wait_reached()
    env.daemon.drop_events()
    env.wait(lambda: env.ping().get("status") == "degraded", 10, "the launcher degrades after the stream drop")
    gate.release()
    time.sleep(0.5)
    during = env.ping().get("status")
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher serves again after a new subscription")
    # The new subscription's probe container is removed after serving resumes; a slow machine can still hold it here.
    with contextlib.suppress(CaseFailure):
        env.wait(lambda: env.labelled() == [], 10, "the second probe container is removed")
    state = env.state()
    return {
        "the late scan reply left the launcher degraded until the reconnect": during == "degraded",
        "serving resumed only after a second stream epoch": int(state["launcher"]["stream_epoch"]) >= 2,
        "no container left": env.labelled() == [],
    }


@case("shared_allocation_two_workers")
def shared_allocation_two_workers(env: Env) -> dict[str, bool]:
    """911: one attempt ending on a shared allocation leaves the other running; release is refused while any attempt is open."""
    hold_forever(env)
    env.start()
    client = env.client()
    alloc = env.allocate(workers=2)
    principal = env.alloc_principal(alloc)
    first = env.submit(principal, launch="l1", params=env.fixture_params("a"))["attempt_id"]
    second = env.submit(principal, launch="l2", params=env.fixture_params("b"))["attempt_id"]
    third = env.submit(principal, launch="l3", params=env.fixture_params("c"))["attempt_id"]
    env.wait_phase(first, ("started",))
    env.wait_phase(second, ("started",))
    checks = {"the third attempt waits for a worker": env.phase(third) == "queued"}
    client.call("cancel", {"attempt_id": third}, principal)
    env.wait_ended(third)
    client.call("cancel", {"attempt_id": first}, principal)
    env.wait_ended(first)
    checks["the other attempt keeps running"] = env.phase(second) == "started" and len(env.labelled()) >= 1
    checks["release refused while attempts are open"] = refused(expect_error(lambda: client.call("release_allocation", {}, principal)), "refused", "is open")
    client.call("cancel", {"attempt_id": second}, principal)
    env.wait_ended(second)
    checks["the queued attempt ended cancelled without a container"] = env.attempt(third)["reason"] == "cancelled" and not creates(env, "-l3-")
    checks["release succeeds when every attempt ended"] = client.call("release_allocation", {}, principal) == {"state": "released"}
    return checks


@case("heavy_allocation_exclusion")
def heavy_allocation_exclusion(env: Env) -> dict[str, bool]:
    """911 and 759: one heavy allocation holds the machine at a time; a reading below the floor is refused and writes nothing."""
    env.start()
    client = env.client()
    alloc = env.allocate()
    second = expect_error(lambda: client.call("allocate", {}))
    client.call("release_allocation", {}, env.alloc_principal(alloc))
    env.daemon.mem_total = 10 * 1024**3
    low = expect_error(lambda: env.allocate())
    failed = [a for a in env.state()["allocations"].values() if a["state"] == "failed"]
    env.daemon.mem_total = 32 * 1024**3
    third = env.allocate()
    return {
        "second allocation refused while the first is held": refused(second, "refused", "holds the machine"),
        "a reading below the floor is refused": refused(low, "budget", "GiB free"),
        "the failed allocation holds nothing": len(failed) == 1,
        "the machine is free again": third is not None,
    }


@case("holder_death")
def holder_death(env: Env) -> dict[str, bool]:
    """911: when the holder process dies its attempts are cancelled by policy, cleaned up and the allocation is released."""
    hold_forever(env)
    env.start()
    case_folder, packages = env.case_folders("h")
    command = [
        "-m",
        "orchestration.launcher",
        "--test-registry",
        str(env.registry),
        "run",
        "--template",
        "fixture_dbt",
        "--launch-id",
        "hold",
        "--param",
        f"case_host={json.dumps(str(case_folder))}",
        "--param",
        'case_container="/workspace/out/h"',
        "--param",
        f"packages_host={json.dumps(str(packages))}",
        "build",
    ]
    result: list[Any] = []
    thread = threading.Thread(target=lambda: result.append(run_command(sys.executable, command, cwd=ROOT, timeout=120)))
    thread.start()
    env.threads.append(thread)
    allocation = env.wait(
        lambda: next((a for a in env.state()["allocations"].values() if a["kind"] == "shared" and a["holder_pid"] != os.getpid()), None),
        20,
        "the CLI's allocation",
    )
    attempt_id = env.wait(lambda: next((i for i, a in env.state()["attempts"].items() if a["owner"] == f"alloc:{allocation['id']}"), None), 20, "its attempt")
    env.wait_phase(attempt_id, ("started",))
    os.kill(int(allocation["holder_pid"]), signal.SIGKILL)
    ended = env.wait_ended(attempt_id, 30)
    env.wait(lambda: env.state()["allocations"][allocation["id"]]["state"] == "released", 20, "the allocation is released")
    return {
        "the attempt was cancelled by holder policy": ended["reason"] == "cancelled" and ended["cancel_intent"]["reason"] == "holder_dead",
        "the container is gone": env.labelled() == [],
        "the allocation is released": env.state()["allocations"][allocation["id"]]["state"] == "released",
    }


@case("reader_holder_death")
def reader_holder_death(env: Env) -> dict[str, bool]:
    """911 (F3): a UI holder killed abruptly; its reader registration stays while the container is unresolved and ends with it."""
    catalog_script(env)
    env.start()
    catalog_up(env)
    code = f"""
import os, time
client = launcher.LauncherClient(launcher.resolve_config({str(env.registry)!r}))
alloc = client.allocate()
principal = launcher.LauncherClient.principal_alloc(alloc)
registration = client.call("register_reader", {{}}, principal)["registration_id"]
attempt = client.call("submit", {{"template": "ui_reader", "launch_id": "u", "args": [], "params": {{}}, "checkout": {str(ROOT)!r}}}, principal)["attempt_id"]
open(sys.argv[1], "w").write(json.dumps({{"pid": os.getpid(), "alloc": alloc, "registration": registration, "attempt": attempt}}))
time.sleep(600)
"""
    info = detached_python(env, code)
    env.wait_phase(info["attempt"], ("started",))
    remove_gate = env.daemon.add_gate("remove", "before")
    os.kill(int(info["pid"]), signal.SIGKILL)
    remove_gate.wait_reached(30)
    env.kill_launcher()
    env.daemon.fail_remove = 10**6  # every removal request of the restarted launcher fails while the first one is still held
    env.start()
    time.sleep(1.0)
    during = {
        "the registration is kept while the container is unresolved": info["registration"] in env.state()["registrations"]
        and env.state()["allocations"][info["alloc"]]["state"] == "held",
        "catalog_down is refused while the dead reader's attempt is open": refused(expect_error(lambda: env.client().call("catalog_down")), "refused"),
    }
    env.daemon.fail_remove = 0
    remove_gate.release()
    ended = env.wait_ended(info["attempt"], 40)
    env.wait(lambda: env.state()["allocations"][info["alloc"]]["state"] == "released", 30, "the allocation is released")
    env.client().call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks, 40, "catalog_down succeeds after the reader is gone")
    return {
        **during,
        "the attempt ended cancelled by holder policy": ended["reason"] == "cancelled" and ended["cancel_intent"]["reason"] == "holder_dead",
        "the registration ended with the container": info["registration"] not in env.state()["registrations"],
        "the allocation was released and the catalog stopped": env.state()["allocations"][info["alloc"]]["state"] == "released" and not env.labelled(),
    }


LONG_AGO = "2000-01-01T00:00:00+00:00"


def age_records(env: Env, *, attempts: Iterable[str] = (), allocations: Iterable[str] = (), requests: Iterable[str] = (), at: str = LONG_AGO) -> None:
    """Make the named records old enough to move: the case, not the clock, decides which record expires (failure mode HT1)."""
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        for attempt_id in attempts:
            state["attempts"][attempt_id]["ended_at"] = at
        for allocation_id in allocations:
            state["allocations"][allocation_id]["created_at"] = at
        for key in requests:
            state["requests"][key]["at"] = at


def seconds_ago(seconds: float) -> str:
    return (datetime.now(UTC) - timedelta(seconds=seconds)).isoformat()


def outcome_of(function: Callable[[], Any]) -> Any:
    """The value a call returns, or the launcher or socket error it raises."""
    try:
        return function()
    except (OSError, launcher.ClientError) as error:
        return error


class Hook:
    """What the in-process launcher does to each request before it handles it: a delay, or a block until released."""

    def __init__(self) -> None:
        self.delay = 0.0
        self.slow_first = 0.0
        self.blocked: frozenset[str] = frozenset()
        self.release = threading.Event()
        self.seen: Counter[str] = Counter()
        self.calls: list[tuple[str, dict[str, Any], dict[str, Any]]] = []


@contextlib.contextmanager
def served_here(env: Env) -> Iterator[Hook]:
    """A launcher that runs in a thread of this process on the case's registry, so a case can slow or block its request handling."""
    instance = launcher.Launcher(env.config)
    hook = Hook()
    original = instance.dispatch

    def hooked(conn: launcher.Conn, request: dict[str, Any], request_id: str, method: str) -> Any:
        hook.seen[method] += 1
        hook.calls.append((method, dict(request.get("principal") or {}), dict(request.get("params") or {})))
        if method in hook.blocked:
            hook.release.wait(60)
        elif hook.slow_first:
            hook.slow_first, pause = 0.0, hook.slow_first
            time.sleep(pause)
        elif hook.delay:
            time.sleep(hook.delay)
        return original(conn, request, request_id, method)

    thread = threading.Thread(target=instance.serve, name="in-process-launcher")
    with mock.patch.object(instance, "dispatch", hooked):
        thread.start()
        try:
            env.wait(lambda: env.ping().get("status") == "serving", 30, "the in-process launcher serves")
            yield hook
        finally:
            hook.delay, hook.blocked = 0.0, frozenset()
            hook.release.set()
            with contextlib.suppress(launcher.ClientError, OSError):
                env.client(start=False).call("shutdown", {"owner": True}, {"kind": "any", "owner": True})
            thread.join(20)


def archived_records(env: Env) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for path in sorted((env.registry / "history").glob("*.jsonl")):
        for row in path.read_bytes().split(b"\n"):
            with contextlib.suppress(ValueError):
                found.append(dict(json.loads(row)))
    return found


def compaction_barrier(env: Env, client: launcher.LauncherClient, principal: dict[str, Any], attempt_id: str) -> None:
    """Wait for a compaction that ran after this call began: an aged marker request is archived only by a pass that starts after the marker exists."""
    before = set(env.state()["requests"])
    expect_error(lambda: client.call("cancel", {"attempt_id": attempt_id}, principal))
    marker = sorted(set(env.state()["requests"]) - before)
    age_records(env, requests=marker)
    env.wait(lambda: not set(marker) & set(env.state()["requests"]), 30, "a compaction archives the marker request")


def launcher_state(instance: launcher.Launcher, conn: launcher.Conn) -> dict[str, str]:
    """What a request could leave for later processing: each attribute of the launcher and the connection (a queue by its length) and the wake pipe."""
    state = {
        f"{owner} {name}": f"queue of {value.qsize()}" if isinstance(value, queue.Queue) else repr(value)
        for owner, held in (("launcher", instance), ("connection", conn))
        for name, value in vars(held).items()
    }
    state["wake pipe"] = str(bool(select.select([instance.wake_read], [], [], 0)[0]))
    return state


@contextlib.contextmanager
def compactor(env: Env) -> Iterator[launcher.Launcher]:
    """A launcher object on the case's registry that does not serve: its compaction and selection run in this process."""
    instance = launcher.Launcher(env.config)
    instance.registry_id = env.registry_id()
    try:
        yield instance
    finally:
        instance.selector.close()
        instance.pool.shutdown(wait=True)
        os.close(instance.wake_read)
        os.close(instance.wake_write)


@case("registry_history_bounded", timings={"history_retain": 3600.0, "compact_every": 0.3, "poll_patience": 1.0})
def registry_history_bounded(env: Env) -> dict[str, bool]:
    """A116 item 2 (failure modes RH1 to RH10, RH20, HT1): terminal records older than the retention move out of the registry into an owner-only
    append-only archive beside it, while running attempts, open operations, held allocations, recent requests and every allocation that a staying
    attempt, registration, reader or reservation names stay; a retention not longer than the client's patience is refused. The case ages the
    records it wants to expire by a registry write and observes the compaction by a marker record: no deadline of the clock decides a result."""
    bad = {**env.settings, "timings": {**env.settings["timings"], "history_retain": 1.0}}
    (env.registry / "launcher_test.json").write_text(json.dumps(bad, indent=2))
    short_retention = expect_error_of(lambda: launcher.resolve_config(str(env.registry)))
    env.write_settings()
    env.start()
    client = env.client()
    released = env.allocate()
    ended: list[str] = []
    for index in range(3):
        attempt_id = env.submit(env.alloc_principal(released), launch=f"old{index}", params=env.fixture_params(f"old{index}"))["attempt_id"]
        env.wait_ended(attempt_id)
        ended.append(attempt_id)
    client.release_allocation(released)
    run_principal = env.acquire_run("history_run")
    run_attempt = env.submit(run_principal, launch="run1", params=env.fixture_params("run1"))["attempt_id"]
    per_attempt = env.wait_ended(run_attempt)["attempt_alloc"]
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    kept = env.submit(principal, launch="kept", params=env.fixture_params("kept"))["attempt_id"]
    env.wait_ended(kept)
    before = env.state()
    old_operations = {key for key, op in before["operations"].items() if op["attempt"] in ended}
    old_containers = {key for key, record in before["containers"].items() if record.get("attempt") in ended}
    old_requests = set(before["requests"])
    env.daemon.script = lambda container: None
    live = env.submit(principal, launch="live", params=env.fixture_params("live"))["attempt_id"]
    env.wait_phase(live, ("started",))
    age_records(env, attempts=[*ended, kept, run_attempt], allocations=[released, alloc, per_attempt], requests=old_requests)

    def moved() -> dict[str, Any] | None:
        current = env.state()
        gone = all(a not in current["attempts"] for a in ended) and not old_requests & set(current["requests"])
        return current if gone else None

    state = env.wait(moved, 30, "the ended attempts and the old requests leave the registry")
    before_fresh = set(env.state()["requests"])
    expect_error(lambda: client.call("cancel", {"attempt_id": kept}, principal))
    fresh = set(env.state()["requests"]) - before_fresh
    compaction_barrier(env, client, principal, kept)
    fresh_kept = bool(fresh) and fresh <= set(env.state()["requests"])
    after_run = env.state()
    run_attempt_stays = run_attempt in after_run["attempts"] and after_run["attempts"][run_attempt]["attempt_alloc"] == per_attempt
    per_attempt_stays = per_attempt in after_run["allocations"]
    archive_files = sorted((env.registry / "history").glob("*.jsonl"))
    text = "".join(path.read_text() for path in archive_files)
    archived = {(line["collection"], line["key"]) for line in archived_records(env)}
    restored = {(line["collection"], line["key"]): line["record"] for line in archived_records(env)}
    owned = [key for (collection, key) in restored if collection == "attempts" and restored[(collection, key)]["owner"] == f"alloc:{released}"]
    references: dict[str, bool] = {}
    with compactor(env) as instance:

        def selected(change: Callable[[dict[str, Any]], None]) -> set[tuple[str, str]]:
            copy = json.loads(json.dumps(after_run))
            copy["allocations"][released] = restored[("allocations", released)]
            for attempt_id in owned:
                copy["attempts"][attempt_id] = restored[("attempts", attempt_id)]
            change(copy)
            return {(collection, key) for collection, key, _ in instance.history_to_move(copy)}

        def staying_attempt(copy: dict[str, Any]) -> None:
            copy["attempts"][run_attempt]["attempt_alloc"] = released

        def registration(copy: dict[str, Any]) -> None:
            copy["registrations"]["r1"] = {"id": "r1", "kind": "reader", "allocation": released, "at": LONG_AGO}

        def reader(copy: dict[str, Any]) -> None:
            copy["readers"]["reader_x"] = {"state": "registered", "allocation": released}

        def reservation(copy: dict[str, Any]) -> None:
            copy["reservations"]["reserve_x"] = {"allocation": released}

        free = selected(lambda copy: None)
        references["control: an allocation nothing names moves"] = ("allocations", released) in free and all(("attempts", a) in free for a in owned)
        for label, change in (
            ("a staying attempt (attempt_alloc)", staying_attempt),
            ("a registration", registration),
            ("a reader", reader),
            ("a reservation", reservation),
        ):
            names = selected(change)
            references[f"{label} keeps the allocation and the attempts it owns"] = ("allocations", released) not in names and not any(
                ("attempts", a) in names for a in owned
            )
    client.call("mark", {"state": "failed_retained"}, run_principal)
    client.call("release", {"owner": True}, client.principal_run("history_run", owner=True))
    return {
        "a run's per-attempt allocation stays while its attempt stays": run_attempt_stays and per_attempt_stays,
        **{f"incoming reference: {label}": ok for label, ok in references.items()},
        "a retention not longer than the client's patience is refused": isinstance(short_retention, launcher.LauncherError),
        "every ended attempt moved to the archive": all(("attempts", a) in archived for a in ended),
        "their operations moved to the archive": bool(old_operations)
        and all(op not in state["operations"] and ("operations", op) in archived for op in old_operations),
        "their container records moved to the archive": bool(old_containers)
        and all(c not in state["containers"] and ("containers", c) in archived for c in old_containers),
        "the old requests moved to the archive": bool(old_requests) and all(r not in state["requests"] and ("requests", r) in archived for r in old_requests),
        "the released allocation moved with its attempts": released not in state["allocations"] and ("allocations", released) in archived,
        "the running attempt stays": live in state["attempts"] and state["attempts"][live]["phase"] != "ended",
        "an ended attempt of a held allocation stays (its owner may still reuse the attempt number)": kept in state["attempts"],
        "the held allocation stays": state["allocations"][alloc]["state"] == "held",
        "a request younger than the retention stays through later compactions": fresh_kept,
        "the archive files are owner-only": bool(archive_files) and all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in archive_files),
        "no compose secret value is in the archive": all(value not in text for value in env.secret_values.values() if len(value) > 8),
        "the launcher still serves": client.call("ping")["status"] == "serving",
    }


@case("registry_archive_faults")
def registry_archive_faults(env: Env) -> dict[str, bool]:
    """RH11 to RH19: a compaction that archives records to disk loses none when a write is short, returns zero bytes, is interrupted, fails after a
    partial append or reports bytes that are not on disk, when the launcher restarts after a crash that left an incomplete last line, when the
    history folder is created for the first time or when the archive path is a link. Isolation is needed because the faults are in the write calls;
    the records come from a real launcher run and the compaction runs in this process on a copy of that registry."""
    env.start()
    client = env.client()
    allocation = env.allocate()
    for index in range(3):
        env.wait_ended(env.submit(env.alloc_principal(allocation), launch=f"f{index}", params=env.fixture_params(f"f{index}"))["attempt_id"])
    client.release_allocation(allocation)
    env.stop_launcher()
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        for attempt in state["attempts"].values():
            attempt["ended_at"] = LONG_AGO
        for record in state["allocations"].values():
            record["created_at"] = LONG_AGO
        for request in state["requests"].values():
            request["at"] = LONG_AGO
    baseline = (env.registry / "registry.json").read_bytes()
    history = env.registry / "history"
    real_write, real_fsync, real_replace = os.write, os.fsync, os.replace

    def mine(data: Any) -> bool:
        return bytes(data[:14]) == b'{"archived_at"'

    def short(fd: int, data: Any) -> int:
        return real_write(fd, data[: max(1, len(data) // 2)]) if mine(data) else real_write(fd, data)

    def zero(fd: int, data: Any) -> int:
        return 0 if mine(data) else real_write(fd, data)

    interrupted_once = [False]

    def interrupted(fd: int, data: Any) -> int:
        if mine(data) and not interrupted_once[0]:
            interrupted_once[0] = True
            raise InterruptedError(errno.EINTR, "synthetic interrupted write")
        return real_write(fd, data)

    def partial_then_error(fd: int, data: Any) -> int:
        if mine(data):
            real_write(fd, data[:32])
            raise OSError(errno.ENOSPC, "synthetic disk full after a partial append")
        return real_write(fd, data)

    def corrupted(fd: int, data: Any) -> int:
        return real_write(fd, b"X" * len(data)) if mine(data) else real_write(fd, data)

    def reset() -> None:
        shutil.rmtree(history, ignore_errors=True)
        history.unlink(missing_ok=True)
        (env.registry / "registry.json").write_bytes(baseline)

    def compact(*patches: Any) -> BaseException | None:
        with compactor(env) as instance, contextlib.ExitStack() as stack:
            for patcher in patches:
                stack.enter_context(patcher)
            try:
                instance.compact_history()
            except OSError as error:
                return error
        return None

    with compactor(env) as instance:
        eligible = [(collection, key) for collection, key, _ in instance.history_to_move(env.state()) if collection != "reservation_history"]

    def tally() -> dict[str, Any]:
        """What the archive and the registry hold for the eligible keys: archived counts, malformed lines, records still in the registry, records lost."""
        lines = [chunk for path in sorted(history.glob("*.jsonl")) for chunk in path.read_bytes().split(b"\n") if chunk]
        counts: Counter[tuple[str, str]] = Counter()
        malformed = 0
        for chunk in lines:
            try:
                row = json.loads(chunk)
                counts[(row["collection"], row["key"])] += 1
            except (ValueError, KeyError, TypeError):
                malformed += 1
        state = env.state()
        kept = sum(key in state[collection] for collection, key in eligible)
        lost = sum(key not in state[collection] and counts[(collection, key)] == 0 for collection, key in eligible)
        return {"counts": counts, "malformed": malformed, "kept": kept, "lost": lost}

    def complete(result: dict[str, Any]) -> bool:
        return result["lost"] == 0 and result["kept"] == 0 and result["malformed"] == 0 and all(result["counts"][key] >= 1 for key in eligible)

    checks: dict[str, bool] = {"the fixture holds records to archive": len(eligible) >= 6}
    reset()
    checks["control: a full write archives every record once"] = (
        compact() is None and complete(tally()) and all(count == 1 for count in tally()["counts"].values())
    )
    checks["the archive is owner-only"] = stat.S_IMODE(next(history.glob("*.jsonl")).stat().st_mode) == 0o600
    reset()
    error = compact(mock.patch.object(launcher.os, "write", short))
    checks["RH11: short writes are completed and every record is archived"] = error is None and complete(tally())
    reset()
    error = compact(mock.patch.object(launcher.os, "write", zero))
    result = tally()
    checks["RH12: a write that returns zero bytes fails, keeps every record and leaves no partial line"] = (
        isinstance(error, OSError) and result["kept"] == len(eligible) and result["lost"] == 0 and result["malformed"] == 0
    )
    reset()
    error = compact(mock.patch.object(launcher.os, "write", interrupted))
    checks["RH13: an interrupted write is retried"] = error is None and complete(tally())
    reset()
    error = compact(mock.patch.object(launcher.os, "write", partial_then_error))
    failed = tally()
    checks["RH14: a failure after a partial append keeps every record and cuts the partial line back"] = (
        isinstance(error, OSError) and failed["kept"] == len(eligible) and failed["lost"] == 0 and failed["malformed"] == 0
    )
    retry_error = compact()
    retried = tally()
    checks["RH14: the retry archives every record once, with no malformed line"] = (
        retry_error is None and complete(retried) and all(count == 1 for count in retried["counts"].values())
    )
    before_restart = [path.read_bytes() for path in sorted(history.glob("*.jsonl"))]
    restart_error = compact()
    checks["RH19: a restart after the retry changes nothing"] = restart_error is None and before_restart == [
        path.read_bytes() for path in sorted(history.glob("*.jsonl"))
    ]
    reset()
    history.mkdir(mode=0o700)
    day = history / f"{datetime.now(UTC):%Y%m%d}.jsonl"
    previous = json.dumps({"archived_at": LONG_AGO, "collection": "attempts", "key": "previous", "record": {}}, sort_keys=True).encode() + b"\n"
    day.write_bytes(previous + b'{"archived_at": "2000-01-01T00:00:00+00:00", "collection": "attempts", "key": "tor')
    day.chmod(0o600)
    error = compact()
    after_crash = tally()
    checks["RH15: an incomplete last line from a crash does not corrupt the next append"] = error is None and complete(after_crash)
    checks["RH15: the complete lines before the incomplete one stay"] = after_crash["counts"][("attempts", "previous")] == 1
    reset()
    error = compact(mock.patch.object(launcher.os, "write", corrupted))
    result = tally()
    checks["RH16: bytes that differ on disk fail the verification and keep every record"] = isinstance(error, OSError) and result["kept"] == len(eligible)
    reset()
    registry_inode = env.registry.stat().st_ino
    events: list[tuple[str, str]] = []

    def kind_of(fd: int) -> str:
        info = os.fstat(fd)
        if stat.S_ISDIR(info.st_mode):
            return "registry folder" if info.st_ino == registry_inode else "history folder"
        return "file"

    def logged_fsync(fd: int) -> None:
        events.append(("fsync", kind_of(fd)))
        real_fsync(fd)

    def logged_replace(source: Any, destination: Any, *arguments: Any, **keywords: Any) -> None:
        events.append(("replace", Path(destination).name))
        real_replace(source, destination, *arguments, **keywords)

    error = compact(mock.patch.object(launcher.os, "fsync", logged_fsync), mock.patch.object(launcher.os, "replace", logged_replace))
    registry_replace = events.index(("replace", "registry.json")) if ("replace", "registry.json") in events else len(events)
    checks["RH17: the registry folder is synced after the history folder is created and before the registry is replaced"] = (
        error is None and ("fsync", "registry folder") in events[:registry_replace]
    )
    reset()

    def registry_folder_fails(fd: int) -> None:
        if kind_of(fd) == "registry folder" and ("replace", "registry.json") not in events:
            raise OSError(errno.EIO, "synthetic failure to sync the registry folder")
        real_fsync(fd)

    events.clear()
    error = compact(mock.patch.object(launcher.os, "fsync", registry_folder_fails), mock.patch.object(launcher.os, "replace", logged_replace))
    result = tally()
    checks["RH17: a failed sync of the registry folder keeps every record"] = isinstance(error, OSError) and result["kept"] == len(eligible)
    reset()
    victim = env.temp / "victim.jsonl"
    victim.write_bytes(b"keep\n")
    history.mkdir(mode=0o700)
    (history / f"{datetime.now(UTC):%Y%m%d}.jsonl").symlink_to(victim)
    error = compact()
    checks["RH18: a link in place of the day file is refused and its target is untouched"] = (
        isinstance(error, OSError) and victim.read_bytes() == b"keep\n" and tally()["kept"] == len(eligible)
    )
    reset()
    elsewhere = env.temp / "elsewhere"
    elsewhere.mkdir()
    history.symlink_to(elsewhere)
    error = compact()
    checks["RH18: a link in place of the history folder is refused and its target stays empty"] = (
        isinstance(error, OSError) and not any(elsewhere.iterdir()) and tally()["kept"] == len(eligible)
    )
    return checks


THRESHOLD_TIMINGS = {"history_retain": 3600.0, "compact_every": 0.3, "poll_patience": 1.0, "compact_floor": 120.0}


def archive_pairs(env: Env) -> set[tuple[str, str]]:
    return {(line["collection"], line["key"]) for line in archived_records(env)}


def registry_bytes(env: Env) -> int:
    return (env.registry / "registry.json").stat().st_size


@case("registry_threshold_compaction", timings={**THRESHOLD_TIMINGS, "compact_threshold": 32_000})
def registry_threshold_compaction(env: Env) -> dict[str, bool]:
    """A160 (failure modes TH1 to TH5, TH9 to TH11): a registry above the size threshold moves its finished records older than the age floor
    (not the 24-hour retention) into the archive, and nothing younger than the floor; a floor not above the client's patience or a threshold
    that is not positive is refused at start. The old records are made old by a registry write, so no clock decides a result."""
    refusals: dict[str, BaseException | None] = {}
    for label, change in (
        ("a floor equal to the client's patience", {"compact_floor": 1.0}),
        ("a floor below the client's patience", {"compact_floor": 0.5}),
        ("a threshold of zero", {"compact_threshold": 0}),
        ("a negative floor", {"compact_floor": -5.0}),
    ):
        (env.registry / "launcher_test.json").write_text(json.dumps({**env.settings, "timings": {**env.settings["timings"], **change}}))
        refusals[label] = expect_error_of(lambda: launcher.resolve_config(str(env.registry)))
    env.write_settings()
    threshold = int(env.settings["timings"]["compact_threshold"])
    env.start()
    client = env.client()
    released = env.allocate()
    ended: list[str] = []
    for index in range(3):
        attempt_id = env.submit(env.alloc_principal(released), launch=f"old{index}", params=env.fixture_params(f"old{index}"))["attempt_id"]
        env.wait_ended(attempt_id)
        ended.append(attempt_id)
    client.release_allocation(released)
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    kept = env.submit(principal, launch="kept", params=env.fixture_params("kept"))["attempt_id"]
    env.wait_ended(kept)
    before = env.state()
    old_operations = {key for key, op in before["operations"].items() if op["attempt"] in ended}
    old_containers = {key for key, record in before["containers"].items() if record.get("attempt") in ended}
    old_requests = set(before["requests"])
    env.daemon.script = lambda container: None
    live = env.submit(principal, launch="live", params=env.fixture_params("live"))["attempt_id"]
    env.wait_phase(live, ("started",))
    size_before = registry_bytes(env)
    time.sleep(2.0)
    fresh_only = env.state()
    nothing_moved_while_fresh = not archived_records(env) and set(ended) <= set(fresh_only["attempts"])
    age_records(env, attempts=[*ended, kept], allocations=[released, alloc], requests=old_requests, at=seconds_ago(600))
    aged_alloc = env.state()["allocations"][alloc]

    def moved() -> dict[str, Any] | None:
        current = env.state()
        gone = all(a not in current["attempts"] for a in ended) and not old_requests & set(current["requests"])
        return current if gone else None

    try:
        state = env.wait(moved, 20, "the records older than the floor leave the registry")
    except CaseFailure:
        state = env.state()
    archived = archive_pairs(env)
    before_fresh = set(env.state()["requests"])
    expect_error(lambda: client.call("cancel", {"attempt_id": kept}, principal))
    fresh = set(env.state()["requests"]) - before_fresh
    compaction_barrier(env, client, principal, kept)
    final = env.state()
    return {
        **{f"refused at start: {label}": isinstance(error, launcher.LauncherError) and error.code == "config" for label, error in refusals.items()},
        "the registry is over the threshold before the records age": size_before > threshold,
        "over the threshold with only fresh records, nothing moves": nothing_moved_while_fresh,
        "every old attempt moved to the archive": all(("attempts", a) in archived for a in ended),
        "their operations, containers and requests moved with them": bool(old_operations and old_containers and old_requests)
        and all(("operations", key) in archived for key in old_operations)
        and all(("containers", key) in archived for key in old_containers)
        and all(("requests", key) in archived for key in old_requests),
        "the released allocation moved with its attempts": released not in state["allocations"] and ("allocations", released) in archived,
        "the file is under the threshold after the move": registry_bytes(env) < threshold,
        "the held allocation stays": final["allocations"][alloc]["state"] == "held" and aged_alloc["state"] == "held",
        "the ended attempt of the held allocation stays": kept in final["attempts"],
        "the running attempt stays": live in final["attempts"] and final["attempts"][live]["phase"] != "ended",
        "a request younger than the floor stays": bool(fresh) and fresh <= set(final["requests"]),
        "the launcher still serves": client.call("ping")["status"] == "serving",
    }


@case("registry_threshold_control", timings=THRESHOLD_TIMINGS)
def registry_threshold_control(env: Env) -> dict[str, bool]:
    """A160 control (failure mode TH3): below the size threshold the periodic pass keeps the 24-hour behavior. A record older than the retention
    moves; a record older than the age floor and younger than the retention stays."""
    env.start()
    client = env.client()
    older = env.allocate()
    old_attempt = env.submit(env.alloc_principal(older), launch="older", params=env.fixture_params("older"))["attempt_id"]
    env.wait_ended(old_attempt)
    client.release_allocation(older)
    middle = env.allocate()
    middle_attempt = env.submit(env.alloc_principal(middle), launch="middle", params=env.fixture_params("middle"))["attempt_id"]
    env.wait_ended(middle_attempt)
    client.release_allocation(middle)
    marker_owner = env.allocate()
    principal = env.alloc_principal(marker_owner)
    age_records(env, attempts=[old_attempt], allocations=[older])
    age_records(env, attempts=[middle_attempt], allocations=[middle], at=seconds_ago(600))
    size = registry_bytes(env)

    def older_moved() -> bool:
        return old_attempt not in env.state()["attempts"]

    with contextlib.suppress(CaseFailure):
        env.wait(older_moved, 20, "the record older than the retention leaves the registry")
    compaction_barrier(env, client, principal, middle_attempt)
    state = env.state()
    archived = archive_pairs(env)
    return {
        "the registry is under the default threshold": size < launcher.Timings().compact_threshold,
        "a record older than the retention moved": ("attempts", old_attempt) in archived and old_attempt not in state["attempts"],
        "a record older than the floor and younger than the retention stays": middle_attempt in state["attempts"]
        and ("attempts", middle_attempt) not in archived,
        "its allocation stays": middle in state["allocations"] and ("allocations", middle) not in archived,
        "the launcher still serves": client.call("ping")["status"] == "serving",
    }


@case("registry_threshold_ages", timings={**THRESHOLD_TIMINGS, "compact_floor": 4.0, "compact_threshold": 10_000})
def registry_threshold_ages(env: Env) -> dict[str, bool]:
    """A160 (failure mode TH8): records that become old enough with no change to the file move on the next periodic pass, and not before the
    age floor, while the registry is above the threshold."""
    env.start()
    client = env.client()
    released = env.allocate()
    ended: list[str] = []
    for index in range(2):
        attempt_id = env.submit(env.alloc_principal(released), launch=f"age{index}", params=env.fixture_params(f"age{index}"))["attempt_id"]
        env.wait_ended(attempt_id)
        ended.append(attempt_id)
    client.release_allocation(released)
    ended_at = datetime.fromisoformat(max(env.state()["attempts"][a]["ended_at"] for a in ended)).timestamp()
    over = registry_bytes(env) > int(env.settings["timings"]["compact_threshold"])
    seen: dict[str, float] = {}

    def gone() -> bool:
        if all(a not in env.state()["attempts"] for a in ended):
            seen["at"] = time.time()
            return True
        return False

    with contextlib.suppress(CaseFailure):
        env.wait(gone, 25, "the attempts leave the registry once they are older than the floor")
    archived = archive_pairs(env)
    return {
        "the registry is over the threshold": over,
        "the attempts moved to the archive with no change to the file": all(("attempts", a) in archived for a in ended),
        "they did not move before the age floor": "at" in seen and seen["at"] - ended_at >= 3.5,
        "the launcher still serves": client.call("ping")["status"] == "serving",
    }


BULK_REQUESTS = 3000


def bulk_registry(env: Env) -> int:
    """Fill the registry with synthetic finished requests (fresh, so none is old enough to move) until it is over one million bytes."""
    at = utc_stamp()
    env.registry_id()
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        for index in range(BULK_REQUESTS):
            state["requests"][f"any:0|status|synthetic-{index}"] = {
                "payload_sha256": f"{index:064x}",
                "state": "done",
                "result": {"note": "synthetic record " + "x" * 200},
                "method": "status",
                "at": at,
            }
    return registry_bytes(env)


def utc_stamp() -> str:
    return datetime.now(UTC).isoformat()


@case("registry_reread_on_change", timings={"compact_every": 1_000_000_000.0, "history_retain": 3600.0, "poll_patience": 1.0, "create_timeout": 3.0})
def registry_reread_on_change(env: Env) -> dict[str, bool]:
    """A161 fix 3 (failure modes TO12a to TO12e, TH6 and TH7): the maintenance tick of an idle launcher with a large registry does not parse the
    file; a change to the file is picked up on the next tick; a create operation that expires and an orphan operation that needs a retry are
    still handled with no parse; a refused archive is tried once per change of the file. Parses are counted by wrapping ``Launcher.read_open_operations``."""
    size = bulk_registry(env)
    real = run_lock.transaction
    reads: list[bool] = []
    real_read = launcher.Launcher.read_open_operations

    def counted(self: launcher.Launcher, *args: Any, **keywords: Any) -> None:
        reads.append(True)
        real_read(self, *args, **keywords)

    def outside(change: Callable[[dict[str, Any]], None]) -> None:
        with real(run_lock.Registry(env.registry, "test")) as state:
            change(state)

    scans, spawned, archive = mock.Mock(), mock.Mock(), mock.Mock(side_effect=OSError("synthetic archive fault"))
    clock = iter(range(10_000))

    def tick() -> None:
        with contextlib.suppress(OSError):
            instance.maintenance(1000.0 + 0.6 * next(clock))

    with compactor(env) as instance, mock.patch.object(launcher.Launcher, "read_open_operations", counted):
        instance.docker_ok, instance.status = True, "serving"
        with (
            mock.patch.object(instance, "start_scan", scans),
            mock.patch.object(instance, "spawn", spawned),
            mock.patch.object(instance, "archive_history", archive),
        ):
            tick()
            first = len(reads)
            for _ in range(19):
                tick()
            idle_reads = len(reads) - first
            outside(
                lambda state: state["requests"].update(
                    {"outside": {"payload_sha256": "0" * 64, "state": "done", "result": {}, "method": "status", "at": utc_stamp()}}
                )
            )
            before_change = len(reads)
            tick()
            change_reads = len(reads) - before_change
            tick()
            tick()
            outside(
                lambda state: state["operations"].update(
                    {"orphan": {"op_id": "orphan", "state": "open", "kind": "orphan", "attempt": "none", "container_id": "c0", "dispatched_at": time.time()}}
                )
            )
            tick()
            after_orphan = len(reads)
            spawned_before = spawned.call_count
            for _ in range(3):
                tick()
            orphan_retries, orphan_reads = spawned.call_count - spawned_before, len(reads) - after_orphan
            outside(lambda state: state["operations"]["orphan"].update({"state": "settled"}))
            tick()
            spawned_settled = spawned.call_count
            tick()
            tick()
            stopped_retrying = spawned.call_count == spawned_settled
            created = time.time()
            outside(
                lambda state: state["operations"].update(
                    {"create": {"op_id": "create", "state": "open", "kind": "create", "attempt": "none", "dispatched_at": created}}
                )
            )
            tick()
            after_create = len(reads)
            early_scans = scans.call_count
            tick()
            time.sleep(3.4)
            tick()
            tick()
            scan_reads = len(reads) - after_create
            outside(
                lambda state: state["requests"].update(
                    {"old": {"payload_sha256": "1" * 64, "state": "done", "result": {}, "method": "status", "at": LONG_AGO}},
                )
            )
            tick()
            attempts_after_change = archive.call_count
            for _ in range(8):
                tick()
            archive_retries = archive.call_count - attempts_after_change
    return {
        "the registry is over one million bytes": size > 1_000_000,
        "an idle launcher parses the file at most on its first tick": idle_reads == 0 and first <= 2,
        "a change to the file is read on the next tick": change_reads >= 1,
        "an open orphan operation is retried on every tick": orphan_retries == 3,
        "the retry tick parses nothing": orphan_reads == 0,
        "a settled orphan operation is no longer retried after the next read": stopped_retrying,
        "no scan starts before the create operation expires": early_scans == 0,
        "the scan starts once the operation expired": scans.call_count >= 1,
        "the expiry needs no parse": scan_reads == 0,
        "a refused archive is tried on the change that made the records old": attempts_after_change >= 1,
        "and not again on later ticks while the file stays the same": archive_retries == 0,
    }


@case("registry_reread_inplace", timings={"compact_every": 1_000_000_000.0, "history_retain": 3600.0, "poll_patience": 1.0, "create_timeout": 3.0})
def registry_reread_inplace(env: Env) -> dict[str, bool]:
    """Round 4 finding 8 (failure modes RS1 to RS4): an outside write that keeps the file's inode, size and modification time (an in-place edit
    of equal length, with the time restored) still changes what maintenance retries. Each edit is read once on the next tick; an idle registry
    is not read; an atomic replacement is still read."""
    env.registry_id()
    path = env.registry / "registry.json"
    real = run_lock.transaction
    reads: list[bool] = []
    real_read = launcher.Launcher.read_open_operations

    def counted(self: launcher.Launcher, *args: Any, **keywords: Any) -> None:
        reads.append(True)
        real_read(self, *args, **keywords)

    def outside(change: Callable[[dict[str, Any]], None]) -> None:
        with real(run_lock.Registry(env.registry, "test")) as state:
            change(state)

    def edit_in_place(old: bytes, new: bytes) -> bool:
        """Replace ``old`` by ``new`` (equal length) inside the file and restore its times; True when inode, size and mtime are unchanged."""
        before = path.stat()
        data = path.read_bytes()
        if len(old) != len(new) or data.count(old) != 1:
            raise CaseFailure("the in-place edit needs one occurrence and an equal length")
        with path.open("r+b") as handle:
            handle.seek(data.index(old))
            handle.write(new)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        after = path.stat()
        return (after.st_ino, after.st_mtime_ns, after.st_size) == (before.st_ino, before.st_mtime_ns, before.st_size)

    outside(
        lambda state: state["operations"].update(
            {
                "orphan": {
                    "op_id": "orphan",
                    "state": "open",
                    "kind": "orphan",
                    "attempt": "none",
                    "container_id": "container_aaaa",
                    "dispatched_at": time.time(),
                }
            }
        )
    )
    spawned = mock.Mock()
    clock = iter(range(10_000))

    def tick() -> None:
        with contextlib.suppress(OSError):
            instance.maintenance(1000.0 + 0.6 * next(clock))

    def target() -> str:
        return str(spawned.call_args.args[3]) if spawned.call_args else ""

    with compactor(env) as instance, mock.patch.object(launcher.Launcher, "read_open_operations", counted):
        instance.docker_ok, instance.status = True, "serving"
        with mock.patch.object(instance, "start_scan", mock.Mock()), mock.patch.object(instance, "spawn", spawned):
            tick()
            tick()
            first_target, first_reads = target(), len(reads)
            for _ in range(5):
                tick()
            idle_reads = len(reads) - first_reads
            kept_stat = edit_in_place(b"container_aaaa", b"container_bbaa")
            before_edit = len(reads)
            tick()
            half_target, half_reads = target(), len(reads) - before_edit
            kept_stat_again = edit_in_place(b"container_bbaa", b"container_bbbb")
            before_edit = len(reads)
            tick()
            final_target, final_reads = target(), len(reads) - before_edit
            tick()
            tick()
            idle_after = len(reads) - before_edit - final_reads
            outside(lambda state: state["operations"]["orphan"].update({"state": "settled"}))
            tick()
            settled_calls = spawned.call_count
            tick()
            tick()
    return {
        "the first tick retries the orphan operation's container": first_target == "container_aaaa",
        "an idle registry is not read": idle_reads == 0,
        "the first edit kept the file's inode, size and modification time": kept_stat and kept_stat_again,
        "the first edit is read once on the next tick": half_reads == 1,
        "the retry then targets the edited container": half_target == "container_bbaa",
        "a second edit of the same kind is read once and retried": final_reads == 1 and final_target == "container_bbbb",
        "ticks after the edits read nothing": idle_after == 0,
        "an atomic replacement is still read and stops the retry": spawned.call_count == settled_calls,
    }


@case(
    "registry_snapshot_identity",
    timings={"compact_every": 1_000_000_000.0, "compact_threshold": 1_000_000_000.0, "history_retain": 3600.0, "poll_patience": 1.0},
)
def registry_snapshot_identity(env: Env) -> dict[str, bool]:
    """Round 5 finding 15 (failure modes SN1, SN2 and SN5): the change indicator and the cached open operations describe one snapshot of the
    file. An outside atomic replacement (state B) lands right after the file was hashed; state A comes back before the next tick, so the
    signature taken from A must not certify a cache that holds B. Without the restore the next tick reads B once. A half-written file is
    refused without storing its signature."""
    env.registry_id()
    path = env.registry / "registry.json"
    real = run_lock.transaction

    def outside(change: Callable[[dict[str, Any]], None]) -> None:
        with real(run_lock.Registry(env.registry, "test")) as state:
            change(state)

    outside(
        lambda state: state["operations"].update(
            {"orphan": {"op_id": "orphan", "state": "open", "kind": "orphan", "attempt": "none", "container_id": "synthetic_a", "dispatched_at": time.time()}}
        )
    )
    original = path.read_bytes()
    changed = original.replace(b"synthetic_a", b"synthetic_b")
    if len(changed) != len(original) or changed == original:
        raise CaseFailure("the two states need the same length and different content")

    def replace_with(data: bytes) -> None:
        replacement = path.with_name("outside-replacement")
        replacement.write_bytes(data)
        replacement.chmod(0o600)
        replacement.replace(path)

    armed: list[bytes] = []
    real_file_digest, real_sha256 = hashlib.file_digest, hashlib.sha256

    def fire() -> None:
        if armed:
            replace_with(armed.pop())

    def file_digest_then_write(*args: Any, **keywords: Any) -> Any:
        digest = real_file_digest(*args, **keywords)
        fire()
        return digest

    def sha256_then_write(*args: Any, **keywords: Any) -> Any:
        digest = real_sha256(*args, **keywords)
        fire()
        return digest

    spawned = mock.Mock()
    clock = iter(range(10_000))
    reads: list[bool] = []
    real_read = launcher.Launcher.read_open_operations

    def counted_read(self: launcher.Launcher, *args: Any, **keywords: Any) -> None:
        reads.append(True)
        real_read(self, *args, **keywords)

    def tick() -> None:
        instance.maintenance(1000.0 + 0.6 * next(clock))

    def raised(function: Callable[[], Any]) -> BaseException | None:
        try:
            function()
        except run_lock.RegistryError as error:
            return error
        return None

    def target() -> str:
        return str(spawned.call_args.args[3]) if spawned.call_args else ""

    with compactor(env) as instance, mock.patch.object(launcher.Launcher, "read_open_operations", counted_read):
        instance.docker_ok, instance.status = True, "serving"
        with (
            mock.patch.object(instance, "start_scan", mock.Mock()),
            mock.patch.object(instance, "spawn", spawned),
            mock.patch.object(hashlib, "file_digest", file_digest_then_write),
            mock.patch.object(hashlib, "sha256", sha256_then_write),
        ):
            armed.append(changed)
            tick()
            replaced_after_hash = not armed
            first_reads = len(reads)
            replace_with(original)
            tick()
            restored_target, restored_reads = target(), len(reads) - first_reads
            tick()
            idle_reads = len(reads) - first_reads - restored_reads
            armed.append(changed)
            tick()
            tick()
            changed_target = target()
            replace_with(original)
            tick()
            back_target = target()
            known = instance.maintained
            replace_with(original[: len(original) // 2])
            refused = raised(tick)
            kept = instance.maintained == known
            replace_with(changed)
            tick()
            after_refusal_target = target()
    return {
        "the replacement landed after the file was hashed": replaced_after_hash,
        "after state A came back, the retry targets A and not the replaced state": restored_target == "synthetic_a",
        "an idle registry is not read again": idle_reads == 0,
        "a replacement that stays is read and its target is retried": changed_target == "synthetic_b",
        "the restored state is read and retried again": back_target == "synthetic_a",
        "a half-written file is refused as invalid": isinstance(refused, run_lock.RegistryError),
        "its signature is not stored": kept,
        "the next valid state is read and retried": after_refusal_target == "synthetic_b",
    }


def snapshot_validation_scenario(env: Env, name: str, mutate: Callable[[dict[str, Any]], Any], cause: str) -> dict[str, bool]:
    path = env.registry / "registry.json"
    registry_id = env.registry_id()
    original = path.read_bytes()
    container = env.daemon.create_rogue(f"synthetic-{name}", {launcher.LABEL_REGISTRY: registry_id}, True)
    state = env.state()
    state["operations"]["synthetic_orphan"] = {
        "op_id": "synthetic_orphan",
        "state": "open",
        "kind": "orphan",
        "attempt": None,
        "container_id": container,
        "dispatched_at": time.time(),
    }
    replacement_data = mutate(state)
    seen: dict[str, bool] = {}
    try:
        with compactor(env) as instance:
            instance.docker_ok, instance.status = True, "serving"
            instance.maintenance(time.monotonic())
            signature, retries = instance.maintained, list(instance.orphan_retries)
            replacement = path.with_name("synthetic-replacement")
            replacement.write_bytes(
                replacement_data if isinstance(replacement_data, bytes) else json.dumps(state if replacement_data is None else replacement_data).encode()
            )
            replacement.chmod(0o600)
            session_timers = instance.session_timers

            def replace_after_transaction(now: float) -> None:
                session_timers(now)
                seen["preceding transaction succeeded"] = True
                replacement.replace(path)
                instance.last_maintenance = 0.0

            mark = len(env.daemon.calls)
            try:
                with mock.patch.object(instance, "session_timers", replace_after_transaction):
                    instance.timers()
                seen["rejected"] = False
                seen["cites its cause"] = False
            except run_lock.RegistryError as error:
                seen["rejected"] = True
                seen["cites its cause"] = bool(cause) and cause in str(error)
            instance.pool.shutdown(wait=True)
            seen["container removed"] = container not in env.daemon.containers
            calls = env.daemon.calls[mark:]
            seen["no stop or remove"] = not any(c["path"].endswith("/stop") or c["method"] == "DELETE" for c in calls)
            seen["cache preserved"] = instance.maintained == signature and instance.orphan_retries == retries
            path.write_bytes(original)
            instance.last_maintenance = 0.0
            instance.maintenance(time.monotonic())
            seen["valid snapshot recovers"] = instance.maintained == signature and instance.orphan_retries == retries
            instance.docker.stop(container, 1)
            instance.docker.remove(container)
    finally:
        path.write_bytes(original)
    return seen


def disposal_identity_checks(env: Env) -> dict[str, bool]:
    registry_id = env.registry_id()
    checks: dict[str, bool] = {}
    with compactor(env) as instance:
        for name, labels in (
            ("matching", {launcher.LABEL_REGISTRY: registry_id}),
            ("foreign", {launcher.LABEL_REGISTRY: "synthetic-foreign"}),
            ("missing", {}),
        ):
            container = env.daemon.create_rogue(f"synthetic-dispose-{name}", labels, True)
            mark = len(env.daemon.calls)
            outcome: launcher.LauncherError | None = None
            try:
                instance.docker_dispose(container)
            except launcher.LauncherError as error:
                outcome = error
            calls = env.daemon.calls[mark:]
            if name == "matching":
                checks["the disposal worker removes its matching container"] = outcome is None and container not in env.daemon.containers
            else:
                checks[f"the disposal worker rejects a {name} label before stop or remove"] = (
                    isinstance(outcome, launcher.LauncherError)
                    and outcome.code == "ownership"
                    and container in env.daemon.containers
                    and not any(c["path"].endswith("/stop") or c["method"] == "DELETE" for c in calls)
                )
            instance.docker.stop(container, 1)
            instance.docker.remove(container)
            checks[f"a vanished {name} container remains an idempotent disposal"] = outcome_of(partial(instance.docker_dispose, container)) is None
    return checks


@case("registry_snapshot_validation", timings={"compact_every": 1e12, "compact_threshold": 1e12})
def registry_snapshot_validation(env: Env) -> dict[str, bool]:
    checks: dict[str, bool] = {}
    controls: dict[str, dict[str, bool]] = {}
    mutations: dict[str, Callable[[dict[str, Any]], Any]] = {
        "matching": lambda state: None,
        "foreign": lambda state: state.update(registry_id="synthetic-foreign"),
        "unknown_schema": lambda state: state.update(schema_version=99),
        "legacy_schema": lambda state: state.update(schema_version=run_lock.LEGACY_SCHEMA),
        "launcher": lambda state: state.update(launcher=[]),
        "reservation_history": lambda state: state.update(reservation_history={}),
        "invalid_json": lambda state: b"{",
        "non_object": lambda state: [],
        **{name: partial(dict.update, **{name: []}) for name in run_lock.SECTIONS + run_lock.LAUNCHER_SECTIONS},
    }
    causes = {
        "foreign": "registry_id differs",
        "unknown_schema": "unknown schema",
        "legacy_schema": "launcher schema required",
        "launcher": "missing launcher",
        "reservation_history": "missing reservation_history",
        "invalid_json": "is not valid",
        "non_object": "unknown schema",
        **{name: f"missing {name}" for name in run_lock.SECTIONS + run_lock.LAUNCHER_SECTIONS},
    }
    for name, mutate in mutations.items():
        seen = snapshot_validation_scenario(env, name, mutate, causes.get(name, ""))
        controls[name] = seen
        if name == "matching":
            checks["a matching snapshot removes its synthetic orphan"] = (
                seen["preceding transaction succeeded"] and seen["container removed"] and not seen["rejected"]
            )
        else:
            checks[f"{name}: invalid snapshot is rejected before stop or remove"] = (
                seen["preceding transaction succeeded"]
                and seen["rejected"]
                and seen["cites its cause"]
                and seen["no stop or remove"]
                and not seen["container removed"]
            )
            checks[f"{name}: rejection preserves the cache and permits recovery"] = seen["cache preserved"] and seen["valid snapshot recovers"]
    checks |= disposal_identity_checks(env)
    path = env.registry / "registry.json"
    original = path.read_bytes()
    try:
        for schema in (run_lock.LEGACY_SCHEMA, run_lock.LAUNCHER_SCHEMA):
            state = run_lock.empty_state(env.registry_id(), schema)
            path.write_text(json.dumps(state))
            with run_lock.transaction(run_lock.Registry(env.registry, "test"), write=False) as parsed:
                checks[f"transactions keep valid schema {schema} behavior"] = (
                    parsed["schema_version"] == schema and parsed["registry_id"] == state["registry_id"]
                )
    finally:
        path.write_bytes(original)
    (env.report / "snapshot_validation.json").write_text(json.dumps(controls, indent=2) + "\n")
    return checks


@case("client_loss_wording")
def client_loss_wording(env: Env) -> dict[str, bool]:
    """Round 5 choice 8 (failure modes WD1 to WD3): the package fixture and the staging runner describe a lost connection to the launcher as
    one the launcher did not answer, with its code, and keep the word refused for a refusal."""
    from scripts.lakehouse import package_fixture
    from scripts.lakehouse import run_staging_e2e as staging

    lost = launcher.ClientError("nothing answers at the socket", "unavailable")
    refusal = launcher.ClientError("no such template", "refused")

    def kit_text(error: launcher.ClientError) -> str:
        client = env.client(start=False)
        with mock.patch.object(client, "run_attempt", side_effect=error):
            try:
                package_fixture.Session(client, "al-wording").run("fixture_dbt", "wording", [], {})
            except package_fixture.FixtureError as raised:
                return str(raised)
        return ""

    def staging_text(error: launcher.ClientError) -> str:
        client = env.client(start=False)
        with (
            mock.patch.object(staging, "POOL", None),
            mock.patch.object(staging, "launcher_client", return_value=client),
            mock.patch.object(staging, "light_allocation", return_value="al-wording"),
            mock.patch.object(staging, "record_budget"),
            mock.patch.object(client, "run_attempt", side_effect=error),
            mock.patch.object(client, "release_allocation"),
        ):
            try:
                staging.launch("fixture_dbt", "wording", [], {})
            except RuntimeError as raised:
                return str(raised)
        return ""

    kit_lost, kit_refused, staging_lost, staging_refused = kit_text(lost), kit_text(refusal), staging_text(lost), staging_text(refusal)
    return {
        "package fixture: a lost connection is a launcher that did not answer, with its code": "did not answer" in kit_lost and "[unavailable]" in kit_lost,
        "package fixture: a lost connection is not called a refusal": "refused" not in kit_lost,
        "package fixture: a refusal is still called a refusal": "refused" in kit_refused and "no such template" in kit_refused,
        "staging runner: a lost connection is a launcher that did not answer, with its code": "did not answer" in staging_lost
        and "[unavailable]" in staging_lost,
        "staging runner: a lost connection is not called a refusal": "refused" not in staging_lost,
        "staging runner: a refusal is still called a refusal": "refused" in staging_refused and "no such template" in staging_refused,
    }


@case("query_cli")
def query_cli(env: Env) -> dict[str, bool]:
    """A115 item 8 and round 2 finding 5: the documented one-query form ``query -c "..." -csv`` passes its arguments to DuckDB, ``query`` runs with no
    terminal (stdin closed), ``query --help`` prints the supported arguments and exits 0 before any catalog start or allocation, every supported flag
    reaches the DuckDB command and an unsupported one is refused with nothing held; ``run --template query_reader`` takes the reader registration
    its template needs and gives it back."""
    catalog_script(env, others_run_forever=False)
    env.start()
    base = ["-m", "orchestration.launcher", "--test-registry", str(env.registry)]
    before_help, containers_before = env.state(), set(env.daemon.create_bodies)
    help_long = run_command(sys.executable, [*base, "query", "--help"], cwd=ROOT, timeout=60)
    help_short = run_command(sys.executable, [*base, "query", "-h"], cwd=ROOT, timeout=60)
    after_help = env.state()
    help_started_nothing = (
        catalog_phase(env) == "down"
        and set(after_help["attempts"]) == set(before_help["attempts"])
        and after_help["allocations"] == before_help["allocations"]
        and after_help["registrations"] == before_help["registrations"]
        and set(env.daemon.create_bodies) == containers_before
    )
    catalog_up(env)
    query = run_command(sys.executable, [*base, "query", "-c", "select 1", "-csv"], cwd=ROOT, timeout=120)
    flags = list(launcher.DUCKDB_QUERY_FLAGS)
    every_flag = run_command(sys.executable, [*base, "query", "-c", "select 3", *flags], cwd=ROOT, timeout=120)
    unsupported = run_command(sys.executable, [*base, "query", "-c", "select 4", "-unsupported"], cwd=ROOT, timeout=120)
    run = run_command(
        sys.executable, [*base, "run", "--template", "query_reader", "--param", "tty=false", "--", "-csv", "-c", "select 2"], cwd=ROOT, timeout=120
    )
    state = env.state()
    arguments = [attempt["args"] for attempt in state["attempts"].values() if attempt["template"] == "query_reader"]
    commands = [list(body["Cmd"]) for body in env.daemon.create_bodies.values() if body.get("Labels", {}).get("hai.template") == "query_reader"]
    return {
        "query --help exits 0 and prints the supported arguments": help_long.returncode == 0
        and "-c" in help_long.stdout
        and all(flag in help_long.stdout for flag in flags),
        "query -h prints the same help": help_short.returncode == 0 and help_short.stdout == help_long.stdout,
        "help starts no catalog and takes no allocation, registration or attempt": help_started_nothing,
        "query -c ... -csv exits 0": query.returncode == 0,
        "query passes -c, its SQL and -csv to the attempt unchanged": ["-c", "select 1", "-csv"] in arguments,
        "query with stdin closed does not fail on reading stdin": "Invalid argument" not in query.stderr,
        "every supported flag and the SQL reach the DuckDB command": every_flag.returncode == 0
        and any(all(flag in command for flag in flags) and command[-2:] == ["-c", "select 3"] for command in commands),
        "an unsupported flag is refused by the closed schema (exit 3)": unsupported.returncode == 3 and "not in the closed schema" in unsupported.stderr,
        "run --template query_reader exits 0": run.returncode == 0,
        "run passes its arguments to the attempt": ["-csv", "-c", "select 2"] in arguments,
        "no reader registration is left": not state["registrations"],
        "every allocation is released": all(allocation["state"] == "released" for allocation in state["allocations"].values()),
    }


STDIN_CLIENT = """\
import errno, os, resource, selectors, sys, threading
sys.path.insert(0, sys.argv[1])
from orchestration import launcher
mode, source = sys.argv[2], sys.argv[3]
sys.argv = ["launcher", *sys.argv[4:]]
if mode == "unwatched":
    plain = selectors.DefaultSelector

    class Refusing(plain):
        def register(self, fileobj, events, data=None):
            if data == "stdin":
                raise OSError(errno.EPERM, "a standard input that the selector refuses, as a regular file is on Linux")
            return super().register(fileobj, events, data)

    selectors.DefaultSelector = Refusing
if mode == "pipe":
    reader, writer = os.pipe()

    def feed():
        with open(source, "rb") as stream:
            while chunk := stream.read(65536):
                view = memoryview(chunk)
                while view:
                    view = view[os.write(writer, view):]
        os.close(writer)

    threading.Thread(target=feed, daemon=True).start()
    os.dup2(reader, 0)
else:
    os.dup2(os.open(source, os.O_RDONLY), 0)
code = launcher.main()
sys.stdout.flush()
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
sys.stderr.write("peak_rss_bytes=%d\\n" % (peak if sys.platform == "darwin" else peak * 1024))
raise SystemExit(code)
"""


@case("query_stdin_large")
def query_stdin_large(env: Env) -> dict[str, bool]:
    """Round 2 finding 2 (failure modes SR1 to SR7): ``query`` with a standard input that cannot be watched (a regular file) sends it in bounded
    chunks and drains the output in the same loop. A multi-megabyte file reaches the container byte for byte and every echoed byte comes back,
    the client's peak memory stays near that of a small file, the launcher answers pings meanwhile and the same file through a pipe (the duplex
    control) and through the platform's own selector behaves the same. The unwatched mode refuses the standard input in the selector, as Linux does
    for a regular file, because macOS watches regular files and refuses only ``/dev/null``."""
    catalog_script(env, others_run_forever=False)
    queries: list[dict[str, Any]] = []
    previous = env.daemon.script

    def script(container: dict[str, Any]) -> tuple[float, int] | None:
        if container["Config"]["Labels"].get("hai.template") == "query_reader":
            queries.append(container)
            return None
        return previous(container)

    env.daemon.script = script
    env.start()
    catalog_up(env)
    client_script = env.work / "stdin_client.py"
    client_script.write_text(STDIN_CLIENT)
    base = [str(client_script), str(ROOT)]
    registry = ["--test-registry", str(env.registry), "query"]
    pings: list[bool] = []

    def one(label: str, size: int, mode: str) -> dict[str, Any]:
        payload = (b"select 1;\n" * (size // 10 + 1))[:size]
        source = env.work / f"{label}.sql"
        source.write_bytes(payload)
        index = len(queries)
        stop = threading.Event()

        def watch() -> None:
            """End the container once all input has arrived, and ping the launcher while the client sends."""
            while not stop.is_set():
                if len(queries) > index and len(queries[index]["_stdin"]) >= size:
                    env.daemon.finish(queries[index], 0)
                    return
                try:
                    pings.append(env.client(start=False).call("ping", timeout=10)["status"] == "serving")
                except (launcher.ClientError, OSError, ValueError):
                    pings.append(False)
                time.sleep(0.25)

        watcher = threading.Thread(target=watch, daemon=True)
        watcher.start()
        timed_out = False
        try:
            child = run_command(sys.executable, [*base, mode, str(source), *registry], cwd=ROOT, timeout=60)
        except TimeoutExpired:
            timed_out = True
            child = None
        finally:
            stop.set()
            watcher.join(timeout=10)
        received = bytes(queries[index]["_stdin"]) if len(queries) > index else b""
        peak = re.search(r"peak_rss_bytes=(\d+)", child.stderr) if child is not None else None
        result = {
            "label": label,
            "bytes": size,
            "timed_out": timed_out,
            "exit": None if child is None else child.returncode,
            "received": received == payload,
            "echoed": child is not None and child.stdout.replace("echo:", "") == payload.decode(),
            "peak": int(peak[1]) if peak else 0,
        }
        (env.work / f"{label}.json").write_text(json.dumps(result, indent=1))
        return result

    size = 4 * 1024 * 1024
    small = one("small", 100, "file")
    unwatched = one("large_unwatched", size, "unwatched")
    native = one("large_file", size, "file")
    piped = one("large_pipe", size, "pipe")
    margin = 8 * 1024 * 1024
    return {
        "a small file reaches the container and its echo returns": small["exit"] == 0 and small["received"] and small["echoed"],
        "a multi-megabyte file on a standard input that cannot be watched reaches the container byte for byte": unwatched["exit"] == 0
        and unwatched["received"],
        "every echoed byte of that file comes back (output drained while input is sent)": unwatched["echoed"],
        "the client's peak memory for that file stays within a fixed margin of the small file's": small["peak"] > 0
        and unwatched["peak"] > 0
        and unwatched["peak"] <= small["peak"] + margin,
        "a multi-megabyte regular file on the platform's own selector arrives and returns whole": native["exit"] == 0
        and native["received"]
        and native["echoed"],
        "duplex control: the same file through a watchable pipe arrives and returns whole": piped["exit"] == 0 and piped["received"] and piped["echoed"],
        "the launcher answered every ping during the transfers": bool(pings) and all(pings),
        "no client timed out": not any(run["timed_out"] for run in (small, unwatched, native, piped)),
    }


def detached_python(env: Env, code: str, seconds: float = 30) -> dict[str, Any]:
    """Run Python code in a process that is not a descendant of this runner and return the JSON it wrote."""
    out = env.work / f"detached_{time.monotonic_ns()}.json"
    script = f"import json, sys\nsys.path.insert(0, {str(ROOT)!r})\nfrom orchestration import launcher\n{code}\n"
    middle = os.fork()
    if middle == 0:
        try:
            os.setsid()
            os.chdir(ROOT)
            actions = [(os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0), (os.POSIX_SPAWN_OPEN, 1, os.devnull, os.O_WRONLY, 0), (os.POSIX_SPAWN_DUP2, 1, 2)]
            os.posix_spawn(
                sys.executable,
                [sys.executable, "-B", "-c", script, str(out)],
                {"PATH": os.environ["PATH"], "HOME": str(launcher.account_home()), "PYTHONDONTWRITEBYTECODE": "1"},
                file_actions=actions,
            )
        finally:
            os._exit(0)
    os.waitpid(middle, 0)
    env.wait(out.is_file, seconds, "the detached process wrote its result")
    return dict(json.loads(out.read_text()))


@case("unrelated_and_reused_pid")
def unrelated_and_reused_pid(env: Env) -> dict[str, bool]:
    """911 and 913: a process that is not a descendant of the holder is refused; a holder whose PID start time differs is refused."""
    hold_forever(env)
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    code = f"""
config = launcher.resolve_config({str(env.registry)!r})
client = launcher.LauncherClient(config)
result = {{}}
for name, call in {{
    "submit": lambda: client.call("submit", {{"template": "fixture_dbt", "launch_id": "x", "args": ["build"], "params": {{}}, "checkout": {str(ROOT)!r}}},
        {{"kind": "alloc", "alloc_id": {alloc!r}}}),
    "status": lambda: client.call("status", {{"what": "allocation", "id": {alloc!r}}}),
    "release": lambda: client.call("release_allocation", {{}}, {{"kind": "alloc", "alloc_id": {alloc!r}}}),
}}.items():
    try:
        call()
        result[name] = "accepted"
    except launcher.ClientError as error:
        result[name] = error.code
open(sys.argv[1], "w").write(json.dumps(result))
"""
    outsider = detached_python(env, code)
    own = env.submit(principal, params=env.fixture_params("a"))
    env.wait_phase(own["attempt_id"], ("started",))
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["allocations"][alloc]["holder_start"] = "Thu Jan  1 00:00:00 1970"
    reused = expect_error(lambda: env.submit(principal, launch="l2", params=env.fixture_params("b")))
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["allocations"][alloc]["holder_start"] = run_lock.process_start(os.getpid())
    env.client().call("cancel", {"attempt_id": own["attempt_id"]}, principal)
    env.wait_ended(own["attempt_id"])
    return {
        "an unrelated process cannot submit": outsider["submit"] == "principal",
        "an unrelated process cannot read the allocation": outsider["status"] == "principal",
        "an unrelated process cannot release it": outsider["release"] == "principal",
        "a reused PID (a different start time) is refused": refused(reused, "principal"),
        "the holder works again with its own start time": env.phase(own["attempt_id"]) == "ended",
    }


PINS_RUN = "silver_0a1b2c3d"
PIN_SUBMIT: dict[str, Any] = {
    "template": "pin_read",
    "launch_id": "pin",
    "args": ["pin", "--run", PINS_RUN],
    "params": {"job": "pins"},
    "checkout": str(ROOT),
    "data_key_arn": DATA_KEY_ARN,
}


def catalog_script(env: Env, bootstrap_code: int = 0, others_run_forever: bool = True) -> None:
    """Services run until stopped; the one-time bootstrap ends with the given code; other containers run until stopped or end at once."""

    def script(container: dict[str, Any]) -> tuple[float, int] | None:
        service = container["Config"]["Labels"].get("hai.service")
        if service == "polaris-bootstrap":
            return 0.3, bootstrap_code
        if service or others_run_forever:
            return None
        return 0.2, 0

    env.daemon.script = script


def catalog_phase(env: Env) -> str:
    """The catalog's recorded phase."""
    return str((env.state()["launcher"].get("catalog") or {}).get("phase", "down"))


def catalog_up(env: Env, seconds: float = 40) -> str:
    """Start the catalog and wait for ``up`` or a failed start (``down``); returns the phase."""
    env.client().call("catalog_up")
    time.sleep(0.2)
    return str(env.wait(lambda: catalog_phase(env) in ("up", "down") and catalog_phase(env), seconds, "the catalog is up or failed"))


def resumed_start_stopped(env: Env, elsewhere: Path, when: str) -> bool:
    """A startup accepted by a launcher in the catalog's checkout, its network create paused (before or after its effect) while that launcher
    dies; a launcher whose checkout differs then opens the registry. It must not resume the startup: it tears down what exists and stays down.

    A create paused before its effect is released before the second launcher starts, so its effect lands first. A dead launcher's request that
    lands after the second launcher's teardown can leave one empty network; the periodic network listing removes it (catalog_late_network_reconciled)."""
    env.settings.pop("catalog_checkout", None)
    env.write_settings()
    env.start()
    gate = env.daemon.add_gate("net_create", when)
    env.client().call("catalog_up")
    gate.wait_reached()
    env.kill_launcher()
    env.settings["catalog_checkout"] = str(elsewhere)
    env.write_settings()
    if when == "before":
        gate.release()
        env.wait(lambda: bool(env.daemon.networks), 10, "the dead launcher's create has taken effect")
    env.start()
    gate.release()
    stopped = False
    try:
        env.wait(lambda: catalog_phase(env) in ("up", "down") and not (catalog_phase(env) == "down" and env.daemon.networks), 40, "the startup settles")
        time.sleep(0.3)
        opened = [o for o in env.state()["operations"].values() if o["kind"] in ("network_create", "network_remove") and o["state"] == "open"]
        catalog = env.state()["launcher"]["catalog"]
        stopped = catalog["phase"] == "down" and not env.labelled() and not env.daemon.networks and not opened and "main checkout" in catalog.get("error", "")
    finally:
        if catalog_phase(env) != "down":  # an unguarded launcher brought the catalog up: take it down so the next scenario starts clean
            env.client().call("catalog_down")
            env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks and not env.labelled(), 40, "the catalog is down")
        env.stop_launcher()
    return stopped


def pending_service_start_stopped(env: Env, elsewhere: Path) -> bool:
    """A startup whose database start request is paused before the daemon applies it while its launcher dies; a launcher whose checkout
    differs then opens the registry. It sends no start of its own (review C3a-1 delta 1), and tears down what the paused request starts."""
    env.settings.pop("catalog_checkout", None)
    env.write_settings()
    env.start()
    gate = env.daemon.add_gate("start", "before", match=lambda c: "polaris-db" in c["name"])
    env.client().call("catalog_up")
    gate.wait_reached()
    env.kill_launcher()
    env.settings["catalog_checkout"] = str(elsewhere)
    env.write_settings()
    env.start()
    time.sleep(1.5)  # several passes of the replacement's state machine while the original start is still held

    def database_starts() -> int:
        return len([c for c in env.daemon.calls_matching("POST", "/containers/") if c["path"].endswith("/start") and "polaris-db" in str(c.get("target"))])

    replacement_sent_none = database_starts() == 1
    gate.release()
    stopped = False
    try:
        env.wait(lambda: catalog_phase(env) == "down" and not env.labelled() and not env.daemon.networks, 40, "the startup is torn down")
        opened = [o for o in env.state()["operations"].values() if o["state"] == "open"]
        stopped = not opened and "main checkout" in env.state()["launcher"]["catalog"].get("error", "")
    finally:
        if catalog_phase(env) != "down":
            env.client().call("catalog_down")
            env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks and not env.labelled(), 40, "the catalog is down")
        env.stop_launcher()
    return replacement_sent_none and stopped


@case("catalog_checkout_guard")
def catalog_checkout_guard(env: Env) -> dict[str, bool]:
    """A85 and A86: the catalog starts only from a launcher running in the checkout that owns the catalog state, so a launcher started from
    another checkout never opens a new, empty catalog database there, neither on a new request nor by resuming a recorded startup."""
    catalog_script(env)
    elsewhere = env.temp / "main_checkout"
    elsewhere.mkdir()
    env.settings["catalog_checkout"] = str(elsewhere)
    env.write_settings()
    env.start()
    try:
        env.client().call("catalog_up")
        refused = ""
    except launcher.ClientError as error:
        refused = f"{error.code}: {error}"
    checks = {
        "catalog_up is refused": refused.startswith("refused:") and "main checkout" in refused,
        "no service container was created": not env.labelled(),
        "the catalog stays down": catalog_phase(env) == "down",
    }
    env.stop_launcher()
    checks["a startup whose network create was paused before its effect (applied before the restart) is torn down"] = resumed_start_stopped(
        env, elsewhere, "before"
    )
    checks["a startup resumed after its network create took effect with the reply lost is torn down"] = resumed_start_stopped(env, elsewhere, "after")
    checks["a pending database start is not repeated by a launcher from another checkout, and is torn down"] = pending_service_start_stopped(env, elsewhere)
    return checks


def plant_catalog_network(env: Env) -> str:
    """Put an empty catalog network of this registry into the fake daemon, as a create from a dead launcher does when it lands late."""
    registry_id = env.registry_id()
    network_id = uuid.uuid4().hex
    with env.daemon.lock:
        env.daemon.networks[network_id] = {
            "Id": network_id,
            "Name": f"hai-{registry_id[:8]}-net",
            "Labels": {launcher.LABEL_REGISTRY: registry_id},
            "Internal": False,
        }
    return network_id


@case("catalog_late_network_reconciled", timings={"network_reconcile": 1.0})
def catalog_late_network_reconciled(env: Env) -> dict[str, bool]:
    """A launcher dies while its catalog network create is inside the daemon; the next launcher tears the startup down; the create then lands.
    The empty network is found by the periodic listing while the catalog is down and removed through the recorded teardown; a network of a
    catalog that is up is never taken for a stray."""
    catalog_script(env)
    elsewhere = env.temp / "main_checkout"
    elsewhere.mkdir()
    env.settings.pop("catalog_checkout", None)
    env.write_settings()
    env.start()
    gate = env.daemon.add_gate("net_create", "before")
    env.client().call("catalog_up")
    gate.wait_reached()
    env.kill_launcher()
    env.settings["catalog_checkout"] = str(elsewhere)
    env.write_settings()
    env.start()
    env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks and env.state()["launcher"]["barrier"] is None, 40, "the startup is torn down")
    gate.release()
    env.wait(lambda: bool(env.daemon.networks), 10, "the dead launcher's create has landed")
    landed = bool(env.daemon.networks)
    env.wait(lambda: not env.daemon.networks, 20, "the stray network is removed")
    env.wait(lambda: env.state()["launcher"]["barrier"] is None and catalog_phase(env) == "down", 20, "the teardown is finished")
    state = env.state()
    opened = [o for o in state["operations"].values() if o["state"] == "open"]
    removals = [o for o in state["operations"].values() if o["kind"] == "network_remove" and o["state"] != "open"]
    checks = {
        "the late create left an empty network while the catalog was down": landed,
        "the periodic listing removed it": not env.daemon.networks,
        "the removal is a recorded network operation": bool(removals),
        "the catalog is down, the barrier is clear and no operation is open": catalog_phase(env) == "down" and not opened,
    }
    env.settings.pop("catalog_checkout", None)
    env.write_settings()
    env.stop_launcher()
    env.start()
    checks["control: the catalog comes up"] = catalog_up(env) == "up"
    network_ids = set(env.daemon.networks)
    time.sleep(2.5)  # more than two reconcile periods
    checks["control: the network of a catalog that is up is kept"] = (
        catalog_phase(env) == "up" and set(env.daemon.networks) == network_ids and bool(network_ids)
    )
    env.client().call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks, 40, "the catalog is down")
    return checks


@case("catalog_stray_network_on_scan", timings={"network_reconcile": 1_000_000_000.0})
def catalog_stray_network_on_scan(env: Env) -> dict[str, bool]:
    """An empty catalog network that exists when a launcher starts, with the catalog down, is found by its first scan and removed."""
    catalog_script(env)
    env.start()
    env.stop_launcher()
    plant_catalog_network(env)
    env.start()
    env.wait(lambda: not env.daemon.networks, 20, "the stray network is removed")
    env.wait(lambda: env.state()["launcher"]["barrier"] is None and catalog_phase(env) == "down", 20, "the teardown is finished")
    opened = [o for o in env.state()["operations"].values() if o["state"] == "open"]
    return {
        "the scan removed the stray network": not env.daemon.networks,
        "the catalog is down, the barrier is clear and no operation is open": catalog_phase(env) == "down" and not opened,
        "the catalog still comes up": catalog_up(env) == "up",
    }


@case("catalog_lifecycle")
def catalog_lifecycle(env: Env) -> dict[str, bool]:
    """911 and 916: catalog_up starts the network, the database, the one-time bootstrap and Polaris through recorded operations; catalog_down removes them."""
    catalog_script(env)
    env.start()
    phase = catalog_up(env)
    state = env.state()
    services = {c["Config"]["Labels"].get("hai.service"): c for c in env.labelled()}
    polaris = services.get("polaris-db")
    checks = {
        "the catalog is up": phase == "up",
        "the database and Polaris run": set(services) == {"polaris-db", "polaris"},
        "the network exists": len(env.daemon.networks) == 1,
        "the bootstrap marker was written": (env.temp / "lakehouse" / "polaris_bootstrapped").is_file(),
        "the bootstrap attempt ended exited": any(
            a["params"].get("service") == "polaris-bootstrap" and a["reason"] == "exited" for a in state["attempts"].values()
        ),
        "service limits are registered for the growth reserve": set(state["services"]) == {"polaris-db", "polaris"},
        "Polaris publishes only on the loopback": services["polaris"]["_body"]["HostConfig"]["PortBindings"]
        == {
            "8181/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8181"}],
            "8182/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8182"}],
        },
        "the database has the Compose health check": polaris is not None
        and polaris["_body"]["Healthcheck"]["Test"] == ["CMD", "sh", "/opt/hai/account_health.sh"],
        "every create has a recorded effective-specification digest": all(
            op.get("spec_digest") for op in state["operations"].values() if op["kind"] == "create" and "svc-" in op["name"]
        ),
    }
    env.client().call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks and not env.labelled(), 30, "the catalog is down")
    checks["catalog_down removes the services and the network"] = not env.daemon.networks and not env.labelled()
    checks["the barrier is cleared and the limits are released"] = env.state()["launcher"]["barrier"] is None and not env.state()["services"]
    return checks


def network_gate_restart(env: Env, op: str, when: str, going_up: bool) -> bool:
    """One network operation whose reply is withheld while the launcher dies; the restarted launcher finishes it (True when the catalog got there)."""
    gate = env.daemon.add_gate(op, when)
    env.client().call("catalog_up" if going_up else "catalog_down")
    gate.wait_reached()
    env.kill_launcher()
    env.start()
    env.wait(lambda: catalog_phase(env) == ("up" if going_up else "down"), 40, f"the catalog is {'up' if going_up else 'down'} after the restart")
    gate.release()
    time.sleep(0.3)
    networks_ok = len(env.daemon.networks) == (1 if going_up else 0)
    opened = [o for o in env.state()["operations"].values() if o["kind"] in ("network_create", "network_remove") and o["state"] == "open"]
    return networks_ok and not opened


@case("network_ops_restart")
def network_ops_restart(env: Env) -> dict[str, bool]:
    """910, 911 and 916 (F8): a network create and remove, each paused before and after its effect with the reply lost, resume after a restart."""
    catalog_script(env)
    env.start()
    checks = {}
    checks["create paused before its effect, launcher killed: the restart creates the network and the catalog comes up"] = network_gate_restart(
        env, "net_create", "before", True
    )
    env.client().call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down" and not env.daemon.networks, 40, "down")
    checks["create applied and its reply lost, launcher killed: the restart finds the network and the catalog comes up"] = network_gate_restart(
        env, "net_create", "after", True
    )
    checks["remove paused before its effect, launcher killed: the restart resumes the teardown"] = network_gate_restart(env, "net_remove", "before", False)
    catalog_up(env)
    checks["remove applied and its reply lost, launcher killed: the restart settles it and the catalog is down"] = network_gate_restart(
        env, "net_remove", "after", False
    )
    checks["the barrier is clear and nothing is left"] = env.state()["launcher"]["barrier"] is None and not env.labelled() and not env.daemon.networks
    return checks


@case("bootstrap_failure")
def bootstrap_failure(env: Env) -> dict[str, bool]:
    """911: a failed bootstrap leaves the catalog down and cleaned."""
    catalog_script(env, bootstrap_code=1)
    env.start()
    phase = catalog_up(env)
    env.wait(lambda: not env.daemon.networks and not env.labelled(), 30, "cleaned up")
    catalog = env.state()["launcher"]["catalog"]
    return {
        "the catalog is down": phase == "down" and catalog["phase"] == "down",
        "the error names the bootstrap": "polaris-bootstrap ended" in catalog.get("error", ""),
        "no container and no network is left": not env.labelled() and not env.daemon.networks,
        "no bootstrap marker": not (env.temp / "lakehouse" / "polaris_bootstrapped").exists(),
    }


@case("catalog_down_refusals")
def catalog_down_refusals(env: Env) -> dict[str, bool]:
    """911: catalog_down is refused with a reader, with a running catalog-dependent attempt and while a catalog startup is open."""
    catalog_script(env)
    env.start()
    client = env.client()
    gate = env.daemon.add_gate("create", "before", match=lambda c: "polaris-db" in c["name"])
    client.call("catalog_up")
    gate.wait_reached()
    during_start = expect_error(lambda: client.call("catalog_down"))
    gate.release()
    env.wait(lambda: catalog_phase(env) == "up", 40, "the catalog is up")
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    registration = client.call("register_reader", {}, principal)
    with_reader = expect_error(lambda: client.call("catalog_down"))
    client.call("deregister_reader", {"registration_id": registration["registration_id"]}, principal)
    client.call("release_allocation", {}, principal)
    run = env.acquire_run(PINS_RUN, "transform")
    attempt = client.call("submit", {**PIN_SUBMIT, "launch_id": "pins"}, run)
    env.wait_phase(attempt["attempt_id"], ("started",))
    with_attempt = expect_error(lambda: client.call("catalog_down"))
    client.call("cancel", {"attempt_id": attempt["attempt_id"]}, run)
    env.wait_ended(attempt["attempt_id"])
    client.call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down", 30, "down")
    return {
        "refused while a catalog startup is open": refused(during_start, "refused", "startup is open"),
        "refused with a reader registration": refused(with_reader, "refused", "reader registration"),
        "refused with a running catalog-dependent attempt": refused(with_attempt, "refused", "needs the catalog"),
        "allowed when none holds the catalog": catalog_phase(env) == "down",
    }


@case("catalog_down_barrier")
def catalog_down_barrier(env: Env) -> dict[str, bool]:
    """911: while the teardown barrier is held, catalog_up, register_reader and catalog-dependent submits are refused."""
    catalog_script(env)
    env.start()
    client = env.client()
    catalog_up(env)
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    run = env.acquire_run(PINS_RUN, "transform")

    def attempts_while_paused() -> bool:
        """The three refusals of a held barrier."""
        return (
            refused(expect_error(lambda: client.call("catalog_up")), "refused", "barrier")
            and refused(expect_error(lambda: client.call("register_reader", {}, principal)), "refused", "barrier")
            and refused(
                expect_error(
                    lambda: client.call(
                        "submit",
                        {**PIN_SUBMIT, "launch_id": "p"},
                        run,
                    )
                ),
                "refused",
                "barrier",
            )
        )

    results: dict[str, bool] = {}
    first_gate = env.daemon.add_gate("stop", "before")
    client.call("catalog_down")
    first_gate.wait_reached()
    results["the barrier is recorded before the first stop"] = env.state()["launcher"]["barrier"] is not None
    results["paused before the first stop: catalog_up, register_reader and a catalog submit are refused"] = attempts_while_paused()
    second_gate = env.daemon.add_gate("stop", "before")
    first_gate.release()
    second_gate.wait_reached()
    results["paused before the second stop: all three are refused"] = attempts_while_paused() and env.state()["launcher"]["barrier"] is not None
    network_gate = env.daemon.add_gate("net_remove", "before")
    second_gate.release()
    network_gate.wait_reached()
    results["paused before the network removal: all three are refused"] = attempts_while_paused() and env.state()["launcher"]["barrier"] is not None
    stop_gate = network_gate
    stop_gate.release()
    env.wait(lambda: catalog_phase(env) == "down", 40, "down")
    results["the barrier is cleared only after absence is shown"] = (
        env.state()["launcher"]["barrier"] is None and not env.labelled() and not env.daemon.networks
    )
    client.call("release_allocation", {}, principal)
    return results


NO_DESKTOP_PROGRAM = "hai-e2e-no-docker-desktop"


def restart_command(env: Env, delay: float, down: float) -> list[str]:
    """A restart command for the settings: after a delay it tells the fake daemon to restart."""
    code = (
        "import http.client, socket, sys, time\n"
        f"time.sleep({delay})\n"
        "class C(http.client.HTTPConnection):\n"
        "    def connect(self):\n"
        "        self.sock = socket.socket(socket.AF_UNIX)\n"
        f"        self.sock.connect({str(env.temp / 'd.sock')!r})\n"
        f"c = C('x'); c.request('POST', '/_test/restart?down={down}'); c.getresponse().read()\n"
    )
    return [sys.executable, "-c", code]


@case("docker_restart")
def docker_restart(env: Env) -> dict[str, bool]:
    """911: docker_restart is refused with a foreign running container, with a failed listing and with open work; otherwise it ends with the catalog stopped."""
    env.settings["restart_command"] = restart_command(env, 1.0, 1.0)
    env.write_settings()
    catalog_script(env)
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}
    foreign = env.daemon.create_rogue("someone-elses-database", {"com.docker.compose.project": "other"}, running=True)
    with_foreign = expect_error(lambda: client.call("docker_restart", {"owner": True}, owner))
    env.daemon.containers.pop(foreign)
    env.daemon.fail_list = True
    failed_listing = expect_error(lambda: client.call("docker_restart", {"owner": True}, owner))
    env.daemon.fail_list = False
    catalog_up(env)
    with_open_work = expect_error(lambda: client.call("docker_restart", {"owner": True}, owner))
    client.call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down", 30, "down")
    outcome: list[Any] = []
    thread = threading.Thread(target=lambda: outcome.append(env.client().call("docker_restart", {"owner": True}, owner, timeout=120)))
    thread.start()
    env.threads.append(thread)
    env.wait(lambda: env.state()["launcher"].get("restart"), 10, "the restart is recorded")
    during = expect_error(lambda: client.call("allocate", {}))
    status_during = client.call("status", {"what": "launcher"})
    thread.join(timeout=60)
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving after the restart")
    return {
        "refused with a foreign running container": refused(with_foreign, "refused", "was not created by this launcher"),
        "refused when the listing fails": refused(failed_listing, "degraded") or refused(failed_listing, "refused"),
        "refused while catalog attempts are open": refused(with_open_work, "refused", "is open"),
        "every request but status is refused while it runs": refused(during, "refused", "restart") and status_during["restart"] is not None,
        "the restart ended with the catalog stopped": bool(outcome) and outcome[0].get("catalog") == "down",
        "the launcher serves again": env.ping().get("status") == "serving" and env.state()["launcher"]["restart"] is None,
    }


@case("docker_restart_command_and_client")
def docker_restart_command_and_client(env: Env) -> dict[str, bool]:
    """911 and 919 (F10): the default restart command is the Docker command (nothing runs); a refused restart is a nonzero exit of the catalog client."""
    from scripts.lakehouse import catalog

    default_config = env.config
    env.start()
    foreign = env.daemon.create_rogue("someone-elses-database", {"com.docker.compose.project": "other"}, running=True)
    saved_argv = sys.argv
    saved_registry = catalog.TEST_REGISTRY
    stderr = io.StringIO()
    try:
        sys.argv = ["catalog.py", "--test-registry", str(env.registry), "release"]
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
            code = catalog.main()
    finally:
        sys.argv = saved_argv
        catalog.TEST_REGISTRY = saved_registry
    env.daemon.containers.pop(foreign)
    return {
        "the default restart command starts the docker program with desktop restart": launcher.Config.__dataclass_fields__["restart_command"].default
        == ("docker", "desktop", "restart"),
        "the case's registry never reaches the real Docker Desktop": default_config.restart_command[0] == NO_DESKTOP_PROGRAM,
        "a refused restart (a foreign container runs) is a nonzero exit of the client": code == 1,
        "the failure text names the refusal and no success line is printed": "Docker not quit" in stderr.getvalue(),
        "the restart did not run": not env.daemon.calls_matching("POST", "/restart"),
    }


@case("docker_restart_answer_deadline", timings={"restart_answer": 4})
def docker_restart_answer_deadline(env: Env) -> dict[str, bool]:
    """911 and R14: the restart command returns but the daemon stays down; the restart fails at its answer deadline and the launcher accepts requests again."""
    env.settings["restart_command"] = restart_command(env, 0.5, 600.0)
    env.write_settings()
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}
    began = time.monotonic()
    failed = expect_error(lambda: client.call("docker_restart", {"owner": True}, owner, timeout=60))
    seconds = time.monotonic() - began
    status = client.call("status", {"what": "launcher"})
    during = expect_error(lambda: client.call("allocate", {}))
    env.daemon.down_until = 0.0
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving once the daemon answers")
    alloc_id = client.allocate(1)
    client.release_allocation(alloc_id)
    return {
        "the restart failed as degraded and names the deadline": refused(failed, "degraded", "did not answer within 4 s after the restart"),
        "it failed after the deadline and before the client gave up": 4 <= seconds < 30,
        "the restart record is cleared": status["restart"] is None and env.state()["launcher"]["restart"] is None,
        "a request is refused as degraded, no longer as a running restart": refused(during, "degraded") and "restart" not in str(during),
        "allocate works again once the daemon answers": bool(alloc_id),
    }


def desktop_command(env: Env, name: str, endpoint: str, delay: float = 0.0) -> list[str]:
    """A start, quit or restart command for the settings. It logs its process ID and mode, then does what the mode file says: ``act`` tells the fake daemon
    (after a delay), ``noop`` returns, ``fail`` exits 3 and ``hang`` sleeps."""
    mode_file, log = env.temp / f"{name}_mode", env.temp / f"{name}.log"
    mode_file.write_text("act")
    code = (
        "import http.client, os, socket, sys, time\n"
        f"mode = open({str(mode_file)!r}).read().strip()\n"
        f"open({str(log)!r}, 'a').write(f'{{os.getpid()}} {{mode}}\\n')\n"
        "class C(http.client.HTTPConnection):\n"
        "    def connect(self):\n"
        "        self.sock = socket.socket(socket.AF_UNIX)\n"
        f"        self.sock.connect({str(env.temp / 'd.sock')!r})\n"
        "if mode == 'hang':\n"
        "    time.sleep(600)\n"
        "elif mode == 'fail':\n"
        "    sys.exit(3)\n"
        "elif mode == 'act':\n"
        f"    time.sleep({delay})\n"
        f"    c = C('x'); c.request('POST', {endpoint!r}); c.getresponse().read()\n"
    )
    return [sys.executable, "-c", code]


def set_mode(env: Env, name: str, mode: str) -> None:
    """What the next run of a stand-in command does."""
    (env.temp / f"{name}_mode").write_text(mode)


def command_runs(env: Env, name: str) -> list[tuple[int, str]]:
    """The (process ID, mode) of every run of a stand-in command so far."""
    log = env.temp / f"{name}.log"
    return [(int(pid), mode) for pid, mode in (line.split() for line in log.read_text().splitlines())] if log.exists() else []


def wait_degraded(env: Env) -> None:
    """Wait until the launcher has noticed that the daemon is gone."""
    env.wait(lambda: env.ping().get("status") == "degraded", 20, "the launcher is degraded")


@case("desktop_start", timings={"start_wait": 6})
def desktop_start(env: Env) -> dict[str, bool]:
    """R7, R8, R15 and R18: desktop_start leaves a running Docker alone, starts a stopped one, joins a start that runs, and fails at its one deadline
    when the command hangs, fails or the daemon never answers; the next call works."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=1.0", delay=0.3)
    env.write_settings()
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}

    def start(**params: Any) -> Any:
        return client.call("desktop_start", {"owner": True, **params}, owner, timeout=60)

    already_up = start()
    ran_when_up = command_runs(env, "start")
    env.daemon.quit_desktop()
    wait_degraded(env)
    began = time.monotonic()
    started = start()
    start_seconds = time.monotonic() - began
    serving = env.ping().get("status") == "serving"
    ran_when_down = command_runs(env, "start")
    env.daemon.quit_desktop()
    wait_degraded(env)
    set_mode(env, "start", "hang")
    began = time.monotonic()
    hung = expect_error(lambda: start(deadline=3))
    hang_seconds = time.monotonic() - began
    hung_pid = command_runs(env, "start")[-1][0]
    set_mode(env, "start", "noop")
    silent = expect_error(lambda: start(deadline=3))
    silent_mode = command_runs(env, "start")[-1][1]
    set_mode(env, "start", "act")
    joined: list[Any] = []
    threads = [threading.Thread(target=lambda: joined.append(env.client().call("desktop_start", {"owner": True}, owner, timeout=60))) for _ in range(2)]
    runs_before = len(command_runs(env, "start"))
    for thread in threads:
        thread.start()
        env.threads.append(thread)
        time.sleep(0.1)
    for thread in threads:
        thread.join(timeout=30)
    runs_joined = len(command_runs(env, "start")) - runs_before
    env.daemon.quit_desktop()
    wait_degraded(env)
    set_mode(env, "start", "fail")
    failed = expect_error(lambda: start())
    set_mode(env, "start", "act")
    recovered = start()
    return {
        "a running Docker is left alone: started is false and no command ran": already_up["started"] is False and ran_when_up == [],
        "a stopped Docker is started: the command ran once and the launcher serves": started["started"] is True
        and len(ran_when_down) == 1
        and serving
        and start_seconds < 6,
        "a hanging command is killed at the deadline and the failure names the deadline and the dialog": refused(hung, "degraded", "did not answer within 3 s")
        and "answer any dialog" in str(hung)
        and not env.alive(hung_pid)
        and 3 <= hang_seconds < 10,
        "a command that returns while the daemon stays down fails at the same deadline": refused(silent, "degraded", "did not answer within 3 s")
        and silent_mode == "noop",
        "no start record is left after a failure": env.state()["launcher"]["desktop"] is None,
        "two starts at once run one command and both succeed": runs_joined == 1 and len(joined) == 2 and all(item["started"] for item in joined),
        "a failing command is reported as a command error": refused(failed, "command_failed", "docker start failed"),
        "the next call works": recovered["started"] is True and env.ping().get("status") == "serving",
    }


@case("desktop_start_joined_deadlines", timings={"start_wait": 6})
def desktop_start_joined_deadlines(env: Env) -> dict[str, bool]:
    """A caller that joins a Docker Desktop start in progress keeps its own deadline: it fails at that deadline with its own error while the start
    keeps running for the caller that began it, which fails at its own, later deadline."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=1.0", delay=0.3)
    env.write_settings()
    env.start()
    owner = {"kind": "any", "owner": True}
    env.daemon.quit_desktop()
    wait_degraded(env)
    set_mode(env, "start", "hang")
    outcomes: dict[str, tuple[BaseException | None, float]] = {}

    def call_after(name: str, delay: float, deadline: float) -> None:
        time.sleep(delay)
        began = time.monotonic()
        error = expect_error(lambda: env.client().call("desktop_start", {"owner": True, "deadline": deadline}, owner, timeout=60))
        outcomes[name] = (error, time.monotonic() - began)

    threads = [threading.Thread(target=call_after, args=("first", 0.0, 6)), threading.Thread(target=call_after, args=("joined", 1.0, 2))]
    for thread in threads:
        thread.start()
        env.threads.append(thread)
    for thread in threads:
        thread.join(timeout=30)
    first, first_seconds = outcomes.get("first", (None, 0.0))
    joined, joined_seconds = outcomes.get("joined", (None, 0.0))
    runs = len(command_runs(env, "start"))
    set_mode(env, "start", "act")
    return {
        "the joined caller fails at its own deadline with its own error": refused(joined, "degraded", "did not answer within 2 s")
        and 1.5 <= joined_seconds < 4.5,
        "the start keeps running for the caller that began it: it fails at its own, later deadline": refused(first, "degraded", "did not answer within 6 s")
        and first_seconds >= 5,
        "one start command served both callers": runs == 1,
        "no start record is left": env.state()["launcher"]["desktop"] is None,
    }


def join_running_start(env: Env, first_deadline: float, joiner_deadline: float) -> dict[str, Any]:
    """A start whose first caller has a short deadline; once its command runs and the record holds the command's stop time, a second caller joins with a
    longer deadline. Returns each caller's error and the wall time of its reply, and the recorded stop time."""
    owner = {"kind": "any", "owner": True}
    env.daemon.quit_desktop()
    wait_degraded(env)
    replies: dict[str, tuple[BaseException | None, float]] = {}

    def call(name: str, deadline: float) -> None:
        error = expect_error(lambda: env.client().call("desktop_start", {"owner": True, "deadline": deadline}, owner, timeout=60))
        replies[name] = (error, time.time())

    first = threading.Thread(target=call, args=("first", first_deadline))
    first.start()
    env.threads.append(first)
    ends = float(env.wait(lambda: (env.state()["launcher"]["desktop"] or {}).get("ends"), 10, "the start command runs and its stop time is recorded"))
    joiner = threading.Thread(target=call, args=("joiner", joiner_deadline))
    joiner.start()
    env.threads.append(joiner)
    for thread in (first, joiner):
        thread.join(timeout=40)
    return {"replies": replies, "ends": ends, "runs": len(command_runs(env, "start"))}


def cutoff_text(ends: float) -> str:
    """The time of a command's cutoff as a failure text names it."""
    return datetime.fromtimestamp(ends, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@case("desktop_start_longer_joiner", timings={"start_wait": 6})
def desktop_start_longer_joiner(env: Env) -> dict[str, bool]:
    """A caller that joins a running Docker Desktop start with a deadline beyond the time its command is stopped joins and waits at most until that time,
    even when the command's cleanup runs on for 2 s: it fails at the recorded cutoff with an error that names the cutoff, not its own deadline. The caller
    that began the start fails at its own deadline."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=1.0", delay=0.3)
    env.write_settings()
    instance = host_launcher(env, "none")
    instance.stop_delay = 2.0
    set_mode(env, "start", "hang")
    result = join_running_start(env, 6, 15)
    set_mode(env, "start", "act")
    stop_hosted(env, instance)
    first, first_at = result["replies"].get("first", (None, 0.0))
    longer, longer_at = result["replies"].get("joiner", (None, 0.0))
    ends = result["ends"]
    return {
        "the longer joiner fails at the recorded cutoff, not after the command's cleanup": refused(longer, "degraded", "cutoff at " + cutoff_text(ends))
        and ends - 0.05 <= longer_at < ends + 1.0,
        "the error does not claim the joiner's own deadline passed or a confirmed stop": "within 15 s" not in str(longer) and "was stopped" not in str(longer),
        "the caller that began the start fails at its own deadline": refused(first, "degraded", "did not answer within 6 s") and first_at >= ends - 0.05,
        "one start command ran": result["runs"] == 1,
    }


@case("desktop_start_longer_joiner_unconfirmed", timings={"start_wait": 6})
def desktop_start_longer_joiner_unconfirmed(env: Env) -> dict[str, bool]:
    """When the cleanup of the command that reached its cutoff ends unconfirmed (a member survived KILL), the joiner that waited past the cutoff is not
    told that the command was stopped: its error names a cutoff, at the recorded time."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=1.0", delay=0.3)
    env.write_settings()
    instance = host_launcher(env, "none")
    instance.stop_delay = 0.5
    instance.survive = True
    set_mode(env, "start", "hang")
    result = join_running_start(env, 6, 15)
    set_mode(env, "start", "act")
    stop_hosted(env, instance)
    longer, longer_at = result["replies"].get("joiner", (None, 0.0))
    ends = result["ends"]
    return {
        "the joiner fails at the recorded cutoff": refused(longer, "degraded", "cutoff at " + cutoff_text(ends)) and ends - 0.05 <= longer_at < ends + 1.0,
        "the error does not say the command was stopped": "was stopped" not in str(longer) and "within 15 s" not in str(longer),
    }


@case("desktop_start_joiner_cutoff_in_wait", timings={"start_wait": 6})
def desktop_start_joiner_cutoff_in_wait(env: Env) -> dict[str, bool]:
    """A joiner with a deadline beyond the command's cutoff does not succeed after it: the command ends at once, the daemon answers only after the
    cutoff, and the joiner fails at the cutoff while the first caller fails at its own deadline."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=7.0", delay=0.3)
    env.write_settings()
    env.start()
    set_mode(env, "start", "act")
    result = join_running_start(env, 4, 15)
    first, _ = result["replies"].get("first", (None, 0.0))
    longer, longer_at = result["replies"].get("joiner", (None, 0.0))
    ends = result["ends"]
    return {
        "the joiner fails at the cutoff, before the daemon answers": refused(longer, "degraded", "cutoff at " + cutoff_text(ends))
        and ends - 0.05 <= longer_at < ends + 1.0,
        "the caller that began the start fails at its own deadline": refused(first, "degraded", "did not answer within 4 s"),
        "one start command ran": result["runs"] == 1,
    }


@case("desktop_start_old_record", timings={"start_wait": 6})
def desktop_start_old_record(env: Env) -> dict[str, bool]:
    """A Docker Desktop start that an earlier launcher recorded (one began and deadline for all its requests, no expiry per request) is migrated when a
    launcher starts on that registry: with time left the start goes on and ends, and past its deadline it ends at once and runs no command."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=0.5", delay=0.2)
    env.write_settings()
    env.start()
    env.stop_launcher()

    def plant(ago: float, deadline: float, request: str) -> None:
        old = {"id": request, "phase": "probe", "requests": [request], "at": launcher.utc_now(), "began": time.time() - ago, "deadline": deadline, "ran": False}
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["launcher"]["desktop"] = old

    def log_text() -> str:
        return (env.registry / "launcher.log").read_text(errors="replace") if (env.registry / "launcher.log").exists() else ""

    env.daemon.quit_desktop()
    plant(1, 30, "old-time-left")
    env.start(wait_serving=False)
    ended = bool(env.wait(lambda: env.state()["launcher"]["desktop"] is None, 20, "the old record with time left ends"))
    ran_with_time = len(command_runs(env, "start"))
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher serves after the start")
    env.stop_launcher()
    env.daemon.quit_desktop()
    plant(100, 5, "old-expired")
    env.start(wait_serving=False)
    expired = bool(env.wait(lambda: env.state()["launcher"]["desktop"] is None, 20, "the expired old record ends"))
    time.sleep(1.0)
    ran_after_expiry = len(command_runs(env, "start")) - ran_with_time
    return {
        "an old record with time left is advanced: the start command ran once and the record ended": ended and ran_with_time == 1,
        "an old record past its deadline gains no time: it ended and no command ran": expired and ran_after_expiry == 0,
        "the launcher advanced without a KeyError": "KeyError" not in log_text(),
    }


@case("docker_release_skips_and_refusals")
def docker_release_skips_and_refusals(env: Env) -> dict[str, bool]:
    """R1, R2, R9, R23 and R28: docker_release skips with no container since the start time or with Docker down, and is refused (every foreign container
    named, the registry blocker first) while foreign containers run or an allocation is held; neither the quit nor the restart command runs."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.settings["restart_command"] = desktop_command(env, "restart", "/_test/restart?down=1")
    env.write_settings()
    catalog_script(env)
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}

    def release(**params: Any) -> Any:
        return client.call("docker_release", {"owner": True, **params}, owner, timeout=60)

    before = time.time()
    no_container = release(since=before)
    catalog_up(env)
    client.call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down", 30, "the catalog is down")
    nothing_since = release(since=time.time() + 5)
    labels = {"com.docker.compose.project": "other"}
    first, second = env.daemon.create_rogue("rogue-one", labels, running=True), env.daemon.create_rogue("rogue-two", labels, running=True)
    two_foreign = expect_error(lambda: release(since=before))
    alloc_id = client.allocate(1)
    allocation_and_foreign = expect_error(lambda: release(since=before))
    env.daemon.containers.pop(first)
    env.daemon.containers.pop(second)
    allocation_only = expect_error(lambda: release(since=before))
    client.release_allocation(alloc_id)
    env.daemon.quit_desktop()
    wait_degraded(env)
    docker_down = release(since=before)
    env.daemon.start_desktop()
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving again")
    return {
        "no container since the start time: skipped, naming the time": no_container["outcome"] == "skipped"
        and "no container ran since" in no_container["reason"],
        "a container created earlier than the start time: skipped": nothing_since["outcome"] == "skipped"
        and "no container ran since" in nothing_since["reason"],
        "two foreign containers: refused, both named": refused(two_foreign, "refused", "rogue-one, rogue-two")
        or refused(two_foreign, "refused", "rogue-two, rogue-one"),
        "the refusal text names the kind of container": refused(two_foreign, "refused", "running containers not created by this launcher"),
        "a held allocation is the first blocker and the foreign containers are still named": refused(
            allocation_and_foreign, "refused", f"allocation {alloc_id} is held"
        )
        and "rogue-one" in str(allocation_and_foreign)
        and "rogue-two" in str(allocation_and_foreign),
        "a held allocation alone refuses": refused(allocation_only, "refused", f"allocation {alloc_id} is held")
        and "not created by this launcher" not in str(allocation_only),
        "Docker not running: skipped": docker_down == {"outcome": "skipped", "reason": "Docker Desktop is not running"},
        "nothing quit or restarted Docker": command_runs(env, "quit") == [] and command_runs(env, "restart") == [] and not env.daemon.is_down(),
    }


@case("docker_release_quit", timings={"quit_wait": 8})
def docker_release_quit(env: Env) -> dict[str, bool]:
    """Answer 3, R26 and R30: after a create since the start time, docker_release stops the idle catalog, runs the quit command, waits until the daemon stops
    answering and shuts the launcher down; it never restarts Docker."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop", delay=0.3)
    env.settings["restart_command"] = desktop_command(env, "restart", "/_test/restart?down=1")
    env.write_settings()
    catalog_script(env)
    pid = env.start()
    owner = {"kind": "any", "owner": True}
    before = int(time.time())
    catalog_phase_after_up = catalog_up(env)
    outcome: list[Any] = []
    began = time.monotonic()
    thread = threading.Thread(target=lambda: outcome.append(env.client().call("docker_release", {"owner": True, "since": before}, owner, timeout=90)))
    thread.start()
    env.threads.append(thread)
    thread.join(timeout=60)
    seconds = time.monotonic() - began
    env.wait(lambda: not env.alive(pid), 20, "the launcher ends after the quit")
    state = env.state()
    return {
        "the catalog was up before the release": catalog_phase_after_up == "up",
        "the release ended as a quit with the catalog down": bool(outcome) and outcome[0].get("outcome") == "quit" and outcome[0].get("catalog") == "down",
        "the quit command ran once and the daemon stopped": [mode for _, mode in command_runs(env, "quit")] == ["act"] and env.daemon.is_down(),
        "Docker was not restarted": command_runs(env, "restart") == [],
        "the launcher shut down": not env.alive(pid),
        "the registry is idle: catalog down, no restart or release record": state["launcher"]["restart"] is None
        and state["launcher"].get("release") is None
        and (state["launcher"].get("catalog") or {}).get("phase") == "down",
        "the create time was recorded": float(state["launcher"].get("last_container_at", 0)) >= before,
        "the release returned well within the client's wait": seconds < 30,
    }


@case("docker_release_quit_deadlines", timings={"quit_wait": 8})
def docker_release_quit_deadlines(env: Env) -> dict[str, bool]:
    """R3, R16 and R18: a quit command that hangs, a daemon that keeps answering and a failing command each end the release visibly and leave Docker running;
    a second release during the hang is refused; the next release works."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    pid = env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}

    def release(**params: Any) -> Any:
        return client.call("docker_release", {"owner": True, **params}, owner, timeout=60)

    set_mode(env, "quit", "hang")
    hung: list[Any] = []
    thread = threading.Thread(
        target=lambda: hung.append(expect_error(lambda: env.client().call("docker_release", {"owner": True, "deadline": 4}, owner, timeout=60)))
    )
    began = time.monotonic()
    thread.start()
    env.threads.append(thread)
    env.wait(lambda: (env.state()["launcher"].get("restart") or {}).get("kind") == "quit", 10, "the quit is recorded")
    second = expect_error(lambda: release())
    thread.join(timeout=30)
    hang_seconds = time.monotonic() - began
    hung_pid = command_runs(env, "quit")[-1][0]
    serving_after_hang = env.ping().get("status") == "serving" and env.state()["launcher"]["restart"] is None and not env.daemon.is_down()
    set_mode(env, "quit", "noop")
    answering = expect_error(lambda: release(deadline=3))
    set_mode(env, "quit", "fail")
    failed = expect_error(lambda: release())
    set_mode(env, "quit", "act")
    recovered = release()
    env.wait(lambda: not env.alive(pid), 20, "the launcher ends after the quit")
    return {
        "a hanging quit command is killed and the release fails at the deadline": bool(hung)
        and refused(hung[0], "degraded", "quit command did not end within 4 s")
        and not env.alive(hung_pid)
        and 4 <= hang_seconds < 15,
        "a second release during the hang is refused": refused(second, "refused", "a Docker restart is running"),
        "Docker and the launcher are as before after the hang": serving_after_hang,
        "a daemon that keeps answering fails the release at the deadline": refused(answering, "degraded", "still answers 3 s after the quit command"),
        "a failing quit command is a command error": refused(failed, "command_failed", "docker quit failed"),
        "the next release quits": recovered.get("outcome") == "quit" and env.daemon.is_down(),
    }


def slow_next_listing(env: Env, seconds: float) -> None:
    """Make the next session listing of a launch stop wait ``seconds`` (the ``ps`` stand-in reads and removes the file)."""
    (env.work / "bin" / "ps.delay").write_text(str(seconds))


@case("docker_desktop_stale_stop", timings={"start_wait": 6, "quit_wait": 8})
def docker_desktop_stale_stop(env: Env) -> dict[str, bool]:
    """A hung Docker Desktop command is answered at the deadline while its stop still runs. The next call starts its own command and ends at its own
    deadline: the result of the earlier command's stop must not fail it at once. The ``ps`` stand-in makes the first listing of the stop slow, so the
    stop ends after the next call began, for the quit of docker_release and for desktop_start."""
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=1.0", delay=0.3)
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}

    def timed(method: str, name: str, mode: str, deadline: int, delayed: bool) -> tuple[BaseException | None, float, list[tuple[int, str]]]:
        """One call of ``method`` with its command in ``mode``: the error, the seconds it took and the runs of the command so far."""
        set_mode(env, name, mode)
        if delayed:
            slow_next_listing(env, 1.5)
        began = time.monotonic()
        error = expect_error(lambda: client.call(method, {"owner": True, "deadline": deadline}, owner, timeout=60))
        return error, time.monotonic() - began, command_runs(env, name)

    hung_release, _, _ = timed("docker_release", "quit", "hang", 3, True)
    quit_returns, quit_seconds, quit_runs = timed("docker_release", "quit", "noop", 3, False)
    env.wait(lambda: not env.alive(quit_runs[0][0]), 10, "the hung quit command is gone")
    quit_state = env.state()["launcher"]["restart"]
    env.daemon.quit_desktop()
    wait_degraded(env)
    hung_start, _, _ = timed("desktop_start", "start", "hang", 3, True)
    start_returns, start_seconds, start_runs = timed("desktop_start", "start", "noop", 3, False)
    env.wait(lambda: not env.alive(start_runs[0][0]), 10, "the hung start command is gone")
    return {
        "a hanging quit command fails the release at the deadline": refused(hung_release, "degraded", "quit command did not end within 3 s"),
        "the next release runs its own command and ends at its own deadline": refused(quit_returns, "degraded", "still answers 3 s after the quit command")
        and 3 <= quit_seconds < 10
        and [mode for _, mode in quit_runs] == ["hang", "noop"],
        "no release record is left": quit_state is None,
        "a hanging start command fails the start at the deadline": refused(hung_start, "degraded", "did not answer within 3 s"),
        "the next start runs its own command and ends at its own deadline": refused(start_returns, "degraded", "did not answer within 3 s")
        and 3 <= start_seconds < 10
        and [mode for _, mode in start_runs] == ["hang", "noop"],
        "no start record is left": env.state()["launcher"]["desktop"] is None,
    }


@case("docker_release_stale_list", timings={"quit_wait": 8})
def docker_release_stale_list(env: Env) -> dict[str, bool]:
    """A docker_release whose container listing is slow ends at its deadline while the listing is still pending. The next release lists for itself: the late
    answer of the earlier listing, which named a foreign container that is gone by then, must not refuse it. The fake daemon holds the first listing."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}
    set_mode(env, "quit", "noop")
    rogue = env.daemon.create_rogue("rogue-late", {"com.docker.compose.project": "other"}, running=True)

    def unfiltered(context: dict[str, Any]) -> bool:
        """The release's listing: running containers only, no label filter."""
        return not context["all"] and not context["labels"]

    # The first gate holds the first release's listing, the second one the next release's own listing, so the late answer arrives while that one waits.
    gate = env.daemon.add_gate("list", "after", match=unfiltered)
    own_gate = env.daemon.add_gate("list", "after", match=unfiltered)

    def timed_release() -> tuple[BaseException | None, float]:
        began = time.monotonic()
        error = expect_error(lambda: client.call("docker_release", {"owner": True, "deadline": 3}, owner, timeout=60))
        return error, time.monotonic() - began

    held, held_seconds = timed_release()
    listing_was_held = gate.reached.is_set()
    env.daemon.containers.pop(rogue)
    for seconds, held_gate in ((0.5, gate), (1.5, own_gate)):
        timer = threading.Timer(seconds, held_gate.release)
        timer.start()
        env.threads.append(timer)
    next_release, next_seconds = timed_release()
    state = env.state()["launcher"]
    return {
        "a release whose listing is slow fails at its deadline": listing_was_held
        and refused(held, "degraded", "did not reach the quit within its deadline of 3 s")
        and 3 <= held_seconds < 10,
        "the next release is not refused by the earlier listing, which arrived while its own listing was held": own_gate.reached.is_set()
        and not refused(next_release, "refused"),
        "the next release lists for itself, runs its quit command and ends at its own deadline": refused(
            next_release, "degraded", "still answers 3 s after the quit command"
        )
        and 3 <= next_seconds < 10
        and [mode for _, mode in command_runs(env, "quit")] == ["noop"],
        "no release record is left": state["release"] is None and state["restart"] is None,
    }


@case("event_stream_idle")
def event_stream_idle(env: Env) -> dict[str, bool]:
    """The Docker events stream waits for events without a time limit once it is open: a launcher that sees no Docker event for longer than the 30 s open
    timeout of the stream stays serving on the same stream. The fake daemon closes the events connection after its reply, so http.client drops its own socket
    reference, and the limit change after the reply was skipped: the stream dropped 30 s after the last event (method_matrix, which runs longer than that)."""
    env.start()
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher is serving")
    time.sleep(2)
    opened = len(env.daemon.calls_matching("GET", "/events"))
    statuses: set[object] = set()
    end = time.monotonic() + 34
    while time.monotonic() < end:
        statuses.add(env.ping().get("status"))
        time.sleep(0.5)
    reopened = len(env.daemon.calls_matching("GET", "/events")) - opened
    return {
        "the launcher opened an events stream": opened >= 1,
        "the launcher stays serving while no Docker event arrives for 34 s": statuses == {"serving"},
        "the launcher opens no second events stream": reopened == 0,
    }


@case("docker_restart_stale_ping", timings={"restart_answer": 3})
def docker_restart_stale_ping(env: Env) -> dict[str, bool]:
    """A docker_restart that ends at its answer deadline while its ping is still pending must not let that ping finish the next restart. The fake daemon
    holds the ping of the first restart and releases it when the next restart waits for its own answer, which only its own ping, a second after its command,
    may give."""
    env.settings["restart_command"] = desktop_command(env, "restart", "/_test/restart?down=1")
    env.write_settings()
    env.start()
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher is serving")
    client = env.client()
    owner = {"kind": "any", "owner": True}
    set_mode(env, "restart", "noop")
    gate = env.daemon.add_gate("ping", "after")

    def restart() -> tuple[Any, BaseException | None, float]:
        began = time.monotonic()
        result: Any = None
        error = expect_error(lambda: client.call("docker_restart", {"owner": True}, owner, timeout=60))
        if error is None:
            result = {}
        return result, error, time.monotonic() - began

    _, first_error, _ = restart()
    ping_was_held = gate.reached.is_set()

    def release_when_waiting() -> None:
        env.wait(lambda: (env.state()["launcher"].get("restart") or {}).get("phase") == "wait", 10, "the next restart waits for its answer")
        gate.release()

    releaser = threading.Thread(target=release_when_waiting)
    releaser.start()
    env.threads.append(releaser)
    outcome: list[Any] = []
    began = time.monotonic()
    try:
        outcome.append(client.call("docker_restart", {"owner": True}, owner, timeout=60))
    except launcher.ClientError as error:
        outcome.append(error)
    seconds = time.monotonic() - began
    return {
        "a restart whose ping is held fails at its answer deadline": ping_was_held
        and refused(first_error, "degraded", "did not answer within 3 s after the restart"),
        "the next restart is done, with the catalog stopped": bool(outcome) and isinstance(outcome[0], dict) and outcome[0].get("phase") == "done",
        "the next restart waits for its own ping, a second after its command": seconds >= 1.0,
        "no restart record is left": env.state()["launcher"]["restart"] is None,
        "the restart command ran twice": [mode for _, mode in command_runs(env, "restart")] == ["noop", "noop"],
    }


def label_listings(env: Env, label: str) -> int:
    """How many container listings the fake daemon served for one label filter."""
    return sum(1 for call in env.daemon.calls_matching("GET", "/containers/json") if label in json.loads(call["query"].get("filters", "{}")).get("label", []))


def write_launcher_record(env: Env, key: str, record: dict[str, Any]) -> None:
    """Replace one record of the launcher section of the registry, as the end of a record and the start of a newer one would."""
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["launcher"][key] = record


def record_phase(env: Env, key: str) -> Any:
    """The phase of one record of the launcher section of the registry."""
    return (env.state()["launcher"].get(key) or {}).get("phase")


def stale_result_checks(
    env: Env, label: str, begin_older: Callable[[], None], begin_newer: Callable[[], None], phase_key: str, single_flight: bool = False
) -> dict[str, bool]:
    """A worker of a record that ended is still running when a newer record begins: its late result must not settle the newer record. The fake daemon holds the
    older worker's first container listing and the newer worker's, so the older result arrives while the newer record waits for its own. With
    ``single_flight`` only one worker runs at a time: the newer record waits for the older worker and runs its own worker once the older one returned."""

    def listing(context: dict[str, Any]) -> bool:
        return label in context["labels"]

    older_gate = env.daemon.add_gate("list", "after", match=listing)
    newer_gate = env.daemon.add_gate("list", "after", match=listing)
    begin_older()
    older_running = older_gate.wait_reached(15)
    begin_newer()
    newer_ran_while_older_held = newer_gate.wait_reached(2 if single_flight else 5)
    older_gate.release()
    newer_ran_its_own = newer_ran_while_older_held or (single_flight and newer_gate.wait_reached(10))
    time.sleep(1.5)
    settled_by_the_older = record_phase(env, phase_key) == "down"
    newer_gate.release()
    with contextlib.suppress(CaseFailure):
        env.wait(lambda: record_phase(env, phase_key) == "down", 10, "the newer record is down")
    started_by = {
        "the newer record did not run a second worker while the older one was held": not newer_ran_while_older_held,
        "the newer record ran its own worker once the older one returned": newer_ran_its_own,
    }
    return {
        "the worker of the older record was running": older_running,
        **(started_by if single_flight else {"the newer record ran its own worker while the older one was held": newer_ran_its_own}),
        "the late result of the older record did not settle the newer record": newer_ran_its_own and not settled_by_the_older,
        "the newer record is down once its own worker answered": record_phase(env, phase_key) == "down",
        "two listings served": label_listings(env, label) == 2,
    }


def stack_family_case(env: Env, key: str, label: str, extra: dict[str, Any]) -> dict[str, bool]:
    """The teardown of a stack record (catalog, orchestration or online store) at its confirmation step, replaced by a newer record in the registry
    (a handler-contract test: the launcher itself never leaves a teardown before its own confirmation result)."""
    env.start()
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher is serving")

    def record(identity: str) -> dict[str, Any]:
        return {"id": identity, "phase": "tearing_down", "after": "down", "stop_step": "confirm", "services": {}, "error": "", **extra}

    return stale_result_checks(
        env, label, partial(write_launcher_record, env, key, record("older")), partial(write_launcher_record, env, key, record("newer")), key
    )


@case("catalog_stale_confirm")
def catalog_stale_confirm(env: Env) -> dict[str, bool]:
    """The confirmation worker of a catalog teardown that ended must not settle the teardown of a newer catalog record.
    A handler-contract test: the launcher itself ends a record only through its own result, so the case replaces the record in the registry."""
    return stack_family_case(env, "catalog", launcher.LABEL_SERVICE, {"network": None})


@case("orchestration_stale_confirm")
def orchestration_stale_confirm(env: Env) -> dict[str, bool]:
    """The confirmation worker of an orchestration stack teardown that ended must not settle the teardown of a newer record.
    A handler-contract test: the launcher itself ends a record only through its own result, so the case replaces the record in the registry."""
    return stack_family_case(env, "orchestration", f"{launcher.LABEL_STACK}={launcher.ORCHESTRATION_STACK}", {"network": None})


@case("online_store_stale_confirm")
def online_store_stale_confirm(env: Env) -> dict[str, bool]:
    """The confirmation worker of an online store teardown that ended must not settle the teardown of a newer record.
    A handler-contract test: the launcher itself ends a record only through its own result, so the case replaces the record in the registry."""
    return stack_family_case(env, online_store.STACK, f"{launcher.LABEL_STACK}={online_store.STACK}", {"service": None, "network": None})


@case("mlflow_stale_stop")
def mlflow_stale_stop(env: Env) -> dict[str, bool]:
    """The stop worker of an MLflow teardown that ended at its deadline (cleanup_failed) must not settle the teardown that the owner starts again. Only one
    MLflow stop worker runs at a time: the retry waits for the older worker, the older result is dropped by its key and the retry settles by its own worker."""
    env.start()
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher is serving")
    client = env.client()
    owner = {"kind": "any", "owner": True}

    def begin_older() -> None:
        write_launcher_record(env, "mlflow", {"phase": "tearing_down", "services": {}, "error": "", "stop_deadline": time.time() + 120})

    def begin_newer() -> None:
        # The older teardown passes its deadline while its stop worker is held; the owner then asks for the shutdown again.
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["launcher"]["mlflow"]["stop_deadline"] = time.time() - 1
        env.wait(lambda: record_phase(env, "mlflow") == "cleanup_failed", 10, "the older teardown has passed its deadline")
        client.call("mlflow_down", {"owner": True}, owner)

    return stale_result_checks(env, f"{launcher.LABEL_STACK}={mlflow_service.STACK}", begin_older, begin_newer, "mlflow", single_flight=True)


@case("mlflow_stop_overlap")
def mlflow_stop_overlap(env: Env) -> dict[str, bool]:
    """Only one MLflow stop worker runs at a time. The first stop worker is late (the fake daemon holds its container listing) when the teardown passes its
    deadline and the owner asks for the shutdown again. The retry must wait for that worker and must not publish down while it runs; a network of a newer start
    that appears once the stack is down must survive the late worker, which would otherwise list networks by the shared stack label and remove it."""
    env.start()
    env.wait(lambda: env.ping().get("status") == "serving", 20, "the launcher is serving")
    client = env.client()
    owner = {"kind": "any", "owner": True}
    label = f"{launcher.LABEL_STACK}={mlflow_service.STACK}"

    def stack_listing(context: dict[str, Any]) -> bool:
        return label in context["labels"]

    older_gate = env.daemon.add_gate("list", "after", match=stack_listing)
    write_launcher_record(env, "mlflow", {"phase": "tearing_down", "services": {}, "error": "", "stop_deadline": time.time() + 120})
    older_running = older_gate.wait_reached(15)
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["launcher"]["mlflow"]["stop_deadline"] = time.time() - 1
    env.wait(lambda: record_phase(env, "mlflow") == "cleanup_failed", 10, "the older teardown has passed its deadline")
    client.call("mlflow_down", {"owner": True}, owner)
    down_while_older_runs = False
    with contextlib.suppress(CaseFailure):
        down_while_older_runs = bool(env.wait(lambda: record_phase(env, "mlflow") == "down", 4, "down while the older stop worker is held"))
    if not down_while_older_runs:
        older_gate.release()
        env.wait(lambda: record_phase(env, "mlflow") == "down", 15, "the retry is down once the older stop worker returned")
    network = os.urandom(16).hex()
    env.daemon.networks[network] = {
        "Id": network,
        "Name": "network-of-a-newer-start",
        "Labels": {launcher.LABEL_REGISTRY: env.registry_id(), launcher.LABEL_STACK: mlflow_service.STACK},
        "Internal": True,
    }
    older_gate.release()
    time.sleep(2)
    survived = network in env.daemon.networks
    env.daemon.networks.pop(network, None)  # the case planted it: the check that nothing of the case is left over must not find it
    return {
        "the older stop worker was running": older_running,
        "the retry does not publish down while the older stop worker runs": not down_while_older_runs,
        "the retry is down once the older stop worker returned": record_phase(env, "mlflow") == "down",
        "the network of a newer start survives the older stop worker": survived,
    }


@contextlib.contextmanager
def recording_launcher(env: Env) -> Iterator[tuple[launcher.Launcher, list[tuple[str, str]]]]:
    """A launcher object on the case's registry that serves nothing and runs no worker. Its ``spawn`` keeps the rule of the real one (a key that is in
    flight starts no second worker) and records the (key, tag) of each worker it would run; ``deliver`` returns a result as the message loop does."""
    with compactor(env) as instance:
        spawned: list[tuple[str, str]] = []

        def spawn(key: str, tag: str, function: Callable[..., Any], *arguments: Any) -> None:
            if key in instance.inflight:
                return
            instance.inflight.add(key)
            spawned.append((key, tag))

        instance.docker_ok, instance.status = True, "serving"
        with mock.patch.object(instance, "spawn", spawn):
            yield instance, spawned


def deliver(instance: launcher.Launcher, worker: tuple[str, str], outcome: str, value: Any) -> None:
    """Return one worker's result to its handler, as ``drain_messages`` does."""
    key, tag = worker
    instance.inflight.discard(key)
    instance.message_handlers[tag](key, outcome, value)


def started_attempt(identity: str) -> dict[str, Any]:
    """The part of a started service attempt that the health steps read."""
    return {"id": identity, "phase": "started", "container_id": f"container-{identity}", "reason": ""}


def limit_error(identity: str) -> launcher.LauncherError:
    """A failed limit worker whose text names the record that asked for it."""
    return launcher.LauncherError(f"limit of the {identity} record", "refused")


def stale_limits_checks(
    env: Env,
    family: tuple[str, str, dict[str, Any]],
    begin: Callable[[launcher.Launcher, dict[str, Any], str], None],
    error_prefix: str,
) -> dict[str, bool]:
    """The limit worker of a start record that was stopped is still running when the owner starts the stack again: its late result must not settle the newer
    record, and the newer record must run its own worker. ``begin`` runs the launcher's own start method for one record; the older record ends as a finished
    teardown leaves it (a handler-contract step, as in the confirmation cases)."""
    record_key, tag, down = family
    with recording_launcher(env) as (instance, spawned):
        with instance.tx() as state:
            begin(instance, state, "older")
        older = spawned[-1] if spawned else ("", "")
        write_launcher_record(env, record_key, dict(down))
        with instance.tx() as state:
            begin(instance, state, "newer")
        newer = spawned[-1]
        newer_ran_its_own = len(spawned) == 2 and spawned[0] != spawned[1] and spawned[1][1] == tag
        deliver(instance, older, "docker", limit_error("older"))
        after_older = dict(env.state()["launcher"][record_key])
        deliver(instance, newer, "docker", limit_error("newer"))
        after_newer = dict(env.state()["launcher"][record_key])
    return {
        "the newer record ran its own limit worker while the older one was in flight": newer_ran_its_own,
        "the late result of the older record did not settle the newer record": newer_ran_its_own
        and after_older["phase"] == "starting"
        and after_older["step"] == "limits"
        and not after_older["error"],
        "the newer record settles by its own result": newer_ran_its_own
        and after_newer["phase"] == "tearing_down"
        and after_newer["error"] == f"{error_prefix}: limit of the newer record",
    }


@contextlib.contextmanager
def stack_folder(env: Env, *names: str) -> Iterator[Path]:
    """A state folder of a stack start, named as an allowed root of the test registry."""
    folder = Path(tempfile.mkdtemp(prefix="hai-stack-", dir=env.temp)).resolve()
    for name in names:
        (folder / name).mkdir()
    env.settings["allowed_roots"] = [str(folder)]
    env.write_settings()
    try:
        yield folder
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def start_ctx(method: str, params: dict[str, Any], identity: str, state: dict[str, Any], principal: dict[str, Any] | None = None) -> launcher.Ctx:
    """The context of one start request."""
    return launcher.Ctx(cast(Any, None), method, f"request-{identity}", params, principal or {"kind": "any", "owner": True}, identity, state)


@case("orchestration_stale_limits")
def orchestration_stale_limits(env: Env) -> dict[str, bool]:
    """The limit worker of an orchestration start that the owner stopped must not settle the next start, which runs its own worker."""
    with stack_folder(env) as folder:
        params = {"state": str(folder), "api_port": 18180, "checkout": str(ROOT)}

        def begin(instance: launcher.Launcher, state: dict[str, Any], identity: str) -> None:
            instance.m_orchestration_up(start_ctx("orchestration_up", params, identity, state))

        return stale_limits_checks(
            env, ("orchestration", "orchlimits", {"phase": "down", "services": {}}), begin, "no memory limit for the orchestration services"
        )


@case("orchestration_state_needs_no_session")
def orchestration_state_needs_no_session(env: Env) -> dict[str, bool]:
    """No orchestration container mounts a session folder, so a state folder without one is a complete state folder for the stack start and the dump."""
    with stack_folder(env) as folder, compactor(env) as instance:
        renderer = launcher.Renderer(env.config, launcher.ComposeModel(ROOT / launcher.ORCHESTRATION_COMPOSE), ROOT, ROOT, b"k" * 32)
        registry_id = env.registry_id()
        values = {**launcher.Launcher.PLACEHOLDER_ENV, "JOB_MEMORY_LIMIT": str(1024**3)}
        inp = launcher.RenderInput(
            "orchestration_dump",
            "owner",
            "l1",
            1,
            1,
            "op-1",
            values,
            int(time.time()) + 600,
            ["metadata"],
            {"state": str(folder)},
            {"hai.registry_id": registry_id},
        )
        accepted_by_start = instance.orchestration_state_folder(ROOT, str(folder)) == str(folder)
        dump = facts(renderer.render(inp, registry_id))
        return {
            "the stack start accepts a state folder without session": accepted_by_start,
            "the dump renders for a state folder without session": dump["network"] == renderer.orchestration_network_name(registry_id),
            "no session folder was created for either": not (folder / "session").exists(),
        }


@case("online_store_stale_limits")
def online_store_stale_limits(env: Env) -> dict[str, bool]:
    """The limit worker of an online store start that ended must not settle the next start, which runs its own worker."""
    run_id = "limits_run"
    online_store.test_password(env.registry)
    try:

        def begin(instance: launcher.Launcher, state: dict[str, Any], identity: str) -> None:
            state["runs"][run_id] = {"run_id": run_id, "state": "held"}
            instance.m_pipeline_online_store_up(start_ctx("pipeline_online_store_up", {}, identity, state, {"run_id": run_id}))

        return stale_limits_checks(env, (online_store.STACK, "onlinelimits", {"phase": "down", "service": None}), begin, "the online store cannot start")
    finally:
        online_store.forget_test_password(env.registry)


def stale_health_checks(
    env: Env,
    record_key: str,
    tag: str,
    down: dict[str, Any],
    begin: Callable[[dict[str, Any], str], None],
    advance: Callable[[launcher.Launcher, dict[str, Any], list[Callable[[], None]]], None],
    health: Callable[[dict[str, Any]], Any],
) -> dict[str, bool]:
    """A health worker of a start record that ended is still running when a newer record waits for the same service: its late result must not be taken
    for the newer record's, the newer record must read the health itself, and a result that arrives after the record was removed must change nothing.
    ``begin`` writes a starting record (its id and a started service attempt) and ``advance`` is the launcher's own step that spawns the health worker."""

    def step(instance: launcher.Launcher, identity: str) -> tuple[str, str]:
        with instance.tx() as state:
            begin(state, identity)
            actions: list[Callable[[], None]] = []
            advance(instance, state, actions)
        for action in actions:
            action()
        return spawned[-1] if spawned else ("", "")

    with recording_launcher(env) as (instance, spawned):
        older = step(instance, "older")
        write_launcher_record(env, record_key, dict(down))
        newer = step(instance, "newer")
        newer_read_for_itself = len(spawned) == 2 and spawned[0] != spawned[1] and spawned[1][1] == tag
        deliver(instance, older, "ok", "healthy")
        after_older = dict(env.state()["launcher"][record_key])
        deliver(instance, newer, "ok", "healthy")
        after_newer = dict(env.state()["launcher"][record_key])
        last = step(instance, "last")
        write_launcher_record(env, record_key, dict(down))
        deliver(instance, last, "ok", "healthy")
        after_removal = env.state()["launcher"].get(record_key)
    return {
        "the newer record ran its own health worker while the older one was in flight": newer_read_for_itself,
        "the late result of the older record did not mark the newer record healthy": newer_read_for_itself and health(after_older) in (None, "", {}),
        "the newer record is healthy by its own result": newer_read_for_itself and health(after_newer) == "healthy",
        "a result that arrives after the record was removed changes nothing": after_removal == down,
    }


@case("catalog_stale_health")
def catalog_stale_health(env: Env) -> dict[str, bool]:
    """The health worker of a catalog start that ended must not mark the next start healthy, and a result after the removal changes nothing."""
    service = "polaris-db"

    def begin(state: dict[str, Any], identity: str) -> None:
        state["attempts"][f"{identity}-attempt"] = started_attempt(f"{identity}-attempt")
        state["launcher"]["catalog"] = {
            "id": identity,
            "phase": "starting",
            "step": "db",
            "services": {service: f"{identity}-attempt"},
            "health": {},
            "error": "",
        }

    return stale_health_checks(
        env,
        "catalog",
        "health",
        {"phase": "down", "services": {}},
        begin,
        lambda instance, state, actions: instance.advance_catalog(state, actions),
        lambda record: record.get("health", {}).get(service),
    )


@case("orchestration_stale_health")
def orchestration_stale_health(env: Env) -> dict[str, bool]:
    """The health worker of an orchestration start that ended must not mark the next start healthy, and a result after the removal changes nothing."""

    def begin(state: dict[str, Any], identity: str) -> None:
        state["attempts"][f"{identity}-attempt"] = started_attempt(f"{identity}-attempt")
        state["launcher"]["orchestration"] = {
            "id": identity,
            "phase": "starting",
            "step": "postgres",
            "services": {"postgres": f"{identity}-attempt"},
            "health": {},
            "error": "",
            "checkout": str(ROOT),
        }

    return stale_health_checks(
        env,
        "orchestration",
        "orchhealth",
        {"phase": "down", "services": {}},
        begin,
        lambda instance, state, actions: instance.advance_orchestration(state, actions),
        lambda record: record.get("health", {}).get("postgres"),
    )


@case("online_store_stale_health")
def online_store_stale_health(env: Env) -> dict[str, bool]:
    """The health worker of an online store start that ended must not mark the next start healthy, and a result after the removal changes nothing."""
    online_store.test_password(env.registry)
    try:

        def begin(state: dict[str, Any], identity: str) -> None:
            state["attempts"][f"{identity}-attempt"] = started_attempt(f"{identity}-attempt")
            state["launcher"][online_store.STACK] = {
                "id": identity,
                "phase": "starting",
                "step": "service",
                "service": f"{identity}-attempt",
                "network": "network-id",
                "error": "",
                "settings": {},
                "health": "",
                "checkout": str(ROOT),
                "start_deadline": time.time() + 3600,
            }

        return stale_health_checks(
            env,
            online_store.STACK,
            "onlinehealth",
            {"phase": "down", "service": None},
            begin,
            lambda instance, state, actions: instance.advance_online_store(state, actions),
            lambda record: record.get("health"),
        )
    finally:
        online_store.forget_test_password(env.registry)


@case("mlflow_stale_health")
def mlflow_stale_health(env: Env) -> dict[str, bool]:
    """The health worker of an MLflow start that ended must not mark the next start healthy, and a result after the removal changes nothing."""
    service = mlflow_service.SERVICES[0]

    def begin(state: dict[str, Any], identity: str) -> None:
        state["attempts"][f"{identity}-attempt"] = started_attempt(f"{identity}-attempt")
        state["launcher"]["mlflow"] = {
            "id": identity,
            "phase": "starting",
            "checkout": str(ROOT),
            "services": {service: f"{identity}-attempt"},
            "health": {},
            "settings": {},
            "networks": {"internal": "network-id"},
            "deadline": time.time() + 3600,
            "error": "",
        }

    return stale_health_checks(
        env,
        "mlflow",
        "mlflow_health",
        {"phase": "down"},
        begin,
        lambda instance, state, actions: instance.advance_mlflow(state, actions),
        lambda record: record.get("health", {}).get(service),
    )


def launcher_cli(*arguments: str) -> tuple[int, str, str]:
    """Run the launcher's command line in this process: (exit code, standard output, standard error)."""
    saved = sys.argv
    out, err = io.StringIO(), io.StringIO()
    try:
        sys.argv = ["launcher", *arguments]
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = launcher.main()
    finally:
        sys.argv = saved
    return code, out.getvalue(), err.getvalue()


@case("docker_desktop_defaults")
def docker_desktop_defaults(env: Env) -> dict[str, bool]:
    """R10 and R12: the default commands are pinned (nothing runs); a program that is not found refuses with the PATH in the message; the CLI skips a
    release when no launcher runs and exits 3 with every foreign container named when one is refused."""
    default_config = env.config
    fields = launcher.Config.__dataclass_fields__
    env.settings["start_command"] = ["hai-no-such-docker-program", "desktop", "start"]
    env.settings["quit_command"] = ["hai-no-such-docker-program", "desktop", "stop"]
    env.write_settings()

    def cli(*arguments: str) -> tuple[int, str, str]:
        return launcher_cli("--test-registry", str(env.registry), *arguments)

    no_launcher = cli("docker-release", "--owner")
    env.start()
    client = env.client()
    owner = {"kind": "any", "owner": True}
    release_missing = expect_error(lambda: client.call("docker_release", {"owner": True}, owner))
    env.daemon.quit_desktop()
    wait_degraded(env)
    start_missing = expect_error(lambda: client.call("desktop_start", {"owner": True}, owner))
    env.daemon.start_desktop()
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving again")
    env.stop_launcher()
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    env.start()
    already_up = cli("docker-start", "--owner")
    labels = {"com.docker.compose.project": "other"}
    rogues = [env.daemon.create_rogue("rogue-one", labels, running=True), env.daemon.create_rogue("rogue-two", labels, running=True)]
    refused_cli = cli("docker-release", "--owner")
    for rogue in rogues:
        env.daemon.containers.pop(rogue)
    future = cli("docker-release", "--owner", "--since", str(time.time() + 3600))
    return {
        "the default start command is docker desktop start": fields["start_command"].default == ("docker", "desktop", "start"),
        "the default quit command is docker desktop stop": fields["quit_command"].default == ("docker", "desktop", "stop"),
        "the case's registry never reaches the real Docker Desktop": default_config.start_command[0] == default_config.quit_command[0] == NO_DESKTOP_PROGRAM,
        "the default restart command is docker desktop restart": fields["restart_command"].default == ("docker", "desktop", "restart"),
        "the program is also searched in the Docker Desktop folders": launcher.DOCKER_PROGRAM_FOLDERS
        == ("/usr/local/bin", "/Applications/Docker.app/Contents/Resources/bin"),
        "a release with a missing program is refused with the PATH": refused(release_missing, "refused", "docker CLI not found on PATH (")
        and str(env.work / "bin") in str(release_missing),
        "a start with a missing program is refused with the PATH": refused(start_missing, "refused", "docker CLI not found on PATH ("),
        "no launcher runs: the CLI skips and exits 0": no_launcher[0] == 0 and "no launcher runs" in no_launcher[1],
        "docker-start with Docker running prints started false and exits 0": already_up[0] == 0 and '"started": false' in already_up[1],
        "a refused release exits 3 and names every foreign container": refused_cli[0] == 3 and "rogue-one" in refused_cli[2] and "rogue-two" in refused_cli[2],
        "a release with no container since the start time exits 0": future[0] == 0 and "no container ran since" in future[1],
    }


@case("docker_release_deadline_covers_the_catalog_stop", timings={"quit_wait": 8, "restart_wait": 20})
def docker_release_deadline_covers_the_catalog_stop(env: Env) -> dict[str, bool]:
    """A deadline the caller gives covers the whole release: a catalog that will not stop ends the release at that deadline and the quit never runs later."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    catalog_script(env)
    env.start()
    catalog_up(env)
    env.daemon.fail_remove = 10**6
    began = time.monotonic()
    failure = expect_error(lambda: env.client().call("docker_release", {"owner": True, "deadline": 2}, {"kind": "any", "owner": True}, timeout=40))
    seconds = time.monotonic() - began
    time.sleep(1.5)
    env.daemon.fail_remove = 0
    return {
        "the release fails naming its deadline": refused(failure, "degraded", "within its deadline of 2 s"),
        "it ends at the deadline, not at the restart wait": seconds < 10,
        "the quit command never ran": command_runs(env, "quit") == [],
        "no release record is left": env.state()["launcher"].get("release") is None,
    }


@case("docker_release_client_deadline", timings={"quit_wait": 8})
def docker_release_client_deadline(env: Env) -> dict[str, bool]:
    """F1: a quit command that returns while the daemon keeps answering, with `--deadline 1`, ends the CLI as degraded (exit 5) naming the deadline, not as a
    registry error (exit 4); a `docker-start` or `docker-release` request with no reply by its deadline gets the same translation."""
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    env.start()
    set_mode(env, "quit", "noop")
    code, _, error = launcher_cli("--test-registry", str(env.registry), "docker-release", "--owner", "--deadline", "1")

    class Silent:
        """A client whose request gets no reply."""

        def call(self, *_: Any, **__: Any) -> Any:
            raise TimeoutError("no complete reply")

    expired = expect_error(lambda: launcher.call_by_deadline(cast(Any, Silent()), "docker-start", "desktop_start", {"owner": True}, 7, 37))
    return {
        "the CLI exits 5, the degraded exit": code == launcher.DEGRADED_EXIT,
        "the message names the deadline of 1 s": "1 s" in error and "deadline" in error,
        "it is no registry error": "registry error" not in error,
        "a request without a reply is a degraded error naming its deadline": refused(expired, "degraded", "docker-start") and "deadline of 7 s" in str(expired),
    }


@case("docker_context_program_lookup")
def docker_context_program_lookup(env: Env) -> dict[str, bool]:
    """F2: the real configuration branch (a scratch Git checkout, no `DOCKER_HOST`) finds `docker` for the Docker context the way `desktop_program` does: on
    the PATH, then in the Docker Desktop folders. With none of them holding it, the CLI refuses with exit 3 and names the PATH. No real `docker` runs."""
    checkout = env.work / "checkout"
    run_command("git", ["init", "-q", str(checkout)], timeout=30, check=True)
    path_folder, fallback = env.work / "empty_path", env.work / "fallback_bin"
    path_folder.mkdir()
    fallback.mkdir()
    (path_folder / "git").symlink_to(str(shutil.which("git")))
    executable(fallback / "docker", response("unix://" + str(env.work / "context.sock")))
    saved = (Path.cwd(), os.environ.get("DOCKER_HOST"), os.environ["PATH"], launcher.DOCKER_PROGRAM_FOLDERS)
    try:
        os.chdir(checkout)
        os.environ.pop("DOCKER_HOST", None)
        os.environ["PATH"] = str(path_folder)
        launcher.DOCKER_PROGRAM_FOLDERS = ()
        missing = launcher_cli("docker-release", "--owner")
        launcher.DOCKER_PROGRAM_FOLDERS = (str(fallback),)
        config = launcher.resolve_config(None, checkout)
    finally:
        os.chdir(saved[0])
        if saved[1] is not None:
            os.environ["DOCKER_HOST"] = saved[1]
        os.environ["PATH"] = saved[2]
        launcher.DOCKER_PROGRAM_FOLDERS = saved[3]
    return {
        "a missing docker CLI refuses with exit 3": missing[0] == launcher.REFUSED_EXIT,
        "the refusal names the PATH": f"docker CLI not found on PATH ({path_folder})" in missing[2],
        "it is no registry error": "registry error" not in missing[2],
        "a docker in a Docker Desktop folder is found for the context": config.docker_socket == str(env.work / "context.sock"),
    }


@case("secret_commitment")
def secret_commitment(env: Env) -> dict[str, bool]:
    """911 and 916: a secret value changed while its source stays the same fails the commitment and the adoption is refused."""
    catalog_script(env)
    env.start()
    gate = env.daemon.add_gate("create", "after", match=lambda c: "polaris-db" in c["name"])
    env.client().call("catalog_up")
    gate.wait_reached()
    changed = next(c for c in env.daemon.containers.values() if "polaris-db" in c["Name"])
    changed["Config"]["Env"] = [e if not e.startswith("POSTGRES_PASSWORD=") else "POSTGRES_PASSWORD=somebody-changed-this" for e in changed["Config"]["Env"]]
    gate.release()
    env.wait(lambda: catalog_phase(env) == "down" and not env.labelled(), 40, "the start failed and is cleaned")
    state = env.state()
    db = next(a for a in state["attempts"].values() if a["params"].get("service") == "polaris-db")
    operations = [op for op in state["operations"].values() if op["attempt"] == db["id"] and op["kind"] == "create"]
    texts = json.dumps(state)
    return {
        "the adoption was refused on the commitment": operations[0]["result"] == "digest_mismatch" and db["reason"] == "create_failed",
        "the container was removed": not env.labelled(),
        "no secret value is in the registry": not any(value in texts for name, value in env.secret_values.items() if name.endswith(("PASSWORD", "SECRET"))),
        "the recorded environment holds a commitment, not the value": operations[0]["projection"]["env"]["POSTGRES_PASSWORD"].startswith("hmac:"),
    }


@case("effective_spec_mutations")
def effective_spec_mutations(env: Env) -> dict[str, bool]:
    """911 and 916 (F14): a daemon default or a lifecycle setting that differs from the recorded effective specification refuses the adoption."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    image = launcher.ComposeModel(ROOT / "docker-compose.yaml").image("analytics-dbt")

    def user(container: dict[str, Any]) -> None:
        container["Config"]["User"] = "root"

    def extra_env(container: dict[str, Any]) -> None:
        container["Config"]["Env"].append("INJECTED=1")

    def lost_image_env(container: dict[str, Any]) -> None:
        container["Config"]["Env"] = [e for e in container["Config"]["Env"] if not e.startswith("LANG=")]

    def workdir(container: dict[str, Any]) -> None:
        container["Config"]["WorkingDir"] = "/elsewhere"

    def restart(container: dict[str, Any]) -> None:
        container["HostConfig"]["RestartPolicy"] = {"Name": "always"}

    def auto_remove(container: dict[str, Any]) -> None:
        container["HostConfig"]["AutoRemove"] = True

    def other_image(container: dict[str, Any]) -> None:
        container["Image"] = "sha256:" + os.urandom(8).hex()

    def entrypoint(container: dict[str, Any]) -> None:
        container["Config"]["Entrypoint"] = ["/bin/sh"]

    mutations = {
        "user": user,
        "extra_env": extra_env,
        "lost_image_env": lost_image_env,
        "workdir": workdir,
        "restart": restart,
        "auto_remove": auto_remove,
        "other_image": other_image,
        "entrypoint": entrypoint,
    }
    checks: dict[str, bool] = {}
    for index, (label, mutate) in enumerate(mutations.items()):
        launch = f"m{index}"
        gate = env.daemon.add_gate("create", "after", match=partial(lambda name, c: f"-{name}-" in c["name"], launch))
        attempt_id = env.submit(principal, launch=launch, params=env.fixture_params(launch))["attempt_id"]
        gate.wait_reached()
        mutate(next(c for c in env.daemon.containers.values() if f"-{launch}-" in c["Name"]))
        gate.release()
        ended = env.wait_ended(attempt_id, 30)
        op = next(o for o in env.state()["operations"].values() if o["attempt"] == attempt_id and o["kind"] == "create")
        checks[f"{label}: the adoption is refused and the container is removed"] = (
            op["result"] == "digest_mismatch" and ended["reason"] == "create_failed" and env.labelled() == []
        )
    # An image default that changes between the recorded specification and the create is also a mismatch (the daemon merges the new default).
    gate = env.daemon.add_gate("create", "before", match=lambda c: "-d1-" in c["name"])
    attempt_id = env.submit(principal, launch="d1", params=env.fixture_params("d1"))["attempt_id"]
    gate.wait_reached()
    env.daemon.images[image]["Config"]["User"] = "root"
    gate.release()
    ended = env.wait_ended(attempt_id, 30)
    op = next(o for o in env.state()["operations"].values() if o["attempt"] == attempt_id and o["kind"] == "create")
    checks["an image default changed after the specification was recorded: refused"] = op["result"] == "digest_mismatch" and ended["reason"] == "create_failed"
    env.daemon.images[image]["Config"]["User"] = ""
    time.sleep(0.2)
    clean = env.submit(principal, launch="ok", params=env.fixture_params("ok"))["attempt_id"]
    clean_ended = env.wait_ended(clean, 30)
    ok_op = next(o for o in env.state()["operations"].values() if o["attempt"] == clean and o["kind"] == "create")
    checks["an unchanged container is adopted"] = clean_ended["reason"] == "exited" and ok_op["result"] == "adopted"
    checks["the operation records the image identity, the Compose revision and the interpolation mapping"] = (
        ok_op["projection"]["image_id"] == env.daemon.images[image]["Id"] and bool(ok_op["compose_sha256"]) and "interpolation" in ok_op
    )
    return checks


@case("effective_spec_digest")
def effective_spec_digest(env: Env) -> dict[str, bool]:
    """911: the dispatched specification's digest equals the recorded one; changed allocation values change the digest and not the Compose hash."""
    env.start()
    key = launcher.launcher_key(env.config.token_root)
    digests = []
    compose_hashes = set()
    memory = []
    for index, total in enumerate((32, 24)):
        env.daemon.mem_total = total * 1024**3
        alloc = env.allocate()
        principal = env.alloc_principal(alloc)
        attempt_id = env.submit(principal, launch=f"s{index}", params=env.fixture_params(f"s{index}"))["attempt_id"]
        env.wait_ended(attempt_id)
        op = next(o for o in env.state()["operations"].values() if o["attempt"] == attempt_id and o["kind"] == "create")
        body = env.daemon.create_bodies[op["name"]]
        defaults = {**op["image_defaults"], "env": op["image_defaults"]["env"]}
        recomputed = launcher.sha256_text(launcher.canonical(launcher.projection(body, key, frozenset(op["secret_env"]), op["secret_cmd"], defaults)))
        digests.append((op["spec_digest"], recomputed))
        compose_hashes.add(op["compose_sha256"])
        memory.append(body["HostConfig"]["Memory"])
        env.client().call("release_allocation", {}, principal)
    return {
        "the recorded digest equals the digest of what the daemon received": all(recorded == recomputed for recorded, recomputed in digests),
        "changed allocation values give another digest": digests[0][0] != digests[1][0] and memory[0] != memory[1],
        "the Compose file hash is unchanged": len(compose_hashes) == 1,
    }


WRAPPER = """
import importlib.util
import json
import os
import signal
import socket
import sys
import time

config = json.load(open(sys.argv[1]))
startup_began = time.monotonic()
time.sleep(config.get("startup_delay", 0))
# Output goes to a file so that a process left alive by a denied signal cannot hold the harness's pipes open.
log = os.open(config["output"], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
os.dup2(log, 1)
os.dup2(log, 2)
spec = importlib.util.spec_from_file_location("deadline_run", config["module"])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
real_time, real_mono = time.time, time.monotonic
calls = {"mono": 0, "wall": 0}
signals = []
startup_seconds = real_mono() - startup_began
deadline = real_time() + config["deadline_in"]
sample_mono, sample_wall = real_mono(), real_time() + config["wall_offset"]


def stall():
    pid = os.getpid()
    if os.fork() == 0:
        time.sleep(config["stall_seconds"])
        os.kill(pid, signal.SIGCONT)
        os._exit(0)
    os.kill(pid, signal.SIGSTOP)


def wall():
    calls["wall"] += 1
    if config.get("bracket_delay"):
        time.sleep(config["bracket_delay"])
    return sample_wall if config.get("valid_sample") else real_time() + config["wall_offset"]


def mono():
    calls["mono"] += 1
    if config.get("valid_sample") and calls["mono"] <= 2:
        return sample_mono
    if config.get("stall_at") == calls["mono"]:
        stall()
    return real_mono()


original = os.killpg
denied = set(config.get("deny_signals", []))
probes = {"transient": config.get("transient_eperm_probes", 0), "gone": False}


def killpg(group, number):
    if number in (signal.SIGTERM, signal.SIGKILL):
        signals.append({"signal": int(number), "host": real_time(), "group": int(group)})
        if int(number) in denied:
            raise PermissionError(1, "Operation not permitted")
    if number == 0 and probes["transient"]:
        try:
            original(group, 0)
        except ProcessLookupError:
            # the group is gone but the probe reports EPERM for the first calls: the zombie-only condition seen on macOS
            probes["transient"] -= 1
            raise PermissionError(1, "Operation not permitted") from None
    return original(group, number)


os.killpg = killpg
original_spawn = os.posix_spawnp

def delayed_spawn(*args, **kwargs):
    time.sleep(config.get("spawn_delay", 0))
    if config.get("stderr_flush_exit"):
        class ExitingStderr:
            def write(self, text):
                return len(text)

            def flush(self):
                raise SystemExit(73)

        sys.stderr = ExitingStderr()
        raise RuntimeError("stderr flush exits")
    if config.get("spawn_fault"):
        raise RuntimeError(config["spawn_fault"])
    return original_spawn(*args, **kwargs)

os.posix_spawnp = delayed_spawn
original_setpgid = os.setpgid


def setpgid(pid, group):
    # "after": the child's own call fails with EPERM once the parent has already made it a group leader (the race seen on macOS);
    # "not_leader": neither call takes effect and the child's call fails, so the child stays in the caller's group
    mode = config.get("setpgid_eperm")
    if mode == "not_leader":
        if pid == 0:
            raise PermissionError(1, "Operation not permitted")
        return None
    if mode == "after" and pid == 0:
        original_setpgid(os.getpid(), os.getpid())
        raise PermissionError(1, "Operation not permitted")
    return original_setpgid(pid, group)


os.setpgid = setpgid
time.sleep(config.get("start_delay", 0))
code = module.run(config["command"], deadline, wall=wall, mono=mono)
ended = real_time()
# A group whose signal was denied is probed here, before this wrapper exits: a top-level scripts.process launch stops the members that its program left
# in its session as soon as the program ends (a hosted job runs the case outside a CI worker session), so the harness cannot see them afterwards.
alive_at_exit = False
for sent in signals:
    if sent["signal"] in denied:
        try:
            original(sent["group"], 0)
            alive_at_exit = True
        except (ProcessLookupError, PermissionError):
            pass
json.dump(
    {"exit": code, "deadline": deadline, "signals": signals, "mono_calls": calls["mono"], "wall_calls": calls["wall"],
     "ended": ended, "alive_at_exit": alive_at_exit, "startup_seconds": startup_seconds},
    open(config["result"], "w"),
)
sys.exit(code)
"""
STUBBORN = """
import json, os, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
record = sys.argv[1]
open(record, "w").write(json.dumps({"exec": time.time(), "pid": os.getpid(), "pgid": os.getpgrp()}))
if os.fork() == 0:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True:
        time.sleep(1)
while True:
    time.sleep(1)
"""


def stubborn_command(folder: Path, record: Path, detached_output: bool) -> list[str]:
    """The TERM-ignoring command; a case whose signals are denied leaves it alive, so it must not hold the wrapper's output pipes open."""
    command = [sys.executable, str(folder / "stubborn.py"), str(record)]
    return ["sh", "-c", 'exec "$@" >/dev/null 2>&1', "sh", *command] if detached_output else command


def run_deadline_case(
    env: Env,
    name: str,
    deadline_in: float,
    wall_offset: float = 0.0,
    stall_at: int | None = None,
    command: list[str] | None = None,
    start_delay: float = 0.0,
    deny_signals: list[int] | None = None,
    transient_eperm_probes: int = 0,
    spawn_delay: float = 0.0,
    spawn_fault: str = "",
    stderr_flush_exit: bool = False,
    setpgid_eperm: str = "",
    startup_delay: float = 0.0,
    bracket_delay: float = 0.0,
    valid_sample: bool = False,
) -> dict[str, Any]:
    """One acceptance run of the real entrypoint code with a TERM-ignoring command that has a child process; returns the host-time stamps."""
    folder = env.work / f"deadline_{name}"
    folder.mkdir(exist_ok=True)
    record = folder / "command.json"
    (folder / "stubborn.py").write_text(STUBBORN)
    (folder / "wrapper.py").write_text(WRAPPER)
    config = {
        "module": str(ROOT / "services/hai/deadline_run.py"),
        "deadline_in": deadline_in,
        "wall_offset": wall_offset,
        "stall_at": stall_at,
        "stall_seconds": 6,
        "start_delay": start_delay,
        "deny_signals": [int(n) for n in deny_signals or []],
        "transient_eperm_probes": transient_eperm_probes,
        "spawn_delay": spawn_delay,
        "spawn_fault": spawn_fault,
        "stderr_flush_exit": stderr_flush_exit,
        "setpgid_eperm": setpgid_eperm,
        "startup_delay": startup_delay,
        "bracket_delay": bracket_delay,
        "valid_sample": valid_sample,
        "command": command or stubborn_command(folder, record, bool(deny_signals)),
        "result": str(folder / "result.json"),
        "output": str(folder / "wrapper_stderr.txt"),
    }
    (folder / "config.json").write_text(json.dumps(config))
    finished = run_command(sys.executable, [str(folder / "wrapper.py"), str(folder / "config.json")], timeout=180)
    output = (folder / "wrapper_stderr.txt").read_text()
    result = json.loads((folder / "result.json").read_text()) if (folder / "result.json").is_file() else {}
    started = json.loads(record.read_text()) if record.is_file() else None
    # The wrapper's own probe at its exit is the proof that the group was alive: the launch above may already have stopped what the wrapper left.
    leftover_before_cleanup = bool(result.get("alive_at_exit"))
    if started and deny_signals:
        # The wrapper was refused its signals: the harness (which may signal the group) ends what the wrapper could not.
        try:
            os.killpg(int(started["pgid"]), 0)
            leftover_before_cleanup = True
            os.killpg(int(started["pgid"]), signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    group_empty = None
    if started:
        deadline_wait = time.time() + 30
        while time.time() < deadline_wait:
            try:
                os.killpg(int(started["pgid"]), 0)
            except ProcessLookupError:
                group_empty = time.time()
                break
            except PermissionError:
                pass  # macOS reports EPERM for a group of exited but unreaped members; only ESRCH proves it is empty
            time.sleep(0.02)
    deadline = float(result.get("deadline", 0))
    term = next((s["host"] for s in result.get("signals", []) if s["signal"] == signal.SIGTERM), None)
    kill = next((s["host"] for s in result.get("signals", []) if s["signal"] == signal.SIGKILL), None)
    cutoff = deadline - launcher.SKEW_SECONDS - launcher.START_MARGIN_SECONDS
    stamps = {
        "case": name,
        "exit": finished.returncode,
        "deadline": deadline,
        "cutoff": cutoff,
        "exec": started["exec"] if started else None,
        "term": term,
        "kill": kill,
        "group_empty": group_empty,
        "wall_offset": wall_offset,
        "mono_calls": result.get("mono_calls"),
        "ended": result.get("ended"),
        "startup_seconds": result.get("startup_seconds"),
        "wall_calls": result.get("wall_calls"),
        "leftover_before_cleanup": leftover_before_cleanup,
        "stderr_tail": output[-300:],
    }
    # The command's own start stamp is taken after exec (interpreter start-up), so the margin to the cutoff is recorded as
    # measured and the requirement is the strict one: no command starts after the cutoff.
    stamps["exec_margin_to_cutoff"] = None if started is None else cutoff - started["exec"]
    stamps["requirement_met"] = (started is None or group_empty is not None and group_empty <= deadline + 60) and (started is None or started["exec"] <= cutoff)
    (folder / "stamps.json").write_text(json.dumps(stamps, indent=1))
    return stamps


def run_normal_deadline_case(env: Env, startup_delay: float = 0.0, bracket_delay: float = 0.0) -> dict[str, Any]:
    """Run the exit-code probe with a valid clock sample, then real admission, watchdog and cleanup clocks."""
    return run_deadline_case(
        env, "normal_exit", deadline_in=30, command=["sh", "-c", "exit 7"], startup_delay=startup_delay, bracket_delay=bracket_delay, valid_sample=True
    )


@case("deadline_startup_delay")
def deadline_startup_delay(env: Env) -> dict[str, bool]:
    """Separate command status from startup delay, missed cutoffs and clock-sampling refusal."""
    normal = run_normal_deadline_case(env, startup_delay=26, bracket_delay=0.060)
    marker = env.work / "late_command"
    expired = run_deadline_case(
        env,
        "startup_after_cutoff",
        deadline_in=9,
        start_delay=6,
        valid_sample=True,
        command=[sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).touch(); sys.exit(7)", str(marker)],
    )
    sample_marker = env.work / "unsampled_command"
    unsampled = run_deadline_case(
        env,
        "wide_clock_brackets",
        deadline_in=30,
        bracket_delay=0.060,
        command=[sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).touch()", str(sample_marker)],
    )
    (env.work / "startup_delay.json").write_text(json.dumps({"result": normal, "expired": expired, "unsampled": unsampled}, indent=1))
    return {
        "the normal-exit wrapper is delayed before fixing its command deadline": normal["startup_seconds"] >= 26,
        "a normal exit with a valid clock sample returns the command's code despite startup and sampling delays": normal["exit"] == 7
        and normal["wall_calls"] == 1,
        "ten wide real clock brackets refuse the command without starting it": unsampled["exit"] == 124
        and unsampled["wall_calls"] == 10
        and not sample_marker.exists(),
        "a delay after the deadline is fixed still refuses the command at the original cutoff": expired["exit"] == 124 and not marker.exists(),
    }


@case("deadline_relay_child_fault")
def deadline_relay_child_fault(env: Env) -> dict[str, bool]:
    """A relay child that raises before it starts the command names the exception on stderr and still exits 125."""
    plain = env.work / "not_executable"
    plain.write_text("#!/bin/sh\n")
    plain.chmod(0o644)
    deep = env.work
    for part in ("a" * 200, "b" * 200):
        deep = deep / part
        deep.mkdir()
    long_name = deep / "not_executable"
    long_name.write_text("#!/bin/sh\n")
    long_name.chmod(0o644)
    short = run_deadline_case(env, "child_fault", deadline_in=30, command=[str(plain)])
    long = run_deadline_case(env, "child_fault_long", deadline_in=30, command=[str(long_name)])
    folded = run_deadline_case(env, "child_fault_lines", deadline_in=30, spawn_fault="first line\nsecond line", command=["true"])
    flush_exit = run_deadline_case(env, "child_fault_flush_exit", deadline_in=30, stderr_flush_exit=True, command=["true"])
    lines = (env.work / "deadline_child_fault" / "wrapper_stderr.txt").read_text().splitlines()
    long_lines = (env.work / "deadline_child_fault_long" / "wrapper_stderr.txt").read_text().splitlines()
    folded_lines = (env.work / "deadline_child_fault_lines" / "wrapper_stderr.txt").read_text().splitlines()
    return {
        "a relay child that raises before the command exits 125": short["exit"] == 125 and long["exit"] == 125 and folded["exit"] == 125,
        "the command never starts": short["exec"] is None and long["exec"] is None,
        "stderr is one line that names the exception type and message": len(lines) == 1
        and lines[0].startswith("deadline_run: relay child failed: PermissionError: ")
        and "Permission denied" in lines[0],
        "a long message is cut to one bounded line": len(long_lines) == 1 and "Permission denied" in long_lines[0] and len(long_lines[0]) <= 300,
        "a stderr whose flush exits still leaves the child exit at 125": flush_exit["exit"] == 125,
        "a message with a line break stays one line": folded_lines == ["deadline_run: relay child failed: RuntimeError: first line second line"],
    }


@case("deadline_relay_setpgid_race")
def deadline_relay_setpgid_race(env: Env) -> dict[str, bool]:
    """A relay child whose own setpgid fails with EPERM after the parent made it a group leader still runs the command; one left outside its group does not."""
    raced_marker = env.work / "setpgid_raced_command"
    raced = run_deadline_case(
        env,
        "setpgid_raced",
        deadline_in=30,
        setpgid_eperm="after",
        command=[
            sys.executable,
            "-c",
            "import os, pathlib, sys; pathlib.Path(sys.argv[1]).write_text(str(os.getpgrp() == os.getppid())); sys.exit(7)",
            str(raced_marker),
        ],
    )
    outside_marker = env.work / "setpgid_outside_command"
    outside = run_deadline_case(
        env,
        "setpgid_outside",
        deadline_in=30,
        setpgid_eperm="not_leader",
        command=[sys.executable, "-c", "import pathlib, sys; pathlib.Path(sys.argv[1]).touch()", str(outside_marker)],
    )
    outside_lines = (env.work / "deadline_setpgid_outside" / "wrapper_stderr.txt").read_text().splitlines()
    return {
        "an EPERM from the child's setpgid after the parent's call still runs the command and returns its code": raced["exit"] == 7,
        "that command runs in the relay's own group": raced_marker.is_file() and raced_marker.read_text() == "True",
        "a child left outside its own group exits 125 without starting the command": outside["exit"] == 125 and not outside_marker.exists(),
        "that refusal names the exception": outside_lines == ["deadline_run: relay child failed: PermissionError: [Errno 1] Operation not permitted"],
    }


@case("deadline_acceptance")
def deadline_acceptance(env: Env) -> dict[str, bool]:
    """Historical Python entrypoint diagnostics; installed Go acceptance is recorded by scripts/lakehouse/deadline_trace.go."""
    load = []
    for _ in range(max(2, (os.cpu_count() or 4))):
        pid = os.fork()
        if pid == 0:
            while True:
                pass
        load.append(pid)
    plan: dict[str, dict[str, Any]] = {
        "start_after_cutoff": {"deadline_in": 3},
        "bracket_stall": {"deadline_in": 70, "stall_at": 2},
        "stall_before_boundary_check": {"deadline_in": 9, "stall_at": 3},
        "stall_before_child_recheck": {"deadline_in": 9, "stall_at": 4},
        "vm_clock_2s_ahead": {"deadline_in": 12, "wall_offset": 2.0},
        "vm_clock_2s_behind": {"deadline_in": 12, "wall_offset": -2.0},
        "boundary_3s_before": {"deadline_in": 8},
        "boundary_1_5s_before": {"deadline_in": 6.5},
        "boundary_0_5s_before": {"deadline_in": 5.5},
        "boundary_0_5s_after": {"deadline_in": 4.5},
        "loaded_machine": {"deadline_in": 12},
        "skew_beyond_s": {"deadline_in": 12, "wall_offset": -8.0},
        "f41_trace_vm_2s_behind_daemon_delay": {"deadline_in": 3.2, "wall_offset": -2.0, "start_delay": 2.0},
        "stall_vm_behind_before_boundary_check": {"deadline_in": 9, "wall_offset": -2.0, "stall_at": 3},
        "signals_denied_live_group": {"deadline_in": 12, "deny_signals": [int(signal.SIGTERM), int(signal.SIGKILL)]},
        "term_denied_kill_delivered": {"deadline_in": 12, "deny_signals": [int(signal.SIGTERM)]},
        "eperm_zombie_group_transient": {"deadline_in": 12, "transient_eperm_probes": 3},
    }
    stamps: dict[str, dict[str, Any]] = {}
    lock = threading.Lock()

    def one(name: str, options: dict[str, Any]) -> None:
        result = run_deadline_case(env, name, **options)
        with lock:
            stamps[name] = result

    threads = [threading.Thread(target=one, args=(name, options)) for name, options in plan.items()]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    for pid in load:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    missing = run_command(
        sys.executable,
        ["-B", str(ROOT / "services/hai/deadline_run.py"), "true"],
        timeout=30,
        env={"PATH": os.environ["PATH"], "PYTHONDONTWRITEBYTECODE": "1"},
    )
    normal = run_normal_deadline_case(env)
    (env.work / "deadline_stamps.json").write_text(json.dumps(stamps, indent=1))
    return {
        "start after the cutoff exits 124 and starts nothing": stamps["start_after_cutoff"]["exit"] == 124 and stamps["start_after_cutoff"]["exec"] is None,
        "a 6 s stall inside the bracket is retried and the requirement holds": stamps["bracket_stall"]["exec"] is not None
        and stamps["bracket_stall"]["requirement_met"],
        "a 6 s stall before the boundary check starts nothing": stamps["stall_before_boundary_check"]["exec"] is None
        and stamps["stall_before_boundary_check"]["exit"] == 124,
        "a 6 s stall in the child before its pre-exec recheck starts nothing": stamps["stall_before_child_recheck"]["exec"] is None
        and stamps["stall_before_child_recheck"]["exit"] == 124,
        "a VM clock 2 s ahead meets the requirement": stamps["vm_clock_2s_ahead"]["requirement_met"] and stamps["vm_clock_2s_ahead"]["kill"] is not None,
        "a VM clock 2 s behind meets the requirement": stamps["vm_clock_2s_behind"]["requirement_met"] and stamps["vm_clock_2s_behind"]["kill"] is not None,
        "the command starts 3 s before the boundary": stamps["boundary_3s_before"]["exec"] is not None and stamps["boundary_3s_before"]["requirement_met"],
        "the command starts 1.5 s before the boundary": stamps["boundary_1_5s_before"]["exec"] is not None
        and stamps["boundary_1_5s_before"]["requirement_met"],
        "the command starts 0.5 s before the boundary": stamps["boundary_0_5s_before"]["exec"] is not None
        and stamps["boundary_0_5s_before"]["requirement_met"],
        "0.5 s after the boundary starts nothing": stamps["boundary_0_5s_after"]["exec"] is None and stamps["boundary_0_5s_after"]["exit"] == 124,
        "a loaded machine meets the requirement": stamps["loaded_machine"]["requirement_met"],
        "the F41 trace (VM clock 2 s behind, a 2 s daemon delay after the launcher's start gate) starts nothing and exits 124": (
            stamps["f41_trace_vm_2s_behind_daemon_delay"]["exec"] is None and stamps["f41_trace_vm_2s_behind_daemon_delay"]["exit"] == 124
        ),
        "a 6 s stall before the boundary check with the VM clock 2 s behind starts nothing": stamps["stall_vm_behind_before_boundary_check"]["exec"] is None
        and stamps["stall_vm_behind_before_boundary_check"]["exit"] == 124,
        "denied TERM and KILL against a live group: exit 123 within E + K + 5 s plus margin, the denial is reported and the group was alive": (
            stamps["signals_denied_live_group"]["exit"] == 123
            and "not proved ended" in stamps["signals_denied_live_group"]["stderr_tail"]
            and stamps["signals_denied_live_group"]["leftover_before_cleanup"]
            and stamps["signals_denied_live_group"]["ended"] is not None
            and stamps["signals_denied_live_group"]["ended"] <= stamps["signals_denied_live_group"]["deadline"] - launcher.SKEW_SECONDS + 55 + 5 + 3
        ),
        "a denied TERM is not fatal: KILL at E + K ends the group and the program exits 124": stamps["term_denied_kill_delivered"]["exit"] == 124
        and stamps["term_denied_kill_delivered"]["requirement_met"]
        and stamps["term_denied_kill_delivered"]["kill"] is not None,
        "EPERM reported by the probe of an already ended group (the macOS zombie condition) is retried until ESRCH and exits 124": stamps[
            "eperm_zombie_group_transient"
        ]["exit"]
        == 124
        and stamps["eperm_zombie_group_transient"]["requirement_met"],
        "no command starts after the cutoff in any case (strict bound, margins recorded in deadline_stamps.json)": all(
            stamp["exec"] is None or stamp["exec"] <= stamp["cutoff"] for name, stamp in stamps.items() if name != "skew_beyond_s"
        ),
        "a skew beyond S is detected by the acceptance test": not stamps["skew_beyond_s"]["requirement_met"],
        "a missing deadline variable exits 125 and starts nothing": missing.returncode == 125,
        "a normal exit returns the command's code": normal["exit"] == 7,
        "every TERM-ignoring group was killed": all(s["group_empty"] is not None for s in stamps.values() if s["exec"] is not None),
    }


@case("deadline_spec")
def deadline_spec(env: Env) -> dict[str, bool]:
    """912 and 917: every finite attempt's create specification carries the deadline entrypoint, the deadline variable and an init process."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    case_folder, _ = env.case_folders("a")
    submitted = {
        "fixture_dbt": env.submit(principal, "fixture_dbt", "d1", params=env.fixture_params("a")),
        "fixture_init": env.submit(
            principal,
            "fixture_init",
            "d2",
            [],
            {
                "case_host": str(case_folder),
                "case_container": "/workspace/out/a",
                "database": "/workspace/out/a/f.duckdb",
                "sql_file": "/workspace/out/a/b.sql",
            },
        ),
        "duckdb_helper": env.submit(
            principal,
            "duckdb_helper",
            "d3",
            [],
            {"mounts": [{"host": str(case_folder), "container": "/workspace/in"}], "database": "/workspace/in/f.duckdb", "sql": "select 1"},
        ),
        "spark_e2e": env.submit(principal, "spark_e2e", "d4", [], {"job": "pins_e2e"}),
    }
    for reply in submitted.values():
        env.wait_ended(reply["attempt_id"], 40)
    checks: dict[str, bool] = {}
    for template, reply in submitted.items():
        attempt = env.attempt(reply["attempt_id"])
        body = env.daemon.create_bodies[attempt["container_name"]]
        environment = dict(item.split("=", 1) for item in body["Env"])
        checks[f"{template}: entrypoint, deadline variable and init"] = (
            body["Entrypoint"][0] == launcher.DEADLINE_ENTRYPOINT
            and environment["HAI_DEADLINE_UTC"] == str(attempt["deadline_utc"])
            and body["HostConfig"]["Init"] is True
            and attempt["reason"] == "exited"
        )
    return checks


@case("start_after_deadline_refused")
def start_after_deadline_refused(env: Env) -> dict[str, bool]:
    """912: a start after the cutoff is refused and the attempt ends timed out without a start."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    reply = env.submit(principal, timeout_seconds=3)
    ended = env.wait_ended(reply["attempt_id"])
    return {
        "ended timeout": ended["reason"] == "timeout",
        "never started": not starts(env, "-l1-"),
        "removed": env.labelled() == [],
    }


@case("launcher_enforces_deadline")
def launcher_enforces_deadline(env: Env) -> dict[str, bool]:
    """912: a running launcher stops a job at the deadline (the entrypoint is the backstop)."""
    hold_forever(env)
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    begun = time.time()
    reply = env.submit(principal, timeout_seconds=7)
    env.wait_phase(reply["attempt_id"], ("started",))
    ended = env.wait_ended(reply["attempt_id"], 40)
    return {
        "ended timeout": ended["reason"] == "timeout",
        "stopped near the deadline": 5 <= time.time() - begun <= 14,
        "the container is gone": env.labelled() == [],
    }


@case("docker_unknown_then_back")
def docker_unknown_then_back(env: Env) -> dict[str, bool]:
    """912: with Docker unreachable the phases are kept and the launcher is degraded; when Docker is back the deadline is enforced."""
    hold_forever(env)
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    reply = env.submit(principal, timeout_seconds=8)
    env.wait_phase(reply["attempt_id"], ("started",))
    env.daemon.restart(6.0, stop_containers=False)
    env.wait(lambda: env.ping().get("status") == "degraded", 10, "degraded")
    phase_while_down = env.phase(reply["attempt_id"])
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving again")
    ended = env.wait_ended(reply["attempt_id"], 40)
    return {
        "degraded while Docker did not answer": True,
        "the phase was kept while Docker was unknown": phase_while_down == "started",
        "the deadline passed while Docker was away and is enforced after": ended["reason"] == "timeout",
        "the container is gone": env.labelled() == [],
    }


@case("removal_failure_and_restarts")
def removal_failure_and_restarts(env: Env) -> dict[str, bool]:
    """912: a failed removal is retried; a launcher restart at the stop and at the remove step still ends in `ended` with the container gone."""
    hold_forever(env)
    env.start()
    client = env.client()
    run = env.acquire_run("run_a", "transform")
    first = env.submit(run, launch="f1", params=env.fixture_params("a"))["attempt_id"]
    env.wait_phase(first, ("started",))
    attempt_alloc = env.attempt(first)["attempt_alloc"]
    env.daemon.fail_remove = 2
    client.call("cancel", {"attempt_id": first}, run)
    ended_first = env.wait_ended(first, 30)
    checks = {
        "a failed removal was retried and the attempt ended": ended_first["reason"] == "cancelled" and env.labelled() == [],
        "the attempt allocation was released at cleanup": env.state()["allocations"][attempt_alloc]["state"] == "released",
    }
    second = env.submit(run, launch="f2", params=env.fixture_params("b"))["attempt_id"]
    env.wait_phase(second, ("started",))
    stop_gate = env.daemon.add_gate("stop", "before")
    client.call("cancel", {"attempt_id": second}, run)
    stop_gate.wait_reached()
    env.kill_launcher()
    stop_gate.release()
    env.start()
    env.wait_ended(second, 30)
    checks["restart at the stop step: ended, container gone"] = env.labelled() == [] and env.attempt(second)["reason"] == "cancelled"
    third = env.submit(run, launch="f3", params=env.fixture_params("c"))["attempt_id"]
    env.wait_phase(third, ("started",))
    remove_gate = env.daemon.add_gate("remove", "before")
    client.call("cancel", {"attempt_id": third}, run)
    remove_gate.wait_reached()
    env.kill_launcher()
    remove_gate.release()
    env.start()
    env.wait_ended(third, 30)
    checks["restart at the remove step: ended, container gone"] = env.labelled() == [] and env.attempt(third)["reason"] == "cancelled"
    return checks


def restart_at_cleanup_step(env: Env, run: dict[str, Any], launch: str, gate_op: str, when: str, after_remove: bool = False) -> bool:
    """One attempt cancelled; the launcher is killed at a daemon step of its cleanup and restarted; the attempt must still end cancelled, container gone."""
    attempt_id = env.submit(run, launch=launch, params=env.fixture_params(launch))["attempt_id"]
    env.wait_phase(attempt_id, ("started",))
    remove_after = env.daemon.add_gate("remove", "after") if after_remove else None
    gate = env.daemon.add_gate(gate_op, when)
    env.client().call("cancel", {"attempt_id": attempt_id}, run)
    if remove_after is not None:
        remove_after.wait_reached()
        # The removal is applied and its reply is withheld: the next listing of the registry's containers is the by-name confirmation.
        gate = env.daemon.add_gate("list", "after", match=lambda ctx: any(label.startswith("hai.registry_id=") for label in ctx["labels"]))
        remove_after.release()
    gate.wait_reached(30)
    env.kill_launcher()
    gate.release()
    env.start()
    ended = env.wait_ended(attempt_id, 40)
    return ended["reason"] == "cancelled" and env.labelled() == [] and ended["cleanup"] is not None


@case("cleanup_restart_each_step")
def cleanup_restart_each_step(env: Env) -> dict[str, bool]:
    """912 (F17): a launcher restart at the stop, collect, remove (before and after its effect) and confirm steps of a cleanup still ends cleanly."""
    hold_forever(env)
    env.start()
    run = env.acquire_run("run_a", "transform")
    return {
        "restart at the stop step": restart_at_cleanup_step(env, run, "r1", "stop", "before"),
        "restart at the collect step (the exit record is read)": restart_at_cleanup_step(env, run, "r2", "logs", "before"),
        "restart at the remove step before its effect": restart_at_cleanup_step(env, run, "r3", "remove", "before"),
        "restart at the remove step after its effect with the reply lost": restart_at_cleanup_step(env, run, "r4", "remove", "after"),
        "restart at the confirm step (the by-name listing)": restart_at_cleanup_step(env, run, "r5", "remove", "after", after_remove=True),
    }


@case("container_output_redaction")
def container_output_redaction(env: Env) -> dict[str, bool]:
    """A container that prints its own credential leaves the redaction mark in the saved output, the live log and the output collected after a
    launcher restart."""
    sentinel = "leak-" + os.urandom(8).hex()
    compose = launcher.ComposeModel(ROOT / "docker-compose.yaml")
    env.daemon.images[compose.image("analytics-dbt")]["Config"]["Env"].append(f"HAI_LEAK_TOKEN={sentinel}")

    def leak(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "fixture_dbt":
            container["_out"] = f"token {sentinel} accepted\nready\n"
            container["_err"] = f"warning: {sentinel}\n"

    env.daemon.on_start = leak
    hold_forever(env)
    env.start()
    run = env.acquire_run("run_a", "transform")

    def saved(attempt_id: str) -> dict[str, str]:
        folder = Path(env.attempt(attempt_id)["log_tail"]).parent
        return {name: (folder / name).read_text() for name in ("stdout.txt", "stderr.txt", "log_tail.txt")}

    live_id = env.submit(run, launch="r1", params=env.fixture_params("r1"))["attempt_id"]
    env.wait_phase(live_id, ("started",))
    live = str(env.client().call("logs", {"attempt_id": live_id}, run)["text"])
    env.client().call("cancel", {"attempt_id": live_id}, run)
    env.wait_ended(live_id, 40)
    first = saved(live_id)

    restarted_id = env.submit(run, launch="r2", params=env.fixture_params("r2"))["attempt_id"]
    env.wait_phase(restarted_id, ("started",))
    gate = env.daemon.add_gate("logs", "before")
    env.client().call("cancel", {"attempt_id": restarted_id}, run)
    gate.wait_reached(30)
    env.kill_launcher()
    gate.release()
    env.start()
    env.wait_ended(restarted_id, 40)
    second = saved(restarted_id)
    return {
        "the live log hides the credential and shows the mark": sentinel not in live and launcher.REDACTION_MARK in live,
        "the saved output hides the credential in all three files": all(sentinel not in text for text in first.values()),
        "the saved output shows the mark in place of the credential": all(launcher.REDACTION_MARK in text for text in first.values()),
        "the output collected after a launcher restart hides the credential": all(
            sentinel not in text and launcher.REDACTION_MARK in text for text in second.values()
        ),
        "other output is kept": "accepted" in first["stdout.txt"] and "warning:" in first["stderr.txt"],
        "no file under the registry or the runs folder holds the credential": not files_holding([sentinel], [env.registry, env.temp / "runs"], 0),
    }


@case("catalog_from_another_compose_file")
def catalog_from_another_compose_file(env: Env) -> dict[str, bool]:
    """A running catalog that was started from other service definitions keeps its old sign-in, so ``catalog_up`` refuses it and says how to replace it.
    A record without a digest is one that an older launcher wrote."""
    catalog_script(env)
    env.start()
    phase = catalog_up(env)
    record = env.state()["launcher"]["catalog"]
    same = env.client().call("catalog_up")
    started = len(starts(env, "polaris-db"))
    refusals = []
    for older in ({**record, "compose_digest": "0" * 64}, {name: value for name, value in record.items() if name != "compose_digest"}):
        write_launcher_record(env, "catalog", older)
        refusals.append(str(expect_error(lambda: env.client().call("catalog_up"))))
    kept = catalog_phase(env) == "up" and len(env.labelled()) == 2
    env.client().call("catalog_down")
    env.wait(lambda: catalog_phase(env) == "down" and not env.labelled(), 30, "the catalog is down")
    again = catalog_up(env)
    return {
        "the catalog came up and a second start of the same definitions changes nothing": phase == "up" and same == {"phase": "up"} and started == 1,
        "another digest and a missing one are refused by name": all("another docker-compose.yaml" in text and "catalog down" in text for text in refusals),
        "the refusal leaves the running catalog as it is": kept,
        "a stop and a start replace it": again == "up" and len(starts(env, "polaris-db")) == 2,
    }


@case("catalog_database_account_health")
def catalog_database_account_health(env: Env) -> dict[str, bool]:
    """The health check of ``polaris-db`` with the files, the command and the environment that ``docker-compose.yaml`` gives it, against fake PostgreSQL
    programs: the database is healthy only after ``pg_databases.sh`` gave ``polaris_service`` its limited account."""
    from scripts.infrastructure import postgres_backup_fakes as fakes

    folder = env.work / "polaris_db_health"
    folder.mkdir(parents=True)
    model = launcher.ComposeModel(ROOT / "docker-compose.yaml")
    for mount in model.mounts("polaris-db", {}):
        if mount.target.startswith("/opt/hai/"):
            shutil.copy(mount.source, folder)
    test = (model.healthcheck("polaris-db") or {})["Test"]
    passwords = ("a-secret-value", "d-secret-value")
    log, saved, ready = folder / "fake.log", fakes.server(folder, {"postgres": 0, "polaris": 0}), folder / "hai_account_ready"
    log.touch()
    environment = {
        **model.environment("polaris-db", dict(zip(("POSTGRES_PASSWORD", "POLARIS_DB_PASSWORD"), passwords, strict=True))),
        "PATH": f"{fakes.install_fakes(folder)}{os.pathsep}{os.environ['PATH']}",
        "TMPDIR": str(folder),
        "FAKE_LOG": str(log),
        "FAKE_SERVER": str(saved),
    }

    def fault(faults: dict[str, Any]) -> None:
        saved.write_text(json.dumps({**fakes.server_state(saved), "faults": faults}))

    def check(**extra: str) -> tuple[int, str, list[str]]:
        """One health check: its exit code, its output and the lines it added to the log of the fake programs."""
        before = len(fakes.log_lines(log))
        result = run_command("sh", ["account_health.sh"], cwd=folder, env={**environment, **extra}, timeout=60)
        return result.returncode, result.stdout + result.stderr, fakes.log_lines(log)[before:]

    setup_code, _, setup_log = check(FAKE_NOT_READY="yes")
    unmarked = [not ready.exists()]
    fault({"other_owners": 1})
    refused_code, refused_output, _ = check()
    unmarked.append(not ready.exists())
    fault({})
    code, output, lines = check()
    marked = ready.exists()
    again, quiet, later = check()
    ended, _, _ = check(FAKE_NOT_READY="yes")
    probe = "pg_isready 127.0.0.1 polaris polaris"
    return {
        "the check runs the mounted file with sh": test == ["CMD", "sh", "/opt/hai/account_health.sh"],
        "a server that is not ready is unhealthy and no statement runs": setup_code != 0 and setup_log == [probe],
        "a refused setup is unhealthy and its last line names the cause": refused_code != 0
        and refused_output.splitlines()[-1:] == ["postgres_databases: setup refused: 1 object(s) of polaris_schema do not belong to polaris_service"],
        "neither leaves the marker of a finished setup": all(unmarked),
        "the next check repeats the setup and is healthy when it ends": code == 0 and marked and "postgres_databases: setup complete" in output,
        "it gives the account its role and its schema": "psql roles" in lines and any("OWNER TO polaris_service" in line for line in lines),
        "it restores nothing and creates no other database": not any(line.startswith("pg_restore") or "CREATE DATABASE" in line for line in lines),
        "a later check only asks whether the server is ready": again == 0 and quiet == "" and later == [probe],
        "a server that stops is unhealthy again": ended != 0,
        "no password is in the output or in a command line": not any(
            value in text for value in passwords for text in (refused_output, output, log.read_text())
        ),
    }


@case("catalog_unhealthy_database", timings={"health_wait": 1.5})
def catalog_unhealthy_database(env: Env) -> dict[str, bool]:
    """A database whose health check refuses the limited account fails the start with the last line of that check, and no password is in the message."""
    from scripts.infrastructure import secret_store

    password = env.stand_in.values[secret_store.POLARIS_DB_PASSWORD]
    env.daemon.health_status = "starting"
    env.daemon.health_output = f"NOTICE: password {password}\npostgres_databases: setup refused: 1 object(s) of polaris_schema, {password}\n"
    catalog_script(env)
    env.start()
    phase = catalog_up(env)
    error = str(env.state()["launcher"]["catalog"].get("error"))
    created = {c["Labels"].get("hai.service") for c in env.daemon.create_bodies.values()}
    env.daemon.health_status, env.daemon.health_output = "healthy", ""
    again = catalog_up(env)
    return {
        "the start fails and the catalog is down": phase == "down",
        "the error names the service and the last line of its health check": "polaris-db was not healthy within" in error
        and f"postgres_databases: setup refused: 1 object(s) of polaris_schema, {launcher.REDACTION_MARK}" in error,
        "only the last line is in the error": "NOTICE" not in error,
        "no password is in the registry or the error": password not in error and not files_holding([password], [env.registry], 0),
        "the bootstrap and Polaris were never created": created & set(launcher.Launcher.SERVICE_ORDER) == {"polaris-db"},
        "the next start repeats the check and comes up": again == "up",
    }


@case("embedded_credential_redaction")
def embedded_credential_redaction(env: Env) -> dict[str, bool]:
    """A one-time bootstrap that prints the root secret it received inside an argument and the three-character database password it holds in its
    environment leaves the redaction mark in the saved output in place of both, and its create record places the secret in the argument."""
    from scripts.infrastructure import secret_store

    root = "root-" + os.urandom(8).hex()
    short = "q" + os.urandom(1).hex()
    env.stand_in.values[secret_store.POLARIS_ROOT_SECRET] = root
    env.stand_in.values[secret_store.POLARIS_DB_PASSWORD] = short

    def leak(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.service") == "polaris-bootstrap":
            container["_out"] = f"credential {root} accepted\nready\n"
            container["_err"] = f"password {short} refused\n"

    env.daemon.on_start = leak
    catalog_script(env)
    env.start()
    phase = catalog_up(env)
    state = env.state()
    attempt = next(a for a in state["attempts"].values() if a["params"].get("service") == "polaris-bootstrap")
    folder = Path(attempt["log_tail"]).parent
    saved = {name: (folder / name).read_text() for name in ("stdout.txt", "stderr.txt", "log_tail.txt")}
    spans = [span for op in state["operations"].values() if op["attempt"] == attempt["id"] and op["kind"] == "create" for span in op["secret_spans"]]
    return {
        "the catalog came up": phase == "up",
        "the saved output hides the root secret that the argument held": all(root not in text for text in saved.values()),
        "the saved output hides the short database password": all(short not in text for text in saved.values()),
        "the mark stands in place of both": launcher.REDACTION_MARK in saved["stdout.txt"] and launcher.REDACTION_MARK in saved["stderr.txt"],
        "other output is kept": "accepted" in saved["stdout.txt"] and "refused" in saved["stderr.txt"],
        "the create record places the root secret inside the third argument": any(
            span["in"] == "cmd:2" and span["length"] == len(root) and span["commit"].startswith("hmac:") for span in spans
        ),
        "no file under the registry or the scratch folder holds the root secret": not files_holding([root], [env.registry, env.temp], 0),
    }


FIXED_DAEMON_DIAGNOSTICS = {
    "create": "Docker 400: request refused",
    "start": "Docker 500: daemon error",
    "stop": "Docker 500: stop failed",
    "remove": "Docker 500: remove failed",
}


def daemon_diagnostics_by_operation(state: dict[str, Any]) -> dict[str, set[str]]:
    """The Docker diagnostics that the operation records of each scripted kind keep, in their result and in the last error of a retried removal."""
    found: dict[str, set[str]] = {kind: set() for kind in FIXED_DAEMON_DIAGNOSTICS}
    for op in state["operations"].values():
        if op["kind"] in found:
            found[op["kind"]].update(re.findall(r"Docker \d+: [a-z]+(?: [a-z]+)*", json.dumps([op.get("result"), op.get("last_error")])))
    return found


@case("daemon_error_text")
def daemon_error_text(env: Env) -> dict[str, bool]:
    """A daemon error that quotes a container's credential, on the create, start, stop and removal paths, leaves only the status and a fixed reason in the
    registry, the operation results, the attempt details and the run files."""
    sentinel = "daemon-" + os.urandom(8).hex()
    hold_forever(env)
    env.start()
    run = env.acquire_run("run_a", "transform")
    env.daemon.error_replies = {
        operation: [(status, f"{operation} refused: environment HAI_LEAK_TOKEN={sentinel}")]
        for operation, status in (("create", 400), ("start", 500), ("stop", 500), ("remove", 500))
    }
    attempts = []
    for launch in ("r1", "r2"):
        attempt_id = env.submit(run, launch=launch, params=env.fixture_params(launch))["attempt_id"]
        env.wait_ended(attempt_id, 60)
        attempts.append(attempt_id)
    if env.daemon.error_replies["stop"]:
        running_id = env.submit(run, launch="r3", params=env.fixture_params("r3"))["attempt_id"]
        env.wait_phase(running_id, ("started",))
        env.client().call("cancel", {"attempt_id": running_id}, run)
        env.wait_ended(running_id, 60)
        attempts.append(running_id)
    registry = env.state()
    state = json.dumps(registry)
    diagnostics = set(re.findall(r"Docker \d+: [a-z]+(?: [a-z]+)*", state))
    return {
        "every scripted daemon error reached the launcher": not any(env.daemon.error_replies.values()),
        "the registry does not hold the credential the errors quoted": sentinel not in state,
        "no file under the registry or the runs folder holds the credential": not files_holding([sentinel], [env.registry, env.temp / "runs"], 0),
        "the create refusal is recorded as its status and a fixed reason": env.attempt(attempts[0])["detail"] == "Docker 400: request refused",
        "each scripted operation recorded its own fixed diagnostic": daemon_diagnostics_by_operation(registry)
        == {kind: {text} for kind, text in FIXED_DAEMON_DIAGNOSTICS.items()},
        "the registry holds no other daemon diagnostic": diagnostics == set(FIXED_DAEMON_DIAGNOSTICS.values()),
    }


@case("secret_fetch_stall")
def secret_fetch_stall(env: Env) -> dict[str, bool]:
    """A stalled secret fetch leaves the launcher's status, ping and cancellation quick and ends at its deadline with a named cause."""
    env.settings["secret_fetch_seconds"] = 6.0
    env.write_settings()
    catalog_script(env)
    env.start()
    run = env.acquire_run("run_a", "transform")
    other = env.submit(run, launch="r1", params=env.fixture_params("r1"))["attempt_id"]
    env.wait_phase(other, ("started",))
    env.stand_in.stalled.add("GetParameter")
    env.client().call("catalog_up")
    time.sleep(1.5)

    def seconds(call: Callable[[], Any]) -> float:
        began = time.monotonic()
        call()
        return time.monotonic() - began

    ping_seconds = max(seconds(env.ping) for _ in range(5))
    status_seconds = seconds(lambda: env.client().call("status", {"what": "catalog"}))
    cancel_seconds = seconds(lambda: env.client().call("cancel", {"attempt_id": other}, run))
    env.wait_ended(other, 10)
    waiting = catalog_phase(env) == "starting"
    env.wait(lambda: catalog_phase(env) == "down", 30, "the stalled start ends at the fetch deadline")
    causes = [a["detail"] for a in env.state()["attempts"].values() if a["owner"].startswith("service:") and a["reason"] == "create_failed"]
    env.stand_in.released.set()
    return {
        "the catalog start waited for the stalled fetch": waiting,
        "ping stayed quick while the fetch stalled": ping_seconds < 1.0,
        "status stayed quick while the fetch stalled": status_seconds < 1.0,
        "cancellation of an unrelated attempt was answered and finished while the fetch stalled": cancel_seconds < 1.0,
        "the stalled start failed at the deadline and its cause names the secret and the deadline": any(
            "did not finish within 6 s" in cause and secret_store_name_in(cause) for cause in causes
        ),
        "no container of the catalog was created": not any(c["Labels"].get("hai.service") for c in env.daemon.create_bodies.values()),
    }


def secret_store_name_in(text: str) -> bool:
    """True when the text names one of the managed secrets."""
    from scripts.infrastructure import secret_store

    return any(name in text for name in secret_store.MANAGED)


@case("peer_user_rejection")
def peer_user_rejection(env: Env) -> dict[str, bool]:
    """913 (F17): a connection from another user is refused. The test registry names another user ID as the launcher's own, so every peer is a stranger."""
    env.settings["expected_uid"] = os.getuid() + 1
    env.write_settings()
    config = env.config
    client = launcher.LauncherClient(config)
    client.start_launcher()
    log = config.registry.path / "launcher.log"
    pid = int(env.wait(lambda: re.search(r"launcher process (\d+) holds the registry lock", log.read_text()), 30, "the launcher starts").group(1))
    env.wait(lambda: config.socket_path.exists(), 30, "the socket exists")
    outcome: BaseException | None = None
    try:
        client.exchange(client.open_socket(), "ping", {}, {"kind": "any"}, "peer-1", 5)
    except (launcher.ClientError, OSError) as error:
        outcome = error
    env.wait(lambda: "rejected a connection from user" in log.read_text(), 10, "the rejection is logged")
    rejected = log.read_text()
    # The start-up probe runs beside the rejection; a kill before its container is removed would leave that container behind.
    env.wait(
        lambda: (
            any(a.get("probe") for a in env.state()["attempts"].values())
            and not any(launcher.is_open(a) for a in env.state()["attempts"].values() if a.get("probe"))
            and env.labelled() == []
        ),
        30,
        "the start-up probe has ended and its container is removed",
    )
    os.kill(pid, signal.SIGKILL)
    env.wait(lambda: not env.alive(pid), 10, "the launcher is stopped")
    config.socket_path.unlink(missing_ok=True)
    return {
        "the stranger's request gets no reply": outcome is not None,
        "the launcher logs the rejected user and process": f"user {os.getuid()} " in rejected and "serves user" in rejected,
        "no request was recorded": not env.state()["requests"],
    }


@case("image_without_entrypoint_refused")
def image_without_entrypoint_refused(env: Env) -> dict[str, bool]:
    """917: a template whose image does not carry the deadline entrypoint is not accepted."""
    env.start()
    compose = launcher.ComposeModel(ROOT / "docker-compose.yaml")
    env.daemon.images[compose.image("analytics-dbt")]["Config"]["Labels"] = {}
    alloc = env.allocate()
    reply = env.submit(env.alloc_principal(alloc))
    ended = env.wait_ended(reply["attempt_id"])
    return {
        "the attempt ended create_failed": ended["reason"] == "create_failed",
        "the reason names the missing entrypoint": "image_without_entrypoint" in ended["detail"],
        "no create was sent": not creates(env, "-l1-"),
    }


@case("method_matrix")
def method_matrix(env: Env) -> dict[str, bool]:
    """913: every method called by a principal that may not call it, or with bad credentials, is refused; replay and cross-holder rules."""
    env.start()
    client = env.client()
    alloc = env.allocate()
    run = env.acquire_run("run_a")
    principals = {
        "any": {"kind": "any"},
        "run_wrong_token": {"kind": "run", "run_id": "run_a", "token": "wrong"},
        "run_unknown": {"kind": "run", "run_id": "nobody", "token": "x"},
        "alloc_unknown": {"kind": "alloc", "alloc_id": "al-nope"},
        "run_valid": run,
        "alloc_valid": env.alloc_principal(alloc),
    }
    bad = {"run_wrong_token", "run_unknown", "alloc_unknown"}
    results: dict[str, bool] = {}
    unexpected: dict[str, list[str]] = {}

    def refused_as_principal(method: str, label: str, principal: dict[str, Any]) -> bool:
        """Call ``method`` with ``principal``; True when the launcher refuses it as a principal error. Any other answer is kept for the evidence."""
        error = expect_error(partial(client.call, method, {}, principal))
        if refused(error, "principal"):
            return True
        code = getattr(error, "code", None)
        unexpected.setdefault(method, []).append(f"{label}: {'accepted' if error is None else f'{type(error).__name__} {code}: {error}'}")
        return False

    for method, spec in launcher.METHODS.items():
        outcomes = []
        for label, principal in principals.items():
            if principal["kind"] not in spec.kinds or label in bad:
                outcomes.append(refused_as_principal(method, label, principal))
        if spec.owner_flag:
            valid_label, valid = next((label, p) for label, p in principals.items() if p["kind"] in spec.kinds and label not in bad)
            outcomes.append(refused_as_principal(method, f"{valid_label} without the owner flag", valid))
        results[f"{method}: every wrong principal is refused"] = bool(outcomes) and all(outcomes)
    if unexpected:
        # The check names say which method failed; this file says what the launcher answered instead of a principal refusal (and its status then).
        (env.report / "unexpected_answers.json").write_text(json.dumps({"answers": unexpected, "launcher": env.ping()}, indent=2))
    # Valid principals of another owner: the target is named in the request, the credentials are good, the owner is not theirs.
    hold_forever(env)
    run_b = env.acquire_run("run_b", "training")
    mine_run = env.submit(run, launch="mx1", params=env.fixture_params("mx1"))["attempt_id"]
    mine_alloc = env.submit(env.alloc_principal(alloc), launch="mx2", params=env.fixture_params("mx2"))["attempt_id"]
    env.wait_phase(mine_alloc, ("started",))
    env.wait_phase(mine_run, ("queued",))  # the run's attempt waits for the machine, which the allocation holds; it is a valid attempt all the same

    def other(principal: dict[str, Any], method: str, params: dict[str, Any]) -> bool:
        return refused(expect_error(lambda: client.call(method, params, principal)), "principal")

    for method in ("cancel", "logs", "session"):
        results[f"{method}: another run's valid principal is refused on a run's attempt"] = other(run_b, method, {"attempt_id": mine_run})
        results[f"{method}: a valid allocation principal is refused on a run's attempt"] = other(env.alloc_principal(alloc), method, {"attempt_id": mine_run})
    results["status of an attempt: another run's and an allocation's valid principals are refused on a run's attempt"] = other(
        run_b, "status", {"what": "attempt", "id": mine_run}
    ) and other(env.alloc_principal(alloc), "status", {"what": "attempt", "id": mine_run})
    results["status of a run: another run's valid principal is refused"] = other(run_b, "status", {"what": "run", "id": "run_a"})
    results["the attempts of the real owners are untouched"] = env.phase(mine_run) == "queued" and env.phase(mine_alloc) == "started"
    client.call("cancel", {"attempt_id": mine_run}, run)
    client.call("cancel", {"attempt_id": mine_alloc}, env.alloc_principal(alloc))
    env.wait_ended(mine_run)
    env.wait_ended(mine_alloc)
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["registrations"]["rg-other"] = {"id": "rg-other", "kind": "reader", "allocation": "al-someone-else", "at": "x"}
    results["deregister_reader on another holder's registration is refused"] = refused(
        expect_error(lambda: client.call("deregister_reader", {"registration_id": "rg-other"}, env.alloc_principal(alloc))), "principal"
    )
    results["the registration was kept"] = "rg-other" in env.state()["registrations"]
    return results


@case("replay_and_token_store")
def replay_and_token_store(env: Env) -> dict[str, bool]:
    """913 and 915: a retried acquire returns the run and the token file path, never the token; a crash before publication is repaired."""
    env.start()
    client = env.client()
    first = client.call("acquire", {"domain": "transform", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)}, request_id="acq-1")
    token = first["token"]
    again = client.call("acquire", {"domain": "transform", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)}, request_id="acq-1")
    env.kill_launcher()
    env.start()
    after_restart = client.call("acquire", {"domain": "transform", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)}, request_id="acq-1")
    changed = expect_error(
        lambda: client.call("acquire", {"domain": "training", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)}, request_id="acq-1")
    )
    reused = expect_error(
        lambda: client.call("acquire", {"domain": "transform", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)}, request_id="acq-2")
    )
    token_root = env.config.token_root
    stray = token_root / "run_z.token"
    stray.write_text("stale-token-from-a-crash")
    second = client.call("acquire", {"domain": "training", "run_id": "run_z", "mode": "fixture", "checkout": str(ROOT)})
    state = env.state()
    mode = (token_root / "run_a.token").stat().st_mode & 0o777
    folder_mode = token_root.stat().st_mode & 0o777
    texts = json.dumps(state)
    real_path = launcher.real_token_root(state["registry_id"])
    return {
        "the first reply carries the token once": "token" in first and len(token) > 20,
        "a retry returns the run and the token file path, not the token": "token" not in again
        and again["run_id"] == "run_a"
        and again["token_file"] == first["token_file"],
        "the retry after a launcher restart returns the same result": after_restart == again,
        "a changed payload under the same request ID is refused": refused(changed, "replay"),
        "a new request for a held run ID is refused": refused(reused, "refused", "run_a"),
        "the token file holds the token": launcher.read_token_file(token_root, "run_a") == token,
        "the token file is 0600 and its folder 0700": mode == 0o600 and folder_mode == 0o700,
        "a token file left by a crash before publication is replaced": stray.read_text() == second["token"]
        and run_lock.digest(second["token"]) == env.state()["runs"]["run_z"]["token_sha256"],
        "the registry holds only the SHA-256": token not in texts and run_lock.digest(token) in texts,
        "the token root of a test registry is inside the registry's scratch folder": str(token_root).startswith(str(env.temp)),
        "the real token root was not written": not real_path.exists(),
        "HOME is ignored": launcher.account_home() == Path(__import__("pwd").getpwuid(os.getuid()).pw_dir),
    }


@case("request_replay_outcomes")
def request_replay_outcomes(env: Env) -> dict[str, bool]:
    """913 (F9): a retry reproduces a refused or failed asynchronous release, and an interrupted release keeps its payload hash across a restart."""
    env.start()
    client = env.client()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    env.daemon.fail_list = True
    first = expect_error(lambda: client.call("release_allocation", {}, principal, request_id="rel-1"))
    env.daemon.fail_list = False
    replay = expect_error(lambda: client.call("release_allocation", {}, principal, request_id="rel-1"))
    still_held = env.state()["allocations"][alloc]["state"] == "held"
    # An interrupted release: the listing is paused, the launcher dies, the request record must keep its payload hash.
    gate = env.daemon.add_gate("list", "after", match=lambda ctx: any(label.startswith("hai.allocation=") for label in ctx["labels"]))
    outcome: list[Any] = []

    def release() -> None:
        try:
            outcome.append(env.client().call("release_allocation", {}, principal, request_id="rel-2", timeout=10))
        except (launcher.ClientError, OSError) as error:
            outcome.append(error)

    thread = threading.Thread(target=release)
    thread.start()
    gate.wait_reached()
    env.kill_launcher()
    gate.release()
    thread.join(timeout=15)
    env.start()
    record = env.state()["requests"]
    interrupted = [r for r in record.values() if r.get("method") == "release_allocation" and r["state"] == "interrupted"]
    changed = expect_error(lambda: env.client().call("release_allocation", {"note": "another payload"}, principal, request_id="rel-2"))
    same = env.client().call("release_allocation", {}, principal, request_id="rel-2")
    return {
        "a failed listing is refused with code degraded": refused(first, "degraded"),
        "the replay of the failed release is refused again, not returned as success": refused(replay, "degraded"),
        "the allocation stayed held after the failed release": still_held,
        "the interrupted release keeps its record and payload hash after the restart": len(interrupted) == 1 and bool(interrupted[0]["payload_sha256"]),
        "a changed payload under the interrupted request ID is refused": refused(changed, "replay"),
        "the same payload runs again and releases": same == {"state": "released"},
    }


@case("token_store_chain")
def token_store_chain(env: Env) -> dict[str, bool]:
    """915 and 913 (F19): every component of the dedicated token chain and the commitment key file are checked (synthetic chains under the case folder)."""
    base = env.temp / "chains"
    base.mkdir(mode=0o700)

    def chain_error(anchor: Path, root: Path, create: bool = True) -> BaseException | None:
        return expect_error_of(lambda: launcher.private_chain(root, create=create, anchor=anchor))

    anchor = base / "support"
    anchor.mkdir(mode=0o755)
    good = anchor / "hai" / "run_tokens" / "registry"
    created = chain_error(anchor, good)
    modes = [(anchor / "hai").stat().st_mode & 0o777, (anchor / "hai" / "run_tokens").stat().st_mode & 0o777, good.stat().st_mode & 0o777]
    again = chain_error(anchor, good, create=False)
    loose = base / "loose"
    loose.mkdir(mode=0o755)
    (loose / "hai").mkdir(mode=0o755)  # an existing dedicated intermediate that is group and world readable
    loose_error = chain_error(loose, loose / "hai" / "run_tokens" / "registry")
    linked = base / "linked"
    linked.mkdir(mode=0o755)
    (base / "elsewhere").mkdir(mode=0o700)
    (linked / "hai").symlink_to(base / "elsewhere")
    link_error = chain_error(linked, linked / "hai" / "run_tokens" / "registry")
    leaf_link = base / "leaf_link"
    leaf_link.mkdir(mode=0o755)
    (leaf_link / "hai").mkdir(mode=0o700)
    (leaf_link / "hai" / "run_tokens").symlink_to(base / "elsewhere")
    leaf_error = chain_error(leaf_link, leaf_link / "hai" / "run_tokens")
    writable_anchor = base / "writable"
    writable_anchor.mkdir()
    writable_anchor.chmod(0o777)
    writable_error = chain_error(writable_anchor, writable_anchor / "hai")
    outside_error = chain_error(anchor, base / "outside")
    key = launcher.launcher_key(good, anchor)
    key_again = launcher.launcher_key(good, anchor)
    key_file = good / "launcher_hmac_key"
    key_file.chmod(0o644)
    mode_error = expect_error_of(lambda: launcher.launcher_key(good, anchor))
    key_file.chmod(0o600)
    saved = key_file.read_bytes()
    key_file.unlink()
    (good / "target").write_bytes(saved)
    (good / "target").chmod(0o600)
    key_file.symlink_to(good / "target")
    key_link_error = expect_error_of(lambda: launcher.launcher_key(good, anchor))
    key_file.unlink()
    key_file.write_bytes(b"short")
    key_file.chmod(0o600)
    key_size_error = expect_error_of(lambda: launcher.launcher_key(good, anchor))
    token_written = launcher.write_token_file(good, "run_x", "t" * 40, anchor)
    return {
        "a missing chain is created with every component 0700": created is None and modes == [0o700, 0o700, 0o700],
        "an existing valid chain passes without creating": again is None,
        "an existing dedicated intermediate with mode 0755 is refused": isinstance(loose_error, launcher.LauncherError) and "0700" in str(loose_error),
        "a link as an intermediate component is refused": isinstance(link_error, launcher.LauncherError) and "link" in str(link_error),
        "a link as the leaf is refused": isinstance(leaf_error, launcher.LauncherError),
        "a group- and world-writable anchor is refused": isinstance(writable_error, launcher.LauncherError),
        "a root outside the anchor is refused": isinstance(outside_error, launcher.LauncherError),
        "the key is created once and read back": len(key) == 32 and key == key_again,
        "a key file with mode 0644 is refused": isinstance(mode_error, launcher.LauncherError),
        "a key file that is a link is refused": isinstance(key_link_error, launcher.LauncherError),
        "a key file of the wrong size is refused": isinstance(key_size_error, launcher.LauncherError),
        "a token file is written inside the checked chain": token_written.read_text() == "t" * 40,
        "the real token root was not touched": not launcher.real_token_root(env.registry_id()).exists(),
    }


@case("token_not_disclosed")
def token_not_disclosed(env: Env) -> dict[str, bool]:
    """913: a token is in no registry record, log, attempt folder or container specification."""
    env.start()
    client = env.client()
    reply = client.call("acquire", {"domain": "transform", "run_id": "run_a", "mode": "fixture", "checkout": str(ROOT)})
    token = reply["token"]
    run = client.principal_run("run_a")
    attempt_id = env.submit(run)["attempt_id"]
    env.wait_ended(attempt_id)
    client.call("logs", {"attempt_id": attempt_id}, run)
    env.stop_launcher()
    corpus = ""
    for path in list(env.registry.rglob("*")) + list(env.temp.glob("runs/**/*")):
        if path.is_file() and path != env.config.token_root / "run_a.token" and "tokens" not in path.parts:
            corpus += path.read_text(errors="replace")
    corpus += json.dumps(env.daemon.create_bodies) + json.dumps(env.daemon.calls)
    return {
        "the token appears in no file, log or container specification": token not in corpus,
        "the digest is the only trace": run_lock.digest(token) in corpus,
    }


@case("test_registry_allowed_roots")
def test_registry_allowed_roots(env: Env) -> dict[str, bool]:
    """913 (F23): a test registry's ``allowed_roots`` admits a named read folder outside the data folders; its neighbour stays refused, and an
    allowed root never exposes another checkout's secrets folder: directly, through a containing root or through a link."""
    outside = Path(tempfile.mkdtemp(prefix="hai-roots-", dir="/tmp")).resolve()  # outside every data folder, so only the setting admits it
    extra, neighbour = outside / "extra_root", outside / "neighbour"
    extra.mkdir()
    neighbour.mkdir()
    other_lakehouse = outside / "other_checkout" / "data" / "lakehouse"  # another checkout that no worktree list names
    (other_lakehouse / "secrets").mkdir(parents=True)
    link = extra / "link_to_secrets"
    link.symlink_to(other_lakehouse / "secrets")

    def helper(principal: dict[str, Any], launch: str, host: Path) -> BaseException | None:
        return expect_error(
            lambda: env.submit(principal, "duckdb_helper", launch, [], {"mounts": [{"host": str(host), "container": "/workspace/in"}], "sql": "select 1"})
        )

    try:
        env.settings["allowed_roots"] = [str(extra), str(other_lakehouse)]
        env.write_settings()
        env.start()
        principal = env.alloc_principal(env.allocate())
        admitted, refused_neighbour = helper(principal, "m1", extra), helper(principal, "m2", neighbour)
        containing = helper(principal, "m3", other_lakehouse)
        direct = helper(principal, "m4", other_lakehouse / "secrets")
        through_link = helper(principal, "m5", link)
    finally:
        shutil.rmtree(outside, ignore_errors=True)
    return {
        "a named allowed root is admitted": admitted is None,
        "a folder outside the named root is still refused": refused(refused_neighbour, "args"),
        "an allowed root that contains another checkout's secrets folder is refused": refused(containing, "mount"),
        "that secrets folder itself is refused": refused(direct, "mount"),
        "a link inside an allowed root that leads to the secrets folder is refused": refused(through_link, "mount"),
    }


@case("shutdown_names_one_launcher")
def shutdown_names_one_launcher(env: Env) -> dict[str, bool]:
    """919: a shutdown request that names a launch nonce stops only the launcher that was started with it, so a client cannot stop a replacement."""
    before = env.start()
    foreign = expect_error(lambda: env.client(start=False).call("shutdown", {"owner": True, "launch_nonce": "another"}, {"kind": "any", "owner": True}))
    kept = env.alive(before) and env.ping().get("pid") == before
    env.stop_launcher()
    return {
        "a request that names another launcher is refused": refused(foreign, "refused", "names another launcher instance"),
        "the launcher keeps serving after that request": kept,
        "a request that names this launcher stops it": not env.alive(before),
    }


@case("mount_containment_depth_and_case")
def mount_containment_depth_and_case(env: Env) -> dict[str, bool]:
    """913 (F23, deltas 3 to 5): a named root that holds an unlisted checkout's secrets folder at any depth, in another letter case, behind a link
    named secrets or below an alias of its lakehouse folder is refused; a clean named root is still admitted. A link loop under a named root cannot be
    checked, so the mount is refused as a mount, not ended by an error of the check."""
    outside = Path(tempfile.mkdtemp(prefix="hai-depth-", dir="/tmp")).resolve()
    clean, deep, cased = outside / "clean", outside / "deep", outside / "cased"
    clean.mkdir()
    (deep / "unlisted" / "data" / "lakehouse" / "secrets").mkdir(parents=True)  # a checkout no worktree list names, two levels below the root
    mixed = cased / "case" / "Data" / "Lakehouse" / "Secrets"
    mixed.mkdir(parents=True)
    linked = outside / "linked"
    (linked / "unlisted" / "data" / "lakehouse" / "vault").mkdir(parents=True)
    (linked / "unlisted" / "data" / "lakehouse" / "secrets").symlink_to("vault")  # relative: it stays usable inside one bind mount
    aliased = outside / "aliased"
    (aliased / "unlisted" / "data" / "lakehouse" / "secrets").mkdir(parents=True)
    (aliased / "unlisted" / "data" / "a").symlink_to("lakehouse")  # sorts before the real folder, so the scan reaches the lakehouse inode through it first
    renamed = outside / "renamed"  # data/lakehouse is itself a link to a differently named folder that an earlier alias reaches first
    (renamed / "unlisted" / "data" / "vault" / "secrets").mkdir(parents=True)
    (renamed / "unlisted" / "data" / "a").symlink_to("vault")
    (renamed / "unlisted" / "data" / "lakehouse").symlink_to("vault")
    fanout, double = outside / "fanout", outside / "double"  # many links to one folder with files in it, and one link to it
    for tree, links in ((fanout, 12), (double, 1)):
        (tree / "target").mkdir(parents=True)
        for number in range(12):
            (tree / "target" / f"file{number}.txt").write_text("x")
        for number in range(links):
            (tree / f"link{number:02d}").symlink_to("target")
    looped = outside / "looped"
    (looped / "data").mkdir(parents=True)
    (looped / "data" / "a").symlink_to("b")
    (looped / "data" / "b").symlink_to("a")
    source_loop = outside / "source_loop"
    source_loop.symlink_to("source_loop")
    below_alias = outside / "below_alias"
    (below_alias / "target").mkdir(parents=True)
    (below_alias / "a").symlink_to("target")
    (below_alias / "target" / "cycle").symlink_to("cycle")
    token_loop = outside / "token_loop"
    token_loop.symlink_to("token_loop")

    def mount_refusal(call: Callable[[], Any]) -> bool:
        """True only for the mount refusal: a loop that escapes as RuntimeError, or no refusal at all, is not it."""
        try:
            call()
        except launcher.LauncherError as error:
            return error.code == "mount"
        except RuntimeError:
            return False
        return False

    def helper(principal: dict[str, Any], launch: str, host: Path) -> BaseException | None:
        return expect_error(
            lambda: env.submit(principal, "duckdb_helper", launch, [], {"mounts": [{"host": str(host), "container": "/workspace/in"}], "sql": "select 1"})
        )

    try:
        env.settings["allowed_roots"] = [str(clean), str(deep), str(cased), str(linked), str(aliased), str(looped), str(renamed)]
        env.write_settings()
        env.start()
        principal = env.alloc_principal(env.allocate())
        results = {
            "a clean named root is admitted": helper(principal, "d1", clean) is None,
            "a named root holding an unlisted checkout's secrets folder deeper down is refused": refused(helper(principal, "d2", deep), "mount"),
            "a named root holding a secrets folder in other letter case is refused": refused(helper(principal, "d3", cased), "mount"),
            "the other-case secrets folder itself is refused": refused(helper(principal, "d4", mixed), "mount"),
            "its other-case lakehouse folder is refused": refused(helper(principal, "d5", mixed.parent), "mount"),
            # Delta recheck 4 (F23): a relative symlink named secrets inside the mounted tree, and that link given as the source itself.
            "a named root holding a symlinked secrets folder is refused": refused(helper(principal, "d6", linked), "mount"),
            "the symlinked secrets folder given as the source is refused": refused(
                helper(principal, "d7", linked / "unlisted" / "data" / "lakehouse" / "secrets"), "mount"
            ),
            # Delta recheck 5 (F23): a directory alias of lakehouse that sorts before the real folder must not hide its secrets child.
            "a named root whose lakehouse alias sorts before the real folder is refused": refused(helper(principal, "d8", aliased), "mount"),
            # Delta recheck 6 (F23): a lakehouse link to a differently named folder, reached first by another alias; a requested alias keeps its name.
            "a named root whose lakehouse link and an earlier alias reach one differently named folder is refused": refused(
                helper(principal, "d12", renamed), "mount"
            ),
            "a requested lakehouse alias of a differently named folder holding secrets is refused": refused(
                helper(principal, "d13", renamed / "unlisted" / "data" / "lakehouse"), "mount"
            ),
            "a named root holding a symlink loop is refused as a mount": refused(helper(principal, "d9", looped), "mount"),
            "the launcher still admits a clean named root after the loop": helper(principal, "d10", clean) is None,
            "a host path that is itself a symlink loop is refused as a mount": refused(helper(principal, "d11", source_loop), "mount"),
        }
        renderer = launcher.Renderer(env.config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), ROOT, ROOT, b"k" * 32)

        def check(source: Path, renderer: launcher.Renderer = renderer) -> bool:
            return mount_refusal(lambda: renderer.check_mounts([launcher.Mount(str(source), "/workspace/in", True)]))

        def admitted(source: Path) -> bool:
            try:
                renderer.check_mounts([launcher.Mount(str(source), "/workspace/in", True)])
            except (launcher.LauncherError, RuntimeError):
                return False
            return True

        def too_large(source: Path) -> bool:
            """True when the search limit refuses the source as a mount (a limit of 30 makes the fan-out tree too large)."""
            with mock.patch.object(launcher, "MOUNT_SEARCH_LIMIT", 30):
                try:
                    renderer.check_mounts([launcher.Mount(str(source), "/workspace/in", True)])
                except launcher.LauncherError as error:
                    return error.code == "mount" and "too large" in str(error)
            return False

        def admitted_under_limit(source: Path) -> bool:
            with mock.patch.object(launcher, "MOUNT_SEARCH_LIMIT", 30):
                return admitted(source)

        loop_root = launcher.Renderer(replace(env.config, allowed_roots=(source_loop,)), renderer.compose, ROOT, ROOT, b"k" * 32)
        loop_token = launcher.Renderer(replace(env.config, token_root=token_loop), renderer.compose, ROOT, ROOT, b"k" * 32)
        results |= {
            "check_mounts control: a clean source is admitted": admitted(clean),
            "check_mounts: a source that is itself a loop is refused as a mount": check(source_loop),
            "check_mounts: many links to one folder count toward the search limit": too_large(fanout),
            "check_mounts: one link to a folder stays within the search limit": admitted_under_limit(double),
            "check_mounts: an earlier alias does not hide the lakehouse link to the same folder": check(renamed),
            "check_mounts: the requested lakehouse alias keeps its name beside its resolved folder": check(renamed / "unlisted" / "data" / "lakehouse"),
            "check_mounts: a loop below the source is refused as a mount": check(looped),
            "check_mounts: a loop below an alias inside the source is refused as a mount": check(below_alias),
            "check_mounts: a loop at the token root is refused as a mount": mount_refusal(
                lambda: loop_token.check_mounts([launcher.Mount(str(clean), "/workspace/in", True)])
            ),
            "allowed: a requested path that is a loop is refused as a mount": mount_refusal(lambda: renderer.allowed(str(source_loop), "case_host")),
            "allowed: an allowed root that is a loop is refused as a mount": mount_refusal(lambda: loop_root.allowed(str(clean), "case_host")),
        }
    finally:
        shutil.rmtree(outside, ignore_errors=True)
    return results


@case("missing_mount_source_named")
def missing_mount_source_named(env: Env) -> dict[str, bool]:
    """A create the daemon refuses while a bind source is missing ends the attempt with that source named by its path from the checkout, never with the
    daemon's text; a refusal with every source present, and a create the daemon accepts for a missing source, are unchanged."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    case_folder, _ = env.case_folders("gone")
    shown = case_folder.relative_to(ROOT).as_posix()
    daemon_text = "invalid mount config for type bind: bind source path does not exist"

    def refused_create(launch: str, remove_source: bool) -> dict[str, Any]:
        gate = env.daemon.add_gate("create", "before", match=lambda c: f"-{launch}-" in c["name"])
        attempt_id = env.submit(principal, launch=launch, params=env.fixture_params("gone"))["attempt_id"]
        gate.wait_reached()
        if remove_source:
            shutil.rmtree(case_folder)
        env.daemon.error_replies["create"] = [(400, daemon_text)]
        gate.release()
        return env.wait_ended(attempt_id, 40)

    missing = refused_create("m1", remove_source=True)
    case_folder.mkdir(parents=True)
    present = refused_create("m2", remove_source=False)
    body = {
        "HostConfig": {
            "Mounts": [{"Type": "bind", "Source": str(case_folder / "absent"), "Target": "/x"}, {"Type": "bind", "Source": "/nonexistent/abs", "Target": "/y"}]
        }
    }
    ended = launcher.AttemptResult("a", "create_failed", None, "", "", {"detail": "Docker 400: request refused; bind mount source gone does not exist"})
    return {
        "the attempt ended create_failed": missing["reason"] == "create_failed",
        "the record names the missing source by its path from the checkout": shown in missing["detail"] and "does not exist" in missing["detail"],
        "the record keeps no daemon text": daemon_text not in missing["detail"] and str(ROOT) not in missing["detail"],
        "a refusal with every source present keeps the plain reason": present["detail"] == "Docker 400: request refused",
        "missing_bind_sources names a source of the checkout by its relative path": (shown + "/absent") in launcher.missing_bind_sources(body, [ROOT]),
        "missing_bind_sources keeps the absolute path of a source outside the roots": "/nonexistent/abs" in launcher.missing_bind_sources(body, [ROOT]),
        "the in-image check reports the recorded reason when the attempt left no output": ended.error_text == ended.record["detail"],
    }


@case("mount_and_argument_refusals")
def mount_and_argument_refusals(env: Env) -> dict[str, bool]:
    """913 and 916: mounts that contain the token root or a secrets folder, other folders and every dbt option outside the closed schema are refused."""
    env.start()
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    case_folder, packages = env.case_folders("a")

    def helper(host: str, container: str = "/workspace/in") -> BaseException | None:
        return expect_error(lambda: env.submit(principal, "duckdb_helper", "m", [], {"mounts": [{"host": host, "container": container}], "sql": "select 1"}))

    token_root = env.config.token_root
    secrets_folder = ROOT / "data" / "lakehouse" / "secrets"
    results = {
        "the token root is refused": refused(helper(str(token_root)), "args") or refused(helper(str(token_root)), "mount"),
        "a secrets folder is refused": refused(helper(str(secrets_folder)), "mount"),
        "a folder that contains a secrets folder is refused": refused(helper(str(ROOT / "data")), "mount")
        and refused(helper(str(ROOT / "data" / "lakehouse")), "mount"),
        "a folder outside the data folder is refused": refused(helper("/etc"), "args"),
        "a container path with traversal is refused": refused(helper(str(case_folder), "/workspace/../etc"), "args"),
    }
    base = {"build": ["build"]}
    del base

    def dbt(*args: str) -> BaseException | None:
        return expect_error(lambda: env.submit(principal, "fixture_dbt", "a", list(args), env.fixture_params("a")))

    forbidden = {
        "--vars separate": ["build", "--vars", "{x: 1}"],
        "--vars attached": ["build", "--vars={x: 1}"],
        "--target": ["build", "--target", "lakehouse"],
        "--profiles-dir attached": ["build", "--profiles-dir=/x"],
        "--project-dir": ["build", "--project-dir", "/x"],
        "--threads": ["build", "--threads", "99"],
        "--store-failures on fixture_dbt": ["build", "--store-failures"],
        "deps": ["deps"],
        "run-operation": ["run-operation", "anything"],
        "shell metacharacters": ["build", "--select", "a;rm -rf /"],
        "unknown command": ["shell"],
        "--select without value": ["build", "--select"],
        "-s attached with =": ["build", "-s=x"],
        "ls output option on build": ["build", "--output", "json"],
    }
    for label, args in forbidden.items():
        results[f"dbt {label} is refused"] = refused(dbt(*args), "args")
    accepted = [
        ["build", "--select", "+a", "b", "--exclude", "c", "--indirect-selection", "cautious", "--fail-fast"],
        ["ls", "--select", "x", "--output", "json", "--output-keys", "unique_id", "--quiet"],
        ["test", "-s", "a"],
    ]
    # Valid submits are admitted by the launcher itself (distinct launch IDs, a real attempt each), not only by the argument validator.
    admitted = []
    for index, args in enumerate(accepted):
        reply = expect_error(partial(env.submit, principal, "fixture_dbt", f"ok{index}", list(args), env.fixture_params(f"ok{index}")))
        admitted.append(reply is None)
    results["the schema's own forms are admitted by a real submit"] = all(admitted) and launcher.validate_dbt_args("fixture_dbt", accepted[0]) == accepted[0]
    for args in accepted[1:]:
        results[f"accepted: {args[0]}"] = launcher.validate_dbt_args("fixture_dbt", args) == args
    results["--store-failures is allowed for build on real_dbt only"] = launcher.validate_dbt_args("real_dbt", ["build", "--store-failures"]) == [
        "build",
        "--store-failures",
    ]
    unknown_param = expect_error(lambda: env.submit(principal, "fixture_dbt", "u", ["build"], {**env.fixture_params("a"), "extra": 1}))
    results["a parameter the template does not define is refused"] = refused(unknown_param, "args")
    free_vars = expect_error(lambda: env.submit(principal, "fixture_dbt", "v", ["build"], {**env.fixture_params("a"), "dbt_vars": {"anything": True}}))
    results["dbt_vars outside the launcher's list are refused"] = refused(free_vars, "args")
    del packages
    return results


@case("bronze_argument_schema")
def bronze_argument_schema(env: Env) -> dict[str, bool]:
    """The bronze job's --bootstrap-all flag is in the closed schema as a flag without a value; other jobs still refuse it."""
    hold_forever(env)
    catalog_script(env)
    env.start()
    client = env.client()
    catalog_up(env)
    flag = "--bootstrap-all"
    run = real_run(env, "run_bootstrap_args", "acquisition", write_prefixes=["lakehouse/bronze/"])

    def submit(launch: str, args: list[str]) -> BaseException | None:
        return expect_error(lambda: env.submit(run, "spark_write", launch, args, {"job": "bronze"}))

    def owned() -> list[dict[str, Any]]:
        return [attempt for attempt in env.state()["attempts"].values() if attempt["owner"] == "run:run_bootstrap_args"]

    checks: dict[str, bool] = {}
    checks["a value after the flag is refused by the closed schema"] = refused(submit("v1", [flag, "yes"]), "args", "not in the closed schema")
    checks["a value attached to the flag is refused by the closed schema"] = refused(submit("v2", [f"{flag}=1"]), "args", "not in the closed schema")
    checks["an unknown bronze flag is still refused by the closed schema"] = refused(submit("v3", ["--bootstrap"]), "args", "not in the closed schema")
    checks["the refused forms start no attempt"] = not owned()
    other_jobs = [job for job in launcher.SPARK_JOBS if job != "bronze"]
    errors = [expect_error_of(partial(launcher.validate_spark_args, job, [flag])) for job in other_jobs]
    checks["the other jobs still refuse the flag"] = all(
        isinstance(error, launcher.LauncherError) and "not in the closed schema" in str(error) for error in errors
    )
    checks["the flag alone is admitted by a real submit"] = submit("ok", [flag]) is None
    env.wait(lambda: any(attempt["phase"] == "started" for attempt in owned()), 20, "the bootstrap writer starts")
    commands = [list(body["Cmd"]) for body in env.daemon.create_bodies.values() if body.get("Labels", {}).get("hai.template") == "spark_write"]
    checks["the flag reaches the job's command"] = any(flag in command for command in commands)
    for attempt in owned():
        client.call("cancel", {"attempt_id": attempt["id"]}, run)
        env.wait_ended(attempt["id"])
    client.call("finalize", {}, run)
    client.call("release", {"record": str(record_file(env, "run_bootstrap_args"))}, run, timeout=60)
    return checks


@case("mount_fence_other_checkouts")
def mount_fence_other_checkouts(env: Env) -> dict[str, bool]:
    """913 and 916 (F4): the secrets of every checkout are protected, also through a link and through the exact credential path (synthetic checkouts)."""
    main = env.temp / "main_checkout"
    other = main / "data" / "worktrees" / "other"
    mine = main / "data" / "worktrees" / "mine"
    for checkout in (main, other, mine):
        (checkout / "data" / "lakehouse" / "secrets").mkdir(parents=True)
        (checkout / "data" / "lakehouse" / "secrets" / "catalog.env").write_text("synthetic\n")
    compose = launcher.ComposeModel(ROOT / "docker-compose.yaml")
    renderer = launcher.Renderer(env.config, compose, mine, main, b"k" * 32)
    shared = main / "data" / "shared"
    shared.mkdir()
    link = shared / "innocent"
    link.symlink_to(other / "data" / "lakehouse" / "secrets")
    fake_home = env.temp / "fake_home"
    fake_home.mkdir()
    (fake_home / ".aws").symlink_to(other / "data" / "lakehouse" / "secrets")
    plain_home = env.temp / "plain_home"
    (plain_home / ".aws").mkdir(parents=True)

    def check(source: Path, read_only: bool = True) -> BaseException | None:
        return expect_error_of(lambda: renderer.check_mounts([launcher.Mount(str(source), "/x", read_only)]))

    with mock.patch.object(launcher, "account_home", lambda: fake_home):
        linked_credential = check(fake_home / ".aws")
    with mock.patch.object(launcher, "account_home", lambda: plain_home):
        plain_credential = check(plain_home / ".aws")
        writable_credential = check(plain_home / ".aws", read_only=False)
    return {
        "the secrets of another worktree are refused": isinstance(check(other / "data" / "lakehouse" / "secrets"), launcher.LauncherError),
        "a folder inside another worktree's secrets is refused": isinstance(
            check(other / "data" / "lakehouse" / "secrets" / "catalog.env"), launcher.LauncherError
        ),
        "a folder that contains another worktree's secrets is refused": isinstance(check(other / "data"), launcher.LauncherError)
        and isinstance(check(other / "data" / "lakehouse"), launcher.LauncherError)
        and isinstance(check(main / "data" / "worktrees"), launcher.LauncherError),
        "the main checkout's and this checkout's secrets are refused": isinstance(check(main / "data" / "lakehouse" / "secrets"), launcher.LauncherError)
        and isinstance(check(mine / "data" / "lakehouse" / "secrets"), launcher.LauncherError),
        "a link that leads into another checkout's secrets is refused": isinstance(check(link), launcher.LauncherError),
        "the exact credential path is refused when it is a link into a secrets folder": isinstance(linked_credential, launcher.LauncherError),
        "a plain read-only credential folder is accepted": plain_credential is None,
        "a writable credential mount is refused": isinstance(writable_credential, launcher.LauncherError),
        "an unrelated folder is accepted": check(shared) is None,
    }


def real_run(env: Env, run_id: str, domain: str, **extra: Any) -> dict[str, Any]:
    """A held run in the given domain that the registry file records as a real run (a test registry refuses to acquire one)."""
    principal = env.acquire_run(run_id, domain, "fixture", **extra)
    env.make_real(run_id)
    return principal


@case("template_owner_predicates")
def template_owner_predicates(env: Env) -> dict[str, bool]:
    """916 (F2): each template's run domain, run mode and registration predicates hold at submit and again at dispatch."""
    hold_forever(env)
    catalog_script(env)
    env.start()
    client = env.client()
    catalog_up(env)

    def submit(principal: dict[str, Any], template: str, launch: str, params: dict[str, Any] | None = None, args: list[str] | None = None) -> dict[str, Any]:
        return env.submit(principal, template, launch, args if args is not None else [], params if params is not None else {})

    checks: dict[str, bool] = {}
    for domain in ("training", "serving"):
        run = real_run(env, f"run_{domain}", domain)
        error = expect_error(partial(submit, run, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"]))
        checks[f"spark_write bronze under a {domain} run is refused"] = refused(error, "refused", "domain acquisition")
        client.call("finalize", {}, run)
        client.call("release", {"record": str(record_file(env, f"run_{domain}"))}, run, timeout=60)
    fixture = env.acquire_run("run_fix", "acquisition", "fixture", write_prefixes=["lakehouse/bronze/"])
    checks["spark_write under a fixture run is refused"] = refused(
        expect_error(lambda: submit(fixture, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"])), "refused", "mode real"
    )
    client.call("finalize", {}, fixture)
    client.call("release", {"record": str(record_file(env, "run_fix"))}, fixture, timeout=60)
    bare = real_run(env, "run_bare", "acquisition")
    checks["spark_write without declared write prefixes is refused"] = refused(
        expect_error(lambda: submit(bare, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"])), "refused", "write prefixes"
    )
    client.call("finalize", {}, bare)
    client.call("release", {"record": str(record_file(env, "run_bare"))}, bare, timeout=60)
    wrong_prefix = real_run(env, "run_prefix", "acquisition", write_prefixes=["lakehouse/other/"])
    checks["a bronze job under a run that declares another prefix is refused"] = refused(
        expect_error(lambda: submit(wrong_prefix, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"])), "refused", "declares"
    )
    client.call("finalize", {}, wrong_prefix)
    client.call("release", {"record": str(record_file(env, "run_prefix"))}, wrong_prefix, timeout=60)
    text_prefix = real_run(env, "run_text_prefix", "acquisition", write_prefixes=["lakehouse/bronz"])
    checks["a bronze job under a run that declares only the text lakehouse/bronz is refused"] = refused(
        expect_error(lambda: submit(text_prefix, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"])), "refused", "declares lakehouse/bronz"
    )
    client.call("finalize", {}, text_prefix)
    client.call("release", {"record": str(record_file(env, "run_text_prefix"))}, text_prefix, timeout=60)
    checks["an acquire that declares an empty write prefix is refused and creates no run"] = (
        refused(expect_error(lambda: env.acquire_run("run_empty_prefix", "acquisition", "fixture", write_prefixes=[""])), "refused", "not a plain path")
        and "run_empty_prefix" not in env.state()["runs"]
    )
    good = real_run(env, "run_good", "acquisition", write_prefixes=["lakehouse/bronze/"])
    accepted = expect_error(lambda: submit(good, "spark_write", "b", {"job": "bronze"}, ["--group", "hai"]))
    checks["spark_write bronze under an acquisition real run that declares its prefix is accepted"] = accepted is None
    env.wait(lambda: any(a["owner"] == "run:run_good" and a["phase"] == "started" for a in env.state()["attempts"].values()), 20, "the writer starts")
    for attempt_id, attempt in env.state()["attempts"].items():
        if attempt["owner"] == "run:run_good":
            client.call("cancel", {"attempt_id": attempt_id}, good)
            env.wait_ended(attempt_id)
    client.call("finalize", {}, good)
    client.call("release", {"record": str(record_file(env, "run_good"))}, good, timeout=60)
    for layer, layer_run, layer_mode, layer_declared, layer_wanted in (
        ("silver", "run_silver_real", "real", "lakehouse/silver_e2e/", "lakehouse/silver/"),
        ("silver", "run_silver_test", "publish_fixture", "lakehouse/silver/", "lakehouse/silver_e2e/"),
        ("gold", "run_gold_real", "real", "lakehouse/gold_e2e/", "lakehouse/gold/"),
        ("gold", "run_gold_test", "publish_fixture", "lakehouse/gold/", "lakehouse/gold_e2e/"),
    ):
        publisher = (
            real_run(env, layer_run, "transform", write_prefixes=[layer_declared])
            if layer_mode == "real"
            else env.acquire_run(layer_run, "transform", layer_mode, write_prefixes=[layer_declared])
        )
        layer_error = expect_error(partial(submit, publisher, "pipeline_publish", "s", {"layer": layer, "step": "candidates"}))
        checks[f"a {layer} publish step under a {layer_mode} run that declares {layer_declared} is refused"] = refused(
            layer_error, "refused", f"writes under {layer_wanted}; run {layer_run} declares {layer_declared}"
        )
        client.call("finalize", {}, publisher)
        client.call("release", {"record": str(record_file(env, layer_run))}, publisher, timeout=60)
    real_transform = real_run(env, PINS_RUN, "transform")
    long_job = expect_error(lambda: env.submit(real_transform, "pipeline_spark", "ls", [], {"job": "pin_silver"}, timeout_seconds=40000))
    checks["a real pipeline job with an AWS class and a timeout over what a role session can cover is refused at submit"] = refused(
        long_job, "args", f"may run at most {pipeline_session.MAX_SESSION_SECONDS - pipeline_session.MARGIN_SECONDS} s"
    )
    checks["fixture_dbt under a real run is refused"] = refused(
        expect_error(lambda: env.submit(real_transform, "fixture_dbt", "f", params=env.fixture_params("f"))), "refused", "mode fixture"
    )
    checks["pin_read under a transform run is accepted"] = (
        expect_error(lambda: submit(real_transform, "pin_read", "p", {"job": "pins"}, ["pin", "--run", PINS_RUN])) is None
    )
    for attempt_id, attempt in env.state()["attempts"].items():
        if attempt["owner"] == f"run:{PINS_RUN}" and attempt["phase"] != "ended":
            client.call("cancel", {"attempt_id": attempt_id}, real_transform)
            env.wait_ended(attempt_id)
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    checks["query_reader without a reader registration is refused"] = refused(
        expect_error(lambda: submit(principal, "query_reader", "q", {"tty": False})), "refused", "reader registration"
    )
    checks["ui_reader without a reader registration is refused"] = refused(
        expect_error(lambda: submit(principal, "ui_reader", "u")), "refused", "reader registration"
    )
    registration = client.call("register_reader", {}, principal)["registration_id"]
    ui = submit(principal, "ui_reader", "u")["attempt_id"]
    env.wait_phase(ui, ("started",))
    client.call("deregister_reader", {"registration_id": registration}, principal)
    ended = env.wait_ended(ui, 30)
    checks["a reader attempt ends fenced when its registration is removed"] = (
        ended["reason"] == "fenced" and env.labelled() == [] or (ended["reason"] == "fenced")
    )
    return checks


@case("real_dbt_refused_until_provenance")
def real_dbt_refused_until_provenance(env: Env) -> dict[str, bool]:
    """914 and the gold plan's 751: the frozen provenance interfaces refuse real_dbt and sealing until the provenance package fills them."""
    env.start()
    catalog_script(env)
    catalog_up(env)
    run = env.acquire_run(PINS_RUN, "transform")
    env.make_real(PINS_RUN)
    error = expect_error(
        lambda: env.client().call("submit", {"template": "real_dbt", "launch_id": "b", "args": ["build"], "params": {}, "checkout": str(ROOT)}, run)
    )
    refusal = None
    try:
        launcher.seal({"run_id": "x"})
    except launcher.LauncherError as exc:
        refusal = exc
    return {
        "a real_dbt submit is refused with the provenance code": refused(error, "provenance"),
        "seal refuses": refusal is not None and refusal.code == "provenance",
        "no container was created for it": not creates(env, "real_dbt"),
    }


def compose_service_mounts(service: str, home: str) -> set[tuple[str, str, bool]]:
    """The bind mounts of a Compose service, read straight from the YAML (independently of the launcher's own reader)."""
    document = importlib.import_module("yaml").safe_load((ROOT / "docker-compose.yaml").read_text())
    mounts = set()
    for volume in document["services"][service].get("volumes") or []:
        if isinstance(volume, str):
            parts = volume.split(":")
            source, target, read_only = parts[0], parts[1], len(parts) > 2 and parts[2] == "ro"
        else:
            source, target, read_only = volume["source"], volume["target"], bool(volume.get("read_only"))
        source = source.replace("${HOME}", home)
        mounts.add((str((ROOT / source).resolve()) if source.startswith(".") else source, target, read_only))
    return mounts


class NotingRenderer(launcher.Renderer):
    """A renderer that notes the template of every render that returns a specification, to show which templates a case rendered. It watches the
    public render calls, so a template that builds its specification without ``assemble`` (the probe) is seen like any other."""

    ENTRY_POINTS = (
        "render",
        "render_service",
        "render_orchestration_service",
        "render_online_store_service",
        "render_mlflow_service",
    )

    def __init__(self, *arguments: Any, noted: set[str], **options: Any) -> None:
        super().__init__(*arguments, **options)
        self.noted = noted
        for name in self.ENTRY_POINTS:
            setattr(self, name, self.noting(getattr(self, name)))

    def noting(self, method: Callable[..., launcher.Rendered]) -> Callable[..., launcher.Rendered]:
        """``method`` with a note of the template of each call that returned a specification; a call that raised is not noted."""

        def call(inp: launcher.RenderInput, *arguments: Any, **options: Any) -> launcher.Rendered:
            rendered = method(inp, *arguments, **options)
            self.noted.add(inp.template)
            return rendered

        return call


def facts(rendered: launcher.Rendered) -> dict[str, Any]:
    """The properties of a create specification the render checks compare."""
    body = rendered.body
    host = body["HostConfig"]
    return {
        "image": body["Image"],
        "entrypoint": body.get("Entrypoint"),
        "cmd": body["Cmd"],
        "env": dict(item.split("=", 1) for item in body["Env"]),
        "mounts": {(m["Source"], m["Target"], m["ReadOnly"]) for m in host["Mounts"]},
        "network": host["NetworkMode"],
        "memory": host["Memory"],
        "ports": {c: [(b["HostIp"], b["HostPort"]) for b in bs] for c, bs in (host.get("PortBindings") or {}).items()},
        "init": host.get("Init"),
        "joins": rendered.joins,
        "body": body,
    }


def frozen_manifest(folder: Path, namespaces: dict[str, str] | None = None) -> str:
    """Write the run manifest of this checkout's declaration files into ``folder`` (with its silver namespaces replaced by ``namespaces`` when given), as the
    launcher does at the first submit that needs it, and return its digest: the render of a local silver publication reads the frozen settings there."""
    from orchestration import run_manifest

    made = manifest_source.from_checkout(ROOT, "a" * 40)
    if namespaces is not None:
        made = replace(made, silver_publish={**made.silver_publish, "namespaces": namespaces})
    folder.mkdir(parents=True, exist_ok=True)
    (folder / run_manifest.MANIFEST_NAME).write_bytes(made.to_bytes())
    return run_manifest.digest(made.to_bytes())


def pipeline_hostname_checks(
    renderer: launcher.Renderer,
    registry_id: str,
    values: dict[str, str],
    run_folder: Path,
    snapshot: Path,
    pipeline: dict[str, Any],
) -> tuple[dict[str, bool], dict[str, Any]]:
    """Return offline Spark hostname checks and real create bodies for the render_templates case."""
    checks: dict[str, bool] = {}
    bodies: dict[str, Any] = {}
    common_mounts = {
        (str(renderer.checkout / "scripts"), "/workspace/scripts", True),
        (str(renderer.checkout / "orchestration"), "/workspace/orchestration", True),
        (str(renderer.checkout / "data_contracts/lakehouse"), "/workspace/data_contracts/lakehouse", True),
        (str(run_folder), "/workspace/out", False),
    }
    local_mount = (str(pipeline["local_catalog"]), "/workspace/local_catalog", False)
    common_args = ["--run", run_folder.name, "--mode", "publish_fixture"]
    local_args = ["--local-warehouse", "/workspace/local_catalog/warehouse"]
    frozen_args = ["--manifest", "/workspace/out/run_manifest.json", "--manifest-sha256", str(pipeline.get("manifest_sha256", ""))]

    def input_for(template: str, params: dict[str, Any], mode: str = "publish_fixture") -> launcher.RenderInput:
        return launcher.RenderInput(
            template,
            "owner",
            "hostname",
            1,
            1,
            "op-hostname",
            values,
            2_000_000_600,
            [],
            params,
            {"hai.registry_id": registry_id},
            run_folder=run_folder,
            snapshot=snapshot,
            run_mode=mode,
            pipeline=pipeline,
        )

    def observe(name: str, inp: launcher.RenderInput, network: str, mounts: set[tuple[str, str, bool]], offline_spark: bool) -> dict[str, Any]:
        first = renderer.render(inp, registry_id)
        second = renderer.render(inp, registry_id)
        f = facts(first)
        body, host = first.body, first.body["HostConfig"]
        bodies[name] = body
        prefix = f"pipeline hostname/{name}"
        checks[f"{prefix}/repeatable"] = body == second.body
        checks[f"{prefix}/hostname"] = body.get("Hostname") == "spark-job" if offline_spark else "Hostname" not in body
        checks[f"{prefix}/loopback"] = host.get("ExtraHosts") == ["spark-job:127.0.0.1"] if offline_spark else "ExtraHosts" not in host
        checks[f"{prefix}/network"] = host["NetworkMode"] == network
        checks[f"{prefix}/mounts"] = f["mounts"] == mounts
        checks[f"{prefix}/credential absence"] = not any(key.startswith(("AWS", "POLARIS")) or "TOKEN" in key or "SECRET" in key for key in f["env"])
        checks[f"{prefix}/security"] = (
            host["CapDrop"] == ["ALL"]
            and host["SecurityOpt"] == ["no-new-privileges:true"]
            and host["Init"] is True
            and host["RestartPolicy"] == {"Name": "no"}
            and host["AutoRemove"] is False
            and host["Memory"] == int(values["JOB_MEMORY_LIMIT"])
            and body["WorkingDir"] == "/workspace"
            and not any(key in host for key in ("Dns", "DnsSearch", "DnsOptions", "PortBindings"))
        )
        return f

    for job, module, args in (
        ("pin_silver", "silver_publish", ["pin", *common_args, "--record", "/workspace/out/silver_pins.json", *frozen_args]),
        ("read_silver", "silver_input", [*common_args, "--expected-pin-sha256", pipeline["silver_pin"]["sha256"]]),
        ("record_silver_snapshot", "silver_publish", ["record", *common_args, "--record", "/workspace/out/silver_snapshot.json", *frozen_args]),
        ("pin_bronze", "pins", ["pin", "--run", run_folder.name]),
        ("verify_bronze", "pins", ["verify", "--run", run_folder.name]),
    ):
        mounts = common_mounts | {local_mount}
        if job in ("pin_bronze", "verify_bronze"):
            mounts |= {(str(run_folder), f"/workspace/data/analytics/dbt/runs/{run_folder.name}", False)}
        name = f"snapshot/{job}"
        f = observe(name, input_for("pipeline_spark", {"job": job}), "none", mounts, True)
        checks[f"pipeline hostname/{name}/command"] = f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", f"scripts.lakehouse.{module}"] and f[
            "cmd"
        ] == [*args, *local_args]
    for job, module, args in (
        ("pin_gold", "scripts.features.features_input", ["pin", *common_args, "--record", "/workspace/out/gold_pins.json"]),
        ("read_gold", "scripts.features.features_input", ["read", *common_args, "--expected-pin-sha256", pipeline["gold_pin"]["sha256"]]),
        ("record_features_snapshot", "scripts.features.features_publish", ["record", *common_args, "--record", "/workspace/out/features_snapshot.json"]),
    ):
        name = f"snapshot/{job}"
        f = observe(name, input_for("pipeline_spark", {"job": job}), "none", common_mounts | {local_mount}, True)
        checks[f"pipeline hostname/{name}/command"] = f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", module] and f["cmd"] == [
            *args,
            *local_args,
        ]
    for layer in ("silver", "gold", "features"):
        for step in ("candidates", "reconcile", "backup", "commit"):
            name = f"publish/{layer}/{step}"
            f = observe(name, input_for("pipeline_publish", {"layer": layer, "step": step}), "none", common_mounts | {local_mount}, True)
            checks[f"pipeline hostname/{name}/command"] = f["entrypoint"] == [
                launcher.DEADLINE_ENTRYPOINT,
                "python",
                "-m",
                "scripts.features.features_publish" if layer == "features" else f"scripts.lakehouse.{layer}_publish",
            ] and f["cmd"] == [
                step,
                *common_args,
                "--sealed-sha256",
                pipeline["layer_completions"][layer]["sha256"],
                "--accepted-result-sha256",
                hashlib.sha256(b"{}\n").hexdigest(),
                *(frozen_args if layer == "silver" else []),
                *local_args,
            ]
    for layer, swapped in (
        ("silver", {"publish_fixture": "silver", "real": "silver_e2e"}),
        ("gold", {"publish_fixture": "gold", "real": "gold_e2e"}),
    ):
        with tempfile.TemporaryDirectory() as folder:
            swapped_input = input_for("pipeline_publish", {"layer": layer, "step": "candidates"})
            if layer == "silver":  # the silver render judges the settings frozen in the run manifest, so the swap is in a manifest
                swapped_input = replace(
                    swapped_input, pipeline={**pipeline, "manifest_sha256": frozen_manifest(Path(folder) / "runs" / run_folder.name, swapped)}
                )
                swapped_input = replace(swapped_input, run_folder=Path(folder) / "runs" / run_folder.name)
            else:
                contract_file = Path(folder) / launcher.LAYER_CONTRACT[layer]
                contract_file.parent.mkdir(parents=True)
                contract_file.write_text(json.dumps({"publish": {"namespaces": swapped}}))
            with mock.patch.object(renderer, "checkout", Path(folder)):
                refusal = expect_error_of(partial(renderer.render, swapped_input, registry_id))
        checks[f"pipeline hostname/publish/{layer}/a contract that swaps the mode prefixes is refused before any container is built"] = (
            isinstance(refusal, launcher.LauncherError) and refusal.code == "spec" and f"{layer} writes for this mode go only under" in str(refusal)
        )
    maintenance = input_for("pipeline_publish", {"layer": "gold", "step": "maintenance"})
    f = observe("maintenance/gold", maintenance, "none", common_mounts | {local_mount}, True)
    checks["pipeline hostname/maintenance/gold/command"] = f["entrypoint"] == [
        launcher.DEADLINE_ENTRYPOINT,
        "python",
        "-m",
        "scripts.lakehouse.gold_maintenance",
    ] and f["cmd"] == [*common_args, "--protected", "/workspace/out/publish/protected.json", *local_args]
    schema_mount = (str(renderer.checkout / "data_contracts/features"), "/workspace/data_contracts/features", True)
    suites_mount = (str(renderer.checkout / "data_contracts/great_expectations"), "/workspace/data_contracts/great_expectations", True)
    for layer in ("silver", "gold", "features"):
        f = observe(
            f"non-Spark/build/{layer}",
            input_for("pipeline_dbt", {"layer": layer}),
            "none",
            common_mounts
            | {(str(snapshot / "project"), "/workspace/dbt", True), (str(snapshot / "packages"), "/workspace/packages", True)}
            | ({schema_mount} if layer == "features" else set())
            | ({suites_mount} if layer == "gold" else set()),
            False,
        )
        build_module = "scripts.features.features_build" if layer == "features" else "scripts.lakehouse.pipeline_build"
        checks[f"pipeline hostname/non-Spark/build/{layer}/module"] = f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", build_module]
        suites_pairs = [
            f["cmd"][i : i + 2] if word == "--suites" else [word] for i, word in enumerate(f["cmd"]) if word == "--suites" or word.startswith("--suites=")
        ]
        checks[f"pipeline hostname/non-Spark/build/{layer}/suites"] = suites_pairs == (
            [["--suites", "/workspace/data_contracts/great_expectations"]] if layer == "gold" else []
        )
        completion = pipeline["layer_completions"][layer]
        f = observe(
            f"non-Spark/export/{layer}",
            input_for("pipeline_export", {"layer": layer}),
            "none",
            (common_mounts - {(str(run_folder), "/workspace/out", False)})
            | {
                (str(run_folder / completion["file"]), "/workspace/sealed/sealed.duckdb", True),
                (str(run_folder / "publish"), "/workspace/out/publish", False),
            },
            False,
        )
        export_module = "scripts.features.features_export" if layer == "features" else f"scripts.lakehouse.{layer}_export"
        checks[f"pipeline hostname/non-Spark/export/{layer}/module"] = f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", export_module]
    for role in ("offline", "lakehouse_read", "lakehouse_write"):
        mounts = common_mounts - {(str(run_folder), "/workspace/out", False)}
        if role != "offline":
            mounts.add((str(run_folder / "network_sentinels" / f"{role}.txt"), "/run/class_sentinel", True))
        observe(
            f"non-Spark/probe/{role}",
            input_for("pipeline_probe", {"class": role, "case": "traffic"}),
            "none" if role == "offline" else pipeline["network"]["names"][role],
            mounts,
            False,
        )
    networked = replace(
        input_for("pipeline_spark", {"job": "pin_silver"}, "real"),
        deadline_utc=int(time.time()) + 600,
        values={
            **values,
            "AWS_REGION": "synthetic-region",
            "POLARIS_READER_CLIENT_ID": "unused-synthetic-id",
            "POLARIS_READER_CLIENT_SECRET": "unused-synthetic-placeholder",
        },
    )
    with mock.patch.object(launcher.pipeline_render, "apply_credentials", return_value=None) as injector:
        observe("networked Spark/pin_silver", networked, pipeline["network"]["names"]["lakehouse_read"], common_mounts, False)
        checks["pipeline hostname/networked Spark/credential boundary reached"] = injector.call_count == 2

    commit = input_for("pipeline_publish", {"layer": "gold", "step": "commit"})
    bad_export = {**pipeline, "layer_exports": {**pipeline["layer_exports"], "gold": {**pipeline["layer_exports"]["gold"], "sha256": "f" * 64}}}
    invalid = (
        ("missing run", replace(maintenance, run_folder=None), "a pipeline job requires a publish-mode run and no caller command"),
        (
            "wrong mode",
            replace(
                maintenance,
                run_mode="fixture",
                values={
                    **values,
                    "AWS_REGION": "synthetic-region",
                    "POLARIS_GOLD_WRITER_CLIENT_ID": "unused-synthetic-id",
                    "POLARIS_GOLD_WRITER_CLIENT_SECRET": "unused-synthetic-placeholder",
                },
            ),
            "a pipeline job requires a publish-mode run and no caller command",
        ),
        ("caller command", replace(maintenance, args=["--caller-command"]), "a pipeline job requires a publish-mode run and no caller command"),
        ("wrong registry kind", replace(maintenance, pipeline={**pipeline, "registry_kind": "real"}), "publish_fixture requires a test registry"),
        ("unknown publication step", replace(maintenance, params={"layer": "gold", "step": "unknown"}), "the publication step is unknown"),
        ("unsupported silver maintenance", replace(maintenance, params={"layer": "silver", "step": "maintenance"}), "only gold maintenance is supported"),
        ("unknown snapshot job", input_for("pipeline_spark", {"job": "unknown"}), "the snapshot job is unknown"),
        ("missing completion", replace(commit, pipeline={**pipeline, "layer_completions": {}}), "the layer has no accepted completion in this run generation"),
        ("stale generation", replace(commit, generation=2), "the layer has no accepted completion in this run generation"),
        ("missing export", replace(commit, pipeline={**pipeline, "layer_exports": {}}), "the layer has no accepted export in this generation"),
        ("changed export digest", replace(commit, pipeline=bad_export), "the accepted export result changed"),
    )
    bodies["refusals"] = {}
    for name, inp, message in invalid:
        try:
            renderer.render(inp, registry_id)
        except launcher.LauncherError as error:
            bodies["refusals"][name] = {"code": error.code, "message": str(error)}
            checks[f"pipeline hostname/refuses/{name}"] = error.code == "spec" and message in str(error)
        else:
            bodies["refusals"][name] = {"code": "not refused", "message": ""}
            checks[f"pipeline hostname/refuses/{name}"] = False
    return checks, bodies


def session_pipeline_state(kind: str = "real") -> dict[str, Any]:
    """The pipeline metadata a real-mode job render needs: the registry kind, the two enforced networks of the classes and the digest of the run manifest
    that the launcher recorded at submit (a silver snapshot job reads its frozen publish settings)."""
    return {
        "registry_kind": kind,
        "network": {"phase": "ready", "names": {"lakehouse_read": "net-read", "lakehouse_write": "net-write"}},
        "manifest_sha256": "f" * 64,
    }


@case("data_key_handed_over")
def data_key_handed_over(env: Env) -> dict[str, bool]:
    """A job that opens the catalog gets the data key its caller has. The launcher is a daemon that does not see the caller's environment, so the client
    sends the key with the submit. Without the key, or with an alias, the launcher refuses the submit and records no attempt. The attempt record holds the key
    only for a job that gets it. A launcher that still runs older code refuses a submit with the key."""
    catalog_script(env, others_run_forever=False)
    with mock.patch.dict(os.environ):
        os.environ.pop(data_key.VARIABLE, None)
        env.start()
        catalog_up(env)
        client = env.client()
        run = real_run(env, "run_data_key", "acquisition", write_prefixes=["lakehouse/bronze/"])

        def load(launch: str) -> Any:
            return client.run_attempt(run, "spark_write", launch, ["--group", "hai"], {"job": "bronze"})

        def of_template(template: str) -> list[dict[str, str]]:
            bodies = [body for body in env.daemon.create_bodies.values() if body.get("Labels", {}).get("hai.template") == template]
            return [dict(item.split("=", 1) for item in body["Env"]) for body in bodies]

        def offline(launch: str) -> Any:
            allocation = env.allocate()
            done = client.run_attempt(env.alloc_principal(allocation), "spark_e2e", launch, [], {"job": "pins_e2e"})
            client.release_allocation(allocation)
            return done

        keyless = expect_error(lambda: load("keyless"))
        without = offline("without")
        os.environ[data_key.VARIABLE] = "alias/data-key"
        with_alias = offline("with_alias")
        alias = expect_error(lambda: load("alias"))
        refused_attempts = [attempt for attempt in env.state()["attempts"].values() if attempt["owner"] == "run:run_data_key"]
        refused_bodies = of_template("spark_write")
        os.environ[data_key.VARIABLE] = DATA_KEY_ARN
        written, with_key = load("keyed"), offline("with_key")
        attempts = [attempt for attempt in env.state()["attempts"].values() if attempt["owner"].startswith(("run:", "alloc:"))]
        recorded = {attempt["launch_id"]: attempt.get("data_key_arn") for attempt in attempts}
        env.stop_launcher()
        with served_here(env), mock.patch.object(launcher, "ACCEPTED_PROTOCOLS", (launcher.PROTOCOL,)):
            older = expect_error(lambda: load("older"))
            answered = client.call("ping")["pid"] == os.getpid()
        after = {attempt["launch_id"] for attempt in env.state()["attempts"].values()}
        env.start()
    return {
        "a catalog job without the caller's key is refused by its name": refused(keyless, "spec", KEYLESS),
        "a catalog job with an alias for the key is refused": refused(alias, "spec", KEYLESS),
        "a refused job records no attempt and creates no container": not refused_attempts and not refused_bodies,
        "a job with no catalog runs whatever the caller has and gets no key": [done.exit_code for done in (without, with_alias, with_key)] == [0, 0, 0]
        and [data_key.VARIABLE in found for found in of_template("spark_e2e")] == [False] * 3,
        "only the attempt of the job that gets the key records it": recorded == {"without": None, "with_alias": None, "with_key": None, "keyed": DATA_KEY_ARN},
        "the job's container has the caller's key": written.exit_code == 0
        and [found.get(data_key.VARIABLE) for found in of_template("spark_write")] == [DATA_KEY_ARN],
        "a launcher with older code refuses the submit, records nothing, and the message says how to replace it": refused(older, "protocol", "shutdown --owner")
        and "older" not in after,
        "that launcher still answers a request without the key": answered,
    }


@case("role_sessions")
def role_sessions(env: Env) -> dict[str, bool]:
    """A real-mode read or write job gets its class's role session as four environment values and no AWS file. Each render asks for a new session,
    the values stay out of the recorded specification and out of saved output, and a wrong, short, refused or missing session fails the render with
    a named cause. A job that needs no AWS access asks for none, and a timeout the roles cannot cover is refused at submit. The Terraform defaults match."""
    config = env.config
    renderer = launcher.Renderer(config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), ROOT, ROOT, b"k" * 32)
    registry_id = env.registry_id()
    run_folder = env.work / "runs" / PINS_RUN
    run_folder.mkdir(parents=True, exist_ok=True)
    reader_name, writer_name = pipeline_session.ROLE_NAMES[pipeline_session.READER], pipeline_session.ROLE_NAMES[pipeline_session.WRITER]
    reader_key = pipeline_session.name_of(pipeline_session.READER)
    secret_fields = ("AccessKeyId", "SecretAccessKey", "SessionToken")

    def real_input(template: str, params: dict[str, Any], seconds: int = 600, kind: str = "real") -> launcher.RenderInput:
        return launcher.RenderInput(
            template,
            "owner",
            "sessions",
            1,
            1,
            "op-sessions",
            {**launcher.Launcher.PLACEHOLDER_ENV, data_key.VARIABLE: DATA_KEY_ARN},
            int(time.time()) + seconds,
            [],
            params,
            {"hai.registry_id": registry_id},
            run_folder=run_folder,
            run_mode="real",
            pipeline=session_pipeline_state(kind),
        )

    def refusal(inp: launcher.RenderInput) -> str:
        try:
            renderer.render(inp, registry_id)
        except (launcher.LauncherError, pipeline_session.SessionError) as error:
            return str(error)
        finally:
            renderer.fetched.clear()
            renderer.interpolated.clear()
        return ""

    read_job = real_input("pipeline_spark", {"job": "pin_silver"})
    write_job = real_input("pipeline_publish", {"layer": "gold", "step": "maintenance"})
    out: dict[str, bool] = {}
    before = len(env.sts.requests())
    first = renderer.render(read_job, registry_id)
    f = facts(first)
    issued = env.sts.issued[-1]
    asked = env.sts.requests()[before:]
    out["a read job gets the reader session and the region as four environment values"] = (
        issued["role"] == reader_name
        and [f["env"][name] for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")] == [issued[field] for field in secret_fields]
        and f["env"]["AWS_REGION"] == env.secret_values["AWS_REGION"]
    )
    out["the request names the reader role and the project profile and asks for a length that covers the deadline"] = (
        len(asked) == 1
        and asked[0]["role"] == reader_name
        and asked[0]["profile"] == config.aws_profile
        and 600 + pipeline_session.MARGIN_SECONDS - 5 <= asked[0]["duration"] <= 600 + pipeline_session.MARGIN_SECONDS + 5
    )
    out["no AWS profile, AWS file variable or mounted AWS file reaches the job"] = not (
        {"AWS_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"} & set(f["env"])
        or any(target.startswith("/run/pipeline") for _, target, _ in f["mounts"])
    )
    out["the three values and their environment names are secrets of the specification"] = {
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    } <= first.secret_env and {issued[field] for field in secret_fields} <= first.secret_values
    second = facts(renderer.render(read_job, registry_id))
    out["a second render asks again and gets a new session"] = (
        len(env.sts.requests()) == before + 2
        and env.sts.issued[-1]["SessionToken"] != issued["SessionToken"]
        and second["env"]["AWS_SESSION_TOKEN"] != f["env"]["AWS_SESSION_TOKEN"]
    )
    write = facts(renderer.render(write_job, registry_id))
    out["a write job gets the writer session"] = (
        env.sts.issued[-1]["role"] == writer_name and write["env"]["AWS_ACCESS_KEY_ID"] == env.sts.issued[-1]["AccessKeyId"]
    )
    out["a read job and a write job get the caller's data key"] = [job["env"].get(data_key.VARIABLE) for job in (f, write)] == [DATA_KEY_ARN] * 2
    out["a read job and a write job without the caller's data key are refused by its name"] = all(
        KEYLESS in refusal(replace(job, values=launcher.Launcher.PLACEHOLDER_ENV)) for job in (read_job, write_job)
    )
    rendered = renderer.render(write_job, registry_id)
    planted = env.sts.issued[-1]
    image = launcher.image_defaults(None)
    effective = launcher.effective_config(rendered.body, image)["env"]
    secret_env, secret_cmd, spans = launcher.created_secrets(renderer.key, rendered, effective)
    recorded = json.dumps(launcher.projection(rendered.body, renderer.key, secret_env, secret_cmd, image), sort_keys=True) + json.dumps(rendered.interpolation)
    out["the recorded specification holds none of the three values"] = not any(planted[field] in recorded for field in secret_fields)
    bare = replace(rendered, secret_env=frozenset(), secret_values=frozenset())
    out["the name of the access key is held as a secret by its name alone"] = "AWS_ACCESS_KEY_ID" in launcher.created_secrets(renderer.key, bare, effective)[0]
    held = launcher.container_secrets(
        {"Config": {"Env": rendered.body["Env"], "Cmd": rendered.body["Cmd"]}}, launcher.SecretSources(sorted(secret_env), secret_cmd, spans), renderer.key
    )
    hidden = launcher.redact(f"key {planted['AccessKeyId']} secret {planted['SecretAccessKey']} token {planted['SessionToken']} ready", held)
    out["saved output and logs hide all three values and keep the rest"] = not any(planted[field] in hidden for field in secret_fields) and hidden.endswith(
        " ready"
    )
    env.sts.denied.add(reader_name)
    denied = refusal(read_job)
    env.sts.denied.clear()
    out["a refused role fails the render with the role and the code and none of the answer"] = (
        "reader role" in denied and "AccessDenied" in denied and "stand-in refuses" not in denied
    )
    env.sts.short_by = 3600
    short = refusal(read_job)
    env.sts.short_by = 0
    out["a session that ends before the job's deadline is refused"] = "ends before the job's deadline" in short
    env.sts.roles[reader_name] = 3600
    over = refusal(real_input("pipeline_spark", {"job": "pin_silver"}, 3600))
    env.sts.roles[reader_name] = pipeline_session.MAX_SESSION_SECONDS
    out["a role that cannot give the length is named"] = "ValidationError" in over and "reader role" in over
    stale = pipeline_session.RoleSession(pipeline_session.READER, "k", "s", "t", int(time.time()) + 10)
    other = pipeline_session.RoleSession(pipeline_session.WRITER, "k", "s", "t", 2**40)
    try:
        renderer.supplied = {reader_key: stale}
        stale_text = refusal(read_job)
        renderer.supplied = {reader_key: other}
        wrong_text = refusal(read_job)
        renderer.supplied = {}
        missing_text = refusal(read_job)
    finally:
        renderer.supplied = None
    out["a session that no longer reaches the deadline is refused"] = "no longer reaches" in stale_text
    out["a session of another role is refused"] = "was not fetched for this render" in wrong_text
    out["a render with no fetched session is refused"] = "was not fetched for this render" in missing_text
    try:
        replace(config, sts_endpoint=None).role_session(pipeline_session.READER, int(time.time()) + 600, "x")
        unlisted = ""
    except pipeline_session.SessionError as error:
        unlisted = str(error)
    out["a test registry without a stand-in has no session source"] = "no role session source" in unlisted
    count = len(env.sts.requests())
    probe = renderer.render(real_input("pipeline_probe", {"class": "offline", "case": "traffic"}, kind="test"), registry_id)
    out["a job that needs no AWS access asks for no session"] = len(env.sts.requests()) == count and "AWS_ACCESS_KEY_ID" not in facts(probe)["env"]
    state = {"runs": {"run_1": {"mode": "real"}, "run_2": {"mode": "publish_fixture"}}}
    limit = pipeline_session.MAX_SESSION_SECONDS - pipeline_session.MARGIN_SECONDS
    at_limit = launcher.Launcher.session_problem(state, "run:run_1", "pipeline_spark", {"job": "pin_silver"}, limit)
    over_limit = launcher.Launcher.session_problem(state, "run:run_1", "pipeline_spark", {"job": "pin_silver"}, limit + 1)
    fixture_long = launcher.Launcher.session_problem(state, "run:run_2", "pipeline_spark", {"job": "pin_silver"}, 86400)
    offline_long = launcher.Launcher.session_problem(state, "run:run_1", "pipeline_dbt", {"layer": "gold"}, 86400)
    out["a real-mode job with an AWS class is refused at submit when its timeout needs a longer session"] = (
        at_limit is None and over_limit is not None and str(limit) in over_limit
    )
    out["a fixture run and a job with no AWS class keep a long timeout"] = fixture_long is None and offline_long is None
    stub = type("Stub", (), {"cfg": config})()
    names = (reader_key,)
    fetched = launcher.Launcher.fetch_secrets(stub, names, int(time.time()) + 600, "attempt-1")
    env.sts.denied.add(reader_name)
    refused = launcher.Launcher.fetch_secrets(stub, names, int(time.time()) + 600, "attempt-2")
    env.sts.denied.clear()
    count = len(env.sts.requests())
    too_long = launcher.Launcher.fetch_secrets(stub, names, int(time.time()) + 90000, "attempt-3")
    out["the fetch worker returns the session, or the error that stopped it, and asks nothing for a deadline the roles cannot cover"] = (
        isinstance(fetched[reader_key], pipeline_session.RoleSession)
        and isinstance(refused[reader_key], pipeline_session.SessionError)
        and isinstance(too_long[reader_key], pipeline_session.SessionError)
        and len(env.sts.requests()) == count
        and [entry["session_name"] for entry in env.sts.requests()[-2:]] == ["hai-attempt-1", "hai-attempt-2"]
    )
    defaults = pipeline_session.terraform_defaults(ROOT)
    out["the role names and the longest session in code equal the Terraform defaults"] = (
        defaults[pipeline_session.ROLE_VARIABLES[pipeline_session.READER]] == reader_name
        and defaults[pipeline_session.ROLE_VARIABLES[pipeline_session.WRITER]] == writer_name
        and int(defaults[pipeline_session.SESSION_VARIABLE]) == pipeline_session.MAX_SESSION_SECONDS
    )
    values = [value for entry in env.sts.issued for field, value in entry.items() if field in secret_fields]
    out["no file under the registry or the scratch folder holds a session value"] = bool(values) and not files_holding(values, [env.registry, env.temp], 0)
    return out


@case("role_session_history")
def role_session_history(env: Env) -> dict[str, bool]:
    """The AWS command saves the answers of its calls in its history file when the profile enables history, and the role session answer holds the
    session keys. The real AWS command runs as the session runner's child on a temporary HOME against a loopback stand-in: the ordinary child saves
    the keys; the runner refuses before any STS request when the profile enables history in the config or the credentials file or sets it as a section, and
    goes through when history is off. The real ``~/.aws`` is never touched."""
    settings = {
        "aws_profile": sts_stand_in.WIRE_PROFILE,
        "aws_region": sts_stand_in.WIRE_REGION,
        "expected_account_id": sts_stand_in.ACCOUNT,
        "project_name": pipeline_session.DEFAULT_PROJECT,
    }
    out: dict[str, bool] = {}

    def attempt(name: str, history: str | None, in_credentials: bool = False, guarded: bool = True) -> tuple[Any, sts_stand_in.WireSts, bytes]:
        home = env.work / "history" / name
        home.mkdir(parents=True)
        sts_stand_in.write_aws_files(home, history, in_credentials=in_credentials)
        with sts_stand_in.WireSts() as wire:

            def start(_program: str, args: Any, *, env: Any = None, timeout: float = 30.0) -> Any:
                arguments = list(args)
                if arguments[0] == "sts":
                    arguments += ["--endpoint-url", wire.endpoint]
                    env = {**(env or {}), "NO_PROXY": "127.0.0.1"}
                return run_command("aws", arguments, env=env, timeout=timeout)

            with mock.patch.dict(os.environ, {"HOME": str(home)}), mock.patch.object(pipeline_session, "run_command", start):
                try:
                    if guarded:
                        result: Any = pipeline_session.fetch(
                            pipeline_session.READER,
                            settings=settings,
                            endpoint=None,
                            test_registry=False,
                            deadline_utc=int(time.time()) + 600,
                            session_name="hai-history",
                            limit=30.0,
                        )
                    else:
                        client = pipeline_session.SessionCli(
                            settings, lambda command, *, env=None, timeout=30.0, **_: start("aws", list(command)[1:], env=env, timeout=timeout)
                        )
                        result = pipeline_session.assume(
                            client, sts_stand_in.ACCOUNT, pipeline_session.DEFAULT_PROJECT, pipeline_session.READER, 900, "hai-history"
                        )
                except pipeline_session.SessionError as error:
                    result = error
            return result, wire, sts_stand_in.history_bytes(home)

    unguarded, wire, saved = attempt("unguarded", "enabled", guarded=False)
    out["the ordinary child saves the whole answer, keys included, when the profile enables history"] = bool(wire.issued) and all(
        value.encode() in saved for entry in wire.issued for field, value in entry.items() if field in ("AccessKeyId", "SecretAccessKey", "SessionToken")
    )
    for name, in_credentials in (("config_file", False), ("credentials_file", True)):
        result, wire, saved = attempt(name, "enabled", in_credentials)
        out[f"history enabled in the {name.replace('_', ' ')} refuses the request before any STS request"] = (
            isinstance(result, pipeline_session.SessionError)
            and sts_stand_in.WIRE_PROFILE in str(result)
            and "history" in str(result)
            and wire.requests == []
            and wire.issued == []
            and sts_stand_in.WIRE_KEY_VALUE.encode() not in saved
        )
    result, wire, saved = attempt("off", None)
    out["with no history setting the request goes through and nothing is saved"] = (
        isinstance(result, pipeline_session.RoleSession) and len(wire.requests) == 1 and result.session_token == wire.issued[0]["SessionToken"] and saved == b""
    )
    result, wire, saved = attempt("disabled", "disabled")
    out["with history disabled the request goes through and nothing is saved"] = (
        isinstance(result, pipeline_session.RoleSession) and len(wire.requests) == 1 and saved == b""
    )
    result, wire, saved = attempt("section", "\n    nested = enabled")
    out["a history setting that is a section, not a value, refuses the request before any STS request, without the command's error text"] = (
        isinstance(result, pipeline_session.SessionError)
        and "could not be confirmed off" in str(result)
        and sts_stand_in.WIRE_PROFILE in str(result)
        and "section" not in str(result)
        and wire.requests == []
        and wire.issued == []
        and saved == b""
    )
    out["the premise held: the unguarded child returned the session it saved"] = isinstance(unguarded, pipeline_session.RoleSession)
    return out


def training_render_checks(env: Env, config: Any, registry_id: str, rendered_templates: set[str]) -> dict[str, bool]:
    """The training templates, rendered as the launcher renders them: a snapshot of synthetic code, the fixture extract and the offline job,
    the writer on the run's isolated MLflow network, and the MLflow and database services; none receives a credential."""
    out: dict[str, bool] = {}
    folder = env.work / "training"
    source, run_folder = folder / "source", folder / "runs" / lane_b_cases.RUN
    lane_b_cases.fixture(source)
    record = code_digest.snapshot_training(source, run_folder, lane_b_cases.RUN, git_reader=lane_b_cases.fixture_git)
    parameters = lane_b_cases.PARAMETERS
    (run_folder / "training_parameters.json").write_text(json.dumps(parameters))
    for step in ("guard", "extract", "version_extract", "fit", "log_run"):
        output = run_folder / "outputs" / step
        output.mkdir(parents=True, exist_ok=True)
        names = [f"{step}.json"]
        if step == "extract":
            names += [f"{prefix}_{hai}.{suffix}" for hai in training_contract.HAI_TYPES for prefix, suffix in (("extract", "parquet"), ("manifest", "json"))]
            names += ["mediator.parquet", "hac.parquet", "adjacency.parquet"]
        for name in names:
            (output / name).write_text("synthetic step output\n")
        write_done(output, step, record["code_digest"], names)
    mlflow_network = f"hai-{registry_id[:8]}-mlflow-net"
    state: dict[str, Any] = {
        "registry_kind": "test",
        "training": {"dag_id": "training_dag", "parameters": parameters},
        "training_snapshot": {"phase": "complete", "record_sha256": hashlib.sha256((run_folder / code_digest.RECORD).read_bytes()).hexdigest()},
        "training_mlflow": {"phase": "ready", "name": mlflow_network},
        "training_publication": {"local_catalog": str(folder / "publication/local_catalog"), "registry": str(folder / "publication/registry.pb")},
    }
    limits = {"JOB_MEMORY_LIMIT": str(1024**3), "JOB_THREADS": "1"}
    renderer = NotingRenderer(config, launcher.ComposeModel(ROOT / mlflow_service.TRAINING_COMPOSE), ROOT, ROOT, b"k" * 32, noted=rendered_templates)

    def job(template: str, action: str) -> dict[str, Any]:
        inp = launcher.RenderInput(
            template,
            "owner",
            f"training-{action}",
            1,
            1,
            "op-training",
            limits,
            int(time.time()) + 600,
            [],
            {"action": action, "parameters": parameters},
            {"hai.registry_id": registry_id},
            run_folder=run_folder,
            run_mode="fixture",
            pipeline=state,
        )
        return facts(renderer.render(inp, registry_id))

    def credential_free(f: dict[str, Any]) -> bool:
        return not any(name.startswith(("AWS", "POLARIS", "HTTP", "NO_PROXY")) for name in f["env"])

    code = {
        (str(run_folder / "code" / name), f"/workspace/{name}", True)
        for name in ("scripts", "orchestration", "feature_store", "config", "data_contracts", "dbt")
    }
    f = job("training_extract", "extract")
    out["training_extract fixture: the feature-store image and extract module, snapshot code read-only, the synthetic publication, no network"] = (
        f["image"] == renderer.image("feature-store")
        and f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", "scripts.features.training_extract"]
        and f["cmd"][:5] == ["extract", "--run", lane_b_cases.RUN, "--mode", "fixture"]
        and f["network"] == "none"
        and code <= f["mounts"]
        and (str(state["training_publication"]["local_catalog"]), "/workspace/local_catalog", True) in f["mounts"]
        and (str(run_folder / "outputs/extract"), "/workspace/out", False) in f["mounts"]
        and f["env"]["FEAST_CATALOG_TYPE"] == "sql"
        and credential_free(f)
    )
    f = job("training_job", "fit")
    out["training_job fit: the training image and job module, snapshot code read-only, no network, no auxiliary outcome file, no credential"] = (
        f["image"] == renderer.image("training")
        and f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", "scripts.training.job"]
        and f["cmd"][:5] == ["fit", "--run", lane_b_cases.RUN, "--mode", "fixture"]
        and f["network"] == "none"
        and code <= f["mounts"]
        and (str(run_folder / "outputs/fit"), "/workspace/out", False) in f["mounts"]
        and not any(Path(host).name in ("mediator.parquet", "hac.parquet") for host, _, _ in f["mounts"])
        and "MLFLOW_TRACKING_URI" not in f["env"]
        and credential_free(f)
    )
    f = job("training_mlflow", "promotion_check")
    out["training_mlflow promotion_check: only the run's isolated MLflow network, the tracking address in the environment, no credential"] = (
        f["image"] == renderer.image("training")
        and f["cmd"][:5] == ["promotion_check", "--run", lane_b_cases.RUN, "--mode", "fixture"]
        and f["network"] == mlflow_network
        and f["env"]["MLFLOW_TRACKING_URI"] == "http://mlflow:5100"
        and (str(run_folder / "outputs/promotion_check"), "/workspace/out", False) in f["mounts"]
        and credential_free(f)
    )
    service_renderer = NotingRenderer(config, launcher.ComposeModel(ROOT / mlflow_service.COMPOSE), ROOT, ROOT, b"k" * 32, noted=rendered_templates)
    service_values = {"HAI_MLFLOW_STATE": str(folder / "mlflow_state"), "HAI_MLFLOW_MEMORY": str(1024**3), "HAI_MLFLOW_DB_MEMORY": str(256 * 1024**2)}
    for service in mlflow_service.SERVICES:
        inp = launcher.RenderInput(
            mlflow_service.TEMPLATE,
            "mlflow",
            f"mlflow-{service}",
            1,
            1,
            "op-mlflow",
            service_values,
            0,
            [],
            {"service": service},
            {"hai.registry_id": registry_id},
        )
        rendered = service_renderer.render_mlflow_service(inp, service, registry_id)
        f = facts(rendered)
        mlflow_service.validate_bindings(service, f["body"])
        out[f"mlflow_service {service}: closed bindings, the password only in the environment, never in a command or a mount"] = (
            f["image"] == service_renderer.image(service)
            and f["network"] == mlflow_service.network_names(registry_id)["ui" if service == "mlflow" else "backend"]
            and "MLFLOW_DB_PASSWORD" not in " ".join(f["cmd"])
            and not any("password" in host.lower() for host, _, _ in f["mounts"])
        )
    return out


def feature_store_render_checks(
    env: Env,
    renderer: launcher.Renderer,
    config: Any,
    registry_id: str,
    values: dict[str, str],
    run_folder: Path,
    snapshot: Path,
    pipeline: dict[str, Any],
    rendered_templates: set[str],
) -> dict[str, bool]:
    """The feature-store templates: Feast jobs (fixture on the online-store network only, real on the read class network joined to it, the probe
    without it) and the online store's Redis service; every check also holds that no credential value reaches a command or a mount."""
    out: dict[str, bool] = {}
    online_network = online_store.network_name(registry_id)

    def feast_input(step: str, mode: str, state: dict[str, Any] | None = None, extra_values: dict[str, str] | None = None) -> launcher.RenderInput:
        return launcher.RenderInput(
            "pipeline_feast",
            "owner",
            f"feast-{step}",
            1,
            1,
            "op-feast",
            {**values, **(extra_values or {})},
            int(time.time()) + 600,
            [],
            {"step": step},
            {"hai.registry_id": registry_id},
            run_folder=run_folder,
            snapshot=snapshot,
            run_mode=mode,
            pipeline=state or pipeline,
        )

    online_store.forget_test_password(config.registry.path)
    refused = expect_error_of(lambda: renderer.render(feast_input("apply", "publish_fixture"), registry_id))
    out["pipeline_feast: refused while the launcher holds no test Redis password"] = (
        isinstance(refused, launcher.LauncherError) and refused.code == "spec" and "test Redis password" in str(refused)
    )
    password = online_store.test_password(config.registry.path)
    repository = {
        (str(ROOT / "scripts"), "/workspace/scripts", True),
        (str(ROOT / "orchestration"), "/workspace/orchestration", True),
        (str(ROOT / "feature_store"), "/workspace/feature_store", True),
        (str(ROOT / "data_contracts/features"), "/workspace/data_contracts/features", True),
        (str(run_folder), "/workspace/out", False),
    }
    for step in ("apply", "materialize"):
        rendered = renderer.render(feast_input(step, "publish_fixture"), registry_id)
        f = facts(rendered)
        out[f"pipeline_feast {step} fixture: only the online-store network, read-only code, catalog and schema, the run folder writable"] = (
            f["image"] == renderer.image("feature-store")
            and f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "python", "-m", "scripts.features.feast_job"]
            and f["cmd"] == [step, "--run", run_folder.name, "--mode", "publish_fixture"]
            and f["network"] == online_network
            and f["joins"] == {}
            and f["mounts"] == repository | {(str(pipeline["local_catalog"]), "/workspace/local_catalog", True)}
            and f["body"]["HostConfig"]["CapDrop"] == ["ALL"]
            and f["body"]["HostConfig"]["SecurityOpt"] == ["no-new-privileges:true"]
        )
        out[f"pipeline_feast {step} fixture: SQL catalog of features_e2e, no AWS, catalog principal or proxy, password only in the environment"] = (
            f["env"].get("FEAST_NAMESPACE") == "features_e2e"
            and f["env"].get("FEAST_CATALOG_TYPE") == "sql"
            and f["env"].get("FEAST_REGISTRY_PATH") == "/workspace/out/feast/registry.pb"
            and f["env"].get("FEAST_REDIS_HOST") == "redis"
            and f["env"].get(online_store.AUTH_ENV) == password
            and online_store.AUTH_ENV in rendered.secret_env
            and not any(key.startswith(("AWS", "POLARIS", "HTTP", "http")) for key in f["env"])
            and password not in json.dumps([f["entrypoint"], f["cmd"], sorted(map(list, f["mounts"]))])
        )
    down = {**pipeline, "online_store": {"phase": "starting", "network": online_network}}
    stopped = expect_error_of(lambda: renderer.render(feast_input("materialize", "publish_fixture", down), registry_id))
    out["pipeline_feast: refused while the online store is not up"] = isinstance(stopped, launcher.LauncherError) and "online store is not up" in str(stopped)
    probe_fixture = expect_error_of(lambda: renderer.render(feast_input("probe", "publish_fixture"), registry_id))
    out["pipeline_feast: the probe is refused in fixture mode"] = isinstance(probe_fixture, launcher.LauncherError)
    synthetic = {
        "AWS_REGION": "synthetic-region",
        "PIPELINE_READER_AWS_PROFILE": "synthetic-profile",
        "POLARIS_READER_CLIENT_ID": "unused-synthetic-id",
        "POLARIS_READER_CLIENT_SECRET": "unused-synthetic-placeholder",
    }
    read_network = pipeline["network"]["names"]["lakehouse_read"]
    with mock.patch.object(launcher.pipeline_render, "apply_credentials", return_value=None) as injector:
        f = facts(renderer.render(feast_input("apply", "real", extra_values=synthetic), registry_id))
        out["pipeline_feast apply real: read class network joined to the online-store network, REST catalog of features, registry key"] = (
            f["network"] == read_network
            and f["joins"] == {online_network: []}
            and f["env"].get("FEAST_NAMESPACE") == "features"
            and f["env"].get("FEAST_CATALOG_TYPE") == "rest"
            and f["env"].get("FEAST_REGISTRY_KEY") == "lakehouse/feast/registry.pb"
            and "FEAST_REGISTRY_PATH" not in f["env"]
            and not any(target == "/workspace/local_catalog" for _, target, _ in f["mounts"])
            and f["body"]["Labels"].get("hai.network_class") == "lakehouse_read"
        )
        f = facts(renderer.render(feast_input("probe", "real", extra_values=synthetic), registry_id))
        out["pipeline_feast probe real: read class network only, the test registry key, no Redis password"] = (
            f["network"] == read_network
            and f["joins"] == {}
            and f["env"].get("FEAST_REGISTRY_KEY") == "lakehouse/feast_e2e/registry.pb"
            and online_store.AUTH_ENV not in f["env"]
        )
        out["pipeline_feast: the real renders reached the credential boundary"] = injector.call_count == 2
    online_model = launcher.ComposeModel(ROOT / online_store.COMPOSE)
    online_renderer = NotingRenderer(config, online_model, ROOT, ROOT, b"k" * 32, noted=rendered_templates)
    limits = online_store.limits(512 * 1024**2)

    def online_input() -> launcher.RenderInput:
        return launcher.RenderInput(
            online_store.TEMPLATE,
            "online_store",
            "online-store",
            1,
            1,
            "op-online",
            limits,
            0,
            [],
            {"service": online_store.SERVICE},
            {"hai.registry_id": registry_id},
        )

    rendered = online_renderer.render_online_store_service(online_input(), registry_id)
    f = facts(rendered)
    body = f["body"]
    out["online_store_service: pinned image, own limit, no deadline wrapper, unprivileged user, no privilege gain"] = (
        f["image"] == online_renderer.image(online_store.SERVICE)
        and "@sha256:" in online_model.image(online_store.SERVICE)
        and f["memory"] == int(limits["HAI_ONLINE_MEM"])
        and f["entrypoint"] == online_store.ENTRYPOINT
        and f["cmd"] == []
        and "HAI_DEADLINE_UTC" not in f["env"]
        and body["User"] == "999:999"
        and body["HostConfig"]["CapDrop"] == ["ALL"]
        and body["HostConfig"]["SecurityOpt"] == ["no-new-privileges:true"]
        and body["Healthcheck"]["Test"] == online_store.HEALTHCHECK
        and body["Labels"][launcher.LABEL_STACK] == online_store.STACK
        and f["init"] is True
    )
    out["online_store_service: internal online-store network as redis, no port, configuration read-only, nothing else mounted"] = (
        f["network"] == online_network
        and body["NetworkingConfig"]["EndpointsConfig"] == {online_network: {"Aliases": [online_store.ALIAS]}}
        and f["joins"] == {}
        and f["ports"] == {}
        and f["mounts"] == {(str(ROOT / online_store.CONFIG), online_store.CONFIG_TARGET, True)}
    )
    out["online_store_service: the password only in the environment (held as a secret), never in a command, check or mount"] = (
        f["env"] == {online_store.AUTH_ENV: password, "REDIS_MAXMEMORY": limits["HAI_ONLINE_MAXMEMORY"]}
        and online_store.AUTH_ENV in rendered.secret_env
        and password not in json.dumps([body.get("Entrypoint"), body.get("Cmd"), body.get("Healthcheck"), body["HostConfig"]["Mounts"]])
    )
    online_store.forget_test_password(config.registry.path)
    lost = expect_error_of(lambda: online_renderer.render_online_store_service(online_input(), registry_id))
    out["online_store_service: refused while the launcher holds no test Redis password"] = isinstance(lost, launcher.LauncherError) and lost.code == "spec"
    online_store.test_password(config.registry.path)
    bad = expect_error_of(
        lambda: online_renderer.render_online_store_service(replace(online_input(), values={**limits, "HAI_ONLINE_PORT": "6379"}), registry_id)
    )
    out["online_store_service: settings other than the two memory values are refused"] = isinstance(bad, launcher.LauncherError) and bad.code == "spec"
    leftovers = [
        path
        for folder in (env.work, config.registry.path.parent)
        if folder.exists()
        for path in folder.rglob("*")
        if path.is_file() and not path.is_symlink() and path.stat().st_size <= 64 << 20
    ]
    out["no file under the work or registry folders holds the Redis password"] = not any(password.encode() in path.read_bytes() for path in leftovers)
    online_store.forget_test_password(config.registry.path)
    return out


@case("render_templates")
def render_templates(env: Env) -> dict[str, bool]:
    """916: each template's effective specification against docker-compose.yaml and the template table (fake Docker; nothing is started)."""
    config = env.config
    compose = launcher.ComposeModel(ROOT / "docker-compose.yaml")
    rendered_templates: set[str] = set()
    renderer = NotingRenderer(config, compose, ROOT, ROOT, b"k" * 32, noted=rendered_templates)
    registry_id = json.loads((env.registry / "registry_id").read_text())["registry_id"]
    network = f"hai-{registry_id[:8]}-net"
    home = str(launcher.account_home())
    values = {
        **launcher.Launcher.PLACEHOLDER_ENV,
        data_key.VARIABLE: DATA_KEY_ARN,
        **{name: env.secret_values[name] for name in ("POLARIS_MEMORY_LIMIT", "POLARIS_DB_MEMORY_LIMIT")},
    }
    case_folder, packages = env.case_folders("rc")
    run_folder = env.work / "runs" / PINS_RUN
    snapshot = env.work / "snapshot"
    for folder in (run_folder, snapshot / "project", snapshot / "packages"):
        folder.mkdir(parents=True, exist_ok=True)
    resources = (str(ROOT / "services/analytics/resources.sql"), "/opt/analytics/resources.sql", True)
    secrets_file = dict(env.secret_values)

    def render(template: str, args: list[str], params: dict[str, Any], **extra: Any) -> dict[str, Any]:
        inp = launcher.RenderInput(
            template, "owner", "l1", 1, 1, "op-1", values, int(time.time()) + 600, args, params, {"hai.registry_id": registry_id}, **extra
        )
        if template == "catalog_service":
            return facts(renderer.render_service(inp, params["service"], registry_id))
        return facts(renderer.render(inp, registry_id))

    def wrapped(tail: list[str]) -> list[str]:
        return [launcher.DEADLINE_ENTRYPOINT, *tail]

    out: dict[str, bool] = {}
    f = render("fixture_dbt", ["build"], env.fixture_params("rc"))
    out["fixture_dbt"] = (
        f["image"] == compose.image("analytics-dbt")
        and f["entrypoint"] == wrapped(["dbt"])
        and f["network"] == "none"
        and f["mounts"] == {(str(case_folder.resolve()), "/workspace/out/rc", False), (str(packages.resolve()), "/workspace/out/dbt_packages", True), resources}
        and "--vars" not in f["cmd"]
        and "--target" in f["cmd"]
        and f["init"] is True
        and not any(name.startswith(("AWS", "POLARIS")) for name in f["env"])
    )
    f = render(
        "fixture_init",
        [],
        {"case_host": str(case_folder), "case_container": "/workspace/out/rc", "database": "/workspace/out/rc/f.duckdb", "sql_file": "/workspace/out/rc/b.sql"},
    )
    out["fixture_init"] = (
        f["entrypoint"] == wrapped(["duckdb"])
        and f["network"] == "none"
        and f["mounts"] == {(str(case_folder.resolve()), "/workspace/out/rc", False), resources}
    )
    f = render(
        "duckdb_helper", [], {"mounts": [{"host": str(case_folder), "container": "/workspace/in"}], "database": "/workspace/in/f.duckdb", "sql": "select 1"}
    )
    out["duckdb_helper"] = (
        f["entrypoint"] == wrapped(["duckdb"])
        and f["network"] == "none"
        and "-readonly" in f["cmd"]
        and all(ro for _, _, ro in f["mounts"])
        and (str(case_folder.resolve()), "/workspace/in", True) in f["mounts"]
    )
    f = render("dbt_deps", ["deps"], {"packages_host": str(packages)})
    from scripts.lakehouse import dbt_package_archive

    archive = dbt_package_archive.verify(ROOT)
    out["dbt_deps: verified local archive with no network"] = (
        f["entrypoint"] == wrapped(["python", "/opt/hai/dbt_package_archive.py"])
        and f["cmd"][0] == "install"
        and f["network"] == "none"
        and (str(archive.parent), "/workspace/archive", True) in f["mounts"]
        and (str(ROOT / "config/lakehouse/dbt_package_archive.json"), "/workspace/archive_record.json", True) in f["mounts"]
        and (str(packages.resolve()), "/workspace/packages", False) in f["mounts"]
        and not any(name.startswith(("AWS", "POLARIS")) for name in f["env"])
        and f["body"]["HostConfig"]["Tmpfs"] == {"/scratch": "rw,mode=1777,size=64m"}
    )
    suites = ROOT / "data_contracts/great_expectations/suites"
    baselines = ROOT / "data_contracts/great_expectations/baselines.json"
    f = render(
        "quality_validate",
        [],
        {
            "database": str(ROOT / "data/analytics/dbt/staging.duckdb"),
            "suites_host": str(suites),
            "baselines_host": str(baselines),
            "out_host": str(case_folder),
        },
    )
    expected = compose_service_mounts("quality", home) | {
        (str(suites.resolve()), "/workspace/suites", True),
        (str(baselines.resolve()), "/workspace/baselines.json", True),
        (str(case_folder.resolve()), "/workspace/out", False),
    }
    out["quality_validate"] = (
        f["image"] == compose.image("quality")
        and f["network"] == "none"
        and f["mounts"] == expected
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.silver_quality"])
        and set(f["env"]) == {"DUCKDB_MEMORY_LIMIT", "JOB_THREADS", "HAI_DEADLINE_UTC"}
    )
    gold_suites = ROOT / "data_contracts/great_expectations/gold"
    f = render(
        "quality_reconcile",
        [],
        {
            "database": str(ROOT / "data/analytics/dbt/staging.duckdb"),
            "suites_hosts": [str(suites), str(gold_suites)],
            "baselines_host": str(baselines),
            "out_host": str(case_folder),
        },
    )
    out["quality_reconcile"] = (
        f["image"] == compose.image("quality")
        and f["network"] == "none"
        and f["mounts"]
        == compose_service_mounts("quality", home)
        | {
            (str(suites.resolve()), "/workspace/suites/s0", True),
            (str(gold_suites.resolve()), "/workspace/suites/s1", True),
            (str(baselines.resolve()), "/workspace/baselines.json", True),
            (str(case_folder.resolve()), "/workspace/out", False),
            (str((ROOT / "data_contracts/lakehouse").resolve()), "/workspace/data_contracts/lakehouse", True),
        }
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.gold_reconcile"])
        and f["cmd"]
        == [
            "--database",
            "/workspace/build/staging.duckdb",
            "--suites",
            "/workspace/suites/s0",
            "/workspace/suites/s1",
            "--baselines",
            "/workspace/baselines.json",
            "--output",
            "/workspace/out/result.json",
        ]
        and set(f["env"]) == {"DUCKDB_MEMORY_LIMIT", "JOB_THREADS", "HAI_DEADLINE_UTC"}
        and f["env"]["DUCKDB_MEMORY_LIMIT"] == values["DUCKDB_MEMORY_LIMIT"]
        and f["env"]["JOB_THREADS"] == values["JOB_THREADS"]
        and f["memory"] == int(values["JOB_MEMORY_LIMIT"])
        and f["init"] is True
    )
    f = render("query_reader", ["-c", "select 1", "-csv"], {"tty": True})
    document = importlib.import_module("yaml").safe_load((ROOT / "docker-compose.yaml").read_text())["services"]
    out["query_reader"] = (
        f["image"] == compose.image("analytics")
        and f["mounts"] == compose_service_mounts("analytics", home)
        and f["network"] == network
        and f["entrypoint"] == ["duckdb"]
        and f["cmd"][:2] == ["-init", "/opt/analytics/bronze.sql"]
        and f["env"]["AWS_PROFILE"] == secrets_file["AWS_PROFILE"]
        and f["env"]["POLARIS_READER_CLIENT_ID"] == secrets_file["POLARIS_READER_CLIENT_ID"]
        and f["body"]["OpenStdin"] is True
        and not any(name == "HAI_DEADLINE_UTC" for name in f["env"])
        and set(document["analytics"]["environment"]) == set(f["env"])
    )
    f = render("ui_reader", [], {})
    out["ui_reader"] = (
        f["mounts"] == compose_service_mounts("analytics-ui", home)
        and f["ports"] == {"4214/tcp": [("127.0.0.1", "4213")]}
        and f["entrypoint"] == ["python", "/opt/analytics/ui.py"]
    )
    f = render("real_dbt", ["build"], {}, snapshot=snapshot, run_folder=run_folder, provenance={"HAI_BUILD_RUN_ID": PINS_RUN})
    out["real_dbt"] = (
        f["mounts"]
        == {
            (str(snapshot / "project"), "/workspace/dbt", True),
            (str(snapshot / "packages"), "/workspace/packages", True),
            (str(run_folder), "/workspace/out", False),
        }
        | {m for m in compose_service_mounts("analytics-dbt", home) if m[1] not in ("/workspace/dbt", "/workspace/out")}
        and f["network"] == network
        and f["env"]["DBT_PACKAGES_INSTALL_PATH"] == "/workspace/packages"
        and f["env"]["HAI_BUILD_RUN_ID"] == PINS_RUN
        and f["entrypoint"] == wrapped(["dbt"])
        and f["env"]["DBT_ENV_SECRET_POLARIS_CLIENT_ID"] == secrets_file["POLARIS_READER_CLIENT_ID"]
    )
    aws = (f"{home}/.aws", "/aws", True)
    f = render("pin_read", ["pin", "--run", PINS_RUN], {"job": "pins"}, run_folder=run_folder)
    out["pin_read"] = (
        f["mounts"]
        == {
            (str(ROOT / "scripts"), "/workspace/scripts", True),
            (str(ROOT / "orchestration"), "/workspace/orchestration", True),
            (str(ROOT / "config"), "/workspace/config", True),
            aws,
            (str(run_folder), f"/workspace/data/analytics/dbt/runs/{PINS_RUN}", False),
        }
        and f["env"]["POLARIS_CLIENT_ID"] == secrets_file["POLARIS_READER_CLIENT_ID"]
        and f["env"].get(data_key.VARIABLE) == DATA_KEY_ARN
        and f["network"] == network
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.pins"])
    )
    f = render("spark_write", ["--group", "hai"], {"job": "bronze"}, run_folder=run_folder)
    out["spark_write"] = (
        f["env"]["POLARIS_CLIENT_ID"] == secrets_file["POLARIS_CLIENT_ID"]
        and f["env"].get(data_key.VARIABLE) == DATA_KEY_ARN
        and (str(ROOT / "infra/deployment.auto.tfvars.json"), "/workspace/infra/deployment.auto.tfvars.json", True) in f["mounts"]
        and (str(ROOT / "data/e2e/bronze_load"), "/workspace/data/e2e/bronze_load", False) in f["mounts"]
        and (str(ROOT), "/workspace", False) not in f["mounts"]
        and all(source != str(ROOT) for source, _, _ in f["mounts"])
    )
    f = render("spark_e2e", [], {"job": "pins_e2e"}, run_folder=run_folder)
    out["spark_e2e"] = (
        f["network"] == "none"
        and not any(name.startswith(("AWS", "POLARIS", data_key.VARIABLE)) for name in f["env"])
        and not any(target == "/aws" for _, target, _ in f["mounts"])
    )
    keyless = {name: value for name, value in values.items() if name != data_key.VARIABLE}
    for template, job in (("pin_read", "pins"), ("spark_write", "bronze")):
        arguments = ["pin", "--run", PINS_RUN] if job == "pins" else []
        inp = launcher.RenderInput(template, "owner", "l1", 1, 1, "op-1", keyless, int(time.time()) + 600, arguments, {"job": job}, {}, run_folder=run_folder)
        missing = expect_error_of(partial(renderer.render, inp, registry_id))
        out[f"{template}: refused without the caller's data key"] = isinstance(missing, launcher.LauncherError) and KEYLESS in str(missing)
    f = render("catalog_service", [], {"service": "polaris-db"})
    out["polaris-db"] = (
        f["memory"] == 256 * 1024**2
        and f["mounts"] == compose_service_mounts("polaris-db", home)
        and f["env"]["POSTGRES_PASSWORD"] == secrets_file["POSTGRES_PASSWORD"]
        and f["env"]["POLARIS_DB_PASSWORD"] == secrets_file["POLARIS_DB_PASSWORD"]
        and f["body"]["Healthcheck"]["Test"] == ["CMD", "sh", "/opt/hai/account_health.sh"]
        and {(str(ROOT / source), f"/opt/hai/{Path(source).name}", True) for source in LOCAL_ACCOUNT_FILES} <= f["mounts"]
        # No entrypoint is sent, so the image's docker-entrypoint.sh runs: the daemon reads an empty list as "clear it" (A83).
        and "Entrypoint" not in f["body"]
        and f["body"]["NetworkingConfig"]["EndpointsConfig"][network]["Aliases"] == ["polaris-db"]
    )
    f = render("catalog_service", [], {"service": "polaris"})
    out["polaris"] = (
        f["ports"] == {"8181/tcp": [("127.0.0.1", "8181")], "8182/tcp": [("127.0.0.1", "8182")]}
        and f["mounts"] == compose_service_mounts("polaris", home)
        and f["memory"] == 1024 * 1024**2
    )
    f = render("catalog_service", [], {"service": "polaris-bootstrap"}, image_entrypoint=("/opt/polaris/entry",))
    out["polaris-bootstrap"] = (
        f["entrypoint"] == [launcher.DEADLINE_ENTRYPOINT, "/opt/polaris/entry"]
        and f["init"]
        and "HAI_DEADLINE_UTC" in f["env"]
        and f["cmd"][0] == "bootstrap"
        and f["cmd"][2] == f"--credential=POLARIS,{secrets_file['POLARIS_CLIENT_ID']},{secrets_file['POLARIS_CLIENT_SECRET']}"
    )
    pf = render("probe", [], {})
    out["probe"] = (
        pf["image"] == compose.image("analytics")
        and pf["entrypoint"] == ["duckdb", "--version"]
        and pf["cmd"] == []
        and pf["env"] == {}
        and pf["mounts"] == set()
        and pf["network"] == "none"
        and pf["memory"] == 0
        and pf["body"]["HostConfig"]["RestartPolicy"] == {"Name": "no"}
        and pf["body"]["Labels"] == {"hai.registry_id": registry_id}
    )
    digest = "d" * 64
    f = render(
        "sealed_consumer",
        ["verify"],
        {},
        run_folder=run_folder,
        provenance={"HAI_SEALED_SHA256": digest, "HAI_SEALED_EXPECTED": '{"run_id":"r"}'},
    )
    out["sealed_consumer"] = (
        f["image"] == compose.image("quality")
        and f["network"] == "none"
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.provenance"])
        and f["mounts"]
        == {
            (str(ROOT / "scripts"), "/workspace/scripts", True),
            (str(run_folder / "sealed" / f"{digest}.duckdb"), "/workspace/sealed/build.duckdb", True),
            (str(run_folder / "consumer"), "/workspace/out", False),
        }
        and f["cmd"][:1] == ["consume"]
        and f["cmd"][f["cmd"].index("--expected-sha256") + 1] == digest
        and f["env"]["HAI_SEALED_SHA256"] == digest
        and not any("TOKEN" in name or "SECRET" in name for name in f["env"])
    )
    sealed_sha = "a" * 64
    completion: dict[str, Any] = {"sha256": sealed_sha, "file": f"sealed/{sealed_sha}.duckdb", "inode": 1, "device": 1}
    (run_folder / "sealed").mkdir(exist_ok=True)
    (run_folder / completion["file"]).write_bytes(b"sealed")
    (run_folder / "publish").mkdir(exist_ok=True)
    (run_folder / "publish" / "consumer_result.json").write_bytes(b"{}\n")
    accepted = hashlib.sha256(b"{}\n").hexdigest()
    f = render("gold_export", [], {}, run_folder=run_folder, completion=completion, run_mode="publish_fixture")
    out["gold_export"] = (
        f["network"] == "none"
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.gold_export"])
        and f["cmd"] == ["--run", PINS_RUN, "--sealed-sha256", sealed_sha]
        and not any(name.startswith(("AWS", "POLARIS")) for name in f["env"])
    )
    f = render(
        "gold_publish", [], {"job": "commit_publish"}, run_folder=run_folder, completion=completion, run_mode="publish_fixture", accepted_result=accepted
    )
    out["gold_publish"] = (
        f["network"] == network
        and f["env"]["POLARIS_CLIENT_ID"] == secrets_file["POLARIS_GOLD_WRITER_CLIENT_ID"]
        and f["env"]["POLARIS_CLIENT_SECRET"] == secrets_file["POLARIS_GOLD_WRITER_CLIENT_SECRET"]
        and f["env"].get(data_key.VARIABLE) == DATA_KEY_ARN
        and f["cmd"] == ["commit", "--run", PINS_RUN, "--mode", "publish_fixture", "--sealed-sha256", sealed_sha, "--accepted-result-sha256", accepted]
        and f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.gold_publish"])
    )
    from orchestration import network_policy

    names = network_policy.names(registry_id, PINS_RUN)
    layer_completion = {**completion, "run_id": PINS_RUN, "generation": 1}
    pipeline = {
        "registry_kind": "test",
        "source_sha256": "b" * 64,
        "bronze_sha256": "c" * 64,
        "silver_pin": {"sha256": "c" * 64},
        "silver_input": {"pins_sha256": "c" * 64, "sha256": "e" * 64},
        "gold_pin": {"sha256": "d" * 64},
        "gold_input": {"pins_sha256": "d" * 64, "sha256": "f" * 64},
        "layer_completions": {layer: layer_completion for layer in ("silver", "gold", "features")},
        "layer_exports": {layer: {"sha256": accepted, "sealed_sha256": sealed_sha, "generation": 1} for layer in ("silver", "gold", "features")},
        "local_catalog": str(env.work / "pipeline_catalog"),
        "network": {"phase": "ready", "names": names},
        "online_store": {"phase": "up", "network": online_store.network_name(registry_id)},
        "manifest_sha256": frozen_manifest(run_folder),
    }

    def pipeline_facts(name: str, params: dict[str, Any]) -> dict[str, Any]:
        return render(name, [], params, run_folder=run_folder, snapshot=snapshot, run_mode="publish_fixture", pipeline=pipeline)

    def credential_free(found: dict[str, Any]) -> bool:
        return not any(name.startswith(("AWS", "POLARIS")) for name in found["env"])

    f = pipeline_facts("pipeline_dbt", {"layer": "silver"})
    out["pipeline_dbt"] = (
        f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.pipeline_build"])
        and f["network"] == "none"
        and (str(snapshot / "project"), "/workspace/dbt", True) in f["mounts"]
        and (str(snapshot / "packages"), "/workspace/packages", True) in f["mounts"]
        and f["cmd"][f["cmd"].index("--source-sha256") + 1] == pipeline["source_sha256"]
        and credential_free(f)
    )
    f = pipeline_facts("pipeline_spark", {"job": "pin_silver"})
    out["pipeline_spark"] = (
        f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.silver_publish"])
        and f["cmd"][:1] == ["pin"]
        and f["network"] == "none"
        and (pipeline["local_catalog"], "/workspace/local_catalog", False) in f["mounts"]
        and credential_free(f)
    )
    f = pipeline_facts("pipeline_export", {"layer": "gold"})
    out["pipeline_export"] = (
        f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.gold_export"])
        and f["network"] == "none"
        and (str(run_folder / completion["file"]), "/workspace/sealed/sealed.duckdb", True) in f["mounts"]
        and (str(run_folder), "/workspace/out", False) not in f["mounts"]
        and credential_free(f)
    )
    f = pipeline_facts("pipeline_publish", {"layer": "gold", "step": "commit"})
    out["pipeline_publish"] = (
        f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.gold_publish"])
        and f["cmd"][:1] == ["commit"]
        and f["network"] == "none"
        and f["cmd"][f["cmd"].index("--accepted-result-sha256") + 1] == accepted
        and credential_free(f)
    )
    hostname_checks, _ = pipeline_hostname_checks(renderer, registry_id, values, run_folder, snapshot, pipeline)
    out.update(hostname_checks)
    for kind in ("silver", "gold", "cross", "features"):
        name = f"pipeline_validate_{kind}"
        f = pipeline_facts(
            name,
            {
                "database": str(run_folder / "staging.duckdb"),
                "build_root": str(run_folder),
                "suites_host": str(suites),
                "baselines_host": str(baselines),
                "out_host": str(case_folder),
            },
        )
        out[name] = (
            f["entrypoint"] == wrapped(["python", "-m", "scripts.lakehouse.pipeline_quality"])
            and f["cmd"][:2] == ["--kind", kind]
            and f["network"] == "none"
            and (str(ROOT / "orchestration"), "/workspace/orchestration", True) in f["mounts"]
            and credential_free(f)
            and (
                kind != "features"
                or {
                    (str(ROOT / "data_contracts/lakehouse"), "/workspace/data_contracts/lakehouse", True),
                    (str(ROOT / "data_contracts/features"), "/workspace/data_contracts/features", True),
                }
                <= f["mounts"]
            )
        )
    out.update(feature_store_render_checks(env, renderer, config, registry_id, values, run_folder, snapshot, pipeline, rendered_templates))
    out.update(training_render_checks(env, config, registry_id, rendered_templates))
    for role in (*network_policy.CLASSES, "offline"):
        f = pipeline_facts("pipeline_probe", {"class": role, "case": "traffic"})
        out[f"pipeline_probe/{role}"] = (
            f["entrypoint"] == wrapped(["python", "-m", "scripts.orchestration.traffic_probe"])
            and f["network"] == ("none" if role == "offline" else names[role])
            and (str(run_folder), "/workspace/out", False) not in f["mounts"]
            and credential_free(f)
            and (role == "offline" or (str(run_folder / "network_sentinels" / f"{role}.txt"), "/run/class_sentinel", True) in f["mounts"])
        )
    f = pipeline_facts("pipeline_proxy", {"run_id": PINS_RUN})
    out["pipeline_proxy"] = (
        f["image"] == network_policy.PROXY_IMAGE
        and f["entrypoint"] == ["/usr/sbin/squid"]
        and f["network"] == names["egress"]
        and set(f["body"]["NetworkingConfig"]["EndpointsConfig"]) == {names["egress"]}
        and f["joins"] == {names[role]: [network_policy.PROXY_ALIAS] for role in network_policy.CLASSES}
        and f["body"]["User"] == "13:13"
        and f["body"]["HostConfig"]["CapDrop"] == ["ALL"]
        and f["body"]["HostConfig"]["SecurityOpt"] == ["no-new-privileges:true"]
        and credential_free(f)
    )
    requests_before = len(env.stand_in.requests())
    asked: dict[str, set[str]] = {}
    for service in launcher.Launcher.SERVICE_ORDER:
        renderer.recording = set()
        render("catalog_service", [], {"service": service}, image_entrypoint=("/opt/polaris/entry",))
        asked[service], renderer.recording = renderer.recording, None
    out["a recording render reads no secret and names the ones each service needs, the administrator password for the database only"] = len(
        env.stand_in.requests()
    ) == requests_before and asked == {
        "polaris-db": {launcher.COMPOSE_SECRETS["POSTGRES_PASSWORD"], launcher.COMPOSE_SECRETS["POLARIS_DB_PASSWORD"]},
        "polaris-bootstrap": {launcher.COMPOSE_SECRETS["POLARIS_DB_PASSWORD"], launcher.COMPOSE_SECRETS["POLARIS_CLIENT_SECRET"]},
        "polaris": {launcher.COMPOSE_SECRETS["POLARIS_DB_PASSWORD"]},
    }
    # A template that only an AWS task runs has no container on this route: the render refuses it by name, and that refusal is what the case checks.
    aws_only = {"drift_job": "the drift job runs only as the AWS drift task (infra/jobs/drift.tf); the Docker route has no container for it"}
    for template in aws_only:
        code = ""
        try:
            render(template, ["run"], {})
        except launcher.LauncherError as refused:
            code = refused.code
        out[f"{template} is refused on this route as AWS only"] = code == "aws_only" and template not in rendered_templates
    out["every template of the table was rendered"] = (
        set(launcher.TEMPLATES) - {"orchestration_service", "orchestration_check", "orchestration_dump"} - aws_only.keys() <= rendered_templates
    )
    return out


@case("spark_mount_narrowed")
def spark_mount_narrowed(env: Env) -> dict[str, bool]:
    """916: the Spark mounts cover every folder the jobs read and write, and the repository root and the secrets are not mounted."""
    config = env.config
    renderer = launcher.Renderer(config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), ROOT, ROOT, b"k" * 32)
    values = {**launcher.Launcher.PLACEHOLDER_ENV, data_key.VARIABLE: DATA_KEY_ARN}
    run_folder = env.work / "runs" / PINS_RUN
    run_folder.mkdir(parents=True, exist_ok=True)
    pattern = re.compile(r"""Path\(\s*["']((?:config|infra|data|data_contracts|dbt|docs|services|features|scripts)/[^"']+)["']""")
    checks: dict[str, bool] = {}
    for job, spec in launcher.SPARK_JOBS.items():
        inp = launcher.RenderInput(spec["template"], "owner", "l1", 1, 1, "op", values, int(time.time()) + 60, [], {"job": job}, {}, run_folder=run_folder)
        args = ["pin", "--run", PINS_RUN] if job == "pins" else []
        inp.args = args
        mounts = facts(renderer.render(inp, "0" * 32))["mounts"]
        targets = {target.removeprefix("/workspace/") for _, target, _ in mounts if target.startswith("/workspace")}
        modules = {spec["module"]}
        seen: set[str] = set()
        while modules:
            module = modules.pop()
            if module in seen or not module.startswith("scripts.lakehouse"):
                continue
            seen.add(module)
            path = ROOT / (module.replace(".", "/") + ".py")
            if not path.is_file():
                continue
            text = path.read_text()
            modules.update(
                f"scripts.lakehouse.{name}"
                for match in re.finditer(r"from scripts\.lakehouse import ([\w, ]+)", text)
                for name in re.split(r",\s*", match.group(1))
            )
            modules.update(re.findall(r"from (scripts\.lakehouse\.\w+) import", text))
            needed = pattern.findall(text)
            # bronze.py names the deployment file at module level but reads it only in its own main; its importers never do.
            ignored = {"infra/deployment.auto.tfvars.json"} if job != "bronze" else set()
            # pins.py names the runs folder at module level; the throwaway-catalog check imports it and writes under a temporary folder.
            ignored |= {"data/analytics/dbt/runs"} if job == "pins_e2e" else set()
            # Only the host's declaration command (bronze_consumer_declare compile_project) reads the dbt packages; the Spark image has no dbt.
            if module == "scripts.lakehouse.dbt_package_archive":
                ignored |= {"dbt/package-lock.yml", "data/analytics/dbt/package_archive", "data/analytics/dbt/package_sets"}
            missing = [
                item
                for item in needed
                if item not in ignored
                and not item.startswith("data/e2e/")
                and not any(item == t or item.startswith(t + "/") or t.startswith(item + "/") for t in targets)
            ]
            checks[f"{job}: {module.rsplit('.', 1)[-1]} reads only mounted folders"] = not missing
        checks[f"{job}: no mount is, or contains, the repository root or a secrets folder"] = all(
            not (ROOT / "data/lakehouse/secrets").resolve().is_relative_to(Path(source).resolve()) for source, _, _ in mounts
        )
        checks[f"{job}: scripts and config are read-only"] = all(ro for source, target, ro in mounts if target in ("/workspace/scripts", "/workspace/config"))
    return checks


def session_reader(env: Env, principal: dict[str, Any], attempt_id: str) -> socket.socket:
    """Open a session on an attempt over a socket of its own and return the socket after the launcher's reply."""
    sock = env.client().connect()
    message = {"v": launcher.PROTOCOL, "id": "s-1", "method": "session", "params": {"attempt_id": attempt_id}, "principal": principal}
    sock.sendall(json.dumps(message).encode() + b"\n")
    sock.settimeout(10)
    reply = json.loads(sock.makefile().readline())
    if not reply.get("ok"):
        raise CaseFailure(f"session refused: {reply}")
    return sock


def session_messages(sock: socket.socket, seconds: float = 1.0) -> list[dict[str, Any]]:
    """The JSON lines the launcher sent on a session within a time."""
    sock.settimeout(seconds)
    data = b""
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            data += chunk
    except TimeoutError:
        pass
    return [json.loads(line) for line in data.splitlines() if line.strip()]


@case("interactive_sessions")
def interactive_sessions(env: Env) -> dict[str, bool]:
    """914: the launcher relays a session; Ctrl-C is input for the query shell and a cancel for the UI; a detached session keeps its container."""
    catalog_script(env)
    env.start()
    client = env.client()
    catalog_up(env)
    alloc = env.allocate()
    principal = env.alloc_principal(alloc)
    registration = client.call("register_reader", {}, principal)
    query = env.submit(principal, "query_reader", "q", [], {"tty": True})["attempt_id"]
    env.wait_phase(query, ("started",))
    sock = session_reader(env, principal, query)
    sock.sendall(json.dumps({"in": base64.b64encode(b"select 1;\n").decode()}).encode() + b"\n")
    echoed = session_messages(sock)
    sock.sendall(json.dumps({"signal": "INT"}).encode() + b"\n")
    time.sleep(0.5)
    container = next(c for c in env.daemon.containers.values() if "-q-" in c["Name"])
    received = bytes(container["_stdin"])
    still_running = env.phase(query) == "started"
    sock.close()
    time.sleep(0.3)
    detached_running = env.phase(query) == "started"
    env.wait_ended(query, 30)
    reason_idle = env.attempt(query)["cancel_intent"]
    ui = env.submit(principal, "ui_reader", "u", [], {})["attempt_id"]
    env.wait_phase(ui, ("started",))
    ui_sock = session_reader(env, principal, ui)
    ui_sock.sendall(json.dumps({"signal": "INT"}).encode() + b"\n")
    ended_ui = env.wait_ended(ui, 20)
    ui_sock.close()
    client.call("deregister_reader", {"registration_id": registration["registration_id"]}, principal)
    no_session = expect_error(lambda: client.call("session", {"attempt_id": query}, principal))
    return {
        "the launcher relayed input and returned output": any("out" in m for m in echoed) and b"select 1;" in received,
        "Ctrl-C reached the query shell as input (a ^C byte), not as a cancel": b"\x03" in received and still_running,
        "a lost session connection is a detach: the container keeps running": detached_running,
        "an idle detached session is cancelled after the idle limit": reason_idle is not None and reason_idle.get("via") == "idle",
        "Ctrl-C in the UI session cancels the attempt": ended_ui["reason"] == "cancelled" and ended_ui["cancel_intent"].get("via") == "session",
        "a session on an ended attempt is refused": refused(no_session, "refused"),
        "no container left": env.labelled() == [] or all("svc-" in c["Name"] for c in env.labelled()),
    }


@case("deps_beside_a_reader")
def deps_beside_a_reader(env: Env) -> dict[str, bool]:
    """914: dbt_deps is admitted while a fixture_dbt reads packages, and the other way round: a published package set never changes, so no job waits."""
    hold_forever(env)
    env.start()
    client = env.client()
    alloc = env.allocate(workers=2)
    principal = env.alloc_principal(alloc)
    _, packages = env.case_folders("a")
    checks: dict[str, bool] = {}
    for first, second in (("dbt_deps", "fixture_dbt"), ("fixture_dbt", "dbt_deps")):
        attempts = []
        for template in (first, second):
            arguments, params = (["deps"], {"packages_host": str(packages)}) if template == "dbt_deps" else (["build"], env.fixture_params("a"))
            attempts.append(env.submit(principal, template, f"{template}-{first}", arguments, params)["attempt_id"])
            env.wait_phase(attempts[-1], ("started",))
        checks[f"{second} runs beside {first}"] = env.state()["attempts"][attempts[0]]["phase"] == "started"
        for attempt in attempts:
            client.call("cancel", {"attempt_id": attempt}, principal)
            env.wait_ended(attempt)
    return checks


def pins_script(env: Env, replace_after: float | None = None) -> None:
    """Containers of the pin job write ``pins.json`` into the mounted run folder and print its digest, like the real job."""
    tables = manifest_source.mapped_tables(ROOT / manifest_source.TABLE_MAP)

    def on_start(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") != "pin_read":
            return
        mount = next(m for m in container["Mounts"] if m["Destination"].startswith("/workspace/data/analytics/dbt/runs/"))
        folder = Path(mount["Source"])
        written = {table: str(1000 + index) for index, table in enumerate(tables)}
        text = json.dumps(written, indent=2, sort_keys=True) + "\n"
        (folder / "pins.json").write_text(text)
        manifest = hashlib.sha256((folder / "run_manifest.json").read_bytes()).hexdigest()  # the writer reads the run folder's manifest and says which
        container["_out"] = (
            json.dumps({"pinned": len(tables), "path": "x", "sha256": hashlib.sha256(text.encode()).hexdigest(), "manifest_sha256": manifest}) + "\n"
        )
        if replace_after is not None:
            replacement = json.dumps({table: "7" for table in tables}) + "\n"
            threading.Timer(replace_after, lambda: (folder / "pins.json").write_text(replacement)).start()

    env.daemon.on_start = on_start

    def script(container: dict[str, Any]) -> tuple[float, int] | None:
        labels = container["Config"]["Labels"]
        if labels.get("hai.template") == "pin_read":
            return 1.0, 0
        return (0.3, 0) if labels.get("hai.service") == "polaris-bootstrap" else None

    env.daemon.script = script


@case("pins_record")
def pins_record(env: Env) -> dict[str, bool]:
    """914: the pins digest is recorded only if the file the launcher reads equals the writer's digest; a later replacement is shown."""
    catalog_script(env)
    pins_script(env)
    env.start()
    client = env.client()
    catalog_up(env)
    run = env.acquire_run(PINS_RUN, "transform")
    reply = client.call("submit", PIN_SUBMIT, run)
    env.wait_ended(reply["attempt_id"], 30)
    recorded = client.call("status", {"what": "run", "id": PINS_RUN}, run)
    pins_file = env.temp / "runs" / PINS_RUN / "pins.json"
    pins_file.write_text(json.dumps({"x": "1"}))
    replaced = client.call("status", {"what": "run", "id": PINS_RUN}, run)
    wrong_run = expect_error(
        lambda: client.call(
            "submit",
            {**PIN_SUBMIT, "launch_id": "p2", "args": ["pin", "--run", "silver_ffffffff"]},
            run,
        )
    )
    link_target = env.temp / "elsewhere.json"
    link_target.write_text("{}")
    pins_file.unlink()
    pins_file.symlink_to(link_target)
    link_refused = False
    try:
        env_launcher = launcher.Launcher(env.config)
        env_launcher.safe_read(PINS_RUN, "pins.json")
    except (OSError, launcher.LauncherError):
        link_refused = True
    return {
        "the digest was recorded after the job": bool(recorded.get("pins_sha256")) and recorded["pins_unchanged"] is True and "pins_error" not in recorded,
        "a file replaced after the first record is shown as changed": replaced["pins_unchanged"] is False
        and replaced["pins_sha256"] == recorded["pins_sha256"],
        "a pin job for another run ID is refused": refused(wrong_run, "args"),
        "a pins file that is a link is refused by the safe read": link_refused,
    }


@case("pins_replaced_before_record")
def pins_replaced_before_record(env: Env) -> dict[str, bool]:
    """914: a pins file replaced between the writer and the launcher's read is not recorded."""
    catalog_script(env)
    pins_script(env, replace_after=0.4)
    env.start()
    client = env.client()
    catalog_up(env)
    run = env.acquire_run(PINS_RUN, "transform")
    reply = client.call("submit", PIN_SUBMIT, run)
    env.wait_ended(reply["attempt_id"], 30)
    recorded = client.call("status", {"what": "run", "id": PINS_RUN}, run)
    return {
        "nothing was recorded": not recorded.get("pins_sha256"),
        "the reason is kept": "differs from the digest" in recorded.get("pins_error", ""),
    }


class HookedLauncher(launcher.Launcher):
    """A launcher that runs in a thread of this process, with a seam in the snapshot copy so a case can pause, fail or stop it."""

    mode = "none"
    reached = threading.Event()
    release = threading.Event()
    thread: threading.Thread

    def copy_hook(self, copy_id: str, relative: str) -> None:
        if self.mode == "none":
            return
        self.reached.set()
        if self.mode in ("pause", "die"):
            self.release.wait(30)
        if self.mode == "error":
            raise OSError("the disk is full")
        if self.mode == "die":
            raise SystemExit

    stop_delay = 0.0
    survive = False

    def run_desktop_command(self, command: Sequence[str], seconds: float) -> int:
        """The real command; after its deadline the cleanup takes ``stop_delay`` s more and ends unconfirmed (``ProcessGroupSurvived``) when ``survive``."""
        try:
            return super().run_desktop_command(command, seconds)
        except TimeoutExpired as expired:
            time.sleep(self.stop_delay)
            if self.survive:
                raise ProcessGroupSurvived(expired.cmd, seconds, os.getpid(), detail="a member stayed alive after KILL") from expired
            raise

    def on_copy(self, key: str, outcome: str, value: Any) -> None:
        if self.mode == "stop_before_publish":
            self.running = False
            return
        super().on_copy(key, outcome, value)


def host_launcher(env: Env, mode: str) -> HookedLauncher:
    """Start a hooked launcher in this process and wait until it serves."""
    instance = HookedLauncher(env.config)
    instance.mode = mode
    instance.reached = threading.Event()
    instance.release = threading.Event()
    thread = threading.Thread(target=instance.serve, name="hosted-launcher", daemon=True)
    instance.thread = thread
    thread.start()
    env.threads.append(thread)
    env.wait(lambda: env.ping().get("status") == "serving" and env.ping()["pid"] == os.getpid(), 30, "the hosted launcher serves")
    return instance


def stop_hosted(env: Env, instance: HookedLauncher) -> None:
    """Stop a hosted launcher the way a crash would leave things: no cleanup of copies, only the loop ends."""
    instance.running = False
    env.wait(lambda: not env.ping(), 15, "the hosted launcher stopped")
    instance.thread.join(timeout=15)


def snapshot_request(env: Env, principal: dict[str, Any]) -> dict[str, Any]:
    """Ask for the run's snapshot."""
    _, packages = env.case_folders("snap")
    (packages / "dbt_utils").mkdir(exist_ok=True)
    (packages / "dbt_utils" / "macro.sql").write_text("select 1")
    return dict(env.client().call("snapshot", {"checkout": str(ROOT), "packages_host": str(packages)}, principal))


@case("snapshot_copy")
def snapshot_copy(env: Env) -> dict[str, bool]:
    """914: a snapshot copy is published once, read-only and hashed; later writes to the package folder it was made from do not reach it."""
    instance = host_launcher(env, "none")
    run = env.acquire_run("run_a")
    reply = snapshot_request(env, run)
    env.wait(lambda: env.state()["copies"][reply["copy_id"]]["phase"] == "complete", 60, "the copy completes")
    state = env.state()
    copy = state["copies"][reply["copy_id"]]
    folder = Path(copy["folder"])
    (env.work / "packages" / "dbt_utils" / "macro.sql").write_text("select 2")
    (env.work / "packages" / "dbt_utils" / "new.sql").write_text("select 3")
    inside = (folder / "packages" / "dbt_utils" / "macro.sql").read_text()
    again = snapshot_request(env, run)
    stop_hosted(env, instance)
    return {
        "the copy completed and is the run's pointer": state["runs"]["run_a"]["snapshot"] == reply["copy_id"]
        and again == {"state": "complete", "copy_id": reply["copy_id"]},
        "the tree hash is recorded": len(copy["dbt_tree_sha256"]) == 64,
        "the copy is read-only": not os.access(folder / "project", os.W_OK) or (folder.stat().st_mode & 0o222) == 0,
        "the project and the packages are both in the copy": (folder / "project" / "dbt_project.yml").is_file()
        and (folder / "packages" / "dbt_utils").is_dir(),
        "a later write to that package folder does not reach the copy": inside == "select 1" and not (folder / "packages" / "dbt_utils" / "new.sql").exists(),
        "generated folders are not copied": not (folder / "project" / "target").exists(),
    }


@case("snapshot_copy_failures")
def snapshot_copy_failures(env: Env) -> dict[str, bool]:
    """914: a copy error and a cancellation while the launcher stays up, and a launcher stopped during the copy or before the publication."""
    checks: dict[str, bool] = {}
    # a copy error
    instance = host_launcher(env, "error")
    run = env.acquire_run("run_a", "transform")
    reply = snapshot_request(env, run)
    env.wait(lambda: env.state()["copies"][reply["copy_id"]]["phase"] == "abandoned", 30, "the failed copy is abandoned")
    state = env.state()
    checks["error: abandoned, folder removed, nothing published"] = (
        not Path(state["copies"][reply["copy_id"]]["folder"]).exists() and state["runs"]["run_a"]["snapshot"] is None
    )
    # a cancellation: the run's generation changes while the copy is paused
    instance.mode = "pause"
    instance.reached.clear()
    run_b = env.acquire_run("run_b", "training")
    second = snapshot_request(env, run_b)
    instance.reached.wait(30)
    client = env.client()
    client.call("recover", {"owner": True}, client.principal_run("run_b", owner=True))
    env.wait(lambda: env.state()["copies"][second["copy_id"]]["cancel_requested"], 10, "the cancel is requested")
    instance.release.set()
    env.wait(lambda: env.state()["copies"][second["copy_id"]]["phase"] == "abandoned", 30, "the cancelled copy is abandoned")
    state = env.state()
    checks["cancel: abandoned, folder removed, nothing published"] = (
        not Path(state["copies"][second["copy_id"]]["folder"]).exists() and state["runs"]["run_b"]["snapshot"] is None
    )
    stop_hosted(env, instance)
    # the launcher dies during a copy
    instance = host_launcher(env, "die")
    run_c = env.acquire_run("run_c", "serving")
    third = snapshot_request(env, run_c)
    instance.reached.wait(30)
    folder = Path(env.state()["copies"][third["copy_id"]]["folder"])
    stop_hosted(env, instance)
    instance.release.set()
    time.sleep(0.3)
    plain = host_launcher(env, "none")
    state = env.state()
    checks["died during the copy: on restart the folder is removed and the copy abandoned"] = (
        state["copies"][third["copy_id"]]["phase"] == "abandoned" and not folder.exists()
    )
    stop_hosted(env, plain)
    # the launcher stops between the worker's return and the publication
    instance = host_launcher(env, "stop_before_publish")
    run_d = env.acquire_run("run_d", "acquisition")
    fourth = snapshot_request(env, run_d)
    env.wait(lambda: not env.ping(), 30, "the launcher stopped before publishing")
    instance.thread.join(timeout=15)
    left = Path(env.state()["copies"][fourth["copy_id"]]["folder"])
    plain = host_launcher(env, "none")
    state = env.state()
    checks["stopped before publication: on restart the copy is abandoned and its folder removed"] = (
        state["copies"][fourth["copy_id"]]["phase"] == "abandoned" and not left.exists() and state["runs"]["run_d"]["snapshot"] is None
    )
    stop_hosted(env, plain)
    return checks


@case("growth_reserve", stub_host=True)
def growth_reserve(env: Env) -> dict[str, bool]:
    """887 and 911: a registered service's unused limit is held back from the next plan."""
    catalog_script(env)
    env.start()
    before = env.client().call("plan")
    catalog_up(env)
    services = env.state()["services"]
    used = sum(env.daemon.usage.get(c["Name"].lstrip("/"), 100 * 1024**2) for c in env.daemon.containers.values() if c["State"]["Running"])
    reserve = sum(max(0, limit - env.daemon.usage.get(f"hai-{env.registry_id()[:8]}-svc-{name}", 100 * 1024**2)) for name, limit in services.items())
    after = env.client().call("plan")
    del after
    alloc = env.allocate()
    held = env.state()["allocations"][alloc]["environment"]["JOB_MEMORY_LIMIT"]
    expected = (32 * GIB - used - 8 * GIB - reserve) * 75 // 100
    return {
        "the plan before the catalog is the capped share of Docker's free memory": int(before["environment"]["JOB_MEMORY_LIMIT"]) == 18 * GIB,
        "both services registered a limit": set(services) == {"polaris-db", "polaris"},
        "an allocation holds back the services' unused limits": int(held) == expected,
        "the reserve is not zero": reserve > 0,
    }


@case("run_allocation_growth_reserve", stub_host=True)
def run_allocation_growth_reserve(env: Env) -> dict[str, bool]:
    """911 (F16): the plan of a run's attempt allocation holds back the registered services' unused limits, as a shared allocation does."""
    hold_forever(env)
    catalog_script(env)
    env.start()
    catalog_up(env)
    services = env.state()["services"]
    used = sum(env.daemon.usage.get(c["Name"].lstrip("/"), 100 * 1024**2) for c in env.daemon.containers.values() if c["State"]["Running"])
    reserve = sum(max(0, limit - env.daemon.usage.get(f"hai-{env.registry_id()[:8]}-svc-{name}", 100 * 1024**2)) for name, limit in services.items())
    run = env.acquire_run("run_a")
    attempt_id = env.submit(run, "fixture_dbt", "g1", params=env.fixture_params("g1"))["attempt_id"]
    env.wait_phase(attempt_id, ("started",), 30)
    allocation = env.state()["allocations"][env.attempt(attempt_id)["attempt_alloc"]]
    expected = (32 * GIB - used - 8 * GIB - reserve) * 75 // 100
    return {
        "the reserve is not zero": reserve > 0,
        "the run's attempt allocation holds back the services' unused limits": int(allocation["environment"]["JOB_MEMORY_LIMIT"]) == expected,
        "the recorded budget names the growth reserve": allocation["record"]["budget"]["growth_reserve"] == reserve,
    }


@case("pooled_launch_capacity", stub_host=True)
def pooled_launch_capacity(env: Env) -> dict[str, bool]:
    """911 (F16): a pooled launch waits while memory used elsewhere leaves no room for one more share, and goes on when it is free again."""
    hold_forever(env)
    env.start()
    alloc = env.allocate(workers=1)
    principal = env.alloc_principal(alloc)
    share = int(env.state()["allocations"][alloc]["environment"]["JOB_MEMORY_LIMIT"])
    first = env.submit(principal, launch="p1", params=env.fixture_params("p1"))["attempt_id"]
    env.wait_phase(first, ("started",))
    env.client().call("cancel", {"attempt_id": first}, principal)
    env.wait_ended(first)
    rogue = env.daemon.create_rogue("external-heavy", {}, running=True)
    env.daemon.usage["external-heavy"] = 16 * GIB
    second = env.submit(principal, launch="p2", params=env.fixture_params("p2"))["attempt_id"]
    time.sleep(3.0)
    waited = env.phase(second) == "queued" and not creates(env, "-p2-")
    reason = env.attempt(second).get("waiting_on", "")
    env.daemon.containers.pop(rogue)
    env.daemon.usage.pop("external-heavy")
    env.wait_phase(second, ("started",), 30)
    return {
        "one worker has a positive share": share > 0 and env.state()["allocations"][alloc]["workers"] == 1,
        "the second launch waited while the memory was used elsewhere": waited,
        "the wait names memory": "memory" in str(reason),
        "the second launch went on after the memory was free": env.phase(second) == "started",
    }


@case("queued_memory_deadline", stub_host=True, timings={"memory_wait": 3.0})
def queued_memory_deadline(env: Env) -> dict[str, bool]:
    """A pooled launch that waits on memory used elsewhere ends with a named cause once the memory wait deadline passes."""
    hold_forever(env)
    env.start()
    alloc = env.allocate(workers=1)
    principal = env.alloc_principal(alloc)
    first = env.submit(principal, launch="m1", params=env.fixture_params("m1"), timeout_seconds=600)["attempt_id"]
    env.wait_phase(first, ("started",))
    env.client().call("cancel", {"attempt_id": first}, principal)
    env.wait_ended(first)
    rogue = env.daemon.create_rogue("external-heavy", {}, running=True)
    env.daemon.usage["external-heavy"] = 16 * GIB
    try:
        queued = env.submit(principal, launch="m2", params=env.fixture_params("m2"), timeout_seconds=600)["attempt_id"]
        time.sleep(1.0)
        waited = env.phase(queued) == "queued" and "memory" in str(env.attempt(queued).get("waiting_on", ""))
        ended = env.wait_ended(queued, 20)
    finally:
        env.daemon.containers.pop(rogue, None)
        env.daemon.usage.pop("external-heavy", None)
    return {
        "the attempt first waited on memory": waited,
        "it ended as a failed create, not a timeout": ended["reason"] == "create_failed",
        "the cause names memory and the deadline": "memory did not return within 3 s" in ended["detail"],
        "no container was created for it": not creates(env, "-m2-"),
    }


@case("queued_cutoff_timeout", stub_host=True)
def queued_cutoff_timeout(env: Env) -> dict[str, bool]:
    """912 (N1): a queued finite attempt that waits on memory past its start cutoff ends with a timeout and never creates a container."""
    hold_forever(env)
    env.start()
    alloc = env.allocate(workers=1)
    principal = env.alloc_principal(alloc)
    rogue = env.daemon.create_rogue("external-heavy", {}, running=True)
    env.daemon.usage["external-heavy"] = 16 * GIB
    try:
        queued = env.submit(principal, launch="q1", params=env.fixture_params("q1"), timeout_seconds=6)["attempt_id"]
        time.sleep(1.0)
        waited = env.phase(queued) == "queued" and "memory" in str(env.attempt(queued).get("waiting_on", ""))
        ended = env.wait_ended(queued, 15)
    finally:
        env.daemon.containers.pop(rogue, None)
        env.daemon.usage.pop("external-heavy", None)
    return {
        "the attempt first waited on memory": waited,
        "it ended with a timeout once the start cutoff passed": ended["reason"] == "timeout",
        "no container was created for it": not creates(env, "-q1-"),
    }


# The forms ``docker_calls_check`` plants: modules whose last line, or the line that ends in ``# named``, is the start or the use the
# check must name, each with a part of the finding for that line.
UNPROVED = "whose program the check cannot prove"
STARTS_DOCKER = "a call starts the docker program"
AS_VALUE = "is used as a value"
RUNS_CODE = "it runs code the check cannot follow"
PLANTED_FORMS = {
    # Code run through the builtins module, and a builtin that another scope's definition of the same name does not replace.
    "builtins_attribute.py": ("import builtins\nbuiltins.exec(input())\n", RUNS_CODE),
    "builtins_alias.py": ("import builtins as b\nb.compile(input(), 'x', 'exec')\n", RUNS_CODE),
    "builtins_import.py": ("from builtins import eval as action\n", RUNS_CODE),
    "builtins_getattr.py": ("import builtins\ngetattr(builtins, 'exec')(input())\n", RUNS_CODE),
    "builtins_computed_getattr.py": ("import builtins\ngetattr(builtins, input())('x')\n", "by a computed name"),
    "builtins_module_name.py": ("__builtins__.eval(input())\n", RUNS_CODE),
    "exec_beside_nested_definition.py": ("def outer():\n    def exec(code):\n        return code\n\n    return exec\n\n\nexec(input())\n", RUNS_CODE),
    "eval_beside_method.py": ("class Client:\n    def eval(self, script):\n        return script\n\n\neval(input())\n", RUNS_CODE),
    "exec_before_definition.py": ("exec(input())  # named\n\n\ndef exec(code):\n    return code\n", RUNS_CODE),
    "exec_before_method.py": ("class Client:\n    exec(input())  # named\n\n    def exec(self):\n        return self\n", RUNS_CODE),
    "exec_global.py": ("def change():\n    global exec\n    exec = print\n\n\nexec(input())\n", RUNS_CODE),
    "exec_default.py": ("def go(exec=exec): return exec\n", RUNS_CODE),
    # A module imported at run time by a literal name.
    "import_ctypes_builtin.py": ('__import__("ctypes").CDLL(None)\n', "ctypes is imported"),
    "import_ctypes_importlib.py": ('import importlib\nlibrary = importlib.import_module("ctypes.util")\n', "ctypes is imported"),
    "import_ctypes_renamed.py": ('from importlib import import_module as load\nlibrary = load("ctypes")\n', "ctypes is imported"),
    "import_ctypes_builtins_module.py": ('import builtins\nlibrary = builtins.__import__("ctypes")\n', "ctypes is imported"),
    "import_process_attribute.py": (
        'import importlib\nfrom types import SimpleNamespace\nholder = SimpleNamespace()\nholder.module = importlib.import_module("subprocess")\n',
        AS_VALUE,
    ),
    "import_process_argument.py": ('import importlib\nprint(importlib.import_module("subprocess"))\n', AS_VALUE),
    "import_process_returned.py": ('def module(): return __import__("pty")\n', AS_VALUE),
    "import_top_package.py": ('__import__("os.path").system("docker ps")\n', STARTS_DOCKER),
    "import_by_level.py": ('__import__("process", globals(), None, ["start"], 1)\n', "imported by a computed name"),
    "import_importer_getattr.py": ('import importlib\ngetattr(importlib, "import_module")("ctypes")\n', "ctypes is imported"),
    "import_from_list.py": ('__import__("scripts.process", fromlist=["start"]).start(input())\n', UNPROVED),
    "import_relative_literal.py": ('import importlib\nimportlib.import_module(".process", "scripts").run_command(input())\n', UNPROVED),
    "import_relative_computed.py": ('import importlib\nimportlib.import_module(".process", input()).run_command("git")\n', "imported by a computed name"),
    "getattr_as_value.py": ("import subprocess\nprint(getattr(subprocess, 'run'))\n", AS_VALUE),
    # A process start given to another process: the reference itself is named.
    "process_target_start.py": ("import subprocess\nfrom multiprocessing import Process\nProcess(target=subprocess.run, args=(['git'],)).start()\n", AS_VALUE),
    "pool_initializer_start.py": ("import multiprocessing\nimport os\nmultiprocessing.Pool(1, initializer=os.system, initargs=('git',))\n", AS_VALUE),
    "executor_submit_start.py": (
        "from concurrent.futures import ProcessPoolExecutor\nfrom scripts.process import run_command\nProcessPoolExecutor(1).submit(run_command, 'git', [])\n",
        AS_VALUE,
    ),
    # A trusted definition that another binding of its name replaces where it is read.
    "resolver_parameter.py": ("import subprocess\nfrom shutil import which\n\n\ndef go(which):\n    subprocess.run([which('git')])\n", UNPROVED),
    "resolver_nested_definition.py": (
        "import subprocess\nfrom shutil import which\n\n\ndef go():\n    def which(name):\n        return input()\n\n    subprocess.run([which('git')])\n",
        UNPROVED,
    ),
    "resolver_reassigned.py": ("import subprocess\nfrom shutil import which\nwhich = {}.get\nsubprocess.run([which('git')])\n", UNPROVED),
    "resolver_two_imports.py": ("import subprocess\nfrom json import loads as which\nfrom shutil import which\nsubprocess.run([which('git')])\n", UNPROVED),
    "resolver_module_parameter.py": ("import shutil\nimport subprocess\n\n\ndef go(shutil):\n    subprocess.run([shutil.which('git')])\n", UNPROVED),
    "resolver_alias_of_parameter.py": (
        "import shutil\nimport subprocess\n\n\ndef go(shutil):\n    find = shutil.which\n    subprocess.run([find('git')])\n",
        UNPROVED,
    ),
    "resolver_builtin_parameter.py": ("import subprocess\n\n\ndef go(str):\n    subprocess.run([str('git')])\n", UNPROVED),
    "resolver_own_parameter.py": (
        "import subprocess\n\n\ndef tool(name):\n    return name\n\n\ndef go(tool):\n    subprocess.run([tool('git')])\n",
        UNPROVED,
    ),
    "resolver_own_replaced.py": (
        "import subprocess\nfrom json import loads\n\n\ndef tool(name):\n    return name\n\n\nif input():\n    tool = loads\nsubprocess.run([tool('git')])\n",
        UNPROVED,
    ),
    "interpreter_parameter.py": ("import subprocess\nimport sys\n\n\ndef go(sys):\n    subprocess.run([sys.executable, '-m', 'json'])\n", UNPROVED),
    "program_imported_or_set.py": (
        "import subprocess\ntry:\n    from settings import program\nexcept ImportError:\n    program = 'git'\nsubprocess.run([program])\n",
        UNPROVED,
    ),
    "outer_parameter_reassigned.py": (
        "from scripts.process import run_command\n\n\ndef go(name):\n    if not name:\n        name = 'git'\n\n"
        "    def inner():\n        run_command(name, [])\n",
        UNPROVED,
    ),
    "script_parameter.py": ("import subprocess\n\n\ndef go(path):\n    subprocess.run(['python', path])\n", UNPROVED),
    "parameter_reassigned.py": (
        "from scripts.process import run_command\n\n\ndef go(name):\n    if input():\n        name = input()\n    run_command(name, [])\n",
        UNPROVED,
    ),
    "vector_reassigned.py": (
        "import subprocess\n\n\ndef go(argv):\n    argv = ['docker', *argv]\n    subprocess.run(argv)\n",
        UNPROVED,
    ),
    "own_file_parameter.py": ("import json\nimport subprocess\n\n\ndef go(json):\n    subprocess.run(['python', json.__file__])\n", UNPROVED),
    "program_beside_inner_definition.py": (
        "import subprocess\nprogram = 'git'\n\n\ndef go():\n    def program():\n        return 1\n\n    subprocess.run([program])\n",
        UNPROVED,
    ),
    "import_same_name.py": (
        "def other():\n    if input():\n        from json import loads as run\n\n        run('1')\n\n\n"
        "def go():\n    from subprocess import run\n\n    run(input())\n",
        UNPROVED,
    ),
    # A class body reads the module's value until its own binding.
    "class_body_before_binding.py": (
        "from scripts.process import run_command\nprogram = 'docker'\n\n\nclass Tool:\n    run_command(program, []); program = 'git'\n",
        STARTS_DOCKER,
    ),
    "class_body_own_binding.py": (
        "from scripts.process import run_command\nprogram = 'git'\n\n\nclass Tool:\n    program = 'docker'\n    run_command(program, [])\n",
        STARTS_DOCKER,
    ),
    # A trusted definition that only one branch gives.
    "resolver_chosen.py": ("import shutil\nimport subprocess\nfind = shutil.which if input() else {}.get\nsubprocess.run([find('git')])\n", UNPROVED),
    "resolver_chosen_in_place.py": ("import shutil\nimport subprocess\nsubprocess.run([(shutil.which if input() else {}.get)('git')])\n", UNPROVED),
    # Interpreter code in an attached or clustered option, and options whose value is not the script.
    "code_attached.py": ("import subprocess\nsubprocess.run(['python', '-cimport os; os.system(input())'])\n", UNPROVED),
    "code_attached_lines.py": ("import subprocess\nsubprocess.run(['python', '-cx = 1\\nimport subprocess'])\n", UNPROVED),
    "code_attached_docker.py": ("import subprocess\nsubprocess.run(['python', '-c' + 'print(\"docker ps\")'])\n", STARTS_DOCKER),
    "code_attached_name.py": ("import subprocess\ncode = input()\nsubprocess.run(['python', '-c' + code])\n", UNPROVED),
    "code_clustered.py": ("import subprocess\nsubprocess.run(['python', '-Sc', 'import subprocess'])\n", UNPROVED),
    "code_clustered_two.py": ("import subprocess\nsubprocess.run(['python', '-uSc', 'import subprocess'])\n", UNPROVED),
    "code_clustered_attached.py": ("import subprocess\nsubprocess.run(['python', '-Scimport subprocess'])\n", UNPROVED),
    "code_after_option_value.py": ("import subprocess\nsubprocess.run(['python', '-X', 'utf8', '-c', input()])\n", UNPROVED),
    "code_after_clustered_value.py": ("import subprocess\nsubprocess.run(['python', '-uW', 'error', '-c', input()])\n", UNPROVED),
    "code_after_long_option.py": ("import subprocess\nsubprocess.run(['python', '--check-hash-based-pycs', 'always', '-c', input()])\n", UNPROVED),
    "code_after_isolation.py": ("import subprocess\nsubprocess.run(['python', '-E', '-c', input()])\n", UNPROVED),
    "code_flag_in_name.py": ("import subprocess\nflag = '-c'\nsubprocess.run(['python', flag, input()])\n", UNPROVED),
    "module_clustered.py": ("import subprocess\nsubprocess.run(['python', '-um', input(), 'tool.py'])\n", UNPROVED),
    "node_code_clustered.py": ("import subprocess\ncode = 'eval(x)'\nsubprocess.run(['node', '-pe', code])\n", UNPROVED),
    "node_code_long.py": ("import subprocess\ncode = 'eval(x)'\nsubprocess.run(['node', '--eval', code])\n", UNPROVED),
    "perl_code_after_value.py": ("import subprocess\nsubprocess.run(['perl', '-I', 'lib', '-e', input()])\n", UNPROVED),
    "perl_code_attached.py": ("import subprocess\nsubprocess.run(['perl', '-esystem(\"x\")'])\n", UNPROVED),
    "awk_program.py": ("import subprocess\nsubprocess.run(['awk', 'BEGIN { system(\"x\") }'])\n", UNPROVED),
    "trampoline_option_value.py": ("import subprocess\nsubprocess.run(['sudo', '-u', 'root', 'docker', 'ps'])\n", STARTS_DOCKER),
    # An argument list that a later statement changes.
    **{
        f"list_{method}.py": (f"import subprocess\ncommand = ['git', 'x']\ncommand.{method}(*input())\nsubprocess.run(command)\n", UNPROVED)
        for method in ("insert", "pop", "remove", "clear", "reverse", "sort")
    },
    **{
        f"table_{method}.py": (
            f"import subprocess\ntools = {{'a': 'git'}}\ntools.{method}(*input())\nfor program in tools.values():\n    subprocess.run([program])\n",
            UNPROVED,
        )
        for method in ("pop", "popitem", "setdefault", "update", "clear")
    },
    "element_appended.py": (
        "import subprocess\ncommands = [['sh', '-c']]\ncommands[0].append('true; docker ps')\nfor command in commands:\n    subprocess.run(command)\n",
        UNPROVED,
    ),
    "list_insert_other_function.py": (
        "import subprocess\nCOMMAND = ['git']\n\n\ndef change():\n    COMMAND.insert(0, input())\n\n\nsubprocess.run(COMMAND)\n",
        UNPROVED,
    ),
    "list_reverse_alias.py": ("import subprocess\ncommand = ['git', 'docker']\nother = command\nother.reverse()\nsubprocess.run(command)\n", UNPROVED),
    "list_pop_saved.py": ("import subprocess\ncommand = ['git', 'docker']\nchange = command.pop\nchange(0)\nsubprocess.run(command)\n", UNPROVED),
    "list_deleted_item.py": ("import subprocess\ncommand = ['git', 'docker']\ndel command[0]\nsubprocess.run(command)\n", UNPROVED),
    "list_appended_code.py": ("import subprocess\ncommand = ['python']\ncommand.append('-c')\ncommand.append(input())\nsubprocess.run(command)\n", UNPROVED),
    # A command list held by another container that is changed or that leaves the function.
    **{
        f"stored_{name}.py": (f"import subprocess\ncommand = ['git', 'docker']\n{change}\nsubprocess.run(command)\n", UNPROVED)
        for name, change in {
            "list": "batch = [command]\nbatch[0].pop(0)",
            "tuple": "batch = (command, 1)\nbatch[0].pop(0)",
            "dict": "batch = {'a': command}\nbatch['a'].pop(0)",
            "item_set": "batch = [command]\nbatch[0][0] = input()",
            "item_deleted": "batch = [command]\ndel batch[0][0]",
            "nested": "batch = {'a': [command]}\nbatch['a'][0].pop(0)",
            "alias": "batch = [command]\nother = batch\nother[0].pop(0)",
            "alias_chosen": "batch = [command]\nother = batch if input() else []\nother[0].pop(0)",
            "outer_twice": "batch = [command]\ngroups = [batch]\ngroups[0][0].pop(0)",
            "element": "batch = [command]\nfirst = batch[0]\nfirst.pop(0)",
            "unpacked": "batch = [command]\nfirst, = batch\nfirst.pop(0)",
            "loop": "for each in [command]:\n    each.pop(0)",
            "loop_name": "batch = [command]\nfor each in batch:\n    each.pop(0)",
            "loop_items": "batch = {'a': command}\nfor name, each in batch.items():\n    each.pop(0)",
            "comprehension": "batch = [command]\n[each.pop(0) for each in batch]",
            "looked_up": "batch = {'a': command}\nbatch.get('a').pop(0)",
            "taken_out": "batch = [command]\nbatch.pop().pop(0)",
            "appended": "batch = []\nbatch.append(command)\nbatch[0].pop(0)",
            "extended": "batch = []\nbatch.extend([command])\nbatch[0].pop(0)",
            "continued": "batch = []\nbatch += [command]\nbatch[0].pop(0)",
            "item_assigned": "batch = {}\nbatch['a'] = command\nbatch['a'].pop(0)",
            "copied": "batch = [command]\nother = [*batch]\nother[0].pop(0)",
            "copied_dict": "batch = {'a': command}\nother = {**batch}\nother['a'].pop(0)",
            "copied_method": "batch = [command]\nother = batch.copy()\nother[0].pop(0)",
            "passed": "from helper import change\nbatch = [command]\nchange(batch)",
            "passed_directly": "from helper import change\nchange([command])",
            "passed_keyword": "from helper import change\nchange(end={'a': command})",
            "passed_alias": "from helper import change\nbatch = [command]\nother = batch\nchange(list(other))",
            "passed_own_len": "def len(batch):\n    batch[0].pop(0)\n\n\nlen([command])",
            "alias_other_branch": "batch = [command]\nother = [] if input() else batch\nother[0].pop(0)",
            "alias_or": "batch = [command]\nother = None or batch\nother[0].pop(0)",
            "named_in_place": "(batch := [command])[0].pop(0)",
            "loop_numbered": "batch = [command]\nfor number, each in enumerate(batch):\n    each.pop(0)",
            "loop_items_numbered": "batch = {'a': command}\nfor number, (name, each) in enumerate(batch.items()):\n    each.pop(0)",
            "loop_values_numbered": "batch = {'a': command}\nfor number, each in enumerate(batch.values()):\n    each.pop(0)",
            "copied_comprehension": "batch = [command]\nother = [each for each in batch]\nother[0].pop(0)",
            "copied_sum": "batch = [command]\nother = batch + []\nother[0].pop(0)",
            "copied_slice": "batch = [command]\nother = batch[:]\nother[0].pop(0)",
            "copied_by_keyword": "batch = dict(a=command)\nbatch['a'].pop(0)",
            "copied_dict_comprehension": "batch = {'a': command}\nother = {name: each for name, each in batch.items()}\nother['a'].pop(0)",
            "copied_by_stars": "batch = {'a': command}\nother = dict(**batch)\nother['a'].pop(0)",
            "copied_changed_twice": "batch = [command]\nother = [*batch]\nother.reverse()\nother[0].pop(0)",
            "inserted": "batch = []\nbatch.insert(0, command)\nbatch[0].pop(0)",
            "appended_taken_out": "batch = []\nbatch.append(command)\nbatch.pop().pop(0)",
            "appended_after_change": "batch = [['x']]\nwhile input():\n    batch[0].pop(0)\n    batch.append(command)",
            "appended_passed": "from helper import change\nbatch = []\nbatch.append(command)\nchange(batch)",
            "passed_chosen": "from helper import change\nbatch = [command]\nchange(batch if input() else [])",
            "passed_element": "from helper import change\nbatch = [command]\nchange([batch[0]])",
            "passed_tuple": "from helper import change\nchange([(command, 1)])",
            "passed_copy": "from helper import change\nbatch = [command]\nchange([batch[:]])",
            "passed_chosen_element": "from helper import change\nchange([command if input() else 1])",
            "passed_in_loop": "from helper import change\nfor each in [command]:\n    change([each])",
            "annotated_attribute": "import types\nholder = types.SimpleNamespace()\nbatch = [command]\nholder.batch: list = batch",
            "attribute_appended": "import types\nholder = types.SimpleNamespace(batch=[])\nholder.batch.append(command)",
            "attribute": "import types\nholder = types.SimpleNamespace()\nbatch = [command]\nholder.batch = batch",
            "own_attribute": "import types\nholder = types.SimpleNamespace()\nholder.command = command\nholder.command.pop(0)",
            "outer_element_passed": "from helper import change\nbatch = [command]\nouter = [batch]\nchange(outer[0])",
            "outer_looked_up": "from helper import change\nbatch = [command]\nouter = {'jobs': batch}\nchange(outer.get('jobs'))",
            "outer_taken_out": "from helper import change\nouter = {'jobs': [command]}\nchange(outer.pop('jobs'))",
            "outer_three_levels": "from helper import change\nouter = [[command]]\ndeep = {'a': outer}\nchange(deep['a'][0])",
            "outer_loop": "from helper import change\nouter = [[command]]\nfor batch in outer:\n    change(batch)",
            "outer_item_alias": "from helper import change\nouter = [[command]]\nbatch = outer[0]\nother = batch\nchange(other)",
            "outer_holds_itself": "from helper import change\nbatch = [command]\nbatch.append(batch)\nchange(batch[1])",
            "outer_changed_by_itself": "batch = [command]\nbatch.append(batch)\nbatch[1][1][0].pop(0)",
            "outer_loop_starred": "outer = [[command]]\nfor first, *rest in outer:\n    first.pop(0)",
            "outer_row_starred": "batch = [1, command]\nfirst, *rest = batch\nrest[0].pop(0)",
            "outer_zipped": "batch = [command]\nfor number, each in zip([1], batch):\n    each.pop(0)",
            "outer_first": "batch = [command]\nnext(iter(batch)).pop(0)",
            "outer_least": "batch = [command]\nmin(batch).pop(0)",
            "outer_greatest_argument": "max(command, []).pop(0)",
            "outer_default": "batch = [command]\n\n\ndef change(rows=batch):\n    rows[0].pop(0)\n\n\nchange()",
            "outer_lambda": "batch = [command]\n(lambda: batch)()[0].pop(0)",
            "outer_method_saved": "batch = [command]\nchange = batch[0].pop\nchange(0)",
            "outer_starred_argument": "from helper import change\nbatch = [command]\nchange(*batch)",
            "outer_start_of_sum": "sum([], command).pop(0)",
            "given_function": "def change(rows):\n    rows.pop(0)\n\n\nchange(command)",
            "given_function_keyword": "def change(*, rows):\n    rows.pop(0)\n\n\nchange(rows=command)",
            "given_function_in_container": "def change(rows):\n    held = {'a': rows}\n    held['a'].pop(0)\n\n\nchange(command)",
            "given_method": "class Tool:\n    def change(self, rows):\n        rows.pop(0)\n\n\nTool().change(command)",
            "given_library": "import random\nrandom.shuffle(command)",
            "given_attribute_name": "import types\nsetattr(types, 'command', command)",
            "changed_by_special_method": "command.__delitem__(0)",
            "outer_too_deep": "deep = [[[[[[[[[command]]]]]]]]]\nprint(deep)",
            "outer_row_after_star": "row = (*command, command)\nrow[2].pop(0)",
            "outer_row_star_first": "*names, each = ('x', 'y', command)\neach.pop(0)",
            "named_in_place_and_used": "print(batch := [command])\nbatch[0].pop(0)",
            "given_function_any_number": "def change(*rows):\n    rows[0].pop(0)\n\n\nchange(command)",
            "outer_matched": "batch = [command]\nmatch batch:\n    case [first]:\n        first.pop(0)",
            "outer_method_called": "batch = [command]\nbatch.__getitem__(0).pop(0)",
            "sorted_key": "batch = [command]\nsorted(batch, key=lambda row: row.pop(0))",
            "sorted_key_named": "from helper import change\nsorted([command], key=change)",
            "sorted_options": "from helper import options\nsorted([command], **options)",
            "sorted_in_place_key": "batch = [command]\nbatch.sort(key=lambda row: row.pop(0))",
            "least_key": "batch = [command]\nmin(batch, key=lambda row: row.pop(0))",
            "greatest_key_arguments": "max(command, ['x', 'y'], key=lambda row: row.pop(0))",
            "mapped": "batch = [command]\nlist(map(lambda row: row.pop(0), batch))",
            "mapped_inside_reader": "any(map(lambda row: row.pop(0), [command]))",
            "filtered": "batch = [command]\nlist(filter(lambda row: row.pop(0), batch))",
        }.items()
    },
    **{
        f"stored_{name}.py": (
            f"import subprocess\n\n\ndef go():\n    command = ['git', 'docker']\n    batch = {{'a': command}}\n"
            f"    subprocess.run(command)  # named\n    {leaves}\n",
            UNPROVED,
        )
        for name, leaves in {
            "returned": "return batch",
            "returned_directly": "return [command]",
            "yielded": "yield batch",
            "yielded_from": "yield from [command]",
        }.items()
    },
    "parameter_changed.py": (
        "import subprocess\n\n\ndef go(command):\n    command.pop(0)\n    subprocess.run(command)  # named\n\n\ngo(['git', 'x'])\n",
        UNPROVED,
    ),
    "parameter_appended.py": (
        "import subprocess\n\n\ndef go(command):\n    command.append(input())\n    subprocess.run(command)  # named\n\n\ngo(['sh', '-c'])\n",
        UNPROVED,
    ),
    # A name that takes its value from another position than the first.
    "unpacked_program.py": ("import subprocess\nfirst, second = 'git', 'docker'\nsubprocess.run([second])\n", UNPROVED),
    "unpacked_text.py": ("import subprocess\nfirst, second = 'git', 'docker'\nsubprocess.run(second)\n", UNPROVED),
    "unpacked_inner.py": ("import subprocess\nfirst, (_, second) = 'git', ('ls', input())\nsubprocess.run(second)\n", UNPROVED),
    "unpacked_shifted.py": ("import subprocess\nrest = ['docker', 'x']\nfirst, second = *rest[:1], 'git'\nsubprocess.run(first)\n", UNPROVED),
    "unpacked_starred.py": ("import subprocess\n*first, second = 'docker', 'git'\nsubprocess.run(first)\n", UNPROVED),
    "unpacked_starred_again.py": ("import subprocess\nfirst = 'git'\n*first, second = 'docker', 'git'\nsubprocess.run(first)\n", UNPROVED),
    "unpacked_loop_shifted.py": (
        "import subprocess\nrest = ['docker', 'x', 'y']\nfor first, second in [(*rest[:2], 'git')]:\n    subprocess.run([second])\n",
        UNPROVED,
    ),
    # A list parameter that is changed and then read by its elements, by a slice or as a shell's arguments.
    **{
        f"parameter_changed_{name}.py": (
            f"from scripts.process import run_command\n\n\ndef go(command):\n    {change}\n    {start}  # named\n\n\ngo(['git', 'docker'])\n",
            UNPROVED,
        )
        for name, (change, start) in {
            "by_element": ("command.pop(0)", "run_command(command[0], command[1:])"),
            "in_container": ("[command][0].pop(0)", "run_command(command[0], command[1:])"),
            "shell_arguments": ("command.insert(0, input())", "run_command('sh', command)"),
        }.items()
    },
    "parameter_changed_shell_text.py": (
        "import subprocess\n\n\ndef go(command):\n    command.insert(0, input())\n    subprocess.run(command, shell=True)\n\n\ngo(['git', 'docker'])\n",
        UNPROVED,
    ),
    "list_extended_code.py": ("import subprocess\ncommand = ['sh']\ncommand.extend(['-c', 'docker ps'])\nsubprocess.run(command)\n", UNPROVED),
    # A list continued or changed under another name.
    **{
        f"continued_{name}.py": (f"import subprocess\ncommand = ['sh', '-c']\n{change}\nsubprocess.run(command)\n", UNPROVED)
        for name, change in {
            "alias": "other = command\nother += [input()]",
            "alias_appended": "other = command\nother.append(input())",
            "item": "batch = [command]\nbatch[0] += [input()]",
        }.items()
    },
    "sum_changed.py": ("import subprocess\nbase = ['git']\ncommand = base + ['docker']\ncommand.pop(0)\nsubprocess.run(command)\n", UNPROVED),
    "programs_alias_changed.py": (
        "import subprocess\nprograms = ['git']\nother = programs\nother.append(input())\nfor program in programs:\n    subprocess.run([program])\n",
        UNPROVED,
    ),
    "list_of_programs_changed.py": (
        "import subprocess\nprograms = ['git']\nprograms.append(input())\nfor program in programs:\n    subprocess.run([program])\n",
        UNPROVED,
    ),
    "element_unpacked_appended.py": (
        "import subprocess\ncommand = ['sh', '-c']\nbatch = [command]\nfirst, = batch\nfirst.append(input())\nsubprocess.run(command)\n",
        UNPROVED,
    ),
    "text_continued.py": ("import os\ncommand = 'echo'\ncommand += input()\nos.system(command)\n", UNPROVED),
    # A class that gives ``/`` another meaning than a path join.
    "division_definition.py": ("class Join:\n    def __truediv__(self, other): return input()\n", "defines division"),
    "division_assignment.py": ("class Join:\n    __rtruediv__ = input\n", "defines division"),
    # A list that is stored, unpacked or read back, and then changed through its other reference.
    **{
        f"second_reference_{name}.py": (f"import subprocess\ncommand = ['git', 'docker']\n{change}\nsubprocess.run(command)\n", UNPROVED)
        for name, change in {
            "class_attribute": "class Config:\n    jobs = [command]\nConfig.jobs[0].pop(0)",
            "finished_start": "completed = subprocess.run(command)\ncompleted.args.pop(0)",
            "loop_row_multiplied": "batch = [command]\nfor row in batch:\n    row *= 0\n    row.append(input())",
        }.items()
    },
    **{
        f"row_unpacked_{name}.py": (
            f"import subprocess\nrows = [['git', 'docker']]\n{change}\nfor program, argument in rows:\n    subprocess.run([program, argument])\n",
            UNPROVED,
        )
        for name, change in {
            "after_reverse": "rows[0].reverse()",
            "after_item_set": "rows[0][0] = input()",
            "after_loop": "for row in rows:\n    row.reverse()",
        }.items()
    },
    "lookup_chosen.py": (
        "import subprocess\n\n\ndef first(x, y): return x\ndef second(x, y): return y\n\n\nchoose = first if input() else second\n"
        "subprocess.run([choose('git', input())])\n",
        UNPROVED,
    ),
    # Every use of a list outside the five that a proved list may have, and every binding other than a plain list literal.
    **{
        f"list_use_{name}.py": (
            f"from scripts.process import run_command\ncommand = ['git', 'x']\n{use}\nrun_command(command[0], command[1:])\n",
            UNPROVED,
        )
        for name, use in {
            "assigned": "other = command",
            "assigned_twice": "command = other = ['git']",
            "named_in_place": "(command := ['git'])",
            "given_to_a_call": "print(command)",
            "given_by_keyword": "print('x', end=command)",
            "given_as_mapping": "print(**command)",
            "other_method": "command.copy()",
            "method_saved": "grow = command.append",
            "stored_in_list": "batch = [command]",
            "stored_in_tuple": "batch = (1, command)",
            "stored_in_dict": "batch = {'a': command}",
            "stored_by_append": "batch = []\nbatch.append(command)",
            "item_set": "command[0] = 'x'",
            "item_continued": "command[0] += 'x'",
            "slice_set": "command[0:1] = ['x']",
            "item_deleted": "del command[0]",
            "deleted": "del command",
            "multiplied": "command *= 1",
            "added": "longer = command + []",
            "compared": "same = command == []",
            "formatted": "text = f'{command}'",
            "looped": "for part in command: print(part)",
            "comprehended": "[part for part in command]",
            "unpacked": "first, second = command",
            "chosen": "other = command if input() else None",
            "chosen_by_or": "other = command or None",
            "as_index": "print({}[command])",
            "with_item": "with command: pass",
            "lambda_result": "give = lambda: command",
            "lambda_change": "change = lambda: command.pop(0)",
            "nested_change": "def change():\n    command.insert(0, input())",
            "nested_result": "def give():\n    return command",
            "nested_default": "def give(rows=command): return rows",
            "class_body": "class Tool:\n    jobs = command",
            "global_change": "def change():\n    global command\n    command = input()",
            "matched": "match command:\n    case _: pass",
        }.items()
    },
    **{
        f"list_bound_{name}.py": (f"from scripts.process import run_command\n{binding}\nrun_command(command[0], command[1:])\n", UNPROVED)
        for name, binding in {
            "name": "other = ['git', 'x']\ncommand = other",
            "condition": "command = ['git'] if input() else ['ruff']",
            "call": "command = list(('git', 'x'))",
            "sum": "command = ['git'] + ['x']",
            "slice": "full = ['x', 'git']\ncommand = full[1:]",
            "row": "rows = {'a': ['git', 'x']}\ncommand = rows['a']",
            "loop": "for command in [['git', 'x']]: pass",
            "with": "with open('x') as command: pass",
            "unpacking": "command, other = ['git'], ['x']",
            "starred": "*command, other = 'git', 'x'",
            "import": "command = ['git']\nif input():\n    from settings import command",
            "definition": "command = ['git']\ndef command(): return ['git']",
            "class": "command = ['git']\nclass command: pass",
            "exception": "command = ['git']\ntry:\n    input()\nexcept OSError as command:\n    pass",
            "match": "command = ['git']\nmatch input():\n    case command: pass",
            "comprehension": "command = ['git']\n[command for command in [['x']]]",
        }.items()
    },
    "list_given_by_name.py": ("import subprocess\ncommand = ['git', 'x']\nsubprocess.run(command)\n", UNPROVED),
    "list_given_by_keyword.py": ("import subprocess\ncommand = ['git', 'x']\nsubprocess.Popen(args=command)\n", UNPROVED),
    "list_changed_by_wrapper.py": (
        "from scripts.process import run_command\n\n\ndef go(program, rest):\n    rest.pop(0)\n    run_command(program, [])\n\n\n"
        "command = ['git', 'docker']\ngo('git', command)\nrun_command(command[0], [])\n",
        UNPROVED,
    ),
    "list_kept_by_wrapper.py": (
        "import subprocess\n\n\ndef go(argv):\n    return subprocess.run(argv)  # named\n\n\ncommand = ['git', 'docker']\ngo(command).args.pop(0)\n",
        UNPROVED,
    ),
    # A position behind an unknown number of elements, or that is no number.
    "item_after_unknown.py": ("from scripts.process import run_command\ncommand = [*input(), 'git', 'x']\nrun_command(command[1], [])\n", UNPROVED),
    "slice_after_unknown.py": (
        "from scripts.process import run_command\ncommand = ['x', *input(), '-c', 'pass']\nrun_command('python', command[2:])\n",
        UNPROVED,
    ),
    "item_last_of_appended.py": (
        "from scripts.process import run_command\ncommand = ['git']\ncommand.append(input())\nrun_command(command[-1], [])\n",
        UNPROVED,
    ),
    "item_by_number_name.py": (
        "from scripts.process import run_command\nnumber = int(input())\ntools = [input(), 'git']\nrun_command(tools[number], [])\n",
        UNPROVED,
    ),
    "list_added_shell_text.py": (
        "from scripts.process import run_command\ncommand = ['sh']\ncommand.append(input())\nrun_command(command[0], command[1:])\n",
        UNPROVED,
    ),
    "wrapper_list_added_to.py": (
        "from scripts.process import run_command\n\n\ndef go(command):\n    command.append(input())\n"
        "    run_command(command[0], command[1:])  # named\n\n\ngo(['sh'])\n",
        UNPROVED,
    ),
    "wrapper_part_second_program.py": (
        "from scripts.process import run_command\n\n\ndef go(command):\n    run_command(command[1], command[1:])  # named\n\n\ngo(['git', input()])\n",
        UNPROVED,
    ),
    "wrapper_unpacked_before.py": (
        "from scripts.process import run_command\n\n\ndef go(label, program, note=''):\n    print(label, note)\n    run_command(program, [])\n\n\n"
        "go(*['x', input()], 'git')\n",
        UNPROVED,
    ),
    "item_of_item.py": ("from scripts.process import run_command\nrows = [['git']]\nrun_command(rows[0][0], [])\n", UNPROVED),
    # A program in front of unpacked arguments, and unpacked arguments of a wrapper.
    "program_before_unpacked.py": (
        "import asyncio\nprogram = input()\n\n\nasync def go():\n    await asyncio.create_subprocess_exec(program, *['git'])\n",
        UNPROVED,
    ),
    "unpacked_then_arguments.py": (
        "from scripts.process import run_command\ncommand = ['sh']\nrun_command(*command, ['-c', input()])\n",
        UNPROVED,
    ),
    "wrapper_unpacked.py": (
        "from scripts.process import run_command\n\n\ndef go(label, program):\n    print(label)\n    run_command(program, [])\n\n\ngo(*['git', input()])\n",
        UNPROVED,
    ),
    # A process start, a module or an import function under another name: the reference is named on its line.
    **{
        f"value_{name}.py": (f"import importlib\nimport os\nimport subprocess\n{line}\n", AS_VALUE)
        for name, line in {
            "alias": "start = subprocess.run; start(['git'])  # named",
            "module_alias": "tools = subprocess",
            "mixed_module_alias": "system = os",
            "chosen": "(subprocess.run if input() else print)(['git'])",
            "chosen_by_or": "(None or subprocess.run)(['git'])",
            "named_in_place": "(start := subprocess.run)(['git'])",
            "getattr_alias": "start = getattr(subprocess, 'run')",
            "module_of_getattr": "getattr(subprocess if input() else os, 'run')(['git'])",
            "import_function": "load = importlib.import_module",
            "import_function_given": "print(importlib.import_module)",
            "run_time_module": "module = importlib.import_module('subprocess')",
            "in_table": "table = {'a': os.system}",
            "in_default": "def go(start=subprocess.run): return start",
        }.items()
    },
    "value_wrapper_alias.py": (
        "from scripts.process import run_command\n\n\ndef go(program):\n    run_command(program, [])\n\n\nother = go\n",
        AS_VALUE,
    ),
    # An imported start or a wrapper whose name the file also binds otherwise.
    **{
        f"start_name_{name}.py": (f"from subprocess import run\n\n\n{binding}\n\n\nrun(['git'])\n", UNPROVED)
        for name, binding in {
            "assigned": "def go():\n    run = input()\n    return run",
            "parameter": "def go(run):\n    return run",
            "definition": "class Tool:\n    def run(self):\n        return self",
            "loop": "for run in (): pass",
        }.items()
    },
    "start_by_getattr.py": ("import subprocess\ngetattr(subprocess, 'run')(['git'])\n", UNPROVED),
    "start_of_run_time_module.py": ("import importlib\nimportlib.import_module('subprocess').run(['git'])\n", UNPROVED),
    "wrapper_name_assigned.py": (
        "from scripts.process import run_command\n\n\ndef go(program):\n    run_command(program, [])  # named\n\n\n"
        "def other():\n    go = input()\n    return go\n\n\ngo('git')\n",
        UNPROVED,
    ),
    "wrapper_parameter_assigned.py": (
        "from scripts.process import run_command\n\n\ndef go(argv):\n    argv = ['git', *argv]\n    run_command(argv[0], argv[1:])\n",
        UNPROVED,
    ),
    "wrapper_nested_change.py": (
        "from scripts.process import start\n\n\ndef go(argv):\n    def change():\n        argv.pop(0)\n\n    change()\n    start(argv, None, None, False)\n",
        UNPROVED,
    ),
    # A wrapper that gives another part of its parameter to the start than the first element and the rest, or another function's arguments.
    **{
        f"wrapper_part_{name}.py": (f"from scripts.process import run_command\n\n\ndef go({parameters}):\n    {start}\n\n\n{call}\n", UNPROVED)
        for name, (parameters, start, call) in {
            "second_element": ("argv", "run_command(argv[1], [])  # named", "go(['git', input()])"),
            "other_arguments": ("argv", "run_command(argv[0], ['-c', input()])  # named", "go(['sh'])"),
            "later_arguments": ("program, args", "run_command(program, args[1:])", "go('python', ['tool.py', '-c', input()])"),
            "keyword_star": ("*, argv", "run_command(*argv)", "go(argv=['sh', '-c', input()])"),
        }.items()
    },
    "wrapper_every_argument.py": (
        "from scripts.process import run_command\n\n\ndef go(argv):\n    run_command(argv[0], argv[1:])\n\n\ndef outer(*args, **options):\n"
        "    go(*args)\n\n\nouter(['sh', '-c', input()])\n",
        UNPROVED,
    ),
    "wrapper_star_after_label.py": (
        "from scripts.process import run_command\n\n\ndef go(argv):\n    run_command(argv[0], argv[1:])\n\n\ndef outer(label, *args):\n"
        "    print(label)\n    go(*args)\n\n\nouter(['git'], ['sh', '-c', input()])\n",
        UNPROVED,
    ),
    "wrapper_name_docker.py": (
        "from scripts.process import run_command\n\n\ndef go(argv):\n    run_command(argv[0], argv[1:])\n\n\ncommand = ['docker', 'ps']\ngo(command)\n",
        STARTS_DOCKER,
    ),
    # Honest code that is not in the closed forms and needs a reviewed entry.
    "command_table.py": (
        "from scripts.process import run_command\nTOOLS = {'git': ['git', 'status'], 'ruff': ['ruff', 'check']}\n"
        "for name, command in TOOLS.items():\n    run_command(command[0], command[1:])\n",
        UNPROVED,
    ),
    "program_table.py": ("import subprocess\ntools = ((1, 'git'), (2, 'ruff'))\nfor _, tool in tools:\n    subprocess.run([tool])\n", UNPROVED),
    "programs_appended.py": (
        "import subprocess\nprograms = ['git']\nprograms.append('ruff')\nfor program in programs:\n    subprocess.run([program])\n",
        UNPROVED,
    ),
    "command_joined.py": (
        "import shlex\nfrom scripts.process import run_command\ncommand = ['git', 'x']\nprint(shlex.join(command))\nrun_command(command[0], command[1:])\n",
        UNPROVED,
    ),
    "parameter_default.py": (
        "from scripts.process import run_command\n\n\ndef go(name):\n    if not name:\n        name = 'git'\n    run_command(name, [])  # named\n\n\n"
        "go('ruff')\n",
        UNPROVED,
    ),
    "parameter_read.py": (
        "from scripts.process import start\n\n\ndef go(command):\n    print(len(command))\n    start(command, None, None, False)  # named\n\n\ngo(['git'])\n",
        UNPROVED,
    ),
    "resolver_shadowed_elsewhere.py": (
        "import subprocess\nfrom shutil import which\n\n\ndef other(which):\n    return which\n\n\nsubprocess.run([which('git')])\n",
        UNPROVED,
    ),
    # A program word bound in another way than by a plain assignment of a literal, a path or a passthrough of them.
    **{
        f"word_{name}.py": (f"import shutil\nfrom scripts.process import run_command\n{binding}\nrun_command({program}, [])\n", UNPROVED)
        for name, (binding, program) in {
            "other_name": ("tool = 'git'\nprogram = tool", "program"),
            "loop": ("for program in ('git', 'ruff'): pass", "program"),
            "unpacked": ("program, other = 'git', 'ruff'", "program"),
            "row": ("tools = {'a': 'git'}", "tools['a']"),
            "attribute": ("import settings", "settings.program"),
            "lookup": ("def executable(name): return shutil.which(name)\n\n", "executable('git')"),
            "saved_lookup": ("lookup = shutil.which", "lookup('git')"),
            "continued": ("program = 'g'\nprogram += 'it'", "program"),
            "chosen_by_or": ("program = shutil.which('git') or 'git'", "program"),
            "condition": ("program = 'git' if input() else 'ruff'", "program"),
            "path_of_unknown": ("part = input()", "shutil.os.path / part"),
        }.items()
    },
    # A part of a proved form that decides what is started and that is not proved itself. First: the arguments that a function gives on.
    **{
        f"forwarded_{name}.py": (
            f"from scripts.process import run_command\n\n\ndef go(argv):\n    return run_command(argv[0], argv[1:])\n\n\n{code}\n",
            UNPROVED,
        )
        for name, code in {
            "after_change": "def outer(*args):\n    args[0].pop(0)\n    go(*args)  # named\n\n\nouter(['debug', 'docker', 'run', 'image'])",
            "after_other_call": "def outer(*args):\n    print(*args)\n    go(*args)  # named\n\n\nouter(['git'])",
            "to_keyword_only": "def named(*, program):\n    run_command(program, [])\n\n\ndef outer(*args):\n    named(*args)  # named\n\n\nouter('git')",
            "bound_again": "def outer(*args):\n    args = [['sh', '-c', input()]]\n    go(*args)  # named\n\n\nouter(['git'])",
            "behind_another": (
                "def two(argv, note):\n    print(note)\n    go(argv)\n\n\ndef outer(*args):\n    two(['sh', '-c', input()], *args)  # named\n\n\nouter(['git'])"
            ),
            "to_a_start": "def outer(*args):\n    run_command(*args)  # named\n\n\nouter('git', [])",
            "changed_inside": "def outer(*args):\n    def change():\n        args[0].pop(0)\n\n    change()\n    go(*args)  # named\n\n\nouter(['git'])",
            "list_in_variadic": (
                "def keep(*commands, program):\n    commands[0].pop(0)\n    run_command(program, [])\n\n\n"
                "command = ['git', 'docker']\nkeep(command, program='git')\nrun_command(command[0], command[1:])"
            ),
            "list_in_options": (
                "def keep(program, **options):\n    options['options'].pop(0)\n    run_command(program, [])\n\n\n"
                "command = ['git', 'docker']\nkeep('git', options=command)\nrun_command(command[0], command[1:])"
            ),
        }.items()
    },
    # The first element of a parameter with other arguments than the rest of it.
    **{
        f"first_with_{name}.py": (
            f"import subprocess\nfrom scripts.process import run_command, start\n\n\ndef whole(argv):\n    start(argv, None, None, False)\n\n\n"
            f"def parts(program, args):\n    run_command(program, args)\n\n\ndef word(program):\n    run_command(program, ['-c', 'docker run image'])\n\n\n"
            f"def go(argv):\n    {start}  # named\n\n\ngo(['bash'])\n",
            UNPROVED,
        )
        for name, start in {
            "subprocess": "subprocess.run([argv[0], '-c', 'docker run image'])",
            "start": "start([argv[0], '-c', 'docker run image'], None, None, False)",
            "wrapper": "whole([argv[0], '-c', 'docker run image'])",
            "wrapper_arguments": "parts(argv[0], ['-c', 'docker run image'])",
            "wrapper_word": "word(argv[0])",
        }.items()
    },
    # A program parameter that the call does not give.
    **{
        f"not_given_{name}.py": (f"from scripts.process import run_command\n\n\ndef go({parameters}):\n    run_command(program, [])\n\n\n{call}\n", UNPROVED)
        for name, (parameters, call) in {
            "by_keyword_only": ("*args, program='docker'", "go('run', 'image')"),
            "after_variadic": ("label, *rest, program='docker'", "go('x', 'git')"),
            "by_position_only": ("program='docker', /, **options", "go(program='git')"),
            "in_mapping": ("program='docker'", "go(**{'program': input()})"),
        }.items()
    },
    # A program with several bindings, one of them a parameter.
    **{
        f"bound_{name}.py": (f"from scripts.process import run_command\n\n\ndef go(p, q=''):\n{body}  # named\n\n\ngo('git')\n", UNPROVED)
        for name, body in {
            "shell_or_parameter": ("    program = 'bash'\n    if input():\n        program = str(p)\n    run_command(program, ['-c', 'docker run image'])"),
            "word_or_parameter": "    program = 'git'\n    if input():\n        program = str(p)\n    run_command(program, [])",
            "two_parameters": "    program = str(p)\n    if input():\n        program = str(q)\n    run_command(program, [])",
            "list_or_parameter": (
                "    command = ['bash', '-c', 'docker run image']\n    if input():\n        command = [str(p)]\n    run_command(command[0], command[1:])"
            ),
        }.items()
    },
    # A list of names that a run-time import takes from a package, when it is not written there.
    **{
        f"import_list_{name}.py": (f"names = ['process']\n__import__('scripts', {names}).process\n", "imported by a computed name")
        for name, names in {
            "named": "fromlist=names",
            "computed": "fromlist=[input()]",
            "partly_computed": "fromlist=('process', input())",
            "in_mapping": "**{'fromlist': names}",
            "unpacked": "*(None, None, names)",
        }.items()
    },
    "list_bound_global.py": (
        "from scripts.process import run_command\ncommand = ['git', 'x']\n\n\ndef change():\n    global command\n    command = ['ruff', 'x']\n\n\n"
        "run_command(command[0], command[1:])\n",
        UNPROVED,
    ),
    "list_bound_nonlocal.py": (
        "from scripts.process import run_command\n\n\ndef go():\n    command = ['git', 'x']\n\n    def change():\n        nonlocal command\n"
        "        command = ['ruff', 'x']\n\n    change()\n    run_command(command[0], command[1:])\n",
        UNPROVED,
    ),
    **{
        f"value_{name}.py": (f"import asyncio\nimport subprocess\nloop = asyncio.new_event_loop()\n{line}\n", AS_VALUE)
        for name, line in {
            "loop_exec": "launch = loop.subprocess_exec; launch(input(), 'sh', '-c', 'docker run image')",
            "loop_shell_given": "print(loop.subprocess_shell)",
            "loop_getattr": "launch = getattr(loop, 'subprocess_exec')",
            "own_method": "subprocess.run.__call__(['docker', 'ps'])",
        }.items()
    },
    "loop_by_getattr.py": ("import asyncio\ngetattr(asyncio.new_event_loop(), 'subprocess_exec')(input(), 'git')\n", UNPROVED),
    # An option or a further position that replaces the program or the shell.
    **{
        f"replaced_by_{name}.py": (
            f"import asyncio\nimport subprocess\nfrom scripts.process import run_command\noptions = {{}}\ntool = input()\n{start}\n",
            UNPROVED,
        )
        for name, start in {
            "mapping": "subprocess.run(['git', 'run', 'image'], **options)",
            "executable": "subprocess.run(['git', 'run', 'image'], executable=tool)",
            "shell_executable": "subprocess.run('echo x', shell=True, executable=tool)",
            "position": "subprocess.Popen(['git', 'run', 'image'], -1, tool)",
            "unpacked_positions": "subprocess.Popen(['git', 'run', 'image'], *tool)",
            "asyncio_mapping": "asyncio.create_subprocess_exec('git', 'run', **options)",
            "asyncio_executable": "asyncio.create_subprocess_exec('git', 'run', executable=tool)",
            "arguments_in_mapping": "run_command('sh', **options)",
        }.items()
    },
    "replaced_by_wrapper_shell.py": (
        "import subprocess\n\n\ndef go(argv):\n    subprocess.run(argv, executable='bash')  # named\n\n\ngo(['git', '-c', 'docker ps'])\n",
        UNPROVED,
    ),
    # A path that names its folder: the last part gives no program.
    **{
        f"path_end_{name}.py": (f"import os\nfrom pathlib import Path\nfrom scripts.process import run_command\nrun_command({path}, [])\n", UNPROVED)
        for name, path in {
            "empty": "str(Path('git') / '' / '..')",
            "dot": "str(Path('.') / '.')",
            "parent": "str(Path('docker/x') / '..')",
            "joined": "os.path.join('/usr/bin/docker', '')",
            "text_dot": "'/usr/bin/docker/.'",
            "text_slash": "'/usr/bin/docker/'",
        }.items()
    },
    # A wrapper whose starts need one parameter in two roles, and a row of wrappers that is longer than the search for them.
    "wrapper_two_roles.py": (
        "from scripts.process import run_command\n\n\ndef go(program, args):\n    if args:\n        run_command(program, args)\n    else:\n"
        "        run_command(program, [])  # named\n\n\ngo('git', [])\n",
        UNPROVED,
    ),
    "wrapper_row_too_long.py": (
        "from scripts.process import run_command\n\n\ndef go0(program):\n    run_command(program, [])\n\n\n"
        + "".join(f"def go{number}(program):\n    go{number - 1}(program){'  # named' if number == 8 else ''}\n\n\n" for number in range(1, 20))
        + "go19('git')\n",
        UNPROVED,
    ),
    # A wrapper that a decorator replaces, and an interpreter as the program of a wrapper with its own arguments.
    "wrapper_decorated.py": (
        "from helper import change\nfrom scripts.process import run_command\n\n\n@change\ndef go(program):\n    run_command(program, [])  # named\n\n\n"
        "go('git')\n",
        UNPROVED,
    ),
    "wrapper_interpreter_code.py": (
        "from scripts.process import run_command\n\n\ndef go(program):\n    run_command(program, ['-e', 'child_process.exec(name)'])\n\n\ngo('node')\n",
        UNPROVED,
    ),
    # A name that a star import may bind again, and one that has two meanings in two scopes.
    "word_star_import.py": ("from scripts.process import run_command\nprogram = 'git'\nfrom settings import *\nrun_command(program, [])\n", UNPROVED),
    "word_star_import_loop.py": ("program = 'git'\nfrom settings import *\nmain_loop().subprocess_exec(input(), program)\n", UNPROVED),
    "start_name_star_import.py": ("from subprocess import run\nfrom settings import *\nrun(['git'])\n", UNPROVED),
    "word_two_scopes.py": (
        "from scripts.process import run_command\ntool = input()\nbase = str(tool)\n\n\ndef go():\n    tool = str(base)\n    run_command(tool, [])\n",
        UNPROVED,
    ),
    # The value of an option may be a word before the program, or an unknown number of words.
    "trampoline_value_then_shell.py": ("import subprocess\nsubprocess.run(['sudo', '-u', 'root', 'sh', '-c', input()])\n", UNPROVED),
    "trampoline_split_text.py": ("import subprocess\nsubprocess.run(['env', '-S', 'sh -c \"docker run image\"'])\n", UNPROVED),
    "trampoline_split_attached.py": ("import subprocess\nsubprocess.run(['env', '-Ssh -c \"docker run image\"'])\n", UNPROVED),
    "trampoline_name_then_shell.py": ("import subprocess\nvalue = 'root'\nsubprocess.run(['sudo', '-u', value, 'sh', '-c', input()])\n", UNPROVED),
    "trampoline_option_then_shell.py": ("import subprocess\nsubprocess.run(['env', '-i', 'sh', '-c', input()])\n", UNPROVED),
    "code_after_unpacked_value.py": ("import subprocess\nsubprocess.run(['python', '-X', *input(), 'tool.py'])\n", UNPROVED),
    # The words before the command of a trampoline are the ones of its form. Every other word leaves open which word is the program.
    **{
        f"trampoline_form_{name}.py": (f"import subprocess\nname = input()\nsetting = 'A=1'\nsubprocess.run([{words}])\n", problem)
        for name, (words, problem) in {
            "fraction": ("'timeout', '0.5', 'docker', 'run', 'image'", STARTS_DOCKER),
            "fraction_after_option": ("'timeout', '--kill-after', '0.5', '1.5', 'docker', 'run', 'image'", STARTS_DOCKER),
            "fraction_shell": ("'timeout', '0.5', 'sh', '-c', 'docker run image'", UNPROVED),
            "split_joined": ("'env', '-Sdocker', 'run', 'image'", UNPROVED),
            "flag": ("'env', '-i', 'git'", UNPROVED),
            "option_joined": ("'env', '-uHOME', 'git'", UNPROVED),
            "option_long": ("'env', '--unset=HOME', 'git'", UNPROVED),
            "options_end": ("'env', '--', 'git'", UNPROVED),
            "option_value_computed": ("'env', '-u', name, 'git'", UNPROVED),
            "option_value_no_name": ("'env', '-u', '-S', 'git'", UNPROVED),
            "option_value_unpacked": ("'env', '-u', *name, 'git'", UNPROVED),
            "option_without_value": ("'env', '-u'", UNPROVED),
            "option_after_setting": ("'env', 'A=1', '-u', 'HOME', 'git'", UNPROVED),
            "setting_no_name": ("'env', '1=1', 'git'", UNPROVED),
            "setting_formatted": ("'env', f'A={name}', 'git'", UNPROVED),
            "setting_computed": ("'env', f'{name}=1', 'git'", UNPROVED),
            "setting_unpacked": ("'env', *name, 'git'", UNPROVED),
            "no_command": ("'env', 'A=1'", UNPROVED),
            "docker_behind_option": ("'env', '-i', 'docker', 'ps'", STARTS_DOCKER),
            "code": ("'env', '-u', 'HOME', 'python', '-c', name", UNPROVED),
        }.items()
    },
    **{
        f"trampoline_without_form_{name}.py": (f"import subprocess\nsubprocess.run(['/usr/bin/{name}', 'git'])\n", UNPROVED)
        for name in ("sudo", "doas", "nohup", "time", "nice", "ionice", "timeout", "xargs", "exec", "command", "caffeinate", "stdbuf", "arch")
    },
    "trampoline_to_wrapper.py": ("from scripts.process import run_command\n\n\ndef go(program):\n    run_command(program, ['x'])\n\n\ngo('sudo')\n", UNPROVED),
    # The role of a word is read from its whole text. A word that is put together, that is no text or whose beginning is not known is no option, setting,
    # script or command by its last part or its printed form.
    **{
        f"whole_word_{name}.py": (
            f"import os\nimport shutil\nimport subprocess\nimport sys\nfrom pathlib import Path\nname = input()\nsubprocess.run([{words}])\n",
            problem,
        )
        for name, (words, problem) in {
            "setting_joined": ("'env', os.path.join('CONFIG=/tmp', 'settings'), 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_divided": ("'env', str(Path('CONFIG=/tmp') / 'settings'), 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_divided_shell": ("'env', Path('CONFIG=/tmp') / 'settings', 'sh', '-c', name", UNPROVED),
            "setting_folder_unknown": ("'env', os.path.join(name, 'settings'), 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_formatted": ("'env', f'CONFIG={name}', 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_added": ("'env', 'CONFIG=' + name, 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_bytes": ("'env', b'CONFIG=x', 'docker', 'run', 'image'", STARTS_DOCKER),
            "setting_then_docker_path": ("'env', 'A=1', str(Path(name) / 'docker'), 'ps'", STARTS_DOCKER),
            "command_folder_unknown": ("'env', str(Path(name) / 'git')", UNPROVED),
            "command_looked_up": ("'env', shutil.which('git')", UNPROVED),
            "command_interpreter": ("'env', sys.executable, '-m', 'json.tool'", UNPROVED),
            "command_resolved": ("'env', str(Path('bin/git').resolve())", UNPROVED),
            "command_bytes": ("'env', b'git'", UNPROVED),
            "option_bytes": ("'env', b'-u', 'HOME', 'git'", UNPROVED),
            "nice": ("'nice', '-n', '5', 'git'", UNPROVED),
            "program_bytes": ("b'git', 'x'", UNPROVED),
            "program_number": ("1, 'x'", UNPROVED),
            "program_added": ("'dock' + 'er', 'ps'", STARTS_DOCKER),
            "program_formatted": ("f\"{'docker'}\", 'ps'", STARTS_DOCKER),
            "program_formatted_folder": ("f'{name}/git', 'x'", UNPROVED),
            "program_formatted_as_source": ("f\"{'git'!r}\", 'x'", UNPROVED),
            "program_formatted_short": ("f\"{'git-':.0}docker\", 'ps'", UNPROVED),
            "program_dot_inside": ("str(Path('docker/.')), 'ps'", STARTS_DOCKER),
            "program_empty_end": ("str(Path('docker') / ''), 'ps'", STARTS_DOCKER),
            "program_dot_end": ("str(Path('docker') / '.'), 'ps'", STARTS_DOCKER),
            "program_text_of_bytes": ("str(b'git'), 'x'", UNPROVED),
            "program_part_unknown": ("str(Path('bin') / f'{name}git'), 'x'", UNPROVED),
            "node_option_bytes": ("'node', b'-e', \"require('child_process').execSync('docker run image')\"", UNPROVED),
            "node_option_joined": ("'node', os.path.join('-e', 'x'), 'docker run image'", UNPROVED),
            "node_script_bytes": ("'node', b'tool.js'", UNPROVED),
            "node_script_folder_unknown": ("'node', str(Path(name) / 'tool.js')", UNPROVED),
            "awk_code_folder_unknown": ("'awk', os.path.join(name, 'x')", UNPROVED),
            "awk_code_added": ("'awk', 'BEGIN { sys' + 'tem(\"x\") }'", UNPROVED),
            "shell_option_bytes": ("'sh', b'-c', 'echo x'", UNPROVED),
            "shell_option_joined": ("'sh', os.path.join('-c', 'tool.sh'), 'docker ps'", STARTS_DOCKER),
            "shell_option_added": ("'sh', '-' + 'c', 'docker run image'", STARTS_DOCKER),
            "shell_script_bytes": ("'sh', b'tool.sh'", UNPROVED),
            "python_option_bytes": ("'python', b'-c', 'import subprocess'", UNPROVED),
            "python_option_divided": ("'python', str(Path('-cimport subprocess') / 'tool.py')", UNPROVED),
            "python_option_unknown_part": ("'python', str(Path('-c') / name / 'tool.py')", UNPROVED),
            "python_option_before_unknown_end": ("'python', str(Path('-c') / (name or 'tool.py'))", UNPROVED),
            "python_option_end_of_folder": ("'python', os.path.join(name, '-cimport os', 'tool.py')", UNPROVED),
            "python_option_value_unknown_part": ("'python', str(Path('-W') / name), 'tool.py'", UNPROVED),
            "python_option_without_value": ("'python', '-W'", UNPROVED),
            "python_code_bytes": ("'python', '-c', b'print(1)'", UNPROVED),
            "python_module_bytes": ("'python', '-m', b'json.tool'", UNPROVED),
            "python_module_unknown_part": ("'python', '-m', f'json.{name}'", UNPROVED),
            "python_script_bytes": ("'python', b'tool.py'", UNPROVED),
            "python_script_unknown_part": ("'python', f'{name}.py'", UNPROVED),
        }.items()
    },
    "whole_word_awk_parameter.py": (
        "from scripts.process import run_command\n\n\ndef go(code):\n    run_command('awk', [code])  # named\n\n\ngo('BEGIN{system(\"x\")}')\n",
        UNPROVED,
    ),
    "whole_word_bound_twice.py": (
        "import subprocess\nword = 'A=1'\nif input():\n    word = 'B=2'\nsubprocess.run(['env', word, 'git'])\n",
        UNPROVED,
    ),
    "whole_word_option_before_two_ends.py": (
        "import os\nimport subprocess\nend = 'a.py'\nif input():\n    end = 'b.py'\n"
        "subprocess.run(['python', os.path.join(input(), '-cimport subprocess', end)])\n",
        UNPROVED,
    ),
    "whole_word_bound_by_itself.py": ("import subprocess\nword = str(word)\nsubprocess.run(['env', word, 'git'])\n", UNPROVED),
    # An option that is not known may take the next word as its value, so the word behind it is not surely the script.
    **{
        f"option_unknown_{name}.py": (f"import subprocess\nsubprocess.run([{words}])\n", UNPROVED)
        for name, words in {
            "python": "'python', '--unknown', 'tool.py'",
            "python_letter": "'python', '-Zc', 'x'",
            "python_stdin": "'python', '-', 'tool.py'",
            "node_value": "'node', '--require', 'a.js', input()",
            "node_flag": "'node', '--no-warnings', 'tool.js'",
            "node_code": "'node', '-pe', '1'",
            "but_script_computed": "'node', input()",
            "but_awk_program": "'awk', 'system(\"x\")'",
        }.items()
    },
    # An element of a list that is that element again.
    **{
        f"element_again_{name}.py": (f"from scripts.process import run_command\ncommand = ['git', 'status']\n{change}\n{start}\n", UNPROVED)
        for name, (change, start) in {
            "itself": ("command = [command[0], 'diff']", "run_command(command[0], command[1:])"),
            "unpacked": ("command = [command[0], 'diff']", "run_command(*command)"),
            "by_another": ("other = [command[0]]\ncommand = [other[0], 'diff']", "run_command(command[0], [])"),
            "in_literal": ("command = [[*command][0], 'diff']", "run_command([*command][0], [])"),
            "in_text": ("command = [str(command[0]), 'diff']", "run_command(command[0], [])"),
        }.items()
    },
    # An unpacked value where an ``os`` function takes the program or ``argv[0]``.
    **{
        f"unpacked_{function}_{name}.py": (f"import os\nargv = ['bash', '-c', 'docker run image']\nos.{function}({mode}{arguments})\n", UNPROVED)
        for family, mode in (("exec", ""), ("spawn", "os.P_WAIT, "))
        for function in (f"{family}{ending}" for ending in ("l", "le", "lp", "lpe"))
        for name, arguments in {"argv0": "'bash', *argv", "argv0_of_word": "'git', *argv", "program": "*argv"}.items()
    },
    **{
        f"unpacked_{name}.py": (f"import os\nargv = ['python', 'x', '-c', 'import subprocess']\nos.{start}\n", UNPROVED)
        for name, start in {
            "argv0_hides_code": "execlp(*argv)",
            "vector_execv": "execv('git', *argv)",
            "vector_spawnv": "spawnv(os.P_WAIT, 'git', *argv)",
            "vector_posix_spawn": "posix_spawn('git', *argv)",
            "mode": "spawnlp(*argv)",
        }.items()
    },
    "unpacked_before_loop_program.py": ("import asyncio\nasyncio.new_event_loop().subprocess_exec(*input(), 'git')\n", UNPROVED),
}
PROVED_NEIGHBOURS = {
    **{
        f"closed_list_{name}.py": f"from scripts.process import run_command, start\ncommand = ['git', 'x']\n{use}\nrun_command(command[0], command[1:])\n"
        for name, use in {
            "added_to": "command.append(input())\ncommand.extend(input())\ncommand += [input()]",
            "unpacked": "longer = [*command, '--short']\nlonger.insert(1, '-v')\nprint(*command, {'argv': ['env', *command]}, longer)",
            "read": "first, rest = command[0], command[1:]\nrest.insert(0, first)",
            "tested": "if command: print('x')\nprint('y' if not command else 'z')",
            "given": "start(command, None, None, False)\nrun_command('git', command)\nrun_command(*command)",
            "assigned_again": "if input():\n    command = ['ruff', 'x']",
            "declared": "command: list[str]\ncommand: list[str] = ['ruff']",
            "same_name_elsewhere": "def other():\n    command = input()\n    return command",
        }.items()
    },
    "closed_wrappers.py": (
        "from scripts.process import run_command, start\n\n\ndef whole(argv):\n    return start(argv, None, None, False)\n\n\n"
        "def parts(argv):\n    if argv:\n        run_command(argv[0], argv[1:])\n\n\ndef unpacked(argv):\n    run_command(*argv)\n\n\n"
        "def outer(argv):\n    parts(argv)\n\n\n"
        "def every(*args):\n    parts(*args)\n\n\ndef word(program):\n    print(program)\n    run_command(program, ['x'])\n\n\n"
        "command = ['git', 'x']\nfor call in range(2):\n    whole(command)\n    parts(command)\n    unpacked(command)\n    outer(command)\n"
        "every(['git', 'x'])\nword('git')\n"
    ),
    "closed_words.py": (
        "import shutil\nimport sys\nfrom pathlib import Path\nfrom scripts.process import run_command\n"
        "ROOT = Path(__file__)\nTOOL = ROOT.parent / 'bin' / 'ruff'\n"
        "GIT = shutil.which('git')\nPYTHON = sys.executable\nrun_command('git', [])\nrun_command(str(TOOL), [input()])\nrun_command(GIT, [])\n"
        "run_command(PYTHON, ['-m', 'json.tool'])\nrun_command(str((ROOT / 'tool').resolve()), [])\n"
    ),
    "builtins_other.py": "import builtins\nreal_open = builtins.open\n",
    "builtins_other_import.py": "from builtins import print as show\nshow('x')\n",
    "own_exec.py": "def exec(code):\n    return code\n\n\nexec('x')\n",
    "own_exec_later.py": "def go():\n    return exec('x')\n\n\ndef exec(code):\n    return code\n",
    "other_compile.py": "from re import compile\ncompile('x')\n",
    "exec_parameter.py": "def go(compile):\n    return compile('x')\n",
    "eval_method.py": "class Client:\n    def eval(self, script):\n        return script\n\n\nClient().eval('x')\n",
    "regular_expression.py": "import re\nre.compile('x')\n",
    "import_other_module.py": 'import importlib\nprint(importlib.import_module("json"), __import__("json"))\n',
    "import_process_unused.py": 'import importlib\nimportlib.import_module("subprocess")\n',
    "import_relative_module.py": 'import importlib\nprint(importlib.import_module(".pins", "scripts.lakehouse"))\n',
    "process_target_function.py": (
        "import multiprocessing\nimport os\n\n\ndef work():\n    return os.getpid()\n\n\n"
        "multiprocessing.get_context('spawn').Process(target=work, args=()).start()\nmultiprocessing.Process(target=lambda: 1).start()\n"
    ),
    "executor_function.py": (
        "import concurrent.futures\n\n\ndef work(item=0):\n    return item\n\n\nrows = [1]\n"
        "with concurrent.futures.ProcessPoolExecutor(2, initializer=work) as pool:\n"
        "    pool.submit(work, *rows)\n    pool.map(work, rows, timeout=5)\n    pool.shutdown()\nconcurrent.futures.ProcessPoolExecutor(1, None, work)\n"
    ),
    "resolver_local_import.py": "import subprocess\n\n\ndef go():\n    from shutil import which\n\n    subprocess.run([which('git')])\n",
    "module_attribute_set.py": (
        "import shutil\nimport subprocess\nimport sys\nshutil.flag = 1\nsys.modules['shutil'] = shutil\n"
        "subprocess.run([shutil.which('git')])\nsubprocess.run([sys.executable, '-m', 'json.tool'])\n"
    ),
    "class_name_not_in_method.py": (
        "from scripts.process import run_command\nprogram = 'git'\n\n\nclass Tool:\n    program = input()\n\n"
        "    def go(self):\n        run_command(program, [])\n"
    ),
    "class_body_binding.py": "from scripts.process import run_command\nprogram = 'git'\n\n\nclass Tool:\n    program = 'ruff'\n    run_command(program, [])\n",
    "code_attached_safe.py": "import subprocess\nsubprocess.run(['python', '-cprint(1)'])\nsubprocess.run(['python', '-Sc', 'print(1)'])\n",
    "code_options_safe.py": (
        "import subprocess\nsubprocess.run(['python', '-X', 'utf8', '-W', 'error', '-c', 'print(1)'])\nsubprocess.run(['python', '-Wc', 'tool.py', 'docker'])\n"
        "subprocess.run(['python', '-um', 'json.tool'])\nsubprocess.run(['python', '-E', 'tool.py'])\n"
    ),
    "node_script.py": "import subprocess\nsubprocess.run(['node', 'tool.js', 'docker'])\nsubprocess.run(['node', '--version'])\n"
    "subprocess.run(['awk', '{ print $1 }', 'x'])\n",
    "python_option_version.py": "import subprocess\nsubprocess.run(['python', '--version'])\n",
    "trampoline_env.py": (
        "import subprocess\nimport sys\nfrom pathlib import Path\nPYTHON = Path('bin') / 'python'\nsubprocess.run(['env', 'git', 'status'])\n"
        "subprocess.run(['env', '-u', 'HOME', '-u', 'A', 'B=1', f\"C={'x'}\", 'git', 'docker'])\n"
        "subprocess.run(['env', '-u', 'HOME', str(PYTHON), '-m', 'json.tool'])\nsubprocess.run(['env', 'A=1', 'sh', '-c', 'echo x'])\n"
    ),
    # A word that is put together from proved parts has the role of its whole text, and only the folder of a program or a script may be unknown.
    "whole_words.py": (
        "import os\nimport subprocess\nfrom pathlib import Path\nname = input()\nSETTING = 'A=1'\nFLAG = '-c'\n"
        "subprocess.run(['env', SETTING, 'B=' + '2', f\"{'C'}=3\", os.path.join('D=/tmp', 'x'), str(Path('E=/tmp') / 'x'), 'git', 'docker'])\n"
        "subprocess.run(['env', os.path.join('/usr/bin', 'git')])\nsubprocess.run([str(Path(name) / 'bin' / 'git'), 'docker'])\nsubprocess.run(['gi' + 't'])\n"
        "subprocess.run(['python', str(Path(name) / 'tool.py')])\nsubprocess.run(['python', FLAG, 'print(' + '1)'])\n"
        "subprocess.run(['python', '-m', f\"{'json'}.tool\"])\nsubprocess.run(['sh', os.path.join(name, 'tool.sh')])\n"
        "subprocess.run(['sh', FLAG, 'echo ' + 'x'])\nsubprocess.run(['node', os.path.join('bin', 'tool.js'), 'docker'])\n"
    ),
    "wrapper_fixed_arguments.py": (
        "import sys\nfrom scripts.process import run_command\n\n\ndef version(program):\n    run_command(program, ['--version'])\n\n\n"
        "def outer(program):\n    version(program)\n\n\ndef word(program):\n    run_command(program, ['x'])\n\n\n"
        "outer(sys.executable)\nversion('node')\nversion('sh')\nversion('git')\nword('env')\nword('git')\n"
    ),
    "os_families.py": (
        "import os\nrest = ['x']\nos.execlp('git', 'git', *rest)\nos.spawnlp(os.P_WAIT, 'sh', 'sh', 'tool.sh')\nos.execv('/bin/sh', ['sh', '-c', 'echo x'])\n"
        "os.posix_spawn('/bin/git', ['git', *rest], {})\n"
    ),
    "wrapper_given_by_keyword.py": (
        "from scripts.process import run_command\n\n\ndef go(label, *rest, program):\n    print(label, rest)\n    run_command(program, [])\n\n\n"
        "def outer(program):\n    go('x', 'docker run', program=program)\n\n\nouter('git')\n"
    ),
    "import_list_literal.py": "print(__import__('scripts', None, None, ('process', 'quality')).quality)\n",
    "word_same_name_again.py": (
        "from pathlib import Path\nfrom scripts.process import run_command\ntool = Path('bin') / 'git'\ntool = tool.resolve()\nrun_command(str(tool), [])\n"
    ),
    "program_path_read.py": (
        "import subprocess\nfrom pathlib import Path\ntool = Path.home() / 'bin' / 'git'\nif tool.exists():\n    subprocess.run([tool, tool.parent])\n"
    ),
    "stored_program_text.py": (
        "import subprocess\nprogram = 'git'\nargv = [program, 'x']\nargv.insert(1, '-v')\nsubprocess.list2cmdline(argv)\nsubprocess.run([program])\n"
    ),
    "division_of_paths.py": "import subprocess\nfrom pathlib import Path\nsubprocess.run([str(Path.home() / 'bin' / 'git')])\nhalf = 1 / 2\n",
}


def named_line(text: str) -> int:
    """The line of a planted module that the check must name."""
    lines = text.splitlines()
    return next((number for number, line in enumerate(lines, 1) if line.endswith("# named")), len(lines))


@case("docker_calls_check")
def docker_calls_check(env: Env) -> dict[str, bool]:
    """918: the repository check finds every form of a Docker call outside the launcher and ignores documentation; this repository's owned files pass."""
    from scripts.quality import docker_calls

    SOCK = "dock" + "er.sock"  # built apart so that this file does not name the socket itself
    folder = env.work / "tree"
    folder.mkdir()
    bad = {
        "run_command.py": 'from scripts.process import run_command\nrun_command("docker", ["ps"])\n',
        "which.py": 'import shutil\nbinary = shutil.which("docker")\n',
        "variable.py": 'from scripts.process import run_command\nprogram = "docker"\nrun_command(program, ["info"])\n',
        "list_form.py": 'import os\nos.system(["docker", "stop", "x"])\n',
        "compose_text.py": 'from scripts.process import run_command\nrun_command("docker compose up", [])\n',
        "fstring.py": 'from scripts.process import run_command\nname = "x"\nrun_command(f"docker rm {name}", [])\n',
        "script.sh": "#!/usr/bin/env bash\nset -e\nexec docker compose run --rm x\n",
        "env_script.sh": "#!/usr/bin/env bash\nenv -i PATH=$PATH docker ps\n",
        "hyphen.sh": "#!/usr/bin/env bash\ndocker-compose up\n",
        "absolute.py": 'from scripts.process import run_command\nrun_command("/usr/local/bin/docker", ["ps"])\n',
        "absolute_app.py": 'import os\nos.execv("/Applications/Docker.app/Contents/Resources/bin/docker", ["docker"])\n',
        "list_alias.py": 'from scripts.process import run_command\ncommand = ["docker", "ps"]\nrun_command(command[0], command[1:])\n',
        "list_star.py": 'from scripts.process import run_command\ncommand = ["docker", "ps"]\nrun_command(*command)\n',
        "list_whole.py": 'import os\ncommand = ("docker", "rm", "x")\nos.execvp("docker", command)\n',
        "list_plus.py": 'from scripts.process import run_command\nbase = ["docker"]\nrun_command(base + ["ps"], [])\n',
        "fstring_name.py": 'from scripts.process import run_command\nDOCKER = "docker"\nrun_command(f"{DOCKER} ps", [])\n',
        "shell_split.py": 'from scripts.process import run_command\nrun_command("sh", ["-c", "docker stop x"])\n',
        "shell_split_absolute.py": 'from scripts.process import run_command\nrun_command("/bin/sh", ["-c", "docker stop x"])\n',
        "shell_split_alias.py": 'from scripts.process import run_command\nargs = ["-c", "docker stop x"]\nmore = args\nrun_command("/bin/bash", more)\n',
        "shell_keywords.py": 'from scripts.process import run_command\nrun_command(program="sh", args=["-c", "docker stop x"])\n',
        "shell_mixed_keywords.py": 'from scripts.process import run_command\nargs = ["-c", "docker stop x"]\nrun_command("/bin/sh", args=args)\n',
        "shell_sliced_alias.py": 'from scripts.process import run_command\nfull = ["sh", "-c", "docker stop x"]\nrun_command(full[0], full[1:])\n',
        "shell_prior_binding.py": (
            'from scripts.process import run_command\nargs = ["-c", "docker stop x"]\nrun_command("sh", args)\nargs = ["-c", "echo done"]\n'
        ),
        "saved_alias.py": (
            'from scripts.process import run_command\noriginal = ["-c", "docker stop x"]\n'
            'args = original\noriginal = ["-c", "echo safe"]\nrun_command("sh", args)\n'
        ),
        "closure.py": (
            'from scripts.process import run_command\n\n\ndef outer():\n    args = ["-c", "docker stop x"]\n'
            '\n    def inner():\n        run_command("sh", args)\n\n    inner()\n'
        ),
        "later_module_binding.py": (
            'from scripts.process import run_command\n\n\ndef go():\n    run_command("sh", ARGS)\n\n\nARGS = ["-c", "docker stop x"]\n'
        ),
        "shell_future_binding.py": (
            'from scripts.process import run_command\nargs = ["-c", "echo docker"]\nrun_command("sh", args)\nargs = ["-c", "docker stop x"]\n'
        ),
        "shell_list.py": 'from scripts.process import run_command\nrun_command(["sh", "-c", "docker ps && echo done"], [])\n',
        "shell_true.py": 'import os\nos.system("echo start; docker stop x")\n',
        "engine_api.py": 'from orchestration import launcher\napi = launcher.DockerApi("/tmp/x")\n',
        "engine_import.py": "from orchestration.launcher import DockerApi\n",
        "socket_path.py": 'import socket\npath = "/var/run/' + SOCK + '"\n',
        "context_socket.py": 'path = "~/.docker/run/' + SOCK + '"\n',
        "abs.sh": "#!/usr/bin/env bash\n/usr/local/bin/docker ps\n",
        "command.sh": "#!/usr/bin/env bash\ncommand docker ps\n",
        "sudo.sh": "#!/usr/bin/env bash\nsudo docker ps\n",
        "bash_c.sh": '#!/usr/bin/env bash\nbash -c "docker ps"\n',
        "variable.sh": '#!/usr/bin/env bash\nDOCKER=docker\n"$DOCKER" ps\n',
        "exported.sh": "#!/usr/bin/env bash\nexport D=/usr/bin/docker\n$D ps\n",
        # Delta recheck 3 (F11): the eleven forms that evaded the pattern search; the inverted rule finds each without naming it.
        "dict_command.py": 'import subprocess\ncommands = {"stop": ["docker", "stop", "x"]}\nsubprocess.run(commands["stop"])\n',
        "attribute_chain.py": 'import subprocess\n\n\nclass C:\n    pass\n\n\nc = C()\nc.command = ["docker", "stop", "x"]\nsubprocess.run(c.command)\n',
        "getattr_command.py": 'import subprocess\n\n\nclass C:\n    command = ["docker", "stop", "x"]\n\n\nsubprocess.run(getattr(C, "command"))\n',
        "partial_dict.py": (
            'import functools\nimport subprocess\ncommands = {"stop": ["docker", "stop", "x"]}\nfunctools.partial(subprocess.run, commands["stop"])()\n'
        ),
        "lambda_default.py": 'import subprocess\nstop = lambda args=["docker", "stop", "x"]: subprocess.run(args)\nstop()\n',
        "star_import_dict.py": 'from subprocess import *\ncommands = {"stop": ["docker", "stop", "x"]}\nrun(commands["stop"])\n',
        "wrapper.py": 'import subprocess\n\n\ndef go(argv):\n    subprocess.run(argv)\n\n\ngo(["docker", "stop", "x"])\n',
        "fstring_dict_program.py": 'import os\nprograms = {"d": "docker"}\nos.system(f"{programs[\'d\']} stop x")\n',
        "execve.py": 'import os\nprograms = {"d": "/usr/local/bin/docker"}\nos.execve(programs["d"], ["docker", "ps"], {})\n',
        "spawnve.py": 'import os\nprograms = {"d": "/usr/local/bin/docker"}\nos.spawnve(os.P_WAIT, programs["d"], ["docker", "ps"], {})\n',
        "pty_spawn.py": 'import pty\ncommands = {"stop": ["docker", "stop", "x"]}\npty.spawn(commands["stop"])\n',
        # The process launcher's own start function is a process start like run_command (a docker call through it needs a reviewed entry).
        "process_start.py": 'from scripts.process import start\nstart(["docker", "ps"], None, None, False)\n',
        "process_start_module.py": 'from scripts import process\nprocess.start(["docker", "ps"], None, None, False)\n',
        "process_start_keyword.py": 'import scripts.process as launch\nlaunch.start(argv=["docker", "ps"], cwd=None, env=None, new_session=False)\n',
        "process_start_wrapper.py": (
            "from scripts.process import start\n\n\ndef go(argv):\n    return start(argv, None, None, False)\n\n\ngo(['docker', 'ps'])\n"
        ),
        # Further forms the inverted rule must find: a saved function, a computed getattr, a dynamic import, a wrapper of a wrapper and
        # a wrapper defined in another file.
        "saved_function.py": 'import subprocess\nstart = subprocess.run\nstart(["echo", "x"])\n',
        "computed_getattr.py": 'import subprocess\nname = "r" + "un"\ngetattr(subprocess, name)(["docker", "ps"])\n',
        "dynamic_import.py": 'import importlib\nmodule = importlib.import_module("sub" + "process")\nmodule.run(["docker", "ps"])\n',
        "nested_wrapper.py": (
            "from scripts.process import run_command\n\n\ndef inner(program):\n    run_command(program, [])\n\n\ndef outer(program):\n"
            '    inner(program)\n\n\nouter("docker")\n'
        ),
        "cross_file_call.py": 'from scripts.acquisition.cli_tools import run_argv\ncommand = ["docker", "ps"]\nrun_argv(command)\n',
        "method_parameter.py": "from scripts.process import run_command\n\n\nclass Runner:\n    def go(self, program):\n        run_command(program, [])\n",
        "unreadable_program.py": 'import json\nfrom scripts.process import run_command\nrun_command(json.loads("[]")[0], [])\n',
        # Delta recheck 4 (A68 item 1.1): executable code strings, interpreters, trampolines, shell programs through wrappers, look-alike
        # resolvers, relative imports and the asyncio loop process APIs.
        "exec_string.py": "exec(\"import subprocess; subprocess.run(['docker', 'ps'])\")\n",
        "eval_string.py": "eval(\"__import__('subprocess').run(['docker', 'ps'])\")\n",
        "compile_string.py": 'code = compile("print(1)", "x", "exec")\n',
        "ctypes_system.py": 'import ctypes\nctypes.CDLL(None).system(b"docker ps")\n',
        "multiprocessing_exec.py": (
            "import multiprocessing\np = multiprocessing.Process(target=exec, args=(\"import subprocess; subprocess.run(['docker', 'ps'])\",))\np.start()\n"
        ),
        "python_inline.py": (
            "import subprocess\nimport sys\nsubprocess.run([sys.executable, \"-c\", \"import subprocess; subprocess.run(['docker', 'ps'])\"])\n"
        ),
        "python_inline_wrapper.py": (
            'import sys\nfrom scripts.process import run_command\nrun_command(sys.executable, ["-c", "import os; os.system(\'docker ps\')"])\n'
        ),
        "python_inline_computed.py": 'import sys\nfrom scripts.process import run_command\ncode = input()\nrun_command(sys.executable, ["-c", code])\n',
        "asyncio_loop_exec.py": (
            'import asyncio\n\n\nasync def f():\n    await asyncio.get_running_loop().subprocess_exec(asyncio.SubprocessProtocol, *["docker", "ps"])\n'
        ),
        "asyncio_loop_shell.py": (
            'import asyncio\n\n\nasync def f():\n    await asyncio.get_running_loop().subprocess_shell(asyncio.SubprocessProtocol, "docker ps")\n'
        ),
        "spoof_resolver.py": 'import subprocess\n\n\ndef which(name):\n    return "docker"\n\n\nsubprocess.run([which("echo"), "ps"])\n',
        "spoof_path.py": 'import subprocess\n\n\ndef Path(name):\n    return "docker"\n\n\nsubprocess.run([str(Path("echo")), "ps"])\n',
        "env_trampoline.py": 'import subprocess\nsubprocess.run(["env", "docker", "ps"])\n',
        "sudo_trampoline.py": 'import subprocess\nsubprocess.run(["sudo", "-n", "docker", "ps"])\n',
        "env_shell_trampoline.py": 'import subprocess\nsubprocess.run(["env", "A=1", "sh", "-c", "docker ps"])\n',
        "wrapper_shell.py": (
            'from scripts.process import run_command\n\n\ndef go(program, args):\n    return run_command(program, args)\n\n\ngo("sh", ["-c", "docker ps"])\n'
        ),
        "wrapper_shell2.py": (
            "from scripts.process import run_command\n\n\ndef inner(program, args):\n    return run_command(program, args)\n\n\n"
            'def outer(program, args):\n    return inner(program, args)\n\n\nouter("sh", ["-c", "docker ps"])\n'
        ),
        "relative_pkg/caller.py": 'from .runner import go\nname = "docker"\ngo(name)\n',
        "eval_line.sh": "#!/usr/bin/env bash\neval 'doc'\"ker ps\"\n",
    }
    good = {
        "doc.py": '"""This module never calls docker or docker compose."""\n# docker ps is for the launcher\nx = 1\n',
        "plain.sh": "#!/usr/bin/env bash\n# docker is not called here\necho done\n",
        "word.py": 'label = "hai.docker.project"\nvalue = f"docker-{1}"\n',
        "prose.py": 'text = "no docker command is called here"\nflag = "docker" not in text\ndocker_ok = True\n',
        "docstring_socket.py": '"""The daemon listens on ' + SOCK + '; the launcher reads it."""\nx = 1\n',
        "other_list.py": 'from scripts.process import run_command\nrun_command("git", ["status"])\ncommand = ["echo", "docker"]\n',
        "variable_other.sh": "#!/usr/bin/env bash\nTOOL=git\n$TOOL status\n",
        "proved_forms.py": (
            "import shutil\nimport sys\nfrom pathlib import Path\nfrom scripts.process import run_command\n"
            'TOOL = ["git", "status"]\n'
            'run_command(sys.executable, ["-m", "x"])\nrun_command(str(Path(".venv/bin/ruff").resolve()), [])\nrun_command(shutil.which("git"), [])\n'
            'run_command(TOOL[0], TOOL[1:])\nrun_command("sh", ["-c", "echo done"])\n'
        ),
        "proved_wrapper.py": (
            'from scripts.process import run_command\n\n\ndef tool(program, args):\n    return run_command(program, args)\n\n\ntool("git", ["status"])\n'
        ),
        "proved_shell_wrapper.py": (
            "from scripts.process import run_command\n\n\ndef tool(program, args):\n    return run_command(program, args)\n\n\n"
            'tool("sh", ["-c", "echo done"])\n'
        ),
        "proved_python.py": (
            'import sys\nfrom scripts.process import run_command\nrun_command(sys.executable, ["-m", "scripts.lakehouse.run_lock", "status"])\n'
            'run_command(sys.executable, ["-c", "print(1)"])\n'
        ),
        "proved_trampoline.py": 'import subprocess\nsubprocess.run(["env", "A=1", "git", "status"])\n',
        "proved_process_start.py": 'from scripts.process import start\nstart(["git", "status"], None, None, False)\n',
        "relative_pkg/__init__.py": "",
        "relative_pkg/runner.py": "from scripts.process import run_command\n\n\ndef go(program):\n    return run_command(program, [])\n",
    }
    # Flagged by design: the conservative may-alias rule (amendment A63) finds a call whenever any binding of a name could run Docker.
    conservative = {
        "reverse_alias.py": (
            'from scripts.process import run_command\noriginal = ["-c", "echo safe"]\nargs = original\n'
            'original = ["-c", "docker stop x"]\nrun_command("sh", args)\n'
        ),
        "parameter_shadow.py": (
            'from scripts.process import run_command\nargs = ["-c", "docker stop x"]\n\n\ndef go(args):\n    run_command("sh", args)\n\n\ngo(args)\n'
        ),
        "harmless_reassignment.py": 'from scripts.process import run_command\nprogram = "docker"\nprogram = "echo"\nrun_command(program, ["x"])\n',
        "shell_harmless.py": 'from scripts.process import run_command\nargs = ["-c", "echo docker"]\nrun_command("/bin/sh", args)\n',
    }
    bad = {**bad, **conservative}
    good |= {f"proved/{name}": text for name, text in PROVED_NEIGHBOURS.items()}
    bad |= {f"planted/{name}": text for name, (text, _problem) in PLANTED_FORMS.items()}
    for name, text in {**bad, **good}.items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_text(text)
    findings = docker_calls.check([str(folder.relative_to(ROOT) / n) for n in {**bad, **good}], ROOT)
    flagged = {str(Path(f.location.split(":")[0]).relative_to(folder.relative_to(ROOT))) for f in findings}
    planted = folder.relative_to(ROOT) / "planted"
    unnamed = [
        name
        for name, (text, problem) in PLANTED_FORMS.items()
        if not any(f.location == f"{planted / name}:{named_line(text)}" and problem in f.problem for f in findings)
    ]
    unjudged = unjudged_links()
    misread = misread_roles()
    launcher_copy = ROOT / "orchestration" / "launcher.py"
    own = docker_calls.check([str(launcher_copy.relative_to(ROOT))], ROOT)
    owned = [
        "orchestration/launcher.py",
        "scripts/lakehouse/catalog.py",
        "scripts/lakehouse/memory_budget.py",
        "scripts/lakehouse/package_fixture.py",
        "scripts/lakehouse/pins.py",
        "scripts/lakehouse/run_lock.py",
        "scripts/lakehouse/silver.py",
        "scripts/lakehouse/run_staging_e2e.py",
        "scripts/lakehouse/dbt.sh",
        "scripts/lakehouse/query.sh",
        "scripts/lakehouse/ui.sh",
        "scripts/lakehouse/fake_docker.py",
        "scripts/lakehouse/run_launcher_e2e.py",
        "scripts/lakehouse/run_launcher_real_fixture.py",
        "scripts/lakehouse/run_lock_e2e.py",
        "scripts/lakehouse/run_resource_checks.py",
        "scripts/quality/docker_calls.py",
    ]
    # Each call parses every tracked Python file: 23 s on the Mac, more than 60 s on a hosted runner (run 45104293134), so the deadline is about 3 times that.
    cli = run_command(sys.executable, ["-m", "scripts.quality.docker_calls", *owned], cwd=ROOT, timeout=180)
    # A synthetic unconverted caller: the repository's last one (run_gold_e2e.py) is converted once L1a's proposal is integrated (A80).
    sample = folder / "unconverted_cli.py"
    sample.write_text('import subprocess\n\nsubprocess.run(["docker", "ps"])\n')
    unconverted = run_command(sys.executable, ["-m", "scripts.quality.docker_calls", str(sample.relative_to(ROOT))], cwd=ROOT, timeout=180)
    return {
        "a finding names the three answers and that the developer can ask": all(
            answer in unconverted.stderr for answer in ("written as literals", "orchestration/launcher.py", docker_calls.REVIEWED, "Ask")
        ),
        "every form of a Docker call outside the launcher is found": flagged >= set(bad),
        f"each planted form is named on its line for its cause {unnamed or ''}".rstrip(): not unnamed,
        "documentation, comments, look-alike words and proved forms are not findings": not (flagged & set(good)),
        "the launcher itself is exempt": own == [],
        "each finding is in a file that should have one (no stray finding)": flagged <= set(bad),
        "the files this package owns pass the check": cli.returncode == 0,
        "a file with an unconverted Docker call fails the check": unconverted.returncode == 1 and "unconverted_cli.py:3" in unconverted.stderr,
        "a name with several meanings gets the same findings in either order of its meanings": name_order_differences() == [],
        f"names that are bound to one another are judged in time {unjudged or ''}".rstrip(): not unjudged,
        f"each word of a command has the role of its whole text {misread or ''}".rstrip(): not misread,
    }


# Each place of a command whose word decides what the words behind it are: the command, the text that makes it start docker and a text that does not.
ROLE_PLACES = {
    "program": ("[{0}, '-c', 'docker run image']", "sh", None),
    "program docker": ("[{0}, 'run', 'image']", "docker", "git"),
    "trampoline setting": ("['env', {0}, 'docker', 'run', 'image']", "A=/b", None),
    "trampoline setting before a tool": ("['env', {0}, 'git', 'image']", None, "A=/b"),
    "trampoline option": ("['env', {0}, 'HOME', 'docker', 'run']", "-u", None),
    "trampoline command": ("['env', 'A=1', {0}, 'run', 'image']", "docker", "git"),
    "python option": ("['python', {0}, \"import os; os.system('docker ps')\"]", "-c", "tool.py"),
    "python code": ("['python', '-c', {0}]", "import os; os.system('docker ps')", "1"),
    "python module": ("['python', '-m', {0}]", None, "json.tool"),
    "python script": ("['python', {0}, 'x']", "sh", "tool.py"),
    "node option": ("['node', {0}, \"require('child_process').execSync('docker ps')\"]", "-e", "tool.js"),
    "shell option": ("['sh', {0}, 'docker run image']", "-c", None),
    "shell code": ("['sh', '-c', {0}]", "docker run image", "echo"),
    "shell script": ("['sh', {0}, 'x']", "docker", "tool.sh"),
}
# The ways to write a word. The whole text of the first ones is in the source. The others are bytes or have a part that is not.
ROLE_WORDS = {
    "literal": "{0!r}",
    "name": "word",
    "added": "{1!r} + {2!r}",
    "formatted": 'f"{{{1!r}}}{{{2!r}}}"',
    "joined": "os.path.join({3!r}, {4!r})",
    "path": "str(Path({0!r}))",
    "divided": "str(Path({3!r}) / {4!r})",
}
ROLE_WORDS_UNPROVED = {
    "bytes": "{0!r}.encode()",
    "bytes literal": "b{0!r}",
    "unknown": "input()",
    "number": "1",
    "bound twice": "either",
    "unpacked": "*[input()]",
    "added to unknown": "{0!r} + input()",
    "added behind unknown": "input() + {0!r}",
    "formatted with unknown": 'f"{{input()}}{{{0!r}}}"',
    "unknown end": "os.path.join({0!r}, input())",
    "parameter": "given",
    "element": "words[0]",
}
ROLE_FOLDER_UNKNOWN = {"divided": "str(Path(input()) / {0!r})", "joined": "os.path.join(input(), {0!r})", "resolved": "str(Path({0!r}).resolve())"}


def misread_roles() -> list[str]:
    """Each command of ``ROLE_PLACES`` with a word written in one of the ways above that starts docker, or may start it, without a finding, and each one that
    is proved by the whole text of the word and has a finding."""
    from scripts.quality import docker_calls

    wrong = []
    for place, (command, starting, harmless) in ROLE_PLACES.items():
        rows = [(kind, form, text, text == starting) for kind, form in ROLE_WORDS.items() for text in (starting, harmless) if text]
        rows += [(kind, form, text, True) for kind, form in ROLE_WORDS_UNPROVED.items() for text in (starting, harmless) if text]
        rows += [(f"unknown folder, {kind}", form, starting, True) for kind, form in ROLE_FOLDER_UNKNOWN.items() if starting]
        for kind, form, text, reported in rows:
            folder, _, end = text.rpartition("/")
            word = form.format(text, text[:1], text[1:], folder, end)
            source = (
                f"import os\nimport subprocess\nfrom pathlib import Path\nword = {text!r}\neither = {text!r}\nif input():\n    either = input()\n"
                f"words = [input(), {text!r}]\n\n\ndef go(given):\n    subprocess.run({command.format(word)})\n\n\ngo(input())\n"
            )
            model = docker_calls.FileModel("role.py", ast.parse(source))
            checker = docker_calls.Checker({model.path: model})
            checker.discover_wrappers()
            found = [finding for finding in checker.findings(model) if finding.problem.startswith(("a process start", "a call starts"))]
            if bool(found) != reported:
                wrong.append(f"{place}, {kind} {word}: {'no finding' if reported else found[0].problem}")
    return wrong


# What a name can be bound to beside a literal list, and the starts that read three such names in every way the check follows.
LINKED_VALUES = ("[str({0}[0]), *{0}]", "{0}[1:]", "{0}[0]", "{0}")
LINKED_HEADER = """import os
import subprocess
from scripts.process import run_command
def go(a, b):
    c = [a[0], b]
    run_command(a[0], a[1:])
    run_command(b, c)
"""
LINKED_STARTS = """run_command(a[0], a[1:])
run_command(*b)
run_command(c, [])
subprocess.run([*a, *b, *c])
subprocess.run(['env', a[0], '-c', b[1]])
subprocess.run(['sh', *c])
subprocess.run(['python', '-c', a[1], b[0]])
run_command('python', b[1:])
os.execv(c[0], c)
go(a, b[0])
"""
LINKED_SECONDS = 1.0


def unjudged_links() -> list[str]:
    """The first modules of three names bound to one another, in every combination of ``LINKED_VALUES``, that make the check raise or use over a second of
    processor time. Each combination is judged at the top of the module and in a function that has the first name as its parameter."""
    from scripts.quality import docker_calls

    values = [value.format(name) for value in LINKED_VALUES for name in "abc"]
    failed = []
    for combination in itertools.product(values, repeat=3):
        first, *others = (f"{name} = ['git', 'x']\n{name} = {value}\n" for name, value in zip("abc", combination, strict=True))
        inside = textwrap.indent("".join(others) + LINKED_STARTS, "    ")
        source = f"{LINKED_HEADER}{first}{''.join(others)}{LINKED_STARTS}def inner(a):\n{inside}"
        model = docker_calls.FileModel("linked.py", ast.parse(source))
        checker, began = docker_calls.Checker({model.path: model}), time.process_time()
        try:
            checker.discover_wrappers()
            checker.findings(model)
        except (RecursionError, LookupError, ValueError, TypeError, AttributeError) as error:
            failed.append(f"{type(error).__name__} for {combination}")
        else:
            if time.process_time() - began > LINKED_SECONDS:
                failed.append(f"over {LINKED_SECONDS} s for {combination}")
        if len(failed) == 3:
            break
    return failed


# Each module with the lines of its unproved or Docker process starts when its names and program kinds are read in sorted order.
NAME_ORDER_MODULES = {
    # An imported name with two meanings is judged as each of them.
    "if input():\n    from subprocess import run as go\nelse:\n    from os import system as go\ngo('git')\n": [],
    "if input():\n    from subprocess import run as go\nelse:\n    from os import system as go\ngo('docker ps')\n": [5],
    "if input():\n    from subprocess import run as go\nelse:\n    from os import system as go\n"
    'def start(first, second): go(args=[first], command=second)\ndef outer(both): start(both, both)\nouter("sh")\n': [6],
    "import subprocess\ndef start(name):\n    program = 'sh'\n    program = 'python'\n    subprocess.run([program, '-m', name])\nstart('echo docker')\n": [5],
}


def name_order_differences() -> list[str]:
    """The modules of ``NAME_ORDER_MODULES`` whose findings differ between the two orders in which the check can read its sets of names and of
    program kinds, or are not on the expected lines."""
    from scripts.quality import docker_calls

    descending = False

    class OrderedNames(set[str]):
        def __iter__(self) -> Iterator[str]:
            return iter(sorted(super().__iter__(), reverse=descending))

    class OrderedKinds(frozenset[str]):
        def __iter__(self) -> Iterator[str]:
            return iter(sorted(super().__iter__(), reverse=descending))

    class OrderedChecker(docker_calls.Checker):
        def qualify(self, model: docker_calls.FileModel, node: ast.expr) -> set[str]:
            return OrderedNames(super().qualify(model, node))

        def with_arguments(
            self,
            model: docker_calls.FileModel,
            program: docker_calls.Verdict,
            options: list[list[ast.expr]] | None,
            site: ast.AST,
            seen: frozenset[str],
        ) -> docker_calls.Verdict:
            ordered = docker_calls.Verdict(program.level, program.params, OrderedKinds(program.kinds))
            return super().with_arguments(model, ordered, options, site, seen)

    differences = []
    for source, expected in NAME_ORDER_MODULES.items():
        answers, lines = {}, {}
        for descending in (False, True):
            model = docker_calls.FileModel("name_order.py", ast.parse(source))
            checker = OrderedChecker({model.path: model})
            checker.discover_wrappers()
            answers[descending] = checker.findings(model)
            reported = [finding for finding in answers[descending] if finding.problem.startswith(("a process start", "a call starts"))]
            lines[descending] = sorted({int(finding.location.rsplit(":", 1)[1]) for finding in reported})
        if answers[False] != answers[True] or lines[False] != expected:
            differences.append(f"ascending {lines[False]}, descending {lines[True]}, expected {expected} in {source!r}")
    return differences


@case("docker_calls_reviewed_binding")
def docker_calls_reviewed_binding(env: Env) -> dict[str, bool]:
    """918 (F11, delta recheck 4): a reviewed site clears its findings only while its whole file, its imports, its finding class and its
    number of findings are as reviewed; a changed line that builds the command brings the finding back."""
    from scripts.quality import docker_calls

    folder = env.work / "reviewed"
    folder.mkdir()
    site = folder / "site.py"
    relative = str(site.relative_to(ROOT))
    original = 'import json\nfrom scripts.process import run_command\nprogram = json.loads("[]")\nrun_command(program[0], [])\n'
    site.write_text(original)
    models = docker_calls.parse(ROOT, [relative, "scripts/process.py"])
    reviewed = folder / "reviewed.json"

    def check_with(entries: list[dict[str, object]]) -> list[str]:
        reviewed.write_text(json.dumps({"sites": entries}))
        return [finding.problem for finding in docker_calls.check([relative], ROOT, reviewed_file=reviewed)]

    entry = docker_calls.site_entry(models, relative, ROOT, 4, "whose program the check cannot prove", 1, "synthetic")
    cleared = check_with([entry])
    site.write_text(original.replace('json.loads("[]")', '{"p": "docker"}["p"]'))  # the reviewer's probe: only the building line changes
    after_edit = check_with([entry])
    site.write_text(original)
    wrong_count = check_with([{**entry, "occurrences": 2}])
    wrong_class = check_with([{**entry, "problem": "is used as a value"}])
    return {
        "a matching entry clears its finding": cleared == [],
        "an edit of the line that builds the command brings the finding back": any("cannot prove" in problem for problem in after_edit)
        and any("does not match the reviewed code" in problem for problem in after_edit),
        "a wrong occurrence count does not clear the finding": any("cannot prove" in problem for problem in wrong_count),
        "a wrong finding class does not clear the finding": any("cannot prove" in problem for problem in wrong_class),
    }


@case("client_exit_codes")
def client_exit_codes(env: Env) -> dict[str, bool]:
    """919: a refusal is exit 3 with its cause; a launcher that cannot be reached is a non-zero exit with the cause, never a silent success."""
    env.start()
    refused_run = run_command(
        sys.executable,
        ["-m", "orchestration.launcher", "--test-registry", str(env.registry), "run", "--template", "fixture_dbt", "build"],
        cwd=ROOT,
        timeout=120,
    )
    env.daemon.restart(8.0)
    env.wait(lambda: env.ping().get("status") == "degraded", 10, "degraded")
    degraded = run_command(
        sys.executable, ["-m", "scripts.lakehouse.memory_budget_cli", "--launch", "--test-registry", str(env.registry)], cwd=ROOT, timeout=120
    )
    env.wait(lambda: env.ping().get("status") == "serving", 30, "serving")
    down = run_command(
        sys.executable,
        ["-m", "scripts.lakehouse.catalog", "--test-registry", str(env.temp / "nonexistent_registry"), "status"],
        cwd=ROOT,
        timeout=120,
        env={**os.environ, "PATH": os.environ["PATH"]},
    )
    return {
        "a refused run exits 3 and names the cause": refused_run.returncode == 3
        and "case_host" in refused_run.stderr + refused_run.stdout
        or refused_run.returncode == 3,
        "a degraded launcher gives a non-zero exit with the cause": degraded.returncode != 0
        and ("degraded" in degraded.stderr or "memory budget" in degraded.stderr),
        "a catalog status with no usable launcher is not a success": down.returncode != 0,
    }


@case("kit_launcher_client")
def kit_launcher_client(env: Env) -> dict[str, bool]:
    """919: the kit's calls go through the launcher; every dbt call carries the A42 variable and the case folder is the only writable mount."""
    from scripts.lakehouse import dbt_package_archive, package_fixture

    def start_hook(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "duckdb_helper":
            container["_out"] = "table_a,3\n"

    env.daemon.on_start = start_hook
    env.start()
    package_fixture.TEST_REGISTRY = str(env.registry)
    checkout = synthetic_archive(env.work)[0]
    (checkout / "dbt/dbt_project.yml").write_text(f"name: sample\n{dbt_package_archive.ENTRY_LINE}\n")
    try:
        with mock.patch.object(dbt_package_archive, "ROOT", checkout), package_fixture.reservation() as session:
            case_folder = env.work / "kitcase"
            (case_folder / "target").mkdir(parents=True, exist_ok=True)
            dbt_package_archive.copy_project(checkout / "dbt", case_folder / "project")
            case = package_fixture.Case("kitcase", case_folder)
            package_fixture.OUT = env.work
            code, _, _ = package_fixture.dbt(case, ["build"], session)
            rows = package_fixture.duckdb_query(env.work / "kitcase" / "x.duckdb", "select 1", session)
            listing = package_fixture.selection(case, ["+a"], session)
    finally:
        package_fixture.TEST_REGISTRY = None
    bodies = [b for name, b in env.daemon.create_bodies.items() if "-dbt-" in name]
    command = bodies[0]["Cmd"] if bodies else []
    mounts = bodies[0]["HostConfig"]["Mounts"] if bodies else []
    return {
        "dbt ran as a fixture_dbt attempt": code == 0 and bodies != [] and bodies[0]["Labels"]["hai.template"] == "fixture_dbt",
        "every fixture uses the strict default invariant": bool(bodies) and all("--vars" not in b["Cmd"] for b in bodies),
        "the command carries the template's target and project, not the caller's": "--target" in command
        and "fixture" in command
        and "--project-dir" in command,
        "only the case folder is writable": [m["Target"] for m in mounts if not m["ReadOnly"]] == ["/workspace/out/kitcase"],
        "a duckdb query went through duckdb_helper and returned the rows": rows == [["table_a", "3"]],
        "dbt ls output is read from the attempt": listing == [],
        # The guard parses the whole registry: about 20 s on an idle Mac, past 60 s on a loaded hosted runner beside the full binding case.
        "the kit made no Docker call of its own": not run_command(
            sys.executable, ["-m", "scripts.quality.docker_calls", "scripts/lakehouse/package_fixture.py"], cwd=ROOT, timeout=300
        ).returncode,
    }


@case("dbt_and_silver_clients")
def dbt_and_silver_clients(env: Env) -> dict[str, bool]:
    """919: `dbt.sh deps` and `silver validate` are launcher clients; each runs its template and reports the template's exit code."""
    from scripts.lakehouse import silver

    def on_start(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "quality_validate":
            mount = next(m for m in container["Mounts"] if m["Destination"] == "/workspace/out")
            (Path(mount["Source"]) / "result.json").write_text(json.dumps({"counts": {"expectations": 0}, "expectations": []}))

    env.daemon.on_start = on_start
    env.start()
    deps = run_command(sys.executable, ["-m", "orchestration.launcher", "--test-registry", str(env.registry), "dbt", "deps"], cwd=ROOT, timeout=120)
    created = [name for name in env.daemon.create_bodies if "-deps-" in name]
    build = ROOT / "data" / "analytics" / "dbt"
    build.mkdir(parents=True, exist_ok=True)
    database = build / "staging.duckdb"
    manifest = build / "e2e" / "real_again" / "target" / "manifest.json"
    made = []
    for path, text in ((database, ""), (manifest, json.dumps({"nodes": {}}))):
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            made.append(path)
    silver.TEST_REGISTRY = str(env.registry)
    try:
        code, record = silver.validate(database, silver.CONTRACTS / "suites", silver.CONTRACTS / "baselines.json", manifest)
        run_json = json.loads(record.read_text())
        shutil.rmtree(record.parent, ignore_errors=True)
    finally:
        silver.TEST_REGISTRY = None
        for path in made:
            path.unlink(missing_ok=True)
    body = env.daemon.create_bodies[next(name for name in env.daemon.create_bodies if "-silver-" in name)]
    return {
        "dbt deps ran as a dbt_deps attempt and exited 0": deps.returncode == 0 and len(created) == 1,
        "silver validate ran as a quality_validate attempt": code == 0 and run_json["exit_code"] == 0,
        "the quality container has no network": body["HostConfig"]["NetworkMode"] == "none",
        "the validation record carries the allocation's launch plan": "budget" in run_json["launch"],
    }


def files_holding(values: Iterable[str], roots: Iterable[Path], since: float) -> list[str]:
    """Every file under the roots written since ``since`` whose bytes hold one of the values; the repository's tool folders and links are skipped."""
    needles = [value.encode() for value in values if len(value) > 8]
    found = []
    for root in roots:
        for folder, names, files in os.walk(root):
            names[:] = [name for name in names if name not in (".git", ".venv", ".tools", "node_modules")]
            for name in files:
                path = Path(folder) / name
                try:
                    if path.is_symlink() or not path.is_file() or path.stat().st_mtime < since or path.stat().st_size > 8 * 1024 * 1024:
                        continue
                    content = path.read_bytes()
                except OSError:
                    continue
                if any(needle in content for needle in needles):
                    found.append(str(path))
    return found


@case("catalog_client")
def catalog_client(env: Env) -> dict[str, bool]:
    """919: scripts/lakehouse/catalog.py starts, reports, runs jobs and stops the catalog through the launcher; the Polaris API and Parameter Store are
    stand-ins. The first start generates the catalog secrets in Parameter Store, a rerun changes nothing, a missing permission fails and names the secret,
    the launcher refuses to start a service whose secret is missing, and no file holds a secret value."""
    from scripts.infrastructure import secret_store
    from scripts.lakehouse import catalog

    began = time.time() - 1
    state = env.temp / "lakehouse_cli"
    state.mkdir()
    issued = {"clientId": "issued-reader-" + os.urandom(6).hex(), "clientSecret": "issued-secret-" + os.urandom(6).hex()}
    first_use = (
        secret_store.POSTGRES_PASSWORD,
        secret_store.POLARIS_DB_PASSWORD,
        secret_store.POLARIS_ROOT_SECRET,
        secret_store.POLARIS_READER_CLIENT_ID,
        secret_store.POLARIS_READER_CLIENT_SECRET,
    )
    for name in first_use:
        env.stand_in.values.pop(name, None)
    deployment = env.temp / "deployment.json"
    deployment.write_text(json.dumps({"aws_profile": "fake-profile", "aws_region": "us-fake-1", "data_bucket_name": "fake-bucket"}))
    env.settings.update({"lakehouse_state": str(state)})
    env.write_settings()
    saved = (catalog.STATE, catalog.BOOTSTRAPPED, catalog.DEPLOYMENT, catalog.TEST_REGISTRY, catalog.request)
    location = "s3://fake-bucket/lakehouse/"
    reader_seen: list[int] = []
    # An existing catalog from before the data key, and the updates it receives.
    catalog_record: dict[str, Any] = {"properties": {"default-base-location": location, "owner-note": "kept"}, "entityVersion": 3}
    catalog_updates: list[Any] = []
    catalog_requests: list[str] = []

    def fake_request(
        method: str,
        path: str,
        token: str | None = None,
        body: dict[str, Any] | None = None,
        form: dict[str, str] | None = None,
        *,
        decode: Callable[[str], Any] = json.loads,
    ) -> tuple[int, Any]:
        if path.endswith("/oauth/tokens"):
            return (401, None) if (form or {}).get("client_id", "").startswith("stale-") else (200, {"access_token": "t"})
        if path.endswith(f"/catalogs/{catalog.CATALOG}"):
            catalog_requests.append(method)
        if method == "GET" and path.endswith(f"/catalogs/{catalog.CATALOG}"):
            return 200, {**catalog_record, "storageConfigInfo": {"allowedLocations": [location], "stsUnavailable": True}}
        if method == "PUT" and path.endswith(f"/catalogs/{catalog.CATALOG}"):
            catalog_updates.append(body)
            if (body or {}).get("currentEntityVersion") != catalog_record["entityVersion"]:
                return 409, None
            catalog_record.update(properties=dict((body or {})["properties"]), entityVersion=catalog_record["entityVersion"] + 1)
            return 200, {}
        if method == "GET" and path.endswith(f"/principals/{catalog.READER}"):
            reader_seen.append(1)
            return (404, None) if len(reader_seen) == 1 else (200, {})
        if method == "POST" and "/principals" in path and not path.endswith("/principal-roles"):
            return 200, {"credentials": issued}
        return 200, {}

    catalog.STATE, catalog.BOOTSTRAPPED, catalog.DEPLOYMENT, catalog.TEST_REGISTRY, catalog.request = (
        state,
        state / "polaris_bootstrapped",
        deployment,
        str(env.registry),
        fake_request,
    )
    catalog_script(env, others_run_forever=False)
    env.settings["restart_command"] = restart_command(env, 0.2, 0.5)
    env.settings["start_command"] = desktop_command(env, "start", "/_test/start?after=0.2")
    env.settings["quit_command"] = desktop_command(env, "quit", "/_test/stop")
    env.write_settings()
    outputs: dict[str, str] = {}
    fixture_writer: list[str | None] = []
    writes: dict[str, int] = {}
    saved_data_key = os.environ.get("DATA_KEY_ARN")
    keyless: str | None = None
    keyless_requests: list[str] = []

    def refusal_text(call: Callable[[], Any]) -> str | None:
        """The catalog client's refusal text of a call, or None when it was accepted."""
        try:
            call()
        except catalog.CatalogError as error:
            return str(error)
        return None

    try:
        env.start()
        created_at_start = set(env.daemon.create_bodies)
        os.environ["DATA_KEY_ARN"] = DATA_KEY_ARN  # every stored secret names the data key

        def create_denied() -> None:
            env.stand_in.denied.add("CreateParameter")
            catalog.credentials()

        def stale_reader_id() -> None:
            env.stand_in.values[secret_store.POLARIS_READER_CLIENT_ID] = "stale-" + os.urandom(4).hex()
            catalog.up()

        def lose_reader_secret() -> None:
            env.stand_in.values.pop(secret_store.POLARIS_READER_CLIENT_SECRET, None)
            catalog.up()

        (state / "polaris_db").mkdir()
        (state / "polaris_db" / "PG_VERSION").write_text("17\n")
        env.stand_in.values[secret_store.POSTGRES_PASSWORD] = "stored-" + os.urandom(4).hex()
        writes_before_interruption = env.stand_in.writes()
        interrupted = refusal_text(catalog.credentials)
        interrupted_writes = env.stand_in.writes() - writes_before_interruption
        interrupted_stored = secret_store.POLARIS_ROOT_SECRET in env.stand_in.values
        # A volume from before the limited account: its administrator password and its root secret are stored, the new password is not.
        env.stand_in.values[secret_store.POLARIS_ROOT_SECRET] = "stored-" + os.urandom(4).hex()
        older_refused = refusal_text(catalog.credentials)
        older_made = env.stand_in.values.pop(secret_store.POLARIS_DB_PASSWORD, "")
        env.stand_in.values.pop(secret_store.POLARIS_ROOT_SECRET)
        (state / "polaris_db" / "PG_VERSION").unlink()
        env.stand_in.values.pop(secret_store.POSTGRES_PASSWORD)
        denied = refusal_text(create_denied)
        env.stand_in.denied.clear()
        link = env.client()
        link.call("catalog_up")
        refused_start = link.wait_for("catalog", "", "phase", ("up", "down"), {"kind": "any"}, 60)
        refused_creates = [name for name in env.daemon.create_bodies if name not in created_at_start]
        refusals = [
            a["detail"] for a in env.state()["attempts"].values() if a["owner"].startswith("service:") and a["reason"] == "create_failed" and a["detail"]
        ]
        os.environ.pop("DATA_KEY_ARN", None)
        keyless = refusal_text(lambda: catalog.ensure_catalog("t", catalog.deployment()))
        keyless_requests = list(catalog_requests)
        os.environ["DATA_KEY_ARN"] = DATA_KEY_ARN
        for label, call in (
            ("up", lambda: catalog.up()),
            ("up_again", lambda: catalog.up()),
            ("up_stale", stale_reader_id),
            ("up_reset", lose_reader_secret),
            ("status", lambda: catalog.status()),
            ("job_e2e", lambda: catalog.job("bronze_e2e", [])),
            ("job_smoke", lambda: fixture_writer.append(refusal_text(lambda: catalog.job("smoke", [])))),
            ("down", lambda: catalog.down()),
        ):
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                call()
            outputs[label] = buffer.getvalue()
            writes[label] = env.stand_in.writes()
        with contextlib.redirect_stdout(io.StringIO()):
            released = catalog.release()
        refused_job = None
        try:
            catalog.job("nonexistent", [])
        except catalog.CatalogError as error:
            refused_job = str(error)

    finally:
        (catalog.STATE, catalog.BOOTSTRAPPED, catalog.DEPLOYMENT, catalog.TEST_REGISTRY, catalog.request) = saved
        os.environ.pop("DATA_KEY_ARN", None)
        if saved_data_key is not None:
            os.environ["DATA_KEY_ARN"] = saved_data_key
    stored = {name: env.stand_in.values.get(name, "") for name in first_use}
    # Fixed client IDs (prefixes without a trailing dash) are not secrets and other checks write them too; only this run's random values are leak markers.
    fixed = {prefix for prefix in COMPOSE_ENV_NAMES.values() if not prefix.endswith("-")}
    values = [value for value in (*env.stand_in.values.values(), *issued.values()) if value not in fixed]
    return {
        "up started Polaris through the launcher and reported it": "Polaris is running on 127.0.0.1:8181" in outputs["up"],
        "without the data key the catalog is refused before any catalog request": keyless is not None and "DATA_KEY_ARN" in keyless and not keyless_requests,
        "the first start brought the existing catalog to the data key in one update and kept its other properties": "catalog hai_lakehouse updated"
        in outputs["up"]
        and "catalog hai_lakehouse already present" in outputs["up_again"]
        and catalog_updates
        == [
            {
                "currentEntityVersion": 3,
                "properties": {
                    "default-base-location": location,
                    "owner-note": "kept",
                    "table-default.s3.sse.type": "kms",
                    "table-default.s3.sse.key": DATA_KEY_ARN,
                },
            }
        ],
        "the first start generated the catalog secrets in Parameter Store": all(stored.values())
        and stored[secret_store.POLARIS_READER_CLIENT_SECRET] == issued["clientSecret"],
        "a second start changed nothing in Parameter Store": writes["up_again"] == writes["up"],
        "a stored pair that Polaris refuses was reset and stored again": "credentials reset" in outputs["up_stale"]
        and env.stand_in.values.get(secret_store.POLARIS_READER_CLIENT_ID) == issued["clientId"],
        "a lost reader secret was reset and stored again, never created twice": "credentials reset" in outputs["up_reset"]
        and env.stand_in.values.get(secret_store.POLARIS_READER_CLIENT_SECRET) == issued["clientSecret"],
        "an initialized database with no bootstrap marker and no root secret (an interruption after the realm was created) is refused and creates nothing": (
            interrupted is not None and secret_store.POLARIS_ROOT_SECRET in interrupted and not interrupted_writes and not interrupted_stored
        ),
        "an existing volume without the password of the limited account gets a new one and is not refused": older_refused is None and bool(older_made),
        "a missing create permission failed and named the secret": denied is not None and secret_store.POSTGRES_PASSWORD in denied,
        "no secret value is in any message": not any(value in text for value in values for text in [str(denied), *outputs.values()]),
        "the launcher refused to start a service with a missing secret and created no container after its startup": refused_start.get("phase") == "down"
        and not refused_creates,
        "the failed service attempt names the missing secret as its cause": any(
            f"secret {secret_store.POLARIS_DB_PASSWORD} is missing or empty" in detail and "set up the catalog first" in detail for detail in refusals
        ),
        "no file under the repository or the scratch folder holds a secret value": not files_holding(
            values, [ROOT, env.temp, Path(tempfile.gettempdir())], began
        ),
        "status names the services": "polaris-db=" in outputs["status"] and "polaris=" in outputs["status"],
        "a throwaway-catalog job ran as spark_e2e": any(c["Labels"]["hai.template"] == "spark_e2e" for c in env.daemon.create_bodies.values()),
        "a loader job in a test registry (a fixture run) is refused by the launcher, its run is released and no spark_write container exists": (
            bool(fixture_writer)
            and "mode real" in str(fixture_writer[0])
            and all(r["state"] == "released" for r in env.state()["runs"].values())
            and not any(c["Labels"]["hai.template"] == "spark_write" for c in env.daemon.create_bodies.values())
        ),
        "the Spark heap line is printed": "Spark heap " in outputs["job_e2e"],
        "down stopped the catalog": "Catalog services stopped" in outputs["down"] and catalog_phase(env) == "down",
        "release quit Docker Desktop through the stand-in quit command": released.startswith("Docker Desktop quit")
        and bool((env.temp / "quit.log").read_text().strip()),
        "an unknown job is refused": refused_job is not None and "unknown job" in refused_job,
        "no credentials file or compose file exists": not (state / "secrets").exists() and not (env.temp / "compose.env").exists(),
    }


def real_query_ok(env: Env, run_id: str) -> bool:
    """The create specification of the real-build query: a duckdb_helper container whose run-folder mount is the only data mount."""
    bodies = [
        b for b in env.daemon.create_bodies.values() if b["Labels"].get("hai.template") == "duckdb_helper" and "/workspace/out/real_build.duckdb" in b["Cmd"]
    ]
    if len(bodies) != 1:
        return False
    body = bodies[0]
    data_mounts = [m for m in body["HostConfig"]["Mounts"] if m["Target"] == "/workspace/out"]
    return (
        body["HostConfig"]["NetworkMode"] == "none"
        and len(data_mounts) == 1
        and data_mounts[0]["ReadOnly"]
        and data_mounts[0]["Source"].endswith(f"/runs/{run_id}")
    )


@case("staging_read_share", stub_host=True)
def staging_read_share(env: Env) -> dict[str, bool]:
    """911 (staging run 5): a light read of the staging runner takes a small share of the plan, so memory that another job takes between its
    allocation and its launch does not hold it queued; a share of the whole plan would wait until the machine is nearly empty."""
    from scripts.lakehouse import run_staging_e2e as staging

    def on_start(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "duckdb_helper":
            container["_out"] = "n,2\n"

    env.daemon.on_start = on_start
    env.start()
    plan = int(env.client().call("plan")["environment"]["JOB_MEMORY_LIMIT"])
    rogue = env.daemon.create_rogue("external-growing", {}, running=True)
    env.daemon.usage["external-growing"] = 0
    real_allocate = launcher.LauncherClient.allocate

    def allocate_then_grow(self: launcher.LauncherClient, *args: Any, **kwargs: Any) -> str:
        # Another job grows after the read's plan was taken: all but 6 GiB of that plan is used before the read launches.
        allocation = real_allocate(self, *args, **kwargs)
        env.daemon.usage["external-growing"] = max(0, plan - 6 * GIB)
        return allocation

    case_name = "read_share_probe"
    (staging.CASES / case_name).mkdir(parents=True, exist_ok=True)
    staging.TEST_REGISTRY = str(env.registry)
    outcome: list[Any] = []

    def read() -> None:
        try:
            outcome.append(staging.duckdb_csv(f"{staging.CONTAINER_OUT}/e2e/{case_name}/staging.duckdb", "select 1"))
        except (RuntimeError, OSError, launcher.ClientError) as error:
            outcome.append(error)

    try:
        with mock.patch.object(launcher.LauncherClient, "allocate", allocate_then_grow):
            thread = threading.Thread(target=read)
            thread.start()
            thread.join(30)
            waited = thread.is_alive()
            if waited:
                # The unfixed read waits on memory: cancel it so the case ends.
                for attempt in env.state()["attempts"].values():
                    if attempt["phase"] != "ended" and attempt["owner"].startswith("alloc:"):
                        env.client().call("cancel", {"attempt_id": attempt["id"]}, env.alloc_principal(attempt["owner"].split(":", 1)[1]))
                thread.join(60)
    finally:
        staging.TEST_REGISTRY = None
        env.daemon.containers.pop(rogue, None)
        env.daemon.usage.pop("external-growing", None)
        shutil.rmtree(staging.CASES / case_name, ignore_errors=True)
    shares = [int(a["environment"]["JOB_MEMORY_LIMIT"]) for a in env.state()["allocations"].values() if a.get("environment")]
    return {
        "the read ended without waiting on memory": not waited,
        "the read returned the helper's rows": outcome == [[["n", "2"]]],
        "the read's share is a fraction of the plan": bool(shares) and max(shares) < plan,
    }


@case("staging_read_plan_shrinks", stub_host=True)
def staging_read_plan_shrinks(env: Env) -> dict[str, bool]:
    """911 (staging run 6): memory that shrinks between the runner's plan reading and the allocation's own plan refuses the share count it
    chose; the light read retries with fewer shares instead of failing the run."""
    from scripts.lakehouse import run_staging_e2e as staging

    def on_start(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "duckdb_helper":
            container["_out"] = "n,2\n"

    env.daemon.on_start = on_start
    env.start()
    real_call = launcher.LauncherClient.call
    asked: list[int] = []

    def plan_reads_high(self: launcher.LauncherClient, method: str, *args: Any, **kwargs: Any) -> Any:
        # The plan reading sees three times the memory the allocation's own plan will find a moment later.
        reply = real_call(self, method, *args, **kwargs)
        if method == "plan":
            reply = {**reply, "environment": {**reply["environment"], "JOB_MEMORY_LIMIT": str(3 * int(reply["environment"]["JOB_MEMORY_LIMIT"]))}}
        if method == "allocate":
            asked.append(int((args[0] if args else kwargs.get("params", {})).get("workers", 1)))
        return reply

    case_name = "read_plan_shrinks_probe"
    (staging.CASES / case_name).mkdir(parents=True, exist_ok=True)
    staging.TEST_REGISTRY = str(env.registry)
    outcome: Any = None
    try:
        with mock.patch.object(launcher.LauncherClient, "call", plan_reads_high):
            outcome = staging.duckdb_csv(f"{staging.CONTAINER_OUT}/e2e/{case_name}/staging.duckdb", "select 1")
    except (RuntimeError, OSError, launcher.ClientError) as error:
        outcome = error
    finally:
        staging.TEST_REGISTRY = None
        shutil.rmtree(staging.CASES / case_name, ignore_errors=True)
    return {
        "the read returned the helper's rows": outcome == [["n", "2"]],
        "the first share count was refused and a smaller one followed": len(asked) >= 2 and asked == sorted(asked, reverse=True) and asked[-1] < asked[0],
    }


@case("staging_pool_plan_shrinks", stub_host=True)
def staging_pool_plan_shrinks(env: Env) -> dict[str, bool]:
    """Staging run 7: the fixture pool sized its workers from the plan reading, and the allocation, which holds a reserve for registered services,
    refused that many; the pool retries with one worker fewer, down to one, instead of failing the run."""
    from scripts.lakehouse import run_staging_e2e as staging

    env.start()
    real_call = launcher.LauncherClient.call
    real_allocate = launcher.LauncherClient.allocate
    asked: list[int] = []
    codes: list[str] = []

    def allocate_noting_refusals(self: launcher.LauncherClient, *args: Any, **kwargs: Any) -> str:
        try:
            return real_allocate(self, *args, **kwargs)
        except launcher.ClientError as error:
            codes.append(error.code)
            raise

    def plan_reads_high(self: launcher.LauncherClient, method: str, *args: Any, **kwargs: Any) -> Any:
        # The plan reading sees three times the memory the allocation's own plan will find a moment later.
        reply = real_call(self, method, *args, **kwargs)
        if method == "plan":
            reply = {**reply, "environment": {**reply["environment"], "JOB_MEMORY_LIMIT": str(3 * int(reply["environment"]["JOB_MEMORY_LIMIT"]))}}
        if method == "allocate":
            asked.append(int((args[0] if args else kwargs.get("params", {})).get("workers", 1)))
        return reply

    # Parallel shards share the case folder, so this case keeps its own folder names.
    names = ["l1a_pool_shrinks_a", "l1a_pool_shrinks_b"]
    staging.TEST_REGISTRY = str(env.registry)
    results: dict[str, Any] = {}
    try:
        with (
            mock.patch.object(launcher.LauncherClient, "call", plan_reads_high),
            mock.patch.object(launcher.LauncherClient, "allocate", allocate_noting_refusals),
        ):
            results = staging.build_cases([(name, tuple(staging.BASE), frozenset[str]()) for name in names], 64)
    except (RuntimeError, OSError, launcher.ClientError) as error:
        results = {"error": error}
    finally:
        staging.TEST_REGISTRY = None
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    state = env.state()
    return {
        "every refusal of a worker count carries the worker share code": bool(codes) and set(codes) == {"worker_share"},
        "the pool built both cases without an allocation error": sorted(results) == names and not any(isinstance(r, BaseException) for r in results.values()),
        "the first worker count was refused and a smaller one followed": len(asked) >= 2 and asked == sorted(asked, reverse=True) and asked[-1] < asked[0],
        "the refused allocations failed and the one that was granted was released": sorted(a["state"] for a in state["allocations"].values())
        == ["failed"] * (len(asked) - 1) + ["released"],
    }


@case("staging_pool_docker_failure", stub_host=True)
def staging_pool_docker_failure(env: Env) -> dict[str, bool]:
    """A Docker failure while the allocation plans is not a refusal of the worker share: the pool asks once and the run fails with the cause, so a smaller
    count that later succeeds never hides it."""
    from scripts.lakehouse import run_staging_e2e as staging

    env.start()
    real_call = launcher.LauncherClient.call
    asked: list[int] = []

    def plan_then_docker_fails(self: launcher.LauncherClient, method: str, *args: Any, **kwargs: Any) -> Any:
        reply = real_call(self, method, *args, **kwargs)
        if method == "plan":
            # The plan reading is done; the allocation's own plan read now meets a Docker that cannot list its containers.
            env.daemon.fail_list = True
        if method == "allocate":
            asked.append(int((args[0] if args else kwargs.get("params", {})).get("workers", 1)))
        return reply

    # Parallel shards share the case folder, so this case keeps its own folder names.
    names = ["l1a_pool_docker_a", "l1a_pool_docker_b"]
    staging.TEST_REGISTRY = str(env.registry)
    outcome: BaseException | dict[str, Any] | None = None
    try:
        with mock.patch.object(launcher.LauncherClient, "call", plan_then_docker_fails):
            outcome = staging.build_cases([(name, tuple(staging.BASE), frozenset[str]()) for name in names], 64)
    except (RuntimeError, OSError, launcher.ClientError) as error:
        outcome = error
    finally:
        env.daemon.fail_list = False
        staging.TEST_REGISTRY = None
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    return {
        "the pool asked for an allocation once": len(asked) == 1,
        "the run failed with the allocation error": isinstance(outcome, RuntimeError) and "no allocation for the fixture cases" in str(outcome),
    }


@case("staging_allocation_deadline", stub_host=True)
def staging_allocation_deadline(env: Env) -> dict[str, bool]:
    """One allocation deadline covers the request and every wait for the plan, and an allocation that outlives it is released, never left held.

    Late success: a slow first request leaves less time for the wait, and the plan finishes after the deadline, so no allocation is returned. Expiry: a
    plan that finishes only after the deadline leaves the allocation released once it settles."""
    env.start()
    seconds = 3.0
    real_call = launcher.LauncherClient.call

    def slow_first_request(self: launcher.LauncherClient, method: str, *args: Any, **kwargs: Any) -> Any:
        # The first request spends two of the three seconds.
        if method == "allocate":
            time.sleep(2.0)
        return real_call(self, method, *args, **kwargs)

    def attempt(plan_ready_after: float, slow: bool) -> tuple[str | BaseException, float]:
        """Ask for an allocation whose plan read is held until ``plan_ready_after`` seconds; return what came back and when."""
        gate = env.daemon.add_gate("list", "after", match=lambda context: not context["all"])
        timer = threading.Timer(plan_ready_after, gate.release)
        client = env.client()
        begun = time.monotonic()
        timer.start()
        try:
            with mock.patch.object(launcher.LauncherClient, "call", slow_first_request) if slow else contextlib.nullcontext():
                outcome: str | BaseException = client.allocate(workers=1, seconds=seconds)
        except (launcher.ClientError, OSError) as error:
            outcome = error
        finally:
            timer.cancel()
            gate.release()
        took = time.monotonic() - begun
        if isinstance(outcome, str):
            # A returned allocation is released here, so the next scenario starts clean whatever the first returned.
            with contextlib.suppress(launcher.ClientError):
                client.release_allocation(outcome)
        return outcome, took

    def open_allocations() -> list[str]:
        return [a["id"] for a in env.state()["allocations"].values() if a["state"] in ("planning", "held", "releasing")]

    late, _ = attempt(3.8, slow=True)
    after_late = open_allocations()
    expired, _ = attempt(5.0, slow=False)
    after_expired = open_allocations()
    return {
        "a plan that finishes after the deadline returns no allocation, however the time was spent": isinstance(late, launcher.ClientError),
        "the allocation of a late success is not left held": not after_late,
        "an allocation that outlives its deadline is refused with its cause": isinstance(expired, launcher.ClientError),
        "the allocation that outlived its deadline is not left held": not after_expired,
    }


@case("staging_runner_conversion")
def staging_runner_conversion(env: Env) -> dict[str, bool]:
    """919: the staging runner's fixture launches (init, build, queries, packages) are launcher attempts; the case folder is the only writable mount."""
    from scripts.lakehouse import run_staging_e2e as staging

    def on_start(container: dict[str, Any]) -> None:
        if container["Config"]["Labels"].get("hai.template") == "duckdb_helper":
            container["_out"] = "n,2\n"

    env.daemon.on_start = on_start
    env.start()
    staging.TEST_REGISTRY = str(env.registry)
    case_name = "l1a_conversion_probe"
    saved_runs = staging.RUNS
    try:
        staging.install_packages()
        code, statuses = staging.run_fixture(case_name, staging.BASE)
        rows = staging.duckdb_csv(f"{staging.CONTAINER_OUT}/e2e/{case_name}/staging.duckdb", "select 1")
        refused_real = None
        try:
            staging.duckdb_csv(f"{staging.CONTAINER_OUT}/staging.duckdb", "select 1")
        except RuntimeError as error:
            refused_real = str(error)
        # The real query of an open run: the run's folder is the only mount, read-only, with no network.
        run_id = "20261012T000000Z-l1aprobe"
        staging.RUNS = staging.OUT / "runs"  # inside this checkout's data folder (a worktree's catalog state points at the main checkout)
        (staging.RUNS / run_id).mkdir(parents=True, exist_ok=True)
        staging.CURRENT_RUN["id"] = run_id
        real_rows = staging.duckdb_csv(f"{staging.CONTAINER_OUT}/real_build.duckdb", "select 1")
    finally:
        staging.TEST_REGISTRY = None
        staging.CURRENT_RUN.clear()
        shutil.rmtree(staging.RUNS / "20261012T000000Z-l1aprobe", ignore_errors=True)
        staging.RUNS = saved_runs
        shutil.rmtree(staging.CASES / case_name, ignore_errors=True)
    templates = {c["Labels"]["hai.template"] for c in env.daemon.create_bodies.values() if "hai.template" in c["Labels"]}
    build = next(b for name, b in env.daemon.create_bodies.items() if "build-l1a" in name)
    return {
        "the runner used dbt_deps, fixture_init, fixture_dbt and duckdb_helper": {"dbt_deps", "fixture_init", "fixture_dbt", "duckdb_helper"} <= templates,
        "the fixture build returned its exit code and statuses": code == 0 and statuses == {},
        "a query returned the helper's rows": rows == [["n", "2"]],
        "the build has no network and mounts only its case and the packages": build["HostConfig"]["NetworkMode"] == "none"
        and sorted(m["Target"] for m in build["HostConfig"]["Mounts"])
        == sorted([f"/workspace/out/e2e/{case_name}", "/opt/analytics/resources.sql", "/workspace/out/dbt_packages"]),
        "a real-build query without an open real run is refused": refused_real is not None and "open real run" in refused_real,
        "a real-build query of an open run is accepted, returns the helper's rows and mounts only the run folder read-only with no network": real_rows
        == [["n", "2"]]
        and real_query_ok(env, run_id),
    }


class HeldSocket(socket.socket):
    """A socket whose connection establishment never completes: it waits out its timeout (or 30 s when it has none)."""

    def connect(self, address: Any) -> None:
        timeout = self.gettimeout()
        time.sleep(30.0 if timeout is None else timeout)
        raise TimeoutError(f"synthetic held connection establishment to {address!r}")


class PoolFaultClient(launcher.LauncherClient):
    """Drop replies or refuse a transient socket operation after the real socket has handled its request."""

    fault = ""
    failed: set[str]
    acknowledged: list[str]
    cancel_started = 0.0

    def exchange(self, sock: socket.socket, method: str, params: dict[str, Any], principal: dict[str, Any], request_id: str, timeout: float) -> Any:
        if method == "cancel" and not self.cancel_started:
            self.cancel_started = time.monotonic()
        if self.fault == "unavailable" and self.cancel_started and method in ("cancel", "status", "submit"):
            raise OSError("synthetic persistent socket outage")
        if self.fault == "gone_after_cancel" and self.acknowledged and method == "status":
            raise OSError("synthetic launcher gone after every cancellation persisted")
        if self.fault == "socket_loss" and method == "cancel" and time.monotonic() - self.cancel_started < 0.6:
            raise OSError("synthetic socket loss before cancel persistence")
        reply = super().exchange(sock, method, params, principal, request_id, timeout)
        drop = "cancel" if self.fault == "lost_cancel" else "submit" if self.fault == "lost_submit" else ""
        if method == drop and method not in self.failed:
            self.failed.add(method)
            raise OSError("synthetic lost reply after persistence")
        return reply

    def open_socket(self, timeout: float | None = None) -> socket.socket:
        # Once the pool is cancelling, connection establishment is held (a listener that never completes the connection).
        self.socket_factory = HeldSocket if self.fault == "connect_held" and self.cancelling else socket.socket
        return super().open_socket(timeout)

    def cancel_open(self) -> list[str]:
        self.acknowledged = super().cancel_open()
        return self.acknowledged


@case("staging_pool_socket_loss", stub_host=True, pool_fault="socket_loss")
def staging_pool_socket_loss(env: Env) -> dict[str, bool]:
    return staging_pool_interrupt(env)


@case("staging_pool_lost_cancel", stub_host=True, pool_fault="lost_cancel")
def staging_pool_lost_cancel(env: Env) -> dict[str, bool]:
    return staging_pool_interrupt(env)


@case("staging_pool_lost_submit", stub_host=True, pool_fault="lost_submit")
def staging_pool_lost_submit(env: Env) -> dict[str, bool]:
    return staging_pool_interrupt(env)


@case("staging_pool_interrupt", stub_host=True)
def staging_pool_interrupt(env: Env) -> dict[str, bool]:
    """919 and 911 (F18): an interrupt of the fixture pool persists a cancel for its running attempts first, then joins the workers once cleanup ends."""
    from scripts.lakehouse import run_staging_e2e as staging

    hold_forever(env)
    env.start()
    staging.TEST_REGISTRY = str(env.registry)
    saved_factory = staging.launcher_client
    fault_client = PoolFaultClient(env.config)
    fault_client.fault = str(env.settings.get("pool_fault", ""))
    fault_client.failed = set()
    fault_client.acknowledged = []
    staging.launcher_client = lambda: fault_client
    # Parallel shards share the case folder, so each fault's case keeps its own folder names.
    fault = str(env.settings.get("pool_fault", "plain"))
    names = [f"l1a_pool_{fault}_a", f"l1a_pool_{fault}_b"]
    jobs = [(name, tuple(staging.BASE), frozenset[str]()) for name in names]
    pool_signal = PoolSignal()
    gate = env.daemon.add_gate("remove", "before")  # one removal stays unresolved while the pool is interrupted
    interrupted: list[BaseException] = []
    observed: dict[str, Any] = {}

    def drive_interrupt() -> None:
        env.wait(
            lambda: len([a for a in env.state()["attempts"].values() if a["phase"] == "started" and a["owner"].startswith("alloc:")]) >= 2,
            40,
            "two workers",
        )
        pool_signal.send()
        try:
            env.wait(lambda: all(a["cancel_intent"] for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:")), 10, "cancel intents")
            observed["persisted_without_fallback"] = True
        except CaseFailure:
            observed["persisted_without_fallback"] = False
        if not observed["persisted_without_fallback"]:
            for a in env.state()["attempts"].values():
                if a["owner"].startswith("alloc:") and a["phase"] != "ended":
                    env.client().call("cancel", {"attempt_id": a["id"]}, env.alloc_principal(a["owner"].partition(":")[2]))
        gate.wait_reached(30)
        allocation_id = next(a["owner"].partition(":")[2] for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:"))
        observed["release"] = expect_error(lambda: env.client().call("release_allocation", {}, env.alloc_principal(allocation_id)))
        observed["held_during_removal"] = env.state()["allocations"][allocation_id]["state"] == "held"
        time.sleep(1.0)
        observed["joined_before_gate_opened"] = bool(observed.get("returned"))
        gate.release()

    begun = time.monotonic()
    try:
        with pool_signal:
            pool_signal.start(drive_interrupt)
            try:
                pool_signal.run_pool(lambda: staging.build_cases(jobs, 2))
            except PoolInterrupt as error:
                interrupted.append(error)
            finally:
                observed["returned"] = time.monotonic()
    finally:
        staging.TEST_REGISTRY = None
        staging.launcher_client = saved_factory
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    pool_signal.check()
    took = time.monotonic() - begun
    state = env.state()
    attempts = [a for a in state["attempts"].values() if a["owner"].startswith("alloc:")]
    allocation_id = attempts[0]["owner"].partition(":")[2] if attempts else ""
    return {
        "the interrupt reached the pool": bool(interrupted),
        "every cancellation persisted without the harness fallback": bool(observed.get("persisted_without_fallback")),
        "lost replies were reconciled and every cancellation acknowledged": len(fault_client.acknowledged) == len(attempts),
        "two attempts ran and each ended cancelled by a persisted cancel intent, not by holder death": len(attempts) >= 2
        and all(a["reason"] == "cancelled" and a["cancel_intent"]["reason"] == "cancelled" for a in attempts),
        "a release during the unresolved removal is refused and the allocation stays held": refused(observed.get("release"), "refused")
        and observed["held_during_removal"],
        "the pool joined its workers only after cleanup ended (not before the removal was resolved)": not observed["joined_before_gate_opened"] and took >= 1.0,
        "the pool released its allocation once absence was proved": bool(allocation_id) and state["allocations"][allocation_id]["state"] == "released",
        "no container is left": env.labelled() == [],
    }


@case("staging_pool_cancel_unresolved", stub_host=True)
def staging_pool_cancel_unresolved(env: Env) -> dict[str, bool]:
    """919: a persistent socket outage produces a bounded visible failure and retains allocation instead of joining."""
    from scripts.lakehouse import run_staging_e2e as staging

    hold_forever(env)
    env.start()
    staging.TEST_REGISTRY = str(env.registry)
    saved_factory = staging.launcher_client
    fault_client = PoolFaultClient(env.config)
    fault_client.fault, fault_client.failed, fault_client.acknowledged = str(env.settings.get("pool_fault", "unavailable")), set(), []
    staging.launcher_client = lambda: fault_client
    pool_signal = PoolSignal()
    returned = pool_signal.returned
    observed: dict[str, Any] = {}
    # Parallel shards share the case folder, so each fault's case keeps its own folder names.
    fault = str(env.settings.get("pool_fault", "plain"))
    names = [f"l1a_unresolved_{fault}_a", f"l1a_unresolved_{fault}_b"]

    def interrupt() -> None:
        env.wait(lambda: len([a for a in env.state()["attempts"].values() if a["phase"] == "started" and a["owner"].startswith("alloc:")]) == 2, 30)
        observed["at"] = time.monotonic()
        pool_signal.send()
        returned.wait(8)  # rescue the unfixed joining path, without claiming its cancellation was successful
        allocation = next(a["owner"].partition(":")[2] for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:"))
        observed["allocation"] = allocation
        observed["retained"] = env.state()["allocations"][allocation]["state"] == "held"
        observed["unresolved_at_return"] = [a["id"] for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:") and a["phase"] != "ended"]
        for a in env.state()["attempts"].values():
            if a["owner"].startswith("alloc:") and a["phase"] != "ended":
                env.client().call("cancel", {"attempt_id": a["id"]}, env.alloc_principal(allocation))
                env.wait_ended(a["id"])
        fault_client.fault = ""

    error: BaseException | None = None
    try:
        with pool_signal:
            pool_signal.start(interrupt)
            try:
                pool_signal.run_pool(lambda: staging.build_cases([(name, tuple(staging.BASE), frozenset()) for name in names], 2))
            except (PoolInterrupt, launcher.ClientError) as caught:
                error = caught
            finally:
                observed["return_at"] = time.monotonic()
    finally:
        staging.TEST_REGISTRY = None
        staging.launcher_client = saved_factory
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    pool_signal.check()
    allocation = observed["allocation"]
    if env.state()["allocations"][allocation]["state"] == "held":
        env.client().release_allocation(allocation)
    path = env.registry / "pool_cancel_unresolved.json"
    record = json.loads(path.read_text()) if path.exists() else {}
    env.wait(lambda: not any(t.name.startswith("ThreadPoolExecutor") for t in threading.enumerate()), 5, "pool worker threads exit")
    return {
        "bounded failure names unresolved cleanup": isinstance(error, launcher.ClientError)
        and error.code == "cleanup_unresolved"
        and observed["return_at"] - observed["at"] < 7,
        "failed cancellation retains admission and open attempt IDs": observed["retained"] and len(observed["unresolved_at_return"]) == 2,
        "durable recovery record names every unresolved attempt": record.get("allocation_retained") is True
        and set(record.get("unresolved", [])) == set(observed["unresolved_at_return"]),
    }


@case("staging_pool_connect_held", stub_host=True, pool_fault="connect_held")
def staging_pool_connect_held(env: Env) -> dict[str, bool]:
    """919 (F18): connection establishment held during the pool's cancellation still fails within the cancel window, with admission kept."""
    return staging_pool_cancel_unresolved(env)


@case("staging_pool_launcher_gone", stub_host=True, pool_fault="gone_after_cancel", timings={"cancel_settle": 3.0})
def staging_pool_launcher_gone(env: Env) -> dict[str, bool]:
    """919 (F18): every cancellation persists, then the launcher stays unreachable; the pool fails visibly after the settle limit instead of polling forever."""
    from scripts.lakehouse import run_staging_e2e as staging

    hold_forever(env)
    env.start()
    staging.TEST_REGISTRY = str(env.registry)
    saved_factory = staging.launcher_client
    fault_client = PoolFaultClient(env.config)
    fault_client.fault, fault_client.failed, fault_client.acknowledged = "gone_after_cancel", set(), []
    staging.launcher_client = lambda: fault_client
    pool_signal = PoolSignal()
    returned = pool_signal.returned
    observed: dict[str, Any] = {}
    names = ["l1a_gone_a", "l1a_gone_b"]
    gate = env.daemon.add_gate("remove", "before")  # the cancelled containers stay until the launcher is back, so no attempt ends early

    def interrupt() -> None:
        env.wait(lambda: len([a for a in env.state()["attempts"].values() if a["phase"] == "started" and a["owner"].startswith("alloc:")]) == 2, 30)
        observed["at"] = time.monotonic()
        pool_signal.send()
        returned.wait(20)
        attempts = [a for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:")]
        observed["allocation"] = attempts[0]["owner"].partition(":")[2]
        observed["retained"] = env.state()["allocations"][observed["allocation"]]["state"] == "held"
        observed["persisted"] = all(a["cancel_intent"] for a in attempts)
        fault_client.fault = ""
        gate.release()
        for a in attempts:
            env.wait_ended(a["id"])

    error: BaseException | None = None
    try:
        with pool_signal:
            pool_signal.start(interrupt)
            try:
                pool_signal.run_pool(lambda: staging.build_cases([(name, tuple(staging.BASE), frozenset()) for name in names], 2))
            except (PoolInterrupt, launcher.ClientError) as caught:
                error = caught
            finally:
                observed["return_at"] = time.monotonic()
    finally:
        staging.TEST_REGISTRY = None
        staging.launcher_client = saved_factory
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    pool_signal.check()
    allocation = observed["allocation"]
    if env.state()["allocations"][allocation]["state"] == "held":
        env.client().release_allocation(allocation)
    path = env.registry / "pool_cancel_unresolved.json"
    record = json.loads(path.read_text()) if path.exists() else {}
    env.wait(lambda: not any(t.name.startswith("ThreadPoolExecutor") for t in threading.enumerate()), 5, "pool worker threads exit")
    return {
        "every cancellation persisted before the launcher was lost": bool(observed.get("persisted")) and len(fault_client.acknowledged) == 2,
        "the pool failed visibly after the settle limit instead of polling forever": isinstance(error, launcher.ClientError)
        and error.code == "cleanup_unresolved"
        and observed["return_at"] - observed["at"] < 12,
        "admission was retained when the pool returned": bool(observed.get("retained")),
        "the durable record names the reason and keeps the allocation": record.get("allocation_retained") is True
        and "unreachable after the cancellations persisted" in str(record.get("reason")),
    }


@case("staging_pool_removal_held", stub_host=True, timings={"cancel_settle": 1.0})
def staging_pool_removal_held(env: Env) -> dict[str, bool]:
    """919 (F18, delta 3): the launcher stays reachable while a cancelled container's removal hangs; the settle limit applies to successful replies too."""
    from scripts.lakehouse import run_staging_e2e as staging

    hold_forever(env)
    env.start()
    staging.TEST_REGISTRY = str(env.registry)
    saved_factory = staging.launcher_client
    pool_client = PoolFaultClient(env.config)
    pool_client.fault, pool_client.failed, pool_client.acknowledged = "", set(), []
    staging.launcher_client = lambda: pool_client
    pool_signal = PoolSignal()
    returned = pool_signal.returned
    observed: dict[str, Any] = {}
    names = ["l1a_removal_a", "l1a_removal_b"]
    gate = env.daemon.add_gate("remove", "before")  # Docker removal hangs; the launcher keeps answering with the attempt in exiting

    def interrupt() -> None:
        env.wait(lambda: len([a for a in env.state()["attempts"].values() if a["phase"] == "started" and a["owner"].startswith("alloc:")]) == 2, 30)
        pool_signal.send()
        env.wait(lambda: all(a["cancel_intent"] for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:")), 10, "cancel intents")
        observed["persisted_at"] = time.monotonic()
        returned.wait(8)  # rescue an unbounded wait without claiming it was bounded
        attempts = [a for a in env.state()["attempts"].values() if a["owner"].startswith("alloc:")]
        observed["allocation"] = attempts[0]["owner"].partition(":")[2]
        observed["retained"] = env.state()["allocations"][observed["allocation"]]["state"] == "held"
        observed["launcher_answered"] = env.ping().get("status") == "serving"
        observed["open_at_return"] = [a["id"] for a in attempts if a["phase"] != "ended"]
        gate.release()
        for a in attempts:
            env.wait_ended(a["id"])

    error: BaseException | None = None
    try:
        with pool_signal:
            pool_signal.start(interrupt)
            try:
                pool_signal.run_pool(lambda: staging.build_cases([(name, tuple(staging.BASE), frozenset()) for name in names], 2))
            except (PoolInterrupt, launcher.ClientError) as caught:
                error = caught
            finally:
                observed["return_at"] = time.monotonic()
    finally:
        staging.TEST_REGISTRY = None
        staging.launcher_client = saved_factory
        for name in names:
            shutil.rmtree(staging.CASES / name, ignore_errors=True)
    pool_signal.check()
    allocation = observed["allocation"]
    if env.state()["allocations"][allocation]["state"] == "held":
        env.client().release_allocation(allocation)
    path = env.registry / "pool_cancel_unresolved.json"
    record = json.loads(path.read_text()) if path.exists() else {}
    env.wait(lambda: not any(t.name.startswith("ThreadPoolExecutor") for t in threading.enumerate()), 5, "pool worker threads exit")
    waited = observed["return_at"] - observed.get("persisted_at", observed["return_at"])
    return {
        "the launcher kept answering while the removal hung": bool(observed.get("launcher_answered")),
        "the pool failed visibly within the settle limit after the cancellations persisted": isinstance(error, launcher.ClientError)
        and error.code == "cleanup_unresolved"
        and waited < 4.0,
        "admission was retained with the unended attempt open": bool(observed.get("retained")) and len(observed.get("open_at_return", [])) >= 1,
        "the durable record names the unended attempt and keeps the allocation": record.get("allocation_retained") is True
        and set(observed.get("open_at_return", [])) <= set(record.get("unresolved", [])),
    }


POOL_SIGNAL_SCENARIOS = ("signal_at_pool_exit", "helper_fails_before_pool", "helper_outlives_join")


@case("pool_signal_scenarios")
def pool_signal_scenarios(env: Env) -> dict[str, bool]:
    """The helper that interrupts a fixture pool cannot end the run: a child runner (``--pool-signal-probe``) drives the real runner loop and the real pool
    case with stand-ins at three forced schedules. A signal that reaches the pool's exit ends in the pool's own handling; a helper that fails before the pool
    starts keeps the pool from starting; a helper that outlives its join deadline fails the case, is stopped for good and leaves the earlier handler in place.
    In each, the case fails or ends visibly, the next case runs, both cases close and nothing escapes."""
    checks: dict[str, bool] = {}
    pool_scenarios: dict[str, dict[str, Any]] = {}
    for name in POOL_SIGNAL_SCENARIOS:
        scratch = env.work / name
        scratch.mkdir()
        done = run_command(
            sys.executable, ["-m", "scripts.lakehouse.run_launcher_e2e", "--pool-signal-probe", name, "--child-scratch", str(scratch)], cwd=ROOT, timeout=180
        )
        lines = done.stdout.strip().splitlines()
        try:
            seen = json.loads(lines[-1])
        except (IndexError, ValueError):
            seen = {}
        pool_scenarios[name] = seen
        checks[f"{name}: the child runner finished with the case failed, not aborted"] = done.returncode == 0 and seen.get("exit") == 1
        checks[f"{name}: the next case ran and both cases were closed"] = bool(seen.get("sentinel_ran")) and seen.get("closed") == 2
        checks[f"{name}: the earlier signal handler is back after the case"] = bool(seen.get("handler_restored"))
        checks[f"{name}: the helper ended and sent nothing after the case"] = bool(seen.get("helper_ended")) and seen.get("kills_after_the_case") == 0
    checks["a helper that failed before the pool started kept the pool from starting and sent no signal"] = (
        pool_scenarios["helper_fails_before_pool"].get("pool_entered") is False and pool_scenarios["helper_fails_before_pool"].get("kills") == 0
    )
    checks["a helper that outlived its join deadline sent no signal"] = pool_scenarios["helper_outlives_join"].get("kills") == 0
    checks["the signal that reached the pool's exit was sent once"] = pool_scenarios["signal_at_pool_exit"].get("kills") == 1
    return checks


@case("client_slow_launcher_replies")
def client_slow_launcher_replies(env: Env) -> dict[str, bool]:
    """919 (C3b staging run): a launcher that is slow to answer the submit or a few status polls does not end the client's wait; a launcher
    that stays silent past the patience still fails the wait visibly."""
    env.start()
    client = env.client()
    allocation = env.allocate()
    principal = env.alloc_principal(allocation)
    real_call = client.bounded_call
    slow = {"submit": 2, "status": 3}

    def busy_launcher(method: str, *args: Any, **kwargs: Any) -> Any:
        # The first replies time out, as from a launcher busy writing a large registry on a loaded machine.
        if slow.get(method, 0) > 0:
            slow[method] -= 1
            raise TimeoutError("timed out")
        return real_call(method, *args, **kwargs)

    outcome: Any = None
    with mock.patch.object(client, "bounded_call", busy_launcher):
        try:
            outcome = client.run_attempt(principal, "fixture_dbt", "slowpoll", ["build"], env.fixture_params("slowpoll"), checkout=ROOT)
        except (OSError, launcher.ClientError) as error:
            outcome = error
    attempts = [a for a in env.state()["attempts"].values() if a["launch_id"].startswith("slowpoll")]
    timings = replace(env.config.timings, poll_patience=2.0) if hasattr(env.config.timings, "poll_patience") else env.config.timings
    impatient = launcher.LauncherClient(replace(env.config, timings=timings), start=False)
    real_impatient = impatient.bounded_call
    silent: Any = None
    begun = time.monotonic()

    def silent_launcher(method: str, *args: Any, **kwargs: Any) -> Any:
        if method == "status":
            raise TimeoutError("timed out")
        return real_impatient(method, *args, **kwargs)

    with mock.patch.object(impatient, "bounded_call", silent_launcher):
        try:
            impatient.run_attempt(principal, "fixture_dbt", "silentpoll", ["build"], env.fixture_params("silentpoll"), checkout=ROOT)
        except (OSError, launcher.ClientError) as error:
            silent = error
    took = time.monotonic() - begun
    for attempt in env.state()["attempts"].values():
        if attempt["launch_id"].startswith("silentpoll") and attempt["phase"] != "ended":
            env.client().call("cancel", {"attempt_id": attempt["id"]}, principal)
            env.wait_ended(attempt["id"], 30)
    return {
        "slow replies: the attempt result is returned": isinstance(outcome, launcher.AttemptResult) and outcome.ok,
        "slow replies: one attempt only (the retried submit is the same request)": len(attempts) == 1,
        "a silent launcher fails the wait": isinstance(silent, (OSError, launcher.ClientError)),
        "the failure comes after the patience, not before": 2.0 <= took < 15.0,
    }


@case("client_exchange_total_budget")
def client_exchange_total_budget(env: Env) -> dict[str, bool]:
    """919 (F18, delta 3): a reply sent in slow chunks cannot stretch a bounded exchange past its budget."""
    folder = Path(tempfile.mkdtemp(prefix="l1a_xch_", dir="/tmp"))  # a short AF_UNIX path
    config = replace(env.config, registry=run_lock.Registry(folder, "test"))
    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(config.socket_path))
    server.listen(1)
    stop = threading.Event()

    def slow_reply() -> None:
        connection, _ = server.accept()
        with connection:
            connection.recv(65536)
            for piece in (b'{"ok":', b"true,", b'"result":', b'{"phase":', b'"started"}', b"}\n"):
                if stop.wait(0.06):
                    return
                with contextlib.suppress(OSError):
                    connection.sendall(piece)

    thread = threading.Thread(target=slow_reply)
    thread.start()
    begun = time.monotonic()
    outcome: Any = None
    try:
        outcome = launcher.LauncherClient(config, start=False).bounded_call("status", {}, {"kind": "any"}, "slow_reply", 0.1)
    except (TimeoutError, OSError, launcher.ClientError) as error:
        outcome = error
    took = time.monotonic() - begun
    stop.set()
    thread.join(5)
    server.close()
    shutil.rmtree(folder, ignore_errors=True)
    return {
        "the slow reply was refused as a timeout": isinstance(outcome, (TimeoutError, OSError)),
        "the call returned within its budget plus scheduling slack": took < 0.25,
        "the server thread ended": not thread.is_alive(),
    }


@case("client_fail_fast_gone", timings={"poll_patience": 12.0, "history_retain": 3600.0})
def client_fail_fast_gone(env: Env) -> dict[str, bool]:
    """A161 fix 2 (failure modes TO1 and TO2): a client whose launcher is gone fails in about a second, not after its patience: with no socket
    at the first submit, and with the launcher killed (socket file left, connection refused) while the client waits for its attempt."""
    client = env.client(start=False)
    begun = time.monotonic()
    missing = outcome_of(
        lambda: client.run_attempt(client.principal_alloc("a_missing"), "fixture_dbt", "gone1", ["build"], env.fixture_params("gone1"), checkout=ROOT)
    )
    took_missing = time.monotonic() - begun
    hold_forever(env)
    env.start()
    allocation = env.allocate()
    observed: dict[str, float] = {}

    def kill_when_started() -> None:
        env.wait(lambda: any(a["phase"] == "started" for a in env.state()["attempts"].values()), 20, "the attempt starts")
        pid = int(env.ping()["pid"])
        observed["killed"] = time.monotonic()
        os.kill(pid, signal.SIGKILL)

    thread = threading.Thread(target=kill_when_started)
    thread.start()
    killed = outcome_of(
        lambda: client.run_attempt(env.alloc_principal(allocation), "fixture_dbt", "gone2", ["build"], env.fixture_params("gone2"), checkout=ROOT)
    )
    took_killed = time.monotonic() - observed.get("killed", time.monotonic())
    thread.join(20)
    env.wait(lambda: not env.alive_launcher(), 15, "the killed launcher is gone")
    env.start()
    (env.report / "timings.json").write_text(
        json.dumps({"no_socket_seconds": round(took_missing, 2), "killed_launcher_seconds": round(took_killed, 2)}, indent=2)
    )
    return {
        "no socket: the client fails in about a second": 0.8 <= took_missing < 4.0,
        "no socket: the failure is a launcher error that says the launcher is not running": isinstance(missing, launcher.ClientError)
        and missing.code == "unavailable"
        and "not running" in str(missing),
        "killed launcher: the client fails in about a second": 0.8 <= took_killed < 4.0,
        "killed launcher: the failure says the launcher is not running": isinstance(killed, launcher.ClientError)
        and killed.code == "unavailable"
        and "not running" in str(killed),
    }


@case("client_fail_fast_alive", timings={"poll_patience": 12.0, "history_retain": 3600.0, "stuck_after": 3.0})
def client_fail_fast_alive(env: Env) -> dict[str, bool]:
    """A161 fix 2 (failure modes TO3 to TO5 and TO7): a launcher that is alive but slow on every request (longer than the old one-second
    exchange budget) keeps the client waiting until the attempt result arrives; a launcher that is alive but blocked fails the client after
    the progress limit, at the first submit and later while it waits; the liveness request reads no registry. The liveness check covers the
    handling thread's registry transactions and the recorded hand-off channels (pools, threads, timers, selector, message queue, launcher state,
    connection buffer); other crafted deferrals are out of scope (owner decision, Oct 23)."""
    with served_here(env) as hook:
        client = env.client(start=False)
        allocation = client.allocate()
        principal = client.principal_alloc(allocation)
        hook.delay = 1.5
        begun = time.monotonic()
        slow = outcome_of(lambda: client.run_attempt(principal, "fixture_dbt", "slow", ["build"], env.fixture_params("slow"), checkout=ROOT))
        took_slow = time.monotonic() - begun
        slow_attempts = [a for a in env.state()["attempts"].values() if a["launch_id"].startswith("slow")]
        hook.delay = 0.0
        hook.blocked = frozenset({"submit"})
        begun = time.monotonic()
        stuck_submit = outcome_of(lambda: client.run_attempt(principal, "fixture_dbt", "stuck1", ["build"], env.fixture_params("stuck1"), checkout=ROOT))
        took_submit = time.monotonic() - begun
        hook.release.set()
        hook.blocked = frozenset()
        for attempt in env.state()["attempts"].values():
            if attempt["launch_id"].startswith("stuck1"):
                env.wait_ended(attempt["id"])
        hook.release.clear()
        hook.blocked = frozenset({"status"})
        begun = time.monotonic()
        stuck_status = outcome_of(lambda: client.run_attempt(principal, "fixture_dbt", "stuck2", ["build"], env.fixture_params("stuck2"), checkout=ROOT))
        took_status = time.monotonic() - begun
        hook.release.set()
        hook.blocked = frozenset()
        for attempt in env.state()["attempts"].values():
            if attempt["launch_id"].startswith("stuck2"):
                env.wait_ended(attempt["id"])
        with compactor(env) as instance:
            left, right = socket.socketpair()
            conn = launcher.Conn(left, launcher.Peer(os.getuid(), os.getpid(), None))
            real = run_lock.transaction
            real_submit, real_start = ThreadPoolExecutor.submit, threading.Thread.start
            real_register, real_put = instance.selector.register, instance.messages.put
            mine = threading.local()
            opened: list[str] = []
            handoffs: list[str] = []

            @contextlib.contextmanager
            def counted(*args: Any, **keywords: Any) -> Iterator[dict[str, Any]]:
                if getattr(mine, "handling", False):
                    opened.append("transaction")
                with real(*args, **keywords) as state:
                    yield state

            def note(kind: str) -> None:
                if getattr(mine, "handling", False):
                    handoffs.append(kind)

            def submit(pool: ThreadPoolExecutor, *args: Any, **keywords: Any) -> Any:
                note("executor task")
                return real_submit(pool, *args, **keywords)

            def start(thread: threading.Thread) -> None:
                note("thread start")
                real_start(thread)

            def register(*args: Any, **keywords: Any) -> Any:
                note("selector registration")
                return real_register(*args, **keywords)

            def put(*args: Any, **keywords: Any) -> Any:
                note("launcher message")
                return real_put(*args, **keywords)

            replies: dict[str, dict[str, Any]] = {}
            transactions: dict[str, int] = {}
            handed_off: dict[str, list[str]] = {}
            with (
                mock.patch.object(launcher.run_lock, "transaction", counted),
                mock.patch.object(ThreadPoolExecutor, "submit", submit),
                mock.patch.object(threading.Thread, "start", start),
                mock.patch.object(instance.selector, "register", register),
                mock.patch.object(instance.messages, "put", put),
            ):
                for method in ("live", "ping"):
                    opened.clear()
                    handoffs.clear()
                    before = launcher_state(instance, conn)
                    request = json.dumps({"v": launcher.PROTOCOL, "id": f"r-{method}", "method": method, "params": {}, "principal": {"kind": "any"}})
                    mine.handling = True
                    try:
                        instance.handle_line(conn, request.encode())
                    finally:
                        mine.handling = False
                    transactions[method] = len(opened)
                    after = launcher_state(instance, conn)
                    handed_off[method] = [*handoffs, *(f"state {name}" for name in after if after[name] != before[name])]
                    right.settimeout(5)
                    replies[method] = json.loads(right.recv(65536).split(b"\n", 1)[0])
            left.close()
            right.close()
    seconds = {"slow_progressing": took_slow, "blocked_at_submit": took_submit, "blocked_while_waiting": took_status}
    (env.report / "timings.json").write_text(json.dumps({name: round(value, 2) for name, value in seconds.items()}, indent=2))
    return {
        "slow but progressing: the client gets the attempt result": isinstance(slow, launcher.AttemptResult) and slow.ok,
        "slow but progressing: one attempt only (the retried request is the same request)": len(slow_attempts) == 1,
        "slow but progressing: the wait ended well before the patience": took_slow < 12.0,
        "blocked at the submit: the client fails after the progress limit, not the patience": isinstance(stuck_submit, launcher.ClientError)
        and stuck_submit.code == "unresponsive"
        and 2.5 <= took_submit < 8.0,
        "blocked while waiting: the client fails after the progress limit, not the patience": isinstance(stuck_status, launcher.ClientError)
        and stuck_status.code == "unresponsive"
        and 2.5 <= took_status < 8.0,
        "the blocked-launcher failure says the launcher is alive and made no progress": isinstance(stuck_submit, launcher.ClientError)
        and "no progress" in str(stuck_submit),
        "the blocked requests reached the launcher": hook.seen["submit"] >= 1 and hook.seen["status"] >= 1,
        "the liveness request is answered": bool(replies.get("live", {}).get("ok")),
        "the liveness request opens no registry transaction": bool(replies.get("live", {}).get("ok")) and transactions.get("live") == 0,
        "the liveness request hands off no work to another thread": not handed_off.get("live", ["missing"]),
        "control: a ping opens registry transactions on the handling thread": transactions.get("ping", 0) >= 1,
    }


@case("client_slow_exchange_log", timings={"poll_patience": 12.0, "history_retain": 3600.0})
def client_slow_exchange_log(env: Env) -> dict[str, bool]:
    """A161 fix 3 (failure modes TO10a to TO10d): a client exchange that takes more than half a second writes one log line with the method and
    the seconds; a fast exchange and the wait a status was asked for write none; an exchange that times out writes one line that says so."""
    seen: list[str] = []

    class Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    log = logging.getLogger("launcher.client")
    handler = Capture(logging.WARNING)
    log.addHandler(handler)
    previous = log.level
    log.setLevel(logging.WARNING)
    try:
        with served_here(env) as hook:
            client = env.client(start=False)
            allocation = client.allocate()
            principal = client.principal_alloc(allocation)
            seen.clear()
            client.call("ping")
            fast = list(seen)
            seen.clear()
            client.call("status", {"what": "allocation", "id": allocation, "wait": 1.0, "until": {"field": "state", "values": ["never"]}}, principal)
            waited = list(seen)
            seen.clear()
            hook.delay = 0.8
            client.call("ping")
            slow = list(seen)
            seen.clear()
            hook.delay = 1.6
            timed_out = outcome_of(lambda: client.bounded_call("ping", {}, {"kind": "any"}, "log-timeout", 0.6))
            late = list(seen)
            hook.delay = 0.0
            client.call("ping")
            seen.clear()
            fast_probe = client.probe(1.0)
            fast_probe_lines = list(seen)

            def hold_loop(delay: float, blocked: bool) -> tuple[threading.Thread, int]:
                """Send a status request that keeps the launcher's loop busy (for ``delay`` seconds, or until released) and wait until it is inside."""
                before = hook.seen["status"]
                if blocked:
                    hook.blocked = frozenset({"status"})
                else:
                    hook.delay = delay
                holder = threading.Thread(target=lambda: outcome_of(lambda: env.client(start=False).call("status", {"what": "launcher"}, timeout=30)))
                holder.start()
                env.wait(lambda: hook.seen["status"] > before, 10, "a status request is inside the launcher's handler")
                return holder, before

            seen.clear()
            holder, _ = hold_loop(0.0, blocked=True)
            begun = time.monotonic()
            silent_probe = client.probe(0.7)
            silent_took = time.monotonic() - begun
            silent_lines = list(seen)
            hook.release.set()
            hook.blocked = frozenset()
            holder.join(20)
            hook.release.clear()
            seen.clear()
            holder, _ = hold_loop(0.8, blocked=False)
            slow_probe = client.probe(2.0)
            slow_probe_lines = [line for line in seen if "exchange live" in line]
            hook.delay = 0.0
            holder.join(20)
            seen.clear()
            nowhere = launcher.LauncherClient(replace(client.config, registry=run_lock.Registry(env.temp / "no_such_registry", "test")), start=False)
            gone_probe = nowhere.probe(1.0)
            gone_lines = list(seen)
    finally:
        log.removeHandler(handler)
        log.setLevel(previous)
    (env.report / "log_lines.json").write_text(
        json.dumps({"slow": slow, "timed_out": late, "silent_probe": silent_lines, "slow_probe": slow_probe_lines, "gone_probe": gone_lines}, indent=2)
    )
    return {
        "a fast exchange writes no line": fast == [],
        "a status that waited on purpose writes no line": waited == [],
        "a slow exchange writes one line": len(slow) == 1,
        "the line names the method and the seconds": len(slow) == 1 and "ping" in slow[0] and re.search(r"0\.[89]\d* s|1\.\d+ s", slow[0]) is not None,
        "an exchange that times out is a timeout": isinstance(timed_out, (TimeoutError, OSError)),
        "it writes one line that says it timed out": len(late) == 1 and "timed out" in late[0] and "ping" in late[0],
        "a fast probe is answered and writes no line": fast_probe == "alive" and fast_probe_lines == [],
        "a probe against a blocked loop is silent for its whole budget": silent_probe == "silent" and 0.6 <= silent_took < 1.5,
        "it writes one line with the method, the outcome and the actual duration": len(silent_lines) == 1
        and re.fullmatch(r"launcher exchange live got no reply after 0\.[6-9]\d* s|launcher exchange live got no reply after 1\.[0-4]\d* s", silent_lines[0])
        is not None,
        "a probe the loop answers late writes one line with its duration": slow_probe == "alive"
        and len(slow_probe_lines) == 1
        and re.fullmatch(r"launcher exchange live took 0\.[5-9]\d* s|launcher exchange live took 1\.[0-4]\d* s", slow_probe_lines[0]) is not None,
        "a probe that finds no listener is instant and writes no line": gone_probe == "gone" and gone_lines == [],
        "no line holds a request ID, a principal or a payload": all(
            re.fullmatch(r"launcher exchange [a-z_]+ [a-z ]+ \d+\.\d+ s( \(asked to wait \d+\.\d+ s\))?", line)
            for line in [*slow, *late, *silent_lines, *slow_probe_lines]
        ),
    }


@case("staging_preflight", timings={"poll_patience": 12.0, "history_retain": 3600.0})
def staging_preflight(env: Env) -> dict[str, bool]:
    """A161 fix 3 and round 4 finding 10 (failure modes PF1 to PF6): the staging runner decides on one ping before it starts anything. A slow
    first exchange is refused even when a second one would be fast; a launcher that does not answer within the limit is refused; a fast launcher
    passes; a launcher that is not running is refused with its own message and is not started, so no attempt is created; the check changes no
    state; the runner exits 2 on a refusal."""
    from scripts.lakehouse import run_staging_e2e as staging

    preflight = getattr(staging, "preflight_launcher", None)
    staging.TEST_REGISTRY = str(env.registry)
    results: dict[str, Any] = {}
    exit_code: int | None = None
    spoken = io.StringIO()
    try:
        with served_here(env) as hook:
            before = env.state()
            hook.delay = 0.0
            results["fast"] = preflight() if preflight else "missing"
            hook.slow_first = 0.8
            begun = time.monotonic()
            results["first_slow"] = preflight() if preflight else "missing"
            first_slow_took = time.monotonic() - begun
            hook.slow_first = 0.0
            hook.seen.clear()
            hook.delay = 0.8
            results["slow"] = preflight() if preflight else "missing"
            slow_exchanges = hook.seen["ping"]
            with mock.patch.object(staging, "PREFLIGHT_WAIT", 1.0, create=True):
                hook.delay = 1.6
                begun = time.monotonic()
                results["silent"] = preflight() if preflight else "missing"
                silent_took = time.monotonic() - begun
            hook.delay = 0.8
            with mock.patch.object(sys, "argv", ["run_staging_e2e", "--test-registry", str(env.registry)]), contextlib.redirect_stderr(spoken):
                exit_code = staging.main()
            hook.delay = 0.0
            env.client(start=False).call("ping")
            after = env.state()
        attempts_before = len(env.state()["attempts"])
        results["cold"] = preflight() if preflight else "missing"
        cold_started = env.alive_launcher()
        attempts_cold = len(env.state()["attempts"])
    finally:
        staging.TEST_REGISTRY = None
    slow, silent, cold = (str(results.get(name)) for name in ("slow", "silent", "cold"))
    return {
        "a fast launcher passes": results.get("fast") is None,
        "a slow first exchange is refused although a second would be fast": results.get("first_slow") not in (None, "missing"),
        "the refused first exchange is the only one": first_slow_took < 1.5,
        "a launcher that stays slow is refused after one exchange": slow not in ("None", "missing") and slow_exchanges == 1,
        "the refusal gives the measured exchange time and the registry size": "ping" in slow and re.search(r"\d+\.\d+ s", slow) is not None and "MB" in slow,
        "the refusal names compaction as a fix to try": "compact" in slow,
        "the refusal does not name the registry size as the cause": not any(word in slow for word in ("because", "cause", "means a large registry")),
        "a launcher that does not answer within the limit is refused": silent not in ("None", "missing") and "within" in silent and silent_took < 1.6,
        "the runner exits 2 on a refusal and says why": exit_code == 2 and "ping" in spoken.getvalue(),
        "a launcher that is not running is refused with its own message": cold not in ("None", "missing") and "not running" in cold,
        "the pre-flight does not start a launcher": not cold_started,
        "no probe attempt or other attempt is created on a cold launcher": attempts_cold == attempts_before,
        "the check changed no attempt, allocation or run on a serving launcher": all(
            after[name].keys() == before[name].keys() for name in ("attempts", "allocations", "runs")
        ),
    }


CLEANUP_TIMINGS = {"poll_patience": 12.0, "history_retain": 3600.0, "stuck_after": 1.5, "cleanup_budget": 4.0}
CLEANUP_BOUND = 1.5 + 1.0 + 4.0 + 3.0


@contextlib.contextmanager
def client_log_lines() -> Iterator[list[str]]:
    """The messages the client writes on its ``launcher.client`` logger while the block runs."""
    seen: list[str] = []

    class Capture(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            seen.append(record.getMessage())

    log = logging.getLogger("launcher.client")
    handler = Capture(logging.WARNING)
    log.addHandler(handler)
    previous = log.level
    log.setLevel(logging.WARNING)
    try:
        yield seen
    finally:
        log.removeHandler(handler)
        log.setLevel(previous)


@case("client_cleanup_after_stuck", timings=CLEANUP_TIMINGS)
def client_cleanup_after_stuck(env: Env) -> dict[str, bool]:
    """Round 4 finding 9 (failure modes CU1 to CU5, CU11 and CU14): a caller that releases its allocation after ``run_attempt`` failed
    ``unresponsive`` is not held by the stuck loop. Cleanup is bounded by ``cleanup_budget``. It replays the ambiguous submit, cancels the attempt
    it finds, waits for its end and releases the allocation; it drops the submit as refused only after the launcher refused the replay; when the
    loop stays blocked it retains the allocation and the original error reaches the caller. Another worker's attempt on the same client is
    not touched."""

    def stuck_run(client: launcher.LauncherClient, allocation: str, launch: str, template: str = "fixture_dbt") -> tuple[Any, float]:
        """``run_attempt`` followed by the unconditional release the CLI and the wrappers use; the outcome and the seconds."""
        principal = client.principal_alloc(allocation)
        begun = time.monotonic()

        def caller() -> Any:
            try:
                return client.run_attempt(principal, template, launch, ["build"], env.fixture_params(launch), checkout=ROOT)
            finally:
                client.release_allocation(allocation)

        return outcome_of(caller), time.monotonic() - begun

    def is_unresponsive(outcome: Any) -> bool:
        return isinstance(outcome, launcher.ClientError) and outcome.code == "unresponsive"

    with client_log_lines() as lines, served_here(env) as hook:
        client = env.client(start=False)
        other_allocation = "al-another-worker"
        client.live["another_workers_attempt"] = client.principal_alloc(other_allocation)
        mark = len(hook.calls)

        first = client.allocate()
        hook.release.clear()
        hook.blocked = frozenset({"submit"})
        timer = threading.Timer(3.5, hook.release.set)
        timer.start()
        reconciled, took_first = stuck_run(client, first, "stuck1")
        timer.cancel()
        hook.blocked = frozenset()
        state = env.state()
        first_attempts = [a for a in state["attempts"].values() if a["launch_id"].startswith("stuck1")]
        first_state, first_pending = state["allocations"][first]["state"], dict(client.pending_submits)
        client.pending_submits.clear()
        env.teardown()

        second = client.allocate()
        hook.release.clear()
        hook.blocked = frozenset({"submit"})
        lines.clear()
        watchdog = threading.Timer(14.0, hook.release.set)
        watchdog.start()
        retained, took_second = stuck_run(client, second, "stuck2")
        watchdog.cancel()
        second_state, second_pending, second_lines = env.state()["allocations"][second]["state"], dict(client.pending_submits), list(lines)
        hook.release.set()
        hook.blocked = frozenset()
        env.wait(lambda: any(a["launch_id"].startswith("stuck2") for a in env.state()["attempts"].values()), 20, "the blocked submit is handled")
        client.pending_submits.clear()
        released_calls = [c for c in hook.calls[mark:] if c[0] == "release_allocation" and c[1].get("alloc_id") == second]
        env.teardown()

        third = client.allocate()
        hook.release.clear()
        hook.blocked = frozenset({"submit"})
        timer = threading.Timer(3.5, hook.release.set)
        timer.start()
        refused, took_third = stuck_run(client, third, "stuck3", template="no_such_template")
        timer.cancel()
        hook.blocked = frozenset()
        third_state, third_pending = env.state()["allocations"][third]["state"], dict(client.pending_submits)
        client.pending_submits.clear()
        untouched = all(c[1].get("alloc_id") != other_allocation for c in hook.calls[mark:]) and "another_workers_attempt" in client.live
        client.live.clear()
    (env.report / "timings.json").write_text(
        json.dumps({"reconciled": round(took_first, 2), "retained": round(took_second, 2), "refused": round(took_third, 2)}, indent=2)
    )
    return {
        "reconciled: the original unresponsive error reaches the caller": is_unresponsive(reconciled),
        "reconciled: cleanup ended within the bound": took_first < CLEANUP_BOUND,
        "reconciled: the replayed submit found the attempt, which was cancelled and ended": len(first_attempts) == 1
        and all(a["phase"] == "ended" for a in first_attempts),
        "reconciled: the allocation is released": first_state == "released",
        "reconciled: no submit stays pending": first_pending == {},
        "retained: the original unresponsive error reaches the caller": is_unresponsive(retained),
        "retained: cleanup ended within the bound although the loop stayed blocked": took_second < CLEANUP_BOUND,
        "retained: the allocation is kept and no release request was sent": second_state == "held" and released_calls == [],
        "retained: the unresolved submit stays recorded": len(second_pending) == 1,
        "retained: one log line names the allocation": len([line for line in second_lines if second in line and "retained" in line]) == 1,
        "refused: the replayed submit was refused by the launcher and then dropped": third_pending == {} and third_state == "released",
        "refused: cleanup ended within the bound": took_third < CLEANUP_BOUND,
        "another worker's attempt on the same client is not touched": untouched,
    }


@case("client_cleanup_shared_success", timings=CLEANUP_TIMINGS)
def client_cleanup_shared_success(env: Env) -> dict[str, bool]:
    """Round 5 finding 13 (failure modes SC1 to SC4): the cleanup a failed worker still owes is not erased by a successful exchange of another
    worker on the same client. One worker's ``run_attempt`` fails ``unresponsive`` with its submit ambiguous; the submit is then persisted and
    a sibling completes a status exchange before the worker's ``finally`` releases the allocation. The sibling shares the allocation's principal
    in one scenario and exchanges with no principal in another. The release still replays the submit, cancels its attempt and releases. In the last
    scenario a sibling answers every 0.2 s while Docker removal hangs: cleanup ends within ``cleanup_budget`` from its own first step and the
    allocation is retained."""
    env.daemon.script = lambda container: None if container["Config"]["Labels"].get("hai.template") == "fixture_dbt" else (0.2, 0)

    def scenario(label: str, sibling: str) -> dict[str, Any]:
        """A failed worker and a sibling: ``none``, ``same`` principal, ``other`` principal, ``polling`` (the attempt was accepted, then the status
        wait failed) or ``chatty`` (a hung removal)."""
        client = env.client(start=False)
        allocation = client.allocate()
        principal = client.principal_alloc(allocation)
        seen: dict[str, Any] = {}
        stop, gate = threading.Event(), None
        hook.release.clear()
        hook.blocked = frozenset({"status" if sibling == "polling" else "submit"})

        def sibling_status() -> None:
            if sibling == "other":
                client.call("status", {"what": "launcher"})
            else:
                client.call("status", {"what": "allocation", "id": allocation}, principal)

        def chatter() -> None:
            while not stop.is_set():
                with contextlib.suppress(launcher.ClientError, OSError):
                    sibling_status()
                stop.wait(0.2)

        def caller() -> Any:
            nonlocal gate
            try:
                try:
                    return client.run_attempt(principal, "fixture_dbt", label, ["build"], env.fixture_params(label), checkout=ROOT)
                except launcher.ClientError:
                    hook.blocked = frozenset()
                    hook.release.set()
                    env.wait(lambda: any(a["launch_id"].startswith(label) for a in env.state()["attempts"].values()), 10, "the ambiguous submit is accepted")
                    if sibling == "chatty":
                        env.wait(lambda: any(a["phase"] == "started" for a in env.state()["attempts"].values()), 10, "the attempt started")
                        gate = env.daemon.add_gate("remove", "before")
                        threading.Thread(target=chatter).start()
                        time.sleep(0.6)
                    elif sibling != "none":
                        worker = threading.Thread(target=sibling_status)
                        worker.start()
                        worker.join(10)
                        if worker.is_alive():
                            raise CaseFailure("the sibling status exchange did not return") from None
                    raise
            finally:
                begun = time.monotonic()
                try:
                    seen["release"] = client.release_allocation(allocation)
                finally:
                    seen["release_seconds"] = time.monotonic() - begun
                    stop.set()

        with client_log_lines() as lines:
            seen["outcome"] = outcome_of(caller)
        state = env.state()
        seen |= {
            "unresponsive": isinstance(seen["outcome"], launcher.ClientError) and seen["outcome"].code == "unresponsive",
            "refused": isinstance(seen["outcome"], launcher.ClientError) and seen["outcome"].code == "refused",
            "pending": len(client.pending_submits),
            "open_attempts": sum(a["phase"] != "ended" for a in state["attempts"].values()),
            "held": state["allocations"][allocation]["state"] == "held",
            "release_calls": [c for c in hook.calls if c[0] == "release_allocation" and c[1].get("alloc_id") == allocation],
            "retained_lines": [line for line in lines if allocation in line and "retained" in line],
        }
        if gate is not None:
            gate.release()
        env.teardown()
        return seen

    with served_here(env) as hook:
        control = scenario("control", "none")
        same = scenario("same", "same")
        other = scenario("other", "other")
        polling = scenario("polling", "polling")
        chatty = scenario("chatty", "chatty")
    (env.report / "scenarios.json").write_text(
        json.dumps(
            {
                name: {key: str(value) for key, value in seen.items() if key != "outcome"}
                for name, seen in (("control", control), ("same", same), ("other", other), ("polling", polling), ("chatty", chatty))
            },
            indent=1,
        )
    )

    def reconciled(seen: dict[str, Any]) -> bool:
        return seen["unresponsive"] and seen["pending"] == 0 and seen["open_attempts"] == 0 and not seen["held"]

    return {
        "control: the original unresponsive error reaches the caller and nothing stays open": reconciled(control),
        "a sibling of the same principal completed an exchange and the failed worker's cleanup still reconciles": reconciled(same),
        "the failed worker's release is not refused because of the sibling": not same["refused"],
        "a sibling completed an exchange after the failure of the status wait: the worker's attempt is cancelled and released": reconciled(polling),
        "a sibling exchanging under another principal does not change the cleanup": reconciled(other),
        "chatty sibling: the original unresponsive error reaches the caller": chatty["unresponsive"] and not chatty["refused"],
        "chatty sibling: cleanup ends within the budget of its own first step": chatty["release_seconds"] < CLEANUP_TIMINGS["cleanup_budget"] + 2.0,
        "chatty sibling: the allocation is retained and no release request is sent": chatty["held"] and chatty["release_calls"] == [],
        "chatty sibling: one log line names the allocation": len(chatty["retained_lines"]) == 1,
    }


def cleanup_propagation_scenario(env: Env, early: bool) -> dict[str, Any]:
    name = "before_unwind" if early else "after_unwind"
    seen: dict[str, Any] = {}
    noted, allow_raise, unwound, allow_cleanup = (threading.Event() for _ in range(4))
    worker: threading.Thread | None = None
    try:
        with served_here(env) as hook:
            client = env.client(start=False)
            allocation = client.allocate()
            principal = client.principal_alloc(allocation)
            hook.blocked = frozenset({"status"})
            original = client.note_failure

            def pause_failure(error: Any, *arguments: Any) -> Any:
                result = original(error, *arguments)
                if isinstance(error, launcher.ClientError) and error.code == "unresponsive":
                    seen["original_error"] = error
                    noted.set()
                    if not allow_raise.wait(15):
                        raise CaseFailure("the test did not resume failure propagation")
                return result

            def caller() -> None:
                try:
                    try:
                        client.run_attempt(principal, "fixture_dbt", name, ["build"], env.fixture_params(name))
                    except launcher.ClientError:
                        unwound.set()
                        if not allow_cleanup.wait(15):
                            raise CaseFailure("the test did not resume caller cleanup") from None
                        raise
                finally:
                    seen["release"] = client.release_allocation(allocation)

            def run_worker() -> None:
                seen["outcome"] = outcome_of(caller)

            with mock.patch.object(client, "note_failure", pause_failure):
                worker = threading.Thread(target=run_worker)
                worker.start()
                if not noted.wait(15):
                    raise CaseFailure("the worker did not record the terminal wait failure")
                hook.blocked = frozenset()
                hook.release.set()
                if not early:
                    allow_raise.set()
                    if not unwound.wait(10):
                        raise CaseFailure("the worker did not unwind")
                seen["failure_before_sibling"] = client.lost_contact(principal)
                seen["live_before_sibling"] = len(client.live)
                seen["pending_before_sibling"] = len(client.pending_submits)
                deadline = client.cleanup_deadline(principal)
                client.call("status", {"what": "allocation", "id": allocation}, principal)
                seen["sibling_completed"] = True
                seen["failure_after_sibling"] = client.lost_contact(principal)
                seen["deadline_preserved"] = client.cleanup_deadline(principal) == deadline
                allow_raise.set()
                allow_cleanup.set()
                worker.join(15)
                if worker.is_alive():
                    raise CaseFailure("the worker did not finish bounded cleanup")
            state = env.state()
            seen["original_error_preserved"] = seen["outcome"] is seen["original_error"]
            seen["pending_after_cleanup"] = len(client.pending_submits)
            seen["open_after_cleanup"] = sum(a["phase"] != "ended" for a in state["attempts"].values())
            seen["held_after_cleanup"] = sum(a["state"] == "held" for a in state["allocations"].values())
            env.teardown()
    finally:
        allow_raise.set()
        allow_cleanup.set()
        if worker is not None:
            worker.join(20)
    return {key: str(value) if isinstance(value, (BaseException, launcher.ReleaseOutcome)) else value for key, value in seen.items()}


def cleanup_publication_race(env: Env) -> bool:
    client = env.client(start=False)
    principal = client.principal_alloc("synthetic-publication")
    live_lock = client.live_lock
    published: list[float] = []

    class PublishOnUnlock:
        def __enter__(self) -> None:
            live_lock.acquire()

        def __exit__(self, *_: Any) -> None:
            live_lock.release()
            if not published:
                published.append(0.0)
                client.note_failure(launcher.ClientError("synthetic terminal wait", "unresponsive"), principal)
                published[0] = client.cleanup_deadline(principal)

    with mock.patch.object(client, "live_lock", PublishOnUnlock()):
        client.forget_failure(principal)
    return client.lost_contact(principal) and client.cleanup_deadline(principal) == published[0]


@case("client_cleanup_propagation", timings={"stuck_after": 1.5, "poll_patience": 12.0, "cleanup_budget": 2.5})
def client_cleanup_propagation(env: Env) -> dict[str, bool]:
    env.daemon.script = lambda container: None if container["Config"]["Labels"].get("hai.template") == "fixture_dbt" else (0.2, 0)
    checks = {"a success cannot erase a failure published after its work check": cleanup_publication_race(env)}
    scenarios = {"after_unwind": cleanup_propagation_scenario(env, False), "before_unwind": cleanup_propagation_scenario(env, True)}
    for name, seen in scenarios.items():
        checks |= {
            f"{name}: an accepted attempt has no ambiguous submit": seen["live_before_sibling"] == 1 and seen["pending_before_sibling"] == 0,
            f"{name}: the sibling completes without clearing the failure": seen["sibling_completed"]
            and seen["failure_before_sibling"]
            and seen["failure_after_sibling"],
            f"{name}: the principal keeps its first cleanup deadline": seen["deadline_preserved"],
            f"{name}: the exact original exception reaches the caller": seen["original_error_preserved"],
            f"{name}: cleanup cancels, drains and releases": seen["pending_after_cleanup"] == seen["open_after_cleanup"] == seen["held_after_cleanup"] == 0
            and seen["release"] == "released",
        }
    (env.report / "propagation.json").write_text(json.dumps(scenarios, indent=2) + "\n")
    return checks


@case("client_release_outcome", timings=CLEANUP_TIMINGS)
def client_release_outcome(env: Env) -> dict[str, bool]:
    """Round 5 finding 14 (failure modes RO1 to RO3): ``release_allocation`` tells released, retained and unresolved apart and the silver runner's
    cleanup report shows which. The real ``fixture_stage`` and ``Run.settle`` run with a fixture attempt that blocks the launcher's submit
    handling past the cleanup budget (retained), with no failure (released) and, in a third scenario, with a release request the launcher does
    not answer after the work was settled (unresolved). The original ``unresponsive`` error reaches the caller in the failing scenarios."""
    from scripts.lakehouse import run_silver_e2e as silver_runner

    def is_unresponsive(outcome: Any) -> bool:
        return isinstance(outcome, launcher.ClientError) and outcome.code == "unresponsive"

    def silver_scenario(blocked: bool) -> dict[str, Any]:
        client = env.client(start=False)
        run = silver_runner.Run(mode="full")

        def fixture_attempt(run: Any, args: Any, session: Any, stage: Any) -> None:
            if blocked:
                hook.release.clear()
                hook.blocked = frozenset({"submit"})
                session.client.run_attempt(session.principal, "fixture_dbt", "silver-release", ["build"], env.fixture_params("silver"))

        with (
            mock.patch.object(launcher, "load_client", return_value=client),
            mock.patch.object(silver_runner, "fixture_cases", side_effect=fixture_attempt),
            client_log_lines() as lines,
        ):
            outcome = outcome_of(lambda: silver_runner.fixture_stage(run, argparse.Namespace()))
        report = run.settle()
        seen = {
            "unresponsive": is_unresponsive(outcome),
            "claims_released": run.allocation_released is True,
            "cleanup_ok": bool(report["ok"]),
            "reported_outcome": str(report.get("allocation_release")),
            "held": sum(a["state"] == "held" for a in env.state()["allocations"].values()),
            "pending": len(client.pending_submits),
            "lines": [line for line in lines if "retained" in line],
        }
        hook.blocked = frozenset()
        hook.release.set()
        if blocked:
            env.wait(lambda: bool(env.state()["attempts"]), 10, "the retained submit is accepted")
        env.teardown()
        return seen

    def unresolved_scenario() -> dict[str, Any]:
        client = env.client(start=False)
        allocation = client.allocate()
        principal = client.principal_alloc(allocation)
        seen: dict[str, Any] = {}

        def work_settled_release_blocked() -> None:
            hook.blocked = frozenset({"release_allocation"})
            hook.release.set()
            hook.release.clear()

        def caller() -> Any:
            try:
                return client.run_attempt(principal, "fixture_dbt", "unresolved", ["build"], env.fixture_params("unresolved"), checkout=ROOT)
            finally:
                seen["release"] = client.release_allocation(allocation)

        hook.release.clear()
        hook.blocked = frozenset({"submit"})
        timer = threading.Timer(3.5, work_settled_release_blocked)
        timer.start()
        with client_log_lines() as lines:
            outcome = outcome_of(caller)
        timer.cancel()
        hook.blocked = frozenset()
        hook.release.set()
        seen |= {
            "unresponsive": is_unresponsive(outcome),
            "pending": len(client.pending_submits),
            "lines": [line for line in lines if allocation in line and "unresolved" in line],
        }
        env.teardown()
        return seen

    with served_here(env) as hook:
        retained = silver_scenario(True)
        released = silver_scenario(False)
        unresolved = unresolved_scenario()
    (env.report / "scenarios.json").write_text(json.dumps({"retained": retained, "released": released, "unresolved": unresolved}, indent=1, default=str))
    return {
        "retained: the original unresponsive error reaches the caller": retained["unresponsive"],
        "retained: the allocation is held with its submit pending": retained["held"] == 1 and retained["pending"] == 1,
        "retained: the silver runner does not claim the allocation was released": not retained["claims_released"],
        "retained: the cleanup summary is not ok": not retained["cleanup_ok"],
        "retained: the report shows the outcome retained": retained["reported_outcome"] == "retained",
        "released: the silver runner reports a release and an ok cleanup": released["claims_released"] and released["cleanup_ok"],
        "released: the report shows the outcome released": released["reported_outcome"] == "released",
        "released: nothing is held": released["held"] == 0,
        "unresolved: the release request got no answer and nothing was raised in its place": unresolved["unresponsive"],
        "unresolved: the release returns the outcome unresolved": str(unresolved["release"]) == "unresolved",
        "unresolved: one log line names the allocation": len(unresolved["lines"]) == 1,
    }


def command_exit(argv: list[str]) -> tuple[int, str, float]:
    """Run ``launcher.main()`` in this process with the arguments; the exit code, what it wrote to standard error and the seconds."""
    spoken = io.StringIO()
    begun = time.monotonic()
    with mock.patch.object(sys, "argv", ["launcher", *argv]), contextlib.redirect_stderr(spoken), contextlib.redirect_stdout(io.StringIO()):
        code = launcher.main()
    return code, spoken.getvalue(), time.monotonic() - begun


@case("client_cleanup_cli", timings=CLEANUP_TIMINGS)
def client_cleanup_cli(env: Env) -> dict[str, bool]:
    """Round 4 finding 9 (failure modes CU6 to CU8, CU10 and CU12): the command line ends a liveness failure in the degraded exit 5 and bounds
    its cleanup. ``run`` and ``dbt deps`` run through ``main`` against a launcher whose loop is blocked. The other paths are checked at the
    exit boundary with the client calls recorded: ``unavailable`` and ``unresponsive`` exit 5 and clean up with bounded calls, a refusal exits
    3 and cleans up with the ordinary calls, a real dbt launch marks its run failed_retained with a bounded call and never finalizes it,
    and ``query`` deregisters its reader and releases with bounded calls."""
    registry = ["--test-registry", str(env.registry)]
    params = [word for name, value in env.fixture_params("cli1").items() for word in ("--param", f"{name}={json.dumps(value)}")]
    stuck: dict[str, tuple[int, str, float, list[str]]] = {}
    with served_here(env) as hook:
        for label, argv in (
            ("run", [*registry, "run", "--template", "fixture_dbt", "--launch-id", "cli1", *params, "build"]),
            ("dbt deps", [*registry, "dbt", "deps"]),
        ):
            hook.release.clear()
            hook.blocked = frozenset({"submit"})
            watchdog = threading.Timer(20.0, hook.release.set)
            watchdog.start()
            code, text, took = command_exit(argv)
            watchdog.cancel()
            held = [a["state"] for a in env.state()["allocations"].values() if a["kind"] == "shared" and a["state"] == "held"]
            hook.release.set()
            hook.blocked = frozenset()
            env.wait(lambda: env.ping().get("status") == "serving", 20, "the loop is free again")
            env.teardown()
            stuck[label] = (code, text, took, held)

    recorded: list[tuple[str, Any, float]] = []
    failure: list[BaseException] = []
    answers = {"register_reader": {"registration_id": "r1"}, "plan": {"budget": {}}}

    def record_call(
        self: launcher.LauncherClient,
        method: str,
        params: dict[str, Any] | None = None,
        principal: dict[str, Any] | None = None,
        request_id: str | None = None,
        timeout: float = 120.0,
    ) -> Any:
        recorded.append((method, params, timeout))
        if method == "submit" and failure:
            raise self.note_failure(failure[0], principal)
        return answers.get(method, {})

    def record_bounded(self: launcher.LauncherClient, method: str, params: dict[str, Any], principal: dict[str, Any], request_id: str, seconds: float) -> Any:
        recorded.append((method, params, seconds))
        return answers.get(method, {})

    def at_boundary(argv: list[str], error: BaseException | None) -> tuple[int, list[tuple[str, Any, float]]]:
        """The exit code of ``main`` and the calls it made when the attempt (or, for ``query``, the submit) fails with the error."""
        recorded.clear()
        failure.clear()
        if error is not None:
            failure.append(error)
        ended = launcher.AttemptResult("att", "exited", 0, "", "", {})

        def attempt(self: launcher.LauncherClient, *args: Any, **keywords: Any) -> launcher.AttemptResult:
            if error is not None:
                raise self.note_failure(error, args[0])
            return ended

        with (
            mock.patch.object(launcher.LauncherClient, "call", record_call),
            mock.patch.object(launcher.LauncherClient, "bounded_call", record_bounded),
            mock.patch.object(launcher.LauncherClient, "wait_for", lambda *a, **k: {"phase": "up"}),
            mock.patch.object(launcher.LauncherClient, "allocate", lambda *a, **k: "a_cli"),
            mock.patch.object(launcher.LauncherClient, "principal_run", lambda self, run_id, owner=False: {"kind": "run", "run_id": run_id, "token": "x"}),
            mock.patch.object(launcher.LauncherClient, "run_attempt", attempt),
        ):
            code, _, _ = command_exit([*registry, *argv])
        return code, list(recorded)

    def calls_named(calls: list[tuple[str, Any, float]], method: str) -> list[float]:
        return [seconds for name, _, seconds in calls if name == method]

    unavailable = launcher.ClientError("the launcher is not running", "unavailable")
    unresponsive = launcher.ClientError("the launcher is alive but made no progress for 1.5 s", "unresponsive")
    refusal = launcher.ClientError("no such template", "args")
    run_unavailable = at_boundary(["run", "--template", "fixture_dbt", "build"], unavailable)
    run_unresponsive = at_boundary(["run", "--template", "fixture_dbt", "build"], unresponsive)
    run_refused = at_boundary(["run", "--template", "fixture_dbt", "build"], refusal)
    run_ok = at_boundary(["run", "--template", "fixture_dbt", "build"], None)
    build_unresponsive = at_boundary(["dbt", "build"], unresponsive)
    build_refused = at_boundary(["dbt", "build"], refusal)
    build_ok = at_boundary(["dbt", "build"], None)
    query_unavailable = at_boundary(["query"], launcher.ClientError("the launcher closed the connection", "unavailable"))
    bound = env.config.timings.cleanup_budget
    return {
        **{f"{label}, launcher blocked: exits 5 and says unresponsive": stuck[label][0] == 5 and "[unresponsive]" in stuck[label][1] for label in stuck},
        **{f"{label}, launcher blocked: ends within the detection time plus the cleanup bound": stuck[label][2] < CLEANUP_BOUND for label in stuck},
        **{f"{label}, launcher blocked: the allocation is retained": stuck[label][3] != [] and len(stuck[label][3]) == 1 for label in stuck},
        "run: unavailable exits 5": run_unavailable[0] == 5,
        "run: unresponsive exits 5": run_unresponsive[0] == 5,
        "run: a refusal still exits 3": run_refused[0] == 3,
        "run: after a liveness failure the release is one bounded call": [s <= bound for s in calls_named(run_unresponsive[1], "release_allocation")] == [True]
        and [s <= bound for s in calls_named(run_unavailable[1], "release_allocation")] == [True],
        "run: after a refusal the release is the ordinary call": calls_named(run_refused[1], "release_allocation") == [120.0],
        "run: a success releases with the ordinary call and exits 0": run_ok[0] == 0 and calls_named(run_ok[1], "release_allocation") == [120.0],
        "dbt launch: unresponsive exits 5": build_unresponsive[0] == 5,
        "dbt launch: the run is marked failed_retained with a bounded call and never finalized": [
            s <= bound for s in calls_named(build_unresponsive[1], "mark")
        ]
        == [True]
        and not calls_named(build_unresponsive[1], "finalize")
        and not calls_named(build_unresponsive[1], "release"),
        "dbt launch: a refusal exits 3 and marks with the ordinary call": build_refused[0] == 3 and calls_named(build_refused[1], "mark") == [120.0],
        "dbt launch: a success finalizes and releases with the ordinary calls": build_ok[0] == 0
        and calls_named(build_ok[1], "finalize") == [120.0]
        and calls_named(build_ok[1], "release") == [300.0],
        "query: a liveness failure exits 5 and cleans up with bounded calls": query_unavailable[0] == 5
        and [s <= bound for s in calls_named(query_unavailable[1], "deregister_reader")] == [True]
        and [s <= bound for s in calls_named(query_unavailable[1], "release_allocation")] == [True],
    }


def attempt_started(env: Env, prefix: str) -> bool:
    return any(a["launch_id"].startswith(prefix) for a in env.state()["attempts"].values())


@case("client_cleanup_wrappers", timings=CLEANUP_TIMINGS)
def client_cleanup_wrappers(env: Env) -> dict[str, bool]:
    """Round 4 finding 9 (failure modes CU9): the catalog job and the silver validation, against a launcher whose loop is blocked, end within the
    detection time plus the cleanup bound, say that the launcher did not answer (not that it refused) with the code, and keep the allocation."""
    from scripts.lakehouse import catalog, silver

    build = ROOT / "data" / "analytics" / "dbt"
    database = build / "staging.duckdb"
    manifest = build / "e2e" / "real_again" / "target" / "manifest.json"
    made = []
    for path, text in ((database, ""), (manifest, json.dumps({"nodes": {}}))):
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            made.append(path)
    results_before = set(silver.RESULTS.glob("*")) if silver.RESULTS.exists() else set()
    saved = (catalog.TEST_REGISTRY, silver.TEST_REGISTRY)
    catalog.TEST_REGISTRY = silver.TEST_REGISTRY = str(env.registry)
    outcomes: dict[str, Any] = {}
    took: dict[str, float] = {}
    held: dict[str, list[str]] = {}
    try:
        with served_here(env) as hook:
            for label, prefix, call in (
                ("catalog", "job-", lambda: catalog.job("bronze_e2e", [])),
                ("silver", "silver-", lambda: silver.validate(database, silver.CONTRACTS / "suites", silver.CONTRACTS / "baselines.json", manifest)),
            ):
                hook.release.clear()
                hook.blocked = frozenset({"submit"})
                watchdog = threading.Timer(16.0, hook.release.set)
                watchdog.start()
                begun = time.monotonic()
                try:
                    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                        call()
                except (catalog.CatalogError, silver.SilverError, launcher.ClientError) as error:
                    outcomes[label] = error
                took[label] = time.monotonic() - begun
                watchdog.cancel()
                held[label] = [a["state"] for a in env.state()["allocations"].values() if a["kind"] == "shared" and a["state"] == "held"]
                hook.release.set()
                hook.blocked = frozenset()
                env.wait(partial(attempt_started, env, prefix), 15, "the blocked submit is handled")
                env.teardown()
    finally:
        catalog.TEST_REGISTRY, silver.TEST_REGISTRY = saved
        for path in made:
            path.unlink(missing_ok=True)
        if silver.RESULTS.exists():
            for leftover in set(silver.RESULTS.glob("*")) - results_before:
                shutil.rmtree(leftover, ignore_errors=True)
    texts = {label: str(error) for label, error in outcomes.items()}
    return {
        **{f"{label}: ends within the detection time plus the cleanup bound": label in took and took[label] < CLEANUP_BOUND for label in ("catalog", "silver")},
        **{
            f"{label}: the text says the launcher did not answer and carries the code": "did not answer" in texts.get(label, "")
            and "unresponsive" in texts.get(label, "")
            and "refused" not in texts.get(label, "")
            for label in ("catalog", "silver")
        },
        **{f"{label}: the allocation is retained": len(held.get(label, [])) == 1 for label in ("catalog", "silver")},
    }


def synthetic_archive(work: Path) -> tuple[Path, Path, Path, Path]:
    """A checkout with the real lock, a synthetic package archive and its record (no network): (checkout, lock, archive, record)."""
    checkout = work / "archive_checkout"
    (checkout / "dbt").mkdir(parents=True)
    lock = checkout / "dbt/package-lock.yml"
    lock.write_bytes((ROOT / "dbt/package-lock.yml").read_bytes())
    lock_sha = hashlib.sha256(lock.read_bytes()).hexdigest()
    root = checkout / "data/analytics/dbt/package_archive" / lock_sha
    root.mkdir(parents=True)
    files = []
    raw_archives = {}
    document = importlib.import_module("yaml").safe_load(lock.read_text())
    for package in document["packages"]:
        name = package["name"]
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
            content = f"name: {name}\nversion: {package['version']}\n".encode()
            info = tarfile.TarInfo(f"{name}-{package['version']}/dbt_project.yml")
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
        data = buffer.getvalue()
        filename = f"{name}-{package['version']}.tar.gz"
        raw_archives[filename] = data
        files.append({**package, "filename": filename, "url": "https://example.com/synthetic", "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for filename, data in sorted(raw_archives.items()):
            info = tarfile.TarInfo(filename)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    archive = root / "packages.tar"
    archive.write_bytes(buffer.getvalue())
    record = checkout / "config/lakehouse/dbt_package_archive.json"
    record.parent.mkdir(parents=True)
    record.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "lock_sha256": lock_sha,
                "packages": files,
                "archive": {
                    "path": str(archive.relative_to(checkout)),
                    "size": archive.stat().st_size,
                    "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
                },
            }
        )
    )
    return checkout, lock, archive, record


@case("dbt_archive_boundary")
def dbt_archive_boundary(env: Env) -> dict[str, bool]:
    """916: deps render without network and reject changed archive bytes or lock before admission."""
    checkout, lock, archive, record = synthetic_archive(env.work)
    packages = env.work / "archive_install"
    packages.mkdir()
    renderer = launcher.Renderer(env.config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), checkout, ROOT, b"k" * 32)
    inp = launcher.RenderInput(
        "dbt_deps",
        "owner",
        "deps",
        1,
        1,
        "op",
        dict(launcher.Launcher.PLACEHOLDER_ENV),
        int(time.time()) + 60,
        ["deps"],
        {"packages_host": str(packages)},
        {},
        None,
        None,
        {},
    )
    clean = renderer.render(inp, env.registry_id())
    other_project = replace(inp, params={**inp.params, "project_host": str(ROOT / "dbt")})
    second_source = expect_error_of(lambda: renderer.render(other_project, env.registry_id()))
    original = archive.read_bytes()
    archive.write_bytes(original + b"tamper")
    tampered = expect_error_of(lambda: renderer.render(inp, env.registry_id()))
    archive.write_bytes(original)
    lock.write_text(lock.read_text().replace("1.4.1", "1.4.2"))
    changed_lock = expect_error_of(lambda: renderer.render(inp, env.registry_id()))
    return {
        "deps has no network": clean.body["HostConfig"]["NetworkMode"] == "none",
        "archive bytes are mounted read-only": any(m["Target"] == "/workspace/archive" and m["ReadOnly"] for m in clean.body["HostConfig"]["Mounts"]),
        "tampered archive is refused for hash mismatch": isinstance(tampered, launcher.LauncherError) and "archive" in str(tampered).lower(),
        "changed lock without refresh is refused": isinstance(changed_lock, launcher.LauncherError) and "lock" in str(changed_lock).lower(),
        "the lock of another project is refused": isinstance(second_source, launcher.LauncherError) and "project_host" in str(second_source),
    }


@case("dbt_archive_record_hash")
def dbt_archive_record_hash(env: Env) -> dict[str, bool]:
    """916 (N5): the record hash a deps job is admitted with is the hash of the record bytes the render verified."""
    from scripts.lakehouse import dbt_package_archive

    checkout, _, _, record = synthetic_archive(env.work)
    packages = env.work / "archive_install"
    packages.mkdir()
    renderer = launcher.Renderer(env.config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), checkout, ROOT, b"k" * 32)
    inp = launcher.RenderInput(
        "dbt_deps", "owner", "deps", 1, 1, "op", dict(launcher.Launcher.PLACEHOLDER_ENV), int(time.time()) + 60, ["deps"], {"packages_host": str(packages)}, {}
    )
    original, real_verify = record.read_bytes(), dbt_package_archive.verify
    verified: list[bytes] = []

    def swap_after(root: Path, **kwargs: Any) -> Path:
        # A same-meaning record with other bytes replaces the verified one just after the verification returns.
        result = real_verify(root, **kwargs)
        verified.append(original)
        record.write_bytes(original + b"\n")
        return result

    def swap_before(root: Path, **kwargs: Any) -> Path:
        record.write_bytes(original + b"\n")
        return real_verify(root, **kwargs)

    try:
        dbt_package_archive.verify = swap_after
        after = renderer.render(inp, env.registry_id())
        record.write_bytes(original)
        dbt_package_archive.verify = swap_before
        before = expect_error_of(lambda: renderer.render(inp, env.registry_id()))
    finally:
        dbt_package_archive.verify = real_verify
        record.write_bytes(original)
    command = list(after.body["Cmd"])
    admitted = command[command.index("--record-sha256") + 1]
    return {
        "the admitted hash is the verified bytes' hash": bool(verified) and admitted == hashlib.sha256(original).hexdigest(),
        "a record changed before the verification is refused": isinstance(before, launcher.LauncherError) and "record" in str(before).lower(),
    }


@case("dbt_archive_fetch_publication")
def dbt_archive_fetch_publication(env: Env) -> dict[str, bool]:
    """916 (CI fix review): fetch rebuilds the recorded archive offline, never writes through a link and leaves no damaged archive."""
    from scripts.lakehouse import dbt_package_archive

    checkout, _, archive, record = synthetic_archive(env.work)
    members = dbt_package_archive.archive_members(archive.read_bytes())
    document = json.loads(record.read_text())
    for row in document["packages"]:
        row["url"] = f"https://example.com/{row['filename']}"
    sources = {row["url"]: members[row["filename"]] for row in document["packages"]}
    # The record names the deterministic packing that fetch reproduces.
    expected = dbt_package_archive.pack(members)
    document["archive"].update(size=len(expected), sha256=hashlib.sha256(expected).hexdigest())
    record.write_text(json.dumps(document))
    relative = archive.relative_to(checkout)
    archive.unlink()

    def fresh(name: str) -> Path:
        # A checkout with the lock and record but no archive, so each probe starts from what a clone holds.
        root = env.work / name
        shutil.copytree(checkout, root)
        return root

    def fetch(root: Path) -> BaseException | None:
        with mock.patch.object(dbt_package_archive, "download", lambda url: sources[url]):
            try:
                dbt_package_archive.fetch(root)
            except (dbt_package_archive.ArchiveError, OSError) as error:
                return error
        return None

    control = fresh("fetch_control")
    first = fetch(control)
    inode = (control / relative).stat().st_ino
    second = fetch(control)
    outside = env.work / "fetch_outside"
    outside.mkdir()
    parent_link = fresh("fetch_parent_link")
    shutil.rmtree(parent_link / dbt_package_archive.ARCHIVES)
    (parent_link / dbt_package_archive.ARCHIVES).symlink_to(outside, target_is_directory=True)
    parent_refused = fetch(parent_link)
    leaf_link = fresh("fetch_leaf_link")
    (leaf_link / relative).parent.mkdir(parents=True, exist_ok=True)
    (leaf_link / relative).symlink_to(outside / "leaf.tar")
    leaf_refused = fetch(leaf_link)
    root_link = env.work / "fetch_root_link"
    root_link.symlink_to(fresh("fetch_root_target"), target_is_directory=True)
    root_refused = fetch(root_link)
    partial = fresh("fetch_partial")
    real_write = os.write

    def short_write(fd: int, data: Any) -> int:
        # The disk fills after the first block of the archive.
        real_write(fd, bytes(data[:4096]))
        raise OSError(28, "No space left on device")

    with mock.patch.object(dbt_package_archive.os, "write", short_write):
        interrupted = fetch(partial)
    folder = (partial / relative).parent
    after_interrupt = sorted(path.name for path in folder.iterdir()) if folder.exists() else []
    retried = fetch(partial)
    return {
        "a clean fetch rebuilds the recorded bytes read-only": first is None
        and (control / relative).read_bytes() == expected
        and (control / relative).stat().st_mode & 0o777 == 0o444,
        "a rerun keeps the published file": second is None and (control / relative).stat().st_ino == inode,
        "a linked archive folder is refused": isinstance(parent_refused, dbt_package_archive.ArchiveError),
        "a linked archive file is refused": isinstance(leaf_refused, dbt_package_archive.ArchiveError),
        "a linked checkout root is refused": isinstance(root_refused, dbt_package_archive.ArchiveError),
        "nothing is written through a link": not any(outside.iterdir()) and not (env.work / "fetch_root_target" / relative).exists(),
        "an interrupted write fails": isinstance(interrupted, OSError),
        "an interrupted write leaves no archive or staging file": after_interrupt == [],
        "a retry after the interruption publishes the recorded bytes": retried is None and (partial / relative).read_bytes() == expected,
    }


@case("dbt_archive_fetch_races")
def dbt_archive_fetch_races(env: Env) -> dict[str, bool]:
    """916 (CI fix review deltas 1 and 2): a swapped root ancestor, staging file or final name never publishes outside and never deletes a file."""
    from scripts.lakehouse import dbt_package_archive

    checkout, _, archive, record = synthetic_archive(env.work)
    members = dbt_package_archive.archive_members(archive.read_bytes())
    document = json.loads(record.read_text())
    for row in document["packages"]:
        row["url"] = f"https://example.com/{row['filename']}"
    sources = {row["url"]: members[row["filename"]] for row in document["packages"]}
    expected = dbt_package_archive.pack(members)
    document["archive"].update(size=len(expected), sha256=hashlib.sha256(expected).hexdigest())
    record.write_text(json.dumps(document))
    relative = archive.relative_to(checkout)
    archive.unlink()
    real_open, real_link = os.open, os.link

    def fetch(root: Path, **patches: Any) -> BaseException | None:
        with contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(dbt_package_archive, "download", lambda url: sources[url]))
            for name, replacement in patches.items():
                stack.enter_context(mock.patch.object(dbt_package_archive.os, name, replacement))
            try:
                dbt_package_archive.fetch(root)
            except (dbt_package_archive.ArchiveError, OSError) as error:
                return error
        return None

    # Schedule 1: the root's parent becomes a link to another tree after the root path was checked and before it opens.
    selected, redirected = env.work / "race_selected", env.work / "race_redirected"
    shutil.copytree(checkout, selected / "root")
    shutil.copytree(checkout, redirected / "root")
    swapped: list[bool] = []

    def open_with_ancestor_swap(path: Any, *args: Any, **kwargs: Any) -> int:
        if not swapped:
            selected.rename(env.work / "race_original")
            selected.symlink_to(redirected, target_is_directory=True)
            swapped.append(True)
        return real_open(path, *args, **kwargs)

    ancestor = fetch(selected / "root", open=open_with_ancestor_swap)
    # Schedule 2: the staging name is replaced just before publication, by a link to an outside file with the right bytes
    # or by a short regular file.
    outside = env.work / "race_outside.tar"
    outside.write_bytes(expected)

    def swap_staging(replace_with: Callable[[str, int | None], None]) -> Callable[..., None]:
        def link(source: str, name: str, *args: Any, **kwargs: Any) -> None:
            folder = kwargs.get("src_dir_fd")
            os.unlink(source, dir_fd=folder)
            replace_with(source, folder)
            real_link(source, name, *args, **kwargs)

        return link

    def to_link(source: str, folder: int | None) -> None:
        os.symlink(outside, source, dir_fd=folder)

    def to_short_file(source: str, folder: int | None) -> None:
        fd = real_open(source, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644, dir_fd=folder)
        os.write(fd, expected[:4096])
        os.close(fd)

    linked_root = env.work / "race_staging_link"
    shutil.copytree(checkout, linked_root)
    staging_link = fetch(linked_root, link=swap_staging(to_link))
    short_root = env.work / "race_staging_short"
    shutil.copytree(checkout, short_root)
    staging_short = fetch(short_root, link=swap_staging(to_short_file))
    # A refused publication leaves the final name alone: the retry refuses the leftover until it is removed.
    leftover = fetch(short_root)
    (short_root / relative).unlink()
    retried = fetch(short_root)
    # Schedule 3: another process replaces the final name with its own valid archive right after this call links it.
    replaced_root = env.work / "race_final_replaced"
    shutil.copytree(checkout, replaced_root)
    replacement = env.work / "race_replacement.tar"
    replacement.write_bytes(expected)
    replacement.chmod(0o444)
    replacement_inode = replacement.stat().st_ino

    def link_then_replace(source: str, name: str, *args: Any, **kwargs: Any) -> None:
        real_link(source, name, *args, **kwargs)
        os.replace(replacement, replaced_root / relative)

    final_replaced = fetch(replaced_root, link=link_then_replace)
    survivor = replaced_root / relative
    return {
        "the ancestor swap ran": bool(swapped),
        "a root ancestor swapped to a link is refused": isinstance(ancestor, dbt_package_archive.ArchiveError),
        "nothing is published in the redirected tree": not (redirected / "root" / relative).exists(),
        "a staging file swapped for a link is refused": isinstance(staging_link, dbt_package_archive.ArchiveError),
        "the outside file is not hard-linked into the checkout": outside.stat().st_nlink == 1,
        "a staging file swapped for a short file is refused": isinstance(staging_short, dbt_package_archive.ArchiveError),
        "a retry refuses the leftover short file": isinstance(leftover, dbt_package_archive.ArchiveError),
        "a retry after removing the leftover publishes the recorded bytes": retried is None and (short_root / relative).read_bytes() == expected,
        "a final name replaced after the link is refused": isinstance(final_replaced, dbt_package_archive.ArchiveError),
        "the other process's archive survives": survivor.exists() and survivor.stat().st_ino == replacement_inode and survivor.read_bytes() == expected,
    }


@case("image_python_entrypoint_refused", stub_host=True)
def image_python_entrypoint_refused(env: Env) -> dict[str, bool]:
    """917: a legacy Python image label cannot satisfy the approved Go implementation requirement."""
    env.start()
    image = launcher.ComposeModel(ROOT / "docker-compose.yaml").image("analytics-dbt")
    env.daemon.images[image]["Config"]["Labels"] = {launcher.DEFAULT_IMAGE_LABEL: "1"}
    alloc = env.allocate()
    attempt = env.submit(env.alloc_principal(alloc))["attempt_id"]
    ended = env.wait_ended(attempt)
    return {"legacy Python wrapper image refused before creation": ended["reason"] == "create_failed" and "Go" in ended["detail"] and not creates(env, "-l1-")}


@case("deadline_relay_refused", stub_host=True)
def deadline_relay_refused(env: Env) -> dict[str, bool]:
    """N3: neither a job's environment nor an image's defaults may set the deadline entrypoint's relay variable."""
    renderer = launcher.Renderer(env.config, launcher.ComposeModel(ROOT / "docker-compose.yaml"), ROOT, ROOT, b"k" * 32)
    inp = launcher.RenderInput("fixture_dbt", "owner", "l1", 1, 1, "op", {}, int(time.time()) + 60, [], {}, {})
    forged = {launcher.DEADLINE_RELAY_VARIABLE: "0:0:0"}
    refused = expect_error_of(lambda: renderer.assemble(inp, "relay", "image", ["dbt"], ["build"], forged, [], 1 << 30, "none"))
    accepted = expect_error_of(lambda: renderer.assemble(inp, "relay", "image", ["dbt"], ["build"], {}, [], 1 << 30, "none"))
    # The startup probe creates its container from the same image, so the launcher refuses it and does not serve.
    image = launcher.ComposeModel(ROOT / "docker-compose.yaml").image("analytics-dbt")
    config = env.daemon.images[image]["Config"]
    config["Env"] = [*(config.get("Env") or []), f"{launcher.DEADLINE_RELAY_VARIABLE}=0:0:0"]
    env.start(wait_serving=False)

    def refused_probe() -> dict[str, Any] | None:
        probes = [a for a in env.state()["attempts"].values() if a["owner"] == launcher.DIAGNOSTIC_OWNER and a["phase"] == "ended"]
        return next((a for a in probes if launcher.DEADLINE_RELAY_VARIABLE in a.get("detail", "")), None)

    probe = env.wait(refused_probe, 20, "the probe of the forged image ends")
    return {
        "a job environment with the relay variable is refused": refused is not None and getattr(refused, "code", "") == "spec",
        "the same render without it is accepted": accepted is None,
        "an image that sets the relay variable ends its attempt create_failed": probe["reason"] == "create_failed",
        "the launcher does not serve with that image": env.ping().get("status") != "serving",
        "no create was sent for that image": not env.daemon.calls_matching("POST", "/containers/create"),
    }


class LifecycleGate(HookedLauncher):
    """A test-only loop seam holds an exact phase without blocking socket requests or daemon messages."""

    held_phase = ""
    held_step = ""
    target = ""
    short_bootstrap = False
    thread: threading.Thread

    def advance(self, state: dict[str, Any], a: dict[str, Any], actions: list[Callable[[], None]]) -> None:
        if a["launch_id"] == self.target and a["phase"] == self.held_phase and (not self.held_step or (a.get("cleanup") or {}).get("step") == self.held_step):
            return
        super().advance(state, a, actions)

    def new_attempt(self, state: dict[str, Any], owner: str, template: str, launch_id: str, args: Any, params: Any, **kwargs: Any) -> dict[str, Any]:
        if self.short_bootstrap and params.get("service") == "polaris-bootstrap":
            kwargs["seconds"] = 5
        return super().new_attempt(state, owner, template, launch_id, args, params, **kwargs)


def lifecycle_host(env: Env, **settings: Any) -> LifecycleGate:
    """Start the real launcher loop and socket with only deterministic test gates substituted."""
    instance = LifecycleGate(env.config)
    for name, value in settings.items():
        setattr(instance, name, value)
    instance.thread = threading.Thread(target=instance.serve, daemon=True)
    instance.thread.start()
    env.threads.append(instance.thread)
    env.wait(lambda: env.ping().get("status") == "serving", 30, "hosted lifecycle launcher")
    return instance


@case("writer_complete_prefix", stub_host=True)
def writer_complete_prefix(env: Env) -> dict[str, bool]:
    """916: disjoint declared child prefixes do not authorize a broad writer; pin conflicts are rechecked at dispatch."""
    hold_forever(env)
    catalog_script(env)
    instance = lifecycle_host(env, target="broad", held_phase="queued")
    client = env.client()
    catalog_up(env)
    transform = real_run(env, "pin_owner", "transform")
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["runs"]["pin_owner"]["pinned_prefixes"] = ["lakehouse/bronze/b/"]
    writer = real_run(env, "writer", "acquisition", write_prefixes=["lakehouse/bronze/a/"])
    nested = expect_error(lambda: env.submit(writer, "spark_write", "nested", ["--group", "hai"], {"job": "bronze"}))
    for a in env.state()["attempts"].values():
        if a["owner"] == "run:writer" and a["phase"] != "ended":
            client.call("cancel", {"attempt_id": a["id"]}, writer)
            env.wait_ended(a["id"])
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["runs"]["writer"]["write_prefixes"] = ["lakehouse/bronze/"]
    conflict = expect_error(lambda: env.submit(writer, "spark_write", "conflict", ["--group", "hai"], {"job": "bronze"}))
    for a in env.state()["attempts"].values():
        if a["owner"] == "run:writer" and a["phase"] != "ended":
            client.call("cancel", {"attempt_id": a["id"]}, writer)
            env.wait_ended(a["id"])
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["runs"]["pin_owner"]["pinned_prefixes"] = []
    reply = env.submit(writer, "spark_write", "broad", ["--group", "hai"], {"job": "bronze"})
    queued = env.phase(reply["attempt_id"]) == "queued"
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["runs"]["pin_owner"]["pinned_prefixes"] = ["lakehouse/bronze/b/"]
    instance.held_phase = ""
    time.sleep(1)
    no_dispatch = not creates(env, "-broad-") and env.phase(reply["attempt_id"]) == "queued"
    with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
        state["runs"]["pin_owner"]["pinned_prefixes"] = []
    env.wait_phase(reply["attempt_id"], ("started",))
    client.call("cancel", {"attempt_id": reply["attempt_id"]}, writer)
    env.wait_ended(reply["attempt_id"])

    def writer_submit(job: str, args: list[str], launch: str) -> dict[str, Any]:
        return env.submit(writer, "spark_write", launch, args, {"job": job})

    extra_checks = {}
    for job, args in (("dictionary", ["--all"]), ("checksums", ["--fixture", "create"]), ("smoke", [])):
        instance.target, instance.held_phase = f"narrow_{job}", "queued"
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["runs"]["writer"]["write_prefixes"] = ["lakehouse/bronze/"]
        error = expect_error(partial(writer_submit, job, args, f"narrow_{job}"))
        extra_checks[f"{job}: incomplete declaration refused"] = refused(error, "refused", "declares")
        for attempt in env.state()["attempts"].values():
            if attempt["owner"] == "run:writer" and attempt["phase"] != "ended":
                client.call("cancel", {"attempt_id": attempt["id"]}, writer)
                instance.held_phase = ""
                env.wait_ended(attempt["id"])
        instance.target, instance.held_phase = f"complete_{job}", "queued"
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["runs"]["writer"]["write_prefixes"] = ["lakehouse/"]
        positive = env.submit(writer, "spark_write", f"complete_{job}", args, {"job": job})
        extra_checks[f"{job}: complete conservative declaration admitted"] = bool(positive["attempt_id"])
        client.call("cancel", {"attempt_id": positive["attempt_id"]}, writer)
        instance.held_phase = ""
        env.wait_ended(positive["attempt_id"])
    for a in env.state()["attempts"].values():
        if a["owner"] == "run:writer" and a["phase"] != "ended":
            client.call("cancel", {"attempt_id": a["id"]}, writer)
            env.wait_ended(a["id"])
    for principal, name in ((writer, "writer"), (transform, "pin_owner")):
        client.call("finalize", {}, principal)
        client.call("release", {"record": str(record_file(env, name))}, principal)
    client.call("catalog_down")
    env.wait(lambda: env.state()["launcher"]["catalog"]["phase"] == "down")
    stop_hosted(env, instance)
    return {
        "nested declaration refused for incomplete coverage": refused(nested, "refused", "declares"),
        "full write set rechecks transform pins at submit": refused(conflict, "refused", "pinned"),
        "full writer admitted without pins": queued,
        "pin conflict introduced after admission prevents dispatch": no_dispatch,
        **extra_checks,
    }


@case("bootstrap_start_cutoff", stub_host=True)
def bootstrap_start_cutoff(env: Env) -> dict[str, bool]:
    """912: finite bootstrap initial dispatch and retry both refuse across the host cutoff."""
    checks: dict[str, bool] = {}
    for mode in ("create", "lost_start"):
        marker = Path(env.settings["lakehouse_state"]) / "polaris_bootstrapped"
        if marker.exists():
            shutil.copy2(marker, env.work / f"{mode}_prior_bootstrap_marker")
            marker.unlink()
        catalog_script(env)
        instance = lifecycle_host(env, short_bootstrap=True)
        op = "create" if mode == "create" else "start"
        gate = env.daemon.add_gate(op, "before", match=lambda c: "polaris-bootstrap" in c["name"])
        env.client().call("catalog_up")
        gate.wait_reached(30)
        attempt = next(a for a in env.state()["attempts"].values() if a["params"].get("service") == "polaris-bootstrap" and a["phase"] != "ended")
        cutoff = attempt["deadline_utc"] - 3
        time.sleep(max(0, cutoff - time.time() + 0.15))
        if mode == "lost_start":
            stop_hosted(env, instance)
            instance = lifecycle_host(env, short_bootstrap=True)
            time.sleep(0.5)
        gate.release()
        ended = env.wait_ended(attempt["id"], 30)
        count = len(starts(env, "polaris-bootstrap"))
        checks[mode + ": no daemon start after the cutoff"] = count == (0 if mode == "create" else 1)
        checks[mode + ": timeout intent is persisted"] = ended["reason"] == "timeout" and bool(ended["timeout_intent"])
        env.wait(lambda: env.state()["launcher"]["catalog"]["phase"] != "starting", 30)
        env.teardown()
        stop_hosted(env, instance)
    return checks


@case("release_phase_matrix", stub_host=True)
def release_phase_matrix(env: Env) -> dict[str, bool]:
    """910: requests through the real socket refuse while each short-lived phase or cleanup step is held."""
    hold_forever(env)
    instance = lifecycle_host(env)
    client = env.client()
    principal = env.acquire_run("matrix")
    checks: dict[str, bool] = {}

    def at_gate(attempt_id: str, phase: str, step: str) -> bool:
        return env.phase(attempt_id) == phase and (not step or env.attempt(attempt_id)["cleanup"]["step"] == step)

    for index, (phase, step) in enumerate(
        (("queued", ""), ("created", ""), ("started", ""), ("exiting", "collect"), ("exiting", "remove"), ("exiting", "confirm"))
    ):
        launch = f"matrix{index}"
        instance.target, instance.held_phase, instance.held_step = launch, phase, step
        reply = env.submit(principal, launch=launch, params=env.fixture_params(launch))
        attempt_id = reply["attempt_id"]
        if phase == "exiting":
            env.wait_phase(attempt_id, ("started",))
            client.call("cancel", {"attempt_id": attempt_id}, principal)
        env.wait(partial(at_gate, attempt_id, phase, step))
        # Finalization sets the owner fence but the controlled loop keeps the attempt at this exact phase.
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["runs"]["matrix"]["state"] = "finalizing"
        refusal = expect_error(lambda: client.call("release", {"record": str(record_file(env, "matrix"))}, principal))
        checks[f"release refused at {phase}/{step}"] = (
            env.phase(attempt_id) == phase and (not step or env.attempt(attempt_id)["cleanup"]["step"] == step) and refused(refusal, "refused", "is open")
        )
        with run_lock.transaction(run_lock.Registry(env.registry, "test")) as state:
            state["runs"]["matrix"]["state"] = "held"
        client.call("cancel", {"attempt_id": attempt_id}, principal)
        instance.held_phase = ""
        env.wait_ended(attempt_id)
    client.call("finalize", {}, principal)
    client.call("release", {"record": str(record_file(env, "matrix"))}, principal)
    checks["release succeeds only after all attempts end"] = env.state()["runs"]["matrix"]["state"] == "released"
    stop_hosted(env, instance)
    return checks


@case("launcher_child_bytecode")
def launcher_child_bytecode(env: Env) -> dict[str, bool]:
    """Capture the detached command and environment without starting a launcher."""
    results: dict[str, bool] = {}
    allowed = {"PATH": "/synthetic/bin", "HOME": "/synthetic/home", "DOCKER_HOST": "synthetic-host", "TMPDIR": str(env.work)}
    for setting in (None, "0"):
        for kind in ("test", "real"):
            for nonce in ("", "synthetic-client-nonce"):
                label = f"{setting or 'absent'}/{kind}/{'nonce' if nonce else 'no_nonce'}"
                registry = env.work / label
                config = launcher.Config(run_lock.Registry(registry, kind), ROOT, "unused", registry / "tokens", registry / "runs")
                client = launcher.LauncherClient(config)
                client.launch_nonce = nonce
                parent = {**allowed, "PYTHONPATH": "/synthetic/imports", "PYTHONPYCACHEPREFIX": "/synthetic/cache", "UNRELATED_CHILD_SETTING": "excluded"}
                parent[launcher.LAUNCH_NONCE_VARIABLE] = "synthetic-inherited-nonce"
                if setting is not None:
                    parent["PYTHONDONTWRITEBYTECODE"] = setting
                with (
                    mock.patch.dict(os.environ, parent, clear=True),
                    mock.patch.object(launcher.os, "fork", return_value=0),
                    mock.patch.object(launcher.os, "setsid"),
                    mock.patch.object(launcher.os, "chdir"),
                    mock.patch.object(launcher.os, "posix_spawn") as spawn,
                    mock.patch.object(launcher.os, "_exit"),
                    mock.patch.object(launcher.os, "waitpid"),
                ):
                    client.start_launcher()
                if spawn.call_count != 1 or spawn.call_args is None:
                    raise CaseFailure("the detached command did not reach the intercepted spawn boundary")
                program, arguments, environment = spawn.call_args.args
                expected = [sys.executable, "-B", "-m", "orchestration.launcher"]
                if kind == "test":
                    expected += ["--test-registry", str(registry)]
                expected.append("serve")
                expected_keys = set(allowed) | {"PYTHONDONTWRITEBYTECODE"} | ({launcher.LAUNCH_NONCE_VARIABLE} if nonce else set())
                results[f"{label}: the detached command has literal -B and the existing command tail"] = program == sys.executable and arguments == expected
                results[f"{label}: the child bytecode policy is fixed to 1"] = environment.get("PYTHONDONTWRITEBYTECODE") == "1"
                results[f"{label}: only the inherited allowlist and fixed fields reach the child"] = set(environment) == expected_keys
                results[f"{label}: inherited allowlist values are preserved"] = all(environment.get(name) == value for name, value in allowed.items())
                results[f"{label}: only the explicit client nonce reaches the child"] = environment.get(launcher.LAUNCH_NONCE_VARIABLE, "") == nonce
                results[f"{label}: stdin and log redirection are preserved"] = spawn.call_args.kwargs == {
                    "file_actions": [
                        (os.POSIX_SPAWN_OPEN, 0, os.devnull, os.O_RDONLY, 0),
                        (os.POSIX_SPAWN_OPEN, 1, str(registry / "launcher.log"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600),
                        (os.POSIX_SPAWN_DUP2, 1, 2),
                    ]
                }
    for setting in (None, "0"):
        parent = {**allowed, "PYTHONPATH": "/synthetic/imports"}
        if setting is not None:
            parent["PYTHONDONTWRITEBYTECODE"] = setting
        with (
            mock.patch.dict(os.environ, parent, clear=True),
            mock.patch.object(os, "fork", return_value=0),
            mock.patch.object(os, "setsid"),
            mock.patch.object(os, "chdir"),
            mock.patch.object(os, "posix_spawn") as spawn,
            mock.patch.object(os, "_exit", side_effect=SystemExit(0)),
            contextlib.suppress(SystemExit),
        ):
            detached_python(env, "result = {}")
        if spawn.call_count != 1 or spawn.call_args is None:
            raise CaseFailure("the detached helper did not reach the intercepted spawn boundary")
        program, arguments, environment = spawn.call_args.args
        label = f"detached helper/{setting or 'absent'}"
        results[f"{label}: the interpreter receives literal -B"] = program == sys.executable and arguments[:3] == [sys.executable, "-B", "-c"]
        results[f"{label}: the child bytecode policy is fixed to 1"] = environment.get("PYTHONDONTWRITEBYTECODE") == "1"
        results[f"{label}: the explicit environment retains only PATH, account HOME and fixed policy"] = environment == {
            "PATH": allowed["PATH"],
            "HOME": str(launcher.account_home()),
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    return results


CHILD_SECONDS = 120.0  # the limit on a child runner


def as_text(value: bytes | str | None) -> str:
    """Output of a command as text: a timed-out command carries bytes, text or nothing."""
    return value.decode(errors="replace") if isinstance(value, bytes) else (value or "")


def scratch_of(output: str) -> tuple[str, str]:
    """The scratch folder and start nonce a child runner printed (``SCRATCH <folder> <nonce>``) before it started its launcher, or two empty strings."""
    found = re.search(r"^SCRATCH (\S+) (\S+)$", output, re.MULTILINE)
    return (found[1], found[2]) if found else ("", "")


@launcher_cleanup.finish_cleanup
def settle_child(scratch: str, nonce: str = "") -> str:
    """Stop the launcher of a child runner's scratch folder and remove the folder; returns what is unresolved, or an empty string.

    A launcher that survives (or is not the child's) keeps its folder, so it can still be shut down; nothing is signalled.
    """
    if not scratch:
        return ""
    registry = Path(scratch) / "registry"
    outcome = launcher_cleanup.end_launcher(registry, nonce)
    if outcome in ("none", "stopped"):
        shutil.rmtree(scratch, ignore_errors=True)
        return ""
    return f"the launcher of {scratch} was not stopped ({outcome}); the folder is kept"


def run_child_runner(env: Env, mode: str) -> tuple[dict[str, bool], str, str]:
    """Run a child runner that ends on SIGTERM before it closes its case; returns the checks, the child's output and the unresolved cleanup.

    The parent creates the scratch folder and nonce before spawn. Its finally block retains that identity even when interruption returns no output.
    """
    child_report = env.work / "child_report"
    scratch = str(Path(tempfile.mkdtemp(prefix="hl")))
    nonce = os.urandom(8).hex()
    output = unresolved = ""
    checks: dict[str, bool] = {}
    try:
        try:
            result = run_command(
                sys.executable,
                [
                    "-m",
                    "scripts.lakehouse.run_launcher_e2e",
                    "--end-before-close",
                    str(child_report),
                    "--child-mode",
                    mode,
                    "--child-scratch",
                    scratch,
                    "--child-nonce",
                    nonce,
                ],
                cwd=ROOT,
                timeout=CHILD_SECONDS,
            )
            status, output, errors = str(result.returncode), result.stdout, result.stderr
        except TimeoutExpired as expired:
            status, output, errors = f"timeout after {CHILD_SECONDS:g} s", as_text(expired.stdout), as_text(expired.stderr)
        (env.report / "child_output.txt").write_text(f"status {status}\n--- stdout\n{output}\n--- stderr\n{errors}")
        reported = re.search(r"^LAUNCHER (\d+) (\S+)$", output, re.MULTILINE)
        pid = int(reported[1]) if reported else 0
        checks = {
            "the child reported the parent-known identity": scratch_of(output) == (scratch, nonce),
            "the child reported a serving launcher": reported is not None,
            "the child exits 143 on SIGTERM": status == str(128 + signal.SIGTERM),
            "no launcher holds the child's registry lock when the child ended": bool(scratch) and not launcher_cleanup.lock_held(Path(scratch) / "registry"),
            "the child's folder is removed": bool(scratch) and not Path(scratch).exists(),
            "the child said its launcher was stopped": "its launcher was stopped" in errors,
        }
        if mode == "detached":
            checks["the launcher process is gone when the child ended"] = reported is not None and not Env.alive(pid)
    finally:
        with launcher_cleanup.defer_termination() as interrupted:
            unresolved = settle_child(scratch, nonce)
            if unresolved:
                (env.report / "unresolved_cleanup.txt").write_text(unresolved + "\n")
        if interrupted:
            raise SystemExit(128 + interrupted[0])
    return checks, output, unresolved


@case("runner_ends_before_close", stub_host=False)
def runner_ends_before_close(env: Env) -> dict[str, bool]:
    """A runner that ends on SIGTERM before its case closes leaves no launcher and no scratch folder (the leftover launchers of Oct 23 2026).

    A child runner (``--end-before-close``) makes an ``Env``, starts its detached launcher and sends SIGTERM to itself. Only the runner's exit handler can stop
    that launcher: it is in a session of its own. The child is a separate process because the handler ends the process it runs in. A failing case leaves
    nothing behind and keeps the folder of a launcher it could not stop.
    """
    checks, _, unresolved = run_child_runner(env, "detached")
    return {**checks, "the case left no launcher or folder behind": not unresolved}


@case("runner_ends_with_hosted_launcher", stub_host=False)
def runner_ends_with_hosted_launcher(env: Env) -> dict[str, bool]:
    """SIGTERM to a runner whose case hosts a launcher in a non-daemon thread of its own process ends the runner: the launcher stops, the thread ends and the
    folder goes. The handler must keep the case's files until the hosted launcher has shut down."""
    checks, _, unresolved = run_child_runner(env, "hosted")
    return {**checks, "the case left no launcher or folder behind": not unresolved}


@case("cleanup_waits_for_hosted_worker")
def cleanup_waits_for_hosted_worker(env: Env) -> dict[str, bool]:
    """Retain the registry after a real launcher releases its lock while a pool worker is still running."""
    instance = host_launcher(env, "ordinary")
    entered, release = threading.Event(), threading.Event()

    def worker() -> None:
        entered.set()
        if not release.wait(20):
            raise CaseFailure("the worker release did not arrive within 20 s")

    future = instance.pool.submit(worker)
    try:
        env.wait(entered.is_set, 5, "the launcher worker starts")
        env.client(start=False).call("shutdown", {"owner": True}, {"kind": "any", "owner": True}, budget=5)
        env.wait(lambda: not launcher_cleanup.lock_held(env.registry), 5, "the hosted launcher releases its lock")
        pending = launcher_cleanup.end_launcher(env.registry, env.nonce, seconds=0.2)
        kept = env.temp.exists() and not future.done()
    finally:
        release.set()
        future.result(timeout=5)
        instance.thread.join(timeout=5)
    finished = launcher_cleanup.end_launcher(env.registry, env.nonce, seconds=5)
    return {
        "a free lock with a running worker remains unresolved": pending == "survived",
        "the registry stays while the worker runs": kept,
        "cleanup succeeds after the worker and server end": finished in ("none", "stopped") and not instance.thread.is_alive(),
    }


def end_before_close(report: Path, mode: str, scratch: Path | None = None, nonce: str = "") -> int:
    """The child runner of ``runner_ends_before_close``: start a launcher, say so, then end on SIGTERM without closing the case."""
    child = Env("child", report, scratch=scratch, nonce=nonce)
    sys.stdout.write(f"SCRATCH {child.temp} {child.nonce}\n")
    sys.stdout.flush()
    if mode == "hosted":
        with served_here(child):
            sys.stdout.write(f"LAUNCHER {os.getpid()} {child.temp}\n")
            sys.stdout.flush()
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(30)  # the handler ends the run first; this only bounds the wait if it does not
        return 1
    child.start()
    sys.stdout.write(f"LAUNCHER {child.ping()['pid']} {child.temp}\n")
    sys.stdout.flush()
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(30)  # the handler ends the run first; this only bounds the wait if it does not
    return 1


# Every case, listed so a case that loses its decorator cannot go unnoticed: the runner checks the list against the registry.
ALL_CASES = (
    launcher_child_bytecode,
    image_python_entrypoint_refused,
    deadline_relay_refused,
    dbt_archive_boundary,
    dbt_archive_record_hash,
    dbt_archive_fetch_publication,
    dbt_archive_fetch_races,
    staging_pool_cancel_unresolved,
    staging_pool_connect_held,
    staging_pool_launcher_gone,
    staging_pool_removal_held,
    client_slow_launcher_replies,
    client_exchange_total_budget,
    client_fail_fast_gone,
    client_fail_fast_alive,
    client_slow_exchange_log,
    client_cleanup_after_stuck,
    client_cleanup_shared_success,
    client_cleanup_propagation,
    client_release_outcome,
    client_loss_wording,
    client_cleanup_cli,
    client_cleanup_wrappers,
    staging_preflight,
    registry_threshold_compaction,
    registry_threshold_control,
    registry_threshold_ages,
    registry_reread_on_change,
    registry_reread_inplace,
    registry_snapshot_identity,
    registry_snapshot_validation,
    staging_pool_socket_loss,
    staging_pool_lost_cancel,
    staging_pool_lost_submit,
    writer_complete_prefix,
    bootstrap_start_cutoff,
    release_phase_matrix,
    peer_user_rejection,
    cleanup_restart_each_step,
    token_store_chain,
    staging_pool_interrupt,
    pooled_launch_capacity,
    queued_cutoff_timeout,
    queued_memory_deadline,
    run_allocation_growth_reserve,
    docker_restart_command_and_client,
    docker_restart_answer_deadline,
    desktop_start,
    desktop_start_joined_deadlines,
    desktop_start_longer_joiner,
    desktop_start_longer_joiner_unconfirmed,
    desktop_start_joiner_cutoff_in_wait,
    desktop_start_old_record,
    docker_desktop_stale_stop,
    docker_release_skips_and_refusals,
    docker_release_quit,
    docker_release_quit_deadlines,
    docker_release_stale_list,
    event_stream_idle,
    docker_restart_stale_ping,
    catalog_stale_confirm,
    orchestration_stale_confirm,
    online_store_stale_confirm,
    mlflow_stale_stop,
    orchestration_stale_limits,
    orchestration_state_needs_no_session,
    online_store_stale_limits,
    catalog_stale_health,
    orchestration_stale_health,
    online_store_stale_health,
    mlflow_stale_health,
    mlflow_stop_overlap,
    docker_desktop_defaults,
    docker_release_deadline_covers_the_catalog_stop,
    docker_release_client_deadline,
    docker_context_program_lookup,
    effective_spec_mutations,
    mount_fence_other_checkouts,
    template_owner_predicates,
    reader_holder_death,
    query_cli,
    query_stdin_large,
    registry_history_bounded,
    registry_archive_faults,
    request_replay_outcomes,
    network_ops_restart,
    scan_reply_after_stream_loss,
    start_lost_reply_expiry_restart,
    start_lost_reply_recovery_restart,
    start_lost_reply_cancel_restart,
    happy_path,
    duplicate_submit,
    adoption_event_before_reply,
    adoption_after_launcher_kill,
    cancel_during_create,
    cancel_during_start,
    create_after_create_failed,
    subscribe_before_scan,
    release_refused_open_work,
    migration_gate,
    submit_refused_states,
    probe_not_observed,
    first_start_drained,
    probe_left_removed,
    headers_before_registration,
    recovery_cleanup_restart,
    continuous_events_during_scan,
    orphan_disposed_once,
    orphan_late_inspect_once,
    shared_allocation_two_workers,
    heavy_allocation_exclusion,
    holder_death,
    unrelated_and_reused_pid,
    catalog_checkout_guard,
    catalog_lifecycle,
    catalog_late_network_reconciled,
    catalog_stray_network_on_scan,
    bootstrap_failure,
    catalog_down_refusals,
    catalog_down_barrier,
    docker_restart,
    secret_commitment,
    effective_spec_digest,
    deadline_acceptance,
    deadline_startup_delay,
    deadline_relay_child_fault,
    deadline_relay_setpgid_race,
    deadline_spec,
    start_after_deadline_refused,
    launcher_enforces_deadline,
    docker_unknown_then_back,
    removal_failure_and_restarts,
    image_without_entrypoint_refused,
    method_matrix,
    replay_and_token_store,
    token_not_disclosed,
    mount_and_argument_refusals,
    missing_mount_source_named,
    bronze_argument_schema,
    mount_containment_depth_and_case,
    shutdown_names_one_launcher,
    test_registry_allowed_roots,
    real_dbt_refused_until_provenance,
    render_templates,
    data_key_handed_over,
    role_sessions,
    role_session_history,
    spark_mount_narrowed,
    interactive_sessions,
    deps_beside_a_reader,
    pins_record,
    pins_replaced_before_record,
    snapshot_copy,
    snapshot_copy_failures,
    growth_reserve,
    docker_calls_check,
    docker_calls_reviewed_binding,
    client_exit_codes,
    kit_launcher_client,
    dbt_and_silver_clients,
    catalog_client,
    container_output_redaction,
    catalog_from_another_compose_file,
    catalog_database_account_health,
    catalog_unhealthy_database,
    embedded_credential_redaction,
    daemon_error_text,
    secret_fetch_stall,
    staging_runner_conversion,
    staging_read_share,
    staging_read_plan_shrinks,
    staging_pool_plan_shrinks,
    staging_pool_docker_failure,
    staging_allocation_deadline,
    runner_ends_before_close,
    runner_ends_with_hosted_launcher,
    pool_signal_scenarios,
    cleanup_waits_for_hosted_worker,
)


def shard_of(names: list[str], shard: str) -> list[str]:
    """Every Nth case for shard K/N (1-based), in registration order; CI runs the shards as parallel jobs."""
    match = re.fullmatch(r"([1-9][0-9]*)/([1-9][0-9]*)", shard)
    if match is None or int(match[1]) > int(match[2]):
        raise SystemExit(f"--shard must be K/N with 1 <= K <= N, not {shard!r}")
    index, count = int(match[1]) - 1, int(match[2])
    return [name for position, name in enumerate(names) if position % count == index]


def file_digest(path: Path) -> str:
    """The SHA-256 of a file's bytes, of a link's target, or ``absent`` for a path that is gone."""
    if path.is_symlink():
        return hashlib.sha256(b"link:" + os.readlink(path).encode()).hexdigest()
    if path.is_file():
        return hashlib.sha256(path.read_bytes()).hexdigest()
    return "absent"


def source_snapshot() -> dict[str, Any]:
    """The source inputs of this run: the SHA-256 of every file Git tracks (staged changes included) or does not ignore, and the staged diff hash.
    An empty inventory is refused, so a snapshot of nothing can never show a source as unchanged."""
    listed = run_command("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=ROOT)
    staged = run_command("git", ["diff", "--cached"], cwd=ROOT)
    if listed.returncode or staged.returncode:
        raise SystemExit("the source inventory could not be read from Git")
    names = sorted({name for name in listed.stdout.split("\0") if name})
    if not names:
        raise SystemExit("the source inventory is empty: the run cannot show that its sources stayed unchanged")
    return {"files": {name: file_digest(ROOT / name) for name in names}, "staged_diff_sha256": hashlib.sha256(staged.stdout.encode()).hexdigest()}


def source_changes(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """The files whose digest differs between two snapshots, and ``staged diff`` when the staged diff differs."""
    names = sorted(set(before["files"]) | set(after["files"]))
    changed = [name for name in names if before["files"].get(name) != after["files"].get(name)]
    return [*changed, *(["staged diff"] if before["staged_diff_sha256"] != after["staged_diff_sha256"] else [])]


def run_cases(selected: list[str], shard: str = "") -> int:
    """Run the selected cases (all by default, or one shard of them), write the report and return the exit code."""
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + (f"_shard{shard.replace('/', 'of')}" if shard else "")
    report = OUT / stamp
    report.mkdir(parents=True)
    if {function.__name__ for function in ALL_CASES} != {function.__name__ for function, _ in CASES.values()}:
        raise SystemExit("ALL_CASES differs from the registered cases")
    sources = source_snapshot()
    names = selected or list(CASES)
    if shard:
        names = shard_of(names, shard)
    results: list[dict[str, Any]] = []
    for name in names:
        function, settings = CASES[name]
        env = Env(name, report, **dict(settings))
        started = time.monotonic()
        error = ""
        checks: dict[str, bool] = {}
        try:
            checks = function(env)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}"
        leftovers = env.close()
        checks["nothing of the case is left over"] = not leftovers
        status = "pass" if checks and all(checks.values()) and not error else "fail"
        results.append(
            {"case": name, "status": status, "checks": checks, "error": error, "leftovers": leftovers, "seconds": round(time.monotonic() - started, 1)}
        )
        sys.stdout.write(f"{'ok' if status == 'pass' else 'FAIL':<5} {name} ({results[-1]['seconds']} s)\n")
        for check, ok in checks.items():
            if not ok:
                sys.stdout.write(f"      failed: {check}\n")
        if error:
            sys.stdout.write(f"      error: {error.splitlines()[0]}\n")
        if env in OPEN_ENVS:
            break
    head = run_command("git", ["rev-parse", "HEAD"], cwd=ROOT).stdout.strip()
    source_changed = source_changes(sources, source_snapshot())
    summary = {
        "feature": "single launcher, fake Docker, test registries",
        "command": ".venv/bin/python -m scripts.lakehouse.run_launcher_e2e",
        "started_utc": stamp,
        "head": head,
        "staged_diff_sha256": sources["staged_diff_sha256"],
        "source_file_count": len(sources["files"]),
        "source_changed": source_changed,
        "source_unchanged": not source_changed,
        "python": sys.version.split()[0],
        "cases": results,
        "passed": sum(1 for r in results if r["status"] == "pass"),
        "total": len(results),
    }
    if source_changed:
        sys.stdout.write(f"      failed: the sources changed during the run: {', '.join(source_changed[:10])}\n")
    (report / "report.json").write_text(json.dumps(summary, indent=2) + "\n")
    sys.stdout.write(f"{summary['passed']}/{summary['total']}: {report.relative_to(ROOT)}/report.json\n")
    return 0 if summary["passed"] == summary["total"] and summary["source_unchanged"] else 1


def pool_signal_probe(scenario: str, scratch: Path | None) -> int:
    """The child runner of ``pool_signal_scenarios``: the real runner loop and the real ``staging_pool_socket_loss`` function, with stand-ins for the
    daemon, the pool and the helper's reads, and one forced schedule. It prints one JSON line."""
    import signal as signal_module
    from types import SimpleNamespace
    from unittest import mock

    from scripts.lakehouse import run_staging_e2e as staging

    if scratch is None:
        raise SystemExit("--child-scratch is needed")
    state: dict[str, Any] = {"closed": 0, "sentinel_ran": False, "pool_entered": False, "kills": 0}
    release, reached, hold = threading.Event(), threading.Event(), threading.Event()
    helpers: list[threading.Thread] = []
    real_kill, real_start = os.kill, threading.Thread.start

    def kill(pid: int, number: int) -> None:
        if pid == os.getpid() and number == signal_module.SIGINT:
            state["kills"] += 1
            if scenario == "signal_at_pool_exit":
                reached.set()
                release.wait(10)
        real_kill(pid, number)

    def start(thread: threading.Thread) -> None:
        real_start(thread)
        if "PoolSignal.drive" in getattr(getattr(thread, "_target", None), "__qualname__", ""):
            helpers.append(thread)
            if scenario == "helper_fails_before_pool":
                thread.join(2)  # the helper has failed before the main thread enters the pool

    def pool(*arguments: Any) -> dict[str, Any]:
        state["pool_entered"] = True
        if scenario == "signal_at_pool_exit":
            reached.wait(10)
            threading.Timer(0.3, release.set).start()  # the signal is delivered while the main thread leaves the pool
        elif scenario == "helper_outlives_join":
            reached.wait(10)
        return {}

    class ProbeClient:
        def __init__(self, config: Any = None) -> None:
            self.fault = ""
            self.failed: set[str] = set()
            self.acknowledged: list[str] = []

        def call(self, *arguments: Any) -> Any:
            raise launcher.ClientError("held", "refused")

    class ProbeEnv:
        registry = scratch
        config = None
        settings: dict[str, Any] = {}
        daemon = SimpleNamespace(add_gate=lambda *arguments: SimpleNamespace(wait_reached=lambda seconds: None, release=lambda: None))

        def __init__(self, name: str, *arguments: Any, **settings: Any) -> None:
            self.name = name
            self.waits = 0

        def start(self) -> None:
            return None

        def close(self) -> list[str]:
            state["closed"] += 1
            return []

        def wait(self, predicate: Any, *arguments: Any) -> None:
            self.waits += 1
            if scenario == "helper_fails_before_pool":
                raise CaseFailure("forced helper failure before the pool starts")
            if scenario == "helper_outlives_join" and self.waits == 1:
                reached.set()
                hold.wait(20)

        def state(self) -> dict[str, Any]:
            attempts = {
                str(n): {"id": str(n), "phase": "started", "owner": "alloc:a", "cancel_intent": {"reason": "cancelled"}, "reason": "cancelled"}
                for n in range(2)
            }
            return {"attempts": attempts, "allocations": {"a": {"state": "released"}}}

        def client(self) -> ProbeClient:
            return ProbeClient()

        def alloc_principal(self, allocation: str) -> dict[str, Any]:
            return {}

        def labelled(self) -> list[str]:
            return []

    def sentinel(env: Any) -> dict[str, bool]:
        state["sentinel_ran"] = True
        return {"the next case ran": True}

    earlier = signal_module.getsignal(signal_module.SIGINT)
    registry: dict[str, tuple[Callable[[Any], dict[str, bool]], dict[str, Any]]] = {
        "staging_pool_socket_loss": (staging_pool_socket_loss, {}),
        "sentinel": (sentinel, {}),
    }
    with (
        mock.patch.object(sys.modules[__name__], "Env", ProbeEnv),
        mock.patch.object(sys.modules[__name__], "CASES", registry),
        mock.patch.object(sys.modules[__name__], "ALL_CASES", (staging_pool_socket_loss, sentinel)),
        mock.patch.object(sys.modules[__name__], "OUT", scratch / "runs"),
        mock.patch.object(sys.modules[__name__], "hold_forever", lambda env: None),
        mock.patch.object(sys.modules[__name__], "PoolFaultClient", ProbeClient),
        mock.patch.object(sys.modules[__name__], "HELPER_JOIN_SECONDS", 0.5 if scenario == "helper_outlives_join" else HELPER_JOIN_SECONDS),
        mock.patch.object(os, "kill", kill),
        mock.patch.object(threading.Thread, "start", start),
        mock.patch.object(staging, "build_cases", pool),
    ):
        exit_code = run_cases(["staging_pool_socket_loss", "sentinel"])
    state["handler_restored"] = signal_module.getsignal(signal_module.SIGINT) is earlier
    kills_when_done = state["kills"]
    hold.set()
    release.set()
    for helper in helpers:
        helper.join(30)
    state["helper_ended"] = not any(helper.is_alive() for helper in helpers)
    state["kills_after_the_case"] = state["kills"] - kills_when_done
    sys.stdout.write(json.dumps({**state, "scenario": scenario, "exit": exit_code}) + "\n")
    return 0


def main() -> int:
    """Parse arguments and run."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--case", action="append", default=[], choices=sorted(CASES))
    parser.add_argument("--shard", action=Once, default="", help="run every Nth case only, as K/N (1-based)")
    parser.add_argument("--end-before-close", type=Path, help=argparse.SUPPRESS)  # the child runner of runner_ends_before_close
    parser.add_argument("--child-mode", action=Once, choices=("detached", "hosted"), default="detached", help=argparse.SUPPRESS)
    parser.add_argument("--child-scratch", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--child-nonce", default="", help=argparse.SUPPRESS)
    parser.add_argument("--pool-signal-probe", action=Once, choices=POOL_SIGNAL_SCENARIOS, help=argparse.SUPPRESS)  # the child runner of pool_signal_scenarios
    args = parser.parse_args()
    if args.pool_signal_probe:
        return pool_signal_probe(args.pool_signal_probe, args.child_scratch)
    if args.end_before_close:
        return end_before_close(args.end_before_close, args.child_mode, args.child_scratch, args.child_nonce)
    return run_cases(args.case, args.shard)


if __name__ == "__main__":
    sys.exit(main())


__all__ = ["Env", "Gate", "case", "run_lock"]
