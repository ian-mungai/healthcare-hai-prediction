"""Host session cases for ``refresh`` (new code on a running host), for the services state serial and for ``status`` with a service ECS does not have.

Every case builds a stand-in host, starts it with the real ``Session`` and then runs the command under test, so the checks see exactly what the command
sent after the host was on.
"""

from __future__ import annotations

import importlib
import json
import tempfile
from collections.abc import Callable
from dataclasses import replace
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration.ecs_adapter import FamilyNames
from scripts.acquisition.s3_store import AwsCli
from scripts.infrastructure.host_session import Clock, HostSessionError, Names, Session
from scripts.infrastructure.host_session_stand_in import (
    CLUSTER,
    CODE_FETCH_FAMILY,
    CONFIGURATION,
    FAMILIES,
    GROUP,
    OPENMETADATA_FAMILY,
    OPENMETADATA_SERVICE,
    PROFILE,
    PROJECT,
    PROVIDER,
    REGION,
    RELOAD_FAMILY,
    SERVICES,
    StandInHost,
)
from scripts.process import CompletedProcess, TimeoutExpired

CASE_ERRORS = (AssertionError, LookupError, StopIteration, TypeError, ValueError, AttributeError, NameError, HostSessionError)
JOB_NAMES = FamilyNames.deployment("stand_in", "dev")
SERIAL = 241
CODE_RUN = "20261115T120000Z-abcdef01"
OLD_RUN = "20261114T120000Z-abcdef00"
CODE_SHA = "a" * 64
OLD_SHA = "b" * 64
NEW_SERVICE = "stand-in-streamlit"
WRITE_OPERATIONS = {"set-desired-capacity", "run-task", "update-service"}


def module() -> Any:
    """The ``host_session`` module as it is loaded now (a plant replaces it in ``sys.modules``)."""
    return importlib.import_module("scripts.infrastructure.host_session")


def build(faults: set[str] | None = None, code_fetch: bool = True, checkout: str | None = None) -> tuple[StandInHost, Session, list[str]]:
    """A stand-in host with the catalog service and the code one-shot, and a session whose names carry the state serial, the features task of the online
    store reload and the job prefix. A host that shows a checkout has the run ID ``OLD_RUN`` recorded beside it, as an install leaves it."""
    host, lines = StandInHost(faults, openmetadata=True, code_fetch=code_fetch, checkout=checkout, code_run=OLD_RUN if checkout else None), list[str]()
    cli = AwsCli(CONFIGURATION, host.runner)
    names = replace(importlib.import_module("scripts.infrastructure.host_session_cases").names(True, code_fetch, True), state_serial=SERIAL)
    marker = Path(tempfile.mkdtemp(prefix="host_session_refresh_case_")) / "polaris_bootstrap.launched"
    session = Session(cli, names, Clock(lambda: host.now, host.advance), marker, lines.append, job_names=JOB_NAMES)
    return host, session, lines


def running(faults: set[str] | None = None, code_fetch: bool = True, checkout: str | None = OLD_SHA) -> tuple[StandInHost, Session, list[str]]:
    """The same, after a successful ``start`` on a host that shows the older code ``OLD_SHA``; the report lines start empty again."""
    host, session, lines = build(faults, True, checkout)
    session.start()
    if not code_fetch:
        session.names = replace(session.names, one_shot={key: value for key, value in session.names.one_shot.items() if key != "code_fetch"})
    lines.clear()
    return host, session, lines


def failure(action: Callable[[], object]) -> str | None:
    """The message of the HostSessionError the action raised, or None."""
    try:
        action()
    except HostSessionError as error:
        return str(error)
    return None


def after(host: StandInHost, count: int) -> list[dict[str, Any]]:
    """The calls the stand-in saw after the first ``count`` calls."""
    return host.log[count:]


def writes(calls: list[dict[str, Any]]) -> list[str]:
    """The operations of ``calls`` that change state."""
    return [entry["operation"] for entry in calls if entry["operation"] in WRITE_OPERATIONS]


def families_run(calls: list[dict[str, Any]]) -> list[str]:
    """The task definitions that RunTask calls of ``calls`` launched, in order."""
    return [entry["options"]["--task-definition"][0] for entry in calls if entry["operation"] == "run-task"]


def refresh_places_code_and_redeploys_every_named_service() -> dict[str, bool]:
    host, session, lines = running()
    count = len(host.log)
    session.refresh((CODE_RUN, CODE_SHA))
    calls = after(host, count)
    updates = [entry["options"]["--service"][0] for entry in calls if entry["operation"] == "update-service"]
    steps = {line.split(":", 1)[0] for line in lines}
    return {
        "no call changes the desired capacity": "set-desired-capacity" not in writes(calls) and host.desired == 1,
        "the one-shots run in start's order, one reload per online set before the catalog bootstrap": families_run(calls)
        == [FAMILIES["host_prepare"], CODE_FETCH_FAMILY, CODE_FETCH_FAMILY, *[RELOAD_FAMILY] * len(module().online_sets()), OPENMETADATA_FAMILY],
        "the host shows the requested code": host.checkout == CODE_SHA,
        "every service of the state is redeployed, postgres first": updates[0] == SERVICES["postgres"]
        and sorted(updates) == sorted([*SERVICES.values(), OPENMETADATA_SERVICE]),
        "the catalog service is set back to one task": any(
            entry["options"].get("--desired-count") == ["1"] for entry in calls if entry["operation"] == "update-service"
        ),
        "every service is stable with one task": all(service["running"] == 1 and service["state"] == "COMPLETED" for service in host.services.values()),
        "each step is named as start names it": {
            "services_state",
            "refresh_checked",
            "host_prepare",
            "code_verified",
            "services_stable",
            "openmetadata_bootstrap",
        }
        <= steps,
        "the state serial is printed": any(line.startswith(f"services_state: serial {SERIAL}") for line in lines),
        "the output names no ARN, account ID or instance ID": not any("arn:aws" in line or "111111111111" in line or "i-stand-in" in line for line in lines),
    }


def refresh_reloads_the_online_store() -> dict[str, bool]:
    host, session, lines = running()
    host.online.clear()  # every service is redeployed, the online store included, and the store keeps no snapshot
    host.reloads.clear()
    session.refresh((CODE_RUN, CODE_SHA))
    sets = module().online_sets()
    broken, failing, failed_lines = running()
    broken.faults.add(f"reload_fails:{sets[0]}")
    message = failure(partial(failing.refresh, (CODE_RUN, CODE_SHA)))
    bare, without, _ = running()
    without.names = replace(without.names, reload=None)
    count = len(bare.log)
    refused = failure(partial(without.refresh, (CODE_RUN, CODE_SHA)))
    return {
        "each online set is reloaded once": [item["model"] for item in host.reloads] == sets,
        "each reload starts after every service is stable": bool(host.reloads) and all(item["services_stable"] for item in host.reloads),
        "each set is online with the code of the refresh": host.online == dict.fromkeys(sets, (CODE_RUN, CODE_SHA)),
        "each reload is reported": [line for line in lines if line.startswith("online_store_reloaded")] == [f"online_store_reloaded: {name}" for name in sets],
        "a failed reload fails the refresh by name and leaves the host on": message is not None
        and f"online store reload of set {sets[0]} failed" in message
        and broken.desired == 1
        and any(line.startswith("refresh_failed") for line in failed_lines),
        "a stack without the features task is refused before anything changes": refused is not None
        and "features host task" in refused
        and not writes(after(bare, count)),
    }


def refresh_without_code_checks_the_existing_checkout() -> dict[str, bool]:
    host, session, lines = running(checkout=CODE_SHA)
    count = len(host.log)
    session.refresh()
    calls = after(host, count)
    return {
        "the code one-shot runs twice, to read the run record and as a check": families_run(calls).count(CODE_FETCH_FAMILY) == 2,
        "the report names the recorded run": any(line == f"code_identity: {OLD_RUN}" for line in lines),
        "the checkout is unchanged": host.checkout == CODE_SHA,
        "every service is stable": all(service["state"] == "COMPLETED" for service in host.services.values()),
    }


def refresh_refuses_code_the_stack_cannot_place() -> dict[str, bool]:
    host, session, _ = running(code_fetch=False)
    count = len(host.log)
    message = failure(lambda: session.refresh((CODE_RUN, CODE_SHA)))
    return {
        "refresh names the missing code one-shot": message is not None and "code_fetch" in message,
        "nothing changes": not writes(after(host, count)) and host.desired == 1,
    }


def refresh_refuses_a_host_that_is_not_one_registered_instance() -> dict[str, bool]:
    never_started, session_a, _ = build()
    message_a = failure(session_a.refresh)
    registering, session_b, _ = build({"never_register"})
    registering.autoscaling_set_desired_capacity({"--desired-capacity": ["1"]})
    message_b = failure(session_b.refresh)
    elsewhere, session_c, _ = build({"other_provider"})
    elsewhere.autoscaling_set_desired_capacity({"--desired-capacity": ["1"]})
    elsewhere.advance(200)
    message_c = failure(session_c.refresh)
    return {
        "a host that is off is refused and start is named": message_a is not None and "start" in message_a,
        "an instance that has not registered is refused": message_b is not None and "start" in message_b,
        "an instance outside the capacity provider is refused": message_c is not None and "capacity provider" in message_c,
        "no refusal changes anything": not writes(never_started.log) and not writes(registering.log) and not writes(elsewhere.log),
        "the desired capacity is left as it was": never_started.desired == 0 and registering.desired == 1 and elsewhere.desired == 1,
    }


def refresh_refuses_while_a_job_task_runs() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, family in (("a reader", JOB_NAMES.of("read_silver")), ("a writer", JOB_NAMES.of("write_gold"))):
        host, session, lines = running()
        arn = host.add_task(family)
        count = len(host.log)
        message = failure(partial(session.refresh, (CODE_RUN, CODE_SHA)))
        checks |= {
            f"{label} task refuses the refresh and is named by family and ID suffix": message is not None and family in message and arn[-8:] in message,
            f"{label} task: no task, deployment or capacity change follows": not writes(after(host, count)) and host.desired == 1,
            f"{label} task: the output names no ARN": not any("arn:aws" in line for line in lines) and "arn:aws" not in (message or ""),
        }
    other, session, _ = running()
    other.add_task("other_job_read_silver_host_dev")
    other.add_task(SERVICES["polaris"], group=f"service:{SERVICES['polaris']}")
    session.refresh()
    checks["service tasks and the tasks of another project do not refuse it"] = all(service["state"] == "COMPLETED" for service in other.services.values())
    return checks


def refresh_failure_leaves_the_host_on() -> dict[str, bool]:
    faults = {
        "host_prepare exits 2": "exit_code:host_prepare=2",
        "the code task exits 1": "exit_code:code_fetch=1",
        "the services never become stable": "never_stable",
    }
    checks: dict[str, bool] = {}
    for label, fault in faults.items():
        host, session, lines = running()
        host.faults.add(fault)
        count = len(host.log)
        message = failure(partial(session.refresh, (CODE_RUN, CODE_SHA)))
        checks |= {
            f"{label}: refresh fails": message is not None,
            f"{label}: the host stays on and no capacity call is made": host.desired == 1
            and host.instance_up_at is not None
            and "set-desired-capacity" not in writes(after(host, count)),
            f"{label}: the failure is reported as a refresh failure that leaves the host on": any(
                line.startswith("refresh_failed") and "stays on" in line for line in lines
            )
            and not any(line.startswith("host_off") for line in lines),
        }
    host, session, lines = running({"exit_code:openmetadata_bootstrap=1"})
    session.refresh()
    checks["a failed catalog bootstrap is reported and does not fail the refresh"] = any(line.startswith("openmetadata_bootstrap_failed") for line in lines)
    return checks


def refresh_refuses_a_service_that_ecs_does_not_have() -> dict[str, bool]:
    host, session, lines = running()
    session.names = replace(session.names, services={**session.names.services, "streamlit": NEW_SERVICE})
    count = len(host.log)
    message = failure(lambda: session.refresh((CODE_RUN, CODE_SHA)))
    return {
        "refresh names the absent service and the state serial": message is not None and NEW_SERVICE in message and str(SERIAL) in message,
        "nothing is launched or deployed": not writes(after(host, count)),
        "the serial is printed before the refusal": any(line.startswith(f"services_state: serial {SERIAL}") for line in lines),
    }


def status_reports_an_absent_service_by_name() -> dict[str, bool]:
    host, session, _ = running()
    session.names = replace(session.names, services={**session.names.services, "streamlit": NEW_SERVICE})
    report = session.status()
    erroring, failing, _ = running()
    erroring.faults.add("describe_services_error")
    other = failure(failing.status)
    stable = failure(session.services_stable)
    return {
        "status answers instead of raising": isinstance(report, dict),
        "the absent service is named": report.get("absent_services") == [NEW_SERVICE],
        "the services ECS has are still counted": sorted(report["services"]) == sorted([*SERVICES.values(), OPENMETADATA_SERVICE]),
        "the state serial is part of the answer": report.get("services_state_serial") == SERIAL,
        "a describe-services failure of another kind still fails": other is not None
        and "ecs describe-services: the failures hold an entry other than MISSING" in other
        and erroring.desired == 1,
        "the stability wait still refuses an absent service": stable is not None and NEW_SERVICE in stable,
    }


def status_without_a_missing_service_names_none() -> dict[str, bool]:
    host, session, _ = running()
    report = session.status()
    return {"no service is reported absent": report.get("absent_services") == []}


def the_services_state_serial_is_read_through_terraform() -> dict[str, bool]:
    """The serial comes from ``terraform state pull`` in the services folder, so a local file and a remote backend work alike. The local file is never read."""
    host_session = module()
    platform = {
        "cluster_name": {"value": CLUSTER},
        "host_autoscaling_group_name": {"value": GROUP},
        "ec2_capacity_provider_name": {"value": PROVIDER},
        "project_tag": {"value": PROJECT},
    }
    services = {
        "service_names": {"value": {"postgres": "q"}},
        "one_shot_run_task": {"value": {key: {"task_definition": family} for key, family in FAMILIES.items()}},
    }
    directory = Path(tempfile.mkdtemp(prefix="host_session_state_"))
    pulls: list[tuple[Path, list[str]]] = []

    def serial(pull: Any) -> Any:
        """The serial that ``load_names`` reports when ``state pull`` answers with ``pull`` (a document, or an error that it raises)."""

        def terraform(folder: Path, arguments: list[str], *_: object, **__: object) -> dict[str, Any]:
            if arguments[:2] == ["state", "pull"]:
                pulls.append((folder, arguments))
                if isinstance(pull, Exception):
                    raise pull
                return dict(pull)
            return platform if folder == host_session.PLATFORM_DIRECTORY else services

        with mock.patch.object(host_session, "SERVICES_DIRECTORY", directory), mock.patch.object(host_session, "terraform_document", terraform):
            return host_session.load_names({}, serial=True).state_serial

    remote = serial({"version": 4, "serial": SERIAL, "lineage": "x"})
    (directory / "terraform.tfstate").write_text(json.dumps({"serial": 1}), encoding="utf-8")
    local = serial({"version": 4, "serial": SERIAL, "lineage": "x"})
    boolean = serial({"serial": True})
    text = serial({"serial": "241"})
    unreadable = serial(host_session.ConfigurationError("The services state could not be read."))
    return {
        "a state with no local file (a remote backend) gives its serial": remote == SERIAL,
        "terraform decides, not a local file that differs": local == SERIAL,
        "a serial that is not a whole number is unknown": boolean is None and text is None,
        "a state that cannot be read, or is empty, is unknown and not an error": unreadable is None,
        "the state is pulled in the services folder": bool(pulls)
        and all(folder == directory and arguments == ["state", "pull"] for folder, arguments in pulls),
    }


def the_services_state_serial_is_opt_in_bounded_and_never_a_synthetic_zero() -> dict[str, bool]:
    """Only the commands that print or record the serial read it, and the read has a short bound of its own inside the time the caller has left. The ECS task
    cleanup never reads it, so it keeps its two Terraform lookups and all its time. The empty state that Terraform makes up for a missing remote object
    (serial 0, no lineage, no resources) is no serial."""
    host_session = module()
    renderer = importlib.import_module("scripts.infrastructure.render_platform_config")
    settings = {"aws_profile": PROFILE, "aws_region": REGION}
    started: list[tuple[list[str], float]] = []
    answers: dict[str, Any] = {"state": {"version": 4, "serial": SERIAL, "lineage": "x", "resources": []}, "list": (0, "")}

    def fake_run(program: str, argv: Any, *, env: Any, timeout: float) -> CompletedProcess[str]:
        started.append((list(argv), timeout))
        if "list" in argv:
            code, text = answers["list"]
            return CompletedProcess([program, *argv], code, "", text)
        if "state" in argv and isinstance(answers["state"], BaseException):
            raise answers["state"]
        return CompletedProcess([program, *argv], 0, json.dumps(answers["state"]), "")

    def serial(remaining: Callable[[], float] | None = None) -> Any:
        started.clear()
        with mock.patch.object(renderer, "run_command", fake_run):
            return host_session.services_state_serial(settings, remaining)

    unbounded = serial()
    unbounded_timeout = started[0][1] if started else None
    roomy = serial(lambda: 100.0)
    roomy_timeout = started[0][1] if started else None
    tight = serial(lambda: 5.0)
    tight_timeout = started[0][1] if started else None
    spent = serial(lambda: 0.0)
    spent_started = len(started)
    answers["state"] = TimeoutExpired(["terraform"], 15)
    slow = serial(lambda: 100.0)
    answers["state"] = {"version": 4, "serial": 0, "lineage": "", "outputs": {}, "resources": []}
    answers["list"] = (1, "No state file was found!")
    synthetic = serial()
    answers["list"] = (0, "")
    written_empty = serial()
    written_calls = [argv[-1] for argv, _ in started]
    ticks = iter((100.0, 102.0, 103.0))
    with mock.patch.object(host_session.time, "monotonic", lambda: next(ticks)):
        written_timeout = serial(lambda: 5.0)
    written_timeouts = [timeout for _, timeout in started]
    answers["list"] = (1, "Error: Failed to load state: access denied")
    unlisted = serial()
    answers["list"] = (0, "")
    answers["state"] = {"version": 4, "serial": 9, "lineage": "persisted", "outputs": {}, "resources": []}
    persisted_empty = serial()
    platform = {
        "cluster_name": {"value": CLUSTER},
        "host_autoscaling_group_name": {"value": GROUP},
        "ec2_capacity_provider_name": {"value": PROVIDER},
        "project_tag": {"value": PROJECT},
    }
    services = {
        "service_names": {"value": {"postgres": "q"}},
        "one_shot_run_task": {"value": {key: {"task_definition": family} for key, family in FAMILIES.items()}},
    }
    pulls: list[bool] = []

    def terraform(folder: Path, arguments: list[str], *_: object, **__: object) -> dict[str, Any]:
        if arguments[:2] == ["state", "pull"]:
            pulls.append(True)
            return {"serial": SERIAL, "lineage": "x"}
        return platform if folder == host_session.PLATFORM_DIRECTORY else services

    with mock.patch.object(host_session, "terraform_document", terraform):
        plain = host_session.load_names({}, lambda: 100.0)
        plain_pulls = len(pulls)
        asked = host_session.load_names({}, lambda: 100.0, serial=True)
    routed: dict[str, Any] = {}

    class Recorder:
        def __init__(self, *_: object) -> None:
            pass

        def start(self, *_: object, **__: object) -> None:
            pass

        refresh = dev_session = bootstrap = catalog_setup = stop = explain_failures = start

        def status(self) -> dict[str, Any]:
            return {}

    def opened(*arguments: Any, **options: Any) -> Recorder:
        routed["last"] = (arguments, options)
        return Recorder()

    wanted: dict[str, bool] = {}
    reloads: dict[str, bool] = {}
    with mock.patch.object(host_session, "open_session", opened), mock.patch.object(host_session, "install_termination_handler", lambda: lambda: None):
        for command in ("start", "stop", "bootstrap", "status", "refresh", "session"):
            try:
                host_session.main([command])
            except SystemExit:
                continue
            arguments, options = routed["last"]
            wanted[command] = bool(options.get("serial", arguments[1] if len(arguments) > 1 else False))
            reloads[command] = bool(options.get("reload", arguments[0] if arguments else False))
    return {
        "a lookup without a caller deadline gets the short bound": unbounded == SERIAL and unbounded_timeout == host_session.SERIAL_SECONDS,
        "a lookup under a long deadline gets the short bound, not the whole time left": roomy == SERIAL and roomy_timeout == host_session.SERIAL_SECONDS,
        "a lookup under a short deadline gets only the time left": tight == SERIAL and tight_timeout == 5.0,
        "a lookup with no time left starts no process": spent is None and spent_started == 0,
        "a pull that outruns its bound is an unknown serial, not an error": slow is None,
        "the empty state that Terraform makes up for a missing object is no serial": synthetic is None,
        "a persisted state with serial 0 and no lineage keeps its serial, as state list shows it exists": written_empty == 0
        and written_calls == ["pull", "list"],
        "the second lookup shares the bound of the first": written_timeout == 0 and written_timeouts == [5.0, 3.0],
        "a state list that fails for another reason is an unknown serial": unlisted is None,
        "a persisted state with no resources keeps its serial": persisted_empty == 9,
        "load_names reads no serial unless asked": plain.state_serial is None and plain_pulls == 0 and asked.state_serial == SERIAL and len(pulls) == 1,
        "only status, refresh and session ask for the serial": wanted
        == {"start": False, "stop": False, "bootstrap": False, "status": True, "refresh": True, "session": True},
        "only the commands that reload the online store read the jobs outputs": reloads
        == {"start": True, "stop": False, "bootstrap": False, "status": False, "refresh": True, "session": True},
    }


def refresh_command_line() -> dict[str, bool]:
    host_session = module()
    called: list[dict[str, Any]] = []
    outcome: dict[str, Any] = {"raise": None}

    class Recorder:
        def __init__(self, *_: object) -> None:
            pass

        def refresh(self, code: tuple[str, str] | None = None) -> None:
            called.append({"code": code})
            if outcome["raise"] is not None:
                raise outcome["raise"]

        def explain_failures(self, _: str) -> None:
            pass

    def exit_code(argv: list[str]) -> int:
        try:
            return int(host_session.main(argv))
        except SystemExit as error:
            return int(error.code or 0)

    refused = {
        "a run ID without a digest": ["refresh", "--code-run", CODE_RUN],
        "a digest without a run ID": ["refresh", "--code-sha256", CODE_SHA],
        "a malformed run ID": ["refresh", "--code-run", "latest", "--code-sha256", CODE_SHA],
        "a malformed digest": ["refresh", "--code-run", CODE_RUN, "--code-sha256", "A" * 64],
        "the keep-on option, which refresh does not have": ["refresh", "--keep-on"],
    }
    with mock.patch.object(host_session, "open_session", Recorder), mock.patch.object(host_session, "install_termination_handler", lambda: lambda: None):
        codes = {name: exit_code(argv) for name, argv in refused.items()}
        refused_calls = len(called)
        plain = exit_code(["refresh"])
        pair = exit_code(["refresh", "--code-run", CODE_RUN, "--code-sha256", CODE_SHA])
        outcome["raise"] = host_session.HostSessionError("refresh refused: a job task is running")
        failed = exit_code(["refresh"])
    settings = {"aws_profile": PROFILE, "aws_region": REGION, "project_name": "stand_in", "environment": "dev"}
    names = Names(CLUSTER, GROUP, PROVIDER, PROJECT, {"postgres": "q"}, {}, None)
    with (
        mock.patch.object(host_session, "load_configuration", lambda *_: (settings, None)),
        mock.patch.object(host_session, "load_names", lambda *_, **__: names),
    ):
        opened = host_session.open_session()
    return {
        **{f"{name} is a usage error": code == 2 for name, code in codes.items()},
        "a refused option opens no session": refused_calls == 0,
        "refresh without code reaches the session with no code": plain == 0 and called[0] == {"code": None},
        "a well-formed pair reaches refresh as the code to place": pair == 0 and called[1] == {"code": (CODE_RUN, CODE_SHA)},
        "a refused refresh exits 1": failed == 1,
        "the session knows the job family names of the project and environment": opened.job_names == JOB_NAMES,
    }


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "refresh_places_code_and_redeploys_every_named_service": refresh_places_code_and_redeploys_every_named_service,
    "refresh_reloads_the_online_store": refresh_reloads_the_online_store,
    "refresh_without_code_checks_the_existing_checkout": refresh_without_code_checks_the_existing_checkout,
    "refresh_refuses_code_the_stack_cannot_place": refresh_refuses_code_the_stack_cannot_place,
    "refresh_refuses_a_host_that_is_not_one_registered_instance": refresh_refuses_a_host_that_is_not_one_registered_instance,
    "refresh_refuses_while_a_job_task_runs": refresh_refuses_while_a_job_task_runs,
    "refresh_failure_leaves_the_host_on": refresh_failure_leaves_the_host_on,
    "refresh_refuses_a_service_that_ecs_does_not_have": refresh_refuses_a_service_that_ecs_does_not_have,
    "status_reports_an_absent_service_by_name": status_reports_an_absent_service_by_name,
    "status_without_a_missing_service_names_none": status_without_a_missing_service_names_none,
    "the_services_state_serial_is_read_through_terraform": the_services_state_serial_is_read_through_terraform,
    "the_services_state_serial_is_opt_in_bounded_and_never_a_synthetic_zero": the_services_state_serial_is_opt_in_bounded_and_never_a_synthetic_zero,
    "refresh_command_line": refresh_command_line,
}
