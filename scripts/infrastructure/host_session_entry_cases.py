"""Host session cases through the real entry point: ``python -m scripts.infrastructure.host_session <command>`` in a child process.

The in-process cases import ``host_session`` as ``scripts.infrastructure.host_session``. The command line runs the same file as ``__main__``, and
``aws_tasks`` then imports a second copy of it, so a class that the two copies each define is two classes. These cases start the command as it is
started and put the AWS stand-in under it with ``host_session_entry_stand_in`` (a ``sitecustomize.py`` that replaces only the configuration, the Terraform
outputs, the ``aws`` program and the clock). The child's exit code, output and end state are the evidence. The plants harness sets
``HOST_SESSION_ENTRY_SOURCE``, which the child inherits, so the child loads the planted source.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from scripts.infrastructure.host_session_entry_stand_in import RESULT, SCENARIO
from scripts.infrastructure.host_session_new_account_stand_in import PUBLISHED
from scripts.infrastructure.host_session_stand_in import GROUP
from scripts.lakehouse.aws_catalog_setup import IDENTITIES
from scripts.process import CompletedProcess, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
READER = "stand_in_job_read_silver_host_dev"
SITE = "from scripts.infrastructure.host_session_entry_stand_in import install\n\ninstall()\n"
CHILD_SECONDS = 120
FIRST_CODE = ("--code-run", "20261230T000000Z-00000001", "--code-sha256", "a" * 64, "--new-databases", "--keep-on")
HOST_COMMAND = re.compile(r"^next_command_\d+: bash scripts/host\.sh (.+)$", re.MULTILINE)


def entry_variables(
    root: Path,
    faults: tuple[str, ...] = (),
    tasks: tuple[dict[str, Any], ...] = (),
    host_on: bool = True,
    stage: str = "dev",
    group: tuple[int, bool] | None = None,
    first_start: bool = False,
    absent: tuple[str, ...] = (),
    folder: Path | None = None,
    **replies: Any,
) -> dict[str, str]:
    """The environment variables that put the stand-in under a child of ``root``. ``group`` is the desired capacity and whether an instance is there, when they
    do not follow ``host_on``. ``first_start`` gives the stacks, the empty databases and the missing catalog of a new account. Its state stays in ``folder``
    (a folder of ``root`` unless given): a later command with the same folder finds the host as the earlier one left it. ``absent`` names Terraform outputs and
    one-shot tasks that no stack has yet. ``replies`` are answers that replace those of the stand-in: ``group_reply`` and ``code_task``."""
    (root / "sitecustomize.py").write_text(SITE, encoding="utf-8")
    scenario = {"faults": list(faults), "tasks": list(tasks), "host_on": host_on, "environment": stage, "group": group}
    scenario |= {"first_start": first_start, "absent": list(absent), "folder": str(folder or root / "new_account")} | replies
    return {"PYTHONPATH": f"{root}{os.pathsep}{REPO_ROOT}", SCENARIO: json.dumps(scenario), RESULT: str(root / "result.json")}


def end_state(root: Path) -> dict[str, Any]:
    """The end state that the child of ``root`` wrote, empty when it wrote none."""
    result = root / "result.json"
    return json.loads(result.read_text(encoding="utf-8")) if result.exists() else {}


def entry(*arguments: str, **scenario: Any) -> tuple[CompletedProcess[str], dict[str, Any]]:
    """Run ``python -m scripts.infrastructure.host_session`` with ``arguments`` against the stand-in; the answer is the finished child and its end state
    (empty when the child wrote none). ``scenario`` holds the arguments of ``entry_variables``."""
    with tempfile.TemporaryDirectory(prefix="host_session_entry_") as directory:
        root = Path(directory)
        environment = {**os.environ, **entry_variables(root, **scenario)}
        finished = run_command(sys.executable, ["-m", "scripts.infrastructure.host_session", *arguments], cwd=REPO_ROOT, env=environment, timeout=CHILD_SECONDS)
        return finished, end_state(root)


def host_is_on(state: dict[str, Any]) -> bool:
    return state.get("desired") == 1 and state.get("instance_up") is True


def host_is_off(state: dict[str, Any]) -> bool:
    return state.get("desired") == 0 and state.get("instance_up") is False


def clean(finished: CompletedProcess[str]) -> bool:
    """True when the command ended without a Python traceback: every failure is a named line, never an escaped exception."""
    return "Traceback" not in finished.stderr and "Traceback" not in finished.stdout


def stop_without_a_job_task_turns_the_host_off() -> dict[str, bool]:
    finished, state = entry("stop")
    return {
        "the command exits 0": finished.returncode == 0,
        "the check says that no job task runs": "job_tasks: no job task is running" in finished.stdout,
        "the host is off and verified": host_is_off(state) and "host_off_verified" in finished.stdout,
    }


def stop_refuses_while_a_job_task_runs() -> dict[str, bool]:
    finished, state = entry("stop", tasks=({"family": READER, "ends_at": None},))
    return {
        "the command exits 1 with a named refusal": finished.returncode == 1 and "stop failed: HostSessionError stop refused" in finished.stderr,
        "the refusal names the task family": READER in finished.stderr,
        "no traceback": clean(finished),
        "nothing was changed and the host is on": host_is_on(state) and not state.get("writes"),
    }


def stop_waits_for_a_job_task_and_then_stops() -> dict[str, bool]:
    finished, state = entry("stop", "--wait-seconds", "120", tasks=({"family": READER, "ends_at": 40},))
    return {
        "the command exits 0": finished.returncode == 0 and clean(finished),
        "the task is printed and the wait reported": READER in finished.stdout and "stop_waiting" in finished.stdout,
        "the host is off and verified": host_is_off(state) and "host_off_verified" in finished.stdout,
    }


def stop_retries_a_transient_describe_failure() -> dict[str, bool]:
    finished, state = entry("stop", "--wait-seconds", "60", faults=("describe_tasks_failure:1",), tasks=({"family": READER, "ends_at": 20},))
    return {
        "the command exits 0": finished.returncode == 0,
        "no traceback": clean(finished),
        "the stop went on after the failed listing and the task ended": host_is_off(state) and "host_off_verified" in finished.stdout,
    }


def stop_refuses_cleanly_when_the_listing_fails() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    three = tuple({"family": READER, "ends_at": None} for _ in range(3))
    for label, arguments in (("without a wait", ()), ("with a wait", ("--wait-seconds", "60"))):
        finished, state = entry("stop", *arguments, faults=("page_size:1", "repeat_token"), tasks=three)
        checks |= {
            f"{label}: a repeated page token exits 1 with a named refusal": finished.returncode == 1
            and "stop refused" in finished.stderr
            and "could not be listed" in finished.stderr
            and "repeated a page token" in finished.stderr,
            f"{label}: a repeated page token ends in no traceback": clean(finished),
            f"{label}: a repeated page token changes nothing and the host is on": host_is_on(state) and not state.get("writes"),
        }
    finished, state = entry("stop", faults=("describe_tasks_failure:1",), tasks=({"family": READER, "ends_at": None},))
    checks |= {
        "without a wait, one failed describe refuses with a named reason": finished.returncode == 1
        and "stop refused" in finished.stderr
        and "could not be listed" in finished.stderr
        and "describe-tasks reported failures" in finished.stderr,
        "without a wait, one failed describe ends in no traceback": clean(finished),
        "without a wait, one failed describe changes nothing": host_is_on(state) and not state.get("writes"),
    }
    return checks


def stop_force_skips_the_check() -> dict[str, bool]:
    finished, state = entry("stop", "--force-stop", tasks=({"family": READER, "ends_at": None},))
    return {
        "the command exits 0": finished.returncode == 0,
        "the skipped check is reported": "stop_forced" in finished.stdout and "--force-stop" in finished.stdout,
        "the host is off and verified": host_is_off(state) and "host_off_verified" in finished.stdout,
    }


def refresh_names_a_listing_failure_instead_of_a_traceback() -> dict[str, bool]:
    finished, state = entry("refresh", faults=("describe_tasks_failure:1",), tasks=({"family": READER, "ends_at": None},))
    return {
        "the command exits 1": finished.returncode == 1,
        "the failure is a named line": "refresh failed:" in finished.stderr and "describe-tasks reported failures" in finished.stderr,
        "no traceback": clean(finished),
        "nothing was changed": host_is_on(state) and not state.get("writes"),
    }


def first_start_check_passes_on_a_host_at_zero() -> dict[str, bool]:
    finished, state = entry("first-start-check", host_on=False, first_start=True)
    return {
        "the command exits 0 and says that the first start can run": finished.returncode == 0 and finished.stdout.startswith("first_start_ready: "),
        "nothing was changed and the host is off": host_is_off(state) and state["writes"] == [],
    }


def first_start_check_refuses_every_other_state() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    stop = "run bash scripts/host.sh stop and then scripts/infrastructure/owner/code_checkout.sh --first-start again"
    services, jobs = (f'run bash scripts/infrastructure/terraform.sh --{stack} plan -out "$PWD/plans/{stack}.tfplan"' for stack in ("services", "jobs"))
    for label, code, words, scenario in (
        ("a host that is on", 1, ("desired capacity 1, group instances 1", stop), {}),
        ("a host that starts", 1, ("desired capacity 1, group instances 0", stop), {"group": (1, False)}),
        ("a host that stops", 1, ("desired capacity 0, group instances 1", stop), {"group": (0, True)}),
        ("no code one-shot", 1, ("the code one-shot task definition is not registered", services), {"host_on": False, "absent": ("code_fetch",)}),
        ("no services stack", 2, ("service_names", services), {"host_on": False, "absent": ("service_names", "one_shot_run_task")}),
        ("no features task", 1, ("the jobs stack has no features host task", jobs), {"host_on": False, "absent": ("host_run_tasks",)}),
    ):
        finished, state = entry("first-start-check", first_start=True, **scenario)
        checks |= {
            f"{label}: the command exits {code} with one line that names the cause and the next command": finished.returncode == code
            and finished.stderr.count("\n") == 1
            and all(word in finished.stderr for word in ("nothing was changed", *words)),
            f"{label}: nothing was changed and nothing is called ready": state.get("writes") == [] and "first_start_ready" not in finished.stdout,
        }
    return checks


def first_start_check_refuses_every_other_answer_about_the_host() -> dict[str, bool]:
    """Only a reply that names the asked group, a capacity of 0 and an empty list of instances says that the host is at zero."""
    checks: dict[str, bool] = {}
    zero: dict[str, Any] = {"AutoScalingGroupName": GROUP, "DesiredCapacity": 0, "Instances": []}
    for label, words, reply in (
        ("no list of instances", "lacks Instances", {name: zero[name] for name in zero if name != "Instances"}),
        ("a null list of instances", "invalid Instances", zero | {"Instances": None}),
        ("instances that are no list", "invalid Instances", zero | {"Instances": {}}),
        ("a capacity of false", "invalid DesiredCapacity", zero | {"DesiredCapacity": False}),
        ("a capacity as a text", "invalid DesiredCapacity", zero | {"DesiredCapacity": "0"}),
        ("a capacity with a fraction", "invalid DesiredCapacity", zero | {"DesiredCapacity": 0.0}),
        ("a null capacity", "invalid DesiredCapacity", zero | {"DesiredCapacity": None}),
        ("no capacity", "lacks DesiredCapacity", {name: zero[name] for name in zero if name != "DesiredCapacity"}),
        ("another group", "names another group", zero | {"AutoScalingGroupName": "stand-in-other-group"}),
        ("no group name", "lacks AutoScalingGroupName", {name: zero[name] for name in zero if name != "AutoScalingGroupName"}),
        ("a group that is a text", "AutoScalingGroups", GROUP),
    ):
        finished, state = entry("first-start-check", first_start=True, host_on=False, group_reply=reply)
        checks |= {
            f"{label}: the command exits 1 with one line that names the answer": finished.returncode == 1
            and finished.stderr.count("\n") == 1
            and all(word in finished.stderr for word in ("nothing was changed", "the answer about the host group", words)),
            f"{label}: nothing was changed and nothing is called ready": state.get("writes") == [] and "first_start_ready" not in finished.stdout,
        }
    return checks


def every_command_refuses_a_task_definition_that_is_no_name() -> dict[str, bool]:
    checks: dict[str, bool] = {}
    for label, task in (
        ("null", {"task_definition": None}),
        ("an empty text", {"task_definition": ""}),
        ("a number", {"task_definition": 7}),
        ("a text of spaces", {"task_definition": "   "}),
        ("a name with a space", {"task_definition": "stand-in code-fetch"}),
        ("a name with a null character", {"task_definition": "stand-in\0code-fetch"}),
        ("a name with a line end", {"task_definition": "stand-in-code-fetch\n"}),
        ("a name that is too long", {"task_definition": "a" * 256}),
        ("an empty object", {"task_definition": {}}),
        ("a missing field", {}),
        ("a task that is no object", "stand-in-code-fetch"),
    ):
        for command in ("first-start-check", "start"):
            finished, state = entry(command, first_start=True, host_on=False, code_task=task)
            checks |= {
                f"{command}, {label}: the configuration is refused in one line that names the task": finished.returncode == 2
                and finished.stderr.count("\n") == 1
                and finished.stderr.startswith("configuration: The one_shot_run_task output names no task definition for code_fetch."),
                f"{command}, {label}: nothing was changed": state.get("writes") == [] and "first_start_ready" not in finished.stdout,
            }
    return checks


def first_start_without_a_catalog_names_the_commands_that_end_in_the_reload() -> dict[str, bool]:
    """The way of a new account on one host that keeps its state: the start, every command that it prints one after the other, a stop with data and a start
    before the first features run, and one start after it."""
    with tempfile.TemporaryDirectory(prefix="host_session_new_account_") as directory:
        folder = Path(directory) / "new_account"

        def run(*arguments: str) -> tuple[CompletedProcess[str], dict[str, Any]]:
            return entry(*arguments, first_start=True, host_on=False, folder=folder)

        first, begun = run("start", *FIRST_CODE)
        printed = [shlex.split(line) for line in HOST_COMMAND.findall(first.stdout)]
        early, _ = run("catalog-setup", "catalog")
        setup = [run(*words)[0] for words in printed[:-1]]
        reload, reloaded = run(*(printed[-1] if printed else ["status"]))
        stopped, ended = run("stop")
        again, restarted = run("start")
        (folder / PUBLISHED).touch()
        served, loaded = run("start")
    principals = [words[words.index("--identity") + 1] for words in printed if "--identity" in words]
    return {
        "the start ends in success with the code in place and the host on": first.returncode == 0
        and first.stderr == ""
        and "code_verified: " in first.stdout
        and host_is_on(begun),
        "it says that the catalog does not exist and launches no reload": "catalog_absent: " in first.stdout and begun["reloads"] == 0,
        "it prints the bootstrap, the catalog, every principal and then the reload": [words[:2] for words in printed[:2]]
        == [["bootstrap", "--again"], ["catalog-setup", "catalog"]]
        and sorted(principals) == sorted(IDENTITIES)
        and len(printed) == len(IDENTITIES) + 3
        and printed[-1] == ["start", "--catalog-recovery"],
        "a catalog step before the bootstrap is refused": early.returncode == 1 and "Polaris refused the root credentials" in early.stderr,
        "every printed setup command ends well in the printed order": bool(setup) and all(finished.returncode == 0 for finished in setup),
        "the printed start then ends in success at once and says that the features tables do not exist yet": reload.returncode == 0
        and reloaded.get("online") == []
        and reload.stdout.count("features_tables_absent: ") == 1
        and "catalog_absent" not in reload.stdout,
        "no printed line sends the reader to a features run first": "features run" not in first.stdout,
        "a stop then takes the final dump": stopped.returncode == 0
        and ended.get("dumps") == [0]
        and "final_backup_taken" in stopped.stdout
        and host_is_off(ended)
        and ended["running"] == [],
        "the next plain start needs no option and no features run": again.returncode == 0 and restarted.get("online") == [] and host_is_on(restarted),
        "a start after the first features run loads every online set": served.returncode == 0
        and loaded.get("online") == ["m1", "m2", "m4"]
        and served.stdout.count("online_store_reloaded: ") == 3
        and "features_tables_absent" not in served.stdout,
    }


def a_stop_after_a_first_start_ends_although_the_dump_is_refused() -> dict[str, bool]:
    """The dump script refuses a database without tables, and Polaris makes its tables only at its bootstrap. The stop must end and leave a host that starts."""
    with tempfile.TemporaryDirectory(prefix="host_session_new_account_") as directory:
        folder = Path(directory) / "new_account"
        settings: dict[str, Any] = {"first_start": True, "host_on": False, "folder": folder}
        failed, kept = entry("start", *FIRST_CODE, faults=("never_stable",), **settings)
        early, off = entry("stop", **settings)
        begun, _ = entry("start", *FIRST_CODE, **settings)
        stopped, ended = entry("stop", **settings)
        ready, _ = entry("first-start-check", **settings)
        again, restarted = entry("start", *FIRST_CODE, **settings)
    return {
        "a start whose services never settle fails and keeps the host on": failed.returncode == 1 and "host_kept_on" in failed.stdout and host_is_on(kept),
        "the stop after it ends in success with the host off and no dump": early.returncode == 0
        and host_is_off(off)
        and off["dumps"] == []
        and off["running"] == [],
        "the same command then ends in success": begun.returncode == 0,
        "the stop with a catalog database without tables ends in success with the host off": stopped.returncode == 0
        and host_is_off(ended)
        and ended["running"] == [],
        "the dump script refused that database and the stop says so": ended["dumps"] == [1]
        and ended["tables"]["polaris"] == 0
        and ended["tables"]["airflow"] > 0
        and "final_backup_failed: " in stopped.stdout
        and "final_backup_taken" not in stopped.stdout,
        "the host is ready for the same command, which ends in success again": ready.returncode == 0 and again.returncode == 0 and host_is_on(restarted),
    }


CASES: dict[str, Callable[[], dict[str, bool]]] = {
    "entry_stop_without_a_job_task_turns_the_host_off": stop_without_a_job_task_turns_the_host_off,
    "entry_stop_refuses_while_a_job_task_runs": stop_refuses_while_a_job_task_runs,
    "entry_stop_waits_for_a_job_task_and_then_stops": stop_waits_for_a_job_task_and_then_stops,
    "entry_stop_retries_a_transient_describe_failure": stop_retries_a_transient_describe_failure,
    "entry_stop_refuses_cleanly_when_the_listing_fails": stop_refuses_cleanly_when_the_listing_fails,
    "entry_stop_force_skips_the_check": stop_force_skips_the_check,
    "entry_refresh_names_a_listing_failure_instead_of_a_traceback": refresh_names_a_listing_failure_instead_of_a_traceback,
    "entry_first_start_check_passes_on_a_host_at_zero": first_start_check_passes_on_a_host_at_zero,
    "entry_first_start_check_refuses_every_other_state": first_start_check_refuses_every_other_state,
    "entry_first_start_check_refuses_every_other_answer": first_start_check_refuses_every_other_answer_about_the_host,
    "entry_first_start_refuses_a_task_definition_that_is_no_name": every_command_refuses_a_task_definition_that_is_no_name,
    "entry_first_start_without_a_catalog": first_start_without_a_catalog_names_the_commands_that_end_in_the_reload,
    "entry_first_start_stop_with_empty_databases": a_stop_after_a_first_start_ends_although_the_dump_is_refused,
}
