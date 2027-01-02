"""Plant one defect at a time in ``host_session``, in ``ecs_answers``, in the group signal test and in the reload check and require the cases to catch each.

Run: ``.venv/bin/python -m scripts.infrastructure.host_session_plants``. Each plant replaces one piece of a module's source in memory (the file stays
unchanged) and reruns the cases. A plant is caught when a check fails or a case raises. The reload plants load the planted ``online_reload`` in place of the
module and rerun the E34 reload cases. The group signal plants load the planted test module in place of ``host_session_group_signal`` and rerun the terminal
interrupt case. The plants run side by side, each in a new process, so no plant runs beside a module that an earlier one loaded. The run exits 1 when any
plant survives, when its text is not found, when the cases fail on the unchanged source, because they would then fail for every plant, or when a host
session plant changes what the unchanged source of another group shows.
"""

from __future__ import annotations

import contextlib
import importlib
import importlib.util
import io
import multiprocessing
import os
import re
import sys
import tempfile
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from unittest import mock

from scripts import data_key
from scripts.infrastructure.host_session_stand_in import STAND_IN_DATA_KEY

MODULE = "scripts.infrastructure.host_session"
SOURCE = Path(__file__).with_name("host_session.py")
ANSWERS_MODULE = "scripts.infrastructure.ecs_answers"
ANSWERS_SOURCE = Path(__file__).with_name("ecs_answers.py")
RELOAD_MODULE = "scripts.features.online_reload"
RELOAD_SOURCE = Path(__file__).parents[1] / "features" / "online_reload.py"
SIGNAL_MODULE = "scripts.infrastructure.host_session_group_signal"
SIGNAL_SOURCE = Path(__file__).with_name("host_session_group_signal.py")
ENTRY_SOURCE = "HOST_SESSION_ENTRY_SOURCE"  # host_session_entry_stand_in.SOURCE: the child process loads this file as host_session
# These cases start child processes: the command line, or the databases script.
SLOW_CASES = ("entry_", "session_command_line", "terminal_interrupt_during_host_off", "restore_start_decides_from", "restore_the_starts_after_new_databases")
WORKERS = min(8, os.cpu_count() or 1)
GROUPS = ("host session", "group signal", "reload", "answers")
SIGNAL_CUT = "lets a signal cut the host off after a catalog drain"  # this host session plant fails the terminal interrupt case of the group signal too
KILL_AFTER_REAP = ("with contextlib.suppress(ProcessLookupError, PermissionError):", "    os.killpg(driver.pid, signal.SIGKILL)")


def insert_before(pattern: str, lines: tuple[str, ...], last: bool = False) -> Callable[[str], str]:
    """A plant that inserts ``lines`` before the first (or last) source line that matches ``pattern``, at the indentation of that line."""

    def plant(source: str) -> str:
        found = list(re.finditer(rf"^(?P<indent>[ ]*){pattern}", source, flags=re.MULTILINE))
        if not found:
            return source
        chosen = found[-1 if last else 0]
        return source[: chosen.start()] + "".join(f"{chosen['indent']}{line}\n" for line in lines) + source[chosen.start() :]

    return plant


def replace_once(old: str, new: str) -> Callable[[str], str]:
    """A plant that replaces the first occurrence of ``old`` with ``new``."""
    return lambda source: source.replace(old, new, 1)


# Each plant of the group signal test restores a signal that follows the reap: in the cleanup of the caller after the driver was supervised (the
# place where the first version of the test sent it), at the end of the case, and in the cleanup of the driver after its own reap.
SIGNAL_PLANTS: dict[str, Callable[[str], str]] = {
    "kills the group in the caller after the driver was supervised": insert_before(r"status = driver\.status$", KILL_AFTER_REAP),
    "kills the group at the end of the case": insert_before(r"return facts$", KILL_AFTER_REAP),
    "kills the group in the cleanup of the supervising helper": insert_before(r"return driver$", KILL_AFTER_REAP),
    "kills the group between the driver runs": insert_before(r"facts: dict\[str, Any\] = \{$", KILL_AFTER_REAP),
    "kills the group after the cleanup reap": replace_once(
        "        if self.reap():\n            return\n", "        if self.reap():\n            os.killpg(self.pid, signal.SIGKILL)\n            return\n"
    ),
}

PLANTS: dict[str, tuple[str, str]] = {
    "drops tag propagation": ('"TASK_DEFINITION"', '"NONE"'),
    "starts a second one-shot task": ("        if running:\n", "        if False:\n"),
    "reuses a running task of another run or digest": ("        if running and not self.same_code(key, running, overrides):\n", "        if False:\n"),
    "launches before the running task of other code stopped": (
        'self.wait(f"{key} running task stop", lambda: self.all_stopped(running), seconds, TASK_POLL_SECONDS)',
        "pass",
    ),
    "runs the one-shot's calls without its deadline": (
        "        self.deadline = end if outer is None else min(end, outer)\n        try:\n            return self.run_one_shot(",
        "        try:\n            return self.run_one_shot(",
    ),
    "compares only the run ID": ('CODE_ENVIRONMENT = ("CODE_RUN_ID", "CODE_SHA256", "CODE_MODE")', 'CODE_ENVIRONMENT = ("CODE_RUN_ID", "CODE_MODE")'),
    "compares only the digest": ('CODE_ENVIRONMENT = ("CODE_RUN_ID", "CODE_SHA256", "CODE_MODE")', 'CODE_ENVIRONMENT = ("CODE_SHA256", "CODE_MODE")'),
    "leaves the host on after a failure": (
        "            try:\n                self.host_off()\n            except HostSessionError",
        "            try:\n                pass\n            except HostSessionError",
    ),
    "lets a second signal cut the cleanup short": (
        "            with deferred_signals(self.signal_held):\n                self.host_off()",
        "            self.host_off()",
    ),
    "leaves the host on after a failed bootstrap": ('self.stop_after_failure("bootstrap", keep_on)', "pass"),
    "ignores an interruption": (
        '        finally:\n            if not succeeded:\n                self.stop_after_failure("start", keep_on)',
        '        except HostSessionError:\n            self.stop_after_failure("start", keep_on)\n            raise',
    ),
    "ignores the termination signal": ("raise TerminationRequested(signal.Signals(number).name)", "return"),
    "skips host off after an interrupted catalog drain": (
        "        try:\n            try:\n                self.final_backup()\n            finally:\n                self.openmetadata_stop()\n"
        "            unwinding = False\n"
        "        finally:\n            with deferred_signals(self.signal_held):\n"
        '                self.host_off()\n            self.settle_launches("stop", keep_error=unwinding)',
        '        self.final_backup()\n        self.openmetadata_stop()\n        self.host_off()\n        self.settle_launches("stop", keep_error=False)',
    ),
    SIGNAL_CUT: (
        "        finally:\n            with deferred_signals(self.signal_held):\n                self.host_off()\n"
        '            self.settle_launches("stop", keep_error=unwinding)',
        '        finally:\n            self.host_off()\n            self.settle_launches("stop", keep_error=unwinding)',
    ),
    "takes no final dump at a stop": ("                self.final_backup()\n            finally:", "                pass\n            finally:"),
    "skips the catalog drain after an interrupted final dump": (
        "            finally:\n                self.openmetadata_stop()",
        "            finally:\n                pass",
    ),
    "launches the final dump beside the running backup service": (
        'self.wait("backup service stop", lambda: self.service_stopped(service) and self.tasks_stopped(service), FINAL_BACKUP_HOLD_SECONDS, POLL_SECONDS)',
        "pass",
    ),
    "lets a failed final dump hold the host": ('self.final_backup_outcome = f"failed: {problem}"', "raise"),
    "does not report an interrupted final dump": (
        '        except (KeyboardInterrupt, TerminationRequested):\n            self.final_backup_outcome = "interrupted"',
        '        except ():\n            self.final_backup_outcome = "interrupted"',
    ),
    "swallows an interrupt of the final dump": ('is never restored")\n            raise\n', 'is never restored")\n'),
    "dumps while the postgres setup is unfinished": ("            if not self.postgres_setup():", "            if False:"),
    "leaves the backup service at zero at the next start": ("key in {OPENMETADATA_SERVICE, POSTGRES_BACKUP}", "key == OPENMETADATA_SERVICE"),
    "dumps in the cleanup before the services were stable": (
        "            if self.services_ready:\n                self.cleanup_final_backup()",
        "            self.cleanup_final_backup()",
    ),
    "dumps when the failed host is kept on": (
        '            if keep_on:\n                self.cleanup_outcome = "kept_on"',
        '            if keep_on:\n                self.final_backup(FINAL_BACKUP_FAILURE_SECONDS)\n                self.cleanup_outcome = "kept_on"',
    ),
    "waits for the final dump without a deadline": (
        "self.one_shot(POSTGRES_FINAL_BACKUP, seconds, self.final_backup_overrides())",
        "self.one_shot(POSTGRES_FINAL_BACKUP, 10**7, self.final_backup_overrides())",
    ),
    "launches the final dump without a task ID": (
        "self.one_shot(POSTGRES_FINAL_BACKUP, seconds, self.final_backup_overrides())",
        "self.one_shot(POSTGRES_FINAL_BACKUP, seconds)",
    ),
    "launches the final dump by its family, not the checked revision": ("            definition or family,\n", "            family,\n"),
    "forgets the checked revision of the final dump": ("        self.final_definition = arn", '        self.final_definition = ""'),
    "dumps without checking the scripts of the task definition": ("            self.check_final_backup_scripts()\n", ""),
    "dumps with scripts of an earlier release": ("        if stale:\n", "        if False:\n"),
    "lets an unreadable script raise out of the check": (
        "        except (OSError, ValueError) as error:\n            raise HostSessionError(\n",
        "        except ():\n            raise HostSessionError(\n",
    ),
    "lets a failed cleanup dump stop the host-off": (
        "        except Exception as error:\n            self.final_backup_outcome",
        "        except ():\n            self.final_backup_outcome",
    ),
    "gives the interval backup service back after a refused host-off": (
        "            if refused_by_provider(error):\n                self.resume_interval_backup()",
        "            pass",
    ),
    "gives the interval backup service back after an unanswered host-off": (
        "            if refused_by_provider(error):\n                self.resume_interval_backup()",
        "            self.resume_interval_backup()",
    ),
    "forgets the count of the interval backup service before the scale-down write": (
        "            self.backup_hold = (service, was)  # kept before the write: a reply",
        "            pass  # kept before the write: a reply",
    ),
    "keeps the interval backup service off after a refused final launch": (
        "                    self.final_task_open = False  # the provider refused the launch and ECS shows no task of the family",
        "                    pass",
    ),
    "gives the interval backup service back after a refused launch while a task of the family is listed": (
        "refused_by_provider(error) and not self.family_tasks_running(family):",
        "refused_by_provider(error):",
    ),
    "gives the interval backup service back while the final task may run": (
        "        if self.backup_hold is None or self.final_task_open:",
        "        if self.backup_hold is None:",
    ),
    "forgets that the final task ended": ("        if key == POSTGRES_FINAL_BACKUP:\n            self.final_task_open = False\n", ""),
    "lets a failed recovery replace the host-off refusal": (
        '        except HostSessionError as error:\n            self.step("backup_service_restore_failed"',
        '        except ():\n            self.step("backup_service_restore_failed"',
    ),
    "gives the interval backup service back with no count it had": ("        self.backup_hold = (service, was)", "        self.backup_hold = (service, 1)"),
    "calls a final dump taken with one container missing": ("        if absent and all(code == 0 for code in exits.values()):", "        if False:"),
    "joins the final backup task of an earlier stop": ("key in {CATALOG_SETUP, POSTGRES_FINAL_BACKUP}", "key == CATALOG_SETUP"),
    "keeps every aws call in the session of the launched command": ("run_argv(*args, own_session=True, **kwargs)", "run_argv(*args, **kwargs)"),
    "launches without a client token": ('            "--client-token",\n            token,\n', ""),
    "keeps the token after a confirmed launch": ("            del self.launch_tokens[key]\n            return launched", "            return launched"),
    "treats a lost reply as absent": ("if UNCONFIRMED not in str(error):", "if True:"),
    "accepts a success after the deadline": ("if value and self.clock.now() <= end:", "if value:"),
    "gives every call the full limit": ("timeout=remaining)", "timeout=CALL_SECONDS)"),
    "ends a nested wait at its own deadline only": (
        "end = begun + seconds if outer is None else min(begun + seconds, outer)\n",
        "end, outer = begun + seconds, self.deadline\n",
    ),
    "lets a nested wait outlive the calls it may make": (
        "        self.deadline = end\n        try:\n            while True:",
        "        self.deadline, end = end, begun + seconds\n        try:\n            while True:",
    ),
    "names the whole limit of a wait that was cut": ('limit = f"{seconds} s" if end == begun + seconds else', 'limit = f"{seconds} s" if True else'),
    "names every limit as cut": ('limit = f"{seconds} s" if end == begun + seconds else', 'limit = f"{seconds} s" if False else'),
    "sleeps past the deadline": ("self.clock.sleep(min(every, end - self.clock.now()))", "self.clock.sleep(every)"),
    "prints the stopped reason": ("category(stopped_task.get('stoppedReason'), STOPPED_REASONS)", "stopped_task.get('stoppedReason')"),
    "prints the rollout reason": ('category(deployment.get("rolloutStateReason", ""), ROLLOUT_REASONS)', 'deployment.get("rolloutStateReason", "")'),
    "gives up at the first refusal for room": ("            while refused_for_room(launched):", "            while False:"),
    "asks again only for processors": ('frozenset({"RESOURCE:CPU", "RESOURCE:MEMORY"})', 'frozenset({"RESOURCE:CPU"})'),
    "asks again after every refusal": ("started_nothing(launched) and set(run_task_refusals(launched)) <= ROOM_REASONS", "started_nothing(launched)"),
    "asks again after a refusal without its task list": ('launched.get("tasks") == [] and bool(failures)', 'not launched.get("tasks") and bool(failures)'),
    "asks again for longer than its limit": ("ROOM_SECONDS = 300", "ROOM_SECONDS = 1200"),
    "waits for room past the deadline of the launch": (
        "end = self.clock.now() + ROOM_SECONDS if outer is None else",
        "end = self.clock.now() + ROOM_SECONDS if True else",
    ),
    "gives a repeated request more time than the wait has": (
        "        self.deadline = end\n        try:\n            while refused",
        "        try:\n            while refused",
    ),
    "keeps the deadline of the wait for room": (
        "        finally:\n            self.deadline = outer\n        return launched",
        "        finally:\n            pass\n        return launched",
    ),
    "drops the refusal from a later error": ("; ECS refused the request before it for {reasons}", ""),
    "keeps a refused final dump open during the wait": (
        "                if key == POSTGRES_FINAL_BACKUP:\n                    self.final_task_open = False\n                self.step",
        "                self.step",
    ),
    "calls a repeated final dump request closed": (
        "                    self.final_task_open = True\n                try:\n                    launched",
        "                    pass\n                try:\n                    launched",
    ),
    "takes a final launch answer without its task list for a refusal": (
        'launched.get("tasks") == [] and bool(failures)',
        'launched.get("tasks", []) == [] and bool(failures)',
    ),
    "takes a failure without a reason for a refusal": (
        'isinstance(item, dict) and isinstance(item.get("reason"), str) and item["reason"].strip() for',
        "True for",
    ),
    "takes a blank reason for a named refusal": ('and item["reason"].strip() for', "for"),
    "clears the final launch for any failure": ("if started_nothing(launched):", 'if launched.get("failures"):'),
    "prints the RunTask reason": (
        'run_task_code(item.get("reason") if isinstance(item, dict) else None)',
        'str(item.get("reason") if isinstance(item, dict) else None)',
    ),
    "ignores a FAILED rollout": ('deployment.get("rolloutState") == FAILED_ROLLOUT', 'deployment.get("rolloutState") == "NEVER"'),
    "skips the registration wait": ('"host registration", ready,', '"host registration", lambda: True,'),
    "skips the capacity provider wait": ('active[0].get("capacityProviderName") != self.names.provider', "False"),
    "accepts any capacity provider": ('active[0].get("capacityProviderName") != self.names.provider', 'not active[0].get("capacityProviderName")'),
    "puts postgres last": ("key != FIRST_SERVICE", "key == FIRST_SERVICE"),
    "accepts a nonzero exit": ("code != 0 for code", "code == 99 for code"),
    "allows a second bootstrap": ("self.marker.exists() and not again", "False"),
    "bootstraps before services are stable": ("not self.services_stable(gate)", "False"),
    "never gives up on failed polls": ("failed >= FAILED_POLLS_ALLOWED", "failed >= 10**6"),
    "does not verify the termination": ('not group["Instances"]', "True"),
    "ignores pending tasks": (' and service["pendingCount"] == 0', ""),
    "ignores the running count": ('return service["runningCount"] == service["desiredCount"] and ', "return "),
    "takes a service with a pending task for stopped": (
        '(service["desiredCount"], service["runningCount"], service["pendingCount"]) == (0, 0, 0)',
        '(service["desiredCount"], service["runningCount"]) == (0, 0)',
    ),
    "does not force the deployment": ('"--force-new-deployment"]', '"--no-force-new-deployment"]'),
    "refresh ignores a running job task": ("        if tasks:\n            shown", "        if False:\n            shown"),
    "refresh stops the host after a failure": (
        "            raise\n\n    def utc_text",
        "            self.host_off()\n            raise\n\n    def utc_text",
    ),
    "refresh accepts an instance outside the capacity provider": (
        '        if active[0].get("capacityProviderName") != self.names.provider:\n            raise HostSessionError("refresh refused',
        '        if False:\n            raise HostSessionError("refresh refused',
    ),
    "refresh turns the host on": (
        '        self.step("services_state", self.state_report())\n        self.check_refreshable(code)',
        '        self.host_on()\n        self.step("services_state", self.state_report())\n        self.check_refreshable(code)',
    ),
    "refresh does not print the state serial": (
        '        self.step("services_state", self.state_report())\n        self.check_refreshable(code)',
        "        self.check_refreshable(code)",
    ),
    "refresh redeploys a service that ECS does not have": (
        '        if absent:\n            raise HostSessionError(\n                f"refresh refused',
        '        if False:\n            raise HostSessionError(\n                f"refresh refused',
    ),
    "refresh accepts code the stack cannot place": (
        "import TaskCleanup\n\n        if code is not None and CODE_FETCH not in self.names.one_shot:\n            raise",
        "import TaskCleanup\n\n        if False:\n            raise",
    ),
    "refresh drops its code option": ('arguments.command in {"start", "refresh", "session"}:', 'arguments.command in {"start", "session"}:'),
    "session runs in production": (
        '        if self.environment == PRODUCTION:\n            raise HostSessionError("session refused',
        '        if False:\n            raise HostSessionError("session refused',
    ),
    "session skips the cleanup after an abnormal end": ('self.stop_after_failure("session", False)', "pass"),
    "session lets a closed output raise": (
        "            except (OSError, ValueError, RuntimeError):\n                self.output_errors += 1",
        "            except (ValueError, RuntimeError):\n                self.output_errors += 1",
    ),
    "session closes a failed session without holding signals": (
        "        with deferred_signals(self.signal_held):\n            stopping = record.get",
        "        if True:\n            stopping = record.get",
    ),
    "session does not save the record of a failed session": (
        "            if not self.save_record(path, record):\n                error.add_note",
        "            if False:\n                error.add_note",
    ),
    "session does not stop the host after the hold": ("        self.stop(stop_wait_seconds)\n        with deferred_signals", "        with deferred_signals"),
    "the signal handler writes the report itself": ("        self.pending.append(number)\n", "        self.pending.append(number)\n        self.flush()\n"),
    "session lets a refused reentrant write raise": (
        "            except (OSError, ValueError, RuntimeError):\n                self.output_errors += 1",
        "            except (OSError, ValueError):\n                self.output_errors += 1",
    ),
    "a hold ends without reporting the signals it held": (
        "        try:\n            held.flush()\n        finally:",
        "        try:\n            pass\n        finally:",
    ),
    "session stops the host after a job wait refused": (
        "            if not stopping and self.host_requested and self.cleanup_outcome is None:",
        "            if self.host_requested and self.cleanup_outcome is None:",
    ),
    "stop skips the job task check": ("        else:\n            self.check_no_job_tasks(wait_seconds)\n", "        else:\n            pass\n"),
    "stop still checks after --force-stop": (
        '        if force_stop:\n            self.step("stop_forced"',
        '        if False:\n            self.step("stop_forced"',
    ),
    "stop reads a failed listing as no job task running": (
        "                except HostSessionError as error:\n                    failed += 1\n"
        "                    if failed >= FAILED_POLLS_ALLOWED or self.clock.now() >= end:",
        "                except HostSessionError as error:\n                    return\n                    failed += 1\n"
        "                    if failed >= FAILED_POLLS_ALLOWED or self.clock.now() >= end:",
    ),
    "stop never waits for a job task": ("end, failed = self.clock.now() + max(wait_seconds, 0), 0", "end, failed = self.clock.now(), 0"),
    "stop refuses at the first listing although it may wait": (
        "                    now = self.clock.now()\n                    if now >= end:",
        "                    now = self.clock.now()\n                    if True:",
    ),
    "stop gives up the wait without a refusal": (
        "                self.clock.sleep(min(POLL_SECONDS, end - self.clock.now()))\n        except (KeyboardInterrupt",
        "                return\n        except (KeyboardInterrupt",
    ),
    "stop turns the host off after an interrupted wait": (
        'run stop again")\n            raise',
        'run stop again")\n            self.host_off()\n            raise',
    ),
    "stop prints the task ARN": ('shown = f"{task.family} {task.suffix}"', 'shown = f"{task.family} {task.arn}"'),
    "stop after a failure waits for job tasks": (
        '            self.step(f"{command}_failed", "the host is left on" if keep_on else "stopping the host")',
        '            self.step(f"{command}_failed", "the host is left on" if keep_on else "stopping the host")\n            self.check_no_job_tasks(0)',
    ),
    "the command line runs a second copy of the module": ("    raise SystemExit(packaged_main())", "    raise SystemExit(main())"),
    "names carry no state serial": ("state_serial=services_state_serial(settings, remaining) if serial else None,", "state_serial=None,"),
    "names always read the state serial": (
        "state_serial=services_state_serial(settings, remaining) if serial else None,",
        "state_serial=services_state_serial(settings, remaining),",
    ),
    "the serial lookup takes all the time that is left": ("min(SERIAL_SECONDS, remaining())", "remaining()"),
    "the serial lookup has no bound without a caller deadline": ("SERIAL_SECONDS if remaining is None else", "1e9 if remaining is None else"),
    "the made up empty state counts as a serial": ("if made_up_empty_state(document) and not state_exists(", "if False and not state_exists("),
    "a persisted state with serial 0 and no lineage counts as absent": (
        " and not state_exists(SERVICES_DIRECTORY, settings, seconds - (time.monotonic() - started))",
        "",
    ),
    "the state existence check gets a whole new bound": ("seconds - (time.monotonic() - started)", "seconds"),
    "every command asks for the serial": ('arguments.command in {"status", "refresh", "session"}, places_code)', "True, places_code)"),
    "status raises on an absent service": (
        "        found, absent = self.lookup_services()\n        services = {",
        "        found, absent = self.service_states(), []\n        services = {",
    ),
    "prints the task ARN": ('self.step(key, f"exit codes {exits}")', 'self.step(key, f"exit codes {exits} {task}")'),
    "reloads the online store before the services are stable": (
        "            self.deploy_services(new_databases)\n            self.catalog_recovery()\n",
        "            self.reload_online_store(identity)\n            self.deploy_services(new_databases)\n            self.catalog_recovery()\n",
    ),
    "never reloads the online store": ("                self.reload_online_store(identity)\n", ""),
    "refreshes without a reload of the online store": (
        'the next start does")\n            self.mlflow_user()\n            self.reload_online_store(identity)\n',
        'the next start does")\n            self.mlflow_user()\n',
    ),
    "refreshes although the online store cannot be reloaded": ("        self.refuse_missing_reload()\n        group, active", "        group, active"),
    "calls a first start ready without the code one-shot": (
        '        if CODE_FETCH not in self.names.one_shot:\n            raise HostSessionError(f"nothing',
        '        if False:\n            raise HostSessionError(f"nothing',
    ),
    "calls a first start ready without the features task": (
        '        if self.names.reload is None:\n            raise HostSessionError(f"nothing',
        '        if False:\n            raise HostSessionError(f"nothing',
    ),
    "calls a first start ready while the host starts": ('group["DesiredCapacity"] != 0 or group["Instances"]:', 'group["Instances"]:'),
    "calls a first start ready while the host stops": ('group["DesiredCapacity"] != 0 or group["Instances"]:', 'group["DesiredCapacity"] != 0:'),
    "takes a host group of another name": ('        if group["AutoScalingGroupName"] != self.names.group:', "        if False:"),
    "reads the host group without its shape": (
        'group = validated(validated(reply, "groups", refuse)["AutoScalingGroups"][0], "group", refuse)',
        'group = {"AutoScalingGroupName": self.names.group, "DesiredCapacity": 0, "Instances": []} | reply["AutoScalingGroups"][0]',
    ),
    "does not say that an unusable answer changed nothing": (
        'raise HostSessionError(f"nothing was changed: {error}; run the same command again") from None',
        "raise",
    ),
    "takes any task definition as a text": (
        "isinstance(family, str) and TASK_FAMILY.fullmatch(family) else None",
        "TASK_FAMILY.fullmatch(str(family)) else None",
    ),
    "takes a task definition that ECS has no name for": (
        "isinstance(family, str) and TASK_FAMILY.fullmatch(family) else None",
        "isinstance(family, str) and family else None",
    ),
    "calls a set without features tables skipped for a reason": ('outcome.get("tables_absent") is True', "False"),
    "calls every skipped set one without features tables": ('outcome.get("tables_absent") is True', "True"),
    "does not say that the features tables are absent": ("        if absent:\n", "        if False:\n"),
    "reloads although there is no catalog": ("            if self.catalog_absent:\n", "            if False:\n"),
    "calls every new database a missing catalog": ("no_data and not CATALOG_ABSENT_LINES.isdisjoint(lines)", "no_data"),
    "calls a catalog with data missing": (
        "self.catalog_absent = no_data and not CATALOG_ABSENT_LINES.isdisjoint(lines)",
        "self.catalog_absent = new_databases",
    ),
    "names no commands for a missing catalog": ("                self.name_catalog_commands()\n", "                pass\n"),
    "names the catalog before the bootstrap": (
        '    "bootstrap --again --keep-on",\n    "catalog-setup catalog",\n',
        '    "catalog-setup catalog",\n    "bootstrap --again --keep-on",\n',
    ),
    "names no approval for the namespaces": ("' --namespace-approval APPROVAL_ID'", "''"),
    "reads no jobs outputs for the check of a first start": ("open_session(places_code or first, ", "open_session(places_code, "),
    "reads no jobs outputs for a refresh": (
        "open_session(places_code or first, ",
        'open_session(first or arguments.command in {"start", "session"}, ',
    ),
    "goes on with empty databases on a new disk": (
        "            if not new_databases:\n                raise HostSessionError(",
        "            if False:\n                raise HostSessionError(",
    ),
    "looks for a line that says that the catalog database is empty": (
        "        no_data = SETUP_DATA_LINES.isdisjoint(lines)\n",
        '        no_data = any(re.search("database polaris (is|created) empty", line) for line in lines)\n',
    ),
    "takes the data of another database for the catalog's": (
        "        no_data = SETUP_DATA_LINES.isdisjoint(lines)\n",
        '        no_data = not any(re.search(r"database \\w+ has data, left as it is$|restored database \\w+", line) for line in lines)\n',
    ),
    "takes a line that only contains the words of a data line": (
        "        no_data = SETUP_DATA_LINES.isdisjoint(lines)\n",
        "        no_data = not any(words in line for words in SETUP_DATA_LINES for line in lines)\n",
    ),
    "does not know the line of a restore in place": ('        "postgres_databases: restored database polaris in place",\n', ""),
    "does not know the line of a restore under a staged name": ('        "postgres_databases: restored database polaris",\n', ""),
    "start takes a service with no wanted task": (
        'or service["desiredCount"] < 1]',
        'or (service["desiredCount"] < 1 and not self.host_requested)]',
    ),
    "refresh takes a service with no wanted task": (
        'or service["desiredCount"] < 1]',
        'or (service["desiredCount"] < 1 and self.host_requested)]',
    ),
    "takes a deployment that the command did not start for its own": ("if counted != deployments or ", "if "),
    "takes the PRIMARY deployment that ECS shows for the database setup": (
        "current = forced or self.primary_of(self.described_service(name))",
        "current = self.primary_of(self.described_service(name))",
    ),
    "takes any deployment of the update answer for the new one": ('if deployment["status"] == "PRIMARY"]', "][:1]"),
    "takes a deployment that is no longer PRIMARY for a settled one": (
        '[(item["status"], item.get("rolloutState")) for item in deployments] != [("PRIMARY", COMPLETED_ROLLOUT)]',
        '[item.get("rolloutState") for item in deployments] != [COMPLETED_ROLLOUT]',
    ),
    "takes the first of two new deployments": ('if len(found) == 1 else ("", "")', 'if found else ("", "")'),
    "knows only the new deployment of the database service": (
        "not self.settled(service, forced[name][0]) or",
        'not self.settled(service, forced[name][0] if name == self.names.services.get(FIRST_SERVICE) else "") or',
    ),
    "ends at the failed rollout of an earlier deployment": ("        for deployment in counted:\n", "        for deployment in deployments:\n"),
    "ignores the failed rollout of the forced deployment": ("        for deployment in counted:\n", "        for deployment in [] if forced else counted:\n"),
    "does not say that ECS shows another deployment": ("{seen[0]}{others[0]}", "{seen[0]}"),
    "does not read the services while no setup is finished": ("service = read_services().get(database)", "service = None"),
    "waits for the deadline after a failed rollout of the database service": (
        "                    self.settled(service, forced[database][0])  #",
        "                    pass  #",
    ),
    "lets a failed rollout of another service cut a running restore": (
        "                service = read_services().get(database)\n",
        "                settled_services()\n                service = None\n",
    ),
    "refuses empty databases although they are wanted": ("            if not new_databases:\n", "            if True:\n"),
    "ignores the new databases option of the command line": ("new_databases=arguments.new_databases", "new_databases=False"),
    "drops the metric history restore of the services outputs": (
        "        one_shot=one_shot,\n",
        "        one_shot={key: family for key, family in one_shot.items() if key != PROMETHEUS_RESTORE},\n",
    ),
    "takes a setup log without its closing line for whole": ("SETUP_CLOSING_LINE, SETUP_LOG_SECONDS)", 're.compile(".*"), SETUP_LOG_SECONDS)'),
    "goes on after a setup log that never shows its closing line": (
        '        if not closed:\n            raise HostSessionError(\n                "the log of',
        '        if not closed:\n            return []\n            raise HostSessionError(\n                "the log of',
    ),
    "goes on when the log group of the setup is not known": (
        '        if not self.names.postgres_log_group:\n            raise HostSessionError("the log of',
        '        if not self.names.postgres_log_group:\n            return []\n            raise HostSessionError("the log of',
    ),
    "knows no finished setup while restore is off": (
        'self.setup_task = str(wanted[0]["taskArn"])',
        'self.setup_task = str(wanted[0]["taskArn"]) if len(wanted[0]["containers"]) == 3 else ""',
    ),
    "takes a database task that is not running for a finished setup": ('        if task["lastStatus"] != "RUNNING":\n', "        if False:\n"),
    "reads only the last status of a database task": ('wanted = [task for task in started if task["desiredStatus"] == "RUNNING"]', "wanted = started"),
    "never checks the database task again after its log was read": (
        "            if not services or not set_up():\n                return None\n            if self.setup_task != task:\n",
        "            if not services:\n                return None\n            if False:\n",
    ),
    "takes any finished database task after the log was read": ("            if self.setup_task != task:\n", "            if False:\n"),
    "raises an unread setup log before the task is checked again": ("                unread = error\n", "                raise\n"),
    "goes on without a setup log that could not be read": ("        if unread is not None:\n", "        if False:\n"),
    "does not say that the database task was replaced": (
        'seen[0] = "ECS replaced the database task while its setup was read"',
        "pass",
    ),
    "reports the counts after the log without a check that the services are settled": (
        "            services = settled_services()\n",
        "            services = self.service_states()\n",
    ),
    "takes the counts from before the log": (
        "            try:\n                lines = self.databases_log()\n            except HostSessionError as error:\n"
        "                unread = error\n            services = settled_services()\n",
        "            services = settled_services()\n            try:\n                lines = self.databases_log()\n"
        "            except HostSessionError as error:\n                unread = error\n",
    ),
    "does not name the services that are not settled": (
        'seen[0] = f"services not settled: {\', \'.join(unsettled)}" if unsettled else "postgres setup finished and every service settled"',
        'seen[0] = "postgres setup finished and every service settled"',
    ),
    "shows a finished setup as the unfinished one of an earlier poll": (
        'seen[0] = "postgres setup finished" if finished else f"postgres setup unfinished: {self.setup_state}"',
        'seen[0] = seen[0] if finished else f"postgres setup unfinished: {self.setup_state}"',
    ),
    "names an earlier state as the current one": ('state = f"; last state seen: {seen[0]}', 'state = f"; {seen[0]}'),
    "takes two database tasks of the current deployment": ("        if len(wanted) > 1:\n", "        if False:\n"),
    "keeps the task of an unfinished setup": ("        if not unfinished:\n            self.setup_task", "        if tasks:\n            self.setup_task"),
    "keeps the task of a failed setup": (
        "        failures = len(self.setup_failures)\n",
        '        failures = len(self.setup_failures)\n        self.setup_task = str(wanted[0]["taskArn"]) if wanted else ""\n',
    ),
    "takes the task of an earlier deployment for the current one": (
        'if task.get("startedBy") == current[0]]',
        'if task.get("taskDefinitionArn") == current[1]]',
    ),
    "overlooks a task that names no deployment": ('if any(task["desiredStatus"] == "RUNNING" and not task.get("startedBy") for task in tasks):', "if False:"),
    "does not compare the task definition of the database task": ('        if task["taskDefinitionArn"] != definition:\n', "        if False:\n"),
    "takes an empty list of database tasks for a finished setup": (
        'self.setup_state = "no running database task"\n            return False',
        'self.setup_state = "no running database task"\n            return True',
    ),
    "takes a session without a database service for a finished setup": (
        'self.setup_state = "the session names no database service"\n            return False',
        'self.setup_state = "the session names no database service"\n            return True',
    ),
    "takes a task of an unknown task definition for the current one": (
        'self.setup_state = "the current deployment is not known"\n            return False',
        'current = (str(described["tasks"][0].get("startedBy")), str(described["tasks"][0].get("taskDefinitionArn")))',
    ),
    "takes a task without its databases container for a finished setup": (
        "for name in (DATABASE_SERVER, SETUP_CONTAINERS[-1]) if",
        "for name in (DATABASE_SERVER,) if",
    ),
    "goes on without a finished setup": (
        "        if not self.setup_task:\n            raise HostSessionError(",
        "        if not self.setup_task:\n            return []\n            raise HostSessionError(",
    ),
    "says that nothing is owed when no setup was read": (
        "        if not self.owed_id:\n            raise HostSessionError(",
        '        if not self.owed_id:\n            return ""\n            raise HostSessionError(',
    ),
    "says that nothing is owed without the bucket": (
        '            raise HostSessionError("the session names no data bucket, so it is not known whether',
        '            return ""\n            raise HostSessionError("the session names no data bucket, so it is not known whether',
    ),
    "names no order for an older stack": ("then run start --catalog-recovery once when the older setup", "then run start once when the older setup"),
    "reloads only the first online set": ("for model in online_sets():", "for model in online_sets()[:1]:"),
    "ignores a failed reload": ('raise HostSessionError(f"online store reload of set {model} failed: {error}") from None', "pass"),
    "stops start for a skipped reload": (
        'self.step("online_store_reload_skipped", f"{model}: {outcome[\'reason\']}")',
        'raise HostSessionError(f"online store reload of set {model} failed: skipped")',
    ),
    "reports a skipped reload as reloaded": ('elif outcome["outcome"] == "skipped":', 'elif outcome["outcome"] == "never":'),
    "reports no set that a result confirmed as skipped": ("        if skipped:\n", "        if False:\n"),
    "reports no set whose outcome is unknown": ("        if unknown:\n", "        if False:\n"),
    "reports an unknown outcome as a confirmed skip": ("                unknown.append(model)\n", "                skipped.append(model)\n"),
    "reports an unreadable reload result as reloaded": (
        "            if outcome is None:\n                unknown.append(model)\n",
        "            if False:\n                unknown.append(model)\n",
    ),
    "takes the last result line": (
        "return results[0] if len(results) == 1 and complete_result(results[0]) else None",
        "return results[-1] if complete_result(results[-1]) else None",
    ),
    "takes the first of several result lines": (
        "return results[0] if len(results) == 1 and complete_result(results[0]) else None",
        "return results[0] if complete_result(results[0]) else None",
    ),
    "reads only the first page of a log": (
        "            if following == token:\n",
        "            if True:\n",
    ),
    "ends a log at an empty page": (
        "            if following == token:\n",
        "            if following == token or not found:\n",
    ),
    "takes the pages read before the deadline as the whole log": (
        "                raise\n            found, following = page",
        "                return events\n            found, following = page",
    ),
    "takes a result line without the fields of its outcome": (
        "return results[0] if len(results) == 1 and complete_result(results[0]) else None",
        "return results[0] if len(results) == 1 else None",
    ),
    "takes a skipped result without its reason and held runs": (
        'return text("reason") and isinstance(held, list) and all(isinstance(run, str) and CODE_RUN_ID.fullmatch(run) for run in held)',
        "return True",
    ),
    "takes a loaded result without its run, base run and load ID": (
        'return text("load_id") and all(text(name) and CODE_RUN_ID.fullmatch(document[name]) for name in ("run_id", "base_run"))',
        "return True",
    ),
    "launches the reload without its phase": ('"LAYER_PHASE": RELOAD_PHASE,', '"LAYER_PHASE": "",'),
    "takes a running features task for the reload": (
        "if key.startswith(ONLINE_RELOAD) or key in {CATALOG_SETUP, POSTGRES_FINAL_BACKUP}:\n            return False",
        "if key.startswith(ONLINE_RELOAD):\n            return True\n        if key in {CATALOG_SETUP, POSTGRES_FINAL_BACKUP}:\n            return False",
    ),
    "reads the identity without the log": (
        'found = self.wait("code identity log", lambda: self.identity_line(task), CODE_IDENTITY_SECONDS, TASK_POLL_SECONDS)',
        'found = ("20260101T000000Z-00000000", "0" * 64)',
    ),
    "invents the identity of a host with no record": ("raise CodeMissing(missing) from None", 'return "20260101T000000Z-00000000", "0" * 64'),
    "never runs the mlflow user task": (
        "            self.catalog_recovery()\n            self.mlflow_user()\n",
        "            self.catalog_recovery()\n",
    ),
    "never writes the code record": ("        self.write_code_record(identity)\n        return identity", "        return identity"),
    "opens a start without the data key of the code record": ('        settings = {**settings, "data_key_arn": record_key(settings)}\n', "        pass\n"),
    "never reads the stored code record": ("            recorded = self.read_code_record()\n", "            recorded = None\n"),
    "never checks the postgres setup": ("self.postgres_setup(forced.get(database))\n", "self.postgres_setup(forced.get(database)) or True\n"),
    "ignores the owed ID of the setup": ("self.owed_id = closing_value(lines, lambda", "self.owed_id = NOTHING_OWED or closing_value(lines, lambda"),
    "takes a setup that owes nothing for an owed one": (
        "        if self.owed_id == NOTHING_OWED:\n",
        "        if False:\n",
    ),
    "recovers again after a recorded recovery": ('return "" if done == self.owed_id else', "return"),
    "takes any done record for the newest restore": ('return "" if done == self.owed_id else', 'return "" if done is not None else'),
    "skips the recovery when the done record is lost": ('return "" if done == self.owed_id else', 'return "" if done in (None, self.owed_id) else'),
    "skips the recovery when the done record cannot be read": (
        'return f"databases were restored and the record of the last recovery cannot be read ({error})"',
        'return ""',
    ),
    "ignores the marker of the asked recovery": ("if self.read_state(CATALOG_PENDING_KEY) is not None:", "if self.read_state(CATALOG_PENDING_KEY) and False:"),
    "skips the recovery when the marker cannot be read": ('return f"the marker of --catalog-recovery cannot be read ({error})"', 'return ""'),
    "writes no marker of the asked recovery": ('self.write_state(CATALOG_PENDING_KEY, "catalog recovery asked for")', "pass"),
    "turns the host on without the marker of the asked recovery": (
        'raise HostSessionError(f"the pending marker of the catalog recovery could not be written, so the host was not started: {error}") from None',
        "pass",
    ),
    "never clears the marker of the asked recovery": (
        '            self.call("s3api", "delete-object", ["--key", CATALOG_PENDING_KEY])\n',
        "            pass\n",
    ),
    "never records a done recovery": ("                self.write_state(CATALOG_DONE_KEY, self.owed_id)\n", "                pass\n"),
    "records the recovery before it ran": (
        '        try:\n            lines = self.catalog_setup("restore"',
        '        self.record_recovery()\n        try:\n            lines = self.catalog_setup("restore"',
    ),
    "keeps quiet about a done record that is not written": (
        'self.step("catalog_recovery_done_not_written", f"{error}; the next start repeats the catalog recovery")',
        "pass",
    ),
    "refresh keeps quiet about an owed recovery": ("            if owed:\n", "            if False:\n"),
    "refresh runs the owed recovery itself": (
        "            owed = self.owed_recovery()\n",
        "            self.catalog_recovery()\n            owed = self.owed_recovery()\n",
    ),
    "drops the option of the asked recovery": ("catalog_recovery=arguments.catalog_recovery", "catalog_recovery=False"),
    "ignores the exit code of a setup container": ("for name in SETUP_CONTAINERS if ended.get(name)), None)", "for name in () if ended.get(name)), None)"),
    "treats an unfinished setup as complete": ("        return not unfinished", "        return True"),
    "counts a task of an older task definition": ('if task.get("startedBy") == current[0]]', "if True]"),
    "accepts a setup that only an older task definition ran": (
        'unfinished.append("no task of the current deployment")',
        'wanted = [task for task in tasks if task["desiredStatus"] == "RUNNING"]',
    ),
    "never runs the catalog recovery": ("            self.catalog_recovery()\n", ""),
    "parses the displayed cut of a catalog setup result": (
        "[:CATALOG_RESULT_LIMIT] for line in lines if CATALOG_LINE",
        "[:CATALOG_LINE_LIMIT] for line in lines if CATALOG_LINE",
    ),
    "returns the displayed text of a catalog setup result": (
        '            self.step("catalog_setup_result", shown(line))\n        return lines',
        '            self.step("catalog_setup_result", shown(line))\n        return [shown(line) for line in lines]',
    ),
    "ignores a failed catalog restore": (
        '        except HostSessionError as error:\n            raise HostSessionError(f"catalog restore failed: {error}") from None\n'
        "        counts = restore_counts(lines)",
        "        except HostSessionError:\n            return\n        counts = restore_counts(lines)",
    ),
    "runs another catalog setup step as the restore": (
        'self.catalog_setup("restore", seconds=CATALOG_RESTORE_SECONDS)',
        'self.catalog_setup("check", seconds=CATALOG_RESTORE_SECONDS)',
    ),
    "takes any result line as the restore reply": (
        '        raise HostSessionError("catalog restore failed: the task\'s result line is not the restore reply")\n    return counts',
        "        return {}\n    return counts",
    ),
    "takes a log page without a token for the end of the log": (
        "            if not isinstance(following, str) or not following:\n                raise HostSessionError(",
        "            if not isinstance(following, str) or not following:\n                return events + found\n                raise HostSessionError(",
    ),
    "takes a log page without a list for an empty page": (
        'found, following = page.get("events"), page.get("nextForwardToken")',
        'found, following = page.get("events") or [], page.get("nextForwardToken")',
    ),
    "reads one page of a setup container's log": (
        "            events = self.log_events(group, stream)\n            if events",
        '            events = self.call("logs", "get-log-events", ["--log-group-name", group, "--log-stream-name", stream])["events"]\n            if events',
    ),
    "reads the log of a setup container once": ("return any(last.fullmatch(line) for line in lines)", "return True"),
    "gives the log of a setup container no deadline": ("SETUP_LOG_SECONDS = 180", "SETUP_LOG_SECONDS = 180_000"),
    "reads one page of the catalog setup log": (
        "self.log_events(self.names.log_group, stream) or []]",
        'self.call("logs", "get-log-events", ["--log-group-name", self.names.log_group, "--log-stream-name", stream, "--start-from-head"]).get("events", [])]',
    ),
    "forgets the failed setup of a stopped database task": ("for task in started if (failed :=", "for task in wanted if (failed :="),
    "keeps the failed setups by container": ('{task["taskArn"]: failed for', "{failed[0]: failed for"),
    "waits for the deadline after the failed setup of the wanted database task": (
        ' or len(wanted) == 1 and wanted[0]["taskArn"] in self.setup_failures)',
        ")",
    ),
    "reads the logs of the failed tasks before the host is off": (
        "                self.cleanup_final_backup()\n            try:\n",
        "                self.cleanup_final_backup()\n            self.explain_failures(command)\n            try:\n",
    ),
    "reads the logs of the failed tasks when the wait ends": (
        "        self.failed_tasks |= {task: container for task, (container, _) in failures.items()}\n",
        '        self.failed_tasks |= {task: container for task, (container, _) in failures.items()}\n        self.explain_failures("start")\n',
    ),
    "gives the logs of the failed tasks a longer limit": ("FAILURE_LOG_SECONDS = 120", "FAILURE_LOG_SECONDS = 1_200"),
    "gives the log of each failed task the whole limit": ("FAILURE_LOG_SECONDS // max(len(self.failed_tasks), 1)", "FAILURE_LOG_SECONDS"),
    "takes any error line for the refusal line of a failed setup": ('SETUP_REFUSAL = re.compile(r"', 'SETUP_REFUSAL = re.compile(r".*(?:refused|failed).*|'),
    "says what the log holds, not what a read showed": (
        'f"the read of its log that began at {began} showed no refusal line',
        'f"its log has no refusal line',
    ),
    "names the time of a read that failed": (
        "            now, failed = self.utc_text(), True\n",
        "            now = began = self.utc_text()\n            failed = True\n",
    ),
    "names the end of a read as its beginning": ("for event in events], now, False", "for event in events], self.utc_text(), False"),
    "says that no read succeeded when a good one showed no line": ('read if began else "no read', 'read if lines else "no read'),
    "forgets a failed read after a good one": ("            now, failed = self.utc_text(), True\n", "            now = self.utc_text()\n"),
    "does not say that a later read failed": ("{'; a later read failed' if failed else ''}", ""),
    "takes a read that could not start any more for a failed one": ("if self.deadline is not None and self.clock.now() >= self.deadline:", "if False:"),
    "does not show the last error line of a log without a refusal line": ("{''.join(errors[-1:])}", ""),
    "does not name the task of a failed setup": ('f"; task {task[-TASK_ID_END:]}: container', 'f"; a failed task: container'),
    "shows two equal reasons once": (
        "            for task, container in self.failed_tasks.items():\n",
        "            for container, task in {container: task for task, container in self.failed_tasks.items()}.items():\n",
    ),
    "reads a log after a signal that a cleanup held": ("        self.interrupted = True\n        self.step(name, detail)", "        self.step(name, detail)"),
    "reads a log after an interrupt of the launch settle": (
        '            self.interrupted = True\n            self.step("launch_settle',
        '            self.step("launch_settle',
    ),
    "reads a log after a hold that a signal ended": ('        self.interrupted = record["hold_ended"] != "time"\n', ""),
    "reads a log after a command that an interrupt ended": (
        "        if isinstance(error, HostSessionError):\n            session.explain",
        "        if True:\n            session.explain",
    ),
    "reads a log beside a host that may be on": ("        self.host_off_open = True\n", ""),
    "lets an interrupt of the reading end the command": ("except (Exception, KeyboardInterrupt) as error:", "except Exception as error:"),
    "lets a failed reading change how the command ends": (
        "except (Exception, KeyboardInterrupt) as error:",
        "except (HostSessionError, KeyboardInterrupt) as error:",
    ),
    "does not show why a stop took no final dump": (
        '+ "\\n")\n        session.explain_failures(arguments.command)\n',
        '+ "\\n")\n',
    ),
    "does not show the reasons after a failed command": (
        "            session.explain_failures(arguments.command)\n        return 1\n",
        "            pass\n        return 1\n",
    ),
    "reads the log of a failed catalog setup before the host is off": (
        "            failed = next(item for item in error.exits.items() if item[1])\n",
        "            failed = next(item for item in error.exits.items() if item[1])\n"
        '            self.wait("log", lambda: self.catalog_lines(self.last_task[CATALOG_SETUP]), CATALOG_LOG_SECONDS, TASK_POLL_SECONDS)\n',
    ),
    "shows an ARN of a refusal line": ('return shown(ARN_TEXT.sub("<arn>", refused[-1] if refused else', "return shown((refused[-1] if refused else"),
    "names a failed setup of the start at a later stop": ("self.setup_failures = None, False, {}", "_ = None, False, {}"),
    "does not name a failed setup at a stop": ('problem = f"{error}{self.name_failures(self.setup_failures)}"', 'problem = f"{error}"'),
    "does not name a failed setup beside an unread log": ('f"{unread}{self.name_failures(self.setup_failures)}"', 'f"{unread}"'),
    "does not name a failed setup at an interrupt of the wait": (
        "        except (KeyboardInterrupt, TerminationRequested) as error:\n            raise type(error)(",
        "        except (KeyboardInterrupt, TerminationRequested) as error:\n            raise\n            raise type(error)(",
    ),
    "does not name the signal beside a failed setup at an interrupt of the wait": ("{str(error) or 'SIGINT'}{named}", "{error}{named}"),
    "names a signal at an interrupt of the wait before any failed setup": (
        "(named := self.name_failures(self.setup_failures)) else str(error)",
        "(named := self.name_failures(self.setup_failures)) or True else str(error)",
    ),
    "does not name a failed setup beside empty databases": (
        'start --catalog-recovery{self.name_failures(self.setup_failures)}"',
        'start --catalog-recovery"',
    ),
    "names a failed setup beside a command that ends well": (
        "        lines, counts = self.stable_databases_log(forced)\n",
        "        lines, counts = self.stable_databases_log(forced)\n        self.name_failures(self.setup_failures)\n",
    ),
    "says that no database is visible after a failed setup": ("a database that the setup finished can be visible and none", "no database is visible and none"),
    "ends the command at the first failed setup of a stopped database task": ("FAILED_SETUPS_END = 2", "FAILED_SETUPS_END = 1"),
    "ends the command only at the third failed setup": ("FAILED_SETUPS_END = 2", "FAILED_SETUPS_END = 3"),
    "does not read the stopped database tasks": ("self.service_tasks(name) if forced else self.listed(", "self.listed("),
    "lets two failed setups outweigh a finished one": ("if unfinished and (failures >= FAILED_SETUPS_END", "if (failures >= FAILED_SETUPS_END"),
    "counts the failed setups of an earlier command": ('(``name_failures``)."""\n        self.setup_failures = {}\n', '(``name_failures``)."""\n'),
    "does not name a failed setup at a later end": ("{state}{self.name_failures(self.setup_failures)}", "{state}"),
    "takes a database task whose server does not run for a finished setup": (
        'if DATABASE_SERVER in containers and containers[DATABASE_SERVER]["lastStatus"] != "RUNNING":',
        "if False:",
    ),
    "takes a service that still wants a task for stopped": (
        '(service["desiredCount"], service["runningCount"], service["pendingCount"]) == (0, 0, 0)',
        '(service["runningCount"], service["pendingCount"]) == (0, 0)',
    ),
    "reports paused DAGs in a set that has no schedule": ("if self.environment != PRODUCTION:\n            return\n        restore", "restore"),
    "takes a reading that lacks a scheduled DAG": ("if missing := [name for name in expected if name not in (*paused, *active)]:", "if missing := []:"),
    "takes a reading that names a DAG twice or another DAG": ("if sorted(paused + active) == sorted(expected) else", "if paused or active else"),
    "takes a good reading of the DAG list although a later one failed": (
        "if OTHER_SOURCE.fullmatch(line) is None)",
        "if SCHEDULED_DAGS.fullmatch(line))",
    ),
    "takes the oldest reading of the DAG list": ("for line in reversed(lines) if OTHER_SOURCE", "for line in lines if OTHER_SOURCE"),
    "takes a failure of another source for one of the DAG list": ("if OTHER_SOURCE.fullmatch(line) is None)", "if line)"),
    "takes a line that only begins like a reading of the DAG list": ("found = SCHEDULED_DAGS.fullmatch(", "found = SCHEDULED_DAGS.match("),
    "does not name the DAG that a failed reading lacks": ('named = (failed["missing"] or "").split(",")', "named: list[str] = []"),
    "fails a start whose expected DAGs cannot be read": (
        "except (HostSessionError, ValueError, KeyboardInterrupt, TerminationRequested) as error:",
        "except (HostSessionError, KeyboardInterrupt, TerminationRequested) as error:",
    ),
    "reads the DAG list of one of two monitoring tasks": (
        'if len(tasks) != 1:\n            raise HostSessionError(f"the monitoring',
        'if not tasks:\n            raise HostSessionError(f"the monitoring',
    ),
    "reads a monitoring log that the stack does not have": (" or not self.names.monitoring_log_group:", ":"),
    "fails a start whose DAG list cannot be read": (
        "except (HostSessionError, ValueError, KeyboardInterrupt, TerminationRequested) as error:",
        "except (ValueError, KeyboardInterrupt, TerminationRequested) as error:",
    ),
    "fails a start whose reading of the DAG list is interrupted": (
        "except (HostSessionError, ValueError, KeyboardInterrupt, TerminationRequested) as error:",
        "except (HostSessionError, ValueError) as error:",
    ),
    "fails a start whose report of the paused DAGs meets a closed output": (
        'restore = self.safe_report()\n        try:\n            self.step("paused_dags"',
        'restore = lambda: None\n        try:\n            self.step("paused_dags"',
    ),
    "keeps the safe writer after the report of the paused DAGs": (
        'self.step("paused_dags", self.paused_dags())\n        finally:\n            restore()',
        'self.step("paused_dags", self.paused_dags())\n        finally:\n            pass',
    ),
    "does not name the call of a wrong answer": ('WrongAnswer(f"ecs {operation}: {problem}")', "WrongAnswer(problem)"),
}


# Each plant of the reload module weakens one check that lets a skip happen (the reload cases E34 must catch it).
# Each plant of the readers that check what ECS and the setup log answer.
ANSWER_PLANTS: dict[str, tuple[str, str]] = {
    "accepts another service in the place of an asked one": ("not set(found) <= set(asked) or ", ""),
    "accepts a repeated service": ("len(found) != len(services) or ", ""),
    "accepts a service that is left out or also reported MISSING": (' or len(services) + len(described["failures"]) != len(asked):', ":"),
    "accepts a failure of any reason for an absent service": ('item.get("reason") != MISSING for', "False for"),
    "accepts another task in the place of an asked one": ("set(tasks) != set(asked) or ", ""),
    "accepts a repeated task": (' or len(described["tasks"]) != len(asked):', ":"),
    "accepts a failure entry beside the tasks": ('    if described["failures"]:\n', "    if False:\n"),
    "answers the tasks in the order of the reply": ("return [tasks[arn] for arn in asked]", "return list(tasks.values())"),
    "accepts a container twice": ("    if len(found) != len(listed):\n", "    if False:\n"),
    "accepts a task twice in a listing": ("    if len(set(arns)) != len(arns):\n", "    if False:\n"),
    "takes the first page of a listing for all": ('    if "nextToken" in page:\n', "    if False:\n"),
    "takes a missing list for an empty one": ('                raise refuse(f"the {shape} reply lacks {name}")', "                reply[name] = []"),
    "takes a truth value for a number": ("isinstance(value, int) and not isinstance(value, bool)", "isinstance(value, int)"),
    "takes an empty text for a name": ("isinstance(value, str) and bool(value)", "isinstance(value, str)"),
    "demands the exit code of a container that still runs": ('"exitCode": (is_int, False)', '"exitCode": (is_int, True)'),
    "accepts an exit code of any type": (', "exitCode": (is_int, False)', ""),
    "does not read the deployments of a service": ('        validated(deployment, "deployment", refuse)\n', "        pass\n"),
    "takes the update answer about another service": ('    if service["serviceName"] != name:\n', "    if False:\n"),
    "takes one of two values of the closing lines": ("    if len(values) != 1:\n", "    if not values:\n"),
    "refuses a closing line that was stored twice": (
        "values = {found.group(1) for found in map(SETUP_CLOSING_LINE.fullmatch, lines) if found is not None}",
        "values = [found.group(1) for found in map(SETUP_CLOSING_LINE.fullmatch, lines) if found is not None]",
    ),
    "takes a cut owed ID": ("(none|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})", "(none|[0-9a-f-]+)"),
}

RELOAD_PLANTS: dict[str, tuple[str, str]] = {
    "skips with an unresolved promotion": ("            production()\n", ""),
    "skips without checking the held run": ("            check_held_run(model, skipped[0], set_hash, holds)\n", ""),
    "takes a held run whose base run is no run ID": (
        '    if not problems and not reads.STORED_RUN.fullmatch(hold["base_run"]):\n        problems = ["base_run"]\n',
        "",
    ),
    "takes an older release whose base run is no run ID": ('        if not reads.STORED_RUN.fullmatch(record["base_run"]):\n', "        if False:\n"),
    "takes a held run without its base run": ('("base_run", "set_schema_sha256"))', '("set_schema_sha256",))'),
    "takes a held run on another schema": ('{"feature_set": model, "run_id": run, "set_schema_sha256": set_hash}', '{"feature_set": model, "run_id": run}'),
    "takes any text as the schema hash of a load record": (
        "    if not isinstance(recorded, str) or not feast_sets.SHA256.fullmatch(recorded):\n        return False\n",
        "",
    ),
    "takes any text as the schema hash of a release record": ('if not feast_sets.SHA256.fullmatch(record["set_schema_sha256"]):', "if False:"),
    "skips a lost runs table of a set with a Production model": (
        "    promoted = sorted(production())\n    if promoted:\n",
        "    if False:\n        promoted = []\n",
    ),
    "skips a lost runs table although the Production records name no schema": (
        "sorted(production())",
        "sorted(name for name, sha in production().items() if sha)",
    ),
    "takes every failed read of the runs table for an absent one": ("except reads.RunsTableAbsent as absent:", "except reads.ReadError as absent:"),
    "fails on a runs table that does not exist yet": ("            return without_runs_table(model, absent, models)\n", "            raise\n"),
}


def reload_caught(source: str) -> bool:
    """True when the reload cases (E34) detect the planted ``online_reload`` source."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "online_reload_planted.py"
        path.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(RELOAD_MODULE, path)
        if spec is None or spec.loader is None:
            raise ImportError(RELOAD_MODULE)
        planted = importlib.util.module_from_spec(spec)
        sys.modules[RELOAD_MODULE] = planted
        spec.loader.exec_module(planted)
        cases = importlib.import_module("scripts.features.feast_cases")
        harness = importlib.import_module("scripts.features.feast_harness")
        selected = [name for name in cases.LOCAL_CASES if name.startswith("E34_")]
        # The rendered settings of the committed project, which a clean checkout does not hold: the start of the feature cases gives the same.
        settings = mock.patch.object(cases.task_capacity, "rendered_project", return_value=cases.DEFAULT_PROJECT)
        with settings, contextlib.redirect_stderr(io.StringIO()):
            report = harness.run_cases(cases.LOCAL_CASES, selected)
        return bool(report["verdict"] != "pass")


def caught(source: str, module: str = MODULE) -> bool:
    """True when the cases detect the planted source of ``module``. The cases that start the command line as a child process load the planted file too
    (``HOST_SESSION_ENTRY_SOURCE``) when it is ``host_session``, and the file stays until the last case has run. The cases that take longest run last."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "planted.py"
        path.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(module, path)
        if spec is None or spec.loader is None:
            raise ImportError(module)
        planted = importlib.util.module_from_spec(spec)
        sys.modules[module] = planted
        spec.loader.exec_module(planted)
        session = importlib.import_module("scripts.infrastructure.host_session")
        cases = importlib.import_module("scripts.infrastructure.host_session_cases")
        environment = mock.patch.dict(os.environ, {**({ENTRY_SOURCE: str(path)} if module == MODULE else {}), data_key.VARIABLE: STAND_IN_DATA_KEY})
        with environment, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            for _, function in sorted(cases.CASES.items(), key=lambda case: case[0].startswith(SLOW_CASES)):
                try:
                    if not all(function().values()):
                        return True
                except (*cases.CASE_ERRORS, RuntimeError, KeyboardInterrupt, session.TerminationRequested):
                    return True
            return False


def signal_plant_caught(source: str) -> bool:
    """True when the terminal interrupt case detects the planted group signal test."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "host_session_group_signal_planted.py"
        path.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(SIGNAL_MODULE, path)
        if spec is None or spec.loader is None:
            raise ImportError(SIGNAL_MODULE)
        planted = importlib.util.module_from_spec(spec)
        sys.modules[SIGNAL_MODULE] = planted
        spec.loader.exec_module(planted)
    cases = importlib.import_module("scripts.infrastructure.host_session_cases")
    try:
        return not all(cases.CASES["terminal_interrupt_during_host_off"]().values())
    except (*cases.CASE_ERRORS, KeyboardInterrupt, OSError):
        return True


def plant_caught(group: str, name: str) -> bool | None:
    """Whether the cases detect the plant ``name`` of ``group``; None when its text is not in the source. The empty name is the unchanged source.
    A process that has loaded ``host_session`` refuses: modules that hold its names could stay beside the next plant."""
    if MODULE in sys.modules:
        raise RuntimeError("a plant needs a new process: this one has already loaded host_session")
    path, plants, check = {
        "host session": (SOURCE, {key: replace_once(old, new) for key, (old, new) in PLANTS.items()}, caught),
        "group signal": (SIGNAL_SOURCE, SIGNAL_PLANTS, signal_plant_caught),
        "reload": (RELOAD_SOURCE, {key: replace_once(old, new) for key, (old, new) in RELOAD_PLANTS.items()}, reload_caught),
        "answers": (
            ANSWERS_SOURCE,
            {key: replace_once(old, new) for key, (old, new) in ANSWER_PLANTS.items()},
            lambda source: caught(source, ANSWERS_MODULE),
        ),
    }[group]
    original = path.read_text(encoding="utf-8")
    planted = plants[name](original) if name else original
    return None if name and planted == original else check(planted)


def new_processes(workers: int) -> ProcessPoolExecutor:
    """A pool of ``workers`` processes in which each one runs a single plant."""
    return ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn"), max_tasks_per_child=1)


def unchanged_result(group: str) -> tuple[bool | None, str | None]:
    """Whether the cases of ``group`` fail on its unchanged source, and the file of the ``host_session`` that this process then holds."""
    return plant_caught(group, ""), importlib.import_module("scripts.infrastructure.host_session").__file__


def host_plant_reaches_other_groups() -> bool:
    """True when the unchanged source of another group fails, or sees another ``host_session`` than this checkout's, after a host session plant that also
    fails the terminal interrupt case ran in the same single worker, or when that plant is not caught and so proves nothing."""
    with new_processes(1) as pool:
        planted = pool.submit(plant_caught, "host session", SIGNAL_CUT)
        following = [pool.submit(unchanged_result, group) for group in GROUPS[1:]]
        return not planted.result() or any(result.result() != (False, str(SOURCE)) for result in following)


def main() -> int:
    """Run every plant and return 1 when any survives."""
    if host_plant_reaches_other_groups():
        sys.stdout.write("a host session plant reaches the plants of another group, so a caught plant proves nothing\n")
        return 1
    plants = [("host session", name) for name in PLANTS] + [("group signal", name) for name in SIGNAL_PLANTS] + [("reload", name) for name in RELOAD_PLANTS]
    plants += [("answers", name) for name in ANSWER_PLANTS]
    unchanged = [(group, "") for group in GROUPS]
    survivors = 0
    with new_processes(WORKERS) as pool:
        running = {plant: pool.submit(plant_caught, *plant) for plant in unchanged + plants}
        for plant in unchanged:
            if running[plant].result():
                sys.stdout.write(f"the {plant[0]} cases fail on the unchanged source, so they prove nothing about a plant\n")
                pool.shutdown(cancel_futures=True)
                return 1
        for plant in plants:
            result = running[plant].result()
            sys.stdout.write(f"{'MISSING' if result is None else 'CAUGHT' if result else 'SURVIVED'} {plant[1]}\n")
            survivors += not result
    sys.stdout.write(f"{len(plants) - survivors} of {len(plants)} plants caught\n")
    return 1 if survivors else 0


if __name__ == "__main__":
    raise SystemExit(main())
