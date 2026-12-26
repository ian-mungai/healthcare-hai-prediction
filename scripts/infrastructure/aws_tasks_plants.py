"""Plant one defect at a time in ``aws_tasks`` and in the shared modules it reads through and require the cases to catch each.

Run: ``.venv/bin/python -m scripts.infrastructure.aws_tasks_plants``. Each plant replaces one piece of a module's source in memory (the file stays
unchanged) and reruns the cases. ``SHARED_PLANTS`` holds the plants of the modules that the log check reads through; the modules that import from a planted
module follow it in ``RELOADED`` and are loaded again. A plant is caught when a check
fails or a case raises. The run exits 1 when any plant survives or its text is not found.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
import tempfile
from pathlib import Path

MODULE = "scripts.infrastructure.aws_tasks"
SOURCE = Path(__file__).with_name("aws_tasks.py")
PLANTS: dict[str, tuple[str, str]] = {
    "C2 stops tasks of every family": ("if family is not None and self.names.job_of(family) is not None]", "if family is not None]"),
    "C2 accepts the prefix of another project": (
        "self.names.job_of(family) is not None]",
        '(self.names.job_of(family) or type(self.names)("other_job_", self.names.suffix).job_of(family)) is not None]',
    ),
    "T14 lists only the desired status RUNNING": ('DESIRED_STATUSES = ("RUNNING", "STOPPED")', 'DESIRED_STATUSES = ("RUNNING",)'),
    "T14 lists only the desired status STOPPED": ('DESIRED_STATUSES = ("RUNNING", "STOPPED")', 'DESIRED_STATUSES = ("STOPPED",)'),
    "T14 reads only the first page of the second status": (
        "            arns |= dict.fromkeys(self.page_status(desired))",
        "            arns |= dict.fromkeys(self.page_status(desired)[:2])",
    ),
    "T15 takes the family from the group": ("else None\n            ours", "else grouped\n            ours"),
    "T15 does not compare group and definition": ("mismatch=grouped != defined", "mismatch=False"),
    "T15 stops a mismatched task": (
        "                if task.mismatch:\n                    problems.append",
        "                if False:\n                    problems.append",
    ),
    "T15 stops a mismatched task that the owner confirmed": (
        "                if task.mismatch:\n",
        "                if task.mismatch and task.suffix not in confirmed:\n",
    ),
    "T15 prints the group text": ("shown = UNNAMED if malformed or ACCOUNT_DIGITS.search(family) else family", "shown = family"),
    "T15 prints an account-like number in a valid family": (
        "UNNAMED if malformed or ACCOUNT_DIGITS.search(family) else family",
        "UNNAMED if malformed else family",
    ),
    "T15 stops a task with no valid family": (
        "                if task.malformed:\n                    problems.append",
        "                if False:\n                    problems.append",
    ),
    "T16 does not describe a task whose stop call failed": (
        "                    failed[task] = str(error)\n                sent.append(task)",
        "                    failed[task] = str(error)\n                    continue\n                sent.append(task)",
    ),
    "C3 reads only the first page": ('            token = page.get("nextToken")\n', "            token = None\n"),
    "C3 lets the CLI join the pages and skips the token": ('"--no-paginate"', '"--cli-binary-format"'),
    "C3 follows a repeated token": ("if token in seen", "if False"),
    "C3 describes more than 100 tasks at once": ("DESCRIBE_LIMIT = 100", "DESCRIBE_LIMIT = 1000"),
    "C3 fails on a task gone before description": ('failure.get("reason") != MISSING', "True"),
    "C4 does not wait for STOPPED": ("lambda: not self.not_stopped(sent)", "lambda: True"),
    "C4 treats a running task as stopped": ("states.get(task.arn) != STOPPED", "states.get(task.arn) is None"),
    "C4 treats a vanished task as stopped": ("states.get(task.arn) != STOPPED", "states.get(task.arn, STOPPED) != STOPPED"),
    "C5 stops a writer without confirmation": ("task.writer and task.suffix not in confirmed", "False"),
    "C5 lets one flag cover every writer": ("task.writer and task.suffix not in confirmed", "task.writer and not confirmed"),
    "C5 leaves no reason on the stop": (', "--reason", reason]', "]"),
    "C5 leaves no trace of the owner's confirmation": ("WRITER_STOP_REASON if task.writer else STOP_REASON", "STOP_REASON"),
    "T10 stops at the first failed stop call": (
        "                    failed[task] = str(error)\n                sent.append(task)",
        "                    failed[task] = str(error)\n                    break\n                sent.append(task)",
    ),
    "T7 ends the loop at a refused writer": ("                    continue\n                reason =", "                    break\n                reason ="),
    "C6 prints the task ARN": (
        'f"{task.family} {task.suffix}"\n                + (" (writer)"',
        'f"{task.family} {task.suffix} {task.arn}"\n                + (" (writer)"',
    ),
    "C6 prints the full task ID": ('return self.arn.rsplit("/", 1)[-1][-SUFFIX_LENGTH:]', 'return self.arn.rsplit("/", 1)[-1]'),
    "C6 prints the ARN of a task not stopped": ('+ "not STOPPED" for task in left', '+ f"{task.arn} not STOPPED" for task in left'),
    "deadline gives the whole command no bound": ("        self.session.deadline = end\n", ""),
    "deadline outlives the deadline of the session": (
        "begin + CLEANUP_SECONDS if outer is None else min(begin + CLEANUP_SECONDS, outer)",
        "begin + CLEANUP_SECONDS",
    ),
    "deadline lets the stop grace run 15 minutes": ("STOP_GRACE_SECONDS = 90", "STOP_GRACE_SECONDS = 900"),
    "T18 starts the deadline after the setup": (
        "begin = self.session.clock.now() if self.started is None else self.started",
        "begin = self.session.clock.now()",
    ),
    "T18 reads the start time after the setup": ("    started = clock.now()\n    try:\n", "    started = None\n    try:\n"),
    "T18 gives the session another clock than the deadline": ("clock.now()), clock)", "clock.now()))"),
    "T20 gives the lookups no deadline": ("load_names(settings, lambda: started + CLEANUP_SECONDS - clock.now())", "load_names(settings)"),
    "T20 gives each lookup the whole deadline": ("lambda: started + CLEANUP_SECONDS - clock.now()", "lambda: CLEANUP_SECONDS"),
    "T19 returns at once on an empty cluster": (
        '                self.session.step("tasks", "no job task is running")\n            sent: list[JobTask] = []',
        '                self.session.step("tasks", "no job task is running")\n                return\n            sent: list[JobTask] = []',
    ),
    "T19 does not check the confirmations": ("for value in sorted(confirmed - {task.suffix", "for value in sorted(set() - {task.suffix"),
    "deadline is not applied to the listing": (
        "with self.bounded():\n            tasks = self.discover()\n        for task",
        "with contextlib.nullcontext():\n            tasks = self.discover()\n        for task",
    ),
    "deadline is not applied to the stop": (
        "        problems: list[str] = []\n        with self.bounded():",
        "        problems: list[str] = []\n        with contextlib.nullcontext():",
    ),
    "L1 takes the task from a task list": ("self.launched_task(run_id, job), self.names.of(job)", 'self.page_status("RUNNING")[-1], self.names.of(job)'),
    "L2 accepts any task ARN of the started record": ("if not matches(TASK_ARN)(arn):", "if False:"),
    "L2 refuses only an empty task ARN": ("if not matches(TASK_ARN)(arn):", "if not arn:"),
    "L2 reads the started record of the first attempt": ('claim["attempt"], "started"', '1, "started"'),
    "L2 takes a refused record read for a missing record": (
        'raise HostSessionError(f"the launch records cannot be read ({error})") from None',
        "claim = started = None",
    ),
    "L3 reads only the first page of a stream": (
        "[self.session.log_events(group, stream) for",
        '[self.session.call("logs", "get-log-events", ["--log-group-name", group, "--log-stream-name", stream, "--start-from-head"]).get("events") for',
    ),
    "L4 accepts an empty stream": ("        if fresh == 0:", "        if fresh == 0 and any(logs):"),
    "L4 accepts a missing stream": ('raise HostSessionError(f"no log stream of {shown} exists")', "return 0"),
    "L4 drops the time filter": (" if time >= after.timestamp() * 1000", ""),
    "L4 leaves out an event at the time itself": ("time >= after.timestamp()", "time > after.timestamp()"),
    "L4 compares milliseconds with seconds": ("after.timestamp() * 1000", "after.timestamp()"),
    "L4 accepts a decimal ingestion time": ('is_int(event.get("ingestionTime"))', 'isinstance(event.get("ingestionTime"), int | float)'),
    "L4 returns 0 without a fresh event": (
        'raise HostSessionError(f"no log event of {shown} was received at or after {after:{UTC_FORM}}")',
        "return 0",
    ),
    "L5 passes over a refused read": (
        "            logs = [self.session.log_events(group, stream) for group, stream in self.log_streams(definition, task_id)]",
        "            logs = []\n            for group, stream in self.log_streams(definition, task_id):\n"
        "                with contextlib.suppress(HostSessionError):\n                    logs.append(self.session.log_events(group, stream))",
    ),
    "L5 returns 0 on a failure": (
        '{type(error).__name__} {error}\\n"))\n        return 1',
        '{type(error).__name__} {error}\\n"))\n        return 0',
    ),
    "L6 takes the first of several tasks": ('if len(page["taskArns"]) != 1:', 'if not page["taskArns"]:'),
    "L6 takes an empty listing for a pass": (
        "raise HostSessionError(f\"service {service} has {len(page['taskArns'])} running tasks, not one\")",
        "raise SystemExit(0)",
    ),
    "L6 ignores a page token": ('        if "nextToken" in page:\n            raise', "        if False:\n            raise"),
    "L6 does not check the listing reply": (
        'validated(self.session.call("ecs", "list-tasks", [*options, "--no-paginate"]), "task_page", HostSessionError)',
        '{"taskArns": [], **self.session.call("ecs", "list-tasks", [*options, "--no-paginate"])}',
    ),
    "L6 lets the CLI join the pages of the service listing": ('[*options, "--no-paginate"]', "options"),
    "L6 repeats an unknown service": ('f"no such service; the', 'f"no such service {service}; the'),
    "L6 accepts a service with no definition": ("            if not definition:", "            if False:"),
    "L7 builds the stream prefix from the job name": ('f"{prefix}/{name}/{task_id}"', 'f"{self.names.job_of(definition) or prefix}/{name}/{task_id}"'),
    "L7 passes over a container with malformed log options": (
        'raise HostSessionError("the task definition names no log stream for one of its containers")',
        "continue",
    ),
    "L7 reads only the first container": ("in self.log_streams(definition, task_id)]", "in self.log_streams(definition, task_id)[:1]]"),
    "L8 accepts a time with short fields": ('if f"{parsed:{UTC_FORM}}" == value:', "if parsed:"),
    "L8 accepts a time in the future": ("if arguments.after.timestamp() > clock.wall():", "if False:"),
    "L8 accepts a run without a job": ("if (arguments.run_id is None) != (arguments.job is None):", "if False:"),
    "L8 accepts any run ID": ("if not RUN_ID.fullmatch(value):", "if False:"),
    "L8 accepts any job name": ("if not JOB.fullmatch(value) or ACCOUNT_DIGITS.search(value):", "if ACCOUNT_DIGITS.search(value):"),
    "L8 shows an account-like number in a job name": ("if not JOB.fullmatch(value) or ACCOUNT_DIGITS.search(value):", "if not JOB.fullmatch(value):"),
    "L9 prints the task ARN": ('step("log_check", f"{shown}:', 'step("log_check", f"{shown} {arn}:'),
    "L9 prints the full task ID": ("{task_id[-SUFFIX_LENGTH:]}", "{task_id}"),
    "L9 prints a malformed task ARN": ('names no valid task")', 'names no valid task ({arn})")'),
    "L10 gives the log check no deadline": (
        "        with self.bounded() as deadline:\n            if service is None:",
        "        with contextlib.nullcontext(float('inf')) as deadline:\n            if service is None:",
    ),
    "F1 accepts a claim of another run": ('(asked | {"event": "claim"}).items()', '{"job": job, "event": "claim"}.items()'),
    "F1 accepts a claim of another job": ('(asked | {"event": "claim"}).items()', '{"run_id": run_id, "event": "claim"}.items()'),
    "F1 accepts a record of another event as the claim": ('(asked | {"event": "claim"}).items()', "asked.items()"),
    "F1 accepts a started record of another run": ('(asked | {"event": "started", "attempt"', '({"job": job} | {"event": "started", "attempt"'),
    "F1 accepts a started record of another job": ('(asked | {"event": "started", "attempt"', '({"run_id": run_id} | {"event": "started", "attempt"'),
    "F1 accepts a record of another event as the started record": ('{"event": "started", "attempt": claim["attempt"]}', '{"attempt": claim["attempt"]}'),
    "F1 accepts a started record of another attempt": ('{"event": "started", "attempt": claim["attempt"]}', '{"event": "started"}'),
    "F1 shows the run of the other record": (
        'the started record of {job} for run {run_id} belongs to another launch"',
        "the started record of {job} for run {run_id} belongs to another launch, {started['run_id']} {started['job']} {started['event']}\"",
    ),
    "F4 returns 0 after the deadline": ("if self.session.clock.now() > deadline:", "if False:"),
    "F4 refuses a last page at the deadline itself": ("self.session.clock.now() > deadline", "self.session.clock.now() >= deadline"),
    "F5 takes the last of two times": ('"--after",\n        action=Once,', '"--after",'),
    "F5 takes the last of two services": ('"--service", action=Once,', '"--service",'),
    "F5 takes the last of two runs": ('"--run-id", action=Once,', '"--run-id",'),
    "F5 takes the last of two jobs": ('"--job", action=Once,', '"--job",'),
    "F5 shows an extra word": ('parser.error(f"{len(extra)} unrecognized argument(s)")', "parser.error(f\"unrecognized arguments: {' '.join(extra)}\")"),
    "F5 passes over an extra word": ("    if extra:\n", "    if False:\n"),
    "F5 shows a word in the place of the command": ("(invalid choice|", "("),
    "F5 shows a value given to the help option": ("|ignored explicit argument|", "|"),
    "F5 shows an option with no name": ("|ambiguous option)", ")"),
    "F5 shows an account number in the error line": ("ACCOUNT_DIGITS.sub(UNNAMED, f", "str(f"),
    "F6 lists the tasks of another cluster": (
        '["--cluster", self.session.names.cluster, "--service-name"',
        '["--cluster", "another-cluster", "--service-name"',
    ),
}
SHARED_PLANTS: dict[str, dict[str, tuple[str, str]]] = {
    "host_session": {
        "F2 takes a page without a token for the end": (
            "            if not isinstance(following, str) or not following:\n                raise HostSessionError(",
            "            if not isinstance(following, str) or not following:\n                return events + found\n                raise HostSessionError(",
        ),
        "F2 accepts an empty token": ("if not isinstance(following, str) or not following:", "if not isinstance(following, str):"),
        "F2 accepts a token that is no text": ("if not isinstance(following, str) or not following:", "if not following:"),
        "F2 takes a page without a list for an empty one": (
            'found, following = page.get("events"), page.get("nextForwardToken")',
            'found, following = page.get("events") or [], page.get("nextForwardToken")',
        ),
        "F2 accepts events that are no list": ("if not isinstance(found, list) or not all(", "if not all("),
        "F2 accepts an event that is no object": ("not all(isinstance(event, dict) for event in found)", "False"),
        "F2 passes over an event that is no object": (
            'found, following = page.get("events"), page.get("nextForwardToken")',
            'found, following = [event for event in page.get("events", []) if isinstance(event, dict)], page.get("nextForwardToken")',
        ),
        "F6 describes the service of another cluster": (
            'self.call("ecs", operation, ["--cluster", self.names.cluster, *arguments])',
            'self.call("ecs", operation, ["--cluster", "another-cluster", *arguments])',
        ),
    },
    "host_launch_settle": {
        "F3 does not compare the length": ("if not is_int(length) or len(body) != length:", "if not is_int(length):"),
        "F3 accepts a reply without a length": ("if not is_int(length) or len(body) != length:", "if length is not None and len(body) != length:"),
        "F3 accepts a length that is no integer": ("if not is_int(length) or len(body) != length:", "if len(body) != length:"),
        "F3 accepts a file that is longer or shorter by one byte": ("len(body) != length", "abs(len(body) - length) > 1"),
        "F3 lets a missing file end in a Python error": ("            except OSError:\n", "            except ZeroDivisionError:\n"),
        "F3 takes a missing file for an empty record": (
            '            except OSError:\n                raise EndpointConnectionError(endpoint_url="aws-cli") from None\n',
            "            except OSError:\n                body = b'{}'\n                length = 2\n",
        ),
    },
}
RELOADED = tuple(f"scripts.infrastructure.{name}" for name in ("host_session", "host_launch_settle", "aws_tasks"))


def caught(source: str, module: str = MODULE) -> bool:
    """True when the cases detect the planted source of ``module``; the modules that import from it are loaded again, and all are put back afterwards."""
    genuine = {name: sys.modules.pop(name) for name in RELOADED[RELOADED.index(module) :] if name in sys.modules}
    try:
        return planted_run_fails(source, module)
    finally:
        for name in RELOADED[RELOADED.index(module) :]:
            sys.modules.pop(name, None)
        sys.modules.update(genuine)


def planted_run_fails(source: str, module: str) -> bool:
    """Load the planted source as ``module`` and answer whether a case fails or raises."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "planted.py"
        path.write_text(source, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(module, path)
        if spec is None or spec.loader is None:
            raise ImportError(module)
        planted = importlib.util.module_from_spec(spec)
        sys.modules[module] = planted
        spec.loader.exec_module(planted)
    cases = importlib.import_module("scripts.infrastructure.aws_tasks_cases")
    importlib.reload(cases)
    for function in cases.CASES.values():
        try:
            if not all(function().values()):
                return True
        except cases.CASE_ERRORS:
            return True
    return False


def main() -> int:
    """Run every plant and return 1 when any survives."""
    survivors = total = 0
    for module, plants in {MODULE: PLANTS, **{f"scripts.infrastructure.{name}": found for name, found in SHARED_PLANTS.items()}}.items():
        original = SOURCE.with_name(f"{module.rsplit('.', 1)[-1]}.py").read_text(encoding="utf-8")
        for name, (old, new) in plants.items():
            total += 1
            if old not in original:
                sys.stdout.write(f"MISSING {name}\n")
                survivors += 1
                continue
            result = caught(original.replace(old, new, 1), module)
            sys.stdout.write(f"{'CAUGHT' if result else 'SURVIVED'} {name}\n")
            survivors += not result
    sys.stdout.write(f"{total - survivors} of {total} plants caught\n")
    return 1 if survivors else 0


if __name__ == "__main__":
    raise SystemExit(main())
