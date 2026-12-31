"""End-to-end cases of ``host_off_apply``, run as "E2E with fakes": the real command and the real ``Session`` over the AWS stand-in, on virtual time.

The substitutions are the ``aws`` program (``ApplyHost``) and ``terraform.sh``, the state read and the checkout read (``Stacks``), which enter through the
command's ordinary parameters. The fakes keep no rule of the command: each case reads what the command printed, what the stand-ins saw and what they ended in.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import io
import json
import os
import re
import signal
import sys
import tempfile
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

from orchestration.ecs_adapter import FamilyNames
from scripts.acquisition.s3_store import AwsCli
from scripts.infrastructure import host_off_apply, owner_commands, services_apply
from scripts.infrastructure.host_off_apply_stand_in import COMMIT, HOLD, KEY, LOCK, LOCK_HOLDER, PROJECT_NAME, VOLUMES, WORK, ApplyHost, Stacks, programs
from scripts.infrastructure.host_session import Clock, Session, install_termination_handler
from scripts.infrastructure.host_session_entry_stand_in import RESULT, SCENARIO
from scripts.infrastructure.host_session_stand_in import BACKUP_FAMILY, BACKUP_SERVICE, CONFIGURATION, EPOCH, SERVICES
from scripts.process import run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
JOB_NAMES = FamilyNames.deployment(PROJECT_NAME, "dev")
READER = JOB_NAMES.of("read_silver")
CODE_RUN, CODE_SHA = "20261115T120000Z-abcdef01", "a" * 64
RECORDED_RUN, RECORDED_SHA = "20261108T110000Z-dddddddd", "d" * 64
MODULE = "scripts.infrastructure.host_off_apply"
UNCHANGED = "Nothing was changed."
CHANGING = {"set-desired-capacity", "run-task", "update-service", "stop-task", "put-object", "delete-object", "put-parameter", "delete-parameter"}
DROP = ["--platform", "--data-key-service", "volumes", "--drop-data-key-service", "logs"]
OPTIONS = {"iam": ["--iam", "--admin-profile", "stand-in-admin"], "platform": ["--platform", "--data-key-service", "volumes"]}
ZERO_READS = ["describe-auto-scaling-groups", "list-container-instances"]
CHILD_SECONDS = 120
SITE = "from scripts.infrastructure.host_off_apply_stand_in import install\n\ninstall()\n"
Checks = dict[str, bool]


@dataclass
class Result:
    """What one run of the command printed and how it ended."""

    code: int | None
    out: str
    err: str

    @property
    def text(self) -> str:
        return self.out + self.err


@dataclass
class Scene:
    """One host, its stacks, the record folder and the command over them."""

    host: ApplyHost
    stacks: Stacks
    folder: Path
    opened: list[bool] = field(default_factory=list)

    def session(self, start: bool) -> Session:
        self.opened.append(start)
        cases = importlib.import_module("scripts.infrastructure.host_session_cases")
        names = cases.names()
        names = replace(
            names,
            services={**names.services, "postgres_backup": BACKUP_SERVICE},
            one_shot={**names.one_shot, "postgres_final_backup": BACKUP_FAMILY},
        )
        clock = Clock(lambda: self.host.now, self.host.advance, lambda: EPOCH.timestamp() + self.host.now)
        return Session(AwsCli(CONFIGURATION, self.host.runner), names, clock, self.folder / "bootstrap.launched", job_names=JOB_NAMES)

    def steps(self) -> services_apply.Steps:
        settings = {**CONFIGURATION, "project_name": PROJECT_NAME, "environment": "dev"}
        with (
            mock.patch.object(services_apply, "load_configuration", lambda *_: (settings, None)),
            mock.patch.object(services_apply, "tolerant_runner", self.host.runner),
        ):
            return services_apply.open_steps()

    def run(self, *words: str) -> Result:
        """The command with ``words``, as its entry point runs it."""
        outside = host_off_apply.Outside(self.stacks.wrapper, self.stacks.read_state, lambda: KEY, self.stacks.checkout, self.session, self.steps)
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code: Any = host_off_apply.main(list(words), outside, self.folder)
            except SystemExit as ended:
                code = ended.code
        return Result(code, out.getvalue(), err.getvalue())

    def planned(self, stack: str, options: list[str] | None = None) -> str:
        """The digest of a new plan of ``stack``, as the command printed it."""
        result = self.run("plan", *(options or OPTIONS[stack]))
        found = re.search(r"\b[0-9a-f]{64}\b", result.out)
        return found.group() if result.code == 0 and found else "0" * 64

    def file(self, stack: str, name: str) -> Path:
        return self.folder / stack / name

    def writes(self, start: int = 0) -> list[str]:
        """The changing AWS calls after the first ``start`` calls."""
        return [entry["operation"] for entry in self.host.log[start:] if entry["operation"] in CHANGING]

    def applies(self) -> list[dict[str, Any]]:
        return [call for call in self.stacks.calls if "apply" in call["arguments"]]

    def raised(self, start: int = 0) -> int:
        """How often capacity 1 was asked for after the first ``start`` calls."""
        return sum(entry["options"].get("--desired-capacity") == ["1"] for entry in self.host.log[start:])


def scene(*faults: str, on: bool = True) -> Scene:
    """A host that is on with stable services, or one at zero, with a change waiting in each stack. ``faults`` name what either stand-in does wrong from
    then on."""
    host = ApplyHost(code_fetch=True, backup=True, checkout=RECORDED_SHA, code_run=RECORDED_RUN)
    host.service_tasks_for = {BACKUP_SERVICE}
    made = Scene(host, Stacks(host), Path(tempfile.mkdtemp(prefix="host_off_apply_case_")))
    if on:
        started = made.session(True)
        started.report = lambda _: None
        started.start()
    host.log.clear()
    made.opened.clear()
    host.faults, made.stacks.faults = set(faults), set(faults)
    return made


def healthy(made: Scene) -> bool:
    """The host is on with one instance of the group's template version, and every service runs one task."""
    host = made.host
    services = all(service["running"] == service["desired"] == 1 for service in host.services.values())
    return host.desired == 1 and host.instance_active() and host.instance_template == host.template and services


def at_zero(made: Scene) -> bool:
    return made.host.desired == 0 and made.host.instance_up_at is None


def zeros(entries: list[dict[str, Any]]) -> tuple[int, int, int] | None:
    """The desired capacity, the group instances and the active container instances that the two zero reads returned, or None when they are not there."""
    if [entry["operation"] for entry in entries] != ZERO_READS or entries[1]["options"].get("--status") != ["ACTIVE"]:
        return None
    group = entries[0]["answer"]["AutoScalingGroups"][0]
    return group["DesiredCapacity"], len(group["Instances"]), len(entries[1]["answer"]["containerInstanceArns"])


def proved(made: Scene, *digests: str, options: list[str] | None = None) -> Checks:
    """What holds for every apply that was sent, with one digest for each in their order: the two reads directly before it returned three zeros, and it had
    only a copy of the plan with its digest, which is gone."""
    checks: Checks = {"no apply was sent beside those with a given digest": len(made.applies()) <= len(digests)}
    for number, (call, digest) in enumerate(zip(made.applies(), digests, strict=False), 1):
        *words, plan = call["arguments"]
        stack = words[0].removeprefix("--")
        checks |= {
            f"apply {number}: the reads directly before it returned capacity 0, no instance and no active container instance": zeros(
                made.host.log[: call["at"]][-2:]
            )
            == (0, 0, 0),
            f"apply {number}: it got the recorded options and one plan path": words == [*(options or OPTIONS[stack]), "apply"] and Path(plan).is_absolute(),
            f"apply {number}: the plan had the given digest": call.get("sha256") == digest,
            f"apply {number}: the plan was a copy, and nothing of it is left": Path(plan) != made.file(stack, "plan.tfplan") and not Path(plan).parent.exists(),
        }
    return checks


def refused(made: Scene, result: Result, label: str, *texts: str) -> Checks:
    """The checks of a refusal before any change: exit 1, its own texts, the closing sentence with a way on after it, and no change at all."""
    way_on = result.err.split(UNCHANGED, 1)[1].strip() if UNCHANGED in result.err else ""
    missing = [text for text in texts if text not in result.err]
    return {
        f"{label}: exit 1": result.code == 1,
        f"{label}: the refusal names its cause": not missing,
        f"{label}: it says that nothing was changed, and then the way on": len(way_on) > 20 and "\n" not in way_on,
        f"{label}: no changing AWS call and no apply": not made.writes() and not made.applies(),
        f"{label}: no traceback": "Traceback" not in result.text,
    }


def other_stacks_and_options_are_refused_with_the_right_tool() -> Checks:
    made = scene()
    wrapper, swap = "terraform.sh", "data_volume_swap.sh"
    refusals = {
        "--services": (wrapper, "while the host runs"),
        "--jobs": (wrapper, "while the host runs"),
        "--alerts": (wrapper, "does not touch the host"),
        "--storage": (wrapper, "does not touch the host"),
        "--secrets": ("secret_metadata_apply",),
        "infra/secrets": ("secret_metadata_apply",),
        "--data-volume-snapshot-id": (swap,),
        "--data-volume-snapshot-id=snap-0": (swap,),
        "-target=aws_instance.one": (wrapper, "-target"),
        "-replace": (wrapper, "-target"),
        "--mlflow-retention": (wrapper, "-target"),
    }
    checks: Checks = {}
    for option, texts in refusals.items():
        attempts: tuple[tuple[str, ...], ...] = (("plan", "--platform", option), ("plan", option, "--iam"), ("apply", option, "--iam", "--digest", "0" * 64))
        for words in attempts:
            result = made.run(*words)
            checks[f"{' '.join(words[:3])}: exit 2 with the right tool"] = result.code == 2 and all(text in result.err for text in texts)
    usage = {
        "no stack": ("plan",),
        "no stack to apply": ("apply", "--digest", "0" * 64),
        "two stacks": ("plan", "--iam", "--platform", "--admin-profile", "one"),
        "iam without its administrator": ("plan", "--iam"),
        "an administrator for platform": ("plan", "--platform", "--admin-profile", "one"),
        "a data key service for iam": ("plan", "--iam", "--admin-profile", "one", "--data-key-service", "volumes"),
        "a dropped service for iam": ("plan", "--iam", "--admin-profile", "one", "--drop-data-key-service", "volumes"),
        "an apply without a digest": ("apply", "--iam"),
        "a short digest": ("apply", "--iam", "--digest", "abc"),
        "a digest in capitals": ("apply", "--iam", "--digest", "A" * 64),
        "an apply with its own options": ("apply", "--platform", "--digest", "0" * 64, "--data-key-service", "volumes"),
        "start arguments for a plan": ("plan", "--platform", "--", "--keep-on"),
        "--stay-off with start arguments": ("apply", "--iam", "--digest", "0" * 64, "--stay-off", "--", "--keep-on"),
        "a mistyped start argument": ("apply", "--iam", "--digest", "0" * 64, "--", "--keep-host-on"),
        "a code run without its digest": ("apply", "--iam", "--digest", "0" * 64, "--", "--code-run", CODE_RUN),
        "a shortened option": ("apply", "--iam", "--digest", "0" * 64, "--stay"),
    }
    for label, usage_words in usage.items():
        result = made.run(*usage_words)
        checks[f"{label}: exit 2 with a text"] = result.code == 2 and bool(result.err.strip())
    checks["no refused command read or ran anything"] = not made.host.log and not made.stacks.calls and not list(made.folder.iterdir())
    return checks


def a_plan_writes_one_record_and_never_touches_the_host() -> Checks:
    checks: Checks = {}
    for stack, options in OPTIONS.items():
        made = scene()
        first = made.run("plan", *options)
        digest = hashlib.sha256(made.file(stack, "plan.tfplan").read_bytes()).hexdigest()
        record = json.loads(made.file(stack, "record.json").read_text(encoding="utf-8"))
        call = made.stacks.calls[0]
        made.stacks.serials[stack] += 1
        second = made.run("plan", *options)
        newer = json.loads(made.file(stack, "record.json").read_text(encoding="utf-8"))
        lines = {"iam": "aws_launch_template.host will be updated", "platform": "aws_ebs_volume.scratch must be replaced"}[stack]
        checks |= {
            f"{stack}: exit 0": first.code == second.code == 0,
            f"{stack}: the wrapper got the options and the reviewed plan arguments, with an absolute file": call["arguments"]
            == [*options, "plan", "-no-color", "-detailed-exitcode", "-out", str(made.file(stack, "plan.tfplan"))],
            f"{stack}: the call has a deadline": 0 < call["seconds"] <= 3600,
            f"{stack}: the record holds what the apply checks": record
            == {
                "stack": stack,
                "options": options,
                "commit": COMMIT,
                "sha256": digest,
                "serial": {"iam": 423, "platform": 88}[stack],
                "lineage": record.get("lineage"),
                "planned_at": record.get("planned_at"),
            }
            and bool(record["lineage"])
            and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", record["planned_at"]) is not None,
            f"{stack}: the change lines, the digest and the path of the text are printed": lines in first.out
            and "Plan: " in first.out
            and digest in first.out
            and str(made.file(stack, "plan.txt")) in first.out,
            f"{stack}: the refresh lines are only in the text": "refreshing" not in first.out
            and "refreshing" in made.file(stack, "plan.txt").read_text(encoding="utf-8"),
            f"{stack}: the exact apply command is printed": f"python -m {MODULE} apply --{stack} --digest {digest}" in first.out,
            f"{stack}: a new plan replaces the record": newer["serial"] == record["serial"] + 1 and newer["sha256"] != digest,
            f"{stack}: no temporary file is left": {path.name for path in (made.folder / stack).iterdir()}
            == {"plan.tfplan", "plan.txt", "record.json", "log.txt"},
            f"{stack}: AWS saw no call": not made.host.log and not made.opened,
        }
    return checks


def a_plan_that_cannot_be_applied_leaves_no_record() -> Checks:
    checks: Checks = {}
    for label, fault, texts in (
        ("a plan that fails", "plan_fails", ("exit 1", "plan.txt")),
        ("a refusal of the wrapper itself", "wrapper_refuses", ("exit 2", "plan.txt")),
        ("a state that moves during the plan", "state_moves", ("88", "89")),
    ):
        made = scene()
        made.planned("platform")
        made.stacks.faults = {fault}
        made.stacks.calls.clear()
        result = made.run("plan", *OPTIONS["platform"])
        checks |= refused(made, result, label, *texts)
        checks[f"{label}: the earlier record is gone too"] = not made.file("platform", "record.json").exists()
    made = scene()
    made.stacks.dirty = " M infra/platform/compute.tf\n"
    result = made.run("plan", *OPTIONS["platform"])
    checks |= refused(made, result, "uncommitted changes under infra/", "infra/platform/compute.tf")
    checks["uncommitted changes under infra/: no plan was made"] = not made.stacks.calls
    made = scene()
    made.stacks.changes["platform"] = 0
    result = made.run("plan", *OPTIONS["platform"])
    checks |= {
        "no changes: exit 0 and a text that nothing is to apply": result.code == 0 and "No changes" in result.out and "othing is to apply" in result.out,
        "no changes: no record and no apply command": not made.file("platform", "record.json").exists() and "--digest" not in result.out,
        "no changes: AWS saw no call": not made.host.log,
    }
    return checks


def an_apply_refuses_what_differs_from_the_record() -> Checks:
    checks: Checks = {}
    plan_again = "plan --platform --data-key-service volumes"
    made = scene(on=False)
    checks |= refused(made, made.run("apply", "--platform", "--digest", "1" * 64), "no plan on record", "no plan", "platform")
    made = scene(on=False)
    digest = made.planned("platform")
    result = made.run("apply", "--platform", "--digest", "1" * 64)
    checks |= refused(made, result, "another digest", "1" * 12, digest[:12], COMMIT[:12])
    planned_at = json.loads(made.file("platform", "record.json").read_text(encoding="utf-8")).get("planned_at", "?")
    checks["another digest: it shows 12 characters of both and the time of the plan"] = digest[:13] not in result.err and planned_at in result.err
    checks |= refused(made, made.run("apply", "--iam", "--digest", digest), "the digest of the other stack", "no plan", "iam")
    made.file("platform", "plan.tfplan").write_text("other bytes", encoding="utf-8")
    checks |= refused(made, made.run("apply", "--platform", "--digest", digest), "changed plan bytes", "changed after it was planned", plan_again)
    made.file("platform", "plan.tfplan").unlink()
    checks |= refused(made, made.run("apply", "--platform", "--digest", digest), "a missing plan file", "changed after it was planned", plan_again)
    for label, change, texts in (
        ("another commit", {"commit": "beef" + "0" * 36}, ("beef00000000", COMMIT[:12])),
        ("uncommitted infra/", {"dirty": "?? infra/iam/new.tf\n"}, ("infra/iam/new.tf",)),
    ):
        made = scene(on=False)
        digest = made.planned("platform")
        for name, value in change.items():
            setattr(made.stacks, name, value)
        checks |= refused(made, made.run("apply", "--platform", "--digest", digest), label, *texts, plan_again)
    made = scene(on=False)
    digest = made.planned("platform")
    made.stacks.serials["platform"] += 1
    result = made.run("apply", "--platform", "--digest", digest)
    checks |= refused(made, result, "a moved serial", "88", "89", "No changes", "apply is complete", plan_again)
    made = scene(on=False)
    digest = made.planned("platform")
    with mock.patch.object(Stacks, "read_state", lambda *_: {"serial": 88, "lineage": "another", "resources": []}):
        checks |= refused(made, made.run("apply", "--platform", "--digest", digest), "another lineage", "lineage", plan_again)
    return checks


def a_platform_apply_needs_both_host_volumes_before_the_stop() -> Checks:
    checks: Checks = {}
    by_hand = ("bash scripts/host.sh stop", "bash scripts/infrastructure/terraform.sh --platform --data-key-service volumes plan", "bash scripts/host.sh start")
    for label, lost in (("no data volume", ["data"]), ("no scratch volume", ["scratch"]), ("no host volume", ["data", "scratch"])):
        for on in (True, False):
            made = scene(on=on)
            digest = made.planned("platform")
            for name in lost:
                del made.stacks.volumes[name]
            result = made.run("apply", "--platform", "--digest", digest, "--stop-host")
            where = f"{label}, host {'on' if on else 'off'}"
            checks |= refused(made, result, where, " and ".join(f"no {name} volume" for name in lost), *by_hand)
            checks[f"{where}: the host is as it was"] = healthy(made) if on else at_zero(made)
    made = scene(on=False)
    digest = made.planned("platform")
    del made.stacks.volumes["scratch"]
    state = made.stacks.read_state("platform")
    nested = {**state["resources"][0], "name": "scratch", "module": "module.other"}
    with mock.patch.object(Stacks, "read_state", lambda *_: {**state, "resources": [*state["resources"], nested]}):
        checks |= refused(made, made.run("apply", "--platform", "--digest", digest), "a scratch volume of a module only", "no scratch volume")
    made = scene(on=False)
    digest = made.planned("platform")
    del made.stacks.volumes["data"]
    recorded = {**made.stacks.read_state("platform"), "outputs": {"data_volume_id": {"value": "vol-0123456789abcdef0", "type": "string"}}}
    with mock.patch.object(Stacks, "read_state", lambda *_: recorded):
        result = made.run("apply", "--platform", "--digest", digest)
    checks |= refused(made, result, "a lost data volume that the outputs still name", "no data volume", "--data-volume-snapshot-id", "import the old volume")
    checks["a lost data volume that the outputs still name: no plan is suggested that the wrapper refuses"] = by_hand[1] not in result.err
    made = scene("scratch_lost")
    digest = made.planned("platform")
    failed = made.run("apply", "--platform", "--digest", digest, "--stop-host")
    again = made.planned("platform")
    sent = len(made.host.log)
    result = made.run("apply", "--platform", "--digest", again)
    return checks | {
        "an apply that lost the scratch volume: exit 1 at zero": failed.code == 1 and at_zero(made),
        "an apply that lost the scratch volume: the next apply names the way by hand and changes nothing": result.code == 1
        and UNCHANGED in result.err
        and all(text in result.err for text in by_hand)
        and not made.writes(sent),
        **proved(made, digest),
    }


def an_apply_refuses_a_lock_a_hold_and_a_busy_host() -> Checks:
    checks: Checks = {}

    def attempt(label: str, prepare: Callable[[Scene], object], *texts: str, on: bool = True, words: tuple[str, ...] = ("--stop-host",)) -> Result:
        made = scene(on=on)
        digest = made.planned("iam")
        prepare(made)
        result = made.run("apply", "--iam", "--digest", digest, *words)
        checks.update(refused(made, result, label, *texts))
        checks[f"{label}: the host is as it was"] = healthy(made) if on and "between" not in label else True
        return result

    def value(name: str, text: str) -> Callable[[Scene], object]:
        return lambda made: made.host.parameters.__setitem__(name, text)

    held = json.dumps({"state": "held", "by": "stand-in", "at": "20261230T010203Z", "reason": "a services apply"})
    attempt(
        "an apply lock", value(LOCK, LOCK_HOLDER), "apply lock", LOCK_HOLDER, f"services_apply resolve --statement '<what you checked>' --token '{LOCK_HOLDER}'"
    )
    unknown = attempt("an apply lock of another form", value(LOCK, "a text"), "apply lock", "unknown form", "delete it by hand")
    checks["an apply lock of another form: its value is not shown"] = "a text" not in unknown.text
    attempt("the launch hold", value(HOLD, held), "launch hold is set", "services_apply")
    attempt("the launch hold at zero", value(HOLD, held), "launch hold is set", "services_apply", on=False)
    attempt("no hold parameter", lambda made: made.host.parameters.clear(), "launch hold", "does not exist", "services_apply")
    attempt("a hold that cannot be read", lambda made: made.host.handlers.pop(("ssm", "get-parameter")), "could not be read")
    attempt("a host that is on without --stop-host", lambda _: None, "host is on", "Airflow", "no pipeline run is active", "--stop-host", "job task", words=())
    busy = attempt("a running job task", lambda made: made.host.add_task(READER), READER)
    checks["a running job task: the refusal of the host stop is there word for word"] = (
        re.search(
            rf"stop refused: 1 job task\(s\) running \({READER} [0-9a-f]{{8}} running \d+ s\); wait for them \(stop --wait-seconds N\) or end them "
            r"\(aws_tasks stop\); stop --force-stop turns the host off anyway and ends them",
            busy.err,
        )
        is not None
    )
    attempt("a job task and no --stop-host", lambda made: made.host.add_task(READER), "host is on", "--stop-host", words=())

    def starting(made: Scene) -> None:
        made.host.desired = 1

    def ending(made: Scene) -> None:
        made.host.desired = 0

    def lingering(made: Scene) -> None:
        made.host.faults.add("stuck_container_instance")

    def unregistered(made: Scene) -> None:
        def none_listed(options: dict[str, list[str]]) -> dict[str, Any]:
            return {"containerInstanceArns": []}

        made.host.handlers[("ecs", "list-container-instances")] = none_listed

    for label, prepare, on, counts in (
        ("between states, the group asked for an instance", starting, False, (1, 0, 0)),
        ("between states, the instance is ending", ending, True, (0, 1, 1)),
        ("between states, a container instance is still active", lingering, False, (0, 0, 1)),
        ("between states, the instance is not registered", unregistered, True, (1, 1, 0)),
    ):
        texts = (f"desired capacity {counts[0]}", f"{counts[1]} instance(s)", f"{counts[2]} active container instance(s)", "between states")
        attempt(label, prepare, *texts, on=on)
    return checks


def finished(made: Scene, result: Result, stack: str, digest: str, start: int = 0) -> Checks:
    """The end of a whole run."""
    folder = made.folder / stack
    log = (folder / "log.txt").read_text(encoding="utf-8").splitlines()
    return {
        "exit 0": result.code == 0,
        "one apply was sent and nothing is left to change": len(made.applies()) == 1 and made.stacks.changes[stack] == 0,
        "the host is healthy on the new template version": healthy(made),
        "the host was turned on once": made.raised(start) == 1,
        "the second plan asked for changes with the same options and saved nothing": made.stacks.calls[-1]["arguments"]
        == [*OPTIONS[stack], "plan", "-no-color", "-detailed-exitcode"],
        "the outputs of the apply and of the check are kept": "Apply complete!" in (folder / "apply.txt").read_text(encoding="utf-8")
        and "No changes" in (folder / "check.txt").read_text(encoding="utf-8"),
        "the kept output has no color codes": "\x1b" not in (folder / "apply.txt").read_text(encoding="utf-8"),
        "every log line has its UTC time": bool(log) and all(re.match(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ .*\S", line) for line in log),
        "the log holds the steps of the host session too": any("host_registered" in line for line in log),
        "the output names no ARN and no account": not re.search(r"arn:aws|\b\d{12}\b", result.text),
        **proved(made, digest),
    }


def a_whole_run_from_a_running_host() -> Checks:
    checks: Checks = {}
    for stack in OPTIONS:
        made = scene("late_volume:40")
        digest = made.planned(stack)
        result = made.run("apply", f"--{stack}", "--digest", digest, "--stop-host")
        dumps = [task for task in made.host.tasks.values() if task["key"] == "postgres_final_backup"]
        volume_reads = [entry for entry in made.host.log[: made.applies()[0]["at"]] if entry["operation"] == "describe-volumes"]
        ended = {**finished(made, result, stack, digest), "the final dump was taken once, before the stop": len(dumps) == 1}
        ended["platform waits for both volumes and iam reads none"] = (
            len(volume_reads) > 1 and all(entry["options"]["--volume-ids"] == sorted(VOLUMES.values()) for entry in volume_reads)
            if stack == "platform"
            else not volume_reads
        )
        checks |= {f"{stack}: {name}": passed for name, passed in ended.items()}
        repeated = made.run("apply", f"--{stack}", "--digest", digest, "--stop-host")
        checks[f"{stack}: the same command again is refused, because the state moved"] = repeated.code == 1 and "No changes" in repeated.err
        checks[f"{stack}: and it leaves the host on"] = healthy(made) and len(made.applies()) == 1
    return checks


def a_whole_run_from_zero() -> Checks:
    checks: Checks = {}
    for stack, words in (("iam", ()), ("platform", ("--stop-host",))):
        made = scene(on=False)
        digest = made.planned(stack)
        result = made.run("apply", f"--{stack}", "--digest", digest, *words)
        before = [entry["operation"] for entry in made.host.log[: made.applies()[0]["at"]]]
        ended = finished(made, result, stack, digest)
        ended["no stop, no final dump and no job task check ran"] = not CHANGING & set(before) and "list-tasks" not in before
        checks |= {f"{stack}: {name}": passed for name, passed in ended.items()}
    return checks


def the_start_gets_the_given_arguments() -> Checks:
    made = scene(on=False)
    digest = made.planned("iam")
    result = made.run("apply", "--iam", "--digest", digest, "--", "--code-run", CODE_RUN, "--code-sha256", CODE_SHA)
    checks = {"the host shows the code of the given run": result.code == 0 and made.host.checkout == CODE_SHA and made.host.code_run == CODE_RUN}
    checks |= proved(made, digest)
    made = scene(on=False)
    digest = made.planned("iam")
    with mock.patch.object(Session, "start") as start:
        made.run("apply", "--iam", "--digest", digest, "--", "--keep-on", "--catalog-recovery", "--new-databases")
    checks["every other argument reaches the start"] = start.call_args == mock.call(True, code=None, catalog_recovery=True, new_databases=True)
    for label, faults, shown in (("a whole run", (), ["stop", "start"]), ("a start that fails", ("exit_code:host_prepare=1",), ["stop", "start"])):
        explained = scene(*faults)
        digest = explained.planned("iam")
        with mock.patch.object(Session, "explain_failures") as explain:
            explained.run("apply", "--iam", "--digest", digest, "--stop-host")
        checks[f"{label}: the reasons of failed tasks are shown after the stop and after the start"] = [
            call.args[0] for call in explain.call_args_list
        ] == shown
    checks["the start reads the names again, after the apply"] = made.opened == [True, True]
    return checks


def no_apply_while_the_host_or_a_volume_stays() -> Checks:
    checks: Checks = {}
    for label, fault, stack, text in (
        ("an instance that never ends", "never_terminate", "iam", "host termination"),
        ("a container instance that stays active", "stuck_container_instance", "iam", "active container instance"),
        ("a data volume that stays in use", "stuck_volume", "platform", "volume"),
    ):
        made = scene(fault)
        digest = made.planned(stack)
        begun = made.host.now
        result = made.run("apply", f"--{stack}", "--digest", digest, "--stop-host")
        checks |= {
            f"{label}: exit 1 with its name": result.code == 1 and text in result.err and UNCHANGED not in result.err,
            f"{label}: no apply was sent": not made.applies() and made.stacks.changes[stack] == 1,
            f"{label}: the host was not turned on again": made.raised() == 0 and made.host.desired == 0,
            f"{label}: the wait had a deadline": 0 < made.host.now - begun <= 2 * 3600,
            f"{label}: the way on is there": "bash scripts/host.sh" in result.err and "run the same command again" in result.err,
        }
        made.host.faults.clear()
        if fault == "never_terminate":
            made.host.terminate_at = made.host.now
            made.host.advance(1)
        made.host.log.clear()
        again = made.run("apply", f"--{stack}", "--digest", digest, "--stop-host")
        checks |= {f"{label}: once it is gone, the same command: {name}": passed for name, passed in finished(made, again, stack, digest).items()}
    made = scene()
    digest = made.planned("iam")
    stop = Session.stop

    def late_job(session: Session, *arguments: Any, **options: Any) -> None:
        made.host.add_task(READER)
        stop(session, *arguments, **options)

    with mock.patch.object(Session, "stop", late_job):
        result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
    checks["a job task that starts after the check of this command is seen by the host stop, and nothing is applied"] = (
        result.code == 1 and "stop refused" in result.err and healthy(made) and not made.writes() and not made.applies()
    )
    for label, desired, instances, active in (("the desired capacity", 1, 0, 0), ("a group instance", 0, 1, 0), ("an active container instance", 0, 0, 1)):
        made = scene()
        digest = made.planned("iam")

        def one_left(session: Session, made: Scene = made, desired: int = desired, instances: int = instances, active: int = active) -> None:
            before = made.host.autoscaling_describe_auto_scaling_groups({}), made.host.ecs_list_container_instances({})
            stop(session)
            group = {**before[0]["AutoScalingGroups"][0], "DesiredCapacity": desired}
            group["Instances"] = group["Instances"][:instances]
            listed = {"containerInstanceArns": before[1]["containerInstanceArns"][:active]}
            made.host.handlers[("autoscaling", "describe-auto-scaling-groups")] = lambda options: {"AutoScalingGroups": [group]}
            made.host.handlers[("ecs", "list-container-instances")] = lambda options: listed

        with mock.patch.object(Session, "stop", one_left):
            result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
        checks[f"only {label} is left after the stop: nothing is applied"] = (
            result.code == 1 and "no active container instance" in result.err and not made.applies() and made.raised() == 0
        )
    return checks


def a_new_plan_during_the_apply_changes_nothing_of_it() -> Checks:
    """Another ``plan`` run ends directly before one call of the running apply, and so replaces the record and the saved plan."""
    checks: Checks = {}
    for label, operation in (("during the host stop", "set-desired-capacity"), ("after the last check", "terraform.sh")):
        made = scene()
        digest = made.planned("iam")
        newer: list[str] = []

        genuine = made.host.autoscaling_set_desired_capacity

        def replan(made: Scene = made, newer: list[str] = newer) -> None:
            made.host.before_call = made.stacks.before_call = lambda: None
            newer.append(made.planned("iam"))

        def during_the_stop(
            options: dict[str, list[str]], newer: list[str] = newer, replan: Callable[[], None] = replan, genuine: Callable[..., dict[str, Any]] = genuine
        ) -> dict[str, Any]:
            if not newer:
                replan()
            return genuine(options)

        if operation == "terraform.sh":
            made.stacks.before_call = replan
        else:
            made.host.handlers[("autoscaling", operation)] = during_the_stop
        result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
        checks |= {
            f"a new plan {label}: it was made and it is another one": len(newer) == 1 and newer[0] not in (digest, "0" * 64),
            f"a new plan {label}: the whole run ends with the given plan": result.code == 0 and healthy(made) and len(made.applies()) == 1,
            **{f"a new plan {label}: {name}": passed for name, passed in proved(made, digest).items()},
        }
    return checks


def recovered(made: Scene, stack: str, earlier: str) -> Checks:
    """The rerun after a failed apply of the plan ``earlier``, as its message says: a new plan, then its apply."""
    count, sent = len(made.host.log), len(made.applies())
    digest = made.planned(stack)
    result = made.run("apply", f"--{stack}", "--digest", digest)
    return {
        "the new plan and its apply end as a whole run does": result.code == 0 and healthy(made) and made.stacks.changes[stack] == 0,
        "one more apply was sent": len(made.applies()) == sent + 1,
        "it stopped nothing": made.writes(count)[:1] == ["set-desired-capacity"] and made.raised(count) == 1,
        **{f"rerun, {name}": passed for name, passed in proved(made, earlier, digest).items()},
    }


def no_start_after_a_failed_apply_or_a_change_that_is_left() -> Checks:
    checks: Checks = {}
    for label, fault, text, kept in (
        ("a failed apply", "apply_fails", "exit 1", "apply.txt"),
        ("an apply past its deadline", "apply_hangs", "deadline", "log.txt"),
        ("a change that is left", "changes_left", "still shows changes", "check.txt"),
    ):
        for stack in OPTIONS:
            made = scene(fault)
            digest = made.planned(stack)
            result = made.run("apply", f"--{stack}", "--digest", digest, "--stop-host")
            where = f"{label} of {stack}"
            checks |= {
                f"{where}: exit 1 with its cause": result.code == 1 and text in result.err and UNCHANGED not in result.err,
                f"{where}: the host stays at zero": made.raised() == 0 and at_zero(made) and "host stays off" in result.err,
                f"{where}: the message names the kept output and the way on": str(made.file(stack, kept)) in result.err
                and f"plan {' '.join(OPTIONS[stack])}" in result.err
                and "bash scripts/host.sh start" in result.err,
                f"{where}: the kept output is there": made.file(stack, kept).stat().st_size > 0,
                **{f"{where}: {name}": passed for name, passed in proved(made, digest).items()},
            }
            repeated = made.run("apply", f"--{stack}", "--digest", digest)
            checks[f"{where}: the old plan is refused, because the state moved"] = repeated.code == 1 and "No changes" in repeated.err and at_zero(made)
            checks |= {f"{where}: {name}": passed for name, passed in recovered(made, stack, digest).items()}
    made = scene("apply_hangs")
    digest = made.planned("iam")
    checks["an apply past its deadline names the state lock that Terraform may leave"] = (
        "state lock" in made.run("apply", "--iam", "--digest", digest, "--stop-host").err
    )
    return checks


def the_second_plan_follows_a_dropped_service() -> Checks:
    """The services of every platform call come from ``platform_selection`` of the wrapper, over the state that the apply left."""
    made = scene(on=False)
    digest = made.planned("platform", DROP)
    result = made.run("apply", "--platform", "--digest", digest)
    calls = [call["arguments"] for call in made.stacks.calls]
    checks = {
        "a service that is off the key: exit 0 with a healthy host": result.code == 0 and healthy(made),
        "a service that is off the key: the state holds the other one only": made.stacks.keyed == {"volumes"},
        "a service that is off the key: the plan and the apply name it": len(calls) == 3 and all(call[: len(DROP)] == DROP for call in calls[:2]),
        "a service that is off the key: the plan after the apply leaves it out": calls[-1]
        == ["--platform", "--data-key-service", "volumes", "plan", "-no-color", "-detailed-exitcode"],
        "a service that is off the key: the wrapper refuses to drop it again": made.stacks.wrapper([*DROP, "plan"], 1).returncode == 2,
        **{f"a service that is off the key: {name}": passed for name, passed in proved(made, digest, options=DROP).items()},
    }
    made = scene("drop_left")
    digest = made.planned("platform", DROP)
    result = made.run("apply", "--platform", "--digest", digest, "--stop-host")
    checks |= {
        "a service that is still on the key: exit 1 with its name": result.code == 1 and "still on the data key: logs" in result.err,
        "a service that is still on the key: the host stays at zero": made.raised() == 0 and at_zero(made) and "host stays off" in result.err,
        "a service that is still on the key: no plan without the drop was made": len(made.stacks.calls) == 2,
        "a service that is still on the key: the way on is a new plan with the drop": f"plan {' '.join(DROP)}" in result.err and UNCHANGED not in result.err,
    }
    again = made.planned("platform", DROP)
    result = made.run("apply", "--platform", "--digest", again)
    return checks | {
        "a service that is still on the key: the way on takes it off and starts the host": result.code == 0
        and healthy(made)
        and made.stacks.keyed == {"volumes"},
        **{f"a service that is still on the key: {name}": passed for name, passed in proved(made, digest, again, options=DROP).items()},
    }


def stay_off_ends_at_zero_with_the_start_command() -> Checks:
    made = scene()
    digest = made.planned("platform")
    result = made.run("apply", "--platform", "--digest", digest, "--stop-host", "--stay-off")
    return {
        "exit 0": result.code == 0,
        "the apply is complete and checked": made.stacks.changes["platform"] == 0 and len(made.stacks.calls) == 3,
        "the host stays at zero": at_zero(made) and made.raised() == 0,
        "the start command is printed": "bash scripts/host.sh start" in result.out,
        "the names were read as for a stop": made.opened == [False],
        **proved(made, digest),
    }


def a_start_that_fails_or_is_unhealthy_is_named() -> Checks:
    checks: Checks = {}
    for label, fault, text in (
        ("an instance of an earlier template version", "old_template", "template version"),
        ("a service with no task", "lost_service", SERVICES["polaris"]),
    ):
        made = scene(fault)
        digest = made.planned("iam")
        result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
        checks |= {
            f"{label}: exit 1 with its name": result.code == 1 and text in result.err,
            f"{label}: the host is left on for reading": made.host.desired == 1 and made.host.instance_active() and "host is left on" in result.err,
            f"{label}: the way on reads the status": "bash scripts/host.sh status" in result.err,
            **{f"{label}: {name}": passed for name, passed in proved(made, digest).items()},
        }
    genuine = Session.status
    for label, change, text in (
        ("an absent service", {"absent_services": ["stand-in-gone"]}, "service stand-in-gone is absent"),
        ("a lost container instance", {"active_container_instances": 0}, "0 active container instance(s)"),
        ("a second instance", {"group_instances": 2}, "2 instance(s)"),
        ("a pending task", {"services": {"stand-in-slow": {"desired": 1, "running": 1, "pending": 1}}}, "1 pending"),
        ("a task too many", {"services": {"stand-in-slow": {"desired": 1, "running": 2, "pending": 0}}}, "runs 2 of 1"),
    ):
        made = scene(on=False)
        digest = made.planned("iam")
        with mock.patch.object(Session, "status", lambda session, change=change: {**genuine(session), **change}):
            result = made.run("apply", "--iam", "--digest", digest)
        checks[f"{label}: exit 1 with its name, and the host is left on"] = result.code == 1 and text in result.err and made.host.desired == 1
        checks |= {f"{label}: {name}": passed for name, passed in proved(made, digest).items()}
    for label, desired, instances in (
        ("a host that is gone after the status read", 0, 0),
        ("no instance at capacity 1 after the status read", 1, 0),
        ("a second instance after the status read", 1, 2),
        ("a larger capacity after the status read", 2, 1),
    ):
        made = scene(on=False)
        digest = made.planned("iam")

        def then_changed(session: Session, made: Scene = made, desired: int = desired, instances: int = instances) -> dict[str, Any]:
            status = genuine(session)
            read = made.host.autoscaling_describe_auto_scaling_groups

            def changed(options: dict[str, list[str]]) -> dict[str, Any]:
                answer = read(options)
                group = answer["AutoScalingGroups"][0]
                group["DesiredCapacity"], group["Instances"] = desired, (group["Instances"] * 2)[:instances]
                return answer

            made.host.handlers[("autoscaling", "describe-auto-scaling-groups")] = changed
            return status

        with mock.patch.object(Session, "status", then_changed):
            result = made.run("apply", "--iam", "--digest", digest)
        checks |= {
            f"{label}: exit 1 with both counts": result.code == 1 and f"desired capacity {desired} and {instances} instance(s)" in result.err,
            f"{label}: it is not called healthy": "host_healthy" not in result.out and "host is left on" in result.err,
            **{f"{label}: {name}": passed for name, passed in proved(made, digest).items()},
        }
    made = scene("exit_code:host_prepare=1", on=False)
    digest = made.planned("iam")
    result = made.run("apply", "--iam", "--digest", digest, "--", "--new-databases")
    checks |= {
        "a start that fails: exit 1, and the start stopped the host itself": result.code == 1 and at_zero(made) and "host_prepare" in result.err,
        "a start that fails: the way on is the start command with its arguments": "bash scripts/host.sh start --new-databases" in result.err
        and "apply is complete" in result.err,
        **{f"a start that fails: {name}": passed for name, passed in proved(made, digest).items()},
    }
    return checks


@contextlib.contextmanager
def terminal_signals() -> Iterator[None]:
    """SIGINT raises KeyboardInterrupt here also when the run was started with SIGINT ignored."""
    earlier = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, earlier)


def a_signal_never_cuts_an_apply() -> Checks:
    checks: Checks = {}
    for number in (signal.SIGINT, signal.SIGTERM):
        made = scene(on=False)
        digest = made.planned("iam")
        made.stacks.before_call = partial(signal.raise_signal, number)
        with terminal_signals():
            result = made.run("apply", "--iam", "--digest", digest)
        name = number.name
        checks |= {
            f"{name}: the apply ran to its end and its output is kept": made.stacks.changes["iam"] == 0 and made.file("iam", "apply.txt").exists(),
            f"{name}: then the command ended with exit 1": result.code == 1 and name in result.text,
            f"{name}: nothing ran after it and the host stays at zero": len(made.stacks.calls) == 2 and made.raised() == 0 and at_zero(made),
            f"{name}: the way on is a new plan": "plan --iam" in result.err and "No changes" in result.err,
            **{f"{name}: {proof}": passed for proof, passed in proved(made, digest).items()},
        }
    return checks


def follow_the_way_on(made: Scene, digest: str) -> Result:
    """What the owner does after an interrupted run, as its messages say: the same command, a stop for a host between states, and a new plan when the
    state moved, whose "No changes" leaves only the start."""
    result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
    if result.code == 1 and "between states" in result.err:
        session = made.session(False)
        session.report = lambda _: None
        session.stop()
        result = made.run("apply", "--iam", "--digest", digest, "--stop-host")
    if result.code == 1 and "the state changed" in result.err:
        planned = made.run("plan", *OPTIONS["iam"])
        if planned.code == 0 and "No changes" in planned.out and not healthy(made):
            session = made.session(True)
            session.report = lambda _: None
            session.start()
        return planned
    return result


def an_interrupt_at_every_call_leaves_a_run_that_can_go_on() -> Checks:
    """A real SIGINT directly before the first call of the apply, before the second one and so on, to the last call of a whole run."""
    made = scene()
    digest = made.planned("iam")
    made.stacks.calls.clear()
    whole = made.run("apply", "--iam", "--digest", digest, "--stop-host")
    total = len(made.host.log) + len(made.stacks.calls)
    problems: dict[str, list[int]] = {}

    def note(point: int, checks: Checks) -> None:
        for name, passed in checks.items():
            problems.setdefault(name, [])
            if not passed:
                problems[name].append(point)

    for point in range(1, total + 1):
        made = scene()
        digest = made.planned("iam")
        count = 0

        def interrupt(point: int = point) -> None:
            nonlocal count
            count += 1
            if count == point:
                signal.raise_signal(signal.SIGINT)

        made.host.before_call = made.stacks.before_call = interrupt
        with terminal_signals():
            stopped = made.run("apply", "--iam", "--digest", digest, "--stop-host")
        made.host.before_call = made.stacks.before_call = lambda: None
        complete = made.stacks.changes["iam"] == 0
        checked = made.file("iam", "check.txt").exists()
        note(
            point,
            {
                "the interrupted run ends with exit 1 and a way on": stopped.code == 1
                and "Traceback" not in stopped.text
                and ("bash scripts/host.sh" in stopped.err or f"{UNCHANGED} Run the same command again" in stopped.err),
                "no capacity 1 request without a complete and checked apply": made.raised() == 0 or (complete and checked),
                **{f"first run, {name}": passed for name, passed in proved(made, digest).items()},
            },
        )
        ended = follow_the_way_on(made, digest)
        note(
            point,
            {
                "the way on ends as a whole run does": ended.code == 0 and healthy(made) and made.stacks.changes["iam"] == 0,
                "the change was applied once": len(made.applies()) == 1,
                **{f"after the way on, {name}": passed for name, passed in proved(made, digest).items()},
            },
        )
    checks = {f"{name}{f' (not at the calls {points})' if points else ''}": not points for name, points in problems.items()}
    checks[f"the whole run has every call of its stages ({total})"] = whole.code == 0 and total > 60
    return checks


def the_real_parser_accepts_every_wrapper_call() -> Checks:
    """Each distinct call that the cases above send, given to the committed wrapper's own option parsing."""
    from scripts.infrastructure.run_owner_scripts_e2e import option_parser

    calls: list[list[str]] = []
    for options in (*OPTIONS.values(), DROP):
        made = scene(on=False)
        stack = options[0].removeprefix("--")
        made.run("apply", options[0], "--digest", made.planned(stack, options), "--stay-off")
        calls += [call["arguments"] for call in made.stacks.calls]
    checks = {
        "plan, apply and check of both stacks and of a dropped service were recorded": len(calls) == 9,
        "the plan and the apply of the dropped service name it": sum("--drop-data-key-service" in call for call in calls) == 2,
    }
    with tempfile.TemporaryDirectory(prefix="host_off_apply_parser_") as directory:
        folder = Path(directory)
        parser = option_parser(folder)
        for words in calls:
            shown = " ".join(Path(word).name if word.startswith("/") else word for word in words)
            checks[f"accepted: {shown}"] = not owner_commands.check_words(["bash", "scripts/infrastructure/terraform.sh", *words], folder, parser)
        mistyped = ["bash", "scripts/infrastructure/terraform.sh", "--platforms", *calls[0][1:]]
        checks["a mistyped option is refused"] = bool(owner_commands.check_words(mistyped, folder, parser))
    return checks


def the_command_line_ends_with_its_exit_codes() -> Checks:
    """``python -m`` in a child process, with the ``bash`` and ``git`` programs, the AWS runner, the configuration and the state read replaced."""
    with tempfile.TemporaryDirectory(prefix="host_off_apply_entry_") as directory:
        work = Path(directory)
        (work / "sitecustomize.py").write_text(SITE, encoding="utf-8")
        (work / "programs").mkdir()
        environment = {
            **os.environ,
            "PATH": programs(work / "programs"),
            "PYTHONPATH": f"{work}{os.pathsep}{REPO_ROOT}",
            SCENARIO: json.dumps({"host_on": True}),
            RESULT: str(work / "result.json"),
            WORK: str(work),
        }

        def entry(*words: str) -> tuple[Result, dict[str, Any]]:
            ended = run_command(sys.executable, ["-m", MODULE, *words], cwd=REPO_ROOT, env=environment, timeout=CHILD_SECONDS)
            state = json.loads((work / "result.json").read_text(encoding="utf-8")) if (work / "result.json").exists() else {}
            return Result(ended.returncode, ended.stdout, ended.stderr), state

        usage, _ = entry("plan", "--services")
        unplanned, untouched = entry("apply", "--iam", "--digest", "0" * 64)
        planned, _ = entry("plan", *OPTIONS["iam"])
        found = re.search(r"\b[0-9a-f]{64}\b", planned.out)
        digest = found.group() if found else "0" * 64
        host_on, still_on = entry("apply", "--iam", "--digest", digest)
        applied, stopped = entry("apply", "--iam", "--digest", digest, "--stop-host", "--stay-off")
        nothing, _ = entry("plan", *OPTIONS["iam"])
        calls_of_iam = (work / "calls").read_text(encoding="utf-8").splitlines() if (work / "calls").exists() else []
        (work / "applied").unlink(missing_ok=True)
        dropping, _ = entry("plan", *DROP)
        found_drop = re.search(r"\b[0-9a-f]{64}\b", dropping.out)
        left, left_state = entry("apply", "--platform", "--digest", found_drop.group() if found_drop else "0" * 64, "--stop-host")
        calls = (work / "calls").read_text(encoding="utf-8").splitlines() if (work / "calls").exists() else []
    everything = (usage, unplanned, planned, host_on, applied, nothing, dropping, left)
    return {
        "a refused stack exits 2": usage.code == 2 and "terraform.sh" in usage.err,
        "an apply without a plan exits 1 and changes nothing": unplanned.code == 1 and UNCHANGED in unplanned.err and not untouched.get("writes"),
        "a plan exits 0 with its digest": planned.code == 0 and found is not None,
        "a host that is on without --stop-host exits 1 and changes nothing": host_on.code == 1 and "--stop-host" in host_on.err and not still_on.get("writes"),
        "the whole apply exits 0 at zero": applied.code == 0 and stopped.get("desired") == 0 and stopped.get("instance_up") is False,
        "a plan with no changes exits 0": nothing.code == 0 and "No changes" in nothing.out,
        "bash got the wrapper with its arguments": len(calls_of_iam) == 4
        and all(line.startswith("scripts/infrastructure/terraform.sh --iam ") for line in calls_of_iam),
        "a dropped service that the state still holds on the project's key exits 1 at zero": left.code == 1
        and "still on the data key: logs" in left.err
        and left_state.get("desired") == 0
        and len(calls) == 6,
        "no traceback": not any("Traceback" in result.text for result in everything),
    }


def the_termination_handler_is_given_back() -> Checks:
    """The command turns SIGTERM into its own failure while it runs, and leaves the caller's handler as it was."""
    restore = install_termination_handler()
    try:
        ours = signal.getsignal(signal.SIGTERM)
        made = scene(on=False)
        made.host.before_call = partial(signal.raise_signal, signal.SIGTERM)
        result = made.run("apply", "--iam", "--digest", made.planned("iam"))
        return {
            "SIGTERM before any change ends with exit 1 and no change": result.code == 1 and "SIGTERM" in result.err and UNCHANGED in result.err,
            "the caller's handler is back": signal.getsignal(signal.SIGTERM) is ours,
        }
    finally:
        restore()


def scoped(case: Callable[[], Checks]) -> Callable[[], Checks]:
    """``case`` with one temporary folder for everything that it and the command make, which is removed at its end."""

    def run() -> Checks:
        with tempfile.TemporaryDirectory(prefix="host_off_apply_case_") as folder, mock.patch.object(tempfile, "tempdir", folder):
            return case()

    return run


STEPS: dict[str, Callable[[], Checks]] = {
    "off_apply_other_stacks_and_options_are_refused_with_the_right_tool": other_stacks_and_options_are_refused_with_the_right_tool,
    "off_apply_a_plan_writes_one_record_and_never_touches_the_host": a_plan_writes_one_record_and_never_touches_the_host,
    "off_apply_a_plan_that_cannot_be_applied_leaves_no_record": a_plan_that_cannot_be_applied_leaves_no_record,
    "off_apply_an_apply_refuses_what_differs_from_the_record": an_apply_refuses_what_differs_from_the_record,
    "off_apply_a_platform_apply_needs_both_host_volumes_before_the_stop": a_platform_apply_needs_both_host_volumes_before_the_stop,
    "off_apply_an_apply_refuses_a_lock_a_hold_and_a_busy_host": an_apply_refuses_a_lock_a_hold_and_a_busy_host,
    "off_apply_a_whole_run_from_a_running_host": a_whole_run_from_a_running_host,
    "off_apply_a_whole_run_from_zero": a_whole_run_from_zero,
    "off_apply_the_start_gets_the_given_arguments": the_start_gets_the_given_arguments,
    "off_apply_no_apply_while_the_host_or_a_volume_stays": no_apply_while_the_host_or_a_volume_stays,
    "off_apply_a_new_plan_during_the_apply_changes_nothing_of_it": a_new_plan_during_the_apply_changes_nothing_of_it,
    "off_apply_no_start_after_a_failed_apply_or_a_change_that_is_left": no_start_after_a_failed_apply_or_a_change_that_is_left,
    "off_apply_the_second_plan_follows_a_dropped_service": the_second_plan_follows_a_dropped_service,
    "off_apply_stay_off_ends_at_zero_with_the_start_command": stay_off_ends_at_zero_with_the_start_command,
    "off_apply_a_start_that_fails_or_is_unhealthy_is_named": a_start_that_fails_or_is_unhealthy_is_named,
    "off_apply_a_signal_never_cuts_an_apply": a_signal_never_cuts_an_apply,
    "off_apply_an_interrupt_at_every_call_leaves_a_run_that_can_go_on": an_interrupt_at_every_call_leaves_a_run_that_can_go_on,
    "off_apply_the_real_parser_accepts_every_wrapper_call": the_real_parser_accepts_every_wrapper_call,
    "off_apply_the_command_line_ends_with_its_exit_codes": the_command_line_ends_with_its_exit_codes,
    "off_apply_the_termination_handler_is_given_back": the_termination_handler_is_given_back,
}
CASES = {name: scoped(case) for name, case in STEPS.items()}
