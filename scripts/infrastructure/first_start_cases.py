"""Cases of the first services apply of a new account, each through the real ``terraform.sh``, renderer and ``services_apply`` in a scratch copy of the
repository with the stand-in ``aws`` and ``terraform`` of ``first_start_stand_ins``. A case reads the exit code, the printed text, the calls and what stays."""

from __future__ import annotations

import functools
import hashlib
import json
import re
import shlex
import shutil
import sys
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from scripts.infrastructure import first_start_stand_ins as stand_ins
from scripts.infrastructure.services_apply import FIRST_HOLD, FIRST_HOLDER, MIGRATION_HOLD, hold_value
from scripts.process import run_command

ROOT = Path(__file__).resolve().parents[2]
WRAPPER = "scripts/infrastructure/terraform.sh"
CLONED = ("scripts", "infra", "data_contracts", "orchestration", "monitoring")
IMAGE_RECORD = "infra/services/images.auto.tfvars.json"
SETTINGS = {
    "AWS_ACCOUNT_ID": stand_ins.ACCOUNT,
    "AWS_PROFILE": stand_ins.PROFILE,
    "AWS_REGION": stand_ins.REGION,
    "ENVIRONMENT": stand_ins.ENVIRONMENT,
    "PROJECT_NAME": stand_ins.PROJECT,
    "S3_BUCKET": stand_ins.BUCKET,
}
PLAN = "infra/services/first.tfplan"
STEPS = "scripts.infrastructure.services_apply"
# The waits of services_apply end at once: the virtual services change only between two commands.
WITHOUT_WAITS = (
    f"import sys\nfrom {STEPS.rpartition('.')[0]} import services_apply\n"
    "services_apply.HOLD_SETTLE_SECONDS = services_apply.STABLE_SECONDS = 0\nsys.exit(services_apply.main(sys.argv[1:]))\n"
)
TOKEN = re.compile(r"[A-Za-z0-9._-]+:[0-9]+:[0-9]{8}T[0-9]{6}Z:[0-9a-f]{8}")
Result = tuple[int, str, list[str]]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


class Scratch:
    """A scratch copy of the repository, whose own Python modules and wrapper run against the stand-in stand_ins."""

    def __init__(self, root: Path) -> None:
        self.root, self.state_file = root, root / "state.json"

    def write(self, state: dict[str, Any]) -> None:
        self.state_file.write_text(json.dumps(state), encoding="utf-8")

    def read(self) -> dict[str, Any]:
        state: dict[str, Any] = json.loads(self.state_file.read_text(encoding="utf-8"))
        return state

    def change(self, mutate: Callable[[dict[str, Any]], object]) -> None:
        state = self.read()
        mutate(state)
        self.write(state)

    def run(self, script: str, *arguments: str) -> Result:
        """Run one bash script of the scratch root; the exit code, all printed text and the calls that it made."""
        before = len(self.read()["calls"])
        (self.root / "call.sh").write_text(f"exec bash {shlex.join([script, *arguments])}\n", encoding="utf-8")
        environment = {
            "PATH": f"{self.root / 'bin'}:/usr/bin:/bin:/usr/sbin:/sbin",
            "HOME": str(self.root),
            "STAND_IN_STATE": str(self.state_file),
            "STAND_IN_PYTHON": sys.executable,
            "PYTHONPATH": str(self.root),
            "PYTHONPYCACHEPREFIX": str(self.root.parent / "pycache"),
        }
        result = run_command("bash", ["call.sh"], cwd=self.root, env=environment, timeout=120)
        return result.returncode, result.stdout + result.stderr, self.read()["calls"][before:]


def replacing(values: dict[str, Any]) -> Callable[[dict[str, Any]], object]:
    return lambda state: state.update(values)


@contextmanager
def new_checkout() -> Iterator[Scratch]:
    """A clone of the repository in a new account: the platform is applied, the images are recorded and no service exists."""
    ignored = shutil.ignore_patterns("__pycache__", ".terraform", "*.tfstate*", "*.tfvars", "*.tfvars.json", "*.tfplan", "tests")
    with tempfile.TemporaryDirectory(prefix="first_start_") as folder:
        root = Path(folder).resolve() / "a clone"
        for name in CLONED:
            shutil.copytree(ROOT / name, root / name, ignore=ignored)
        (root / "config").symlink_to(ROOT / "config", target_is_directory=True)
        (root / ".env").write_text("".join(f"{key}={value}\n" for key, value in SETTINGS.items()), encoding="utf-8")
        scratch = Scratch(root)
        call = f'exec "$STAND_IN_PYTHON" -S {shlex.quote(str(root / "scripts/infrastructure/first_start_stand_ins.py"))}'
        programs = {f"bin/{tool}": f'{call} {tool} "$@"\n' for tool in ("aws", "terraform")}
        programs[".venv/bin/python"] = (
            f'case "$2" in\n  *.data_key_cutover) {call} python "$@" ;;\n'
            f'  {STEPS}) shift 2; exec "$STAND_IN_PYTHON" without_waits.py "$@" ;;\nesac\n'
            'exec "$STAND_IN_PYTHON" "$@"\n'
        )
        for relative, body in programs.items():
            (root / relative).parent.mkdir(parents=True, exist_ok=True)
            (root / relative).write_text(f"#!/bin/sh\n{body}", encoding="utf-8")
            (root / relative).chmod(0o755)
        (root / "without_waits.py").write_text(WITHOUT_WAITS, encoding="utf-8")
        (root / "started.sh").write_text(f'echo $$ > {stand_ins.STARTED_PID}\nexec "$@"\n', encoding="utf-8")
        (root / IMAGE_RECORD).write_text(json.dumps({"image_digests": stand_ins.DIGESTS}), encoding="utf-8")
        scratch.write(stand_ins.new_account())
        yield scratch


def wrapper(scratch: Scratch, *arguments: str) -> Result:
    return scratch.run("started.sh", "bash", WRAPPER, *arguments)


def steps(scratch: Scratch, *arguments: str) -> Result:
    return scratch.run("started.sh", ".venv/bin/python", "-m", STEPS, *arguments)


def make_plan(scratch: Scratch) -> None:
    code, text, _ = wrapper(scratch, "--services", "plan", f"-out={scratch.root / PLAN}")
    require(code == 0, f"the plan failed: {text}")


def apply(scratch: Scratch, *options: str) -> Result:
    return wrapper(scratch, "--services", *options, "apply", str(scratch.root / PLAN))


def held(scratch: Scratch) -> str:
    """The state of the launch hold: ``none``, ``clear`` or the one that its value names."""
    value = scratch.read()["ssm"].get(stand_ins.HOLD, "none")
    return str(json.loads(value)["state"]) if value.startswith("{") else str(value)


def ran_sign(scratch: Scratch) -> bool:
    """Whether an ordinary hold carries the sign that the services ran."""
    fields = json.loads(scratch.read()["ssm"][stand_ins.HOLD])
    return fields["state"] == "held" and fields.get("ran") is True


def lock(scratch: Scratch) -> str | None:
    value: str | None = scratch.read()["ssm"].get(stand_ins.LOCK)
    return value


def shown(scratch: Scratch, text: str) -> str:
    return TOKEN.sub("<TOKEN>", text).replace(str(scratch.root), "<ROOT>")


def short(calls: list[str]) -> list[str]:
    """The program and the operation of each call, with the stack of a Terraform call."""
    return [" ".join(word.rpartition("/")[2] if word.startswith("-chdir=") else word for word in shlex.split(call)[:3]) for call in calls]


def applied(calls: list[str]) -> bool:
    return "terraform services apply" in short(calls)


def untouched(result: Result) -> bool:
    """No lock, no hold and no apply. The check of the plan may read the hold."""
    return not applied(result[2]) and not any(call.startswith(("aws ssm put", "aws ssm delete")) for call in result[2])


def finished(scratch: Scratch) -> str:
    """Empty when the first start ended: every service exists once, the launch hold is set and the apply lock is free. Else what is wrong."""
    state = scratch.read()
    keys = [item["key"] for item in state["stacks"]["services"]["resources"]]
    names = {stand_ins.name(key) for key in stand_ins.SERVICES}
    if sorted(keys) != sorted(stand_ins.SERVICES) or set(state["ecs"]) != names or not state["stacks"]["services"]["outputs"]:
        return f"the services are {keys}, in ECS {sorted(state['ecs'])}"
    return "" if (held(scratch), lock(scratch)) == (FIRST_HOLD, None) else f"the hold is {held(scratch)} and the lock {lock(scratch)}"


RENDERED = (
    "event=services_configuration Verified that the project profile authenticates as the derived policy user in the configured account.\n"
    "event=services_configuration Rendered private services inputs from .env and platform outputs.\n"
)
HOLD_SET = "launch hold: set, waited 0 s for any RunTask already allowed\nApply complete.\n"
CLEARED = "launch hold: cleared after the services reached steady state\napply lock: released\n"
NOT_STEADY = (
    "services_apply settle: the services did not reach steady state within 0 s. The launch hold stays set; check the services. If status shows the apply lock "
    "<TOKEN>, check what stopped the step. While the launch hold is for a host job cap change, run python -m scripts.infrastructure.services_apply finish "
    "--token '<TOKEN>' --statement 'jobs applied at the new cap'. Otherwise run "
)
RESOLVE = "python -m scripts.infrastructure.services_apply resolve --statement '<what you checked>' --token '<TOKEN>'\n"
UP_TO_THE_APPLY = [
    "terraform platform output",
    "terraform infra output",
    "terraform services show",
    "aws sts get-caller-identity",
    "python -m scripts.infrastructure.data_key_cutover",
    "aws ssm put-parameter",
    "aws ssm get-parameter",
    "aws ssm put-parameter",
    "aws ssm get-parameter",
    "terraform services apply",
    "aws ssm get-parameter",
    "aws ssm get-parameter",
    "terraform platform output",
    "terraform services output",
]
STEADY_READ = "aws ecs describe-services"
CLEAR_AND_RELEASE = ["aws ssm put-parameter", "aws ssm get-parameter", "aws ssm get-parameter", "aws ssm delete-parameter"]


def an_apply_without_the_option_runs_as_before() -> None:
    """The services apply without ``--first-start``, recorded before the option existed: its text, its calls and what stays, on a host that runs and on none."""
    with new_checkout() as scratch:
        scratch.change(stand_ins.turn_host_on)
        make_plan(scratch)
        code, text, calls = apply(scratch)
        require((code, shown(scratch, text)) == (0, RENDERED + HOLD_SET + CLEARED), f"the apply printed another text (exit {code}): {shown(scratch, text)}")
        require(short(calls) == [*UP_TO_THE_APPLY, STEADY_READ, *CLEAR_AND_RELEASE], f"the apply made other calls: {short(calls)}")
        require((held(scratch), lock(scratch)) == ("clear", None), "the apply left the hold or the lock")
        make_plan(scratch)
        code, text, calls = apply(scratch)
        require(code == 0 and shown(scratch, text) == RENDERED + HOLD_SET + CLEARED, f"a second apply ended otherwise (exit {code}): {text}")
        scratch.write(stand_ins.new_account())
        make_plan(scratch)
        code, text, calls = apply(scratch)
        require((code, shown(scratch, text)) == (1, RENDERED + HOLD_SET + NOT_STEADY + RESOLVE), f"another end without a host ({code}): {shown(scratch, text)}")
        require(short(calls) == [*UP_TO_THE_APPLY, STEADY_READ], f"the apply without a host made other calls: {short(calls)}")
        require(held(scratch) == "held" and lock(scratch) is not None, "the failed apply gave back the hold or the lock")


KEPT = "launch hold: kept until the services run on the host\napply lock: released\n"
HOST_READS = ["aws autoscaling describe-auto-scaling-groups", "aws ecs list-container-instances"]


def a_first_start_ends_with_the_hold_kept_and_the_lock_free() -> None:
    """A new account to its cleared hold. The host start needs the lock free, and ``resolve`` clears the hold only once every service runs."""
    with new_checkout() as scratch:
        make_plan(scratch)
        code, text, calls = apply(scratch, "--first-start")
        require((code, shown(scratch, text)) == (0, RENDERED + HOLD_SET + KEPT), f"the first apply ended otherwise (exit {code}): {shown(scratch, text)}")
        ended = "terraform services output"
        hold_read = "aws ssm get-parameter"
        wanted = [
            *UP_TO_THE_APPLY[:5],
            hold_read,
            *UP_TO_THE_APPLY[5:7],
            hold_read,
            *UP_TO_THE_APPLY[7:-2],
            ended,
            *UP_TO_THE_APPLY[-2:],
            *HOST_READS,
            STEADY_READ,
            "aws ssm get-parameter",
            "aws ssm delete-parameter",
        ]
        require(short(calls) == wanted, f"the first apply made other calls: {short(calls)}")
        require(not finished(scratch), finished(scratch))
        kept = scratch.read()["ssm"][stand_ins.HOLD]
        code, text, _ = steps(scratch, "status")
        require((code, text) == (0, f"launch hold: {kept}\napply lock: None\n"), f"status shows another end (exit {code}): {text}")
        code, text, _ = steps(scratch, "resolve", "--statement", "checked")
        require(code == 1 and "not stable yet" in text and not finished(scratch), f"resolve before the host start (exit {code}): {text} {finished(scratch)}")
        scratch.change(stand_ins.turn_host_on)
        scratch.change(lambda state: state["ecs"][stand_ins.name("airflow")].update(runningCount=0))
        code, text, _ = steps(scratch, "resolve", "--statement", "checked")
        require(code == 1 and scratch.read()["ssm"] == {stand_ins.HOLD: kept}, f"resolve with one service that does not run (exit {code}): {text}")
        scratch.change(stand_ins.turn_host_on)
        code, text, _ = steps(scratch, "resolve", "--statement", "checked")
        require(code == 0 and text == "launch hold: cleared by the owner (checked)\napply lock: released\n", f"resolve failed (exit {code}): {text}")
        require((held(scratch), lock(scratch)) == ("clear", None), "resolve left the hold or the lock")


def a_set_with_services_never_takes_the_first_start() -> None:
    """A second first start, and every plan that holds a service which exists, end with exit 2 before the lock."""
    with new_checkout() as scratch:
        make_plan(scratch)
        require(apply(scratch, "--first-start")[0] == 0, "the first apply failed")
        make_plan(scratch)
        before = scratch.read()["ssm"]
        result = apply(scratch, "--first-start")
        refused = result[0] == 2 and "not a first services apply" in result[1] and untouched(result) and scratch.read()["ssm"] == before
        require(refused, f"a second first start was not refused (exit {result[0]}): {result[1]}")
        require(
            all(stand_ins.name(key) not in result[1] for key in ("cluster", "host")) and stand_ins.ACCOUNT not in result[1], "the refusal shows private values"
        )


Change = dict[str, Any]


def service_changes(plan: dict[str, Any]) -> list[Change]:
    return [item for item in plan["resource_changes"] if item["type"] == "aws_ecs_service"]


def with_actions(actions: list[str], output: object = "as planned") -> Callable[[dict[str, Any]], None]:
    """Give one service of the plan other actions, and the output that names every service another planned change."""

    def mutate(plan: dict[str, Any]) -> None:
        service_changes(plan)[0]["change"]["actions"] = actions
        if output != "as planned":
            plan["output_changes"]["service_names"] = output

    return mutate


def without_services(plan: dict[str, Any]) -> None:
    plan["resource_changes"] = [item for item in plan["resource_changes"] if item["type"] != "aws_ecs_service"]


def without_the_output(plan: dict[str, Any]) -> None:
    with_actions(["no-op"])(plan)
    del plan["output_changes"]["service_names"]


def without_outputs(plan: dict[str, Any]) -> None:
    with_actions(["no-op"])(plan)
    del plan["output_changes"]


# Each plan of a set that is not at its first services apply.
OTHER_PLANS: dict[str, Callable[[dict[str, Any]], None]] = {
    "changes one service": with_actions(["update"]),
    "replaces one service": with_actions(["delete", "create"]),
    "replaces one service, new one first": with_actions(["create", "delete"]),
    "forgets one service": with_actions(["forget"]),
    "creates every service of a set whose output exists": with_actions(["create"], {"actions": ["no-op"]}),
    "keeps one service that no stopped first apply left": with_actions(["no-op"]),
    "keeps one service of a set whose output exists": with_actions(["no-op"], {"actions": ["no-op"]}),
    "keeps one service of a set whose output changes": with_actions(["no-op"], {"actions": ["update"]}),
    "keeps one service of a set whose output is replaced": with_actions(["no-op"], {"actions": ["delete", "create"]}),
    "keeps one service and gives the output no actions": with_actions(["no-op"], {}),
    "keeps one service and gives the output no change": with_actions(["no-op"], None),
    "keeps one service and creates the output among other actions": with_actions(["no-op"], {"actions": ["create", "read"]}),
    "keeps one service and does not name the output": without_the_output,
    "keeps one service and names no output": without_outputs,
    "holds no service": without_services,
}


def only_a_plan_of_a_first_services_apply_passes() -> None:
    """Every other plan ends with exit 2 before the lock, also while a service of it would be created."""
    with new_checkout() as scratch:
        make_plan(scratch)
        first = (scratch.root / PLAN).read_text(encoding="utf-8")
        rendered = scratch.root / "infra/services/deployment.auto.tfvars.json"
        rendered.write_text("{}", encoding="utf-8")
        for label, mutate in OTHER_PLANS.items():
            plan = json.loads(first)
            mutate(plan)
            (scratch.root / PLAN).write_text(json.dumps(plan), encoding="utf-8")
            result = apply(scratch, "--first-start")
            refused = result[0] == 2 and "not a first services apply" in result[1] and "Nothing was changed" in result[1] and untouched(result)
            require(refused and "Traceback" not in result[1], f"a plan that {label} was not refused (exit {result[0]}): {result[1]}")
            require(rendered.read_text(encoding="utf-8") == "{}", f"a refused plan that {label} changed the rendered inputs")
        (scratch.root / PLAN).write_text(first, encoding="utf-8")
        require(apply(scratch, "--first-start")[0] == 0, "the unchanged first plan was refused")


def the_option_belongs_to_the_services_apply_alone() -> None:
    """With another stack, action or option of the hold it ends with exit 2 before anything runs."""
    held_by = "standin:1:20261230T120000Z:0123abcd"
    with new_checkout() as scratch:
        plan = str(scratch.root / PLAN)
        for arguments in (
            ("--first-start", "apply", plan),
            *((f"--{stack}", "--first-start", "apply", plan) for stack in ("iam", "platform", "jobs", "alerts")),
            ("--services", "--first-start", "plan", f"-out={plan}"),
            ("--services", "--first-start", "validate"),
            ("--services", "--first-start", "--first-start", "apply", plan),
            ("--services", "--first-start", "--keep-launch-hold", "apply", plan),
            ("--services", "--first-start", "--continue-launch-hold", held_by, "apply", plan),
            ("--services", "--first-start", "--new-account", "apply"),
        ):
            code, text, calls = wrapper(scratch, *arguments)
            require(code == 2 and not calls and "--first-start" in text, f"{arguments} was not refused before anything ran (exit {code}): {text} {calls}")
        code, text, calls = steps(scratch, "settle", "--token", held_by, "--first-start", "--keep-hold")
        require(code == 2 and not calls and "--first-start" in text, f"settle took both options (exit {code}): {text}")
        renderer = ("started.sh", ".venv/bin/python", "-m", "scripts.infrastructure.render_platform_config")
        for arguments in (("--stack", "services", "--first-start"), ("--stack", "platform", "--first-start", "--check-plan", plan)):
            code, text, calls = scratch.run(*renderer, *arguments)
            require(code == 2 and not calls and "--first-start" in text, f"the renderer took {arguments} (exit {code}): {text}")


PRINTED = re.compile(
    rf"(?:'[^']*'|(?:\\.|[^\s\\'])+) -m {re.escape(STEPS)} [a-z-]+(?: --[a-z-]+(?: '[^']*')?)*|^  bash .*$",
    re.MULTILINE,
)


def printed_commands(text: str) -> list[str]:
    """Every command that ``text`` names, as printed and in its order. A command that a sentence and a later line name counts once."""
    found = {tuple(shlex.split(item[0])): item[0].strip() for item in PRINTED.finditer(text)}
    return list(found.values())


def commands_to_go_on(text: str) -> list[str]:
    """The three commands that the last lines of a stopped first apply name, in their order."""
    lines = text.splitlines()[-3:]
    require(all(line.startswith("  ") for line in lines), f"the last three lines are not three commands: {lines}")
    return [line.strip() for line in lines]


def run_line(scratch: Scratch, line: str) -> Result:
    (scratch.root / "named.sh").write_text(f"{line}\n", encoding="utf-8")
    return scratch.run("named.sh")


def a_part_way_first_apply_goes_on_with_the_printed_commands() -> None:
    """Terraform stops after some services. The last lines name the command that frees the lock, the new plan and the same apply, and they end the first start.
    The same holds for a second stop. A made service that the new plan changes is refused."""
    with new_checkout() as scratch:
        make_plan(scratch)
        for made in (1, 1):  # one more service each time
            scratch.change(replacing({"part_way": made}))
            count = len(scratch.read()["ecs"])
            code, text, _ = apply(scratch, "--first-start")
            token = str(lock(scratch))
            require(code == 1 and held(scratch) == FIRST_HOLD, f"the stopped apply gave back the lock or the hold (exit {code}): {text}")
            require(len(scratch.read()["ecs"]) == count + made, "the stand-in apply did not stop part way")
            free, plan, again = commands_to_go_on(text)
            code, printed, calls = apply(scratch, "--first-start")
            require(code == 1 and token in printed and not applied(calls) and lock(scratch) == token, f"a repeat under the lock ran (exit {code}): {printed}")
            require(commands_to_go_on(printed) == [free, plan, again], f"the refused repeat names other commands: {printed}")
            require(
                TOKEN.fullmatch(token) is not None and f"--token '{token}'" in free and "removes no service" in text,
                f"the text does not say what frees the lock: {text}",
            )
            code, printed, _ = run_line(scratch, free)
            require(code == 0 and lock(scratch) is None and held(scratch) == FIRST_HOLD, f"the first command failed (exit {code}): {printed}")
            code, printed, _ = run_line(scratch, plan)
            require(code == 0, f"the second command failed (exit {code}): {printed}")
        document = json.loads((scratch.root / PLAN).read_text(encoding="utf-8"))
        kept = next(item for item in service_changes(document) if item["change"]["actions"] == ["no-op"])
        kept["change"]["actions"] = ["update"]
        original = (scratch.root / PLAN).read_text(encoding="utf-8")
        (scratch.root / PLAN).write_text(json.dumps(document), encoding="utf-8")
        result = run_line(scratch, again)
        require(result[0] == 2 and "not a first services apply" in result[1] and untouched(result), f"a changed service passed (exit {result[0]}): {result[1]}")
        (scratch.root / PLAN).write_text(original, encoding="utf-8")
        scratch.change(replacing({"part_way": None}))
        code, printed, _ = run_line(scratch, again)
        require(code == 0 and printed.endswith(KEPT), f"the third command failed (exit {code}): {printed}")
        require(not finished(scratch), finished(scratch))


def the_printed_commands_keep_the_reviewed_inputs() -> None:
    """The plan and the apply that a stopped first apply names carry the preparation inputs of this one, or the new plan would hold other inputs."""
    with new_checkout() as scratch:
        inputs = scratch.root.parent / "local keep/services.json"
        inputs.parent.mkdir(parents=True)
        inputs.write_text(json.dumps({"schema_version": 1, "root": "services", "variables": {"host_job_cap_mib": 20000}}), encoding="utf-8")
        digest = hashlib.sha256(inputs.read_bytes()).hexdigest()
        given = ("--services", "--preparation-inputs", str(inputs), "--preparation-sha256", digest)
        code, text, _ = wrapper(scratch, *given, "plan", f"-out={scratch.root / PLAN}")
        require(code == 0, f"the plan failed: {text}")
        scratch.change(replacing({"part_way": 1}))
        code, text, _ = wrapper(scratch, *given, "--first-start", "apply", str(scratch.root / PLAN))
        require(code == 1, f"the apply did not stop: {text}")
        scratch.change(replacing({"part_way": None}))
        for line in commands_to_go_on(text):
            code, printed, _ = run_line(scratch, line)
            require(code == 0, f"{line} failed (exit {code}): {printed}")
        rendered = json.loads((scratch.root / "infra/services/deployment.auto.tfvars.json").read_text(encoding="utf-8"))
        require(rendered.get("host_job_cap_mib") == 20000, "the printed commands dropped the reviewed inputs")
        require(not finished(scratch), finished(scratch))


def first_start_with(scratch: Scratch, *mutations: Callable[[dict[str, Any]], object]) -> Result:
    """A first apply in a world that each of ``mutations`` changed, from a new account and a new plan."""
    scratch.write(stand_ins.new_account())
    for mutate in mutations:
        scratch.change(mutate)
    make_plan(scratch)
    return apply(scratch, "--first-start")


HOST_THAT_RUNS: dict[str, Callable[[dict[str, Any]], object]] = {
    "is asked to run": lambda state: state["host"].update(desired=1),
    "has an instance left": lambda state: state["host"].update(instances=[{"InstanceId": "i-01"}]),
    "has an active container instance": lambda state: state.update(
        container_instances=[{"containerInstanceArn": stand_ins.CONTAINER_INSTANCE, "status": "ACTIVE", "agentConnected": True}]
    ),
}


def a_host_that_is_on_settles_as_before() -> None:
    """With a host the services can run, so the first apply waits for them and clears the hold. A host that is only partly off counts as on."""
    with new_checkout() as scratch:
        code, text, calls = first_start_with(scratch, stand_ins.turn_host_on)
        require((code, shown(scratch, text)) == (0, RENDERED + HOLD_SET + CLEARED), f"another end with a host (exit {code}): {shown(scratch, text)}")
        require(short(calls)[-4:] == CLEAR_AND_RELEASE and (held(scratch), lock(scratch)) == ("clear", None), "the hold or the lock stayed with a host")
        for label, mutate in HOST_THAT_RUNS.items():
            code, text, _ = first_start_with(scratch, replacing({"steady": False}), mutate)
            kept = held(scratch) == FIRST_HOLD and lock(scratch) is not None
            require(code == 1 and "did not reach steady state" in text and kept, f"a host that {label} counted as off (exit {code}): {text}")
            reading_named(scratch, text)
        scratch.change(lambda state: (state["host"].update(desired=0, instances=[]), state.update(container_instances=[])))
        code, text, _ = steps(scratch, "settle", "--token", str(lock(scratch)), "--first-start")
        require((code, text) == (0, KEPT) and not finished(scratch), f"the named command did not end the first start (exit {code}): {text}")


def a_service_that_ecs_does_not_list_keeps_the_lock() -> None:
    """The first start ends only when ECS lists every service as active. The stop names the service and the command that ends it later."""
    absent = stand_ins.name("polaris")
    with new_checkout() as scratch:
        first_start_with(scratch, replacing({"steady": False}), HOST_THAT_RUNS["is asked to run"])
        token = str(lock(scratch))
        scratch.change(lambda state: state["host"].update(desired=0))
        listed = scratch.read()["ecs"][absent]
        for label, found in {
            "no entry": None,
            "an inactive entry": {**listed, "status": "INACTIVE"},
            "an entry without a status": {**listed, "status": ""},
        }.items():
            services = {name: item for name, item in scratch.read()["ecs"].items() if name != absent}
            scratch.change(replacing({"ecs": services | ({absent: found} if found else {})}))
            code, text, _ = steps(scratch, "settle", "--token", token, "--first-start")
            require(code == 1 and absent in text, f"{label} of a service passed (exit {code}): {text}")
            settle_named(scratch, text)
            require(lock(scratch) == token and held(scratch) == FIRST_HOLD, f"{label} of a service gave back the lock or the hold")
        scratch.change(lambda state: state["ecs"].update({absent: listed}))
        code, text, _ = steps(scratch, "settle", "--token", token, "--first-start")
        require((code, text) == (0, KEPT) and not finished(scratch), f"the listed service did not end it (exit {code}): {text}")
        code, text, _ = steps(scratch, "settle", "--token", token, "--first-start")
        require(code == 1 and "Nothing was changed" in text and not finished(scratch), f"a repeat after the end changed something (exit {code}): {text}")


def the_end_of_a_first_start_owns_its_lock_and_no_other_hold() -> None:
    """Another token changes nothing, and the hold of a host job cap change is ended only by ``finish``."""
    own, other = f"{FIRST_HOLDER}:1:20261230T120000Z:0123abcd", f"{FIRST_HOLDER}:2:20261230T120000Z:0123abcd"
    with new_checkout() as scratch:
        first_start_with(scratch)
        kept = scratch.read()["ssm"][stand_ins.HOLD]
        scratch.change(lambda state: state["ssm"].update({stand_ins.LOCK: own}))
        code, text, _ = steps(scratch, "settle", "--token", other, "--first-start")
        require(code == 1 and scratch.read()["ssm"] == {stand_ins.HOLD: kept, stand_ins.LOCK: own}, f"another token changed something (exit {code}): {text}")
        pending = {stand_ins.HOLD: hold_value(MIGRATION_HOLD, "jobs apply pending", "2026-12-30T12:00:00Z"), stand_ins.LOCK: own}
        scratch.change(replacing({"ssm": pending}))
        code, text, _ = steps(scratch, "settle", "--token", own, "--first-start")
        require(code == 1 and scratch.read()["ssm"] == pending and "services_apply finish" in text, f"a pending change ended (exit {code}): {text}")
        for value, said in (("clear", "first services apply is over"), (None, "does not carry the mark")):
            scratch.change(replacing({"ssm": {stand_ins.LOCK: own} | ({stand_ins.HOLD: value} if value else {})}))
            code, text, _ = steps(scratch, "settle", "--token", own, "--first-start")
            named = said in text and f"resolve --statement '<what you checked>' --token '{own}'" in text
            require(code == 1 and named and lock(scratch) == own, f"the hold {value} counted as a first start (exit {code}): {text}")


def reading_named(scratch: Scratch, text: str) -> str:
    """The read-only command that finds the way on, as ``text`` prints it, when that is the only command of ``text``."""
    found = printed_commands(text)
    reads = len(found) == 1 and found[0].endswith(f" -m {STEPS} status --token '{lock(scratch)}' --first-start")
    require(reads, f"the text does not name the command that reads the state alone: {text}")
    return found[0]


def way_named(scratch: Scratch, text: str) -> str:
    """The one next step that a stop names, directly or through the command that reads the state, which changes nothing."""
    found = printed_commands(text)
    if len(found) == 1 and " status --token " in found[0]:
        before = scratch.read()["ssm"]
        code, text, _ = run_line(scratch, found[0])
        found = printed_commands(text)
        require(code in (1, 3) and scratch.read()["ssm"] == before, f"the reading command changed something (exit {code}): {text}")
    require(len(found) == 1 and " status " not in found[0], f"the stop does not lead to one next step: {text}")
    return found[0]


def settle_named(scratch: Scratch, text: str) -> str:
    """The command that ends the first start of the held lock, when that is the one next step of ``text``."""
    found = way_named(scratch, text)
    require(found.endswith(f" -m {STEPS} settle --token '{lock(scratch)}' --first-start"), f"the text leads to another step than the end: {found}: {text}")
    return found


def a_repeat_that_cannot_read_the_end_says_so() -> None:
    """While the outputs cannot be read, a repeat claims neither end. It names the command that finds out."""
    with new_checkout() as scratch:
        make_plan(scratch)
        scratch.change(replacing({"part_way": 1}))
        apply(scratch, "--first-start")
        before = scratch.read()
        _, _, calls = apply(scratch, "--first-start")
        read = max(number for number, call in enumerate(short(calls), start=1) if call == "terraform services output")
        scratch.write({**before, "stop": {"call": len(before["calls"]) + read, "when": "refused"}})
        code, text, _ = apply(scratch, "--first-start")
        require(code == 1 and "could not be read" in text and "Terraform finished" not in text, f"an unread end was claimed (exit {code}): {text}")
        reading_named(scratch, text)


def an_ordinary_lock_and_a_first_start_do_not_mix() -> None:
    """The end of a first start changes nothing under the lock of another apply, and another apply names the end of a first start whose lock it finds."""
    with new_checkout() as scratch:
        make_plan(scratch)
        code, text, _ = apply(scratch)
        token = str(lock(scratch))
        before = scratch.read()["ssm"]
        require(code == 1 and held(scratch) == "held", f"the ordinary apply without a host ended otherwise (exit {code}): {text}")
        code, text, _ = steps(scratch, "settle", "--token", token, "--first-start")
        named = "not of a first services apply" in text and f"resolve --statement '<what you checked>' --token '{token}'" in text
        require(code == 1 and named and scratch.read()["ssm"] == before, f"an ordinary lock ended as a first start (exit {code}): {text}")
        code, text, calls = apply(scratch, "--first-start")
        require(code != 0 and "end-teardown" not in text and not applied(calls) and scratch.read()["ssm"] == before, f"a repeat took it over: {text}")
        scratch.write(stand_ins.new_account())
        make_plan(scratch)
        scratch.change(replacing({"part_way": 1}))
        apply(scratch, "--first-start")
        before = scratch.read()["ssm"]
        code, text, calls = apply(scratch)
        require(code == 1 and not applied(calls) and scratch.read()["ssm"] == before, f"an ordinary apply ran under a first start (exit {code}): {text}")
        reading_named(scratch, text)
        code, text, _ = steps(scratch, "settle", "--token", str(lock(scratch)), "--first-start")
        named = "Terraform did not finish" in text and f"end-teardown --token '{lock(scratch)}'" in text
        require(code == 3 and named and scratch.read()["ssm"] == before, f"an unfinished first apply was ended (exit {code}): {text}")
        for command in (("settle",), ("resolve", "--statement", "checked")):
            code, text, _ = steps(scratch, command[0], "--token", str(lock(scratch)), *command[1:])
            named = [line.split(" -m ")[-1] for line in printed_commands(text)] == [f"{STEPS} end-teardown --token '{lock(scratch)}'"]
            require(code == 3 and named and scratch.read()["ssm"] == before, f"{command[0]} ended an unfinished first start (exit {code}): {text}")
        require(steps(scratch, "end-teardown", "--token", str(lock(scratch)))[0] == 0, "the lock was not given back")
        make_plan(scratch)
        code, text, _ = apply(scratch)
        require(code == 1 and held(scratch) == FIRST_HOLD, f"an ordinary apply took the mark of the unfinished first start (exit {code}): {text}")


def only_the_marked_hold_keeps_the_services_of_a_stopped_apply() -> None:
    """A plan that keeps a service passes while the hold carries the mark. A hold that is missing, clear, ordinary or not read stops it before the lock."""
    with new_checkout() as scratch:
        make_plan(scratch)
        scratch.change(replacing({"part_way": 1}))
        code, text, _ = apply(scratch, "--first-start")
        require(run_line(scratch, commands_to_go_on(text)[0])[0] == 0, "the lock was not given back")
        scratch.change(replacing({"part_way": None}))
        make_plan(scratch)
        marked = scratch.read()
        plain = hold_value("held", "first services apply", "2026-12-30T12:00:00Z")
        for label, value in {"missing": None, "clear": "clear", "ordinary": plain, "text": "held for a first services apply"}.items():
            scratch.write({**marked, "ssm": {stand_ins.HOLD: value} if value else {}})
            result = apply(scratch, "--first-start")
            require(
                result[0] == 2 and "not a first services apply" in result[1] and untouched(result), f"a {label} hold passed (exit {result[0]}): {result[1]}"
            )
        read = {"call": len(marked["calls"]) + 1 + short(apply(scratch, "--first-start")[2]).index("aws ssm get-parameter"), "when": "refused"}
        scratch.write({**marked, "stop": read})
        result = apply(scratch, "--first-start")
        require(result[0] == 2 and "could not be read" in result[1] and untouched(result), f"a hold that was not read passed (exit {result[0]}): {result[1]}")
        scratch.write(marked)
        code, text, _ = apply(scratch, "--first-start")
        require(code == 0 and not finished(scratch), f"the marked hold did not let the repeat go on (exit {code}): {text}")


def a_cleared_hold_ends_the_first_start() -> None:
    """After the hold is cleared nothing takes the option again, also when the output of a complete set is gone."""
    with new_checkout() as scratch:
        make_plan(scratch)
        first = (scratch.root / PLAN).read_text(encoding="utf-8")
        code, _, calls = apply(scratch, "--first-start")
        require(code == 0, "the first apply failed")
        ended = next(found[0] for call in calls if (found := TOKEN.search(call)))
        scratch.change(stand_ins.turn_host_on)
        require(steps(scratch, "resolve", "--statement", "checked")[0] == 0 and held(scratch) == "clear", "the hold was not cleared")
        for label, change in {
            "whole": lambda state: None,
            "without its output": lambda state: state["stacks"]["services"].update(outputs={}),
        }.items():
            scratch.change(change)
            make_plan(scratch)
            result = apply(scratch, "--first-start")
            require(
                result[0] == 2 and "not a first services apply" in result[1] and untouched(result), f"a set {label} took it (exit {result[0]}): {result[1]}"
            )
        for given in ((), ("--token", ended)):
            code, text, _ = steps(scratch, "hold", "--first-start", "--reason", "check", *given)
            require(code != 0 and scratch.read()["ssm"] == {stand_ins.HOLD: "clear"}, f"the mark came back without a lock (exit {code}): {text}")
            result = apply(scratch, "--first-start")
            require(result[0] == 2 and untouched(result), f"a cleared set took the option after a hold alone (exit {result[0]}): {result[1]}")
        require((scratch.root / PLAN).read_text(encoding="utf-8") != first, "the plan of the complete set is the first plan")
        (scratch.root / PLAN).write_text(first, encoding="utf-8")
        result = apply(scratch, "--first-start")
        over = result[0] == 1 and "the first services apply is over" in result[1] and untouched(result) and not printed_commands(result[1])
        require(over and scratch.read()["ssm"] == {stand_ins.HOLD: "clear"}, f"the first saved plan ran on a cleared set (exit {result[0]}): {result[1]}")
        for _ in range(2):
            require(steps(scratch, "hold", "--reason", "check")[0] == 0 and ran_sign(scratch), "an ordinary hold dropped the sign that the services ran")
            before = scratch.read()["ssm"]
            result = apply(scratch, "--first-start")
            over = result[0] == 1 and "the first services apply is over" in result[1] and untouched(result) and not printed_commands(result[1])
            require(over and scratch.read()["ssm"] == before, f"the first saved plan ran after an ordinary hold (exit {result[0]}): {result[1]}")
        torn_down = "standin:1:20261230T120000Z:0123abcd"
        scratch.write({**stand_ins.new_account(), "ssm": {**before, stand_ins.LOCK: torn_down}})
        code, text, _ = steps(scratch, "end-teardown", "--token", torn_down)
        require(
            (code, held(scratch), ran_sign(scratch), lock(scratch)) == (0, "held", False, None),
            f"the end of a teardown left another state (exit {code}): {text}",
        )
        make_plan(scratch)
        code, text, _ = apply(scratch, "--first-start")
        require(code == 0 and finished(scratch) == "", f"a set that was torn down is not built again (exit {code}): {text}")


def a_lock_that_a_cleared_hold_left_goes_without_a_new_hold() -> None:
    """The hold says that the services ran and the lock of the first start is left. With the output, ``resolve`` ends it. Without it, only the lock goes."""
    with new_checkout() as scratch:
        require(first_start_with(scratch, stand_ins.turn_host_on)[0] == 0, "the first apply failed")
        world_left, own = scratch.read(), f"{FIRST_HOLDER}:1:20261230T120000Z:0123abcd"
        bare = {**world_left["stacks"], "services": {**world_left["stacks"]["services"], "outputs": {}}}
        for value in ("clear", hold_value("held", "check", "2026-12-30T12:00:00Z", ran=True)):
            left = {stand_ins.HOLD: value, stand_ins.LOCK: own}
            for stacks, end in ((world_left["stacks"], " resolve "), (bare, " end-teardown ")):
                scratch.write({**world_left, "ssm": left, "stacks": stacks})
                refused = [("hold", "--first-start", "--reason", "check"), ("end-teardown",) if end == " resolve " else ("resolve", "--statement", "checked")]
                for step in refused:
                    code, text, _ = steps(scratch, *step, "--token", own)
                    kept = code == 1 and scratch.read()["ssm"] == left and end in way_named(scratch, text)
                    require(kept, f"{step[0]} does not name{end}for this state (exit {code}): {text}")
            code, text, _ = run_line(scratch, way_named(scratch, text))
            require(code == 0 and scratch.read()["ssm"] == {stand_ins.HOLD: value}, f"the lock stayed or the hold changed (exit {code}): {text}")


def go_on(scratch: Scratch, label: str) -> None:
    """What a person does after any stop, with the token that ``status`` shows: end the first start, or free the lock, plan and apply again."""
    token = lock(scratch)
    if token is not None:
        code, text, _ = steps(scratch, "settle", "--token", token, "--first-start")
        if code == 0:
            return
        named = printed_commands(text)
        require(len(named) == 1 and " end-teardown --token " in named[0], f"{label}: the stop does not name the command that frees the lock alone: {text}")
        code, text, _ = run_line(scratch, named[0])
        require(code == 0 and lock(scratch) is None, f"{label}: the lock stayed: {text}")
    elif scratch.read()["stacks"]["services"]["outputs"]:
        return
    make_plan(scratch)
    code, text, _ = apply(scratch, "--first-start")
    require(code == 0, f"{label}: the repeat failed (exit {code}): {text}")


def run_printed(scratch: Scratch, label: str, text: str) -> None:
    """Run every command that a stop printed, unchanged and in its order. Each does its work at once, or reads the state and names the one that does."""
    for line in printed_commands(text):
        code, printed, _ = run_line(scratch, line)
        if " status --token " in line:
            require(code in (1, 3), f"{label}: the reading command named no way on (exit {code}): {printed}")
            go_on(scratch, label) if code == 3 else run_printed(scratch, label, printed)
            continue
        require(code == 0, f"{label}: the printed command {line} failed (exit {code}): {printed}")


def ended(scratch: Scratch, host: bool) -> str:
    """Empty when the first start ended as an apply that nothing stopped: with a host the hold is clear. Else what is wrong."""
    left = (held(scratch), lock(scratch))
    complete = set(scratch.read()["ecs"]) == {stand_ins.name(key) for key in stand_ins.SERVICES}
    return finished(scratch) if not host else "" if complete and left == ("clear", None) else f"the hold is {left[0]} and the lock {left[1]}"


def stops(when: str, only: Callable[[str], bool], host: bool = False) -> None:
    """Stop the first apply at each of its calls and go on from there. Every way ends as an apply that nothing stopped. After a call that is refused or not
    answered, the way on is what the stop printed: its commands, or the same apply again when it printed none. A stop after Terraform made everything names
    the end of the first start alone, as the same apply again does. A host matters only once Terraform made the services, so with one the stops start
    there."""
    with new_checkout() as scratch:
        if host:
            scratch.change(stand_ins.turn_host_on)
        make_plan(scratch)
        planned = scratch.read()
        plan = (scratch.root / PLAN).read_text(encoding="utf-8")
        _, _, calls = apply(scratch, "--first-start")
        require(not ended(scratch, host) and len(calls) >= 20, f"the first apply did not end or made only {len(calls)} calls")
        made_all = 1 + short(calls).index("terraform services apply")
        for number, call in enumerate(calls, start=1):
            if not only(call) or (host and number < made_all):
                continue
            label = f"stopped {when} call {number} ({short([call])[0]})"
            (scratch.root / PLAN).write_text(plan, encoding="utf-8")
            scratch.write({**planned, "stop": {"call": len(planned["calls"]) + number, "when": when}})
            code, text, made = apply(scratch, "--first-start")
            require(code != 0 and len(made) >= number, f"{label}: the apply did not stop (exit {code}): {text}")
            require("Traceback" not in text and stand_ins.ACCOUNT not in text, f"{label}: the text holds a traceback or the account number: {text}")
            scratch.change(replacing({"stop": None}))
            if when in ("before", "after"):
                go_on(scratch, label)
            elif not scratch.read()["ssm"] and not applied(made):
                require(not printed_commands(text), f"{label}: nothing changed and the stop names a command: {text}")
                continue
            elif lock(scratch) is not None:
                if number > made_all and not host:
                    named = settle_named(scratch, text)
                    code, text, made = apply(scratch, "--first-start")
                    same = "Terraform finished" in text and settle_named(scratch, text) == named
                    require(code == 1 and same and not applied(made), f"{label}: the same apply again names another way (exit {code}): {text}")
                elif not printed_commands(text):
                    code, text, _ = apply(scratch, "--first-start")
                    require(code == 1 and bool(printed_commands(text)), f"{label}: the same apply again names no command (exit {code}): {text}")
                run_printed(scratch, label, text)
            require(not ended(scratch, host), f"{label}: {ended(scratch, host)}")


def changes_something(call: str) -> bool:
    return any(word in call for word in ("put-parameter", "delete-parameter", " apply "))


def a_first_start_that_ends_before_any_call_goes_on() -> None:
    stops("before", lambda call: True)


def a_first_start_that_ends_after_any_change_goes_on() -> None:
    stops("after", changes_something)


def of_a_program(call: str) -> bool:
    return not call.startswith("python")


def every_command_of_a_refused_call_runs_as_printed() -> None:
    stops("refused", of_a_program)


def every_command_of_a_refused_call_runs_as_printed_with_a_host() -> None:
    stops("refused", of_a_program, host=True)


def every_command_of_a_change_without_an_answer_runs_as_printed() -> None:
    stops("unanswered", changes_something)


def every_command_of_a_change_without_an_answer_runs_as_printed_with_a_host() -> None:
    stops("unanswered", changes_something, host=True)


def terraform_fails_at_its_end(scratch: Scratch) -> Result:
    """A first apply in which Terraform makes every service, saves the outputs and still exits with an error."""
    number = 1 + short(first_start_with(scratch)[2]).index("terraform services apply")
    scratch.write(stand_ins.new_account())
    make_plan(scratch)
    before = len(scratch.read()["calls"])
    scratch.change(replacing({"stop": {"call": before + number, "when": "unanswered"}}))
    return apply(scratch, "--first-start")


def a_terraform_error_after_complete_outputs_names_the_end_alone() -> None:
    """Terraform made everything and exits 1. The stop names the end of the first start alone, and that command ends it."""
    with new_checkout() as scratch:
        code, text, calls = terraform_fails_at_its_end(scratch)
        require(code == 1 and "The services apply failed" in text and "Terraform finished" in text, f"the stop hides one of both (exit {code}): {text}")
        require(short(calls)[-1] == "terraform services output" and held(scratch) == FIRST_HOLD, f"the stop did more than read: {short(calls)}")
        code, text, _ = run_line(scratch, settle_named(scratch, text))
        require((code, text) == (0, KEPT) and not finished(scratch), f"the named command did not end it (exit {code}): {text}")
        absent = stand_ins.name("polaris")
        _, text, _ = terraform_fails_at_its_end(scratch)
        listed = scratch.read()["ecs"][absent]
        scratch.change(lambda state: state["ecs"].pop(absent))
        code, text, _ = run_line(scratch, settle_named(scratch, text))
        require(code == 1 and absent in text and lock(scratch) is not None, f"a service that ECS lacks passed (exit {code}): {text}")
        again = settle_named(scratch, text)
        scratch.change(lambda state: state["ecs"].update({absent: listed}))
        require(run_line(scratch, again)[0] == 0 and not finished(scratch), "the listed service did not end it")


def a_terraform_error_with_an_unread_end_names_the_cause_and_the_reading() -> None:
    """The end of Terraform cannot be read after its error. The stop says so and names only the command that finds out."""
    with new_checkout() as scratch:
        for label, reads in {"outputs": "terraform services output", "hold": "aws ssm get-parameter"}.items():
            scratch.write(stand_ins.new_account() | {"part_way": 1})
            make_plan(scratch)
            planned = scratch.read()
            calls = short(apply(scratch, "--first-start")[2])
            number = max((place for place, call in enumerate(calls, start=1) if call == reads), default=0)
            require(number > calls.index("terraform services apply"), f"the stop does not read the {label} after Terraform: {calls}")
            scratch.write({**planned, "stop": {"call": len(planned["calls"]) + number, "when": "refused"}})
            code, text, _ = apply(scratch, "--first-start")
            require(code == 1 and "could not be read" in text and lock(scratch) is not None, f"unread {label} (exit {code}): {text}")
            code, text, _ = run_line(scratch, reading_named(scratch, text))
            require(code == 3 and "end-teardown" in text, f"the named command does not find out (exit {code}): {text}")


def only_the_first_start_that_holds_the_lock_marks_the_hold() -> None:
    """``hold --first-start`` changes nothing without a lock, under the lock of another apply and over a pending host job cap change, and says what to do."""
    own, other = f"{FIRST_HOLDER}:1:20261230T120000Z:0123abcd", f"{FIRST_HOLDER}:2:20261230T120000Z:0123abcd"
    ordinary = "standin:1:20261230T120000Z:0123abcd"
    pending = hold_value(MIGRATION_HOLD, "jobs apply pending", "2026-12-30T12:00:00Z")
    with new_checkout() as scratch:
        for label, token, values, wanted in (
            ("no lock", own, {}, "make a new plan"),
            ("an ordinary token", ordinary, {stand_ins.LOCK: ordinary}, "not of a first services apply"),
            ("another first start", own, {stand_ins.LOCK: other}, other),
            ("a token of another form", "own", {stand_ins.LOCK: own}, "not an apply lock token"),
            ("a pending change", own, {stand_ins.LOCK: own, stand_ins.HOLD: pending}, "services_apply finish"),
            ("a malformed hold", own, {stand_ins.LOCK: own, stand_ins.HOLD: "{"}, "malformed"),
        ):
            scratch.change(replacing({"ssm": values}))
            code, text, _ = steps(scratch, "hold", "--first-start", "--reason", "check", "--token", token)
            require(code == 1 and scratch.read()["ssm"] == values and wanted in text, f"{label} was not refused (exit {code}): {text}")
            require(all(not line.startswith("python ") for line in printed_commands(text)), f"{label} names a command that needs an environment: {text}")
        for given in (("--first-start",), ("--token", own), ("--first-start", "--migration", "--token", own)):
            code, text, calls = steps(scratch, "hold", "--reason", "check", *given)
            require(code == 2 and not calls, f"hold took {given} (exit {code}): {text}")
        scratch.change(replacing({"ssm": {stand_ins.LOCK: own}}))
        (scratch.root / "other_python.sh").write_text('export PYTHON_BIN="$PWD/other python"\nexec "$@"\n', encoding="utf-8")
        _, text, _ = scratch.run("other_python.sh", ".venv/bin/python", "-m", STEPS, "status", "--first-start", "--token", own)
        require(f"{shlex.quote(str(scratch.root / 'other python'))} -m {STEPS} end-teardown" in text, f"the command names another interpreter: {text}")
        code, text, _ = steps(scratch, "hold", "--first-start", "--reason", "check", "--token", own)
        require(code == 0 and held(scratch) == FIRST_HOLD, f"the holder of the lock could not set the mark (exit {code}): {text}")


def a_pending_change_stops_a_first_start_before_terraform() -> None:
    """A host job cap change that waits for its jobs apply, with and without its lock, stops the option before the lock."""
    ordinary = "standin:1:20261230T120000Z:0123abcd"
    pending = {stand_ins.HOLD: hold_value(MIGRATION_HOLD, "jobs apply pending", "2026-12-30T12:00:00Z")}
    with new_checkout() as scratch:
        make_plan(scratch)
        for values, wanted in (
            (pending, "--keep-launch-hold"),
            (pending | {stand_ins.LOCK: ordinary}, f"services_apply finish --token '{ordinary}'"),
            ({stand_ins.HOLD: "{"}, "malformed"),
        ):
            scratch.change(replacing({"ssm": values}))
            result = apply(scratch, "--first-start")
            kept = result[0] == 1 and scratch.read()["ssm"] == values and untouched(result)
            require(kept and wanted in result[1], f"a pending change let the option run (exit {result[0]}): {result[1]}")
            require(all(not line.startswith("python ") for line in printed_commands(result[1])), f"a command needs an environment: {result[1]}")


def a_refused_release_after_the_clear_names_the_ordinary_way() -> None:
    """The hold is cleared on a host that runs and AWS refuses the delete of the lock. Each command that ends a first start then names ``resolve``, which ends
    it and leaves the hold clear."""
    with new_checkout() as scratch:
        for command in (None, ("settle",), ("resolve", "--statement", "checked")):
            scratch.write(stand_ins.new_account())
            scratch.change(stand_ins.turn_host_on)
            make_plan(scratch)
            run: Callable[[], Result] = functools.partial(apply, scratch, "--first-start")
            if command is not None:
                scratch.change(replacing({"steady": False}))
                require(run()[0] == 1 and held(scratch) == FIRST_HOLD, "services that do not settle ended the first start")
                scratch.change(stand_ins.turn_host_on)
                run = functools.partial(steps, scratch, command[0], "--token", str(lock(scratch)), *command[1:])
            before = scratch.read()
            number = 1 + short(run()[2]).index("aws ssm delete-parameter")
            scratch.write({**before, "stop": {"call": len(before["calls"]) + number, "when": "refused"}})
            code, text, _ = run()
            token = lock(scratch)
            named = [way_named(scratch, text)]
            require(code == 1 and token is not None and held(scratch) == "clear", f"{command}: the refused delete left another state (exit {code}): {text}")
            require(len(named) == 1 and f" resolve --statement '<what you checked>' --token '{token}'" in named[0], f"{command}: another way on: {text}")
            left = scratch.read()
            code, text, calls = apply(scratch)
            require(
                code != 0 and not applied(calls) and [way_named(scratch, text)] == named, f"{command}: an apply that finds the lock names another way: {text}"
            )
            scratch.write(left | {"ecs": {name: {**item, "runningCount": 0} for name, item in left["ecs"].items()}})
            code, text, _ = run_line(scratch, named[0])
            require(code == 1 and [way_named(scratch, text)] == named and lock(scratch) == token, f"{command}: services that do not run (exit {code}): {text}")
            scratch.write(left)
            code, text, calls = run_line(scratch, named[0])
            require(code == 0 and (held(scratch), lock(scratch)) == ("clear", None), f"{command}: the printed command failed (exit {code}): {text}")
            for number in range(1, len(calls) + 1 if command is None else 1):
                scratch.write({**left, "stop": {"call": len(left["calls"]) + number, "when": "refused"}})
                code, text, _ = run_line(scratch, named[0])
                scratch.change(replacing({"stop": None}))
                require(code != 0, f"the refused call {number} of the recovery passed: {text}")
                if lock(scratch) is not None:
                    code, text, _ = run_line(scratch, way_named(scratch, text))
                require(code == 0 and (held(scratch), lock(scratch)) == ("clear", None), f"refused call {number} of the recovery (exit {code}): {text}")


RAN = ("a clear", "an ordinary, set after the services ran,")


def every_state_of_a_complete_set_has_one_way_on() -> None:
    one_way_on(complete=True)


def every_state_of_an_unfinished_set_has_one_way_on() -> None:
    one_way_on(complete=False)


def one_way_on(complete: bool) -> None:
    """Each hold with each lock, with or without the end of Terraform. ``status``, ``hold``, ``settle`` and ``lock`` with the option name the same way on and
    change nothing when they refuse. The command that they name is not refused in that state. A command that only reads the state names the next one, which
    works too. Only the end of a host job cap change waits for its jobs apply."""
    own, other = f"{FIRST_HOLDER}:1:20261230T120000Z:0123abcd", f"{FIRST_HOLDER}:2:20261230T120000Z:0123abcd"
    ordinary, secret, stamp = "standin:1:20261230T120000Z:0123abcd", "secret-store:1:20261230T120000Z:0123abcd", "2026-12-30T12:00:00Z"
    locks = {"no": None, "its own": own, "another first": other, "an ordinary": ordinary, "a secret write's": secret}
    holds = {
        "no": None,
        "a clear": "clear",
        "an ordinary": hold_value("held", "check", stamp),
        "an ordinary, set after the services ran,": hold_value("held", "check", stamp, ran=True),
        "a marked": hold_value(FIRST_HOLD, "check", stamp),
        "a pending": hold_value(MIGRATION_HOLD, "jobs apply pending", stamp),
        "a malformed": "{",
    }
    with new_checkout() as scratch:
        require(first_start_with(scratch, stand_ins.turn_host_on)[0] == 0, "the first apply failed")
        world_left = scratch.read()
        for hold, value in holds.items():
            for lock_label, holder in locks.items():
                label = f"{hold} hold, {lock_label} lock, {'complete' if complete else 'unfinished'}"
                values = {name: item for name, item in {stand_ins.HOLD: value, stand_ins.LOCK: holder}.items() if item is not None}
                state = {**world_left, "ssm": values}
                if not complete:
                    state["stacks"] = {**state["stacks"], "services": {**state["stacks"]["services"], "outputs": {}}}
                token = own if holder in (None, other) else str(holder)
                scratch.write(state)
                code, text, _ = steps(scratch, "status", "--token", token, "--first-start")
                named = printed_commands(text)
                require(code in (1, 3) and scratch.read()["ssm"] == values and len(named) <= 1, f"{label}: status (exit {code}): {text}")
                if "settle" not in "".join(named):
                    ended, said, _ = steps(scratch, "settle", "--token", token, "--first-start")
                    same = ended == code and printed_commands(said) == named and scratch.read()["ssm"] == values
                    require(same, f"{label}: settle does not name the way of status (exit {ended}): {said}")
                if holder != own or hold in (*RAN, "a pending", "a malformed"):
                    ended, said, _ = steps(scratch, "hold", "--first-start", "--reason", "check", "--token", token)
                    same = ended == code and printed_commands(said) == named and scratch.read()["ssm"] == values
                    require(same, f"{label}: hold does not name the way of status (exit {ended}): {said}")
                if holder in (ordinary, secret):
                    ended, said, _ = steps(scratch, "lock", "--first-start", "--reason", "check")
                    same = ended == code and printed_commands(said) == named and scratch.read()["ssm"] == values
                    require(same, f"{label}: a new first start does not name the way of status (exit {ended}): {said}")
                    ended, said, calls = steps(scratch, "lock", "--reason", "check")
                    way = "finish" if hold in ("a pending", "a malformed") else "resolve"
                    same = (
                        ended == 1
                        and f"services_apply {way} " in said
                        and f"--token '{holder}'" in said
                        and not any(call.startswith("terraform") for call in calls)
                        and scratch.read()["ssm"] == values
                    )
                    require(same, f"{label}: an apply without the option reads Terraform or names another way (exit {ended}): {said} {calls}")
                if hold == "a pending":
                    wanted = [f"finish --token '{holder}'"] if holder else []
                    require([line.split(f"{STEPS} ")[1].split(" --statement")[0] for line in named] == wanted, f"{label}: another way: {text}")
                    continue
                if holder == other and "services_apply status" in "".join(named):
                    require(f"--token '{other}'" in named[0], f"{label}: the reading is not of the lock that is there: {text}")
                if holder == secret and named:
                    require("services_apply resolve " in named[0], f"{label}: a secret write has only resolve: {text}")
                require(bool(named) == (hold != "a malformed" and not (hold in RAN and holder is None)), f"{label}: the number of commands: {text}")
                for _ in range(2):
                    if not named:
                        break
                    code, said, _ = run_line(scratch, named[0])
                    if not (holder == other and " status " in named[0]):
                        require(code == 0, f"{label}: {named[0]} was refused (exit {code}): {said}")
                        break
                    named = printed_commands(said)
                    require(len(named) == 1 and scratch.read()["ssm"] == values, f"{label}: the reading names no command (exit {code}): {said}")
                else:
                    raise AssertionError(f"{label}: two printed commands did not end the way: {named}")


CASES: dict[str, Callable[[], None]] = {
    case.__name__: case
    for case in (
        an_apply_without_the_option_runs_as_before,
        a_first_start_ends_with_the_hold_kept_and_the_lock_free,
        a_set_with_services_never_takes_the_first_start,
        only_a_plan_of_a_first_services_apply_passes,
        the_option_belongs_to_the_services_apply_alone,
        a_part_way_first_apply_goes_on_with_the_printed_commands,
        the_printed_commands_keep_the_reviewed_inputs,
        a_host_that_is_on_settles_as_before,
        a_service_that_ecs_does_not_list_keeps_the_lock,
        a_repeat_that_cannot_read_the_end_says_so,
        an_ordinary_lock_and_a_first_start_do_not_mix,
        only_the_marked_hold_keeps_the_services_of_a_stopped_apply,
        a_cleared_hold_ends_the_first_start,
        a_lock_that_a_cleared_hold_left_goes_without_a_new_hold,
        the_end_of_a_first_start_owns_its_lock_and_no_other_hold,
        a_first_start_that_ends_before_any_call_goes_on,
        a_first_start_that_ends_after_any_change_goes_on,
        every_command_of_a_refused_call_runs_as_printed,
        every_command_of_a_refused_call_runs_as_printed_with_a_host,
        every_command_of_a_change_without_an_answer_runs_as_printed,
        every_command_of_a_change_without_an_answer_runs_as_printed_with_a_host,
        a_terraform_error_after_complete_outputs_names_the_end_alone,
        a_terraform_error_with_an_unread_end_names_the_cause_and_the_reading,
        only_the_first_start_that_holds_the_lock_marks_the_hold,
        a_pending_change_stops_a_first_start_before_terraform,
        a_refused_release_after_the_clear_names_the_ordinary_way,
        every_state_of_a_complete_set_has_one_way_on,
        every_state_of_an_unfinished_set_has_one_way_on,
    )
}
