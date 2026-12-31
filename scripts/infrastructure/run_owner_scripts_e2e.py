"""E2E of the committed owner scripts in scripts/infrastructure/owner: the steps a script has, the flags each command names and every command against
its parser.

    .venv/bin/python -m scripts.infrastructure.run_owner_scripts_e2e --out <new folder>

The four linear scripts (``SCENES``) are straight lines of simple commands. For each of them the test fails in four cases:

- a line fits none of the 16 forms in ``FORMS`` and is named by its number, strict mode is not first, or a function is not defined once and called. No scene
  runs the script then;
- a scene does not leave exactly what is written for it (``Scene``): its exit status, its complete printed text, its complete error text, the words of every
  call to an outside program (``TRANSCRIPTS``: the calls in their order, the two calls of a pipeline in either order) and every path of its folder that is
  new, gone or changed, with its kind, mode and bytes. All of it is compared byte for byte. Bash runs the whole script, and the only programs
  that it finds are stand-ins. A stand-in saves the words of its call. It answers when its
  program and each of its arguments equal, one by one, the words of a written call of the script, and it refuses every other call. A text that a stand-in
  prints stands in the record of the scene under its own name. The scene gives the time and its folder, so the record holds both as they are;
- the real argument parser of a program refuses a written call (``scripts.infrastructure.owner_commands``). No recorded call reaches a parser;
- the stop messages of the script are not the ones that its scenes name.

It does not claim more. The programs are stand-ins, so it does not show what the real ones do. A stand-in answers a written call wherever the run makes it:
a call at the wrong place shows only after the run, in the comparison. An answer is bash text of this module, and it runs the real cat, cut, dirname, grep,
mkdir, sed, shasum and tee with the written words. Before a tool without a written answer starts, the stand-in refuses a word that is a path outside the
folder of the scene, that climbs with .. or that goes through a link (``RECORDER``). It does not look for a path inside a longer word. A stop message is
tested once and not at every place that uses it. ``printf``, ``echo``, ``read`` and ``[`` are judged by their form and by what the scene leaves. A script
that is written to deceive the test is not its subject. A script that needs a branch or a loop moves that part into a Python command or gets a new reviewed
form here.

The reviewed services file that the code checkout describes passes the real renderer through the real wrapper. Bash and zsh parse each script as delivered, no
placeholder is left and the steps that the script must have are all there. The alert email steps, the data volume swap and the move of the ECR repositories
run against stand-in tools of their own (``alert_email_block_cases``, ``data_volume_swap_cases``, ``ecr_recreate_cases``), and their recorded commands go to
the same parsers. The real setting command reads each spelling of .env without a shell. Nothing calls AWS or Docker.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import stat
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any, NamedTuple

from scripts.command_flags import Once
from scripts.infrastructure import (
    alert_email_block_cases,
    data_volume_swap_cases,
    ecr_recreate_cases,
    host_session_entry_cases,
    owner_commands,
    services_code_inputs,
    state_reader_cases,
)
from scripts.infrastructure.run_activation_inputs_e2e import ADMIN, ROOT, Workspace
from scripts.process import LaunchPool, TimeoutExpired, run_command

OWNER_FOLDER = ROOT / "scripts/infrastructure/owner"
CODE = "code_checkout.sh"
RESOLVE = "code_checkout_resolve_apply_lock.sh"
STAGING = "code_staging_github.sh"
ALERT = "alert_email_bootstrap"
TEARDOWN = "alert_email_teardown"
ALERT_FILES = (
    "alert_email_bootstrap_02_policy_plan.sh",
    "alert_email_bootstrap_03_policy_apply.sh",
    "alert_email_bootstrap_04_platform_plan.sh",
    "alert_email_bootstrap_05_platform_apply.sh",
    "alert_email_bootstrap_06_topics.sh",
    "alert_email_bootstrap_07_prepare.sh",
    "alert_email_bootstrap_08_alerts_plan.sh",
    "alert_email_bootstrap_09_alerts_apply.sh",
    "alert_email_bootstrap_11_subscriptions.sh",
    "alert_email_teardown_1_state.sh",
    "alert_email_teardown_2_plan.sh",
    "alert_email_teardown_3_apply.sh",
    "alert_email_teardown_4_subscriptions.sh",
)
STATE_PREFIX = "state_prefix_apply.sh"
STATE_PROJECT = "state_migration.sh"
STATE_FILES = (STATE_PREFIX, STATE_PROJECT)
VOLUME_FILES = (data_volume_swap_cases.SWAP, data_volume_swap_cases.ROLLBACK)
EXPECTED_SCRIPTS = frozenset({CODE, RESOLVE, STAGING, *ALERT_FILES, *STATE_FILES, *VOLUME_FILES, ecr_recreate_cases.SCRIPT, ecr_recreate_cases.ROLLBACK})
CODE_STEPS = tuple(range(7))
IAM_FLAGS = {"host_code_fetch_prepared": True}
STACK_OPTIONS = ("--iam", "--platform", "--services", "--jobs", "--alerts")


def script_text(name: str) -> str:
    """The text of one committed owner script, with its line ends as they are."""
    return (OWNER_FOLDER / name).read_bytes().decode()


def step_numbers(text: str) -> list[int]:
    """The numbers of the ``# Step N:`` markers of a script, in order."""
    return [int(number) for number in re.findall(r"(?m)^# Step (\d+):", text)]


def make_wrapper(workspace: Workspace, samples: dict[str, dict[str, Any]]) -> Any:
    """The wrapper runner of the command checks: the documented options in plan mode through the stand-in stack, and the apply grammar by its own rule."""

    def run(arguments: list[str]) -> tuple[int, str]:
        stack = next((item[2:] for item in arguments if item in STACK_OPTIONS), "storage")
        action = next((index for index, item in enumerate(arguments) if item in ("plan", "apply", "validate")), -1)
        if action < 0:
            return 2, "the wrapper needs plan, apply or validate"
        if arguments[action] == "apply":
            rest = arguments[action + 1 :]
            return (0, "") if len(rest) == 1 and not rest[0].startswith("-") else (2, "apply takes one saved plan file")
        options = arguments[:action]
        if options and options[-1] in ("--preparation-inputs", "--preparation-sha256"):
            return 2, f"{options[-1]} names no value"
        if stack == "iam":
            workspace.command("iam", IAM_FLAGS)
        if "--preparation-inputs" in options:
            path = (workspace.root / options[options.index("--preparation-inputs") + 1]).resolve()
            if not path.is_relative_to(workspace.root.resolve()):
                return 2, f"{path} is outside the workspace"
            options[options.index("--preparation-inputs") + 1] = str(path)
            sample = samples.get(path.name)
            if sample is None:
                return 2, f"no reviewed sample for {path.name}"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(sample, sort_keys=True) + "\n")
            if "--preparation-sha256" in options:
                options[options.index("--preparation-sha256") + 1] = hashlib.sha256(path.read_bytes()).hexdigest()
        (workspace.root / ".env").write_text(workspace.environment_file.read_text())
        line = " ".join(shlex.quote(item) for item in ["scripts/infrastructure/terraform.sh", *options, "plan", "-out", "step.tfplan"])
        (workspace.root / "call_wrapper.sh").write_text(f"#!/bin/bash\nexec bash {line}\n")
        result = run_command("bash", ["call_wrapper.sh"], cwd=workspace.root, env=workspace.environment() | {"PYTHON_BIN": sys.executable}, timeout=60)
        return result.returncode, result.stderr + result.stdout

    return run


def structure_checks(code: str) -> dict[str, bool]:
    """The folder holds exactly the scripts the procedures need, each one a runnable bash script, and the code checkout holds every one of its steps."""
    present = {path.name for path in OWNER_FOLDER.iterdir()}
    numbers = step_numbers(code)
    return {
        f"the owner folder holds exactly the expected scripts (missing {sorted(EXPECTED_SCRIPTS - present)}, extra {sorted(present - EXPECTED_SCRIPTS)})": (
            present == EXPECTED_SCRIPTS
        ),
        "every owner script is executable and starts with a bash shebang": all(
            os.access(OWNER_FOLDER / name, os.X_OK) and script_text(name).startswith("#!/usr/bin/env bash\n") for name in sorted(present & EXPECTED_SCRIPTS)
        ),
        f"the code checkout holds steps 0 to {CODE_STEPS[-1]} in order ({numbers})": numbers == list(CODE_STEPS),
    }


def services_code_sample() -> dict[str, Any]:
    """The file that services_code_inputs writes for a synthetic installation that runs MLflow: supported settings kept, installer role and bucket set."""
    existing = {
        "aws_region": "us-west-2",
        "mlflow_artifact_bucket": "example-project-mlflow-dev",
        "mlflow_enabled": True,
        "mlflow_task_role_arn": f"arn:aws:iam::{owner_commands.ACCOUNT}:role/example_project_mlflow_task_dev",
        "project_name": "example-project",
    }
    role = f"arn:aws:iam::{owner_commands.ACCOUNT}:role/example_project_host_code_fetch_task_dev"
    document, _ = services_code_inputs.build(existing, role, "example-project-data-dev")
    return document


ZSH = Path("/bin/zsh")


def pasteable_checks(name: str, text: str, folder: Path) -> dict[str, bool]:
    """One script as delivered: no <NAME> token and a valid syntax for the owner's shells."""
    placeholders = sorted(set(re.findall(r"<[A-Z][A-Z0-9_]*>", text)))
    checks = {f"{name} contains no <NAME> token" + (f": {', '.join(placeholders)}" if placeholders else ""): not placeholders}
    # The script goes to a scratch file and each shell only parses it (-n). The docker-calls guard accepts a shell started on a literal script name.
    script = folder / "block.sh"
    script.write_text(text, encoding="utf-8")
    shells = {"bash": run_command("bash", ["-n", "block.sh"], cwd=folder, timeout=30)}
    if ZSH.exists():
        shells["/bin/zsh"] = run_command("/bin/zsh", ["-n", "block.sh"], cwd=folder, timeout=30)
    else:
        checks["/bin/zsh is not installed on this machine, so bash -n covered the script"] = True
    for label, result in shells.items():
        checks[f"{name} passes {label} -n as delivered"] = (result.returncode, result.stdout, result.stderr) == (0, "", "")
    return checks


BASH = "/bin/bash"
SCENES_AT_ONCE = 4
SCENE_SECONDS = 120
STATE_PLAN_BYTES = b"plan-bytes-v1\n"
RESOLVE_STATEMENT = "checked the failed  apply; then 'the services' * and $HOME"
HELD_LOCK = "example-host:4242:20261112T000000Z:0123abcd"  # an apply lock token in its shape, not a credential
STAMP = "20261031T120000Z"
RUN_ID = f"{STAMP}-abcdef12"
DATA_KEY = "arn:aws:kms:us-west-2:111111111111:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
DIGEST, CODE_DIGEST = "0123456789abcdef" * 4, "fedcba9876543210" * 4

# The only lines that a linear sheet may hold, each matched whole. Every repeat is possessive, so a line that fits no form is refused at once.
REFERENCE = r"\$(?:[A-Z][A-Z0-9_]*+|[0-9?]|\{#2\}|\{2:0:12\}|\{PROJECT_NAME//_/-\})"
QUOTED = rf"(?:[^\"'$`\\\n]|{REFERENCE})*+"
WORD = rf"(?:[A-Za-z0-9_./:=+%@-]++|'[^'\n]*+'|\"{QUOTED}\")++"
PROGRAM = rf"(?:\.venv/bin/python -m|aws|terraform|bash scripts/infrastructure/terraform\.sh|{'|'.join(owner_commands.SHELL_TOOLS)})(?: {WORD})++"
PIPELINE = rf"{PROGRAM}(?: \| {PROGRAM})?+"
SAVED = r'(?: > "\$RECORD_DIR/[a-z_]++\.[a-z]++")?+'
# A sheet sets no name that decides where the shell or a recorder writes.
NAME = r"(?!(?:PATH|CDPATH|RECORD_DIR)\b|OWNER_)[A-Z][A-Z0-9_]*+"
FORMAT = r"'(?!-)(?:[^'%\\\n]|%s|\\n)*+'"
# A stop text starts with a word, so no stop is without a text that a scene has to name.
OWN_WORD = "(?=.[A-Z][a-z])"
FORMS = {
    name: re.compile(form)
    for name, form in {
        "strict mode": "set -euo pipefail",
        "stop trap": rf"""trap '(?:echo {OWN_WORD}"{QUOTED}" >&2|stopped "\$\?" "\$LINENO")' ERR""",
        "repository root": re.escape('cd "$(dirname "$0")/../../.."'),
        "function": r"(?:confirm|stopped)\(\) \{|\}",
        "record folder": r'RECORD_DIR="plans/[a-z_]++\$\(date -u \+%Y%m%dT%H%M%SZ\)"',
        "value": rf'{NAME}="{QUOTED}(?:\$\({PIPELINE}\){QUOTED})?+"',
        "argument": rf"{NAME}=\"\$\{{1:\?[A-Z][a-z][^\"'$`\\{{}}\n]++\}}\"",
        "question": rf"read -r {NAME}",
        "command": rf"(?:CONFIRM_IAM_POLICIES={WORD} )?+{PIPELINE}{SAVED}",
        "search that may find nothing": rf"grep -E {WORD} {WORD} \|\| true",
        "print": rf'(?:printf {FORMAT}(?: {WORD})*+|echo "{QUOTED}"){SAVED}',
        "confirmation": rf'confirm "{QUOTED}"(?: {WORD})*+',
        "guard": (
            rf'(?:\[ (?:{WORD}|"\$\({PIPELINE}\)") (?:=|-eq) {WORD} \]|{PROGRAM} <<< "{REFERENCE}")'
            rf' \|\| \{{ (?:echo {OWN_WORD}"{QUOTED}"|printf {OWN_WORD}{FORMAT}) >&2; exit 1; \}}'
        ),
        "message under a test": rf'\[ {WORD} (?:-eq|-ne) {WORD} \] \|\| echo {OWN_WORD}"{QUOTED}" >&2',
        "first start option": (r'\[ "\$#:\$\*" = 0: \] \|\| \[ "\$#:\$\*" = 1:--first-start \] \|\| ' rf'\{{ echo {OWN_WORD}"{QUOTED}" >&2; exit 1; \}}'),
        "last command of the first start": rf'\[ "\$#" -eq 0 \] \|\| exec {PROGRAM}',
    }.items()
}
# The code checkout runs a line of these forms only with the option of the first start or only without it. A branch would hide the line that a stop names from
# the bash of macOS.
ONE_KIND = re.compile(r'^\[ "\$#" -eq [01] \] \|\| ')
ONE_KIND_FORMS = ("value", "question", "command", "print", "confirmation")
STOP_MESSAGE = re.compile(r"""(?:\{ (?:echo|printf)|\|\| echo|trap 'echo) (["'])(.+?)(?:\\n)?\1 >&2|(\$\{1:\?.+?\})""")


def statements(text: str) -> dict[int, str]:
    """The lines of a sheet that bash acts on, by number: all but blank lines and comments. No form goes past its line, so a line is a statement."""
    lines = {number: line.lstrip(" ") for number, line in enumerate(text.split("\n"), 1)}
    return {number: line for number, line in lines.items() if line and not line.startswith("#")}


def form_of(line: str) -> str:
    """The name of the form that a line fits, or nothing."""
    step = ONE_KIND.sub("", line, count=1)
    return next((name for name, form in FORMS.items() if form.fullmatch(step if name in ONE_KIND_FORMS else line)), "")


def form_problems(text: str) -> list[str]:
    """Why no scene may run a sheet: a line that fits no form, another first command than strict mode or a function that is not used as the forms allow."""
    lines = statements(text)
    if unfit := [f"line {number} fits no form: {line[:150]}" for number, line in lines.items() if not form_of(line)]:
        return unfit
    problems = [] if form_of(next(iter(lines.values()), "")) == "strict mode" else ["the first command is not strict mode"]
    inside, defined, called = "", [], set()
    for number, line in lines.items():
        form = form_of(line)
        if form == "function":
            if (line == "}") != bool(inside):
                problems.append(f"line {number} opens a function inside another one or closes none")
            inside = line.partition("()")[0].strip("}")
            defined += [inside] * bool(inside)
        elif inside == "stopped" and form != "message under a test":
            problems.append(f"line {number} of the stop function is no message under a test")
        elif not inside and (call := re.match(r"(?:trap ')?(confirm|stopped) ", ONE_KIND.sub("", line, count=1))):
            called.add(call[1])
    if inside or sorted(defined) != sorted(called):
        problems.append(f"each function is defined once, closed and called: defined {defined}, called {sorted(called)}")
    return problems


def stop_messages(text: str) -> set[str]:
    """The texts of a sheet that only a run which stops prints, as they stand in the sheet."""
    return {match[2] or match[3] for line in statements(text).values() for match in STOP_MESSAGE.finditer(line)}


# The recorder stands for every program. It writes each word of a call, ended by a NUL, to a new file, so two commands of one pipeline never mix. Then the
# answers of the scene compare the program and each argument with the words of the written calls.
RECORDER = """#!/bin/bash
program="${0#"$OWNER_ROOT/"}"
program="${program#bin/}"
refuse() {
  echo "refused: $program $1" >&2
  exit 125
}
local_tool() {
  case "$program" in cat | cut | dirname | grep | mkdir | shasum | tee) ;; *) refuse "has no answer for: $*" ;; esac
  for word in "$@"; do
    case "$word" in
      .. | ../* | */.. | */../*) refuse "may not use $word" ;;
      "$OWNER_ROOT"/*) ;;
      /*) refuse "may not use $word" ;;
    esac
    while [ ! -L "$word" ] || refuse "may not use the link $word"; do
      case "$word" in */*) word="${word%/*}" ;; *) break ;; esac
    done
  done
  exec "$program" "$@"
}
call=0
set -C
until { true > "$OWNER_CALLS/$call"; } 2> /dev/null || [ "$call" -ge 1000 ]; do
  call=$((call + 1))
done
set +C
printf '%s\\0' "$program" "$@" > "$OWNER_CALLS/$call" || refuse "could not record its call"
PATH=/usr/bin:/bin
. "$OWNER_ROOT/answers"
"""
PROGRAMS = (*(f"bin/{name}" for name in (*owner_commands.SHELL_TOOLS, "aws", "bash", "terraform")), ".venv/bin/python")


class Stop(NamedTuple):
    """Where a run stops: after how many entries of the sheet's written calls, its exit status, the one stop message that it proves, as the sheet holds it, and
    the line that the message names."""

    calls: int
    code: int
    message: str
    line: int = 0


class Scene(NamedTuple):
    """One run of a sheet and all that it leaves: what the owner types, the complete printed text, the complete text of every path that is new in the scene
    folder (a name that ends with / is a folder and has no text; no scene changes or removes a path), where it stops (none: it finishes with
    status 0 and no error text), the entry of the written calls that gets another answer than the written one, the stack that the sheet moves and the options
    of the code checkout."""

    typed: str
    output: str
    files: dict[str, str]
    stop: Stop | None = None
    answer: tuple[int, str] = (0, "")
    stack: str = ""
    options: tuple[str, ...] = ()


def prints(text: str) -> str:
    """The answer in bash that prints exactly a text."""
    return f"printf %s {shlex.quote(text)}"


MODULE = ".venv/bin/python -m scripts.infrastructure"
POLICIES = ".venv/bin/python -m infra.iam.scripts.manage_policies"
WRAPPER_CALL = "bash scripts/infrastructure/terraform.sh"
PROJECT, PROFILE, REGION, BUCKET = "example_project", "example_project_dev", "us-west-2", "example-project-data-dev"
IN_REGION = f"--profile {PROFILE} --region {REGION}"
STAGED = f"s3://{BUCKET}/lakehouse/run_stage/{RUN_ID}/inputs"
ENCRYPTED = f"{IN_REGION} --sse aws:kms --sse-kms-key-id {DATA_KEY}"
PLAN_SHA = hashlib.sha256(STATE_PLAN_BYTES).hexdigest()
CODE_RECORD = f"plans/code_checkout_{STAMP}"
PREFIX_RECORD = f"plans/state_prefix_{STAMP}"
CODE_NAMES = ("policy_plan.txt", "host_code_fetch_role.json", "repository_urls.json", "data_bucket.txt", "services_code.json")
POLICY_FILE, ROLE_FILE, URLS_FILE, BUCKET_FILE, SERVICES_FILE = (f"{CODE_RECORD}/{name}" for name in CODE_NAMES)
PLAN_FILE, PLAN_LOG, APPROVAL_FILE, APPLY_LOG = (
    f"{PREFIX_RECORD}/{name}" for name in ("storage.tfplan", "storage_plan.txt", "approve_plan.txt", "storage_apply.txt")
)
# The texts that the stand-ins print. The records of the scenes name them, so a text of a program is told from a text of the sheet.
POLICY_PLAN = f"Plan digest: {DIGEST}\n"
ROLE_TEXT = '{"arn": "role"}\n'
URLS_TEXT = '{"training": "repository"}\n'
SERVICES_TEXT = '{"services": "settings"}\n'
SERVICES_SHA = hashlib.sha256(SERVICES_TEXT.encode()).hexdigest()
PLANNED = "  # aws_s3_bucket_policy.tls will be updated in-place\nPlan: 0 to add, 2 to change, 0 to destroy.\n"
APPROVAL = f"plan sha256: {PLAN_SHA}\n"
APPLIED = "Apply complete! Resources: 0 added, 2 changed, 0 destroyed.\n"
IMAGES = f"--repository-urls {URLS_FILE} {IN_REGION} --only training"
SERVICES_CALL = f"{WRAPPER_CALL} --services --preparation-inputs {SERVICES_FILE} --preparation-sha256 {SERVICES_SHA}"
PREFIX_CALL = f"{WRAPPER_CALL} --before-data-key --state-admin role/{ADMIN}"
APPROVED = f"--state-admin role/{ADMIN} --update aws_s3_bucket_lifecycle_configuration.data --update aws_s3_bucket_policy.tls"
Entry = tuple[str, str]
# Every call that a run which finishes makes, in order, and its answer in bash. The two calls of a pipeline are one entry, because either one can be recorded
# first. An empty answer is the local tool itself, and so is the answer to the second call of a pipeline. /work stands for the folder of the scene. No answer
# calls AWS, Terraform or Git.
TRANSCRIPTS: dict[str, tuple[Entry, ...]] = {
    CODE: (
        (f"dirname scripts/infrastructure/owner/{CODE}", ""),
        ("date -u +%Y%m%dT%H%M%SZ", f"echo {STAMP}"),
        (f"mkdir -p {CODE_RECORD}", ""),
        (f"{MODULE}.project_setting aws_profile", f"echo {PROFILE}"),
        (f"{MODULE}.project_setting aws_region", f"echo {REGION}"),
        (f"{MODULE}.project_setting project_name", f"echo {PROJECT}"),
        ("terraform -chdir=infra output -raw bucket_name", f"echo {BUCKET}"),
        ("terraform -chdir=infra output -raw data_key_arn", f"echo {DATA_KEY}"),
        ("grep -Eq '^arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f-]{36}$'", ""),
        (f"{POLICIES} plan --admin-profile {ADMIN} --data-key-arn {DATA_KEY} | tee {POLICY_FILE}", prints(POLICY_PLAN)),
        (f"sed -n 's/^Plan digest: //p' {POLICY_FILE}", 'exec sed "$@"'),
        (
            f"{POLICIES} apply --admin-profile {ADMIN} --data-key-arn {DATA_KEY} --digest {DIGEST}",
            '[ "${CONFIRM_IAM_POLICIES:-}" = apply-example-project-policies ]',
        ),
        (f"{WRAPPER_CALL} --iam plan -out /work/{CODE_RECORD}/iam.tfplan", "true"),
        (f"{WRAPPER_CALL} --iam apply /work/{CODE_RECORD}/iam.tfplan", "true"),
        ("terraform -chdir=infra/iam output -json host_code_fetch_role", prints(ROLE_TEXT)),
        (f"cat {ROLE_FILE}", ""),
        ("terraform -chdir=infra/platform output -json ecr_repository_urls", prints(URLS_TEXT)),
        (f"{MODULE}.push_images require {IMAGES}", f"[ -s {URLS_FILE} ]"),
        (f"{MODULE}.image_digest_check {IMAGES}", "true"),
        ("date -u +%Y%m%dT%H%M%SZ", f"echo {STAMP}"),
        ("openssl rand -hex 4", "echo abcdef12"),
        (f".venv/bin/python -m scripts.lakehouse.code_archive build --output /tmp/code_{RUN_ID}", "true"),
        (f"aws s3 cp /tmp/code_{RUN_ID}/code.tar.gz {STAGED}/code.tar.gz {ENCRYPTED}", "true"),
        (f"aws s3 cp /tmp/code_{RUN_ID}/code.sha256 {STAGED}/code.sha256 {ENCRYPTED}", "true"),
        (f"cat /tmp/code_{RUN_ID}/code.sha256", f"echo {CODE_DIGEST}"),
        (f"{MODULE}.host_session start --code-run {RUN_ID} --code-sha256 {CODE_DIGEST}", "true"),
        (
            f"{MODULE}.services_code_inputs --existing infra/services/deployment.auto.tfvars.json --role-file {ROLE_FILE}"
            f" --bucket-file {BUCKET_FILE} --output {SERVICES_FILE}",
            f"{prints(SERVICES_TEXT)} > {SERVICES_FILE}",
        ),
        (f"cat {SERVICES_FILE}", ""),
        (f"shasum -a 256 {SERVICES_FILE} | cut -d' ' -f1", ""),
        (f"{SERVICES_CALL} plan -out /work/{CODE_RECORD}/services.tfplan", "true"),
        (f"{SERVICES_CALL} apply /work/{CODE_RECORD}/services.tfplan", "true"),
    ),
    RESOLVE: (
        (f"dirname scripts/infrastructure/owner/{RESOLVE}", ""),
        (f"{MODULE}.services_apply status", "true"),
        (f"{MODULE}.services_apply resolve --statement {shlex.quote(RESOLVE_STATEMENT)} --token {HELD_LOCK}", "true"),
    ),
    STATE_PROJECT: (
        (f"dirname scripts/infrastructure/owner/{STATE_PROJECT}", ""),
        (f"{MODULE}.state_migration check --stack platform", "true"),
        (f"{MODULE}.state_migration plan --phase before --stack platform", "true"),
        (f"{MODULE}.state_migration migrate --stack platform", "true"),
        (f"{MODULE}.state_migration plan --phase after --stack platform", "true"),
        (f"{MODULE}.state_migration verify --stack platform", "true"),
        ("git status --short -- 'infra/*/backend.tf' infra/backend.tf", "true"),
    ),
    STATE_PREFIX: (
        (f"dirname scripts/infrastructure/owner/{STATE_PREFIX}", ""),
        ("date -u +%Y%m%dT%H%M%SZ", f"echo {STAMP}"),
        (f"mkdir -p {PREFIX_RECORD}", ""),
        (f"{PREFIX_CALL} plan -no-color -out /work/{PLAN_FILE}", f"{prints(STATE_PLAN_BYTES.decode())} > {PLAN_FILE}; {prints(PLANNED)}"),
        (f"grep -E '^  # |^Plan:|^No changes' {PLAN_LOG}", ""),
        (f"{MODULE}.state_migration approve-plan --stack storage --plan /work/{PLAN_FILE} {APPROVED} | tee {APPROVAL_FILE}", prints(APPROVAL)),
        (f"sed -n 's/^plan sha256: //p' {APPROVAL_FILE}", 'exec sed "$@"'),
        (f"shasum -a 256 /work/{PLAN_FILE} | cut -d' ' -f1", ""),
        (f"{PREFIX_CALL} apply /work/{PLAN_FILE}", prints(APPLIED)),
        (f"grep -E 'Apply complete|Error' {APPLY_LOG}", ""),
        (f"{MODULE}.state_migration check --stack storage", "true"),
    ),
}

# The first start: the settings and the data key, its check, the images, the staging and the start, in the words that an existing installation runs.
FIRST_START = "code_checkout_first_start"
FIRST_CHECK = f"{MODULE}.host_session first-start-check"
START_CALL = f"{MODULE}.host_session start --code-run {RUN_ID} --code-sha256 {CODE_DIGEST}"
TRANSCRIPTS[FIRST_START] = (*TRANSCRIPTS[CODE][:9], (FIRST_CHECK, "true"), *TRANSCRIPTS[CODE][16:25], (f"{START_CALL} --new-databases --keep-on", "true"))

CODE_ANSWERS = f"{ADMIN}\napply\napply\napply\n"
PREFIX_ANSWERS = f"role/{ADMIN}\napply {PLAN_SHA[:12]}\n"
CODE_STOP = (
    "Stopped at line $LINENO. Read the output above, fix the cause and run the script again: every step changes nothing it already changed. "
    "A failed services apply keeps its lock: see code_checkout_resolve_apply_lock.sh."
)
MOVE_STOP = (
    "Stopped at line $2. Read the status line above, fix the cause and run the script again: a step that finished is not repeated, "
    "and a stack that finished is refused."
)
MOVE_LOST = "Stopped at line $2: the stack is NOT back on its local state. Follow the rollback in docs/terraform_state_migration.md before any other step."
NO_KEY = "The storage stack names no data key (output data_key_arn): apply its key first."
PLAN_CHANGED = "The saved plan file changed after it was checked. Nothing was applied."
PREFIX_STOP = "Stopped at line $LINENO. Read the output above, fix the cause and run the script again: every step changes nothing it already changed."
# What the scenes leave, each text and each set of files with all that came before it. A question ends without a line end, because nothing shows what is typed.
CODE_SETTINGS = f"Administrator profile: {CODE_RECORD} {PROFILE} {REGION} {BUCKET} {ADMIN}\n"
CODE_POLICY = f"{CODE_SETTINGS}{POLICY_PLAN}Apply exactly the policy plan above, with the Plan digest it printed? Type apply to continue: "
CODE_IAM = f"{CODE_POLICY}Apply exactly the IAM plan above? Type apply to continue: "
CODE_ROLE = f"{CODE_IAM}{ROLE_TEXT}"
CODE_SERVICES = f"{CODE_ROLE}{RUN_ID} {CODE_DIGEST}\n{SERVICES_TEXT}{SERVICES_SHA}\nApply exactly the services plan above? Type apply to continue: "
FIRST_SETTINGS = f"{CODE_RECORD} {PROFILE} {REGION} {BUCKET} not-needed\n"
FIRST_USAGE = "Usage: scripts/infrastructure/owner/code_checkout.sh [--first-start]. Nothing was run."
CODE_FOLDERS = {"plans/": "", f"{CODE_RECORD}/": ""}
POLICY_FILES = CODE_FOLDERS | {POLICY_FILE: POLICY_PLAN}
IMAGE_FILES = POLICY_FILES | {ROLE_FILE: ROLE_TEXT, URLS_FILE: URLS_TEXT}
CODE_FILES = IMAGE_FILES | {BUCKET_FILE: f"{BUCKET}\n", SERVICES_FILE: SERVICES_TEXT}
MOVE_STACK = "Stack: platform\n"
MOVE_ASKED = f"{MOVE_STACK}Copy the local state of platform into the bucket and switch its backend? Type migrate to continue: "
PREFIX_PLANNED = f"State administrator, as role/NAME or user/NAME (the principal that can recover the state): {PREFIX_RECORD} role/{ADMIN}\n{PLANNED}"
PREFIX_ASKED = f'{PREFIX_PLANNED}{APPROVAL}Apply exactly the storage plan above? Type "apply {PLAN_SHA[:12]}" to continue: '
PLANNED_FILES = {"plans/": "", f"{PREFIX_RECORD}/": "", PLAN_FILE: STATE_PLAN_BYTES.decode(), PLAN_LOG: PLANNED, APPROVAL_FILE: ""}
ASKED_FILES = PLANNED_FILES | {APPROVAL_FILE: APPROVAL}
CHANGED_FILES = ASKED_FILES | {PLAN_FILE: f"{STATE_PLAN_BYTES.decode()}changed\n"}


def first_start(output: str, files: dict[str, str], stop: Stop | None = None, answer: tuple[int, str] = (0, "")) -> Scene:
    """A run with the option of the first start, in which the owner types nothing."""
    return Scene("", output, files, stop, answer, options=("--first-start",))


def plan_left(count: int) -> Scene:
    """The approved scene of the prefix sheet with one line more in the approval, as a plan prints it that leaves changes."""
    text = f"plan changes: {count}\n{APPROVAL}"
    return Scene(
        PREFIX_ANSWERS, PREFIX_ASKED.replace(APPROVAL, text) + APPLIED, ASKED_FILES | {APPROVAL_FILE: text, APPLY_LOG: APPLIED}, answer=(6, prints(text))
    )


SCENES = {
    CODE: {
        "present": Scene(CODE_ANSWERS, f"{CODE_SERVICES}Code checkout done for run {RUN_ID}.\n", CODE_FILES),
        "unrecorded": Scene(CODE_ANSWERS, CODE_ROLE, IMAGE_FILES, Stop(18, 1, CODE_STOP, 62), (18, "exit 1")),
        "missing": Scene(CODE_ANSWERS, CODE_ROLE, IMAGE_FILES, Stop(19, 1, CODE_STOP, 63), (19, "exit 1")),
        "failed": Scene(CODE_ANSWERS, CODE_ROLE, IMAGE_FILES, Stop(19, 2, CODE_STOP, 63), (19, "exit 2")),
        "timeout": Scene(CODE_ANSWERS, CODE_ROLE, IMAGE_FILES, Stop(19, 2, CODE_STOP, 63), (19, "exit 2")),
        "no data key": Scene(CODE_ANSWERS, CODE_SETTINGS, CODE_FOLDERS, Stop(9, 1, NO_KEY), (8, "true")),
        "wrong word": Scene(f"{ADMIN}\nyes\n", CODE_POLICY, POLICY_FILES, Stop(10, 1, "Not applied.")),
        "wrong word for the IAM plan": Scene(f"{ADMIN}\napply\nyes\n", CODE_IAM, POLICY_FILES, Stop(13, 1, "Not applied.")),
        "wrong word for the services plan": Scene(f"{ADMIN}\napply\napply\nyes\n", CODE_SERVICES, CODE_FILES, Stop(30, 1, "Not applied.")),
        "no time stamp": Scene(CODE_ANSWERS, CODE_ROLE, IMAGE_FILES, Stop(20, 1, CODE_STOP, 67), (20, f"[ ! -d plans ] && echo {STAMP}")),
        "first start": first_start(f"{FIRST_SETTINGS}{RUN_ID} {CODE_DIGEST}\n", CODE_FOLDERS | {URLS_FILE: URLS_TEXT}),
        "first start refused by its check": first_start(FIRST_SETTINGS, CODE_FOLDERS, Stop(10, 1, CODE_STOP, 55), (10, "exit 1")),
        "first start without the image": first_start(FIRST_SETTINGS, CODE_FOLDERS | {URLS_FILE: URLS_TEXT}, Stop(12, 1, CODE_STOP, 62), (12, "exit 1")),
        "first start without a data key": first_start(FIRST_SETTINGS, CODE_FOLDERS, Stop(9, 1, NO_KEY), (8, "true")),
    }
    | {
        label: Scene("", "", {}, Stop(0, 1, FIRST_USAGE), options=options)
        for label, options in {
            "another option": ("--first-starts",),
            "the option twice": ("--first-start", "--first-start"),
            "the option twice in one word": ("--first-start --first-start",),
            "a word after the option": ("--first-start", "services"),
            "a word before the option": ("services", "--first-start"),
            "an empty argument": ("",),
        }.items()
    },
    RESOLVE: {
        "resolved": Scene(f"{RESOLVE_STATEMENT}\n{HELD_LOCK}\n", "What you checked: Token of the failed apply lock: ", {}),
        "lock not read": Scene("", "", {}, Stop(2, 1, "Stopped at line $LINENO. Read the output above and run the script again.", 10), (2, "exit 1")),
    },
    STATE_PROJECT: {
        "moved": Scene("migrate\n", MOVE_ASKED, {}, stack="platform"),
        "another stack": Scene("migrate\n", MOVE_ASKED.replace("platform", "storage"), {}, stack="storage"),
        "restore failed": Scene("migrate\n", MOVE_ASKED, {}, Stop(4, 3, MOVE_LOST, 46), (4, "exit 3"), "platform"),
        "check refused": Scene("", MOVE_STACK, {}, Stop(2, 1, MOVE_STOP, 39), (2, "exit 1"), "platform"),
        "wrong word": Scene("yes\n", MOVE_ASKED, {}, Stop(3, 1, "Not migrated."), stack="platform"),
        "no stack": Scene("", "", {}, Stop(1, 1, "${1:?Name the stack: storage, alerts, iam, jobs, platform or services}", 35)),
    },
    STATE_PREFIX: {
        "approved": Scene(PREFIX_ANSWERS, f"{PREFIX_ASKED}{APPLIED}", ASKED_FILES | {APPLY_LOG: APPLIED}),
        "one left": plan_left(1),
        "nothing left": plan_left(0),
        "rejected": Scene(PREFIX_ANSWERS, PREFIX_PLANNED, PLANNED_FILES, Stop(6, 1, PREFIX_STOP, 45), (6, "exit 1")),
        "bare word": Scene(f"role/{ADMIN}\napply\n", PREFIX_ASKED, ASKED_FILES, Stop(7, 1, "Not applied.")),
        "changed": Scene(PREFIX_ANSWERS, PREFIX_ASKED, CHANGED_FILES, Stop(8, 1, PLAN_CHANGED), (6, f"{prints(APPROVAL)}; echo changed >> {PLAN_FILE}")),
        "no digest": Scene(PREFIX_ANSWERS, PREFIX_PLANNED, PLANNED_FILES, Stop(7, 1, "The saved plan was not approved: no SHA-256 was printed."), (6, "true")),
    },
}


def written_words(entry: Entry, root: Path | str = "/work") -> list[list[str]]:
    """The exact words of the one or two calls of an entry, in the folder of a scene."""
    return [[word.replace("/work/", f"{root}/") for word in shlex.split(call)] for call in entry[0].split(" | ")]


def scene_calls(name: str, scene: Scene) -> list[Entry]:
    """The written calls of a sheet for the stack that the scene moves, or those of the first start. The moves are written for the platform stack."""
    entries = TRANSCRIPTS[FIRST_START if scene.options == ("--first-start",) else name]
    return [(call.replace("--stack platform", f"--stack {scene.stack}") if scene.stack else call, answer) for call, answer in entries]


def answer_table(root: Path, scene: Scene, written: Iterable[Entry]) -> str:
    """The answers of a scene in bash: each written call is answered when the program and every argument of the stand-in equal its words, one by one. Any other
    call is refused."""
    entries = list(written)
    at, other = scene.answer
    table = {tuple(words): answer for entry in entries for words, answer in zip(written_words(entry, root), (entry[1], ""), strict=False)}
    if at:
        table[tuple(written_words(entries[at - 1], root)[0])] = other
    answers = ""
    for (program, *arguments), answer in table.items():
        words = [("$program", program), *((f"${{{number}}}", word) for number, word in enumerate(arguments, 1))]
        same = " && ".join(f'[ "{given}" = {shlex.quote(word)} ]' for given, word in words)
        answers += f'if [ "$#" -eq {len(arguments)} ] && {same}; then\n{answer or 'local_tool "$@"'}\nexit\nfi\n'
    return f'{answers}refuse "may not run a call that is not written: $*"\n'


def call_differences(records: list[bytes], written: list[list[list[str]]]) -> list[str]:
    """The first place where the records of the calls are not those of the written ones: same bytes, same count and same order."""

    def shown(record: bytes) -> str:
        words = record.decode(errors="backslashreplace").split("\0")
        return shlex.join(words[:-1]) if record.endswith(b"\0") else f"{shlex.join(words)} (cut off)"

    left = list(records)
    for number, entry in enumerate(written, 1):
        made, left = left[: len(entry)], left[len(entry) :]
        if sorted(made) != sorted("".join(f"{word}\0" for word in call).encode() for call in entry):
            return [f"entry {number} is {[shown(record) for record in made]} and not {' | '.join(shlex.join(call) for call in entry)}"]
    return [f"a call after the last entry: {shown(left[0])}"] if left else []


def text_difference(part: str, found: bytes, written: bytes) -> list[str]:
    """Where a printed text is not the written one: both from their first line that differs."""
    left, right = found.splitlines(keepends=True), written.splitlines(keepends=True)
    same = next((at for at, lines in enumerate(zip(left, right, strict=False)) if lines[0] != lines[1]), min(len(left), len(right)))
    shown = [b"".join(lines[same:])[:500].decode(errors="backslashreplace") for lines in (left, right)]
    return [f"from line {same + 1} the {part} is {shown[0]!r} and not {shown[1]!r}"] * (found != written)


def shell_errors(name: str, stop: Stop | None) -> str:
    """The complete error text of a scene: nothing when the run finishes, else the one stop message with its line. Bash puts the script, the line and the number
    of the argument before the text of an argument that is left out."""
    if not stop:
        return ""
    if stop.message.startswith("${1:?"):
        return f"scripts/infrastructure/owner/{name}: line {stop.line}: 1: {stop.message[5:-1]}\n"
    return stop.message.replace("$LINENO", str(stop.line)).replace("$2", str(stop.line)) + "\n"


FILE, FOLDER, GONE = "-rw-r--r--", "drwxr-xr-x", "gone"


def folder_state(root: Path) -> dict[str, tuple[str, bytes]]:
    """Every path of a folder, with / after the name of a folder: its kind and mode, and the bytes of a file or the target of a link."""
    state = {}
    for path in (root, *root.rglob("*")):
        mode = path.lstat().st_mode
        content = path.read_bytes() if stat.S_ISREG(mode) else os.readlink(os.fsencode(path)) if stat.S_ISLNK(mode) else b""
        state[f"{path.relative_to(root)}{'/' * stat.S_ISDIR(mode)}"] = (stat.filemode(mode), content)
    return state


class SheetRun(NamedTuple):
    """What one scene of a sheet left, as it is: its exit status, its printed text, its error text, the records of its calls in order, every other path of its
    folder that is new, gone or changed, and its folder."""

    code: int
    output: bytes
    errors: bytes
    records: list[bytes]
    paths: dict[str, tuple[str, bytes]]
    root: Path

    @property
    def calls(self) -> list[list[str]]:
        """The exact words of each call."""
        return [data.decode(errors="replace").split("\0")[:-1] for data in self.records]

    @property
    def lines(self) -> list[str]:
        """The calls as text, only to find one of them."""
        return [" ".join(words) for words in self.calls]


class Sheet(NamedTuple):
    """The text of a sheet, as committed or with a planted defect, the scenes to run it in and the recorder that its programs start with."""

    name: str
    text: str
    scenes: tuple[str, ...]
    recorder: str = RECORDER


Runs = dict[str, SheetRun]


class Evidence(NamedTuple):
    """A sheet, why no scene may run it and its scenes."""

    sheet: Sheet
    problems: list[str]
    runs: Runs


def write_file(path: Path, text: str, mode: int = 0o644) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(mode)


def scene_run(root: Path, sheet: Sheet, scene: Scene, written: Iterable[Entry]) -> SheetRun:
    """Run the whole sheet in a new root as the owner does. The only programs that it finds record their exact words and give the answer that is written for
    them."""
    write_file(root / "recorder", sheet.recorder, 0o755)
    for name in PROGRAMS:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).symlink_to(root / "recorder")
    write_file(root / "scripts/infrastructure/owner" / sheet.name, sheet.text, 0o755)
    write_file(root / "typed", scene.typed)
    write_file(root / "given", "".join(f"{word}\n" for word in ([scene.stack] if scene.stack else scene.options)))
    write_file(root / "answers", answer_table(root, scene, written))
    (root / "calls").mkdir()
    environment = {
        "PATH": str(root / "bin"),
        "HOME": str(root),
        "OWNER_ROOT": str(root),
        "OWNER_CALLS": str(root / "calls"),
        "OWNER_SHEET": f"scripts/infrastructure/owner/{sheet.name}",
    }
    command = 'umask 022; while IFS= read -r WORD; do set -- "$@" "$WORD"; done < given; /bin/bash "$OWNER_SHEET" "$@" < typed'
    before, lossless = folder_state(root), "surrogateescape"
    try:
        result = run_command(BASH, ["-c", command], cwd=root, env=environment, timeout=SCENE_SECONDS, own_session=True, errors=lossless, keep_newlines=True)
        code, output, errors = result.returncode, result.stdout, result.stderr
    except TimeoutExpired:
        code, output, errors = -1, "", f"the run did not end within {SCENE_SECONDS} s"
    after = folder_state(root)
    paths = {path: after.get(path, (GONE, b"")) for path in before.keys() | after.keys() if before.get(path) != after.get(path)}
    records: list[bytes] = []
    while paths.get(call := f"calls/{len(records)}", (GONE, b""))[0] == FILE:
        records.append(paths.pop(call)[1])
    return SheetRun(code, output.encode(errors=lossless), errors.encode(errors=lossless), records, paths, root)


def written_checks(folder: Path) -> dict[str, bool]:
    """The real parser of its program accepts every written call. The recorded calls of a run have to equal them, so no recorded word reaches a parser."""
    folder.mkdir(parents=True)
    wrapper = make_wrapper(Workspace(folder / "workspace"), {"services_code.json": services_code_sample()})
    calls = {shlex.join(words): words for entries in TRANSCRIPTS.values() for entry in entries for words in written_words(entry)}
    said = {call: owner_commands.check_words(words, folder, wrapper) for call, words in calls.items()}
    checks = {f"the real parser accepts the written call: {call[:300]}" + (f" -> {found[0][:150]}" if found else ""): not found for call, found in said.items()}
    for old, new, cause in WRITTEN_DEFECTS:
        call = next((call for call in calls if old in call), "")
        found = owner_commands.check_words(shlex.split(call.replace(old, new, 1)), folder, wrapper)
        checks[f"the real parser refuses the written call with {new or f'no {old}'} for its cause ({cause}){named(found)}"] = bool(call) and cause in "".join(
            found
        )
    outside = folder.resolve() / "outside/services_code.json"
    for label, options, cause in (
        ("an absolute path outside", ["--preparation-inputs", str(outside)], "outside the workspace"),
        ("a path that climbs out", ["--preparation-inputs", "../outside/services_code.json"], "outside the workspace"),
        ("no inputs file", ["--preparation-inputs"], "--preparation-inputs names no value"),
        ("no digest", ["--preparation-inputs", SERVICES_FILE, "--preparation-sha256"], "--preparation-sha256 names no value"),
    ):
        code, message = wrapper(["--services", *options, "plan", "-out", "step.tfplan"])
        good = code == 2 and cause in message and not outside.parent.exists()
        checks[f"the wrapper stand-in refuses {label} ({cause})" + ("" if good else f": {message}")] = good
    return checks


def named(items: Iterable[str]) -> str:
    """The end of a check's name that lists what was found."""
    return "".join(f": {item}" for item in dict.fromkeys(items))


def differences(run: SheetRun, name: str, scene: Scene) -> list[str]:
    """Where a run did not leave what is written for its scene: in its error text, its calls, its printed text, its exit status or its folder, in this order."""
    stop = scene.stop
    code = stop.code if stop else 0
    found = text_difference("error text", run.errors, shell_errors(name, stop).encode())
    found += call_differences(run.records, [written_words(entry, run.root) for entry in scene_calls(name, scene)[: stop.calls if stop else None]])
    found += text_difference("printed text", run.output, scene.output.encode())
    found += [f"the exit status is {run.code} and not {code}"] * (run.code != code)
    written = {path: (FOLDER if path.endswith("/") else FILE, text.encode()) for path, text in scene.files.items()}
    changed = sorted(path for path in run.paths.keys() | written.keys() if run.paths.get(path) != written.get(path))
    return found + [f"the path {path!r} is {run.paths.get(path)} and not {written.get(path)}" for path in changed]


def sheet_checks(evidence: Evidence) -> dict[str, bool]:
    """The promise of the module text for one sheet. A line that fits no form is the only thing said about its sheet."""
    sheet, problems, runs = evidence
    checks = {f"{sheet.name}: every line fits a listed form{named(problems)}": not problems}
    if problems:
        return checks
    scenes = SCENES[sheet.name]
    for label, run in runs.items():
        found = differences(run, sheet.name, scenes[label])
        checks[f"{sheet.name}, {label}: the run leaves what is written{named(found[:1])}"] = not found
    unmatched = stop_messages(sheet.text) ^ {scene.stop.message for scene in scenes.values() if scene.stop}
    checks[f"{sheet.name}: the stop messages of the sheet are those that its scenes name{named(sorted(unmatched))}"] = not unmatched
    return checks


def run_sheets(folder: Path, sheets: list[Sheet]) -> list[Evidence]:
    """The evidence of each sheet. No scene runs a sheet with a line that fits no form."""
    problems = [form_problems(sheet.text) for sheet in sheets]
    jobs = [(number, label) for number, sheet in enumerate(sheets) if not problems[number] for label in sheet.scenes]

    def play(job: tuple[int, str]) -> SheetRun:
        number, label = job
        root = folder / f"run_{number}" / label.replace(" ", "_")
        root.mkdir(parents=True)
        name = sheets[number].name
        return scene_run(root.resolve(), sheets[number], SCENES[name][label], scene_calls(name, SCENES[name][label]))

    with LaunchPool(max_workers=SCENES_AT_ONCE) as pool:
        done = dict(zip(jobs, pool.map(play, jobs), strict=True))
    return [Evidence(sheet, problems[at], {label: run for (number, label), run in done.items() if number == at}) for at, sheet in enumerate(sheets)]


PREFIX_WRAPPER = 'terraform.sh --before-data-key --state-admin "$STATE_ADMIN"'
ROOT_LINE = 'cd "$(dirname "$0")/../../.."\n'
STACK_LINE = "printf 'Stack: %s\\n' \"$STACK\"\n"
# Lines that hide a command, a failure or a write from the test. None fits a form.
REFUSED_LINES = r"""
bogus
cat y; cat z
cat y && cat z
cat y &
cat y | cat z | cat w
cat y || true
cat << 'END'
cat *
cat $X
printf x # note \
printf '%s' "$(cat y)"
printf "%s" "${HOME:-${USER:-x}$(bogus)}"
printf '-v' PATH
printf '%n' PATH
printf 'x' > "$RECORD_DIR/../proof.txt"
[ 1 = 2 ] || true || cat y
[ 1 = 2 ] || { echo "No." >&2; exit 0; }
[ 1 = 2 ] || { echo "No." >&2; cat y; exit 1; }
[ 1 = 2 ] || { echo "$X" >&2; exit 1; }
[ 1 -eq 2 ] || echo "$X" >&2
if [ 1 = 2 ]; then
for X in a b; do cat y; done
eval 'cat y'
exec cat y
[ "$#" -eq 2 ] || cat y
[ "$#" -eq 1 ] || exec cat y
[ "$#" -eq 1 ] || trap - ERR
[ "$#" -eq 0 ] || exit 0
if [ "$#" -eq 0 ]; then
exit 0
cp answers.txt ../proof
/bin/cat y
bash -c 'cat y'
scripts/infrastructure/terraform.sh plan
BASH_ENV="y" cat z
read -r PATH
read -r NOTE bad-name
PATH="/bin"
CDPATH="/tmp"
OWNER_ROOT="/tmp"
read -r OWNER_MODE
X="$(cat y)$(cat z)"
RECORD_DIR="plans/x/../../.."
cd ..
set +e
trap 'bogus' USR1
trap 'echo "Never" >&2 || bogus' ERR
trap 'echo "Never $(bogus)" >&2' ERR
trap - ERR
.venv/bin/python -m scripts.infrastructure.state_migration approve-plan > "$RECORD_DIR/approve_plan.txt" || true
""".strip().split("\n")
# Shell text that acts at a place of a line without quotes, inside double quotes or inside single quotes.
LIVE_TEXTS = {
    "": ("; bogus ", " & bogus ", "| bogus ", " || bogus ", "$(bogus)", "`bogus`", "${X:-$(bogus)}", " > ../proof ", "<(bogus)", "\nbogus\n", " # "),
    '"': ("$(bogus)", "`bogus`", "${X:-$(bogus)}", '"; bogus; "', '"$(bogus)"'),
    "'": ("'; bogus; '", "'$(bogus)'", "'`bogus`'"),
}


def planted_lines(line: str) -> Iterable[str]:
    """The line with each live text at each place where bash would act on it."""
    quotes = [""]
    for at, char in enumerate(line):
        yield from (line[:at] + text + line[at:] for text in LIVE_TEXTS[quotes[-1]])
        if char == quotes[-1] or (char == ")" and len(quotes) > 1 and not quotes[-1]):
            quotes.pop()
        elif quotes[-1] != "'" and char in "\"'" and (char == '"' or not quotes[-1]):
            quotes.append(char)
        elif quotes[-1] != "'" and line[at - 1 : at + 1] == "$(":
            quotes.append("")
    yield from (line + text for text in LIVE_TEXTS[""])


def form_checks(texts: Iterable[str]) -> dict[str, bool]:
    """The forms refuse each listed line and every line of the sheets with one live text planted at any place."""
    checks = {f"a line that fits no form is refused: {line}": not form_of(line) for line in REFUSED_LINES}
    lines = dict.fromkeys(line for text in texts for line in statements(text).values() if form_of(line))
    planted = [changed for line in lines for changed in planted_lines(line)]
    fit = [changed for changed in planted if form_of(changed)]
    checks[f"no line with a planted live text fits a form ({len(planted)} of {len(lines)} lines){named(fit[:5])}"] = len(planted) > 10_000 and not fit
    return checks


def after_root(line: str) -> tuple[str, str, str]:
    """The recovery script with a line in place of the empty one after its change into the repository root, so one new line moves no other line."""
    return RESOLVE, f"{ROOT_LINE}\n", f"{ROOT_LINE}{line}\n"


def after_last(line: str) -> tuple[str, str, str]:
    """The recovery script with one more line at its end."""
    return RESOLVE, '"$LOCK_TOKEN"\n', f'"$LOCK_TOKEN"\n{line}\n'


# Each planted defect: its name, the sheet, the text, the text that replaces it and the part of a failed check that must name it. It runs in the first two
# scenes of its sheet and in the scene that the failed check names.
SEEN = "are those that its scenes name: "
LEFT = ": the run leaves what is written: "
UNWRITTEN = "may not run a call that is not written: "
ERRORS = f"{LEFT}from line 1 the error text is "
PRINTED = f"{LEFT}from line 1 the printed text is "
DEFECTS: tuple[tuple[str, tuple[str, str, str], str], ...] = (
    ("a record folder that climbs out", after_root('RECORD_DIR="plans/.."\nprintf \'x\' > "$RECORD_DIR/proof.txt"'), 'line 9 fits no form: RECORD_DIR="plans/'),
    ("another first command than strict mode", (RESOLVE, "set -euo pipefail\n", ""), "the first command is not strict mode"),
    ("a brace that closes no function", after_root("}"), "line 9 opens a function inside another one or closes none"),
    ("a function inside another one", after_root("confirm() {\nstopped() {\n}\n}"), "line 10 opens a function inside another one"),
    ("a function that nothing calls", after_root("confirm() {\n  cat y\n}"), "defined ['confirm'], called []"),
    ("a function that is never closed", after_root('confirm "x"\nconfirm() {'), "each function is defined once, closed and called"),
    ("a second definition", (STATE_PROJECT, "confirm() {\n", "confirm() {\n  cat y\n}\nconfirm() {\n"), "defined ['stopped', 'confirm', 'confirm']"),
    ("a command in the stop function", (STATE_PROJECT, "stopped() {\n", "stopped() {\n  cat y\n"), "line 22 of the stop function"),
    ("a second stop trap", (RESOLVE, "trap '", "trap 'echo \"Never\" >&2' ERR\ntrap '"), f"{SEEN}Never"),
    ("a guard that no scene fires", after_root('[ 1 = 1 ] || { echo "Never." >&2; exit 1; }'), f"{SEEN}Never."),
    ("an argument that no scene leaves out", after_last('X="${1:?Name it}"'), SEEN + "${1:?Name it}"),
    ("another stop message", (RESOLVE, "Stopped at line", "Halted at line"), f"{SEEN}Halted at line"),
    ("another line in the stop message", (RESOLVE, "Stopped at line $LINENO", "Stopped at line $?"), f"lock not read{ERRORS}'Stopped at line 1."),
    ("a stop message in the wrong case", (STATE_PROJECT, '[ "$1" -ne 3 ]', '[ "$1" -eq 9 ]'), f"check refused{ERRORS}'Stopped at line 39: the stack is NOT"),
    ("a mistyped file name whose reader may find nothing", (STATE_PREFIX, 'storage_plan.txt"\n', 'storage_plans.txt"\n'), f"approved{ERRORS}'grep: "),
    ("a question that gets no answer", after_last("read -r MORE"), f"resolved{ERRORS}'Stopped at line 16."),
    ("a missing call", (RESOLVE, f"{MODULE}.services_apply status\n", ""), f"resolved{LEFT}entry 2 is ['{MODULE}.services_apply resolve"),
    ("a call too many", after_last(f"dirname scripts/infrastructure/owner/{RESOLVE}"), "a call after the last entry: dirname"),
    ("two typed answers in the wrong places", (RESOLVE, '"$LOCK_TOKEN"\n', '"$RESOLVE_STATEMENT"\n'), f"--token {RESOLVE_STATEMENT}\\n"),
    ("the first question before the lock is read", after_root("printf 'What you checked: '"), f"lock not read{PRINTED}'What you checked: ' and not ''"),
    ("a question that is not asked", (RESOLVE, "printf 'What you checked: '\n", ""), f"resolved{PRINTED}'Token of the failed apply lock: ' and not 'What"),
    ("a line that says the move is done", (STATE_PROJECT, STACK_LINE, 'echo "migration: done"\n'), f"restore failed{PRINTED}'migration: done\\n"),
    ("a question without the word to type", (CODE, "printf '%s Type apply to continue: '", "printf '%s '"), f"wrong word{LEFT}from line 3 the printed"),
    ("no services question", (CODE, 'confirm "Apply exactly the services plan above?"\n', ""), f"wrong word for the services plan{ERRORS}'' and not 'Not"),
    (
        "no IAM question",
        (CODE, '[ "$#" -eq 1 ] || confirm "Apply exactly the IAM plan above?"\n', ""),
        f"wrong word for the IAM plan{LEFT}a call after the last entry: bash",
    ),
    (
        "a services file that gets other line ends after its digest",
        (CODE, "SERVICES_PLAN=", f"printf '{SERVICES_TEXT.replace('\n', '\r\\n')}' > \"$RECORD_DIR/services_code.json\"\nSERVICES_PLAN="),
        f"present{LEFT}the path '{SERVICES_FILE}' is {(FILE, SERVICES_TEXT.replace('\n', '\r\n').encode())} and not",
    ),
    ("a printed line with another line end", (STATE_PROJECT, STACK_LINE, STACK_LINE.replace("\\n", "\r\\n")), f"moved{PRINTED}'Stack: platform\\r\\n"),
    ("a stack that is not the named one", (STATE_PROJECT, 'migrate --stack "$STACK"', "migrate --stack platform"), "another stack: the run leaves what is"),
    ("the policy digest for the code", (CODE, 'CODE_SHA256="$(cat "$CODE_DIR/code.sha256")"', 'CODE_SHA256="$PLAN_DIGEST"'), f"present{LEFT}"),
    ("a mistyped file name", (CODE, "repository_urls.json", "repository_url.json"), f"present{ERRORS}'Stopped at line 62."),
    ("a variable that nothing sets", (CODE, 'RUN_ID="$RUN_STAMP-$(openssl rand -hex 4)"\n', ""), "RUN_ID: unbound variable"),
    ("an unconfirmed policy apply", (CODE, 'CONFIRM_IAM_POLICIES="apply-${PROJECT_NAME//_/-}-policies" ', ""), f"present{ERRORS}'Stopped at line 48."),
    ("a first start without its check", (CODE, f'[ "$#" -eq 0 ] || {FIRST_CHECK}\n', ""), f"first start{LEFT}entry 10 is"),
    ("a first start check for every run", (CODE, f'[ "$#" -eq 0 ] || {FIRST_CHECK}', FIRST_CHECK), f"present{ERRORS}'refused: .venv/bin/python"),
    ("a first start that refuses empty databases", (CODE, " --new-databases --keep-on", " --keep-on"), f"first start{ERRORS}'refused: .venv/bin/python"),
    ("a first start that goes on to step 5", (CODE, "|| exec .venv", "|| .venv"), f"first start{ERRORS}'refused: .venv/bin/python"),
    (
        "a first start with a step of the IAM stack",
        (CODE, '[ "$#" -eq 1 ] || terraform -chdir=infra/iam', "terraform -chdir=infra/iam"),
        f"first start{ERRORS}'refused: terraform",
    ),
    ("a saved plan outside", after_root(f"{WRAPPER_CALL} --iam plan -out /tmp/code_proof"), f"refused: bash {UNWRITTEN}"),
    ("a tee outside", after_root("cat typed | tee ../proof"), f"refused: tee {UNWRITTEN}../proof"),
)
# Written calls with a mistake that the real parser of the program names: the text, the text that replaces it and the part of the parser's message.
WRITTEN_DEFECTS = (
    ("git status --short --", "git push", "git is not used in a known form"),
    ("state_migration migrate", "state_migration migrat", "invalid choice"),
    ("-json host_code_fetch_role", "-json host_code_fetch_role project_tag", "project_tag"),
    (f"plan --admin-profile {ADMIN}", "plan", "required: --admin-profile"),
    (f" --digest {DIGEST}", "", "--digest"),
    (f"require --repository-urls {URLS_FILE}", "require", "required: --repository-urls"),
    ("scripts.lakehouse.code_archive", "scripts.lakehouse.code_arch", "the module cannot be started"),
    ("build --output", "build --outputs", "--output"),
    ("--preparation-sha256", "--preparation-sha25", "--preparation-sha25"),
    ("start --code-run", "start --code-runs", "--code-runs"),
    ("services_apply status", "services_apply", "required"),
    (f"{STAGED}/code.tar.gz {IN_REGION}", f"{STAGED}/code.tar.gz", "names its profile"),
    ("--profile example_project_dev --region us-west-2 --sse", "--profile --region us-west-2 --sse", "names its profile"),
)
# Calls that a stand-in refuses even when they are written ones, by what it says. "link" is a link to a folder outside the scene.
REFUSED_CALLS = {
    "may not use ": ("tee ../proof", "tee plans/../../proof", "tee /proof", "tee /tmp/code_proof", "mkdir -p /tmp/code_proof", "cat /tmp/code_proof"),
    "may not use the link link": ("tee link", "tee link/proof", "mkdir -p link/proof"),
    "has no answer for: ": (
        "aws s3 cp proof /tmp/code_proof",
        f"{WRAPPER_CALL} --iam plan -out /tmp/code_proof",
        "date -u",
        "git fetch",
        "openssl version",
        "sed -n 'w proof' typed",
        "terraform -chdir=infra apply",
        f"{MODULE}.unknown",
    ),
}
# A recorder with a defect, under the committed recovery script.
RECORDER_DEFECTS = (
    ("that saves no word", '> "$OWNER_CALLS/$call" || refuse', "> /dev/null || refuse", "entry 1 is [\"'' (cut off)\"]"),
    ("that loses the calls of one program", "call=0\n", '[ "$program" != dirname ] || OWNER_CALLS="$OWNER_ROOT/bin"\ncall=0\n', "entry 1 is ['.venv"),
    ("that cannot write", "call=0\n", "OWNER_CALLS=/dev/null\ncall=0\n", "refused: dirname could not record its call"),
    ("that leaves a file", "call=0\n", "echo x > stray.txt\ncall=0\n", f"the path 'stray.txt' is {(FILE, b'x\n')} and not None"),
)
# Each defect in the records of a good run of the recovery script (dirname, status, resolve): what is left of them and the difference that names it.
RECORD_DEFECTS: tuple[tuple[str, Callable[[list[bytes]], list[bytes]], str], ...] = (
    ("the last one replaced by an earlier one", lambda saved: [*saved[:2], saved[1]], "services_apply status'] and not .venv"),
    ("the last one missing", lambda saved: saved[:2], "entry 3 is []"),
    ("the first one missing", lambda saved: saved[1:], "entry 1 is ['.venv"),
    ("one of them doubled", lambda saved: [*saved[:2], *saved[1:]], "entry 3 is ['.venv"),
    ("the last one cut", lambda saved: [*saved[:2], saved[2][:-1]], "(cut off)'] and not .venv"),
    ("a part of a word more in one of them", lambda saved: [saved[0], saved[1] + b"more", saved[2]], "status more (cut off)'] and not .venv"),
)


def refused_checks(folder: Path, label: str, calls: list[tuple[str, str]], written: Iterable[Entry]) -> dict[str, bool]:
    """Every given call answered with a refusal for its cause, and nothing written in the scene or outside it."""
    (folder / "outside").mkdir(parents=True)
    (folder / "scene").mkdir()
    lines = [f"/bin/ln -s '{folder.resolve() / 'outside'}' link", *(f"{call} < typed; echo $?" for call, _ in calls)]
    lines.append('for path in /tmp/code_proof*; do [ ! -e "$path" ] || echo "left $path"; done')
    run = scene_run((folder / "scene").resolve(), Sheet("calls.sh", "\n".join(lines), ()), Scene("x\n", "", {}), written)
    codes, said = (text.decode(errors="backslashreplace").split("\n") for text in (run.output, run.errors))
    wrong = [f"{call}: {code} {error}" for (call, cause), code, error in zip(calls, codes, said, strict=False) if code != "125" or f" {cause}" not in error]
    wrong += [*codes[len(calls) : -1], *(path.name for path in (folder / "outside").iterdir()), *(run.paths.keys() - {"link"})]
    wrong += [f"the exit status {run.code}"] * (run.code != 0)
    good = codes == ["125"] * len(calls) + [""] and len(said) == len(calls) + 1 and not wrong
    return {f"the stand-ins refuse {label} ({len(calls)} calls) and write nothing{named(wrong)}": good}


def answer_checks(folder: Path) -> dict[str, bool]:
    """No stand-in answers a call by a part of its words: each written call of a sheet with a word more, a word less, a longer last word or its last two
    arguments in one word is refused. A written call without an answer, or with a path that leaves the scene, is refused too."""
    kept = [(call, cause) for cause, group in REFUSED_CALLS.items() for call in group]
    checks = refused_checks(folder / "refused", "each written call that has no answer or leaves the scene", kept, [(call, "") for call, _ in kept])
    for name, entries in TRANSCRIPTS.items():
        written = [words for entry in entries for words in written_words(entry, (folder / name / "scene").resolve())]
        near = [[*words, "more"] for words in written] + [words[:-1] for words in written] + [[*words[:-1], f"{words[-1]}2"] for words in written]
        near += [[*words[:-2], f"{words[-2]}{joint}{words[-1]}"] for words in written if len(words) > 2 for joint in " \x1f"]
        calls = [(shlex.join(words), UNWRITTEN.strip()) for words in near if words not in written]
        checks |= refused_checks(folder / name, f"each call that is nearly a written one of {name}", calls, entries)
    return checks


def sheet_groups(evidences: dict[str, Evidence], folder: Path) -> dict[str, dict[str, bool]]:
    """Every check of the given linear sheets. The checks that read what a sheet did run only when all its lines fit the forms."""
    folder.mkdir(parents=True)
    groups = {"sheets": {check: passed for evidence in evidences.values() for check, passed in sheet_checks(evidence).items()}}
    texts = {name: evidence.sheet.text for name, evidence in evidences.items()}
    runs = {name: evidence.runs for name, evidence in evidences.items() if not evidence.problems}
    if CODE in runs:
        groups["sequence"] = sequence_checks(runs[CODE])
    if {CODE, RESOLVE} <= runs.keys():
        groups["commands"] = command_checks(texts[CODE], texts[RESOLVE], runs, folder)
    if {*STATE_FILES} <= runs.keys():
        groups["state_move"] = state_sheet_checks(texts, runs, folder)
    return groups


def linear_sheets(folder: Path) -> tuple[dict[str, dict[str, bool]], dict[str, bool]]:
    """The checks of the committed text and one check for each planted defect: a named check fails with the defect and not without it. A committed sheet with a
    line that fits no form gets no planted defect, so that line is the one failure of the written report."""
    texts = {name: script_text(name) for name in SCENES}
    fit = [name for name, text in texts.items() if not form_problems(text)]
    planted = [
        (
            f"defect {label}",
            old in texts[name],
            cause,
            Sheet(name, texts[name].replace(old, new, 1), tuple(scene for at, scene in enumerate(SCENES[name]) if at < 2 or cause.startswith(f"{scene}: "))),
        )
        for label, (name, old, new), cause in DEFECTS
        if name in fit
    ]
    planted += [
        (f"defect a recorder {label}", old in RECORDER, cause, Sheet(RESOLVE, texts[RESOLVE], ("resolved",), RECORDER.replace(old, new, 1)))
        for label, old, new, cause in RECORDER_DEFECTS
        if RESOLVE in fit
    ]
    done = run_sheets(folder / "runs", [*(Sheet(name, text, tuple(SCENES[name])) for name, text in texts.items()), *(sheet for *_, sheet in planted)])
    evidences = dict(zip(texts, done, strict=False))
    groups = sheet_groups(evidences, folder / "committed")
    failed_clean = [check for check, passed in groups["sheets"].items() if not passed]
    groups["written_calls"] = written_checks(folder / "written_calls")
    caught = form_checks(texts.values()) | answer_checks(folder / "answers")
    results = [(label, present, cause, evidence) for (label, present, cause, _), evidence in zip(planted, done[len(texts) :], strict=True)]
    if RESOLVE in fit:
        run = evidences[RESOLVE].runs["resolved"]
        results += [
            (f"records, {label}", True, cause, evidences[RESOLVE]._replace(runs={"resolved": run._replace(records=change(run.records))}))
            for label, change, cause in RECORD_DEFECTS
        ]
        for label, code, status in (("resolved", 3, 0), ("lock not read", 9, 1)):
            other = evidences[RESOLVE]._replace(runs={label: evidences[RESOLVE].runs[label]._replace(code=code)})
            results.append((f"the exit status {code}", True, f"{label}{LEFT}the exit status is {code} and not {status}", other))
    for label, present, cause, evidence in results:
        failed = [check for check, passed in sheet_checks(evidence).items() if not passed]
        found = present and any(cause in check for check in failed) and not any(cause in check for check in failed_clean)
        caught[f"planted {label}: refused for its cause ({cause})" + ("" if found else f": {failed}")] = found
    written = [str(path) for path in folder.rglob("proof*")]
    caught[f"no planted defect wrote its file{named(written)}"] = not written
    for name in fit:
        unread = Sheet(name, f"{texts[name]}printf 'x\n", tuple(SCENES[name]))
        output = folder / f"unread_{name}"
        failed = failures(report(output / "report", sheet_groups({name: run_sheets(output, [unread])[0]}, output / "checks")))
        line = f"sheets: {name}: every line fits a listed form: line {unread.text.count('\n')} fits no form: printf 'x"
        caught[f"an unclosed quote in {name} is the one failure of a written report{named(failed) if failed != [line] else ''}"] = (
            failed == [line] and (output / "report/report.json").is_file()
        )
    return groups, caught


WRAPPER = owner_commands.ROOT / "scripts" / "infrastructure" / "terraform.sh"
# The .env spellings the project's dotenv parser accepts for the two settings that the code checkout reads. The other required keys follow in every variant.
DOTENV_VARIANTS = {
    "unquoted": ("AWS_REGION=us-west-2", "AWS_PROFILE=example_project_dev"),
    "double quoted": ('AWS_REGION="us-west-2"', 'AWS_PROFILE="example_project_dev"'),
    "single quoted": ("AWS_REGION='us-west-2'", "AWS_PROFILE='example_project_dev'"),
    "an export prefix, spaces around the equals sign and a comment": (
        "export AWS_REGION = us-west-2  # the region",
        "export AWS_PROFILE = example_project_dev",
    ),
}
DOTENV_REST = (f"AWS_ACCOUNT_ID={owner_commands.ACCOUNT}", "PROJECT_NAME=example_project", "ENVIRONMENT=dev", "S3_BUCKET=example-project-data-dev")


def alert_email_checks() -> dict[str, bool]:
    """The alert email scripts agree with the stacks they act on: the alerts root declares the subscription for the alerts and budget topics and the
    platform stack declares none. The behavior of every script is checked by running it (alert_email_block_cases). The steps come in file name order."""
    root = "".join(path.read_text() for path in (ROOT / "infra/alerts").glob("*.tf"))
    platform = "".join(path.read_text() for path in (ROOT / "infra/platform").glob("*.tf"))
    bootstrap = sorted(name for name in ALERT_FILES if name.startswith(ALERT))
    teardown = sorted(name for name in ALERT_FILES if name.startswith(TEARDOWN))
    numbers = [int(number) for name in bootstrap for number in re.findall(r"step (\d+) of 11", script_text(name))]
    tear_numbers = [int(number) for name in teardown for number in re.findall(r"step (\d+) of 4", script_text(name))]
    calls = [alert_email_block_cases.helper_call(script_text(name)) or "" for name in (*bootstrap, *teardown)]
    order = [call.removeprefix(alert_email_block_cases.HELPER_CALL).strip() for call in calls]
    return {
        "the alerts root declares the subscription for the alerts and budget topics": 'resource "aws_sns_topic_subscription" "email"' in root
        and "alerts = var.alerts_topic_arn" in root
        and "budget = local.budget_topic_arn" in root,
        "the platform stack declares no subscription": "aws_sns_topic_subscription" not in platform,
        f"the bootstrap scripts are the steps 2 to 9 and 11 in the order of their file names ({numbers})": numbers == [*range(2, 10), 11],
        f"the teardown scripts are the steps 1 to 4 in the order of their file names ({tear_numbers})": tear_numbers == [1, 2, 3, 4],
        f"the helper calls come in the order of the procedures ({order})": order
        == [
            'policy-plan --admin-profile "${ADMIN_PROFILE:-}"',
            'policy-apply --admin-profile "${ADMIN_PROFILE:-}"',
            "plan platform",
            "apply platform",
            "topics",
            "prepare",
            "plan alerts",
            "apply alerts",
            "subscriptions --expect confirmed",
            "state",
            "plan alerts --destroy",
            "apply alerts --destroy",
            "subscriptions --expect none",
        ],
        "the administrator profile is named by the SNS policy steps only": [name for name in ALERT_FILES if "ADMIN_PROFILE" in script_text(name)]
        == ["alert_email_bootstrap_02_policy_plan.sh", "alert_email_bootstrap_03_policy_apply.sh"],
    }


def printed_resolve_hint(folder: Path) -> str:
    """What the real wrapper prints after a failed services apply: its ``resolve_hint`` function, taken from terraform.sh and run with a synthetic token."""
    found = re.search(r"^  resolve_hint\(\) \{\n.*?^  \}\n", WRAPPER.read_text(encoding="utf-8"), re.S | re.M)
    work = folder / "resolve_hint"
    work.mkdir(parents=True, exist_ok=True)
    if found is None:
        return ""
    script = f"python_bin=.venv/bin/python\ntoken='example-host:4242:20261112T000000Z:0123abcd'\n{found.group(0)}resolve_hint\n"
    (work / "block.sh").write_text(script, encoding="utf-8")
    result = run_command("bash", ["block.sh"], cwd=work, timeout=30)
    return result.stderr if (result.returncode, result.stdout) == (0, "") else ""


def recovery_checks(code: str, resolve: str, runs: Runs, folder: Path) -> dict[str, bool]:
    """The recovery path of a failed services apply: the owner supplies the statement and the lock token, no printed or written placeholder is needed."""
    tool = [".venv/bin/python", "-m", "scripts.infrastructure.services_apply"]
    calls = [words for words in runs["resolved"].calls if words[:3] == tool]
    placeholders = sorted(set(re.findall(r"<[A-Za-z][A-Za-z0-9_ ]*>", code + resolve)))
    printed = printed_resolve_hint(folder)
    return {
        "the recovery script passes the typed statement and the typed lock token to resolve, each as one word": calls[1:]
        == [[*tool, "resolve", "--statement", RESOLVE_STATEMENT, "--token", HELD_LOCK]],
        "the recovery script reads the status of the apply lock before it resolves it": calls[:1] == [[*tool, "status"]],
        "the code checkout names the recovery script and does not send the owner to the command that the failure prints": RESOLVE in code
        and "exactly as the failure printed" not in code
        and "as the failure prints" not in code,
        "no angle-bracket placeholder, lower case included, remains in the code scripts"
        + (f": {', '.join(placeholders)}" if placeholders else ""): not placeholders,
        "the wrapper's failure output still prints a placeholder statement, the hazard that the recovery script avoids": re.search(
            r"--statement '<[^>]+>'", printed
        )
        is not None,
    }


def dotenv_checks(folder: Path) -> dict[str, bool]:
    """The real setting command prints, for each .env spelling, what its stand-in answers. It runs with the module and the argument of the three written calls
    of the code checkout that read a setting, without a shell and without a text of the script."""
    settings = {"aws_profile": PROFILE, "aws_region": REGION, "project_name": PROJECT}
    written = [entry for entry in TRANSCRIPTS[CODE] if ".project_setting " in entry[0]]
    stand_ins = [(f"{MODULE}.project_setting {key}", f"echo {value}") for key, value in settings.items()]
    checks = {
        "the written calls of the code checkout that read a setting are the profile, the region and the project name, each with its answer": written
        == stand_ins
    }
    for number, (label, (region, profile)) in enumerate(DOTENV_VARIANTS.items()):
        work = folder / f"dotenv_{number}"
        work.mkdir(parents=True, exist_ok=True)
        (work / ".env").write_text("\n".join([region, profile, *DOTENV_REST]) + "\n", encoding="utf-8")
        environment = owner_commands.environment(work) | {"PYTHONPATH": str(owner_commands.ROOT)}
        for key, value in settings.items():
            result = run_command(
                sys.executable, ["-m", "scripts.infrastructure.project_setting", key], cwd=work, env=environment, timeout=60, keep_newlines=True
            )
            left = (result.returncode, result.stdout, result.stderr)
            checks[f"the real command prints only {value} for {key} and .env with {label} values"] = left == (0, f"{value}\n", "")
    return checks


def command_checks(code_body: str, resolve_body: str, sheet_runs: dict[str, Runs], folder: Path) -> dict[str, bool]:
    """What the finished run of the code checkout handed to its tools, the order of its steps and the recovery script."""
    code_sample = services_code_sample()
    run = sheet_runs[CODE]["present"]
    settings = run.root / SERVICES_FILE
    digest = hashlib.sha256(settings.read_bytes()).hexdigest() if settings.is_file() else ""
    tool = [".venv/bin/python", "-m", "scripts.infrastructure.services_code_inputs"]
    wrapped = [
        "bash",
        "scripts/infrastructure/terraform.sh",
        "--services",
        "--preparation-inputs",
        SERVICES_FILE,
        "--preparation-sha256",
        digest,
    ]
    order = [
        [index for index, words in enumerate(run.calls) if words[: len(start)] == start]
        for start in (tool, ["shasum", "-a", "256", SERVICES_FILE], [*wrapped, "plan"], [*wrapped, "apply"])
    ]
    checks: dict[str, bool] = {
        "the code checkout writes the services file with services_code_inputs from the existing rendered settings, not as hand-written JSON": [
            words[3:] for words in run.calls if words[:3] == tool
        ]
        == [
            [
                *("--existing", "infra/services/deployment.auto.tfvars.json", "--role-file", ROLE_FILE),
                *("--bucket-file", BUCKET_FILE, "--output", SERVICES_FILE),
            ]
        ],
        f"the code checkout writes the services file, binds its complete bytes by digest and uses that digest in the plan and the apply ({order})": [
            len(found) for found in order
        ]
        == [1, 1, 1, 1]
        and order == sorted(order),
        "the code checkout keeps the check that the plan changes at most the one-shot task definition": "must change at most the code one-shot task definition"
        in code_body
        and "a setting was lost" in code_body,
        "the file the tool writes for an installation that runs MLflow keeps that setting and sets the code one-shot role and the bucket": code_sample.get(
            "variables", {}
        ).get("mlflow_enabled")
        is True
        and sorted(code_sample.get("variables", {}))
        == sorted(["code_bucket_name", "code_fetch_task_role_arn", "mlflow_artifact_bucket", "mlflow_enabled", "mlflow_task_role_arn"]),
    }
    policy_apply, services_plan = code_body.find("manage_policies apply --admin-profile"), code_body.find("terraform.sh --services")
    checks["the code checkout applies the project user's policy with the policy manager under the administrator profile before the services apply"] = (
        0 <= policy_apply < services_plan and 'CONFIRM_IAM_POLICIES="apply-${PROJECT_NAME//_/-}-policies"' in code_body and "host_code_fetch_task" in code_body
    )
    steps = [ONE_KIND.sub("", line, count=1) for line in code_body.splitlines()]
    iam_lines = [line for line in steps if line.startswith("bash scripts/infrastructure/terraform.sh --iam")]
    iam_plan, iam_apply = code_body.find("terraform.sh --iam"), code_body.rfind("terraform.sh --iam")
    checks["the code checkout applies the grant bootstrap under the administrator profile before the IAM plan and apply"] = (
        0 <= code_body.find("manage_policies plan --admin-profile") < code_body.find("manage_policies apply --admin-profile") < iam_plan <= iam_apply
    )
    checks["the code checkout plans and applies the IAM stack as the project profile: no wrapper command of it names the administrator"] = len(
        iam_lines
    ) == 2 and all("--admin-profile" not in line for line in iam_lines)
    # The services stack is applied only while the host runs: with no instance the ECS deployment circuit breaker rolls every service back
    # (project guide, Services apply). So in the code checkout every services apply comes after the host start, and the code is staged before it.
    commands = [(index, line.strip()) for index, line in enumerate(code_body.splitlines())]
    services_applies = [index for index, line in commands if line.startswith("bash scripts/infrastructure/terraform.sh --services") and " apply " in line]
    host_starts = [index for index, line in commands if line.startswith(".venv/bin/python -m scripts.infrastructure.host_session start")]
    stagings = [index for index, line in commands if line.startswith(".venv/bin/python -m scripts.lakehouse.code_archive build")]
    checks["the code checkout starts the host before every services apply"] = bool(services_applies and host_starts) and min(host_starts) < min(
        services_applies
    )
    checks["the code checkout stages the code before it starts the host"] = bool(stagings and host_starts) and max(stagings) < min(host_starts)
    checks["the recovery script resolves a failed services apply with the apply lock token"] = (
        "services_apply resolve" in resolve_body and "--token" in resolve_body
    )
    checks.update(pasteable_checks(CODE, code_body, folder))
    checks.update(pasteable_checks(RESOLVE, resolve_body, folder))
    checks.update(recovery_checks(code_body, resolve_body, sheet_runs[RESOLVE], folder))
    checks.update(dotenv_checks(folder))
    wrapper = make_wrapper(Workspace(folder / "workspace"), {})
    for prefix in (ALERT, TEARDOWN):
        checks |= alert_block_checks(prefix, alert_email_block_cases.fences(prefix), folder / prefix, wrapper)
    return checks


ALERT_BLOCKS = {ALERT: 9, TEARDOWN: 4}


def alert_block_checks(prefix: str, blocks: list[str], folder: Path, wrapper: Any) -> dict[str, bool]:
    """Every script of an alert procedure is unwrapped by the frame that ``block_problems`` pins, and its helper call goes through the real parser. A
    script that does not unwrap fails its own check and is never skipped."""
    checks = {f"{prefix}: {len(blocks)} scripts were found, {ALERT_BLOCKS[prefix]} expected": len(blocks) == ALERT_BLOCKS[prefix]}
    folder.mkdir(parents=True, exist_ok=True)
    for number, block in enumerate(blocks, 1):
        call = alert_email_block_cases.helper_call(block)
        if call is None:
            checks[f"{prefix}: script {number} unwraps: {alert_email_block_cases.block_problems(block)}"] = False
            continue
        found = owner_commands.check_words(shlex.split(call), folder, wrapper)
        checks[f"{prefix}: script {number} parses: {call[:110]}" + (f" -> {found[0][:150]}" if found else "")] = not found
    return checks


ALERT_MUTANTS = (
    ("a mistyped strict option in the frame", "set -euo pipefail", "set -euo pipefial"),
    ("a mistyped step of the helper call", "alert_email topics", "alert_email topicz"),
    ("a second command after a redirect and a semicolon", "alert_email topics", "alert_email topics > /dev/stdout; printf x > marker"),
    ("a second command after a redirect and &&", "alert_email topics", "alert_email topics > /dev/stdout && printf x > marker"),
    ("a second command after a redirect and a pipe", "alert_email topics", "alert_email topics > /dev/stdout | cat"),
    ("a command substitution in a redirect", "alert_email topics", "alert_email topics > $(printf x)"),
    ("a backtick substitution in a redirect", "alert_email topics", "alert_email topics > `printf x`"),
)


def alert_mutant_checks(folder: Path) -> dict[str, bool]:
    """Each planted typo in one alert script must fail exactly the check of that script, and the unplanted scripts must fail none."""
    wrapper = make_wrapper(Workspace(folder / "alert_mutant_workspace"), {})
    blocks = alert_email_block_cases.fences(ALERT)
    clean = [name for name, ok in alert_block_checks(ALERT, blocks, folder / "alert_mutant_clean", wrapper).items() if not ok]
    checks = {"the unplanted alert scripts fail no check": not clean}
    for label, old, new in ALERT_MUTANTS:
        number = next((index for index, block in enumerate(blocks, 1) if old in block), 0)
        mutated = [block.replace(old, new, 1) if index == number else block for index, block in enumerate(blocks, 1)]
        failed = [name for name, ok in alert_block_checks(ALERT, mutated, folder / "alert_mutant", wrapper).items() if not ok]
        checks[f"alert mutant {label} fails only script {number}"] = number > 0 and len(failed) == 1 and failed[0].startswith(f"{ALERT}: script {number} ")
    return checks


def recorded_command(call: str) -> list[str]:
    """The exact words of a call that a stand-in of the alert, swap or ECR scripts recorded with ``shlex.join``, with the program that the script named."""
    tool, *rest = shlex.split(call)
    return [*{"wrapper": ["bash", "scripts/infrastructure/terraform.sh"], "python": [".venv/bin/python"]}.get(tool, [tool]), *rest]


def alert_call_checks(calls: list[str], folder: Path) -> dict[str, bool]:
    """Every distinct command that the alert blocks ran against the stand-ins goes through the real parser of its program, as the printed lines did before."""
    wrapper = make_wrapper(Workspace(folder / "alert_workspace"), {})
    (folder / "alert_record").mkdir(parents=True, exist_ok=True)
    lines = sorted({line for line in calls})
    checks: dict[str, bool] = {"the alert blocks ran commands against the stand-ins": len(lines) >= 20}
    for line in lines:
        words = recorded_command(line)
        problems = owner_commands.check_words(words, folder, wrapper)
        label = re.sub(r"/\S+\.tfplan", "<saved plan>", shlex.join(words))
        checks[f"the real parser accepts the alert block command: {label[:110]}"] = not problems
    return checks


def sequence_checks(runs: Runs) -> dict[str, bool]:
    """The code checkout as a whole, against stand-ins: it stops before the code is staged or the host started while the training image has no recorded
    digest, while ECR lacks the recorded digest and while ECR cannot be asked (an error or a time limit). Once ECR holds it the run goes on through the
    code stage, the host start and the services apply in order."""

    def position(calls: list[str], *needles: str) -> int:
        return next((index for index, call in enumerate(calls) if all(needle in call for needle in needles)), -1)

    checks: dict[str, bool] = {}
    for mode in ("unrecorded", "missing", "failed", "timeout"):
        calls = runs[mode].lines
        checks[f"the {mode} run asks the image tool for the training digest"] = position(calls, "push_images", "require", "--only training") >= 0
        checks[f"the {mode} run stages no code, starts no host and applies no services stack"] = all(
            position(calls, word) < 0 for word in ("code_archive", "aws s3 cp", "host_session", "terraform.sh --services")
        )
        if mode != "unrecorded":
            checks[f"the {mode} run asks ECR for the training digest before it stops"] = (
                position(calls, "image_digest_check", "--only training", "--profile") >= 0
            )
    calls = runs["present"].lines
    checks["one storage key lookup serves both policy commands and the uploads"] = sum("output -raw data_key_arn" in call for call in calls) == 1
    order = [
        position(calls, "manage_policies", "apply"),
        position(calls, "terraform.sh --iam", "apply"),
        position(calls, "push_images", "require"),
        position(calls, "image_digest_check"),
        position(calls, "code_archive", "build"),
        position(calls, "aws s3 cp", "code.tar.gz"),
        position(calls, "host_session", "start"),
        position(calls, "terraform.sh --services", "plan"),
        position(calls, "terraform.sh --services", "apply"),
    ]
    checks[
        f"the finished run goes through the grant bootstrap, the IAM apply, the checks, the code stage, the host start and the services in order ({order})"
    ] = all(index >= 0 for index in order) and order == sorted(order)
    return checks


def first_start_checks(folder: Path, text: str) -> dict[str, bool]:
    """The first start as a person repeats it: the real script and the real host session command, on the AWS stand-in of ``host_session_entry_cases``. One
    new account stays from the first command to the last: its host, tasks, databases, backup folder and objects (``host_session_new_account_stand_in``)."""
    checks: dict[str, bool] = {}
    session = f"{MODULE}.host_session "
    account = folder / "account"

    def play(label: str, faults: tuple[str, ...] = (), stop_at: str = "") -> tuple[SheetRun, dict[str, Any]]:
        work = folder / label.replace(" ", "_")
        (work / "scene").mkdir(parents=True)
        variables = host_session_entry_cases.entry_variables(work, faults=faults, host_on=False, first_start=True, folder=account)
        exports = "".join(f"export {name}={shlex.quote(value)}\n" for name, value in (variables | {"PATH": os.environ["PATH"]}).items())
        command = f"{exports}cd {shlex.quote(str(ROOT))} && exec {shlex.quote(sys.executable)} -m scripts.infrastructure.host_session"
        written = [
            (call, f"{command} {call.removeprefix(session)}" if call.startswith(session) else "exit 1" if stop_at and stop_at in call else answer)
            for call, answer in TRANSCRIPTS[FIRST_START]
        ]
        run = scene_run((work / "scene").resolve(), Sheet(CODE, text, ()), first_start("", {}), written)
        return run, host_session_entry_cases.end_state(work)

    def stopped(dumps: list[int], words: str) -> bool:
        """The named stop ends in success with the host off and no running task, the dump script ended as written and the stop says so."""
        finished, state = host_session_entry_cases.entry("stop", host_on=False, first_start=True, folder=account)
        off = host_session_entry_cases.host_is_off(state) and state.get("running") == []
        return finished.returncode == 0 and off and state.get("dumps") == dumps and words in finished.stdout

    def refused(run: SheetRun, state: dict[str, Any]) -> bool:
        """The check found the host on: nothing was staged, nothing was changed and the next command is named."""
        staged = any("code_archive" in call or call.startswith("aws ") for call in run.lines)
        return (
            run.code == 1
            and not staged
            and state.get("writes") == []
            and host_session_entry_cases.host_is_on(state)
            and b"run bash scripts/host.sh stop and then scripts/infrastructure/owner/code_checkout.sh --first-start again" in run.errors
        )

    def finished(run: SheetRun, state: dict[str, Any]) -> bool:
        """The code and the services are in place, the host is on, no reload was tried and the way to the catalog is named."""
        in_place = all(words in run.output for words in (b"code_verified", b"services_stable", b"catalog_absent", b"host.sh bootstrap --again"))
        return run.code == 0 and run.errors == b"" and in_place and state.get("reloads") == 0 and host_session_entry_cases.host_is_on(state)

    run, state = play("a stop after the staging", stop_at="cat /tmp/code_")
    checks["a stop after the staging leaves the host off and starts nothing"] = (
        run.code == 1
        and sum(call.startswith("aws s3 cp") for call in run.lines) == 2
        and state.get("writes") == []
        and host_session_entry_cases.host_is_off(state)
    )
    run, state = play("a stop during the start", faults=("exit_code:host_prepare=1",))
    checks["the same command then stages the code and requests the host, and a start that fails keeps the host on and fails the command"] = (
        run.code == 1
        and state.get("writes", [])[:1] == ["set-desired-capacity"]
        and host_session_entry_cases.host_is_on(state)
        and b"host_kept_on" in run.output
    )
    checks["the same command on the host that a failed start left on changes nothing and names the stop"] = refused(*play("again on a host that is on"))
    checks["the named stop turns that host off without a dump, because no database runs"] = stopped([], "final_backup_skipped: ")
    checks["the same command then finishes the first start and names the way to the catalog"] = finished(*play("again after the stop"))
    checks["the same command after a finished start changes nothing and names the stop"] = refused(*play("again after the finish"))
    checks["the stop ends in success although the dump script refuses the catalog database, which has no table"] = stopped([1], "final_backup_failed: ")
    checks["the same command finishes again after a finished start and a stop"] = finished(*play("again after a finished start and a stop"))
    return checks


def step_mutant_checks(code_body: str) -> dict[str, bool]:
    """A script without one of its steps fails its own check instead of passing with fewer steps."""
    without_step = re.sub(r"(?ms)^# Step 3:.*?(?=^# Step 4:)", "", code_body)
    return {"a code checkout without its step 3 fails the structure check": step_numbers(without_step) != list(CODE_STEPS)}


STATE_ORDER = (
    "state_migration check",
    "state_migration plan --phase before",
    'confirm "',
    "state_migration migrate",
    "state_migration plan --phase after",
    "state_migration verify",
)


def state_order(body: str) -> bool:
    """The state move runs its steps in the safe order: check (read only), plan before, typed confirmation, move, plan after, verification."""
    positions = [body.find(marker) for marker in STATE_ORDER]
    return all(position >= 0 for position in positions) and positions == sorted(positions)


def prefix_shape_checked(body: str) -> bool:
    """The prefix sheet reads the saved plan's JSON before its typed confirmation and names exactly the two approved updates in place."""
    return (
        0 <= body.find("state_migration approve-plan --stack storage --plan") < body.find('confirm "')
        and body.count("--update ") == 2
        and "--update aws_s3_bucket_lifecycle_configuration.data" in body
        and "--update aws_s3_bucket_policy.tls" in body
    )


def prefix_sheet_checks(runs: Runs) -> dict[str, bool]:
    """The prefix sheet as a whole: a saved plan that the shape check rejects never reaches the question or the apply, an approved one needs the typed words
    that name its SHA-256, and a plan file that changes after the check is not applied."""

    def applied(run: SheetRun) -> list[list[str]]:
        return [words for words in run.calls if words[:1] == ["bash"] and "apply" in words]

    def approvals(run: SheetRun) -> list[list[str]]:
        return [words for words in run.calls if "approve-plan" in words]

    def kinds(run: SheetRun) -> list[str]:
        """The shape check, the apply and the live check in the order of the run."""
        found = ((words, ["approve"] * ("approve-plan" in words) + ["apply"] * (words in applied(run)) + ["check"] * ("check" in words)) for words in run.calls)
        return [kind for _, names in found for kind in names]

    checks = {
        "a rejected saved plan never reaches the apply": kinds(runs["rejected"]) == ["approve"],
        "the bare word apply does not confirm a saved plan": kinds(runs["bare word"]) == ["approve"],
        "a saved plan file that changes after its check is not applied": kinds(runs["changed"]) == ["approve"],
        "a saved plan without a printed SHA-256 is not applied": kinds(runs["no digest"]) == ["approve"],
        "the prefix sheet gives the approved administrator to the shape check, so a pending record can recover a partial apply": [
            words[words.index("--state-admin") :][1:2] for words in approvals(runs["approved"]) if "--state-admin" in words
        ]
        == [[f"role/{ADMIN}"]],
    }
    for label in ("approved", "one left", "nothing left"):
        checks[f"a prefix sheet with a plan that is {label} applies it once, after the shape check, and reads the live bucket last"] = kinds(runs[label]) == [
            "approve",
            "apply",
            "check",
        ]
    return checks


def move_sheet_checks(runs: Runs) -> dict[str, bool]:
    """A move sheet whose migrate step ends in a failed restore runs no later step."""
    failed = runs["restore failed"]
    return {
        "a move sheet whose restore failed runs no plan after and no verification": not any(
            "plan --phase after" in call or "state_migration verify" in call for call in failed.lines
        ),
    }


def state_sheet_checks(texts: dict[str, str], sheet_runs: dict[str, Runs], folder: Path) -> dict[str, bool]:
    """The two sheets of the Terraform state move, the prefix sheet with its recovery administrator and the move sheet of the project-profile IAM migration
    and of every other stack: each parses as delivered, the steps come in the safe order, no stack is moved with an administrator profile and no sheet applies
    or moves anything before its typed confirmation."""
    bodies = {name: texts[name] for name in STATE_FILES}
    checks: dict[str, bool] = {}
    for name, body in bodies.items():
        (folder / f"state_{name}").mkdir(parents=True, exist_ok=True)
        checks.update(pasteable_checks(name, body, folder / f"state_{name}"))
        checks[f"{name}: its steps are numbered from 0 in order"] = step_numbers(body) == list(range(len(step_numbers(body)))) and len(step_numbers(body)) >= 4
    prefix, project = bodies[STATE_PREFIX], bodies[STATE_PROJECT]
    checks["the prefix sheet applies the saved plan only after its typed confirmation and checks the live bucket last"] = (
        prefix.find('confirm "') < prefix.find(f"{PREFIX_WRAPPER} apply") < prefix.find("state_migration check --stack storage")
    )
    checks[
        "the prefix sheet plans and applies with the same --before-data-key and --state-admin options, so the plan holds no key and is compared with both"
    ] = prefix.count(PREFIX_WRAPPER) == prefix.count("terraform.sh --") == 2
    checks["the prefix sheet reads the saved plan's shape before its typed confirmation and names exactly the two approved updates"] = prefix_shape_checked(
        prefix
    )
    checks["the prefix sheet plans without color codes, so its change lines are readable"] = "plan -no-color -out" in prefix
    checks["the project sheet runs the steps in the safe order"] = state_order(project)
    checks["the project sheet never names the administrator profile in a command"] = "--admin-profile" not in project
    checks["the project sheet also moves the iam stack"] = "storage, iam, jobs, platform, services or alerts" in project
    checks["the project sheet moves nothing before its confirmation and refuses a second typed word"] = (
        project.find('confirm "') < project.find("state_migration migrate") and '[ "$CONFIRMATION" = migrate ]' in project
    )
    checks["both sheets point to the rollback note"] = all("docs/terraform_state_migration.md" in body for body in (project, prefix))
    mutants = {
        "a move sheet that migrates before its plan": project.replace("state_migration plan --phase before", "state_migration plan --phase after", 1),
        "a move sheet without its verification": project.replace("state_migration verify", "state_migration check", 1),
    }
    for label, body in mutants.items():
        checks[f"{label} fails the order check"] = not state_order(body)
    checks["a prefix sheet that never reads the saved plan's shape fails the shape check"] = not prefix_shape_checked(
        prefix.replace("state_migration approve-plan", "state_migration check", 1)
    )
    checks.update(prefix_sheet_checks(sheet_runs[STATE_PREFIX]))
    checks.update(move_sheet_checks(sheet_runs[STATE_PROJECT]))
    return checks


def option_parser(folder: Path) -> Any:
    """The committed wrapper with an inert renderer and Terraform: its own option parsing accepts or refuses the arguments, and nothing is rendered."""
    script = folder / "scripts/infrastructure/terraform.sh"
    script.parent.mkdir(parents=True, exist_ok=True)
    script.write_bytes(WRAPPER.read_bytes())
    (folder / "bin").mkdir(exist_ok=True)
    for name in ("python", "terraform"):
        (folder / "bin" / name).write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        (folder / "bin" / name).chmod(0o755)
    environment = {"PATH": f"{folder / 'bin'}:/usr/bin:/bin", "PYTHON_BIN": str(folder / "bin/python")}

    def run(arguments: list[str]) -> tuple[int, str]:
        (folder / "call_wrapper.sh").write_text(f"exec bash {shlex.join(['scripts/infrastructure/terraform.sh', *arguments])}\n", encoding="utf-8")
        result = run_command("bash", ["call_wrapper.sh"], cwd=folder, env=environment, timeout=60)
        return result.returncode, result.stderr + result.stdout

    return run


def unprefixed_wrapper_calls(text: str) -> list[str]:
    """The command lines that name the wrapper, which has no execute bit, without ``bash`` before it."""
    lines = [line.strip() for line in text.splitlines() if not line.lstrip().startswith("#")]
    return [line for line in lines if line.count("scripts/infrastructure/terraform.sh") != line.count("bash scripts/infrastructure/terraform.sh")]


def volume_swap_checks(folder: Path) -> dict[str, bool]:
    """The swap of the host data volume and its rollback: each script as delivered and the single cases."""
    checks: dict[str, bool] = {}
    for name in VOLUME_FILES:
        text = script_text(name)
        (folder / name).mkdir(parents=True, exist_ok=True)
        checks.update(pasteable_checks(name, text, folder / name))
        checks[f"{name}: its steps are numbered from 0 in order"] = step_numbers(text) == list(range(9))
        bare = unprefixed_wrapper_calls(text)
        checks[f"{name}: every wrapper call starts with bash ({bare})"] = text.count("bash scripts/infrastructure/terraform.sh") >= 2 and not bare
        planted = unprefixed_wrapper_calls(text.replace("bash scripts/infrastructure/terraform.sh", "scripts/infrastructure/terraform.sh", 1))
        checks[f"{name}: a wrapper call without bash is found"] = len(planted) == 1
        checks[f"{name}: it prints the deletion of a volume or a snapshot and never runs one"] = not re.search(r"(?m)^\s*aws ec2 delete-", text)
    results, calls = data_volume_swap_cases.cases()
    return checks | results | swap_call_checks(calls, folder)


def generated_swap_checks(folder: Path) -> dict[str, bool]:
    """Both swap scripts stopped at every step and run on under every wrong search answer, state attribute and volume."""
    results, calls = data_volume_swap_cases.generated()
    return results | swap_call_checks(calls, folder)


def swap_call_checks(calls: list[str], folder: Path) -> dict[str, bool]:
    """Every command that the swap scripts ran, given to its real parser."""
    checks: dict[str, bool] = {}
    wrapper = option_parser(folder / "option_parser")
    (folder / "calls").mkdir(parents=True, exist_ok=True)
    checks[f"the swap scripts ran commands against the stand-ins ({len(calls)})"] = len(calls) >= 25
    for line in calls:
        words = recorded_command(line)
        problems = owner_commands.check_words(words, folder / "calls", wrapper)
        label = re.sub(r"/\S+\.tfplan", "<saved plan>", shlex.join(words))
        checks[f"the real parser accepts the swap command: {label[:140]}" + (f" -> {problems[0][:150]}" if problems else "")] = not problems
    mistyped = owner_commands.check_words(recorded_command("wrapper --platform --data-key-services volumes plan"), folder / "calls", wrapper)
    checks["the wrapper's own option parsing refuses a mistyped option"] = bool(mistyped)
    return checks


def ecr_recreate_checks(folder: Path) -> dict[str, bool]:
    """The move of the ECR repositories and its way back: each script as delivered and both run whole."""
    checks: dict[str, bool] = {}
    folder.mkdir(parents=True, exist_ok=True)
    for name, steps, wrapped in ((ecr_recreate_cases.SCRIPT, 10, 8), (ecr_recreate_cases.ROLLBACK, 11, 6)):
        text = script_text(name)
        checks.update(pasteable_checks(name, text, folder))
        checks[f"{name}: its steps are numbered from 0 in order"] = step_numbers(text) == list(range(steps))
        bare = unprefixed_wrapper_calls(text)
        checks[f"{name}: every wrapper call starts with bash ({bare})"] = text.count("bash scripts/infrastructure/terraform.sh") >= wrapped and not bare
        checks[f"{name}: it holds no deletion of its own"] = not re.search(r"(?m)^\s*aws (ecr (delete|batch-delete)|ssm delete)-", text)
    return checks | ecr_scene_checks(folder, ecr_recreate_cases.WHOLE)


def ecr_stop_checks(folder: Path) -> dict[str, bool]:
    """Both ECR scripts run on from the state after every single change, over the six images that cover each kind of the image list."""
    return ecr_recreate_cases.group_kinds() | ecr_scene_checks(folder, ecr_recreate_cases.GROUPED)


def ecr_scene_checks(folder: Path, scenes: dict[str, ecr_recreate_cases.Scene]) -> dict[str, bool]:
    """The checks of the named scenes, and every AWS, Terraform, wrapper and Python command that they ran given to its real parser."""
    checks, calls = ecr_recreate_cases.cases(scenes)
    (folder / "calls").mkdir(parents=True, exist_ok=True)
    checks[f"the ECR scripts ran commands against the stand-ins ({len(calls)})"] = len(calls) >= 80
    wrapper = option_parser(folder / "option_parser")
    for line in calls:
        words = recorded_command(line)
        if words[0] == "docker":
            continue
        problems = owner_commands.check_words(words, folder / "calls", wrapper)
        checks[f"the real parser accepts the ECR command: {shlex.join(words)[:200]}" + (f" -> {problems[0][:150]}" if problems else "")] = not problems
    return checks


def script_results(folder: Path) -> dict[str, dict[str, bool]]:
    """The owner scripts without the disk move and the image repository move."""
    code = script_text(CODE)
    block_checks, block_calls = alert_email_block_cases.cases()
    groups, planted = linear_sheets(folder / "sheets")
    return groups | {
        "structure": structure_checks(code) | step_mutant_checks(code),
        "first_start": first_start_checks(folder / "first_start", code),
        "alert_email": alert_email_checks(),
        "alert_blocks": block_checks | alert_call_checks(block_calls, folder) | alert_email_block_cases.mutant_checks(),
        "mutants": planted | alert_mutant_checks(folder),
        "state_readers": state_reader_cases.run(),
    }


def disk_move_results(folder: Path) -> dict[str, dict[str, bool]]:
    """The disk move and its way back: the single cases, the planted defects and every stop under every wrong answer."""
    return {
        "volume_swap": volume_swap_checks(folder / "volume_swap") | data_volume_swap_cases.mutant_checks(),
        "volume_swap_generated": generated_swap_checks(folder / "volume_swap_generated"),
    }


def image_move_results(folder: Path) -> dict[str, dict[str, bool]]:
    """The image repository move and its way back: whole runs over the image list and the planted defects."""
    return {"ecr_recreate": ecr_recreate_checks(folder / "ecr_recreate") | ecr_recreate_cases.mutant_checks()}


def image_stop_results(folder: Path) -> dict[str, dict[str, bool]]:
    """Both image scripts from the state after every single change and after every failed read."""
    return {"ecr_recreate_stops": ecr_stop_checks(folder / "ecr_recreate_stops")}


# Each hosted job runs one part. "all" runs every check once.
PARTS = {"scripts": script_results, "disk_move": disk_move_results, "image_move": image_move_results, "image_stops": image_stop_results}


def report(output: Path, results: dict[str, dict[str, bool]]) -> dict[str, dict[str, bool]]:
    """Write the results. A group that ran no check fails."""
    results = {group: checks or {"ran no check": False} for group, checks in results.items()}
    output.mkdir(parents=True)
    (output / "report.json").write_text(json.dumps(results, indent=2, sort_keys=True) + "\n")
    return results


def failures(results: dict[str, dict[str, bool]]) -> list[str]:
    return [f"{group}: {name}" for group, checks in results.items() for name, ok in checks.items() if not ok]


def run(output: Path, part: str = "all") -> dict[str, dict[str, bool]]:
    with tempfile.TemporaryDirectory(prefix="owner_scripts_") as folder:
        results: dict[str, dict[str, bool]] = {}
        for name in PARTS if part == "all" else [part]:
            results |= PARTS[name](Path(folder)) or {name: {}}
    return report(output, results or {part: {}})


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--out", type=Path, required=True, help="a new folder for the report")
    parser.add_argument("--part", action=Once, choices=[*PARTS, "all"], default="all", help="the checks of one hosted job or every check")
    arguments = parser.parse_args()
    results = run(arguments.out, arguments.part)
    failed = failures(results)
    total = sum(len(checks) for checks in results.values())
    for line in failed:
        sys.stdout.write(f"FAIL {line}\n")
    sys.stdout.write(f"owner scripts E2E: {total - len(failed)} of {total} checks passed\n")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
