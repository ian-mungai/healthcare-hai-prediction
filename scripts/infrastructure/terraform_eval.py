"""Ask Terraform what a stack contains, so no script reads Terraform source.

Terraform is the only evaluator of its own language: a script that lexes HCL, decodes its escapes or follows its expressions drifts from what Terraform
evaluates. This module starts Terraform on a folder that it has initialized and returns what Terraform reports as data: the addresses of the resources of
the plan graph (``terraform graph -type=plan``, with module resources expanded), the plan that ``terraform test -json -verbose`` prints for a test file and the
value of an expression (``terraform console``). Nothing calls AWS: the plan tests use a mock provider, the graph and the console read no resource, and the
environment passed on drops every AWS credential setting.

``initialize`` runs ``terraform init -backend=false`` and checks the committed lock file (``-lockfile=readonly``) when the folder has one. It passes no plugin
option: a run without network sets ``TF_CLI_ARGS_init=-plugin-dir=<providers folder>`` and a hosted run sets ``TF_PLUGIN_CACHE_DIR``, Terraform's own settings.
"""

from __future__ import annotations

import functools
import json
import os
import re
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from scripts.infrastructure.policy_workspace import process_workspace, temporary_workspace
from scripts.process import ProcessGroupSurvived, TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
INIT_SECONDS = 600.0
GRAPH_SECONDS = 180.0
CONSOLE_SECONDS = 180.0
TEST_SECONDS = 900.0
SKIPPED_FOLDERS = (".terraform", "backend.tf", "*.tfstate*", "*.tfplan", "*.tfvars", "*.tfvars.json", "__pycache__")
# The files that a stack or its plan tests read above their own folder (scripts/ci/groups/terraform_checks.sh copies the same list for the CI stacks).
FILES_READ_ABOVE_STACKS = (
    "infra/kms_key_roles.json",
    "config/aws/iam_preparation.json",
    "config/iam/activation_cases.json",
    "config/lakehouse/bronze_tables.json",
    "config/lakehouse/bronze_leaving_scope.json",
    "config/lakehouse/raw_read_collections.json",
    "config/lakehouse/aws_bronze_grants.json",
    "config/lakehouse/athena_mirror.json",
    "config/lakehouse/person_policies.json",
    "config/orchestration/ecs_broker_jobs.json",
    "config/orchestration/ecs_launch.json",
    "config/orchestration/direct_jobs.json",
    "config/orchestration/host_jobs.json",
    "config/metadata/ingestion/dbt.json",
    "config/metadata/ingestion/glue.json",
    "data_contracts/lakehouse/gold_contract.json",
    "data_contracts/lakehouse/silver_publish.json",
    "data_contracts/lakehouse/features_publish.json",
    "tests/fixtures/iam_boundary_names.json",
    "tests/fixtures/iam_role_families.json",
)
DIAGNOSTIC_LINES = 12
GRAPH_NODE = re.compile(r'\[label = "([^"]+)", shape = "box"\]')
NODE_LINE = re.compile(r'^\s*"\[root\] ([^"]+)" \[(.*)\]\s*$', re.MULTILINE)
NODE_LABEL = re.compile(r'label = "([^"]*)", shape = "(\w+)"')
# The refusals that a stack makes of its inputs. Their detail is the error message the configuration writes, so a refusal may show it; any other error's
# detail is Terraform's own text and may quote a value, so a refusal shows only its summary and location.
REFUSAL_SUMMARIES = ("Invalid value for variable", "Resource precondition failed", "Module output value precondition failed", "Check block assertion failed")
# The test file that plans the inputs of a failed console call on a mock provider, so Terraform reports its errors as structured diagnostics: the console
# prints them only as text. The two data sources hold the values that the plan of the IAM stack reads from them.
REFUSAL_TEST = """mock_provider "aws" {
  override_during = plan

  mock_data "aws_ssm_parameter" {
    defaults = {
      insecure_value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_ec2_instance_type_offerings" {
    defaults = {
      locations = ["us-west-2a", "us-west-2b", "us-west-2c"]
    }
  }
}

run "inputs" {
  command = plan
}
"""


class TerraformError(RuntimeError):
    """Terraform did not run, ran past its deadline or reported an error."""


def environment() -> dict[str, str]:
    """The caller's environment without any AWS credential setting, and with Terraform's prompts and update checks off."""
    kept = {key: value for key, value in os.environ.items() if not key.startswith("AWS_")}
    return {
        **kept,
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_EC2_METADATA_DISABLED": "true",
        "TF_IN_AUTOMATION": "1",
        "TF_INPUT": "0",
        "CHECKPOINT_DISABLE": "1",
    }


def terraform(directory: Path, arguments: Sequence[str], *, seconds: float, stdin: str | None = None) -> tuple[int, str, str]:
    """Run ``terraform -chdir=<directory> <arguments>`` and return its exit status, output and error text."""
    try:
        result = run_command(
            "terraform", [f"-chdir={directory}", *arguments], cwd=directory, env=environment(), timeout=seconds, input_text=stdin, errors="replace"
        )
    except ProcessGroupSurvived:
        raise
    except TimeoutExpired:
        raise TerraformError(f"terraform {arguments[0]} in {directory.name} did not end within {seconds:.0f} seconds") from None
    except OSError as error:
        raise TerraformError(f"terraform cannot start: {error}") from None
    return result.returncode, result.stdout, result.stderr


def first_lines(text: str, count: int = DIAGNOSTIC_LINES) -> str:
    """The first lines of Terraform's error text, without color codes and box characters, on one line."""
    plain = re.sub(r"\x1b\[[0-9;]*m", "", text)
    lines = [line.strip(" │╷╵") for line in plain.splitlines()]
    return " ".join(line for line in lines if line)[: 80 * count]


def write_inputs(path: Path, variables: Mapping[str, Any]) -> dict[int, str]:
    """Write ``variables`` as a JSON variable file with one input on each line, and return the name of the input on each line."""
    entries = [f"{json.dumps(name)}: {json.dumps(value)}" for name, value in variables.items()]
    path.write_text("{\n" + ",\n".join(entries) + "\n}\n", encoding="utf-8")
    return {line: name for line, name in enumerate(variables, start=2)}


def diagnostic_refusal(diagnostic: Mapping[str, Any], inputs: Path, lines: Mapping[int, str]) -> str:
    """One error, from its structured fields alone: its summary, the input or the configuration line it points at, and, for a refusal that the
    configuration writes, its detail. No value of an input is read from Terraform's text."""
    summary = str(diagnostic.get("summary") or "error")
    where = diagnostic.get("range")
    where = where if isinstance(where, dict) else {}
    start = where.get("start")
    filename, line = where.get("filename"), start.get("line") if isinstance(start, dict) else None
    if filename == str(inputs) and isinstance(line, int) and line in lines:
        summary += f" (var.{lines[line]})"
    elif isinstance(filename, str) and not Path(filename).is_absolute():
        summary += f" ({filename}:{line})"
    if summary.startswith(REFUSAL_SUMMARIES) and diagnostic.get("detail"):
        summary += f": {' '.join(str(diagnostic['detail']).split())}"
    return summary


def refusal(directory: Path, inputs: Path, lines: Mapping[int, str]) -> str:
    """Why Terraform refuses the inputs in the variable file ``inputs``: the errors of a plan of them on a mock provider, from the structured diagnostics
    of ``terraform test -json``. The test file sits in a scratch folder under the stack's ``.terraform`` folder, which Terraform requires inside the stack."""
    (directory / ".terraform").mkdir(exist_ok=True)
    with temporary_workspace("refusal_", parent=directory / ".terraform") as tests:
        (tests / "inputs.tftest.hcl").write_text(REFUSAL_TEST, encoding="utf-8")
        test_directory = tests.relative_to(directory.resolve())
        _, out, _ = terraform(directory, ["test", "-json", "-no-color", f"-test-directory={test_directory}", f"-var-file={inputs}"], seconds=TEST_SECONDS)
    found = []
    for line in out.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        diagnostic = event.get("diagnostic") if isinstance(event, dict) else None
        if isinstance(diagnostic, dict) and diagnostic.get("severity") == "error":
            found.append(diagnostic_refusal(diagnostic, inputs, lines))
    return " | ".join(dict.fromkeys(found))[: 80 * DIAGNOSTIC_LINES] or "a plan of the same inputs reports no error"


def initialize(directory: Path) -> None:
    """``terraform init`` without a backend, holding the committed lock file when the folder has one."""
    arguments = ["init", "-backend=false", "-input=false", "-no-color"]
    if (directory / ".terraform.lock.hcl").is_file():
        arguments.append("-lockfile=readonly")
    status, out, error = terraform(directory, arguments, seconds=INIT_SECONDS)
    if status != 0:
        raise TerraformError(f"terraform init failed in {directory.name}: {first_lines(error or out)}")


def plan_graph(directory: Path) -> str:
    """The text of ``terraform graph -type=plan`` for a folder."""
    status, out, error = terraform(directory, ["graph", "-type=plan"], seconds=GRAPH_SECONDS)
    if status != 0:
        raise TerraformError(f"terraform graph failed in {directory.name}: {first_lines(error or out)}")
    return out


def graph_addresses(directory: Path) -> list[str]:
    """The address of every resource and data source of the plan graph of a folder, module resources included, as Terraform lists them."""
    return sorted(set(GRAPH_NODE.findall(plan_graph(directory))))


def variable_names(directory: Path) -> list[str]:
    """The name of every input variable of a folder's configuration, as the plan graph of Terraform lists them.

    Every variable node counts, whatever its name (a hyphen or a non-ASCII letter included). A variable node that is not a plain labeled note fails the call,
    so a variable never drops out of the list unseen.
    """
    names = set()
    for node, attributes in NODE_LINE.findall(plan_graph(directory)):
        if not node.startswith("var."):
            continue
        label = NODE_LABEL.fullmatch(attributes)
        if label is None or label.group(2) != "note" or label.group(1) != node:
            raise TerraformError(f"terraform graph lists the variable node {node} in a form that cannot be read: {attributes}")
        names.add(node.removeprefix("var."))
    if not names:
        raise TerraformError(f"terraform graph listed no input variable in {directory.name}")
    return sorted(names)


def console_values(directory: Path, expressions: Mapping[str, str], variables: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The value of each named expression of the folder's configuration, evaluated together by ``terraform console`` and returned as parsed JSON."""
    found = console_json(directory, "{" + ", ".join(f"{json.dumps(key)} = {expression}" for key, expression in expressions.items()) + "}", variables)
    if not isinstance(found, dict):
        raise TerraformError(f"terraform console printed no object for {', '.join(expressions)}")
    return found


def variable_values(directory: Path, variables: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The value of every input variable of a folder's configuration: its default, or the value in ``variables``, as Terraform evaluates it."""
    return console_values(directory, {name: f"var.{name}" for name in variable_names(directory)}, variables)


def console_json(directory: Path, expression: str, variables: Mapping[str, Any] | None = None) -> Any:
    """The value of an expression of the folder's configuration, evaluated by ``terraform console`` and returned as parsed JSON.

    ``variables`` are written to a variable file for the call. The expression reads no resource, so no provider runs.
    """
    with temporary_workspace("terraform_console_") as scratch:
        file = scratch / "inputs.tfvars.json"
        lines = write_inputs(file, variables or {})
        status, out, error = terraform(directory, ["console", "-no-color", f"-var-file={file}"], seconds=CONSOLE_SECONDS, stdin=f"jsonencode({expression})\n")
        if status != 0 or "Error:" in error:
            raise TerraformError(f"terraform console failed in {directory.name} (status {status}): {refusal(directory, file, lines)}")
    try:
        return json.loads(json.loads(out.strip()))
    except ValueError:
        raise TerraformError(f"terraform console printed no JSON for {expression}") from None


def test_events(directory: Path, test_file: str, plans: bool = True) -> tuple[int, list[dict[str, Any]]]:
    """Run one test file with ``-json`` and return the exit status and the events; with ``plans`` (``-verbose``) they carry the plan of each run.

    Terraform 1.16 leaves the "Missing expected failure" error of an ``expect_failures`` run out of the ``-verbose`` events, so a caller that only needs the
    outcome and the errors of a test file passes ``plans=False``.
    """
    status, out, error = terraform(directory, ["test", "-json", *(["-verbose"] if plans else []), f"-filter={test_file}"], seconds=TEST_SECONDS)
    events = []
    for line in out.splitlines():
        try:
            events.append(json.loads(line))
        except ValueError:
            continue
    if not events:
        raise TerraformError(f"terraform test printed no events for {test_file}: {first_lines(error or out)}")
    return status, events


def executed_runs(events: Sequence[Mapping[str, Any]]) -> int:
    """How many runs the test summary counts as passed, failed or errored: zero when a filter matched no test file or the output has no summary."""
    for event in events:
        summary = event.get("test_summary")
        if isinstance(summary, dict):
            return sum(int(summary.get(key) or 0) for key in ("passed", "failed", "errored"))
    return 0


def diagnostics(events: Sequence[Mapping[str, Any]]) -> list[str]:
    """The error and warning summaries of a test run, with the detail text that follows each."""
    found = []
    for event in events:
        diagnostic = event.get("diagnostic")
        if isinstance(diagnostic, dict) and diagnostic.get("severity") == "error":
            found.append(f"{diagnostic.get('summary', '')}: {str(diagnostic.get('detail', '')).strip()}".strip(": "))
    return found


def copy_stack(repository: Path, destination: Path, folders: Sequence[str] = ("infra",), files: Sequence[str] = FILES_READ_ABOVE_STACKS) -> None:
    """Copy the Terraform folders and the files that they read above their own folders into ``destination``, in the repository layout.

    State, plan and variable files and provider folders stay out, and so does ``backend.tf`` of a stack whose state is in the bucket: a copy is evaluated
    without a state, and with that file Terraform refuses every command until the backend is initialized. A file missing from the repository is left out:
    Terraform reports it where it is read.
    """
    for folder in folders:
        shutil.copytree(repository / folder, destination / folder, ignore=shutil.ignore_patterns(*SKIPPED_FOLDERS), symlinks=True, dirs_exist_ok=True)
    for name in files:
        source = repository / name
        if source.is_file():
            (destination / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination / name)


@functools.cache
def initialized_iam_stack(repository: Path = REPO_ROOT) -> Path:
    """An initialized scratch copy of the IAM stack folder with the files it reads, one per process, removed at its end unless a stop is unconfirmed."""
    root = process_workspace("iam_stack_")
    copy_stack(repository, root, ("infra/iam",))
    initialize(root / "infra/iam")
    return root / "infra/iam"
