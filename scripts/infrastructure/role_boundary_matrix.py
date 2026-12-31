"""The declared activation cases of the IAM stack, planned in each environment, and the judging of every plan they make.

``config/iam/activation_cases.json`` is the one place that says which input states the boundary check plans. It holds

* ``inputs``: every input that changes how many IAM instances exist, with the values it supports (its domain). The Terraform default of each is in its domain;
* ``profiles``: the named input states, the smallest plan, the largest, each documented feature profile, and ``single_value_cases``: every other domain value
  planned alone on the base profile;
* ``refused``: a case that the stack refuses, with the precondition (a variable validation or a resource precondition) that makes it impossible.

A case is planned in each environment that the stack supports (``local.supported_environments``). Its outcome is one of three: planned and judged, refused
for the declared precondition, or a problem. A case that the stack refuses without the registry saying so, a declared refusal that the stack does not make or
makes for another reason, and any case that cannot be planned for another reason make the run incomplete and fail it. Nothing that was not planned counts as
covered.

An input that changes a count and has no domain cannot go unlisted: each planned case is planned again with every input that the registry does not list unknown
at plan time (``terraform_data`` fed by ``timestamp()``, in a wrapper root that calls a copy of the stack, because Terraform gives a root module no unknown
input). Terraform refuses an unknown ``count`` or ``for_each``, so a plan error names an input that changes a count, and a plan that succeeds must create the
same IAM instances as the known plan. The inputs are then found by halving the unknown set: an input that fails alone is named, and inputs that fail
only together are reported as one interaction.

Each case is one generated test file (``tests/case_<n>.tftest.hcl`` in the scratch copy, never in the repository) with six runs. ``plan`` plans the stack
on the mock provider without a role mock, so every computed value of a role stays unknown. An unknown policy or ARN is a problem, never an empty list of
grants. ``omitted`` and ``formatted`` plan the same inputs on two more mock providers whose role mock returns a known value for an omitted
``managed_policy_arns`` (the second also gives each role a well-formed ARN). Those two runs alone establish that no role names managed policies or inline
policies, and an argument that waits for a computed value of a role has another value on each. After each of these root runs, ``<run>_grants`` hands the
outputs of that plan to the boundary evaluator ``tests/boundary_requests``, so every grant of every instance of that plan is decided against the boundary of
its role. Every plan of every run is judged against its own outputs, whatever its run is called. The evaluator echoes the outputs it was given
(``decided_inputs``), and a root plan counts as decided only when an evaluator echoes exactly its outputs, so a root plan that no evaluator was given is a
problem whatever the evaluator run is called. An
error of any run, or of the test file, and a test file that ends with a failed status make the case a problem.

A value that ``render_project_config.derive_environment_inputs`` builds from ``.env`` (the alerts topic, the Athena owner user, the publisher secret ARNs, the
data key) is written in the registry as that function builds it for dev. The plan of each environment takes the value that the function builds for that
environment, so a production plan never carries a development name.
"""

from __future__ import annotations

import functools
import hashlib
import json
import re
import shutil
import threading
import time
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scripts.infrastructure import render_project_config as config
from scripts.infrastructure import terraform_eval as terraform
from scripts.infrastructure.policy_workspace import cleanup_if_confirmed, until_unconfirmed
from scripts.process import LaunchPool

REGISTRY = Path("config/iam/activation_cases.json")
WORKERS = 4
CASE_PREFIX = "case"
PLAN_RUN = "plan"
# The runs on a mock provider with a role mock: each is held to the omitted-arguments assertion (see the fixture).
OMITTED_RUNS = ("omitted", "formatted")
# The runs that plan the stack: the boundary evaluator decides the grants of each of them, in its own run.
ROOT_RUNS = (PLAN_RUN, *OMITTED_RUNS)
EVALUATOR_SUFFIX = "_grants"
# The inputs that have no default, as the plan tests and the fixture set them.
STACK_VARIABLES = {
    "aws_region": "us-west-2",
    "admin_profile": "example_admin",
    "aws_profile": "example_project_dev",
    "expected_account_id": "111111111111",
    "project_name": "example_project",
    "environment": "dev",
    "data_bucket_name": "example-data-bucket",
    "github_oidc_subject_prefix": "repo:example-owner@111/example-repository@222",
}
# The environment whose derived values the registry writes.
REGISTRY_ENVIRONMENT = "dev"
EVALUATOR_FILE = "tests/boundary_requests"
# Each input of the boundary evaluator and the root output it is given. The evaluator echoes its inputs as DECIDED_INPUTS, so its decisions count for the
# root plan whose outputs equal them, whatever either run is called.
DECIDED_OUTPUTS = {"boundaries": "project_boundary_policies", "role_policies": "project_role_policies", "role_boundaries": "project_role_boundaries"}
DECIDED_INPUTS = "decided_inputs"
FIXTURE = "tests/activation_cases.fixture.hcl"
SECTIONS = ("schema_version", "derived_from", "inputs", "profiles", "single_value_cases", "refused", "smoke")
# What the stack says when it refuses an input state: a variable validation, a resource precondition or a check.
REFUSED = ("Invalid value for variable", "Resource precondition failed", "Module output value precondition failed", "Check block assertion failed")
# What Terraform says when a count or a for_each depends on a value that is not known until apply.
UNKNOWN_COUNT = ("Invalid count argument", "Invalid for_each argument")
DETAIL_CHARACTERS = 300
LABELS_SHOWN = 3
UNKNOWN_STACK, UNKNOWN_ROOT = "iam_unknown_stack", "iam_unknown_root"
STACK_MODULE = "iam"
# A provider block of the stack: it ends at the first closing brace in column one, followed by a newline or the end of the file.
PROVIDER_BLOCK = re.compile(r'^provider "aws" \{.*?^\}(?:\n|\Z)', re.MULTILINE | re.DOTALL)
UNKNOWN_SOURCE = "terraform_data.unknown.output"
IAM_PREFIX = "aws_iam_"
CASE_ABOUT = "{name} in {environment}"
MISSING = object()


@dataclass(frozen=True)
class Case:
    """One declared input state: the inputs that differ from the stack defaults."""

    name: str
    inputs: Mapping[str, Any]


@dataclass(frozen=True)
class Judge:
    """What judges a plan: ``root`` holds one root plan to its own outputs (problems and created IAM instances), ``omitted`` the omitted run's plan."""

    root: Callable[[Mapping[str, Any], str], tuple[list[str], set[str]]]
    omitted: Callable[[Mapping[str, Any]], list[str]]


@dataclass
class Planned:
    """The outcome of one case in one environment."""

    case: Case
    environment: str
    planned: bool = False
    refused: str | None = None
    refusal_declared: bool = False
    problems: list[str] = field(default_factory=list)
    instances: set[str] = field(default_factory=set)

    @property
    def label(self) -> str:
        return CASE_ABOUT.format(name=self.case.name, environment=self.environment)


@dataclass
class Outcome:
    """Every case that was planned or refused, the problems found, the seconds the runs took and the report."""

    planned: list[Planned]
    problems: list[str]
    seconds: float
    report: dict[str, Any]


def load_registry(root: Path) -> dict[str, Any]:
    """The registry of the repository (or of a scratch copy of it) rooted at ``root``."""
    return json.loads((root / REGISTRY).read_text(encoding="utf-8"))


def same(first: Any, second: Any) -> bool:
    """Whether two registry values are one JSON value: 0 is not false and 1 is not true, as Terraform does not compare a number to a boolean."""
    return json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)


def member(value: Any, values: Sequence[Any]) -> bool:
    """Whether ``value`` is one of ``values``, its type included."""
    return any(same(value, item) for item in values)


def case_name(name: str, value: Any) -> str:
    """The name of the case that plans one domain value alone: ``serve_prepared=false``."""
    return f"{name}={json.dumps(value)}"


def profile_inputs(profiles: Mapping[str, Mapping[str, Any]], name: str, seen: tuple[str, ...] = ()) -> dict[str, Any]:
    """The inputs of a profile: those of the profile it extends, then its own."""
    if name in seen or name not in profiles:
        raise ValueError(f"the profile {name} extends a profile that does not exist or extends itself")
    profile = profiles[name]
    inherited = profile_inputs(profiles, profile["extends"], (*seen, name)) if profile.get("extends") else {}
    return {**inherited, **profile.get("set", {})}


def expand_cases(registry: Mapping[str, Any]) -> list[Case]:
    """The profiles, then each domain value that the base profile does not take, planned alone on the base profile."""
    profiles = registry["profiles"]
    cases = [Case(name, profile_inputs(profiles, name)) for name in profiles]
    base = profile_inputs(profiles, registry["single_value_cases"]["base"])
    for name, values in registry["inputs"].items():
        current = base.get(name, MISSING)
        cases += [Case(case_name(name, value), {**base, name: value}) for value in values if current is MISSING or not same(value, current)]
    return cases


def registry_problems(registry: Mapping[str, Any], variables: Mapping[str, Any], environments: Sequence[str]) -> list[str]:
    """Hold the registry to the stack: every input and value it names exists, every default and every domain value is covered, every refusal is complete."""
    problems = [f"{REGISTRY} has no section {section}" for section in SECTIONS if section not in registry]
    if problems:
        return problems
    where = f"{REGISTRY}:"
    if registry["schema_version"] != 1:
        problems.append(f"{where} schema_version {registry['schema_version']} is not the version 1 that the check reads")
    inputs = registry["inputs"]
    for name, values in inputs.items():
        if name not in variables:
            problems.append(f"{where} inputs lists {name}, which is not an input of the stack")
        elif not isinstance(values, list) or not values:
            problems.append(f"{where} the domain of {name} is empty")
        elif any(member(values[index], values[:index]) for index in range(len(values))):
            problems.append(f"{where} the domain of {name} lists a value twice")
        elif not member(variables[name], values):
            problems.append(
                f"{where} the default {json.dumps(variables[name])} of {name} is not in its domain {json.dumps(values)}: list it, so a plan covers the default"
            )
    profiles = registry["profiles"]
    for name in profiles:
        if "=" in name:
            problems.append(f"{where} the profile {name} has '=' in its name, which only the single value cases use")
    try:
        cases = expand_cases(registry)
        base = profile_inputs(profiles, registry["single_value_cases"]["base"])
    except (KeyError, ValueError) as error:
        return [*problems, f"{where} the cases cannot be expanded: {error}"]
    problems += [f"{where} the base profile of the single value cases names no value for {name}" for name in inputs if name not in base]
    problems += case_problems(cases, inputs, variables)
    problems += refusal_problems(registry, cases, environments)
    refused = set(registry["refused"])
    problems += [f"{where} smoke lists {name}, which is no case of the registry" for name in registry["smoke"] if name not in {case.name for case in cases}]
    for name, values in inputs.items():
        used = [case.inputs.get(name, variables.get(name)) for case in cases if case.name not in refused]
        problems += [
            f"{where} the value {json.dumps(value)} of {name} is in its domain but no planned case uses it: plan a case with it, or take it out of the domain"
            for value in values
            if not member(value, used)
        ]
    return problems


def case_problems(cases: Sequence[Case], inputs: Mapping[str, Sequence[Any]], variables: Mapping[str, Any]) -> list[str]:
    """Every case sets inputs of the stack, and a value of an input that has a domain comes from that domain."""
    problems: list[str] = []
    names = [case.name for case in cases]
    problems += [f"{REGISTRY}: the case {name} is declared twice" for name in sorted({name for name in names if names.count(name) > 1})]
    for case in cases:
        for name, value in case.inputs.items():
            if name not in variables:
                problems.append(f"{REGISTRY}: the case {case.name} sets {name}, which is not an input of the stack")
            elif name in inputs and not member(value, inputs[name]):
                problems.append(f"{REGISTRY}: the case {case.name} sets {name} to {json.dumps(value)}, outside its domain {json.dumps(list(inputs[name]))}")
    return problems


def refusal_problems(registry: Mapping[str, Any], cases: Sequence[Case], environments: Sequence[str]) -> list[str]:
    """Every refusal names an existing case, the precondition that makes it impossible and a reason, in environments that the stack supports."""
    problems: list[str] = []
    for name, refusal in registry["refused"].items():
        if name not in {case.name for case in cases}:
            problems.append(f"{REGISTRY}: refused lists {name}, which is no case of the registry")
        if not str(refusal.get("precondition", "")).strip():
            problems.append(f"{REGISTRY}: the refusal of {name} does not name the precondition that makes the case impossible")
        if not str(refusal.get("why", "")).strip():
            problems.append(f"{REGISTRY}: the refusal of {name} does not say why the case cannot be applied")
        named = refusal.get("environments", MISSING)
        if named is MISSING:
            continue
        if not isinstance(named, list) or not named:
            problems.append(
                f"{REGISTRY}: the refusal of {name} names no environment: leave environments out to refuse the case in every environment, or list them"
            )
            continue
        problems += [
            f"{REGISTRY}: the refusal of {name} names the environment {environment}, which the stack does not support"
            for environment in named
            if environment not in environments
        ]
    return problems


def hcl(value: Any) -> str:
    """A JSON value as an HCL expression: JSON objects and lists are HCL objects and lists, and a template marker in a string is escaped."""
    return json.dumps(value).replace("${", "$${").replace("%{", "%%{")


def identity(environment: str) -> dict[str, Any]:
    """The inputs that have no default, for ``environment``: its name and the profile of that environment."""
    return {**STACK_VARIABLES, "environment": environment, "aws_profile": f"{STACK_VARIABLES['project_name']}_{environment}"}


def derived_inputs(environment: str) -> dict[str, Any]:
    """The inputs that ``derive_environment_inputs`` builds from ``.env`` in ``environment`` when every flag that builds one is on."""
    return config.derive_environment_inputs(dict.fromkeys(config.DERIVED_PREPARATION_FLAGS, True), identity(environment), data_key=config.stand_in_data_key)


def case_variables(case: Case, environment: str) -> dict[str, Any]:
    """The variables of one run: the inputs of the case, each derived value as it is built for ``environment``, the environment and its profile."""
    written, built = derived_inputs(REGISTRY_ENVIRONMENT), derived_inputs(environment)
    inputs = {name: built[name] if name in built and same(value, written[name]) else value for name, value in case.inputs.items()}
    return {**inputs, "environment": environment, "aws_profile": identity(environment)["aws_profile"]}


def evaluator_run(run: str) -> str:
    """The run of the boundary evaluator that decides the grants of the root run ``run``."""
    return f"{run}{EVALUATOR_SUFFIX}"


def assignments(values: Mapping[str, Any], indent: str = "    ") -> str:
    return "\n".join(f"{indent}{name} = {hcl(value)}" for name, value in values.items())


def evaluator_block(run: str) -> str:
    """The run of the boundary evaluator on the outputs of the root run ``run``."""
    outputs = "\n".join(f"    {name:<15} = run.{run}.{output}" for name, output in DECIDED_OUTPUTS.items())
    return (
        f'\nrun "{evaluator_run(run)}" {{\n  command = plan\n\n  module {{\n    source = "./{EVALUATOR_FILE}"\n  }}\n\n'
        f"  variables {{\n{outputs}\n    requests        = []\n  }}\n\n"
        "  assert {\n"
        "    condition     = length(output.grants_outside_boundary) == 0 && length(output.roles_without_boundary) == 0 && length(output.unsupported) == 0 "
        "&& output.grants_checked > 0\n"
        "    error_message = \"A grant is outside the role's boundary (${jsonencode(output.grants_outside_boundary)}), a role has no known boundary "
        '(${jsonencode(output.roles_without_boundary)}) or an element is not modeled (${jsonencode(output.unsupported)})."\n'
        "  }\n}\n"
    )


def case_file(preamble: str, case: Case, environment: str) -> str:
    """The test file of one case: the fixture, then each root run (the plan, then the plans on the mocks that omit the roles' arguments), each followed by
    the evaluator on its outputs."""
    variables = assignments(case_variables(case, environment))
    no_role = hcl(f"The {case.name} plan holds no project role.")
    plan = (
        f'\nrun "{PLAN_RUN}" {{\n  command = plan\n\n  variables {{\n{variables}\n  }}\n\n'
        "  assert {\n    condition     = length(output.project_role_boundaries) > 0\n"
        f"    error_message = {no_role}\n  }}\n}}\n"
    )
    omitted = {
        run: f'\nrun "{run}" {{\n  command = plan\n\n  providers = {{\n    aws = aws.{run}\n  }}\n\n  variables {{\n{variables}\n  }}\n}}\n'
        for run in OMITTED_RUNS
    }
    return preamble + "".join(({PLAN_RUN: plan} | omitted)[run] + evaluator_block(run) for run in ROOT_RUNS)


def diagnostic_text(diagnostic: Mapping[str, Any]) -> str:
    return f"{diagnostic.get('summary', '')}: {str(diagnostic.get('detail', '')).strip()}".strip(": ")


def run_outcomes(events: Sequence[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
    """The error diagnostics of each run of a test file; those of the file itself are under the empty name."""
    errors: dict[str, list[Mapping[str, Any]]] = {}
    for event in events:
        diagnostic = event.get("diagnostic")
        if isinstance(diagnostic, dict) and diagnostic.get("severity") == "error":
            errors.setdefault(str(event.get("@testrun") or ""), []).append(diagnostic)
    return errors


def error_problems(errors: Mapping[str, Sequence[Mapping[str, Any]]], label: str, skipped: str | None = None) -> list[str]:
    """One problem for each error of each run (but ``skipped``) and of the test file itself."""
    return [
        f"{f'the run {name}' if name else 'the test file'} of {label} fails: {diagnostic_text(diagnostic)[:DETAIL_CHARACTERS]}"
        for name, diagnostics in errors.items()
        if name != skipped
        for diagnostic in diagnostics
    ]


def evaluator_problems(plan: Mapping[str, Any]) -> list[str]:
    """The decisions of one plan of the boundary evaluator: each list is known and empty, and the evaluator decided at least one grant."""
    changes = plan.get("output_changes") or {}
    problems = []
    for name in ("grants_outside_boundary", "roles_without_boundary", "unsupported"):
        change = changes.get(name) or {}
        if change.get("after_unknown") or not isinstance(change.get("after"), list):
            problems.append(f"the boundary evaluator does not know {name} at plan time, so no grant was decided")
        elif change["after"]:
            problems.append(f"the boundary evaluator reports {name}: {json.dumps(change['after'])[:DETAIL_CHARACTERS]}")
    checked = changes.get("grants_checked") or {}
    if checked.get("after_unknown") or not isinstance(checked.get("after"), int) or checked["after"] <= 0:
        problems.append("the boundary evaluator decided no grant")
    return problems


def is_evaluator_plan(plan: Mapping[str, Any]) -> bool:
    return "grants_checked" in (plan.get("output_changes") or {})


def known_output(plan: Mapping[str, Any], name: str) -> Any:
    """The planned value of an output of a plan, or None when the plan has no value for it that is known at plan time."""
    change = (plan.get("output_changes") or {}).get(name)
    if not isinstance(change, dict) or change.get("after_unknown") or change.get("after") is None:
        return None
    return change["after"]


def root_record(plan: Mapping[str, Any]) -> dict[str, Any] | None:
    """What a root plan hands to its evaluator: the outputs that the evaluator decides, keyed by its input names; None when one is not known."""
    record = {name: known_output(plan, output) for name, output in DECIDED_OUTPUTS.items()}
    return None if any(value is None for value in record.values()) else record


def evaluator_record(plan: Mapping[str, Any]) -> dict[str, Any] | None:
    """The inputs an evaluator plan decided, as it echoes them; None when they are not known."""
    record = known_output(plan, DECIDED_INPUTS)
    return record if isinstance(record, dict) and set(record) == set(DECIDED_OUTPUTS) else None


def digest(record: Any) -> str:
    return hashlib.sha256(json.dumps(record, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:12]


def judge_plans(events: Sequence[Mapping[str, Any]], environment: str, judge: Judge) -> tuple[list[str], set[str]]:
    """Judge every plan of a test file against its own outputs, whatever its run is called, and return the problems and the IAM instances the root plans create.

    A plan of the boundary evaluator is held to its own decisions. Any other plan is a root plan and goes to ``judge.root``. The plan of the omitted run also
    goes to ``judge.omitted``, the one assertion that establishes the roles' omitted arguments. A root plan is decided only by an evaluator plan whose echoed
    inputs equal that root plan's own outputs: the run names bind nothing.
    """
    problems: list[str] = []
    instances: set[str] = set()
    roots: dict[str, dict[str, Any] | None] = {}
    decided: list[dict[str, Any]] = []
    for event in events:
        plan = event.get("test_plan")
        if not isinstance(plan, dict):
            continue
        run = str(event.get("@testrun") or "")
        if is_evaluator_plan(plan):
            problems += evaluator_problems(plan)
            record = evaluator_record(plan)
            if record is not None:
                decided.append(record)
            continue
        roots[run] = root_record(plan)
        found, created = judge.root(plan, environment)
        problems += found
        instances |= created
        if run in OMITTED_RUNS:
            problems += judge.omitted(plan)
    problems += [
        f"the plan of the run {run} is decided by no boundary evaluator: no evaluator plan was given its outputs"
        f"{f' (digest {digest(record)})' if record is not None else ', which are not known at plan time'}, so its grants were not held to their boundaries"
        for run, record in sorted(roots.items(), key=lambda item: item[0])
        if record is None or record not in decided
    ]
    return list(dict.fromkeys(problems)), instances


def root_plans(events: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    return {
        str(event.get("@testrun")): event["test_plan"]
        for event in events
        if isinstance(event.get("test_plan"), dict) and not is_evaluator_plan(event["test_plan"])
    }


def iam_instances(plan: Mapping[str, Any], prefix: str = "") -> set[str]:
    """The address of every IAM instance that a plan creates, as the stack names it (without the module path of the wrapper)."""
    return {
        str(change["address"]).removeprefix(prefix)
        for change in plan.get("resource_changes", [])
        if change.get("mode") == "managed"
        and str(change.get("type", "")).startswith(IAM_PREFIX)
        and "create" in (change.get("change") or {}).get("actions", [])
    }


def judge_case(case: Case, environment: str, status: int, events: Sequence[Mapping[str, Any]], judge: Judge, registry: Mapping[str, Any]) -> Planned:
    """Classify one case in one environment: planned and judged, refused as declared, or a problem."""
    errors = run_outcomes(events)
    item = Planned(case, environment)
    if PLAN_RUN in errors:
        texts = [diagnostic_text(diagnostic) for diagnostic in errors[PLAN_RUN]]
        if all(text.startswith(REFUSED) for text in texts):
            item.refused = " | ".join(texts)
            item.problems += refusal_outcome(case, environment, item.refused, registry, item)
        else:
            item.problems.append(f"terraform cannot plan {item.label}: {' | '.join(texts)[:DETAIL_CHARACTERS]}")
        item.problems += error_problems(errors, item.label, skipped=PLAN_RUN)
        return item
    plans = root_plans(events)
    if plans:
        item.problems, item.instances = judge_plans(events, environment, judge)
    if all(run in plans for run in ROOT_RUNS) and terraform.executed_runs(events) >= 2 * len(ROOT_RUNS):
        item.planned = True
    else:
        item.problems.append(f"the runs of {item.label} were not all made (status {status}): a plan that was not made decides nothing")
    if status != 0:
        item.problems.append(f"the test file of {item.label} ends with status {status}: a run that failed decides nothing")
    declared = registry["refused"].get(case.name)
    if declared is not None and environment in declared.get("environments", [environment]):
        item.problems.append(
            f"{item.label} is declared refused in {REGISTRY} ({declared['precondition']!r}), but the stack plans it: "
            "take the entry out, or restore the precondition"
        )
    item.problems += error_problems(errors, item.label)
    return item


def refusal_outcome(case: Case, environment: str, text: str, registry: Mapping[str, Any], item: Planned) -> list[str]:
    """The problems of a refusal: none when the registry declares it with the precondition that the stack names."""
    declared = registry["refused"].get(case.name)
    shown = text[:DETAIL_CHARACTERS]
    if declared is None or environment not in declared.get("environments", [environment]):
        return [
            f"{item.label} is refused by the stack ({shown}) and {REGISTRY} does not declare it: "
            "name the precondition that makes the case impossible, or fix the case"
        ]
    if str(declared["precondition"]) not in text:
        return [f"{item.label} is refused, but not for the precondition that {REGISTRY} names ({declared['precondition']!r}): the stack says {shown}"]
    item.refusal_declared = True
    return []


def undeclared_inputs(registry: Mapping[str, Any], variables: Mapping[str, Any]) -> list[str]:
    """The inputs of the stack that the registry gives no domain: each is planned unknown, so none can change a count unseen."""
    return sorted(set(variables) - set(registry["inputs"]))


def strip_providers(stack: Path) -> None:
    """Remove the provider block of the copied stack: a module with its own provider cannot take the wrapper's mock provider. A stack with none is an error.

    A provider in a Terraform JSON file is an error too: this text change cannot remove it, and a provider left in the module would plan on no mock.
    """
    for path in sorted(stack.glob("*.tf.json")):
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except ValueError as error:
            raise terraform.TerraformError(
                f"{path.name} cannot be read, so the unknown input plans cannot tell whether it declares a provider: {error}"
            ) from None
        if isinstance(document, dict) and "provider" in document:
            raise terraform.TerraformError(
                f"the IAM stack declares a provider in {path.name}, which the unknown input plans cannot replace: declare the provider in a .tf file"
            )
    found = 0
    for path in sorted(stack.glob("*.tf")):
        text = path.read_text(encoding="utf-8")
        text, count = PROVIDER_BLOCK.subn("", text)
        found += count
        path.write_text(text, encoding="utf-8")
    if not found:
        raise terraform.TerraformError(
            f"the IAM stack holds no provider block that the unknown input plans could replace, so they cannot be made in {stack.name}"
        )


def wrapper_main(names: Sequence[str]) -> str:
    """The wrapper root: the stack as a module, each input its value or an unknown value of any type (``jsondecode`` of an unknown string)."""
    arguments = "\n".join(f'  {name} = contains(var.unknown, "{name}") ? {UNKNOWN_SOURCE} : var.inputs["{name}"]' for name in names)
    return (
        'provider "aws" {\n  region = "us-west-2"\n}\n\nvariable "inputs" {\n  type = any\n}\n\nvariable "unknown" {\n  type = list(string)\n}\n\n'
        f'resource "terraform_data" "unknown" {{\n  input = jsondecode(timestamp())\n}}\n\n'
        f'module "{STACK_MODULE}" {{\n  source = "../{UNKNOWN_STACK}"\n{arguments}\n}}\n'
    )


def wrapper_preamble(preamble: str) -> str:
    """The fixture for the wrapper: the stack is the module of the root, so each override targets it there, and the identity inputs go."""
    preamble = re.sub(r"target(\s+)= (aws_)", rf"target\1= module.{STACK_MODULE}.\2", preamble)
    return re.sub(r"\nvariables \{.*?\n\}\n", "\n", preamble, flags=re.DOTALL)


@dataclass
class UnknownRoot:
    """The wrapper root that plans the stack with some inputs unknown, and what it needs to name the inputs that change a count."""

    root: Path
    preamble: str
    names: list[str]
    defaults: Mapping[str, Any]
    counter: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def plan(self, case: Case, environment: str, unknown: Sequence[str]) -> tuple[list[Mapping[str, Any]], set[str]]:
        """The error diagnostics and the IAM instances of the plan of a case in an environment with the inputs in ``unknown`` unknown."""
        with self.lock:
            self.counter += 1
            name = f"tests/unknown_{self.counter}.tftest.hcl"
        inputs = {**self.defaults, **case_variables(case, environment)}
        variables = assignments({"inputs": inputs, "unknown": list(unknown)})
        (self.root / name).write_text(f'{self.preamble}\nrun "{PLAN_RUN}" {{\n  command = plan\n\n  variables {{\n{variables}\n  }}\n}}\n', encoding="utf-8")
        with cleanup_if_confirmed(functools.partial((self.root / name).unlink, missing_ok=True), self.root):
            _, events = terraform.test_events(self.root, name)
        plans = root_plans(events)
        errors = run_outcomes(events).get(PLAN_RUN, [])
        return errors, iam_instances(plans.get(PLAN_RUN, {}), f"module.{STACK_MODULE}.") if PLAN_RUN in plans else set()


def build_unknown_root(iam: Path, names: Sequence[str], defaults: Mapping[str, Any], preamble: str) -> UnknownRoot:
    """Copy the stack without its provider and its tests next to it, and make the wrapper root that calls it, initialized."""
    stack, root = iam.parent / UNKNOWN_STACK, iam.parent / UNKNOWN_ROOT
    for folder in (stack, root):
        shutil.rmtree(folder, ignore_errors=True)
    shutil.copytree(iam, stack, ignore=shutil.ignore_patterns(".terraform", "tests", "__pycache__", "*.tfstate*"), symlinks=True)
    strip_providers(stack)
    (root / "tests").mkdir(parents=True)
    lock = iam / ".terraform.lock.hcl"
    if lock.is_file():
        shutil.copy2(lock, root / ".terraform.lock.hcl")
    (root / "main.tf").write_text(wrapper_main(names), encoding="utf-8")
    terraform.initialize(root)
    return UnknownRoot(root, wrapper_preamble(preamble), list(names), defaults)


def remove_unknown_root(iam: Path) -> None:
    for folder in (iam.parent / UNKNOWN_STACK, iam.parent / UNKNOWN_ROOT):
        shutil.rmtree(folder, ignore_errors=True)


class Culprits:
    """The inputs that change a count, found by halving the unknown set, evaluated separately for each case and environment.

    A culprit is one input, or a set of inputs that changes a count only together (no smaller slice of the halving fails alone): an interaction.
    """

    def __init__(self, unknown: UnknownRoot, undeclared: Sequence[str]) -> None:
        self.unknown = unknown
        self.undeclared = list(undeclared)
        self.halving = threading.Lock()

    def clean(self, case: Case, environment: str, known_instances: set[str], unknown: Sequence[str]) -> tuple[bool, list[str]]:
        """Whether the plan with ``unknown`` unknown has no count error and the known plan's IAM instances, and the problems when it does not."""
        errors, instances = self.unknown.plan(case, environment, unknown)
        if errors:
            texts = [diagnostic_text(error) for error in errors]
            if all(text.startswith(UNKNOWN_COUNT) for text in texts):
                return False, []
            return False, [
                f"the plan of {CASE_ABOUT.format(name=case.name, environment=environment)} with inputs unknown cannot be made: "
                f"{' | '.join(texts)[:DETAIL_CHARACTERS]}"
            ]
        if instances != known_instances:
            return False, []
        return True, []

    def locate(self, case: Case, environment: str, known_instances: set[str], names: Sequence[str]) -> tuple[list[tuple[str, ...]], list[str]]:
        """The culprits among ``names``, whose unknown value makes the plan fail, by halving, or the problems of a plan that fails for another reason.

        An input that is alone in its slice and fails is one culprit. A slice that fails while none of its halves does is one interaction of its inputs.
        """
        if len(names) == 1:
            return [tuple(names)], []
        middle = len(names) // 2
        found: list[tuple[str, ...]] = []
        for half in (names[:middle], names[middle:]):
            ok, problems = self.clean(case, environment, known_instances, half)
            if problems:
                return [], problems
            if not ok:
                culprits, problems = self.locate(case, environment, known_instances, half)
                if problems:
                    return [], problems
                found += culprits
        if found:
            return found, []
        return self.interaction(case, environment, known_instances, names)

    def interaction(self, case: Case, environment: str, known_instances: set[str], names: Sequence[str]) -> tuple[list[tuple[str, ...]], list[str]]:
        """The inputs of ``names`` that change a count only together: each input whose known value still leaves the plan failing is left out, one at a time."""
        needed = list(names)
        for name in names:
            rest = [other for other in needed if other != name]
            ok, problems = self.clean(case, environment, known_instances, rest)
            if problems:
                return [], problems
            if not ok:
                needed = rest
        return [tuple(needed)], []

    def explain(self, case: Case, environment: str, known_instances: set[str]) -> list[str]:
        """The problems of one planned case: the undeclared inputs that change its IAM instances, each named once for the whole run."""
        label = CASE_ABOUT.format(name=case.name, environment=environment)
        ok, problems = self.clean(case, environment, known_instances, self.undeclared)
        if ok or problems:
            return problems
        found: set[tuple[str, ...]] = set()
        with self.halving:
            rest = self.undeclared
            while not ok and rest:
                named, problems = self.locate(case, environment, known_instances, rest)
                if problems:
                    return problems
                found.update(named)
                rest = [name for name in rest if not any(name in culprit for culprit in named)]
                ok, problems = self.clean(case, environment, known_instances, rest)
                if problems:
                    return problems
        return [culprit_problem(culprit) for culprit in sorted(found)] or [
            f"the plan of {label} creates other IAM instances when the inputs that {REGISTRY} does not list are unknown, and no single input explains it"
        ]


def culprit_problem(culprit: Sequence[str]) -> str:
    """The problem of one culprit: an input that changes the IAM instances alone, or inputs that change them only together.

    The text names no case: ``group_problems`` lists the cases that have it, and the problem is the same whichever case finds it first.
    """
    if len(culprit) == 1:
        return (
            f"var.{culprit[0]} can change the IAM instances (a plan with it unknown has no known count) but {REGISTRY} lists no domain "
            "for it: list its supported values under inputs, and plan a case for each of them"
        )
    names = ", ".join(f"var.{name}" for name in culprit)
    return (
        f"the inputs {names} together can change the IAM instances (a plan with them unknown has no known count, and no smaller slice "
        f"of them has) but {REGISTRY} lists no domain for them: find the inputs among them that interact, list their supported values under inputs, "
        "and plan the cases that combine them"
    )


def plan_cases(
    iam: Path,
    registry: Mapping[str, Any],
    variables: Mapping[str, Any],
    environments: Sequence[str],
    judge: Judge,
    selected: Sequence[str] | None = None,
    workers: int = WORKERS,
) -> Outcome:
    """Plan the declared cases (or ``selected`` of them) in each environment, ``workers`` at a time, and judge every plan.

    Each planned case is planned again with every input that the registry does not list unknown, so an input that changes a count and has no domain is named.
    """
    started = time.perf_counter()
    cases = expand_cases(registry)
    if selected is not None:
        wanted = set(selected)
        missing = sorted(wanted - {case.name for case in cases})
        if missing:
            return Outcome([], [f"{REGISTRY} has no case {', '.join(missing)}"], 0.0, {"incomplete": True})
        cases = [case for case in cases if case.name in wanted]
    preamble = (iam / FIXTURE).read_text(encoding="utf-8")
    jobs = [(case, environment) for case in cases for environment in environments]
    names = [f"tests/{CASE_PREFIX}_{number}.tftest.hcl" for number in range(len(jobs))]
    for name, (case, environment) in zip(names, jobs, strict=True):
        (iam / name).write_text(case_file(preamble, case, environment), encoding="utf-8")

    def remove_case_files() -> None:
        for name in names:
            (iam / name).unlink(missing_ok=True)
        remove_unknown_root(iam)

    with cleanup_if_confirmed(remove_case_files, iam):
        terraform.initialize(iam)
        unknown = build_unknown_root(iam, sorted(variables), variables, preamble)
        culprits = Culprits(unknown, undeclared_inputs(registry, variables))

        def run(item: tuple[str, tuple[Case, str]]) -> Planned:
            name, (case, environment) = item
            try:
                status, events = terraform.test_events(iam, name)
                planned = judge_case(case, environment, status, events, judge, registry)
                if planned.planned:
                    plan = root_plans(events)[PLAN_RUN]
                    planned.problems += culprits.explain(case, environment, iam_instances(plan))
            except terraform.TerraformError as error:
                planned = Planned(case, environment, problems=[str(error)[:DETAIL_CHARACTERS]])
            return planned

        with LaunchPool(max_workers=max(1, workers)) as pool:
            planned = list(pool.map(until_unconfirmed(run), zip(names, jobs, strict=True)))
    seconds = time.perf_counter() - started
    problems = group_problems(planned)
    return Outcome(planned, problems, seconds, summary(registry, cases, environments, planned, problems, seconds))


def group_problems(planned: Sequence[Planned]) -> list[str]:
    """Each distinct problem once, with the first cases that have it."""
    found: dict[str, list[str]] = {}
    for item in planned:
        for problem in item.problems:
            found.setdefault(problem, []).append(item.label)
    shown = []
    for problem, labels in found.items():
        extra = f"; and {len(labels) - LABELS_SHOWN} more" if len(labels) > LABELS_SHOWN else ""
        shown.append(f"{problem} (in {'; '.join(labels[:LABELS_SHOWN])}{extra})")
    return shown


def summary(
    registry: Mapping[str, Any], cases: Sequence[Case], environments: Sequence[str], planned: Sequence[Planned], problems: Sequence[str], seconds: float
) -> dict[str, Any]:
    """What the report records: the declared inputs and cases, how each case in each environment ended, whether the run is complete and how long it took."""
    return {
        "declared_inputs": sorted(registry["inputs"]),
        "cases": len(cases),
        "environments": list(environments),
        "planned": sum(item.planned for item in planned),
        "refused_as_declared": sum(item.refusal_declared for item in planned),
        "refusals": dict(Counter(item.case.name for item in planned if item.refusal_declared).most_common()),
        "incomplete": bool(problems),
        "seconds": round(seconds, 1),
    }
