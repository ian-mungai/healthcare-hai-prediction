"""The declared activation cases of the IAM stack (config/iam/activation_cases.json) and the judging of the plans that they make.

The registry lists every input that changes how many IAM instances exist, with its supported values, and the cases that are planned. These tests hold the
registry to the stack as Terraform evaluates it (offline, mock provider) and hold the judging of a plan to what a plan can and cannot show.
"""

from __future__ import annotations

import copy
import json
import re
import shutil
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

import pytest

from scripts.infrastructure import policy_script_defects, run_policy_e2e, secret_read_grants, terraform_eval
from scripts.infrastructure import render_project_config as renderer
from scripts.infrastructure import role_boundary_checks as checks
from scripts.infrastructure import role_boundary_matrix as matrix
from tests.support import check

REPO_ROOT = Path(__file__).resolve().parents[1]
REGISTRY = "config/iam/activation_cases.json"
OVERRIDE = "project_folder_names_override.tf"
EXTRA_FLAG = 'variable "review_extra_flag" {\n  type    = bool\n  default = true\n}\n\n'
POLICY_TEXT = 'jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "s3:GetObject", Resource = "*" }] })'
ROLE_LINE = "  role   = aws_iam_role.serve_task[0].name\n"


def extra_policy(arguments: str = "", lifecycle: str = "") -> str:
    """A valid inline policy of the serve role, named review_extra, with the arguments and the lifecycle block that the caller adds."""
    return f'resource "aws_iam_role_policy" "review_extra" {{\n{arguments}  name   = "review_extra"\n{ROLE_LINE}  policy = {POLICY_TEXT}\n{lifecycle}}}\n'


EXTRA_POLICY = extra_policy("  count  = var.review_extra_flag ? 1 : 0\n")
REFUSAL_TEXT = "The review extra grant needs monitoring."
REFUSING_LIFECYCLE = (
    f'\n  lifecycle {{\n    precondition {{\n      condition     = var.monitoring_enabled\n      error_message = "{REFUSAL_TEXT}"\n    }}\n  }}\n'
)
REFUSING_POLICY = extra_policy(lifecycle=REFUSING_LIFECYCLE)
REFUSED_CASE = "monitoring_enabled=false"


def fresh_stack(tmp_path: Path) -> Path:
    """A copy of the initialized IAM stack that the test may change, without the override that the policy script tests write into the shared one."""
    root = terraform_eval.initialized_iam_stack().parents[1]
    shutil.copytree(root, tmp_path / "stack", symlinks=True, dirs_exist_ok=True)
    stack = tmp_path / "stack" / "infra" / "iam"
    (stack / OVERRIDE).unlink(missing_ok=True)
    return stack


def small_registry() -> dict[str, Any]:
    """A registry of two inputs, for the tests of the rules that hold a registry to the stack."""
    return {
        "schema_version": 1,
        "derived_from": ["a test"],
        "inputs": {"flag_a": [False, True], "names": [["x"], ["x", "y"]]},
        "profiles": {
            "defaults": {"about": "every input at its default", "set": {}},
            "all_on": {"about": "every flag on", "set": {"flag_a": True, "names": ["x", "y"]}},
        },
        "single_value_cases": {"base": "all_on"},
        "refused": {},
        "smoke": ["defaults", "all_on"],
    }


VARIABLES = {"flag_a": False, "names": ["x"], "other": "kept"}


def problems_of(registry: dict[str, Any], variables: dict[str, Any] | None = None) -> list[str]:
    return matrix.registry_problems(registry, VARIABLES if variables is None else variables, ["dev", "prod"])


def test_the_committed_registry_holds_every_section_and_names_what_it_was_derived_from() -> None:
    registry = matrix.load_registry(REPO_ROOT)
    for section in ("inputs", "profiles", "single_value_cases", "refused", "smoke", "derived_from"):
        check(section in registry, f"{REGISTRY} has no section {section}")
    check(registry["derived_from"], f"{REGISTRY} does not list what its profiles were derived from")


def test_the_committed_registry_fits_the_stack(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    registry = matrix.load_registry(REPO_ROOT)
    variables = terraform_eval.variable_values(stack, checks.STACK_VARIABLES)
    environments = terraform_eval.console_json(stack, "local.supported_environments", checks.STACK_VARIABLES)
    found = matrix.registry_problems(registry, variables, environments)
    check(not found, f"the registry does not fit the stack: {found[:3]}")


def test_a_small_registry_that_fits_has_no_problem() -> None:
    check(problems_of(small_registry()) == [], f"a registry that fits has problems: {problems_of(small_registry())}")


def test_an_input_whose_default_is_outside_its_domain_is_a_problem() -> None:
    found = problems_of(small_registry(), {**VARIABLES, "names": ["z"]})
    check(any("names" in item and "default" in item for item in found), f"a default outside the domain was not named: {found}")


def test_an_input_that_has_no_default_value_in_the_stack_is_named() -> None:
    registry = small_registry()
    registry["inputs"]["not_a_variable"] = [1, 2]
    found = problems_of(registry)
    check(any("not_a_variable" in item and "is not an input" in item for item in found), f"an unknown input was not named: {found}")


def test_a_case_that_sets_an_unknown_input_or_a_value_outside_the_domain_is_a_problem() -> None:
    registry = small_registry()
    registry["profiles"]["all_on"]["set"]["no_such_input"] = True
    registry["profiles"]["defaults"]["set"]["flag_a"] = "maybe"
    found = problems_of(registry)
    check(any("no_such_input" in item for item in found), f"a case that sets an unknown input was not named: {found}")
    check(any("flag_a" in item and "domain" in item for item in found), f"a value outside the domain was not named: {found}")


def test_a_domain_value_that_no_planned_case_uses_is_a_problem() -> None:
    registry = small_registry()
    registry["inputs"]["names"].append(["x", "y", "z"])
    registry["single_value_cases"]["base"] = "defaults"
    registry["refused"] = {'names=["x", "y", "z"]': {"precondition": "too many names", "why": "a stand-in"}}
    found = problems_of(registry)
    check(any("names" in item and "z" in item and "no planned case" in item for item in found), f"an uncovered domain value was not named: {found}")


def test_a_refused_case_must_name_its_precondition_and_an_existing_case() -> None:
    registry = small_registry()
    registry["refused"] = {"flag_a=false": {"precondition": "", "why": "x"}, "no_such_case": {"precondition": "text", "why": "x"}}
    found = problems_of(registry)
    check(any("flag_a=false" in item and "precondition" in item for item in found), f"a refusal without its precondition was not named: {found}")
    check(any("no_such_case" in item and "no case" in item for item in found), f"a refusal of a case that does not exist was not named: {found}")


def test_the_cases_are_the_profiles_and_each_other_domain_value_alone_on_the_base() -> None:
    names = [case.name for case in matrix.expand_cases(small_registry())]
    check(names[:2] == ["defaults", "all_on"], f"the profiles come first: {names}")
    check("flag_a=false" in names and 'names=["x"]' in names, f"each value that differs from the base is a case: {names}")
    check("flag_a=true" not in names, f"the base value is the base itself, not a case: {names}")
    check(len(names) == len(set(names)), f"a case is declared twice: {names}")


def test_a_case_is_planned_with_its_inputs_over_the_defaults() -> None:
    cases = {case.name: case for case in matrix.expand_cases(small_registry())}
    check(
        cases["flag_a=false"].inputs == {"flag_a": False, "names": ["x", "y"]}, f"the single case is the base with one value changed: {cases['flag_a=false']}"
    )
    check(cases["defaults"].inputs == {}, f"the defaults case sets nothing: {cases['defaults']}")


def planned_case_registry(refused: dict[str, Any] | None = None) -> dict[str, Any]:
    registry = json.loads((REPO_ROOT / REGISTRY).read_text(encoding="utf-8")) if (REPO_ROOT / REGISTRY).is_file() else {}
    return {**registry, "refused": registry.get("refused", {}) if refused is None else refused}


def plan_one(stack: Path, registry: dict[str, Any], selected: list[str], environments: list[str] | None = None) -> matrix.Outcome:
    variables = terraform_eval.variable_values(stack, checks.STACK_VARIABLES)
    return matrix.plan_cases(stack, registry, variables, environments or ["dev"], checks.JUDGE, selected=selected)


def test_an_input_that_changes_a_count_and_has_no_domain_is_named(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    (stack / "review_extra.tf").write_text(EXTRA_FLAG + EXTRA_POLICY, encoding="utf-8")
    outcome = plan_one(stack, planned_case_registry(), ["every_flag"])
    check(
        any("var.review_extra_flag can change the IAM instances" in item and REGISTRY in item for item in outcome.problems),
        f"an input with a non-empty default and no domain was not named: {outcome.problems}",
    )


def test_a_list_input_that_changes_a_count_and_has_no_domain_is_named(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    block = 'variable "review_extra_modes" {\n  type    = list(string)\n  default = ["a"]\n}\n\n' + extra_policy(
        "  for_each = toset(var.review_extra_modes)\n"
    ).replace('name   = "review_extra"', 'name   = "review_${each.key}"')
    (stack / "review_extra.tf").write_text(block, encoding="utf-8")
    outcome = plan_one(stack, planned_case_registry(), ["every_flag"])
    check(
        any("var.review_extra_modes can change the IAM instances" in item for item in outcome.problems),
        f"a list input without a domain was not named: {outcome.problems}",
    )


def test_a_case_that_the_stack_refuses_and_the_registry_does_not_declare_is_incomplete(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    (stack / "review_extra.tf").write_text(REFUSING_POLICY, encoding="utf-8")
    outcome = plan_one(stack, planned_case_registry(refused={}), [REFUSED_CASE])
    check(
        any(REFUSED_CASE in item and "refused" in item and REGISTRY in item for item in outcome.problems),
        f"a refusal that the registry does not declare was not reported: {outcome.problems}",
    )
    check(outcome.report["incomplete"], f"the run did not report itself incomplete: {outcome.report}")


def test_a_declared_refusal_must_match_the_precondition_the_stack_names(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    (stack / "review_extra.tf").write_text(REFUSING_POLICY, encoding="utf-8")
    right = {REFUSED_CASE: {"precondition": REFUSAL_TEXT, "why": "a stand-in"}}
    wrong = {REFUSED_CASE: {"precondition": "another reason", "why": "a stand-in"}}
    fine = plan_one(stack, planned_case_registry(refused=right), [REFUSED_CASE])
    check(not fine.problems, f"a declared refusal with the right precondition is a problem: {fine.problems}")
    check(fine.report["refused_as_declared"] == 1, f"the declared refusal was not counted: {fine.report}")
    other = plan_one(stack, planned_case_registry(refused=wrong), [REFUSED_CASE])
    check(any("another reason" in item for item in other.problems), f"a refusal for another reason was not reported: {other.problems}")


def test_a_declared_refusal_that_the_stack_no_longer_makes_is_a_problem(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    stale = {"defaults": {"precondition": "a precondition that no longer exists", "why": "a stand-in"}}
    outcome = plan_one(stack, planned_case_registry(refused=stale), ["defaults"])
    check(any("defaults" in item and "declared refused" in item for item in outcome.problems), f"a stale refusal was not reported: {outcome.problems}")


def role(name: str, **after: Any) -> dict[str, Any]:
    """A planned role of the stack, as the plan JSON shows it."""
    base = {"name": name, "permissions_boundary": "arn:aws:iam::111111111111:policy/p_dev_role_boundary", "tags": {"Environment": "dev"}}
    return {
        "address": f"aws_iam_role.{name}",
        "mode": "managed",
        "type": "aws_iam_role",
        "change": {"actions": ["create"], "after": {**base, **after}, "after_unknown": {}},
    }


def inline(name: str, role_name: str, policy: Any, unknown: bool = False) -> dict[str, Any]:
    return {
        "address": f"aws_iam_role_policy.{name}",
        "mode": "managed",
        "type": "aws_iam_role_policy",
        "change": {"actions": ["create"], "after": {"role": role_name, "policy": policy}, "after_unknown": {"policy": True} if unknown else {}},
    }


def plan_of(changes: list[dict[str, Any]], role_names: list[str], pairs: list[dict[str, Any]]) -> dict[str, Any]:
    boundary = "arn:aws:iam::111111111111:policy/p_dev_role_boundary"
    return {
        "resource_changes": changes,
        "output_changes": {
            "project_role_boundaries": {"after": {name: boundary for name in role_names}, "after_unknown": False},
            "project_role_policies": {"after": pairs, "after_unknown": False},
            "project_boundary_policies": {"after": {boundary: "{}"}, "after_unknown": False},
        },
    }


def test_a_policy_that_is_unknown_at_plan_time_is_refused_not_counted_as_no_grants() -> None:
    changes = [role("a"), inline("p", "a", None, unknown=True)]
    found, _ = checks.hold(plan_of(changes, ["a"], [{"role": "a", "policy": None}]), "dev")
    check(any("aws_iam_role_policy.p" in item and "not known at plan time" in item for item in found), f"an unknown policy was not refused: {found}")


def test_a_role_in_a_plan_without_the_role_mock_is_not_refused_for_its_computed_attributes() -> None:
    unknown = role("a")
    unknown["change"]["after_unknown"] = {"managed_policy_arns": True, "inline_policy": True, "arn": True}
    found, _ = checks.hold(plan_of([unknown], ["a"], []), "dev")
    check(found == [], f"a role that leaves its computed attributes to apply was refused in the judged plan: {found}")


def test_a_role_that_names_managed_policies_or_an_inline_policy_is_refused_in_the_judged_plan() -> None:
    found, _ = checks.hold(plan_of([role("a", managed_policy_arns=[]), role("b", inline_policy=[{"name": "x"}])], ["a", "b"], []), "dev")
    check(any("aws_iam_role.a" in item and "managed_policy_arns" in item for item in found), f"known managed policies were not refused: {found}")
    check(any("aws_iam_role.b" in item and "inline_policy" in item for item in found), f"a known inline policy was not refused: {found}")


DELIVERY_BOUNDARY = "arn:aws:iam::111111111111:policy/p_code_staging_boundary"


def delivery_plan(listed: dict[str, str]) -> dict[str, Any]:
    """A plan with a project role, a delivery role and the delivery role's key grant; ``listed`` adds to project_role_boundaries."""
    delivery = role("gh", permissions_boundary=DELIVERY_BOUNDARY)
    delivery["address"] = 'aws_iam_role.github["code_staging"]'
    plan = plan_of([role("a"), delivery, inline('data_key["gh_code_staging"]', "gh", "{}")], ["a"], [{"role": "gh", "policy": "{}"}])
    plan["output_changes"]["project_role_boundaries"]["after"].update(listed)
    plan["output_changes"]["project_boundary_policies"]["after"][DELIVERY_BOUNDARY] = "{}"
    return plan


def test_a_delivery_role_is_listed_only_with_the_boundary_that_it_carries() -> None:
    found, _ = checks.hold(delivery_plan({"gh": DELIVERY_BOUNDARY}), "dev")
    check(found == [], f"a delivery role listed with its own boundary was refused: {found}")
    other = "arn:aws:iam::111111111111:policy/p_dev_role_boundary"
    found, _ = checks.hold(delivery_plan({"gh": other}), "dev")
    check(
        found == [f'aws_iam_role.github["code_staging"] carries {DELIVERY_BOUNDARY} but project_role_boundaries lists {other}'],
        f"a delivery role listed with another boundary was not named: {found}",
    )
    found, _ = checks.hold(delivery_plan({"gh": DELIVERY_BOUNDARY, "gone": DELIVERY_BOUNDARY}), "dev")
    check(found == ["project_role_boundaries lists gone, which no planned role has"], f"a listed role that no plan has was not named: {found}")


# Inputs that name a parameter, a secret, the region or the bucket: each is in the text of some policy and in no count of the stack.
POLICY_TEXT_INPUTS = ["airflow_db_password_name", "aws_region", "bls_secret_name", "data_bucket_name", "polaris_root_secret_name"]


def test_an_input_that_is_only_in_policy_text_leaves_the_key_grants_counted(tmp_path: Path) -> None:
    """Terraform plans the stack with secret names, the region and the bucket unknown: the key grants must be the instances of the known plan."""
    stack = fresh_stack(tmp_path)
    variables = terraform_eval.variable_values(stack, checks.STACK_VARIABLES)
    case = next(case for case in matrix.expand_cases(matrix.load_registry(REPO_ROOT)) if case.name == "every_flag")
    root = matrix.build_unknown_root(stack, sorted(variables), variables, (stack / matrix.FIXTURE).read_text(encoding="utf-8"))
    errors, known = root.plan(case, "dev", [])
    check(not errors, f"the known plan failed: {errors}")
    check(any(address.startswith("aws_iam_role_policy.data_key[") for address in known), f"the known plan holds no key grant: {sorted(known)}")
    errors, instances = root.plan(case, "dev", POLICY_TEXT_INPUTS)
    check(not errors, f"the plan with {POLICY_TEXT_INPUTS} unknown failed: {[matrix.diagnostic_text(error) for error in errors]}")
    check(instances == known, f"the plan with {POLICY_TEXT_INPUTS} unknown holds other IAM instances: {sorted(instances ^ known)}")


def omitted_plan(**after: Any) -> dict[str, Any]:
    plan = plan_of([role("a", managed_policy_arns=checks.OMITTED_MANAGED_POLICIES, inline_policy=[], **after)], ["a"], [])
    return plan


def test_managed_policies_that_are_omitted_are_established_by_the_omitted_plan_alone() -> None:
    check(checks.check_omitted(omitted_plan()) == [], f"a role that omits both arguments was refused: {checks.check_omitted(omitted_plan())}")
    found = checks.check_omitted(plan_of([role("a", managed_policy_arns=[], inline_policy=[])], ["a"], []))
    check(any("aws_iam_role.a" in item and "managed_policy_arns" in item for item in found), f"an empty list is not an omitted argument: {found}")
    unknown = role("a", managed_policy_arns=None, inline_policy=[])
    unknown["change"]["after_unknown"] = {"managed_policy_arns": True}
    found = checks.check_omitted(plan_of([unknown], ["a"], []))
    check(any("aws_iam_role.a" in item for item in found), f"a value that is unknown at plan time is not an omitted argument: {found}")
    found = checks.check_omitted(plan_of([role("a", managed_policy_arns=checks.OMITTED_MANAGED_POLICIES, inline_policy=[{"name": "x"}])], ["a"], []))
    check(any("aws_iam_role.a" in item and "inline_policy" in item for item in found), f"a role with an inline policy was not refused: {found}")


@pytest.mark.parametrize("argument", ["inline_policy", "managed_policy_arns"])
def test_a_delivery_role_that_holds_a_grant_itself_is_refused_by_the_omitted_plan(argument: str) -> None:
    omitted = {"inline_policy": [], "managed_policy_arns": checks.OMITTED_MANAGED_POLICIES}
    held = {"inline_policy": [{"name": "x", "policy": "{}"}], "managed_policy_arns": ["arn:aws:iam::aws:policy/AdministratorAccess"]}
    for after, refused in ((omitted, False), ({**omitted, argument: held[argument]}, True)):
        delivery = {**role("gh", **after), "address": 'aws_iam_role.github["ci_image"]'}
        found = checks.check_omitted(plan_of([role("a", **omitted), delivery], ["a"], []))
        named = [item for item in found if 'aws_iam_role.github["ci_image"]' in item and argument in item]
        check(len(found) == len(named) == int(refused), f"a delivery role with {argument} {after[argument]} gave {found}")


def event(run: str, plan: dict[str, Any]) -> dict[str, Any]:
    return {"@testrun": run, "test_plan": plan}


# The inputs of the boundary evaluator (tests/boundary_requests) and the root outputs each one is given; the evaluator echoes them as decided_inputs.
EVALUATOR_INPUTS = {"boundaries": "project_boundary_policies", "role_policies": "project_role_policies", "role_boundaries": "project_role_boundaries"}


def decided(root: dict[str, Any], outside: list[Any] | None = None, run: str | None = None) -> dict[str, Any]:
    """The plan of the boundary evaluator that received the outputs of the root plan event ``root``, with the grants it found outside the boundary.

    ``run`` names the evaluator run; by default it is named after ``root``. The inputs it echoes are always those of ``root``.
    """
    lists: dict[str, dict[str, Any]] = {name: {"after": []} for name in ("grants_outside_boundary", "roles_without_boundary", "unsupported")}
    outputs = root["test_plan"]["output_changes"]
    echoed = {"after": {name: outputs[output]["after"] for name, output in EVALUATOR_INPUTS.items()}, "after_unknown": False}
    changes = {**lists, "grants_outside_boundary": {"after": outside or []}, "grants_checked": {"after": 1}, "decided_inputs": echoed}
    return event(run or matrix.evaluator_run(root["@testrun"]), {"output_changes": changes})


def test_an_argument_that_waits_for_a_computed_value_differs_between_the_two_omitted_runs() -> None:
    omitted = event("omitted", omitted_plan())
    formatted = event("formatted", plan_of([role("a", managed_policy_arns=checks.OMITTED_MANAGED_POLICIES, inline_policy=[{"name": "x"}])], ["a"], []))
    found, _ = matrix.judge_plans([omitted, formatted, decided(omitted), decided(formatted)], "dev", checks.JUDGE)
    check(
        any("aws_iam_role.a" in item and "inline_policy" in item for item in found), f"an inline policy that only the formatted run shows was missed: {found}"
    )
    agreeing = event("formatted", omitted_plan())
    found, _ = matrix.judge_plans([omitted, agreeing, decided(omitted), decided(agreeing)], "dev", checks.JUDGE)
    check(found == [], f"two omitted runs that agree were refused: {found}")


def test_every_root_plan_is_judged_whatever_its_run_is_called() -> None:
    good = plan_of([role("a")], ["a"], [])
    bad = plan_of([role("b"), inline("p", "other", "{}")], ["b"], [])
    found, _ = matrix.judge_plans([event("every_flag_dev", good), event("an_extra_run_with_any_name", bad)], "dev", checks.JUDGE)
    check(any("aws_iam_role_policy.p" in item for item in found), f"a plan of a run with another name was not judged: {found}")
    found, _ = matrix.judge_plans([event("anything", good), decided(event("anything", good))], "dev", checks.JUDGE)
    check(found == [], f"a plan that is fine was refused: {found}")


def test_a_policy_text_on_a_resource_of_any_type_is_held_to_the_list_of_the_secrets() -> None:
    """An endpoint and a topic can carry a policy text too. AWS fills in the one that a resource leaves out, so an unknown text is no finding there."""
    place = "arn:aws:ssm:us-west-2:111111111111:parameter/healthcare_hai_prediction/"

    def carrier(kind: str, resource: str | None, action: str = "ssm:GetParameter") -> dict[str, Any]:
        policy = None if resource is None else json.dumps({"Statement": [{"Effect": "Allow", "Principal": "*", "Action": action, "Resource": resource}]})
        return {"address": f"{kind}.x", "mode": "managed", "type": kind, "change": {"actions": ["create"], "after": {"policy": policy}, "after_unknown": {}}}

    for kind in ("aws_vpc_endpoint", "aws_sns_topic", "aws_sns_topic_policy"):
        for change, refused in (
            (carrier(kind, f"{place}new_password"), True),
            (carrier(kind, "*", "*"), True),
            (carrier(kind, f"{place}redis_password"), False),
            (carrier(kind, "arn:aws:sns:us-west-2:111111111111:alerts", "sns:Publish"), False),
            (carrier(kind, None), False),
        ):
            found = secret_read_grants.read_problems({"resource_changes": [change]}, checks.STACK_VARIABLES)
            check(bool(found) == refused, f"{change['address']} with {change['change']['after']} gave {found}")
            check(all(item.startswith(f"{kind}.x reads ") for item in found), f"the finding does not name the resource: {found}")


OUTSIDE_GRANT = json.dumps({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::outside/*"}]})


def test_the_grants_of_every_root_plan_are_decided_by_the_boundary_evaluator() -> None:
    good = event("plan", plan_of([role("a")], ["a"], []))
    extra = event("extra_root_plan", plan_of([role("a"), inline("p", "a", OUTSIDE_GRANT)], ["a"], [{"role": "a", "policy": OUTSIDE_GRANT}]))
    found, _ = matrix.judge_plans([good, decided(good), extra], "dev", checks.JUDGE)
    check(any("extra_root_plan" in item and "boundary evaluator" in item for item in found), f"a root plan whose grants nothing decided passed: {found}")
    found, _ = matrix.judge_plans([good, decided(good), extra, decided(extra, ["a: ssm:GetParameter"])], "dev", checks.JUDGE)
    check(any("grants_outside_boundary" in item for item in found), f"a grant outside the boundary of an extra root plan passed: {found}")
    found, _ = matrix.judge_plans([good, decided(good)], "dev", checks.JUDGE)
    check(found == [], f"a root plan that its evaluator decided was refused: {found}")


def test_an_evaluator_is_bound_to_the_plan_whose_outputs_it_received_not_to_its_run_name() -> None:
    good = event("plan", plan_of([role("a")], ["a"], []))
    extra = event("extra_root_plan", plan_of([role("a"), inline("p", "a", OUTSIDE_GRANT)], ["a"], [{"role": "a", "policy": OUTSIDE_GRANT}]))
    wired_to_first = decided(good, run=matrix.evaluator_run("extra_root_plan"))
    found, _ = matrix.judge_plans([good, decided(good), extra, wired_to_first], "dev", checks.JUDGE)
    check(
        any("extra_root_plan" in item and "boundary evaluator" in item for item in found),
        f"an evaluator named for the extra plan but given the first plan's outputs decided the extra plan: {found}",
    )
    found, _ = matrix.judge_plans([good, extra, decided(extra, run="any_name"), decided(good, run="another_name")], "dev", checks.JUDGE)
    check(found == [], f"evaluators bound by their inputs were refused for their run names: {found}")
    unknown = decided(good)
    unknown["test_plan"]["output_changes"]["decided_inputs"] = {"after": None, "after_unknown": True}
    found, _ = matrix.judge_plans([good, unknown], "dev", checks.JUDGE)
    check(any("boundary evaluator" in item for item in found), f"an evaluator whose inputs are unknown at plan time decided a plan: {found}")


def made_runs(*extra: dict[str, Any]) -> list[dict[str, Any]]:
    """The events of a case whose generated runs all passed: each root plan, the evaluator of each, then ``extra`` and the summary."""
    roots = [event(run, omitted_plan()) for run in matrix.ROOT_RUNS]
    summary = {"test_summary": {"passed": 2 * len(roots), "failed": 0, "errored": 0}}
    return [*roots, *(decided(root) for root in roots), *extra, summary]


def judged(status: int, events: list[dict[str, Any]], refused: dict[str, Any] | None = None) -> matrix.Planned:
    return matrix.judge_case(matrix.Case("review", {}), "dev", status, events, checks.JUDGE, {"refused": refused or {}})


def test_a_case_whose_runs_all_passed_is_planned_with_no_problem() -> None:
    result = judged(0, made_runs())
    check(result.planned and result.problems == [], f"a case whose runs all passed was not planned cleanly: {result}")


def test_an_error_of_any_run_or_of_the_file_fails_the_case() -> None:
    extra = {"@testrun": "extra_root_plan", "diagnostic": {"severity": "error", "summary": "Invalid value for variable"}}
    result = judged(1, made_runs(extra))
    check(any("extra_root_plan" in item and "Invalid value for variable" in item for item in result.problems), f"an extra run's error passed: {result}")
    file_level = {"diagnostic": {"severity": "error", "summary": "Module not installed"}}
    result = judged(1, made_runs(file_level))
    check(any("Module not installed" in item for item in result.problems), f"an error of the test file passed: {result}")


def test_a_failed_status_fails_the_case_without_a_diagnostic() -> None:
    result = judged(1, made_runs())
    check(any("status 1" in item for item in result.problems), f"a test file that ended with status 1 passed: {result}")


def test_a_declared_refusal_with_an_error_of_another_run_is_a_problem() -> None:
    refusal = {"@testrun": "plan", "diagnostic": {"severity": "error", "summary": "Invalid value for variable", "detail": "The review needs x."}}
    other = {"@testrun": "extra_root_plan", "diagnostic": {"severity": "error", "summary": "Unsupported argument"}}
    declared = {"review": {"precondition": "The review needs x.", "why": "a stand-in"}}
    check(judged(1, [refusal], declared).problems == [], "a declared refusal alone is a problem")
    result = judged(1, [refusal, other], declared)
    check(any("extra_root_plan" in item and "Unsupported argument" in item for item in result.problems), f"another run's error passed a refusal: {result}")


def test_a_plan_with_no_known_outputs_is_refused_whatever_its_run_is_called() -> None:
    found, _ = matrix.judge_plans([event("whatever", {"resource_changes": [role("a")], "output_changes": {}})], "dev", checks.JUDGE)
    check(found, "a plan that holds no decision outputs passed")


def test_each_boundary_size_is_held_in_every_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    real = run_policy_e2e.render_template

    def inflated(text: str, values: dict[str, str], names: dict[str, Any] | None = None, *, check_size: bool = True) -> Any:
        document = real(text, values, names, check_size=check_size)
        if values["ENVIRONMENT"] != "dev":
            return document
        padding = {"Sid": "Padding", "Effect": "Deny", "Action": "sns:Publish", "Resource": "x" * 7000}
        return {**document, "Statement": [*document["Statement"], padding]}

    monkeypatch.setattr(run_policy_e2e, "render_template", inflated)
    found = run_policy_e2e.check_boundary_sizes()
    check(found and all("(dev)" in item for item in found), f"a boundary that is over the limit only in dev was not reported for dev alone: {found}")
    sizes = run_policy_e2e.boundary_sizes()
    check(set(sizes) == {"dev", "prod"} and all(isinstance(value, dict) for value in sizes.values()), f"the sizes are not kept for each environment: {sizes}")


def test_the_reviewed_preparation_fits_every_family_boundary_in_every_environment_and_the_sizes_are_reported() -> None:
    sizes = run_policy_e2e.boundary_sizes()
    families = {f"healthcare_hai_prediction_{family}_boundary_policy" for family in ("role", "host", "launch", "catalog", "ingest")}
    check(set(sizes) == {"dev", "prod"} and all(families <= set(found) for found in sizes.values()), f"a family or an environment is not sized: {sizes}")
    check(run_policy_e2e.check_boundary_sizes() == [], f"the reviewed preparation is over the limit: {sizes}")


def test_the_longest_name_sizes_of_the_boundary_templates_are_held_in_every_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    real = run_policy_e2e.render_template

    def recording(text: str, values: dict[str, str], names: dict[str, Any] | None = None, *, check_size: bool = True) -> Any:
        seen.append(values["ENVIRONMENT"])
        return real(text, values, names, check_size=check_size)

    monkeypatch.setattr(run_policy_e2e, "render_template", recording)
    run_policy_e2e.check_sizes()
    check({"dev", "prod"} <= set(seen), f"check_sizes rendered only {sorted(set(seen))}")


def test_the_registry_is_not_changed_by_expanding_it() -> None:
    registry = small_registry()
    before = copy.deepcopy(registry)
    matrix.expand_cases(registry)
    check(registry == before, "expanding the registry changed it")


def test_no_second_list_of_the_inputs_of_the_largest_plan_remains() -> None:
    check(not hasattr(matrix, "EVERY_FLAG_INPUTS"), "role_boundary_matrix holds a list of flag inputs beside the registry")
    check(not hasattr(matrix, "gating") and not hasattr(terraform_eval, "graph_dependencies"), "the inference of the inputs from the plan graph remains")
    fixture = (REPO_ROOT / "infra/iam/tests" / Path(matrix.FIXTURE).name).read_text(encoding="utf-8")
    check('\nrun "' not in fixture, "the fixture holds a run: the registry is the only list of the planned states")


def test_the_unknown_input_wrapper_gives_every_input_its_value_or_an_unknown_value() -> None:
    main = matrix.wrapper_main(["serve_prepared", "review-extra-flag"])
    check(
        'serve_prepared = contains(var.unknown, "serve_prepared") ? terraform_data.unknown.output : var.inputs["serve_prepared"]' in main,
        f"no input switch: {main}",
    )
    check('review-extra-flag = contains(var.unknown, "review-extra-flag")' in main, f"an input with a hyphen is missing from the wrapper: {main}")
    check("jsondecode(timestamp())" in main, "the unknown value is not an unknown value of any type")


@pytest.mark.parametrize("name", [Path(matrix.FIXTURE).name, Path(checks.BOUNDARIES_TEST).name, Path(checks.PREPARATION_TEST).name])
def test_the_grant_plans_mock_no_resource_whose_arn_a_grant_could_name(name: str) -> None:
    text = (REPO_ROOT / "infra/iam/tests" / name).read_text(encoding="utf-8")
    mocked = re.findall(r'mock_resource "([^"]+)"', text)
    check(set(mocked) <= {"aws_iam_role"}, f"{name} mocks a resource that is no role, so a grant that names its ARN is decided on a mock value: {mocked}")
    targets = re.findall(r"target\s*=\s*(\S+)", text)
    check(
        all(target.startswith("aws_iam_policy.bronze_writer[") or target == "aws_iam_policy.airflow_launch_lineage_read[0]" for target in targets),
        f"{name} overrides a resource that is no managed policy, so a grant that names it is decided on a mock value: {targets}",
    )


def test_a_refusal_that_names_no_environment_is_a_problem() -> None:
    registry = small_registry()
    registry["refused"] = {"flag_a=false": {"precondition": "text", "why": "x", "environments": []}}
    found = problems_of(registry)
    check(any("flag_a=false" in item and "names no environment" in item for item in found), f"a refusal with an empty environment list passed: {found}")
    registry["refused"] = {"flag_a=false": {"precondition": "text", "why": "x", "environments": "dev"}}
    found = problems_of(registry)
    check(any("flag_a=false" in item and "names no environment" in item for item in found), f"a refusal whose environments is no list passed: {found}")
    registry["refused"] = {"flag_a=false": {"precondition": "text", "why": "x", "environments": ["dev"]}}
    check(problems_of(registry) == [], f"a refusal in one supported environment is a problem: {problems_of(registry)}")


def test_a_domain_of_numbers_is_not_the_domain_of_a_flag() -> None:
    registry = small_registry()
    registry["inputs"]["flag_a"] = [0, 1]
    found = problems_of(registry)
    check(any("flag_a" in item and "is not in its domain" in item for item in found), f"the domain [0, 1] passed for a flag whose default is false: {found}")
    check(any("flag_a" in item and "outside its domain" in item for item in found), f"a case that sets a flag true passed the domain [0, 1]: {found}")
    registry = small_registry()
    registry["inputs"]["flag_a"] = [False, 0, True]
    found = problems_of(registry)
    check(not any("lists a value twice" in item for item in found), f"false and 0 are not the same value: {found}")


def provider_stack(tmp_path: Path, main: str, extra: dict[str, str] | None = None) -> Path:
    stack = tmp_path / "stack"
    stack.mkdir()
    (stack / "main.tf").write_text(main, encoding="utf-8")
    for name, text in (extra or {}).items():
        (stack / name).write_text(text, encoding="utf-8")
    return stack


def test_a_provider_block_at_the_end_of_a_file_without_a_newline_is_removed(tmp_path: Path) -> None:
    stack = provider_stack(tmp_path, 'locals {\n  a = 1\n}\n\nprovider "aws" {\n  region = "us-west-2"\n}')
    matrix.strip_providers(stack)
    text = (stack / "main.tf").read_text(encoding="utf-8")
    check("provider" not in text and "a = 1" in text, f"the provider block at the end of the file was not removed: {text!r}")


def test_a_provider_block_in_a_terraform_json_file_fails_the_unknown_input_plans(tmp_path: Path) -> None:
    extra = {"extra.tf.json": json.dumps({"provider": {"aws": [{"alias": "extra", "region": "us-west-2"}]}})}
    stack = provider_stack(tmp_path, 'provider "aws" {\n  region = "us-west-2"\n}\n', extra)
    with pytest.raises(terraform_eval.TerraformError, match="extra.tf.json"):
        matrix.strip_providers(stack)


class StubRoot:
    """A stand-in for the wrapper root: the plan fails with ``count`` when ``rule`` says so and with another error when it says ``other``."""

    def __init__(self, rule: Callable[[set[str]], str | None]) -> None:
        self.rule = rule

    def plan(self, case: matrix.Case, environment: str, unknown: Sequence[str]) -> tuple[list[dict[str, Any]], set[str]]:
        outcome = self.rule(set(unknown))
        if outcome == "count":
            return [{"summary": "Invalid count argument", "detail": "unknown"}], {"aws_iam_role.a"}
        if outcome == "other":
            return [{"summary": "Unsupported argument", "detail": "a stand-in"}], {"aws_iam_role.a"}
        return [], {"aws_iam_role.a"}


UNDECLARED = ["a", "u1", "b", "c", "u2", "d"]


def explained(rule: Callable[[set[str]], str | None]) -> list[str]:
    culprits = matrix.Culprits(cast(matrix.UnknownRoot, StubRoot(rule)), UNDECLARED)
    return culprits.explain(matrix.Case("defaults", {}), "dev", {"aws_iam_role.a"})


def test_two_inputs_that_change_a_count_only_together_are_reported_as_an_interaction() -> None:
    found = explained(lambda unknown: "count" if {"u1", "u2"} <= unknown else None)
    check(not any(item.startswith("var.") for item in found), f"each input of an interaction was blamed alone: {found}")
    check(any("together" in item and "var.u1" in item and "var.u2" in item for item in found), f"the interaction was not reported: {found}")


def test_one_input_that_changes_a_count_is_named_alone() -> None:
    found = explained(lambda unknown: "count" if "u2" in unknown else None)
    check(len(found) == 1 and found[0].startswith("var.u2 can change the IAM instances"), f"the one input was not named alone: {found}")


def test_only_the_inputs_that_interact_are_named() -> None:
    found = explained(lambda unknown: "count" if {"a", "c"} <= unknown else None)
    check(len(found) == 1 and re.findall(r"var\.(\w+)", found[0]) == ["a", "c"], f"inputs that do not interact were named: {found}")


def test_a_plan_error_of_a_half_that_is_no_count_error_is_reported_not_blamed() -> None:
    found = explained(lambda unknown: "count" if unknown == set(UNDECLARED) else "other" if "b" in unknown else None)
    check(any("with inputs unknown cannot be made" in item for item in found), f"the plan error of a half was dropped: {found}")
    check(not any(item.startswith("var.") for item in found), f"an input was blamed for a plan error that is no count error: {found}")


def preparation_drift(registry: dict[str, Any], preparation: Path, defaults: dict[str, Any], environment: str) -> dict[str, tuple[Any, Any]]:
    """Each input that the preparation file controls and that the plan of reviewed_preparation in ``environment`` takes with another value: (planned,
    rendered for that environment)."""
    project = checks.STACK_VARIABLES["project_name"]
    identity = {**checks.STACK_VARIABLES, "environment": environment, "aws_profile": f"{project}_{environment}"}
    rendered = renderer.derive_environment_inputs(
        renderer.load_preparation(identity["data_bucket_name"], preparation), identity, data_key=renderer.stand_in_data_key
    )
    planned = matrix.case_variables(matrix.Case("reviewed_preparation", matrix.profile_inputs(registry["profiles"], "reviewed_preparation")), environment)
    names = (renderer.PREPARATION_NAMES | renderer.OPTIONAL_PREPARATION_NAMES) - set(renderer.DERIVED_PREPARATION_FLAGS)
    planned["data_key_services"] = renderer.selected_services(planned["data_key_services"])  # a set in Terraform: the renderer sorts it too
    pairs = {name: (planned.get(name, defaults.get(name)), rendered.get(name, defaults.get(name))) for name in sorted(names)}
    return {name: pair for name, pair in pairs.items() if json.dumps(pair[0], sort_keys=True) != json.dumps(pair[1], sort_keys=True)}


def test_the_reviewed_preparation_profile_is_the_rendered_preparation_in_every_environment(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    defaults = terraform_eval.variable_values(stack, checks.STACK_VARIABLES)
    environments = terraform_eval.console_json(stack, "local.supported_environments", checks.STACK_VARIABLES)
    check(set(environments) == {"dev", "prod"}, f"the stack supports other environments than the test expects: {environments}")
    registry = matrix.load_registry(REPO_ROOT)
    committed = REPO_ROOT / "config/aws/iam_preparation.json"
    for environment in environments:
        drift = preparation_drift(registry, committed, defaults, environment)
        check(not drift, f"the {environment} plan of reviewed_preparation differs from {committed.relative_to(REPO_ROOT)} (planned, rendered): {drift}")
    document = json.loads(committed.read_text(encoding="utf-8"))
    changed = tmp_path / "iam_preparation.json"
    changed.write_text(json.dumps({**document, "job_endpoints_enabled": not document["job_endpoints_enabled"]}), encoding="utf-8")
    drift = preparation_drift(registry, changed, defaults, "prod")
    check(set(drift) == {"job_endpoints_enabled"}, f"a flag changed in the preparation file was not reported as drift: {drift}")
    # The guide adds the root volume first and the budget alerts last. Terraform takes a set, so the written order is no drift, but another service is.
    services, profile = ["host_root", "budget_alerts"], registry["profiles"]["reviewed_preparation"]["set"]
    profile["data_key_services"] = services[:1]
    changed.write_text(json.dumps({**document, "data_key_services": services}), encoding="utf-8")
    drift = preparation_drift(registry, changed, defaults, "prod")
    check(set(drift) == {"data_key_services"}, f"services added to the preparation file alone were not reported as drift: {drift}")
    profile["data_key_services"] = services
    drift = preparation_drift(registry, changed, defaults, "prod")
    check(not drift, f"both files hold the services in the order of the guide, but the test reports drift: {drift}")


def test_the_script_defect_copy_leaves_state_and_variable_files_out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "repository"
    for relative in policy_script_defects.COPIED:
        (source / relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO_ROOT / relative, source / relative)
    shutil.copytree(REPO_ROOT / "infra/iam", source / "infra/iam", ignore=shutil.ignore_patterns(".terraform", "__pycache__"), dirs_exist_ok=True)
    planted = ("terraform.tfstate", "terraform.tfstate.backup", "review.auto.tfvars.json", "review.tfvars", "prod.tfvars")
    for name in planted:
        (source / "infra/iam" / name).write_text('{"review_marker": "synthetic"}', encoding="utf-8")
    monkeypatch.setattr(policy_script_defects, "REPO_ROOT", source)
    monkeypatch.setattr(policy_script_defects, "DEFECTS", ())
    monkeypatch.setattr(policy_script_defects, "run_tests", lambda workspace, test=None, timeout=0.0: (0, "stub"))
    policy_script_defects.run_script_defects(tmp_path / "scratch")
    baseline = tmp_path / "scratch" / "baseline" / "infra" / "iam"
    check(
        not [name for name in planted if (baseline / name).exists()],
        f"state or variable files reached the baseline: {sorted(path.name for path in baseline.iterdir())}",
    )
    check((baseline / "project_boundaries.tf").is_file() and (baseline / "boundary").is_dir(), "the stack itself was not copied")


def test_a_failed_plan_test_reports_the_errors_of_its_failed_runs_and_not_those_of_its_expected_failures() -> None:
    def ended(run: str, status: str) -> dict[str, Any]:
        return {"@testrun": run, "type": "test_run", "test_run": {"run": run, "progress": "complete", "status": status}}

    events = [
        {"@testrun": "refused_as_expected", "diagnostic": {"severity": "error", "summary": "Invalid value for variable", "detail": "x" * 700}},
        ended("refused_as_expected", "pass"),
        {"@testrun": "at_the_end", "diagnostic": {"severity": "error", "summary": "Missing expected failure"}},
        ended("at_the_end", "fail"),
        {"test_summary": {"passed": 1, "failed": 1, "errored": 0}},
    ]
    found = checks.test_problems("tests/x.tftest.hcl", 1, events)
    check(len(found) == 1 and "Missing expected failure" in found[0] and "Invalid value for variable" not in found[0], f"wrong errors reported: {found}")


def test_a_plan_test_whose_expected_failure_is_missing_names_that_error(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    preamble = (stack / matrix.FIXTURE).read_text(encoding="utf-8")
    run = 'run "review_expected_refusal" {\n  command = plan\n\n  variables {\n    pseudonym_key_prefix = "/pk_"\n  }\n\n'
    (stack / "tests/review_missing.tftest.hcl").write_text(f"{preamble}\n{run}  expect_failures = [var.pseudonym_key_prefix]\n}}\n", encoding="utf-8")
    found = checks.check_test(checks.Workspace(stack.parents[1], ()), "tests/review_missing.tftest.hcl")
    check(len(found) == 1 and "Missing expected failure" in found[0], f"the missing expected failure is not reported: {found}")


READER_POLICY = 'policy = templatefile("${path.module}/role_policies/reader.json", local.role_policy_inputs)'
OUTSIDE_READER_GRANT = (
    'jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "ssm:GetParameter", '
    'Resource = "arn:aws:ssm:us-west-2:111111111111:parameter/review_outside/token" }] })'
)


def test_a_root_plan_whose_evaluator_reads_another_plan_is_undecided_in_a_real_plan(tmp_path: Path) -> None:
    """Terraform plans an added root run with a grant outside its boundary; its evaluator run carries its name but reads the first plan's outputs."""
    stack = fresh_stack(tmp_path)
    roles = stack / "roles.tf"
    text = roles.read_text(encoding="utf-8")
    check(text.count(READER_POLICY) == 1, "the reader policy line moved")
    granted = text.replace(READER_POLICY, f"policy = var.review_extra_grant ? {OUTSIDE_READER_GRANT} : {READER_POLICY.removeprefix('policy = ')}")
    roles.write_text(granted + '\nvariable "review_extra_grant" {\n  type    = bool\n  default = false\n}\n', encoding="utf-8")
    case = matrix.Case("defaults", {})
    extra = '\nrun "extra_root_plan" {\n  command = plan\n\n  variables {\n    review_extra_grant = true\n  }\n}\n'
    name = "tests/review_extra_root.tftest.hcl"
    base = matrix.case_file((stack / matrix.FIXTURE).read_text(encoding="utf-8"), case, "dev") + extra
    registry = matrix.load_registry(REPO_ROOT)
    outcomes = {}
    for label, evaluator in (
        ("paired", matrix.evaluator_block("extra_root_plan")),
        ("wired to the first plan", matrix.evaluator_block("extra_root_plan").replace("run.extra_root_plan.", "run.plan.")),
    ):
        (stack / name).write_text(base + evaluator, encoding="utf-8")
        terraform_eval.initialize(stack)
        status, events = terraform_eval.test_events(stack, name)
        outcomes[label] = matrix.judge_case(case, "dev", status, events, checks.JUDGE, registry)
    paired, miswired = outcomes["paired"], outcomes["wired to the first plan"]
    check(any("grants_outside_boundary" in item for item in paired.problems), f"the paired evaluator missed the outside grant: {paired.problems}")
    check(
        any("extra_root_plan is decided by no boundary evaluator" in item for item in miswired.problems),
        f"an evaluator given the first plan's outputs decided the added plan: planned={miswired.planned} problems={miswired.problems}",
    )
