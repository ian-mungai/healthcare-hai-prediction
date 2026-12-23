"""The catalog family boundary and the bronze role's own policy each keep the pseudonym key create-once and tagged, without the other's help.

The cases render the real files (the catalog boundary template through the production renderer, the bronze key policy template through ``string.Template``
as the Terraform plan does) and decide requests with the repository's IAM evaluator. A boundary is decided alone, so a wide role with no Deny of its own is
modeled by evaluating the boundary document by itself. Every value is synthetic.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from string import Template
from typing import Any

import pytest

from infra.iam.scripts import render_policy
from scripts.infrastructure.policy_evaluator import build_request, decide, decide_bounded
from tests.support import SYNTHETIC_DATA_KEY, check

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "healthcare_hai_prediction"
VALUES = {
    "AWS_REGION": "us-west-2",
    "AWS_ACCOUNT_ID": "111111111111",
    "PROJECT_NAME": PROJECT,
    "ENVIRONMENT": "dev",
    "DATA_BUCKET_NAME": "example-bucket",
    "DATA_KEY_ARN": SYNTHETIC_DATA_KEY,
}
KEY = f"arn:aws:ssm:us-west-2:111111111111:parameter/{PROJECT}/pseudonym_key_v1"
NEXT_KEY = KEY.replace("_v1", "_v2")
OTHER = KEY.replace("pseudonym_key_v1", "redis_password")


def boundary() -> dict[str, Any]:
    text = (ROOT / "infra/iam/boundary/healthcare_hai_prediction_catalog_boundary_policy.json").read_text()
    names: dict[str, list[str]] = {placeholder: [] for placeholder in render_policy.BOUNDARY_PLACEHOLDERS}
    names["BOUNDARY_PSEUDONYM_KEY_NAME"] = [f"/{PROJECT}/pseudonym_key_v1"]
    return render_policy.render_template(text, VALUES, names)


def role() -> dict[str, Any]:
    text = (ROOT / "infra/iam/owner_policies/bronze_writer_pseudonym_key.json").read_text()
    return dict(json.loads(Template(text).substitute({"PSEUDONYM_KEY_ARN": KEY, "PROJECT_NAME": PROJECT})))


def without_deny(document: dict[str, Any]) -> dict[str, Any]:
    changed = copy.deepcopy(document)
    changed["Statement"] = [statement for statement in changed["Statement"] if statement["Effect"] != "Deny"]
    check(len(changed["Statement"]) < len(document["Statement"]), "the role policy must hold a Deny to remove")
    return changed


CREATES = [
    ("with Overwrite=false", {"ssm:Overwrite": "false"}, True),
    ("without saying Overwrite", {}, False),
    ("with Overwrite=true", {"ssm:Overwrite": "true"}, False),
    ("with Overwrite=True", {"ssm:Overwrite": "True"}, False),
    ("with Overwrite=TRUE", {"ssm:Overwrite": "TRUE"}, False),
    ("with another Overwrite value", {"ssm:Overwrite": "maybe"}, False),
]


@pytest.mark.parametrize(("label", "extra", "allowed"), CREATES)
def test_the_boundary_alone_allows_only_a_create_that_says_overwrite_false(label: str, extra: dict[str, str], allowed: bool) -> None:
    decision = decide([boundary()], build_request("ssm:PutParameter", KEY, extra=extra))
    check(decision.allowed == allowed, f"the boundary alone must {'allow' if allowed else 'refuse'} a create {label}: {decision}")


@pytest.mark.parametrize(("label", "extra", "allowed"), CREATES)
def test_the_role_policy_alone_allows_only_a_create_that_says_overwrite_false_even_without_its_deny(label: str, extra: dict[str, str], allowed: bool) -> None:
    decision = decide([without_deny(role())], build_request("ssm:PutParameter", KEY, extra=extra))
    check(decision.allowed == allowed, f"the role policy without its Deny must {'allow' if allowed else 'refuse'} a create {label}: {decision}")


@pytest.mark.parametrize(("label", "extra", "allowed"), CREATES)
def test_a_role_without_its_deny_is_still_refused_an_overwrite_by_the_boundary(label: str, extra: dict[str, str], allowed: bool) -> None:
    """The role keeps a wide Allow of its own (no Deny, no condition): the boundary alone decides, as in the bounded family cases."""
    wide = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "ssm:PutParameter", "Resource": "*"}]}
    decision = decide_bounded([wide], [boundary()], build_request("ssm:PutParameter", KEY, extra=extra))
    check(decision.allowed == allowed, f"a wide role under the boundary must {'be allowed' if allowed else 'be refused'} a create {label}: {decision}")


def test_neither_layer_allows_another_key_version_or_parameter() -> None:
    for resource in (NEXT_KEY, OTHER):
        for document in (boundary(), without_deny(role())):
            check(
                not decide([document], build_request("ssm:PutParameter", resource, extra={"ssm:Overwrite": "false"})).allowed,
                f"no other name may be created: {resource}",
            )


TAGS = [
    ("the project tag", {"Project": PROJECT}, True),
    ("another project value", {"Project": "other"}, False),
    ("another tag key only", {"Owner": PROJECT}, False),
]


@pytest.mark.parametrize(("label", "tags", "allowed"), TAGS)
def test_the_boundary_and_the_role_tag_the_key_with_the_project_tag_only(label: str, tags: dict[str, str], allowed: bool) -> None:
    for name, document in (("boundary", boundary()), ("role policy", role())):
        decision = decide([document], build_request("ssm:AddTagsToResource", KEY, tags=tags))
        check(decision.allowed == allowed, f"the {name} must {'allow' if allowed else 'refuse'} tagging with {label}: {decision}")


def test_the_role_policy_also_refuses_a_second_tag_key_beside_the_project_tag() -> None:
    decision = decide([role()], build_request("ssm:AddTagsToResource", KEY, tags={"Project": PROJECT, "Owner": "x"}))
    check(not decision.allowed, f"the role policy limits the tag keys to Project: {decision}")


def test_neither_layer_tags_another_parameter_or_untags_the_key() -> None:
    for document in (boundary(), role()):
        check(not decide([document], build_request("ssm:AddTagsToResource", OTHER, tags={"Project": PROJECT})).allowed, "another parameter must not be tagged")
        check(not decide([document], build_request("ssm:RemoveTagsFromResource", KEY, tags={"Project": PROJECT})).allowed, "the key must not be untagged")
