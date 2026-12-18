"""The owner's IAM policy scripts, run against an in-memory IAM with synthetic values: no AWS call is possible."""

from __future__ import annotations

import argparse
import contextlib
import copy
import io
import json
import os
import re
import shutil
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ParamValidationError

from infra.iam.scripts import manage_policies, render_policy
from scripts.infrastructure import role_boundary_checks, secret_store, terraform_eval
from scripts.infrastructure.policy_evaluator import Request, as_list, decide, decide_bounded
from scripts.infrastructure.render_project_config import ConfigurationError
from scripts.process import run_command
from tests.support import check

REPO_ROOT = Path(__file__).resolve().parents[1]
PROJECT = "example_project"
ACCOUNT = "111111111111"
# A fake account ID of another owner (twelve 2s), built at run time like run_checks_e2e.py's fake IDs; ACCOUNT is the exempt synthetic ID.
FOREIGN_ACCOUNT = "2" * 12
USER = f"{PROJECT}_dev"
ENV = {
    "AWS_ACCOUNT_ID": ACCOUNT,
    "AWS_PROFILE": USER,
    "AWS_REGION": "eu-west-1",
    "ENVIRONMENT": "dev",
    "PROJECT_NAME": PROJECT,
    "S3_BUCKET": "example-project-ci-bucket",
}
TEMPLATE_SERVICES = sorted(render_policy.template_service(path.stem) for path in (REPO_ROOT / "infra/iam/policies").glob("*_policy.json"))


def no_such_entity(operation: str) -> ClientError:
    return ClientError({"Error": {"Code": "NoSuchEntity", "Message": "x"}}, operation)


class Paginator:
    def __init__(self, iam: FakeIam, operation: str, fetch: Callable[..., list[dict[str, Any]]], key: str) -> None:
        self.iam, self.operation, self.fetch, self.key = iam, operation, fetch, key

    def paginate(self, **arguments: Any) -> list[dict[str, Any]]:
        self.iam.read(self.operation, arguments)
        items = self.fetch(**arguments)
        return [{self.key: items[:2]}, {self.key: items[2:]}]


class MarkerPaginator:
    """Follow IsTruncated and Marker as botocore's IAM paginators do, calling the fake's own list method for each page."""

    def __init__(self, iam: FakeIam, operation: str, call: Callable[..., dict[str, Any]]) -> None:
        self.iam, self.operation, self.call = iam, operation, call

    def paginate(self, **arguments: Any) -> list[dict[str, Any]]:
        self.iam.read(self.operation, arguments)
        pages = [self.call(**arguments)]
        while pages[-1]["IsTruncated"]:
            pages.append(self.call(**arguments, Marker=pages[-1]["Marker"]))
        return pages


class FakeIam:
    """A small in-memory IAM: policies with versions, groups with attachments and one user."""

    def __init__(self, user_exists: bool = True) -> None:
        self.user_exists = user_exists
        self.policies: dict[str, dict[str, Any]] = {}
        self.groups: dict[str, set[str]] = {}
        self.members: dict[str, set[str]] = {USER: set()}
        self.group_users: dict[str, set[str]] = {}
        self.group_inline: dict[str, set[str]] = {}
        self.aws_managed: set[str] = set()
        self.user_policies: dict[str, set[str]] = {USER: set()}
        self.user_inline: dict[str, set[str]] = {USER: set()}
        self.role_policies: dict[str, set[str]] = {}
        self.role_inline: dict[str, set[str]] = {}
        # The policy a user or role uses as its permissions boundary: IAM lists these entities with the attached ones unless a usage filter is passed.
        self.user_boundary: dict[str, str] = {}
        self.role_boundary: dict[str, str] = {}
        self.calls: list[str] = []
        self.fail_on: set[str] = set()
        # The list reads in order (the operation, and the operation with its target), the reads that fail (an operation, or an operation and its target
        # as "operation target") and what another administrator does at one write of the run.
        self.reads: list[str] = []
        self.read_targets: list[str] = []
        self.fail_reads: set[str] = set()
        # The IAM path of a policy: the ARN of a policy under a path holds it, and IAM resolves a policy by that ARN only.
        self.policy_path: dict[str, str] = {}
        # Listings of policies that exist under another IAM path with the name of a policy of the project.
        self.extra_listings: list[dict[str, Any]] = []
        self.on_write: dict[str, Callable[[], object]] = {}
        # What another administrator does during a read: called with the operation, its target and how many times that read has run, before it answers.
        self.read_hook: Callable[[str, str, int], None] | None = None
        self.read_counts: dict[str, int] = {}
        # What another administrator does while a policy version is read: called with the policy's name before the document is returned.
        self.version_hook: Callable[[str], None] | None = None
        # The items per page of list_policy_versions and list_entities_for_policy. IAM may truncate these below MaxItems, so None (one page) is
        # only the default; a test sets a size to put items on later pages.
        self.page_size: int | None = None
        # The creation time IAM records for each version it makes; a test sets it to the time of the versions already there to tie them.
        self.version_time = datetime(2026, 2, 1, tzinfo=UTC)
        self.highest: dict[str, int] = {}

    def arn(self, name: str) -> str:
        return f"arn:aws:iam::{ACCOUNT}:policy{self.policy_path.get(name, '/')}{name}"

    def name_of(self, arn: str) -> str:
        """The policy that has this ARN. IAM knows a policy by its ARN with its path, so any other ARN names no policy."""
        for name in self.policies:
            if self.arn(name) == arn:
                return name
        raise no_such_entity("policy")

    def read(self, operation: str, arguments: dict[str, Any]) -> None:
        """Count a list call and fail it when a test made it fail."""
        target = arguments.get("GroupName") or arguments.get("UserName") or arguments.get("RoleName") or arguments.get("PolicyArn", "").rsplit("/", 1)[-1]
        self.reads.append(operation)
        self.read_targets.append(f"{operation} {target}".strip())
        self.read_counts[f"{operation} {target}"] = count = self.read_counts.get(f"{operation} {target}", 0) + 1
        if self.read_hook is not None:
            self.read_hook(operation, target, count)
        if operation in self.fail_reads or f"{operation} {target}" in self.fail_reads:
            raise ClientError({"Error": {"Code": "Throttling", "Message": "simulated"}}, operation)

    def add_policy(self, name: str, document: dict[str, Any], versions: int = 1) -> None:
        now = datetime(2026, 1, 1, tzinfo=UTC)
        self.policies[name] = {
            "versions": [
                {"VersionId": f"v{index + 1}", "IsDefaultVersion": index == versions - 1, "CreateDate": now + timedelta(days=index)}
                for index in range(versions)
            ]
        }
        self.policies[name]["document"] = document
        self.highest[name] = versions

    def next_version(self, name: str) -> str:
        """The identifier of the next version of a policy: one number above every version the policy has had, deleted ones included."""
        listed = [int(version["VersionId"].removeprefix("v")) for version in self.policies[name]["versions"]]
        self.highest[name] = max([self.highest.get(name, 0), *listed]) + 1
        return f"v{self.highest[name]}"

    def add_version(self, name: str, created: datetime) -> str:
        """Another administrator adds a version that is not the default: the stored document and the default version stay the same."""
        version_id = self.next_version(name)
        self.policies[name]["versions"].append({"VersionId": version_id, "IsDefaultVersion": False, "CreateDate": created})
        return version_id

    def get_paginator(self, name: str) -> Paginator | MarkerPaginator:
        listing: dict[str, tuple[str, Callable[..., list[Any]]]] = {
            "list_policies": ("Policies", self.local_policies),
            "get_group": ("Users", self.users_of_group),
            "list_attached_group_policies": ("AttachedPolicies", lambda GroupName: [self.attachment(n) for n in sorted(self.groups[GroupName])]),
            "list_group_policies": ("PolicyNames", lambda GroupName: sorted(self.group_inline.get(GroupName, set()))),
            "list_groups_for_user": ("Groups", lambda UserName: [{"GroupName": g} for g in sorted(self.members.get(UserName, set()))]),
            "list_attached_user_policies": ("AttachedPolicies", lambda UserName: [self.attachment(n) for n in sorted(self.user_policies.get(UserName, set()))]),
            "list_user_policies": ("PolicyNames", lambda UserName: sorted(self.user_inline.get(UserName, set()))),
            "list_attached_role_policies": ("AttachedPolicies", lambda RoleName: [self.attachment(n) for n in sorted(self.role_policies.get(RoleName, set()))]),
            "list_role_policies": ("PolicyNames", lambda RoleName: sorted(self.role_inline.get(RoleName, set()))),
        }
        marked: dict[str, Callable[..., dict[str, Any]]] = {
            "list_policy_versions": self.list_policy_versions,
            "list_entities_for_policy": self.list_entities_for_policy,
        }
        if name in marked:
            return MarkerPaginator(self, name, marked[name])
        key, fetch = listing[name]
        return Paginator(self, name, fetch, key)

    def page(self, items: list[Any], marker: str | None) -> tuple[list[Any], dict[str, Any]]:
        """One page of ``items`` from ``marker`` on, and IAM's truncation fields for it."""
        start = int(marker or 0)
        end = len(items) if self.page_size is None else min(start + self.page_size, len(items))
        return items[start:end], ({"IsTruncated": True, "Marker": str(end)} if end < len(items) else {"IsTruncated": False})

    def attachment(self, name: str) -> dict[str, str]:
        return {"PolicyName": name, "PolicyArn": f"arn:aws:iam::aws:policy/{name}" if name in self.aws_managed else self.arn(name)}

    def users_of_group(self, GroupName: str) -> list[dict[str, str]]:
        if GroupName not in self.groups:
            raise no_such_entity("GetGroup")
        return [{"UserName": user} for user in sorted(self.group_users.get(GroupName, set()))]

    def local_policies(self, Scope: str) -> list[dict[str, Any]]:
        return [
            {"PolicyName": n, "Arn": self.arn(n), "Path": self.policy_path.get(n, "/"), "DefaultVersionId": self.default_version(n)}
            for n in sorted(self.policies)
        ] + self.extra_listings

    def default_version(self, name: str) -> str:
        return next(version["VersionId"] for version in self.policies[name]["versions"] if version["IsDefaultVersion"])

    def known_users(self) -> set[str]:
        return {USER, *self.members, *self.user_policies, *self.user_inline, *self.user_boundary} | {
            user for users in self.group_users.values() for user in users
        }

    def known_roles(self) -> set[str]:
        return {*self.role_policies, *self.role_inline, *self.role_boundary}

    def boundary_of(self, boundaries: dict[str, str], name: str) -> dict[str, Any]:
        return (
            {"PermissionsBoundary": {"PermissionsBoundaryType": "Policy", "PermissionsBoundaryArn": self.arn(boundaries[name])}} if name in boundaries else {}
        )

    def get_user(self, UserName: str | None = None, **_: Any) -> dict[str, Any]:
        name = UserName or USER
        self.read("get_user", {"UserName": name})
        if (name == USER and not self.user_exists) or name not in self.known_users():
            raise no_such_entity("GetUser")
        return {"User": {"UserName": name, **self.boundary_of(self.user_boundary, name)}}

    def get_role(self, RoleName: str) -> dict[str, Any]:
        self.read("get_role", {"RoleName": RoleName})
        if RoleName not in self.known_roles():
            raise no_such_entity("GetRole")
        return {"Role": {"RoleName": RoleName, **self.boundary_of(self.role_boundary, RoleName)}}

    def get_policy_version(self, PolicyArn: str, VersionId: str) -> dict[str, Any]:
        if self.version_hook is not None:
            self.version_hook(self.name_of(PolicyArn))
        return {"PolicyVersion": {"Document": self.policies[self.name_of(PolicyArn)]["document"]}}

    def list_policy_versions(self, PolicyArn: str, Marker: str | None = None) -> dict[str, Any]:
        versions, truncation = self.page(list(self.policies[self.name_of(PolicyArn)]["versions"]), Marker)
        return {"Versions": versions, **truncation}

    def list_entities_for_policy(self, PolicyArn: str, Marker: str | None = None, PolicyUsageFilter: str | None = None) -> dict[str, Any]:
        check(PolicyUsageFilter in (None, "PermissionsPolicy", "PermissionsBoundary"), f"IAM knows no usage filter {PolicyUsageFilter}")
        name = self.name_of(PolicyArn)
        entities: list[tuple[str, dict[str, str]]] = []
        if PolicyUsageFilter != "PermissionsBoundary":
            entities += (
                [("PolicyUsers", {"UserName": u}) for u, held in sorted(self.user_policies.items()) if name in held]
                + [("PolicyGroups", {"GroupName": g}) for g, held in sorted(self.groups.items()) if name in held]
                + [("PolicyRoles", {"RoleName": r}) for r, held in sorted(self.role_policies.items()) if name in held]
            )
        if PolicyUsageFilter != "PermissionsPolicy":
            entities += [("PolicyUsers", {"UserName": u}) for u, used in sorted(self.user_boundary.items()) if used == name] + [
                ("PolicyRoles", {"RoleName": r}) for r, used in sorted(self.role_boundary.items()) if used == name
            ]
        listed, truncation = self.page(entities, Marker)
        return {key: [item for kind, item in listed if kind == key] for key in ("PolicyUsers", "PolicyGroups", "PolicyRoles")} | truncation

    def record(self, operation: str, name: str) -> None:
        self.calls.append(f"{operation} {name}")
        if f"{operation} {name}" in self.fail_on:
            raise ClientError({"Error": {"Code": "LimitExceeded", "Message": "simulated"}}, operation)
        self.on_write.pop(f"{operation} {name}", lambda: None)()

    def create_policy(self, PolicyName: str, PolicyDocument: str, **_: Any) -> dict[str, Any]:
        self.record("create_policy", PolicyName)
        self.add_policy(PolicyName, json.loads(PolicyDocument))
        return {"Policy": {"Arn": self.arn(PolicyName), "DefaultVersionId": "v1"}}

    def create_policy_version(self, PolicyArn: str, PolicyDocument: str, **_: Any) -> dict[str, Any]:
        name = self.name_of(PolicyArn)
        self.record("create_policy_version", name)
        versions = self.policies[name]["versions"]
        if len(versions) >= manage_policies.MAX_POLICY_VERSIONS:
            raise ClientError({"Error": {"Code": "LimitExceeded", "Message": "five versions"}}, "CreatePolicyVersion")
        for version in versions:
            version["IsDefaultVersion"] = False
        version_id = self.next_version(name)
        versions.append({"VersionId": version_id, "IsDefaultVersion": True, "CreateDate": self.version_time})
        self.policies[name]["document"] = json.loads(PolicyDocument)
        return {"PolicyVersion": {"VersionId": version_id}}

    def delete_policy_version(self, PolicyArn: str, VersionId: str) -> None:
        name = self.name_of(PolicyArn)
        self.record("delete_policy_version", f"{name} {VersionId}")
        self.policies[name]["versions"] = [v for v in self.policies[name]["versions"] if v["VersionId"] != VersionId]

    def delete_policy(self, PolicyArn: str) -> None:
        self.record("delete_policy", self.name_of(PolicyArn))
        del self.policies[self.name_of(PolicyArn)]

    def create_group(self, GroupName: str) -> None:
        self.record("create_group", GroupName)
        self.groups[GroupName] = set()

    def attach_group_policy(self, GroupName: str, PolicyArn: str) -> None:
        self.record("attach_group_policy", f"{GroupName} {self.name_of(PolicyArn)}")
        if len(self.groups[GroupName]) >= manage_policies.MAX_GROUP_POLICIES:
            raise ClientError({"Error": {"Code": "LimitExceeded", "Message": "ten policies"}}, "AttachGroupPolicy")
        self.groups[GroupName].add(self.name_of(PolicyArn))

    def detach_group_policy(self, GroupName: str, PolicyArn: str) -> None:
        self.record("detach_group_policy", f"{GroupName} {self.name_of(PolicyArn)}")
        self.groups[GroupName].discard(self.name_of(PolicyArn))

    def detach_user_policy(self, UserName: str, PolicyArn: str) -> None:
        self.record("detach_user_policy", f"{UserName} {self.name_of(PolicyArn)}")
        self.user_policies[UserName].discard(self.name_of(PolicyArn))

    def add_user_to_group(self, GroupName: str, UserName: str) -> None:
        self.record("add_user_to_group", GroupName)
        self.members.setdefault(UserName, set()).add(GroupName)
        self.group_users.setdefault(GroupName, set()).add(UserName)

    def writes(self) -> list[str]:
        return list(self.calls)


class FakeSession:
    def __init__(self, iam: FakeIam, account: str = ACCOUNT, arn: str = "arn:aws:iam::111111111111:user/example_administrator") -> None:
        self.iam, self.account, self.arn = iam, account, arn
        self.profiles: list[str] = []

    def __call__(self, profile_name: str, **_: Any) -> FakeSession:
        self.profiles.append(profile_name)
        return self

    def client(self, service: str) -> Any:
        if service == "iam":
            return self.iam
        return type("Sts", (), {"get_caller_identity": lambda _self: {"Account": self.account, "Arn": self.arn}})()


def forbidden_session(**_: Any) -> Any:
    raise AssertionError("an AWS session was created")


@pytest.fixture
def env_file(tmp_path: Path) -> Path:
    path = tmp_path / ".env"
    path.write_text("".join(f"{key}={value}\n" for key, value in ENV.items()), encoding="utf-8")
    return path


def arguments(
    env_file: Path, action: str, admin: str = "example_administrator", policies: list[str] | None = None, digest: str | None = None
) -> argparse.Namespace:
    return argparse.Namespace(action=action, admin_profile=admin, env_file=env_file, policies=policies, digest=digest)


CONFIRMED = {manage_policies.CONFIRMATION_VARIABLE: manage_policies.CONFIRMATION}
# A well-formed digest that no plan prints: runs that must stop before the digest is compared use it.
UNMATCHED_DIGEST = "0" * 64
DIGEST_LINE = re.compile(r"^Plan digest: ([0-9a-f]{64})$", re.MULTILINE)


def planned_digest(env_file: Path, iam: FakeIam, policies: list[str] | None = None) -> str:
    """Run the plan as the owner does and read the digest it prints."""
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        check(manage_policies.run(arguments(env_file, "plan", policies=policies), {}, FakeSession(iam)) == 0, "the plan must succeed")
    found = DIGEST_LINE.findall(printed.getvalue())
    check(len(found) == 1, f"the plan must print exactly one digest:\n{printed.getvalue()}")
    return found[0]


def plan_and_apply(env_file: Path, iam: FakeIam, policies: list[str] | None = None) -> int:
    """The owner's routine: plan, then apply with the digest that plan printed."""
    digest = planned_digest(env_file, iam, policies)
    return manage_policies.run(arguments(env_file, "apply", policies=policies, digest=digest), CONFIRMED, FakeSession(iam))


def test_renderer_fills_every_placeholder_and_keeps_policy_variables() -> None:
    values = render_policy.placeholder_values(
        {"aws_region": "eu-west-1", "expected_account_id": ACCOUNT, "project_name": PROJECT, "environment": "dev", "data_bucket_name": "example-data"}
    )
    documents = render_policy.load_documents(values)
    text = json.dumps(documents)
    check("${" not in text.replace("${aws:username}", ""), "an unresolved placeholder remains")
    check("${aws:username}" in text, "the session policy variable was replaced")
    check(
        "arn:aws:s3:::example-data/lakehouse/*" in text and "role/healthcare_hai_prediction_lakehouse_reader" in text and f"{PROJECT}_lakehouse" not in text,
        "the bucket or the project name was not substituted",
    )
    check(len(documents) == 19, "the renderer must produce the 19 approved policies")


def statement_resources(documents: dict[str, dict[str, Any]], service: str, sid: str) -> list[str]:
    return [resource for statement in documents[service]["Statement"] if statement["Sid"] == sid for resource in statement["Resource"]]


def test_the_five_shared_secret_names_have_one_length_limit_that_every_policy_and_boundary_fits_at() -> None:
    """The five name variables cap their names at ``local.shared_secret_name_max``; with each name at that length, at the longest region, account, project and
    bucket names, the project user's Secrets Manager policy and the delivery boundary stay inside the 6,144 characters of a managed policy."""
    variables = REPO_ROOT / "infra/iam/variables.tf"
    limit = secret_store.shared_secret_name_max(variables)
    check(1 <= limit <= 512, "the limit is a valid Secrets Manager name length")
    text = variables.read_text(encoding="utf-8")
    for name in secret_store.SHARED_VARIABLES:
        block = text[text.index(f'variable "{name}" {{') :]
        block = block[: block.index("\n}\n")]
        check("length(var." + name + ") <= local.shared_secret_name_max" in block, f"{name} is capped by the one limit")
    bounds = {"AWS_REGION": "r" * 14, "AWS_ACCOUNT_ID": "9" * 12, "PROJECT_NAME": "p" * 37, "ENVIRONMENT": "prod", "DATA_BUCKET_NAME": "b" * 63}
    overrides = {name: chr(97 + index) * limit for index, name in enumerate(secret_store.SHARED_VARIABLES)}
    for template in ("policies/healthcare_hai_prediction_secretsmanager_policy.json", "boundary/healthcare_hai_prediction_delivery_boundary_policy.json"):
        document = render_policy.render_template(
            (REPO_ROOT / "infra/iam" / template).read_text(encoding="utf-8"), bounds, check_size=False, overrides=overrides
        )
        check(render_policy.non_whitespace_length(document) <= render_policy.MAX_POLICY_CHARACTERS, f"{template} fits at the longest shared secret names")
        check(all(item * limit in json.dumps(document) for item in "abcde"), f"{template} holds the long names")


def test_the_env_secret_names_replace_the_variable_defaults_in_every_grant() -> None:
    values = {"AWS_REGION": "eu-west-1", "AWS_ACCOUNT_ID": ACCOUNT, "PROJECT_NAME": PROJECT, "ENVIRONMENT": "dev", "DATA_BUCKET_NAME": "example-data"}
    overrides = {"bls_secret_name": "team/bls_key", "dhi_token_secret_name": "team/docker_read_token"}
    documents = render_policy.load_documents(values, overrides=overrides)
    prefix = f"arn:aws:secretsmanager:eu-west-1:{ACCOUNT}:secret:"
    check(
        statement_resources(documents, "secretsmanager", "ReadSharedApiKeys")
        == [prefix + name + "-??????" for name in ("census_api_key", "hud_api_key", "jev_api_key", "team/bls_key", "team/docker_read_token")],
        "the grant names the five secrets by the names of .env, sorted, each once and with the six character suffix",
    )
    actions = {
        action
        for statement in documents["secretsmanager"]["Statement"]
        for action in ([statement["Action"]] if isinstance(statement["Action"], str) else statement["Action"])
    }
    check(actions == {"secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"}, "the project has no Secrets Manager create or put grant")
    boundary = render_policy.render_template(
        (REPO_ROOT / "infra/iam/boundary/healthcare_hai_prediction_delivery_boundary_policy.json").read_text(encoding="utf-8"), values, overrides=overrides
    )
    token = [item for item in boundary["Statement"] if item["Sid"] == "ReadDhiToken"]
    check(
        len(token) == 1 and token[0]["Resource"] == prefix + "team/docker_read_token-??????" and token[0]["Action"] == "secretsmanager:GetSecretValue",
        "the delivery boundary reads the Docker read token by the name of .env and nothing else",
    )


def test_the_names_come_from_the_terraform_variable_defaults_and_nowhere_else() -> None:
    values = {"AWS_REGION": "eu-west-1", "AWS_ACCOUNT_ID": ACCOUNT, "PROJECT_NAME": PROJECT, "ENVIRONMENT": "dev", "DATA_BUCKET_NAME": "example-data"}
    prefix = f"arn:aws:ssm:eu-west-1:{ACCOUNT}:parameter"
    documents = render_policy.load_documents(values)
    declared = render_policy.terraform_names()
    check(
        statement_resources(documents, "ssm", "ManageProjectParameters") == [prefix + name for name in declared["MANAGED_PARAMETER_NAME"]],
        "the read and write set must be the managed variable defaults, each name once",
    )
    created_once = [prefix + str(declared[key]) for key in ("OPENMETADATA_ADMIN_PASSWORD_NAME", "OPENMETADATA_DB_PASSWORD_NAME", "AIRFLOW_ADMIN_SECRET_NAME")]
    check(
        statement_resources(documents, "ssm", "SetUpCreateOnceParameters") == created_once
        and statement_resources(documents, "ssm", "DenyCreateOnceParameterOverwrite") == created_once,
        "the create-once grant and its overwrite deny must name the same three defaults, each once",
    )
    check(
        statement_resources(documents, "ssm", "ReadAirflowAdminParameter") == [prefix + str(declared["AIRFLOW_ADMIN_SECRET_NAME"])],
        "the stand-alone read must stay the Airflow administrator password default, so that a retired policy with that read still retires",
    )
    check(
        {*statement_resources(documents, "ssm", "ManageProjectParameters"), *statement_resources(documents, "ssm", "ReadAirflowAdminParameter")}
        == {prefix + name for name in declared["READ_PARAMETER_NAME"]},
        "the two statements together must name exactly the parameters that are read",
    )
    check(len(declared["READ_PARAMETER_NAME"]) == 24 and len(declared["MANAGED_PARAMETER_NAME"]) == 23, "24 parameters are read and 23 are written")
    check(
        "/healthcare_hai_prediction/airflow_admin" in declared["READ_PARAMETER_NAME"]
        and "/healthcare_hai_prediction/airflow_admin" not in declared["MANAGED_PARAMETER_NAME"],
        "the Airflow administrator password is outside the managed list: it is created once, never overwritten",
    )
    check(
        declared["SHARED_SECRET_NAME"] == ["bls_api_key", "census_api_key", "dhi_token", "hud_api_key", "jev_api_key"],
        "five shared secrets: the four API keys and the Docker read token",
    )
    check(declared.get("DHI_TOKEN_SECRET_NAME") == "dhi_token", "the delivery boundary names the Docker read token on its own")
    roles = [f"arn:aws:iam::{ACCOUNT}:role/{declared[key]}" for key in ("LAKEHOUSE_READER_ROLE_NAME", "LAKEHOUSE_WRITER_ROLE_NAME")]
    check(statement_resources(documents, "sts", "AssumeLakehouseRolesOnly") == roles, "the sts roles must be the role-name variable defaults, not PROJECT_NAME")
    owner = render_policy.render_template((REPO_ROOT / "infra/iam/owner_policies/task_execution.json").read_text(encoding="utf-8"), values)
    monitoring = render_policy.render_template((REPO_ROOT / "infra/iam/owner_policies/task_execution_monitoring.json").read_text(encoding="utf-8"), values)
    injected_names = [item for item in owner["Statement"] if item["Sid"] == "InjectNamedParameters"][0]["Resource"]
    check(len(injected_names) == 7 and not any("grafana" in item for item in injected_names), "the base task execution policy names no Grafana parameter")
    injected_names = [*injected_names, *monitoring["Statement"][0]["Resource"]]
    check(
        len(injected_names) == 8 and all(item.removeprefix(prefix) in declared["MANAGED_PARAMETER_NAME"] for item in injected_names),
        "the task execution parameters must be managed parameters named by their variables, not PROJECT_NAME",
    )
    injected = {
        **declared,
        "SHARED_SECRET_NAME": ["only_key"],
        "READ_PARAMETER_NAME": ["/only_folder/read"],
        "MANAGED_PARAMETER_NAME": ["/only_folder/write"],
    }
    with pytest.raises(render_policy.PolicyRenderError):
        render_policy.load_documents(values, names={**injected, "LAKEHOUSE_READER_ROLE_NAME": ["a", "b"]})
    documents = render_policy.load_documents(values, names={**injected, "LAKEHOUSE_READER_ROLE_NAME": "only_role"})
    check(
        f"arn:aws:iam::{ACCOUNT}:role/only_role" in statement_resources(documents, "sts", "AssumeLakehouseRolesOnly"),
        "an injected single name must replace the role default",
    )
    check(
        statement_resources(documents, "ssm", "ManageProjectParameters") == [prefix + "/only_folder/write"],
        "an injected managed name must replace the defaults",
    )
    check(
        statement_resources(documents, "secretsmanager", "ReadSharedApiKeys") == [f"arn:aws:secretsmanager:eu-west-1:{ACCOUNT}:secret:only_key-??????"],
        "an injected shared key must replace the defaults",
    )


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ('{"Version": "2012-10-17", "Statement": [{"Resource": "${AWS_REGION}"}]}', "missing values for: AWS_REGION"),
        ('{"Version": "2012-10-17", "Statement": [{"Resource": "${EXAMPLE_OTHER}"}]}', "unknown placeholders: EXAMPLE_OTHER"),
        ('["not", "a", "policy"]', "must be a JSON object with a Statement list"),
        ('{"Version": "2012-10-17", "Statement": [{"Resource": "${READ_PARAMETER_NAME}"}]}', "a name placeholder must be an element of a list"),
        ('{"Version": "2012-10-17", "Statement": [{"Resource": ["${READ_PARAMETER_NAME}${SHARED_SECRET_NAME}"]}]}', "more than one name placeholder"),
        ('{"Version": "2012-10-17", "Statement": ["' + "x" * 6200 + '"]}', "IAM allows 6144"),
    ],
)
def test_renderer_refuses_unresolved_unknown_malformed_and_oversized_templates(text: str, message: str) -> None:
    with pytest.raises(render_policy.PolicyRenderError) as error:
        render_policy.render_template(text, {"AWS_ACCOUNT_ID": ACCOUNT})
    check(message in str(error.value), f"the refusal must cite its cause: {error.value}")


def test_every_shipped_template_belongs_to_one_group_of_at_most_ten() -> None:
    services = TEMPLATE_SERVICES
    grouped = [service for members in manage_policies.GROUP_SERVICES.values() for service in members]
    check(sorted(grouped) == sorted(services), f"templates and groups differ: {sorted(set(grouped) ^ set(services))}")
    check(
        all(len(members) <= manage_policies.MAX_GROUP_POLICIES for members in manage_policies.GROUP_SERVICES.values()), "a group holds more than ten policies"
    )


def test_plan_in_an_empty_account_lists_every_creation_and_changes_nothing(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = FakeIam()
    session = FakeSession(iam)
    code = manage_policies.run(arguments(env_file, "plan"), {}, session)
    output = capsys.readouterr().out
    check(code == 0, "a plan must succeed")
    check(output.count("CREATE POLICY") == 19 and output.count("CREATE GROUP") == 2 and output.count("ATTACH POLICY") == 19, f"unexpected plan:\n{output}")
    check(output.count("ADD USER") == 2, "the user must join both groups")
    check(iam.writes() == [] and session.profiles == ["example_administrator"], "a plan must not write and must use the administrator profile")


def test_apply_creates_everything_and_a_second_run_changes_nothing(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = FakeIam()
    check(plan_and_apply(env_file, iam) == 0, "the first apply must succeed")
    check(
        len(iam.policies) == 19 and sorted(iam.groups) == [f"{PROJECT}_data_dev", f"{PROJECT}_platform_dev"],
        "policies or groups are missing",
    )
    check(sum(len(held) for held in iam.groups.values()) == 19 and iam.members[USER] == set(iam.groups), "attachments or membership are missing")
    capsys.readouterr()
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0, "the second apply must succeed")
    check(iam.writes() == [], f"a second apply must write nothing: {iam.writes()}")
    check("Summary: 0 change(s), 19 unchanged." in capsys.readouterr().out, "the second plan must show no change")


def applied_iam(env_file: Path) -> FakeIam:
    iam = FakeIam()
    check(plan_and_apply(env_file, iam) == 0, "the first apply must succeed")
    iam.calls.clear()
    return iam


def refused_plan(env_file: Path, iam: FakeIam, action: str = "plan", policies: list[str] | None = None) -> str:
    """Run the action and return the refusal text; nothing may have been written."""
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, action, policies=policies, digest=UNMATCHED_DIGEST), CONFIRMED, FakeSession(iam))
    check(iam.writes() == [], f"a refused run must write nothing: {iam.writes()}")
    return str(error.value)


OWNER_NAMES = {"DHI_TOKEN_SECRET_NAME": "team/docker+read", "BLS_SECRET_NAME": "team/bls+api"}


def env_with_names(env_file: Path, names: dict[str, str], folder: Path) -> Path:
    """A copy of the test .env with the secret name settings added, in a folder of its own."""
    folder.mkdir(exist_ok=True)
    custom = folder / ".env"
    custom.write_text(env_file.read_text(encoding="utf-8") + "".join(f"{key}={value}\n" for key, value in names.items()), encoding="utf-8")
    return custom


def installed_secret_resources(iam: FakeIam) -> set[str]:
    document = iam.policies[f"{PROJECT}_secretsmanager_policy"]["document"]
    return {resource for statement in document["Statement"] for resource in as_list(statement["Resource"])}


def test_the_plan_and_the_apply_follow_the_secret_names_of_env(env_file: Path, tmp_path: Path) -> None:
    """The owner's plan digest and the grants that the apply installs name the secrets of .env, not the committed default names."""
    default_iam, custom_iam = FakeIam(), FakeIam()
    custom = env_with_names(env_file, OWNER_NAMES, tmp_path / "custom")
    default_digest, custom_digest = planned_digest(env_file, default_iam), planned_digest(custom, custom_iam)
    check(default_digest != custom_digest, "the plan digest holds the configured names, so it differs from the digest of the default names")
    check(plan_and_apply(env_file, default_iam) == 0 and plan_and_apply(custom, custom_iam) == 0, "both applies succeed")
    prefix = f"arn:aws:secretsmanager:eu-west-1:{ACCOUNT}:secret:"
    installed = installed_secret_resources(custom_iam)
    check(
        prefix + "team/docker+read-??????" in installed and prefix + "team/bls+api-??????" in installed,
        f"the configured secrets are granted: {sorted(installed)}",
    )
    check(
        prefix + "dhi_token-??????" not in installed and prefix + "bls_api_key-??????" not in installed,
        "the default names are not granted when others are configured",
    )
    check(prefix + "dhi_token-??????" in installed_secret_resources(default_iam), "with no setting the default names are granted, as before")


def test_names_that_collide_after_defaults_are_refused_before_any_policy_or_client(env_file: Path, tmp_path: Path) -> None:
    """DHI_TOKEN_SECRET_NAME=bls_api_key with BLS_SECRET_NAME unset names one secret twice: plan and apply stop before any policy or IAM client."""
    custom = env_with_names(env_file, {"DHI_TOKEN_SECRET_NAME": "bls_api_key"}, tmp_path / "collide")
    sessions: list[object] = []

    def session_factory(*args: Any, **options: Any) -> Any:
        sessions.append(options)
        raise AssertionError("no AWS session may start")

    for action in ("plan", "apply"):
        with pytest.raises(ConfigurationError, match="DHI_TOKEN_SECRET_NAME.*BLS_SECRET_NAME|BLS_SECRET_NAME.*DHI_TOKEN_SECRET_NAME"):
            manage_policies.run(arguments(custom, action, digest=UNMATCHED_DIGEST), CONFIRMED, session_factory)
    check(sessions == [], "no session started")
    rendered = run_cli("infra.iam.scripts.render_policy", custom, "--output-directory", str(tmp_path / "rendered"))
    check(
        rendered.returncode == 2 and "BLS_SECRET_NAME" in rendered.stderr and not (tmp_path / "rendered").exists(), f"the render refuses too: {rendered.stderr}"
    )


def test_a_group_with_another_member_is_refused_before_any_change(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.group_users[f"{PROJECT}_data_dev"].add("example_other_user")
    message = refused_plan(env_file, iam, "apply")
    check("example_other_user" in message and f"{PROJECT}_data_dev" in message, f"the extra member must be named: {message}")


def test_a_group_with_an_extra_managed_policy_is_refused_before_any_change(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.groups[f"{PROJECT}_platform_dev"].add("AdministratorAccess")
    iam.aws_managed.add("AdministratorAccess")
    message = refused_plan(env_file, iam, "apply")
    check("AWS managed policy/AdministratorAccess" in message, f"the extra policy must be named: {message}")
    iam.aws_managed.clear()
    iam.groups[f"{PROJECT}_platform_dev"].discard("AdministratorAccess")
    iam.groups[f"{PROJECT}_data_dev"].add(f"{PROJECT}_s3_policy_copy")
    check(f"{PROJECT}_s3_policy_copy" in refused_plan(env_file, iam), "a local policy outside the intended set must be refused too")
    iam.groups[f"{PROJECT}_data_dev"].discard(f"{PROJECT}_s3_policy_copy")
    iam.aws_managed.add(f"{PROJECT}_sns_policy")
    check("AWS managed policy/" in refused_plan(env_file, iam), "a policy with an intended name but another ARN must be refused")


def test_a_group_with_an_inline_policy_is_refused_before_any_change(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.group_inline[f"{PROJECT}_data_dev"] = {"example_inline_grant"}
    message = refused_plan(env_file, iam, "apply")
    check("example_inline_grant" in message and "inline" in message, f"the inline policy must be named: {message}")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_group_with_a_retired_policy_is_refused_before_any_change(env_file: Path, action: str) -> None:
    # The apply attaches the new policies before it retires the old ones, so a retired policy left on a group can push it past the
    # ten-policy quota in the middle of a run.
    iam = applied_iam(env_file)
    group = f"{PROJECT}_platform_dev"
    for service in ("ecs", "logs", "sns"):
        iam.groups[group].discard(f"{PROJECT}_{service}_policy")
    for service in manage_policies.RETIRED_SERVICES:
        iam.groups[group].add(f"{PROJECT}_{service}_policy")
    message = refused_plan(env_file, iam, action)
    for service in manage_policies.RETIRED_SERVICES:
        check(f"{PROJECT}_{service}_policy" in message, f"every retired policy on the group must be named: {message}")


def test_a_group_without_the_project_user_is_repaired_not_refused(env_file: Path) -> None:
    iam = applied_iam(env_file)
    group = f"{PROJECT}_data_dev"
    iam.group_users[group].discard(USER)
    iam.members[USER].discard(group)
    check(plan_and_apply(env_file, iam) == 0, "a missing membership is a change, not a refusal")
    check(group in iam.members[USER] and USER in iam.group_users[group], "the missing membership must be restored")


def test_a_group_with_a_missing_intended_policy_is_repaired_not_refused(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.groups[f"{PROJECT}_data_dev"].discard(f"{PROJECT}_s3_policy")
    check(plan_and_apply(env_file, iam) == 0, "a missing attachment is a change, not a refusal")
    check(f"{PROJECT}_s3_policy" in iam.groups[f"{PROJECT}_data_dev"], "the missing attachment must be restored")


def test_the_other_grants_of_the_project_user_are_reported(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam)) == 0, "the plan must succeed")
    check("NOTE" not in capsys.readouterr().out, "a user with only its two groups has nothing to report")
    iam.user_policies[USER].add("PowerUserAccess")
    iam.user_inline[USER].add("example_user_inline")
    iam.members[USER].add("example_other_group")
    check(manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam)) == 0, "the user's other grants are reported, not refused")
    output = capsys.readouterr().out
    check("PowerUserAccess" in output and "example_user_inline" in output and "example_other_group" in output, f"the other grants must be named:\n{output}")


def test_apply_refuses_without_the_confirmation_word_before_any_aws_call(env_file: Path) -> None:
    for environment in ({}, {manage_policies.CONFIRMATION_VARIABLE: "yes"}, {manage_policies.CONFIRMATION_VARIABLE: manage_policies.CONFIRMATION + " "}):
        with pytest.raises(ConfigurationError) as error:
            manage_policies.run(arguments(env_file, "apply", digest=UNMATCHED_DIGEST), environment, forbidden_session)
        check(manage_policies.CONFIRMATION in str(error.value), "the refusal must name the confirmation word")


def test_the_administrator_profile_is_required_and_is_not_the_project_profile(env_file: Path) -> None:
    for admin in (USER, " ", ""):
        with pytest.raises(ConfigurationError) as error:
            manage_policies.run(arguments(env_file, "plan", admin), {}, forbidden_session)
        check("administrator profile" in str(error.value), "the refusal must name the administrator profile")


def test_the_wrong_account_or_the_project_user_is_refused_before_any_read(env_file: Path) -> None:
    iam = FakeIam()
    with pytest.raises(RuntimeError) as account:
        manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam, account="222222222222"))
    check("another account" in str(account.value), "a profile in another account must be refused")
    with pytest.raises(RuntimeError) as user:
        manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam, arn=f"arn:aws:iam::{ACCOUNT}:user/{USER}"))
    check("project user" in str(user.value), "the project user as the administrator must be refused")
    check(iam.calls == [], "nothing may be read or written")


def test_a_missing_project_user_stops_the_plan(env_file: Path) -> None:
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(FakeIam(user_exists=False)))
    check(USER in str(error.value) and "does not exist" in str(error.value), "the refusal must name the user")


def test_stored_documents_in_the_form_iam_returns_count_as_unchanged() -> None:
    template = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject"], "Resource": ["arn:aws:s3:::x/*"], "Condition": {"StringEquals": {"a": ["b"]}}}
        ],
    }
    stored = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": "arn:aws:s3:::x/*", "Condition": {"StringEquals": {"a": ["b"]}}}
        ],
    }
    changed = {
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": "arn:aws:s3:::x/*", "Condition": {"StringEquals": {"a": ["b"]}}}],
    }
    check(manage_policies.canonical(template) == manage_policies.canonical(stored), "AWS's scalar form and order must compare equal")
    check(manage_policies.canonical(template) != manage_policies.canonical(changed), "a removed action must compare unequal")


def test_an_update_frees_a_version_slot_first_and_makes_the_new_version_the_default(env_file: Path) -> None:
    iam = FakeIam()
    plan_and_apply(env_file, iam)
    name = f"{PROJECT}_sns_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=5)
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, policies=["sns"]) == 0, "the update must succeed")
    check(
        iam.calls[0] == f"delete_policy_version {name} v1" and iam.calls[1] == f"create_policy_version {name}", f"the oldest version must go first: {iam.calls}"
    )
    check(len(iam.policies[name]["versions"]) == 5 and iam.policies[name]["versions"][-1]["IsDefaultVersion"], "the new version must be the default")


def test_the_plan_names_the_version_an_update_deletes(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    name = f"{PROJECT}_sns_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=5)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan", policies=["sns"]), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith(("NARROW POLICY", "UPDATE POLICY"))]
    expected = [f"NARROW POLICY    {name} (shared allows and every deny) (deletes version v1)", f"UPDATE POLICY    {name} (deletes version v2)"]
    check(lines == expected, f"the plan must name the version the narrowed and the final version delete: {lines}")


def run_apply(env_file: Path, iam: FakeIam, digest: str, capsys: pytest.CaptureFixture[str], policies: list[str] | None = None) -> tuple[int, str, str]:
    """Apply with a reviewed digest and return the exit code, the standard output and the standard error."""
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", policies=policies, digest=digest), CONFIRMED, FakeSession(iam))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def lines_of(output: str, status: str) -> list[str]:
    return [line for line in output.splitlines() if line.startswith(status)]


def stale_after_replan(monkeypatch: pytest.MonkeyPatch, change: Callable[[], object]) -> None:
    """Make ``change`` happen after each digest is computed: in an apply, after the new plan and before the first write. Patch after the plan."""
    original = manage_policies.plan_digest

    def changed_after_digest(*given: Any, **named: Any) -> str:
        digest = original(*given, **named)
        change()
        return digest

    monkeypatch.setattr(manage_policies, "plan_digest", changed_after_digest)


def test_apply_refuses_a_digest_made_stale_by_a_new_policy_version(env_file: Path) -> None:
    # Four versions, so the reviewed plan deletes none. A fifth version added before the apply must not let the apply delete the oldest one.
    iam = applied_iam(env_file)
    name = f"{PROJECT}_sns_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=4)
    digest = planned_digest(env_file, iam, policies=["sns"])
    iam.add_version(name, datetime(2026, 3, 1, tzinfo=UTC))
    refused_digest(env_file, iam, digest, policies=["sns"])
    check([v["VersionId"] for v in iam.policies[name]["versions"]] == ["v1", "v2", "v3", "v4", "v5"], "no version may be deleted")
    # Any change to the inventory makes the digest stale, also one that leaves the plan's steps the same: three versions become four.
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=3)
    digest = planned_digest(env_file, iam, policies=["sns"])
    iam.add_version(name, datetime(2026, 3, 1, tzinfo=UTC))
    refused_digest(env_file, iam, digest, policies=["sns"])


def test_apply_checks_the_version_inventory_again_before_the_first_write(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The reviewed plan deletes v1 to free a slot. If the inventory changes after the new plan and before the first write, the step must stop
    # instead of choosing another version to delete or skipping the deletion.
    iam = applied_iam(env_file)
    name = f"{PROJECT}_sns_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=5)
    digest = planned_digest(env_file, iam, policies=["sns"])
    iam.calls.clear()

    def remove_v2() -> None:
        iam.policies[name]["versions"] = [v for v in iam.policies[name]["versions"] if v["VersionId"] != "v2"]

    stale_after_replan(monkeypatch, remove_v2)
    code, output, _ = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 1 and iam.writes() == [], f"a changed inventory must stop the step before any write: {iam.writes()}")
    refused = lines_of(output, "REFUSED")
    check(len(refused) == 1 and name in refused[0] and "plan again" in refused[0], f"the refusal must name the policy and the remedy:\n{output}")


def test_the_plan_and_the_recheck_read_every_page_of_the_version_inventory(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # IAM may truncate a version listing below MaxItems. With four versions per page, the fifth is on page two.
    iam = applied_iam(env_file)
    iam.page_size = 4
    name = f"{PROJECT}_sns_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=5)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan", policies=["sns"]), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("NARROW POLICY")]
    check(
        lines == [f"NARROW POLICY    {name} (shared allows and every deny) (deletes version v1)"], f"the plan must see the fifth version on page two: {lines}"
    )
    # Four versions when the plan is read; a fifth arrives on page two after the new plan and before the first write.
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=4)
    digest = planned_digest(env_file, iam, policies=["sns"])
    iam.calls.clear()
    stale_after_replan(monkeypatch, lambda: iam.add_version(name, datetime(2026, 3, 1, tzinfo=UTC)))
    code, output, _ = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 1 and iam.writes() == [], f"a version on page two must stop the step before any write: {iam.writes()}")
    refused = lines_of(output, "REFUSED")
    check(len(refused) == 1 and name in refused[0] and "plan again" in refused[0], f"the refusal must name the policy and the remedy:\n{output}")


def test_a_failed_step_is_reported_and_the_others_still_run(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = FakeIam()
    iam.fail_on = {f"create_policy {PROJECT}_ecr_policy"}
    code = plan_and_apply(env_file, iam)
    output = capsys.readouterr()
    check(code == 1, "a failed step must give a non-zero exit code")
    check(f"{PROJECT}_ecr_policy" not in iam.policies and len(iam.policies) == 18, "only the failed policy may be missing")
    check("FAILED" in output.out and "LimitExceeded" in output.out, "the failure must be named")
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0 and len(iam.policies) == 19, "a rerun must finish the work")


def test_old_grouped_policies_are_detached_and_deleted_and_direct_attachments_move_to_the_groups(env_file: Path) -> None:
    iam = FakeIam()
    for service in ("lakehouse", "platform_network", "platform_services", "platform_tags", "secrets"):
        iam.add_policy(f"{PROJECT}_{service}_policy", {"Version": "2012-10-17", "Statement": []}, versions=2)
        iam.user_policies[USER].add(f"{PROJECT}_{service}_policy")
    iam.add_policy(f"{PROJECT}_s3_policy", {"Version": "2012-10-17", "Statement": []})
    iam.user_policies[USER].add(f"{PROJECT}_s3_policy")
    check(plan_and_apply(env_file, iam) == 0, "the apply must succeed")
    check(
        not any("platform_" in name or name.endswith(("lakehouse_policy", "secrets_policy")) for name in iam.policies),
        f"retired policies remain: {sorted(iam.policies)}",
    )
    check(iam.user_policies[USER] == {f"{PROJECT}_s3_policy"}, f"only the split policy's direct attachment may wait: {iam.user_policies[USER]}")
    check(f"{PROJECT}_s3_policy" in iam.groups[f"{PROJECT}_data_dev"], "the S3 policy must reach the user through the data group")
    check(plan_and_apply(env_file, iam) == 0 and iam.user_policies[USER] == set(), f"the later apply must detach it: {iam.user_policies[USER]}")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_retired_policy_held_by_a_role_is_refused_before_any_write(env_file: Path, action: str) -> None:
    # The new policies come first in the steps, so a refusal inside the retirement would come after they were written.
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []})
    iam.role_policies["example_other_role"] = {name}
    message = refused_plan(env_file, iam, action)
    check(name in iam.policies and iam.policies.keys() == {name}, "nothing may be created and the held policy must stay")
    check("example_other_role" in message and name in message, f"the policy and its other holder must be named: {message}")


def test_apply_refuses_a_digest_made_stale_by_a_retired_policy_holder_or_version(env_file: Path) -> None:
    iam = applied_iam(env_file)
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=2)
    digest = planned_digest(env_file, iam)
    # The project user gets the retired policy after the plan: the retirement would detach a holder the reviewed plan did not show.
    iam.user_policies[USER].add(name)
    refused_digest(env_file, iam, digest)
    check(name in iam.policies and name in iam.user_policies[USER], "the retired policy and its holder must stay")
    digest = planned_digest(env_file, iam)
    # A version the reviewed plan did not show: the retirement would delete it.
    iam.add_version(name, datetime(2026, 3, 1, tzinfo=UTC))
    refused_digest(env_file, iam, digest)
    check(len(iam.policies[name]["versions"]) == 3, "no version of the retired policy may be deleted")


def test_a_retired_policy_holder_added_after_the_new_plan_stops_its_retirement(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []})
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.role_policies.update({"example_other_role": {name}}))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1, "a refused step must give a non-zero exit code")
    check(name in iam.policies and not any(name in call for call in iam.calls), f"the retired policy must not be touched: {iam.calls}")
    refused = lines_of(output, "REFUSED")
    check(len(refused) == 1 and name in refused[0] and "role example_other_role" in refused[0] and "plan again" in refused[0], f"the refusal:\n{output}")


def test_a_retired_policy_version_added_after_the_new_plan_stops_its_retirement(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The retirement deletes only the planned versions, so the step must stop at its own read instead of reaching a policy it cannot delete.
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []}, versions=2)
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.add_version(name, datetime(2026, 3, 1, tzinfo=UTC)))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1, "a refused step must give a non-zero exit code")
    check(len(iam.policies[name]["versions"]) == 3 and not any(name in call for call in iam.calls), f"no version may be deleted: {iam.calls}")
    refused = lines_of(output, "REFUSED")
    check(len(refused) == 1 and name in refused[0] and "plan again" in refused[0], f"the refusal must name the policy and the remedy:\n{output}")


def test_the_plan_and_the_recheck_read_every_page_of_a_retired_policy_holders(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # IAM may truncate a holder listing below MaxItems. With one holder per page, the project user is on page one and a role on page two.
    iam = FakeIam()
    iam.page_size = 1
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": []})
    iam.user_policies[USER].add(name)
    iam.role_policies["example_other_role"] = {name}
    message = refused_plan(env_file, iam)
    check("example_other_role" in message and name in message, f"the plan must see the role on page two: {message}")
    # Only the project user when the plan is read; the role arrives on page two after the new plan and before the retirement.
    iam.role_policies.clear()
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.role_policies.update({"example_other_role": {name}}))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and name in iam.policies and not any(name in call for call in iam.calls), f"a holder on page two must stop the retirement: {iam.calls}")
    refused = lines_of(output, "REFUSED")
    check(len(refused) == 1 and "role example_other_role" in refused[0], f"the refusal must name the role:\n{output}")


def test_a_scoped_run_refuses_a_pending_retirement_and_the_full_run_retires_it(env_file: Path) -> None:
    iam = applied_iam(env_file)
    retired = f"{PROJECT}_secrets_policy"
    iam.add_policy(retired, {"Version": "2012-10-17", "Statement": []})
    sns = changed_sns(iam)
    message = refused_plan(env_file, iam, "plan", ["sns"])
    check(retired in message and "Only a run without --policy retires" in message, f"the retirement must be named for the full run: {message}")
    check(retired in iam.policies and iam.policies[sns]["document"] == EMPTY_DOCUMENT, "a refused scoped run changes nothing")
    with pytest.raises(render_policy.PolicyRenderError):
        manage_policies.run(arguments(env_file, "plan", policies=["unknown"]), {}, FakeSession(iam))
    check(plan_and_apply(env_file, iam) == 0 and retired not in iam.policies, "the full run must retire it")


def test_the_exporter_replaces_deployment_values_with_placeholders() -> None:
    values = {
        "AWS_REGION": "eu-west-1",
        "AWS_ACCOUNT_ID": ACCOUNT,
        "PROJECT_NAME": PROJECT,
        "ENVIRONMENT": "dev",
        "DATA_BUCKET_NAME": "example-project-ci-bucket",
    }
    resources = [f"arn:aws:ecs:eu-west-1:{ACCOUNT}:cluster/{PROJECT}_cluster_dev", "arn:aws:s3:::example-project-ci-bucket/lakehouse/*"]
    resources.append(f"arn:aws:ssm:eu-west-1:{ACCOUNT}:session/${{aws:username}}-*")
    document = {"Resource": resources, "Condition": {"StringEquals": {"aws:RequestedRegion": "eu-west-1", "aws:RequestTag/Project": PROJECT}}}
    exported = json.dumps(manage_policies.sanitize(document, values))
    for private in (ACCOUNT, "eu-west-1", PROJECT, "example-project-ci-bucket", "_dev"):
        check(private not in exported, f"{private} must not survive the export")
    check(
        "${AWS_ACCOUNT_ID}" in exported and "${PROJECT_NAME}_cluster_${ENVIRONMENT}" in exported and "${aws:username}" in exported,
        f"placeholders are missing: {exported}",
    )


def export(env_file: Path, iam: FakeIam, output: Path, admin: str = "example_administrator") -> int:
    """The export command, as the owner runs it: no confirmation word and no digest."""
    namespace = argparse.Namespace(action="export", admin_profile=admin, env_file=env_file, output_directory=output, policies=None, digest=None)
    return manage_policies.run(namespace, {}, FakeSession(iam))


def test_export_writes_one_template_per_service_and_stops_on_a_missing_policy(env_file: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = FakeIam()
    plan_and_apply(env_file, iam)
    iam.calls.clear()
    capsys.readouterr()
    check(export(env_file, iam, tmp_path / "out") == 0, "the export must succeed")
    exported = sorted((tmp_path / "out").glob("*.json"))
    check(len(exported) == 19 and all(path.read_text(encoding="utf-8").endswith("}\n") for path in exported), "one template per service must be written")
    check(sorted(path.name for path in exported) == sorted(path.name for path in (REPO_ROOT / "infra/iam/policies").glob("*_policy.json")), "names must match")
    check(capsys.readouterr().out.count("Exported ") == 19, "each exported file must be named")
    check(ACCOUNT not in "".join(path.read_text(encoding="utf-8") for path in exported), "the account must not appear in an exported template")
    check(iam.writes() == [], f"an export must not write to IAM: {iam.writes()}")
    with pytest.raises(ConfigurationError):
        export(env_file, iam, tmp_path / "project", admin=USER)
    del iam.policies[f"{PROJECT}_ssm_policy"]
    with pytest.raises(RuntimeError) as error:
        export(env_file, iam, tmp_path / "again")
    check(f"{PROJECT}_ssm_policy" in str(error.value), "the missing policy must be named")


def test_export_is_a_command_of_manage_policies(env_file: Path) -> None:
    shown = run_cli("infra.iam.scripts.manage_policies", env_file, "export", "--help")
    check(shown.returncode == 0 and "--output-directory" in shown.stdout and "--digest" not in shown.stdout, f"export must be a command: {shown.stderr}")


def test_plan_prints_one_digest_and_apply_with_it_applies_the_plan(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = FakeIam()
    digest = planned_digest(env_file, iam)
    check(digest == planned_digest(env_file, iam), "two plans of the same state must print the same digest")
    check(iam.writes() == [], "a plan must not write")
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam)) == 0, "the apply with the plan's digest must succeed")
    check(len(iam.policies) == 19, "the apply must create the planned policies")
    check(f"Plan digest: {digest}" in capsys.readouterr().out, "the apply must print the digest it recomputed")
    check(planned_digest(env_file, iam) != digest, "after the apply the plan has other steps and so another digest")


def refused_stale_plan(env_file: Path, iam: FakeIam, digest: str, policies: list[str] | None = None) -> str:
    """Apply a reviewed digest after a change: a scoped run whose full plan now changes another policy refuses for that, before the digest is compared;
    any other run refuses for its digest. Nothing may have been written."""
    if policies is None:
        return refused_digest(env_file, iam, digest)
    iam.calls.clear()
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "apply", policies=policies, digest=digest), CONFIRMED, FakeSession(iam))
    message = str(error.value)
    check(iam.writes() == [], f"a stale scoped apply must write nothing: {iam.writes()}")
    check((digest in message and "plan again" in message) or "without --policy" in message, f"the refusal must name the digest or the full plan: {message}")
    return message


def refused_digest(env_file: Path, iam: FakeIam, digest: str, policies: list[str] | None = None) -> str:
    """Apply with a digest that does not match; the refusal text is returned and nothing may have been written."""
    iam.calls.clear()
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "apply", policies=policies, digest=digest), CONFIRMED, FakeSession(iam))
    check(iam.writes() == [], f"an apply refused for its digest must write nothing: {iam.writes()}")
    check(digest in str(error.value) and "plan again" in str(error.value), f"the refusal must name the digest and the remedy: {error.value}")
    return str(error.value)


def test_apply_refuses_a_wrong_digest_before_any_change(env_file: Path) -> None:
    iam = FakeIam()
    digest = planned_digest(env_file, iam)
    refused_digest(env_file, iam, UNMATCHED_DIGEST)
    refused_digest(env_file, iam, digest[::-1])
    check(iam.policies == {} and iam.groups == {}, "nothing may be created")
    refused_digest(env_file, applied_iam(env_file), digest, policies=["sns"])


def test_apply_refuses_a_digest_made_stale_by_a_live_policy_change(env_file: Path) -> None:
    iam = applied_iam(env_file)
    name = f"{PROJECT}_sns_policy"
    digest = planned_digest(env_file, iam)
    reviewed = iam.policies[name]["document"]
    # Someone else changes the live policy between the plan and the apply: a new default version with another document.
    iam.create_policy_version(PolicyArn=iam.arn(name), PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}))
    refused_digest(env_file, iam, digest)
    check(iam.policies[name]["document"] == {"Version": "2012-10-17", "Statement": []}, "the changed policy must stay as it is")
    # The same plan steps over another default version: two versions hold the reviewed document and the default moves from one to the other, so
    # only the default version id differs.
    iam.create_policy_version(PolicyArn=iam.arn(name), PolicyDocument=json.dumps(reviewed))
    iam.create_policy_version(PolicyArn=iam.arn(name), PolicyDocument=json.dumps(reviewed))
    digest = planned_digest(env_file, iam)
    for version in iam.policies[name]["versions"]:
        version["IsDefaultVersion"] = version["VersionId"] == "v3"
    check(planned_digest(env_file, iam) != digest, "a plan over another default version must print another digest")
    refused_digest(env_file, iam, digest)


def edit_template_on_disk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, service: str) -> None:
    """The template file of ``service`` gains a statement on disk, as an edit between the plan and the apply would. The tool reads a copy of the
    templates, so the probe goes through the real renderer and the real file."""
    copied = tmp_path / "policies"
    shutil.copytree(REPO_ROOT / "infra/iam/policies", copied)
    path = copied / f"{render_policy.TEMPLATE_PREFIX}{service}_policy.json"
    document = json.loads(path.read_text(encoding="utf-8"))
    document["Statement"].append({"Sid": "EditedOnDisk", "Effect": "Allow", "Action": "sns:Publish", "Resource": "*"})
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    monkeypatch.setattr(manage_policies, "POLICIES_DIRECTORY", copied)


@pytest.mark.parametrize("policies", [None, ["sns"]])
@pytest.mark.parametrize("service", ["sns", "s3content", "s3"])
def test_apply_refuses_a_digest_made_stale_by_a_template_change(
    env_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, service: str, policies: list[str] | None
) -> None:
    iam = applied_iam(env_file)
    changed_sns(iam)
    digest = planned_digest(env_file, iam, policies)
    # The template is edited on disk between the plan and the apply: the steps stay the same, only a rendered document differs. A scoped plan binds
    # the rendered document of every template, not only its own.
    edit_template_on_disk(tmp_path, monkeypatch, service)
    refused_stale_plan(env_file, iam, digest, policies)
    check(iam.writes() == [], "the edited template must not be applied")


def test_apply_refuses_a_missing_or_malformed_digest_before_any_aws_call(env_file: Path) -> None:
    for digest in (None, "", "example", "A" * 64, "0" * 63):
        with pytest.raises(ConfigurationError) as error:
            manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, forbidden_session)
        check("--digest" in str(error.value), f"the refusal must name the digest option: {error.value}")


def run_cli(module: str, env_file: Path, *extra: str) -> Any:
    environment = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(env_file.parent),
        "AWS_CONFIG_FILE": str(env_file.parent / "absent"),
        "AWS_SHARED_CREDENTIALS_FILE": str(env_file.parent / "absent"),
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    return run_command(sys.executable, ["-m", module, *extra, "--env-file", str(env_file)], cwd=REPO_ROOT, env=environment, timeout=60)


def test_the_command_line_refuses_an_apply_without_the_word_and_renders_offline(env_file: Path, tmp_path: Path, iam_stack: Path) -> None:
    refused = run_cli("infra.iam.scripts.manage_policies", env_file, "apply", "--admin-profile", "example_administrator", "--digest", "0" * 64)
    check(refused.returncode == 2 and manage_policies.CONFIRMATION in refused.stderr, f"apply must refuse: {refused.stderr}")
    check("Credentials" not in refused.stderr and "botocore" not in refused.stderr, "the refusal must come before any AWS client")
    undigested = run_cli("infra.iam.scripts.manage_policies", env_file, "apply", "--admin-profile", "example_administrator")
    check(undigested.returncode == 2 and "--digest" in undigested.stderr, f"the command line must require the digest for apply: {undigested.stderr}")
    rendered = run_cli("infra.iam.scripts.render_policy", env_file, "--output-directory", str(tmp_path / "rendered"))
    files = sorted((tmp_path / "rendered").glob("*.json"))
    check(rendered.returncode == 0 and len(files) == 19, f"the offline render must write 19 files: {rendered.stderr}")
    check(all(oct(path.stat().st_mode & 0o777) == "0o600" for path in files), "rendered files must be owner-only")
    check(
        f":{ACCOUNT}:" in files[0].read_text(encoding="utf-8") or ACCOUNT in "".join(path.read_text(encoding="utf-8") for path in files),
        "the account must be substituted",
    )
    stack = fresh_stack(tmp_path)
    boundaries = run_cli("infra.iam.scripts.render_policy", env_file, "--boundary", "--stack", str(stack), "--output-directory", str(tmp_path / "boundaries"))
    names = sorted(path.name for path in (tmp_path / "boundaries").glob("*.json"))
    expected = sorted(path.name for path in (REPO_ROOT / "infra/iam/boundary").glob("*_policy.json"))
    check(boundaries.returncode == 0 and names == expected and len(names) == 8, f"the boundary render must write every boundary: {boundaries.stderr} {names}")


PUBLISHER_NAMES = {"BLS_SECRET_NAME": "team/bls+review", "CENSUS_SECRET_NAME": "team/census_key", "HUD_SECRET_NAME": "team.hud+key"}


def test_the_boundary_command_line_names_the_configured_secrets_of_the_three_publishers(env_file: Path, tmp_path: Path, iam_stack: Path) -> None:
    """The ARNs of the publisher keys are built from the names of .env before the stack evaluates them: a name with ``/`` or ``+`` renders, and the ingest
    boundary allows exactly the three configured secrets, each with the six-character suffix wildcard."""
    custom = tmp_path / "custom.env"
    custom.write_text(env_file.read_text(encoding="utf-8") + "".join(f"{key}={value}\n" for key, value in PUBLISHER_NAMES.items()), encoding="utf-8")
    stack = fresh_stack(tmp_path)
    result = run_cli(
        "infra.iam.scripts.render_policy",
        custom,
        "--boundary",
        "--policy",
        "ingest_boundary",
        "--stack",
        str(stack),
        "--output-directory",
        str(tmp_path / "out"),
    )
    check(result.returncode == 0, f"the boundary command line must render with custom names: {result.stderr}")
    document = json.loads((tmp_path / "out" / "healthcare_hai_prediction_ingest_boundary_policy.json").read_text(encoding="utf-8"))
    named = {
        resource.split(":secret:", 1)[1]
        for statement in document["Statement"]
        for resource in as_list(statement.get("Resource", []))
        if ":secretsmanager:" in resource
    }
    check(named == {f"{name}-??????" for name in PUBLISHER_NAMES.values()}, f"the ingest boundary names the three configured secrets: {sorted(named)}")


def test_the_stack_inputs_build_the_publisher_arns_from_the_configured_names() -> None:
    inputs = render_policy.stack_inputs(BOUNDARY_VALUES, overrides={"bls_secret_name": "team/bls+review", "hud_secret_name": "team.hud+key"})
    arns = inputs["publisher_secret_arns"]
    check(
        arns["bls_api_key"].endswith(":secret:team/bls+review-??????") and arns["hud_api_key"].endswith(":secret:team.hud+key-??????"),
        "configured names are built in",
    )
    check(arns["census_api_key"].endswith(":secret:census_api_key-??????"), "an unset name keeps the committed default")
    check(inputs.get("bls_secret_name") == "team/bls+review", "the name is a stack input too")


S3 = f"{PROJECT}_s3_policy"
S3_CONTENT = f"{PROJECT}_s3content_policy"
DATA_GROUP = f"{PROJECT}_data_dev"
OLD_S3_DOCUMENT = {"Version": "2012-10-17", "Statement": [{"Sid": "Old", "Effect": "Allow", "Action": "s3:GetObject", "Resource": "*"}]}


RESEARCH_READ = "ReadPromotionAndResearchRecords"


def research_read_still_in_s3content(env_file: Path) -> FakeIam:
    """The research read that the rendered documents hold in s3 is live in s3content only: the earlier layout of the two S3 policies."""
    iam = applied_iam(env_file)
    s3, content = copy.deepcopy(iam.policies[S3]["document"]), copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    grant = next(statement for statement in s3["Statement"] if statement["Sid"] == RESEARCH_READ)
    s3["Statement"] = [statement for statement in s3["Statement"] if statement is not grant]
    content["Statement"] = [*content["Statement"], grant]
    iam.policies[S3]["document"], iam.policies[S3_CONTENT]["document"] = s3, content
    return iam


def sids(iam: FakeIam, name: str) -> list[str]:
    return [statement["Sid"] for statement in iam.policies[name]["document"]["Statement"]]


def before_the_split(env_file: Path) -> FakeIam:
    """An account that holds the one-file S3 policy of the earlier commit on the data group and no s3content policy."""
    iam = applied_iam(env_file)
    del iam.policies[S3_CONTENT]
    iam.groups[DATA_GROUP].discard(S3_CONTENT)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    return iam


def narrowed_from(document: dict[str, Any], before: dict[str, Any]) -> bool:
    """Whether a policy is still within its earlier document: the document it had, or a narrowed version of it (no Allow statement the earlier document
    lacks and every Deny statement it has). A plan narrows a policy before its grants change and writes the rendered document last."""

    def split(item: dict[str, Any]) -> tuple[set[str], set[str]]:
        keys = set(manage_policies.effect_keys(item))
        allows = {key for key in keys if json.loads(key)["Statement"]["Effect"] == "Allow"}
        return allows, keys - allows

    (allows, denies), (earlier_allows, earlier_denies) = split(document), split(before)
    return allows <= earlier_allows and earlier_denies <= denies


def test_a_full_run_orders_the_split_parts_before_the_s3_update(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = before_the_split(env_file)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line.split(" (")[0] for line in capsys.readouterr().out.splitlines() if line.startswith(("CREATE", "ATTACH", "UPDATE"))]
    expected = [f"CREATE POLICY    {S3_CONTENT}", f"ATTACH POLICY    {S3_CONTENT} -> {DATA_GROUP}", f"UPDATE POLICY    {S3_CONTENT}", f"UPDATE POLICY    {S3}"]
    check(lines == expected, f"the parts must come before the rendered s3 version: {lines}")


def test_a_failed_attachment_of_s3content_leaves_the_s3_policy_unchanged_and_fails_the_run(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = before_the_split(env_file)
    iam.fail_on = {f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"}
    code = plan_and_apply(env_file, iam)
    output = capsys.readouterr()
    check(code == 1, "a failed attachment must give a non-zero exit code")
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), "the s3 policy must stay as it was")
    check(iam.calls.count(f"create_policy_version {S3}") == 1, f"s3 must get its narrowed version only: {iam.calls}")
    check("SKIPPED" in output.out and S3_CONTENT in output.out, f"the skipped update must be named:\n{output.out}")
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0 and S3_CONTENT in iam.groups[DATA_GROUP], "a rerun must finish the work")
    check(iam.policies[S3]["document"] != OLD_S3_DOCUMENT, "the rerun must update the s3 policy")


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize("policies", [["s3"], None])
def test_a_role_that_holds_the_s3_policy_without_s3content_is_refused_before_any_write(env_file: Path, action: str, policies: list[str] | None) -> None:
    iam = before_the_split(env_file)
    iam.role_policies["example_other_role"] = {S3}
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, action, policies=policies, digest=UNMATCHED_DIGEST), CONFIRMED, FakeSession(iam))
    check(iam.writes() == [], f"a refused run must write nothing: {iam.writes()}")
    check("example_other_role" in str(error.value) and S3_CONTENT in str(error.value), f"the holder and the missing part must be named: {error.value}")


def test_a_holder_that_also_holds_s3content_is_accepted_and_a_new_holder_stales_the_digest(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.role_policies["example_other_role"] = {S3, S3_CONTENT}
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    digest = planned_digest(env_file, iam)
    iam.role_policies["example_second_role"] = {S3, S3_CONTENT}
    refused_digest(env_file, iam, digest)
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), "the s3 policy must stay as it was")


def changed_sns(iam: FakeIam) -> str:
    name = f"{PROJECT}_sns_policy"
    iam.policies[name]["document"] = {"Version": "2012-10-17", "Statement": []}
    return name


def leave_group(iam: FakeIam, group: str = DATA_GROUP, user: str = USER) -> None:
    iam.members[user].discard(group)
    iam.group_users[group].discard(user)


def direct_holder_before_the_split(env_file: Path, group_holds_s3: bool = True) -> FakeIam:
    """The earlier S3 policy on the project user directly, and the user outside the data group."""
    iam = before_the_split(env_file)
    leave_group(iam)
    iam.user_policies[USER].add(S3)
    if not group_holds_s3:
        iam.groups[DATA_GROUP].discard(S3)
    return iam


@pytest.mark.parametrize("group_holds_s3", [True, False])
def test_a_failed_group_join_leaves_a_direct_holder_of_the_earlier_s3_policy_as_it_was(
    env_file: Path, capsys: pytest.CaptureFixture[str], group_holds_s3: bool
) -> None:
    iam = direct_holder_before_the_split(env_file, group_holds_s3)
    iam.fail_on = {f"add_user_to_group {DATA_GROUP}"}
    capsys.readouterr()
    code = plan_and_apply(env_file, iam)
    output = capsys.readouterr().out
    check(code == 1, "a user left without s3content must give a non-zero exit code")
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), f"the s3 document must stay: {iam.calls}")
    check(S3 in iam.user_policies[USER] and not any(call.startswith("detach_") for call in iam.calls), f"nothing may be detached: {iam.calls}")
    check(f"attach_group_policy {DATA_GROUP} {S3}" not in iam.calls, f"the s3 policy must not be attached anywhere: {iam.calls}")
    check(any(line.startswith("SKIPPED") and f"user {USER}" in line for line in output.splitlines()), f"the holder must be named:\n{output}")
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0, "a rerun must finish the work")
    check(iam.policies[S3]["document"] != OLD_S3_DOCUMENT and DATA_GROUP in iam.members[USER], "the rerun must join the group and update the policy")


@pytest.mark.parametrize("missing", ["the s3 attachment", "the membership"])
def test_a_split_s3_policy_reaches_nobody_new_while_s3content_is_not_attached(env_file: Path, missing: str) -> None:
    # The live s3 document is already the split one, so whoever gets it without s3content gets its allows without the denies.
    iam = applied_iam(env_file)
    del iam.policies[S3_CONTENT]
    iam.groups[DATA_GROUP].discard(S3_CONTENT)
    if missing == "the s3 attachment":
        iam.groups[DATA_GROUP].discard(S3)
        refused = f"attach_group_policy {DATA_GROUP} {S3}"
    else:
        leave_group(iam)
        refused = f"add_user_to_group {DATA_GROUP}"
    iam.fail_on = {f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"}
    check(plan_and_apply(env_file, iam) == 1, "the run must fail")
    check(refused not in iam.calls, f"{refused} must not run without s3content: {iam.calls}")
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0 and refused in iam.calls, f"a rerun must finish the work: {iam.calls}")


def test_a_group_that_gets_the_s3_policy_during_the_apply_is_not_joined(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Another administrator attaches s3 to the platform group after the run's recheck: joining it would give the user s3 through that group only.
    iam = applied_iam(env_file)
    platform = f"{PROJECT}_platform_dev"
    leave_group(iam, platform)
    sns = changed_sns(iam)
    digest = planned_digest(env_file, iam)
    iam.on_write[f"create_policy_version {sns}"] = lambda: iam.groups[platform].add(S3)
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(code == 1 and f"add_user_to_group {platform}" not in iam.calls, f"the join must not run: {iam.calls}")
    check(any(line.startswith("UNCONFIRMED") and f"group {platform}" in line for line in output.splitlines()), f"the group must be named:\n{output}")


def new_holder(iam: FakeIam, kind: str) -> None:
    """Another administrator attaches the s3 policy to a principal that does not hold s3content."""
    if kind == "role":
        iam.role_policies["example_new_role"] = {S3}
    elif kind == "user":
        iam.user_policies["example_new_user"] = {S3}
    else:
        iam.groups["example_new_group"] = {S3}


@pytest.mark.parametrize("moment", [f"attach_group_policy {DATA_GROUP} {S3_CONTENT}", f"delete_policy_version {S3} v1"])
@pytest.mark.parametrize("kind", ["role", "user", "group"])
def test_a_holder_that_appears_during_the_apply_stops_the_s3_update(env_file: Path, capsys: pytest.CaptureFixture[str], kind: str, moment: str) -> None:
    # The second moment is between the update's own two writes, so a read taken before the version pruning cannot see the holder.
    iam = before_the_split(env_file)
    iam.add_policy(S3, OLD_S3_DOCUMENT, versions=5)
    digest = planned_digest(env_file, iam)
    iam.on_write[moment] = lambda: new_holder(iam, kind)
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(not iam.on_write, "the holder must have appeared during the run")
    check(code == 1, "a holder without s3content must give a non-zero exit code")
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), f"the s3 document must stay: {iam.calls}")
    check(any(line.startswith("UNCONFIRMED") and f"{kind} example_new_{kind}" in line for line in output.splitlines()), f"the holder must be named:\n{output}")
    # The attachment of s3content is followed by the s3 update, which does not run; the update's own first write is its last step.
    check(bool(lines_of(output, "NOT RUN")), f"the later steps must not run:\n{output}")


def test_the_direct_attachments_of_the_split_policies_are_detached_only_by_a_later_apply(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = direct_holder_before_the_split(env_file)
    capsys.readouterr()
    check(plan_and_apply(env_file, iam) == 0, "the first apply must succeed")
    check(iam.policies[S3]["document"] != OLD_S3_DOCUMENT and DATA_GROUP in iam.members[USER], "the user is protected by the group, so s3 is updated")
    check(S3 in iam.user_policies[USER] and f"detach_user_policy {USER} {S3}" not in iam.calls, f"the direct attachment must stay: {iam.calls}")
    check("KEEP ATTACHMENT" in capsys.readouterr().out, "the plan must show the attachment that waits")
    check(plan_and_apply(env_file, iam) == 0 and S3 not in iam.user_policies[USER], "the later apply must detach it")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and iam.writes() == [], f"a further apply must write nothing: {iam.writes()}")


@pytest.mark.parametrize("lost", ["the membership", "the group's s3content"])
@pytest.mark.parametrize("direct", [S3, S3_CONTENT])
def test_a_direct_attachment_stays_when_the_group_path_is_gone_right_before_the_detach(
    env_file: Path, capsys: pytest.CaptureFixture[str], direct: str, lost: str
) -> None:
    # The path goes while the run's earlier, unrelated write runs, so only a read taken right before the detach can see it.
    iam = applied_iam(env_file)
    iam.user_policies[USER].add(direct)
    sns = changed_sns(iam)
    digest = planned_digest(env_file, iam)
    change = (lambda: leave_group(iam)) if lost == "the membership" else (lambda: iam.groups[DATA_GROUP].discard(S3_CONTENT))
    iam.on_write[f"create_policy_version {sns}"] = change
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(code == 1, "a detach that cannot be proven safe must fail the run")
    check(direct in iam.user_policies[USER] and f"detach_user_policy {USER} {direct}" not in iam.calls, f"the direct attachment must stay: {iam.writes()}")
    holder = f"user {USER}" if lost == "the membership" else f"group {DATA_GROUP}"
    check(any(line.startswith("UNCONFIRMED") and holder in line for line in output.splitlines()), f"the holder left without the part must be named:\n{output}")


def test_a_write_is_preceded_by_one_complete_snapshot_and_followed_by_one(env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    iam = applied_iam(env_file)
    name = changed_sns(iam)
    digest = planned_digest(env_file, iam, ["sns"])
    marks: list[int] = []
    stale_after_replan(monkeypatch, lambda: marks.append(len(iam.read_targets)))
    iam.calls.clear()
    ends: list[int] = []
    iam.on_write[f"create_policy_version {name}"] = lambda: ends.append(len(iam.read_targets))
    check(manage_policies.run(arguments(env_file, "apply", policies=["sns"], digest=digest), CONFIRMED, FakeSession(iam)) == 0, "the apply must succeed")
    before_the_write, after_the_write = iam.read_targets[marks[0] : ends[0]], iam.read_targets[ends[0] :]
    for policy in (S3, S3_CONTENT, SNS, ECR):
        # The holders and the boundary users of each policy: one snapshot before the write, and one after it and one at the end.
        check(before_the_write.count(f"list_entities_for_policy {policy}") == 2, f"the snapshot before the write must read {policy}: {before_the_write}")
        # Round 4: sns gets a narrowed and then its rendered version, so each of the two writes is followed by its own readback.
        check(after_the_write.count(f"list_entities_for_policy {policy}") == 8, f"four snapshots must follow the first write: {after_the_write}")
    for snapshot in (before_the_write, after_the_write):
        check(f"list_groups_for_user {USER}" in snapshot and f"get_group {DATA_GROUP}" in snapshot, f"the user and its groups must be read: {snapshot}")
    check(f"create_policy_version {name}" in iam.calls, f"the update must run: {iam.calls}")


def failing_read(iam: FakeIam, operation: str, after_call: str) -> None:
    """Every read of ``operation`` fails from the moment the write ``after_call`` has been called."""

    def hook(called: str, target: str, count: int) -> None:
        if called == operation and after_call in iam.calls:
            raise ClientError({"Error": {"Code": "Throttling", "Message": "simulated"}}, called)

    iam.read_hook = hook


@pytest.mark.parametrize("read", ["list_entities_for_policy", "list_policies"])
def test_a_failed_read_after_a_write_stops_the_run_and_a_failed_read_before_a_write_skips_the_step(
    env_file: Path, capsys: pytest.CaptureFixture[str], read: str
) -> None:
    iam = before_the_split(env_file)
    name = changed_sns(iam)
    digest = planned_digest(env_file, iam)
    attach = f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"
    iam.on_write[attach] = lambda: failing_read(iam, read, attach)
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1, "a failed read must give a non-zero exit code")
    check(
        narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT) and iam.calls.count(f"create_policy_version {name}") <= 1,
        f"no later write may run: {iam.calls}",
    )
    check(
        any(line.startswith("UNCONFIRMED") and "Throttling" in line for line in output.splitlines()), f"the write whose read failed must be reported:\n{output}"
    )
    check(not lines_of(output, "APPLIED") and "Applied" not in output, f"no success may be reported:\n{output}")


def test_a_read_that_fails_once_after_a_write_stops_every_later_step(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # The read fails only once, so each later step would find the live state as planned: only the unconfirmed write itself can stop them.
    iam = before_the_split(env_file)
    changed_sns(iam)
    digest = planned_digest(env_file, iam)
    attach = f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"
    failed: list[str] = []

    def hook(called: str, target: str, count: int) -> None:
        if called == "list_policies" and attach in iam.calls and not failed:
            failed.append(called)
            raise ClientError({"Error": {"Code": "Throttling", "Message": "simulated"}}, called)

    iam.read_hook = hook
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(bool(failed) and code == 1, "the one failed read must give a non-zero exit code")
    check(bool(lines_of(output, "UNCONFIRMED")) and bool(lines_of(output, "NOT RUN")), f"the later steps must be reported as not run:\n{output}")
    check(iam.writes()[-1] == attach, f"no write may follow the unconfirmed one: {iam.writes()}")


def test_a_failed_read_before_a_write_skips_that_step(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = before_the_split(env_file)
    attach = f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"
    iam.fail_on = {attach}
    digest = planned_digest(env_file, iam)
    failing_read(iam, "list_policies", attach)
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), "the s3 policy must stay as it was")
    check(any(line.startswith("SKIPPED") and "Throttling" in line for line in output.splitlines()), f"the step must be reported:\n{output}")


def stale_s3content(iam: FakeIam) -> None:
    """The live s3content policy lacks one of its rendered deny statements."""
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    document["Statement"] = [statement for statement in document["Statement"] if statement["Sid"] != "DenyOlderGrantsInSingleCopyFolders"]
    iam.policies[S3_CONTENT]["document"] = document


def test_a_full_run_repairs_s3content_before_it_joins_the_data_group(env_file: Path) -> None:
    iam = applied_iam(env_file)
    stale_s3content(iam)
    stale = iam.policies[S3_CONTENT]["document"]
    leave_group(iam)
    check(plan_and_apply(env_file, iam) == 0, "the full run must finish the work")
    check(iam.policies[S3_CONTENT]["document"] != stale and DATA_GROUP in iam.members[USER], "the run must repair s3content and join the group")
    repaired, joined = f"create_policy_version {S3_CONTENT}", f"add_user_to_group {DATA_GROUP}"
    check(iam.calls.index(repaired) < iam.calls.index(joined), f"s3content must be repaired before the join: {iam.calls}")


def test_a_direct_attachment_of_both_split_policies_stays_when_the_membership_is_gone_right_before_the_detach(
    env_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Holding both policies directly is no replacement: the data group is what the plan builds, and the user has left it.
    iam = applied_iam(env_file)
    iam.user_policies[USER] |= {S3, S3_CONTENT}
    sns = changed_sns(iam)
    digest = planned_digest(env_file, iam)
    iam.on_write[f"create_policy_version {sns}"] = lambda: leave_group(iam)
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(code == 1, "a detach that cannot be proven safe must fail the run")
    check(
        {S3, S3_CONTENT} <= iam.user_policies[USER] and not any(call.startswith("detach_user_policy") for call in iam.calls),
        f"nothing may be detached: {iam.calls}",
    )
    check(any(line.startswith("UNCONFIRMED") and f"user {USER}" in line for line in output.splitlines()), f"the user must be named:\n{output}")


def test_a_failed_platform_group_join_leaves_the_direct_sns_attachment_as_it_was(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    sns, platform = f"{PROJECT}_sns_policy", f"{PROJECT}_platform_dev"
    leave_group(iam, platform)
    iam.user_policies[USER].add(sns)
    iam.fail_on = {f"add_user_to_group {platform}"}
    capsys.readouterr()
    code = plan_and_apply(env_file, iam)
    output = capsys.readouterr().out
    check(code == 1, "a failed join must give a non-zero exit code")
    check(sns in iam.user_policies[USER] and not any(call.startswith("detach_user_policy") for call in iam.calls), f"sns must stay attached: {iam.calls}")
    check(any(line.startswith("SKIPPED") and f"user {USER}" in line and sns in line for line in output.splitlines()), f"the user must be named:\n{output}")
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0, "a rerun must finish the work")
    check(sns not in iam.user_policies[USER] and platform in iam.members[USER], "the rerun must join the group and detach the direct attachment")


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize("policies", [["s3"], None])
@pytest.mark.parametrize("kind", ["role", "user"])
def test_a_principal_that_uses_the_s3_policy_as_its_permissions_boundary_refuses_the_split(
    env_file: Path, action: str, policies: list[str] | None, kind: str
) -> None:
    # The principal also holds s3content as a policy, so a holder proof that counts boundaries too would accept it.
    iam = applied_iam(env_file)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    principal = f"example_boundary_{kind}"
    (iam.role_boundary if kind == "role" else iam.user_boundary)[principal] = S3
    (iam.role_policies if kind == "role" else iam.user_policies)[principal] = {S3_CONTENT}
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, action, policies=policies, digest=UNMATCHED_DIGEST), CONFIRMED, FakeSession(iam))
    check(iam.writes() == [], f"a refused run must write nothing: {iam.writes()}")
    check(f"{kind} {principal}" in str(error.value) and S3 in str(error.value), f"the principal and the boundary must be named: {error.value}")


def test_a_role_that_holds_s3content_only_as_a_boundary_is_refused(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    iam.role_policies["example_other_role"] = {S3}
    iam.role_boundary["example_other_role"] = S3_CONTENT
    text = refused_plan(env_file, iam)
    check("example_other_role" in text and S3_CONTENT in text, f"the holder and the missing part must be named: {text}")


def test_a_boundary_that_appears_during_the_apply_stops_the_s3_update(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    iam.add_policy(S3, OLD_S3_DOCUMENT, versions=5)
    iam.role_policies["example_boundary_role"] = {S3_CONTENT}
    digest = planned_digest(env_file, iam)
    iam.on_write[f"delete_policy_version {S3} v1"] = lambda: iam.role_boundary.update({"example_boundary_role": S3})
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(not iam.on_write and code == 1, "the boundary must have appeared during the run and the run must fail")
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), f"the s3 document must stay: {iam.calls}")
    check(
        any(line.startswith("UNCONFIRMED") and "role example_boundary_role" in line for line in output.splitlines()), f"the principal must be named:\n{output}"
    )


PLATFORM_GROUP = f"{PROJECT}_platform_dev"
SNS = f"{PROJECT}_sns_policy"
SSM = f"{PROJECT}_ssm_policy"
ECR = f"{PROJECT}_ecr_policy"
EMPTY_DOCUMENT = {"Version": "2012-10-17", "Statement": []}
OTHER_DOCUMENT = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "sns:Publish", "Resource": "*"}]}
STEP_LINE = re.compile(r"^(CREATE|NARROW|KEEP|UPDATE|ATTACH|ADD|DETACH|RETIRE) ")
Scenario = Callable[[Path], FakeIam]
Refusal = Callable[[Path], tuple[FakeIam, list[str]]]


def planned_lines(env_file: Path, iam: FakeIam, capsys: pytest.CaptureFixture[str], policies: list[str] | None = None) -> list[str]:
    """The step lines of a plan, each with its spaces collapsed and without the versions it deletes."""
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan", policies=policies), {}, FakeSession(iam)) == 0, "the plan must succeed")
    return [re.sub(r" +", " ", line.split(" (")[0]) for line in capsys.readouterr().out.splitlines() if STEP_LINE.match(line)]


def extra_member(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.group_users[DATA_GROUP].add("example_other_user")
    return iam, ["example_other_user", DATA_GROUP]


def extra_managed_policy_with_another_arn(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.groups[PLATFORM_GROUP].add("AdministratorAccess")
    iam.aws_managed.add("AdministratorAccess")
    return iam, ["AWS managed policy/AdministratorAccess"]


def intended_name_with_another_arn(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.aws_managed.add(SNS)
    return iam, ["AWS managed policy/"]


def extra_local_policy(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.groups[DATA_GROUP].add(f"{PROJECT}_s3_policy_copy")
    return iam, [f"{PROJECT}_s3_policy_copy"]


def inline_policy(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.group_inline[DATA_GROUP] = {"example_inline_grant"}
    return iam, ["example_inline_grant", "inline"]


def retired_policy_on_a_group(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    for service in ("ecs", "logs", "sns"):
        iam.groups[PLATFORM_GROUP].discard(f"{PROJECT}_{service}_policy")
    for service in manage_policies.RETIRED_SERVICES:
        iam.groups[PLATFORM_GROUP].add(f"{PROJECT}_{service}_policy")
    return iam, [f"{PROJECT}_{service}_policy" for service in manage_policies.RETIRED_SERVICES]


def retired_policy_held_by_a_role(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, EMPTY_DOCUMENT)
    iam.role_policies["example_other_role"] = {name}
    return iam, ["example_other_role", name]


def retired_policy_used_as_a_role_boundary(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, EMPTY_DOCUMENT)
    iam.role_boundary["example_boundary_role"] = name
    return iam, ["role example_boundary_role", name, "change that boundary first"]


def retired_policy_used_as_a_user_boundary(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = FakeIam()
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, EMPTY_DOCUMENT)
    iam.user_boundary["example_boundary_user"] = name
    return iam, ["user example_boundary_user", name, "change that boundary first"]


def research_read_only_in_s3content_with_a_role_holding_s3content_alone(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = research_read_still_in_s3content(env_file)
    iam.role_policies["example_other_role"] = {S3_CONTENT}
    return iam, ["role example_other_role", S3_CONTENT]


def role_holds_s3_before_the_split(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = before_the_split(env_file)
    iam.role_policies["example_other_role"] = {S3}
    return iam, ["example_other_role", S3_CONTENT]


def role_holds_the_current_s3_policy_alone(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.role_policies["example_other_role"] = {S3}
    return iam, ["role example_other_role", S3_CONTENT]


def user_holds_the_current_s3_policy_alone(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.user_policies["example_other_user"] = {S3}
    return iam, ["user example_other_user", S3_CONTENT]


def group_holds_the_current_s3_policy_alone(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.groups["example_other_group"] = {S3}
    return iam, ["group example_other_group", S3_CONTENT]


def user_uses_s3_as_its_boundary(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.user_boundary["example_boundary_user"] = S3
    iam.user_policies["example_boundary_user"] = {S3_CONTENT}
    return iam, ["user example_boundary_user", S3]


def role_uses_s3_as_its_boundary(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.role_boundary["example_boundary_role"] = S3
    iam.role_policies["example_boundary_role"] = {S3_CONTENT}
    return iam, ["role example_boundary_role", S3]


def role_holds_s3content_only_as_a_boundary(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.role_policies["example_other_role"] = {S3}
    iam.role_boundary["example_other_role"] = S3_CONTENT
    return iam, ["role example_other_role", S3_CONTENT]


def s3_listed_under_two_iam_paths(env_file: Path) -> tuple[FakeIam, list[str]]:
    iam = applied_iam(env_file)
    iam.extra_listings.append({"PolicyName": S3, "Arn": f"arn:aws:iam::{ACCOUNT}:policy/other/{S3}", "Path": "/other/", "DefaultVersionId": "v1"})
    return iam, ["more than one IAM path", S3, "/other/"]


REFUSALS = [
    extra_member,
    extra_managed_policy_with_another_arn,
    intended_name_with_another_arn,
    extra_local_policy,
    inline_policy,
    retired_policy_on_a_group,
    retired_policy_held_by_a_role,
    retired_policy_used_as_a_role_boundary,
    retired_policy_used_as_a_user_boundary,
    research_read_only_in_s3content_with_a_role_holding_s3content_alone,
    role_holds_s3_before_the_split,
    role_holds_the_current_s3_policy_alone,
    user_holds_the_current_s3_policy_alone,
    group_holds_the_current_s3_policy_alone,
    user_uses_s3_as_its_boundary,
    role_uses_s3_as_its_boundary,
    role_holds_s3content_only_as_a_boundary,
    s3_listed_under_two_iam_paths,
]


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize("policies", [None, ["sns"], ["s3"]])
@pytest.mark.parametrize("scenario", REFUSALS, ids=[scenario.__name__ for scenario in REFUSALS])
def test_every_refusal_of_the_earlier_rounds_is_the_same_in_a_full_and_a_scoped_plan(
    env_file: Path, scenario: Refusal, policies: list[str] | None, action: str
) -> None:
    iam, fragments = scenario(env_file)
    iam.calls.clear()
    message = refused_plan(env_file, iam, action, policies)
    check(all(fragment in message for fragment in fragments), f"the refusal must name {fragments}: {message}")
    check("without --policy" not in message, f"a refusal of the whole plan is not a scoped refusal: {message}")
    check(ACCOUNT not in message and ENV["S3_BUCKET"] not in message, f"the refusal must not show the account or the bucket: {message}")


def stale_s3content_and_left_data_group(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    stale_s3content(iam)
    leave_group(iam)
    return iam


def left_platform_group(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    leave_group(iam, PLATFORM_GROUP)
    return iam


def direct_sns_outside_the_platform_group(env_file: Path) -> FakeIam:
    iam = left_platform_group(env_file)
    iam.user_policies[USER].add(SNS)
    return iam


def direct_sns_in_the_platform_group(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    iam.user_policies[USER].add(SNS)
    return iam


def s3_attachment_missing(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    iam.groups[DATA_GROUP].discard(S3)
    return iam


def s3_document_old(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    return iam


def s3content_stale(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    stale_s3content(iam)
    return iam


def s3_old_and_s3content_stale(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    stale_s3content(iam)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    return iam


def empty_account(env_file: Path) -> FakeIam:
    return FakeIam()


DATA_OTHERS = sorted(set(manage_policies.GROUP_SERVICES["data"]) - {"s3", "s3content"})
PLATFORM_OTHERS = sorted(set(manage_policies.GROUP_SERVICES["platform"]) - {"sns"})


@pytest.mark.parametrize(
    ("scenario", "policies", "named"),
    [
        pytest.param(before_the_split, ["s3"], None, id="s3_selects_the_part_it_is_split_into"),
        pytest.param(before_the_split, ["s3content"], None, id="the_part_selects_the_key_policy"),
        pytest.param(before_the_split, ["s3", "s3content"], None, id="the_key_and_its_part_keep_the_make_before_break"),
        pytest.param(direct_holder_before_the_split, ["s3", "s3content"], DATA_OTHERS, id="a_join_gives_the_whole_data_group"),
        pytest.param(direct_holder_before_the_split, ["s3"], DATA_OTHERS, id="s3_alone_for_a_direct_holder"),
        pytest.param(s3_document_old, ["s3"], None, id="an_s3_update"),
        pytest.param(s3_attachment_missing, ["s3"], None, id="an_s3_attachment"),
        pytest.param(
            stale_s3content_and_left_data_group,
            ["ssm"],
            sorted(set(manage_policies.GROUP_SERVICES["data"]) - {"ssm"}),
            id="an_unchanged_policy_and_the_join_name_the_group",
        ),
        pytest.param(stale_s3content_and_left_data_group, ["s3content"], DATA_OTHERS, id="a_part_repair_with_the_join_names_the_group"),
        pytest.param(left_platform_group, ["sns"], PLATFORM_OTHERS, id="a_scoped_sns_run_without_the_join_names_the_group"),
        pytest.param(s3content_stale, ["s3"], None, id="an_unchanged_s3_with_its_part_stale"),
        pytest.param(s3_old_and_s3content_stale, ["s3"], None, id="an_s3_update_with_its_part_stale"),
        pytest.param(s3_old_and_s3content_stale, ["s3", "s3content"], None, id="the_key_and_its_part_repair_keep_the_order"),
        pytest.param(direct_sns_outside_the_platform_group, ["sns"], PLATFORM_OTHERS, id="a_protective_detach_with_the_join"),
        pytest.param(direct_sns_in_the_platform_group, ["sns"], None, id="a_protective_detach_with_the_path_in_place"),
        pytest.param(empty_account, ["sns"], sorted(set(TEMPLATE_SERVICES) - {"sns"}), id="an_empty_account_names_every_other_policy"),
    ],
)
def test_a_scoped_run_applies_the_full_plan_when_every_change_is_selected_and_otherwise_names_the_rest(
    env_file: Path, capsys: pytest.CaptureFixture[str], scenario: Scenario, policies: list[str], named: list[str] | None
) -> None:
    iam = scenario(env_file)
    full = planned_lines(env_file, iam, capsys)
    if named is not None:
        for action in ("plan", "apply"):
            message, found = scoped_refusal(env_file, iam, action, policies)
            check(found == named, f"the {action} refusal must name {named} as --policy values: {message}")
        check(plan_and_apply(env_file, iam, [*policies, *named]) == 0, "the run with the named policies must apply the full plan")
        return
    check(planned_lines(env_file, iam, capsys, policies) == full, "a scoped plan is the full plan")
    family = {member for service in policies for member in manage_policies.split_family(NAMES, NAMES.policy(service))}
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, policies) == 0, "the scoped apply must succeed")
    check(all(any(name in call for name in family) for call in iam.writes()), f"only the selected family may be written: {iam.writes()}")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and iam.writes() == [], f"the scoped apply must reach the full end state: {iam.writes()}")


def test_an_unknown_policy_is_refused_by_the_renderer_and_a_scoped_run_names_the_other_stale_policy(env_file: Path) -> None:
    iam = applied_iam(env_file)
    sns = changed_sns(iam)
    iam.policies[SSM]["document"] = EMPTY_DOCUMENT
    message, named = scoped_refusal(env_file, iam, "apply", ["sns"])
    check(named == ["ssm"] and iam.policies[sns]["document"] == EMPTY_DOCUMENT, f"the refusal must name ssm and write nothing: {message}")
    with pytest.raises(render_policy.PolicyRenderError):
        manage_policies.run(arguments(env_file, "plan", policies=["unknown"]), {}, FakeSession(iam))
    check(plan_and_apply(env_file, iam, ["sns", *named]) == 0, "the run with the named policy must succeed")
    check(EMPTY_DOCUMENT not in (iam.policies[SNS]["document"], iam.policies[SSM]["document"]), "both policies must be rendered")


def test_a_full_and_a_scoped_plan_read_the_same_state(env_file: Path) -> None:
    iam = applied_iam(env_file)
    changed_sns(iam)
    iam.read_targets.clear()
    planned_digest(env_file, iam)
    full = sorted(iam.read_targets)
    iam.read_targets.clear()
    planned_digest(env_file, iam, ["sns"])
    scoped = sorted(iam.read_targets)
    check(full == scoped, "a scoped plan must read exactly what a full plan reads")
    for name in (S3, S3_CONTENT, SNS, ECR):
        check(full.count(f"list_entities_for_policy {name}") == 2, f"the permission holders and the boundary users of {name} must both be read: {full}")
    check(f"list_groups_for_user {USER}" in full and f"get_group {DATA_GROUP}" in full, f"the user and its groups must be read: {full}")


def baseline_for_changes(env_file: Path) -> FakeIam:
    iam = applied_iam(env_file)
    changed_sns(iam)
    return iam


def nothing(iam: FakeIam) -> None:
    return None


def other_policy_holds_a_group(iam: FakeIam) -> None:
    iam.groups["example_other_group"] = {ECR}


def user_of_an_other_group(iam: FakeIam) -> None:
    iam.user_policies["example_other_user"] = {ECR}
    iam.members["example_other_user"] = {"example_other_group"}
    iam.groups["example_other_group"] = set()


def other_policy_holds_a_user(iam: FakeIam) -> None:
    iam.user_policies["example_other_user"] = {ECR}


DIGEST_CHANGES = [
    ("another policy's document", nothing, lambda iam: iam.policies[SSM].__setitem__("document", EMPTY_DOCUMENT)),
    ("a version of another policy", nothing, lambda iam: iam.add_version(ECR, datetime(2026, 3, 1, tzinfo=UTC))),
    (
        "the default version of another policy moves",
        nothing,
        lambda iam: iam.create_policy_version(PolicyArn=iam.arn(ECR), PolicyDocument=json.dumps(iam.policies[ECR]["document"])),
    ),
    ("a user holds another policy", nothing, lambda iam: iam.user_policies.update({"example_other_user": {ECR}})),
    ("a role holds another policy", nothing, lambda iam: iam.role_policies.update({"example_other_role": {ECR}})),
    ("a group holds another policy", nothing, lambda iam: iam.groups.update({"example_other_group": {ECR}})),
    ("a user uses another policy as its boundary", nothing, lambda iam: iam.user_boundary.update({"example_boundary_user": ECR})),
    ("a role uses another policy as its boundary", nothing, lambda iam: iam.role_boundary.update({"example_boundary_role": ECR})),
    ("a role holds both s3 policies", nothing, lambda iam: iam.role_policies.update({"example_other_role": {S3, S3_CONTENT}})),
    ("a role holds s3content", nothing, lambda iam: iam.role_policies.update({"example_other_role": {S3_CONTENT}})),
    ("a policy leaves the data group", nothing, lambda iam: iam.groups[DATA_GROUP].discard(SSM)),
    ("the project user leaves the data group", nothing, lambda iam: leave_group(iam)),
    ("the project user gets a direct attachment", nothing, lambda iam: iam.user_policies[USER].add("PowerUserAccess")),
    ("the project user gets an inline policy", nothing, lambda iam: iam.user_inline[USER].add("example_user_inline")),
    ("the project user joins another group", nothing, lambda iam: iam.members[USER].add("example_other_group")),
    ("a retired policy appears", nothing, lambda iam: iam.add_policy(f"{PROJECT}_secrets_policy", EMPTY_DOCUMENT)),
    (
        "a member joins a group that holds another policy",
        other_policy_holds_a_group,
        lambda iam: iam.group_users.update({"example_other_group": {"example_other_user"}}),
    ),
    (
        "a group that holds another policy gets an inline policy",
        other_policy_holds_a_group,
        lambda iam: iam.group_inline.update({"example_other_group": {"example_grant"}}),
    ),
    ("a group that holds another policy gets a second policy", other_policy_holds_a_group, lambda iam: iam.groups["example_other_group"].add(SNS)),
    ("a user that holds another policy joins a group", other_policy_holds_a_user, lambda iam: iam.members.update({"example_other_user": {"example_group"}})),
    (
        "a user that holds another policy gets an inline policy",
        other_policy_holds_a_user,
        lambda iam: iam.user_inline.update({"example_other_user": {"example_grant"}}),
    ),
    (
        "a group of a user that holds another policy gets a policy",
        user_of_an_other_group,
        lambda iam: iam.groups["example_other_group"].add("example_unrelated_policy"),
    ),
    ("a user that holds another policy gets a direct attachment", other_policy_holds_a_user, lambda iam: iam.user_policies["example_other_user"].add(SNS)),
]


@pytest.mark.parametrize("policies", [None, ["sns"]])
@pytest.mark.parametrize(("label", "setup", "change"), DIGEST_CHANGES, ids=[item[0] for item in DIGEST_CHANGES])
def test_a_change_between_the_plan_and_the_apply_in_any_object_the_digest_covers_stales_the_digest(
    env_file: Path, label: str, setup: Callable[[FakeIam], None], change: Callable[[FakeIam], object], policies: list[str] | None
) -> None:
    iam = baseline_for_changes(env_file)
    setup(iam)
    digest = planned_digest(env_file, iam, policies)
    change(iam)
    refused_stale_plan(env_file, iam, digest, policies)
    check(iam.policies[SNS]["document"] == EMPTY_DOCUMENT, f"{label}: the stale plan must not be applied")


DEPENDENT_CHANGES = [
    ("the document of the policy", lambda iam: iam.policies[SNS].__setitem__("document", OTHER_DOCUMENT), SNS),
    ("a version of the policy", lambda iam: iam.add_version(SNS, datetime(2026, 3, 1, tzinfo=UTC)), SNS),
    ("a user holds the policy", lambda iam: iam.user_policies.update({"example_other_user": {SNS}}), "user example_other_user"),
    ("a role holds the policy", lambda iam: iam.role_policies.update({"example_other_role": {SNS}}), "role example_other_role"),
    ("a group holds the policy", lambda iam: iam.groups.update({"example_other_group": {SNS}}), "group example_other_group"),
    ("a user uses the policy as its boundary", lambda iam: iam.user_boundary.update({"example_boundary_user": SNS}), "user example_boundary_user"),
    ("a role uses the policy as its boundary", lambda iam: iam.role_boundary.update({"example_boundary_role": SNS}), "role example_boundary_role"),
    ("the project user leaves the group that holds the policy", lambda iam: leave_group(iam, PLATFORM_GROUP), f"group {PLATFORM_GROUP}"),
]
INDEPENDENT_CHANGES = [
    ("the document of another policy", lambda iam: iam.policies[SSM].__setitem__("document", EMPTY_DOCUMENT), SSM),
    ("a holder of another policy", lambda iam: iam.role_policies.update({"example_other_role": {ECR}}), "role example_other_role"),
    ("a boundary user of another policy", lambda iam: iam.user_boundary.update({"example_boundary_user": ECR}), "user example_boundary_user"),
]


@pytest.mark.parametrize("policies", [None, ["sns"]])
@pytest.mark.parametrize(("label", "change", "named"), DEPENDENT_CHANGES, ids=[item[0] for item in DEPENDENT_CHANGES])
def test_a_change_after_the_new_plan_in_an_object_a_step_depends_on_stops_that_step_before_its_write(
    env_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    label: str,
    change: Callable[[FakeIam], object],
    named: str,
    policies: list[str] | None,
) -> None:
    iam = baseline_for_changes(env_file)
    digest = planned_digest(env_file, iam, policies)
    iam.calls.clear()
    stale_after_replan(monkeypatch, lambda: change(iam))
    code, output, _ = run_apply(env_file, iam, digest, capsys, policies)
    refused = lines_of(output, "REFUSED")
    check(code == 1 and iam.writes() == [], f"{label}: the update of sns must not be written: {iam.calls}")
    check(len(refused) == 1 and named in refused[0] and "plan again" in refused[0], f"{label}: the refusal must name the change and the remedy:\n{output}")


@pytest.mark.parametrize("policies", [None, ["sns"]])
@pytest.mark.parametrize(("label", "change", "named"), INDEPENDENT_CHANGES, ids=[item[0] for item in INDEPENDENT_CHANGES])
def test_a_change_after_the_new_plan_in_any_object_of_the_snapshot_stops_the_first_write(
    env_file: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    label: str,
    change: Callable[[FakeIam], object],
    named: str,
    policies: list[str] | None,
) -> None:
    # The snapshot before a write is the whole state, so a change in an object that the step does not touch stops it too.
    iam = baseline_for_changes(env_file)
    digest = planned_digest(env_file, iam, policies)
    iam.calls.clear()
    stale_after_replan(monkeypatch, lambda: change(iam))
    code, output, _ = run_apply(env_file, iam, digest, capsys, policies)
    refused = lines_of(output, "REFUSED")
    check(code == 1 and iam.writes() == [] and iam.policies[SNS]["document"] == EMPTY_DOCUMENT, f"{label}: nothing may be written: {iam.calls}")
    check(len(refused) == 1 and named in refused[0] and "plan again" in refused[0], f"{label}: the refusal must name the change and the remedy:\n{output}")


def under_a_path(iam: FakeIam, path: str = "/team/platform/") -> None:
    for name in iam.policies:
        iam.policy_path[name] = path


@pytest.mark.parametrize(("policies", "expected"), [(None, [SNS, S3]), (["sns"], [SNS]), (["s3", "s3content"], [S3])], ids=["full", "sns", "s3_and_its_part"])
def test_policies_under_a_non_root_iam_path_are_read_and_written_by_the_arn_iam_lists(env_file: Path, policies: list[str] | None, expected: list[str]) -> None:
    iam = applied_iam(env_file)
    under_a_path(iam)
    check(plan_and_apply(env_file, iam, policies) == 0 and iam.writes() == [], f"nothing is to do: {iam.writes()}")
    if SNS in expected:
        changed_sns(iam)
    if S3 in expected:
        iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, policies) == 0, "the update through the listed ARN must succeed")
    updated = [name for name in (SNS, S3) if f"create_policy_version {name}" in iam.calls]
    check(sorted(updated) == sorted(expected), f"the selected policies must be updated through their listed ARNs: {updated}")


@pytest.mark.parametrize("policies", [None, ["sns"]])
def test_a_boundary_added_under_a_non_root_iam_path_after_the_plan_stops_the_apply(env_file: Path, policies: list[str] | None) -> None:
    iam = applied_iam(env_file)
    under_a_path(iam)
    changed_sns(iam)
    digest = planned_digest(env_file, iam, policies)
    iam.user_boundary["example_boundary_user"] = S3
    iam.calls.clear()
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "apply", policies=policies, digest=digest), CONFIRMED, FakeSession(iam))
    check(iam.writes() == [], f"nothing may be written: {iam.writes()}")
    check("user example_boundary_user" in str(error.value) and S3 in str(error.value), f"the boundary must be named: {error.value}")


@pytest.mark.parametrize("policies", [None, ["sns"]])
def test_a_holder_added_under_a_non_root_iam_path_after_the_plan_stales_the_digest(env_file: Path, policies: list[str] | None) -> None:
    iam = applied_iam(env_file)
    under_a_path(iam)
    changed_sns(iam)
    digest = planned_digest(env_file, iam, policies)
    iam.role_policies["example_other_role"] = {S3, S3_CONTENT}
    refused_digest(env_file, iam, digest, policies)


def test_a_scoped_refusal_exits_with_its_own_code_and_names_the_full_plan(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = before_the_split(env_file)
    monkeypatch.setattr(manage_policies.boto3, "Session", FakeSession(iam))
    command = ["manage_policies", "plan", "--admin-profile", "example_administrator", "--env-file", str(env_file)]
    monkeypatch.setattr(sys, "argv", [*command, "--policy", "sns"])
    capsys.readouterr()
    with pytest.raises(SystemExit) as scoped:
        manage_policies.main()
    check(scoped.value.code == manage_policies.SCOPED_REFUSAL_EXIT, f"a scoped refusal must exit with its own code: {scoped.value.code}")
    check("without --policy" in capsys.readouterr().err, "the refusal must name the full plan")
    iam.role_policies["example_other_role"] = {S3}
    monkeypatch.setattr(sys, "argv", [*command, "--policy", "s3"])
    with pytest.raises(SystemExit) as whole:
        manage_policies.main()
    check(whole.value.code == 2, f"a refusal of the whole plan keeps the usual code: {whole.value.code}")


def test_a_failed_repair_of_s3content_leaves_the_s3_update_unrun(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    stale_s3content(iam)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    iam.fail_on = {f"create_policy_version {S3_CONTENT}"}
    code, output, _ = run_apply(env_file, iam, planned_digest(env_file, iam), capsys)
    check(code == 1 and narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), f"the s3 document must stay: {iam.calls}")
    check(
        any(line.startswith("SKIPPED") and S3 in line and S3_CONTENT in line for line in output.splitlines()),
        f"the skipped update must name the part:\n{output}",
    )
    iam.fail_on = set()
    check(plan_and_apply(env_file, iam) == 0 and iam.policies[S3]["document"] != OLD_S3_DOCUMENT, "a rerun must repair the part and update s3")


def test_a_digest_of_a_full_plan_does_not_apply_a_scoped_plan_and_the_other_way(env_file: Path) -> None:
    iam = baseline_for_changes(env_file)
    full, scoped = planned_digest(env_file, iam), planned_digest(env_file, iam, ["sns"])
    check(full != scoped, "the digest must hold the kept steps")
    refused_digest(env_file, iam, full, ["sns"])
    refused_digest(env_file, iam, scoped)
    check(iam.policies[SNS]["document"] == EMPTY_DOCUMENT, "nothing may be applied")


def test_a_refused_step_stops_every_later_step(env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    iam = baseline_for_changes(env_file)
    iam.policies[SSM]["document"] = EMPTY_DOCUMENT
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.role_policies.update({"example_other_role": {SNS}}))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and iam.writes() == [], f"nothing may be written: {iam.calls}")
    check(
        len(lines_of(output, "REFUSED")) == 1 and any(SSM in line for line in lines_of(output, "NOT RUN")),
        f"the later step must not run:\n{output}",
    )
    check(iam.policies[SSM]["document"] == EMPTY_DOCUMENT, "the later update must not run")


@pytest.mark.parametrize("moment", [f"attach_group_policy {DATA_GROUP} {S3_CONTENT}", f"delete_policy_version {S3} v1"])
@pytest.mark.parametrize(
    "holds_both", [{"role": "example_new_role"}, {"user": "example_new_user"}, {"group": "example_new_group"}], ids=["role", "user", "group"]
)
def test_a_holder_of_both_s3_policies_that_appears_during_the_apply_refuses_the_s3_update(
    env_file: Path, capsys: pytest.CaptureFixture[str], moment: str, holds_both: dict[str, str]
) -> None:
    # The proofs allow this holder: it holds s3content too. The reviewed plan did not show it, so the step still refuses and no later step runs.
    iam = before_the_split(env_file)
    iam.add_policy(S3, OLD_S3_DOCUMENT, versions=5)
    digest = planned_digest(env_file, iam)
    ((kind, name),) = holds_both.items()
    held = {"role": iam.role_policies, "user": iam.user_policies, "group": iam.groups}[kind]
    iam.on_write[moment] = lambda: held.update({name: {S3, S3_CONTENT}})
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(not iam.on_write and code == 1, "the holder must have appeared during the run and the run must fail")
    check(narrowed_from(iam.policies[S3]["document"], OLD_S3_DOCUMENT), f"the s3 document must stay: {iam.calls}")
    refused = lines_of(output, "UNCONFIRMED")
    check(len(refused) == 1 and f"{kind} {name}" in refused[0] and "plan again" in refused[0], f"the refusal must name the holder and the remedy:\n{output}")


@pytest.mark.parametrize(("group", "policy"), [(PLATFORM_GROUP, SNS), (DATA_GROUP, SSM)], ids=["platform_sns", "data_ssm"])
def test_a_policy_of_the_group_that_changes_after_the_new_plan_stops_the_join(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], group: str, policy: str
) -> None:
    # The join gives the user every policy of the group. A broader default document under the same attachment ARN was not reviewed.
    iam = applied_iam(env_file)
    leave_group(iam, group)
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.policies[policy].__setitem__("document", OTHER_DOCUMENT))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    refused = lines_of(output, "REFUSED")
    check(code == 1 and f"add_user_to_group {group}" not in iam.calls, f"the join must not run: {iam.calls}")
    check(len(refused) == 1 and policy in refused[0] and "plan again" in refused[0], f"the refusal must name the policy and the remedy:\n{output}")


def test_a_join_runs_when_every_policy_of_the_group_is_as_reviewed(env_file: Path) -> None:
    iam = applied_iam(env_file)
    leave_group(iam, PLATFORM_GROUP)
    check(plan_and_apply(env_file, iam) == 0 and PLATFORM_GROUP in iam.members[USER], "the join of an unchanged group must run")


def test_a_full_plan_drops_a_moved_grant_from_s3content_before_s3_gains_it(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = research_read_still_in_s3content(env_file)
    updates = [line for line in planned_lines(env_file, iam, capsys) if line.startswith("UPDATE")]
    check(updates == [f"UPDATE POLICY {S3_CONTENT}", f"UPDATE POLICY {S3}"], f"the part drops the grant first and s3 gains it last: {updates}")
    check(plan_and_apply(env_file, iam) == 0, "the full run must succeed")
    check(RESEARCH_READ in sids(iam, S3) and RESEARCH_READ not in sids(iam, S3_CONTENT), "the grant must end in s3 only")
    updates = [call for call in iam.calls if call.startswith("create_policy_version")]
    check(updates == [f"create_policy_version {S3_CONTENT}", f"create_policy_version {S3}"], f"s3 must be written last: {updates}")


def test_a_change_of_the_s3_inventory_after_the_new_plan_leaves_the_moved_grant_in_s3content(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = research_read_still_in_s3content(env_file)
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.add_version(S3, datetime(2026, 3, 1, tzinfo=UTC)))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and RESEARCH_READ in sids(iam, S3_CONTENT), f"the grant must stay in s3content: {iam.calls}")
    check(iam.writes() == [] and len(lines_of(output, "REFUSED")) == 1 and len(lines_of(output, "NOT RUN")) == 1, f"nothing may be written:\n{output}")


@pytest.mark.parametrize("policies", [["s3content"], ["s3"]])
def test_a_scoped_run_of_either_s3_policy_moves_the_grant_with_the_whole_split_family(env_file: Path, policies: list[str]) -> None:
    iam = research_read_still_in_s3content(env_file)
    check(plan_and_apply(env_file, iam, policies) == 0, "the scoped run applies the full plan of the family")
    check(RESEARCH_READ in sids(iam, S3) and RESEARCH_READ not in sids(iam, S3_CONTENT), "the grant must move from s3content to s3")


def test_a_grant_that_leaves_s3_after_the_new_plan_stops_the_s3content_update(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # s3 holds the grant and s3content still holds its earlier copy: the plan only drops the copy, which relies on s3.
    iam = applied_iam(env_file)
    grant = next(statement for statement in iam.policies[S3]["document"]["Statement"] if statement["Sid"] == RESEARCH_READ)
    content = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    content["Statement"] = [*content["Statement"], copy.deepcopy(grant)]
    iam.policies[S3_CONTENT]["document"] = content
    digest = planned_digest(env_file, iam, ["s3content"])
    without = copy.deepcopy(iam.policies[S3]["document"])
    without["Statement"] = [statement for statement in without["Statement"] if statement["Sid"] != RESEARCH_READ]
    iam.calls.clear()
    stale_after_replan(monkeypatch, lambda: iam.policies[S3].__setitem__("document", without))
    code, output, _ = run_apply(env_file, iam, digest, capsys, ["s3content"])
    check(code == 1 and iam.writes() == [] and RESEARCH_READ in sids(iam, S3_CONTENT), f"the grant must stay: {iam.calls}")
    check(any(line.startswith("REFUSED") and S3 in line for line in output.splitlines()), f"the step must be refused with s3 named:\n{output}")


def password_read_under_another_sid(iam: FakeIam) -> dict[str, Any]:
    """A copy of the ssm policy's read of the Airflow administrator parameter under another Sid: the effect that the retired policy gave."""
    grant = copy.deepcopy(next(item for item in iam.policies[SSM]["document"]["Statement"] if item["Sid"] == "ReadAirflowAdminParameter"))
    return {**grant, "Sid": "OldPasswordRead"}


def retired_policy_held_by_the_project_user(env_file: Path) -> tuple[FakeIam, str]:
    iam = applied_iam(env_file)
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": [password_read_under_another_sid(iam)]}, versions=2)
    iam.user_policies[USER].add(name)
    return iam, name


def test_a_retired_policy_is_not_detached_while_a_replacement_grant_has_drifted(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # The drifted ssm document no longer allows the password read that the retired policy gave: the project user would lose it.
    iam, name = retired_policy_held_by_the_project_user(env_file)
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.policies[SSM].__setitem__("document", EMPTY_DOCUMENT))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and iam.writes() == [], f"nothing may be written: {iam.calls}")
    check(name in iam.policies and name in iam.user_policies[USER], "the retired policy must stay attached")
    check(any(line.startswith("REFUSED") and SSM in line for line in output.splitlines()), f"the drifted policy must be named:\n{output}")


def test_a_retired_policy_is_detached_and_deleted_once_its_replacement_path_is_proven(env_file: Path) -> None:
    iam, name = retired_policy_held_by_the_project_user(env_file)
    check(plan_and_apply(env_file, iam) == 0, "the retirement must run")
    check(name not in iam.policies and name not in iam.user_policies[USER], "the retired policy must be detached and deleted")


@pytest.mark.parametrize("kind", ["role", "user"])
def test_a_boundary_that_appears_on_a_retired_policy_after_the_new_plan_stops_its_retirement(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    iam, name = retired_policy_held_by_the_project_user(env_file)
    digest = planned_digest(env_file, iam)
    boundary = iam.role_boundary if kind == "role" else iam.user_boundary
    stale_after_replan(monkeypatch, lambda: boundary.update({f"example_boundary_{kind}": name}))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and iam.writes() == [] and name in iam.policies, f"the retired policy must not be touched: {iam.calls}")
    check(
        any(line.startswith("REFUSED") and f"{kind} example_boundary_{kind}" in line for line in output.splitlines()), f"the principal must be named:\n{output}"
    )


def with_obsolete_deny(iam: FakeIam) -> None:
    """The s3content policy holds the moved research read, which delays its update, and a deny that its rendered document no longer holds."""
    obsolete = {"Sid": "ObsoleteDeny", "Effect": "Deny", "Action": "s3:GetBucketLocation", "Resource": "*"}
    iam.policies[S3_CONTENT]["document"]["Statement"] = [*iam.policies[S3_CONTENT]["document"]["Statement"], obsolete]


@pytest.mark.parametrize("policies", [["s3"], None])
def test_a_delayed_s3content_is_not_given_to_a_group_member_before_it_holds_its_rendered_document(env_file: Path, policies: list[str] | None) -> None:
    # The part is attached to the group that its member already belongs to: the part holds its Deny statements only until its rendered version.
    iam = research_read_still_in_s3content(env_file)
    with_obsolete_deny(iam)
    iam.groups[DATA_GROUP].discard(S3_CONTENT)
    code, trace = every_state_is_the_start_or_the_end(env_file, iam, [("user", USER)], policies)
    check(code in (0, None) and (trace or code is None), "the run must finish or the scoped plan must refuse")
    if code == 0:
        narrowed, attach = f"create_policy_version {S3_CONTENT}", f"attach_group_policy {DATA_GROUP} {S3_CONTENT}"
        check(iam.calls.index(narrowed) < iam.calls.index(attach), f"the part must be narrowed before it is attached: {iam.calls}")


def test_a_join_comes_after_a_delayed_s3content_holds_its_narrowed_version(env_file: Path) -> None:
    # The user is outside the group: the delayed part gets its narrowed version before the join, so the user never holds the stale part's allows.
    iam = research_read_still_in_s3content(env_file)
    with_obsolete_deny(iam)
    leave_group(iam)
    code, trace = every_state_is_the_start_or_the_end(env_file, iam, [("user", USER)])
    check(code == 0 and trace, "the full run must finish")
    join, update = f"add_user_to_group {DATA_GROUP}", f"create_policy_version {S3_CONTENT}"
    check(iam.calls.index(update) < iam.calls.index(join), f"the join must come after the narrowed version of the part: {iam.calls}")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_plan_of_s3_does_not_join_a_user_to_a_group_whose_part_is_delayed(env_file: Path, action: str) -> None:
    iam = research_read_still_in_s3content(env_file)
    with_obsolete_deny(iam)
    leave_group(iam)
    message, named = scoped_refusal(env_file, iam, action, ["s3"])
    check(f"ADD USER         {USER} -> {DATA_GROUP}" in message and named == DATA_OTHERS, f"the refusal must name the join and the group: {message}")


def switch_default_during_the_read(iam: FakeIam, name: str, new: str) -> None:
    """Another administrator makes ``new`` the default between IAM's policy listing and the read of the policy's version."""

    def reading(read: str) -> None:
        if read == name:
            for version in iam.policies[name]["versions"]:
                version["IsDefaultVersion"] = version["VersionId"] == new

    iam.version_hook = reading


def test_a_join_is_not_approved_when_the_default_version_changes_during_the_reread(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = applied_iam(env_file)
    leave_group(iam, PLATFORM_GROUP)
    new = iam.add_version(SNS, datetime(2026, 3, 1, tzinfo=UTC))
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: switch_default_during_the_read(iam, SNS, new))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and f"add_user_to_group {PLATFORM_GROUP}" not in iam.calls, f"the join must not run: {iam.calls}")
    check(any(line.startswith("SKIPPED") and SNS in line and "default" in line for line in output.splitlines()), f"the policy must be named:\n{output}")


def role_with_the_split_whose_boundary_is_s3content(iam: FakeIam) -> None:
    iam.role_policies["example_boundary_role"] = {S3, S3_CONTENT}
    iam.role_boundary["example_boundary_role"] = S3_CONTENT


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize("policies", [["s3"], None])
def test_an_update_that_removes_an_effect_is_refused_while_a_split_part_is_a_permissions_boundary(
    env_file: Path, action: str, policies: list[str] | None
) -> None:
    iam = research_read_still_in_s3content(env_file)
    role_with_the_split_whose_boundary_is_s3content(iam)
    message = refused_plan(env_file, iam, action, policies)
    check("role example_boundary_role" in message and S3_CONTENT in message, f"the role and the part must be named: {message}")


def test_a_boundary_that_appears_on_s3content_after_the_s3_update_stops_the_s3content_update(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = research_read_still_in_s3content(env_file)
    iam.role_policies["example_boundary_role"] = {S3, S3_CONTENT}
    digest = planned_digest(env_file, iam)
    # Round 4: s3content drops the moved grant in the first phase and s3 gains it in the last, so the boundary appears after the s3content update.
    iam.on_write[f"create_policy_version {S3_CONTENT}"] = lambda: iam.role_boundary.update({"example_boundary_role": S3_CONTENT})
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(code == 1 and f"create_policy_version {S3}" not in iam.calls, f"s3 must not be updated: {iam.calls}")
    check(any(line.startswith("UNCONFIRMED") and "role example_boundary_role" in line for line in output.splitlines()), f"the role must be named:\n{output}")


def retired_policy_with(iam: FakeIam, effect: str) -> str:
    """The retired secrets policy, held by the project user, with one statement that no replacement policy holds: an allow or a deny."""
    name = f"{PROJECT}_secrets_policy"
    unique = {
        "Sid": "OldUniqueEffect",
        "Effect": effect,
        "Action": "ssm:GetParameter",
        "Resource": f"arn:aws:ssm:eu-west-1:{ACCOUNT}:parameter/example-retired-only",
    }
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": [unique]}, versions=2)
    iam.user_policies[USER].add(name)
    return name


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize("effect", ["Allow", "Deny"])
def test_a_retired_policy_is_not_detached_while_a_replacement_does_not_keep_one_of_its_effects(env_file: Path, action: str, effect: str) -> None:
    iam = applied_iam(env_file)
    name = retired_policy_with(iam, effect)
    message = refused_plan(env_file, iam, action)
    check(name in message and effect.lower() in message and "OldUniqueEffect" in message, f"the lost effect must be named: {message}")
    check("example-retired-only" not in message, f"the refusal must not show the resource: {message}")
    check(name in iam.policies and name in iam.user_policies[USER], "the retired policy must stay attached")


def test_a_retired_policy_effect_that_the_groups_keep_under_another_sid_does_not_stop_its_retirement(env_file: Path) -> None:
    iam, name = retired_policy_held_by_the_project_user(env_file)
    check(plan_and_apply(env_file, iam) == 0 and name not in iam.policies, "an effect that the groups keep under another Sid must not stop the retirement")


def test_a_scoped_apply_that_finds_the_user_out_of_the_group_after_a_keep_only_plan_does_not_report_success(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = applied_iam(env_file)
    digest = planned_digest(env_file, iam, ["sns"])
    stale_after_replan(monkeypatch, lambda: leave_group(iam, PLATFORM_GROUP))
    code, output, error = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 1 and "Applied" not in output and not lines_of(output, "UNCHANGED"), f"the run must not report success:\n{output}{error}")
    check(PLATFORM_GROUP in output + error and SNS in output + error, f"the group and the policy must be named:\n{output}{error}")
    check(f"user {USER}: " in error and "would differ" in error, f"the statements the user lost must be named:\n{error}")


@pytest.mark.parametrize(
    ("service", "sid", "action"), [("ssm", "ReadMlflowMetadataReaderPassword", "ssm:GetParameter"), ("sns", "ManageAlertTopics", "sns:GetTopicAttributes")]
)
def test_a_scoped_run_refuses_when_the_selected_policy_is_the_users_boundary_and_only_the_join_grants_it(
    env_file: Path, service: str, sid: str, action: str
) -> None:
    # A boundary only limits: the same statements as the user's boundary give the user nothing until the join grants them, and the join gives the group.
    iam = applied_iam(env_file)
    name = f"{PROJECT}_{service}_policy"
    statement = next(item for item in iam.policies[name]["document"]["Statement"] if item["Sid"] == sid)
    probe = Request(action, as_list(statement["Resource"])[0], {})
    iam.user_boundary[USER] = name
    group = manage_policies.group_of(NAMES, service)
    leave_group(iam, group)
    check(principal_effects(iam, [probe]) == ("implicit_deny",), "the user must start without the read")
    others = sorted(set(manage_policies.GROUP_SERVICES[group.removeprefix(f"{PROJECT}_").removesuffix("_dev")]) - {service})
    for step in ("plan", "apply"):
        message, named = scoped_refusal(env_file, iam, step, [service])
        check(f"ADD USER         {USER} -> {group}" in message and named == others, f"the {step} refusal must name the join and its group: {message}")
    check(plan_and_apply(env_file, iam, [service, *others]) == 0 and principal_effects(iam, [probe]) == ("allow",), "the named run must allow the read")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_s3_run_also_renders_s3content_and_removes_the_deny_of_a_role_it_bounds(
    env_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    # s3 keeps a copy of the deny under another Sid, so the project user holds the same statements in both ends; only the role's boundary differs.
    copied = tmp_path / "policies"
    shutil.copytree(REPO_ROOT / "infra/iam/policies", copied)
    content_path, key_path = (copied / f"{render_policy.TEMPLATE_PREFIX}{service}_policy.json" for service in ("s3content", "s3"))
    content, key = (json.loads(path.read_text(encoding="utf-8")) for path in (content_path, key_path))
    deny = next(item for item in content["Statement"] if item["Sid"] == "DenyPercentSignInSingleCopyKeys")
    key["Statement"].append({**deny, "Sid": "RetainedDuplicateDeny"})
    key_path.write_text(json.dumps(key, indent=2) + "\n", encoding="utf-8")
    monkeypatch.setattr(manage_policies, "POLICIES_DIRECTORY", copied)
    iam = applied_iam(env_file)
    role, grant = "example_boundary_only_role", "example_external_role_grant"
    live_deny = next(item for item in iam.policies[S3_CONTENT]["document"]["Statement"] if item["Sid"] == deny["Sid"])
    probe = Request("s3:PutObject", as_list(live_deny["Resource"])[0].replace("*%*", "%" + "a" * 63), {"s3:if-none-match": ("*",)})
    iam.add_policy(
        grant, {"Version": "2012-10-17", "Statement": [{"Sid": "ExternalGrant", "Effect": "Allow", "Action": probe.action, "Resource": probe.resource}]}
    )
    iam.role_policies[role], iam.role_boundary[role] = {grant}, S3_CONTENT
    content["Statement"].remove(deny)
    content_path.write_text(json.dumps(content, indent=2) + "\n", encoding="utf-8")
    check(principal_effects(iam, [probe], "role", role) == ("deny",), "the role must start with the deny of its boundary")
    if action == "plan":
        check(planned_digest(env_file, iam, ["s3"]) != "", "the scoped plan selects the split family")
        return
    check(plan_and_apply(env_file, iam, ["s3"]) == 0 and principal_effects(iam, [probe], "role", role) == ("allow",), "the s3 run must remove the deny")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_run_of_a_boundary_refuses_while_an_unselected_policy_of_a_principal_it_bounds_is_stale(env_file: Path, action: str) -> None:
    # The boundary limits every policy the role holds, so the role's whole identity layer must match the full plan's end.
    iam = applied_iam(env_file)
    role = "example_boundary_role"
    iam.policies[SSM]["document"]["Statement"].append(
        {"Sid": "StaleExtraRead", "Effect": "Allow", "Action": "ssm:GetParameter", "Resource": f"arn:aws:ssm:eu-west-1:{ACCOUNT}:parameter/example-stale"}
    )
    iam.role_policies[role], iam.role_boundary[role] = {SSM}, SNS
    message, named = scoped_refusal(env_file, iam, action, ["sns"])
    check(named == ["ssm"] and "example-stale" not in message, f"the {action} refusal must name ssm and no resource: {message}")
    check(plan_and_apply(env_file, iam) == 0 and "StaleExtraRead" not in sids(iam, SSM), "the full plan must render the role's policy")


@pytest.mark.parametrize("boundary", [None, SSM])
def test_a_scoped_run_refuses_while_a_policy_of_a_principal_that_holds_no_selected_policy_is_stale(env_file: Path, boundary: str | None) -> None:
    # Design 3 left this stale policy for a later run; the full plan changes it, so a scoped run refuses and names it.
    iam = applied_iam(env_file)
    role = "example_unrelated_role"
    iam.policies[SSM]["document"]["Statement"].append(
        {"Sid": "StaleExtraRead", "Effect": "Allow", "Action": "ssm:GetParameter", "Resource": f"arn:aws:ssm:eu-west-1:{ACCOUNT}:parameter/example-stale"}
    )
    iam.role_policies[role] = {SSM}
    if boundary is not None:
        iam.role_boundary[role] = boundary
    changed_sns(iam)
    message, named = scoped_refusal(env_file, iam, "apply", ["sns"])
    check(named == ["ssm"] and "StaleExtraRead" in sids(iam, SSM), f"the refusal must name ssm and change nothing: {message}")
    check(plan_and_apply(env_file, iam, ["sns", *named]) == 0 and "StaleExtraRead" not in sids(iam, SSM), "the named run must render ssm")


# The line of a scoped refusal that names, in the form --policy accepts, every other policy the full plan changes.
ADD_LINE = re.compile(r"^Add to the command: ((?:--policy [a-z0-9]+ ?)+)$", re.MULTILINE)
MLFLOW_READ = "ReadMlflowMetadataReaderPassword"


def scoped_refusal(env_file: Path, iam: FakeIam, action: str, policies: list[str]) -> tuple[str, list[str]]:
    """Run a scoped action that must refuse before any write: the refusal text and the policies it names to add, as --policy values."""
    iam.calls.clear()
    with pytest.raises(manage_policies.ScopedRefusal) as error:
        manage_policies.run(arguments(env_file, action, policies=policies, digest=UNMATCHED_DIGEST), CONFIRMED, FakeSession(iam))
    message = str(error.value)
    check(iam.writes() == [], f"a scoped refusal must write nothing: {iam.writes()}")
    check("without --policy" in message, f"the refusal must name the full plan: {message}")
    check(ACCOUNT not in message and ENV["S3_BUCKET"] not in message, f"the refusal must not show the account or the bucket: {message}")
    found = ADD_LINE.findall(message)
    check(len(found) <= 1, f"the refusal names the policies to add once: {message}")
    return message, re.findall(r"--policy ([a-z0-9]+)", found[0]) if found else []


def mlflow_reader(iam: FakeIam) -> tuple[dict[str, Any], Request]:
    reader = next(statement for statement in iam.policies[SSM]["document"]["Statement"] if statement["Sid"] == MLFLOW_READ)
    return reader, Request("ssm:GetParameter", as_list(reader["Resource"])[0], {})


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_run_refuses_while_a_stale_deny_in_an_unselected_policy_keeps_a_holders_selected_read_denied(env_file: Path, action: str) -> None:
    # Round 6 Medium: the role holds the selected reader grant and a stale deny of the same read in sns; a scoped ssm apply reported success while denied.
    iam = applied_iam(env_file)
    reader, read = mlflow_reader(iam)
    iam.policies[SNS]["document"]["Statement"].append({**reader, "Effect": "Deny", "Sid": "StaleReaderDeny"})
    role = "example_cross_policy_role"
    iam.role_policies[role] = {SSM, SNS}
    check(principal_effects(iam, [read], "role", role) == ("deny",), "the role must start with the read denied")
    message, named = scoped_refusal(env_file, iam, action, ["ssm"])
    check(named == ["sns"], f"the refusal must name sns as a --policy value: {message}")
    check(principal_effects(iam, [read], "role", role) == ("deny",), "a refused run must leave the role as it was")
    check(plan_and_apply(env_file, iam, ["ssm", *named]) == 0, "the run with the named policies must apply the full plan")
    check(principal_effects(iam, [read], "role", role) == ("allow",), "the full plan must remove the stale deny")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_refusal_names_a_stale_boundary_in_the_form_that_policy_accepts(env_file: Path, action: str) -> None:
    # Round 6 Low: the refusal named the boundary by its IAM name, which --policy rejects; it must name the service key.
    iam = applied_iam(env_file)
    ssmcap = f"{PROJECT}_ssmcap_policy"
    reader, read = mlflow_reader(iam)
    iam.policies[ssmcap]["document"]["Statement"].append(copy.deepcopy(reader))
    iam.user_boundary[USER] = ssmcap
    check(principal_effects(iam, [read]) == ("allow",), "the stale boundary must start by allowing the read")
    message, named = scoped_refusal(env_file, iam, action, ["ssm"])
    check(named == ["ssmcap"] and f"--policy {ssmcap}" not in message, f"the refusal must name the boundary as ssmcap: {message}")
    check(plan_and_apply(env_file, iam, ["ssm", *named]) == 0 and principal_effects(iam, [read]) == ("implicit_deny",), "the named run must render it")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_refusal_names_the_policy_of_a_missing_attachment_whose_document_is_unchanged(env_file: Path, action: str) -> None:
    # Round 6 Low: the attachment of an unchanged ssm policy was missing and the refusal named no policy to add.
    iam = applied_iam(env_file)
    iam.user_boundary[USER] = SNS
    iam.groups[DATA_GROUP].discard(SSM)
    message, named = scoped_refusal(env_file, iam, action, ["sns"])
    check(named == ["ssm"] and f"ATTACH POLICY    {SSM} -> {DATA_GROUP}" in message, f"the refusal must name the attachment and ssm: {message}")
    check(plan_and_apply(env_file, iam, ["sns", *named]) == 0 and SSM in iam.groups[DATA_GROUP], "the named run must attach it")


def stale_other_policy(iam: FakeIam) -> None:
    iam.policies[SSM]["document"] = EMPTY_DOCUMENT


def stale_boundary(iam: FakeIam) -> None:
    iam.policies[f"{PROJECT}_ssmcap_policy"]["document"] = EMPTY_DOCUMENT
    iam.role_boundary["example_boundary_role"] = f"{PROJECT}_ssmcap_policy"
    iam.role_policies["example_boundary_role"] = {SNS}


def missing_attachment(iam: FakeIam) -> None:
    iam.groups[DATA_GROUP].discard(SSM)


def missing_join(iam: FakeIam) -> None:
    leave_group(iam)


def two_stale_policies(iam: FakeIam) -> None:
    iam.policies[SSM]["document"] = EMPTY_DOCUMENT
    iam.policies[ECR]["document"] = EMPTY_DOCUMENT


STALE_ELSEWHERE = [
    ("another policy", stale_other_policy, ["ssm"]),
    ("a boundary", stale_boundary, ["ssmcap"]),
    ("an attachment", missing_attachment, ["ssm"]),
    ("a join", missing_join, sorted(manage_policies.GROUP_SERVICES["data"])),
    ("two policies", two_stale_policies, ["ecr", "ssm"]),
]


@pytest.mark.parametrize("action", ["plan", "apply"])
@pytest.mark.parametrize(("label", "stale", "expected"), STALE_ELSEWHERE, ids=[item[0] for item in STALE_ELSEWHERE])
def test_a_scoped_run_with_any_other_stale_policy_boundary_attachment_or_join_refuses_and_names_each(
    env_file: Path, label: str, stale: Callable[[FakeIam], None], expected: list[str], action: str
) -> None:
    iam = applied_iam(env_file)
    sns = changed_sns(iam)
    stale(iam)
    message, named = scoped_refusal(env_file, iam, action, ["sns"])
    check(named == expected, f"{label}: the refusal must name {expected} as --policy values: {message}")
    check(iam.policies[sns]["document"] == EMPTY_DOCUMENT, f"{label}: the selected policy must not be written")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, ["sns", *named]) == 0, f"{label}: the run with the named policies must succeed")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and iam.writes() == [], f"{label}: the named run must reach the full end state: {iam.writes()}")


@pytest.mark.parametrize("action", ["plan", "apply"])
def test_a_scoped_run_refuses_while_the_full_plan_retires_a_policy(env_file: Path, action: str) -> None:
    iam, name = retired_policy_held_by_the_project_user(env_file)
    changed_sns(iam)
    message, named = scoped_refusal(env_file, iam, action, ["sns"])
    check(named == [] and name in message, f"a retirement only a run without --policy makes must be named as such: {message}")
    check(name in iam.policies and name in iam.user_policies[USER], "the retired policy must stay")


@pytest.mark.parametrize(
    ("scenario", "policies"),
    [
        pytest.param(baseline_for_changes, ["sns"], id="sns_update"),
        pytest.param(direct_sns_in_the_platform_group, ["sns"], id="sns_redundant_detach"),
        pytest.param(s3_document_old, ["s3"], id="s3_update"),
        pytest.param(s3_attachment_missing, ["s3"], id="s3_attachment"),
        pytest.param(s3_old_and_s3content_stale, ["s3"], id="s3_and_its_part"),
        pytest.param(s3content_stale, ["s3content"], id="the_part_selects_its_family"),
    ],
)
def test_a_scoped_run_with_nothing_else_stale_applies_exactly_the_selected_steps(
    env_file: Path, capsys: pytest.CaptureFixture[str], scenario: Scenario, policies: list[str]
) -> None:
    iam = scenario(env_file)
    full = planned_lines(env_file, iam, capsys)
    check(planned_lines(env_file, iam, capsys, policies) == full, "a scoped plan is the full plan")
    family = {member for service in policies for member in manage_policies.split_family(NAMES, NAMES.policy(service))}
    changing = [line for line in full if not line.startswith("KEEP")]
    check(changing and all(line.split()[2] in family for line in changing), f"every change must be of the selected family: {changing}")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, policies) == 0, "the scoped apply must succeed")
    check(iam.writes() and all(any(name in call for name in family) for call in iam.writes()), f"only the selected family may be written: {iam.writes()}")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and iam.writes() == [], f"the scoped apply must reach the full end state: {iam.writes()}")


FINAL_READ_CHANGES = [
    ("the user leaves a group", lambda iam: leave_group(iam, PLATFORM_GROUP), PLATFORM_GROUP),
    ("an unselected policy changes", lambda iam: iam.policies[SSM].__setitem__("document", EMPTY_DOCUMENT), SSM),
    ("an unselected policy loses an attachment", lambda iam: iam.groups[PLATFORM_GROUP].discard(ECR), ECR),
]


@pytest.mark.parametrize(("label", "change", "named"), FINAL_READ_CHANGES, ids=[item[0] for item in FINAL_READ_CHANGES])
def test_the_final_read_of_a_scoped_apply_compares_the_whole_end_state(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], label: str, change: Callable[[FakeIam], object], named: str
) -> None:
    iam = applied_iam(env_file)
    digest = planned_digest(env_file, iam, ["sns"])
    stale_after_replan(monkeypatch, lambda: change(iam))
    code, output, error = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 1 and "Applied" not in output and not lines_of(output, "UNCHANGED"), f"{label}: the run must not report success:\n{output}{error}")
    check(named in error, f"{label}: the final read must name the change:\n{error}")


def lose_the_grant_its_boundary_repeats(iam: FakeIam) -> None:
    iam.role_policies["example_layer_role"] = set()


def change_only_the_boundary(iam: FakeIam) -> None:
    iam.role_boundary["example_layer_role"] = SSM


@pytest.mark.parametrize(
    ("label", "change"),
    [("the identity layer only", lose_the_grant_its_boundary_repeats), ("the boundary layer only", change_only_the_boundary)],
    ids=["identity", "boundary"],
)
def test_the_final_read_of_a_scoped_apply_compares_each_layer_of_every_principal(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], label: str, change: Callable[[FakeIam], None]
) -> None:
    # The role holds sns and has sns as its boundary: a boundary statement never stands in for a lost grant, and a changed boundary alone is a change.
    iam = applied_iam(env_file)
    iam.role_policies["example_layer_role"], iam.role_boundary["example_layer_role"] = {SNS}, SNS
    digest = planned_digest(env_file, iam, ["sns"])
    stale_after_replan(monkeypatch, lambda: change(iam))
    code, output, error = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 1 and "Applied" not in output, f"{label}: the run must not report success:\n{output}{error}")
    check("role example_layer_role: " in error and "would differ" in error, f"{label}: the final read must name the role's statements:\n{error}")


def test_an_update_that_only_adds_an_allow_is_allowed_while_a_split_part_is_a_permissions_boundary(env_file: Path) -> None:
    # The boundary allows more at the end and loses no allow, so the role keeps everything it could do.
    iam = applied_iam(env_file)
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    document["Statement"] = [statement for statement in document["Statement"] if statement["Sid"] != "ReadSingleCopyContentObjects"]
    iam.policies[S3_CONTENT]["document"] = document
    role_with_the_split_whose_boundary_is_s3content(iam)
    check(plan_and_apply(env_file, iam) == 0 and "ReadSingleCopyContentObjects" in sids(iam, S3_CONTENT), "an update that removes no allow must run")


def test_an_update_that_adds_a_deny_that_overlaps_no_allow_of_the_boundary_is_allowed(env_file: Path) -> None:
    # The deny of older grants shares no request with an allow of the boundary that the role could use once the allow of the single-copy writes is gone.
    iam = applied_iam(env_file)
    stale_s3content(iam)
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    document["Statement"] = [statement for statement in document["Statement"] if statement["Sid"] != "CreateSingleCopyContentObjectsOnce"]
    iam.policies[S3_CONTENT]["document"] = document
    role_with_the_split_whose_boundary_is_s3content(iam)
    # Round 4: a boundary is compared by its statements, not by sampled requests, so any added deny of the boundary refuses the plan.
    check("example_boundary_role" in refused_plan(env_file, iam), "a deny added to a boundary must refuse the plan")


def retired_policy_with_a_copy_of_the_ssm_grant(iam: FakeIam, change: dict[str, Any]) -> str:
    name = f"{PROJECT}_secrets_policy"
    grant = {**copy.deepcopy(password_read_under_another_sid(iam)), **change}
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": [grant]}, versions=2)
    iam.user_policies[USER].add(name)
    return name


def test_a_retired_deny_is_not_kept_by_an_allow_of_the_same_action_and_resource(env_file: Path) -> None:
    iam = applied_iam(env_file)
    name = retired_policy_with_a_copy_of_the_ssm_grant(iam, {"Effect": "Deny"})
    message = refused_plan(env_file, iam)
    check(name in message and "deny" in message, f"the lost deny must be named: {message}")


@pytest.mark.parametrize(("resource", "kept"), [("ecs/optimized-ami", True), ("*", False)])
def test_a_retired_effect_is_kept_only_by_a_pattern_that_covers_all_of_it(env_file: Path, resource: str, kept: bool) -> None:
    iam = applied_iam(env_file)
    change = {"Action": "ssm:GetParameters", "Resource": f"arn:aws:ssm:eu-west-1::parameter/aws/service/{resource}"}
    name = retired_policy_with_a_copy_of_the_ssm_grant(iam, change)
    # Round 4: a retirement keeps each statement as written; a wider pattern that would keep the effect is not evaluated, so both refuse.
    check(name in refused_plan(env_file, iam), f"a retired statement that is not held as written must stop the retirement (wider pattern: {kept})")


def test_an_update_that_changes_only_a_sid_removes_no_effect_while_a_split_part_is_a_permissions_boundary(env_file: Path) -> None:
    iam = applied_iam(env_file)
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    document["Statement"][0]["Sid"] = "AnEarlierName"
    iam.policies[S3_CONTENT]["document"] = document
    role_with_the_split_whose_boundary_is_s3content(iam)
    check(plan_and_apply(env_file, iam) == 0 and "AnEarlierName" not in sids(iam, S3_CONTENT), "a Sid-only update must run: it removes no effect")


def test_a_boundary_that_appears_while_s3_gains_an_effect_stops_the_s3_update(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    document = copy.deepcopy(iam.policies[S3]["document"])
    document["Statement"].pop()
    iam.add_policy(S3, document, versions=5)
    iam.role_policies["example_boundary_role"] = {S3_CONTENT}
    digest = planned_digest(env_file, iam)
    iam.on_write[f"delete_policy_version {S3} v1"] = lambda: iam.role_boundary.update({"example_boundary_role": S3})
    capsys.readouterr()
    code = manage_policies.run(arguments(env_file, "apply", digest=digest), CONFIRMED, FakeSession(iam))
    output = capsys.readouterr().out
    check(not iam.on_write and code == 1 and f"create_policy_version {S3}" not in iam.calls, f"the s3 document must stay: {iam.calls}")
    check(
        any(line.startswith("UNCONFIRMED") and "role example_boundary_role" in line for line in output.splitlines()), f"the principal must be named:\n{output}"
    )


REGION_CONTEXT = {"aws:RequestedRegion": (ENV["AWS_REGION"],)}
WRITE_METHODS = (
    "create_policy",
    "create_policy_version",
    "delete_policy_version",
    "delete_policy",
    "create_group",
    "attach_group_policy",
    "detach_group_policy",
    "detach_user_policy",
    "add_user_to_group",
)


def probes_from(documents: list[dict[str, Any]]) -> list[Request]:
    """One request per action and resource pattern of the documents, with each wildcard replaced by one character: the oracle's own witnesses."""
    found: list[Request] = []
    for document in documents:
        for statement in document["Statement"]:
            if "${" in json.dumps(statement):
                continue
            for action in as_list(statement.get("Action", [])):
                for resource in as_list(statement.get("Resource", []))[:4]:
                    request = Request(action.replace("*", "x"), resource.replace("*", "x"), REGION_CONTEXT)
                    if request not in found:
                        found.append(request)
    return found


def principal_effects(iam: FakeIam, probes: list[Request], kind: str = "user", name: str = USER) -> tuple[str, ...]:
    """The effect IAM gives a user or a role for each probe: its own policies and its groups' (a user), and its permissions boundary."""
    if kind == "user":
        held = set(iam.user_policies.get(name, set())).union(*(iam.groups.get(group, set()) for group in iam.members.get(name, set())))
    else:
        held = set(iam.role_policies.get(name, set()))
    documents = [iam.policies[policy]["document"] for policy in sorted(held) if policy in iam.policies]
    boundary = (iam.role_boundary if kind == "role" else iam.user_boundary).get(name)
    if boundary in iam.policies:
        return tuple(decide_bounded(documents, [iam.policies[boundary]["document"]], request).effect for request in probes)
    return tuple(decide(documents, request).effect for request in probes)


Principals = list[tuple[str, str]]
Trace = list[tuple[str, dict[str, tuple[str, ...]]]]


def effects_of(iam: FakeIam, probes: list[Request], principals: Principals) -> dict[str, tuple[str, ...]]:
    return {f"{kind} {name}": principal_effects(iam, probes, kind, name) for kind, name in principals}


def trace_write(iam: FakeIam, method: str, probes: list[Request], principals: Principals, trace: Trace) -> None:
    original = getattr(iam, method)

    def traced(*args: Any, **kwargs: Any) -> Any:
        answer = original(*args, **kwargs)
        trace.append((method, effects_of(iam, probes, principals)))
        return answer

    setattr(iam, method, traced)


def trace_writes(iam: FakeIam, probes: list[Request], principals: Principals) -> Trace:
    """Record the effects of the principals after every IAM write: the states that the apply passes through."""
    trace: Trace = []
    for method in WRITE_METHODS:
        trace_write(iam, method, probes, principals, trace)
    return trace


def states_outside(trace: Trace, probes: list[Request], start: dict[str, tuple[str, ...]], end: dict[str, tuple[str, ...]]) -> list[str]:
    """Each probe of each state of the trace that is allowed although both the start and the end refuse it. A state may refuse what an end allows: a
    narrowed version holds only the allows both ends share while the plan runs."""
    return [
        f"after {call}: {principal} {probes[index]} is {effect} (start {start[principal][index]}, end {end[principal][index]})"
        for call, seen in trace
        for principal, effects in seen.items()
        for index, effect in enumerate(effects)
        if effect == "allow" and "allow" not in (start[principal][index], end[principal][index])
    ]


def run_ignoring_refusals(env_file: Path, iam: FakeIam, policies: list[str] | None = None) -> int | None:
    """Plan and apply as the owner does; a refusal of the whole plan is a result too (None)."""
    try:
        return plan_and_apply(env_file, iam, policies)
    except RuntimeError:
        return None


def every_state_is_the_start_or_the_end(env_file: Path, iam: FakeIam, principals: Principals, policies: list[str] | None = None) -> tuple[int | None, Trace]:
    """Run the apply and require that the effect of each principal, for each probe, is in every state either its start or the rendered end."""
    ideal = applied_iam(env_file)
    probes = probes_from([item["document"] for item in [*iam.policies.values(), *ideal.policies.values()]])
    start, end = effects_of(iam, probes, principals), effects_of(ideal, probes, principals)
    trace = trace_writes(iam, probes, principals)
    code = run_ignoring_refusals(env_file, iam, policies)
    outside = states_outside(trace, probes, start, end)
    check(not outside, "an intermediate state gave a principal an effect that neither end has:\n" + "\n".join(outside[:5]))
    return code, trace


def test_a_join_does_not_give_the_user_a_key_policy_that_is_not_yet_updated(env_file: Path) -> None:
    # The part is in place, the group holds the earlier s3 document, and the user is outside the group: the join must not carry the old wildcard.
    iam = applied_iam(env_file)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    leave_group(iam)
    every_state_is_the_start_or_the_end(env_file, iam, [("user", USER)])


def test_an_attachment_does_not_give_a_group_member_a_key_policy_that_is_not_yet_updated(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.policies[S3]["document"] = OLD_S3_DOCUMENT
    iam.groups[DATA_GROUP].discard(S3)
    every_state_is_the_start_or_the_end(env_file, iam, [("user", USER)])


def test_a_group_the_user_leaves_before_its_join_stops_every_later_write(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # The user holds both S3 policies, the part still stale, through another group, so no earlier proof sees an exposure. It leaves that group before the join.
    iam = research_read_still_in_s3content(env_file)
    leave_group(iam)
    other = "example_other_group"
    iam.groups[other], iam.group_users[other] = {S3, S3_CONTENT}, {USER}
    iam.members[USER].add(other)
    digest = planned_digest(env_file, iam)
    iam.on_write[f"add_user_to_group {DATA_GROUP}"] = lambda: leave_group(iam, other)
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    joined = iam.calls.index(f"add_user_to_group {DATA_GROUP}")
    check(not iam.on_write and iam.calls[joined + 1 :] == [], f"no write may follow the join after the state changed: {iam.calls}")
    check(code == 1 and "Applied" not in output, f"the run must not report success:\n{output}")


def test_a_default_version_that_switches_while_the_state_is_read_refuses_the_plan(env_file: Path) -> None:
    iam = applied_iam(env_file)
    new = iam.add_version(SNS, datetime(2026, 3, 1, tzinfo=UTC))
    iam.read_counts.clear()

    def switch(operation: str, target: str, count: int) -> None:
        # The second read of the holders of sns is after its version flags were checked.
        if (operation, target, count) == ("list_entities_for_policy", SNS, 2):
            for version in iam.policies[SNS]["versions"]:
                version["IsDefaultVersion"] = version["VersionId"] == new

    iam.read_hook = switch
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam))
    check(SNS in str(error.value) and "default version" in str(error.value), f"the policy must be named: {error.value}")


def retired_statement_with_a_variable(iam: FakeIam, resource: str) -> str:
    name = f"{PROJECT}_secrets_policy"
    statement = {"Sid": "OldVariable", "Effect": "Allow", "Action": "ssm:GetParameters", "Resource": resource}
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": [statement]}, versions=2)
    iam.user_policies[USER].add(name)
    return name


def test_a_retired_statement_with_a_policy_variable_is_kept_only_by_an_identical_statement(env_file: Path) -> None:
    # The wider pattern of the ssm policy covers the text of the variable, but IAM reads ${aws:username} as a value that the evaluator cannot decide.
    iam = applied_iam(env_file)
    name = retired_statement_with_a_variable(iam, "arn:aws:ssm:eu-west-1::parameter/aws/service/ecs/${aws:username}")
    check(name in refused_plan(env_file, iam), "a retired statement with a variable must stop the retirement unless an identical statement is kept")
    check(name in iam.policies and name in iam.user_policies[USER], "the retired policy must stay attached")


@pytest.mark.parametrize(("scenario", "policies"), [(s3content_stale, ["s3"]), (s3_document_old, ["s3content"])], ids=["s3", "s3content"])
def test_a_scoped_run_of_one_split_member_renders_the_other_member(env_file: Path, scenario: Scenario, policies: list[str]) -> None:
    iam = scenario(env_file)
    check(plan_and_apply(env_file, iam, policies) == 0, "the scoped run applies the full plan of the family")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and iam.writes() == [], f"both members must be rendered: {iam.writes()}")


def test_a_scoped_apply_that_leaves_the_data_group_at_its_last_write_does_not_report_success(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # The scoped end state is checked on the final read, not only for the selected policy: the user left a group the plan did not touch.
    iam = applied_iam(env_file)
    sns = changed_sns(iam)
    digest = planned_digest(env_file, iam, ["sns"])
    iam.on_write[f"create_policy_version {sns}"] = lambda: leave_group(iam, DATA_GROUP)
    code, output, error = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(not iam.on_write and code == 1 and "Applied" not in output, f"the run must not report success:\n{output}{error}")
    check(DATA_GROUP in output + error, f"the changed group must be named:\n{output}{error}")


def test_a_full_apply_whose_final_read_shows_a_new_direct_attachment_does_not_report_success(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    sns = changed_sns(iam)
    digest = planned_digest(env_file, iam)
    iam.on_write[f"create_policy_version {sns}"] = lambda: iam.user_policies[USER].add(S3_CONTENT)
    code, output, error = run_apply(env_file, iam, digest, capsys)
    check(not iam.on_write and code == 1 and "Applied" not in output, f"the run must not report success:\n{output}{error}")


def test_a_moved_statement_under_another_sid_is_dropped_by_s3content_before_s3_gains_it(env_file: Path) -> None:
    # The statement is the same effect with another name: a Sid is never part of what a statement is.
    iam = research_read_still_in_s3content(env_file)
    moved = next(item for item in iam.policies[S3_CONTENT]["document"]["Statement"] if item["Sid"] == RESEARCH_READ)
    moved["Sid"] = "EarlierResearchRead"
    code, trace = every_state_is_the_start_or_the_end(env_file, iam, [("user", USER)])
    check(code == 0 and trace, "the run must finish the move")
    updates = [call for call in iam.calls if call.startswith("create_policy_version")]
    check(updates == [f"create_policy_version {S3_CONTENT}", f"create_policy_version {S3}"], f"s3 must gain the statement last: {updates}")


def without_the_percent_deny(iam: FakeIam) -> None:
    """The live s3content lacks the deny of keys with a percent sign, which overlaps its own allow of the single-copy writes."""
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    document["Statement"] = [statement for statement in document["Statement"] if statement["Sid"] != "DenyPercentSignInSingleCopyKeys"]
    iam.policies[S3_CONTENT]["document"] = document


@pytest.mark.parametrize("policies", [["s3content"], None])
def test_an_update_that_adds_a_deny_over_an_allow_of_a_split_part_is_refused_while_it_is_a_permissions_boundary(
    env_file: Path, policies: list[str] | None
) -> None:
    # The role's boundary would stop allowing what it allowed: the split part's effect changes although it removes no statement.
    iam = applied_iam(env_file)
    without_the_percent_deny(iam)
    role_with_the_split_whose_boundary_is_s3content(iam)
    message = refused_plan(env_file, iam, "plan", policies)
    check("role example_boundary_role" in message and S3_CONTENT in message, f"the role and the part must be named: {message}")


def test_a_user_that_uses_a_split_part_as_its_boundary_is_judged_like_a_role(env_file: Path) -> None:
    iam = applied_iam(env_file)
    without_the_percent_deny(iam)
    iam.user_policies["example_boundary_user"] = {S3, S3_CONTENT}
    iam.user_boundary["example_boundary_user"] = S3_CONTENT
    message = refused_plan(env_file, iam)
    check("user example_boundary_user" in message and S3_CONTENT in message, f"the user and the part must be named: {message}")


def test_a_retired_statement_with_a_policy_variable_is_kept_by_an_identical_statement_under_another_sid(env_file: Path) -> None:
    iam = applied_iam(env_file)
    own_sessions = next(item for item in iam.policies[SSM]["document"]["Statement"] if item["Sid"] == "EndOwnSessions")
    name = f"{PROJECT}_secrets_policy"
    iam.add_policy(name, {"Version": "2012-10-17", "Statement": [{**own_sessions, "Sid": "OldEndOwnSessions"}]}, versions=2)
    iam.user_policies[USER].add(name)
    check(plan_and_apply(env_file, iam) == 0 and name not in iam.policies, "an identical statement keeps the effect: the retirement must run")


def test_a_group_membership_of_another_principal_is_part_of_the_snapshot(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Another user holds s3 directly and s3content through a group, so the moved grant stays with it. When it leaves that group after the new plan,
    # the first write is refused: every group of every affected principal is read.
    iam = research_read_still_in_s3content(env_file)
    other = "example_other_user"
    iam.user_policies[other] = {S3}
    iam.groups["example_other_group"] = {S3_CONTENT}
    iam.members[other], iam.group_users["example_other_group"] = {"example_other_group"}, {other}
    digest = planned_digest(env_file, iam)
    iam.calls.clear()
    stale_after_replan(monkeypatch, lambda: leave_group(iam, "example_other_group", other))
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    refused = lines_of(output, "REFUSED")
    check(
        code == 1 and iam.writes() == [] and len(refused) == 1 and "example_other_group" in refused[0],
        f"the group of another principal is part of the snapshot:\n{output}",
    )


def test_export_reads_each_default_version_with_the_checked_reader(env_file: Path, tmp_path: Path) -> None:
    iam = applied_iam(env_file)
    new = iam.add_version(SNS, datetime(2026, 3, 1, tzinfo=UTC))
    switch_default_during_the_read(iam, SNS, new)
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(
            argparse.Namespace(
                action="export", admin_profile="example_administrator", env_file=env_file, output_directory=tmp_path, policies=None, digest=None
            ),
            {},
            FakeSession(iam),
        )
    check(SNS in str(error.value) and "default version" in str(error.value), f"the policy must be named: {error.value}")


def test_a_project_policy_that_appears_while_the_state_is_read_refuses_the_plan(env_file: Path) -> None:
    iam = applied_iam(env_file)
    iam.read_counts.clear()
    retired = f"{PROJECT}_secrets_policy"

    def appear(operation: str, target: str, count: int) -> None:
        # Another administrator creates a project policy after the first listing and before the end of the reads.
        if (operation, target, count) == ("list_entities_for_policy", SNS, 1) and retired not in iam.policies:
            iam.add_policy(retired, EMPTY_DOCUMENT)

    iam.read_hook = appear
    with pytest.raises(RuntimeError) as error:
        manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam))
    check(retired in str(error.value), f"the policy that appeared must be named: {error.value}")


def test_a_member_of_a_group_that_holds_only_s3content_would_lose_the_moved_grant(env_file: Path) -> None:
    # The user holds nothing else, so only the members of the group lead to it: the judge asks the evaluator about every user of every holder group.
    iam = research_read_still_in_s3content(env_file)
    iam.groups["example_other_group"] = {S3_CONTENT}
    iam.members["example_other_user"], iam.group_users["example_other_group"] = {"example_other_group"}, {"example_other_user"}
    message = refused_plan(env_file, iam)
    check("user example_other_user" in message and "would be lost" in message, f"the member and the lost effect must be named: {message}")


def test_a_snapshot_that_reaches_more_objects_than_the_limit_stops_the_plan(env_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    iam = applied_iam(env_file)
    monkeypatch.setattr(manage_policies, "MAX_SNAPSHOT_OBJECTS", 5)
    message = refused_plan(env_file, iam)
    check("more than 5 IAM objects" in message, f"the limit must be named: {message}")


# StringEquals compares the value as written: a condition value "*" matches only a request whose key is "*".
LITERAL_ANY = {"StringEquals": {"s3:if-none-match": "*"}}


def retired_lakehouse_policy_with(iam: FakeIam, statement: dict[str, Any]) -> str:
    """A retired policy, held directly by the project user, that holds one statement."""
    retired = f"{PROJECT}_lakehouse_policy"
    iam.add_policy(retired, {"Version": "2012-10-17", "Statement": [statement]})
    iam.user_policies[USER].add(retired)
    return retired


def test_a_retired_deny_with_a_literal_asterisk_in_string_equals_is_kept_unless_another_path_keeps_it(env_file: Path) -> None:
    iam = applied_iam(env_file)
    resource = f"arn:aws:s3:::{ENV['S3_BUCKET']}/lakehouse/example"
    retired = retired_lakehouse_policy_with(
        iam, {"Sid": "LegacyConditionalDeny", "Effect": "Deny", "Action": "s3:PutObject", "Resource": resource, "Condition": LITERAL_ANY}
    )
    request = Request("s3:PutObject", resource, {"s3:if-none-match": ("*",)})
    check(principal_effects(iam, [request]) == ("deny",), "the deny must apply to the request at the start")
    message = refused_plan(env_file, iam)
    check(retired in iam.policies and retired in message and "LegacyConditionalDeny" in message, f"the retirement must be refused and named: {message}")


def test_a_stale_s3content_allow_with_a_literal_asterisk_in_string_equals_is_not_given_to_a_member_before_its_repair(env_file: Path) -> None:
    iam = research_read_still_in_s3content(env_file)
    iam.groups[DATA_GROUP].discard(S3_CONTENT)
    resource = f"arn:aws:s3:::{ENV['S3_BUCKET']}/research/example"
    allow = {"Sid": "StaleConditionalResearchWrite", "Effect": "Allow", "Action": "s3:PutObject", "Resource": resource, "Condition": LITERAL_ANY}
    iam.policies[S3_CONTENT]["document"]["Statement"].append(allow)
    request = Request("s3:PutObject", resource, {"s3:if-none-match": ("*",)})
    check(principal_effects(iam, [request]) == ("implicit_deny",), "the request must be denied at the start")
    trace = trace_writes(iam, [request], [("user", USER)])
    check(plan_and_apply(env_file, iam) == 0, "the run must finish")
    reached = [call for call, seen in trace if any("allow" in effects for effects in seen.values())]
    check(trace and not reached, f"the stale statement must reach the user in no state: {reached}")
    check("StaleConditionalResearchWrite" not in sids(iam, S3_CONTENT), "the stale statement must be gone at the end")


def test_a_membership_that_ends_during_the_read_after_a_write_stops_the_next_write(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # The user holds sns directly and through the platform group. The direct detach that the group path replaces comes first, then the update of sns.
    iam = applied_iam(env_file)
    iam.user_policies[USER].add(SNS)
    document = copy.deepcopy(iam.policies[SNS]["document"])
    document["Statement"][0]["Sid"] = "OlderSid"
    iam.policies[SNS]["document"] = document
    digest = planned_digest(env_file, iam, ["sns"])
    detach, update, listings = f"detach_user_policy {USER} {SNS}", f"create_policy_version {SNS}", []

    def leave_at_the_last_listing(operation: str, target: str, count: int) -> None:
        # The second listing after the detach ends the read after it: the user and its groups were read before it.
        if operation == "list_policies" and detach in iam.calls:
            listings.append(count)
            if len(listings) == 2:
                leave_group(iam, PLATFORM_GROUP)

    iam.read_hook = leave_at_the_last_listing
    code, output, _ = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(len(listings) >= 2 and detach in iam.calls and PLATFORM_GROUP not in iam.members[USER], f"the membership must end during the read: {iam.calls}")
    check(update not in iam.calls, f"the update must not run: {iam.calls}")
    refused = lines_of(output, "REFUSED")
    check(code == 1 and any(PLATFORM_GROUP in line for line in refused), f"the refused update must name the membership that changed:\n{output}")


def test_a_refusal_names_the_statement_and_never_the_resource_it_was_judged_on(env_file: Path) -> None:
    iam = applied_iam(env_file)
    marker = "example-synthetic-private-value"
    resource = f"arn:aws:s3:::{ENV['S3_BUCKET']}/lakehouse/{marker}"
    retired = retired_lakehouse_policy_with(iam, {"Sid": "LegacyDiagnosticDeny", "Effect": "Deny", "Action": "s3:PutObject", "Resource": resource})
    message = refused_plan(env_file, iam)
    check(marker not in message and ENV["S3_BUCKET"] not in message, f"the refusal must not show the resource: {message}")
    check(retired in message and "LegacyDiagnosticDeny" in message and "s3:PutObject" in message, f"the policy, statement and action must be named: {message}")


def test_a_change_after_the_plan_is_named_by_its_field_without_the_arns_it_holds(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = applied_iam(env_file)
    changed_sns(iam)
    digest = planned_digest(env_file, iam)
    stale_after_replan(monkeypatch, lambda: iam.user_boundary.update({USER: SNS}))
    code, output, error = run_apply(env_file, iam, digest, capsys)
    refused = lines_of(output, "REFUSED")
    check(code == 1 and any(f"user {USER}: boundary" in line for line in refused), f"the refused step must name the changed field:\n{output}")
    check(ACCOUNT not in output + error, f"the diagnostics must not show the account:\n{output}{error}")


def denied(operation: str) -> ClientError:
    """IAM's refusal: its message names the caller by ARN, with the account."""
    return ClientError({"Error": {"Code": "AccessDenied", "Message": f"User: arn:aws:iam::{ACCOUNT}:user/example_administrator is not authorized"}}, operation)


def deny_the_write(iam: FakeIam, write: str) -> None:
    def refuse() -> None:
        raise denied("CreatePolicyVersion")

    iam.on_write[write] = refuse


def deny_reads_after(iam: FakeIam, write: str) -> None:
    def refuse(operation: str, target: str, count: int) -> None:
        if write in iam.calls:
            raise denied(operation)

    iam.read_hook = refuse


@pytest.mark.parametrize("fault", [deny_the_write, deny_reads_after])
def test_an_aws_error_is_named_by_its_code_without_the_arns_of_its_message(
    env_file: Path, capsys: pytest.CaptureFixture[str], fault: Callable[[FakeIam, str], None]
) -> None:
    iam = applied_iam(env_file)
    changed_sns(iam)
    digest = planned_digest(env_file, iam)
    fault(iam, f"create_policy_version {SNS}")
    code, output, error = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and "AccessDenied" in output + error, f"the error must be named by its code:\n{output}{error}")
    check(ACCOUNT not in output + error, f"the diagnostics must not show the account:\n{output}{error}")


# Two regions in one StringEquals list: IAM allows a request whose region equals any value of the list.
TWO_REGIONS = [ENV["AWS_REGION"], "us-east-1"]
REGIONAL_DESCRIBE = "ec2:DescribeInstances"


def regional_requests() -> list[Request]:
    return [Request(REGIONAL_DESCRIBE, "*", {"aws:RequestedRegion": (region,)}) for region in TWO_REGIONS]


def regional_describe(sid: str, regions: list[str]) -> dict[str, Any]:
    return {"Sid": sid, "Effect": "Allow", "Action": REGIONAL_DESCRIBE, "Resource": "*", "Condition": {"StringEquals": {"aws:RequestedRegion": regions}}}


@pytest.mark.parametrize("order", [1, -1], ids=["listed", "reversed"])
def test_a_retirement_that_loses_a_later_value_of_a_condition_list_is_refused(env_file: Path, order: int) -> None:
    # The project policies allow the first region only, so only the retired statement allows the second.
    iam = applied_iam(env_file)
    retired = retired_lakehouse_policy_with(iam, regional_describe("LegacyRegionalDescribe", TWO_REGIONS[::order]))
    check(principal_effects(iam, regional_requests()) == ("allow", "allow"), "both regions must be allowed at the start")
    message = refused_plan(env_file, iam)
    check(retired in iam.policies and "LegacyRegionalDescribe" in message, f"the retirement must be refused and named: {message}")
    check(REGIONAL_DESCRIBE in message and "us-east-1" not in message, f"the refusal must name the action and not the condition value: {message}")


@pytest.mark.parametrize("order", [1, -1], ids=["listed", "reversed"])
def test_a_stale_s3content_allow_of_a_later_condition_value_is_not_given_to_a_member_before_its_repair(env_file: Path, order: int) -> None:
    iam = research_read_still_in_s3content(env_file)
    iam.groups[DATA_GROUP].discard(S3_CONTENT)
    iam.policies[S3_CONTENT]["document"]["Statement"].append(regional_describe("StaleRegionalDescribe", TWO_REGIONS[::order]))
    check(principal_effects(iam, regional_requests()[1:]) == ("implicit_deny",), "the second region must be denied at the start")
    trace = trace_writes(iam, regional_requests()[1:], [("user", USER)])
    check(plan_and_apply(env_file, iam) == 0, "the run must finish")
    reached = [call for call, seen in trace if any("allow" in effects for effects in seen.values())]
    check(trace and not reached, f"the stale statement must reach the user in no state: {reached}")
    check("StaleRegionalDescribe" not in sids(iam, S3_CONTENT), "the stale statement must be gone at the end")


def deny_the_first_listing(iam: FakeIam) -> None:
    def refuse(operation: str, target: str, count: int) -> None:
        if operation == "list_policies":
            raise denied("ListPolicies")

    iam.read_hook = refuse


def lose_the_endpoint(iam: FakeIam) -> None:
    def refuse(operation: str, target: str, count: int) -> None:
        if operation == "list_policies":
            raise EndpointConnectionError(endpoint_url="https://iam.amazonaws.com/")

    iam.read_hook = refuse


def refuse_a_parameter(iam: FakeIam) -> None:
    # The SDK's own check of a parameter quotes the value it refused, here an ARN with the account.
    def refuse(operation: str, target: str, count: int) -> None:
        if operation == "list_policies":
            raise ParamValidationError(report=f"Invalid length for parameter PolicyArn, value: arn:aws:iam::{ACCOUNT}:policy/example")

    iam.read_hook = refuse


@pytest.mark.parametrize(
    ("fault", "named"),
    [(deny_the_first_listing, "AccessDenied on ListPolicies"), (lose_the_endpoint, "EndpointConnectionError"), (refuse_a_parameter, "ParamValidationError")],
)
def test_a_read_that_fails_before_the_first_write_is_named_by_its_code_without_the_account(
    env_file: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], fault: Callable[[FakeIam], None], named: str
) -> None:
    iam = applied_iam(env_file)
    fault(iam)
    monkeypatch.setattr(manage_policies.boto3, "Session", FakeSession(iam))
    monkeypatch.setattr(sys, "argv", ["manage_policies", "plan", "--admin-profile", "example_administrator", "--env-file", str(env_file)])
    capsys.readouterr()
    with pytest.raises(SystemExit) as stopped:
        manage_policies.main()
    output, error = capsys.readouterr()
    check(ACCOUNT not in output + error and "arn:" not in output + error, f"the diagnostics must not show the caller's ARN:\n{output}{error}")
    check(stopped.value.code == 2 and named in error and not iam.writes(), f"the failed read must stop the run and be named:\n{output}{error}")


def test_a_boundary_that_loses_an_older_statement_and_gains_a_deny_is_refused_with_both_statements_named(env_file: Path) -> None:
    # The live s3content part holds the create grant without its condition under an older Sid and lacks a rendered deny: one finding holds a statement
    # of the live version and one of the rendered version of the same policy.
    iam = applied_iam(env_file)
    role = "example_boundary_role"
    iam.role_policies[role], iam.role_boundary[role] = set(), S3_CONTENT
    document = copy.deepcopy(iam.policies[S3_CONTENT]["document"])
    older = next(item for item in document["Statement"] if item["Sid"] == "CreateSingleCopyContentObjectsOnce")
    older["Sid"] = "LegacyUnconditionalCreate"
    del older["Condition"]
    iam.policies[S3_CONTENT]["document"] = document
    stale_s3content(iam)
    message = refused_plan(env_file, iam)
    check(role in message and S3_CONTENT in message and "s3:PutObject" in message, f"the refusal must name the role, the part and the action: {message}")
    named = ("LegacyUnconditionalCreate", "DenyOlderGrantsInSingleCopyFolders")
    check(all(sid in message for sid in named), f"the refusal must name the statement the boundary loses and the deny it gains: {message}")


# Round 4: every intermediate state is within the start or the end by construction. The property below is the test oracle: the evaluator decides every
# request of a finite universe (each action, resource, tag-key set and principal tag value), so no sampled request decides it.
NAMES = manage_policies.Names(PROJECT, "dev")
PROPERTY_TOPICS = tuple(f"arn:aws:sns:{ENV['AWS_REGION']}:{ACCOUNT}:example_{suffix}" for suffix in ("a", "b"))
PROPERTY_ACTIONS = ("sns:Publish", "sns:UntagResource")
PROPERTY_TAG_SETS: tuple[tuple[str, ...] | None, ...] = (None, ("Project",), ("Owner",), ("Project", "Owner"))
PROPERTY_TEAMS = (None, "a", "b")
PROPERTY_CONDITIONS: list[dict[str, Any] | None] = [
    None,
    {"ForAllValues:StringEquals": {"aws:TagKeys": ["Project", "Owner"]}},
    {"ForAllValues:StringLike": {"aws:TagKeys": ["Proj*", "Own*"]}},
    {"ForAnyValue:StringEquals": {"aws:TagKeys": ["Owner"]}},
    {"StringEquals": {"aws:PrincipalTag/team": ["a", "b"]}},
    {"StringLike": {"aws:PrincipalTag/team": "?"}},
    {"Null": {"aws:TagKeys": "false"}},
    {"ForAllValues:StringEquals": {"aws:TagKeys": ["Project"]}, "Null": {"aws:TagKeys": "false"}},
]


class Picks:
    """A seeded, repeatable choice of test cases (a linear congruential generator): the same seed gives the same cases on every machine."""

    def __init__(self, seed: int) -> None:
        self.state = seed + 1

    def random(self) -> float:
        self.state = (self.state * 6364136223846793005 + 1442695040888963407) % 2**64
        return (self.state >> 11) / 2**53

    def choice(self, items: list[Any]) -> Any:
        return items[int(self.random() * len(items))]

    def randint(self, low: int, high: int) -> int:
        return low + int(self.random() * (high - low + 1))


def property_requests() -> list[Request]:
    requests = []
    for action in PROPERTY_ACTIONS:
        for resource in PROPERTY_TOPICS:
            for tags in PROPERTY_TAG_SETS:
                for team in PROPERTY_TEAMS:
                    context = {key: value for key, value in (("aws:tagkeys", tags), ("aws:principaltag/team", (team,) if team else None)) if value}
                    requests.append(Request(action, resource, context))
    return requests


def property_statement(rng: Picks, sid: str) -> dict[str, Any]:
    statement: dict[str, Any] = {
        "Sid": sid,
        "Effect": rng.choice(["Allow", "Allow", "Deny"]),
        "Action": rng.choice([*PROPERTY_ACTIONS, "sns:*", "sns:Untag*", list(PROPERTY_ACTIONS)]),
        "Resource": rng.choice([*PROPERTY_TOPICS, "*", PROPERTY_TOPICS[0][:-1] + "*"]),
    }
    condition = rng.choice(PROPERTY_CONDITIONS)
    if condition:
        statement["Condition"] = copy.deepcopy(condition)
    return statement


def property_pair(rng: Picks) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """A before and an after list: the after keeps some statements of the before (some under another Sid) and adds new ones; Sids may repeat across them."""
    before = [property_statement(rng, f"Before{index}") for index in range(rng.randint(1, 4))]
    kept = [dict(item, Sid=rng.choice([item["Sid"], f"Renamed{index}"])) for index, item in enumerate(before) if rng.random() < 0.5]
    after = kept + [property_statement(rng, rng.choice([f"Before{index}", f"After{index}"])) for index in range(rng.randint(0, 3))]
    return before, after or [property_statement(rng, "After0")]


def property_case(env_file: Path, seed: int) -> tuple[FakeIam, dict[str, Any]]:
    """Scenario by seed: 0 the sns policy changes; 1 it also reaches the user only at the end (newly attached); 2 as 1, and a retired policy that holds
    statements of the after document (and so may retire) is held directly at the start."""
    rng = Picks(seed)
    iam = applied_iam(env_file)
    documents = {name: copy.deepcopy(entry["document"]) for name, entry in iam.policies.items()}
    before, after = property_pair(rng)
    iam.policies[SNS]["document"] = {"Version": "2012-10-17", "Statement": before}
    documents[SNS] = {"Version": "2012-10-17", "Statement": after}
    if seed % 2:
        # A second changed policy of the user, in the other group: a narrowed version must not give an allow while another policy lacks its new deny.
        before_ssm, after_ssm = property_pair(rng)
        iam.policies[SSM]["document"] = {"Version": "2012-10-17", "Statement": before_ssm}
        documents[SSM] = {"Version": "2012-10-17", "Statement": after_ssm}
    if seed % 3:
        iam.groups[PLATFORM_GROUP].discard(SNS)
    if seed % 3 == 2:
        retired = [dict(item, Sid=f"Legacy{index}") for index, item in enumerate(after) if rng.random() < 0.7] or [dict(after[0], Sid="Legacy0")]
        retired_lakehouse_policy_with(iam, retired[0])
        iam.policies[f"{PROJECT}_lakehouse_policy"]["document"]["Statement"] = retired
    return iam, documents


def user_effects(state: manage_policies.State, requests: list[Request]) -> list[str]:
    user = state[manage_policies.USERS][USER]
    groups = [state[manage_policies.GROUPS][group]["attached"] for group in user["groups"] if group in state[manage_policies.GROUPS]]
    held = sorted({*user["direct"], *(name for attached in groups for name in attached)} & state[manage_policies.POLICIES].keys())
    documents = [state[manage_policies.POLICIES][name]["document"] for name in held]
    return [decide(documents, request).effect for request in requests]


def test_every_intermediate_state_of_a_plan_allows_nothing_that_both_ends_refuse(env_file: Path) -> None:
    requests = property_requests()
    planned = narrowed = 0
    for seed in range(90):
        iam, documents = property_case(env_file, seed)
        try:
            plan = manage_policies.make_plan(iam, NAMES, documents, None)
        except RuntimeError as error:
            check("Legacy" in str(error) or "retiring" in str(error), f"seed {seed}: only a retirement that drops a statement may refuse: {error}")
            continue
        planned += 1
        narrowed += any(step.narrowed for step in plan.steps)
        states = manage_policies.walk(NAMES, documents, plan.state, plan.steps)[0]
        start, end = user_effects(states[0], requests), user_effects(states[-1], requests)
        for index, state in enumerate(states[1:-1], start=1):
            for request, now, first, last in zip(requests, user_effects(state, requests), start, end, strict=True):
                check(
                    now != "allow" or "allow" in (first, last),
                    f"seed {seed}, state {index}: {request} is allowed although both ends refuse it; steps {[step.text() for step in plan.steps]}",
                )
        final = states[-1][manage_policies.POLICIES]
        check(
            all(final[name]["sha256"] == manage_policies.document_hash(document) for name, document in documents.items()),
            f"seed {seed}: the plan must end in the rendered documents",
        )
        check(f"{PROJECT}_lakehouse_policy" not in final, f"seed {seed}: a retired policy must be deleted at the end")
    check(planned >= 60 and narrowed >= 30, f"the cases must reach plans with narrowed versions: {planned} planned, {narrowed} narrowed")


def test_a_narrowed_version_holds_the_shared_allows_and_every_deny_and_renames_a_repeated_sid() -> None:
    allow = {"Sid": "Same", "Effect": "Allow", "Action": "sns:Publish", "Resource": "*"}
    gone = {"Sid": "Gone", "Effect": "Allow", "Action": "sns:UntagResource", "Resource": "*"}
    new = {"Sid": "New", "Effect": "Allow", "Action": "sns:TagResource", "Resource": "*"}
    old_deny = {"Sid": "Guard", "Effect": "Deny", "Action": "sns:DeleteTopic", "Resource": "*"}
    new_deny = {"Sid": "Guard", "Effect": "Deny", "Action": "sns:SetTopicAttributes", "Resource": "*"}
    before = {"Version": "2012-10-17", "Statement": [allow, gone, old_deny]}
    after = {"Version": "2012-10-17", "Statement": [allow, new, new_deny]}
    common = manage_policies.narrowed_document(before, after, manage_policies.COMMON)["Statement"]
    check(common == [allow, new_deny, dict(old_deny, Sid="GuardBefore")], f"the narrowed version must hold the shared allow and both denies: {common}")
    deny_only = manage_policies.narrowed_document(before, after, manage_policies.DENY_ONLY)["Statement"]
    check(deny_only == [new_deny, dict(old_deny, Sid="GuardBefore")], f"a deny-only version must hold no allow: {deny_only}")
    empty = manage_policies.narrowed_document(manage_policies.EMPTY_DOCUMENT, {"Version": "2012-10-17", "Statement": [new]}, manage_policies.DENY_ONLY)
    check(empty["Statement"] == [manage_policies.NO_STATEMENT], f"a version with no statement must hold the placeholder deny: {empty}")


def test_every_plan_narrows_grants_removes_and_then_writes_the_rendered_documents(env_file: Path) -> None:
    # Seed 5 is scenario 2: sns changes and reaches the user only at the end, and a retired policy is held at the start.
    iam, documents = property_case(env_file, 5)
    steps = manage_policies.make_plan(iam, NAMES, documents, None).steps
    narrowed = {step.name for step in steps if step.narrowed}
    text = [step.text() for step in steps]

    def positions(*kinds: str, final: bool = False) -> list[int]:
        return [index for index, step in enumerate(steps) if step.kind in kinds and (not final or step.name in narrowed)]

    narrow, grants = positions("narrow_policy", "create_policy"), positions("attach_policy", "add_user")
    removals, finals = positions("detach_user", "retire_policy"), positions("update_policy", final=True)
    check(SNS in narrowed and narrow and grants and removals and finals, f"the case must reach every phase: {text}")
    check(max(narrow) < min(grants) and max(grants) < min(removals) and max(removals) < min(finals), f"the phases must come in order: {text}")


def untag_resource(iam: FakeIam) -> str:
    resource: str = iam.policies[SNS]["document"]["Statement"][0]["Resource"][0]
    return resource


@pytest.mark.parametrize(
    ("sid", "condition", "probe"),
    [
        ("LegacyUntagDeny", {"ForAllValues:StringEquals": {"aws:TagKeys": ["Project", "Owner"]}, "Null": {"aws:TagKeys": "false"}}, ("Owner",)),
        ("LegacyWildcardUntagDeny", {"ForAllValues:StringLike": {"aws:TagKeys": ["Project*", "Owner*"]}}, ("Ownerx",)),
    ],
    ids=["for_all_values_subset", "for_all_values_wildcard"],
)
def test_a_retired_for_all_values_deny_that_a_surviving_deny_covers_only_in_part_is_refused(
    env_file: Path, sid: str, condition: dict[str, Any], probe: tuple[str, ...]
) -> None:
    # Reviewer round 3, finding 1: grouped ForAllValues samples hit the surviving deny and the retirement deleted the legacy deny.
    iam = applied_iam(env_file)
    resource = untag_resource(iam)
    statement = {"Sid": sid, "Effect": "Deny", "Action": "sns:UntagResource", "Resource": resource, "Condition": condition}
    retired = retired_lakehouse_policy_with(iam, statement)
    request = Request("sns:UntagResource", resource, {"aws:tagkeys": probe})
    check(principal_effects(iam, [request]) == ("deny",), "the single-key request must be denied at the start")
    message = refused_plan(env_file, iam)
    check(sid in message and "a deny" in message and resource not in message, f"the retirement must be refused and name the deny: {message}")
    check(retired in iam.policies and not iam.writes(), "nothing may be written")


def test_a_condition_with_many_value_lists_is_planned_without_expanding_its_values(env_file: Path) -> None:
    # Reviewer round 3, finding 2: twelve five-value lists made 244,140,625 contexts before the request limit. No context is built now.
    iam = applied_iam(env_file)
    documents = {name: copy.deepcopy(entry["document"]) for name, entry in iam.policies.items()}
    condition = {"StringEquals": {f"aws:PrincipalTag/Example{index}": list("abcde") for index in range(12)}}
    statement = {"Sid": "ManyLists", "Effect": "Allow", "Action": "sns:Publish", "Resource": PROPERTY_TOPICS[0], "Condition": condition}
    documents[SNS] = {"Version": "2012-10-17", "Statement": [*documents[SNS]["Statement"], statement]}
    started = datetime.now(UTC)
    plan = manage_policies.make_plan(iam, NAMES, documents, None)
    check(datetime.now(UTC) - started < timedelta(seconds=5), "the plan must not expand the condition values")
    check([step.kind for step in plan.steps if step.name == SNS] == ["update_policy"], f"adding an allow needs no narrowed version: {plan.steps}")


def test_a_write_whose_readback_differs_stops_the_run_before_the_final_version(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # Round 1 H2 kept: every write, the narrowed version too, is followed by a fresh read that must equal the expected state.
    iam = applied_iam(env_file)
    iam.policies[SNS]["document"] = OTHER_DOCUMENT
    digest = planned_digest(env_file, iam)
    write = f"create_policy_version {SNS}"
    iam.on_write[write] = lambda: leave_group(iam, PLATFORM_GROUP)
    code, output, _ = run_apply(env_file, iam, digest, capsys)
    check(code == 1 and iam.writes().count(write) == 1, f"the final version must not be written after a readback that differs: {iam.writes()}")
    check(any(line.startswith("UNCONFIRMED") and "NARROW POLICY" in line for line in output.splitlines()), f"the narrowed write must be reported:\n{output}")


TIED = datetime(2026, 1, 3, tzinfo=UTC)


def tied_versions(iam: FakeIam, name: str, numbers: range, document: dict[str, Any]) -> None:
    """Give a policy the versions with these numbers, the last one the default, every one created at the same time as the versions IAM makes next."""
    iam.policies[name]["versions"] = [{"VersionId": f"v{number}", "IsDefaultVersion": number == numbers[-1], "CreateDate": TIED} for number in numbers]
    iam.policies[name]["document"] = document
    iam.highest[name] = numbers[-1]
    iam.version_time = TIED


def listed_versions(iam: FakeIam, name: str) -> list[str]:
    return [version["VersionId"] for version in manage_policies.version_inventory(iam, iam.arn(name))]


@pytest.mark.parametrize("first", [1, 8, 9, 99])
def test_a_narrowed_and_a_final_version_created_at_the_time_of_the_default_are_each_confirmed(
    env_file: Path, capsys: pytest.CaptureFixture[str], first: int
) -> None:
    iam = applied_iam(env_file)
    tied_versions(iam, SNS, range(first, first + 1), OTHER_DOCUMENT)
    digest = planned_digest(env_file, iam, ["sns"])
    iam.calls.clear()
    code, output, _ = run_apply(env_file, iam, digest, capsys, ["sns"])
    check(code == 0 and not lines_of(output, "UNCONFIRMED"), f"both writes must be confirmed:\n{output}")
    check(iam.writes() == [f"create_policy_version {SNS}"] * 2, f"the narrowed and the final version must be written: {iam.writes()}")
    check(listed_versions(iam, SNS) == [f"v{first}", f"v{first + 1}", f"v{first + 2}"], f"the versions must be listed by number: {listed_versions(iam, SNS)}")
    check(f"KEEP POLICY {SNS}" in planned_lines(env_file, iam, capsys, ["sns"]), "the final version must hold the rendered document")


def test_the_versions_a_plan_deletes_are_the_lowest_numbered_when_every_version_has_the_same_creation_time(
    env_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    iam = applied_iam(env_file)
    tied_versions(iam, SNS, range(8, 13), OTHER_DOCUMENT)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan", policies=["sns"]), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith(("NARROW POLICY", "UPDATE POLICY"))]
    expected = [f"NARROW POLICY    {SNS} (shared allows and every deny) (deletes version v8)", f"UPDATE POLICY    {SNS} (deletes version v9)"]
    check(lines == expected, f"the narrowed and the final version must delete the lowest numbers: {lines}")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam, ["sns"]) == 0, "the apply must succeed")
    deleted = [call.split()[-1] for call in iam.writes() if call.startswith("delete_policy_version")]
    check(deleted == ["v8", "v9"] and listed_versions(iam, SNS) == ["v10", "v11", "v12", "v13", "v14"], f"wrong versions deleted: {iam.writes()}")


def test_a_version_identifier_with_the_suffix_iam_documents_is_ordered_by_its_number(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    tied_versions(iam, SNS, range(9, 13), OTHER_DOCUMENT)
    iam.policies[SNS]["versions"].insert(1, {"VersionId": "v9.a-1", "IsDefaultVersion": False, "CreateDate": TIED})
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan", policies=["sns"]), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith(("NARROW POLICY", "UPDATE POLICY"))]
    expected = [f"NARROW POLICY    {SNS} (shared allows and every deny) (deletes version v9)", f"UPDATE POLICY    {SNS} (deletes version v9.a-1)"]
    check(lines == expected, f"the versions must be ordered by number, then by suffix: {lines}")


def test_a_retirement_deletes_the_versions_of_equal_creation_time_in_number_order(env_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    iam = applied_iam(env_file)
    retired = f"{PROJECT}_secrets_policy"
    iam.add_policy(retired, EMPTY_DOCUMENT)
    tied_versions(iam, retired, range(8, 13), EMPTY_DOCUMENT)
    capsys.readouterr()
    check(manage_policies.run(arguments(env_file, "plan"), {}, FakeSession(iam)) == 0, "the plan must succeed")
    lines = [line for line in capsys.readouterr().out.splitlines() if retired in line and not line.startswith("KEEP")]
    expected = [f"NARROW POLICY    {retired} (denies only) (deletes version v8)", f"RETIRE POLICY    {retired} (deletes versions v9, v10, v11, v12)"]
    check(lines == expected, f"the versions must be deleted in number order: {lines}")
    iam.calls.clear()
    check(plan_and_apply(env_file, iam) == 0 and retired not in iam.policies, "the retirement must finish")
    deleted = [call.split()[-1] for call in iam.writes() if call.startswith("delete_policy_version")]
    check(deleted == ["v8", "v9", "v10", "v11", "v12"], f"the versions must be deleted in number order: {iam.writes()}")


WRAPPER_PROJECT = "healthcare_hai_prediction"


def wrapper_world(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Path, FakeIam]:
    """A converged IAM of the project whose policy names the alert-email wrapper reviews, and a working folder with its .env, entered."""
    monkeypatch.setattr(sys.modules[__name__], "PROJECT", WRAPPER_PROJECT)
    monkeypatch.setattr(sys.modules[__name__], "USER", f"{WRAPPER_PROJECT}_dev")
    env = tmp_path / ".env"
    env.write_text("".join(f"{key}={value}\n" for key, value in (ENV | {"PROJECT_NAME": WRAPPER_PROJECT, "AWS_PROFILE": USER}).items()), encoding="utf-8")
    (tmp_path / "infra/alerts").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    return env, applied_iam(env)


def wrapper_run(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], dotenv: Path, iam: FakeIam, command: str) -> tuple[int, list[str]]:
    """Run one wrapper command; its policy tool runs in this process against the in-memory IAM, with the arguments and environment the wrapper passes."""
    from scripts.infrastructure import alert_email

    def policy_tool(subject: object, program: str, args: list[str], *, env: dict[str, str] | None = None) -> argparse.Namespace:
        check(program == ".venv/bin/python" and args[:2] == ["-m", "infra.iam.scripts.manage_policies"], f"the wrapper must run the policy tool: {args}")
        action, rest = args[2], args[3:]
        check(rest[:2] == ["--admin-profile", "example_administrator"] and rest[-2:] == ["--policy", "sns"], f"the wrapper must scope to sns: {args}")
        digest = rest[rest.index("--digest") + 1] if "--digest" in rest else None
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed):
            code = manage_policies.run(arguments(dotenv, action, policies=["sns"], digest=digest), env or {}, FakeSession(iam))
        return argparse.Namespace(returncode=code, stdout=printed.getvalue(), stderr="")

    monkeypatch.setattr(alert_email, "attempt", policy_tool)
    capsys.readouterr()
    code = alert_email.main([command, "--admin-profile", "example_administrator"])
    return code, capsys.readouterr().out.splitlines()


def sns_only_in_its_document(iam: FakeIam) -> None:
    iam.policies[f"{PROJECT}_sns_policy"]["document"] = EMPTY_DOCUMENT


def sns_detached_from_the_platform_group(iam: FakeIam) -> None:
    iam.groups[f"{PROJECT}_platform_dev"].discard(f"{PROJECT}_sns_policy")


def sns_missing(iam: FakeIam) -> None:
    iam.groups[f"{PROJECT}_platform_dev"].discard(f"{PROJECT}_sns_policy")
    del iam.policies[f"{PROJECT}_sns_policy"]


def sns_also_attached_to_the_user(iam: FakeIam) -> None:
    iam.user_policies[USER].add(f"{PROJECT}_sns_policy")


def sns_with_five_tied_versions(iam: FakeIam) -> None:
    tied_versions(iam, f"{PROJECT}_sns_policy", range(8, 13), OTHER_DOCUMENT)


@pytest.mark.parametrize(
    ("drift", "kinds"),
    [
        (sns_only_in_its_document, {"NARROW POLICY", "UPDATE POLICY"}),
        (sns_with_five_tied_versions, {"NARROW POLICY", "UPDATE POLICY"}),
        (sns_detached_from_the_platform_group, {"NARROW POLICY", "ATTACH POLICY", "UPDATE POLICY"}),
        (sns_missing, {"CREATE POLICY", "ATTACH POLICY", "UPDATE POLICY"}),
        (sns_also_attached_to_the_user, {"DETACH USER"}),
    ],
)
def test_the_alert_email_wrapper_saves_and_applies_every_contained_sns_plan(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path, drift: Callable[[FakeIam], None], kinds: set[str]
) -> None:
    env, iam = wrapper_world(monkeypatch, tmp_path)
    drift(iam)
    lines = planned_lines(env, iam, capsys, ["sns"])
    changes = {" ".join(line.split()[:2]) for line in lines if not line.startswith("KEEP POLICY")}
    check(changes == kinds, f"the contained plan must hold these step kinds: {lines}")
    code, output = wrapper_run(monkeypatch, capsys, env, iam, "policy-plan")
    saved = tmp_path / "plans/alert_email/policy_digest.txt"
    check(code == 0 and output == ["plan digest: saved", "policy: planned"] and saved.is_file(), f"the wrapper must save the digest: {output}")
    check(iam.writes() == [], f"a plan writes nothing: {iam.writes()}")
    code, output = wrapper_run(monkeypatch, capsys, env, iam, "policy-apply")
    check(code == 0 and output == ["policy: applied"], f"the wrapper must apply the reviewed plan: {output}")
    check({line.split()[0] for line in planned_lines(env, iam, capsys)} == {"KEEP"}, "the apply must leave nothing to change")


PROJECT_FOLDER_NAMES = (
    'variable "drift_mlflow_admin_password_name" {\n  default = "/example_project/mlflow_admin_password"\n}\n'
    'variable "openmetadata_admin_password_name" {\n  default = "/example_project/openmetadata_admin_password"\n}\n'
)


@pytest.fixture(scope="session")
def iam_stack(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """An initialized scratch copy of the IAM stack, made once: the variable defaults that the validations tie to the project folder name this project."""
    stack = terraform_eval.initialized_iam_stack()
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES, encoding="utf-8")
    return stack


def fresh_stack(tmp_path: Path) -> Path:
    """A copy of the initialized stack and the files it reads, which the test may change. Provider links stay links."""
    stack = terraform_eval.initialized_iam_stack()
    root = stack.parents[1]
    shutil.copytree(root, tmp_path / "stack", symlinks=True, dirs_exist_ok=True)
    return tmp_path / "stack" / "infra" / "iam"


def test_every_input_variable_is_listed_whatever_its_name(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    (stack / "review_extra.tf").write_text('variable "review-extra-name" {\n  type    = string\n  default = "kept"\n}\n', encoding="utf-8")
    values = terraform_eval.variable_values(stack, role_boundary_checks.STACK_VARIABLES)
    check(values.get("review-extra-name") == "kept", f"a variable with a hyphen in its name is missing from the evaluated inputs: {sorted(values)[:5]}")


BOUNDARY_VALUES = {
    "AWS_REGION": "us-west-2",
    "AWS_ACCOUNT_ID": ACCOUNT,
    "PROJECT_NAME": PROJECT,
    "ENVIRONMENT": "dev",
    "DATA_BUCKET_NAME": "example-data-bucket",
}


def boundary_resources(names: dict[str, Any] | None = None) -> dict[str, dict[str, list[str]]]:
    """The resources of every named Allow statement of each family boundary, as the administrator renders it."""
    rendered = {}
    for family in ("role", "host", "launch", "catalog", "ingest"):
        text = (REPO_ROOT / f"infra/iam/boundary/healthcare_hai_prediction_{family}_boundary_policy.json").read_text(encoding="utf-8")
        document = render_policy.render_template(text, BOUNDARY_VALUES, names)
        listed = {item["Sid"]: item["Resource"] for item in document["Statement"] if "Resource" in item}
        rendered[family] = {sid: sorted([found] if isinstance(found, str) else found) for sid, found in listed.items()}
    return rendered


def test_the_rendered_boundaries_name_what_the_plan_test_names(tmp_path: Path, iam_stack: Path) -> None:
    expected = json.loads((REPO_ROOT / "tests/fixtures/iam_boundary_names.json").read_text(encoding="utf-8"))
    preparation = json.loads((REPO_ROOT / "config/aws/iam_preparation.json").read_text(encoding="utf-8"))
    preparation.update(
        {
            "alerts_topic_enabled": True,
            "model_api_manifest_prefix": "serving/deployments",
            "model_api_registry_key": "lakehouse/feast/registry.pb",
            "publisher_job_enabled": True,
            "publisher_keys_enabled": True,
            "publisher_secret_arns_enabled": True,
        }
    )
    (tmp_path / "preparation.json").write_text(json.dumps(preparation), encoding="utf-8")
    rendered = boundary_resources(render_policy.boundary_names(BOUNDARY_VALUES, iam_stack, tmp_path / "preparation.json"))
    for family in rendered:
        path = REPO_ROOT / f"infra/iam/boundary/healthcare_hai_prediction_{family}_boundary_policy.json"
        named = {item["Sid"] for item in json.loads(path.read_text(encoding="utf-8"))["Statement"] if "${BOUNDARY_" in json.dumps(item)}
        check(named == set(expected[family]), f"{family}: the expected file must hold every statement that takes a name from an input: {named}")
    for family, statements in expected.items():
        for sid, resources in statements.items():
            check(rendered[family].get(sid) == sorted(resources), f"{family} {sid}: {rendered[family].get(sid)}")


def test_the_boundaries_follow_the_inputs_of_the_grants(tmp_path: Path) -> None:
    stack = fresh_stack(tmp_path)
    root = stack.parents[1]
    preparation = json.loads((REPO_ROOT / "config/aws/iam_preparation.json").read_text(encoding="utf-8"))
    preparation.update(
        {
            "model_api_manifest_prefix": "serving/releases",
            "model_api_registry_key": "registry/feast.pb",
            "airflow_launch_record_prefix": "example/records/",
            "publisher_keys_enabled": False,
            "alerts_topic_enabled": False,
        }
    )
    mirror_path = root / "config/lakehouse/athena_mirror.json"
    mirror = json.loads(mirror_path.read_text(encoding="utf-8"))
    mirror["workgroup"].update({"name": "example_workgroup", "results_prefix": "example/results/"})
    mirror["layers"]["gold"]["database"] = "example_gold"
    (tmp_path / "preparation.json").write_text(json.dumps(preparation), encoding="utf-8")
    mirror_path.write_text(json.dumps(mirror), encoding="utf-8")
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES, encoding="utf-8")
    names = render_policy.boundary_names(BOUNDARY_VALUES, stack, tmp_path / "preparation.json")
    rendered = boundary_resources(names)
    bucket = "arn:aws:s3:::example-data-bucket"
    glue = f"arn:aws:glue:us-west-2:{ACCOUNT}"
    check(f"{bucket}/serving/releases/*" in rendered["role"]["ProjectRecordObjectsWrite"], "the deployment records follow their prefix")
    check(f"{bucket}/serving/deployments/*" not in rendered["role"]["ProjectRecordObjectsRead"], "the former deployment prefix is gone")
    check(f"{bucket}/registry/feast.pb" in rendered["role"]["ProjectRecordObjectsRead"], "the registry read follows its key")
    check(f"{bucket}/example/records/*" in rendered["launch"]["ProjectLakehouseRecords"], "the launch records follow their prefix")
    check(rendered["catalog"]["AthenaQueryResults"] == [f"{bucket}/example/results/*"], "the query results follow the mirror configuration")
    check(rendered["catalog"]["QueryProjectWorkgroup"] == [f"arn:aws:athena:us-west-2:{ACCOUNT}:workgroup/example_workgroup"], "the workgroup follows")
    check(f"{glue}:table/example_gold/*" in rendered["catalog"]["ProjectCatalogTables"], "the databases follow the mirror configuration")
    check(f"{glue}:table/gold/*" not in rendered["catalog"]["ProjectCatalogTables"], "the former database is gone")
    check("ReadPublisherApiKeys" not in rendered["ingest"], "no key is readable while the publisher keys are off")
    check("PublishProjectAlerts" not in rendered["role"] and "PublishProjectNotices" not in rendered["catalog"], "no topic, no publish")


@pytest.mark.parametrize(
    "statement",
    [
        {"Effect": "Deny", "Action": "s3:GetObject", "Resource": ["${BOUNDARY_DEPLOYMENT_PREFIX}"]},
        {"Effect": "Allow", "Action": "s3:GetObject", "NotResource": ["${BOUNDARY_DEPLOYMENT_PREFIX}"]},
        {"Effect": "Allow", "Action": ["${BOUNDARY_DEPLOYMENT_PREFIX}"], "Resource": "*"},
    ],
)
def test_a_boundary_name_is_only_a_resource_of_an_allow(statement: dict[str, Any]) -> None:
    text = json.dumps({"Version": "2012-10-17", "Statement": [statement]})
    with pytest.raises(render_policy.PolicyRenderError, match="resource of an Allow"):
        render_policy.render_template(text, BOUNDARY_VALUES, {"BOUNDARY_DEPLOYMENT_PREFIX": []})


def terraform_boundary_resources(stack: Path) -> dict[str, dict[str, list[str]]]:
    """The resources of every named Allow statement of each family boundary as Terraform renders it (``local.project_boundary_documents``), for the inputs
    that the renderer takes."""
    documents = terraform_eval.console_json(stack, "local.project_boundary_documents", render_policy.stack_inputs(BOUNDARY_VALUES))
    rendered = {}
    for family, document in documents.items():
        listed = {item["Sid"]: item["Resource"] for item in document["Statement"] if "Resource" in item and "Sid" in item}
        rendered[family] = {sid: sorted([found] if isinstance(found, str) else found) for sid, found in listed.items()}
    return rendered


@pytest.mark.parametrize(
    ("reader", "prefix", "exact", "wildcard"),
    [
        ("/review_reader_id", "/pk_", "parameter/review_reader_id", "parameter/pk_*"),
        ("\\u002Freview_reader_id", "\\u002Fpk_", "parameter/review_reader_id", "parameter/pk_*"),
        ("/review_folder/reader_id", "/pk_folder/pk_", "parameter/review_folder/*", "parameter/pk_folder/*"),
        ("\\u002Freview_folder/reader_id", "/pk_folder/pk_", "parameter/review_folder/*", "parameter/pk_folder/*"),
    ],
)
def test_a_name_of_one_component_is_its_own_parameter_in_every_boundary(tmp_path: Path, reader: str, prefix: str, exact: str, wildcard: str) -> None:
    """The Python render and Terraform's own render name the same resources for a name or prefix written in any form that HCL decodes."""
    stack = fresh_stack(tmp_path)
    override = f'variable "aws_polaris_reader_client_id_name" {{\n  default = "{reader}"\n}}\nvariable "pseudonym_key_prefix" {{\n  default = "{prefix}"\n}}\n'
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES + override, encoding="utf-8")
    python = boundary_resources(render_policy.boundary_names(BOUNDARY_VALUES, stack))
    check(python == terraform_boundary_resources(stack), f"the renders differ: {python}")
    arn = f"arn:aws:ssm:us-west-2:{ACCOUNT}:"
    named = 0
    for family, statements in python.items():
        for sid, resources in statements.items():
            if f"{arn}parameter/{PROJECT}/*" in resources:
                named += 1
                check(f"{arn}{exact}" in resources, f"{family} {sid}: {exact} is missing from {resources}")
                check(f"{arn}{wildcard}" in resources, f"{family} {sid}: {wildcard} is missing from {resources}")
                check(
                    not any(found.endswith(f"/{exact.rsplit('/', 1)[-1]}/*") for found in resources),
                    f"{family} {sid}: {reader} is read as a folder: {resources}",
                )
    check(named > 0, "no statement names the project folder")


SYNTHETIC_VALUE = "SYNTHETIC_DIAGNOSTIC_VALUE_329E"


@pytest.mark.parametrize("value", [SYNTHETIC_VALUE, f"var.{SYNTHETIC_VALUE}", f"${{var.{SYNTHETIC_VALUE}}}"])
def test_a_refused_input_is_named_and_no_input_value_is_shown(iam_stack: Path, value: str) -> None:
    """A rejected value is never echoed, even one shaped like a reference to another input."""
    inputs = {**role_boundary_checks.STACK_VARIABLES, "pseudonym_key_prefix": value}
    with pytest.raises(terraform_eval.TerraformError) as refusal:
        terraform_eval.console_json(iam_stack, "var.project_name", inputs)
    with pytest.raises(render_policy.PolicyRenderError) as rendered:
        render_policy.boundary_names(BOUNDARY_VALUES, iam_stack, overrides={"pseudonym_key_prefix": value})
    for text in (str(refusal.value), str(rendered.value)):
        check("Invalid value for variable" in text and "var.pseudonym_key_prefix" in text, f"the refusal does not name the input: {text}")
        check("Use a parameter path prefix that starts with a slash" in text, f"the refusal drops the message of the validation: {text}")
        check(SYNTHETIC_VALUE not in text and ACCOUNT not in text and "example-data-bucket" not in text, f"the refusal shows an input value: {text}")


FOREIGN_SECRETS = {
    name: f"arn:aws:secretsmanager:us-west-2:{FOREIGN_ACCOUNT}:secret:{name}-??????" for name in ("bls_api_key", "census_api_key", "hud_api_key")
}


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("alerts_topic_arn", f"arn:aws:sns:us-west-2:{FOREIGN_ACCOUNT}:{PROJECT}_alerts_dev"),
        ("alerts_topic_arn", f"arn:aws:sns:us-east-1:{ACCOUNT}:{PROJECT}_alerts_dev"),
        ("publisher_secret_arns", FOREIGN_SECRETS),
        ("publisher_secret_arns", {name: arn.replace(f"us-west-2:{FOREIGN_ACCOUNT}", f"us-east-1:{ACCOUNT}") for name, arn in FOREIGN_SECRETS.items()}),
    ],
)
def test_the_boundary_render_refuses_a_configured_arn_outside_the_project_account_and_region(tmp_path: Path, iam_stack: Path, name: str, value: Any) -> None:
    preparation = json.loads((REPO_ROOT / "config/aws/iam_preparation.json").read_text(encoding="utf-8"))
    flag = {"alerts_topic_arn": "alerts_topic_enabled", "publisher_secret_arns": "publisher_secret_arns_enabled"}[name]
    preparation.update({flag: False, name: value})
    (tmp_path / "preparation.json").write_text(json.dumps(preparation), encoding="utf-8")
    with pytest.raises(render_policy.PolicyRenderError) as refusal:
        render_policy.boundary_names(BOUNDARY_VALUES, iam_stack, tmp_path / "preparation.json")
    check(f"var.{name}" in str(refusal.value), f"the refusal does not name {name}: {refusal.value}")


# Long names that bring the role family boundary near the managed policy limit in production (the reviewer's near-limit case of the size precondition).
NEAR_LIMIT_NAMES = {
    "model_api_manifest_prefix": "m" * 202,
    "airflow_launch_record_prefix": "l" * 255 + "/",
    "aws_polaris_reader_client_id_name": "/" + "a" * 501 + "/reader_id",
    "aws_polaris_reader_client_secret_name": "/" + "b" * 497 + "/reader_secret",
    "polaris_root_secret_name": "/" + "c" * 499 + "/root_secret",
}
ROLE_BOUNDARY = REPO_ROOT / "infra/iam/boundary/healthcare_hai_prediction_role_boundary_policy.json"


def administrator_role_size(values: dict[str, str], names: dict[str, Any], registry_key: str) -> int:
    """The characters IAM counts in the role family boundary that the administrator renders, with ``registry_key`` as the registry key."""
    return render_policy.non_whitespace_length(render_policy.render_policy_document(ROLE_BOUNDARY, values, {**names, "BOUNDARY_REGISTRY_KEY": [registry_key]}))


def test_the_plan_sizes_each_boundary_as_the_administrator_renders_it(iam_stack: Path) -> None:
    """Terraform's size precondition measures the document the administrator applies: a role boundary of exactly 6,144 characters plans and renders, and
    one character more is refused by both."""
    values = {**BOUNDARY_VALUES, "ENVIRONMENT": "prod"}
    names = render_policy.boundary_names(values, iam_stack, overrides={**NEAR_LIMIT_NAMES, "model_api_registry_key": "r"})
    short, longer = administrator_role_size(values, names, "r"), administrator_role_size(values, names, "rr")
    length = 1 + (render_policy.MAX_POLICY_CHARACTERS - short) // (longer - short)
    check((render_policy.MAX_POLICY_CHARACTERS - short) % (longer - short) == 0, f"no registry key length gives exactly 6,144 characters: {short}, {longer}")
    check(administrator_role_size(values, names, "r" * length) == render_policy.MAX_POLICY_CHARACTERS, f"the key of {length} characters misses the limit")
    at_limit = {**NEAR_LIMIT_NAMES, "model_api_registry_key": "r" * length}
    rendered = render_policy.boundary_names(values, iam_stack, overrides=at_limit)
    sizes = terraform_eval.console_json(iam_stack, "local.project_boundary_size", render_policy.stack_inputs(values, overrides=at_limit))
    for family in ("role", "host", "launch", "catalog", "ingest"):
        path = REPO_ROOT / f"infra/iam/boundary/healthcare_hai_prediction_{family}_boundary_policy.json"
        administrator = render_policy.non_whitespace_length(render_policy.render_policy_document(path, values, rendered))
        check(sizes[family] == administrator, f"{family}: Terraform counts {sizes[family]} characters, the administrator's document has {administrator}")
    over = {**NEAR_LIMIT_NAMES, "model_api_registry_key": "r" * (length + 1)}
    with pytest.raises(render_policy.PolicyRenderError) as refusal:
        render_policy.boundary_names(values, iam_stack, overrides=over)
    check("role family boundary is over the 6,144 characters" in str(refusal.value), f"the plan does not refuse one character over the limit: {refusal.value}")
    check("r" * 20 not in str(refusal.value), f"the refusal shows an input value: {refusal.value}")
    with pytest.raises(render_policy.PolicyRenderError, match="6144"):
        render_policy.render_policy_document(ROLE_BOUNDARY, values, {**rendered, "BOUNDARY_REGISTRY_KEY": ["r" * (length + 1)]})


def test_a_refusal_shows_terraform_detail_only_for_a_refusal_the_configuration_writes(tmp_path: Path) -> None:
    """Terraform's own detail text may quote a value, so only a validation, precondition or check message, which the configuration writes, is shown."""
    inputs = tmp_path / "inputs.tfvars.json"
    lines = terraform_eval.write_inputs(inputs, {"project_name": PROJECT, "pseudonym_key_prefix": SYNTHETIC_VALUE})
    quoted = {"severity": "error", "summary": "Invalid function argument", "detail": f'Invalid value "{SYNTHETIC_VALUE}" for "end_index".'}
    shown = terraform_eval.diagnostic_refusal({**quoted, "range": {"filename": str(inputs), "start": {"line": 3}}}, inputs, lines)
    check(shown == "Invalid function argument (var.pseudonym_key_prefix)", f"Terraform's own detail or a value is shown: {shown}")
    validation = {"severity": "error", "summary": "Invalid value for variable", "detail": "Use a prefix.", "range": {"filename": "a.tf", "start": {"line": 4}}}
    check(
        terraform_eval.diagnostic_refusal(validation, inputs, lines) == "Invalid value for variable (a.tf:4): Use a prefix.", "the validation message is lost"
    )


def test_white_space_inside_a_policy_string_is_counted_by_neither(tmp_path: Path) -> None:
    """IAM leaves out all white space, inside strings too: the plan's count and the administrator's count agree on a boundary that holds some."""
    stack = fresh_stack(tmp_path)
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES, encoding="utf-8")
    path = stack / "boundary" / ROLE_BOUNDARY.name
    document = json.loads(path.read_text(encoding="utf-8"))
    document["Statement"][0]["Condition"] = {"StringEquals": {"aws:RequestTag/review": "a value with four spaces"}}
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    names = render_policy.boundary_names(BOUNDARY_VALUES, stack)
    administrator = render_policy.non_whitespace_length(render_policy.render_policy_document(path, BOUNDARY_VALUES, names, stack))
    counted = terraform_eval.console_json(stack, "local.project_boundary_size", render_policy.stack_inputs(BOUNDARY_VALUES))["role"]
    check(counted == administrator, f"the plan counts {counted} characters, the administrator's document has {administrator}")


def test_characters_that_terraform_escapes_in_json_count_as_the_administrator_counts_them(tmp_path: Path) -> None:
    """Terraform's jsonencode writes &, < and > as six-character escapes; the administrator's JSON keeps them as one character each, and IAM counts that."""
    stack = fresh_stack(tmp_path)
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES, encoding="utf-8")
    path = stack / "boundary" / ROLE_BOUNDARY.name
    document = json.loads(path.read_text(encoding="utf-8"))
    document["Statement"][0]["Condition"] = {"StringEquals": {"aws:RequestTag/review": "a&b<c>d&&&"}}
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    names = render_policy.boundary_names(BOUNDARY_VALUES, stack)
    administrator = render_policy.non_whitespace_length(render_policy.render_policy_document(path, BOUNDARY_VALUES, names, stack))
    counted = terraform_eval.console_json(stack, "local.project_boundary_size", render_policy.stack_inputs(BOUNDARY_VALUES))["role"]
    check(counted == administrator, f"the plan counts {counted} characters, the administrator's document has {administrator}")


@pytest.mark.parametrize("name", ["model_api_registry_key", "model_api_manifest_prefix"])
@pytest.mark.parametrize(
    "value",
    ["lakehouse/feast/a&b", "lakehouse/feast/a\\u0026b", "lakehouse/feast/café", "lakehouse/feast/a<b>"],
    ids=["ampersand", "escape", "non-ascii", "angle"],
)
def test_a_model_api_name_that_reaches_a_boundary_is_checked_even_while_the_model_api_is_off(tmp_path: Path, name: str, value: str) -> None:
    """The boundary holds these names whether or not the model API is prepared, so a name IAM or the administrator would count differently never plans."""
    stack = fresh_stack(tmp_path)
    (stack / "project_folder_names_override.tf").write_text(PROJECT_FOLDER_NAMES, encoding="utf-8")
    base = {**render_policy.stack_inputs(BOUNDARY_VALUES), "model_api_prepared": False, "model_api_prediction_writes": False}
    control = "lakehouse/feast/registry.pb" if name == "model_api_registry_key" else "serving/deployments"
    check(
        isinstance(terraform_eval.console_json(stack, "local.project_boundary_size", {**base, name: control}), dict),
        "a plain name plans while the model API is off",
    )
    with pytest.raises(terraform_eval.TerraformError, match=f"var.{name}"):
        terraform_eval.console_json(stack, "local.project_boundary_size", {**base, name: value})
