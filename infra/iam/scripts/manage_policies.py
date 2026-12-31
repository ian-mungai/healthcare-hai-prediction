"""Plan, apply or export the per-service IAM policies of the project profile with the administrator profile.

The tool has one read model and one plan builder. No sampled request decides whether a write is safe: every state on the way is safe by construction.

**The snapshot.** ``read_state`` takes one complete snapshot of the IAM state a plan touches, always with the same code and only with ARNs that IAM returns
from its listings, never an ARN built from a name (so a policy under any IAM path is read and written by the ARN IAM knows). Every list call reads every page.
It holds, for every policy of the project (rendered and retired): the ARN, the default version with its document, the version inventory, the holders (users,
groups and roles that have it as a permissions policy) and the users and roles that use it as a permissions boundary. It holds every group that holds one
and every user and role that holds or is bounded by one: a group's members, attached managed policies and inline policy names; a user's groups (every group
of every affected principal), direct attachments, inline policy names and permissions boundary; a role's attachments, inline policy names and permissions
boundary. After the reads it lists the policies again: a policy that appeared or whose default version changed while the snapshot was read stops the run.

**The plan.** ``build_steps`` orders every plan in four phases. (a) Each policy whose document changes, that a user or role holds only at the end (an
attachment or a join gives it) or that retires first gets a narrowed version (``narrowed_document``): every Deny statement of its live and rendered documents
and, for a policy whose holders stay, the Allow statements that both documents hold; a new policy is created with its Deny statements only. Then the groups
are created. (c) Policies are attached and the project user joins its groups. (b) Direct attachments are detached and retired policies are detached and
deleted. (d) The policies get their rendered documents. Until (d) every Allow a principal holds is one that both the start and the end of the run hold; until
(b) every Deny of the start is held and from (c) every Deny of the end is held. Under deny-overrides each state is therefore within the start or within the
end: it allows no request that both refuse, for every action, resource and condition value. A narrowed version may refuse, for a while, a request that both
ends allow. IAM keeps five versions of a policy, so a narrowed version and the final version each delete the oldest version that is not the default when
five are kept, and the plan names those versions. A narrowed version that would exceed 6,144 characters refuses the plan.

**The statement checks.** A principal's view is the set of statements (each without its Sid) of the project policies it holds, in the identity layer and,
when a project policy is its permissions boundary, in the boundary layer. The checks compare these sets; none evaluates a request:

1. ``within``: the state a write makes, for every principal and layer, has no Allow statement that the start lacks and every Deny statement of the start, or
   the same against the end. ``plan`` checks every state of the plan and ``apply`` checks the state each write would make from a fresh snapshot.
2. A retirement removes no statement: every statement of a retired policy is held, as written, at the end by each principal that holds it at the start.
3. ``same``: the final snapshot gives every principal the statements of the full plan's end state, with or without ``--policy``. Each layer is compared
   on its own: a boundary statement never stands in for a missing identity statement, because a boundary grants nothing.

The structural checks that need no evaluation stay: a group of the project user holds only its intended members and policies, and a retired policy has no
holder besides the project user and its groups and is not a boundary.

``plan`` is the dry run: it takes the snapshot, builds the full plan, runs it write by write on copies of the snapshot and checks every state, and prints
the steps ``apply`` would run and one digest of them. It changes nothing. A plan the checks refuse is refused in a scoped run too.

``--policy`` selects nothing: a run with it reads, plans, proves, prints and applies the full plan of the whole IAM end state, exactly as a run without
it, and checks the whole end state on the final snapshot. It only contains the run: the full plan stands only when every step that changes something
belongs to a selected policy (the policy's own steps, its attachments and the group creations and joins that give it; a join gives the
user every policy of the group). Otherwise the run refuses before any write, with its own exit code, names each such step and every other policy it changes
in the form ``--policy`` accepts (``Add to the command: --policy sns``), names a retired policy as one that only a run without ``--policy`` retires, and
names the full plan (the same command without ``--policy``). So a scoped run never leaves a selected permission other than the full plan leaves it, and it
refuses whenever anything else in the IAM end state is stale. The digest is the SHA-256 of the full snapshot, every rendered document, the steps and the
selected services, so a reviewed digest applies only with the command that printed it.

``apply`` needs ``CONFIRM_IAM_POLICIES=apply-<project>-policies`` (the project name with hyphens) and ``--digest`` with the digest the reviewed plan printed.
It checks both before any AWS call. It plans again and changes nothing unless the new digest matches. Then, for every IAM write: it takes a fresh snapshot
and refuses the write (and every later one) unless the snapshot equals the state the reviewed plan expects after the writes already run; it checks that the
state the write would make is within the start or the end of the run and skips the step when it is not; it makes the write; it takes a snapshot again and stops
the run, before the next write, unless the snapshot equals the expected state with the intended change and nothing else. A failed read skips the step. The exit
code is non-zero after any skipped, refused, unconfirmed or failed step. After the last write the final snapshot is checked the same way: the lines
"Applied N step(s).", "unchanged", "completed" and "detached and deleted" appear only when that snapshot equals the expected end state and the principals
hold the statements of the plan's end state.

Policies are customer-managed, one per service. Each managed policy holds at most 6,144 characters, so a template is kept under that limit at the longest
names the variables accept (the size check of ``scripts/infrastructure/run_policy_e2e.py``). A join gives the user every policy of the group at once, so it
comes after every policy of the group is narrowed.

``--before-data-key`` is for the first run in a new account: the storage stack needs these policies before it can hold the data key. ``plan`` and ``apply``
then take no ``--data-key-arn`` and hold every policy but ``kms``, the only one that names the key. The run is refused when the live ``kms`` policy names a
key and unless the key service answers the administrator that the alias of the project's key does not exist. The later run with ``--data-key-arn`` adds the
``kms`` policy.

One plan is not built by these rules: the merge of ``s3content`` into ``s3`` and of ``ssmcap`` and ``ssmforward`` into ``ssm``. While any of the three merged
policies exists, the only plan is the merge, and it is made only from the recorded start: the project user, its two groups, every attachment and every default
version exactly as commit 53c9b7a (integrate/round11) leaves them (``merge_start_problems``). Its order is fixed: publish the final ``s3`` and ``ssm``
documents, then detach and delete the three merged policies, with no narrowed version. The read before the first detach must find both defaults and every
attachment as published. The first step that does not complete stops the run.

A direct attachment of a managed policy that a group replaces is detached in the plan that joins the project user to the group, after the join. The policies
attach to two IAM groups (the managed policy quota per user is 10; each group holds at most 10 policies), and the project user joins both. The retired grouped
policies are narrowed to their Deny statements, then detached and deleted.

``export`` is read-only: it writes the live policies as templates with placeholders, so drift from the tracked templates shows in a comparison. It reads
each default version with the same checked reader. It replaces the account, region, bucket, project and environment values with ``${AWS_ACCOUNT_ID}``,
``${AWS_REGION}``, ``${DATA_BUCKET_NAME}``, ``${PROJECT_NAME}`` and ``${ENVIRONMENT}``. Export to a scratch directory and compare.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import sys
import tempfile
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from infra.iam.scripts.render_policy import (
    POLICIES_DIRECTORY,
    TEMPLATE_PREFIX,
    PolicyRenderError,
    load_documents,
    placeholder_values,
    render_policy_document,
    template_service,
)
from scripts import project_names
from scripts.infrastructure.policy_evaluator import as_list
from scripts.infrastructure.render_project_config import REPO_ROOT, SECRET_NAME_SETTINGS, ConfigurationError, load_configuration, project_data_key

CONFIRMATION_VARIABLE = "CONFIRM_IAM_POLICIES"
DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}")
# The form of a policy version identifier in the IAM API reference (PolicyVersion, VersionId).
VERSION_ID = re.compile(r"v([1-9][0-9]*)(\.[A-Za-z0-9-]*)?")
IAM_SCALAR_OR_LIST_FIELDS = {"Action", "NotAction", "Resource", "NotResource", "Principal", "NotPrincipal"}
MAX_POLICY_VERSIONS = 5
# The exit code of a run with --policy whose full plan changes another policy. scripts/infrastructure/alert_email.py maps it.
SCOPED_REFUSAL_EXIT = 4
# The services of each group. Each group holds at most 10 policies. A policy file whose service is in no group stops the run.
GROUP_SERVICES = {
    "data": ("athena", "glue", "iam", "kms", "s3", "secretsmanager", "ssm", "sts"),
    "platform": ("autoscaling", "budgets", "cloudwatch", "dlm", "ec2", "ecr", "ecs", "logs", "sns"),
}
# The one service whose policy names the data key.
KEY_SERVICE = "kms"
MAX_GROUP_POLICIES = 10
# The usage filters of ListEntitiesForPolicy. Without one IAM lists the entities that use the policy as a permissions boundary with the attached ones.
PERMISSIONS_POLICY = "PermissionsPolicy"
PERMISSIONS_BOUNDARY = "PermissionsBoundary"
# The services whose policies the merge folds into the policy of the key service, and where the documents of its recorded start are kept.
MERGED_SERVICES = {"s3": ("s3content",), "ssm": ("ssmcap", "ssmforward")}
START_COMMIT = "53c9b7a"
START_DIRECTORY = REPO_ROOT / "tests" / "fixtures"
# Earlier grouped policies, replaced by the per-service files. Their old Terraform resources are removed from state without a destroy.
RETIRED_SERVICES = ("lakehouse", "platform_network", "platform_services", "platform_tags", "s3content", "secrets", "ssmcap", "ssmforward")
SessionFactory = Callable[..., Any]

POLICIES, GROUPS, USERS, ROLES = "policies", "groups", "users", "roles"
LABELS = {POLICIES: "policy", GROUPS: "group", USERS: "user", ROLES: "role"}
# A kind and a name: the unit that the reader reads and that a step depends on.
Key = tuple[str, str]
# The live state: policies, groups, users and roles by name. A missing object has no entry. A policy holds its ARN as IAM lists it, its default version, the
# SHA-256 of its stored document, the document in IAM's normal form, its version ids oldest first, its holders and its boundary users and roles. A group holds
# its members, its attached managed policies by name with their ARNs and its inline policies. A user holds its groups, its attached managed policies, its
# inline policies and its permissions boundary ARN. A role holds its attached managed policies, its inline policies and its permissions boundary ARN.
State = dict[str, dict[str, Any]]
# What a simulated write answers where the real answer carries a name that IAM chooses.
SIMULATED_ANSWER: Mapping[str, Any] = {"Policy": {"Arn": "(created)", "DefaultVersionId": "(new)"}, "PolicyVersion": {"VersionId": "(new)"}}
NO_HOLDERS: Mapping[str, list[str]] = {"users": [], "groups": [], "roles": []}
# The rules of the statement checks.
DENY_ONLY, COMMON = "deny_only", "common"
# What a narrowed document holds when it would hold no statement: IAM refuses an empty statement list, and this Deny names an action no service has.
NO_STATEMENT = {"Sid": "NoStatementWhileNarrowed", "Effect": "Deny", "Action": "iam:NoActionWhileNarrowed", "Resource": "*"}
EMPTY_DOCUMENT: Mapping[str, Any] = {"Version": "2012-10-17", "Statement": []}
WITHIN, SAME = "within", "same"
# The snapshot follows holders, members and groups. A run that reaches more IAM objects than this stops: nothing was changed.
MAX_SNAPSHOT_OBJECTS = 400
FAILURE_STATUSES = ("failed", "skipped", "refused", "not run", "unconfirmed")


@dataclass(frozen=True)
class Step:
    """One change. ``kind`` is create_policy, narrow_policy, update_policy, keep_policy, create_group, attach_policy, add_user, detach_user
    or retire_policy.

    ``removes`` names the policy versions the step deletes, chosen by the plan; apply deletes exactly these. ``narrowed`` is set on a create_policy or
    narrow_policy step that writes a narrowed document: ``deny_only`` (only the Deny statements of the live and the rendered documents) or ``common`` (also
    the Allow statements that both hold).
    """

    kind: str
    name: str
    target: str = ""
    removes: tuple[str, ...] = ()
    narrowed: str = ""

    def text(self) -> str:
        label = self.kind.replace("_", " ").upper()
        text = f"{label:16} {self.name}" + (f" -> {self.target}" if self.target else "")
        if self.narrowed:
            text += " (denies only)" if self.narrowed == DENY_ONLY else " (shared allows and every deny)"
        if self.removes:
            text += f" (deletes version{'s' if len(self.removes) > 1 else ''} {', '.join(self.removes)})"
        return text


@dataclass(frozen=True)
class StepResult:
    step: Step
    status: str
    detail: str


@dataclass(frozen=True)
class Write:
    """One IAM call of a step: ``call`` makes it with an IAM client, and ``effect`` takes the state and IAM's answer and applies what the call does."""

    call: Callable[[Any], Mapping[str, Any]]
    effect: Callable[[State, Mapping[str, Any]], None]


@dataclass(frozen=True)
class Plan:
    """The snapshot the plan read, the steps of the full plan in order, the state they end in and the services ``--policy`` selected (None without it).
    ``merge`` marks the fixed plan of the merge."""

    state: State
    steps: list[Step]
    end: State
    selected: frozenset[str] | None = None
    merge: bool = False


class Unprotected(RuntimeError):
    """A write that is not run: the state it would make is within neither end of the run, or the step cannot be read."""


class InconsistentRead(RuntimeError):
    """A snapshot whose parts disagree: a policy changed its default version, or appeared, while the snapshot was read."""


class StateChanged(RuntimeError):
    """A write that is not run: the fresh snapshot differs from the state the reviewed plan expects."""


class Unconfirmed(RuntimeError):
    """A write that ran but whose fresh snapshot differs from the state the reviewed plan expects: no later write runs."""


class ScopedRefusal(RuntimeError):
    """A run with ``--policy`` whose full plan changes a policy outside the selected policies: nothing is written."""


@dataclass(frozen=True)
class Names:
    """The names derived from ``.env``: the project user, its groups and its policies."""

    project: str
    environment: str

    @property
    def user(self) -> str:
        return f"{self.project}_{self.environment}"

    def group(self, suffix: str) -> str:
        return f"{self.project}_{suffix}_{self.environment}"

    def policy(self, service: str) -> str:
        return f"{self.project}_{service}_policy"

    def service(self, policy_name: str) -> str:
        return policy_name.removeprefix(f"{self.project}_").removesuffix("_policy")


def group_of(names: Names, service: str) -> str:
    """The group a service's policy belongs to."""
    for suffix, services in GROUP_SERVICES.items():
        if service in services:
            return names.group(suffix)
    raise PolicyRenderError(f"the {service} policy belongs to no group; add it to GROUP_SERVICES in manage_policies.py")


def normalize_iam_value(value: Any, normalize_lists: bool = False) -> Any:
    """The form IAM stores: sorted keys, and one-item lists of actions, resources and principals as scalars, in a fixed order."""
    if isinstance(value, dict):
        return {key: normalize_iam_value(child, normalize_lists or key in IAM_SCALAR_OR_LIST_FIELDS) for key, child in sorted(value.items())}
    if isinstance(value, list):
        normalized = [normalize_iam_value(child, normalize_lists) for child in value]
        if not normalize_lists:
            return normalized
        normalized.sort(key=lambda child: json.dumps(child, sort_keys=True, separators=(",", ":")))
        return normalized[0] if len(normalized) == 1 else normalized
    return value


def canonical(document: Mapping[str, Any]) -> str:
    return json.dumps(normalize_iam_value(dict(document)), sort_keys=True, separators=(",", ":"))


def document_hash(document: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical(document).encode()).hexdigest()


def effect_keys(document: Mapping[str, Any]) -> list[str]:
    """The effect of each statement of a document: the statement without its Sid, in IAM's normal form, bound to the language version, sorted and without
    repeats. Two statements that differ only in their Sid have the same effect."""
    statements = document.get("Statement", [])
    if isinstance(statements, dict):
        statements = [statements]
    return sorted(
        {canonical({"Version": document.get("Version"), "Statement": {key: value for key, value in item.items() if key != "Sid"}}) for item in statements}
    )


def sent_document(document: Mapping[str, Any]) -> str:
    """The exact text ``apply`` sends to IAM for a rendered document."""
    return json.dumps(document, separators=(",", ":"))


def paged(iam: Any, operation: str, key: str, **arguments: Any) -> list[Any]:
    """Every item of a paginated list call."""
    return [item for page in iam.get_paginator(operation).paginate(**arguments) for item in page.get(key, [])]


def is_missing(error: ClientError) -> bool:
    return error.response.get("Error", {}).get("Code") == "NoSuchEntity"


def project_policy_names(names: Names) -> set[str]:
    """The names of the rendered policies and of the retired policies: every policy the project owns."""
    services = [service for members in GROUP_SERVICES.values() for service in members] + list(RETIRED_SERVICES)
    return {names.policy(service) for service in services}


def arn_label(value: Any) -> Any:
    """An ARN as a diagnostic shows it: its resource part (the policy's IAM path and name), without the account; any other value as it is."""
    if not isinstance(value, str) or not value.startswith("arn:"):
        return value
    parts = value.split(":", 5)
    if len(parts) != 6:
        return "a malformed ARN"
    return f"{'AWS managed ' if parts[4] == 'aws' else ''}{parts[5]}"


def local_policies(iam: Any, names: Names) -> dict[str, dict[str, Any]]:
    """The customer-managed policies of the project by name, as IAM lists them with their ARN. A name under two IAM paths stops the run."""
    wanted = project_policy_names(names)
    found: dict[str, dict[str, Any]] = {}
    for policy in paged(iam, "list_policies", "Policies", Scope="Local"):
        name = policy["PolicyName"]
        if name not in wanted:
            continue
        if name in found:
            raise RuntimeError(
                f"{name} exists under more than one IAM path ({arn_label(found[name]['Arn'])} and {arn_label(policy['Arn'])}); nothing was changed. "
                "Remove one first."
            )
        found[name] = policy
    return found


def stored_document(iam: Any, policy: Mapping[str, Any]) -> dict[str, Any]:
    version = iam.get_policy_version(PolicyArn=policy["Arn"], VersionId=policy["DefaultVersionId"])
    document: dict[str, Any] = version["PolicyVersion"]["Document"]
    return document


def version_number(version: Mapping[str, Any]) -> tuple[int, str]:
    """The order of a listed version: its number, then any suffix. The first version of a policy is v1 and a higher number is a later version; the creation
    time cannot order versions, because two of them can have the same time."""
    match = VERSION_ID.fullmatch(str(version["VersionId"]))
    if match is None:
        raise RuntimeError("IAM listed a policy version identifier that is not in the documented form; the run stopped")
    return int(match.group(1)), match.group(2) or ""


def version_inventory(iam: Any, arn: str) -> list[dict[str, Any]]:
    """Every version of a policy on every page, oldest first by version number. IAM may truncate this listing below MaxItems."""
    versions: list[dict[str, Any]] = paged(iam, "list_policy_versions", "Versions", PolicyArn=arn)
    return sorted(versions, key=version_number)


def policy_holders(iam: Any, arn: str, usage: str) -> dict[str, list[str]]:
    """The users, groups and roles a policy is attached to as a permissions policy or used by as a permissions boundary, on every page, each sorted."""
    pages = list(iam.get_paginator("list_entities_for_policy").paginate(PolicyArn=arn, PolicyUsageFilter=usage))
    return {
        "users": sorted(item["UserName"] for page in pages for item in page.get("PolicyUsers", [])),
        "groups": sorted(item["GroupName"] for page in pages for item in page.get("PolicyGroups", [])),
        "roles": sorted(item["RoleName"] for page in pages for item in page.get("PolicyRoles", [])),
    }


def checked_policy(iam: Any, policy: Mapping[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """One policy as the snapshot holds it, and its default document as IAM returned it. The version flags must show exactly the version IAM listed as the
    default; a flag that disagrees means the default changed during the read."""
    arn = policy["Arn"]
    boundaries = policy_holders(iam, arn, PERMISSIONS_BOUNDARY)
    raw = stored_document(iam, policy)
    inventory = version_inventory(iam, arn)
    defaults = [version["VersionId"] for version in inventory if version.get("IsDefaultVersion")]
    if defaults != [policy["DefaultVersionId"]]:
        raise InconsistentRead(
            f"{policy['PolicyName']} changed its default version while it was read ({policy['DefaultVersionId']} listed, {defaults} flagged now)"
        )
    entry = {
        "arn": arn,
        "version": policy["DefaultVersionId"],
        "sha256": document_hash(raw),
        "document": normalize_iam_value(dict(raw)),
        "versions": [version["VersionId"] for version in inventory],
        "holders": policy_holders(iam, arn, PERMISSIONS_POLICY),
        "boundaries": {"users": boundaries["users"], "roles": boundaries["roles"]},
    }
    return entry, raw


def read_policy(iam: Any, policy: Mapping[str, Any]) -> dict[str, Any]:
    return checked_policy(iam, policy)[0]


def boundary_arn(found: Mapping[str, Any]) -> str:
    return str(found.get("PermissionsBoundary", {}).get("PermissionsBoundaryArn", ""))


def read_group(iam: Any, group: str) -> dict[str, Any] | None:
    """The state of a group, or None when the group does not exist."""
    try:
        return {
            "members": sorted(item["UserName"] for item in paged(iam, "get_group", "Users", GroupName=group)),
            "attached": {item["PolicyName"]: item["PolicyArn"] for item in paged(iam, "list_attached_group_policies", "AttachedPolicies", GroupName=group)},
            "inline": sorted(paged(iam, "list_group_policies", "PolicyNames", GroupName=group)),
        }
    except ClientError as error:
        if is_missing(error):
            return None
        raise


def read_user(iam: Any, user: str) -> dict[str, Any] | None:
    """The state of a user, or None when the user does not exist."""
    try:
        found = iam.get_user(UserName=user)["User"]
        return {
            "groups": sorted(item["GroupName"] for item in paged(iam, "list_groups_for_user", "Groups", UserName=user)),
            "direct": {item["PolicyName"]: item["PolicyArn"] for item in paged(iam, "list_attached_user_policies", "AttachedPolicies", UserName=user)},
            "inline": sorted(paged(iam, "list_user_policies", "PolicyNames", UserName=user)),
            "boundary": boundary_arn(found),
        }
    except ClientError as error:
        if is_missing(error):
            return None
        raise


def read_role(iam: Any, role: str) -> dict[str, Any] | None:
    """The state of a role, or None when the role does not exist."""
    try:
        found = iam.get_role(RoleName=role)["Role"]
        return {
            "attached": {item["PolicyName"]: item["PolicyArn"] for item in paged(iam, "list_attached_role_policies", "AttachedPolicies", RoleName=role)},
            "inline": sorted(paged(iam, "list_role_policies", "PolicyNames", RoleName=role)),
            "boundary": boundary_arn(found),
        }
    except ClientError as error:
        if is_missing(error):
            return None
        raise


def related(kind: str, entry: Mapping[str, Any]) -> list[Key]:
    """The objects the state of an object leads to: the holders and boundary users and roles of a policy, the members of a group, the groups of a user."""
    if kind == POLICIES:
        holders, bounded = entry["holders"], entry["boundaries"]
        return (
            [(GROUPS, group) for group in holders["groups"]]
            + [(USERS, user) for user in [*holders["users"], *bounded["users"]]]
            + [(ROLES, role) for role in [*holders["roles"], *bounded["roles"]]]
        )
    if kind == GROUPS:
        return [(USERS, user) for user in entry["members"]]
    if kind == USERS:
        return [(GROUPS, group) for group in entry["groups"]]
    return []


def whole_state_keys(names: Names) -> set[Key]:
    """Every policy of the project, its two groups and the project user: the seeds of the snapshot."""
    return {(POLICIES, name) for name in project_policy_names(names)} | {(GROUPS, names.group(suffix)) for suffix in GROUP_SERVICES} | {(USERS, names.user)}


def read_objects(iam: Any, names: Names, seeds: Iterable[Key]) -> State:
    """The state of the seed objects and of every object they lead to. The default version of every policy that was read must still be the one the
    snapshot holds when the reads are done, and no policy of the project may have appeared."""
    existing = local_policies(iam, names)
    state: State = {POLICIES: {}, GROUPS: {}, USERS: {}, ROLES: {}}
    pending, seen = sorted(set(seeds)), set()
    while pending:
        key = pending.pop(0)
        if key in seen:
            continue
        seen.add(key)
        if len(seen) > MAX_SNAPSHOT_OBJECTS:
            raise RuntimeError(
                f"the state of the project reaches more than {MAX_SNAPSHOT_OBJECTS} IAM objects through its holders, members and groups; nothing was changed"
            )
        kind, name = key
        entry = None
        if kind == POLICIES and name in existing:
            entry = read_policy(iam, existing[name])
        elif kind == GROUPS:
            entry = read_group(iam, name)
        elif kind == USERS:
            entry = read_user(iam, name)
        elif kind == ROLES:
            entry = read_role(iam, name)
        if entry is not None:
            state[kind][name] = entry
            pending = sorted({*pending, *related(kind, entry)} - seen)
    listed = local_policies(iam, names)
    if set(listed) != set(existing):
        raise InconsistentRead(f"the project policies changed while the state was read ({sorted(set(listed) ^ set(existing))} appeared or went)")
    for name, entry in state[POLICIES].items():
        if (listed[name]["DefaultVersionId"], listed[name]["Arn"]) != (entry["version"], entry["arn"]):
            raise InconsistentRead(
                f"{name} changed its default version while the state was read ({entry['version']} read, {listed[name]['DefaultVersionId']} listed now)"
            )
    return state


def clone(value: Any) -> Any:
    """A copy of a state. The documents are shared: no write changes a document in place, it replaces it."""
    if isinstance(value, dict):
        return {key: item if key == "document" else clone(item) for key, item in value.items()}
    if isinstance(value, list):
        return [clone(item) for item in value]
    return value


def keys_of(state: State) -> set[Key]:
    return {(kind, name) for kind, entries in state.items() for name in entries}


def read_state(iam: Any, names: Names) -> State:
    """One complete snapshot of the IAM objects of the project and of every principal they reach. Read-only."""
    try:
        iam.get_user(UserName=names.user)
    except ClientError as error:
        if is_missing(error):
            raise RuntimeError(f"the project user {names.user} does not exist in this account") from None
        raise
    return read_objects(iam, names, whole_state_keys(names))


def field_changes(prefix: str, before: Any, after: Any) -> list[str]:
    if isinstance(before, dict) and isinstance(after, dict):
        return [
            line
            for key in sorted(before.keys() | after.keys())
            for line in field_changes(f"{prefix}.{key}" if prefix else key, before.get(key), after.get(key))
        ]
    if isinstance(before, list) and isinstance(after, list) and all(isinstance(item, str) for item in [*before, *after]):
        word = prefix.rsplit(".", 1)[-1].removesuffix("s")
        lines = [f"{prefix}: {word} {item} added" for item in sorted(set(after) - set(before))]
        lines += [f"{prefix}: {word} {item} removed" for item in sorted(set(before) - set(after))]
        return lines or ([f"{prefix}: order changed"] if before != after else [])
    return [f"{prefix}: {arn_label(before)} -> {arn_label(after)}"] if before != after else []


def without_document(entry: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    """An entry of the snapshot without the document of a policy: the SHA-256 of the document stands for it in a comparison. The versions of a policy
    compare as a set; its default version is a field of its own."""
    if entry is None:
        return None
    compared = {key: value for key, value in entry.items() if key != "document"}
    if "versions" in compared:
        compared["versions"] = sorted(compared["versions"])
    return compared


def changes(expected: State, fresh: State) -> list[str]:
    """What differs between the expected state and a fresh snapshot, object by object."""
    lines = []
    for kind, name in sorted(keys_of(expected) | keys_of(fresh)):
        before, after = (without_document(state[kind].get(name)) for state in (expected, fresh))
        label = f"{LABELS[kind]} {name}"
        if before is None and after is not None:
            lines.append(f"{label} appeared")
        elif before is not None and after is None:
            lines.append(f"{label} is gone")
        else:
            lines += [f"{label}: {line}" for line in field_changes("", before, after)]
    return lines


def exclusivity_problems(names: Names, state: State, suffix: str) -> list[str]:
    """What a group holds beyond its intended members, managed policies and inline policies.

    A retired policy on a group counts as extra: the apply attaches the new policies before it retires the old ones, so a retired policy left on a
    group could push it past the ten-policy quota in the middle of a run. This script never attaches a retired policy to a group. A managed policy is
    intended only with the ARN IAM lists for the policy of that name. Missing members and attachments are not problems: they are planned as changes.
    """
    group = names.group(suffix)
    entry = state[GROUPS].get(group)
    if entry is None:
        return []
    intended = {state[POLICIES][names.policy(service)]["arn"] for service in GROUP_SERVICES[suffix] if names.policy(service) in state[POLICIES]}
    problems = []
    if set(entry["members"]) - {names.user}:
        problems.append(f"{group} has members besides {names.user}: {', '.join(sorted(set(entry['members']) - {names.user}))}")
    extra = sorted(arn_label(arn) for arn in entry["attached"].values() if arn not in intended)
    if extra:
        problems.append(f"{group} has managed policies outside its intended set: {', '.join(extra)}")
    if entry["inline"]:
        problems.append(f"{group} has inline policies: {', '.join(sorted(entry['inline']))}")
    return problems


def other_holders(names: Names, holders: Mapping[str, list[str]]) -> list[str]:
    """The holders a retirement must not detach: users besides the project user, groups besides its own and every role."""
    own_groups = {names.group(suffix) for suffix in GROUP_SERVICES}
    others = [user for user in holders["users"] if user != names.user] + [group for group in holders["groups"] if group not in own_groups]
    return sorted(others + holders["roles"])


def boundary_users(live: Mapping[str, Any]) -> list[str]:
    return [f"user {user}" for user in live["boundaries"]["users"]] + [f"role {role}" for role in live["boundaries"]["roles"]]


def plan_problems(names: Names, state: State) -> None:
    """Stop before any step when a group holds more than intended, or a retired policy has another holder or is a permissions boundary."""
    problems = [problem for suffix in GROUP_SERVICES for problem in exclusivity_problems(names, state, suffix)]
    if problems:
        raise RuntimeError("a group of the project user holds more than intended; nothing was changed:\n  - " + "\n  - ".join(problems))
    retired = {names.policy(service) for service in RETIRED_SERVICES}
    held = [
        f"{name} is still attached to {', '.join(others)}"
        for name in sorted(retired & state[POLICIES].keys())
        if (others := other_holders(names, state[POLICIES][name]["holders"]))
    ]
    if held:
        raise RuntimeError("a retired policy has other holders; detach it there first. Nothing was changed:\n  - " + "\n  - ".join(held))
    used = [
        f"{name} is the permissions boundary of {', '.join(boundary_users(state[POLICIES][name]))}"
        for name in sorted(retired & state[POLICIES].keys())
        if boundary_users(state[POLICIES][name])
    ]
    if used:
        raise RuntimeError("a retired policy is a permissions boundary; change that boundary first. Nothing was changed:\n  - " + "\n  - ".join(used))


def user_other_grants(names: Names, state: State) -> list[str]:
    """The grants of the project user that this script does not manage: other managed policies, inline policies and other groups."""
    managed = {names.policy(service) for services in GROUP_SERVICES.values() for service in services} | {names.policy(service) for service in RETIRED_SERVICES}
    user = state[USERS][names.user]
    own_groups = {names.group(suffix) for suffix in GROUP_SERVICES}
    found = (
        ("managed policies", sorted(set(user["direct"]) - managed)),
        ("inline policies", sorted(user["inline"])),
        ("groups", sorted(set(user["groups"]) - own_groups)),
    )
    return [f"the project user {names.user} also holds these {label}: {', '.join(items)}" for label, items in found if items]


def pruned_version(name: str, live: Mapping[str, Any]) -> tuple[str, ...]:
    """The version an update deletes first: IAM keeps five, so with five the oldest version that is not the default goes."""
    if len(live["versions"]) < MAX_POLICY_VERSIONS:
        return ()
    candidates = [version for version in live["versions"] if version != live["version"]]
    if not candidates:
        raise RuntimeError(f"{name} has five versions but no version that is not the default; nothing was changed")
    return (candidates[0],)


def change_steps(names: Names, state: State, documents: Mapping[str, Mapping[str, Any]]) -> list[Step]:
    """The changes from the state to the rendered documents, in the order of the earlier plans; ``build_steps`` orders them. It reads nothing."""
    policy_steps: dict[str, Step] = {}
    for name in sorted(documents):
        live = state[POLICIES].get(name)
        if live is None:
            policy_steps[name] = Step("create_policy", name)
        elif live["sha256"] == document_hash(documents[name]):
            policy_steps[name] = Step("keep_policy", name)
        else:
            policy_steps[name] = Step("update_policy", name, removes=pruned_version(name, live))
    wanted: dict[str, list[str]] = {}
    for name in sorted(documents):
        wanted.setdefault(group_of(names, names.service(name)), []).append(name)
    steps: list[Step] = []
    created: set[str] = set()
    joined = set(state[USERS][names.user]["groups"])
    # The user joins each group after every attachment. ``build_steps`` keeps this order.
    deferred: list[Step] = []

    def policies_and_groups(selected: list[str]) -> None:
        steps.extend(policy_steps[name] for name in selected)
        for suffix in GROUP_SERVICES:
            group = names.group(suffix)
            mine = [name for name in wanted.get(group, []) if name in selected]
            if not mine:
                continue
            entry = state[GROUPS].get(group)
            if entry is None and group not in created:
                steps.append(Step("create_group", group))
                created.add(group)
            attached = set(entry["attached"]) if entry else set()
            steps.extend(Step("attach_policy", name, group) for name in mine if name not in attached)
            if group not in joined:
                deferred.append(Step("add_user", names.user, group))
                joined.add(group)

    policies_and_groups(sorted(documents))
    steps.extend(deferred)
    steps += [Step("detach_user", name, names.user) for name in sorted(set(state[USERS][names.user]["direct"]) & set(documents))]
    for name in sorted(project_policy_names(names) - set(documents)):
        live = state[POLICIES].get(name)
        if live is not None and name in {names.policy(service) for service in RETIRED_SERVICES}:
            steps.append(Step("retire_policy", name, removes=tuple(version for version in live["versions"] if version != live["version"])))
    return steps


MAX_POLICY_CHARACTERS = 6144


def statement_set(document: Mapping[str, Any]) -> set[str]:
    return set(effect_keys(document))


def narrowed_document(before: Mapping[str, Any], after: Mapping[str, Any], mode: str) -> dict[str, Any]:
    """The document a policy holds while a plan runs: every Deny statement of the live (``before``) and the rendered (``after``) documents and, for
    ``common``, the Allow statements that both hold. It allows a subset of what both allow and denies everything that either denies, so under deny-overrides
    a state with it is within the start and within the end for every request. A repeated Sid of the live document gets the suffix ``Before``."""
    both = statement_set(before) & statement_set(after)
    statements: list[dict[str, Any]] = []
    seen: set[str] = set()
    sids: set[str] = set()
    for document in (after, before):
        for item in as_list(document.get("Statement", [])):
            key = effect_keys({"Version": document.get("Version"), "Statement": [item]})[0]
            if key in seen or (item.get("Effect") != "Deny" and (mode == DENY_ONLY or key not in both)):
                continue
            seen.add(key)
            entry = dict(item)
            if "Sid" in entry:
                if entry["Sid"] in sids:
                    entry["Sid"] = f"{entry['Sid']}Before"
                if entry["Sid"] in sids:
                    del entry["Sid"]
                else:
                    sids.add(entry["Sid"])
            statements.append(entry)
    return {"Version": after.get("Version") or before.get("Version") or "2012-10-17", "Statement": statements or [dict(NO_STATEMENT)]}


def held_by(state: State, kind: str, name: str) -> set[str]:
    """The project policies a user (directly or through a group) or a role holds as permissions policies."""
    entry = state[USERS if kind == "user" else ROLES].get(name)
    if entry is None:
        return set()
    held = held_policies(state, entry["direct" if kind == "user" else "attached"])
    for group in entry.get("groups", []) if kind == "user" else []:
        if group in state[GROUPS]:
            held |= held_policies(state, state[GROUPS][group]["attached"])
    return held


def newly_held(start: State, end: State) -> set[str]:
    """The policies that some user or role holds at the end and not at the start: an attachment or a join gives them to it."""
    found: set[str] = set()
    for table, kind in ((USERS, "user"), (ROLES, "role")):
        for name in end[table]:
            found |= held_by(end, kind, name) - held_by(start, kind, name)
    return found


def checked_size(name: str, document: Mapping[str, Any]) -> None:
    if len(re.sub(r"\s", "", sent_document(document))) > MAX_POLICY_CHARACTERS:
        raise RuntimeError(f"the narrowed version of {name} would exceed {MAX_POLICY_CHARACTERS} characters; nothing was changed")


def build_steps(names: Names, state: State, documents: Mapping[str, Mapping[str, Any]]) -> list[Step]:
    """The full plan from the state, in the order ``apply`` runs the steps. It reads nothing. Every state on the way is within the start or within the end
    by construction: (a) each policy whose document changes, that a principal gets or that retires first gets a narrowed version (``narrowed_document``) and
    a new policy is created with its Deny statements only; then the groups are created; (c) policies are attached and the user joins groups; (b) direct
    attachments are detached and retired policies are detached and deleted; (d) the policies get their rendered documents. Until (d), every Allow is one
    that the start and the end both hold, and every Deny of the start (until (b)) or of the end (from (c)) is held."""
    steps = change_steps(names, state, documents)
    end = walk(names, documents, state, steps)[0][-1]
    gained = newly_held(state, end)
    first: list[Step] = []
    last: list[Step] = []
    retire: dict[str, Step] = {}
    for step in steps:
        if step.kind not in ("create_policy", "update_policy", "keep_policy", "retire_policy"):
            continue
        name, live = step.name, state[POLICIES].get(step.name)
        after = documents.get(name, EMPTY_DOCUMENT)
        mode = DENY_ONLY if live is None or name in gained or step.kind == "retire_policy" else COMMON
        narrowed = narrowed_document(live["document"] if live else EMPTY_DOCUMENT, after, mode)
        checked_size(name, narrowed)
        if live is None:
            if statement_set(narrowed) == statement_set(after):
                first.append(step)
            else:
                first += [Step("create_policy", name, narrowed=DENY_ONLY)]
                last.append(Step("update_policy", name))
            continue
        if statement_set(narrowed) == statement_set(live["document"]):
            if step.kind != "retire_policy":
                last.append(step)
            continue
        narrow = Step("narrow_policy", name, removes=pruned_version(name, live), narrowed=mode)
        if step.kind == "retire_policy":
            first.append(narrow)
            retire[name] = Step("retire_policy", name, removes=tuple(version for version in live["versions"] if version not in narrow.removes))
        elif step.kind == "update_policy" and statement_set(narrowed) == statement_set(after):
            first.append(step)
        else:
            versions = [version for version in live["versions"] if version not in narrow.removes] + [SIMULATED_ANSWER["PolicyVersion"]["VersionId"]]
            first.append(narrow)
            last.append(Step("update_policy", name, removes=(versions[0],) if len(versions) >= MAX_POLICY_VERSIONS else ()))
    grants = [step for step in steps if step.kind in ("attach_policy", "add_user")]
    removals = [retire.get(step.name, step) for step in steps if step.kind in ("detach_user", "retire_policy")]
    return first + [step for step in steps if step.kind == "create_group"] + grants + removals + last


POLICY_KEYS: dict[str, frozenset[str]] = {}


def policy_keys(entry: Mapping[str, Any]) -> frozenset[str]:
    """The statements of a policy of the snapshot, each as its content without its Sid."""
    found = POLICY_KEYS.get(entry["sha256"])
    if found is None:
        found = POLICY_KEYS[entry["sha256"]] = frozenset(effect_keys(entry["document"]))
    return found


@dataclass(frozen=True)
class View:
    """What a principal is allowed by the project policies it holds, as statement keys: the identity layer, and the permissions boundary layer when a
    project policy is the principal's boundary (None when it has none that the snapshot can show)."""

    identity: frozenset[str]
    boundary: frozenset[str] | None


NO_VIEW = View(frozenset(), None)


def held_policies(state: State, attached: Mapping[str, str]) -> set[str]:
    """The project policies among the attached managed policies: the ARN decides, never the name."""
    return {name for name, arn in attached.items() if name in state[POLICIES] and state[POLICIES][name]["arn"] == arn}


def boundary_of(state: State, kind: str, name: str) -> str | None:
    """The project policy that is the permissions boundary of a user or a role, or None."""
    entry = state[USERS if kind == "user" else ROLES].get(name)
    if entry is None or not entry["boundary"]:
        return None
    return next((policy for policy, live in state[POLICIES].items() if live["arn"] == entry["boundary"]), None)


def principal_view(state: State, kind: str, name: str) -> View:
    """The view of a user (its direct attachments and those of every group it is a member of) or a role (its attachments) in a state."""
    entry = state[USERS if kind == "user" else ROLES].get(name)
    if entry is None:
        return NO_VIEW
    held = held_policies(state, entry["direct" if kind == "user" else "attached"])
    if kind == "user":
        for group in entry["groups"]:
            if group in state[GROUPS]:
                held |= held_policies(state, state[GROUPS][group]["attached"])
    boundary = boundary_of(state, kind, name)
    identity = frozenset(key for policy in held for key in policy_keys(state[POLICIES][policy]))
    return View(identity, policy_keys(state[POLICIES][boundary]) if boundary is not None else None)


@cache
def parsed_statement(key: str) -> dict[str, Any]:
    statement: dict[str, Any] = json.loads(key)["Statement"]
    return statement


def allows_of(keys: frozenset[str]) -> frozenset[str]:
    return frozenset(key for key in keys if parsed_statement(key).get("Effect") == "Allow")


def layer_within(mine: frozenset[str] | None, theirs: frozenset[str] | None) -> bool:
    """Whether one layer allows no request the other layer does not: it has no Allow statement the other lacks and every Deny statement the other has. A
    missing boundary is the widest layer, so only a layer that has none is within a missing boundary."""
    if theirs is None:
        return True
    if mine is None:
        return False
    return allows_of(mine) <= allows_of(theirs) and (theirs - allows_of(theirs)) <= (mine - allows_of(mine))


def within(view: View, reference: View) -> bool:
    """Whether every request the view allows the reference allows too. Under deny-overrides this holds for every action, resource and condition value by
    construction, with no request tried."""
    return layer_within(view.identity, reference.identity) and layer_within(view.boundary, reference.boundary)


def outside(view: View, reference: View) -> frozenset[str]:
    """The statements that keep the view from being within the reference: an Allow the reference lacks, or a Deny of the reference the view lacks."""
    found: set[str] = set()
    for mine, theirs in ((view.identity, reference.identity), (view.boundary, reference.boundary)):
        mine, theirs = mine or frozenset(), theirs or frozenset()
        found |= (allows_of(mine) - allows_of(theirs)) | ((theirs - allows_of(theirs)) - (mine - allows_of(mine)))
    return frozenset(found)


def effects_of(keys: Iterable[str]) -> list[str]:
    """The effects of the statements in words: an allow, a deny or both."""
    return [f"a {effect.lower()}" for effect in sorted({str(parsed_statement(key).get("Effect")) for key in keys})]


def actions_of(keys: Iterable[str]) -> list[str]:
    """The actions the statements name, never their resources or condition values."""
    return sorted({str(action) for key in keys for action in as_list(parsed_statement(key).get("Action", parsed_statement(key).get("NotAction", [])))})


def statement_problems(states: Sequence[State], rule: str) -> list[str]:
    """What a rule finds for every user and role of the states, by the statements each principal holds; no request is sampled. ``within`` (start, end,
    state): the state allows nothing that both the start and the end refuse, because it is within one of them. ``same``: every state holds the same
    statements as the first, in each layer on its own. Each finding names the principal, the actions and the Sids and policies of the statements."""
    problems = []
    principals = sorted({("user", name) for state in states for name in state[USERS]} | {("role", name) for state in states for name in state[ROLES]})
    for kind, name in principals:
        views = [principal_view(state, kind, name) for state in states]
        if len(set(views)) <= 1:
            continue
        if rule == WITHIN:
            if within(views[2], views[0]) or within(views[2], views[1]):
                continue
            keys = outside(views[2], views[0]) | outside(views[2], views[1])
            text = "this write would give an Allow that neither the start nor the end of the run gives, or remove a Deny that both have"
        else:
            layers = ([view.identity for view in views], [view.boundary or frozenset() for view in views])
            keys = frozenset().union(*(frozenset().union(*layer) - frozenset.intersection(*layer) for layer in layers))
            text = "the statements it holds would differ from those of the full plan's end"
        if not keys:
            continue
        sids, owners = owners_of(states, tuple(sorted(keys)))
        problems.append(f"{kind} {name}: {text}: {', '.join(actions_of(keys))} (statement {', '.join(sids)} of {', '.join(owners)})")
    return problems


def merged_policies(names: Names) -> list[str]:
    """The policies the merge deletes, by name."""
    return sorted(names.policy(service) for parts in MERGED_SERVICES.values() for service in parts)


def start_documents(names: Names, values: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """The documents that the policies of the merge hold at its recorded start: their templates of commit 53c9b7a, rendered with the values of ``.env``."""
    services = [service for key, parts in MERGED_SERVICES.items() for service in (key, *parts)]
    return {
        names.policy(service): render_policy_document(START_DIRECTORY / f"{TEMPLATE_PREFIX}{service}_policy_{START_COMMIT}.json", values)
        for service in services
    }


def merge_start_problems(names: Names, state: State, documents: Mapping[str, Mapping[str, Any]], recorded: Mapping[str, Mapping[str, Any]]) -> list[str]:
    """Everything in which the live state differs from the recorded start of the merge: the project policies and their default versions, the members,
    attachments and inline policies of the two groups, and the project user's groups, direct attachments, inline policies and boundary. IAM lists an
    attachment, a membership and a boundary from both of its sides, and each listing must show the start on its own: a policy is held by its group and by
    nobody else and bounds nobody (``ListEntitiesForPolicy``), and the user's and the groups' listings show the same. It names principals and policies, never
    a resource."""
    expected = {**documents, **recorded}
    live = state[POLICIES]
    problems = [f"{name} does not exist" for name in sorted(expected.keys() - live.keys())]
    problems += [f"{name} exists and is not part of the start" for name in sorted(live.keys() - expected.keys())]
    groups: dict[str, set[str]] = {}
    for suffix, services in GROUP_SERVICES.items():
        merged = [part for service in services for part in MERGED_SERVICES.get(service, ())]
        groups[names.group(suffix)] = {names.policy(service) for service in (*services, *merged)}
    home = {name: group for group, policies in groups.items() for name in policies}
    for name in sorted(expected.keys() & live.keys()):
        entry = live[name]
        if entry["sha256"] != document_hash(expected[name]):
            problems.append(
                f"{name}: its default version is not " + (f"its document at commit {START_COMMIT}" if name in recorded else "its rendered template")
            )
        holders = entry["holders"]
        problems += [f"{name} is attached to user {user}" for user in holders["users"]]
        problems += [f"{name} is attached to group {group}" for group in holders["groups"] if group != home[name]]
        if home[name] not in holders["groups"]:
            problems.append(f"ListEntitiesForPolicy does not list {name} as attached to {home[name]}")
        problems += [f"{name} is attached to role {role}" for role in holders["roles"]]
        problems += [f"{name} is the permissions boundary of user {user}" for user in entry["boundaries"]["users"]]
        problems += [f"{name} is the permissions boundary of role {role}" for role in entry["boundaries"]["roles"]]
    for group, policies in sorted(groups.items()):
        entry = state[GROUPS].get(group)
        if entry is None:
            problems.append(f"group {group} does not exist")
            continue
        attached = entry["attached"]
        problems += [f"{name} is not attached to {group}" for name in sorted(policies - attached.keys())]
        problems += [f"{name} is attached to {group}" for name in sorted(attached.keys() - policies)]
        problems += [
            f"{group} holds another policy under the name {name}"
            for name in sorted(policies & attached.keys() & live.keys())
            if attached[name] != live[name]["arn"]
        ]
        problems += [f"group {group} has the member {member}" for member in sorted(set(entry["members"]) - {names.user})]
        if names.user not in entry["members"]:
            problems.append(f"group {group} does not list the project user {names.user} as a member")
        problems += [f"group {group} holds the inline policy {name}" for name in sorted(entry["inline"])]
    user = state[USERS][names.user]
    problems += [f"the project user {names.user} is not a member of {group}" for group in sorted(groups.keys() - set(user["groups"]))]
    problems += [f"the project user {names.user} is a member of {group}" for group in sorted(set(user["groups"]) - groups.keys())]
    problems += [f"{name} is attached directly to the project user {names.user}" for name in sorted(user["direct"])]
    problems += [f"the project user {names.user} holds the inline policy {name}" for name in sorted(user["inline"])]
    if user["boundary"]:
        problems.append(f"the project user {names.user} has a permissions boundary")
    return problems


def merge_steps(names: Names, state: State, documents: Mapping[str, Mapping[str, Any]]) -> list[Step]:
    """The fixed plan of the merge from its recorded start: the two final documents, then each merged policy detached and deleted as it is."""
    live = state[POLICIES]
    published = sorted(names.policy(service) for service in MERGED_SERVICES)
    steps = [Step("keep_policy", name) for name in sorted(documents) if name not in published]
    steps += [Step("update_policy", name, removes=pruned_version(name, live[name])) for name in published]
    return steps + [
        Step("retire_policy", name, removes=tuple(version for version in live[name]["versions"] if version != live[name]["version"]))
        for name in merged_policies(names)
    ]


def retired_statement_problems(start: State, end: State, retired: Iterable[str]) -> list[str]:
    """A retirement removes no statement: every statement of a retired policy is held at the end by each principal that holds the policy at the start."""
    problems = []
    principals = sorted({("user", name) for name in start[USERS]} | {("role", name) for name in start[ROLES]})
    for name in sorted(retired):
        for kind, principal in principals:
            if name not in held_by(start, kind, principal):
                continue
            lost = policy_keys(start[POLICIES][name]) - principal_view(end, kind, principal).identity
            if lost:
                sids, owners = owners_of([start], tuple(sorted(lost)))
                problems.append(
                    f"{kind} {principal}: retiring {name} would remove {' and '.join(effects_of(lost))} statement that no policy it holds at the end has: "
                    f"{', '.join(actions_of(lost))} "
                    f"(statement {', '.join(sids)} of {', '.join(owners)})"
                )
    return problems


def owners_of(states: Sequence[State], keys: str | tuple[str, ...]) -> tuple[list[str], list[str]]:
    """The Sids of the statements and the policies of the states that hold one of them. A finding names a statement by these, never by its resources or
    condition values. Every state's document of a policy is searched, because each state can hold another version of it."""
    wanted = {keys} if isinstance(keys, str) else set(keys)
    owners = [(name, entry["document"]) for state in states for name, entry in state[POLICIES].items() if wanted & policy_keys(entry)]
    sids = {
        str(item.get("Sid") or "without a Sid")
        for _name, document in owners
        for item in as_list(document.get("Statement", []))
        if set(effect_keys({"Version": document.get("Version"), "Statement": [item]})) & wanted
    }
    return sorted(sids), sorted({name for name, _document in owners})


def missing_problems(state: State, step: Step) -> list[str]:
    """Why a step cannot run on this state: an object it needs is missing."""
    problems = []
    if step.kind in ("narrow_policy", "update_policy", "attach_policy", "detach_user", "retire_policy") and step.name not in state[POLICIES]:
        problems.append(f"{step.name} does not exist")
    if step.kind in ("attach_policy", "add_user") and step.target not in state[GROUPS]:
        problems.append(f"group {step.target} does not exist")
    return problems


def write_problems(start: State, end: State, after: State) -> list[str]:
    """Why the state a write makes is refused: a principal would be allowed something that both the start and the end of the run refuse (the state is within
    neither)."""
    return statement_problems([start, end, after], WITHIN)


def step_policies(names: Names, end: State, step: Step) -> set[str]:
    """The policies a step changes: its own policy, or for a group creation or a join every project policy the group holds at the end of the full plan,
    because a join gives the user all of them at once."""
    if step.kind in ("create_group", "add_user"):
        entry = end[GROUPS].get(step.name if step.kind == "create_group" else step.target)
        return set(entry["attached"]) & project_policy_names(names) if entry else set()
    return {step.name}


def scope_refusal(names: Names, steps: list[Step], end: State, selected: set[str]) -> ScopedRefusal | None:
    """The refusal of a run with ``--policy`` whose full plan changes a policy outside the selected policies, or None when every step that changes something
    belongs to them. It names each such step and every other policy it changes: a rendered policy as the service key
    ``--policy`` accepts, a retired policy as a retirement that only a run without ``--policy`` makes."""
    scope = {names.policy(service) for service in selected}
    outside = [(step, sorted(step_policies(names, end, step) - scope)) for step in steps if step.kind != "keep_policy"]
    outside = [(step, others) for step, others in outside if others]
    if not outside:
        return None
    retired = {names.policy(service) for service in RETIRED_SERVICES}
    others = sorted({policy for _step, policies in outside for policy in policies})
    lines = [f"{step.text()}: changes {', '.join(names.service(policy) for policy in policies)}" for step, policies in outside]
    added = [names.service(policy) for policy in others if policy not in retired]
    remedies = ["Add to the command: " + " ".join(f"--policy {service}" for service in added)] if added else []
    if set(others) & retired:
        remedies.append(f"Only a run without --policy retires: {', '.join(policy for policy in others if policy in retired)}")
    return ScopedRefusal(
        "a run with --policy applies the full plan only when every change of it belongs to the selected policies (their own "
        "steps, their attachments and the joins that give them); the full plan also changes the policies below, so nothing was changed. Add them to "
        "--policy, or run plan without --policy, review the full plan and apply that:\n  - " + "\n  - ".join(lines) + "".join(f"\n{line}" for line in remedies)
    )


def create_policy_write(names: Names, document: Mapping[str, Any], name: str) -> Write:

    def effect(state: State, answer: Mapping[str, Any]) -> None:
        created = answer["Policy"]
        state[POLICIES][name] = {
            "arn": created["Arn"],
            "version": created["DefaultVersionId"],
            "sha256": document_hash(document),
            "document": normalize_iam_value(dict(document)),
            "versions": [created["DefaultVersionId"]],
            "holders": copy.deepcopy(NO_HOLDERS),
            "boundaries": {"users": [], "roles": []},
        }

    arguments = {"PolicyName": name, "PolicyDocument": sent_document(document), "Description": f"Project profile permissions: {names.service(name)}"}
    return Write(lambda iam: iam.create_policy(**arguments), effect)


def delete_version_write(name: str, arn: str, version: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        live = state[POLICIES].get(name)
        if live is not None:
            live["versions"] = [item for item in live["versions"] if item != version]

    return Write(lambda iam: iam.delete_policy_version(PolicyArn=arn, VersionId=version), effect)


def new_version_write(name: str, arn: str, document: Mapping[str, Any]) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        live = state[POLICIES].get(name)
        if live is not None:
            version = answer["PolicyVersion"]["VersionId"]
            live["versions"] = [*live["versions"], version]
            live["version"], live["sha256"], live["document"] = version, document_hash(document), normalize_iam_value(dict(document))

    return Write(lambda iam: iam.create_policy_version(PolicyArn=arn, PolicyDocument=sent_document(document), SetAsDefault=True), effect)


def create_group_write(group: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        state[GROUPS][group] = {"members": [], "attached": {}, "inline": []}

    return Write(lambda iam: iam.create_group(GroupName=group), effect)


def attach_write(name: str, arn: str, group: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        if group in state[GROUPS]:
            state[GROUPS][group]["attached"][name] = arn
        if name in state[POLICIES]:
            holders = state[POLICIES][name]["holders"]
            holders["groups"] = sorted({*holders["groups"], group})

    return Write(lambda iam: iam.attach_group_policy(GroupName=group, PolicyArn=arn), effect)


def join_write(user: str, group: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        if group in state[GROUPS]:
            state[GROUPS][group]["members"] = sorted({*state[GROUPS][group]["members"], user})
        entry = state[USERS].setdefault(user, {"groups": [], "direct": {}, "inline": [], "boundary": ""})
        entry["groups"] = sorted({*entry["groups"], group})

    return Write(lambda iam: iam.add_user_to_group(GroupName=group, UserName=user), effect)


def detach_user_write(name: str, arn: str, user: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        state[USERS].get(user, {"direct": {}})["direct"].pop(name, None)
        if name in state[POLICIES]:
            holders = state[POLICIES][name]["holders"]
            holders["users"] = [item for item in holders["users"] if item != user]

    return Write(lambda iam: iam.detach_user_policy(UserName=user, PolicyArn=arn), effect)


def detach_group_write(name: str, arn: str, group: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        if group in state[GROUPS]:
            state[GROUPS][group]["attached"].pop(name, None)
        if name in state[POLICIES]:
            holders = state[POLICIES][name]["holders"]
            holders["groups"] = [item for item in holders["groups"] if item != group]

    return Write(lambda iam: iam.detach_group_policy(GroupName=group, PolicyArn=arn), effect)


def delete_policy_write(name: str, arn: str) -> Write:
    def effect(state: State, answer: Mapping[str, Any]) -> None:
        state[POLICIES].pop(name, None)

    return Write(lambda iam: iam.delete_policy(PolicyArn=arn), effect)


def step_writes(names: Names, documents: Mapping[str, Mapping[str, Any]], state: State, step: Step) -> list[Write]:
    """The IAM calls of a step, with the ARN of each policy as the state holds it, and what each does to the state."""
    live = state[POLICIES].get(step.name)
    arn = live["arn"] if live else ""
    if step.kind == "create_policy":
        rendered = documents[step.name]
        return [create_policy_write(names, narrowed_document(EMPTY_DOCUMENT, rendered, step.narrowed) if step.narrowed else rendered, step.name)]
    if step.kind == "narrow_policy" and live is not None:
        narrowed = narrowed_document(live["document"], documents.get(step.name, EMPTY_DOCUMENT), step.narrowed)
        return [*(delete_version_write(step.name, arn, version) for version in step.removes), new_version_write(step.name, arn, narrowed)]
    if step.kind == "update_policy":
        return [*(delete_version_write(step.name, arn, version) for version in step.removes), new_version_write(step.name, arn, documents[step.name])]
    if step.kind == "create_group":
        return [create_group_write(step.name)]
    if step.kind == "attach_policy":
        return [attach_write(step.name, arn, step.target)]
    if step.kind == "add_user":
        return [join_write(step.name, step.target)]
    if step.kind == "detach_user":
        return [detach_user_write(step.name, arn, step.target)]
    if step.kind == "retire_policy" and live is not None:
        holders = live["holders"]
        return [
            *(detach_user_write(step.name, arn, user) for user in holders["users"]),
            *(detach_group_write(step.name, arn, group) for group in holders["groups"]),
            *(delete_version_write(step.name, arn, version) for version in step.removes),
            delete_policy_write(step.name, arn),
        ]
    return []


def walk(names: Names, documents: Mapping[str, Mapping[str, Any]], start: State, steps: list[Step]) -> tuple[list[State], list[tuple[Step, int]], list[str]]:
    """Run the steps on a copy of the snapshot, one write at a time: every state the writes make, the step of each write and the steps that cannot run because
    an object they need is missing (they are left out, as apply would skip them)."""
    states = [clone(start)]
    writes: list[tuple[Step, int]] = []
    missing: list[str] = []
    for step in steps:
        found = missing_problems(states[-1], step)
        if found:
            missing += [f"{step.text()}: {problem}" for problem in found]
            continue
        for write in step_writes(names, documents, states[-1], step):
            states.append(clone(states[-1]))
            write.effect(states[-1], SIMULATED_ANSWER)
            writes.append((step, len(states) - 1))
    return states, writes, missing


def sequence_problems(names: Names, documents: Mapping[str, Mapping[str, Any]], start: State, steps: list[Step]) -> tuple[State, list[str]]:
    """The state the steps end in, and every reason the statement checks refuse a state on the way or the end."""
    states, writes, problems = walk(names, documents, start, steps)
    end = states[-1]
    for step, index in writes:
        problems += [f"{step.text()}: {problem}" for problem in write_problems(start, end, states[index])]
    return end, problems + retired_statement_problems(start, end, [step.name for step in steps if step.kind == "retire_policy"])


def make_plan(
    iam: Any,
    names: Names,
    documents: Mapping[str, Mapping[str, Any]],
    selected: set[str] | None,
    recorded: Mapping[str, Mapping[str, Any]] | None = None,
    data_key: str | None = None,
) -> Plan:
    """Take the snapshot and build the full plan: the fixed plan of the merge while a policy that it deletes exists, otherwise the plan of the one builder
    with every state it passes through checked. ``recorded`` holds the documents of the merge's start. With ``--policy`` the full plan stands only when
    every change of it belongs to the selected policies. Every refusal of the full plan is a refusal of a scoped plan. A live kms policy that names a key other
    than ``data_key`` is refused: the project key is never replaced. Read-only."""
    state = read_state(iam, names)
    refuse_another_key(state[POLICIES].get(names.policy(KEY_SERVICE)), data_key)
    merge = bool(set(merged_policies(names)) & state[POLICIES].keys())
    if merge:
        differences = merge_start_problems(names, state, documents, recorded or {})
        if differences:
            raise RuntimeError(
                f"{', '.join(merged_policies(names))} are merged only from the start that commit {START_COMMIT} leaves, and the live state differs from it; "
                "nothing was changed:\n  - " + "\n  - ".join(differences)
            )
        steps = merge_steps(names, state, documents)
        end = walk(names, documents, state, steps)[0][-1]
    else:
        plan_problems(names, state)
        steps = build_steps(names, state, documents)
        end, problems = sequence_problems(names, documents, state, steps)
        if problems:
            raise RuntimeError(
                "the plan would give a principal an effect that neither the start nor the end has, or would take access from a holder; "
                "nothing was changed:\n  - " + "\n  - ".join(problems)
            )
    refusal = scope_refusal(names, steps, end, selected) if selected is not None else None
    if refusal is not None:
        raise refusal
    return Plan(state, steps, end, frozenset(selected) if selected is not None else None, merge)


def plan_digest(steps: list[Step], documents: Mapping[str, Mapping[str, Any]], state: State, selected: frozenset[str] | None = None) -> str:
    """The SHA-256 of what a plan shows: the whole state it read, every rendered document as it is sent, the steps to run with the versions they delete and
    the services ``--policy`` selected, so a reviewed digest applies only with the command that printed it."""
    payload = {
        "policies": sorted(selected) if selected is not None else None,
        "steps": [[step.kind, step.name, step.target, list(step.removes), step.narrowed] for step in steps],
        "documents": {name: sent_document(documents[name]) for name in sorted(documents)},
        "state": state,
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


READ_FAILURES = (BotoCoreError, ClientError, InconsistentRead)


def error_text(error: Exception) -> str:
    """An error as a diagnostic shows it: an AWS error by its code and operation, or by its kind for an error of the AWS SDK, because their messages can
    name the caller or a parameter by ARN with the account; any other error in full."""
    if isinstance(error, ClientError):
        return f"ClientError: {error.response.get('Error', {}).get('Code', 'unknown')} on {error.operation_name}"
    if isinstance(error, BotoCoreError):
        return f"{type(error).__name__} in the AWS SDK"
    return f"{type(error).__name__}: {error}"


REMEDY = "Nothing after this step was run. Run plan again, review it and apply with its digest."


def apply_step(iam: Any, names: Names, documents: Mapping[str, Mapping[str, Any]], step: Step, expected: State, plan: Plan) -> str:
    """Run one step, one checked write at a time. Right before each write a fresh snapshot, never one taken for an earlier write, must equal the expected
    state and the state the write makes must be within the start or the end of the run; the writes of the merge are fixed from its recorded start, so for
    them the equal snapshot is the check. After each write the fresh snapshot must equal the expected state with the write's effect and nothing else."""
    if step.kind not in ("create_policy", "narrow_policy", "update_policy", "create_group", "attach_policy", "add_user", "detach_user", "retire_policy"):
        raise ValueError(f"unsupported step: {step.kind}")
    for write in step_writes(names, documents, expected, step):
        try:
            current = read_state(iam, names)
        except READ_FAILURES as error:
            raise Unprotected(f"the read before the write failed: {error_text(error)}") from error
        differences = changes(expected, current)
        if differences:
            raise StateChanged(f"the live state differs from the reviewed plan: {'; '.join(differences)}. {REMEDY}")
        after = clone(current)
        write.effect(after, SIMULATED_ANSWER)
        problems = [] if plan.merge else write_problems(plan.state, plan.end, after)
        if problems:
            raise Unprotected("; ".join(problems))
        answer = write.call(iam)
        write.effect(expected, answer or {})
        try:
            confirmed = read_state(iam, names)
        except READ_FAILURES as error:
            raise Unconfirmed(f"the write ran but the read after it failed: {error_text(error)}. {REMEDY}") from error
        differences = changes(expected, confirmed)
        if differences:
            raise Unconfirmed(f"the write ran but the live state after it differs from the reviewed plan: {'; '.join(differences)}. {REMEDY}")
    return "detached and deleted" if step.kind == "retire_policy" else "completed"


def apply_steps(iam: Any, names: Names, documents: Mapping[str, Mapping[str, Any]], plan: Plan) -> tuple[list[StepResult], State]:
    """Run the steps in order; a failed or skipped step is recorded and the others still run, except in the merge, where it stops the run. A step that finds
    the live state changed stops any run. The second value is the state the writes that ran make, which the final snapshot must equal."""
    expected = clone(plan.state)
    results = []
    stopped = False
    for step in plan.steps:
        if step.kind == "keep_policy":
            results.append(StepResult(step, "unchanged", "the policy matches the template"))
        elif stopped:
            results.append(StepResult(step, "not run", "an earlier step failed or found the live state changed"))
        else:
            try:
                results.append(StepResult(step, "applied", apply_step(iam, names, documents, step, expected, plan)))
            except Unprotected as error:
                results.append(StepResult(step, "skipped", f"not run: {error}"))
                stopped = plan.merge
            except StateChanged as error:
                results.append(StepResult(step, "refused", f"not run: {error}"))
                stopped = True
            except Unconfirmed as error:
                results.append(StepResult(step, "unconfirmed", str(error)))
                stopped = True
            except (BotoCoreError, ClientError, RuntimeError, ValueError) as error:
                results.append(StepResult(step, "failed", error_text(error)))
                stopped = plan.merge
    return results, expected


def end_problems(names: Names, plan: Plan, final: State) -> list[str]:
    """What the final snapshot shows against the plan, with or without ``--policy``: every principal holds the statements of the full plan's end state."""
    return statement_problems([plan.end, final], SAME)


def refuse_another_key(value: Any, data_key: str | None) -> None:
    """Stop when a live policy names a KMS key other than ``data_key``, the project key that the run was given. A policy that names no key passes."""
    if isinstance(value, Mapping):
        value = list(value.values())
    if isinstance(value, list):
        for item in value:
            refuse_another_key(item, data_key)
    elif isinstance(value, str) and value != data_key and re.search(r"arn:[^:]+:kms:[^:]*:[^:]*:key/", value):
        raise PolicyRenderError("The live policy names a key other than --data-key-arn from the storage output data_key_arn.")


def sanitize_string(value: str, values: Mapping[str, str]) -> str:
    """Replace the deployment values in one string with their placeholders, longest and most specific first."""
    refuse_another_key(value, values.get("DATA_KEY_ARN"))
    if value == values.get("DATA_KEY_ARN"):
        return "${DATA_KEY_ARN}"
    for name in ("DATA_BUCKET_NAME", "AWS_ACCOUNT_ID", "AWS_REGION", "PROJECT_NAME"):
        value = value.replace(values[name], f"${{{name}}}")
    return re.sub(rf"(?<=[_}}])({re.escape(values['ENVIRONMENT'])})(?![A-Za-z0-9])", "${ENVIRONMENT}", value)


def sanitize(value: Any, values: Mapping[str, str]) -> Any:
    if isinstance(value, dict):
        return {key: sanitize(item, values) for key, item in value.items()}
    if isinstance(value, list):
        return [sanitize(item, values) for item in value]
    if isinstance(value, str):
        return sanitize_string(value, values)
    return value


def export_templates(iam: Any, names: Names, values: Mapping[str, str], output: Path) -> list[Path]:
    """Write one template per service from the live default versions, each read with the checked reader; a missing policy stops the export. The
    files are written to a temporary folder beside the targets and then renamed, so a failed read or write leaves every target as it was. Read-only against
    IAM."""
    existing = local_policies(iam, names)
    templates = {}
    for service in sorted(service for services in GROUP_SERVICES.values() for service in services):
        name = names.policy(service)
        if name not in existing:
            raise RuntimeError(f"IAM holds no customer-managed policy named {name}")
        target = output / f"{TEMPLATE_PREFIX}{service}_policy.json"
        templates[target] = json.dumps(sanitize(checked_policy(iam, existing[name])[1], values), indent=2) + "\n"
    for target in templates:
        if target.is_symlink() or (target.exists() and not target.is_file()):
            raise RuntimeError(f"{target.name} exists in the output directory and is not a regular file; nothing was written")
    with tempfile.TemporaryDirectory(prefix=".export_", dir=output) as folder:
        for target, text in templates.items():
            (Path(folder) / target.name).write_text(text, encoding="utf-8")
        for target in templates:
            (Path(folder) / target.name).replace(target)
    return list(templates)


def connect(session_factory: SessionFactory, admin_profile: str, region: str, account: str, names: Names) -> tuple[Any, Any]:
    """The administrator's IAM client and session, after checking the profile is in the configured account and is not the project user."""
    session = session_factory(profile_name=admin_profile, region_name=region)
    identity = session.client("sts").get_caller_identity()
    if identity["Account"] != account:
        raise RuntimeError("the administrator profile is in another account than .env names; no policy was read or changed")
    if identity["Arn"].endswith(f":user/{names.user}"):
        raise RuntimeError("the administrator profile authenticates as the project user; use the administrator profile")
    return session.client("iam"), session


def refuse_existing_key(session: Any, names: Names) -> None:
    """Refuse the run before the data key unless the key service answers that the alias of the project's key does not exist. A live account without a ``kms``
    policy can hold the key, so the policies prove nothing about it. Every other answer is a refusal too, one about missing rights included."""
    try:
        session.client("kms").describe_key(KeyId=f"alias/{names.project}_data_{names.environment}")
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") == "NotFoundException":
            return
    except BotoCoreError:
        pass
    else:
        raise PolicyRenderError("the data key exists, so --before-data-key is over: pass --data-key-arn from the storage output. No policy was changed.")
    raise PolicyRenderError(
        "the key service did not answer that the data key does not exist, so --before-data-key cannot be used. The administrator profile needs "
        "kms:DescribeKey. No policy was changed."
    )


def final_snapshot(iam: Any, names: Names, expected: State) -> tuple[State | None, list[str]]:
    """The snapshot after the last write and what differs from the state the writes made; a failed read is a difference."""
    try:
        final = read_state(iam, names)
    except READ_FAILURES as error:
        return None, [f"the read after the writes failed: {error_text(error)}"]
    return final, changes(expected, final)


def report_results(results: list[StepResult], confirmed: bool) -> None:
    """Print each step. Steps that ran or stayed unchanged are reported as such only when the final snapshot confirms them."""
    for result in results:
        status, detail = result.status, result.detail
        if not confirmed and status in ("applied", "unchanged"):
            status, detail = ("written" if status == "applied" else "unchecked"), f"{detail}; the final read does not confirm it"
        sys.stdout.write(f"{status.upper():9} {result.step.text()}: {detail}\n")


def confirm_word(project: str) -> str:
    """The word that ``apply`` needs for ``project``."""
    return project_names.confirmation(project, "policies")


def run(arguments: argparse.Namespace, environment: Mapping[str, str], session_factory: SessionFactory = boto3.Session) -> int:
    """Plan, apply or export. The confirmation word and the form of the digest are checked before any AWS client exists."""
    storage, iam_inputs = load_configuration(arguments.env_file)
    # The grants name the secrets that .env names (load_configuration validates them), as render_policy does: the plan digest and the applied policies follow.
    secret_overrides = {name: iam_inputs[name] for name in SECRET_NAME_SETTINGS.values() if name in iam_inputs}
    if arguments.admin_profile == storage["aws_profile"] or not arguments.admin_profile.strip():
        raise ConfigurationError("Pass an administrator profile that is not the project profile.")
    if arguments.action == "apply" and environment.get(CONFIRMATION_VARIABLE) != confirm_word(storage["project_name"]):
        raise ConfigurationError(f"Set {CONFIRMATION_VARIABLE}={confirm_word(storage['project_name'])} to apply; nothing was read or changed.")
    if arguments.action == "apply" and not DIGEST_PATTERN.fullmatch(arguments.digest or ""):
        raise ConfigurationError("Pass --digest with the 64-character digest that the reviewed plan printed; nothing was read or changed.")
    names = Names(storage["project_name"], storage["environment"])
    before_data_key = arguments.action != "export" and arguments.before_data_key
    if before_data_key and arguments.data_key_arn is not None:
        raise PolicyRenderError("--before-data-key is for the time before the data key exists and takes no --data-key-arn. No policy was changed.")
    if arguments.data_key_arn is None and not before_data_key:
        raise PolicyRenderError("The kms policy needs --data-key-arn from the storage output data_key_arn. No policy was changed.")
    values = placeholder_values(storage)
    if not before_data_key:
        values["DATA_KEY_ARN"] = project_data_key(json.dumps(arguments.data_key_arn), storage)
    if arguments.action == "export":
        iam, _ = connect(session_factory, arguments.admin_profile, storage["aws_region"], storage["expected_account_id"], names)
        arguments.output_directory.mkdir(parents=True, exist_ok=True)
        for path in export_templates(iam, names, values, arguments.output_directory):
            sys.stdout.write(f"Exported {path.name}\n")
        return 0
    templates = {template_service(path.stem) for path in POLICIES_DIRECTORY.glob(f"{TEMPLATE_PREFIX}*_policy.json")}
    services = templates - {KEY_SERVICE} if before_data_key else None
    rendered = load_documents(values, services, POLICIES_DIRECTORY, overrides=secret_overrides)
    selected = set(arguments.policies) if arguments.policies else None
    if selected and selected - rendered.keys():
        raise PolicyRenderError(f"unknown policy templates: {', '.join(sorted(selected - rendered.keys()))}")
    documents = {names.policy(service): document for service, document in rendered.items()}
    for service in rendered:
        group_of(names, service)
    iam, session = connect(session_factory, arguments.admin_profile, storage["aws_region"], storage["expected_account_id"], names)
    if before_data_key:
        refuse_existing_key(session, names)
    plan = make_plan(iam, names, documents, selected, start_documents(names, placeholder_values(storage)), values.get("DATA_KEY_ARN"))
    for note in user_other_grants(names, plan.state):
        sys.stdout.write(f"NOTE {note}\n")
    for step in plan.steps:
        sys.stdout.write(step.text() + "\n")
    changes_planned = [step for step in plan.steps if step.kind != "keep_policy"]
    sys.stdout.write(f"Summary: {len(changes_planned)} change(s), {len(plan.steps) - len(changes_planned)} unchanged.\n")
    digest = plan_digest(plan.steps, documents, plan.state, plan.selected)
    sys.stdout.write(f"Plan digest: {digest}\n")
    if arguments.action == "plan":
        return 0
    if digest != arguments.digest:
        raise RuntimeError(
            f"the reviewed digest {arguments.digest} does not match this plan's digest {digest}: the templates or the live policies changed since the "
            "reviewed plan, and nothing was changed. Run plan again, review it and apply with its digest."
        )
    results, expected = apply_steps(iam, names, documents, plan)
    final, differences = final_snapshot(iam, names, expected)
    failures = [result for result in results if result.status in FAILURE_STATUSES]
    ended = end_problems(names, plan, final) if final is not None and not failures else []
    report_results(results, final is not None and not differences and not ended)
    if failures:
        sys.stderr.write(f"{len(failures)} step(s) failed, were skipped, were refused or did not run; run apply again after fixing the cause.\n")
        return 1
    if differences or ended:
        sys.stderr.write("the end state is not as planned after the apply; run plan again and review it:\n  - " + "\n  - ".join(differences + ended) + "\n")
        return 1
    sys.stdout.write(f"Applied {sum(result.status == 'applied' for result in results)} step(s).\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    profile = argparse.ArgumentParser(add_help=False)
    profile.add_argument("--admin-profile", required=True, help="The administrator AWS profile; it is never read from .env.")
    profile.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    profile.add_argument("--data-key-arn", help="The project key ARN from the storage output data_key_arn for the kms policy.")
    common = argparse.ArgumentParser(add_help=False, parents=[profile])
    common.add_argument(
        "--policy",
        action="append",
        dest="policies",
        help="Apply the full plan only if every change belongs to this service, for example sns; otherwise refuse and name the others. Repeat as needed.",
    )
    common.add_argument(
        "--before-data-key",
        action="store_true",
        help="The first run in a new account, before the data key exists. It leaves out the kms policy and applies every other one. Refused with "
        "--data-key-arn, with a live kms policy that names a key and unless the key service answers that the project's key alias does not exist.",
    )
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("plan", parents=[common], help="Print the steps and their digest; changes nothing.").set_defaults(digest=None)
    apply = commands.add_parser("apply", parents=[common], help="Plan again and run the steps if the digest matches the reviewed plan.")
    apply.add_argument("--digest", required=True, help="The digest that the reviewed plan printed; apply changes nothing unless the new plan has it.")
    export = commands.add_parser("export", parents=[profile], help="Write the live policies as templates with placeholders; read-only.")
    export.add_argument("--output-directory", type=Path, default=POLICIES_DIRECTORY, help="Where to write the templates; use a scratch directory to compare.")
    export.set_defaults(policies=None, digest=None)
    return parser


def main() -> None:
    parser = build_parser()
    arguments = parser.parse_args()
    try:
        raise SystemExit(run(arguments, os.environ, boto3.Session))
    except ScopedRefusal as error:
        sys.stderr.write(f"{parser.prog}: error: {error_text(error)}\n")
        raise SystemExit(SCOPED_REFUSAL_EXIT) from None
    except (ConfigurationError, PolicyRenderError, RuntimeError, BotoCoreError, ClientError, OSError) as error:
        parser.error(error_text(error))


if __name__ == "__main__":
    main()
