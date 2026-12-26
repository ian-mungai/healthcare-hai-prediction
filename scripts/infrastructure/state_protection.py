"""The state administrator the owner approved for the storage stack, kept so that every later storage plan and apply carries it.

The storage stack turns the state prefix of the project bucket on with two inputs, ``terraform_state_enabled`` and ``terraform_state_admin_principals``.
A storage plan rendered without them removes the bucket's state statements and lifecycle rules, so the wrapper (``scripts/infrastructure/terraform.sh``)
reads the approved administrator from ``plans/state_migration/state_protection.json`` (ignored, owner only) and passes it to the renderer on every storage
render. The record holds the administrator, a digest of the bucket and the account it was approved for (taken from ``.env``) and a status. Run from the
repository root:

    .venv/bin/python -m scripts.infrastructure.state_protection resolve [--state-admin role/NAME] [--live] [--disable]
    .venv/bin/python -m scripts.infrastructure.state_protection remember --state-admin role/NAME
    .venv/bin/python -m scripts.infrastructure.state_protection verify --state-admin role/NAME

``resolve`` prints the administrator the render must carry (empty when none was approved and none was given). It refuses a different administrator than
the approved one and a record that belongs to another bucket or account. With ``--live`` it also reads the live bucket policy: when the bucket already
holds the state statements and no verified record is on hand (a checkout without the record, or a record whose apply failed), a render without the
administrator would remove them, so it refuses; a policy that cannot be read refuses too. ``--disable`` skips the record and the live read, which is the
explicit way to turn the protection off on purpose (the wrapper's ``--disable-state-protection``). ``remember`` keeps the administrator as ``pending``
before the apply; a pending record is no approval. ``verify`` runs after the apply exited 0: it reads the live bucket policy and the lifecycle rules back,
and only when the policy is exactly the one of ``infra/main.tf`` for that administrator (every resource, action and principal set, no other statement) and both
state lifecycle rules are whole as ``infra/main.tf`` writes them does it mark the record ``verified``. To turn the protection off on purpose, apply with
``--disable-state-protection`` as its own owner step, then remove the record by hand. Exit code 0 is done, 2 is a refusal (the reason is on stderr).

This module also owns the canonical form of that protection, which ``scripts.infrastructure.state_migration`` uses too. ``normal_policy`` and ``normal_rule``
map each form that the AWS documentation gives for the same policy or rule to one value (their docstrings cite the page of every mapping) and map nothing
else. ``expected_policy`` and ``expected_state_rules`` are the one definition of what ``infra/main.tf`` writes, and ``check_policy`` and ``check_lifecycle`` are
the one comparison with it, of a saved plan's update, a saved plan's unchanged resource and a live bucket alike.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from scripts.infrastructure.aws_answers import MalformedAnswer, mapping, member, members, refusal_code
from scripts.infrastructure.render_project_config import OWNER_PRINCIPAL_RULE, ConfigurationError, load_configuration, owner_principal

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD = Path("plans/state_migration/state_protection.json")
STATE_SIDS = ("ProjectUserUsesItsStateKeys", "ProjectUserHoldsItsStateLocks", "DenyStatePrefixToEveryoneElse", "DenyIamStateToProjectIdentities")
LIFECYCLE_RULE = "expire_replaced_state_versions"
SAVED_PLANS_RULE = "expire_saved_plans"
STATE_PREFIX = "terraform_state"
STATE_STACKS = ("storage", "iam", "platform", "services", "jobs", "alerts")
STATE_RULE_PREFIX = f"{STATE_PREFIX}/"
STATE_RULE_DAYS = 90
SAVED_PLANS_PREFIX = "terraform_plans/"
SAVED_PLANS_DAYS = 7
SAVED_PLANS_REPLACED_DAYS = 1
OBJECT_STATEMENTS = STATE_SIDS[:2]
PREFIX_DENY = STATE_SIDS[2]
PENDING, VERIFIED = "pending", "verified"
NO_POLICY = ("NoSuchBucketPolicy", "NoSuchBucket")
CLIENT_CONFIG = Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=10, read_timeout=60)
LOOPBACK_CONFIG = Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=10, read_timeout=60, s3={"addressing_style": "path"})
ONE_REQUEST = Config(retries={"total_max_attempts": 1, "mode": "standard"})


# Groups of bucket policy statements, as JSON objects, that a policy may hold beside the ones of the state prefix.
Additions = tuple[tuple[dict[str, Any], ...], ...]


class Refused(Exception):
    """A refusal with a reason that is safe to print."""


@dataclass(frozen=True)
class Deployment:
    """The deployment the storage stack belongs to, from ``.env``: the profile that reads its bucket, the region, the bucket and the account."""

    profile: str
    region: str
    bucket: str
    account: str

    @property
    def digest(self) -> str:
        return deployment_digest(self.bucket, self.account)


def deployment_digest(bucket: str, account: str) -> str:
    """What binds a record to its deployment, without keeping the bucket name or the account ID in it."""
    return hashlib.sha256(f"{account}/{bucket}".encode()).hexdigest()


def load_deployment(root: Path) -> Deployment:
    try:
        storage, _ = load_configuration(root / ".env", None)
    except ConfigurationError as error:
        raise Refused(f"settings: {error}") from None
    return Deployment(storage["aws_profile"], storage["aws_region"], storage["data_bucket_name"], storage["expected_account_id"])


def load(path: Path, digest: str) -> tuple[str, str] | None:
    """The administrator and the status of the record, or None when no record exists. An unreadable, invalid or foreign record is a refusal."""
    if not path.is_file():
        return None
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        names, status, recorded = document["terraform_state_admin_principals"], document["status"], document["deployment"]
    except (OSError, ValueError, KeyError, TypeError):
        raise Refused(f"the approved state protection inputs cannot be read ({path}); repair or remove the record") from None
    if not isinstance(names, list) or len(names) != 1 or not owner_principal(names[0]) or status not in (PENDING, VERIFIED) or not isinstance(recorded, str):
        raise Refused(f"the approved state protection inputs are not valid ({path}): one role/NAME or user/NAME, a status and a deployment are expected")
    if recorded != digest:
        raise Refused(f"the approved state protection inputs belong to another bucket or account ({path}); repair or remove the record")
    return str(names[0]), str(status)


def read(path: Path, digest: str) -> str | None:
    """The approved administrator: that of a verified record. No record and a pending record (an apply that was not read back) give None."""
    found = load(path, digest)
    return found[0] if found is not None and found[1] == VERIFIED else None


def write(path: Path, principal: str, digest: str, status: str) -> None:
    """Keep the administrator, owner only. The write replaces the file in one step."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f".{path.name}.writing")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(json.dumps({"terraform_state_admin_principals": [principal], "deployment": digest, "status": status}, indent=2) + "\n")
    os.replace(temporary, path)


def s3_client(target: Deployment, once: bool = False) -> Any:
    """The S3 client of the project profile. With ``once`` it sends each request once, for a conditional write: a repeat could meet the object that a first
    request without an answer wrote, and its refusal would then read as nothing written."""
    session = boto3.Session(profile_name=target.profile, region_name=target.region)
    config = LOOPBACK_CONFIG if os.environ.get("AWS_ENDPOINT_URL_S3") else CLIENT_CONFIG
    return session.client("s3", config=config.merge(ONE_REQUEST) if once else config)


class Unmappable(Exception):
    """A part of a bucket policy or of a lifecycle rule that its normalizer cannot map exactly. The message names the element and never holds a value."""


POLICY_ELEMENTS = frozenset({"Version", "Id", "Statement"})
STATEMENT_ELEMENTS = frozenset({"Sid", "Effect", "Principal", "NotPrincipal", "Action", "NotAction", "Resource", "NotResource", "Condition"})
POLICY_VERSIONS = ("2008-10-17", "2012-10-17")
EFFECTS = ("Allow", "Deny")
PRINCIPAL_KINDS = frozenset({"AWS", "Federated", "Service", "CanonicalUser"})
ACCOUNT_ID = re.compile(r"[0-9]{12}")
EVERYONE = frozenset({("*", "*")})
SAME_OPERATOR = {"ArnEquals": "ArnLike", "ArnNotEquals": "ArnNotLike"}


@dataclass(frozen=True)
class Statement:
    """One policy statement in canonical form. ``principal``, ``action`` and ``resource`` each hold the element's name (so ``Action`` never equals
    ``NotAction``) and the set of its values; ``conditions`` holds one entry per operator and context key."""

    effect: str
    principal: tuple[str, frozenset[tuple[str, str]]]
    action: tuple[str, frozenset[str]]
    resource: tuple[str, frozenset[str]]
    conditions: frozenset[tuple[str, str, frozenset[str]]]


@dataclass(frozen=True)
class Policy:
    """A policy document in canonical form: its version, its Id when it has one and its statements by Sid."""

    version: str
    identifier: str | None
    statements: Mapping[str, Statement]


def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise Unmappable("an object holds the same key twice")
    return found


def one_of(statement: dict[str, Any], element: str) -> tuple[str, Any]:
    """The name and value of ``element`` or of its ``Not`` counterpart, exactly one of which a statement holds."""
    held = [name for name in (element, f"Not{element}") if name in statement]
    if len(held) != 1:
        raise Unmappable(f"a statement does not hold exactly one of {element} and Not{element}")
    return held[0], statement[held[0]]


def values_of(value: object, element: str) -> frozenset[str]:
    items = [value] if isinstance(value, str) else value
    if not isinstance(items, list) or not items or not all(isinstance(item, str) for item in items):
        raise Unmappable(f"{element} is not a string or an array of strings")
    return frozenset(items)


def principal_of(value: object) -> frozenset[tuple[str, str]]:
    if value == "*":
        return EVERYONE
    if not isinstance(value, dict) or not value or not set(value) <= PRINCIPAL_KINDS:
        raise Unmappable("Principal is neither * nor a map of the documented principal types")
    found = set()
    for kind, named in value.items():
        for name in values_of(named, "Principal"):
            found.add((kind, f"arn:aws:iam::{name}:root" if kind == "AWS" and ACCOUNT_ID.fullmatch(name) else name))
    return EVERYONE if found == {("AWS", "*")} else frozenset(found)


def unquoted(value: object) -> object:
    """A condition value with a JSON Boolean or integer written as the string it equals."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value) if isinstance(value, int) else value


def conditions_of(value: object) -> frozenset[tuple[str, str, frozenset[str]]]:
    if not isinstance(value, dict) or not value:
        raise Unmappable("Condition is not a map of condition operators")
    found: dict[tuple[str, str], frozenset[str]] = {}
    for operator, keys in value.items():
        if not isinstance(keys, dict) or not keys:
            raise Unmappable("a condition operator is not a map of context keys")
        for key, raw in keys.items():
            slot = (SAME_OPERATOR.get(str(operator), str(operator)), str(key).lower())
            if slot in found:
                raise Unmappable("Condition names the same operator and context key twice")
            found[slot] = values_of([unquoted(item) for item in raw] if isinstance(raw, list) else unquoted(raw), "Condition")
    return frozenset((operator, key, values) for (operator, key), values in found.items())


def statement_of(value: object) -> tuple[str, Statement]:
    if not isinstance(value, dict):
        raise Unmappable("a statement is not an object")
    if not set(value) <= STATEMENT_ELEMENTS:
        raise Unmappable("a statement holds an unknown element")
    sid, effect = value.get("Sid"), value.get("Effect")
    if not isinstance(sid, str):
        raise Unmappable("a statement has no Sid")
    if effect not in EFFECTS:
        raise Unmappable("Effect is neither Allow nor Deny")
    principal_name, principal = one_of(value, "Principal")
    action_name, action = one_of(value, "Action")
    resource_name, resource = one_of(value, "Resource")
    return sid, Statement(
        effect=str(effect),
        principal=(principal_name, principal_of(principal)),
        action=(action_name, frozenset(name.lower() for name in values_of(action, action_name))),
        resource=(resource_name, values_of(resource, resource_name)),
        conditions=conditions_of(value["Condition"]) if "Condition" in value else frozenset(),
    )


def normal_policy(text: str) -> Policy:
    """The canonical form of a policy document, from its JSON text as S3 answers it or as a Terraform plan holds it. Two texts give the same ``Policy`` only
    through the equivalences below, each from the IAM User Guide; anything else differs or raises ``Unmappable``.
    The pages named below are under https://docs.aws.amazon.com/IAM/latest/UserGuide.

    - Elements appear in any order and no element appears twice: reference_policies_grammar.html (Policy grammar notes).
    - ``Version`` is 2008-10-17 or 2012-10-17: reference_policies_elements_version.html. ``Id`` is optional and kept: reference_policies_elements_id.html.
    - ``Statement`` is one statement or an array of them: reference_policies_elements_statement.html. ``Sid`` is optional in IAM
      (reference_policies_elements_sid.html); ``infra/main.tf`` gives every statement its own, so statements are keyed by it, their order does not count and
      a statement without one or two with the same one are not mapped.
    - ``Effect`` is Allow or Deny, case sensitive: reference_policies_elements_effect.html.
    - ``Action`` and ``NotAction`` hold one value or an array, and the service prefix and the action name are case insensitive:
      reference_policies_elements_action.html, reference_policies_elements_notaction.html.
    - ``Resource`` and ``NotResource`` hold one ARN or an array of them, compared as written: reference_policies_elements_resource.html.
    - ``Principal``: ``"*"`` and ``{"AWS": "*"}`` are equivalent, a principal type holds one value or an array, and a 12-digit account ID equals the account's
      root ARN: reference_policies_elements_principal.html.
    - ``Condition``: context key names are not case-sensitive (reference_policies_elements_condition.html), the values of one key are a set in any order,
      evaluated as OR, or as NOR for a negated operator (reference_policies_condition-logic-multiple-context-keys-or-values.html), quotation marks are
      optional for numeric and Boolean values (reference_policies_grammar.html), and
      ``ArnEquals`` behaves identically to ``ArnLike`` as ``ArnNotEquals`` does to ``ArnNotLike`` (reference_policies_elements_condition_operators.html).
    """
    try:
        document = json.loads(text, object_pairs_hook=unique_keys)
    except (ValueError, TypeError):
        raise Unmappable("the policy is not a JSON document") from None
    if not isinstance(document, dict) or not set(document) <= POLICY_ELEMENTS:
        raise Unmappable("the policy is not an object of Version, Id and Statement")
    version, identifier, raw = document.get("Version"), document.get("Id"), document.get("Statement")
    if version not in POLICY_VERSIONS or (identifier is not None and not isinstance(identifier, str)):
        raise Unmappable("Version is not a documented policy version or Id is not a string")
    listed = [raw] if isinstance(raw, dict) else raw
    if not isinstance(listed, list):
        raise Unmappable("Statement is neither a statement nor an array of statements")
    statements: dict[str, Statement] = {}
    for item in listed:
        sid, statement = statement_of(item)
        if sid in statements:
            raise Unmappable("two statements share a Sid")
        statements[sid] = statement
    return Policy(str(version), identifier, statements)


def policy_text(s3: Any, bucket: str) -> str | None:
    """The bucket policy as S3 answers it, or None when the bucket has none. Any other failure to read it is a refusal."""
    try:
        return member(s3.get_bucket_policy(Bucket=bucket), "Policy", str)
    except MalformedAnswer:
        raise Refused("the live bucket policy was answered without its text, so the state protection cannot be checked") from None
    except Exception as error:
        if refusal_code(error) in NO_POLICY:
            return None
        raise Refused("the live bucket policy could not be read, so the state protection cannot be checked") from None


def bucket_found(target: Deployment) -> str | None:
    """None only when S3 answers the read of the bucket policy with 404 ``NoSuchBucket``: no account holds a bucket of that name. Else what S3 answered, in
    words that hold nothing of the answer but its status."""
    try:
        s3_client(target).get_bucket_policy(Bucket=target.bucket)
    except ClientError as error:
        code, status = error.response.get("Error", {}).get("Code"), error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if (code, status) == ("NoSuchBucket", 404):
            return None
        if code == "AccessDenied":
            return "S3 denied the project profile the bucket of .env (AccessDenied), so another account holds it or the profile may not read it"
        if code != "NoSuchBucketPolicy":
            return f"S3 answered for the bucket of .env with HTTP status {status if isinstance(status, int) else 'unknown'} and not that it does not exist"
    except Exception as error:
        return f"S3 gave no answer about the bucket of .env ({type(error).__name__})"
    return "S3 shows the bucket of .env"


def protected(target: Deployment) -> bool:
    """True when the live bucket policy holds any state statement of the storage stack. A policy that cannot be mapped is a refusal."""
    text = policy_text(s3_client(target), target.bucket)
    if text is None:
        return False
    try:
        return any(sid in normal_policy(text).statements for sid in STATE_SIDS)
    except Unmappable as problem:
        raise Refused(f"the live bucket policy cannot be mapped ({problem}), so the state protection cannot be checked") from None


def state_key(stack: str) -> str:
    return f"{STATE_PREFIX}/{stack}/terraform.tfstate"


def plan_role_of(user: str) -> str:
    """The Terraform plan role of the deployment whose project user is ``user``, named as ``state_ci_roles`` in ``infra/main.tf`` names it."""
    account, _, name = user.partition(":user/")
    project, _, environment = name.rpartition("_")
    return f"{account}:role/{project}_gh_terraform_plan_{environment}"


def expected_document(bucket: str, user: str, administrator: str) -> dict[str, Any]:
    """The one definition of the project bucket's policy with the state prefix on and no data key, as ``infra/main.tf`` writes it for the project user and the
    ARN of the administrator."""
    arn = f"arn:aws:s3:::{bucket}"
    plans = [f"{arn}/terraform_plans/*"]
    keys = [f"{arn}/{state_key(stack)}" for stack in STATE_STACKS]
    plan_role = plan_role_of(user)

    def allow(sid: str, actions: list[str], resources: list[str]) -> dict[str, Any]:
        return {"Sid": sid, "Effect": "Allow", "Principal": {"AWS": user}, "Action": actions, "Resource": resources}

    def deny(sid: str, actions: dict[str, Any], resources: list[str], operator: str, key: str, values: str | list[str]) -> dict[str, Any]:
        return {"Sid": sid, "Effect": "Deny", "Principal": "*", **actions, "Resource": resources, "Condition": {operator: {key: values}}}

    everything = {"Action": "s3:*"}
    writes = {"Action": ["s3:PutObject", "s3:PutObjectAcl", "s3:DeleteObject", "s3:DeleteObjectVersion"]}
    excepted = [user, plan_role, administrator]
    who = "aws:PrincipalArn"
    return {
        "Version": "2012-10-17",
        "Statement": [
            deny("DenyInsecureTransport", everything, [arn, f"{arn}/*"], "Bool", "aws:SecureTransport", "false"),
            allow("ProjectUserUsesItsStateKeys", ["s3:GetObject", "s3:PutObject"], keys),
            allow("ProjectUserHoldsItsStateLocks", ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], [f"{key}.tflock" for key in keys]),
            deny(PREFIX_DENY, everything, [f"{arn}/{STATE_PREFIX}/*"], "ArnNotLike", who, excepted),
            deny("DenyIamStateToProjectIdentities", everything, [f"{arn}/{STATE_PREFIX}/iam/*"], "ArnLike", who, [plan_role]),
            allow("ProjectUserReadsSavedPlans", ["s3:GetObject"], plans),
            deny("DenySavedPlansToEveryoneElse", everything, plans, "ArnNotLike", who, excepted),
            deny("DenySavedPlanWritesExceptThePlanRole", writes, plans, "ArnNotLike", who, [plan_role]),
            deny("DenyThePlanRoleAnythingButSavingPlans", {"NotAction": ["s3:PutObject"]}, plans, "ArnLike", who, [plan_role]),
        ],
    }


def expected_policy(bucket: str, user: str, administrator: str, additions: Additions = (), held: frozenset[str] = frozenset()) -> Policy:
    """``expected_document`` in canonical form, with each group of ``additions`` of which ``held``, the Sids of the policy under check, names a statement. A
    group is whole or absent, so a policy that holds a part of one differs."""
    document = expected_document(bucket, user, administrator)
    for group in additions:
        if any(statement["Sid"] in held for statement in group):
            document["Statement"] += group
    return normal_policy(json.dumps(document))


def invalid_policy(sid: str, reason: str) -> Refused:
    return Refused(f"bucket policy: state statements invalid ({sid}: {reason})")


def check_policy(text: str | None, bucket: str, stack: str, user: str, administrator: str, additions: Additions = ()) -> None:
    """The one comparator of the bucket policy, for plan approval (an update and a no-change entry), the read-back, a retry, the check before a state move and
    the sheet's final check. Refuse unless ``text`` (None for a bucket without a policy) maps to exactly ``expected_policy``: every resource, action and
    principal set, no other statement and nothing that cannot be mapped. ``administrator`` is the ARN of the approved administrator; it is never taken from
    the policy under check. ``additions`` are the statements of the data key and of the access logs that the policy may also hold, each group whole
    (``data_key_cutover.policy_additions``, from the recorded key and the approved reader)."""
    if text is None:
        raise Refused("bucket policy: state statements missing")
    try:
        found = normal_policy(text)
    except Unmappable as problem:
        raise invalid_policy("policy", f"it cannot be mapped exactly: {problem}") from None
    held = found.statements
    if any(sid not in held for sid in STATE_SIDS):
        raise Refused("bucket policy: state statements missing")
    for sid, suffix in zip(OBJECT_STATEMENTS, ("", ".tflock"), strict=True):
        if f"arn:aws:s3:::{bucket}/{state_key(stack)}{suffix}" not in held[sid].resource[1]:
            raise Refused("bucket policy: state statements missing (the state key of this stack is not allowed)")
    expected = expected_policy(bucket, user, administrator, additions, frozenset(held))
    for sid in [*expected.statements, *(sid for sid in held if sid not in expected.statements)]:
        if sid not in held:
            raise invalid_policy(sid, "the statement is missing")
        if sid not in expected.statements:
            raise invalid_policy(sid, "infra/main.tf writes no such statement")
        if held[sid] != expected.statements[sid]:
            raise invalid_policy(sid, "it differs from the statement of infra/main.tf")
    if found != expected:
        raise invalid_policy("policy", "it holds more than the statements and the policy version of infra/main.tf")


RULE_FIELDS = frozenset(
    {
        "ID",
        "Status",
        "Filter",
        "Prefix",
        "Expiration",
        "NoncurrentVersionExpiration",
        "Transitions",
        "NoncurrentVersionTransitions",
        "AbortIncompleteMultipartUpload",
    }
)
RULE_STATUSES = ("Enabled", "Disabled")
ANSWER_FIELDS = frozenset({"Rules", "TransitionDefaultMinimumObjectSize", "ResponseMetadata"})
SIZE_FIELDS = ("ObjectSizeGreaterThan", "ObjectSizeLessThan")


@dataclass(frozen=True)
class Scope:
    """The objects a lifecycle rule applies to: all predicates must hold. The empty prefix is every key."""

    prefix: str = ""
    tags: frozenset[tuple[str, str]] = frozenset()
    larger_than: int | None = None
    smaller_than: int | None = None


@dataclass(frozen=True)
class Rule:
    """One lifecycle rule in canonical form. An action the rule does not take is None, False or empty."""

    identifier: str | None
    status: str
    scope: Scope
    expire_days: int | None
    expire_date: str | None
    expire_delete_markers: bool
    noncurrent_days: int | None
    newer_versions: int | None
    transitions: frozenset[tuple[int | None, str | None, str]]
    noncurrent_transitions: frozenset[tuple[int, int | None, str]]
    abort_days: int | None


def fields_of(value: object, allowed: frozenset[str] | set[str], element: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise Unmappable(f"{element} is not an object")
    if not set(value) <= allowed:
        raise Unmappable(f"{element} holds an unknown field")
    return value


def text_of(value: object, element: str) -> str:
    if not isinstance(value, str):
        raise Unmappable(f"{element} is not a string")
    return value


def count_of(value: object, element: str, least: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < least:
        raise Unmappable(f"{element} is not an integer of at least {least}")
    return value


def date_of(value: object) -> str:
    """A lifecycle date, which S3 reads as midnight UTC, as its calendar day. boto3 answers a datetime and a Terraform plan holds the ISO 8601 text."""
    try:
        moment = value if isinstance(value, datetime) else datetime.fromisoformat(text_of(value, "Date"))
    except ValueError:
        raise Unmappable("Date is not an ISO 8601 timestamp") from None
    if moment.utcoffset() != timedelta(0) or moment.time() != time(0):
        raise Unmappable("Date is not midnight UTC")
    return moment.date().isoformat()


def tags_of(value: object) -> frozenset[tuple[str, str]]:
    if not isinstance(value, list) or not value:
        raise Unmappable("Tags is not a list of tags")
    found: dict[str, str] = {}
    for item in value:
        tag = fields_of(item, {"Key", "Value"}, "Tag")
        key = text_of(tag.get("Key"), "Tag.Key")
        if key in found:
            raise Unmappable("a filter names the same tag key twice")
        found[key] = text_of(tag.get("Value", ""), "Tag.Value")
    return frozenset(found.items())


def sizes_of(predicates: dict[str, Any]) -> tuple[int | None, int | None]:
    larger, smaller = (count_of(predicates[name], name, least=0) if name in predicates else None for name in SIZE_FIELDS)
    return larger, smaller


def scope_of(rule: dict[str, Any]) -> Scope:
    if ("Filter" in rule) == ("Prefix" in rule):
        raise Unmappable("the rule does not hold exactly one of Filter and Prefix")
    if "Prefix" in rule:
        return Scope(prefix=text_of(rule["Prefix"], "Prefix"))
    scope = fields_of(rule["Filter"], {"And", "Prefix", "Tag", *SIZE_FIELDS}, "Filter")
    if len(scope) > 1:
        raise Unmappable("Filter holds more than one predicate without And")
    if "And" in scope:
        combined = fields_of(scope["And"], {"Prefix", "Tags", *SIZE_FIELDS}, "Filter.And")
        tags = tags_of(combined["Tags"]) if "Tags" in combined else frozenset()
        if len(tags) + len(set(combined) - {"Tags"}) < 2:
            raise Unmappable("Filter.And holds fewer than two predicates")
        larger, smaller = sizes_of(combined)
        return Scope(text_of(combined.get("Prefix", ""), "Filter.And.Prefix"), tags, larger, smaller)
    larger, smaller = sizes_of(scope)
    return Scope(text_of(scope.get("Prefix", ""), "Filter.Prefix"), tags_of([scope["Tag"]]) if "Tag" in scope else frozenset(), larger, smaller)


def expiration_of(rule: dict[str, Any]) -> tuple[int | None, str | None, bool]:
    expiration = fields_of(rule.get("Expiration", {}), {"Days", "Date", "ExpiredObjectDeleteMarker"}, "Expiration")
    markers = expiration.get("ExpiredObjectDeleteMarker", False)
    if not isinstance(markers, bool):
        raise Unmappable("Expiration.ExpiredObjectDeleteMarker is not a Boolean")
    if sum(("Days" in expiration, "Date" in expiration, markers)) > 1:
        raise Unmappable("Expiration holds more than one of Days, Date and a true ExpiredObjectDeleteMarker")
    days = count_of(expiration["Days"], "Expiration.Days") if "Days" in expiration else None
    return days, date_of(expiration["Date"]) if "Date" in expiration else None, markers


def transition_of(value: object) -> tuple[int | None, str | None, str]:
    transition = fields_of(value, {"Days", "Date", "StorageClass"}, "Transition")
    if ("Days" in transition) == ("Date" in transition):
        raise Unmappable("Transition does not hold exactly one of Days and Date")
    days = count_of(transition["Days"], "Transition.Days", least=0) if "Days" in transition else None
    return days, date_of(transition["Date"]) if "Date" in transition else None, text_of(transition.get("StorageClass"), "Transition.StorageClass")


def noncurrent_transition_of(value: object) -> tuple[int, int | None, str]:
    transition = fields_of(value, {"NoncurrentDays", "NewerNoncurrentVersions", "StorageClass"}, "NoncurrentVersionTransition")
    newer = count_of(transition["NewerNoncurrentVersions"], "NewerNoncurrentVersions") if "NewerNoncurrentVersions" in transition else None
    days = count_of(transition.get("NoncurrentDays"), "NoncurrentVersionTransition.NoncurrentDays", least=0)
    return days, newer, text_of(transition.get("StorageClass"), "NoncurrentVersionTransition.StorageClass")


def normal_rule(value: object) -> Rule:
    """The canonical form of one lifecycle rule in the shape of the S3 API, as boto3 answers it. Two rules give the same ``Rule`` only through the equivalences
    below; anything else differs or raises ``Unmappable``. The API pages named below are under https://docs.aws.amazon.com/AmazonS3/latest/API and the S3 User
    Guide page is under https://docs.aws.amazon.com/AmazonS3/latest/userguide.

    - The deprecated rule-level ``Prefix`` equals ``Filter.Prefix``, and a rule holds one of ``Filter`` and ``Prefix``: API_LifecycleRule.html and the sample
      response of API_GetBucketLifecycleConfiguration.html.
    - ``Filter`` holds exactly one of ``Prefix``, ``Tag``, the two size bounds or ``And``, an empty ``Filter`` is every object (as is an empty prefix), and an
      absent one is allowed only beside ``Prefix``: API_LifecycleRuleFilter.html, API_LifecycleRule.html.
    - ``Filter.And`` is the conjunction of two or more predicates (a prefix, tags, size bounds): API_LifecycleRuleAndOperator.html, with the combinations in
      intro-lifecycle-filters.html of the S3 User Guide. Tags are a set with unique keys, and a tag without a ``Value`` matches the empty
      value: intro-lifecycle-filters.html.
    - ``ExpiredObjectDeleteMarker`` false takes no action, so it equals an absent flag, and true cannot stand beside ``Days`` or ``Date``; a ``Date`` is
      midnight UTC: API_LifecycleExpiration.html.
    - ``NoncurrentDays`` and ``NewerNoncurrentVersions``: API_NoncurrentVersionExpiration.html.
    - ``Transition`` holds one of ``Days`` and ``Date`` with a ``StorageClass``: API_Transition.html. ``NoncurrentVersionTransition`` holds ``NoncurrentDays``,
      ``StorageClass`` and an optional ``NewerNoncurrentVersions``: API_NoncurrentVersionTransition.html. ``AbortIncompleteMultipartUpload`` holds
      ``DaysAfterInitiation``: API_AbortIncompleteMultipartUpload.html.
    - ``Status`` is ``Enabled`` or ``Disabled`` as written, and ``ID`` is an optional string compared as written: API_LifecycleRule.html.
    """
    rule = fields_of(value, RULE_FIELDS, "the rule")
    status = rule.get("Status")
    if status not in RULE_STATUSES:
        raise Unmappable("Status is neither Enabled nor Disabled")
    days, date, markers = expiration_of(rule)
    noncurrent = fields_of(rule.get("NoncurrentVersionExpiration", {}), {"NoncurrentDays", "NewerNoncurrentVersions"}, "NoncurrentVersionExpiration")
    transitions, moved = rule.get("Transitions", []), rule.get("NoncurrentVersionTransitions", [])
    if not isinstance(transitions, list) or not isinstance(moved, list):
        raise Unmappable("the transitions are not lists")
    abort = None
    if "AbortIncompleteMultipartUpload" in rule:
        abort = fields_of(rule["AbortIncompleteMultipartUpload"], {"DaysAfterInitiation"}, "AbortIncompleteMultipartUpload").get("DaysAfterInitiation")
        abort = count_of(abort, "AbortIncompleteMultipartUpload.DaysAfterInitiation")
    return Rule(
        identifier=text_of(rule["ID"], "ID") if "ID" in rule else None,
        status=str(status),
        scope=scope_of(rule),
        expire_days=days,
        expire_date=date,
        expire_delete_markers=markers,
        noncurrent_days=count_of(noncurrent["NoncurrentDays"], "NoncurrentDays") if "NoncurrentDays" in noncurrent else None,
        newer_versions=count_of(noncurrent["NewerNoncurrentVersions"], "NewerNoncurrentVersions") if "NewerNoncurrentVersions" in noncurrent else None,
        transitions=frozenset(transition_of(item) for item in transitions),
        noncurrent_transitions=frozenset(noncurrent_transition_of(item) for item in moved),
        abort_days=abort,
    )


def block_of(value: object, element: str) -> dict[str, Any] | None:
    """The one block of a Terraform plan's block list, or None when the list is empty or absent."""
    if value is None or value == []:
        return None
    if not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], dict):
        raise Unmappable(f"{element} is not at most one block")
    return value[0]


def set_fields(block: dict[str, Any], names: Mapping[str, str], element: str) -> dict[str, Any]:
    """The fields of a Terraform plan block that are set (not null), under their S3 API names. A field with no entry in ``names`` is not mapped."""
    fields_of(block, set(names), element)
    return {names[key]: item for key, item in block.items() if item is not None}


def planned_filter(block: dict[str, Any]) -> dict[str, Any]:
    names = {"prefix": "Prefix", "object_size_greater_than": "ObjectSizeGreaterThan", "object_size_less_than": "ObjectSizeLessThan"}
    scope = set_fields({key: item for key, item in block.items() if key not in ("and", "tag")}, names, "filter")
    combined = block_of(block.get("and"), "filter.and")
    tag = block_of(block.get("tag"), "filter.tag")
    if scope.get("Prefix") == "":
        del scope["Prefix"]
    if tag is not None:
        scope["Tag"] = set_fields(tag, {"key": "Key", "value": "Value"}, "filter.tag")
    if combined is not None:
        inner = set_fields({key: item for key, item in combined.items() if key != "tags"}, names, "filter.and")
        tags = combined.get("tags") or {}
        if not isinstance(tags, dict):
            raise Unmappable("filter.and.tags is not a map")
        if tags:
            inner["Tags"] = [{"Key": key, "Value": item} for key, item in tags.items()]
        scope["And"] = inner
    return scope


def planned_rule(value: object) -> dict[str, Any]:
    """One rule of ``aws_s3_bucket_lifecycle_configuration`` as ``terraform show -json`` writes it, in the shape of the S3 API for ``normal_rule``: blocks are
    lists, and an unset attribute is null, an empty list, an empty rule-level ``prefix`` beside a filter block or zero days of an expiration. With no filter
    block the rule-level ``prefix``, empty or null included, is the legacy ``Prefix`` (an empty one is every object), and an empty ``and`` prefix stays a
    predicate of ``And``, as S3 answers both: API_LifecycleRule.html, intro-lifecycle-filters.html."""
    rule = fields_of(
        value,
        {
            "abort_incomplete_multipart_upload",
            "expiration",
            "filter",
            "id",
            "noncurrent_version_expiration",
            "noncurrent_version_transition",
            "prefix",
            "status",
            "transition",
        },
        "the rule",
    )
    answer: dict[str, Any] = {name: rule[key] for key, name in (("id", "ID"), ("status", "Status")) if rule.get(key) is not None}
    scope = block_of(rule.get("filter"), "filter")
    if scope is not None:
        answer["Filter"] = planned_filter(scope)
    if scope is None:
        answer["Prefix"] = "" if rule.get("prefix") is None else rule["prefix"]
    elif rule.get("prefix") not in (None, ""):
        answer["Prefix"] = rule["prefix"]
    expiration = block_of(rule.get("expiration"), "expiration")
    if expiration is not None:
        fields = set_fields(expiration, {"date": "Date", "days": "Days", "expired_object_delete_marker": "ExpiredObjectDeleteMarker"}, "expiration")
        if fields.get("Date") == "":
            del fields["Date"]
        if fields.get("Days") == 0 and fields["Days"] is not False:
            del fields["Days"]
        answer["Expiration"] = fields
    version_names = {"noncurrent_days": "NoncurrentDays", "newer_noncurrent_versions": "NewerNoncurrentVersions"}
    noncurrent = block_of(rule.get("noncurrent_version_expiration"), "noncurrent_version_expiration")
    if noncurrent is not None:
        answer["NoncurrentVersionExpiration"] = set_fields(noncurrent, version_names, "noncurrent_version_expiration")
    abort = block_of(rule.get("abort_incomplete_multipart_upload"), "abort_incomplete_multipart_upload")
    if abort is not None:
        answer["AbortIncompleteMultipartUpload"] = set_fields(abort, {"days_after_initiation": "DaysAfterInitiation"}, "abort_incomplete_multipart_upload")
    for key, name, names in (
        ("transition", "Transitions", {"date": "Date", "days": "Days", "storage_class": "StorageClass"}),
        ("noncurrent_version_transition", "NoncurrentVersionTransitions", {**version_names, "storage_class": "StorageClass"}),
    ):
        blocks = rule.get(key) or []
        if not isinstance(blocks, list) or not all(isinstance(block, dict) for block in blocks):
            raise Unmappable(f"{key} is not a list of blocks")
        mapped = [set_fields(block, names, key) for block in blocks]
        for fields in mapped:
            if fields.get("Date") == "":
                del fields["Date"]
            if "Date" in fields and fields.get("Days") == 0:
                del fields["Days"]
        if mapped:
            answer[name] = mapped
    return answer


def normal_rules(rules: object, planned: bool) -> list[Rule]:
    """The canonical form of lifecycle rules, from the rules that S3 answers or, with ``planned``, the rules of a Terraform plan. A rule that cannot be mapped
    exactly is a refusal that names the rule."""
    if not isinstance(rules, list):
        raise Refused("lifecycle: the rules cannot be read")
    found = []
    for rule in rules:
        try:
            found.append(normal_rule(planned_rule(rule) if planned else rule))
        except Unmappable as problem:
            held = rule.get("id" if planned else "ID") if isinstance(rule, dict) else None
            name = held if isinstance(held, str) else "?"
            if name in (LIFECYCLE_RULE, SAVED_PLANS_RULE):
                raise Refused(f"lifecycle: state rule {name} differs from the rule of infra/main.tf (it cannot be mapped exactly: {problem})") from None
            raise Refused(f"lifecycle: rule {name} cannot be mapped exactly, so it cannot be shown to leave the state alone ({problem})") from None
    return found


def expected_state_rules() -> dict[str, Rule]:
    """The one definition of the two lifecycle rules of the state switch, by ID, as ``infra/main.tf`` writes them, in canonical form."""

    def rule(name: str, prefix: str, expiration: dict[str, Any], replaced_days: int) -> Rule:
        return normal_rule(
            {
                "ID": name,
                "Status": "Enabled",
                "Filter": {"Prefix": prefix},
                "Expiration": expiration,
                "NoncurrentVersionExpiration": {"NoncurrentDays": replaced_days},
            }
        )

    return {
        LIFECYCLE_RULE: rule(LIFECYCLE_RULE, STATE_RULE_PREFIX, {"ExpiredObjectDeleteMarker": True}, STATE_RULE_DAYS),
        SAVED_PLANS_RULE: rule(SAVED_PLANS_RULE, SAVED_PLANS_PREFIX, {"Days": SAVED_PLANS_DAYS}, SAVED_PLANS_REPLACED_DAYS),
    }


def state_objects() -> list[str]:
    """The state key and the lock key of every stack: the objects that a rule expiring current objects must not reach."""
    return [name for stack in STATE_STACKS for name in (state_key(stack), f"{state_key(stack)}.tflock")]


def reaches_state(rule: Rule) -> bool:
    """True when the rule is enabled and its filter can match the state or lock object of any stack. Only a prefix that no key starts with proves that it
    cannot: a tag or a size bound does not."""
    return rule.status == "Enabled" and any(name.startswith(rule.scope.prefix) for name in state_objects())


def expires_state(rule: Rule) -> bool:
    """True when the rule can expire the current state or lock object of any stack."""
    return (rule.expire_days is not None or rule.expire_date is not None) and reaches_state(rule)


def cuts_state_history(rule: Rule) -> bool:
    """True when the rule can expire a replaced version of a state or lock object sooner than the state rule does: after fewer than ``STATE_RULE_DAYS`` days, or
    by a number of newer versions with no day count at all."""
    soon = rule.newer_versions is not None if rule.noncurrent_days is None else rule.noncurrent_days < STATE_RULE_DAYS
    return soon and reaches_state(rule)


def moves_state(rule: Rule) -> bool:
    """True when the rule can move a state or lock object, or a replaced version of one, to another storage class. Terraform cannot read an archived one."""
    return bool(rule.transitions or rule.noncurrent_transitions) and reaches_state(rule)


def check_lifecycle(rules: list[Rule]) -> None:
    """The one comparator of the lifecycle configuration, for planned and live rules alike (``normal_rules``). Refuse unless each rule of
    ``expected_state_rules`` is there once and equal to it, and no other rule can expire the state, cut the history of its replaced versions short or move the
    state or a replaced version of it to another storage class."""
    expected_rules = expected_state_rules()
    for name, expected in expected_rules.items():
        mine = [rule for rule in rules if rule.identifier == name]
        if not mine:
            raise Refused(f"lifecycle: state rule {name} is missing")
        if len(mine) > 1:
            raise Refused(f"lifecycle: state rule {name} appears more than once")
        if mine[0] != expected:
            raise Refused(f"lifecycle: state rule {name} differs from the rule of infra/main.tf")
    for rule in rules:
        if rule.identifier in expected_rules:
            continue
        if expires_state(rule):
            raise Refused(f"lifecycle: another rule can expire the current state or lock object of a stack ({rule.identifier or '?'})")
        if cuts_state_history(rule):
            raise Refused(f"lifecycle: another rule can expire replaced state or lock versions sooner than {STATE_RULE_DAYS} days ({rule.identifier or '?'})")
        if moves_state(rule):
            raise Refused(
                f"lifecycle: another rule can move state or lock objects or their replaced versions to another storage class ({rule.identifier or '?'})"
            )


def live_rules(s3: Any, bucket: str) -> list[Rule]:
    """The live lifecycle rules in canonical form. A failed read, and an answer or a rule that cannot be mapped exactly, are refusals."""
    try:
        answer = mapping(s3.get_bucket_lifecycle_configuration(Bucket=bucket))
        rules = members(answer, "Rules", dict)  # always sent: S3 answers an error for a bucket without rules
    except Exception:
        raise Refused("lifecycle: the state rules could not be read") from None
    if not set(answer) <= ANSWER_FIELDS:
        raise Refused("lifecycle: the answer of S3 holds an unknown field")
    return normal_rules(rules, planned=False)


def policy_back(target: Deployment, principal: str, root: Path) -> None:
    """Refuse unless the live bucket policy is the policy of ``infra/main.tf`` for the administrator ``principal`` and the recorded stage of the data key
    cutover."""
    from scripts.infrastructure.data_key_cutover import policy_additions

    account = f"arn:aws:iam::{target.account}"
    text = policy_text(s3_client(target), target.bucket)
    additions = policy_additions(root, target, text) if text is not None else ()
    check_policy(text, target.bucket, "storage", f"{account}:user/{target.profile}", f"{account}:{principal}", additions)


def lifecycle_back(target: Deployment) -> None:
    """Refuse unless the live lifecycle rules pass the same comparator as plan approval and the sheet's final check."""
    check_lifecycle(live_rules(s3_client(target), target.bucket))


def read_back(target: Deployment, principal: str, root: Path) -> None:
    """Refuse unless the live policy is exactly the one of ``infra/main.tf`` for the administrator and the live lifecycle rules pass their comparator."""
    policy_back(target, principal, root)
    lifecycle_back(target)


def resolve(root: Path, given: str | None, live: bool = False, disable: bool = False) -> str:
    """The administrator a storage render must carry: the approved one, or the given one when none is approved yet. With ``live`` a render without one is
    refused when the live bucket already holds the protection, unless ``disable`` asks for it to go."""
    if given is not None and not owner_principal(given):
        raise Refused(f"--state-admin takes {OWNER_PRINCIPAL_RULE}")
    if disable:
        if given is not None:
            raise Refused("--disable-state-protection cannot be combined with --state-admin")
        return ""
    path = root / RECORD
    target = load_deployment(root) if live or path.is_file() else None
    approved = read(path, target.digest) if target is not None else None
    if approved is not None and given is not None and given != approved:
        raise Refused("--state-admin differs from the approved state administrator on record; the state protection is not changed here")
    chosen = given or approved or ""
    if not chosen and live and target is not None and protected(target):
        raise Refused(
            "the live bucket already holds the state protection and no verified state administrator is on record here, so this plan or apply would remove it. "
            "Plan with --state-admin role/NAME, or pass --disable-state-protection to remove the protection on purpose"
        )
    return chosen


def remember(root: Path, given: str) -> None:
    """Keep the administrator as pending before the apply. A verified record of the same administrator stays verified; a pending one is no approval."""
    chosen = resolve(root, given)
    target = load_deployment(root)
    found = load(root / RECORD, target.digest)
    if found is not None and found == (chosen, VERIFIED):
        return
    write(root / RECORD, chosen, target.digest, PENDING)


def verify(root: Path, given: str) -> None:
    """After an apply that exited 0: mark the record verified only when the live bucket carries the protection for the administrator."""
    if not owner_principal(given):
        raise Refused(f"--state-admin takes {OWNER_PRINCIPAL_RULE}")
    target = load_deployment(root)
    found = load(root / RECORD, target.digest)
    if found is None or found[0] != given:
        raise Refused("no state protection record of this administrator was kept before the apply")
    read_back(target, given, root)
    write(root / RECORD, given, target.digest, VERIFIED)


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("resolve", "remember", "verify"))
    parser.add_argument("--state-admin")
    parser.add_argument("--live", action="store_true", help="resolve: also read the live bucket policy and refuse a render that would remove the protection.")
    parser.add_argument("--disable", action="store_true", help="resolve: the owner turns the protection off on purpose.")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="The repository root (the E2E uses a synthetic one).")
    parsed = parser.parse_args(arguments)
    try:
        if parsed.command in ("remember", "verify"):
            if parsed.state_admin is None:
                raise Refused(f"{parsed.command} needs --state-admin")
            (remember if parsed.command == "remember" else verify)(parsed.root, parsed.state_admin)
        else:
            sys.stdout.write(f"{resolve(parsed.root, parsed.state_admin, parsed.live, parsed.disable)}\n")
    except Refused as refusal:
        sys.stderr.write(f"state protection: {refusal}\n")
        return 2
    return 0


if __name__ == "__main__":
    # ``python -m`` loads this file as ``__main__`` and other modules import it by its package name, with exception classes of its own. Run the package copy,
    # so that every module shares one set of classes.
    from scripts.infrastructure.state_protection import main as packaged_main

    raise SystemExit(packaged_main(sys.argv[1:]))
