"""The recorded stage of the data key cutover, and the checks of the steps that depend on it.

The cutover (``docs/terraform_state_migration.md``, data key cutover) keeps every write working only in its order, and no plan variable, environment variable or
cached backend says how far it got. The stage is therefore recorded in the project bucket, which holds the state it protects (``RECORD_KEY``, under the
``audit/`` prefix that the project user may already read and write), with the key and a digest of the bucket and the account of ``.env``.
``plans/state_migration/data_key_cutover.json`` (ignored, owner only) is a cache of that object: every read comes from the bucket and refreshes it. A bucket
that cannot be read refuses, and so does a cache without the bucket's record. The stages, in order:

- ``pre-key``: recorded after the storage state read back with no data key. A migrated backend is initialized and a state is copied with no key, and the
  administrator may create the key.
- ``key``: the administrator created the key and the project profile read it back. A backend is initialized only with the recorded key, the access logging
  migration may run (``access_logging.py``) and the one key policy update that names the project roles may be reviewed and applied (``review-key-policy``).
- ``roles-named``: the live key policy names the reader and writer roles. A storage apply may turn on the write denies of the recorded key. Nothing is
  recorded about the writers: a writer that names no key is refused by S3 once the denies are on, and the attended run after that step proves each of them
  (the guide gives the run and the rollback).

- ``services-named``: the live policy also names the service roles, Auto Scaling, Logs and Budgets. Service selection may begin.
- ``parameters-named``: the live policy also names the roles that read or write a secret of Parameter Store. The stored secrets may move to the key
  (``secret_metadata_apply.py``).

With no record, no migrated backend is initialized and no state is copied. Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.data_key_cutover record pre-key|key|roles-named|services-named|parameters-named
    .venv/bin/python -m scripts.infrastructure.data_key_cutover check-apply [--stack storage|jobs|services] [--access-logging role/NAME] PLAN
    .venv/bin/python -m scripts.infrastructure.data_key_cutover check-key-plan --admin-profile ADMIN PLAN
    .venv/bin/python -m scripts.infrastructure.data_key_cutover apply-key --admin-profile ADMIN PLAN
    .venv/bin/python -m scripts.infrastructure.data_key_cutover check-key-policy-plan PLAN
    .venv/bin/python -m scripts.infrastructure.data_key_cutover apply-key-policy PLAN

``record key`` takes the key from the storage output ``data_key_arn`` and records it only after the project profile read the key back (``DescribeKey`` and
``GetKeyPolicy``). Either named stage follows a recorded key and records only when the live key policy and the key policy of the storage state are each the
key policy that this checkout renders for the requested stage, whole, and the IAM state holds the roles that it names (``iam_role_sets``: its output
``data_key_roles`` lists bucket access and ``data_key_service_roles`` lists service and parameter access, compared for the kinds that the stage names).
A stage never goes back and a recorded key is never replaced.

Every key policy that the checks admit is the one that the checkout running this guard renders (``scripts/infrastructure/data_key_policy.py``) from its key
policy table (``infra/kms_key_policy.json``), its project role table (``infra/kms_key_roles.json``, the lakehouse reader and writer and the committed
delivery switches included) and the deployment: the account, region, project, environment and project user of ``.env`` and the approved state
administrator. The rendering takes no value from the saved plan, the state or the live key policy that it is compared with, so any other key policy is
refused, whatever input made it. No check reads a Terraform file.

``check-apply`` runs inside the wrapper (``scripts/infrastructure/terraform.sh``), which first renders the inputs, verifies the identity and compares the saved
plan's variables. It judges every saved plan of a storage apply by its content, whatever options the apply was given (``classify``):

- a plan that creates or moves the data key, or changes any of it, its key policy included, is refused: the key and its key policy each have their own entry
  point;
- a plan that removes a lifecycle rule of a retention option is refused with the name of the option, because the plan was made without it;
- a plan that changes the access logging needs the reader and passes the guard of the logging migration;
- a plan that turns the write denies on needs at least the stage ``roles-named``, names the recorded key and adds exactly the two denies to a policy that holds
  neither: any other change of a resource, an output or the policy is refused.

With ``--stack jobs`` or ``--stack services`` it judges the apply of a stack whose tasks write the bucket: a plan that carries the data key needs at least the
stage ``roles-named`` and the recorded key, because KMS refuses every write of a role that the key policy does not name. The platform stack takes the key only
for a selected service, and its render needs at least the stage ``services-named`` for that (``render_project_config.require_service_key``).

``check-key-plan`` and ``apply-key`` (the wrapper's ``review-key`` and ``apply-key``, with ``--admin-profile``) run every check themselves, so a direct call
skips none: the deployment of ``.env``, a verified state administrator on record and the identity of the administrator profile (it must sign in as that
administrator), the saved plan's variables (the write denies off, the roles left out of the key policy, the administrator profile and the approved principals),
no Terraform argument from the environment, and the whole plan. The planned key policy is the one that this checkout renders for the stage key, whole
(``expected_policy``): it names only the account root, the project user and the administrator, and the administrator, the project user and every project role
are separate identities (the project role table, every delivery role included, whatever its switch, and the lakehouse reader and writer). The plan is the first
create of the key and its alias as ``infra/kms.tf`` writes them, or the recovery of a create that stopped: the existing key, changed only in its rotation
settings, and the create of its alias. The owner reads the key policy before the apply: ``check-key-plan`` prints the key policy of the plan that it inspected
and then records the SHA-256 of the file. ``apply-key`` applies only the bytes with that SHA-256.

``check-key-policy-plan`` and ``apply-key-policy`` (the wrapper's ``review-key-policy`` and ``apply-key-policy``, data key cutover step 3.1) are built the same
way for the one key policy update that names the project roles, signed by the project profile: a plan of the key only (``-target=aws_kms_key.data``), so a
pending access logging migration stays out of it and each guard admits only its own change. They check for a recorded stage from ``key`` on and before the
newest, the deployment and the identity of the project profile, the saved plan's variables (the write denies off, the roles named, no administrator profile
and the approved principals), no Terraform argument from the environment, and the whole plan: an in-place update of the recorded key (its ARN and key ID)
that changes only its key policy from the key policy that this checkout renders for the recorded stage to the one that it renders for the newest stage, each
whole, and an IAM state that holds the roles that it names. The plan holds the subject prefix that GitHub gives for the repository of ``.env``, asked again by
both commands. The review prints the key policy and records the SHA-256 of the file
(``plans/state_migration/data_key_policy_plan.json``); the apply applies only those bytes. Exit code 0 is done, 2 is a refusal (the reason is on stderr), 1 is a
failed apply.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config

from scripts import data_key
from scripts.command_flags import Once
from scripts.infrastructure import data_key_policy
from scripts.infrastructure.aws_answers import body_bytes, mapping, member, refusal_code, refused
from scripts.infrastructure.policy_form import PolicyFormError, PolicyStatement, parse_policy
from scripts.infrastructure.render_project_config import (
    CREDENTIAL_VARIABLES,
    GITHUB_SUBJECT_INPUT,
    ConfigurationError,
    github_subject_input,
    load_configuration,
    principal_inputs,
    storage_before_data_key,
    storage_data_key_arn,
    unique_pairs,
    verify_plan_resources,
    verify_plan_variables,
    verify_project_identity,
)
from scripts.infrastructure.state_protection import LOOPBACK_CONFIG, Additions, Deployment, Refused, Unmappable, load_deployment, normal_policy, s3_client
from scripts.infrastructure.state_protection import resolve as resolve_state_administrator
from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD = Path("plans/state_migration/data_key_cutover.json")
RECORD_KEY = "audit/terraform_state/data_key_cutover.json"
PRE_KEY, KEY, ROLES_NAMED = "pre-key", "key", "roles-named"
SERVICES_NAMED = data_key_policy.SERVICES_NAMED
STAGES = (PRE_KEY, *data_key_policy.STAGES)
# The stages from which the key exists: a backend names it and the access logging migration may run.
KEYED = data_key_policy.STAGES
NAMED = KEYED[1:]
# The stages at which the key policy names the services, so a stack may select one.
SERVING = KEYED[KEYED.index(SERVICES_NAMED) :]
FIELDS = frozenset({"data_key_arn", "deployment", "stage"})
POLICY = "aws_s3_bucket_policy.tls"
LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
REQUIREMENT = "data_key_writes_required"
# The inputs of the administrator's first key apply: no project role in the key policy, and the administrator profile signs it.
ROLES_NAMED_INPUT, KEY_ADMIN_INPUT = "data_key_roles_named", "key_admin_profile"
# Design 4: the guard admits a key policy only when it equals, whole, the one key policy of its stage that this checkout renders from the key policy table
# and the project role table (scripts/infrastructure/data_key_policy.py). Every other key policy is refused with this text.
RENDERED = "not the key policy that this checkout renders"
# The two statements of infra/main.tf that deny a write without the data key, and the condition key of the one that names the key.
KEY_DENY = "DenyWritesThatNameNoDataKey"
WRITE_DENIES = ("DenyWritesThatNameNoAwsKmsEncryption", KEY_DENY)
ENCRYPTION_CONDITION = "s3:x-amz-server-side-encryption"
KEY_CONDITION = "s3:x-amz-server-side-encryption-aws-kms-key-id"
LOGS_PREFIX = "data_bucket_logs/"
# The parts of infra/logging.tf and infra/main.tf that exist only while the access logging is on, and the resources of the old separate logging bucket.
LOG_STATEMENTS = ("AllowLogDeliveryFromTheProjectBucket", "DenyLogReadsToEveryoneElse")
# The statement of infra/logging.tf that closes the log prefix to other writers from the moment the key exists.
LOG_DENY = "DenyLogPrefixWritesExceptLogDelivery"
LOG_RULE_IDS = ("expire_access_logs", "clear_access_log_delete_markers")
# The lifecycle rules of infra/main.tf that exist only while a retention option of the wrapper is given, each with its option.
RETENTION_RULES = {
    "expire_athena_results": "--athena-retention",
    "expire_replaced_mlflow_versions": "--mlflow-retention",
    "expire_prometheus_blocks": "--prometheus-history-retention",
    "clear_prometheus_delete_markers": "--prometheus-history-retention",
}
OLD_LOGGING_RESOURCE = re.compile(r"aws_s3_bucket(_[a-z_]+)?\.logs(\[0\])?")
KEY_RESOURCE, ALIAS_RESOURCE = "aws_kms_key.data", "aws_kms_alias.data"
# The one instance of each in a saved plan (infra/kms.tf, count), with the actions a key plan may hold for it.
KEY_ADDRESS, ALIAS_ADDRESS = f"{KEY_RESOURCE}[0]", f"{ALIAS_RESOURCE}[0]"
KEY_PLAN_ACTIONS = {KEY_ADDRESS: (["create"], ["update"], ["no-op"]), ALIAS_ADDRESS: (["create"],)}
KEY_OUTPUT, ALIAS_OUTPUT = "data_key_arn", "data_key_alias"
# What AWS fills in on a create, and the only fields that the recovery of a stopped create may change: KMS takes every other field in the create call itself.
KEY_COMPUTED = ("arn", "id", "key_id")
ALIAS_COMPUTED = ("arn", "id", "name_prefix", "target_key_arn")
RECOVERED_FIELDS = frozenset({"enable_key_rotation", "rotation_period_in_days"})
UNCHANGED = (["no-op"], ["read"])
# The classes of a saved storage plan.
LOGGING_CLASS, KEY_CLASS, KEY_POLICY_CLASS, ENFORCEMENT_CLASS, OTHER_CLASS = "logging migration", "key creation", "key policy update", "enforcement", "other"
PLAN_RECORD = Path("plans/state_migration/data_key_plan.json")
KEY_POLICY_PLAN_RECORD = Path("plans/state_migration/data_key_policy_plan.json")
APPLY_COPY = Path("plans/state_migration/.data_key_plan_bytes.tfplan")
APPLY_SECONDS = 1800


@dataclass(frozen=True)
class Record:
    """A cutover record that passed ``parse``: its stage and the ARN of the data key (empty at the stage ``pre-key``)."""

    stage: str
    data_key_arn: str


def encoded(held: Record, digest: str) -> bytes:
    return (json.dumps({"data_key_arn": held.data_key_arn, "deployment": digest, "stage": held.stage}, indent=2) + "\n").encode()


def parse(data: bytes, digest: str) -> Record:
    """The record that ``data`` holds for the deployment with ``digest``. An invalid or foreign record is a refusal."""
    refusal = f"the data key cutover record cannot be trusted ({RECORD_KEY} in the project bucket); find out what wrote it before any other step"
    try:
        document = json.loads(data)
    except (ValueError, RecursionError):
        raise Refused(refusal) from None
    if not isinstance(document, dict) or set(document) != FIELDS or not all(isinstance(value, str) for value in document.values()):
        raise Refused(refusal)
    stage, key = document["stage"], document["data_key_arn"]
    if stage not in STAGES or (key != "" if stage == PRE_KEY else not data_key.KEY_ARN.fullmatch(key)):
        raise Refused(refusal)
    if document["deployment"] != digest:
        raise Refused(f"the data key cutover record belongs to another bucket or account ({RECORD_KEY} in the project bucket)")
    return Record(stage, key)


def fetch(target: Deployment) -> tuple[Record, str] | None:
    """The durable record of the deployment and its entity tag, or None when the bucket holds none. Anything else than a record or its absence is a refusal."""
    unreadable = f"the data key cutover record could not be read from the project bucket ({RECORD_KEY}), so no step that depends on it may run"
    try:
        answer = s3_client(target).get_object(Bucket=target.bucket, Key=RECORD_KEY)
        data, tag = body_bytes(answer), member(answer, "ETag", str)
    except Exception as error:
        if refusal_code(error) == "NoSuchKey":
            return None
        raise Refused(unreadable) from None
    return parse(data, target.digest), tag


def write_owner_only(path: Path, data: bytes) -> None:
    """Replace ``path`` with ``data`` in one step, owner only."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f".{path.name}.writing")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(data)
    os.replace(temporary, path)


def cache(root: Path, held: Record, digest: str) -> None:
    """Keep the durable record in the checkout. The cache decides nothing, so a cache that cannot be written stops no step."""
    path, data = root / RECORD, encoded(held, digest)
    try:
        if path.is_file() and path.read_bytes() == data:
            return
        write_owner_only(path, data)
    except OSError:
        return


def load(root: Path, target: Deployment) -> Record | None:
    """The durable cutover record of the deployment, or None when neither the bucket nor the checkout holds one. The bucket decides and the cache of the
    checkout is refreshed from it; a cache that the bucket does not back is a refusal."""
    found = fetch(target)
    if found is None:
        if os.path.lexists(root / RECORD):
            raise Refused(
                f"the bucket holds no data key cutover record ({RECORD_KEY}) and this checkout holds a cached one ({RECORD}). Find out why the record is gone "
                "before any other step, and remove the cached file only when the deployment never had a recorded stage"
            )
        return None
    held, _ = found
    cache(root, held, target.digest)
    return held


def keep(root: Path, target: Deployment, held: Record, tag: str | None) -> None:
    """Write the durable record: a create when ``tag`` is None, else a replacement of exactly the object that was read. The write names the data key once the
    record names one. The cache follows. Only a refusal of S3 and a request that was never sent show that nothing was written."""
    condition = {"IfNoneMatch": "*"} if tag is None else {"IfMatch": tag}
    body = encoded(held, target.digest)
    writer = s3_client(target, once=True)
    try:
        mapping(
            writer.put_object(
                Bucket=target.bucket,
                Key=RECORD_KEY,
                Body=body,
                **condition,
                **(data_key.put_arguments({data_key.VARIABLE: held.data_key_arn}) if held.data_key_arn else {}),
            )
        )
    except data_key.DataKeyError as error:
        raise Refused(f"the data key cutover record was not written: {error}") from None
    except Exception as error:
        raise Refused(
            f"the data key cutover record was not written to the project bucket ({RECORD_KEY}: the write was refused, the record changed meanwhile or the "
            "request was not sent), so nothing was written; run the command again"
            if refused(error)
            else f"the write of the data key cutover record to the project bucket is unconfirmed ({RECORD_KEY}): it got no answer that shows its outcome, so "
            "the bucket may hold the new record; run the command again, which reads the record first"
        ) from None
    cache(root, held, target.digest)


def record(root: Path, stage: str) -> None:
    """Record ``stage``: ``pre-key`` for a storage state that reads back with no data key, ``key`` for the key that the storage output names
    once the project profile read it back, then the stage that matches the live and stored key policies and the IAM roles.
    Recording the stage already held changes nothing."""
    target = load_deployment(root)
    try:
        storage, _ = load_configuration(root / ".env", None)
    except ConfigurationError as error:
        raise Refused(str(error)) from None
    found = fetch(target)
    if found is None:
        load(root, target)
    held, tag = found if found is not None else (None, None)
    if held is not None and STAGES.index(stage) < STAGES.index(held.stage):
        raise Refused(f"the data key cutover is at the stage {held.stage}; a stage does not go back")
    if stage in NAMED and (held is None or held.stage not in KEYED):
        raise Refused(f"the stage {stage} follows the recorded stage key, and the recorded stage is {held.stage if held else 'none'}")
    try:
        if stage == PRE_KEY:
            if held is None:
                storage_before_data_key(storage, root / "infra")
            wanted = Record(PRE_KEY, "")
        else:
            wanted = Record(stage, storage_data_key_arn(storage, root / "infra"))
    except ConfigurationError as error:
        raise Refused(str(error)) from None
    if stage == KEY:
        read_key_back(target, wanted.data_key_arn)
    elif stage in NAMED:
        require_roles_named(root, target, wanted.data_key_arn, storage, stage)
    if held is not None and held.data_key_arn not in ("", wanted.data_key_arn):
        raise Refused(f"the data key cutover record names another key than the storage output data_key_arn ({RECORD_KEY}); a recorded key is not replaced")
    if held == wanted:
        cache(root, held, target.digest)
        return
    keep(root, target, wanted, tag)


def kms_client(target: Deployment) -> Any:
    session = boto3.Session(profile_name=target.profile, region_name=target.region)
    # The loopback stand-ins of the E2Es set AWS_ENDPOINT_URL_S3 and the KMS endpoint together, as state_protection.py reads it.
    return session.client("kms", config=LOOPBACK_CONFIG if os.environ.get("AWS_ENDPOINT_URL_S3") else Config(retries={"max_attempts": 2}))


def live_key_policy(target: Deployment, key: str) -> str:
    """The key policy of ``key`` as the project profile reads it (DescribeKey and GetKeyPolicy). A key that does not answer, or answers for another key, is a
    refusal: the project user administers the key only through the key policy, which must name it."""
    refusal = (
        "the project profile could not read the data key back (DescribeKey and GetKeyPolicy). The key policy must name the project user; check the key "
        "and the user's permissions boundary before any other step"
    )
    try:
        client = kms_client(target)
        described = member(member(client.describe_key(KeyId=key), "KeyMetadata", dict), "Arn", str)
        policy = member(client.get_key_policy(KeyId=key, PolicyName="default"), "Policy", str)
    except Exception:
        raise Refused(refusal) from None
    if described != key:
        raise Refused(refusal)
    return policy


def read_key_back(target: Deployment, key: str) -> None:
    live_key_policy(target, key)


def key_tables() -> data_key_policy.Tables:
    """The key policy table and the project role table of the checkout that runs this guard (under ``REPO_ROOT``, tracked code like this file), in their
    closed shape. A table that cannot be read or has another shape is a refusal."""
    try:
        return data_key_policy.load(REPO_ROOT)
    except data_key_policy.PolicyRefused as error:
        raise Refused(str(error)) from None


def expected_policy(tables: data_key_policy.Tables, storage: Mapping[str, str], administrator: str | None, stage: str) -> tuple[PolicyStatement, ...]:
    """The key policy that this checkout renders at ``stage`` (``data_key_policy.render``) for the deployment of ``.env`` (``storage``: the account, region,
    project, environment and project user) and the approved state administrator, in the closed form of ``parse_policy``. No plan, state or live value is
    an argument. An administrator that is the project user or a project role, by kind and name whatever the path, is a refusal."""
    administrators = (administrator,) if administrator else ()
    facts = data_key_policy.Facts(
        storage["expected_account_id"], storage["aws_region"], storage["project_name"], storage["environment"], storage["aws_profile"], administrators
    )
    try:
        return parse_policy(json.dumps(data_key_policy.render(tables, facts, stage)), "resource")
    except (data_key_policy.PolicyRefused, PolicyFormError) as error:
        raise Refused(str(error)) from None


def sorted_principals(statements: tuple[PolicyStatement, ...]) -> tuple[PolicyStatement, ...]:
    """The statements with the names of each principal type sorted: ``GetKeyPolicy`` returns them in an order that changes between two reads. A name written
    twice stays twice, and nothing else changes its order."""
    return tuple(
        replace(statement, principal={kind: tuple(sorted(names)) for kind, names in statement.principal.items()})
        if isinstance(statement.principal, dict)
        else statement
        for statement in statements
    )


def policy_refusal(text: object, expected: tuple[PolicyStatement, ...], where: str) -> list[str]:
    """Why the key policy ``text`` is not ``expected``: nothing when the two are equal whole in the closed form of ``parse_policy`` (every statement, in
    order, with the names of each principal type in any order), else one reason. The reason names the Sids of ``expected`` whose statement differs or is
    missing and counts the statements of another Sid or of none. It takes no value from ``text``."""
    expected = sorted_principals(expected)
    try:
        found = sorted_principals(parse_policy(text, "resource")) if isinstance(text, str) else None
    except PolicyFormError:
        found = None
    if found == expected:
        return []
    if found is None:
        return [f"the {where} key policy is {RENDERED}: it is outside the closed form of a key policy"]
    held = {statement.sid: statement for statement in found}
    wanted = {statement.sid for statement in expected}
    differ = [str(statement.sid) for statement in expected if held.get(statement.sid) != statement]
    unknown = len([statement for statement in found if statement.sid not in wanted])
    parts = [f"the rendered statements {differ} differ or are missing"] if differ else []
    parts += [f"{unknown} statement(s) of no rendered Sid are added"] if unknown else []
    return [f"the {where} key policy is {RENDERED}: {' and '.join(parts) or 'it holds the rendered statements in another order'}"]


def state_document(root: Path, folder: str) -> dict[str, Any]:
    """The state of the stack in ``folder`` as ``terraform state pull`` prints it. A state that cannot be read is a refusal."""
    refusal = f"the state of {folder} could not be read, so the key policy cannot be checked against it"
    try:
        result = run_command("terraform", [f"-chdir={root / folder}", "state", "pull"], timeout=120)
        document = json.loads(result.stdout, object_pairs_hook=unique_pairs) if result.returncode == 0 else None
    except (OSError, TimeoutExpired, ValueError):
        raise Refused(refusal) from None
    if not isinstance(document, dict):
        raise Refused(refusal)
    return document


def state_resources(root: Path, folder: str, kind: str, document: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """The attributes of every instance of the managed resources of type ``kind`` in the state of the stack in ``folder`` (``document`` when it was pulled
    already). A state that cannot be read is a refusal."""
    refusal = f"the state of {folder} could not be read, so the key policy cannot be checked against it"
    resources = (state_document(root, folder) if document is None else document).get("resources")
    if not isinstance(resources, list) or not all(isinstance(item, dict) for item in resources):
        raise Refused(refusal)
    found = []
    for item in resources:
        if item.get("mode") == "managed" and item.get("type") == kind and "module" not in item:
            instances = item.get("instances")
            if not isinstance(instances, list) or not all(
                isinstance(instance, dict) and isinstance(instance.get("attributes"), dict) for instance in instances
            ):
                raise Refused(refusal)
            found += [instance["attributes"] for instance in instances]
    return found


def iam_role_sets(root: Path, account: str, tables: data_key_policy.Tables, storage: Mapping[str, str], stage: str) -> None:
    """The IAM state holds the roles that the reader and the writer statement name, because KMS refuses a key policy that names a role that does not exist:
    its output ``data_key_roles`` (every role with data bucket access by name, with its use of the key) is exactly ``committed`` (the roles of the committed
    role table with their uses, ``data_key_policy.role_uses``), and the state holds each of them once, by its ARN in the project account. An output that is
    empty or of another form, an output other than the committed roles and a committed role that the state does not hold once by that ARN are refusals."""
    project, environment = storage["project_name"], storage["environment"]
    committed = data_key_policy.role_uses(tables, project, environment)
    document = state_document(root, "infra/iam")
    outputs = document.get("outputs")
    output = outputs.get("data_key_roles") if isinstance(outputs, dict) else None
    uses = output.get("value") if isinstance(output, dict) else None
    if not isinstance(uses, dict) or not uses or not all(isinstance(name, str) and use in ("read", "write") for name, use in uses.items()):
        raise Refused(
            "the IAM state has no output data_key_roles that names each role with data bucket access and its use of the key (read or write): apply the IAM "
            "stack with the data key first (docs/terraform_state_migration.md, data key cutover)"
        )
    if uses != committed:
        other = len([name for name in set(uses) & set(committed) if uses[name] != committed[name]])
        raise Refused(
            f"the IAM state's output data_key_roles is not the roles of the committed role table ({data_key_policy.ROLE_TABLE}, with its delivery switches): "
            f"{len(set(uses) - set(committed))} more, {len(set(committed) - set(uses))} missing, {other} with another use. Apply the "
            "IAM stack of this checkout first, then plan again"
        )
    names = set(committed)
    if services := data_key_policy.service_roles(tables, project, environment, stage):
        output = outputs.get("data_key_service_roles") if isinstance(outputs, dict) else None
        listed = output.get("value") if isinstance(output, dict) else None
        later = set(data_key_policy.SERVICE_ROLES) - set(services)
        if not isinstance(listed, dict) or {kind: roles for kind, roles in listed.items() if kind not in later} != services:
            raise Refused("the IAM state output data_key_service_roles differs from the committed service roles")
        names.update(name for group in services.values() for name in group)
    found: dict[str, list[object]] = {}
    for attributes in state_resources(root, "infra/iam", "aws_iam_role", document):
        found.setdefault(str(attributes.get("name")), []).append(attributes.get("arn"))
    arns = {name: f"arn:aws:iam::{account}:role/{name}" for name in names}
    if missing := sorted(name for name, arn in arns.items() if found.get(name) != [arn]):
        raise Refused(
            f"the IAM state does not hold once {len(missing)} role(s) of the committed lists, by name and by the ARN of the "
            "committed role table in the project account (no path), and KMS refuses a key policy that names a role that does not exist: apply the IAM "
            "stack of this checkout first, then plan again"
        )


def require_roles_named(root: Path, target: Deployment, key: str, storage: Mapping[str, str], stage: str) -> None:
    """The requested stage: the live key policy, read with the project profile, and the key policy of the storage state are each the key policy that this
    checkout renders for the requested stage, whole (``expected_policy``), and the IAM state holds the roles that it names (``iam_role_sets``). The
    administrator is none of the project roles of the committed role table (every delivery role, whatever its switch, and the lakehouse reader and writer),
    whatever the IAM state names."""
    keys = [attributes for attributes in state_resources(root, "infra", KEY_RESOURCE.split(".")[0]) if attributes.get("arn") == key]
    if len(keys) != 1:
        raise Refused("the storage state holds no data key with the recorded ARN")
    live = live_key_policy(target, key)
    tables = key_tables()
    expected = expected_policy(tables, storage, resolve_state_administrator(root, None), stage)
    iam_role_sets(root, target.account, tables, storage, stage)
    if problems := policy_refusal(live, expected, "live") + policy_refusal(keys[0].get("policy"), expected, "storage state's"):
        raise Refused(
            f"the live key policy and the key policy of the storage state name the reader and writer roles as this checkout renders them: {problems}. Apply "
            "the key policy update of this checkout first (docs/terraform_state_migration.md, data key cutover)"
        )


def saved_plan(root: Path, plan_path: Path, folder: str = "infra") -> dict[str, Any]:
    """The saved plan of the stack in ``folder`` (the storage stack) as ``terraform show -json`` prints it. A relative path and a plan that cannot be
    inspected are refused."""
    if not plan_path.is_absolute():
        raise Refused("give the saved plan as an absolute path")
    try:
        result = run_command("terraform", [f"-chdir={root / folder}", "show", "-json", str(plan_path)], timeout=120)
    except TimeoutExpired:
        raise Refused("the saved plan could not be inspected in time") from None
    if result.returncode:
        raise Refused("the saved plan could not be inspected")
    try:
        plan = json.loads(result.stdout)
    except ValueError:
        raise Refused("the saved plan holds no readable resource changes") from None
    if not isinstance(plan, dict):
        raise Refused("the saved plan holds no readable resource changes")
    return plan


@dataclass(frozen=True)
class Entry:
    """One resource change of a saved plan: its address, its change, its actions and how its address changes (a move, an import or neither)."""

    address: str
    change: dict[str, Any]
    actions: list[str]
    moved: bool
    imported: bool

    @property
    def resource(self) -> str:
        return self.address.split("[", 1)[0]

    @property
    def quiet(self) -> bool:
        return self.actions in UNCHANGED and not self.moved and not self.imported


def entries(plan: dict[str, Any]) -> list[Entry]:
    changes = plan.get("resource_changes", [])
    found = []
    if not isinstance(changes, list):
        raise Refused("the saved plan holds no readable resource changes")
    for item in changes:
        change = item.get("change") if isinstance(item, dict) else None
        actions = change.get("actions") if isinstance(change, dict) else None
        if not isinstance(item, dict) or not isinstance(change, dict) or not isinstance(actions, list) or not isinstance(item.get("address"), str):
            raise Refused("the saved plan holds no readable resource changes")
        found.append(Entry(item["address"], change, [str(action) for action in actions], bool(item.get("previous_address")), bool(change.get("importing"))))
    return found


def has_unknown(value: object) -> bool:
    """True when a plan's ``after_unknown`` structure marks any value as not yet known."""
    if isinstance(value, dict):
        return any(has_unknown(item) for item in value.values())
    if isinstance(value, list):
        return any(has_unknown(item) for item in value)
    return value is True


def stated(value: object) -> object:
    """A planned value without the fields that a plan leaves empty (null, empty text, an empty list or object, zero and false)."""
    if isinstance(value, dict):
        kept = {key: stated(item) for key, item in value.items()}
        return {key: item for key, item in kept.items() if item not in (None, "", [], {}, 0, False)}
    return [stated(item) for item in value] if isinstance(value, list) else value


def normal(value: object) -> object:
    """A policy value in a form where one string equals a list of only that string and the order of a list of strings does not count."""
    if isinstance(value, dict):
        return {key: normal(item) for key, item in value.items()}
    if isinstance(value, str):
        return frozenset([value])
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return frozenset(value)
    return [normal(item) for item in value] if isinstance(value, list) else value


def by_sid(document: object) -> dict[str | None, object] | None:
    """The statements of a policy keyed by Sid and the rest of the document under None, each whole and normalized. None when a statement is not an object,
    has no Sid of its own or shares one."""
    statements = document.get("Statement") if isinstance(document, dict) else None
    if not isinstance(document, dict) or not isinstance(statements, list) or not all(isinstance(statement, dict) for statement in statements):
        return None
    sids = [statement.get("Sid") for statement in statements]
    if not all(isinstance(sid, str) for sid in sids) or len(set(sids)) != len(sids):
        return None
    return {**{str(sid): normal(statement) for sid, statement in zip(sids, statements, strict=True)}, None: normal({**document, "Statement": None})}


def differing(one: Mapping[str, Any], other: Mapping[str, Any]) -> set[str]:
    """The fields in which two planned values differ. Every field of either side counts; a field that one side leaves empty equals an absent one."""
    first, second = ({name: stated(value) for name, value in side.items()} for side in (one, other))
    empty: tuple[object, ...] = (None, "", [], {}, 0, False)
    return {name for name in {*first, *second} if first.get(name) != second.get(name) and not (first.get(name) in empty and second.get(name) in empty)}


def unknown_fields(change: Mapping[str, Any], computed: tuple[str, ...] = ()) -> set[str]:
    """The fields of a planned value that are not known until the apply, without the ``computed`` ones that AWS fills in."""
    marks = change.get("after_unknown", {})
    return {name for name, mark in marks.items() if name not in computed and has_unknown(mark)} if isinstance(marks, dict) else {"every field"}


def output_actions(plan: dict[str, Any]) -> dict[str, tuple[list[str], dict[str, Any]]]:
    """The output changes of a saved plan, each with its actions and its whole change."""
    outputs = plan.get("output_changes", {})
    found = {}
    for name, change in outputs.items() if isinstance(outputs, dict) else [("?", None)]:
        actions = change.get("actions") if isinstance(change, dict) else None
        if not isinstance(change, dict) or not isinstance(actions, list):
            raise Refused("the saved plan holds no readable resource changes")
        found[str(name)] = ([str(action) for action in actions], change)
    return found


def requirement_off(plan: dict[str, Any]) -> bool:
    """True when the plan was made with the write denies switched off, so no policy it writes can hold them."""
    variables = plan.get("variables")
    variable = variables.get(REQUIREMENT) if isinstance(variables, dict) else None
    return isinstance(variable, dict) and variable.get("value") is False


def statements_of(values: Any, sids: tuple[str, ...]) -> list[dict[str, Any]] | None:
    """The statements with one of ``sids`` in the policy of a planned value of the bucket policy, or None when that policy cannot be read."""
    try:
        statements = json.loads(values["policy"])["Statement"]
        return [statement for statement in statements if statement.get("Sid") in sids]
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def log_rules_of(values: Any) -> list[dict[str, Any]] | None:
    """The rules of the access logs in a planned value of the lifecycle configuration, or None when its rules cannot be read."""
    try:
        return [rule for rule in values["rule"] if rule.get("id") in LOG_RULE_IDS]
    except (KeyError, TypeError, AttributeError):
        return None


def changes_a_part(entry: Entry, field: str, part: Callable[[object], object]) -> bool:
    """True when the change can alter the part of the resource that ``part`` reads from ``field``. A part that is not known until the apply counts as changed,
    except in a resource that the plan creates."""
    before, after, unknown = entry.change.get("before"), entry.change.get("after"), entry.change.get("after_unknown")
    old = [] if before is None else part(before)
    new = [] if after is None and entry.actions == ["delete"] else part(after)
    if unknown is True or (isinstance(unknown, dict) and unknown.get(field) is True) or new is None:
        return entry.actions != ["create"]
    return old is None or old != new


def changes_the_logging(entry: Entry) -> bool:
    if entry.quiet:
        return False
    if entry.resource.startswith("aws_s3_bucket_logging.") or OLD_LOGGING_RESOURCE.fullmatch(entry.address):
        return True
    if entry.address == POLICY:
        return changes_a_part(entry, "policy", lambda values: statements_of(values, LOG_STATEMENTS))
    if entry.address == LIFECYCLE:
        return changes_a_part(entry, "rule", log_rules_of)
    return False


def changes_the_key_itself(entry: Entry) -> bool:
    """True for anything but a later in-place change of the key policy, compared over every field, or no change at all of the key and its alias."""
    if entry.resource not in (KEY_RESOURCE, ALIAS_RESOURCE) or entry.quiet:
        return False
    before, after = entry.change.get("before"), entry.change.get("after")
    updates_the_key = entry.resource == KEY_RESOURCE and entry.actions == ["update"] and not entry.moved and not entry.imported
    if not updates_the_key or not isinstance(before, dict) or not isinstance(after, dict) or unknown_fields(entry.change):
        return True
    return differing(before, after) != {"policy"}


def enforcement(plan: dict[str, Any]) -> tuple[bool, str | None]:
    """Whether applying the plan can turn write denies on or change them, and the key its deny names (empty when it names none, None when the policy is not
    known until the apply)."""
    for entry in entries(plan):
        if entry.address != POLICY or not {"create", "update"} & set(entry.actions):
            continue
        unknown = entry.change.get("after_unknown")
        after = statements_of(entry.change.get("after"), WRITE_DENIES)
        if unknown is True or (isinstance(unknown, dict) and unknown.get("policy")) or after is None:
            return (False, None) if requirement_off(plan) else (True, None)
        if not after or after == statements_of(entry.change.get("before"), WRITE_DENIES):
            continue
        named = next((statement for statement in after if statement.get("Sid") == KEY_DENY), {})
        condition = named.get("Condition")
        operator = condition.get("StringNotEquals") if isinstance(condition, dict) else None
        key = operator.get(KEY_CONDITION) if isinstance(operator, dict) else None
        return True, key if isinstance(key, str) else ""
    return False, None


def classify(plan: dict[str, Any]) -> frozenset[str]:
    """The classes of a saved storage plan, read from what it changes and from nothing the caller says. A plan can be of more than one class, and the guard of
    each runs; a plan of no guarded class is ``other``."""
    found = entries(plan)
    classes = set()
    if any(changes_the_logging(entry) for entry in found):
        classes.add(LOGGING_CLASS)
    if any(changes_the_key_itself(entry) for entry in found):
        classes.add(KEY_CLASS)
    elif any(entry.resource == KEY_RESOURCE and not entry.quiet for entry in found):
        classes.add(KEY_POLICY_CLASS)
    if enforcement(plan)[0]:
        classes.add(ENFORCEMENT_CLASS)
    return frozenset(classes or {OTHER_CLASS})


def write_denies(bucket: str, key: str) -> dict[str, dict[str, Any]]:
    """The two statements that ``infra/main.tf`` writes into the bucket policy while the data key is required, by Sid."""
    conditions = ({ENCRYPTION_CONDITION: data_key.ENCRYPTION}, {KEY_CONDITION: key})
    shape = {"Effect": "Deny", "Principal": "*", "Action": ["s3:PutObject"], "NotResource": [f"arn:aws:s3:::{bucket}/{LOGS_PREFIX}*"]}
    return {sid: {"Sid": sid, **shape, "Condition": {"StringNotEquals": condition}} for sid, condition in zip(WRITE_DENIES, conditions, strict=True)}


def policy_additions(root: Path, target: Deployment, text: str) -> Additions:
    """The statements that ``infra/main.tf`` and ``infra/logging.tf`` add to the bucket policy after the key exists, in the groups that Terraform writes whole,
    for the comparator of the state prefix (``state_protection.check_policy``): the deny of the log prefix from the recorded stage key, the two statements of
    the access logs for the approved reader on record and the two write denies of the recorded key from the stage roles-named on. The key and the reader come
    from their records, never from ``text``, the policy under check. A policy without any of these statements needs no record, so none is read."""
    from scripts.infrastructure import access_logging

    try:
        sids = normal_policy(text).statements.keys()
    except Unmappable:
        return ()
    if not sids & {LOG_DENY, *LOG_STATEMENTS, *WRITE_DENIES}:
        return ()
    held = load(root, target)
    if held is None or held.stage not in KEYED:
        return ()
    reader = access_logging.resolve(root, None)
    logs = access_logging.expected_statements(target, reader)
    groups = [tuple(statement for statement in logs if statement["Sid"] == LOG_DENY)]
    if reader:
        groups.append(tuple(statement for statement in logs if statement["Sid"] != LOG_DENY))
    if held.stage in NAMED:
        groups.append(tuple(write_denies(target.bucket, held.data_key_arn).values()))
    return tuple(groups)


def enforcement_problems(plan: dict[str, Any], bucket: str, key: str) -> list[str]:
    """Why a saved plan is more or less than the enforcement step, or an empty list: a complete plan whose one change is the in-place update of the bucket
    policy that gives it exactly the two write denies of ``key``. Every resource, every output, every attribute and every statement is compared."""
    problems = [] if plan.get("complete") and not plan.get("errored") else ["it is not a complete, successful plan"]
    problems += [f"output.{name} {' '.join(actions)}" for name, (actions, _) in output_actions(plan).items() if actions not in UNCHANGED]
    changed = [entry for entry in entries(plan) if not entry.quiet]
    problems += [
        f"{entry.resource} {' '.join(entry.actions)}{' (moved)' if entry.moved else ''}{' (imported)' if entry.imported else ''}"
        for entry in changed
        if entry.address != POLICY or entry.actions != ["update"] or entry.moved or entry.imported
    ]
    for entry in changed:
        if entry.address != POLICY:
            continue
        before, after = entry.change.get("before"), entry.change.get("after")
        if not isinstance(before, dict) or not isinstance(after, dict) or unknown_fields(entry.change):
            problems.append(f"{POLICY}: its values before and after cannot be compared")
            continue
        other = differing(before, after) - {"policy"}
        if other:
            problems.append(f"{POLICY}: {', '.join(sorted(other))}")
        try:
            old, new = by_sid(json.loads(before["policy"])), by_sid(json.loads(after["policy"]))
        except (KeyError, TypeError, ValueError):
            old = new = None
        if old is None or new is None:
            problems.append(f"{POLICY}: a statement has no Sid of its own")
        elif any(sid in old for sid in WRITE_DENIES):
            problems.append(f"{POLICY}: the policy that the plan changes holds a write deny already, and this step adds both")
        elif new != old | {sid: normal(statement) for sid, statement in write_denies(bucket, key).items()}:
            problems.append(f"{POLICY}: its statements are not the statements it had and the two denies of infra/main.tf")
    return problems


def check_enforcement(root: Path, plan: dict[str, Any]) -> None:
    """Refuse the write denies before the roles are named, denies that are not known to name the recorded key, and a plan that changes
    anything else."""
    target = load_deployment(root)
    held, key = load(root, target), enforcement(plan)[1]
    if held is None or held.stage not in NAMED:
        raise Refused(
            "the saved plan turns on the write denies of the data key, which is the last step of the data key cutover: the recorded stage is "
            f"{held.stage if held else 'none'}, and the step needs {' or '.join(NAMED)}. Plan with --data-key-cutover, or record the "
            "stage (docs/terraform_state_migration.md, data key cutover)"
        )
    if key is None:
        raise Refused(
            "the bucket policy of the saved plan is not known until the apply, so its write denies cannot be compared with the data key cutover record; make a "
            "plan whose policy is known"
        )
    if key != held.data_key_arn:
        raise Refused("the saved plan's write denies name another key than the data key cutover record; plan again")
    problems = enforcement_problems(plan, target.bucket, key)
    if problems:
        raise Refused(
            "the last step of the data key cutover adds only the two write denies to the bucket policy, and the saved plan does something else: "
            f"{sorted(problems)}. Apply the other changes first, with --data-key-cutover, and plan again"
        )


def key_policy_update_problems(plan: dict[str, Any], key_arn: str, before: tuple[PolicyStatement, ...], after: tuple[PolicyStatement, ...]) -> list[str]:
    """Why a saved plan is more or less than the one key policy update. The update is a plan whose one change is the in-place update of the
    recorded key (``key_arn``, its ARN and key ID on both sides), its policy only (``changes_the_key_itself``), from the key policy that this checkout
    renders for the recorded stage (``before``) to the one that it renders for the newest stage (``after``), each compared whole in the closed form.
    The plan is the targeted plan of the key (``-target=aws_kms_key.data``), so it is not complete; ``verify_plan_variables`` refuses one that errored."""
    problems = [f"output.{name} {' '.join(actions)}" for name, (actions, _) in output_actions(plan).items() if actions not in UNCHANGED]
    changed = [entry for entry in entries(plan) if not entry.quiet]
    problems += [f"{entry.resource} {' '.join(entry.actions)}" for entry in changed if entry.address != KEY_ADDRESS]
    key = next((entry for entry in changed if entry.address == KEY_ADDRESS), None)
    if key is None:
        return [*problems, "it updates no data key"]
    if changes_the_key_itself(key) or key.actions != ["update"]:
        problems.append("it changes more of the key than its key policy (another attribute, a move, an import or a value not known until the apply)")
    sides = [key.change.get(side) for side in ("before", "after")]
    key_id = key_arn.rsplit("/", 1)[-1]
    if not all(isinstance(side, dict) and side.get("arn") == key_arn and side.get("key_id") == side.get("id") == key_id for side in sides):
        problems.append("it updates another key than the recorded key of the data key cutover (its ARN or key ID)")
    current, planned = (side.get("policy") if isinstance(side, dict) else None for side in sides)
    return problems + policy_refusal(current, before, "current") + policy_refusal(planned, after, "planned")


def require_key_policy_plan(root: Path, copy: Path) -> str:
    """Every check of the targeted plan of the key policy update (data key cutover step 3.1), for the review and again for the apply, whoever calls them: no
    Terraform argument from the environment, a stage from key on and before the newest, the deployment of ``.env`` and the identity of the project profile,
    the inputs of the saved plan (the write denies off, the roles named, no administrator profile, the approved state administrator and logging reader, the
    subject prefix that GitHub gives for the repository of ``.env`` and every other input at the default that the saved plan declares) and the whole of its
    changes: only the key policy of the recorded key, with statements that name exactly the roles of the committed role table, which the IAM state holds
    (``iam_role_sets``, KMS refuses a policy that names a role that does not exist): the key policy before and after are the ones that this checkout renders
    for both stages, whole. The administrator is none of the committed project roles, whatever the plan or the IAM state names. Returns the key policy of the
    plan that passed."""
    from scripts.infrastructure import access_logging

    refuse_terraform_environment()
    target = load_deployment(root)
    held = load(root, target)
    if held is None or held.stage not in KEYED[:-1]:
        raise Refused(
            "the key policy update that names the project roles follows the administrator's key apply: the recorded stage is "
            f"{held.stage if held else 'none'}, and the update needs {' or '.join(KEYED[:-1])} (docs/terraform_state_migration.md, data key cutover)"
        )
    try:
        storage, _ = load_configuration(root / ".env", None)
        verify_project_identity(storage)
        administrator = resolve_state_administrator(root, None, live=True)
        approved = principal_inputs(administrator, access_logging.resolve(root, None, pending=True))
        plan = saved_plan(root, copy)
        verify_plan_resources(plan)
        subject = github_subject_input(root / ".env", root)
        inputs = {**storage, REQUIREMENT: False, ROLES_NAMED_INPUT: True, KEY_ADMIN_INPUT: None, **approved, **subject}
        verify_plan_variables(plan, inputs, targeted=True)
    except ConfigurationError as error:
        raise Refused(str(error)) from None
    except (AttributeError, TypeError):
        raise Refused("the saved plan holds no readable inputs") from None
    tables = key_tables()
    before, after = (expected_policy(tables, storage, administrator, stage) for stage in (held.stage, KEYED[-1]))
    iam_role_sets(root, target.account, tables, storage, KEYED[-1])
    if problems := key_policy_update_problems(plan, held.data_key_arn, before, after):
        raise Refused(
            f"the key policy update adds the statements of the later stages and changes nothing else, and the saved plan does more: {sorted(problems)}"
        )
    return next(policy for entry in entries(plan) if entry.address == KEY_ADDRESS and (policy := key_policy(entry)))


def rule_ids(values: Any) -> set[str]:
    """The IDs of the rules in a planned value of the lifecycle configuration. A value that is absent or not known until the apply names none."""
    rules = values.get("rule") if isinstance(values, dict) else None
    return {str(rule.get("id")) for rule in rules if isinstance(rule, dict)} if isinstance(rules, list) else set()


def check_retention(plan: dict[str, Any]) -> None:
    """Refuse a plan that removes a rule of a retention option: the option was left out, and the apply would end that retention unseen."""
    changes = [entry.change for entry in entries(plan) if entry.address == LIFECYCLE and not entry.quiet]
    removed = sorted({rule for change in changes for rule in rule_ids(change.get("before")) - rule_ids(change.get("after")) if rule in RETENTION_RULES})
    if removed:
        options = " ".join(sorted({RETENTION_RULES[rule] for rule in removed}))
        raise Refused(
            f"the saved plan removes the lifecycle rules {', '.join(removed)}, because it was made without {options}. Every full storage plan and its apply "
            "take the retention options that are in use: plan again with them"
        )


def check_writers_apply(root: Path, plan_path: Path, stack: str) -> None:
    """Before the apply of a saved plan of the jobs or the services stack: a plan that gives its tasks the data key needs the recorded key and a key policy
    that names the roles. A plan without the key passes."""
    variables = saved_plan(root, plan_path, f"infra/{stack}").get("variables")
    variable = variables.get("data_key_arn") if isinstance(variables, dict) else None
    key = variable.get("value") if isinstance(variable, dict) else None
    if not key:
        return
    held = load(root, load_deployment(root))
    if held is None or held.stage not in NAMED:
        raise Refused(
            f"the saved plan of the {stack} stack gives its tasks the data key, and the key policy does not let their roles use it yet, so KMS would refuse "
            f"every write: the recorded stage is {held.stage if held else 'none'}, and the apply needs {' or '.join(NAMED)}. Name the roles and "
            "record the stage first (docs/terraform_state_migration.md, data key cutover step 3)"
        )
    if key != held.data_key_arn:
        raise Refused(f"the saved plan of the {stack} stack names another key than the data key cutover record; plan again")


def check_apply(root: Path, plan_path: Path, reader: str | None) -> None:
    """Before the apply of a saved storage plan: run the guard of every class of the plan. ``reader`` is the wrapper's ``--access-logging``, which the logging
    guard needs and which can only add that guard."""
    plan = saved_plan(root, plan_path)
    classes = classify(plan)
    if KEY_CLASS in classes:
        raise Refused(
            "the saved plan creates, replaces, moves or imports the data key or its alias, or changes more of the key than its key policy: the key is created "
            "only through its own entry point, scripts/infrastructure/terraform.sh review-key and apply-key, its key policy only through review-key-policy "
            "and apply-key-policy (docs/terraform_state_migration.md, data key cutover), and a storage apply changes nothing of the key"
        )
    if KEY_POLICY_CLASS in classes:
        raise Refused(
            "the saved plan changes the key policy: the key policy update that names the project roles is applied only through its own entry point, "
            "scripts/infrastructure/terraform.sh review-key-policy and apply-key-policy of a plan of the key only (docs/terraform_state_migration.md, data key "
            "cutover step 3.1), so a storage apply changes nothing of the key"
        )
    check_retention(plan)
    if ENFORCEMENT_CLASS in classes:
        check_enforcement(root, plan)
    if LOGGING_CLASS in classes and reader is None:
        raise Refused(
            "the saved plan changes the server access logging of the project bucket (its logging setting, the log statements of its policy, the log rules of "
            "its lifecycle or the old logging bucket): such a plan is applied only with --access-logging role/NAME, which runs the check of the migration"
        )
    if reader is not None:
        from scripts.infrastructure import access_logging

        access_logging.decide(root, plan_path, reader)


def planned_key(storage: Mapping[str, str]) -> dict[str, Any]:
    """The data key as ``infra/kms.tf`` plans it for the deployment, without its key policy and without the fields that the plan leaves empty."""
    project, environment = storage["project_name"], storage["environment"]
    return {
        "customer_master_key_spec": "SYMMETRIC_DEFAULT",
        "deletion_window_in_days": 30,
        "description": f"Encryption of every write to the {storage['data_bucket_name']} data bucket ({project}, {environment}). Existing versions stay SSE-S3.",
        "enable_key_rotation": True,
        "is_enabled": True,
        "key_usage": "ENCRYPT_DECRYPT",
        "region": storage["aws_region"],
        "rotation_period_in_days": 365,
        "tags_all": {"Environment": environment, "Project": project},
    }


def wrong_fields(resource: str, fields: set[str], reason: str) -> list[str]:
    return [f"{resource}: {reason}: {', '.join(sorted(fields))}"] if fields else []


def key_policy(entry: Entry) -> str | None:
    """The key policy of the planned key as indented JSON, or None when the plan holds none that can be read (a field written twice included)."""
    try:
        document = json.loads(entry.change["after"]["policy"], object_pairs_hook=unique_pairs)
    except (KeyError, TypeError, ValueError):
        return None
    return json.dumps(document, indent=2) if document and isinstance(document, dict) else None


def key_problems(entry: Entry, storage: Mapping[str, str]) -> list[str]:
    """Why the planned data key is neither the key that ``infra/kms.tf`` creates nor the existing key with only its rotation settings corrected."""
    found, after = entry.change.get("before"), entry.change.get("after")
    before = found if isinstance(found, dict) else {}
    creates = entry.actions == ["create"]
    if not creates and not (data_key.KEY_ARN.fullmatch(str(before.get("arn"))) and before.get("key_id")):
        return [f"{KEY_RESOURCE}: the plan holds no existing data key to recover"]
    if not isinstance(after, dict) or (creates and found is not None):
        return [f"{KEY_RESOURCE}: its values cannot be compared"]
    # The key policy is the one of the create call: a recovery keeps it, and the review prints it for the owner to judge.
    kept = {"policy": after.get("policy")} if creates else {name: before.get(name) for name in ("policy", *KEY_COMPUTED)}
    problems = wrong_fields(KEY_RESOURCE, differing(after, {**planned_key(storage), **kept}), "not as infra/kms.tf writes it")
    problems += wrong_fields(KEY_RESOURCE, unknown_fields(entry.change, KEY_COMPUTED if creates else ()), "not known until the apply")
    if key_policy(entry) is None:
        problems.append(f"{KEY_RESOURCE}: it has no key policy that can be read")
    if not creates:
        problems += wrong_fields(
            KEY_RESOURCE, differing(before, after) - RECOVERED_FIELDS, "a recovery changes only the rotation settings and this plan changes"
        )
    return problems


def key_plan_problems(plan: dict[str, Any], storage: Mapping[str, str]) -> list[str]:
    """Why a saved plan is not the creation of the data key and its alias, or an empty list. Addresses are named without their instance keys. Two shapes pass,
    each compared field by field: the create of the key with the create of its alias, and the recovery of a create that stopped after KMS made the key, which
    holds that existing key (untainted by the owner, unchanged or with its rotation settings corrected) and creates its alias."""
    found = entries(plan)
    problems = [f"{entry.resource}: moved" for entry in found if entry.moved] + [f"{entry.resource}: imported" for entry in found if entry.imported]
    problems += [
        f"{entry.resource} {' '.join(entry.actions)}" for entry in found if entry.actions not in (*UNCHANGED, *KEY_PLAN_ACTIONS.get(entry.address, ()))
    ]
    key, alias = (
        next((entry for entry in found if entry.address == address and entry.actions in KEY_PLAN_ACTIONS[address]), None)
        for address in (KEY_ADDRESS, ALIAS_ADDRESS)
    )
    if key is None:
        problems.append("it creates no data key and holds no existing data key")
    else:
        problems += key_problems(key, storage)
    existing = key.change.get("before") if key is not None else None
    arn, key_id = (existing.get("arn"), existing.get("key_id")) if isinstance(existing, dict) else (None, None)
    name = f"alias/{storage['project_name']}_data_{storage['environment']}"
    if alias is None:
        problems.append("it creates no alias of the data key")
    else:
        after = alias.change.get("after")
        wanted = {"name": name, "region": storage["aws_region"], "target_key_id": key_id}
        problems += wrong_fields(ALIAS_RESOURCE, differing(after if isinstance(after, dict) else {}, wanted), "not as infra/kms.tf writes it")
        computed = ALIAS_COMPUTED if key_id else (*ALIAS_COMPUTED, "target_key_id")
        problems += wrong_fields(ALIAS_RESOURCE, unknown_fields(alias.change, computed), "not known until the apply")
    outputs = output_actions(plan)
    problems += [
        f"output.{other} {' '.join(actions)}" for other, (actions, _) in outputs.items() if other not in (KEY_OUTPUT, ALIAS_OUTPUT) and actions not in UNCHANGED
    ]
    for output, value in ((KEY_OUTPUT, arn), (ALIAS_OUTPUT, name)):
        actions, change = outputs.get(output, (["missing"], {}))
        # The ARN output of an existing key may be in the state already; every other output of the key is created by this plan.
        if actions != ["create"] and not (output == KEY_OUTPUT and arn and actions == ["no-op"]):
            problems.append(f"output.{output} {' '.join(actions)}")
        elif change.get("after") != value or (change.get("after_unknown") is True) is (value is not None):
            problems.append(f"output.{output}: it is not the value of the planned key and alias")
    return problems


def require_pre_key(root: Path, target: Deployment) -> None:
    held = load(root, target)
    if held is None or held.stage != PRE_KEY:
        raise Refused(f"the data key is created once, at the recorded stage pre-key, and the recorded stage is {held.stage if held else 'none'}")


def plan_bytes(plan_path: Path) -> bytes:
    if not plan_path.is_absolute():
        raise Refused("give the saved plan as an absolute path")
    try:
        return plan_path.read_bytes()
    except OSError:
        raise Refused("the saved plan could not be read") from None


def refuse_terraform_environment() -> None:
    """Refuse the variables through which the environment adds Terraform arguments or inputs, also to the inspection of a saved plan."""
    for name, value in sorted(os.environ.items()):
        if (re.fullmatch(r"TF_CLI_ARGS(_.*)?", name) and value) or name.startswith("TF_VAR_"):
            raise Refused(f"Unset {name}; set project inputs only in .env and pass no Terraform option through the environment")


def verify_administrator_identity(storage: Mapping[str, str], admin_profile: str, principal: str) -> None:
    """The administrator profile signs in as the named state administrator (``role/NAME`` through an assumed role of that name, ``user/NAME`` as that user)
    in the project account. Only that identity creates the key."""
    refusal = "the key is created only by the named administrator (the approved state administrator) in the project account, and the administrator profile"
    environment = {name: value for name, value in os.environ.items() if name not in CREDENTIAL_VARIABLES}
    command = ["sts", "get-caller-identity", "--profile", admin_profile, "--region", storage["aws_region"], "--output", "json", "--no-cli-pager"]
    try:
        result = run_command("aws", command, env=environment, timeout=30)
        identity = json.loads(result.stdout) if result.returncode == 0 else None
    except (OSError, TimeoutExpired, ValueError):
        identity = None
    if not isinstance(identity, dict):
        raise Refused(f"{refusal} could not be verified")
    account, arn = storage["expected_account_id"], identity.get("Arn")
    kind, _, path = principal.partition("/")
    name = path.rsplit("/", 1)[-1]
    if kind == "user":
        allowed = arn == f"arn:aws:iam::{account}:user/{path}"
    else:
        allowed = isinstance(arn, str) and re.fullmatch(rf"arn:aws:sts::{account}:assumed-role/{re.escape(name)}/[^/]+", arn) is not None
    if identity.get("Account") != account or not allowed:
        raise Refused(f"{refusal} signs in as another identity")


def require_key_plan(root: Path, copy: Path, admin_profile: str) -> str:
    """Every check of a key plan, for the review and again for the apply, whoever calls them: the deployment of ``.env``, the identity of the project profile,
    the inputs of the saved plan (the write denies off, the approved state administrator and logging reader and every other input at the default that the saved
    plan declares) and the whole of its changes, with the key policy that this checkout renders for the stage key, whole. A targeted plan is never complete, so
    completeness is not asked for. Returns the key policy of the plan that passed."""
    from scripts.infrastructure import access_logging

    refuse_terraform_environment()
    try:
        storage, _ = load_configuration(root / ".env", admin_profile)
        administrator = resolve_state_administrator(root, None, live=True)
        if not administrator:
            raise Refused("the key is created only by the named administrator, and no verified state administrator is on record (plans/state_migration)")
        verify_administrator_identity(storage, admin_profile, administrator)
        approved = principal_inputs(administrator, access_logging.resolve(root, None, pending=True))
        plan = saved_plan(root, copy)
        verify_plan_resources(plan)
        inputs = {**storage, REQUIREMENT: False, ROLES_NAMED_INPUT: False, KEY_ADMIN_INPUT: admin_profile, GITHUB_SUBJECT_INPUT: None, **approved}
        verify_plan_variables(plan, inputs, targeted=True)
    except ConfigurationError as error:
        raise Refused(str(error)) from None
    except (AttributeError, TypeError):
        raise Refused("the saved plan holds no readable inputs") from None
    expected = expected_policy(key_tables(), storage, administrator, KEY)
    problems = key_plan_problems(plan, storage)
    key = next((entry for entry in entries(plan) if entry.address == KEY_ADDRESS), None)
    after = key.change.get("after") if key is not None else None
    if not problems and isinstance(after, dict):
        problems += policy_refusal(after.get("policy"), expected, "planned")
    if problems:
        raise Refused(f"the saved plan must create the data key and its alias and do nothing else: {sorted(problems)}")
    return next(policy for entry in entries(plan) if entry.address == KEY_ADDRESS and (policy := key_policy(entry)))


@dataclass(frozen=True)
class Review:
    """An entry point that reviews a saved plan and then applies only its bytes: what it applies, the record of the reviewed digest, the wrapper's review
    command and what the owner checks after an apply that failed."""

    what: str
    record: Path
    command: str
    failed: str


KEY_REVIEW = Review("key", PLAN_RECORD, "review-key", "see the guide's steps for a key created by a failed apply")
KEY_POLICY_REVIEW = Review("key policy", KEY_POLICY_PLAN_RECORD, "review-key-policy", "read the live key policy back before any other step")


def review_plan(root: Path, target: Deployment, plan_path: Path, review: Review, require: Callable[[Path], str]) -> str:
    """Review a saved plan: accept it only when every check of ``require`` passes on a private copy of its bytes, print its key policy and then record the
    SHA-256 of the bytes that were inspected."""
    data = plan_bytes(plan_path)
    copy = root / APPLY_COPY
    write_owner_only(copy, data)
    try:
        policy = require(copy)
    finally:
        copy.unlink(missing_ok=True)
    sys.stdout.write(f"data key cutover: key policy of the saved plan:\n{policy}\n")
    sys.stdout.flush()
    digest = hashlib.sha256(data).hexdigest()
    write_owner_only(root / review.record, (json.dumps({"deployment": target.digest, "sha256": digest}, indent=2) + "\n").encode())
    return digest


def reviewed_digest(root: Path, target: Deployment, review: Review) -> str:
    try:
        document = json.loads((root / review.record).read_text(encoding="utf-8"))
        recorded, digest = document["deployment"], document["sha256"]
    except (OSError, ValueError, KeyError, TypeError):
        raise Refused(
            f"there is no reviewed {review.what} plan ({review.record}): check the saved plan first with scripts/infrastructure/terraform.sh {review.command}"
        ) from None
    if recorded != target.digest or not isinstance(digest, str):
        raise Refused(
            f"there is no reviewed {review.what} plan for this bucket and account ({review.record}): check the saved plan again with {review.command}"
        )
    return digest


def apply_reviewed(root: Path, target: Deployment, plan_path: Path, review: Review, require: Callable[[Path], str]) -> int:
    """Apply a reviewed plan: only the bytes whose SHA-256 the review recorded, from a private copy of them that passes every check of the review once more.
    Returns Terraform's success as 0 and its failure as 1."""
    digest = reviewed_digest(root, target, review)
    data = plan_bytes(plan_path)
    if hashlib.sha256(data).hexdigest() != digest:
        raise Refused(f"the saved plan is not the reviewed file (its SHA-256 differs from the recorded review); review it again with {review.command}")
    copy = root / APPLY_COPY
    write_owner_only(copy, data)
    try:
        require(copy)
        # Only the profile of the plan's own inputs signs the apply, as in the wrapper.
        environment = {name: value for name, value in os.environ.items() if name not in CREDENTIAL_VARIABLES}
        try:
            result = run_command("terraform", [f"-chdir={root / 'infra'}", "apply", "-input=false", str(copy)], env=environment, timeout=APPLY_SECONDS)
        except TimeoutExpired:
            sys.stderr.write(f"data key cutover: the {review.what} apply did not finish in time; read the state before any other step\n")
            return 1
    finally:
        copy.unlink(missing_ok=True)
    sys.stdout.write(result.stdout)
    sys.stderr.write(result.stderr)
    if result.returncode:
        sys.stderr.write(f"data key cutover: the {review.what} apply failed; {review.failed}\n")
        return 1
    sys.stdout.write(f"data key cutover: applied the reviewed {review.what} plan\n")
    return 0


def check_key_plan(root: Path, plan_path: Path, admin_profile: str) -> str:
    """Review the saved plan that creates the data key, at the recorded stage pre-key."""
    target = load_deployment(root)
    require_pre_key(root, target)
    return review_plan(root, target, plan_path, KEY_REVIEW, lambda copy: require_key_plan(root, copy, admin_profile))


def apply_key(root: Path, plan_path: Path, admin_profile: str) -> int:
    """Apply the reviewed plan of the data key, at the recorded stage pre-key."""
    target = load_deployment(root)
    require_pre_key(root, target)
    return apply_reviewed(root, target, plan_path, KEY_REVIEW, lambda copy: require_key_plan(root, copy, admin_profile))


def check_key_policy_plan(root: Path, plan_path: Path) -> str:
    """Review the targeted plan of the key policy update that names the project roles."""
    return review_plan(root, load_deployment(root), plan_path, KEY_POLICY_REVIEW, lambda copy: require_key_policy_plan(root, copy))


def apply_key_policy(root: Path, plan_path: Path) -> int:
    """Apply the reviewed plan of the key policy update."""
    return apply_reviewed(root, load_deployment(root), plan_path, KEY_POLICY_REVIEW, lambda copy: require_key_policy_plan(root, copy))


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="The repository root (the tests use a synthetic one).")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("record").add_argument("stage", choices=STAGES)
    for name in ("check-apply", "check-key-plan", "apply-key", "check-key-policy-plan", "apply-key-policy"):
        command = commands.add_parser(name)
        command.add_argument("plan", type=Path, help="The absolute path of the saved plan.")
        if name == "check-apply":
            command.add_argument("--access-logging", help="The reader of the wrapper's --access-logging option.")
            command.add_argument("--stack", action=Once, choices=("storage", "jobs", "services"), default="storage", help="The stack of the saved plan.")
        elif name in ("check-key-plan", "apply-key"):
            command.add_argument("--admin-profile", required=True, help="The profile of the named administrator, who creates the key.")
    parsed = parser.parse_args(arguments)
    root: Path = parsed.root
    try:
        if parsed.command == "record":
            record(root, parsed.stage)
            sys.stdout.write(f"data key cutover: stage {parsed.stage} recorded\n")
        elif parsed.command == "check-key-plan":
            digest = check_key_plan(root, parsed.plan, parsed.admin_profile)
            sys.stdout.write(f"data key cutover: the saved plan creates the data key and its alias and nothing else; reviewed, sha256 {digest}\n")
        elif parsed.command == "apply-key":
            return apply_key(root, parsed.plan, parsed.admin_profile)
        elif parsed.command == "check-key-policy-plan":
            digest = check_key_policy_plan(root, parsed.plan)
            sys.stdout.write(f"data key cutover: the saved plan updates only the key policy of the recorded key; reviewed, sha256 {digest}\n")
        elif parsed.command == "apply-key-policy":
            return apply_key_policy(root, parsed.plan)
        elif parsed.stack != "storage":
            check_writers_apply(root, parsed.plan, parsed.stack)
        else:
            check_apply(root, parsed.plan, parsed.access_logging)
    except Refused as refusal:
        sys.stderr.write(f"data key cutover: {refusal}\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
