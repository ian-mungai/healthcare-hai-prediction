"""Move the Terraform state of each stack from its local file into the project bucket, once, and prove the move.

The owner runs one stack at a time (sheet: ``scripts/infrastructure/owner/state_migration.sh``). The state of a stack ends up at
``terraform_state/<stack>/terraform.tfstate`` in the project bucket with its lock file beside it (the S3 backend's own ``use_lockfile``, no DynamoDB
table). The bucket policy of the storage stack (``infra/main.tf``, switch ``terraform_state_enabled``) lets the project user touch the exact state and lock
key of each of the six stacks and keeps the iam stack's keys closed to the Terraform plan role. Every stack, the iam stack included, is moved with the project
profile of ``.env``. Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.state_migration <command> --stack <stack>``.

Commands, in the order the sheet runs them:

- ``backend`` writes ``infra/<stack>/backend.tf`` (partial: the key, the lock file and encryption; the bucket, the region and the profile come from
  the init options, so nothing account-specific is committed). A different file already there is refused, never overwritten.
- ``check`` reads only: the identity of the profile, the local state (only the default workspace moves: a named local workspace is refused), the
  version history of the bucket, its policy (each statement whole, as ``infra/main.tf`` writes it with the state prefix on for the administrator of the
  verified state protection record), the two state lifecycle rules (replaced state versions and saved plans, each whole as ``infra/main.tf`` writes it, and no
  other rule that expires state or its replaced versions sooner) and the remote key and its lock.
- ``plan --phase before|after`` runs the project wrapper's plan, keeps the sorted change list (resources and outputs) in the record folder and deletes the
  plan file (it holds values). The storage plan carries the approved state administrator (``plans/state_migration/state_protection.json``, kept by the
  prefix apply) and is refused when it does not. A run that stopped after the copy keeps its plan before.
- ``approve-plan`` reads a saved plan's JSON and passes only when its resource changes are exactly the named ``--update`` addresses, each as an update in
  place, and the planned bucket policy is exactly the one of ``infra/main.tf`` for the administrator that ``--state-admin`` names (the prefix sheet runs it
  before its question). With a pending record of that administrator, an update that a partial apply
  already made may be missing from the plan when the live bucket shows it; ``plan changes: N`` tells the owner how many changes remain (0 when only the
  read-back failed).
- ``migrate`` needs the plan before, runs the check, backs up the local state, copies it with a write that refuses an existing key, reads it back and
  compares the bytes, switches the backend with ``terraform init -reconfigure`` (equal states, so Terraform moves nothing itself and empties the local
  file) and reads the state back through the backend. The serial, the lineage and the resource count must equal the local ones at every step. A stop
  before the switch leaves the local state and the stack folder as they were. A failed read puts back the backend file, the local file and the backend
  settings Terraform cached, and reports recovery only after a local command read the original state. A run that stopped after the switch resumes from
  its record (``copied`` or ``switched``) when the backend and the bucket still hold the recorded state. It records ``switched``, never ``done``.
- ``verify`` reads the state through the backend again and needs the exact recorded fingerprint and an object whose SHA-256 equals the record, then
  compares the plan after with the plan before. Only when both lists are equal does it record ``done``.

A stack that finished (record ``done``, written by ``verify``) is never migrated again, and its folder holds the switched backend. A remote key that holds
other bytes than the local state is refused. The bytes of the same state are adopted, which resumes a run that stopped between the copy and the record.
Output is ``<subject>: <status>`` lines only. Exit code 0 means the step is done, 1 means it stopped and 2 means a bad argument. Rollback: see
``docs/terraform_state_migration.md``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from scripts.infrastructure.render_project_config import OWNER_PRINCIPAL_RULE, ConfigurationError, load_configuration, owner_principal
from scripts.infrastructure.state_protection import (
    LIFECYCLE_RULE,
    PENDING,
    SAVED_PLANS_RULE,
    STATE_PREFIX,
    STATE_SIDS,
    STATE_STACKS,
    Deployment,
    Refused,
    Unmappable,
    check_lifecycle,
    check_policy,
    deployment_digest,
    lifecycle_back,
    live_rules,
    load_deployment,
    normal_policy,
    normal_rules,
    policy_back,
    policy_text,
    state_key,
)
from scripts.infrastructure.state_protection import RECORD as STATE_PROTECTION_RECORD
from scripts.infrastructure.state_protection import load as load_state_protection
from scripts.infrastructure.state_protection import read as read_state_protection
from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD_FOLDER = Path("plans/state_migration")
TERRAFORM_SECONDS = 600
WRAPPER_SECONDS = 1800
SCRUBBED = ("AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_SECURITY_TOKEN")
ENDPOINT_VARIABLES = ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS")
LOOPBACK = {"127.0.0.1", "localhost", "::1"}
EXIT_STOPPED = 1
EXIT_NOT_RESTORED = 3
WRAPPER_SCRIPT = (
    'options=(); [ -z "$WRAPPER_STACK" ] || options+=("$WRAPPER_STACK"); '
    '[ -z "$WRAPPER_STATE_ADMIN" ] || options+=(--state-admin "$WRAPPER_STATE_ADMIN"); '
    'exec bash scripts/infrastructure/terraform.sh "${options[@]}" plan -detailed-exitcode -out "$WRAPPER_PLAN"'
)
SAVED_PLAN_STATEMENTS = (
    "ProjectUserReadsSavedPlans",
    "DenySavedPlansToEveryoneElse",
    "DenySavedPlanWritesExceptThePlanRole",
    "DenyThePlanRoleAnythingButSavingPlans",
)
PREFIX_POLICY = "aws_s3_bucket_policy.tls"
PREFIX_LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
PREFIX_PROTECTED = frozenset({PREFIX_POLICY, PREFIX_LIFECYCLE})
PREFIX_RULES = (LIFECYCLE_RULE, SAVED_PLANS_RULE)
PHASES = ("before", "after")
COPIED, SWITCHED, DONE = "copied", "switched", "done"
MOVED = (COPIED, SWITCHED)
CLIENT_CONFIG = Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=10, read_timeout=60)
LOOPBACK_CONFIG = Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=10, read_timeout=60, s3={"addressing_style": "path"})


@dataclass(frozen=True)
class Stack:
    """One Terraform root: its folder and the options of the project wrapper that select it."""

    folder: str
    wrapper: tuple[str, ...]


STACKS = {
    "storage": Stack("infra", ()),
    "iam": Stack("infra/iam", ("--iam",)),
    "platform": Stack("infra/platform", ("--platform",)),
    "services": Stack("infra/services", ("--services",)),
    "jobs": Stack("infra/jobs", ("--jobs",)),
    "alerts": Stack("infra/alerts", ("--alerts",)),
}
if tuple(STACKS) != STATE_STACKS:
    raise RuntimeError("the stacks of the state migration differ from the stacks that the state protection checks")


class Stopped(Exception):
    """A step stops with this status line; the exit code is 1 (2 for a bad argument)."""

    def __init__(self, line: str, code: int = EXIT_STOPPED) -> None:
        super().__init__(line)
        self.line = line
        self.code = code


def say(subject: str, status: str) -> None:
    sys.stdout.write(f"{subject}: {status}\n")
    sys.stdout.flush()


def backend_text(stack: str) -> str:
    """The backend block of one stack. The location (bucket, region, profile) is passed to ``terraform init``, so no account value is committed."""
    return (
        f"# Remote state of the {stack} stack, written by scripts/infrastructure/state_migration.py. The location and the sign-in come from the init options.\n"
        "terraform {\n"
        '  backend "s3" {\n'
        f'    key                  = "{state_key(stack)}"\n'
        f'    workspace_key_prefix = "{STATE_PREFIX}/{stack}/workspaces"\n'
        "    use_lockfile         = true\n"
        "    encrypt              = true\n"
        "  }\n"
        "}\n"
    )


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Fingerprint:
    """What must stay equal through the move: the serial, the lineage and the resource count of a state."""

    serial: int
    lineage: str
    resources: int
    instances: int

    def text(self) -> str:
        return f"serial {self.serial}, {self.resources} resources, {self.instances} instances"


def fingerprint(data: bytes) -> Fingerprint | None:
    """The fingerprint of a Terraform state document, or None when it is not one."""
    try:
        state = json.loads(data)
        resources = state["resources"]
        serial, lineage = state["serial"], state["lineage"]
        instances = sum(len(resource.get("instances", [])) for resource in resources)
    except (ValueError, KeyError, TypeError, AttributeError):
        return None
    if not isinstance(serial, int) or isinstance(serial, bool) or not isinstance(lineage, str) or not isinstance(resources, list) or state.get("version") != 4:
        return None
    return Fingerprint(serial, lineage, len(resources), instances)


@dataclass(frozen=True)
class Settings:
    """The inputs of one stack: the profile that applies it and the bucket, region and account from ``.env``."""

    stack: str
    profile: str
    region: str
    bucket: str
    account: str
    project_user: str
    root: Path

    @property
    def folder(self) -> Path:
        return self.root / STACKS[self.stack].folder

    @property
    def local_state(self) -> Path:
        return self.folder / "terraform.tfstate"

    @property
    def record_dir(self) -> Path:
        return self.root / RECORD_FOLDER

    @property
    def record(self) -> Path:
        return self.record_dir / f"{self.stack}.json"

    @property
    def backup(self) -> Path:
        return self.record_dir / f"{self.stack}.local_state.json"

    def changes(self, phase: str) -> Path:
        return self.record_dir / f"{self.stack}_{phase}.changes.txt"


def load_settings(root: Path, stack: str) -> Settings:
    """Read ``.env``: every stack is moved with the project profile it names."""
    try:
        storage, _ = load_configuration(root / ".env", None)
    except ConfigurationError as error:
        raise Stopped(f"settings: {error}") from None
    return Settings(
        stack=stack,
        profile=storage["aws_profile"],
        region=storage["aws_region"],
        bucket=storage["data_bucket_name"],
        account=storage["expected_account_id"],
        project_user=f"arn:aws:iam::{storage['expected_account_id']}:user/{storage['aws_profile']}",
        root=root,
    )


def endpoint_override(environment: Mapping[str, str]) -> bool:
    """True when a loopback endpoint is set (the E2E stand-in). Any other endpoint override is refused: state goes only where the project named."""
    found = False
    for name in ENDPOINT_VARIABLES:
        value = environment.get(name)
        if value:
            if urlsplit(value).hostname not in LOOPBACK:
                raise Stopped(f"endpoint: {name} names an address that is not the machine itself")
            found = True
    return found


def terraform_environment() -> dict[str, str]:
    """The caller's environment without the AWS identity variables (the profile is an option), refusing injected Terraform arguments."""
    environment = {name: value for name, value in os.environ.items() if name not in SCRUBBED}
    for name in environment:
        if name == "TF_CLI_ARGS" or name.startswith("TF_CLI_ARGS_"):
            raise Stopped(f"terraform: unset {name}; pass Terraform options explicitly")
    return environment


class Terraform:
    """The Terraform calls of one stack folder, each with a deadline."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.environment = terraform_environment()

    def call(self, arguments: list[str], seconds: int = TERRAFORM_SECONDS) -> tuple[int, str]:
        try:
            result = run_command("terraform", [f"-chdir={self.settings.folder}", *arguments], env=self.environment, timeout=seconds)
        except (OSError, TimeoutExpired):
            return 1, ""
        return result.returncode, result.stdout

    def init(self, remote: bool, path_style: bool) -> bool:
        options = ["init", "-reconfigure", "-input=false", "-no-color", "-lockfile=readonly"]
        if remote:
            settings = self.settings
            options += [f"-backend-config=bucket={settings.bucket}", f"-backend-config=region={settings.region}", f"-backend-config=profile={settings.profile}"]
            if path_style:
                options.append("-backend-config=use_path_style=true")
        return self.call(options)[0] == 0

    def pull(self) -> bytes | None:
        code, output = self.call(["state", "pull"])
        return output.encode() if code == 0 else None


class Bucket:
    """The S3 and STS calls of one stack, signed by its profile. A failed call raises Stopped with a status word and never prints the AWS answer."""

    def __init__(self, settings: Settings, loopback: bool) -> None:
        self.settings = settings
        self.loopback = loopback
        session = boto3.Session(profile_name=settings.profile, region_name=settings.region)
        self.s3 = session.client("s3", config=LOOPBACK_CONFIG if loopback else CLIENT_CONFIG)
        self.sts = session.client("sts", config=CLIENT_CONFIG)

    def identity(self) -> None:
        try:
            answer = self.sts.get_caller_identity()
        except (BotoCoreError, ClientError):
            raise Stopped("identity: refused (the profile could not sign in)") from None
        arn = answer.get("Arn", "")
        settings = self.settings
        if answer.get("Account") != settings.account or arn != settings.project_user:
            raise Stopped("identity: refused (not the expected principal of this stack in the configured account)")
        say("identity", "ok")

    def versioning(self) -> None:
        try:
            status = self.s3.get_bucket_versioning(Bucket=self.settings.bucket).get("Status")
        except (BotoCoreError, ClientError):
            raise Stopped("bucket versioning: could not be read") from None
        if status != "Enabled":
            raise Stopped("bucket versioning: not enabled")
        say("bucket versioning", "on")

    def policy(self) -> None:
        """Read the bucket policy and refuse unless it is the one ``infra/main.tf`` writes with the state prefix on for the administrator of the verified state
        protection record (the comparator of plan approval). The administrator is never taken from the live policy."""
        settings = self.settings
        try:
            text = policy_text(self.s3, settings.bucket)
        except Refused:
            text = None
        if text is None:
            raise Stopped("bucket policy: state statements missing (the policy could not be read)")
        try:
            principal = read_state_protection(settings.root / STATE_PROTECTION_RECORD, deployment_digest(settings.bucket, settings.account))
        except Refused:
            raise Stopped(f"bucket policy: the approved state protection inputs are not valid (repair {STATE_PROTECTION_RECORD})") from None
        if principal is None:
            raise Stopped("bucket policy: no verified state administrator is on record (run state_prefix_apply.sh first)")
        try:
            check_policy(text, settings.bucket, settings.stack, settings.project_user, f"arn:aws:iam::{settings.account}:{principal}")
        except Refused as refusal:
            raise Stopped(str(refusal)) from None
        say("bucket policy", "state statements present")

    def lifecycle(self) -> None:
        try:
            check_lifecycle(live_rules(self.s3, self.settings.bucket))
        except Refused as refusal:
            raise Stopped(str(refusal)) from None
        say("lifecycle", "state rules present")

    def exists(self, key: str) -> bool:
        try:
            self.s3.head_object(Bucket=self.settings.bucket, Key=key)
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise Stopped("remote key: could not be read") from None
        except BotoCoreError:
            raise Stopped("remote key: could not be read") from None
        return True

    def read(self, key: str) -> bytes:
        try:
            return self.s3.get_object(Bucket=self.settings.bucket, Key=key)["Body"].read()
        except (BotoCoreError, ClientError, OSError):
            raise Stopped("remote key: could not be read") from None

    def create(self, key: str, data: bytes) -> None:
        """Write the object only when the key does not exist (a conditional write), encrypted with the bucket's own key type."""
        self.s3.put_object(Bucket=self.settings.bucket, Key=key, Body=data, IfNoneMatch="*", ServerSideEncryption="AES256")


def marker_path(settings: Settings) -> Path:
    return settings.folder / ".terraform" / "terraform.tfstate"


def backend_switched(settings: Settings) -> bool:
    """True when Terraform's cached backend settings of the stack folder name the S3 backend."""
    marker = marker_path(settings)
    if not marker.is_file():
        return False
    try:
        return json.loads(marker.read_text(encoding="utf-8")).get("backend", {}).get("type") == "s3"
    except (ValueError, AttributeError, OSError):
        raise Stopped("local state: the backend marker cannot be read") from None


def refuse_named_workspaces(settings: Settings) -> None:
    """Only the default workspace moves: Terraform finds named local workspaces at init and would start a state migration of its own."""
    environment = settings.folder / ".terraform" / "environment"
    try:
        selected = environment.read_text(encoding="utf-8").strip() if environment.is_file() else ""
        named = (
            [path.name for path in (settings.folder / "terraform.tfstate.d").iterdir() if path.is_dir()]
            if (settings.folder / "terraform.tfstate.d").is_dir()
            else []
        )
    except OSError:
        raise Stopped("local state: the workspaces cannot be read") from None
    if selected not in ("", "default"):
        raise Stopped("local state: a named workspace is selected (select the default workspace; only it moves)")
    if named:
        raise Stopped("local state: named workspaces exist in terraform.tfstate.d (only the default workspace moves: move or delete them first)")


def read_local(settings: Settings) -> tuple[bytes, Fingerprint]:
    """The local state of the stack as bytes, or a stop. A switched backend, a named workspace, a missing, empty or invalid file all stop here."""
    if backend_switched(settings):
        raise Stopped("local state: backend already switched")
    refuse_named_workspaces(settings)
    if not settings.local_state.is_file():
        raise Stopped("local state: missing")
    data = settings.local_state.read_bytes()
    if not data.strip():
        raise Stopped("local state: empty")
    found = fingerprint(data)
    if found is None:
        raise Stopped("local state: invalid")
    if (settings.folder / ".terraform.tfstate.lock.info").exists():
        raise Stopped("local state: a local lock is held")
    say("local state", f"ok ({found.text()})")
    return data, found


def preflight(settings: Settings, bucket: Bucket, data: bytes) -> str:
    """The read-only checks. Returns what the remote key holds: ``absent`` or ``identical``; any other answer stops."""
    bucket.identity()
    bucket.versioning()
    bucket.policy()
    bucket.lifecycle()
    key = state_key(settings.stack)
    if bucket.exists(f"{key}.tflock"):
        raise Stopped("remote key: locked")
    if not bucket.exists(key):
        say("remote key", "absent")
        return "absent"
    if bucket.read(key) != data:
        raise Stopped("remote key: differs from the local state")
    say("remote key", "identical")
    return "identical"


def write_private(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f".{path.name}.writing")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "wb") as handle:
        handle.write(data)
    os.replace(temporary, path)


def write_record(settings: Settings, stage: str, found: Fingerprint, digest: str) -> None:
    document = {
        "stack": settings.stack,
        "stage": stage,
        "serial": found.serial,
        "lineage": found.lineage,
        "resources": found.resources,
        "instances": found.instances,
        "sha256": digest,
        "at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    write_private(settings.record, (json.dumps(document, indent=2) + "\n").encode())


def read_record(settings: Settings) -> dict[str, Any] | None:
    if not settings.record.is_file():
        return None
    try:
        document = json.loads(settings.record.read_text(encoding="utf-8"))
    except (ValueError, OSError):
        raise Stopped("record: cannot be read") from None
    return document if isinstance(document, dict) else None


def command_backend(settings: Settings) -> None:
    path = settings.folder / "backend.tf"
    wanted = backend_text(settings.stack)
    if path.exists():
        if path.read_text(encoding="utf-8") != wanted:
            raise Stopped("backend: differs from the generated text; no file was changed")
        say("backend", "unchanged")
        return
    path.write_text(wanted, encoding="utf-8")
    say("backend", "written")


def command_check(settings: Settings, loopback: bool) -> None:
    record = read_record(settings)
    if record is not None and record.get("stage") in MOVED and backend_switched(settings):
        # A run that stopped after the switch: the local state is empty by design and ``migrate`` resumes from the record, so only the identity is checked here.
        Bucket(settings, loopback).identity()
        say("check", f"resume (the backend is switched and the record is {record['stage']}; run the plan and migrate steps again to finish)")
        return
    data, _ = read_local(settings)
    preflight(settings, Bucket(settings, loopback), data)
    say("check", "ok")


def changes_of(plan: dict[str, Any]) -> list[str]:
    """The sorted change list of a saved plan: every resource change and every output change that is not a no-op or a read."""
    lines = []
    for change in plan.get("resource_changes", []):
        actions = change.get("change", {}).get("actions", [])
        if actions not in (["no-op"], ["read"]):
            lines.append(f"{change.get('address', '?')}: {'+'.join(actions)}")
    for name, change in plan.get("output_changes", {}).items():
        actions = change.get("actions", [])
        if actions not in (["no-op"], ["read"]):
            lines.append(f"output.{name}: {'+'.join(actions)}")
    return sorted(lines)


def approved_state_admin(settings: Settings, phase: str) -> str:
    """The state administrator the owner approved for the storage stack, or a stop: every storage plan carries it once the protection is on."""
    try:
        principal = read_state_protection(settings.root / STATE_PROTECTION_RECORD, deployment_digest(settings.bucket, settings.account))
    except Refused:
        raise Stopped(f"plan {phase}: the approved state protection inputs are not valid (repair {STATE_PROTECTION_RECORD})") from None
    if principal is None:
        raise Stopped(f"plan {phase}: the approved state protection inputs are not recorded as verified (run state_prefix_apply.sh first)")
    return principal


def carries_state_inputs(plan: dict[str, Any], principal: str) -> bool:
    """True when the plan was made with the state prefix on and the approved administrator: a plan without them would remove the bucket's state statements."""
    variables = plan.get("variables", {})
    enabled = variables.get("terraform_state_enabled", {}).get("value")
    names = variables.get("terraform_state_admin_principals", {}).get("value")
    return enabled is True and names == [principal]


def command_plan(settings: Settings, phase: str) -> None:
    """Plan through the project wrapper (it renders the inputs and verifies the identity) and keep only the sorted change list."""
    record = read_record(settings)
    if phase == "before" and record is not None and record.get("stage") in MOVED:
        if settings.changes("before").is_file():
            say("plan before", "kept (the run stopped after the copy, so the list from before the move stands)")
            return
        if backend_switched(settings):
            raise Stopped(
                "plan before: the saved list from before the move is missing and the backend is switched (restore the original list from the record folder)"
            )
    principal = approved_state_admin(settings, phase) if settings.stack == "storage" else ""
    plan_file = settings.record_dir / f"{settings.stack}_{phase}.tfplan"
    settings.record_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    environment = {
        **os.environ,
        "WRAPPER_STACK": next(iter(STACKS[settings.stack].wrapper), ""),
        "WRAPPER_STATE_ADMIN": principal,
        "WRAPPER_PLAN": str(plan_file),
    }
    try:
        result = run_command("bash", ["-c", WRAPPER_SCRIPT], cwd=settings.root, env=environment, timeout=WRAPPER_SECONDS)
    except (OSError, TimeoutExpired):
        raise Stopped(f"plan {phase}: the plan did not finish") from None
    try:
        if result.returncode not in (0, 2):
            raise Stopped(f"plan {phase}: failed")
        code, output = Terraform(settings).call(["show", "-json", str(plan_file)])
        try:
            plan = json.loads(output) if code == 0 else None
        except ValueError:
            plan = None
        if not isinstance(plan, dict):
            raise Stopped(f"plan {phase}: the plan could not be read")
        if principal and not carries_state_inputs(plan, principal):
            raise Stopped(f"plan {phase}: the plan does not carry the approved state protection inputs (it would remove the state grants of the bucket)")
        lines = changes_of(plan)
        if result.returncode == 2 and not lines:
            raise Stopped(f"plan {phase}: reported changes that the change list does not show")
    finally:
        plan_file.unlink(missing_ok=True)
    write_private(settings.changes(phase), "".join(f"{line}\n" for line in lines).encode())
    say(f"plan {phase}", "no change" if not lines else f"{len(lines)} change(s) (list in {settings.changes(phase).relative_to(settings.root)})")


def has_unknown(value: object) -> bool:
    """True when a plan's ``after_unknown`` structure marks any value as not yet known."""
    if isinstance(value, dict):
        return any(has_unknown(item) for item in value.values())
    if isinstance(value, list):
        return any(has_unknown(item) for item in value)
    return value is True


class Approval(NamedTuple):
    """What a plan of the prefix change is compared with: the bucket, the project user and the ARN of the state administrator (None when none was named)."""

    bucket: str
    user: str
    administrator: str | None


def delta_policy(change: dict[str, Any], approval: Approval) -> str | None:
    """Why the plan's entry for the bucket policy is not the prefix change, or None. An update and an entry held as no change alike must plan exactly the policy
    of ``infra/main.tf`` for the administrator; an update must also leave every statement but those of the state switch, and every other attribute, as it was.
    Both policies are compared in canonical form."""
    before, after = change.get("before"), change.get("after")
    if not isinstance(before, dict) or not isinstance(after, dict) or has_unknown(change.get("after_unknown")):
        return "its before and after cannot be compared"
    text = after.get("policy")
    if not isinstance(text, str):
        return "its policy cannot be read"
    if change.get("actions") != ["no-op"]:
        held = before.get("policy")
        if not isinstance(held, str):
            return "its policy cannot be read"
        try:
            old, new = normal_policy(held), normal_policy(text)
        except Unmappable as problem:
            return f"its policy cannot be mapped exactly: {problem}"
        allowed = (*STATE_SIDS, *SAVED_PLAN_STATEMENTS)
        kept_old = {sid: statement for sid, statement in old.statements.items() if sid not in allowed}
        kept_new = {sid: statement for sid, statement in new.statements.items() if sid not in allowed}
        if (old.version, old.identifier, kept_old) != (new.version, new.identifier, kept_new):
            return "a statement other than the state statements changes"
        if {key: value for key, value in before.items() if key != "policy"} != {key: value for key, value in after.items() if key != "policy"}:
            return "an attribute other than the policy changes"
    if approval.administrator is None:
        return "its state statements cannot be compared without --state-admin"
    try:
        check_policy(text, approval.bucket, "storage", approval.user, approval.administrator)
    except Refused as refusal:
        return str(refusal)
    return None


def delta_lifecycle(change: dict[str, Any], approval: Approval) -> str | None:
    """Why the plan's entry for the lifecycle configuration is not the prefix change, or None. An update and an entry held as no change alike must plan rules
    that pass ``check_lifecycle``; an update must also leave every other rule, in canonical form, and every other attribute as it was."""
    before, after, unknown = change.get("before"), change.get("after"), change.get("after_unknown")
    if not isinstance(before, dict) or not isinstance(after, dict) or not isinstance(unknown, dict):
        return "its before and after cannot be compared"
    new = after.get("rule")
    # Terraform leaves "rule" out of after_unknown when every rule value is known (a plan made with the state inputs set): an absent key means all known.
    marks = unknown.get("rule", [{} for _ in new] if isinstance(new, list) else None)
    if not isinstance(new, list) or not isinstance(marks, list) or len(marks) != len(new) or any(not isinstance(rule, dict) for rule in new):
        return "its rules cannot be read"
    try:
        if change.get("actions") != ["no-op"]:
            old = before.get("rule")
            if not isinstance(old, list) or any(not isinstance(rule, dict) for rule in old):
                return "its rules cannot be read"
            kept_old, kept_new = (normal_rules([rule for rule in rules if rule.get("id") not in PREFIX_RULES], planned=True) for rules in (old, new))
            if Counter(kept_old) != Counter(kept_new):
                return "a rule other than the state rules changes"
            if {key: value for key, value in before.items() if key != "rule"} != {key: value for key, value in after.items() if key != "rule"}:
                return "an attribute other than the rules changes"
        if any(has_unknown(mark) for rule, mark in zip(new, marks, strict=True) if rule.get("id") not in PREFIX_RULES):
            return "a rule other than the state rules has values not known yet"
        if has_unknown({key: value for key, value in unknown.items() if key != "rule"}):
            return "an attribute other than the rules is not known yet"
        for rule, mark in zip(new, marks, strict=True):
            if rule.get("id") in PREFIX_RULES and has_unknown(mark):
                return f"lifecycle: state rule {rule['id']} has values not known yet"
        check_lifecycle(normal_rules(new, planned=True))
    except Refused as refusal:
        return str(refusal)
    return None


DELTAS: dict[str, Callable[[dict[str, Any], Approval], str | None]] = {PREFIX_POLICY: delta_policy, PREFIX_LIFECYCLE: delta_lifecycle}


def entry_problem(address: str, change: dict[str, Any], approval: Approval) -> str | None:
    """Why the plan's entry for one address of the prefix change, an update or an entry held as no change, is refused, or None."""
    rule = DELTAS.get(address)
    return rule(change, approval) if rule is not None else "no rule says what may change in it"


def keyless(address: str) -> str:
    """A plan address for a diagnostic: everything from its first instance key on is left out, because a ``for_each`` key can hold a value."""
    return address.split("[", 1)[0]


def unreviewed_changes(plan: dict[str, Any]) -> list[str]:
    """The moves, imports and output changes of a saved plan, which a check of resource actions alone does not see, named without instance keys."""
    problems = []
    for entry in plan.get("resource_changes", []):
        address = keyless(str(entry.get("address", "?")))
        if entry.get("previous_address"):
            problems.append(f"{address}: moved")
        if entry.get("change", {}).get("importing"):
            problems.append(f"{address}: imported")
    for name, change in plan.get("output_changes", {}).items():
        if change.get("actions", []) not in (["no-op"], ["read"]):
            problems.append(f"output.{name}: {'+'.join(change.get('actions', []))}")
    return problems


def plan_shape_problems(plan: dict[str, Any], updates: list[str], approval: Approval, live: frozenset[str] = frozenset()) -> list[str]:
    """Why a saved plan is not the prefix change, or an empty list: only the named updates in place, no move, no import, no output change, and for each
    update only the state statements of the bucket policy and the state rules of the lifecycle configuration differ. An address in ``live`` is one that an
    earlier apply already made: the plan must hold it as a no-op instead of an update. The bucket policy and lifecycle configuration are checked whenever the
    plan holds them as no change, whether or not the caller names them."""
    found: dict[str, dict[str, Any]] = {}
    unchanged: dict[str, dict[str, Any]] = {}
    for entry in plan.get("resource_changes", []):
        address = str(entry.get("address", "?"))
        body = entry.get("change", {})
        if body.get("actions") == ["no-op"]:
            unchanged[address] = body
        if body.get("actions", []) not in (["no-op"], ["read"]):
            found[address] = body
    problems = unreviewed_changes(plan)
    wanted = set(updates)
    problems += [f"{address}: not in the plan as a no-op" for address in sorted(live - unchanged.keys())]
    for address in sorted((live | (PREFIX_PROTECTED - set(updates))) & unchanged.keys()):
        reason = entry_problem(address, unchanged[address], approval)
        if reason:
            problems.append(f"{address}: {reason}")
    wanted -= live
    problems += [
        f"{keyless(address)}: {'+'.join(body.get('actions', []))}"
        for address, body in sorted(found.items())
        if address not in wanted or body.get("actions") != ["update"]
    ]
    problems += [f"{address}: missing" for address in sorted(wanted - found.keys())]
    for address in sorted(wanted & found.keys()):
        if found[address].get("actions") != ["update"]:
            continue
        reason = entry_problem(address, found[address], approval)
        if reason:
            problems.append(f"{address}: {reason}")
    return problems


def file_sha256(path: Path) -> str:
    try:
        return sha256(path.read_bytes())
    except OSError:
        raise Stopped("plan shape: the plan could not be read") from None


LIVE_PARTS: dict[str, Callable[[Deployment, str], None]] = {
    PREFIX_POLICY: policy_back,
    PREFIX_LIFECYCLE: lambda target, principal: lifecycle_back(target),
}


def applied_already(settings: Settings, plan: dict[str, Any], updates: list[str], administrator: str) -> frozenset[str]:
    """The named updates that a partial apply of the prefix change already made, so that the plan holds no change for them. A plan that holds every named update
    needs no record. For an update that the plan holds as no change, a pending state protection record of this administrator must be on hand (the apply started
    and its read-back never marked it verified) and the live bucket must pass the detailed check of that update. The remaining changes of the plan are then
    checked and confirmed as before."""
    held = {
        str(entry.get("address", "?")) for entry in plan.get("resource_changes", []) if entry.get("change", {}).get("actions", []) not in (["no-op"], ["read"])
    }
    omitted = sorted(set(updates) - held)
    if not omitted:
        return frozenset()
    try:
        target = load_deployment(settings.root)
        recorded = load_state_protection(settings.root / STATE_PROTECTION_RECORD, target.digest)
    except Refused as refusal:
        raise Stopped(f"plan shape: refused ({refusal})") from None
    if recorded != (administrator, PENDING):
        raise Stopped("plan shape: refused (a plan without all the updates needs a pending state protection record of this administrator)")
    live = set()
    for address in omitted:
        check = LIVE_PARTS.get(address)
        if check is None:
            continue
        try:
            check(target, administrator)
        except Refused as refusal:
            raise Stopped(f"plan shape: refused ({address}: the plan holds no change for it and the live bucket does not show it: {refusal})") from None
        live.add(address)
    return frozenset(live)


def command_approve_plan(settings: Settings, plan_file: Path, updates: list[str], administrator: str | None = None) -> None:
    """Accept a saved plan only when it is the prefix change and nothing else, and print the SHA-256 of that file for the sheet to bind its confirmation to.
    With ``administrator`` the plan may omit an update that an earlier, partial apply already made (see ``applied_already``)."""
    if administrator is not None and not owner_principal(administrator):
        raise Stopped(f"plan shape: refused (--state-admin takes {OWNER_PRINCIPAL_RULE})")
    approval = Approval(settings.bucket, settings.project_user, f"arn:aws:iam::{settings.account}:{administrator}" if administrator is not None else None)
    path = plan_file.resolve()
    digest = file_sha256(path)
    code, output = Terraform(settings).call(["show", "-json", str(path)])
    try:
        plan = json.loads(output) if code == 0 else None
    except ValueError:
        plan = None
    if not isinstance(plan, dict) or plan.get("errored") or file_sha256(path) != digest:
        raise Stopped("plan shape: the plan could not be read")
    live = applied_already(settings, plan, updates, administrator) if administrator is not None else frozenset()
    problems = plan_shape_problems(plan, updates, approval, live)
    if problems:
        raise Stopped(f"plan shape: refused ({'; '.join(problems)})")
    remaining = len(set(updates) - live)
    say("plan shape", f"ok ({remaining} updates in place, {len(live)} already live and nothing else)")
    say("plan changes", str(remaining))
    say("plan sha256", digest)


def restore(settings: Settings, terraform: Terraform, data: bytes, marker_before: bytes | None) -> bool:
    """Put the stack back as it was: no backend file, the local state with its original bytes, the backend settings Terraform cached before the switch, and a
    local command that reads the state again. Recovery is reported, and True returned, only after that command read the original state."""
    marker = marker_path(settings)
    (settings.folder / "backend.tf").unlink(missing_ok=True)
    try:
        if not settings.local_state.is_file() or settings.local_state.read_bytes() != data:
            settings.local_state.write_bytes(data)
        terraform.init(remote=False, path_style=False)
        if marker_before is None:
            marker.unlink(missing_ok=True)
        else:
            marker.write_bytes(marker_before)
    except OSError:
        say("backend", "restore failed: copy the state back from the record folder")
        return False
    raw = terraform.pull()
    if raw is None or fingerprint(raw) != fingerprint(data):
        say(
            "backend",
            "restore failed: a local command does not read the original state; copy it back from the record folder and run terraform init -reconfigure",
        )
        return False
    say("backend", "restored")
    return True


def record_fingerprint(record: dict[str, Any]) -> Fingerprint:
    try:
        return Fingerprint(record["serial"], record["lineage"], record["resources"], record["instances"])
    except KeyError:
        raise Stopped("record: cannot be read") from None


def resume_switched(settings: Settings, record: dict[str, Any], loopback: bool) -> None:
    """A run that stopped after the switch and before its last record: finish it only when the backend and the bucket still hold the recorded state."""
    expected = record_fingerprint(record)
    bucket = Bucket(settings, loopback)
    bucket.identity()
    raw = Terraform(settings).pull()
    key = state_key(settings.stack)
    if raw is None or fingerprint(raw) != expected or not bucket.exists(key) or sha256(bucket.read(key)) != record.get("sha256"):
        raise Stopped("backend: switched, but the state read through it is not the recorded one; follow the rollback in docs/terraform_state_migration.md")
    if record.get("stage") != SWITCHED:
        write_record(settings, SWITCHED, expected, str(record["sha256"]))
    say("backend", "switched (resumed from the record)")
    say("migration", f"done (serial {expected.serial}, lineage {expected.lineage}, {expected.resources} resources)")


def command_migrate(settings: Settings, loopback: bool) -> None:
    record = read_record(settings)
    if record is not None and record.get("stage") == DONE:
        raise Stopped("migration: already done for this stack")
    if record is not None and record.get("stage") in MOVED and backend_switched(settings):
        resume_switched(settings, record, loopback)
        return
    data, local = read_local(settings)
    bucket = Bucket(settings, loopback)
    remote = preflight(settings, bucket, data)
    if not settings.changes("before").is_file():
        raise Stopped("plan before: missing (run the plan step first)")
    digest = sha256(data)
    write_private(settings.backup, data)
    if sha256(settings.backup.read_bytes()) != digest:
        raise Stopped("local state: the backup in the record folder differs")
    key = state_key(settings.stack)
    if remote == "absent":
        try:
            bucket.create(key, data)
        except (BotoCoreError, ClientError, OSError):
            raise Stopped("copy: failed (nothing was written; the local state is unchanged)") from None
        copied = bucket.read(key)
        if sha256(copied) != digest or fingerprint(copied) != local:
            raise Stopped(
                "copy: mismatch (the remote object does not read back as the local state; it was left in place and an administrator removes it before a rerun)"
            )
        say("copy", f"done ({local.text()})")
    else:
        say("copy", f"adopted (the remote object is the same state; {local.text()})")
    write_record(settings, COPIED, local, digest)
    command_backend(settings)
    terraform = Terraform(settings)
    marker = marker_path(settings)
    marker_before = marker.read_bytes() if marker.is_file() else None
    pulled = None
    if terraform.init(remote=True, path_style=loopback):
        raw = terraform.pull()
        pulled = fingerprint(raw) if raw is not None else None
    if pulled != local:
        if not restore(settings, terraform, data, marker_before):
            raise Stopped(
                "backend: the state read through the backend does not equal the local state and the stack is NOT back on its local state; "
                "follow the rollback in docs/terraform_state_migration.md",
                EXIT_NOT_RESTORED,
            )
        raise Stopped("backend: the state read through the backend does not equal the local state; the stack is back on its local state")
    write_record(settings, SWITCHED, local, digest)
    say("backend", "switched")
    say("migration", f"done (serial {local.serial}, lineage {local.lineage}, {local.resources} resources)")


def command_verify(settings: Settings, loopback: bool) -> None:
    """Compare the state read through the backend and the object in the bucket with the record: serial, lineage, counts and the digest of the bytes."""
    record = read_record(settings)
    if record is None or record.get("stage") not in (SWITCHED, DONE):
        raise Stopped("verify: no record of a switched backend for this stack")
    pulled = Terraform(settings).pull()
    found = fingerprint(pulled) if pulled is not None else None
    if found != record_fingerprint(record):
        raise Stopped("verify: the state read through the backend differs from the record (serial, lineage or counts)")
    bucket = Bucket(settings, loopback)
    key = state_key(settings.stack)
    if not bucket.exists(key):
        raise Stopped("verify: the remote key is missing")
    if sha256(bucket.read(key)) != record.get("sha256"):
        raise Stopped("verify: the remote object differs from the migrated state (its digest does not equal the record)")
    if bucket.exists(f"{key}.tflock"):
        raise Stopped("verify: a lock file is left in the bucket")
    say("verify", f"equal (serial {found.serial}, {found.resources} resources)")
    before, after = settings.changes("before"), settings.changes("after")
    if not before.is_file() or not after.is_file():
        raise Stopped("plans: the plan before or the plan after is missing")
    if before.read_bytes() != after.read_bytes():
        raise Stopped("plans: differ (compare the two change lists in the record folder)")
    say("plans", "equal")
    if record["stage"] != DONE:
        write_record(settings, DONE, found, str(record["sha256"]))


def parse(arguments: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="The repository root (the E2E uses a synthetic one).")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("backend", "check", "plan", "migrate", "verify", "approve-plan"):
        command = commands.add_parser(name)
        command.add_argument("--stack", choices=sorted(STACKS), required=True)
        if name == "plan":
            command.add_argument("--phase", choices=PHASES, required=True)
        if name == "approve-plan":
            command.add_argument("--plan", type=Path, required=True, help="The saved plan to inspect.")
            command.add_argument(
                "--state-admin",
                help="The state administrator of a pending record: an update that the plan holds as no change must then already be live in the bucket.",
            )
            command.add_argument(
                "--update", action="append", required=True, metavar="ADDRESS", help="A resource address that the plan must update in place; give each one."
            )
    return parser.parse_args(arguments)


def run(arguments: list[str]) -> int:
    parsed = parse(arguments)
    try:
        settings = load_settings(parsed.root.resolve(), parsed.stack)
        loopback = endpoint_override(os.environ)
        if parsed.command == "backend":
            command_backend(settings)
        elif parsed.command == "check":
            command_check(settings, loopback)
        elif parsed.command == "plan":
            command_plan(settings, parsed.phase)
        elif parsed.command == "migrate":
            command_migrate(settings, loopback)
        elif parsed.command == "approve-plan":
            command_approve_plan(settings, parsed.plan, parsed.update, parsed.state_admin)
        else:
            command_verify(settings, loopback)
    except Stopped as stop:
        sys.stdout.write(f"{stop.line}\n")
        return stop.code
    return 0


if __name__ == "__main__":
    raise SystemExit(run(sys.argv[1:]))
