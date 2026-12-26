"""Move the Terraform state of each stack from its local file into the project bucket, once, and prove the move.

The owner runs one stack at a time (sheet: ``scripts/infrastructure/owner/state_migration.sh``). The state of a stack ends up at
``terraform_state/<stack>/terraform.tfstate`` in the project bucket with its lock file beside it (the S3 backend's own ``use_lockfile``, no DynamoDB
table). The bucket policy of the storage stack (``infra/main.tf``, switch ``terraform_state_enabled``) lets the project user touch the exact state and lock
key of each of the six stacks and keeps the iam stack's keys closed to the Terraform plan role. Every stack, the iam stack included, is moved with the project
profile of ``.env``. Run from the repository root: ``.venv/bin/python -m scripts.infrastructure.state_migration <command> --stack <stack>``.

Commands, in the order the sheet runs them:

- ``backend`` on a migrated stack and a ``migrate`` that copies take the data key only from the durable record of the data key cutover in the project
  bucket (``data_key_cutover``): ``DATA_KEY_ARN`` must be the recorded key, or unset while the recorded stage is ``pre-key``, and no record at all is refused.
- ``backend`` writes ``infra/<stack>/backend.tf`` (partial: the key and the lock file; the bucket, the region and the profile come from the init options,
  so nothing account-specific is committed). It sets ``encrypt = true`` and the init passes ``kms_key_id`` (the data key, from ``DATA_KEY_ARN``) once the key
  exists, so every state and lock write names SSE-KMS with the data key, which the bucket policy requires of every write (before the key exists the init names
  no key and the writes are SSE-S3, which the policy allows until the cutover turns the requirement on). The file the earlier generator wrote (the same text
  without ``encrypt = true``) is upgraded in place, and a switched backend is initialized again on it and must pass the migration's verification (the recorded
  state, or a later state of it, through the backend and in the bucket). A current file whose switched backend Terraform still caches without the encryption is
  a run that stopped before its init: the retry initializes again. Any other file already there is refused,
  never overwritten. Every command refuses ``TF_CLI_ARGS*``, ``TF_DATA_DIR`` and ``TF_WORKSPACE`` before it writes anything.
- Every step reads the migration record against its closed schema (exactly its eight fields, a known stage, whole serial and counts at or above 0, a
  non-empty lineage, the stack's own name, a 64-character lowercase hexadecimal digest, no key written twice) and refuses a record that fails it before it
  writes anything. ``check``, ``plan --phase before`` and ``migrate`` admit a local state only when Terraform reads its exact bytes back as the same document
  and the migration record built from it passes that same parse and schema (an empty lineage is refused here, before any write). Every step reads only
  regular files: the kind of each input is checked by lstat before the open (one symbolic link to a regular file is followed), the open does not wait and the
  opened file is checked again before the read, so a named pipe, a socket, a folder or a link to any of them stops the step by name without blocking. Every
  step that runs Terraform first admits the stack-folder paths that its Terraform calls open (``admit_stack_folder``: the configuration and variables files,
  ``.terraform`` and the files in it, the lock file, the local state, the workspace folder and the local lock, each only for the calls that open it) the same
  way, before it writes anything or starts Terraform; a path no call of the step opens is never judged. ``plan`` also admits, the same way, every ``*.tf``
  entry the jobs renderer reads (and the services renderer when ``project_name`` is not the default), the services image record when the jobs selection needs
  an image, the files the IAM renderer reads, and, for every other stack whose outputs it reads, the paths ``terraform output`` opens there in two passes:
  pass 1 admits every dependency's stack folder, backend marker path, and shared paths with no content read, then pass 2 reads each backend marker and,
  when unswitched, refuses a selected named workspace and admits the local state, so the marker and the selected workspace are the only reads of another
  stack that can come before a backend-specific refusal. A stack folder that ``plan`` reads must be a real folder (its own, each dependency's and the
  services folder for the image record), and the wrapper runs with ``TF_WORKSPACE=default``.
  Before its first write each step checks the paths it
  will write in the branch it takes, and only those: the record folder is a folder, each file it replaces is absent or a file, each file written in place (a
  temporary name, the saved plan, backend.tf, the backend settings Terraform cached) is absent or a regular file and never a link, and ``.terraform`` is a
  folder or absent. Every restore puts back the exact bytes, or the absence, found before the step. backend.tf may use LF or CRLF line endings; CR-only text,
  which Terraform refuses, is refused.
- ``check`` reads only: the identity of the profile, the local state (only the default workspace moves: a named local workspace is refused), the
  version history of the bucket, its policy (each statement whole, as ``infra/main.tf`` writes it with the state prefix on for the administrator of the
  verified state protection record), the two state lifecycle rules (replaced state versions and saved plans, each whole as ``infra/main.tf`` writes it, and no
  other rule that expires state or its replaced versions sooner) and the remote key and its lock.
- ``plan --phase before|after`` runs the project wrapper's plan, keeps the sorted change list (resources and outputs) in the record folder and deletes the
  plan file (it holds values). The storage plan carries the approved state administrator (``plans/state_migration/state_protection.json``, kept by the
  prefix apply) and is refused when it does not. A run that stopped after the copy keeps its plan before. At the recorded stage ``pre-key`` the plans of the
  storage and jobs stacks take the wrapper's ``--before-data-key``, because their committed inputs otherwise need a key that does not exist yet. The iam
  stack has no such plan: its render needs the key, so it moves once the stage ``key`` is recorded (its render refuses before).
- ``approve-plan`` follows at most one symbolic link to the saved plan (a chain is refused), reads its JSON and passes only when its resource changes are
  exactly the named ``--update`` addresses, each as an update in place, and the planned bucket policy is exactly the one of ``infra/main.tf`` for the
  administrator that ``--state-admin`` names (the prefix sheet runs it before its question; without it no plan of the bucket policy passes). Beside the
  statements of the state prefix the policy may hold only those of the data key and of the access logs that the recorded cutover stage allows, each whole
  (``data_key_cutover.policy_additions``); ``check`` reads the live policy by the same rule. With a pending
  record of that administrator, an update that a partial apply already made may be missing from the plan when the live bucket shows it; ``plan changes: N``
  tells the owner how many changes remain (0 when only the read-back failed).
- ``migrate`` needs the plan before, runs the check, backs up the local state, copies it with a write that refuses an existing key, reads it back and compares
  the bytes, switches the backend with ``terraform init -reconfigure`` (equal states, so Terraform moves nothing itself and empties the local file) and reads
  the state back through the backend. The serial, the lineage and the resource count must equal the local ones at every step. Every comparison of two state
  documents compares every value exactly (numbers as written; only the order of the ``check_results``, which Terraform writes anew on each read, does not
  count). Only ``terraform_version``, which Terraform rewrites to its own version on every read, passes
  by the project's version rule (stricter than Terraform's own reads): the same major and minor version, the reading version at or above the writing one; a
  local state outside it is refused before any copy. A stop before the switch leaves the local state and the stack folder as they were. A failed read puts
  back the local file and the backend settings Terraform cached, reports recovery only after a local command read the original state with no backend file,
  and then puts backend.tf back as the step found it (absent, or an accepted earlier file byte for byte). ``migrate`` builds both records it writes before
  its first write. A run that stopped after the switch resumes from its record (``copied`` or ``switched``) when the backend and the bucket still hold the
  recorded state. It records ``switched``, never ``done``.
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
import re
import stat
import sys
import tempfile
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NamedTuple, NoReturn
from urllib.parse import urlsplit

import boto3
from botocore.config import Config

from scripts import data_key
from scripts.infrastructure import data_key_cutover
from scripts.infrastructure.aws_answers import body_bytes, mapping, member, optional_member, refusal_code, refused
from scripts.infrastructure.data_key_cutover import has_unknown
from scripts.infrastructure.render_jobs_config import outputs_read
from scripts.infrastructure.render_project_config import (
    BRONZE_TABLES_PATH,
    OWNER_PRINCIPAL_RULE,
    PREPARATION_PATH,
    ConfigurationError,
    load_configuration,
    load_preparation,
    owner_principal,
)
from scripts.infrastructure.stack_settings import DEFAULT_PROJECT, SELECTION_SETTINGS, needed_images, renderer_files, terraform_default
from scripts.infrastructure.state_protection import (
    LIFECYCLE_RULE,
    ONE_REQUEST,
    PENDING,
    SAVED_PLANS_RULE,
    STATE_PREFIX,
    STATE_SIDS,
    STATE_STACKS,
    Additions,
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
# A release of Terraform as it writes ``terraform_version`` into a state: major, minor and patch, ASCII digits, no leading zeros.
RELEASE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
WRAPPER_SCRIPT = (
    'options=(); [ -z "$WRAPPER_STACK" ] || options+=("$WRAPPER_STACK"); '
    '[ -z "$WRAPPER_STATE_ADMIN" ] || options+=(--state-admin "$WRAPPER_STATE_ADMIN"); '
    '[ -z "$WRAPPER_BEFORE_DATA_KEY" ] || options+=(--before-data-key); '
    'exec bash scripts/infrastructure/terraform.sh "${options[@]}" plan -detailed-exitcode -out "$WRAPPER_PLAN"'
)
SAVED_PLAN_STATEMENTS = (
    "ProjectUserReadsSavedPlans",
    "DenySavedPlansToEveryoneElse",
    "DenySavedPlanWritesExceptThePlanRole",
    "DenyThePlanRoleAnythingButSavingPlans",
)
WORKSPACE_NAME = re.compile(r"[A-Za-z0-9_.~-]{1,90}")
PREFIX_POLICY = "aws_s3_bucket_policy.tls"
PREFIX_LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
PREFIX_PROTECTED = frozenset({PREFIX_POLICY, PREFIX_LIFECYCLE})
PREFIX_RULES = (LIFECYCLE_RULE, SAVED_PLANS_RULE)
# The stacks whose inputs hold the data key or whose plan creates it and that move before the key exists: their plans then take --before-data-key of the
# wrapper. The iam stack moves after the key (its render refuses without it).
KEYED_PLANS = ("storage", "jobs")
PHASES = ("before", "after")
COPIED, SWITCHED, DONE = "copied", "switched", "done"
MOVED = (COPIED, SWITCHED)
STAGES = (COPIED, SWITCHED, DONE)
RECORD_FIELDS = frozenset({"stack", "stage", "serial", "lineage", "resources", "instances", "sha256", "at"})
DIGEST = re.compile(r"[0-9a-f]{64}")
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
    """The backend block of one stack. The location (bucket, region, profile) and the data key (``kms_key_id``) are passed to ``terraform init``, so no account
    value is committed. ``encrypt = true`` makes every state and lock write name an encryption: SSE-KMS with the data key once the init names it, and the bucket
    policy denies a write that names none."""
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


def earlier_backend_text(stack: str) -> str:
    """The backend block the earlier generator wrote, byte for byte: the same text without ``encrypt = true``, so a write named no encryption."""
    return backend_text(stack).replace("    encrypt              = true\n", "", 1)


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


@dataclass(frozen=True)
class JsonNumber:
    """A JSON number kept as the text it was written with: no parse rounds it, and it equals only a number written alike, never a string or a Boolean."""

    text: str


def no_constant(name: str) -> NoReturn:
    raise ValueError(f"{name} is not a JSON number")


def unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """One JSON object whose keys are all distinct: a key written twice would let the parse keep one value and hide the other."""
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("a JSON object holds a key twice")
    return dict(pairs)


def exact_problem(data: bytes) -> str | None:
    """Why ``data`` is not one exact JSON document (``exact_document``), named without any of its values, or None when it is one."""
    try:
        json.loads(data, parse_float=JsonNumber, parse_int=JsonNumber, parse_constant=no_constant, object_pairs_hook=unique_keys)
    except RecursionError:
        return "the JSON nests too deep"
    except ValueError as error:
        if "holds a key twice" in str(error):
            return "a JSON object holds a key twice"
        if "is not a JSON number" in str(error):
            return "a number that JSON does not allow (NaN or Infinity)"
        return "it is not JSON"
    return None


def exact_document(data: bytes) -> object | None:
    """A JSON document with every number kept exactly as written, or None when it is not JSON or an object holds a key twice. Objects compare by their
    keys, so only the layout and the key order may differ between two documents that compare equal."""
    try:
        return json.loads(data, parse_float=JsonNumber, parse_int=JsonNumber, parse_constant=no_constant, object_pairs_hook=unique_keys)
    except (ValueError, RecursionError):
        return None


def readable_version(written: object, reading: object) -> bool:
    """The project's rule for the ``terraform_version`` that Terraform rewrites on every read of a state: the reading version has the major and minor
    version of the version that wrote the state and a patch at or above it. Terraform itself reads more (other minor versions and later patches); the
    migration refuses those before it copies anything. Any other pair passes only when the two values are equal."""
    if written == reading:
        return True
    if not isinstance(written, str) or not isinstance(reading, str):
        return False
    stored, found = RELEASE.fullmatch(written), RELEASE.fullmatch(reading)
    if stored is None or found is None:
        return False
    # Each part has no leading zero (RELEASE), so (length, text) orders the parts as numbers without an integer parse, whose digit limit raises.
    (stored_major, stored_minor, stored_patch), (found_major, found_minor, found_patch) = (
        tuple((len(part), part) for part in match.groups()) for match in (stored, found)
    )
    return (stored_major, stored_minor) == (found_major, found_minor) and found_patch >= stored_patch


def ordered_checks(results: object) -> object:
    """The ``check_results`` of a state in one fixed order. Terraform writes its entries, and the objects of each entry, in a new random order on every write,
    so their order says nothing. Nothing is dropped: an entry that is missing, changed or written twice still differs."""
    if not isinstance(results, list):
        return results
    entries = [{**entry, "objects": ordered_checks(entry["objects"])} if isinstance(entry, dict) and "objects" in entry else entry for entry in results]
    return sorted(entries, key=lambda entry: json.dumps(entry, sort_keys=True, default=repr))


def same_state(written: bytes, read: bytes) -> bool:
    """Whether ``read``, a state read through Terraform, is the state document ``written`` holds: every field equal and every number exactly as written. Two
    things that Terraform itself writes anew on each read are compared by their own rule: ``terraform_version`` passes by the project's version rule
    (``readable_version``) and the order of the ``check_results`` does not count (``ordered_checks``)."""
    stored, found = exact_document(written), exact_document(read)
    if not isinstance(stored, dict) or not isinstance(found, dict):
        return False
    if ("terraform_version" in stored) != ("terraform_version" in found):
        return False
    stored_version, found_version = stored.pop("terraform_version", None), found.pop("terraform_version", None)
    for document in (stored, found):
        if "check_results" in document:
            document["check_results"] = ordered_checks(document["check_results"])
    return stored == found and readable_version(stored_version, found_version)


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
    project_name: str = DEFAULT_PROJECT
    data_key_arn: str = ""
    environment: str = ""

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
    key = os.environ.get(data_key.VARIABLE, "")
    if key and not (data_key.KEY_ARN.fullmatch(key) and key.startswith(f"arn:aws:kms:{storage['aws_region']}:{storage['expected_account_id']}:key/")):
        raise Stopped(f"settings: {data_key.VARIABLE} is not a key of the project account and region")
    return Settings(
        stack=stack,
        profile=storage["aws_profile"],
        region=storage["aws_region"],
        bucket=storage["data_bucket_name"],
        account=storage["expected_account_id"],
        project_user=f"arn:aws:iam::{storage['expected_account_id']}:user/{storage['aws_profile']}",
        root=root,
        project_name=storage["project_name"],
        data_key_arn=key,
        environment=storage["environment"],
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
    """The caller's environment without the AWS identity variables (the profile is an option), refusing injected Terraform arguments and the variables that
    move Terraform's data folder or workspace: the steps read the cached backend settings in the stack folder's own ``.terraform`` and the default workspace."""
    environment = {name: value for name, value in os.environ.items() if name not in SCRUBBED}
    for name in environment:
        if name == "TF_CLI_ARGS" or name.startswith("TF_CLI_ARGS_"):
            raise Stopped(f"terraform: unset {name}; pass Terraform options explicitly")
        if name in ("TF_DATA_DIR", "TF_WORKSPACE"):
            raise Stopped(f"terraform: unset {name}; the steps read only the stack folder's own .terraform and the default workspace")
    return environment


class Terraform:
    """The Terraform calls of one stack folder, each with a deadline."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.environment = terraform_environment()

    def call(self, arguments: list[str], seconds: int = TERRAFORM_SECONDS, folder: Path | None = None) -> tuple[int, str]:
        try:
            result = run_command("terraform", [f"-chdir={folder or self.settings.folder}", *arguments], env=self.environment, timeout=seconds)
        except (OSError, TimeoutExpired):
            return 1, ""
        return result.returncode, result.stdout

    def cached_key(self) -> str | None:
        """The ``kms_key_id`` of the S3 backend that the stack folder's cached settings name, or None: no cache, another backend or no key."""
        try:
            document = json.loads((self.settings.folder / ".terraform" / "terraform.tfstate").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        backend = document.get("backend") if isinstance(document, dict) else None
        config = backend.get("config") if isinstance(backend, dict) and backend.get("type") == "s3" else None
        key = config.get("kms_key_id") if isinstance(config, dict) else None
        return key if isinstance(key, str) and key else None

    def init(self, remote: bool, path_style: bool) -> bool:
        """Initialize the stack folder's backend. A remote backend that names a data key is initialized again only with that key in ``DATA_KEY_ARN``, and a
        remote init counts only when the cached settings it leaves name the given key (or no key, while none is given)."""
        options = ["init", "-reconfigure", "-input=false", "-no-color", "-lockfile=readonly"]
        if remote:
            settings = self.settings
            keyed = self.cached_key()
            if keyed is not None and keyed != settings.data_key_arn:
                raise Stopped(
                    f"backend: the backend of this stack names a data key and {data_key.VARIABLE} is unset or names another key; "
                    "set it to the storage output data_key_arn and run the step again"
                )
            options += [f"-backend-config=bucket={settings.bucket}", f"-backend-config=region={settings.region}", f"-backend-config=profile={settings.profile}"]
            if settings.data_key_arn:
                options.append(f"-backend-config=kms_key_id={settings.data_key_arn}")
            if path_style:
                options.append("-backend-config=use_path_style=true")
        if self.call(options)[0] != 0:
            return False
        return not remote or self.cached_key() == (self.settings.data_key_arn or None)

    def version(self) -> str | None:
        """The version of the Terraform that runs the steps (``terraform version -json``), or None when it cannot be read."""
        code, output = self.call(["version", "-json"])
        try:
            found = json.loads(output).get("terraform_version") if code == 0 else None
        except (ValueError, AttributeError):
            return None
        return found if isinstance(found, str) and RELEASE.fullmatch(found) else None

    def pull(self) -> bytes | None:
        code, output = self.call(["state", "pull"])
        return output.encode() if code == 0 else None

    def read_back(self, data: bytes) -> bytes | None:
        """The state ``data`` as Terraform reads it with the local backend, or None when Terraform cannot read it: ``terraform state pull`` in a private
        scratch folder that holds only these bytes, so the stack's backend file and cached settings take no part and nothing in the stack folder changes."""
        with tempfile.TemporaryDirectory(prefix="state_admission_") as scratch:
            write_private(Path(scratch) / "terraform.tfstate", data)
            code, output = self.call(["state", "pull"], folder=Path(scratch))
        return output.encode() if code == 0 else None


class Bucket:
    """The S3 and STS calls of one stack, signed by its profile. A failed call raises Stopped with a status word and never prints the AWS answer."""

    def __init__(self, settings: Settings, loopback: bool) -> None:
        self.settings = settings
        self.loopback = loopback
        session = boto3.Session(profile_name=settings.profile, region_name=settings.region)
        config = LOOPBACK_CONFIG if loopback else CLIENT_CONFIG
        self.s3 = session.client("s3", config=config)
        self.writer = session.client("s3", config=config.merge(ONE_REQUEST))  # a repeat of a conditional write could meet the object of its own first try
        self.sts = session.client("sts", config=CLIENT_CONFIG)

    def identity(self) -> None:
        try:
            answer = self.sts.get_caller_identity()
            account, arn = member(answer, "Account", str), member(answer, "Arn", str)
        except Exception:
            raise Stopped("identity: refused (the profile could not sign in)") from None
        settings = self.settings
        if (account, arn) != (settings.account, settings.project_user):
            raise Stopped("identity: refused (not the expected principal of this stack in the configured account)")
        say("identity", "ok")

    def versioning(self) -> None:
        try:
            status = optional_member(self.s3.get_bucket_versioning(Bucket=self.settings.bucket), "Status", str)  # left out while it was never enabled
        except Exception:
            raise Stopped("bucket versioning: could not be read") from None
        if status != "Enabled":
            raise Stopped("bucket versioning: not enabled")
        say("bucket versioning", "on")

    def policy(self) -> None:
        """Read the bucket policy and refuse unless it is the one ``infra/main.tf`` writes with the state prefix on for the administrator of the verified state
        protection record (the comparator of plan approval), beside the statements of the data key and of the access logs that the recorded cutover stage
        allows. The administrator, the key and the reader are never taken from the live policy."""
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
            additions = policy_additions(settings, text)
            check_policy(text, settings.bucket, settings.stack, settings.project_user, f"arn:aws:iam::{settings.account}:{principal}", additions)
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
            mapping(self.s3.head_object(Bucket=self.settings.bucket, Key=key))
        except Exception as error:
            if refusal_code(error) in ("404", "NoSuchKey", "NotFound"):
                return False
            raise Stopped("remote key: could not be read") from None
        return True

    def read(self, key: str) -> bytes:
        try:
            return body_bytes(self.s3.get_object(Bucket=self.settings.bucket, Key=key))
        except Exception:
            raise Stopped("remote key: could not be read") from None

    def create(self, key: str, data: bytes) -> None:
        """Write the object only when the key does not exist (a conditional write). It names the data key once ``DATA_KEY_ARN`` holds it (the bucket policy
        denies a write that does not once the cutover requires it); the migration runs before the key exists, so a run without the key writes SSE-S3. Only a
        refusal of S3 and a request that was never sent show that nothing was written."""
        naming = data_key.put_arguments({data_key.VARIABLE: self.settings.data_key_arn}) if self.settings.data_key_arn else {}
        try:
            mapping(self.writer.put_object(Bucket=self.settings.bucket, Key=key, Body=data, IfNoneMatch="*", **naming))
        except Exception as error:
            if refused(error):
                raise Stopped("copy: failed (nothing was written; the local state is unchanged)") from None
            raise Stopped(
                "copy: unconfirmed (it got no answer that shows its outcome, so the object may exist; the local state is unchanged; run the step again)"
            ) from None


def policy_additions(settings: Settings, text: str) -> Additions:
    """The statements of the data key and of the access logs that the bucket policy ``text`` may hold (``data_key_cutover.policy_additions``)."""
    return data_key_cutover.policy_additions(settings.root, Deployment(settings.profile, settings.region, settings.bucket, settings.account), text)


def marker_path(settings: Settings) -> Path:
    return settings.folder / ".terraform" / "terraform.tfstate"


def entry_of(path: Path, refusal: str) -> os.stat_result | None:
    """The lstat of ``path``, or None when nothing is there; a path that cannot be looked up (a file where a folder above it belongs) stops with ``refusal``."""
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError:
        raise Stopped(refusal) from None


def regular_entry(path: Path, what: str, link: bool) -> tuple[Path, os.stat_result] | None:
    """The regular file at ``path`` and its lstat, found without opening anything, or None when nothing is there. With ``link`` one symbolic link to a
    regular file stands for that file; without it a link stops the step (the step writes the path in place, which would write through the link). Any
    other entry (a folder, a named pipe, a socket, a device, a dangling link or a link to a link) stops the step by name (``what``)."""
    refusal = f"{what} is not a readable file (remove or fix it); nothing was changed"
    entry = entry_of(path, refusal)
    if entry is None:
        return None
    if stat.S_ISLNK(entry.st_mode):
        if not link:
            raise Stopped(f"{what} is a symbolic link (put the file itself there); nothing was changed")
        path = path.parent / os.readlink(path)
        entry = entry_of(path, refusal)
    if entry is None or not stat.S_ISREG(entry.st_mode):
        raise Stopped(refusal)
    return path, entry


def found_bytes(path: Path, what: str, link: bool = True) -> bytes | None:
    """The bytes at ``path`` exactly as found, or None when nothing is there. Only a regular file is read (``regular_entry``: its kind is checked by lstat
    before the open); the open does not wait for a writer (``O_NONBLOCK``) and the opened file must be that same regular file (``fstat``) before the read.
    Anything else stops the step by name (``what``) before it writes, so a later read never meets it and a restore puts back exactly these bytes or this
    absence (``put_back``)."""
    found = regular_entry(path, what, link)
    if found is None:
        return None
    target, entry = found
    refusal = Stopped(f"{what} is not a readable file (remove or fix it); nothing was changed")
    try:
        descriptor = os.open(target, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC)
    except OSError:
        raise refusal from None
    with os.fdopen(descriptor, "rb") as handle:
        opened = os.fstat(handle.fileno())
        if not stat.S_ISREG(opened.st_mode) or (opened.st_dev, opened.st_ino) != (entry.st_dev, entry.st_ino):
            raise refusal
        try:
            return handle.read()
        except OSError:
            raise refusal from None


def put_back(path: Path, found: bytes | None) -> None:
    """Put ``path`` back as ``found_bytes`` found it: the same bytes, or absent."""
    if found is None:
        path.unlink(missing_ok=True)
    else:
        path.write_bytes(found)


def temporary_of(path: Path) -> Path:
    return path.with_name(f".{path.name}.writing")


def folder_kind(path: Path, what: str) -> None:
    """Stop by name unless ``path`` is absent or a folder (a link to a folder counts as the folder)."""
    refusal = f"{what} is not a folder (remove it); nothing was changed"
    if entry_of(path, refusal) is not None and not path.is_dir():
        raise Stopped(refusal)


def write_targets(settings: Settings, replaced: tuple[Path, ...] = (), in_place: tuple[Path, ...] = ()) -> None:
    """Check the record folder paths this step writes, and only those, before its first write: the record folder is absent or a folder, each file that
    ``write_private`` replaces is absent or a file and the temporary name it writes through, like each file written in place (the saved plan that Terraform
    writes), is absent or a regular file, never a link. Anything else would fail the write after an earlier write of the step, write through a link, or
    stop every later read."""
    folder_kind(settings.record_dir, f"record folder: {RECORD_FOLDER}")
    for path in replaced:
        regular_entry(path, f"record folder: {path.name}", link=True)
    for path in (*in_place, *(temporary_of(path) for path in replaced)):
        regular_entry(path, f"record folder: {path.name}", link=False)


def admit_root_folder(settings: Settings, reader: str = "") -> None:
    """Stop by name unless the stack folder itself is a real folder, before any path inside it is looked at. The kind is read by lstat: a link, a missing
    entry and every other kind are refused. ``reader`` begins the refusal line when the folder belongs to another stack."""
    name = STACKS[settings.stack].folder
    refusal = f"{reader}stack folder: {name} is not a folder (put the folder itself there, not a link); nothing was changed"
    entry = entry_of(settings.folder, refusal)
    if entry is None or not stat.S_ISDIR(entry.st_mode):
        raise Stopped(refusal)


def terraform_folder(settings: Settings) -> None:
    """Stop by name unless the stack folder's ``.terraform`` is absent or a folder: a file there hides the backend settings Terraform cached, so the switch
    could not be read or put back."""
    folder_kind(settings.folder / ".terraform", "local state: .terraform")


IMAGE_RECORD = Path("infra/services/images.auto.tfvars.json")
# What each Terraform call opens in the stack folder (real Terraform 1.16.4, a named pipe at the path blocks the call): ``init``, ``state pull`` and ``plan``
# read the configuration, the variables files and the backend files, ``show`` the variables files, ``.terraform``, the selected workspace, the module list and
# the lock file, ``version`` the lock file only. The local state is opened by every local call and by ``init`` on the S3 backend, the workspace folder by
# ``init`` on the S3 backend and the local lock by a local ``plan``.
BACKEND_ITEMS = ("folder", "marker", "environment", "modules", "lock")
VERSION_CALL = ("lock",)
LOCAL_READS = ("folder", "marker", "environment", "state")
SHOW_CALL = ("variables", "folder", "environment", "modules", "lock")
PULL_REMOTE_CALL = ("configuration", "variables", *BACKEND_ITEMS)
PULL_LOCAL_CALL = (*PULL_REMOTE_CALL, "state")
INIT_REMOTE_CALL = (*PULL_LOCAL_CALL, "workspaces")
PLAN_LOCAL_CALL = (*PULL_LOCAL_CALL, "local_lock")
# ``output`` in another stack's folder opens no variables file, and the local state only while that stack's backend is not switched.
OUTPUT_REMOTE_CALL = ("configuration", *BACKEND_ITEMS)
OUTPUT_LOCAL_ONLY = ("state",)
ADMITTED_ORDER = (
    "folder",
    "marker",
    "environment",
    "modules",
    "lock",
    "state",
    "workspaces",
    "local_lock",
    "configuration",
    "variables",
    "images",
)
STACK_FILES = {
    "marker": ".terraform/terraform.tfstate",
    "environment": ".terraform/environment",
    "modules": ".terraform/modules/modules.json",
    "lock": ".terraform.lock.hcl",
    "state": "terraform.tfstate",
    "local_lock": ".terraform.tfstate.lock.info",
}
STACK_FILE_NAMES = {
    "marker": "local state: the backend marker (.terraform/terraform.tfstate)",
    "environment": "local state: the selected workspace (.terraform/environment)",
    "state": "local state: terraform.tfstate",
}


def loads_configuration(name: str) -> bool:
    """Whether Terraform loads the entry as a configuration file: ``.tf`` or ``.tf.json``, not hidden, not an editor backup (``~``) and not ``#name#``."""
    ignored = name.startswith(".") or name.endswith("~") or (name.startswith("#") and name.endswith("#"))
    return not ignored and name.endswith((".tf", ".tf.json"))


def loads_variables(name: str) -> bool:
    """Whether Terraform loads the entry as a variables file: ``terraform.tfvars``, ``terraform.tfvars.json``, ``*.auto.tfvars`` or ``*.auto.tfvars.json``."""
    return name in ("terraform.tfvars", "terraform.tfvars.json") or name.endswith((".auto.tfvars", ".auto.tfvars.json"))


def listed_names(folder: Path, loaded: Callable[[str], bool]) -> list[str]:
    """The names in ``folder`` that ``loaded`` accepts, found by listing the folder (no entry is opened)."""
    try:
        return sorted(name for name in os.listdir(folder) if loaded(name))
    except FileNotFoundError:
        return []
    except OSError:
        raise Stopped("stack folder: the stack folder cannot be listed; nothing was changed") from None


def admit_stack_folder(settings: Settings, *calls: tuple[str, ...]) -> None:
    """Stop by name, before the step writes anything or starts Terraform, at the first path of the stack folder that the named Terraform calls (or the
    wrapper) open and that is not absent or of the kind the call needs: a regular file (one link to a regular file stands for it), a folder for ``.terraform``
    and the workspace folder, a regular file for each configuration and variables file the folder lists (a folder with a configuration file name is skipped by
    Terraform). The kind is read by lstat; nothing is opened. A path that none of the calls opens is never judged."""
    wanted = {item for call in calls for item in call}
    folder = settings.folder
    for item in ADMITTED_ORDER:
        if item not in wanted:
            continue
        if item == "folder":
            terraform_folder(settings)
        elif item == "workspaces":
            folder_kind(folder / "terraform.tfstate.d", "stack folder: terraform.tfstate.d")
        elif item == "images":
            regular_entry(settings.root / IMAGE_RECORD, f"image record: {IMAGE_RECORD}", link=True)
        elif item in STACK_FILES:
            regular_entry(folder / STACK_FILES[item], STACK_FILE_NAMES.get(item, f"stack folder: {STACK_FILES[item]}"), link=True)
        elif item == "configuration":
            for name in listed_names(folder, loads_configuration):
                entry = entry_of(folder / name, f"stack folder: {name} is not a readable file (remove or fix it); nothing was changed")
                if entry is not None and not stat.S_ISDIR(entry.st_mode):
                    regular_entry(folder / name, f"stack folder: {name}", link=True)
        else:
            for name in sorted({*listed_names(folder, loads_variables), "terraform.tfvars", "terraform.tfvars.json"}):
                regular_entry(folder / name, f"stack folder: {name}", link=True)


def reads_data_key(settings: Settings) -> bool:
    """Admit the files the IAM renderer reads, then say whether it reads the storage stack's key output: only with ``data_key_enabled`` in a preparation
    file it accepts. The bronze table map is read only when that file names a collection."""
    preparation, tables = (settings.root / path.relative_to(REPO_ROOT) for path in (PREPARATION_PATH, BRONZE_TABLES_PATH))
    found = found_bytes(preparation, f"IAM preparation file: {PREPARATION_PATH.relative_to(REPO_ROOT)}")
    try:
        collection = json.loads(found or b"{}").get("bronze_qualification_collection")
    except (ValueError, AttributeError):
        collection = None
    if collection:
        regular_entry(tables, f"bronze table map: {BRONZE_TABLES_PATH.relative_to(REPO_ROOT)}", link=True)
    try:
        return bool(load_preparation(settings.bucket, preparation, tables).get("data_key_enabled"))
    except ConfigurationError:
        return False


def admit_renderer_files(settings: Settings) -> None:
    """Admit every ``*.tf`` entry in ``settings.folder`` that the wrapper's renderer reads (``renderer_files``): every match, hidden names and folders
    included, must be a regular file (one link to a regular file stands for it), before any write and before any read of another stack."""
    try:
        entries = renderer_files(settings.folder)
    except OSError:
        raise Stopped("stack folder: the stack folder cannot be listed; nothing was changed") from None
    for path in entries:
        regular_entry(path, f"stack folder: {path.name}", link=True)


def renderer_reads(settings: Settings) -> tuple[str, ...]:
    """Admit the files that the wrapper's renderer of this stack reads and return the other stacks whose outputs it reads, for the invocation of
    ``command_plan`` (no preparation overrides). A renderer that would refuse its own inputs reads no output. The jobs renderer reads every ``*.tf``
    entry (``renderer_files``, hidden ones and folders included) before any image record or output, and the services renderer does the same when
    ``project_name`` is not the default project; any non-regular entry refuses before any write or read of another stack. For ``jobs``, the services image
    record is admitted only when the same ``outputs_read`` selection needs an image (``needed_images``)."""
    if settings.stack == "iam":
        return ("storage",) if reads_data_key(settings) else ()
    if settings.stack == "jobs":
        admit_renderer_files(settings)
        try:
            selection = {name: terraform_default(settings.folder, name) for name in SELECTION_SETTINGS}
        except (ConfigurationError, OSError, ValueError):
            return ()
        if needed_images(selection):
            admit_root_folder(replace(settings, stack="services"), "services image record: ")
            admit_stack_folder(settings, ("images",))
        return tuple(dict.fromkeys(outputs_read(selection).values()))
    if settings.stack == "services":
        if settings.project_name != DEFAULT_PROJECT:
            admit_renderer_files(settings)
        return ("platform",)
    return ("platform",) if settings.stack == "alerts" else ()


def before_data_key(settings: Settings) -> bool:
    """True when the plan of this stack takes ``--before-data-key``: a stack whose inputs depend on the data key, while the durable cutover record says that the
    key does not exist yet. The record is only read: a plan without one is made as it stands, and ``migrate`` refuses to copy without one."""
    if settings.stack not in KEYED_PLANS:
        return False
    try:
        found = data_key_cutover.fetch(Deployment(settings.profile, settings.region, settings.bucket, settings.account))
    except Refused as refusal:
        raise Stopped(f"plan: {refusal}; nothing was changed") from None
    return found is not None and found[0].stage == data_key_cutover.PRE_KEY


def admit_outputs(settings: Settings, stacks: tuple[str, ...], pulled: tuple[str, ...] = ()) -> None:
    """Admit the paths that ``terraform output`` opens in the folders of every dependency stack in ``stacks``, in two passes. A stack in ``pulled`` is read
    with ``terraform state pull``, which opens its variables files too.

    Pass 1 admits, for every dependency, its stack folder itself (``admit_root_folder``, before any path inside it), then its backend marker path and
    shared paths (``OUTPUT_REMOTE_CALL``) without reading any file content. Pass 2 runs only after pass 1 finished for all dependencies: it reads each
    dependency's backend marker (``backend_switched``) and, when the backend is not switched, refuses a selected named workspace and admits that
    backend's own paths (``OUTPUT_LOCAL_ONLY``: the local state of the default workspace). The marker and the selected workspace are therefore the only
    reads of another stack that can come before a backend-specific refusal.
    """
    dependencies = [replace(settings, stack=other) for other in stacks]
    for dependency in dependencies:
        try:
            admit_root_folder(dependency)
            admit_stack_folder(dependency, PULL_REMOTE_CALL if dependency.stack in pulled else OUTPUT_REMOTE_CALL)
        except Stopped as stop:
            raise Stopped(f"{dependency.stack} stack outputs: {stop.line}") from None
    for dependency in dependencies:
        try:
            if not backend_switched(dependency):
                selected = selected_workspace(dependency.folder)
                if selected not in ("", "default"):
                    named = selected if WORKSPACE_NAME.fullmatch(selected) else "with an invalid name"
                    raise Stopped(f"stack {dependency.stack} selects workspace {named}; the migration reads only the default workspace")
                admit_stack_folder(dependency, OUTPUT_LOCAL_ONLY)
        except Stopped as stop:
            raise Stopped(f"{dependency.stack} stack outputs: {stop.line}") from None


def backend_switched(settings: Settings) -> bool:
    """True when Terraform's cached backend settings of the stack folder name the S3 backend."""
    terraform_folder(settings)
    cached = found_bytes(marker_path(settings), "local state: the backend marker (.terraform/terraform.tfstate)")
    if cached is None:
        return False
    try:
        return json.loads(cached).get("backend", {}).get("type") == "s3"
    except (ValueError, AttributeError):
        raise Stopped("local state: the backend marker cannot be read") from None


def selected_workspace(folder: Path) -> str:
    """The workspace that ``.terraform/environment`` of the stack folder selects, as Terraform reads it (surrounding space removed); empty when the file
    is absent, which Terraform takes as the default workspace."""
    environment = found_bytes(folder / ".terraform" / "environment", "local state: the selected workspace (.terraform/environment)")
    try:
        return (environment or b"").decode("utf-8").strip()
    except UnicodeDecodeError:
        raise Stopped("local state: the workspaces cannot be read") from None


def refuse_named_workspaces(folder: Path) -> None:
    """Only the default workspace moves: Terraform finds named local workspaces at init and would start a state migration of its own."""
    selected = selected_workspace(folder)
    try:
        named = [path.name for path in (folder / "terraform.tfstate.d").iterdir() if path.is_dir()] if (folder / "terraform.tfstate.d").is_dir() else []
    except OSError:
        raise Stopped("local state: the workspaces cannot be read") from None
    if selected not in ("", "default"):
        raise Stopped("local state: a named workspace is selected (select the default workspace; only it moves)")
    if named:
        raise Stopped("local state: named workspaces exist in terraform.tfstate.d (only the default workspace moves: move or delete them first)")


def read_local(settings: Settings) -> tuple[bytes, Fingerprint]:
    """The local state of the stack as bytes, or a stop. A switched backend, a named workspace, a missing, empty or invalid file all stop here. The
    authority is the read-back: Terraform must read these exact bytes back as the same document (``same_state``), so a field it drops or a value it
    changes is refused before anything is written; the version and JSON checks before it name the common causes."""
    if backend_switched(settings):
        raise Stopped("local state: backend already switched")
    refuse_named_workspaces(settings.folder)
    data = found_bytes(settings.local_state, "local state: terraform.tfstate")
    if data is None:
        raise Stopped("local state: missing")
    if not data.strip():
        raise Stopped("local state: empty")
    found = fingerprint(data)
    if found is None:
        raise Stopped("local state: invalid")
    _, problem = build_record(settings, COPIED, found, sha256(data))
    if problem is not None:
        raise Stopped(f"local state: its migration record would be refused ({problem}); fix the file first, nothing was copied")
    problem = exact_problem(data)
    if problem is not None:
        raise Stopped(f"local state: {problem} (fix the file first; nothing was copied)")
    written = json.loads(data).get("terraform_version")
    reading = Terraform(settings).version()
    if reading is None:
        raise Stopped("terraform: the version of the pinned Terraform could not be read")
    if not readable_version(written, reading):
        raise Stopped(
            f"local state: written by Terraform {written if isinstance(written, str) and RELEASE.fullmatch(written) else 'of an unknown version'}, which the "
            f"project's rule does not accept for Terraform {reading} (the same major and minor version, written at or below it); nothing was copied"
        )
    if (settings.folder / ".terraform.tfstate.lock.info").exists():
        raise Stopped("local state: a local lock is held")
    pulled = Terraform(settings).read_back(data)
    if pulled is None:
        raise Stopped("local state: Terraform cannot read it (fix the file first; nothing was copied)")
    if not same_state(data, pulled):
        raise Stopped("local state: Terraform reads it back as another document (it drops or changes a field; fix the file first; nothing was copied)")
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


def build_record(settings: Settings, stage: str, found: Fingerprint, digest: str) -> tuple[bytes, str | None]:
    """The bytes of the migration record of ``stage``, and why ``read_record`` would refuse them (named without any of its values) or None: the record is
    read back here through the same parse and closed schema (``parse_record``)."""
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
    data = (json.dumps(document, indent=2) + "\n").encode()
    parsed = parse_record(settings.stack, data)
    return data, parsed if isinstance(parsed, str) else None


def new_record(settings: Settings, stage: str, found: Fingerprint, digest: str) -> bytes:
    """The bytes of the migration record of ``stage`` (``build_record``), or a stop before any write when ``read_record`` would refuse them."""
    data, problem = build_record(settings, stage, found, digest)
    if problem is not None:
        raise Stopped(f"record: the {stage} record would not be read back ({problem}); nothing was written")
    return data


def write_record(settings: Settings, stage: str, found: Fingerprint, digest: str) -> None:
    data = new_record(settings, stage, found, digest)
    write_targets(settings, replaced=(settings.record,))
    write_private(settings.record, data)


@dataclass(frozen=True)
class Record:
    """A migration record that passed the closed schema of ``read_record``: its stage, the fingerprint it holds and the SHA-256 of the migrated bytes."""

    stage: str
    found: Fingerprint
    sha256: str


def record_problem(stack: str, document: object) -> str | None:
    """Why ``document`` is not a migration record of ``stack`` as ``write_record`` writes it, named without any of its values, or None."""
    if not isinstance(document, dict):
        return "it is not a JSON object"
    if set(document) != RECORD_FIELDS:
        return f"its fields are not exactly {', '.join(sorted(RECORD_FIELDS))}"
    if document["stack"] != stack:
        return "it is the record of another stack"
    if not isinstance(document["stage"], str) or document["stage"] not in STAGES:
        return f"the stage is not one of {', '.join(STAGES)}"
    if any(type(document[name]) is not int or document[name] < 0 for name in ("serial", "resources", "instances")):
        return "the serial and the counts are not whole numbers at or above 0"
    if not isinstance(document["lineage"], str) or not document["lineage"]:
        return "the lineage is not a non-empty text"
    if not isinstance(document["sha256"], str) or not DIGEST.fullmatch(document["sha256"]):
        return "the digest is not 64 lowercase hexadecimal characters"
    if not isinstance(document["at"], str) or not document["at"]:
        return "the time is not a non-empty text"
    return None


def parse_record(stack: str, data: bytes) -> Record | str:
    """The migration record of ``stack`` that ``data`` holds, or why it is not one (named without any of its values): a parse that refuses a key written
    twice and NaN or Infinity, then the closed schema (``record_problem``). Every record read goes through it, and every record built (``build_record``)."""
    try:
        document = json.loads(data, parse_constant=no_constant, object_pairs_hook=unique_keys)
    except (ValueError, RecursionError):
        return "it is not JSON or a key is written twice"
    problem = record_problem(stack, document)
    if problem is not None:
        return problem
    found = Fingerprint(document["serial"], document["lineage"], document["resources"], document["instances"])
    return Record(document["stage"], found, document["sha256"])


def read_record(settings: Settings) -> Record | None:
    """The migration record of the stack, or None when there is none. Every step reads it here and only after it passed ``parse_record``, so a hand-edited
    record, or a folder where the record belongs, stops the step by name before it writes anything."""
    data = found_bytes(settings.record, "record: the record")
    if data is None:
        return None
    parsed = parse_record(settings.stack, data)
    if isinstance(parsed, str):
        raise Stopped(f"record: cannot be read ({parsed}); fix or remove it, nothing was changed")
    return parsed


def require_recorded_key(settings: Settings) -> None:
    """Stop unless the durable cutover record in the project bucket allows this run: a record of the stage pre-key with ``DATA_KEY_ARN`` unset, or a record of
    the key that ``DATA_KEY_ARN`` holds. The record says which key a backend of this deployment names; the environment, Terraform's cached settings and the
    cached record of the checkout do not, and both caches are gone in a fresh worktree. No record at all is a refusal."""
    try:
        held = data_key_cutover.load(settings.root, Deployment(settings.profile, settings.region, settings.bucket, settings.account))
    except Refused as refusal:
        raise Stopped(f"backend: {refusal}; nothing was changed") from None
    if held is None:
        raise Stopped(
            "backend: no data key cutover record in the project bucket or in this checkout, and a migrated backend is initialized and a state is copied only "
            "with one. Before the data key exists, record that first "
            "(python -m scripts.infrastructure.data_key_cutover record pre-key); nothing was changed"
        )
    if not held.data_key_arn and settings.data_key_arn:
        raise Stopped(
            f"backend: {data_key.VARIABLE} is set and no data key cutover record names a key; record it first "
            "(python -m scripts.infrastructure.data_key_cutover record key); nothing was changed"
        )
    if held is not None and held.data_key_arn != settings.data_key_arn:
        raise Stopped(
            f"backend: the data key cutover record names a data key and {data_key.VARIABLE} is unset or names another key; "
            "set it to the storage output data_key_arn and run the step again; nothing was changed"
        )


def command_backend(settings: Settings, loopback: bool = False) -> None:
    """Write the generated backend.tf and report done only from the end state, checked on every run. A stack with neither a record of a switched
    migration nor cached S3 settings is not migrated and has no remote state yet, so the file is its whole end state. Any other stack needs a record of its
    switched migration; whatever its stage and whether or not ``.terraform`` exists, it is initialized again on the file and is done only when the migration
    verifier finds the recorded state, or a later state of it (cutover steps 2 and 3 apply migrated stacks), through the backend and in the bucket; otherwise
    the file and the backend settings Terraform cached are put back as this run found them and the run refuses by name. The Terraform environment, the
    file and the record are checked before the file changes, and the file and the cache are put back as the exact bytes, or the absence, found."""
    path = settings.folder / "backend.tf"
    wanted = backend_text(settings.stack)
    found = backend_found(settings)
    current = None if found is None else as_read(found)
    recorded = read_record(settings)
    if not backend_switched(settings) and (recorded is None or recorded.stage not in (SWITCHED, DONE)):
        if current != wanted:
            path.write_bytes(wanted.encode())
        say("backend", {None: "written", wanted: "unchanged"}.get(current, "upgraded"))
        return
    record = switched_record(settings, "backend")
    require_recorded_key(settings)
    admit_stack_folder(settings, INIT_REMOTE_CALL)
    cached = found_bytes(marker_path(settings), "local state: the backend marker (.terraform/terraform.tfstate)", link=False)
    path.write_bytes(wanted.encode())
    try:
        problem = switched_backend_problem(settings, record, loopback)
    except Stopped as stop:
        problem = stop.line
    except BaseException:
        put_backend_back(settings, found, cached)
        raise
    if problem:
        put_backend_back(settings, found, cached)
        raise Stopped(f"backend: {problem}; backend.tf and the cached backend settings are as this run found them, run the backend step again once fixed")
    say("backend", "verified (the generated file and the migrated state read through the backend agree)")


def as_read(data: bytes) -> str | None:
    """The text Terraform reads from backend.tf bytes, with CRLF line endings read as LF, or None when the bytes are not UTF-8. A lone CR stays, so CR-only
    text, which Terraform refuses, never equals a generated text."""
    try:
        return data.decode("utf-8").replace("\r\n", "\n")
    except UnicodeDecodeError:
        return None


def backend_found(settings: Settings) -> bytes | None:
    """backend.tf exactly as found: None when absent, else its bytes when they read (``as_read``) as the generated text or the earlier generator's text; any
    other content, a symbolic link (the steps write backend.tf in place) or any other entry that is not a regular file stops the step before a file
    changes."""
    found = found_bytes(settings.folder / "backend.tf", "backend: backend.tf", link=False)
    if found is not None and as_read(found) not in (backend_text(settings.stack), earlier_backend_text(settings.stack)):
        raise Stopped("backend: differs from the generated text; no file was changed")
    return found


def switched_backend_problem(settings: Settings, record: Record, loopback: bool) -> str | None:
    """Why a switched stack is not at its end state on the generated file, or None: the init on it and the migration verifier, which accepts a later state."""
    if not Terraform(settings).init(remote=True, path_style=loopback):
        return "the init on the generated text failed"
    return migrated_state_problem(settings, record, loopback, later_applies=True)


def put_backend_back(settings: Settings, found: bytes | None, cached: bytes | None) -> None:
    """Put backend.tf and the backend settings Terraform cached back as the exact bytes, or the absence, this run found, so an ordinary Terraform command
    works as it did before."""
    put_back(settings.folder / "backend.tf", found)
    put_back(marker_path(settings), cached)


def command_check(settings: Settings, loopback: bool) -> None:
    record = read_record(settings)
    if record is not None and record.stage in MOVED and backend_switched(settings):
        # A run that stopped after the switch: the local state is empty by design and ``migrate`` resumes from the record, so only the identity is checked here.
        Bucket(settings, loopback).identity()
        say("check", f"resume (the backend is switched and the record is {record.stage}; run the plan and migrate steps again to finish)")
        return
    admit_stack_folder(settings, VERSION_CALL, LOCAL_READS)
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
    plan_file = settings.record_dir / f"{settings.stack}_{phase}.tfplan"
    kept = phase == "before" and record is not None and record.stage in MOVED
    if kept and regular_entry(settings.changes("before"), f"plan before: the change list ({settings.changes('before').name})", link=True) is not None:
        say("plan before", "kept (the run stopped after the copy, so the list from before the move stands)")
        return  # the saved list needs no stack path, so the stack folder is not judged
    admit_root_folder(settings)
    if kept and backend_switched(settings):
        raise Stopped(
            "plan before: the saved list from before the move is missing and the backend is switched (restore the original list from the record folder)"
        )
    switched = backend_switched(settings)
    admit_stack_folder(settings, (*VERSION_CALL, *(PULL_REMOTE_CALL if switched else PLAN_LOCAL_CALL), *SHOW_CALL))
    reads = renderer_reads(settings)
    pre_key = before_data_key(settings)
    admit_outputs(settings, reads, ("storage",) if pre_key else ())
    if phase == "before" and not switched:
        read_local(settings)
    principal = approved_state_admin(settings, phase) if settings.stack == "storage" else ""
    write_targets(settings, replaced=(settings.changes(phase),), in_place=(plan_file,))
    settings.record_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    environment = {
        **os.environ,
        "WRAPPER_STACK": next(iter(STACKS[settings.stack].wrapper), ""),
        "WRAPPER_STATE_ADMIN": principal,
        "WRAPPER_BEFORE_DATA_KEY": "yes" if pre_key else "",
        "WRAPPER_PLAN": str(plan_file),
        # The renderers' ``terraform output`` calls inherit this, so they read the default workspace's state, the one the admission judged.
        "TF_WORKSPACE": "default",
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


class Approval(NamedTuple):
    """What a plan of the prefix change is compared with: the bucket, the project user, the ARN of the state administrator (None when none was named) and the
    statements of the data key and of the access logs that the planned policy may hold beside those of the state prefix (``policy_additions``)."""

    bucket: str
    user: str
    administrator: str | None
    additions: Additions = ()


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
        check_policy(text, approval.bucket, "storage", approval.user, approval.administrator, approval.additions)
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


def planned_policy(plan: dict[str, Any]) -> str:
    """The bucket policy that a saved plan holds after it, or an empty text when it holds none that can be read (``delta_policy`` refuses such an entry)."""
    for entry in plan.get("resource_changes", []):
        after = entry.get("change", {}).get("after") if entry.get("address") == PREFIX_POLICY else None
        if isinstance(after, dict) and isinstance(after.get("policy"), str):
            return str(after["policy"])
    return ""


def file_sha256(path: Path) -> str:
    data = found_bytes(path, "plan shape: the plan")
    if data is None:
        raise Stopped("plan shape: the plan could not be read")
    return sha256(data)


LIVE_PARTS: dict[str, Callable[[Deployment, str, Path], None]] = {
    PREFIX_POLICY: policy_back,
    PREFIX_LIFECYCLE: lambda target, principal, root: lifecycle_back(target),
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
            check(target, administrator, settings.root)
        except Refused as refusal:
            raise Stopped(f"plan shape: refused ({address}: the plan holds no change for it and the live bucket does not show it: {refusal})") from None
        live.add(address)
    return frozenset(live)


def command_approve_plan(settings: Settings, plan_file: Path, updates: list[str], administrator: str | None = None) -> None:
    """Accept a saved plan only when it is the prefix change and nothing else, and print the SHA-256 of that file for the sheet to bind its confirmation to.
    With ``administrator`` the plan may omit an update that an earlier, partial apply already made (see ``applied_already``)."""
    if administrator is not None and not owner_principal(administrator):
        raise Stopped(f"plan shape: refused (--state-admin takes {OWNER_PRINCIPAL_RULE})")
    found = regular_entry(plan_file, "plan shape: the plan", link=True)
    if found is None:
        raise Stopped("plan shape: the plan could not be read")
    path = Path(os.path.abspath(found[0]))
    admit_stack_folder(settings, SHOW_CALL)
    digest = file_sha256(path)
    code, output = Terraform(settings).call(["show", "-json", str(path)])
    try:
        plan = json.loads(output) if code == 0 else None
    except ValueError:
        plan = None
    if not isinstance(plan, dict) or plan.get("errored") or file_sha256(path) != digest:
        raise Stopped("plan shape: the plan could not be read")
    live = applied_already(settings, plan, updates, administrator) if administrator is not None else frozenset()
    try:
        additions = policy_additions(settings, planned_policy(plan))
    except Refused as refusal:
        raise Stopped(f"plan shape: refused ({refusal})") from None
    approver = f"arn:aws:iam::{settings.account}:{administrator}" if administrator is not None else None
    problems = plan_shape_problems(plan, updates, Approval(settings.bucket, settings.project_user, approver, additions), live)
    if problems:
        raise Stopped(f"plan shape: refused ({'; '.join(problems)})")
    remaining = len(set(updates) - live)
    say("plan shape", f"ok ({remaining} updates in place, {len(live)} already live and nothing else)")
    say("plan changes", str(remaining))
    say("plan sha256", digest)


def restore(settings: Settings, terraform: Terraform, data: bytes, marker_before: bytes | None, backend_before: bytes | None) -> bool:
    """Put the stack back as it was: the local state with its original bytes, the backend settings Terraform cached before the switch, a local command that
    reads the state again with no backend file, then backend.tf as the exact bytes, or the absence, found before the step. Recovery is reported, and True
    returned, only after that command read the original state and backend.tf is back."""
    backend = settings.folder / "backend.tf"
    backend.unlink(missing_ok=True)
    try:
        if not settings.local_state.is_file() or settings.local_state.read_bytes() != data:
            settings.local_state.write_bytes(data)
        terraform.init(remote=False, path_style=False)
        put_back(marker_path(settings), marker_before)
    except OSError:
        say("backend", "restore failed: copy the state back from the record folder")
        return False
    raw = terraform.pull()
    if raw is None or not same_state(data, raw):
        say(
            "backend",
            "restore failed: a local command does not read the original state; copy it back from the record folder and run terraform init -reconfigure",
        )
        return False
    try:
        put_back(backend, backend_before)
    except OSError:
        say("backend", "restore failed: backend.tf could not be put back as found; the local state reads back")
        return False
    say("backend", "restored")
    return True


def resume_switched(settings: Settings, record: Record, loopback: bool) -> None:
    """A run that stopped after the switch and before its last record: finish it only when the backend and the bucket still hold the recorded state, as the
    migration verifier checks it."""
    expected = record.found
    Bucket(settings, loopback).identity()
    problem = migrated_state_problem(settings, record, loopback)
    if problem:
        raise Stopped(
            f"backend: switched, but the state read through it is not the recorded one ({problem}); follow the rollback in docs/terraform_state_migration.md"
        )
    if record.stage != SWITCHED:
        write_record(settings, SWITCHED, expected, record.sha256)
    say("backend", "switched (resumed from the record)")
    say("migration", f"done (serial {expected.serial}, lineage {expected.lineage}, {expected.resources} resources)")


def command_migrate(settings: Settings, loopback: bool) -> None:
    record = read_record(settings)
    if record is not None and record.stage == DONE:
        raise Stopped("migration: already done for this stack")
    if record is not None and record.stage in MOVED and backend_switched(settings):
        admit_stack_folder(settings, PULL_REMOTE_CALL)
        resume_switched(settings, record, loopback)
        return
    admit_stack_folder(settings, INIT_REMOTE_CALL)
    data, local = read_local(settings)
    bucket = Bucket(settings, loopback)
    remote = preflight(settings, bucket, data)
    require_recorded_key(settings)
    if regular_entry(settings.changes("before"), f"plan before: the change list ({settings.changes('before').name})", link=True) is None:
        raise Stopped("plan before: missing (run the plan step first)")
    backend_before = backend_found(settings)
    marker_before = found_bytes(marker_path(settings), "local state: the backend marker (.terraform/terraform.tfstate)", link=False)
    digest = sha256(data)
    copied_record, switched = new_record(settings, COPIED, local, digest), new_record(settings, SWITCHED, local, digest)
    write_targets(settings, replaced=(settings.backup, settings.record))
    write_private(settings.backup, data)
    if sha256(found_bytes(settings.backup, "local state: the backup") or b"") != digest:
        raise Stopped("local state: the backup in the record folder differs")
    key = state_key(settings.stack)
    if remote == "absent":
        bucket.create(key, data)
        copied = bucket.read(key)
        if sha256(copied) != digest or fingerprint(copied) != local:
            raise Stopped(
                "copy: mismatch (the remote object does not read back as the local state; it was left in place and an administrator removes it before a rerun)"
            )
        say("copy", f"done ({local.text()})")
    else:
        say("copy", f"adopted (the remote object is the same state; {local.text()})")
    write_private(settings.record, copied_record)
    command_backend(settings)
    terraform = Terraform(settings)
    pulled = terraform.pull() if terraform.init(remote=True, path_style=loopback) else None
    if pulled is None or not same_state(data, pulled):
        if not restore(settings, terraform, data, marker_before, backend_before):
            raise Stopped(
                "backend: the state read through the backend does not equal the local state and the stack is NOT back on its local state; "
                "follow the rollback in docs/terraform_state_migration.md",
                EXIT_NOT_RESTORED,
            )
        raise Stopped("backend: the state read through the backend does not equal the local state; the stack is back on its local state")
    write_private(settings.record, switched)
    say("backend", "switched")
    say("migration", f"done (serial {local.serial}, lineage {local.lineage}, {local.resources} resources)")


def switched_record(settings: Settings, step: str) -> Record:
    """The record of a migration that switched the backend of the stack, or a stop that names the step."""
    record = read_record(settings)
    if record is None or record.stage not in (SWITCHED, DONE):
        raise Stopped(f"{step}: no record of a switched backend for this stack")
    return record


def migrated_state_problem(settings: Settings, record: Record, loopback: bool, later_applies: bool = False) -> str | None:
    """Why the state read through the backend and the object in the bucket are not the recorded migration, or None: the serial, lineage and counts of the
    state read through the backend and the digest of the remote object equal the record, the remote object holds the state read through the backend
    (``same_state``: every value exact, ``terraform_version`` by the project's version rule) and no lock file is left. With ``later_applies`` a later
    state of the migration also passes: the record's lineage and a serial at or above the record's. Terraform reads a missing remote object as an empty
    state, with success."""
    pulled = Terraform(settings).pull()
    if pulled is None:
        return "the state could not be read"
    found = fingerprint(pulled)
    if not pulled.strip() or (found is not None and not found.lineage):
        return "the state read through the backend is empty (the remote state object is missing)"
    expected = record.found
    if later_applies and (found is None or found.lineage != expected.lineage):
        return "the state read through the backend has another lineage than the record"
    if later_applies and found is not None and found.serial < expected.serial:
        return "the state read through the backend is older than the record (a lower serial)"
    if not later_applies and found != expected:
        return "the state read through the backend differs from the record (serial, lineage or counts)"
    bucket = Bucket(settings, loopback)
    key = state_key(settings.stack)
    if not bucket.exists(key):
        return "the remote key is missing"
    stored = bucket.read(key)
    if not later_applies and sha256(stored) != record.sha256:
        return "the remote object differs from the migrated state (its digest does not equal the record)"
    if not same_state(stored, pulled):
        return "the remote object differs from the state read through the backend"
    if bucket.exists(f"{key}.tflock"):
        return "a lock file is left in the bucket"
    return None


def command_verify(settings: Settings, loopback: bool) -> None:
    """Compare the state read through the backend and the object in the bucket with the record: serial, lineage, counts and the digest of the bytes."""
    record = switched_record(settings, "verify")
    admit_stack_folder(settings, PULL_REMOTE_CALL)
    problem = migrated_state_problem(settings, record, loopback)
    if problem:
        raise Stopped(f"verify: {problem}")
    found = record.found
    say("verify", f"equal (serial {found.serial}, {found.resources} resources)")
    before, after = (found_bytes(settings.changes(phase), f"plans: the change list ({settings.changes(phase).name})") for phase in PHASES)
    if before is None or after is None:
        raise Stopped("plans: the plan before or the plan after is missing")
    if before != after:
        raise Stopped("plans: differ (compare the two change lists in the record folder)")
    say("plans", "equal")
    if record.stage != DONE:
        write_record(settings, DONE, found, record.sha256)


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
                help="The state administrator that the planned state statements must name. With a pending record of it, an update that the plan holds as no "
                "change must already be live in the bucket.",
            )
            command.add_argument(
                "--update", action="append", required=True, metavar="ADDRESS", help="A resource address that the plan must update in place; give each one."
            )
    return parser.parse_args(arguments)


def run(arguments: list[str]) -> int:
    parsed = parse(arguments)
    try:
        settings = load_settings(parsed.root.resolve(), parsed.stack)
        terraform_environment()
        loopback = endpoint_override(os.environ)
        if parsed.command == "backend":
            command_backend(settings, loopback)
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
    # ``python -m`` loads this file as ``__main__``, and ``render_project_config`` imports the module by its package name: a second copy with classes of its
    # own. Run the package copy, so that every module shares one ``Stopped``.
    from scripts.infrastructure.state_migration import run as packaged_run

    raise SystemExit(packaged_run(sys.argv[1:]))
