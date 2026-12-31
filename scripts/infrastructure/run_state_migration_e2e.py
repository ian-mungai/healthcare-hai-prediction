"""E2E of the Terraform state migration (``scripts.infrastructure.state_migration``) against real Terraform and a loopback stand-in of the project bucket.

    .venv/bin/python -m scripts.infrastructure.run_state_migration_e2e --out <new folder>

Each case builds a synthetic repository root with the six stacks (storage, iam, platform, services, jobs, alerts). Every stack holds one or more built-in
``terraform_data`` resources and a real local state that Terraform wrote. The stand-in answers S3 and STS on the loopback address
(``state_migration_s3_stand_in``): it tells the administrator key from the project key and answers the state and lock keys of all six stacks to the project key
only and any other key under the state prefix to neither. Nothing leaves the machine, no real AWS file is read and no state of the
project is touched. The cases are:

- a full run of all six stacks: the written backend, the preflight, the plan before, the copy, the switch, the plan after and the verification, with the lock
  file written next to the state and every request signed by the key of the project profile, the iam stack's included;
- the second run of a finished stack refused, also after its record is lost, and no second write;
- a copy that is interrupted (the connection drops) and a copy that reads back wrong (the stack stops, writes no backend and a retry then adopts the
  identical copy);
- a remote object that differs, a lock held, a suspended version history, a missing state statement, a missing lifecycle rule, a missing, empty or invalid
  local state, a local state with a top-level field that Terraform drops on read or a format version it cannot read and a wrong account, each refused by
  check and migrate (and by the plan before when the local state causes it) with no remote key, record, backup or backend file, and an ordinary state pull
  works afterwards;
- the migration record read against its closed schema: each malformed record (wrong types, a negative serial, a missing digest, a key written twice, an
  added field, an unknown stage, an empty lineage, a digest that is not 64 lowercase hexadecimal characters, another stack, not an object) refused by name
  by every step before it writes, with backend.tf and the cached backend settings as found and an ordinary state pull still working;
- every rule a later step applies to what a step writes applied before the first write: a local state whose migration record the reader would refuse
  (an empty lineage, a serial that is not a whole number at or above 0, a lineage that is not text) refused by check, the plan before and migrate with
  nothing written, and a folder at the record, its temporary name, the backup, backend.tf or the cached backend settings refused by name without a traceback;
- every restore exact: a refused backend step and a failed switch put back backend.tf (CRLF line endings kept) and the cache byte for byte, or keep
  backend.tf absent;
- every stack-folder path that a step's Terraform calls open (the configuration files, backend.tf, ``.terraform`` and the backend settings, workspace
  and module list in it, the dependency lock file, the local state, the variables files and the local lock of a plan, the rendered inputs of the storage
  plan) holding a named pipe, a socket or a folder (a named pipe, a socket or a regular file where a folder belongs) is refused by name within a short
  deadline, before the step starts Terraform or writes anything, by check, both plans, migrate (fresh and resumed), verify, the backend step on a migrated
  stack and approve-plan, whose saved plan may be one link to a regular file and never a chain of two; a named pipe at a stack-folder path that a step
  does not use leaves it passing;
- one profile for all six stacks: no command takes an administrator profile, a sign-in as another principal is refused and the iam stack is refused while the
  bucket policy denies the project user its keys, denies them to nobody or allows the project user another key;
- a local state file that is a symbolic link (the run tree links to the state of another checkout);
- the backend text: valid, no bucket, account, region or profile in it, and the same state keys as the bucket policy of ``infra/main.tf``;
- the state protection of the storage stack fails closed: no record and a protected live bucket refuse a render unless the disable flag is given, a pending
  record is no approval until the read-back marks it verified, and a record of another bucket or account is refused;
- a lifecycle rule that can expire the state or lock object of any stack is refused (prefix and tag filters), and one that cannot is accepted;
- another lifecycle rule that can match a state or lock key and expires replaced versions sooner than the 90 days of the state rule (bucket wide, a parent
  prefix, an And with one) is refused on every path, and one for an unrelated prefix is accepted;
- another lifecycle rule that can match a state or lock key and moves current or replaced versions to another storage class is refused on every path (an
  archived state object cannot be read), and one for an unrelated prefix is accepted;
- the check before a state move, the sheet's final check and the move accept the bucket policy only for the administrator of the verified state protection
  record: a policy that is whole for another role, a missing or pending record and a record of another deployment are refused;
- one canonical form of the bucket policy and of the lifecycle rules on every path (plan approval of an update, plan approval of a retry that holds the
  resource as no change, the read-back, the live read of a retry, the check before a state move and the sheet's final check): each form that the AWS
  documentation gives for the same document is accepted by all six, and each changed grant, rule or unmappable element is refused by all six;
- the shape check of the prefix plan: moves, imports, output changes and any change inside the two resources besides the state statements and rules;
- plan approval compares each of the two state lifecycle rules whole with the rule that Terraform wrote for ``infra/main.tf``: an expiry of the current state,
  another version window, another prefix, any other field, a missing rule or a value not known yet is refused (in an update, and in a retry that holds the
  rules as no change) and the pending record stays pending;
- the read-back compares each of the two live state lifecycle rules whole with the same expected rule: a changed expiration, version window, filter, status
  or transition of either rule, a missing rule and a repeated one are refused and the pending record stays pending;
- the owner order and the first steps of the data key cutover, as the guide writes them (``owner_order_case``): the committed sheets, wrapper and
  renderers and the committed IAM preparation without the services on the data key, in a copy of this checkout, with the real storage, iam and jobs stacks and
  the pinned AWS provider, up to the review of the key plan;
- the first storage apply of a new account (``new_account_case``), with the commands and answers that the page of the guide shows compared whole with a
  written copy before the first command runs, each wrong guide made from that copy refused, and the commands then run as written and in order: what
  refuses an empty account without ``--new-account``, each refusal of the option, steps 3 to 5 of the first storage (its own plan of the seven creates that
  only the typed word applies), steps 1 to 4 of the order of a new account and steps 8 and 9 on a made-up key, the way back from nothing, from a bucket in
  use and after each of three applies that stopped, and another bucket name once;
- the IAM stand-in of the owner order: each call that the service refuses in a role plan and each operation or list filter that the stand-in does not model is
  refused and stores nothing, each accepted call reads back whole, probes generated from the installed IAM model (each member of each modelled operation
  below its min, above its max, outside its pattern or enum, missing when required, given twice, given in another form, and an unknown member, at every
  depth) are refused by name, every principal of a printed key policy is compared by its whole ARN in the closed policy form, and a refused request
  fails the owner order also when Terraform sent it again with success;
- a stop after the switch resumes from the sheet's first step, and a failed restore ends with its own exit code and no success line, also when the local
  read after the restore is another document with the same serial, lineage and counts;
- the record says ``switched`` after the move and ``done`` only after the verification, so a stop between them resumes at the plan after in both move sheets
  (the project profile sheet and the iam sheet, run as delivered) without copying the state again;
- the prefix plan as Terraform writes it (``state_migration_native_plans.json``: the plans of a first apply, of a retry after the policy was applied and of
  a retry after both updates, from ``terraform show -json`` of the two resources of ``infra/main.tf`` with Terraform 1.16.4, provider 6.66.0, offline and
  synthetic credentials) and the recovery of a pending record: an update that a partial apply already made must be live in the bucket, the rest is checked
  as before;
- the data key cutover: the backend step on a migrated stack reports done only from its end state (a failed init and a failed state read, each
  retried and then fixed, from the current file with a cached encrypt, a missing file and the earlier file; TF_DATA_DIR and TF_WORKSPACE refused
  before any file changes; a missing remote state object, a lower serial and another lineage refused by name; a higher serial in the same lineage accepted
  by the backend step and refused by verify; a missing .terraform folder initialized again and checked in the bucket on every attempt, with a done or a
  switched record; a remote object that is not the same state as the state read through the backend refused, whichever read differs), the exact
  comparison (the order of the ``check_results`` does not count and their entries do, a 21-digit decimal, an integer above 2^63 and nested and list numbers
  that the pinned Terraform wrote migrate and verify, and each value changed by the smallest step, also to another JSON type, is refused by the switch, the
  backend step and verify), a state of an earlier patch of the pinned Terraform (it migrates, verifies, passes the backend step and is restored after a
  failed switch, and a remote object of another major or minor version or of a later patch is refused), and a key created by a failed apply (built-in
  resources stand in for the key: tainted with no output, the before-key render refuses it, the replacing plan is refused and the retry after untaint
  applies with no delete).

``--cases NAME[,NAME]`` runs only the named cases (a name is the function name); the default is all of them.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import hashlib
import io
import json
import os
import re
import shutil
import socket
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast
from unittest import mock

from scripts.command_flags import Once
from scripts.infrastructure import state_migration, state_protection
from scripts.infrastructure.new_account_case import changed_guides, new_account, refusals_before_any_plan, stopped_new_account
from scripts.infrastructure.owner_order_case import (
    iam_model_probes,
    iam_stand_in,
    key_policy_principals,
    owner_order,
    parallel_calls,
    refusals_are_recorded,
    refusals_are_recorded_before_the_answer,
    retried_refusal_fails_the_owner_order,
)
from scripts.infrastructure.render_project_config import DATA_KEY_EXISTS_REFUSAL, ConfigurationError, storage_before_data_key
from scripts.infrastructure.stack_settings import SELECTION_SETTINGS, terraform_default
from scripts.infrastructure.state_migration import RECORD_FOLDER, STACKS, backend_text, plan_shape_problems
from scripts.infrastructure.state_migration_s3_stand_in import ACCOUNT, BUCKET, SAVED_PLANS_RULE, STATE_RULE, STATE_RULES, StateBucket, state_policy
from scripts.infrastructure.state_protection import PENDING, VERIFIED, deployment_digest, load_deployment
from scripts.infrastructure.state_protection import RECORD as STATE_PROTECTION_RECORD
from scripts.process import TimeoutExpired, run_command

ROOT = Path(__file__).resolve().parents[2]
ORDER = ("storage", "jobs", "platform", "services", "alerts", "iam")
PROJECT_PROFILE = "example_project_dev"
ADMIN_PROFILE = "example_admin"
KEYS = {"AKIAPROJECTSTANDIN": "project", "AKIAADMINSTANDIN": "administrator"}
IDENTITIES = {
    "project": (ACCOUNT, f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}"),
    "administrator": (ACCOUNT, f"arn:aws:iam::{ACCOUNT}:user/{ADMIN_PROFILE}"),
}
RESOURCES = {"storage": 2, "iam": 3, "platform": 1, "services": 2, "jobs": 1, "alerts": 1}
STEP_SECONDS = 180
FOLDERS = {stack: STACKS[stack].folder for stack in STACKS}
WRAPPER = """#!/usr/bin/env bash
# Stand-in of scripts/infrastructure/terraform.sh: the same stack options, the plan of the stack folder, and a log of the options it was given.
set -euo pipefail
cd "$(dirname "$0")/../.."
stack=infra
state_admin=""
before_data_key=no
log="$PWD/wrapper_calls.log"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --iam | --platform | --services | --jobs | --alerts) stack="infra/${1#--}"; shift ;;
    --state-admin) state_admin="$2"; shift 2 ;;
    --before-data-key) before_data_key=yes; shift ;;
    *) break ;;
  esac
done
[[ "$stack" != infra/iam || "$before_data_key" == no ]] || { echo "The IAM stack waits for the key." >&2; exit 2; }
printf '%s state_admin=%s before_data_key=%s\\n' "$stack" "${state_admin:-none}" "$before_data_key" >> "$log"
if [[ "$stack" == infra ]]; then
  if [[ -n "$state_admin" ]]; then
    printf '{"terraform_state_enabled": true, "terraform_state_admin_principals": ["%s"]}\\n' "$state_admin" > "$stack/deployment.auto.tfvars.json"
  else
    rm -f "$stack/deployment.auto.tfvars.json"
  fi
fi
exec terraform -chdir="$stack" "$@" -input=false
"""


# Where the durable record of the data key cutover lives in the project bucket, written out here and not read from the code that keeps it.
CUTOVER_KEY = "audit/terraform_state/data_key_cutover.json"


def state_objects_of(bucket: StateBucket) -> set[str]:
    """The keys of the stand-in's objects, without the cutover record that every protected scene starts with."""
    return set(bucket.objects) - {CUTOVER_KEY}


def state_requests(bucket: StateBucket) -> list[Any]:
    """The stand-in's requests, without the reads of the cutover record that the backend step makes before it decides anything."""
    return [seen for seen in bucket.requests() if seen.key != CUTOVER_KEY]


def text_of(path: Path) -> str | None:
    return path.read_text(encoding="utf-8") if path.is_file() else None


STATE_VARIABLES = (
    'variable "terraform_state_enabled" {\n  type    = bool\n  default = false\n}\n\n'
    'variable "terraform_state_admin_principals" {\n  type    = list(string)\n  default = []\n}\n\n'
)


def main_tf(count: int, storage: bool = False) -> str:
    resources = "\n".join(f'resource "terraform_data" "r{index}" {{\n  input = "value{index}"\n}}\n' for index in range(count))
    return f'terraform {{\n  required_version = "~> 1.16.1"\n}}\n\n{STATE_VARIABLES if storage else ""}{resources}'


class Scene:
    """One synthetic repository root and its stand-in bucket."""

    def __init__(self, root: Path, bucket: StateBucket | None) -> None:
        self.root = root
        self.stand_in = bucket

    @property
    def bucket(self) -> StateBucket:
        if self.stand_in is None:
            raise RuntimeError("the case has not started its stand-in bucket")
        return self.stand_in

    @bucket.setter
    def bucket(self, value: StateBucket) -> None:
        self.stand_in = value

    @staticmethod
    def template(path: Path) -> None:
        """Build the root once: .env, AWS files, the wrapper stand-in and six stacks with a state that Terraform wrote."""
        (path / "scripts/infrastructure").mkdir(parents=True)
        (path / "plans").mkdir()
        (path / ".env").write_text(
            f"AWS_REGION=us-west-2\nAWS_PROFILE={PROJECT_PROFILE}\nAWS_ACCOUNT_ID={ACCOUNT}\nPROJECT_NAME=example_project\nS3_BUCKET={BUCKET}\nENVIRONMENT=dev\n",
            encoding="utf-8",
        )
        (path / "home").mkdir()
        (path / "home/credentials").write_text(
            "".join(
                f"[{profile}]\naws_access_key_id={key}\naws_secret_access_key=stand-in\n"
                for key, profile in zip(KEYS, (PROJECT_PROFILE, ADMIN_PROFILE), strict=True)
            ),
            encoding="utf-8",
        )
        (path / "home/config").write_text("".join(f"[profile {profile}]\nregion=us-west-2\n" for profile in (PROJECT_PROFILE, ADMIN_PROFILE)), encoding="utf-8")
        wrapper = path / "scripts/infrastructure/terraform.sh"
        wrapper.write_text(WRAPPER, encoding="utf-8")
        wrapper.chmod(0o755)
        for stack, count in RESOURCES.items():
            folder = path / FOLDERS[stack]
            folder.mkdir(parents=True, exist_ok=True)
            (folder / "main.tf").write_text(main_tf(count, storage=stack == "storage"), encoding="utf-8")
            for arguments in (["init", "-input=false"], ["apply", "-auto-approve", "-input=false"]):
                result = run_command("terraform", [f"-chdir={folder}", *arguments], timeout=STEP_SECONDS)
                if result.returncode:
                    raise RuntimeError(f"building the {stack} stack failed: {result.stdout[-400:]}{result.stderr[-400:]}")
            for leftover in folder.glob("terraform.tfstate.backup"):
                leftover.unlink()

    def environment(self) -> dict[str, str]:
        endpoints = {"AWS_ENDPOINT_URL_S3": self.stand_in.endpoint, "AWS_ENDPOINT_URL_STS": self.stand_in.endpoint} if self.stand_in is not None else {}
        return {
            **endpoints,
            "PATH": os.environ["PATH"],
            "HOME": str(self.root / "home"),
            "AWS_CONFIG_FILE": str(self.root / "home/config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(self.root / "home/credentials"),
            "AWS_PROFILE": "no_such_profile",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE": "IPv4",
            "PYTHONDONTWRITEBYTECODE": "1",
        }

    def run(self, command: str, stack: str, *extra: str, environment: dict[str, str] | None = None, seconds: float | None = None) -> tuple[int, str]:
        arguments = ["-m", "scripts.infrastructure.state_migration", "--root", str(self.root), command, "--stack", stack, *extra]
        result = run_command(sys.executable, arguments, cwd=ROOT, env={**self.environment(), **(environment or {})}, timeout=seconds or STEP_SECONDS)
        return result.returncode, result.stdout + result.stderr

    def state_file(self, stack: str) -> Path:
        return self.root / FOLDERS[stack] / "terraform.tfstate"

    def key(self, stack: str) -> str:
        return f"terraform_state/{stack}/terraform.tfstate"

    def record(self, stack: str) -> Path:
        return self.root / RECORD_FOLDER / f"{stack}.json"

    def approve_state_admin(self, principal: str = "role/example_admin", status: str = "verified", digest: str | None = None) -> None:
        """Record the state administrator the owner approved for the storage stack, as the apply sheet does."""
        path = self.root / STATE_PROTECTION_RECORD
        path.parent.mkdir(parents=True, exist_ok=True)
        document = {"terraform_state_admin_principals": [principal], "deployment": digest or load_deployment(self.root).digest, "status": status}
        path.write_text(json.dumps(document) + "\n", encoding="utf-8")

    def protection(self, command: str, *extra: str) -> tuple[int, str]:
        """The state protection tool of the wrapper, run against this scene's root and stand-in bucket."""
        arguments = ["-m", "scripts.infrastructure.state_protection", command, "--root", str(self.root), *extra]
        result = run_command(sys.executable, arguments, cwd=ROOT, env=self.environment(), timeout=STEP_SECONDS)
        return result.returncode, result.stdout + result.stderr

    def protect(self, record: bool = True) -> None:
        """Give the stand-in bucket the state protection the migration requires (the version history, the lifecycle rule and the state statements of the bucket
        policy of ``infra/main.tf``: effects, principals, actions, resources and deny conditions) and the durable record of the time before the data key. With
        ``record`` the checkout also holds the verified record of that policy's administrator, as the prefix sheet leaves it."""
        if record:
            self.approve_state_admin(STATE_ADMIN)
        record_data_key(self, "", "pre-key")
        self.bucket.versioning = "Enabled"
        self.bucket.lifecycle = ["abort_incomplete_uploads", *STATE_RULES]
        self.bucket.policy = state_policy(
            BUCKET,
            f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}",
            f"arn:aws:iam::{ACCOUNT}:user/{ADMIN_PROFILE}",
            f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_terraform_plan_dev",
        )

    def statements(self) -> list[dict[str, Any]]:
        """The statements of the stand-in's policy, for a case to change in place."""
        if not isinstance(self.bucket.policy, dict):
            raise RuntimeError("the case has not protected its bucket")
        return cast(list[dict[str, Any]], self.bucket.policy["Statement"])

    def statement(self, sid: str) -> dict[str, Any]:
        return next(statement for statement in self.statements() if statement["Sid"] == sid)


def fingerprint(path: Path) -> tuple[int, str, int]:
    data = json.loads(path.read_text(encoding="utf-8"))
    return data["serial"], data["lineage"], len(data["resources"])


def expect(problems: list[str], condition: bool, text: str) -> None:
    if not condition:
        problems.append(text)


def fresh(template: Path, work: Path, name: str) -> Scene:
    destination = work / name
    shutil.copytree(template, destination, symlinks=True)
    return Scene(destination, None)


def ordinary_pull(scene: Scene, stack: str) -> tuple[int, bytes]:
    """An ordinary ``terraform state pull`` in the stack folder, as the owner runs it after a refused step: it must work on what the step left."""
    result = run_command("terraform", [f"-chdir={scene.root / FOLDERS[stack]}", "state", "pull"], env=scene.environment(), timeout=STEP_SECONDS)
    return result.returncode, result.stdout.encode()


def init_earlier(scene: Scene, stack: str) -> tuple[int, str]:
    """A real init of the stack on the earlier generator's backend file, as a stack migrated before the encryption was named holds it: no encrypt is cached."""
    folder = scene.root / FOLDERS[stack]
    (folder / "backend.tf").write_text(earlier_backend_text(stack), encoding="utf-8")
    options = [f"-backend-config=bucket={BUCKET}", "-backend-config=region=us-west-2", f"-backend-config=profile={PROJECT_PROFILE}"]
    result = run_command(
        "terraform",
        [f"-chdir={folder}", "init", "-reconfigure", "-input=false", "-no-color", "-lockfile=readonly", *options, "-backend-config=use_path_style=true"],
        env=scene.environment(),
        timeout=STEP_SECONDS,
    )
    return result.returncode, result.stdout + result.stderr


def as_found(scene: Scene, stack: str) -> tuple[bytes | None, bytes | None]:
    """The backend file of a stack and the backend settings Terraform cached for it, as bytes (None when absent): a refused step leaves both as found."""
    folder = scene.root / FOLDERS[stack]
    backend, cache = folder / "backend.tf", folder / ".terraform" / "terraform.tfstate"
    return backend.read_bytes() if backend.is_file() else None, cache.read_bytes() if cache.is_file() else None


def full_run(scene: Scene, problems: list[str], report: dict[str, object]) -> None:
    """All six stacks, in the order of the owner sheet."""
    originals = {stack: scene.state_file(stack).read_bytes() for stack in ORDER}
    for stack in ORDER:
        label = f"[{stack}]"
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and text_of(scene.root / FOLDERS[stack] / "backend.tf") == backend_text(stack), f"{label} backend: exit {code}: {output}")
        scene.root.joinpath(FOLDERS[stack], "backend.tf").unlink(missing_ok=True)
        code, output = scene.run("check", stack)
        expect(problems, code == 0 and "remote key: absent" in output, f"{label} check: exit {code}: {output}")
        code, output = scene.run("migrate", stack)
        expect(problems, code == 1 and "plan before: missing" in output, f"{label} migrate without a plan before must stop: exit {code}: {output}")
        expect(problems, scene.key(stack) not in scene.bucket.objects, f"{label} migrate without a plan before wrote the remote state")
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0 and "plan before: no change" in output, f"{label} plan before: exit {code}: {output}")
        code, output = scene.run("migrate", stack)
        expect(
            problems,
            code == 0 and "copy: done" in output and "backend: switched" in output and "migration: done" in output,
            f"{label} migrate: exit {code}: {output}",
        )
        expect(problems, scene.bucket.objects.get(scene.key(stack)) == originals[stack], f"{label} the remote state differs from the local state it came from")
        backup = scene.root / RECORD_FOLDER / f"{stack}.local_state.json"
        expect(problems, backup.is_file() and backup.read_bytes() == originals[stack], f"{label} the local backup in the record folder is missing or differs")
        expect(problems, text_of(scene.root / FOLDERS[stack] / "backend.tf") == backend_text(stack), f"{label} backend.tf is not the generated text")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 0 and "plan after: no change" in output, f"{label} plan after: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output and "plans: equal" in output, f"{label} verify: exit {code}: {output}")
        expect(problems, scene.record(stack).is_file() and json.loads(scene.record(stack).read_text())["stage"] == "done", f"{label} no done record")
        if stack == ORDER[0]:
            # A stack migrated by the earlier generator holds a backend file without encrypt = true, which names no encryption on a state write;
            # the bucket denies that once the cutover requires the data key.
            # key is its default. The backend command upgrades that exact file in place and points the switched backend at the new text.
            backend = scene.root / FOLDERS[stack] / "backend.tf"
            backend.write_text(earlier_backend_text(stack))
            code, output = scene.run("backend", stack)
            expect(problems, code == 0 and "backend: verified" in output and text_of(backend) == backend_text(stack), f"{label} upgrade: exit {code}: {output}")
            code, output = scene.run("backend", stack)
            expect(problems, code == 0 and "backend: verified" in output, f"{label} a second upgrade checks the end state again: exit {code}: {output}")
            code, output = scene.run("verify", stack)
            expect(problems, code == 0 and "verify: equal" in output, f"{label} the upgraded backend does not read the state: exit {code}: {output}")
            # The environment is checked before any write: a refused run leaves the earlier file, so a retry still finds the upgrade to do.
            backend.write_text(earlier_backend_text(stack))
            code, output = scene.run("backend", stack, environment={"TF_CLI_ARGS": "-no-color"})
            expect(
                problems,
                code == 1 and "unset TF_CLI_ARGS" in output and text_of(backend) == earlier_backend_text(stack),
                f"{label} a refused upgrade must change no file: exit {code}: {output}",
            )
            # A run stopped after the rewrite and before the init: the file is new and Terraform's cached backend still sets encrypt. The retry must
            # initialize again, not report the file unchanged.
            backend.write_text(backend_text(stack))
            marker = scene.root / FOLDERS[stack] / ".terraform" / "terraform.tfstate"
            cached = json.loads(marker.read_text(encoding="utf-8"))
            cached["backend"]["config"].pop("encrypt", None)
            marker.write_text(json.dumps(cached), encoding="utf-8")
            code, output = scene.run("backend", stack)
            cached = json.loads(marker.read_text(encoding="utf-8"))
            expect(
                problems,
                code == 0 and "backend: verified" in output and cached["backend"]["config"].get("encrypt") is True,
                f"{label} a half-done upgrade must be finished on retry: exit {code}: {output}; cached encrypt {cached['backend']['config'].get('encrypt')}",
            )
            code, output = scene.run("verify", stack)
            expect(problems, code == 0 and "verify: equal" in output, f"{label} the finished upgrade does not read the state: exit {code}: {output}")
    for stack in ORDER:
        roles = {seen.role for seen in scene.bucket.requests() if seen.key.startswith(f"terraform_state/{stack}/")}
        expect(problems, roles == {"project"}, f"{stack}: the state objects were reached by {sorted(roles)}, not by the project key only")
    puts = [seen.key for seen in scene.bucket.requests("PUT")]
    expect(problems, any(key.endswith(".tflock") for key in puts), "no lock file was written next to a state: use_lockfile did not take effect")
    expect(
        problems,
        not [seen for seen in scene.bucket.requests() if seen.status in (401, 403)],
        "a request was refused: a stack was reached with the wrong profile",
    )
    expect(
        problems,
        all(not key.endswith(".tflock") for key in scene.bucket.objects),
        "a lock file stays in the bucket after the run",
    )
    planned = {line.split()[0]: line.split()[-1] for line in (text_of(scene.root / "wrapper_calls.log") or "").splitlines()}
    wanted = {FOLDERS[stack]: f"before_data_key={'yes' if stack in ('storage', 'jobs') else 'no'}" for stack in ORDER}
    expect(problems, planned == wanted, f"before the key, the storage and jobs plans take --before-data-key and the iam plan never does: {planned}")
    report["requests"] = len(scene.bucket.requests())
    report["lock_writes"] = sum(1 for key in puts if key.endswith(".tflock"))


def second_run(scene: Scene, problems: list[str]) -> None:
    stack = "platform"
    snapshot = dict(scene.bucket.objects)
    puts_before = len(scene.bucket.requests("PUT"))
    code, output = scene.run("migrate", stack)
    expect(problems, code == 1 and "migration: already done" in output, f"second run: exit {code}: {output}")
    scene.record(stack).unlink(missing_ok=True)
    code, output = scene.run("migrate", stack)
    expect(
        problems,
        code == 1 and ("backend already switched" in output or "migration: refused" in output),
        f"second run without the record: exit {code}: {output}",
    )
    expect(problems, scene.bucket.objects == snapshot, "a refused second run changed the bucket")
    expect(problems, len(scene.bucket.requests("PUT")) == puts_before, "a refused second run wrote an object")


def interrupted_and_mismatch(template: Path, work: Path, problems: list[str]) -> None:
    stack = "jobs"
    scene = fresh(template, work, "interrupted")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        scene.run("plan", stack, "--phase", "before")
        before = scene.state_file(stack).read_bytes()
        bucket.faults.drop_put = {scene.key(stack)}
        code, output = scene.run("migrate", stack)
        expect(problems, code == 1 and "copy: unconfirmed" in output, f"interrupted copy: exit {code}: {output}")
        expect(problems, scene.key(stack) not in bucket.objects, "an interrupted copy left an object")
        expect(
            problems,
            not (scene.root / FOLDERS[stack] / "backend.tf").exists() and not scene.record(stack).exists(),
            "an interrupted copy wrote a backend or a record",
        )
        expect(problems, scene.state_file(stack).read_bytes() == before, "an interrupted copy changed the local state")
        bucket.faults.drop_put = set()
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"retry after the interruption: exit {code}: {output}")
    scene = fresh(template, work, "race")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        scene.run("plan", stack, "--phase", "before")
        other = b'{"version": 4, "serial": 7, "lineage": "another-writer", "resources": []}'
        bucket.faults.race_put = {scene.key(stack): other}
        code, output = scene.run("migrate", stack)
        expect(problems, code == 1 and "copy: failed" in output, f"a key created between the check and the write: exit {code}: {output}")
        expect(problems, bucket.objects.get(scene.key(stack)) == other, "the write replaced an object that another writer created")
        expect(
            problems, not (scene.root / FOLDERS[stack] / "backend.tf").exists() and not scene.record(stack).exists(), "a lost race wrote a backend or a record"
        )
    scene = fresh(template, work, "mismatch")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        scene.run("plan", stack, "--phase", "before")
        bucket.faults.corrupt_get = {scene.key(stack)}
        code, output = scene.run("migrate", stack)
        expect(problems, code == 1 and "copy: mismatch" in output, f"read-back mismatch: exit {code}: {output}")
        expect(
            problems, not (scene.root / FOLDERS[stack] / "backend.tf").exists() and not scene.record(stack).exists(), "a mismatch wrote a backend or a record"
        )
        expect(problems, fingerprint(scene.state_file(stack))[2] == RESOURCES[stack], "a mismatch changed the local state")
        puts = len(bucket.requests("PUT"))
        bucket.faults.corrupt_get = set()
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "copy: adopted" in output, f"retry after a mismatch must adopt the identical copy: exit {code}: {output}")
        expect(problems, len(bucket.requests("PUT")) == puts, "the retry wrote the state again instead of adopting it")


def mutate(scene: Scene, sid: str, **changes: object) -> None:
    scene.statement(sid).update(changes)


def drop_project_user(scene: Scene) -> None:
    names = scene.statement("DenyStatePrefixToEveryoneElse")["Condition"]["ArnNotLike"]
    names["aws:PrincipalArn"] = [value for value in names["aws:PrincipalArn"] if "gh_terraform_plan" in value]


def duplicate_sid(scene: Scene) -> None:
    scene.statements().append({**scene.statement("ProjectUserUsesItsStateKeys"), "Effect": "Deny"})


def other_deny(scene: Scene) -> None:
    scene.statements().append(
        {
            "Sid": "DenyEverythingUnderTheStatePrefix",
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:*",
            "Resource": [f"arn:aws:s3:::{BUCKET}/terraform_state/*"],
        }
    )


POLICY_MUTATIONS = {
    "deny_prefix": lambda scene: mutate(scene, "DenyStatePrefixToEveryoneElse", Resource=[f"arn:aws:s3:::{BUCKET}/terraform_other/*"]),
    "allow_effect": lambda scene: mutate(scene, "ProjectUserUsesItsStateKeys", Effect="Deny"),
    "lock_effect": lambda scene: mutate(scene, "ProjectUserHoldsItsStateLocks", Effect="Deny"),
    "allow_principal": lambda scene: mutate(scene, "ProjectUserUsesItsStateKeys", Principal={"AWS": f"arn:aws:iam::{ACCOUNT}:user/someone_else"}),
    "allow_actions": lambda scene: mutate(scene, "ProjectUserUsesItsStateKeys", Action=["s3:GetObject"]),
    "deny_exception": drop_project_user,
    "duplicate_sid": duplicate_sid,
    "other_deny": other_deny,
}
STATE_RULE_FIELDS = STATE_RULES[STATE_RULE]
LIFECYCLE_MUTATIONS: dict[str, list[str | dict[str, object]]] = {
    "lifecycle_off": [{**STATE_RULE_FIELDS, "status": "Disabled"}],
    "lifecycle_prefix": [{**STATE_RULE_FIELDS, "prefix": "lakehouse/"}],
    "lifecycle_no_expiry": [{**STATE_RULE_FIELDS, "noncurrent_days": None}],
    "lifecycle_current": [{**STATE_RULE_FIELDS, "days": 30}],
    "lifecycle_other": [STATE_RULE, {"id": "expire_everything", "prefix": None, "days": 30}],
    "lifecycle_stack": [STATE_RULE, {"id": "expire_jobs_state", "prefix": "terraform_state/jobs/", "days": 30}],
    "lifecycle_lock": [STATE_RULE, {"id": "expire_locks", "prefix": "terraform_state/services/terraform.tfstate.tflock", "days": 30}],
    "lifecycle_tag": [STATE_RULE, {"id": "expire_tagged", "prefix": "terraform_state/", "tag": ("keep", "no"), "days": 30}],
    "lifecycle_tag_only": [STATE_RULE, {"id": "expire_tag_only", "prefix": None, "tag": ("keep", "no"), "days": 30}],
}


def refusals(template: Path, work: Path, problems: list[str]) -> None:
    stack = "services"
    cases: dict[str, tuple[str, str]] = {
        "a remote object that differs": ("remote key: differs", "differs"),
        "a lock held": ("remote key: locked", "locked"),
        "a suspended version history": ("bucket versioning: not enabled", "versioning"),
        "no state statements in the bucket policy": ("bucket policy: state statements missing", "policy"),
        "no lifecycle rule for replaced state versions": (f"lifecycle: state rule {STATE_RULE} is missing", "lifecycle"),
        "no local state": ("local state: missing", "no_local"),
        "an empty local state": ("local state: empty", "empty_local"),
        "a local state that is not state": ("local state: invalid", "bad_local"),
        "a local state with a key written twice": ("local state: a JSON object holds a key twice", "duplicate_key_local"),
        "a local state with a number JSON does not allow": ("local state: a number that JSON does not allow", "nan_local"),
        "a local state of an earlier minor Terraform": ("local state: written by Terraform 1.15.9", "older_minor_local"),
        "a local state of a later Terraform patch": ("local state: written by Terraform 1.16.5", "later_patch_local"),
        "a local state with a top-level field Terraform drops on read": ("local state: Terraform reads it back as another document", "added_field_local"),
        "a local state whose format version is written as a decimal": ("local state: Terraform cannot read it", "decimal_format_local"),
        "a wrong account": ("identity: refused", "identity"),
        "a policy that does not allow this stack's state key": ("the state key of this stack is not allowed", "key_missing"),
        "deny statements that name another prefix": ("bucket policy: state statements invalid", "deny_prefix"),
        "a state allow that became a deny": ("bucket policy: state statements invalid", "allow_effect"),
        "a lock statement that became a deny": ("bucket policy: state statements invalid", "lock_effect"),
        "a state allow for another principal": ("bucket policy: state statements invalid", "allow_principal"),
        "a state allow with other actions": ("bucket policy: state statements invalid", "allow_actions"),
        "a deny that does not except the project user": ("bucket policy: state statements invalid", "deny_exception"),
        "a second statement with a state Sid": ("bucket policy: state statements invalid", "duplicate_sid"),
        "a deny of this stack's key without a condition": ("bucket policy: state statements invalid", "other_deny"),
        "a lifecycle rule that is disabled": (f"lifecycle: state rule {STATE_RULE} differs from the rule of infra/main.tf", "lifecycle_off"),
        "a lifecycle rule on another prefix": (f"lifecycle: state rule {STATE_RULE} differs from the rule of infra/main.tf", "lifecycle_prefix"),
        "a lifecycle rule without version expiry": (f"lifecycle: state rule {STATE_RULE} differs from the rule of infra/main.tf", "lifecycle_no_expiry"),
        "a lifecycle rule that expires the current state": (f"lifecycle: state rule {STATE_RULE} differs from the rule of infra/main.tf", "lifecycle_current"),
        "another rule that expires current objects of the whole bucket": ("lifecycle: another rule can expire", "lifecycle_other"),
        "another rule that expires the objects of one other stack": ("lifecycle: another rule can expire", "lifecycle_stack"),
        "another rule that expires the lock object of this stack": ("lifecycle: another rule can expire", "lifecycle_lock"),
        "another rule on the state prefix with a tag filter": ("lifecycle: another rule can expire", "lifecycle_tag"),
        "another rule with only a tag filter": ("lifecycle: another rule can expire", "lifecycle_tag_only"),
        "named workspaces left in the stack folder": ("local state: named workspaces", "workspace_dir"),
        "a named workspace selected": ("local state: a named workspace is selected", "workspace_selected"),
        "a backend.tf that differs from the generated text": ("backend: differs from the generated text", "backend_differs"),
    }
    # The refusals that the local state causes: the plan before reads that state too and refuses it the same way.
    local_tags = {tag for _, tag in cases.values() if tag.endswith("_local") or tag.startswith("workspace_")}
    for name, (status, tag) in cases.items():
        scene = fresh(template, work, f"refuse_{tag}")
        with StateBucket(KEYS, dict(IDENTITIES)) as bucket:
            scene.bucket = bucket
            scene.protect()
            local = scene.state_file(stack)
            original = local.read_bytes()
            if tag == "differs":
                bucket.objects[scene.key(stack)] = b'{"version": 4, "serial": 99, "lineage": "other", "resources": []}'
            elif tag == "locked":
                bucket.objects[scene.key(stack) + ".tflock"] = b"{}"
            elif tag == "versioning":
                bucket.versioning = "Suspended"
            elif tag == "policy":
                bucket.policy = {"Version": "2012-10-17", "Statement": []}
            elif tag == "lifecycle":
                bucket.lifecycle = ["abort_incomplete_uploads"]
            elif tag == "no_local":
                local.unlink()
            elif tag == "empty_local":
                local.write_bytes(b"")
            elif tag == "bad_local":
                local.write_text("not json\n")
            elif tag == "nan_local":
                text = local.read_text(encoding="utf-8")
                local.write_text(text.replace('"serial": ', '"nan_value": NaN, "serial": ', 1), encoding="utf-8")
            elif tag in ("older_minor_local", "later_patch_local"):
                document = json.loads(local.read_bytes())
                document["terraform_version"] = "1.15.9" if tag == "older_minor_local" else "1.16.5"
                local.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
            elif tag == "duplicate_key_local":
                text = local.read_text(encoding="utf-8")
                local.write_text(text.replace('"serial": ', '"serial": 0, "serial": ', 1), encoding="utf-8")
            elif tag == "added_field_local":
                local.write_text(json.dumps({**json.loads(original), "unread": True}, indent=2) + "\n", encoding="utf-8")
            elif tag == "decimal_format_local":
                local.write_bytes(original.replace(b'"version": 4,', b'"version": 4.0,', 1))
            elif tag == "key_missing":
                bucket.policy = json.loads(json.dumps(bucket.policy).replace("terraform_state/services/", "terraform_state/other/"))
            elif tag == "identity":
                bucket.identities = {"project": ("222222222222", IDENTITIES["project"][1])}
            elif tag in POLICY_MUTATIONS:
                POLICY_MUTATIONS[tag](scene)
            elif tag.startswith("lifecycle_"):
                bucket.lifecycle = ["abort_incomplete_uploads", SAVED_PLANS_RULE, *LIFECYCLE_MUTATIONS[tag]]
            elif tag == "backend_differs":
                (scene.root / FOLDERS[stack] / "backend.tf").write_text(backend_text(stack).replace("= true", "= false"), encoding="utf-8")
            elif tag.startswith("workspace_"):
                folder = scene.root / FOLDERS[stack]
                terraform = [f"-chdir={folder}", "workspace"]
                created = run_command("terraform", [*terraform, "new", "dev"], timeout=STEP_SECONDS)
                if tag == "workspace_dir":
                    created = run_command("terraform", [*terraform, "select", "default"], timeout=STEP_SECONDS)
                expect(problems, created.returncode == 0, f"{name}: the workspace could not be prepared: {created.stdout[-300:]}")
            before = dict(bucket.objects)
            local_before = local.read_bytes() if local.exists() else None
            files = as_found(scene, stack)
            record = scene.root / RECORD_FOLDER
            # check reads only and does not judge backend.tf; migrate refuses a changed one before it copies.
            steps: list[tuple[str, list[str]]] = [("check", [])] if tag != "backend_differs" else []
            steps += [("plan", ["--phase", "before"])] if tag in local_tags else []
            for command, extra in steps:
                code, output = scene.run(command, stack, *extra)
                expect(problems, code == 1 and status in output, f"{name}: {command} {extra}: exit {code}: {output}")
            record.mkdir(exist_ok=True)
            (record / f"{stack}_before.changes.txt").write_text("", encoding="utf-8")
            code, output = scene.run("migrate", stack)
            expect(problems, code == 1 and status in output, f"{name}: exit {code}: {output}")
            expect(problems, bucket.objects == before, f"{name}: the bucket changed")
            expect(problems, tag == "differs" or scene.key(stack) not in bucket.objects, f"{name}: the remote key was written")
            expect(
                problems,
                as_found(scene, stack) == files and not scene.record(stack).exists(),
                f"{name}: backend.tf, the cached backend settings or a record changed",
            )
            expect(problems, not (record / f"{stack}.local_state.json").exists(), f"{name}: a backup was written")
            expect(problems, (local.read_bytes() if local.exists() else None) == local_before, f"{name}: the local state changed")
            # Once the cause is fixed, an ordinary Terraform command works on what the refused steps left.
            local.write_bytes(original)
            if tag == "backend_differs":
                (scene.root / FOLDERS[stack] / "backend.tf").unlink()
            code, pulled = ordinary_pull(scene, stack)
            expect(
                problems,
                code == 0 and (tag.startswith("workspace_") or state_migration.same_state(original, pulled)),
                f"{name}: an ordinary state pull after the refusal: exit {code}",
            )


def profile_split(template: Path, work: Path, problems: list[str]) -> None:
    scene = fresh(template, work, "split")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        for stack in ("iam", "platform", "storage"):
            for command in ("check", "plan", "migrate", "verify"):
                arguments = ["--phase", "before"] if command == "plan" else []
                code, output = scene.run(command, stack, *arguments, "--admin-profile", ADMIN_PROFILE)
                expect(
                    problems,
                    code == 2 and "unrecognized arguments: --admin-profile" in output,
                    f"{stack} {command} with an administrator: exit {code}: {output}",
                )
        expect(problems, not bucket.requests("PUT") and not state_objects_of(bucket), "a refused profile choice reached the bucket")
        bucket.identities = {"administrator": IDENTITIES["administrator"], "project": IDENTITIES["administrator"]}
        code, output = scene.run("check", "iam")
        expect(
            problems, code == 1 and "identity: refused" in output, f"a sign-in as another principal must be refused for the iam stack: exit {code}: {output}"
        )


def symlinked_state(template: Path, work: Path, problems: list[str]) -> None:
    stack = "alerts"
    scene = fresh(template, work, "symlink")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        owner = work / "state_of_another_checkout"
        owner.mkdir()
        target = owner / "terraform.tfstate"
        local = scene.state_file(stack)
        shutil.move(local, target)
        local.symlink_to(target)
        original = target.read_bytes()
        scene.run("plan", stack, "--phase", "before")
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"symbolic link: exit {code}: {output}")
        backup = scene.root / RECORD_FOLDER / f"{stack}.local_state.json"
        expect(problems, backup.is_file() and backup.read_bytes() == original, "the backup of a linked state differs from the state it came from")
        expect(problems, bucket.objects.get(scene.key(stack)) == original, "the remote copy of a linked state differs")


def earlier_backend_text(stack: str) -> str:
    """The backend.tf the earlier generator wrote, byte for byte: the current text without ``encrypt = true``."""
    return backend_text(stack).replace("    encrypt              = true\n", "", 1)


def backend_contract(template: Path, work: Path, problems: list[str]) -> None:
    stack = "platform"
    scene = fresh(template, work, "backend_text")
    folder = scene.root / FOLDERS[stack]
    code, output = scene.run("backend", stack, environment={"AWS_ENDPOINT_URL_S3": "http://127.0.0.1:1", "AWS_ENDPOINT_URL_STS": "http://127.0.0.1:1"})
    expect(problems, code == 0, f"backend command: exit {code}: {output}")
    text = (folder / "backend.tf").read_text()
    for forbidden in (BUCKET, ACCOUNT, "us-west-2", PROJECT_PROFILE, ADMIN_PROFILE, "bucket", "region", "profile", "dynamodb"):
        expect(problems, forbidden not in text, f"backend.tf holds {forbidden!r}")
    expect(
        problems,
        'key                  = "terraform_state/platform/terraform.tfstate"' in text and "use_lockfile         = true" in text,
        "backend.tf lacks the key or the lock file",
    )
    result = run_command("terraform", [f"-chdir={folder}", "init", "-backend=false", "-input=false"], timeout=STEP_SECONDS)
    expect(problems, result.returncode == 0, f"terraform init -backend=false: {result.stdout[-300:]}{result.stderr[-300:]}")
    result = run_command("terraform", [f"-chdir={folder}", "fmt", "-check", "-diff"], timeout=STEP_SECONDS)
    expect(problems, result.returncode == 0, f"terraform fmt -check: {result.stdout[-400:]}")
    result = run_command("terraform", [f"-chdir={folder}", "validate"], timeout=STEP_SECONDS)
    expect(problems, result.returncode == 0, f"terraform validate: {result.stdout[-300:]}{result.stderr[-300:]}")
    code, output = scene.run("backend", stack)
    expect(problems, code == 0, f"the backend command must be idempotent: exit {code}: {output}")
    (folder / "backend.tf").write_text(earlier_backend_text(stack))
    code, output = scene.run("backend", stack)
    expect(
        problems,
        code == 0 and "backend: upgraded" in output and text_of(folder / "backend.tf") == text,
        f"the earlier backend.tf is upgraded: exit {code}: {output}",
    )
    code, output = scene.run("backend", stack)
    expect(problems, code == 0 and "backend: unchanged" in output, f"the upgrade is idempotent: exit {code}: {output}")
    # The environment is checked before any write, switched or not: a refused run leaves the earlier file in place.
    marker = folder / ".terraform" / "terraform.tfstate"
    for switched in (False, True):
        if switched:
            marker.parent.mkdir(exist_ok=True)
            marker.write_text(json.dumps({"version": 3, "backend": {"type": "s3", "config": {"encrypt": True}}}), encoding="utf-8")
        (folder / "backend.tf").write_text(earlier_backend_text(stack))
        code, output = scene.run("backend", stack, environment={"TF_CLI_ARGS": "-no-color"})
        expect(
            problems,
            code == 1 and "unset TF_CLI_ARGS" in output and text_of(folder / "backend.tf") == earlier_backend_text(stack),
            f"a refused environment must change no file (switched {switched}): exit {code}: {output}",
        )
    marker.unlink()
    (folder / "backend.tf").write_text(text.replace("use_lockfile         = true", "use_lockfile         = false"))
    code, output = scene.run("backend", stack)
    expect(problems, code == 1 and "backend: differs" in output, f"a changed backend.tf must be refused, not overwritten: exit {code}: {output}")
    main = (ROOT / "infra/main.tf").read_text()
    allowed = re.search(r"state_user_stacks\s*=\s*\[([^\]]*)\]", main)
    reach = re.search(r"reach_stacks\s*=\s*\[([^\]]*)\]", (ROOT / "infra/iam/state_prefix_reach.tf").read_text())
    expect(
        problems,
        allowed is not None and set(re.findall(r'"(\w+)"', allowed.group(1))) == set(STACKS),
        "state_user_stacks in infra/main.tf is not the six stacks the project user applies",
    )
    expect(
        problems,
        reach is not None and set(re.findall(r'"(\w+)"', reach.group(1))) == set(STACKS),
        "reach_stacks in infra/iam/state_prefix_reach.tf is not the six stacks",
    )
    for stack in STACKS:
        expect(problems, f'terraform_state/{stack}/terraform.tfstate"' in backend_text(stack), f"the backend of {stack} names another key")


def record_data_key(scene: Scene, key: str, stage: str = "key") -> None:
    """The durable record of the data key cutover in the scene's bucket and its cache in the scene's checkout, as ``data_key_cutover record`` writes them."""
    target = load_deployment(scene.root)
    text = json.dumps({"data_key_arn": key, "deployment": target.digest, "stage": stage}, indent=2) + "\n"
    scene.bucket.objects[CUTOVER_KEY] = text.encode()
    path = scene.root / RECORD_FOLDER / "data_key_cutover.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def migrated_backend_needs_the_durable_record(template: Path, work: Path, problems: list[str]) -> None:
    """A migrated backend is initialized, and a state is copied, only with a cutover record: with the record gone from the bucket and its cache gone from the
    checkout nothing says that the deployment is before its key, so the backend step and a fresh migration refuse before they change or initialize anything. A
    cache alone is refused too."""
    stack = "alerts"
    scene = fresh(template, work, "durable_record")
    folder = scene.root / FOLDERS[stack]
    cache_file = scene.root / RECORD_FOLDER / "data_key_cutover.json"
    key = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        pre_key = json.dumps({"data_key_arn": "", "deployment": load_deployment(scene.root).digest, "stage": "pre-key"}).encode()
        bucket.objects.pop(CUTOVER_KEY, None)
        cache_file.unlink(missing_ok=True)
        shutil.rmtree(folder / ".terraform")
        files = as_found(scene, stack)
        code, output = scene.run("backend", stack)
        expect(
            problems,
            code == 1 and "no data key cutover record" in output and as_found(scene, stack) == files,
            f"durable record: record and cache both missing must refuse the init: exit {code}: {output}",
        )
        other = "platform"
        code, output = scene.run("plan", other, "--phase", "before")
        expect(problems, code == 0 and "plan before: no change" in output, f"durable record: the plan before the other migration: exit {code}: {output}")
        code, output = scene.run("migrate", other)
        expect(
            problems,
            code == 1 and "no data key cutover record" in output and scene.key(other) not in bucket.objects,
            f"durable record: record and cache both missing must refuse the copy: exit {code}: {output}",
        )
        cache_file.write_bytes(pre_key)
        code, output = scene.run("backend", stack)
        expect(
            problems,
            code == 1 and "the bucket holds no data key cutover record" in output and as_found(scene, stack) == files,
            f"durable record: a cache without the bucket record must refuse: exit {code}: {output}",
        )
        record_data_key(scene, "", "pre-key")
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"durable record: the pre-key record initializes without a key: exit {code}: {output}")
        record_data_key(scene, key)
        bucket.data_key = key
        cache_file.unlink()
        code, output = scene.run("backend", stack)
        expect(
            problems,
            code == 1 and "DATA_KEY_ARN is unset or names another key" in output,
            f"durable record: without its cache the bucket record still decides: exit {code}: {output}",
        )
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        expect(problems, code == 0 and "backend: verified" in output, f"durable record: the recorded key initializes: exit {code}: {output}")


def data_key_is_named_on_every_state_write(template: Path, work: Path, problems: list[str]) -> None:
    """One bucket: the default stays SSE-S3, so the generated backend sets ``encrypt = true`` and the init passes ``kms_key_id``
    (the data key, from ``DATA_KEY_ARN``). Before the key exists the migration writes SSE-S3, which the bucket accepts. Once the cutover requires the key (the
    stand-in then denies every put that does not name SSE-KMS with exactly that key), the backend step points the switched backend at the key and every
    Terraform state and lock write names it. A key of another account is refused before any file changes."""
    stack = "alerts"
    scene = fresh(template, work, "data_key_named")
    folder = scene.root / FOLDERS[stack]
    marker = folder / ".terraform" / "terraform.tfstate"
    # Terraform's S3 backend checks the key ARN: the key ID must be a version 4 UUID, as KMS makes it (all zeros is refused).
    key = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    other = f"arn:aws:kms:us-west-2:{'2' * 12}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        expect(
            problems,
            bool(bucket.puts_naming) and all(tuple(named) in ((None, None), ("AES256", None)) for _, *named in bucket.puts_naming),
            f"before the key the writes name SSE-S3: {bucket.puts_naming}",
        )
        bucket.data_key = key
        record_data_key(scene, key)
        files = as_found(scene, stack)
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": other})
        expect(
            problems,
            code == 1 and "DATA_KEY_ARN is not a key of the project account and region" in output and as_found(scene, stack) == files,
            f"a key of another account is refused before any change: exit {code}: {output}",
        )
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        configured = json.loads(marker.read_text(encoding="utf-8"))["backend"]["config"]
        expect(
            problems,
            code == 0 and "backend: verified" in output and configured.get("encrypt") is True and configured.get("kms_key_id") == key,
            f"the switched backend names the data key: exit {code}: {output}; cached {sorted(configured)}",
        )
        same_account = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/1a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
        for label, environment in (("no key", {}), ("another key", {"DATA_KEY_ARN": same_account})):
            files, writes = as_found(scene, stack), len(bucket.puts_naming)
            code, output = scene.run("backend", stack, environment=environment)
            expect(
                problems,
                code == 1 and "DATA_KEY_ARN is unset or names another key" in output and "verified" not in output,
                f"a rerun with {label} on the keyed backend is refused: exit {code}: {output}",
            )
            expect(problems, as_found(scene, stack) == files and len(bucket.puts_naming) == writes, f"a rerun with {label} leaves the keyed backend as it was")
        before = len(bucket.puts_naming)
        result = run_command(
            "terraform",
            [f"-chdir={folder}", "apply", "-auto-approve", "-input=false", "-no-color", "-replace=terraform_data.r0"],
            env=scene.environment(),
            timeout=STEP_SECONDS,
        )
        wrote = bucket.puts_naming[before:]
        expect(
            problems,
            result.returncode == 0
            and any(name.endswith(".tfstate") for name, *_ in wrote)
            and any(name.endswith(".tflock") for name, *_ in wrote)
            and all(tuple(named) == ("aws:kms", key) for _, *named in wrote),
            f"every state and lock write names the data key: exit {result.returncode}: {(result.stdout + result.stderr)[-400:]}; writes {wrote}",
        )


def backend_end_state(template: Path, work: Path, problems: list[str]) -> None:
    """Cutover step 1 on a switched stack reports done only from its end state, on every attempt: the generated file, an init on it (Terraform then caches
    settings without encrypt) and the migrated state read through the backend. A failed init or read refuses by name and leaves the file as the run found
    it; the retry reaches the end state once the step works. Three starts: the current file with a cache that still sets encrypt, a missing file with that
    cache and the earlier file. TF_DATA_DIR (with the stack's cache in place and moved to the named folder) and TF_WORKSPACE are refused before any file
    changes. The state read through the backend must be the recorded migration or a later state of it: a missing remote object (Terraform reads it as an
    empty state), a lower serial and another lineage are refused by name, and a rerun after a later apply that raised the serial passes while verify still
    wants the recorded state exactly."""
    stack = "alerts"
    scene = fresh(template, work, "backend_end_state")
    folder = scene.root / FOLDERS[stack]
    backend = folder / "backend.tf"
    marker = folder / ".terraform" / "terraform.tfstate"

    def cached_encrypt() -> object:
        return json.loads(marker.read_text(encoding="utf-8"))["backend"]["config"].get("encrypt")

    def cache_encrypt() -> None:
        cached = json.loads(marker.read_text(encoding="utf-8"))
        cached["backend"]["config"].pop("encrypt", None)
        marker.write_text(json.dumps(cached), encoding="utf-8")

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        starts = (("current file", backend_text(stack)), ("missing file", None), ("earlier file", earlier_backend_text(stack)))
        # The init reads the state object once; the read through the backend is the next read.
        failures = (("the init", 0, "the init on the generated text failed"), ("the state read", 1, "the state could not be read"))
        for (start, found), (step, reads, refusal) in [(each, failure) for each in starts for failure in failures]:
            if found is None:
                backend.unlink(missing_ok=True)
                cache_encrypt()
            elif found == earlier_backend_text(stack):
                code, output = init_earlier(scene, stack)
                expect(problems, code == 0 and cached_encrypt() is None, f"{start}: the init on the earlier file: {output[-300:]}")
            else:
                backend.write_text(found, encoding="utf-8")
                cache_encrypt()
            for attempt in ("first run", "retry"):
                bucket.faults.deny_get_after = {scene.key(stack): bucket.reads.get(scene.key(stack), 0) + reads}
                files = as_found(scene, stack)
                code, output = scene.run("backend", stack)
                expect(
                    problems,
                    code == 1 and f"backend: {refusal}" in output and text_of(backend) == found and as_found(scene, stack) == files,
                    f"{start}, {attempt} with {step} failing: it must refuse by name and leave the file and the cache as found: exit {code}: {output}",
                )
            bucket.faults.deny_get_after = {}
            if start == "earlier file":
                # The earlier file with its cached encrypt is a working backend as found: an ordinary command still reads the state after the refusals.
                pulled_code, pulled = ordinary_pull(scene, stack)
                expect(
                    problems,
                    pulled_code == 0 and state_migration.same_state(bucket.objects[scene.key(stack)], pulled),
                    f"{start}: an ordinary state pull after the refusals with {step} failing: exit {pulled_code}",
                )
            code, output = scene.run("backend", stack)
            expect(
                problems,
                code == 0 and "backend: verified" in output and text_of(backend) == backend_text(stack) and cached_encrypt() is True,
                f"{start}, retry after {step} works: exit {code}: {output}; cached encrypt {cached_encrypt()}",
            )
            code, output = scene.run("verify", stack)
            expect(problems, code == 0 and "verify: equal" in output, f"{start}: the verified backend does not read the state: exit {code}: {output}")
        # TF_DATA_DIR moves the folder where Terraform caches its backend settings. The run refuses it before any file changes: with the stack's own cache
        # still in place and with that cache moved to the named folder (the stack folder then shows no switched backend).
        for label, move in (("beside the stack's own cache", False), ("with the stack's cache moved there", True)):
            moved = folder / f"data_{'moved' if move else 'beside'}"
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            if move:
                (folder / ".terraform").rename(moved)
            code, output = scene.run("backend", stack, environment={"TF_DATA_DIR": str(moved)})
            expect(
                problems,
                code == 1 and "unset TF_DATA_DIR" in output and text_of(backend) == earlier_backend_text(stack),
                f"TF_DATA_DIR {label} must be refused before any file changes: exit {code}: {output}",
            )
            if move:
                moved.rename(folder / ".terraform")
        # TF_WORKSPACE moves the workspace that the state read reads; only the default workspace moves.
        code, output = scene.run("backend", stack, environment={"TF_WORKSPACE": "other"})
        expect(
            problems,
            code == 1 and "unset TF_WORKSPACE" in output and text_of(backend) == earlier_backend_text(stack),
            f"TF_WORKSPACE must be refused before any file changes: exit {code}: {output}",
        )
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output and cached_encrypt() is True, f"the retry without TF_DATA_DIR: exit {code}: {output}")
        # The state read through the backend must be the recorded migration or a later state of it: the record's lineage and a serial at or above the
        # record's. Terraform reads a missing remote object as an empty state, with success.
        key = scene.key(stack)
        original = bucket.objects[key]
        document = json.loads(original)

        def variant(**changes: object) -> bytes:
            return (json.dumps({**document, **changes}, indent=2) + "\n").encode()

        refused = (
            ("a missing remote state object", None, "the state read through the backend is empty"),
            ("a remote state of a lower serial", variant(serial=document["serial"] - 1), "the state read through the backend is older than the record"),
            (
                "a remote state of another lineage",
                variant(serial=document["serial"] + 1, lineage="another-lineage"),
                "the state read through the backend has another lineage than the record",
            ),
        )
        for label, data, refusal in refused:
            if data is None:
                del bucket.objects[key]
            else:
                bucket.objects[key] = data
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            files = as_found(scene, stack)
            code, output = scene.run("backend", stack)
            expect(
                problems,
                code == 1 and f"backend: {refusal}" in output and as_found(scene, stack) == files,
                f"{label} must be refused by name and leave the file and the cache as found: exit {code}: {output}",
            )
        bucket.objects[key] = original
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the retry with the recorded object back: exit {code}: {output}")
        # Cutover steps 2 and 3 apply migrated stacks after step 1: a rerun of step 1 after an apply that raised the serial (and the counts) passes, while
        # verify, which runs right after the migration, still wants the recorded state exactly.
        (folder / "main.tf").write_text((folder / "main.tf").read_text() + '\nresource "terraform_data" "later" {\n  input = "later"\n}\n')
        applied = run_command(
            "terraform",
            [f"-chdir={folder}", "apply", "-auto-approve", "-input=false", "-no-color", "-replace=terraform_data.r0"],
            env=scene.environment(),
            timeout=STEP_SECONDS,
        )
        later = json.loads(bucket.objects[key])
        expect(
            problems, applied.returncode == 0 and later["serial"] > document["serial"], f"the later apply: exit {applied.returncode}: {applied.stdout[-300:]}"
        )
        for attempt in ("first run", "rerun"):
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            code, output = scene.run("backend", stack)
            expect(
                problems,
                code == 0 and "backend: verified" in output and text_of(backend) == backend_text(stack),
                f"step 1 after a later apply, {attempt}: exit {code}: {output}",
            )
        # The init reads the object once and the state read once more; the third read is the verifier's own read of the object, which must be the same state.
        bucket.faults.corrupt_get_after = {key: bucket.reads.get(key, 0) + 2}
        files = as_found(scene, stack)
        code, output = scene.run("backend", stack)
        bucket.faults.corrupt_get_after = {}
        expect(
            problems,
            code == 1 and "backend: the remote object differs from the state read through the backend" in output and as_found(scene, stack) == files,
            f"a remote object that reads as another state than the backend's must be refused by name: exit {code}: {output}",
        )
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the retry after the object reads back true: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(
            problems,
            code == 1 and "verify: the state read through the backend differs from the record" in output,
            f"verify after a later apply: exit {code}: {output}",
        )


def backend_without_cache(template: Path, work: Path, problems: list[str]) -> None:
    """The backend step on a migrated stack whose ``.terraform`` folder is missing still checks its end state, on every attempt and with a ``done`` or a
    ``switched`` record: it initializes the backend on the generated file, which reads the bucket, and reports done only when the migrated state is there. With
    the remote state object missing, each attempt refuses by name and leaves the file as found."""
    stack = "alerts"
    scene = fresh(template, work, "backend_without_cache")
    folder = scene.root / FOLDERS[stack]
    backend = folder / "backend.tf"
    cache = folder / ".terraform"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        code, output = scene.run("verify", stack)
        expect(
            problems, code == 0 and json.loads(scene.record(stack).read_text())["stage"] == "done", f"verify before the cache is removed: exit {code}: {output}"
        )
        key = scene.key(stack)
        original = bucket.objects[key]

        def attempt(label: str) -> tuple[int, str, int]:
            shutil.rmtree(cache, ignore_errors=True)
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            before = len(bucket.requests())
            code, output = scene.run("backend", stack)
            return code, output, len(bucket.requests()) - before

        for stage in ("done", "switched"):
            record = json.loads(scene.record(stack).read_text())
            scene.record(stack).write_text(json.dumps({**record, "stage": stage}, indent=2) + "\n", encoding="utf-8")
            for each in ("first attempt", "retry"):
                code, output, requests = attempt(each)
                expect(
                    problems,
                    code == 0 and "backend: verified" in output and requests > 0 and cache.is_dir() and text_of(backend) == backend_text(stack),
                    f"record {stage}, no cache, {each}: the end state must be checked in the bucket: exit {code}, {requests} requests: {output}",
                )
        del bucket.objects[key]
        for each in ("first attempt", "retry"):
            code, output, requests = attempt(each)
            expect(
                problems,
                code == 1 and "backend: the state read through the backend is empty" in output and text_of(backend) == earlier_backend_text(stack),
                f"no cache and no remote object, {each}: it must refuse by name and leave the file as found: exit {code}, {requests} requests: {output}",
            )
        bucket.objects[key] = original
        code, output, _ = attempt("with the object back")
        expect(problems, code == 0 and "backend: verified" in output, f"no cache, the object back: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"verify after the cache was rebuilt: exit {code}: {output}")


def backend_cache_loss_keeps_the_recorded_key(template: Path, work: Path, problems: list[str]) -> None:
    """A switched backend that names the data key is initialized again only with the key of the durable cutover record, also when the ``.terraform`` folder is
    gone (a fresh worktree), so nothing cached says which key it was: without ``DATA_KEY_ARN`` and with another key the backend step refuses before it changes
    backend.tf, initializes anything or reads the bucket. With the recorded key it caches that key again. Without a record a
    ``DATA_KEY_ARN`` names no recorded key and is refused too, by the backend step and by a migration that would copy with it."""
    stack = "alerts"
    scene = fresh(template, work, "backend_cache_loss")
    folder = scene.root / FOLDERS[stack]
    cache = folder / ".terraform"
    marker = cache / "terraform.tfstate"
    backend = folder / "backend.tf"
    key = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    same_account = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/1a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        record = scene.root / RECORD_FOLDER / "data_key_cutover.json"
        files, requests = as_found(scene, stack), len(state_requests(bucket))
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        expect(
            problems,
            code == 1 and "no data key cutover record" in output and as_found(scene, stack) == files and len(state_requests(bucket)) == requests,
            f"cache loss: a key that no record names must be refused before anything changes: exit {code}: {output}",
        )
        other_stack = "platform"
        code, output = scene.run("plan", other_stack, "--phase", "before")
        expect(problems, code == 0 and "plan before: no change" in output, f"cache loss: the plan before the other migration: exit {code}: {output}")
        code, output = scene.run("migrate", other_stack, environment={"DATA_KEY_ARN": key})
        expect(
            problems,
            code == 1 and "no data key cutover record" in output and scene.key(other_stack) not in bucket.objects,
            f"cache loss: a migration with a key that no record names must stop before the copy: exit {code}: {output}",
        )
        record_data_key(scene, key)
        bucket.data_key = key
        code, output = scene.run("plan", "jobs", "--phase", "before")
        call = (text_of(scene.root / "wrapper_calls.log") or "").splitlines()[-1]
        expect(problems, code == 0 and call.endswith("before_data_key=no"), f"once the key is recorded, no plan takes --before-data-key: exit {code}: {call}")
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        expect(problems, code == 0 and "backend: verified" in output, f"cache loss: the backend step with the recorded key: exit {code}: {output}")
        for label, environment in (("no key", {}), ("another key", {"DATA_KEY_ARN": same_account})):
            shutil.rmtree(cache, ignore_errors=True)
            text, requests = text_of(backend), len(state_requests(bucket))
            code, output = scene.run("backend", stack, environment=environment)
            expect(
                problems,
                code == 1 and "DATA_KEY_ARN is unset or names another key" in output and "verified" not in output,
                f"cache loss, {label}: the backend step must refuse by name: exit {code}: {output}",
            )
            expect(
                problems,
                not marker.exists() and text_of(backend) == text and len(state_requests(bucket)) == requests,
                f"cache loss, {label}: nothing may be initialized, rewritten or read: {len(state_requests(bucket)) - requests} requests",
            )
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        configured = json.loads(marker.read_text(encoding="utf-8"))["backend"]["config"] if marker.is_file() else {}
        expect(
            problems,
            code == 0 and "backend: verified" in output and configured.get("kms_key_id") == key,
            f"cache loss, the recorded key: exit {code}: {output}; cached {sorted(configured)}",
        )
        record.unlink()
        bucket.objects.pop(CUTOVER_KEY)
        code, output = scene.run("backend", stack, environment={"DATA_KEY_ARN": key})
        expect(problems, code == 1 and "no data key cutover record" in output, f"cache loss: a removed record with a given key: exit {code}: {output}")


def backend_whole_document(template: Path, work: Path, problems: list[str]) -> None:
    """The backend step compares the state read through Terraform with the object read straight from the bucket as whole documents: one changed resource
    output with the same serial, lineage and counts is refused by name, whichever of the two reads carries it, and leaves the file as found. The same
    document with sorted keys and another layout passes."""
    stack = "alerts"
    scene = fresh(template, work, "backend_whole_document")
    folder = scene.root / FOLDERS[stack]
    backend = folder / "backend.tf"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        code, output = scene.run("verify", stack)
        expect(problems, code == 0, f"verify before the variants: exit {code}: {output}")
        key = scene.key(stack)
        document = json.loads(bucket.objects[key])
        different = copy.deepcopy(document)
        attributes = different["resources"][0]["instances"][0]["attributes"]
        # The same length keeps the size Terraform reads first equal to the object's.
        attributes["output"]["value"] = "x" * len(attributes["output"]["value"])
        changed = (json.dumps(different, indent=2) + "\n").encode()
        expect(
            problems,
            state_migration.fingerprint(changed) == state_migration.fingerprint(bucket.objects[key]),
            "the changed document must keep the serial, lineage and counts",
        )
        relaid = json.dumps(document, sort_keys=True).encode()
        # A patch number too long for an integer parse must be refused by name, not end the step with a traceback.
        long_version = copy.deepcopy(document)
        long_version["terraform_version"] = "1.16." + "9" * 4301
        unparsable = json.dumps(long_version, indent=2).encode() + b"\n"
        # Each run reads the object three times: the init, the state read through the backend and the verifier's own read straight from the bucket.
        for label, offset, data, accepted in (
            ("the object read straight from the bucket", 3, changed, False),
            ("the state read through the backend", 2, changed, False),
            ("the object read straight from the bucket with a 4,301-digit patch version", 3, unparsable, False),
            ("the object read straight from the bucket, relaid with sorted keys", 3, relaid, True),
        ):
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + offset, data)}
            files = as_found(scene, stack)
            code, output = scene.run("backend", stack)
            bucket.faults.replace_get = {}
            if accepted:
                expect(problems, code == 0 and "backend: verified" in output, f"{label} is the same document and must pass: exit {code}: {output}")
                continue
            expect(
                problems,
                code == 1 and "backend: the remote object differs from the state read through the backend" in output and as_found(scene, stack) == files,
                f"{label} with one changed resource output must be refused by name and leave the file as found: exit {code}: {output}",
            )
        # A hand-edited record whose serial is not a whole number is refused by name before any comparison, and the file is put back.
        record_path = scene.record(stack)
        record_text = record_path.read_bytes()
        for label, serial in (("a string serial", '"3"'), ("a fractional serial", "3.5")):
            edited = json.loads(record_text)
            edited["serial"] = "SERIAL"
            record_path.write_bytes(json.dumps(edited).replace('"SERIAL"', serial).encode())
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            files = as_found(scene, stack)
            code, output = scene.run("backend", stack)
            expect(
                problems,
                code == 1 and "record: cannot be read" in output and as_found(scene, stack) == files,
                f"a record with {label} must be refused by name and leave the file as found: exit {code}: {output}",
            )
        record_path.write_bytes(record_text)
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the retry with both reads true: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"verify after the variants: exit {code}: {output}")


def record_admission(template: Path, work: Path, problems: list[str]) -> None:
    """The migration record is read against a closed schema before any step uses it: exactly its eight fields, a known stage, a whole non-negative serial
    and counts, a non-empty lineage, the stack's own name, a 64-character lowercase hexadecimal digest and no field written twice. Every variant is refused
    by name by the backend step before it changes backend.tf or the backend settings Terraform cached (an earlier file with a cached encrypt, as a real init
    leaves it), so an ordinary state pull still reads the migrated state; check, both plans, migrate and verify refuse a bad record the same way. A bad record
    before the copy stops migrate before it writes anything: no backup, no remote key and no backend file. The true record then passes again."""
    stack = "alerts"
    scene = fresh(template, work, "record_admission")
    folder = scene.root / FOLDERS[stack]
    backend = folder / "backend.tf"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        record_path = scene.record(stack)
        original = record_path.read_bytes()
        document = json.loads(original)
        code, output = init_earlier(scene, stack)
        expect(problems, code == 0, f"record admission: the init on the earlier file: {output[-300:]}")
        marker = folder / ".terraform" / "terraform.tfstate"
        found = as_found(scene, stack)
        expect(problems, found[1] is not None and b'"encrypt": true' not in found[1], "record admission: the cache holds the encrypt of the current text")

        def dumped(value: object) -> bytes:
            return (json.dumps(value, indent=2) + "\n").encode()

        variants = {
            "a string serial": original.replace(f'"serial": {document["serial"]}'.encode(), b'"serial": "3"', 1),
            "a Boolean instance count": dumped({**document, "instances": True}),
            "a fractional resource count": dumped({**document, "resources": float(document["resources"])}),
            "a negative serial": dumped({**document, "serial": -1}),
            "a missing digest": dumped({key: value for key, value in document.items() if key != "sha256"}),
            "a serial written twice, the last one true": original.replace(b'"serial": ', b'"serial": "discarded", "serial": ', 1),
            "an added field": dumped({**document, "note": "added"}),
            "a stage of another type": dumped({**document, "stage": []}),
            "an unknown stage": dumped({**document, "stage": "moved"}),
            "an empty lineage": dumped({**document, "lineage": ""}),
            "a digest in capitals": dumped({**document, "sha256": document["sha256"].upper()}),
            "a short digest": dumped({**document, "sha256": document["sha256"][:63]}),
            "the record of another stack": dumped({**document, "stack": "jobs"}),
            "a list instead of an object": dumped([document]),
        }
        commands: tuple[tuple[str, list[str]], ...] = (
            ("backend", []),
            ("check", []),
            ("plan", ["--phase", "before"]),
            ("plan", ["--phase", "after"]),
            ("migrate", []),
            ("verify", []),
        )
        every_command = ("a negative serial", "a missing digest")
        objects = dict(bucket.objects)
        for label, payload in variants.items():
            for command, extra in commands if label in every_command else commands[:1]:
                record_path.write_bytes(payload)
                backend.write_bytes(found[0] or b"")
                marker.write_bytes(found[1] or b"")
                code, output = scene.run(command, stack, *extra)
                expect(
                    problems,
                    code == 1 and "record: cannot be read" in output and "Traceback" not in output,
                    f"a record with {label}: {command} {extra} must refuse it by name: exit {code}: {output}",
                )
                expect(problems, as_found(scene, stack) == found, f"a record with {label}: {command} {extra} changed backend.tf or the cached settings")
                expect(problems, record_path.read_bytes() == payload and bucket.objects == objects, f"a record with {label}: {command} {extra} wrote")
                pulled_code, pulled = ordinary_pull(scene, stack)
                expect(
                    problems,
                    pulled_code == 0 and state_migration.same_state(objects[scene.key(stack)], pulled),
                    f"a record with {label}: an ordinary state pull after the {command} refusal: exit {pulled_code}",
                )
        record_path.write_bytes(original)
        backend.write_bytes(found[0] or b"")
        marker.write_bytes(found[1] or b"")
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"record admission: the true record passes the backend step: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"record admission: verify with the true record: exit {code}: {output}")
        # Before the copy: a bad record of a run that stopped after its copy stops migrate before the backup, the copy and the backend file.
        other = "jobs"
        code, output = scene.run("plan", other, "--phase", "before")
        expect(problems, code == 0, f"record admission: plan before of {other}: exit {code}: {output}")
        local = scene.state_file(other)
        local_before = local.read_bytes()
        bad = dumped({**document, "stack": other, "stage": "copied", "serial": -1})
        scene.record(other).write_bytes(bad)
        code, output = scene.run("migrate", other)
        expect(problems, code == 1 and "record: cannot be read" in output, f"a bad record before the copy must stop migrate by name: exit {code}: {output}")
        expect(
            problems,
            scene.key(other) not in bucket.objects
            and not (scene.root / RECORD_FOLDER / f"{other}.local_state.json").exists()
            and as_found(scene, other)[0] is None
            and scene.record(other).read_bytes() == bad
            and local.read_bytes() == local_before,
            "a bad record before the copy: migrate wrote the remote key, a backup, backend.tf, the record or the local state",
        )
        pulled_code, pulled = ordinary_pull(scene, other)
        expect(
            problems,
            pulled_code == 0 and state_migration.same_state(local_before, pulled),
            f"a bad record before the copy: an ordinary state pull: exit {pulled_code}",
        )
        scene.record(other).unlink()
        code, output = scene.run("migrate", other)
        expect(problems, code == 0 and "migration: done" in output, f"migrate once the bad record is gone: exit {code}: {output}")


def whole_document_reads(template: Path, work: Path, problems: list[str]) -> None:
    """The other steps that read the migrated state through the backend compare it with the state they hold as whole documents too: the switch of a first
    migrate (the stack is restored), verify and a resumed migrate each refuse a state read through the backend with one changed resource output and the
    same serial, lineage and counts, change no record, and pass once the read is true."""
    stack = "jobs"
    scene = fresh(template, work, "whole_document_reads")

    def changed(data: bytes) -> bytes:
        document = json.loads(data)
        attributes = document["resources"][0]["instances"][0]["attributes"]
        # The same length keeps the size Terraform reads first equal to the object's.
        attributes["output"]["value"] = "x" * len(attributes["output"]["value"])
        result = (json.dumps(document, indent=2) + "\n").encode()
        expect(problems, state_migration.fingerprint(result) == state_migration.fingerprint(data), "the changed document must keep its fingerprint")
        return result

    def stage() -> str:
        return str(json.loads(scene.record(stack).read_text())["stage"])

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        key = scene.key(stack)
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"whole document: plan before: exit {code}: {output}")
        original = scene.state_file(stack).read_bytes()
        # A first migrate reads the object four times: the read-back of the copy, twice in the init and the state read through the backend.
        bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + 4, changed(original))}
        code, output = scene.run("migrate", stack)
        bucket.faults.replace_get = {}
        expect(
            problems,
            code == 1 and "backend: the state read through the backend does not equal the local state; the stack is back on its local state" in output,
            f"a first migrate whose state read through the backend is another document must restore the stack: exit {code}: {output}",
        )
        expect(problems, scene.state_file(stack).read_bytes() == original and stage() == "copied", "the refused switch changed the local state or the record")
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"the migrate retry with a true read: exit {code}: {output}")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 0, f"whole document: plan after: exit {code}: {output}")
        # verify and a resumed migrate read the state through the backend first and the object straight from the bucket next.
        bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + 1, changed(bucket.objects[key]))}
        code, output = scene.run("verify", stack)
        bucket.faults.replace_get = {}
        expect(
            problems,
            code == 1 and "verify: the remote object differs from the state read through the backend" in output and stage() == "switched",
            f"verify must refuse a state read through the backend that is another document and keep the record: exit {code}: {output}",
        )
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and stage() == "done", f"verify with a true read: exit {code}: {output}")
        record = json.loads(scene.record(stack).read_text())
        scene.record(stack).write_text(json.dumps({**record, "stage": "copied"}), encoding="utf-8")
        bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + 1, changed(bucket.objects[key]))}
        code, output = scene.run("migrate", stack)
        bucket.faults.replace_get = {}
        expect(
            problems,
            code == 1 and "backend: switched, but the state read through it is not the recorded one" in output and stage() == "copied",
            f"a resumed migrate must refuse a state read through the backend that is another document and keep the record: exit {code}: {output}",
        )
        code, output = scene.run("migrate", stack)
        expect(
            problems,
            code == 0 and "backend: switched (resumed" in output and stage() == "switched",
            f"the resumed migrate with a true read: exit {code}: {output}",
        )


def written_version(data: bytes) -> str:
    """The ``terraform_version`` of a state document, which is the version of the Terraform that wrote it."""
    return str(json.loads(data)["terraform_version"])


def with_version(data: bytes, old: str, new: str) -> bytes:
    """The same bytes with only the ``terraform_version`` value replaced."""
    field = b'"terraform_version": "%s"'
    changed = data.replace(field % old.encode(), field % new.encode())
    if changed.count(field % new.encode()) != 1 or new != old and changed == data:
        raise RuntimeError(f"the state does not hold terraform_version {old} exactly once")
    return changed


def prior_patch_version(template: Path, work: Path, problems: list[str]) -> None:
    """A state that an earlier patch of the pinned Terraform wrote migrates, verifies and passes the backend step: Terraform rewrites ``terraform_version``
    to its own version on every read, and that field passes by Terraform's rule (the same major and minor version, the reading version at or above the
    written one). A failed switch on such a state restores the stack and says so. A remote object written by another major or minor version or by a later
    patch than the reading Terraform is refused."""
    stack = "alerts"
    scene = fresh(template, work, "prior_patch_version")
    backend = scene.root / FOLDERS[stack] / "backend.tf"
    state = scene.state_file(stack)
    current = written_version(state.read_bytes())
    major, minor, patch = (int(part) for part in current.split("."))
    if patch == 0:
        raise RuntimeError(f"the pinned Terraform {current} has no earlier patch for this case")
    earlier = f"{major}.{minor}.{patch - 1}"
    original = with_version(state.read_bytes(), current, earlier)
    state.write_bytes(original)
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        key = scene.key(stack)
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"earlier patch: plan before: exit {code}: {output}")
        # Every read after the read-back of the copy returns another serial: the switch fails and the restore reads the local state again.
        bucket.faults.corrupt_get_after = {key: 1}
        code, output = scene.run("migrate", stack)
        bucket.faults.corrupt_get_after = {}
        expect(
            problems,
            code == 1 and "the stack is back on its local state" in output and "backend: restored" in output and state.read_bytes() == original,
            f"a failed switch on a state of Terraform {earlier} must restore the original bytes and say so: exit {code}: {output}",
        )
        migrate_fully(scene, stack, problems)
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"verify of a state of Terraform {earlier}: exit {code}: {output}")
        expect(problems, written_version(bucket.objects[key]) == earlier, "the migration must copy the original bytes, not a state Terraform wrote again")
        backend.write_text(earlier_backend_text(stack), encoding="utf-8")
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the backend step on a state of Terraform {earlier}: exit {code}: {output}")
        # The backend step reads the object a third time straight from the bucket: only that read carries the other writer version.
        for other in (f"{major + 1}.{minor}.{patch}", f"{major}.{minor - 1}.{patch}", f"{major}.{minor}.{patch + 1}"):
            backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + 3, with_version(bucket.objects[key], earlier, other))}
            code, output = scene.run("backend", stack)
            bucket.faults.replace_get = {}
            expect(
                problems,
                code == 1
                and "backend: the remote object differs from the state read through the backend" in output
                and text_of(backend) == earlier_backend_text(stack),
                f"a remote object written by Terraform {other} and read by Terraform {current} must be refused: exit {code}: {output}",
            )
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the backend retry with the true object: exit {code}: {output}")


EXACT_VALUES = """resource "terraform_data" "r0" {
  input = "value0"
}

output "text" {
  value = "abcdef"
}

output "whole" {
  value = 12345678901234567890
}

output "fraction" {
  value = 0.123456789012345678901
}

output "nested" {
  value = { outer = { inner = 1.00000000000000000001 } }
}

output "items" {
  value = [2.000000000000000000001, "z"]
}

output "flag" {
  value = true
}

output "small" {
  value = 7
}
"""
# Each value changed by the smallest step, as (name, the text Terraform wrote, its replacement, the same length). A change of the same length keeps the size
# Terraform reads first equal to the object's, so it can also stand in for the state read through the backend.
EXACT_VALUE_CHANGES = (
    ("string", b'"value": "abcdef"', b'"value": "abcdeg"', True),
    ("integer", b'"value": 12345678901234567890', b'"value": 12345678901234567891', True),
    ("decimal", b'"value": 0.123456789012345678901', b'"value": 0.123456789012345678900', True),
    ("nested object", b'"inner": 1.00000000000000000001', b'"inner": 1.00000000000000000002', True),
    ("list", b"2.000000000000000000001,", b"2.000000000000000000002,", True),
    ("integer written as a decimal", b'"value": 7,', b'"value": 7.0,', False),
    ("number written as a string", b'"value": 7,', b'"value": "7",', False),
    ("Boolean written as a number", b'"value": true,', b'"value": 1,', False),
    ("key written twice", b'"value": 7,', b'"value": 8, "value": 7,', False),
)


def check_entry(address: str, *objects: tuple[str, str]) -> dict[str, Any]:
    """One entry of a state's ``check_results`` as Terraform writes it."""
    return {
        "object_kind": "var" if address.startswith("var.") else "resource",
        "config_addr": address,
        "status": "pass",
        "objects": [{"object_addr": name, "status": status} for name, status in objects],
    }


def check_results_order(problems: list[str]) -> None:
    """Terraform writes the entries of ``check_results``, and the objects of each, in a new order on every write, so only that order may differ between two
    reads of one state. Every entry is compared exactly, and the order of any other list counts."""
    region, many = check_entry("var.region", ("var.region", "pass")), check_entry("data.a.b", ("data.a.b[0]", "pass"), ("data.a.b[1]", "pass"))
    turned = {**many, "objects": many["objects"][::-1]}
    state: dict[str, Any] = {"version": 4, "terraform_version": "1.16.4", "resources": [{"name": "a"}, {"name": "b"}], "check_results": [region, many]}
    failed = check_entry("data.a.b", ("data.a.b[0]", "pass"), ("data.a.b[1]", "fail"))
    reads: tuple[tuple[str, bool, dict[str, Any]], ...] = (
        ("the entries in another order", True, {"check_results": [many, region]}),
        ("the objects of an entry in another order", True, {"check_results": [turned, region]}),
        ("another status of an entry", False, {"check_results": [many, {**region, "status": "fail"}]}),
        ("another status of an object", False, {"check_results": [failed, region]}),
        ("an entry less", False, {"check_results": [region]}),
        ("an entry twice", False, {"check_results": [region, many, many]}),
        ("one entry twice in place of the other", False, {"check_results": [region, region]}),
        ("an object less", False, {"check_results": [region, {**many, "objects": many["objects"][:1]}]}),
        ("no check results", False, {"check_results": None}),
        ("the resources in another order", False, {"resources": state["resources"][::-1]}),
    )
    for name, same, change in reads:
        found = state_migration.same_state(json.dumps(state).encode(), json.dumps({**state, **change}).encode())
        expect(problems, found is same, f"a state read back with {name} must {'equal' if same else 'differ from'} the written one")


def exact_values(template: Path, work: Path, problems: list[str]) -> None:
    """Every comparison of two state documents compares every value exactly: a state that the pinned Terraform wrote with a 21-digit decimal, an integer
    above 2^63 and nested and list numbers migrates and verifies, and each value changed by the smallest step (a string, an integer, a decimal, a number in a
    nested object, a number in a list, and a number or a Boolean of another JSON type) with the same serial, lineage and counts is refused by the switch of
    a first migrate, the backend step and verify, whichever read carries it."""
    check_results_order(problems)
    stack = "alerts"
    scene = fresh(template, work, "exact_values")
    folder = scene.root / FOLDERS[stack]
    backend = folder / "backend.tf"
    (folder / "main.tf").write_text(EXACT_VALUES, encoding="utf-8")
    result = run_command("terraform", [f"-chdir={folder}", "apply", "-auto-approve", "-input=false"], timeout=STEP_SECONDS)
    if result.returncode:
        raise RuntimeError(f"applying the exact values failed: {result.stdout[-400:]}{result.stderr[-400:]}")

    def changed(data: bytes, old: bytes, new: bytes) -> bytes:
        if data.count(old) != 1:
            raise RuntimeError(f"the state does not hold {old!r} exactly once")
        result = data.replace(old, new)
        expect(problems, state_migration.fingerprint(result) == state_migration.fingerprint(data), f"{new!r} must keep the fingerprint")
        return result

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        key = scene.key(stack)
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"exact values: plan before: exit {code}: {output}")
        original = scene.state_file(stack).read_bytes()
        _, old, new, _ = EXACT_VALUE_CHANGES[2]
        # A first migrate reads the object four times: the read-back of the copy, twice in the init and the state read through the backend.
        bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + 4, changed(original, old, new))}
        code, output = scene.run("migrate", stack)
        bucket.faults.replace_get = {}
        expect(
            problems,
            code == 1 and "the state read through the backend does not equal the local state; the stack is back on its local state" in output,
            f"a first migrate whose state read through the backend has another decimal must restore the stack: exit {code}: {output}",
        )
        migrate_fully(scene, stack, problems)
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"verify of the state with exact values: exit {code}: {output}")
        stored = bucket.objects[key]
        # The backend step reads the object three times: the init, the state read through the backend and its own read straight from the bucket. verify
        # reads the state through the backend first and the object straight from the bucket next (whose digest the record checks on its own). A refused
        # backend step puts the earlier file back, so verify runs only after a backend step that passed.
        runs = [("backend", "the object read straight from the bucket", 3, name, old, new) for name, old, new, _ in EXACT_VALUE_CHANGES]
        runs += [("backend", "the state read through the backend", 2, name, old, new) for name, old, new, same in EXACT_VALUE_CHANGES if same]
        runs += [("verify", "the state read through the backend", 1, name, old, new) for name, old, new, same in EXACT_VALUE_CHANGES if same]
        for step, read, offset, name, old, new in runs:
            if step == "backend":
                backend.write_text(earlier_backend_text(stack), encoding="utf-8")
            elif text_of(backend) != backend_text(stack):
                code, output = scene.run("backend", stack)
                expect(problems, code == 0 and "backend: verified" in output, f"the backend step before verify: exit {code}: {output}")
            bucket.faults.replace_get = {key: (bucket.reads.get(key, 0) + offset, changed(stored, old, new))}
            code, output = scene.run(step, stack)
            bucket.faults.replace_get = {}
            expect(
                problems,
                code == 1 and f"{step}: the remote object differs from the state read through the backend" in output,
                f"{step} with a changed {name} in {read} must be refused by name: exit {code}: {output}",
            )
        code, output = scene.run("backend", stack)
        expect(problems, code == 0 and "backend: verified" in output, f"the backend step with both reads true: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "verify: equal" in output, f"verify after the changed values: exit {code}: {output}")


PARTIAL_STORAGE = 'resource "terraform_data" "storage" {\n  input = "%s"\n}\n\noutput "bucket_name" {\n  value = terraform_data.storage.output\n}\n'
PARTIAL_KEY = (
    'resource "terraform_data" "new_key" {\n  input = "example-key-id"\n\n  provisioner "local-exec" {\n    command = "%s"\n  }\n\n'
    '  lifecycle {\n    prevent_destroy = true\n  }\n}\n\noutput "data_key_arn" {\n  value = terraform_data.new_key.output\n}\n'
)


def data_key_partial_create(template: Path, work: Path, problems: list[str]) -> None:
    """Cutover step 3 stopped after the key was created, with Terraform's built-in provider standing in for the AWS provider: a resource whose create fails
    after the object exists is kept in the state as tainted, and its output is never written. The before-key render reads that state, with the key's address in
    place of the stand-in resource, through Terraform and refuses once the key resource is in it, tainted or not. A new plan would replace the tainted key,
    which prevent_destroy refuses; the documented retry untaints it and applies in place, with no delete."""
    del template
    folder = work / "partial_key"
    folder.mkdir()
    configuration = {
        "aws_region": "us-west-2",
        "expected_account_id": ACCOUNT,
        "data_bucket_name": BUCKET,
        "project_name": "example_project",
        "environment": "dev",
    }

    def terraform(*arguments: str) -> tuple[int, str]:
        result = run_command("terraform", [f"-chdir={folder}", *arguments, "-no-color"], timeout=STEP_SECONDS)
        return result.returncode, result.stdout + result.stderr

    def guard(stack: Path = folder) -> str:
        try:
            storage_before_data_key(configuration, stack)
        except ConfigurationError as refusal:
            return "exists" if refusal.args[0] == DATA_KEY_EXISTS_REFUSAL else f"refused: {refusal}"
        return "absent"

    (folder / "main.tf").write_text(PARTIAL_STORAGE % BUCKET, encoding="utf-8")
    code, output = terraform("init", "-input=false")
    expect(problems, code == 0, f"partial key: init: {output[-300:]}")
    code, output = terraform("apply", "-auto-approve", "-input=false")
    expect(problems, code == 0 and guard() == "absent", f"partial key: the applied storage stack without a key must render: exit {code}: {guard()}")
    (folder / "main.tf").write_text(PARTIAL_STORAGE % BUCKET + "\n" + PARTIAL_KEY % shutil.which("false"), encoding="utf-8")
    code, output = terraform("apply", "-auto-approve", "-input=false")
    state = json.loads(terraform("state", "pull")[1] or "{}")
    statuses = [instance.get("status") for item in state.get("resources", []) if item.get("name") == "new_key" for instance in item.get("instances", [])]
    expect(
        problems,
        code == 1 and statuses == ["tainted"] and "data_key_arn" not in state.get("outputs", {}),
        f"partial key: a failed create must leave a tainted key without its output: exit {code}: {statuses}: {sorted(state.get('outputs', {}))}",
    )
    renamed = folder / "as_the_key"
    renamed.mkdir()
    for item in state.get("resources", []):
        if item.get("name") == "new_key":
            item.update(type="aws_kms_key", name="data")
    (renamed / "terraform.tfstate").write_text(json.dumps(state), encoding="utf-8")
    expect(problems, guard(renamed) == "exists", f"partial key: the before-key render must refuse a tainted key in the state: {guard(renamed)}")
    code, output = terraform("plan", "-input=false")
    expect(problems, code == 1 and "prevent_destroy" in output, f"partial key: a plan that replaces the tainted key must be refused: exit {code}")
    (folder / "main.tf").write_text(PARTIAL_STORAGE % BUCKET + "\n" + PARTIAL_KEY % shutil.which("true"), encoding="utf-8")
    code, output = terraform("untaint", "terraform_data.new_key")
    expect(problems, code == 0, f"partial key: untaint: {output[-300:]}")
    code, output = terraform("plan", "-input=false", "-out=retry.tfplan")
    shown = json.loads(terraform("show", "-json", "retry.tfplan")[1] or "{}")
    actions = sorted({action for change in shown.get("resource_changes", []) for action in change.get("change", {}).get("actions", [])})
    expect(problems, code == 0 and "delete" not in actions, f"partial key: the retry plan after untaint must not destroy the key: exit {code}: {actions}")
    code, output = terraform("apply", "-input=false", "retry.tfplan")
    outputs = json.loads(terraform("output", "-json")[1] or "{}")
    expect(problems, code == 0 and "data_key_arn" in outputs, f"partial key: the retry apply must finish the key in place: exit {code}: {sorted(outputs)}")
    expect(problems, guard() == "exists", f"partial key: the before-key render must refuse the finished key: {guard()}")


def migrate_fully(scene: Scene, stack: str, problems: list[str]) -> None:
    """The sheet's steps for one stack, each expected to succeed."""
    for command, extra, text in (
        ("plan", ["--phase", "before"], "plan before"),
        ("migrate", [], "migration: done"),
        ("plan", ["--phase", "after"], "plan after"),
    ):
        code, output = scene.run(command, stack, *extra)
        expect(problems, code == 0 and text in output, f"[{stack}] {command} {extra}: exit {code}: {output}")


def tampered_verification(template: Path, work: Path, problems: list[str]) -> None:
    """A state read through the backend must equal the record: the same serial and the same bytes in the bucket."""
    stack = "jobs"
    scene = fresh(template, work, "tampered")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "plans: equal" in output, f"verify before any change: exit {code}: {output}")
        original = bucket.objects[scene.key(stack)]
        document = json.loads(original)
        newer = {**document, "serial": document["serial"] + 1}
        changed = json.loads(original)
        changed["resources"][0]["instances"][0]["attributes"]["input"] = "another_value"
        for label, data in (("a newer serial with the same counts", newer), ("the same serial with another attribute", changed)):
            bucket.objects[scene.key(stack)] = (json.dumps(data, indent=2) + "\n").encode()
            code, output = scene.run("verify", stack)
            expect(problems, code == 1 and "verify:" in output and "plans:" not in output, f"verify must refuse {label}: exit {code}: {output}")
        bucket.objects[scene.key(stack)] = original
        code, output = scene.run("verify", stack)
        expect(problems, code == 0, f"verify after the object was put back: exit {code}: {output}")


def output_only_plan(template: Path, work: Path, problems: list[str]) -> None:
    """A plan that changes only an output is a change: it is kept in the list, and an exit code 2 with an empty list is refused."""
    stack = "alerts"
    scene = fresh(template, work, "output_plan")
    folder = scene.root / FOLDERS[stack]
    (folder / "main.tf").write_text(main_tf(RESOURCES[stack]) + '\noutput "stamp" {\n  value = "new"\n}\n', encoding="utf-8")
    code, output = scene.run("plan", stack, "--phase", "before")
    listed = text_of(scene.root / RECORD_FOLDER / f"{stack}_before.changes.txt")
    expect(problems, code == 0 and "1 change(s)" in output and listed == "output.stamp: create\n", f"an output-only plan: exit {code}: {output}: {listed!r}")
    wrapper = scene.root / "scripts/infrastructure/terraform.sh"
    wrapper.write_text(
        WRAPPER.replace('exec terraform -chdir="$stack" "$@" -input=false', 'terraform -chdir="$stack" "$@" -input=false || true\nexit 2'), encoding="utf-8"
    )
    (folder / "main.tf").write_text(main_tf(RESOURCES[stack]), encoding="utf-8")
    code, output = scene.run("plan", stack, "--phase", "after")
    expect(problems, code == 1 and "plan after: reported changes" in output, f"exit code 2 with no listed change: exit {code}: {output}")


def resumed_runs(template: Path, work: Path, problems: list[str]) -> None:
    """A run that stopped at any stage is resumed from its record: after the backend file, after the switch, and after a failed read through the backend."""
    stack = "jobs"
    scene = fresh(template, work, "resume_backend")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"resume: plan before: exit {code}: {output}")
        data = scene.state_file(stack).read_bytes()
        document = json.loads(data)
        bucket.objects[scene.key(stack)] = data
        record = {"stack": stack, "stage": "copied", "serial": document["serial"], "lineage": document["lineage"], "resources": len(document["resources"])}
        record |= {"instances": sum(len(item.get("instances", [])) for item in document["resources"]), "sha256": hashlib.sha256(data).hexdigest(), "at": "x"}
        scene.record(stack).write_text(json.dumps(record), encoding="utf-8")
        code, output = scene.run("backend", stack)
        expect(problems, code == 0, f"resume: backend: exit {code}: {output}")
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0 and "plan before: kept" in output, f"a stop after the backend file must resume at the plan before: exit {code}: {output}")
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"resume: migrate after the backend file: exit {code}: {output}")
        for command, extra in (("plan", ["--phase", "after"]), ("verify", [])):
            code, output = scene.run(command, stack, *extra)
            expect(problems, code == 0, f"resume: {command}: exit {code}: {output}")
    scene = fresh(template, work, "resume_switched")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        record = json.loads(scene.record(stack).read_text())
        scene.record(stack).write_text(json.dumps({**record, "stage": "copied"}), encoding="utf-8")
        puts = len(bucket.requests("PUT"))
        code, output = scene.run("check", stack)
        expect(
            problems, code == 0 and "check: resume" in output, f"the first sheet step must resume a run that stopped after the switch: exit {code}: {output}"
        )
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0 and "plan before: kept" in output, f"the plan step must keep its list after the switch: exit {code}: {output}")
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "backend: switched (resumed" in output, f"a stop after the switch must resume from the record: exit {code}: {output}")
        expect(problems, json.loads(scene.record(stack).read_text())["stage"] == "switched", "the resumed run did not record the switch")
        expect(problems, len(bucket.requests("PUT")) == puts, "the resumed run wrote to the bucket")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 0, f"resume after the switch: plan after: exit {code}: {output}")
        code, output = scene.run("verify", stack)
        expect(problems, code == 0, f"resume after the switch: verify: exit {code}: {output}")
        expect(problems, json.loads(scene.record(stack).read_text())["stage"] == "done", "the verification did not record done")
    scene = fresh(template, work, "resume_pull")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        code, output = scene.run("plan", stack, "--phase", "before")
        original = scene.state_file(stack).read_bytes()
        bucket.faults.corrupt_get_after = {scene.key(stack): 1}
        code, output = scene.run("migrate", stack)
        expect(problems, code == 1 and "backend: restored" in output, f"a failed read through the backend must restore the stack: exit {code}: {output}")
        expect(problems, scene.state_file(stack).read_bytes() == original, "a failed read through the backend changed the local state")
        marker = scene.root / FOLDERS[stack] / ".terraform" / "terraform.tfstate"
        expect(problems, not marker.is_file() or '"type": "s3"' not in marker.read_text(), "a failed read left the cached S3 backend marker")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 0, f"an ordinary plan after the restore: exit {code}: {output}")
        bucket.faults.corrupt_get_after = {}
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"migrate must retry after a restore: exit {code}: {output}")


def storage_protection(template: Path, work: Path, problems: list[str]) -> None:
    """The storage plans carry the approved state inputs; a plan without them is refused before it is kept."""
    stack = "storage"
    scene = fresh(template, work, "storage_inputs")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect(record=False)
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 1 and "state protection inputs are not recorded" in output, f"no approved inputs on record: exit {code}: {output}")
        expect(problems, not (scene.root / RECORD_FOLDER / "storage_before.changes.txt").exists(), "a refused plan wrote its change list")
        scene.approve_state_admin()
        code, output = scene.run("plan", stack, "--phase", "before")
        calls = text_of(scene.root / "wrapper_calls.log") or ""
        expect(
            problems,
            code == 0 and "state_admin=role/example_admin" in calls,
            f"the storage plan must pass the approved administrator: exit {code}: {output}: {calls}",
        )
        wrapper = scene.root / "scripts/infrastructure/terraform.sh"
        wrapper.write_text(WRAPPER.replace('state_admin="$2"; shift 2', "shift 2"), encoding="utf-8")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(
            problems,
            code == 1 and "does not carry the approved state protection inputs" in output,
            f"a plan without the inputs must be refused: exit {code}: {output}",
        )
        scene.approve_state_admin("arn:aws:iam::x:role/y")
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 1 and "state protection inputs are not valid" in output, f"an invalid record must be refused: exit {code}: {output}")


def approved_plan_shape(template: Path, work: Path, problems: list[str]) -> None:
    """The prefix sheet applies a saved plan only when it holds exactly the two approved updates in place and nothing else."""
    scene = fresh(template, work, "plan_shape")
    folder = scene.root / FOLDERS["storage"]

    def write(inputs: dict[str, str], extra: str = "", tail: str = "") -> None:
        body = "\n".join(f'resource "terraform_data" "{name}" {{\n  input = "{value}"\n{extra if name == "r1" else ""}}}\n' for name, value in inputs.items())
        (folder / "main.tf").write_text(f'terraform {{\n  required_version = "~> 1.16.1"\n}}\n\n{STATE_VARIABLES}{body}{tail}', encoding="utf-8")

    def plan() -> Path:
        path = scene.root / "storage_shape.tfplan"
        result = run_command("terraform", [f"-chdir={folder}", "plan", "-input=false", "-no-color", "-out", str(path)], timeout=STEP_SECONDS)
        if result.returncode:
            raise RuntimeError(f"planning the storage shape failed: {result.stdout[-300:]}")
        return path

    write({"r0": "value0", "r1": "value1", "r2": "value2"})
    result = run_command("terraform", [f"-chdir={folder}", "apply", "-auto-approve", "-input=false"], timeout=STEP_SECONDS)
    expect(problems, result.returncode == 0, f"preparing the storage shape failed: {result.stdout[-300:]}")
    approved = ["--update", "terraform_data.r0", "--update", "terraform_data.r1"]
    moved = "moved {\n  from = terraform_data.r2\n  to   = terraform_data.r2b\n}\n"
    output = 'output "stamp" {\n  value = "new"\n}\n'
    cases = (
        ("two updates and a destroy", {"r0": "a", "r1": "b"}, "", "", "terraform_data.r2: delete"),
        ("two updates and a create", {"r0": "a", "r1": "b", "r2": "value2", "r3": "c"}, "", "", "terraform_data.r3: create"),
        ("one update only", {"r0": "a", "r1": "value1", "r2": "value2"}, "", "", "terraform_data.r1: missing"),
        (
            "a replacement instead of an update",
            {"r0": "a", "r1": "value1", "r2": "value2"},
            '  triggers_replace = "x"\n',
            "",
            "terraform_data.r1: delete+create",
        ),
        ("two updates and a moved block", {"r0": "a", "r1": "b", "r2b": "value2"}, "", moved, "terraform_data.r2b: moved"),
        ("two updates and an output change", {"r0": "a", "r1": "b", "r2": "value2"}, "", output, "output.stamp: create"),
        ("two updates that no rule describes", {"r0": "a", "r1": "b", "r2": "value2"}, "", "", "terraform_data.r0: no rule says what may change in it"),
    )
    for label, inputs, extra, tail, text in cases:
        write(inputs, extra, tail)
        saved = plan()
        code, printed = scene.run("approve-plan", "storage", "--plan", str(saved), *approved)
        expect(problems, code == 1 and text in printed and "plan sha256" not in printed, f"{label}: exit {code}: {printed}")
        saved.unlink(missing_ok=True)
    write({"r0": "a", "r1": "b", "r2": "value2"})
    saved = plan()
    original = dict(state_migration.DELTAS)
    state_migration.DELTAS.update({"terraform_data.r0": lambda *_: None, "terraform_data.r1": lambda *_: None})
    buffer = io.StringIO()
    try:
        with contextlib.redirect_stdout(buffer):
            state_migration.command_approve_plan(state_migration.load_settings(scene.root, "storage"), saved, ["terraform_data.r0", "terraform_data.r1"])
    finally:
        state_migration.DELTAS.clear()
        state_migration.DELTAS.update(original)
    digest = hashlib.sha256(saved.read_bytes()).hexdigest()
    expect(
        problems,
        "plan shape: ok" in buffer.getvalue() and f"plan sha256: {digest}\n" in buffer.getvalue(),
        f"an approved plan must print its file digest: {buffer.getvalue()!r}",
    )
    saved.unlink(missing_ok=True)
    prefix_plan_shape(problems)
    native_prefix_plans(problems)
    planned_empty_prefixes(problems)
    prefix_plan_content(problems)


def iam_state_keys(template: Path, work: Path, problems: list[str]) -> None:
    """The iam stack moves only when the bucket policy gives the project user exactly its state and lock keys and keeps them closed to the plan role."""
    stack = "iam"
    scene = fresh(template, work, "iam_state_keys")
    prefix = f"arn:aws:s3:::{BUCKET}/terraform_state"
    user = f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}"
    plan_role = f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_terraform_plan_dev"

    def denied(*names: str) -> None:
        scene.statement("DenyIamStateToProjectIdentities")["Condition"]["ArnLike"]["aws:PrincipalArn"] = list(names)

    def allowed(sid: str, change: Callable[[list[str]], list[str]]) -> None:
        statement = scene.statement(sid)
        statement["Resource"] = change(list(statement["Resource"]))

    def without_iam(resources: list[str]) -> list[str]:
        return [resource for resource in resources if "/iam/" not in resource]

    invalid = "bucket policy: state statements invalid"
    cases: tuple[tuple[str, str, Callable[[], None]], ...] = (
        ("a deny that still names the project user", invalid, lambda: denied(user, plan_role)),
        ("a deny that reaches the project user by a wildcard", invalid, lambda: denied(f"arn:aws:iam::{ACCOUNT}:user/*", plan_role)),
        ("a deny that does not name the plan role", invalid, lambda: denied(f"arn:aws:iam::{ACCOUNT}:role/someone_else")),
        ("no allow of the iam state key", "the state key of this stack is not allowed", lambda: allowed("ProjectUserUsesItsStateKeys", without_iam)),
        ("no allow of the iam lock key", "the state key of this stack is not allowed", lambda: allowed("ProjectUserHoldsItsStateLocks", without_iam)),
        ("an allow of another iam key", invalid, lambda: allowed("ProjectUserUsesItsStateKeys", lambda keys: [*keys, f"{prefix}/iam/other.tfstate"])),
        (
            "an allow with a one character wildcard",
            invalid,
            lambda: allowed("ProjectUserHoldsItsStateLocks", lambda keys: [*keys, f"{prefix}/ia?/other.tfstate"]),
        ),
        (
            "an allow of a policy variable",
            invalid,
            lambda: allowed("ProjectUserUsesItsStateKeys", lambda keys: [*keys, f"{prefix}/${{aws:username}}/terraform.tfstate"]),
        ),
    )
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        code, output = scene.run("check", stack)
        expect(problems, code == 0 and "check: ok" in output, f"the iam stack must pass with the protection of infra/main.tf: exit {code}: {output}")
        for label, words, damage in cases:
            scene.protect()
            damage()
            code, output = scene.run("check", stack)
            expect(problems, code == 1 and words in output, f"the iam stack must refuse {label} with {words!r}: exit {code}: {output}")


STATE_ADMIN = f"user/{ADMIN_PROFILE}"
SHOWN_PLAN_TERRAFORM = """#!/bin/bash
# Stand-in of terraform for plan approval: it answers ``show -json <plan>`` with the plan JSON beside it, so a case chooses the planned bucket policy.
[[ "$2" == show && "$3" == -json ]] || { echo "unexpected command: $*" >&2; exit 99; }
exec cat "$4"
"""


def statement_of(document: dict[str, Any], sid: str) -> dict[str, Any]:
    return cast(dict[str, Any], next(statement for statement in document["Statement"] if statement["Sid"] == sid))


def bound(change: Callable[..., object], *values: object) -> Callable[[dict[str, Any]], object]:
    """``change`` with ``values`` fixed now, so a change made in a loop keeps the values of its own turn."""
    return lambda document: change(document, *values)


def policy_defects(good: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Every way the bucket policy of the state protection can differ from ``infra/main.tf`` that the cases try, by description, each as a whole policy."""
    found: dict[str, dict[str, Any]] = {}

    def add(label: str, change: Callable[[dict[str, Any]], object]) -> None:
        document = copy.deepcopy(good)
        change(document)
        if document == good or label in found:
            raise RuntimeError(f"the policy defect {label!r} changes nothing or is listed twice")
        found[label] = document

    def on(sid: str, label: str, change: Callable[[dict[str, Any]], object]) -> None:
        add(label, lambda document: change(statement_of(document, sid)))

    allows = ("ProjectUserUsesItsStateKeys", "ProjectUserHoldsItsStateLocks")
    prefix = f"arn:aws:s3:::{BUCKET}/terraform_state"
    on(allows[1], "a bucket-wide wildcard appended to the lock grant", lambda s: s["Resource"].append(f"arn:aws:s3:::{BUCKET}/*"))

    def without_iam_keys(document: dict[str, Any]) -> None:
        for sid in allows:
            statement = statement_of(document, sid)
            statement["Resource"] = [resource for resource in statement["Resource"] if not resource.startswith(f"{prefix}/iam/")]

    add("both IAM keys removed", without_iam_keys)
    exceptions = "DenyStatePrefixToEveryoneElse"
    on(exceptions, "* in the prefix deny's principal exceptions", lambda s: s["Condition"]["ArnNotLike"]["aws:PrincipalArn"].append("*"))
    on(
        exceptions,
        "the administrator replaced by a role wildcard",
        lambda s: s["Condition"]["ArnNotLike"]["aws:PrincipalArn"].__setitem__(2, f"arn:aws:iam::{ACCOUNT}:role/*"),
    )

    def in_both_exception_lists(document: dict[str, Any], change: Callable[[list[str]], object]) -> None:
        for sid in (exceptions, "DenySavedPlansToEveryoneElse"):
            change(statement_of(document, sid)["Condition"]["ArnNotLike"]["aws:PrincipalArn"])

    add(
        "a role wildcard as the administrator of both denies",
        lambda document: in_both_exception_lists(document, lambda names: names.__setitem__(2, f"arn:aws:iam::{ACCOUNT}:role/*")),
    )
    add(
        "another role excepted by both denies",
        lambda document: in_both_exception_lists(document, lambda names: names.append(f"arn:aws:iam::{ACCOUNT}:role/someone_else")),
    )
    add("no administrator excepted by either deny", lambda document: in_both_exception_lists(document, lambda names: names.pop(2)))
    for sid in allows:
        for index, key in enumerate(statement_of(good, sid)["Resource"]):
            name = key.removeprefix(f"{prefix}/")
            on(sid, f"{name} dropped from {sid}", bound(lambda s, index: s["Resource"].pop(index), index))
            on(
                sid,
                f"{name} widened to its stack prefix in {sid}",
                bound(lambda s, index, key: s["Resource"].__setitem__(index, f"{key.rsplit('/', 1)[0]}/*"), index, key),
            )
            on(sid, f"{name} with a trailing wildcard in {sid}", bound(lambda s, index, key: s["Resource"].__setitem__(index, f"{key}*"), index, key))
            on(sid, f"{name} with a wildcard added beside it in {sid}", bound(lambda s, key: s["Resource"].append(f"{key}?"), key))
        on(sid, f"a bucket-wide resource as the string of {sid}", lambda s: s.__setitem__("Resource", f"arn:aws:s3:::{BUCKET}/*"))
        on(sid, f"a key of another prefix added to {sid}", lambda s: s["Resource"].append(f"arn:aws:s3:::{BUCKET}/lakehouse/other"))
        on(sid, f"a resource that is no string in {sid}", lambda s: s["Resource"].append(7))
        on(
            sid,
            f"another principal added to {sid}",
            lambda s: s.__setitem__("Principal", {"AWS": [s["Principal"]["AWS"], f"arn:aws:iam::{ACCOUNT}:role/someone_else"]}),
        )
        on(sid, f"a service principal added to {sid}", lambda s: s["Principal"].__setitem__("Service", "athena.amazonaws.com"))
        on(sid, f"everyone as the principal of {sid}", lambda s: s.__setitem__("Principal", "*"))
    for statement in good["Statement"]:
        sid = statement["Sid"]
        element = "NotAction" if "NotAction" in statement else "Action"
        on(sid, f"the action swapped in {sid}", bound(lambda s, element: s.__setitem__(element, ["s3:GetObjectAcl"]), element))
        on(
            sid,
            f"a wildcard action added to {sid}",
            bound(lambda s, element: s.__setitem__(element, [*(s[element] if isinstance(s[element], list) else [s[element]]), "s3:Put*"]), element),
        )
        on(sid, f"the effect swapped in {sid}", lambda s: s.__setitem__("Effect", "Deny" if s["Effect"] == "Allow" else "Allow"))
        if sid != "DenyInsecureTransport":
            add(f"{sid} removed", bound(lambda document, sid: document["Statement"].remove(statement_of(document, sid)), sid))
            on(sid, f"the resources of {sid} widened to the bucket", lambda s: s.__setitem__("Resource", [*s["Resource"], f"arn:aws:s3:::{BUCKET}/*"]))
        for operator, keys in statement.get("Condition", {}).items():
            if "aws:PrincipalArn" not in keys:
                continue
            for label, value in (
                ("another role added to", f"arn:aws:iam::{ACCOUNT}:role/someone_else"),
                ("a role wildcard added to", f"arn:aws:iam::{ACCOUNT}:role/*"),
                ("a one character wildcard added to", f"arn:aws:iam::{ACCOUNT}:user/example_admi?"),
                ("* added to", "*"),
            ):
                if label == "* added to" and sid == exceptions:
                    continue
                on(
                    sid,
                    f"{label} the principals of {sid}",
                    bound(lambda s, operator, value: s["Condition"][operator]["aws:PrincipalArn"].append(value), operator, value),
                )
            on(sid, f"the first principal dropped from {sid}", bound(lambda s, operator: s["Condition"][operator]["aws:PrincipalArn"].pop(0), operator))
            on(
                sid,
                f"the condition operator of {sid} changed",
                bound(lambda s, operator: s.__setitem__("Condition", {f"{operator}IfExists": s["Condition"][operator]}), operator),
            )
            on(sid, f"a second condition added to {sid}", lambda s: s["Condition"].__setitem__("Bool", {"aws:SecureTransport": "true"}))
    on(allows[0], "a condition on the state allow", lambda s: s.__setitem__("Condition", {"Bool": {"aws:SecureTransport": "true"}}))
    opened = {
        "Effect": "Allow",
        "Principal": {"AWS": statement_of(good, allows[0])["Principal"]["AWS"]},
        "Action": "s3:*",
        "Resource": f"arn:aws:s3:::{BUCKET}/*",
    }
    add("another allow with a Sid of its own", lambda document: document["Statement"].append({"Sid": "OneMoreAllow", **opened}))
    add("another allow without a Sid", lambda document: document["Statement"].append(opened))
    add("a second statement with a state Sid", lambda document: document["Statement"].append(copy.deepcopy(statement_of(document, allows[0]))))
    add(
        "another deny",
        lambda document: document["Statement"].append({"Sid": "OneMoreDeny", "Effect": "Deny", "Principal": "*", "Action": "s3:*", "Resource": "*"}),
    )
    add("another policy version", lambda document: document.__setitem__("Version", "2008-10-17"))
    return found


def exact_state_statements(template: Path, work: Path, problems: list[str]) -> None:
    """Plan approval and the read-back accept the bucket policy only as ``infra/main.tf`` writes it, each statement whole. Every defect is refused by both, and
    the record stays pending. The order of statements and of values, and one string in place of a list of it, do not count."""
    scene = fresh(template, work, "exact_statements")
    record = scene.root / STATE_PROTECTION_RECORD
    shim = scene.root / "shim"
    shim.mkdir()
    (shim / "terraform").write_text(SHOWN_PLAN_TERRAFORM, encoding="utf-8")
    (shim / "terraform").chmod(0o755)
    saved = scene.root / "shown.json"

    def called(run: Callable[[], int]) -> tuple[int, str]:
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        buffer = io.StringIO()
        with (
            mock.patch.dict(os.environ, {**names, "PATH": f"{shim}:{os.environ['PATH']}"}),
            contextlib.redirect_stdout(buffer),
            contextlib.redirect_stderr(buffer),
        ):
            code = run()
        return code, buffer.getvalue()

    def approve(policy: dict[str, Any], administrator: str = RECOVERY_ADMIN) -> tuple[int, str]:
        plan = prefix_plan()
        native = plan["resource_changes"][0]["change"]
        native["before"]["policy"] = json.dumps({"Version": policy["Version"], "Statement": [statement_of(good, "DenyInsecureTransport")]})
        kept = [item for item in policy["Statement"] if item.get("Sid") != "DenyInsecureTransport"]
        transport = [item for item in policy["Statement"] if item.get("Sid") == "DenyInsecureTransport"]
        native["after"]["policy"] = json.dumps({**policy, "Statement": [*transport, *kept]})
        saved.write_text(json.dumps(plan), encoding="utf-8")
        arguments = ["--root", str(scene.root), "approve-plan", "--stack", "storage", "--plan", str(saved), "--state-admin", administrator]
        arguments += [part for address in PLAN_UPDATES for part in ("--update", address)]
        return called(lambda: state_migration.run(arguments))

    def read_back(policy: dict[str, Any]) -> tuple[int, str, str]:
        bucket.policy = policy
        scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
        code, output = called(lambda: state_protection.main(["verify", "--root", str(scene.root), "--state-admin", RECOVERY_ADMIN]))
        return code, output, str(json.loads(record.read_text(encoding="utf-8"))["status"])

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        good = cast(dict[str, Any], copy.deepcopy(bucket.policy))
        reordered = copy.deepcopy(good)
        statement_of(reordered, "ProjectUserUsesItsStateKeys")["Resource"].reverse()
        statement_of(reordered, "ProjectUserReadsSavedPlans")["Action"] = "s3:GetObject"
        statement_of(reordered, "DenyStatePrefixToEveryoneElse")["Condition"]["ArnNotLike"]["aws:PrincipalArn"].reverse()
        for label, policy in (("the policy of infra/main.tf", good), ("the same policy in another order", reordered)):
            code, output = approve(policy)
            expect(problems, code == 0 and "plan shape: ok" in output, f"{label} must pass plan approval: exit {code}: {output}")
            code, output, status = read_back(policy)
            expect(problems, code == 0 and status == VERIFIED, f"{label} must pass the read-back: exit {code}, record {status}: {output}")
        for label, policy in policy_defects(good).items():
            scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
            code, output = approve(policy)
            status = json.loads(record.read_text(encoding="utf-8"))["status"]
            expect(
                problems,
                code == 1 and "plan shape: refused" in output and "plan sha256" not in output and status == PENDING,
                f"plan approval must refuse {label} and leave the record pending: exit {code}, record {status}: {output}",
            )
            code, output, status = read_back(policy)
            expect(
                problems,
                code == 2 and status == PENDING,
                f"the read-back must refuse {label} and leave the record pending: exit {code}, record {status}: {output}",
            )
        wildcard = policy_defects(good)["the administrator replaced by a role wildcard"]
        code, output = approve(wildcard, "role/*")
        expect(
            problems,
            code == 1 and "--state-admin takes" in output and "plan sha256" not in output,
            f"plan approval must refuse a wildcard --state-admin: exit {code}: {output}",
        )
        scene.approve_state_admin(RECOVERY_ADMIN)
        for label in (
            "* in the prefix deny's principal exceptions",
            "a role wildcard added to the principals of DenyStatePrefixToEveryoneElse",
            "a role wildcard as the administrator of both denies",
            "another role excepted by both denies",
            "no administrator excepted by either deny",
            "both IAM keys removed",
        ):
            bucket.policy = policy_defects(good)[label]
            code, output = scene.run("check", "services")
            expect(problems, code == 1 and "bucket policy: state statements" in output, f"the check before a move must refuse {label}: exit {code}: {output}")


EVERY_PATH = (
    "plan approval of the update",
    "plan approval of a retry that holds it as no change",
    "the read-back",
    "the live read of a retry",
    "the check before a state move",
    "the sheet's final check",
)
PLAN_PATHS = EVERY_PATH[:2]


def rewritten(good: dict[str, Any], change: Callable[[dict[str, Any]], object]) -> str:
    """The text of ``good`` after ``change`` was made to every one of its statements."""
    document = copy.deepcopy(good)
    for statement in document["Statement"]:
        change(statement)
    return json.dumps(document)


def condition_values(statement: dict[str, Any], change: Callable[[Any], Any]) -> None:
    for keys in statement.get("Condition", {}).values():
        for key, value in keys.items():
            keys[key] = change(value)


def as_arrays(statement: dict[str, Any]) -> None:
    for element in ("Action", "NotAction", "Resource"):
        if isinstance(statement.get(element), str):
            statement[element] = [statement[element]]
    if isinstance(statement["Principal"], dict):
        statement["Principal"] = {kind: [value] if isinstance(value, str) else value for kind, value in statement["Principal"].items()}
    condition_values(statement, lambda value: [value] if isinstance(value, str) else value)


def as_strings(statement: dict[str, Any]) -> None:
    def single(value: Any) -> Any:
        return value[0] if isinstance(value, list) and len(value) == 1 else value

    for element in ("Action", "NotAction", "Resource"):
        if element in statement:
            statement[element] = single(statement[element])
    condition_values(statement, single)


def other_action_case(statement: dict[str, Any]) -> None:
    for element in ("Action", "NotAction"):
        if element in statement:
            value = statement[element]
            statement[element] = value.swapcase() if isinstance(value, str) else [item.swapcase() for item in value]


def other_key_case(statement: dict[str, Any]) -> None:
    if "Condition" in statement:
        statement["Condition"] = {operator: {key.swapcase(): value for key, value in keys.items()} for operator, keys in statement["Condition"].items()}


def other_arn_operator(statement: dict[str, Any]) -> None:
    names = {"ArnLike": "ArnEquals", "ArnNotLike": "ArnNotEquals"}
    if "Condition" in statement:
        statement["Condition"] = {names.get(operator, operator): keys for operator, keys in statement["Condition"].items()}


def unquoted_boolean(statement: dict[str, Any]) -> None:
    if "Bool" in statement.get("Condition", {}):
        statement["Condition"]["Bool"] = {"aws:SecureTransport": False}


def everyone_as(value: object) -> Callable[[dict[str, Any]], None]:
    def change(statement: dict[str, Any]) -> None:
        if statement["Principal"] == "*":
            statement["Principal"] = {"AWS": copy.deepcopy(value)}

    return change


def documented_policy_forms(good: dict[str, Any]) -> dict[str, str]:
    """The bucket policy of ``infra/main.tf`` in each other form that the IAM documentation gives for the same policy, by the page that gives it."""
    reordered = {"Statement": [dict(reversed(list(statement.items()))) for statement in reversed(good["Statement"])], "Version": good["Version"]}
    return {
        "as infra/main.tf writes it": json.dumps(good),
        "statements and elements in another order (grammar: blocks can appear in any order)": json.dumps(reordered),
        "one value as an array of it (Action, Resource, Principal, conditions)": rewritten(good, as_arrays),
        "an array of one value as the value (Action, Resource, conditions)": rewritten(good, as_strings),
        "everyone as {AWS: *} (Principal: equivalent for anonymous users)": rewritten(good, everyone_as("*")),
        "everyone as {AWS: [*]} (Principal: arrays take one or more values)": rewritten(good, everyone_as(["*"])),
        "action names in another case (Action: prefix and name are case insensitive)": rewritten(good, other_action_case),
        "condition key names in another case (Condition: key names are not case-sensitive)": rewritten(good, other_key_case),
        "ArnEquals and ArnNotEquals (condition operators: they behave identically)": rewritten(good, other_arn_operator),
        "an unquoted Boolean (grammar: quotation marks are optional for Boolean values)": rewritten(good, unquoted_boolean),
    }


def refused_policies(good: dict[str, Any]) -> dict[str, str]:
    """Bucket policies that are not the one of ``infra/main.tf``, or that cannot be mapped to it exactly."""
    defects = policy_defects(good)
    found = {
        label: json.dumps(defects[label])
        for label in ("a bucket-wide wildcard appended to the lock grant", "both IAM keys removed", "* in the prefix deny's principal exceptions")
    }
    found["an empty document"] = "{}"
    found["an unknown element in a statement"] = rewritten(good, lambda statement: statement.update({"Unexpected": "x"}))
    found["an unknown element in the document"] = json.dumps({**good, "Unexpected": "x"})
    lock = json.dumps("ProjectUserHoldsItsStateLocks")
    found["a repeated Resource key, the first one bucket wide"] = json.dumps(good).replace(
        f'"Sid": {lock}, "Effect": "Allow"', f'"Sid": {lock}, "Resource": "arn:aws:s3:::{BUCKET}/*", "Effect": "Allow"'
    )
    found["a condition key twice in two cases"] = rewritten(
        good,
        lambda statement: statement["Condition"]["ArnNotLike"].update({"AWS:PRINCIPALARN": ["*"]}) if "ArnNotLike" in statement.get("Condition", {}) else None,
    )
    found["an effect in another case (Effect: the value is case sensitive)"] = rewritten(
        good, lambda statement: statement.update({"Effect": statement["Effect"].lower()})
    )
    return found


def state_rule_xml(rule_id: str, scope: str, actions: str, status: str = "Enabled") -> dict[str, Any]:
    return {"xml": f"<ID>{rule_id}</ID>{scope}<Status>{status}</Status>{actions}"}


def filtered(prefix: str) -> str:
    return f"<Filter><Prefix>{prefix}</Prefix></Filter>"


def top_level(prefix: str) -> str:
    return f"<Prefix>{prefix}</Prefix>"


def noncurrent(days: int) -> str:
    return f"<NoncurrentVersionExpiration><NoncurrentDays>{days}</NoncurrentDays></NoncurrentVersionExpiration>"


def expiry(days: int, more: str = "") -> str:
    return f"<Expiration><Days>{days}</Days>{more}</Expiration>"


MARKERS = "<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"


def live_state_rules(
    state_scope: str | None = None,
    plans_scope: str | None = None,
    state_actions: str | None = None,
    plans_actions: str | None = None,
) -> list[str | dict[str, Any]]:
    """The two state rules as S3 answers them, each part as ``infra/main.tf`` sets it unless given."""
    return [
        state_rule_xml(
            STATE_RULE,
            filtered("terraform_state/") if state_scope is None else state_scope,
            noncurrent(90) + MARKERS if state_actions is None else state_actions,
        ),
        state_rule_xml(
            SAVED_PLANS_RULE,
            filtered("terraform_plans/") if plans_scope is None else plans_scope,
            expiry(7) + noncurrent(1) if plans_actions is None else plans_actions,
        ),
    ]


def plan_rule_as_top_level_prefix(rule: dict[str, Any]) -> dict[str, Any]:
    """A rule of a Terraform plan with its prefix in the deprecated rule-level ``prefix`` attribute instead of the filter."""
    return {**rule, "filter": [], "prefix": rule["filter"][0]["prefix"]}


def documented_lifecycle_forms() -> dict[str, tuple[list[dict[str, Any]], list[str | dict[str, Any]]]]:
    """The two state rules in each form that the S3 documentation gives for the same rules, each as planned rules and as the rules S3 answers."""
    planned = copy.deepcopy(PLAN_STATE_RULES)
    legacy = [plan_rule_as_top_level_prefix(rule) for rule in planned]
    sample = (
        "<ID>Archive and then delete rule</ID><Prefix>projectdocs/</Prefix><Status>Enabled</Status>"
        "<Transition><Days>30</Days><StorageClass>STANDARD_IA</StorageClass></Transition>"
        "<Transition><Days>365</Days><StorageClass>GLACIER</StorageClass></Transition><Expiration><Days>3650</Days></Expiration>"
    )
    sized = (
        "<ID>Lifecycle expiration rule</ID><Filter><And><Prefix>myprefix/</Prefix><ObjectSizeGreaterThan>500</ObjectSizeGreaterThan>"
        "<ObjectSizeLessThan>64000</ObjectSizeLessThan></And></Filter><Status>Enabled</Status><Expiration><Days>7</Days></Expiration>"
    )
    abort = (
        "<ID>MPU Rule</ID><Filter><Prefix>another_prefix/</Prefix></Filter><Status>Enabled</Status>"
        "<AbortIncompleteMultipartUpload><DaysAfterInitiation>3</DaysAfterInitiation></AbortIncompleteMultipartUpload>"
    )
    versions = (
        "<ID>TransitionAfterBecomingNonCurrent</ID><Filter><Prefix>documents/</Prefix></Filter><Status>Enabled</Status>"
        "<NoncurrentVersionTransition><NoncurrentDays>30</NoncurrentDays><StorageClass>GLACIER</StorageClass></NoncurrentVersionTransition>"
    )
    others: list[str | dict[str, Any]] = [{"xml": rule} for rule in (sample, sized, abort, versions)]
    return {
        "Filter.Prefix (GetBucketLifecycleConfiguration response syntax)": (planned, live_state_rules()),
        "top-level Prefix (GetBucketLifecycleConfiguration sample response)": (
            legacy,
            live_state_rules(top_level("terraform_state/"), top_level("terraform_plans/")),
        ),
        "top-level Prefix on one rule and Filter.Prefix on the other (LifecycleRule.Prefix)": (
            [legacy[0], planned[1]],
            live_state_rules(state_scope=top_level("terraform_state/")),
        ),
        "a false delete-marker flag beside Days (LifecycleExpiration: false takes no action)": (
            planned,
            live_state_rules(plans_actions=expiry(7, "<ExpiredObjectDeleteMarker>false</ExpiredObjectDeleteMarker>") + noncurrent(1)),
        ),
        "rules and their elements in another order": (
            list(reversed(planned)),
            [
                {"xml": f"<Status>Enabled</Status>{noncurrent(1)}{expiry(7)}{filtered('terraform_plans/')}<ID>{SAVED_PLANS_RULE}</ID>"},
                {"xml": f"{MARKERS}<Status>Enabled</Status>{filtered('terraform_state/')}{noncurrent(90)}<ID>{STATE_RULE}</ID>"},
            ],
        ),
        "beside the other rules of the AWS examples, none of which reaches state": (planned, [*others, *live_state_rules()]),
    }


def refused_lifecycles() -> dict[str, tuple[list[dict[str, Any]] | None, list[str | dict[str, Any]] | None]]:
    """Lifecycle configurations that are not safe for the state or cannot be mapped, each as planned rules and as the rules S3 answers (None where the form
    cannot occur)."""

    def planned(index: int, change: Callable[[dict[str, Any]], object]) -> list[dict[str, Any]]:
        rules = copy.deepcopy(PLAN_STATE_RULES)
        change(rules[index])
        return rules

    def in_block(block: str, **fields: object) -> Callable[[dict[str, Any]], object]:
        return lambda rule: rule[block][0].update(fields)

    def beside(scope: dict[str, Any], status: str = "Enabled") -> list[dict[str, Any]]:
        other = {"id": "expire_more", "status": status, "filter": [scope], "expiration": [{"date": None, "days": 365, "expired_object_delete_marker": False}]}
        return [*copy.deepcopy(PLAN_STATE_RULES), other]

    def next_to(scope: str, status: str = "Enabled") -> list[str | dict[str, Any]]:
        return [*live_state_rules(), state_rule_xml("expire_more", scope, expiry(365), status)]

    tag = "<Tag><Key>keep</Key><Value>no</Value></Tag>"
    second = "<Tag><Key>kind</Key><Value>old</Value></Tag>"
    tagged = {"and": [{"prefix": "terraform_state/", "tags": {"keep": "no"}, "object_size_greater_than": None, "object_size_less_than": None}]}
    return {
        "the current state expiring after 1 day": (
            planned(0, in_block("expiration", days=1, expired_object_delete_marker=False)),
            live_state_rules(state_actions=noncurrent(90) + expiry(1)),
        ),
        "a changed noncurrent window": (
            planned(0, in_block("noncurrent_version_expiration", noncurrent_days=1)),
            live_state_rules(state_actions=noncurrent(1) + MARKERS),
        ),
        "a changed filter": (planned(0, in_block("filter", prefix="terraform_state/other/")), live_state_rules(state_scope=filtered("terraform_state/other/"))),
        "a changed filter in the top-level form": (
            planned(0, lambda rule: rule.update({"filter": [], "prefix": "terraform_state/other/"})),
            live_state_rules(state_scope=top_level("terraform_state/other/")),
        ),
        "a tag added to the filter with And": (
            planned(0, lambda rule: rule.update({"filter": [tagged]})),
            live_state_rules(state_scope=f"<Filter><And><Prefix>terraform_state/</Prefix>{tag}</And></Filter>"),
        ),
        "a size bound added to the filter with And": (
            planned(0, lambda rule: rule.update({"filter": [{"and": [{"prefix": "terraform_state/", "object_size_greater_than": 500}]}]})),
            live_state_rules(state_scope="<Filter><And><Prefix>terraform_state/</Prefix><ObjectSizeGreaterThan>500</ObjectSizeGreaterThan></And></Filter>"),
        ),
        "a changed expire_saved_plans": (planned(1, in_block("expiration", days=1)), live_state_rules(plans_actions=expiry(1) + noncurrent(1))),
        "a Filter and a top-level Prefix on one rule": (
            planned(0, lambda rule: rule.update({"prefix": "terraform_state/"})),
            live_state_rules(state_scope=top_level("terraform_state/") + filtered("terraform_state/")),
        ),
        "a prefix and a tag without And": (
            planned(0, lambda rule: rule["filter"][0].update({"tag": [{"key": "keep", "value": "no"}]})),
            live_state_rules(state_scope=f"<Filter><Prefix>terraform_state/</Prefix>{tag}</Filter>"),
        ),
        "an unknown field": (planned(0, lambda rule: rule.update({"unexpected_action": [{"days": 1}]})), None),
        "an unknown field in the filter": (planned(0, lambda rule: rule["filter"][0].update({"unexpected_predicate": "x"})), None),
        "another rule with an empty filter": (beside({"prefix": ""}), next_to("<Filter></Filter>")),
        "another rule with an empty top-level Prefix": (None, next_to(top_level(""))),
        "another rule with only a tag": (beside({"tag": [{"key": "keep", "value": "no"}]}), next_to(f"<Filter>{tag}</Filter>")),
        "another rule with two tags in And": (
            beside({"and": [{"tags": {"keep": "no", "kind": "old"}}]}),
            next_to(f"<Filter><And>{tag}{second}</And></Filter>"),
        ),
        "another rule with only a size": (
            beside({"object_size_greater_than": 500}),
            next_to("<Filter><ObjectSizeGreaterThan>500</ObjectSizeGreaterThan></Filter>"),
        ),
        "another rule with neither a Filter nor a Prefix": (None, next_to("")),
        "another rule whose status is in another case": (beside({"prefix": ""}, "enabled"), next_to("<Filter></Filter>", "enabled")),
        "another rule with a status that S3 does not have": (beside({"prefix": "lakehouse/"}, "Sometimes"), next_to(filtered("lakehouse/"), "Sometimes")),
    }


class Paths:
    """Every place that judges the bucket policy or the lifecycle rules, run through its real entry point against one scene and its stand-in bucket."""

    def __init__(self, scene: Scene) -> None:
        self.scene = scene
        self.record = scene.root / STATE_PROTECTION_RECORD
        self.saved = scene.root / "prefix.tfplan"
        self.saved.write_bytes(b"a saved plan")

    def state(self, arguments: list[str], plan: dict[str, Any] | None = None) -> tuple[int, str]:
        buffer = io.StringIO()
        environment = {name: value for name, value in os.environ.items() if not name.startswith("TF_CLI_ARGS")}
        written = written_version(self.scene.state_file("services").read_bytes())
        with (
            mock.patch.dict(os.environ, environment, clear=True),
            mock.patch.object(state_migration.Terraform, "call", return_value=(0, json.dumps(plan))),
            mock.patch.object(state_migration.Terraform, "version", return_value=written),
            mock.patch.object(state_migration.Terraform, "read_back", side_effect=lambda data: data),
            contextlib.redirect_stdout(buffer),
            contextlib.redirect_stderr(buffer),
        ):
            code = state_migration.run(["--root", str(self.scene.root), *arguments])
        return code, buffer.getvalue()

    def approve(self, plan: dict[str, Any]) -> tuple[bool, bool, str]:
        arguments = ["approve-plan", "--stack", "storage", "--plan", str(self.saved), "--state-admin", RECOVERY_ADMIN]
        code, output = self.state([*arguments, *(word for address in PLAN_UPDATES for word in ("--update", address))], plan)
        return code == 0 and "plan sha256" in output, code == 1 and "plan shape: refused" in output and "plan sha256" not in output, output

    def check(self, stack: str) -> tuple[bool, bool, str]:
        code, output = self.state(["check", "--stack", stack])
        return code == 0 and "check: ok" in output, code == 1 and ("bucket policy:" in output or "lifecycle:" in output) and "check: ok" not in output, output

    def read_back(self) -> tuple[bool, bool, str]:
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            code = state_protection.main(["verify", "--root", str(self.scene.root), "--state-admin", RECOVERY_ADMIN])
        status = json.loads(self.record.read_text(encoding="utf-8"))["status"]
        return code == 0 and status == VERIFIED, code == 2 and status == PENDING, f"exit {code}, record {status}: {buffer.getvalue()}"

    def judge(self, path: str, index: int, held: dict[str, Any], live: Callable[[object], None], value: object) -> tuple[bool, bool, str]:
        """Whether ``path`` accepted, whether it refused as it must and what it printed. ``held`` is what the plan holds for the resource at ``index``;
        ``live`` puts ``value`` into the stand-in bucket."""
        self.scene.protect()
        moving = path in ("the check before a state move", "the sheet's final check")
        self.scene.approve_state_admin(RECOVERY_ADMIN, status=VERIFIED if moving else PENDING)
        plan = prefix_plan()
        change = plan["resource_changes"][index]["change"]
        if path == "plan approval of the update":
            change["after"].update(held)
            if "rule" in held:
                change["before"]["rule"] += [
                    copy.deepcopy(rule) for rule in held["rule"] if rule["id"] not in state_migration.PREFIX_RULES and rule not in PLAN_BASE_RULES
                ]
                change["after_unknown"]["rule"] = [{} for _ in change["after"]["rule"]]
            return self.approve(plan)
        if path == "plan approval of a retry that holds it as no change":
            change["after"].update(held)
            change.update({"actions": ["no-op"], "before": copy.deepcopy(change["after"]), "after_unknown": {}})
            return self.approve(plan)
        live(value)
        if path == "the read-back":
            return self.read_back()
        if path == "the live read of a retry":
            change.update({"actions": ["no-op"], "before": copy.deepcopy(change["after"]), "after_unknown": {}})
            return self.approve(plan)
        return self.check("storage" if path == "the sheet's final check" else "services")

    def policy(self, path: str, text: str) -> tuple[bool, bool, str]:
        def live(value: object) -> None:
            self.scene.bucket.policy = str(value)

        return self.judge(path, 0, {"policy": text}, live, text)

    def lifecycle(self, path: str, planned: list[dict[str, Any]] | None, served: list[str | dict[str, Any]] | None) -> tuple[bool, bool, str]:
        def live(value: object) -> None:
            self.scene.bucket.lifecycle = ["abort_incomplete_uploads", *cast(list[str | dict[str, Any]], value)]

        return self.judge(path, 1, {"rule": [*copy.deepcopy(PLAN_BASE_RULES), *copy.deepcopy(planned or [])]}, live, served)


def canonical_documents(template: Path, work: Path, problems: list[str]) -> None:
    """Every path compares the same canonical bucket policy and lifecycle rules: each documented form of the same document is accepted by all of them and each
    document that differs, or cannot be mapped exactly, is refused by all of them."""
    scene = fresh(template, work, "canonical")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        good = cast(dict[str, Any], copy.deepcopy(bucket.policy))
        paths = Paths(scene)
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        with mock.patch.dict(os.environ, names):
            for label, text in documented_policy_forms(good).items():
                for path in EVERY_PATH:
                    accepted, _, output = paths.policy(path, text)
                    expect(problems, accepted, f"{path} must accept the bucket policy {label}: {output}")
            for label, text in refused_policies(good).items():
                for path in EVERY_PATH:
                    _, refused, output = paths.policy(path, text)
                    expect(problems, refused, f"{path} must refuse the bucket policy with {label}: {output}")
            for label, (planned, served) in documented_lifecycle_forms().items():
                for path in EVERY_PATH:
                    accepted, _, output = paths.lifecycle(path, planned, served)
                    expect(problems, accepted, f"{path} must accept the lifecycle rules {label}: {output}")
            for label, (bad_plan, bad_answer) in refused_lifecycles().items():
                for path in EVERY_PATH:
                    if (bad_plan if path in PLAN_PATHS else bad_answer) is None:
                        continue
                    _, refused, output = paths.lifecycle(path, bad_plan, bad_answer)
                    expect(problems, refused, f"{path} must refuse {label}: {output}")


def noncurrent_rules_beside_the_state() -> tuple[dict[str, tuple[Any, Any]], dict[str, tuple[Any, Any]]]:
    """Other lifecycle rules that expire replaced versions, each beside the two state rules as a planned rule and as the rule S3 answers (None where the form
    cannot occur): first those that can cut the history of a state or lock object short of the state rule's window, then those that cannot."""

    def rule(scope: dict[str, Any] | None, served: str, days: int | None = 1, newer: int | None = None, status: str = "Enabled") -> tuple[Any, Any]:
        block = {"noncurrent_days": days, "newer_noncurrent_versions": newer}
        planned = (
            None
            if scope is None
            else [*copy.deepcopy(PLAN_STATE_RULES), {"id": "expire_more", "status": status, "filter": [scope], "noncurrent_version_expiration": [block]}]
        )
        counted = ("" if days is None else f"<NoncurrentDays>{days}</NoncurrentDays>") + (
            "" if newer is None else f"<NewerNoncurrentVersions>{newer}</NewerNoncurrentVersions>"
        )
        actions = f"<NoncurrentVersionExpiration>{counted}</NoncurrentVersionExpiration>"
        return planned, [*live_state_rules(), state_rule_xml("expire_more", served, actions, status)]

    tag = "<Tag><Key>keep</Key><Value>no</Value></Tag>"
    whole, empty = {"prefix": ""}, "<Filter></Filter>"
    lock = "terraform_state/services/terraform.tfstate.tflock"
    cutting = {
        "a bucket-wide rule expiring replaced versions after 1 day": rule(whole, empty),
        "a bucket-wide rule in the top-level Prefix form": rule(None, top_level("")),
        "a rule on a parent of the state prefix": rule({"prefix": "terraform_"}, filtered("terraform_")),
        "a rule with a parent prefix and a tag in And": rule(
            {"and": [{"prefix": "terraform_", "tags": {"keep": "no"}}]}, f"<Filter><And><Prefix>terraform_</Prefix>{tag}</And></Filter>"
        ),
        "a rule with a parent prefix and a size bound in And": rule(
            {"and": [{"prefix": "terraform_", "object_size_greater_than": 500}]},
            "<Filter><And><Prefix>terraform_</Prefix><ObjectSizeGreaterThan>500</ObjectSizeGreaterThan></And></Filter>",
        ),
        "a rule with only a tag": rule({"tag": [{"key": "keep", "value": "no"}]}, f"<Filter>{tag}</Filter>"),
        "a rule on the prefix of one stack": rule({"prefix": "terraform_state/jobs/"}, filtered("terraform_state/jobs/")),
        "a rule on one lock key": rule({"prefix": lock}, filtered(lock)),
        "a bucket-wide rule one day short of the window": rule(whole, empty, days=89),
        "a bucket-wide rule that keeps a number of versions and names no days": rule(whole, empty, days=None, newer=5),
    }
    harmless = {
        "a rule for an unrelated prefix": rule({"prefix": "lakehouse/"}, filtered("lakehouse/")),
        "a rule with an unrelated prefix and a tag in And": rule(
            {"and": [{"prefix": "lakehouse/", "tags": {"keep": "no"}}]}, f"<Filter><And><Prefix>lakehouse/</Prefix>{tag}</And></Filter>"
        ),
        "a rule under the state prefix that no state or lock key has": rule({"prefix": "terraform_state/other/"}, filtered("terraform_state/other/")),
        "a bucket-wide rule with the window of the state rule": rule(whole, empty, days=90),
        "a bucket-wide rule with a longer window": rule(whole, empty, days=365),
        "a bucket-wide rule that is disabled": rule(whole, empty, status="Disabled"),
    }
    return cutting, harmless


def other_rules_keep_the_state_history(template: Path, work: Path, problems: list[str]) -> None:
    """No other enabled lifecycle rule that can match a state or lock key may expire its replaced versions sooner than the state rule does, on any path that
    judges the lifecycle rules. A rule that cannot match, one that waits at least as long and a disabled one are accepted by all of them."""
    words = "lifecycle: another rule can expire replaced state or lock versions sooner than 90 days (expire_more)"
    scene = fresh(template, work, "state_history")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        paths = Paths(scene)
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        cutting, harmless = noncurrent_rules_beside_the_state()
        with mock.patch.dict(os.environ, names):
            for label, (planned, served) in cutting.items():
                for path in EVERY_PATH:
                    if (planned if path in PLAN_PATHS else served) is None:
                        continue
                    accepted, _, output = paths.lifecycle(path, planned, served)
                    expect(problems, not accepted and words in output, f"{path} must refuse {label}: {output}")
            for label, (planned, served) in harmless.items():
                for path in EVERY_PATH:
                    accepted, _, output = paths.lifecycle(path, planned, served)
                    expect(problems, accepted, f"{path} must accept {label}: {output}")


def transition_rules_beside_the_state() -> tuple[dict[str, tuple[Any, Any]], dict[str, tuple[Any, Any]]]:
    """Other lifecycle rules that move objects to another storage class, each beside the two state rules as a planned rule and as the rule S3 answers: first
    those that can move a state or lock object, then those that cannot."""

    def rule(prefix: str, storage: str, replaced: bool = False, status: str = "Enabled") -> tuple[Any, Any]:
        if replaced:
            block, moved = "noncurrent_version_transition", {"noncurrent_days": 365, "newer_noncurrent_versions": None, "storage_class": storage}
            actions = f"<NoncurrentVersionTransition><NoncurrentDays>365</NoncurrentDays><StorageClass>{storage}</StorageClass></NoncurrentVersionTransition>"
        else:
            block, moved = "transition", {"date": None, "days": 365, "storage_class": storage}
            actions = f"<Transition><Days>365</Days><StorageClass>{storage}</StorageClass></Transition>"
        planned = [*copy.deepcopy(PLAN_STATE_RULES), {"id": "move_more", "status": status, "filter": [{"prefix": prefix}], block: [moved]}]
        served = filtered(prefix) if prefix else "<Filter></Filter>"
        return planned, [*live_state_rules(), state_rule_xml("move_more", served, actions, status)]

    moving = {
        "a bucket-wide rule moving current objects to GLACIER": rule("", "GLACIER"),
        "a rule on a parent of the state prefix moving replaced versions to DEEP_ARCHIVE": rule("terraform_", "DEEP_ARCHIVE", replaced=True),
    }
    harmless = {
        "a rule moving current objects of an unrelated prefix to GLACIER": rule("lakehouse/", "GLACIER"),
        "a rule moving replaced versions of an unrelated prefix to DEEP_ARCHIVE": rule("lakehouse/", "DEEP_ARCHIVE", replaced=True),
        "a bucket-wide rule moving current objects that is disabled": rule("", "GLACIER", status="Disabled"),
    }
    return moving, harmless


def other_rules_keep_the_state_readable(template: Path, work: Path, problems: list[str]) -> None:
    """No other enabled lifecycle rule that can match a state or lock key may move its current or replaced versions to another storage class, on any path that
    judges the lifecycle rules: Terraform cannot read an archived state object. A rule that cannot match and a disabled one are accepted by all of them."""
    words = "lifecycle: another rule can move state or lock objects or their replaced versions to another storage class (move_more)"
    scene = fresh(template, work, "state_readable")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        paths = Paths(scene)
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        moving, harmless = transition_rules_beside_the_state()
        with mock.patch.dict(os.environ, names):
            for label, (planned, served) in moving.items():
                for path in EVERY_PATH:
                    accepted, _, output = paths.lifecycle(path, planned, served)
                    expect(problems, not accepted and words in output, f"{path} must refuse {label}: {output}")
            for label, (planned, served) in harmless.items():
                for path in EVERY_PATH:
                    accepted, _, output = paths.lifecycle(path, planned, served)
                    expect(problems, accepted, f"{path} must accept {label}: {output}")


def check_compares_the_recorded_administrator(template: Path, work: Path, problems: list[str]) -> None:
    """The check before a state move, the sheet's final check and the move itself accept the live bucket policy only for the administrator of the verified state
    protection record. A policy that is whole for another single role is refused, and so is a checkout with no verified record of this deployment."""
    stack = "jobs"
    user = f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}"
    plan_role = f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_terraform_plan_dev"
    other = state_policy(BUCKET, user, f"arn:aws:iam::{ACCOUNT}:role/another_admin", plan_role)
    differs = "bucket policy: state statements invalid (DenyStatePrefixToEveryoneElse: it differs from the statement of infra/main.tf)"
    unrecorded = "bucket policy: no verified state administrator is on record"
    invalid = "bucket policy: the approved state protection inputs are not valid"
    scene = fresh(template, work, "recorded_admin")
    record = scene.root / STATE_PROTECTION_RECORD
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        own = copy.deepcopy(bucket.policy)
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"recorded administrator: plan before: exit {code}: {output}")
        cases: tuple[tuple[str, str, Any, Callable[[], object]], ...] = (
            ("a policy whose administrator is another single role", differs, other, lambda: scene.approve_state_admin(STATE_ADMIN)),
            ("a record of another administrator than the policy's", differs, own, lambda: scene.approve_state_admin("role/another_admin")),
            ("no record", unrecorded, own, lambda: record.unlink(missing_ok=True)),
            ("a pending record", unrecorded, own, lambda: scene.approve_state_admin(STATE_ADMIN, status=PENDING)),
            (
                "a record of another deployment",
                invalid,
                own,
                lambda: scene.approve_state_admin(STATE_ADMIN, digest=deployment_digest("another-bucket", ACCOUNT)),
            ),
        )
        for label, words, policy, prepare in cases:
            for name, command, target in (
                ("the check before a state move", "check", "services"),
                ("the sheet's final check", "check", "storage"),
                ("the move", "migrate", stack),
            ):
                bucket.policy = copy.deepcopy(policy)
                prepare()
                code, output = scene.run(command, target)
                expect(problems, code == 1 and words in output, f"{name} must refuse {label}: exit {code}: {output}")
                expect(problems, scene.key(stack) not in bucket.objects, f"{name} with {label} wrote the remote state")
                bucket.objects.pop(scene.key(stack), None)
        bucket.policy = copy.deepcopy(other)
        scene.approve_state_admin("role/another_admin")
        code, output = scene.run("check", "services")
        expect(problems, code == 0 and "check: ok" in output, f"the policy of the recorded administrator must pass, whoever that is: exit {code}: {output}")


def check_admits_the_recorded_key_statements_whole(template: Path, work: Path, problems: list[str]) -> None:
    """After the data key exists the bucket policy also holds the statements of the key and of the access logs. The check before a state move (the iam stack
    moves then) and the read-back of the state protection admit them only whole, for the recorded key and stage and the approved reader: a changed, partial or
    unrecorded one is refused. The statements are written out here as ``infra/main.tf`` and ``infra/logging.tf`` write them."""
    key, other = (f"arn:aws:kms:us-west-2:{ACCOUNT}:key/{digit * 8}-{digit * 4}-{digit * 4}-{digit * 4}-{digit * 12}" for digit in "12")
    logs, delivery = f"arn:aws:s3:::{BUCKET}/data_bucket_logs/*", "logging.s3.amazonaws.com"

    def deny(sid: str, place: dict[str, Any], operator: str, name: str, value: Any, actions: tuple[str, ...] = ("s3:PutObject",)) -> dict[str, Any]:
        return {"Sid": sid, "Effect": "Deny", "Principal": "*", "Action": list(actions), **place, "Condition": {operator: {name: value}}}

    def writes(arn: str) -> list[dict[str, Any]]:
        outside, header = {"NotResource": [logs]}, "s3:x-amz-server-side-encryption"
        return [
            deny("DenyWritesThatNameNoAwsKmsEncryption", outside, "StringNotEquals", header, "aws:kms"),
            deny("DenyWritesThatNameNoDataKey", outside, "StringNotEquals", f"{header}-aws-kms-key-id", arn),
        ]

    def reads(reader: str) -> list[dict[str, Any]]:
        read = ("s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging")
        source = {"ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{BUCKET}"}, "StringEquals": {"aws:SourceAccount": ACCOUNT}}
        allow = {"Effect": "Allow", "Principal": {"Service": delivery}, "Action": "s3:PutObject", "Resource": logs, "Condition": source}
        named = [f"arn:aws:iam::{ACCOUNT}:{reader}"]
        return [
            {"Sid": "AllowLogDeliveryFromTheProjectBucket", **allow},
            deny("DenyLogReadsToEveryoneElse", {"Resource": [logs]}, "ArnNotLike", "aws:PrincipalArn", named, read),
        ]

    closed = [deny("DenyLogPrefixWritesExceptLogDelivery", {"Resource": [logs]}, "StringNotEquals", "aws:PrincipalServiceName", delivery)]
    widened = [{**closed[0], "Resource": [f"arn:aws:s3:::{BUCKET}/*"]}]
    reader = "role/example_log_reader"
    refused = "bucket policy: state statements invalid"
    cases: tuple[tuple[str, str, str, list[dict[str, Any]], str], ...] = (
        ("the key stage with the closed log prefix", "key", key, closed, ""),
        ("the key stage with the access logs", "key", key, closed + reads(reader), ""),
        ("the named roles with both write denies", "roles-named", key, closed + reads(reader) + writes(key), ""),
        ("the last stage with both write denies", "services-named", key, closed + reads(reader) + writes(key), ""),
        ("no recorded key", "pre-key", "", closed, "DenyLogPrefixWritesExceptLogDelivery"),
        ("write denies before their stage", "key", key, closed + writes(key), "DenyWritesThatNameNoAwsKmsEncryption"),
        ("write denies of another key", "roles-named", key, closed + writes(other), "DenyWritesThatNameNoDataKey"),
        ("write denies of another key at the last stage", "services-named", key, closed + writes(other), "DenyWritesThatNameNoDataKey"),
        ("one write deny alone", "roles-named", key, closed + writes(key)[:1], "DenyWritesThatNameNoDataKey: the statement is missing"),
        ("a widened log deny", "key", key, widened, "DenyLogPrefixWritesExceptLogDelivery"),
        ("access logs of another reader", "key", key, closed + reads("role/another_reader"), "DenyLogReadsToEveryoneElse"),
    )
    scene = fresh(template, work, "key_statements")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        own = cast(dict[str, Any], copy.deepcopy(bucket.policy))
        record = scene.root / "plans/access_logging/access_logging.json"
        record.parent.mkdir(parents=True)
        approved = {"access_logging_reader_principals": [reader], "deployment": load_deployment(scene.root).digest, "status": VERIFIED}
        record.write_text(json.dumps(approved), encoding="utf-8")
        for label, stage, recorded, statements, reason in cases:
            record_data_key(scene, recorded, stage)
            bucket.policy = {**own, "Statement": [*own["Statement"], *statements]}
            for name, (code, output) in (("check", scene.run("check", "iam")), ("read-back", scene.protection("verify", "--state-admin", STATE_ADMIN))):
                if reason:
                    expect(problems, code != 0 and refused in output and reason in output, f"{name} must refuse {label}: exit {code}: {output}")
                else:
                    expect(problems, code == 0, f"{name} must admit {label}: exit {code}: {output}")


def live_state_rule_defects() -> dict[str, tuple[list[str | dict[str, object]], str]]:
    """Each way the live bucket can hold a state lifecycle rule that is not the one of ``infra/main.tf``, with the words the refusal must hold."""

    def changed(name: str, **fields: object) -> list[str | dict[str, object]]:
        return [{**rule, **fields} if key == name else key for key, rule in STATE_RULES.items()]

    edits: dict[str, tuple[str, dict[str, object]]] = {
        "the current state expiring after 1 day": (STATE_RULE, {"days": 1, "delete_marker": False}),
        "the state rule without the delete-marker cleanup": (STATE_RULE, {"delete_marker": False}),
        "replaced state versions expiring after 1 day": (STATE_RULE, {"noncurrent_days": 1}),
        "the state rule keeping a number of versions": (STATE_RULE, {"newer_versions": 5}),
        "the state rule on another prefix": (STATE_RULE, {"prefix": "terraform_state/other/"}),
        "the state rule with a tag in its filter": (STATE_RULE, {"tag": ("keep", "no")}),
        "the state rule disabled": (STATE_RULE, {"status": "Disabled"}),
        "the state rule with a transition": (STATE_RULE, {"transition_days": 1}),
        "saved plans expiring after 1 day": (SAVED_PLANS_RULE, {"days": 1}),
        "saved plans never expiring": (SAVED_PLANS_RULE, {"days": None}),
        "replaced saved plans expiring after 90 days": (SAVED_PLANS_RULE, {"noncurrent_days": 90}),
        "replaced saved plans never expiring": (SAVED_PLANS_RULE, {"noncurrent_days": None}),
        "the saved plans rule on another prefix": (SAVED_PLANS_RULE, {"prefix": "terraform_plans/other/"}),
        "the saved plans rule with a tag in its filter": (SAVED_PLANS_RULE, {"tag": ("keep", "no")}),
        "the saved plans rule disabled": (SAVED_PLANS_RULE, {"status": "Disabled"}),
        "the saved plans rule with a transition": (SAVED_PLANS_RULE, {"transition_days": 1}),
    }
    defects = {label: (changed(name, **fields), f"state rule {name} differs from the rule of infra/main.tf") for label, (name, fields) in edits.items()}
    defects["no saved plans rule"] = ([STATE_RULE], f"state rule {SAVED_PLANS_RULE} is missing")
    defects["no state rule"] = ([SAVED_PLANS_RULE], f"state rule {STATE_RULE} is missing")
    defects["the saved plans rule twice"] = ([*STATE_RULES, SAVED_PLANS_RULE], f"state rule {SAVED_PLANS_RULE} appears more than once")
    defects["the state rule twice"] = ([*STATE_RULES, STATE_RULE], f"state rule {STATE_RULE} appears more than once")
    return defects


def state_rules_at_read_back(template: Path, work: Path, problems: list[str]) -> None:
    """The read-back marks the record verified only when the live bucket holds both state lifecycle rules whole, as ``infra/main.tf`` writes them, in any
    order. Every other live rule is refused and the record stays pending."""
    scene = fresh(template, work, "read_back_rules")
    record = scene.root / STATE_PROTECTION_RECORD

    def read_back(rules: list[str | dict[str, object]]) -> tuple[int, str, str]:
        bucket.lifecycle = ["abort_incomplete_uploads", *rules]
        scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
            code = state_protection.main(["verify", "--root", str(scene.root), "--state-admin", RECOVERY_ADMIN])
        return code, buffer.getvalue(), str(json.loads(record.read_text(encoding="utf-8"))["status"])

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        with mock.patch.dict(os.environ, names):
            for label, names_in_order in (("the rules of infra/main.tf", [*STATE_RULES]), ("the same rules in another order", [*reversed(STATE_RULES)])):
                code, output, status = read_back([*names_in_order])
                expect(problems, code == 0 and status == VERIFIED, f"{label} must pass the read-back: exit {code}, record {status}: {output}")
            for label, (rules, words) in live_state_rule_defects().items():
                code, output, status = read_back(rules)
                expect(
                    problems,
                    code == 2 and words in output and status == PENDING,
                    f"the read-back must refuse {label} and leave the record pending: exit {code}, record {status}: {output}",
                )


def protection_fails_closed(template: Path, work: Path, problems: list[str]) -> None:
    """A checkout without the record cannot plan or apply the protection away, a pending record is no approval and a foreign record is refused."""
    scene = fresh(template, work, "fail_closed")
    record = scene.root / STATE_PROTECTION_RECORD
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect(record=False)
        code, output = scene.protection("resolve", "--live")
        expect(
            problems,
            code == 2 and "already holds the state protection" in output,
            f"no record and a protected bucket must refuse a render: exit {code}: {output}",
        )
        code, output = scene.protection("resolve")
        expect(problems, code == 0 and output.strip() == "", f"a render that reads no bucket (validate) needs no record: exit {code}: {output}")
        code, output = scene.protection("resolve", "--live", "--disable")
        expect(problems, code == 0 and output.strip() == "", f"the disable flag must let the protection go on purpose: exit {code}: {output}")
        code, output = scene.protection("resolve", "--live", "--disable", "--state-admin", STATE_ADMIN)
        expect(problems, code == 2 and "cannot be combined" in output, f"the disable flag with an administrator must be refused: exit {code}: {output}")
        code, output = scene.protection("resolve", "--live", "--state-admin", STATE_ADMIN)
        expect(problems, code == 0 and output.strip() == STATE_ADMIN, f"a render that carries an administrator is not refused: exit {code}: {output}")
        bucket.faults.deny_all = True
        code, output = scene.protection("resolve", "--live")
        expect(problems, code == 2 and "could not be read" in output, f"an unreadable live policy must refuse, not pass: exit {code}: {output}")
        bucket.faults.deny_all = False
        policy = bucket.policy
        bucket.policy = None
        code, output = scene.protection("resolve", "--live")
        expect(problems, code == 0 and output.strip() == "", f"a bucket with no policy has no protection to remove: exit {code}: {output}")
        code, output = scene.protection("remember", "--state-admin", STATE_ADMIN)
        document = json.loads(record.read_text(encoding="utf-8")) if record.is_file() else {}
        expect(problems, code == 0 and document.get("status") == "pending", f"remember must keep the administrator as pending: exit {code}: {document}")
        code, output = scene.protection("verify", "--state-admin", STATE_ADMIN)
        expect(
            problems,
            code == 2 and json.loads(record.read_text())["status"] == "pending",
            f"a read-back without the protection must stay pending: {code}: {output}",
        )
        bucket.policy = policy
        code, output = scene.protection("resolve", "--live")
        expect(problems, code == 2 and "already holds the state protection" in output, f"a pending record must count as no approval: exit {code}: {output}")
        bucket.lifecycle = ["abort_incomplete_uploads"]
        code, output = scene.protection("verify", "--state-admin", STATE_ADMIN)
        expect(
            problems,
            code == 2 and "lifecycle" in output and json.loads(record.read_text())["status"] == "pending",
            f"no lifecycle rule must stay pending: {code}: {output}",
        )
        scene.protect(record=False)
        code, output = scene.protection("verify", "--state-admin", STATE_ADMIN)
        expect(
            problems,
            code == 0 and json.loads(record.read_text())["status"] == "verified",
            f"the read-back with the protection must verify: exit {code}: {output}",
        )
        code, output = scene.protection("resolve", "--live")
        expect(problems, code == 0 and output.strip() == STATE_ADMIN, f"a verified record carries its administrator: exit {code}: {output}")
        code, output = scene.protection("remember", "--state-admin", STATE_ADMIN)
        expect(
            problems,
            code == 0 and json.loads(record.read_text())["status"] == "verified",
            f"a verified record must not fall back to pending: exit {code}: {output}",
        )
        code, output = scene.protection("remember", "--state-admin", "user/someone_else")
        expect(problems, code == 2 and "differs from the approved" in output, f"another administrator must be refused: exit {code}: {output}")
        scene.approve_state_admin(STATE_ADMIN, digest=deployment_digest("another-bucket", ACCOUNT))
        for command, extra in (("resolve", ["--live"]), ("remember", ["--state-admin", STATE_ADMIN])):
            code, output = scene.protection(command, *extra)
            expect(
                problems,
                code == 2 and "another bucket or account" in output,
                f"a record of another deployment must be refused ({command}): exit {code}: {output}",
            )
        record.write_text(json.dumps({"terraform_state_admin_principals": [STATE_ADMIN]}) + "\n", encoding="utf-8")
        code, output = scene.protection("resolve", "--live")
        expect(problems, code == 2 and "cannot be read" in output, f"a record without a deployment must be refused: exit {code}: {output}")
        scene.approve_state_admin(STATE_ADMIN, status="pending")
        code, output = scene.run("plan", "storage", "--phase", "before")
        expect(problems, code == 1 and "not recorded as verified" in output, f"a pending record must not carry a storage plan: exit {code}: {output}")


def lifecycle_other_prefixes_accepted(template: Path, work: Path, problems: list[str]) -> None:
    """A rule that expires current objects elsewhere is no problem: only a rule that can reach a state or lock object of a stack is refused."""
    scene = fresh(template, work, "lifecycle_ok")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        bucket.lifecycle = [
            "abort_incomplete_uploads",
            *STATE_RULES,
            {"id": "expire_other_state", "prefix": "terraform_state/other/", "days": 30},
        ]
        code, output = scene.run("check", "services")
        expect(problems, code == 0 and "check: ok" in output, f"rules that cannot reach a state or lock object must be accepted: exit {code}: {output}")


PLAN_BASE_RULES: list[dict[str, Any]] = [{"id": "abort_incomplete_uploads", "status": "Enabled", "filter": [{"prefix": ""}]}]
NATIVE_PLANS = Path(__file__).with_name("state_migration_native_plans.json")
PLAN_STATE_RULES: list[dict[str, Any]] = [
    rule
    for entry in json.loads(NATIVE_PLANS.read_text(encoding="utf-8"))["enable"]
    if entry["address"] == state_migration.PREFIX_LIFECYCLE
    for rule in entry["change"]["after"]["rule"]
    if rule["id"] in state_migration.PREFIX_RULES
]
PLAN_POLICY = state_policy(
    BUCKET,
    f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}",
    f"arn:aws:iam::{ACCOUNT}:user/{ADMIN_PROFILE}",
    f"arn:aws:iam::{ACCOUNT}:role/example_project_gh_terraform_plan_dev",
)
PREFIX_APPROVAL = state_migration.Approval(BUCKET, f"arn:aws:iam::{ACCOUNT}:user/{PROJECT_PROFILE}", f"arn:aws:iam::{ACCOUNT}:user/{ADMIN_PROFILE}")
PLAN_UPDATES = [state_migration.PREFIX_LIFECYCLE, state_migration.PREFIX_POLICY]


def prefix_plan() -> dict[str, Any]:
    """A saved plan as ``terraform show -json`` writes it for the prefix change: the bucket policy gains the state statements and the lifecycle configuration
    gains the two state rules, each as Terraform wrote it for ``infra/main.tf``."""
    before = json.dumps({"Version": "2012-10-17", "Statement": PLAN_POLICY["Statement"][:1]})
    after = json.dumps(PLAN_POLICY)
    rules = copy.deepcopy([*PLAN_BASE_RULES, *PLAN_STATE_RULES])
    return {
        "resource_changes": [
            {
                "address": state_migration.PREFIX_POLICY,
                "change": {"actions": ["update"], "before": {"bucket": "b", "policy": before}, "after": {"bucket": "b", "policy": after}, "after_unknown": {}},
            },
            {
                "address": state_migration.PREFIX_LIFECYCLE,
                "change": {
                    "actions": ["update"],
                    "before": {"bucket": "b", "rule": copy.deepcopy(PLAN_BASE_RULES)},
                    "after": {"bucket": "b", "rule": rules},
                    "after_unknown": {"rule": [{}, {}, {}]},
                },
            },
            {"address": "aws_s3_bucket.data", "change": {"actions": ["no-op"]}},
        ],
        "output_changes": {"bucket": {"actions": ["no-op"]}},
    }


def edit_policy(plan: dict[str, Any], edit: Any) -> None:
    after = plan["resource_changes"][0]["change"]["after"]
    document = json.loads(after["policy"])
    edit(document)
    after["policy"] = json.dumps(document)


def edit_change(plan: dict[str, Any], index: int, edit: Any) -> None:
    edit(plan["resource_changes"][index]["change"])


def prefix_plan_mutants() -> dict[str, tuple[Any, str]]:
    """Each way a plan can carry more than the prefix change, with the words the refusal must hold."""
    state_statement = copy.deepcopy(PLAN_POLICY["Statement"][1])
    return {
        "a moved resource": (
            lambda plan: plan["resource_changes"].append(
                {"address": "aws_s3_bucket.data", "previous_address": "aws_s3_bucket.old", "change": {"actions": ["no-op"]}}
            ),
            "aws_s3_bucket.data: moved",
        ),
        "an imported resource": (
            lambda plan: plan["resource_changes"].append({"address": "aws_s3_bucket.other", "change": {"actions": ["no-op"], "importing": {"id": "x"}}}),
            "aws_s3_bucket.other: imported",
        ),
        "a bucket that only loses a tag": (
            lambda plan: plan["resource_changes"][2].update(
                {"change": {"actions": ["update"], "before": {"bucket": "b", "tags_all": {"Owner": "x"}}, "after": {"bucket": "b", "tags_all": {}}}}
            ),
            "aws_s3_bucket.data: update",
        ),
        "an output change": (lambda plan: plan["output_changes"].update({"bucket": {"actions": ["update"]}}), "output.bucket: update"),
        "a transport statement that became an allow": (
            lambda plan: edit_policy(plan, lambda document: document["Statement"][0].update({"Effect": "Allow"})),
            "a statement other than the state statements changes",
        ),
        "a transport statement that was dropped": (
            lambda plan: edit_policy(plan, lambda document: document["Statement"].pop(0)),
            "a statement other than the state statements",
        ),
        "a statement of another Sid": (
            lambda plan: edit_policy(
                plan,
                lambda document: document["Statement"].append(
                    {"Sid": "OpenToEveryone", "Effect": "Allow", "Principal": "*", "Action": "s3:*", "Resource": "*"}
                ),
            ),
            "a statement other than the state statements changes",
        ),
        "a policy version change": (
            lambda plan: edit_policy(plan, lambda document: document.update({"Version": "2008-10-17"})),
            "a statement other than the state statements",
        ),
        "another policy attribute": (
            lambda plan: edit_change(plan, 0, lambda change: change["after"].update({"bucket": "other"})),
            "an attribute other than the policy changes",
        ),
        "a policy that is not known yet": (
            lambda plan: edit_change(plan, 0, lambda change: change["after_unknown"].update({"policy": True})),
            "cannot be compared",
        ),
        "a state statement twice": (
            lambda plan: edit_policy(plan, lambda document: document["Statement"].append(state_statement)),
            "two statements share a Sid",
        ),
        "an existing rule that changed": (
            lambda plan: edit_change(plan, 1, lambda change: change["after"]["rule"][0].update({"status": "Disabled"})),
            "a rule other than the state rules changes",
        ),
        "an existing rule that was dropped": (
            lambda plan: edit_change(plan, 1, lambda change: (change["after"]["rule"].pop(0), change["after_unknown"]["rule"].pop(0))),
            "a rule other than the state rules changes",
        ),
        "an existing rule with values not known yet": (
            lambda plan: edit_change(plan, 1, lambda change: change["after_unknown"]["rule"][0].update({"status": True})),
            "values not known yet",
        ),
        "another lifecycle attribute": (
            lambda plan: edit_change(plan, 1, lambda change: change["after"].update({"expected_bucket_owner": "x"})),
            "an attribute other than the rules changes",
        ),
        "a state rule twice": (
            lambda plan: edit_change(plan, 1, lambda change: (change["after"]["rule"].append(PLAN_STATE_RULES[0]), change["after_unknown"]["rule"].append({}))),
            f"state rule {state_migration.PREFIX_RULES[0]} appears more than once",
        ),
    }


def state_rule_defects() -> dict[str, tuple[Any, str]]:
    """Each way a plan can carry a state lifecycle rule that is not the one of ``infra/main.tf``, with the words the refusal must hold."""
    state_rule, plans_rule = state_migration.PREFIX_RULES

    def rule_edit(name: str, edit: Any) -> Any:
        return lambda plan: edit_change(plan, 1, lambda change: edit(next(rule for rule in change["after"]["rule"] if rule["id"] == name)))

    def expire_after_one_day(rule: dict[str, Any]) -> None:
        rule["expiration"][0].update({"days": 1, "expired_object_delete_marker": False})

    def field(block: str, key: str, value: object) -> Any:
        return lambda rule: rule[block][0].update({key: value})

    def drop_plans_rule(change: dict[str, Any]) -> None:
        index = next(index for index, rule in enumerate(change["after"]["rule"]) if rule["id"] == plans_rule)
        change["after"]["rule"].pop(index)
        change["after_unknown"]["rule"].pop(index)

    edits: dict[str, tuple[str, Any]] = {
        "the current state expiring after 1 day": (state_rule, expire_after_one_day),
        "replaced state versions expiring after 1 day": (state_rule, field("noncurrent_version_expiration", "noncurrent_days", 1)),
        "the state rule on another prefix": (state_rule, field("filter", "prefix", "terraform_state/other/")),
        "the state rule on the whole bucket": (state_rule, field("filter", "prefix", "")),
        "the state rule disabled": (state_rule, lambda rule: rule.update({"status": "Disabled"})),
        "the state rule with an expiry date": (state_rule, field("expiration", "date", "2030-01-01T00:00:00Z")),
        "the state rule without the delete-marker cleanup": (state_rule, field("expiration", "expired_object_delete_marker", False)),
        "the state rule keeping a number of versions": (state_rule, field("noncurrent_version_expiration", "newer_noncurrent_versions", 1)),
        "the state rule with a tag in its filter": (state_rule, field("filter", "tag", [{"key": "keep", "value": "no"}])),
        "the state rule with a size in its filter": (state_rule, field("filter", "object_size_greater_than", 1)),
        "the state rule with a version transition": (
            state_rule,
            lambda rule: rule.update({"noncurrent_version_transition": [{"noncurrent_days": 1, "storage_class": "GLACIER"}]}),
        ),
        "the state rule with a transition": (state_rule, lambda rule: rule.update({"transition": [{"days": 1, "storage_class": "GLACIER"}]})),
        "the state rule with an upload abort": (state_rule, lambda rule: rule.update({"abort_incomplete_multipart_upload": [{"days_after_initiation": 1}]})),
        "the state rule with a top-level prefix": (state_rule, lambda rule: rule.update({"prefix": "lakehouse/"})),
        "saved plans expiring after 1 day": (plans_rule, field("expiration", "days", 1)),
        "replaced saved plans expiring after 90 days": (plans_rule, field("noncurrent_version_expiration", "noncurrent_days", 90)),
        "the saved plans rule on the state prefix": (plans_rule, field("filter", "prefix", "terraform_state/")),
    }
    defects = {label: (rule_edit(name, edit), f"state rule {name} differs from the rule of infra/main.tf") for label, (name, edit) in edits.items()}
    defects["no saved plans rule"] = (lambda plan: edit_change(plan, 1, drop_plans_rule), f"state rule {plans_rule} is missing")
    defects["a state rule with a value not known yet"] = (
        lambda plan: edit_change(plan, 1, lambda change: change["after_unknown"]["rule"][1].update({"filter": [{"prefix": True}]})),
        f"state rule {state_rule} has values not known yet",
    )
    return defects


def state_rules_at_approval(template: Path, work: Path, problems: list[str]) -> None:
    """``approve-plan`` as the prefix sheet runs it, with only the output of ``terraform show`` supplied: a state lifecycle rule that is not the one of
    ``infra/main.tf`` is refused with no digest to confirm, and the pending record stays pending."""
    scene = fresh(template, work, "state_rules")
    scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
    record = scene.root / STATE_PROTECTION_RECORD
    saved = scene.root / "prefix.tfplan"
    saved.write_bytes(b"a saved plan")
    arguments = ["--root", str(scene.root), "approve-plan", "--stack", "storage", "--plan", str(saved), "--state-admin", RECOVERY_ADMIN]
    arguments += [word for address in PLAN_UPDATES for word in ("--update", address)]

    def approve(plan: dict[str, Any]) -> tuple[int, str]:
        buffer = io.StringIO()
        with (
            mock.patch.object(state_migration.Terraform, "call", return_value=(0, json.dumps(plan))),
            contextlib.redirect_stdout(buffer),
            contextlib.redirect_stderr(buffer),
        ):
            code = state_migration.run(arguments)
        return code, buffer.getvalue()

    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
        with mock.patch.dict(os.environ, names):
            code, output = approve(prefix_plan())
            expect(problems, code == 0 and "plan sha256" in output, f"the plan with both state rules of infra/main.tf must be approved: exit {code}: {output}")
            for label, (mutate_plan, words) in state_rule_defects().items():
                plan = prefix_plan()
                mutate_plan(plan)
                code, output = approve(plan)
                status = json.loads(record.read_text(encoding="utf-8"))["status"]
                expect(
                    problems,
                    code == 1 and words in output and "plan sha256" not in output and status == PENDING,
                    f"plan approval must refuse {label} and leave the record pending: exit {code}, record {status}: {output}",
                )


def prefix_plan_shape(problems: list[str]) -> None:
    """The prefix plan passes only as the exact change: the delta of each of the two resources is checked, not only their actions."""
    expect(
        problems,
        plan_shape_problems(prefix_plan(), PLAN_UPDATES, PREFIX_APPROVAL) == [],
        f"the prefix plan must pass: {plan_shape_problems(prefix_plan(), PLAN_UPDATES, PREFIX_APPROVAL)}",
    )
    for label, (mutate_plan, words) in prefix_plan_mutants().items():
        plan = prefix_plan()
        mutate_plan(plan)
        found = "; ".join(plan_shape_problems(plan, PLAN_UPDATES, PREFIX_APPROVAL))
        expect(problems, words in found, f"{label} must be refused with {words!r}: {found!r}")
    main_tf_text = (ROOT / "infra/main.tf").read_text(encoding="utf-8")
    statements = main_tf_text[main_tf_text.index("state_statements = ") : main_tf_text.index('resource "aws_s3_bucket_policy" "tls"')]
    sids = {*state_migration.STATE_SIDS, *state_migration.SAVED_PLAN_STATEMENTS}
    expect(problems, set(re.findall(r'Sid\s*=\s*"(\w+)"', statements)) == sids, "the statements that the prefix plan may add are not the Sids of infra/main.tf")
    for rule in state_migration.PREFIX_RULES:
        expect(
            problems, re.search(rf'id\s*=\s*"{rule}"', main_tf_text) is not None, f"the state rule {rule} that the prefix plan may add is not in infra/main.tf"
        )


NATIVE_ACCOUNT = "".join(["1"] * 12)
NATIVE_APPROVAL = state_migration.Approval(
    "example-data-bucket", f"arn:aws:iam::{NATIVE_ACCOUNT}:user/example_project_dev", f"arn:aws:iam::{NATIVE_ACCOUNT}:role/example_admin"
)
RECOVERY_ADMIN = f"user/{ADMIN_PROFILE}"
SHEET_PYTHON = """#!/bin/bash
# Stand-in of .venv/bin/python for the owner sheets: the state tool of this checkout, run against the scratch root.
[[ "$1" == -m && "$2" == scripts.infrastructure.state_migration ]] || { echo "unexpected command: $*" >&2; exit 99; }
shift 2
cd "$REPO_ROOT"
exec "$REAL_PYTHON" -m scripts.infrastructure.state_migration --root "$SCENE_ROOT" "$@"
"""


def native_plan(name: str) -> dict[str, Any]:
    """A saved plan of the prefix change as ``terraform show -json`` wrote it (the two resource changes of ``state_migration_native_plans.json``)."""
    return {"resource_changes": json.loads(NATIVE_PLANS.read_text(encoding="utf-8"))[name], "output_changes": {}}


def native_change(plan: dict[str, Any], address: str) -> dict[str, Any]:
    return cast(dict[str, Any], next(entry["change"] for entry in plan["resource_changes"] if entry["address"] == address))


def planned_empty_prefixes(problems: list[str]) -> None:
    """A plan rule with an empty rule-level prefix and no filter block, and one whose ``and`` holds an empty prefix and one tag, normalize to the same rule as
    their S3 answers (API_LifecycleRule.html, intro-lifecycle-filters.html), so a correct plan is not refused."""
    abort = {"abort_incomplete_multipart_upload": [{"days_after_initiation": 7}]}
    # S3 refuses AbortIncompleteMultipartUpload in a rule whose filter has tags (lifecycle-configuration-examples.html).
    noncurrent = {"noncurrent_version_expiration": [{"noncurrent_days": 100}]}
    pairs = {
        "an empty rule-level prefix with no filter": (
            {"id": "uploads", "status": "Enabled", "prefix": "", "filter": [], **abort},
            {"ID": "uploads", "Status": "Enabled", "Prefix": "", "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}},
        ),
        "an and filter with an empty prefix and one tag": (
            {"id": "tagged", "status": "Enabled", "prefix": "", "filter": [{"and": [{"prefix": "", "tags": {"kind": "scratch"}}]}], **noncurrent},
            {
                "ID": "tagged",
                "Status": "Enabled",
                "Filter": {"And": {"Prefix": "", "Tags": [{"Key": "kind", "Value": "scratch"}]}},
                "NoncurrentVersionExpiration": {"NoncurrentDays": 100},
            },
        ),
    }
    for label, (planned, answered) in pairs.items():
        try:
            same = state_protection.normal_rules([planned], planned=True) == state_protection.normal_rules([answered], planned=False)
        except state_protection.Refused as refusal:
            same, label = False, f"{label} ({refusal})"
        expect(problems, same, f"the plan form and the S3 answer of {label} must normalize to the same rule")


def native_prefix_plans(problems: list[str]) -> None:
    """The plans that Terraform writes for the prefix change pass the shape check: a first apply (after_unknown has no ``rule`` key: all rule values are
    known), a retry after the policy was applied and a retry after both were. Values that are not known yet in another rule or attribute are still refused."""
    first = native_plan("enable")
    found = plan_shape_problems(first, PLAN_UPDATES, NATIVE_APPROVAL)
    expect(problems, found == [], f"the plan of a first prefix apply, as Terraform writes it, must pass: {found}")
    rules = native_change(first, state_migration.PREFIX_LIFECYCLE)["after"]["rule"]
    other = next(index for index, rule in enumerate(rules) if rule["id"] not in state_migration.PREFIX_RULES)
    unknown_rule = native_plan("enable")
    marks: list[dict[str, bool]] = [{} for _ in rules]
    marks[other] = {"status": True}
    native_change(unknown_rule, state_migration.PREFIX_LIFECYCLE)["after_unknown"] = {"rule": marks}
    text = "; ".join(plan_shape_problems(unknown_rule, PLAN_UPDATES, NATIVE_APPROVAL))
    expect(problems, "values not known yet" in text, f"a rule other than the state rules with values not known yet must be refused: {text!r}")
    unknown_attribute = native_plan("enable")
    native_change(unknown_attribute, state_migration.PREFIX_LIFECYCLE)["after_unknown"] = {"expected_bucket_owner": True}
    text = "; ".join(plan_shape_problems(unknown_attribute, PLAN_UPDATES, NATIVE_APPROVAL))
    expect(problems, "an attribute other than the rules is not known yet" in text, f"another attribute not known yet must be refused: {text!r}")
    policy, lifecycle = frozenset({state_migration.PREFIX_POLICY}), frozenset({state_migration.PREFIX_LIFECYCLE})
    partial = native_plan("policy_applied")
    found = plan_shape_problems(partial, PLAN_UPDATES, NATIVE_APPROVAL)
    expect(
        problems, found == [f"{state_migration.PREFIX_POLICY}: missing"], f"a retry after the policy update, with no live read, must still be refused: {found}"
    )
    found = plan_shape_problems(partial, PLAN_UPDATES, NATIVE_APPROVAL, policy)
    expect(problems, found == [], f"a retry after the policy update must pass when the policy is live: {found}")
    text = "; ".join(plan_shape_problems(partial, PLAN_UPDATES, NATIVE_APPROVAL, policy | lifecycle))
    expect(
        problems,
        "aws_s3_bucket_lifecycle_configuration.data: not in the plan as a no-op" in text,
        f"an update that the plan still holds cannot be declared live: {text!r}",
    )
    complete = native_plan("both_applied")
    found = plan_shape_problems(complete, PLAN_UPDATES, NATIVE_APPROVAL, policy | lifecycle)
    expect(problems, found == [], f"a retry after both updates must pass when both are live: {found}")
    found = plan_shape_problems(complete, PLAN_UPDATES, NATIVE_APPROVAL)
    expect(problems, len(found) == 2 and all(line.endswith(": missing") for line in found), f"no live read, no recovery: {found}")
    empty_policy = native_plan("policy_applied")
    native_change(empty_policy, state_migration.PREFIX_POLICY)["before"]["policy"] = "{}"
    native_change(empty_policy, state_migration.PREFIX_POLICY)["after"]["policy"] = "{}"
    text = "; ".join(plan_shape_problems(empty_policy, [state_migration.PREFIX_LIFECYCLE], NATIVE_APPROVAL))
    expect(problems, state_migration.PREFIX_POLICY in text, f"an unnamed protected policy held as no change must still be checked: {text!r}")
    empty_rules = native_plan("enable")
    unnamed = native_change(empty_rules, state_migration.PREFIX_LIFECYCLE)
    unnamed["actions"], unnamed["before"]["rule"], unnamed["after"]["rule"] = ["no-op"], [], []
    text = "; ".join(plan_shape_problems(empty_rules, [state_migration.PREFIX_POLICY], NATIVE_APPROVAL))
    expect(problems, state_migration.PREFIX_LIFECYCLE in text, f"an unnamed protected lifecycle held as no change must still be checked: {text!r}")
    widened = native_plan("both_applied")
    held = native_change(widened, state_migration.PREFIX_LIFECYCLE)["after"]["rule"]
    plans_rule = next(rule for rule in held if rule["id"] == state_migration.PREFIX_RULES[1])
    plans_rule["noncurrent_version_expiration"][0]["noncurrent_days"] = 90
    text = "; ".join(plan_shape_problems(widened, PLAN_UPDATES, NATIVE_APPROVAL, policy | lifecycle))
    expect(
        problems,
        f"state rule {state_migration.PREFIX_RULES[1]} differs from the rule of infra/main.tf" in text,
        f"a retry that holds a changed state rule as no change must be refused: {text!r}",
    )


STATEMENT_EDITS: dict[str, Any] = {
    "an allow for another principal": lambda found: found["ProjectUserReadsSavedPlans"].update(Principal="*"),
    "an allow of more actions": lambda found: found["ProjectUserUsesItsStateKeys"]["Action"].append("s3:DeleteObject"),
    "an allow of the iam state": lambda found: found["ProjectUserHoldsItsStateLocks"]["Resource"].append(
        "arn:aws:s3:::example-data-bucket/terraform_state/iam/x"
    ),
    "a deny that became an allow": lambda found: found["DenySavedPlanWritesExceptThePlanRole"].update(Effect="Allow"),
    "a deny with another exception": lambda found: found["DenyStatePrefixToEveryoneElse"]["Condition"]["ArnNotLike"]["aws:PrincipalArn"].append("*"),
    "a deny of another prefix": lambda found: found["DenyIamStateToProjectIdentities"].update(Resource=["arn:aws:s3:::example-data-bucket/other/*"]),
    "a field that is new": lambda found: found["DenySavedPlansToEveryoneElse"].update(NotPrincipal="*"),
}
RULE_EDITS: dict[str, Any] = {
    "another prefix": lambda rule: rule["filter"][0].update(prefix="raw/"),
    "another expiry": lambda rule: rule["noncurrent_version_expiration"][0].update(noncurrent_days=2),
    "an expiry of current objects": lambda rule: rule["expiration"][0].update(days=1),
    "a disabled rule": lambda rule: rule.update(status="Disabled"),
    "a transition": lambda rule: rule["transition"].append({"days": 1, "storage_class": "GLACIER"}),
}


def prefix_plan_content(problems: list[str]) -> None:
    """The state statements and rules that the prefix plan adds are compared whole with those of ``infra/main.tf``: Terraform's own plan passes and an edit of
    any of them, under the Sid or the rule ID that the plan may add, is refused."""
    for administrator, accepted in ((NATIVE_APPROVAL.administrator, True), (f"arn:aws:iam::{NATIVE_ACCOUNT}:role/another_admin", False), (None, False)):
        found = plan_shape_problems(native_plan("enable"), PLAN_UPDATES, NATIVE_APPROVAL._replace(administrator=administrator))
        expect(problems, (found == []) == accepted, f"the plan for the administrator {administrator} must {'pass' if accepted else 'be refused'}: {found}")
    for label, edit in STATEMENT_EDITS.items():
        plan = native_plan("enable")
        after = native_change(plan, state_migration.PREFIX_POLICY)["after"]
        document = json.loads(after["policy"])
        edit({statement["Sid"]: statement for statement in document["Statement"]})
        after["policy"] = json.dumps(document)
        found = plan_shape_problems(plan, PLAN_UPDATES, NATIVE_APPROVAL)
        # A second principal field is refused earlier, by the mapper that needs exactly one of the two.
        reason = "exactly one of Principal and NotPrincipal" if label == "a field that is new" else "bucket policy: state statements"
        expect(problems, reason in "; ".join(found), f"{label} must be refused: {found}")
    for label, edit in RULE_EDITS.items():
        for identifier in state_migration.PREFIX_RULES:
            plan = native_plan("enable")
            rules = native_change(plan, state_migration.PREFIX_LIFECYCLE)["after"]["rule"]
            edit(next(rule for rule in rules if rule["id"] == identifier))
            found = plan_shape_problems(plan, PLAN_UPDATES, NATIVE_APPROVAL)
            expect(problems, f"lifecycle: state rule {identifier}" in "; ".join(found), f"{identifier}: {label} must be refused: {found}")
    plan = native_plan("enable")
    change = native_change(plan, state_migration.PREFIX_LIFECYCLE)
    change["after_unknown"] = {"rule": [{"status": rule["id"] in state_migration.PREFIX_RULES} for rule in change["after"]["rule"]]}
    found = plan_shape_problems(plan, PLAN_UPDATES, NATIVE_APPROVAL)
    expect(problems, "has values not known yet" in "; ".join(found), f"a state rule that is not known yet must be refused: {found}")


def storage_shape_folder(scene: Scene, inputs: dict[str, str], problems: list[str]) -> Path:
    """Write the three-resource storage folder for the recovery cases and apply it once."""
    folder = scene.root / FOLDERS["storage"]
    write_storage_shape(folder, inputs)
    result = run_command("terraform", [f"-chdir={folder}", "apply", "-auto-approve", "-input=false"], timeout=STEP_SECONDS)
    expect(problems, result.returncode == 0, f"preparing the recovery folder failed: {result.stdout[-300:]}")
    return folder


def write_storage_shape(folder: Path, inputs: dict[str, str]) -> None:
    body = "\n".join(f'resource "terraform_data" "{name}" {{\n  input = "{value}"\n}}\n' for name, value in inputs.items())
    (folder / "main.tf").write_text(f'terraform {{\n  required_version = "~> 1.16.1"\n}}\n\n{STATE_VARIABLES}{body}', encoding="utf-8")


def save_storage_plan(scene: Scene, folder: Path, name: str) -> Path:
    path = scene.root / f"{name}.tfplan"
    result = run_command("terraform", [f"-chdir={folder}", "plan", "-input=false", "-no-color", "-out", str(path)], timeout=STEP_SECONDS)
    if result.returncode:
        raise RuntimeError(f"planning {name} failed: {result.stdout[-300:]}")
    return path


def approve_recovery(scene: Scene, plan: Path, *extra: str) -> tuple[int, str]:
    """``approve-plan`` as the prefix sheet runs it, in this process, against the stand-in bucket and with two stand-in resources."""
    arguments = ["--root", str(scene.root), "approve-plan", "--stack", "storage", "--plan", str(plan)]
    arguments += ["--update", "terraform_data.r0", "--update", "terraform_data.r1", *extra]
    names = {name: value for name, value in scene.environment().items() if name.startswith("AWS_")}
    buffer = io.StringIO()
    with mock.patch.dict(os.environ, names), contextlib.redirect_stdout(buffer), contextlib.redirect_stderr(buffer):
        try:
            code = state_migration.run(arguments)
        except SystemExit as stop:
            code = int(stop.code or 0)
    return code, buffer.getvalue()


@contextlib.contextmanager
def stand_in_updates() -> Iterator[None]:
    """Let the two stand-in resources of the recovery folder take the place of the policy and the lifecycle configuration: the same shape check and the same
    live read of the real update."""
    original = (dict(state_migration.DELTAS), dict(state_migration.LIVE_PARTS))
    state_migration.DELTAS.update({"terraform_data.r0": lambda *_: None, "terraform_data.r1": lambda *_: None})
    state_migration.LIVE_PARTS.update(
        {"terraform_data.r0": original[1][state_migration.PREFIX_POLICY], "terraform_data.r1": original[1][state_migration.PREFIX_LIFECYCLE]}
    )
    try:
        yield
    finally:
        state_migration.DELTAS.clear()
        state_migration.DELTAS.update(original[0])
        state_migration.LIVE_PARTS.clear()
        state_migration.LIVE_PARTS.update(original[1])


def approve_plan_recovery(template: Path, work: Path, problems: list[str]) -> None:
    """A pending record after a partial apply: the next plan holds only the remaining update. It passes only when the live bucket shows the update that the
    plan no longer holds, and only for the administrator of the pending record. Nothing left to apply passes too (the sheet then reads the bucket back)."""
    scene = fresh(template, work, "approve_recovery")
    admin = ["--state-admin", RECOVERY_ADMIN]
    with stand_in_updates(), StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect(record=False)
        folder = storage_shape_folder(scene, {"r0": "value0", "r1": "value1", "r2": "value2"}, problems)
        write_storage_shape(folder, {"r0": "value0", "r1": "b", "r2": "value2"})
        one_left = save_storage_plan(scene, folder, "one_left")
        code, output = approve_recovery(scene, one_left)
        expect(
            problems,
            code == 1 and "terraform_data.r0: missing" in output,
            f"without the recovery option the partial plan is refused as before: {code}: {output}",
        )
        code, output = approve_recovery(scene, one_left, *admin)
        expect(problems, code == 1 and "pending state protection record" in output, f"no record, no recovery: exit {code}: {output}")
        scene.approve_state_admin(RECOVERY_ADMIN, status=VERIFIED)
        code, output = approve_recovery(scene, one_left, *admin)
        expect(problems, code == 1 and "pending state protection record" in output, f"a verified record needs no recovery: exit {code}: {output}")
        scene.approve_state_admin("role/another_admin", status=PENDING)
        code, output = approve_recovery(scene, one_left, *admin)
        expect(
            problems,
            code == 1 and "pending state protection record" in output,
            f"the record of another administrator gives no recovery: exit {code}: {output}",
        )
        scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
        code, output = approve_recovery(scene, one_left, *admin)
        digest = hashlib.sha256(one_left.read_bytes()).hexdigest()
        expect(
            problems,
            code == 0 and "plan changes: 1\n" in output and f"plan sha256: {digest}\n" in output and "1 already live" in output,
            f"the plan of the remaining update must pass with its digest when the live bucket holds the other: exit {code}: {output}",
        )
        policy = bucket.policy
        bucket.policy = None
        code, output = approve_recovery(scene, one_left, *admin)
        expect(
            problems,
            code == 1 and "terraform_data.r0" in output and "does not show it" in output and "plan sha256" not in output,
            f"an update that is not live must not be skipped: exit {code}: {output}",
        )
        bucket.policy = policy
        write_storage_shape(folder, {"r0": "value0", "r1": "b"})
        wrong = save_storage_plan(scene, folder, "wrong_rest")
        code, output = approve_recovery(scene, wrong, *admin)
        expect(problems, code == 1 and "terraform_data.r2: delete" in output, f"the remaining changes are checked as before: exit {code}: {output}")
        write_storage_shape(folder, {"r0": "a", "r1": "value1", "r2": "value2"})
        other_left = save_storage_plan(scene, folder, "other_left")
        bucket.lifecycle = ["abort_incomplete_uploads"]
        code, output = approve_recovery(scene, other_left, *admin)
        expect(
            problems,
            code == 1 and "terraform_data.r1" in output and "does not show it" in output,
            f"a lifecycle update that is not live must not be skipped: exit {code}: {output}",
        )
        scene.protect(record=False)
        code, output = approve_recovery(scene, other_left, *admin)
        expect(problems, code == 0 and "plan changes: 1\n" in output, f"the policy update left, with the lifecycle rule live, must pass: exit {code}: {output}")
        write_storage_shape(folder, {"r0": "value0", "r1": "value1", "r2": "value2"})
        result = run_command("terraform", [f"-chdir={folder}", "apply", "-auto-approve", "-input=false"], timeout=STEP_SECONDS)
        expect(problems, result.returncode == 0, f"resetting the recovery folder failed: {result.stdout[-300:]}")
        nothing_left = save_storage_plan(scene, folder, "nothing_left")
        code, output = approve_recovery(scene, nothing_left, *admin)
        expect(problems, code == 0 and "plan changes: 0\n" in output, f"a plan with nothing left passes while both parts are live: exit {code}: {output}")
        bucket.lifecycle = ["abort_incomplete_uploads"]
        code, output = approve_recovery(scene, nothing_left, *admin)
        expect(problems, code == 1 and "does not show it" in output, f"a plan with nothing left must not pass without the live parts: exit {code}: {output}")


def first_prefix_apply_needs_no_record(template: Path, work: Path, problems: list[str]) -> None:
    """The first prefix apply has no pending record: the sheet passes the administrator and the plan holds both updates, so the plan is approved with no
    record and no live read. A plan that omits an update still needs the pending record of that administrator."""
    scene = fresh(template, work, "first_apply")
    admin = ["--state-admin", RECOVERY_ADMIN]
    with stand_in_updates(), StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        folder = storage_shape_folder(scene, {"r0": "value0", "r1": "value1", "r2": "value2"}, problems)
        write_storage_shape(folder, {"r0": "a", "r1": "b", "r2": "value2"})
        both = save_storage_plan(scene, folder, "both_left")
        write_storage_shape(folder, {"r0": "value0", "r1": "b", "r2": "value2"})
        one = save_storage_plan(scene, folder, "one_left")
        digest = hashlib.sha256(both.read_bytes()).hexdigest()
        expected = f"plan changes: 2\nplan sha256: {digest}\n"
        for record, label in ((None, "no record"), (VERIFIED, "a verified record")):
            if record is not None:
                scene.approve_state_admin(RECOVERY_ADMIN, status=record)
            code, output = approve_recovery(scene, both, *admin)
            expect(
                problems,
                code == 0 and "0 already live" in output and output.endswith(expected),
                f"the first apply, whose plan holds both updates, must pass with {label}: exit {code}: {output}",
            )
        code, output = approve_recovery(scene, one, *admin)
        expect(
            problems,
            code == 1 and "pending state protection record" in output,
            f"a plan that omits an update must still need the pending record: exit {code}: {output}",
        )


def retry_checks_the_live_protection(template: Path, work: Path, problems: list[str]) -> None:
    """A retry that omits an update, and the read-back that marks the record verified, accept only a live bucket that passes the detailed checks of the
    sheet's final check: a deny aimed at another prefix, a rule that expires current state and another rule that does so are all refused."""
    scene = fresh(template, work, "retry_live")
    admin = ["--state-admin", RECOVERY_ADMIN]
    record = scene.root / STATE_PROTECTION_RECORD
    with stand_in_updates(), StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        folder = storage_shape_folder(scene, {"r0": "value0", "r1": "value1", "r2": "value2"}, problems)
        write_storage_shape(folder, {"r0": "value0", "r1": "b", "r2": "value2"})
        policy_left = save_storage_plan(scene, folder, "policy_omitted")
        write_storage_shape(folder, {"r0": "value0", "r1": "value1", "r2": "value2"})
        nothing_left = save_storage_plan(scene, folder, "nothing_left")
        scene.protect()
        scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
        code, output = approve_recovery(scene, nothing_left, *admin)
        expect(problems, code == 0 and "plan changes: 0\n" in output, f"a bucket with the whole protection must pass: exit {code}: {output}")
        code, output = scene.protection("verify", "--state-admin", RECOVERY_ADMIN)
        expect(problems, code == 0 and json.loads(record.read_text())["status"] == VERIFIED, f"the read-back of a valid bucket must verify: {code}: {output}")
        for label, plan, damage in (
            ("a deny aimed at another prefix", policy_left, POLICY_MUTATIONS["deny_prefix"]),
            ("an allow that is not plain", policy_left, POLICY_MUTATIONS["allow_effect"]),
            ("an unconditional deny that reaches the state key", policy_left, POLICY_MUTATIONS["other_deny"]),
            (
                "a state rule that expires the current state",
                nothing_left,
                lambda scene: setattr(scene.bucket, "lifecycle", [SAVED_PLANS_RULE, *LIFECYCLE_MUTATIONS["lifecycle_current"]]),
            ),
            (
                "another rule that expires every object",
                nothing_left,
                lambda scene: setattr(scene.bucket, "lifecycle", [SAVED_PLANS_RULE, *LIFECYCLE_MUTATIONS["lifecycle_other"]]),
            ),
        ):
            scene.protect()
            damage(scene)
            scene.approve_state_admin(RECOVERY_ADMIN, status=PENDING)
            code, output = approve_recovery(scene, plan, *admin)
            expect(
                problems,
                code == 1 and "does not show it" in output and "plan sha256" not in output,
                f"a retry must not be approved with {label}: exit {code}: {output}",
            )
            code, output = scene.protection("verify", "--state-admin", RECOVERY_ADMIN)
            expect(
                problems,
                code == 2 and json.loads(record.read_text())["status"] == PENDING,
                f"the read-back must not verify a bucket with {label}: exit {code}: {output}",
            )


def switched_resume_needs_the_saved_list(template: Path, work: Path, problems: list[str]) -> None:
    """After the switch the plan before is not generated again: with the saved list missing, the plan step and both move sheets stop, the record stays
    ``switched`` and no second copy is made."""
    for sheet, stack, arguments, answers in (
        ("state_migration.sh", "jobs", ["jobs"], "migrate\n"),
        ("state_migration.sh", "iam", ["iam"], "migrate\n"),
    ):
        label = f"{sheet} {stack} with the saved list missing"
        scene = fresh(template, work, f"missing_list_{stack}")
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene.bucket = bucket
            scene.protect()
            for command, extra in (("plan", ["--phase", "before"]), ("migrate", [])):
                code, output = scene.run(command, stack, *extra)
                expect(problems, code == 0, f"{label}: {command}: exit {code}: {output}")
            (scene.root / RECORD_FOLDER / f"{stack}_before.changes.txt").unlink()
            state_puts = len([seen for seen in bucket.requests("PUT") if seen.key == scene.key(stack)])
            code, output = scene.run("plan", stack, "--phase", "before")
            expect(problems, code == 1 and "saved list from before the move is missing" in output, f"{label}: the plan step must stop: exit {code}: {output}")
            code, output = run_move_sheet(scene, sheet, arguments, answers)
            expect(
                problems,
                code != 0 and "saved list from before the move is missing" in output and "plans: equal" not in output,
                f"{label}: the sheet must stop at the plan before: exit {code}: {output}",
            )
            expect(problems, json.loads(scene.record(stack).read_text())["stage"] == "switched", f"{label}: the record must stay switched")
            expect(
                problems,
                len([seen for seen in bucket.requests("PUT") if seen.key == scene.key(stack)]) == state_puts,
                f"{label}: the state was copied again",
            )


def run_move_sheet(scene: Scene, sheet: str, arguments: list[str], answers: str) -> tuple[int, str]:
    """One move sheet as delivered, in the scratch root, with the state tool of this checkout behind it and the typed answers on its input."""
    (scene.root / "scripts/infrastructure/owner").mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "scripts/infrastructure/owner" / sheet, scene.root / "scripts/infrastructure/owner" / sheet)
    shim = scene.root / ".venv/bin/python"
    shim.parent.mkdir(parents=True, exist_ok=True)
    shim.write_text(SHEET_PYTHON, encoding="utf-8")
    shim.chmod(0o755)
    if not (scene.root / ".git").exists():
        run_command("git", ["init", "-q"], cwd=scene.root, timeout=STEP_SECONDS)
    (scene.root / "answers.txt").write_text(answers, encoding="utf-8")
    environment = {**scene.environment(), "REPO_ROOT": str(ROOT), "SCENE_ROOT": str(scene.root), "REAL_PYTHON": sys.executable, "SHEET": sheet}
    environment["SHEET_ARGUMENTS"] = " ".join(arguments)
    result = run_command(
        "bash",
        ["-c", 'bash "scripts/infrastructure/owner/$SHEET" $SHEET_ARGUMENTS < answers.txt'],
        cwd=scene.root,
        env=environment,
        timeout=STEP_SECONDS * 4,
        own_session=True,
    )
    return result.returncode, result.stdout + result.stderr


def resumed_move_sheets(template: Path, work: Path, problems: list[str]) -> None:
    """A stop after the switch and before the plan after: the project profile sheet and the iam sheet start again, resume at the plan after without any
    copy, and only the verification marks the stack done. A second run of a finished stack is still refused at the first step."""
    for sheet, stack, arguments, answers in (
        ("state_migration.sh", "jobs", ["jobs"], "migrate\n"),
        ("state_migration.sh", "iam", ["iam"], "migrate\n"),
    ):
        label = f"{sheet} {stack} after a stop at the switch"
        scene = fresh(template, work, f"sheet_{stack}")
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene.bucket = bucket
            scene.protect()
            for command, extra in (("plan", ["--phase", "before"]), ("migrate", [])):
                code, output = scene.run(command, stack, *extra)
                expect(problems, code == 0, f"{label}: {command}: exit {code}: {output}")
            expect(problems, json.loads(scene.record(stack).read_text())["stage"] == "switched", f"{label}: the move was not recorded as switched only")
            state_puts = len([seen for seen in bucket.requests("PUT") if seen.key == scene.key(stack)])
            code, output = run_move_sheet(scene, sheet, arguments, answers)
            expect(problems, code == 0 and "check: resume" in output, f"{label}: the sheet must resume at its first step: exit {code}: {output}")
            expect(
                problems,
                "plan after: no change" in output and "verify: equal" in output,
                f"{label}: the sheet did not reach the plan after and the verification: {output}",
            )
            expect(
                problems,
                len([seen for seen in bucket.requests("PUT") if seen.key == scene.key(stack)]) == state_puts,
                f"{label}: the resumed sheet copied the state again",
            )
            expect(problems, json.loads(scene.record(stack).read_text())["stage"] == "done", f"{label}: the verification did not record done")
            code, output = run_move_sheet(scene, sheet, arguments, answers)
            expect(
                problems,
                code != 0 and "backend already switched" in output,
                f"{label}: a finished stack must be refused at the first step: exit {code}: {output}",
            )


def failed_restore(template: Path, work: Path, problems: list[str]) -> None:
    """A failed read through the backend whose restore also fails ends with its own exit code and message, never the line that says the stack is back. The
    shims change only the local reads in the stack folder, so the admission read-back of the local state before the copy still works."""
    stack = "jobs"
    scene = fresh(template, work, "restore_fails")
    stack_folder = scene.root.resolve() / FOLDERS[stack]
    shim = scene.root / "shim"
    shim.mkdir()
    program = shim / "terraform"
    program.write_text(
        '#!/bin/bash\ncase "$1" in -chdir=*) folder="${1#-chdir=}" ;; esac\n'
        f'if [[ " $* " == *" state pull "* && "$folder" == "{stack_folder}" ]]'
        ' && ! grep -q \'"type": "s3"\' "$folder/.terraform/terraform.tfstate" 2>/dev/null; then\n'
        "  exit 1\nfi\n"
        f'exec "{shutil.which("terraform")}" "$@"\n',
        encoding="utf-8",
    )
    program.chmod(0o755)
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        scene.run("plan", stack, "--phase", "before")
        bucket.faults.corrupt_get_after = {scene.key(stack): 1}
        code, output = scene.run("migrate", stack, environment={"PATH": f"{shim}:{os.environ['PATH']}"})
        expect(problems, code == 3 and "restore failed" in output, f"a failed restore must exit with its own code 3: exit {code}: {output}")
        expect(
            problems,
            "NOT back on its local state" in output and "; the stack is back on its local state" not in output,
            f"a failed restore must not claim recovery: {output}",
        )
        expect(problems, "backend: restored" not in output and "migration: done" not in output, f"a failed restore printed a success line: {output}")
    # The local read after the restore returns changed resource values with the same serial, lineage and counts: that is not the original state.
    scene = fresh(template, work, "restore_reads_another_document")
    stack_folder = scene.root.resolve() / FOLDERS[stack]
    shim = scene.root / "shim"
    shim.mkdir()
    flag = scene.root / "changed_read"
    program = shim / "terraform"
    program.write_text(
        '#!/bin/bash\ncase "$1" in -chdir=*) folder="${1#-chdir=}" ;; esac\n'
        f'if [[ " $* " == *" state pull "* && "$folder" == "{stack_folder}" ]]'
        ' && ! grep -q \'"type": "s3"\' "$folder/.terraform/terraform.tfstate" 2>/dev/null; then\n'
        f'  out=$("{shutil.which("terraform")}" "$@") || exit $?\n'
        '  changed="${out//\\"value\\": \\"value0\\"/\\"value\\": \\"xxxxx0\\"}"\n'
        f'  [[ "$changed" != "$out" ]] && touch "{flag}"\n'
        "  printf '%s\\n' \"$changed\"\n  exit 0\nfi\n"
        f'exec "{shutil.which("terraform")}" "$@"\n',
        encoding="utf-8",
    )
    program.chmod(0o755)
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene.bucket = bucket
        scene.protect()
        scene.run("plan", stack, "--phase", "before")
        bucket.faults.corrupt_get_after = {scene.key(stack): 1}
        code, output = scene.run("migrate", stack, environment={"PATH": f"{shim}:{os.environ['PATH']}"})
        expect(problems, flag.is_file(), "the shim did not change the local read after the restore")
        expect(
            problems,
            code == 3 and "restore failed" in output and "backend: restored" not in output,
            f"a local read after the restore that is another document must not count as restored: exit {code}: {output}",
        )


def record_folder_files(scene: Scene) -> dict[str, bytes | None]:
    """Every entry of the record folder with its bytes (None for a folder), so a refused step can be shown to have written nothing there."""
    folder = scene.root / RECORD_FOLDER
    return {path.name: path.read_bytes() if path.is_file() else None for path in sorted(folder.iterdir())} if folder.is_dir() else {}


def write_rules_first(template: Path, work: Path, problems: list[str]) -> None:
    """Every rule that a later step applies to what a step writes is applied before the step's first write. A local state whose migration record the record
    reader would refuse (an empty lineage, a negative, fractional, Boolean or string serial, a lineage that is not text) is refused by name by check, the plan
    before and migrate, with nothing written: no backup, record, change list, remote key or backend.tf. A folder where the record, the record's temporary
    name, the backup, the saved plan file, a change list, backend.tf or Terraform's cached backend settings belong is refused by name, without a traceback,
    by check, the plans, migrate and the backend step that reach it, before any of them writes. Each variant has a scene of its own, and once its cause is
    fixed the stack migrates."""
    stack = "platform"

    def dumped(value: object) -> bytes:
        return (json.dumps(value, indent=2) + "\n").encode()

    def serial_of(document: dict[str, Any], value: object) -> bytes:
        return dumped({**document, "serial": value})

    local_variants: dict[str, Any] = {
        "an empty lineage": lambda document: dumped({**document, "lineage": ""}),
        "a negative serial": lambda document: serial_of(document, -1),
        "a fractional serial": lambda document: serial_of(document, float(document["serial"])),
        "a Boolean serial": lambda document: serial_of(document, True),
        "a string serial": lambda document: serial_of(document, str(document["serial"])),
        "a lineage that is not text": lambda document: dumped({**document, "lineage": 7}),
    }
    every_step: tuple[tuple[str, list[str]], ...] = (("backend", []), ("check", []), ("plan", ["--phase", "before"]), ("migrate", []))
    folder_variants: dict[str, tuple[Any, tuple[tuple[str, list[str]], ...], str]] = {
        "the record": (lambda scene: scene.record(stack), every_step, "record:"),
        "the record's temporary name": (lambda scene: scene.root / RECORD_FOLDER / f".{stack}.json.writing", (("migrate", []),), "record folder:"),
        "the backup": (lambda scene: scene.root / RECORD_FOLDER / f"{stack}.local_state.json", (("migrate", []),), "record folder:"),
        "the backup's temporary name": (lambda scene: scene.root / RECORD_FOLDER / f".{stack}.local_state.json.writing", (("migrate", []),), "record folder:"),
        "the saved plan file": (lambda scene: scene.root / RECORD_FOLDER / f"{stack}_before.tfplan", (("plan", ["--phase", "before"]),), "record folder:"),
        "the change list": (lambda scene: scene.root / RECORD_FOLDER / f"{stack}_after.changes.txt", (("plan", ["--phase", "after"]),), "record folder:"),
        "backend.tf": (lambda scene: scene.root / FOLDERS[stack] / "backend.tf", (("backend", []), ("migrate", [])), "backend:"),
        "the cached backend settings": (lambda scene: scene.root / FOLDERS[stack] / ".terraform" / "terraform.tfstate", every_step, "local state:"),
    }
    variants = [("local", label) for label in local_variants] + [("folder", label) for label in folder_variants]
    for index, (kind, label) in enumerate(variants):
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene = fresh(template, work, f"write_rules_first_{index}")
            scene.bucket = bucket
            scene.protect()
            local = scene.state_file(stack)
            original = local.read_bytes()
            code, output = scene.run("plan", stack, "--phase", "before")
            expect(problems, code == 0, f"write rules first: plan before with the true state: exit {code}: {output}")
            if kind == "local":
                local.write_bytes(local_variants[label](json.loads(original)))
                steps: tuple[tuple[str, list[str]], ...] = (("check", []), ("plan", ["--phase", "before"]), ("migrate", []))
                status, cause = "local state:", local
                name = f"a local state with {label}"
            else:
                place, steps, status = folder_variants[label]
                cause = place(scene)
                cause.mkdir(parents=True)
                name = f"a folder at {label}"
            payload = local.read_bytes()
            listed = record_folder_files(scene)
            for command, extra in steps:
                code, output = scene.run(command, stack, *extra)
                expect(
                    problems,
                    code == 1 and status in output and "Traceback" not in output and "copy: done" not in output,
                    f"{name}: {command} {extra} must refuse it by name before any write: exit {code}: {output}",
                )
                expect(problems, record_folder_files(scene) == listed, f"{name}: {command} {extra} wrote into the record folder")
                expect(problems, not bucket.requests("PUT") and not state_objects_of(bucket), f"{name}: {command} {extra} wrote to the bucket")
                expect(problems, local.read_bytes() == payload, f"{name}: {command} {extra} changed the local state")
                if label != "backend.tf":
                    expect(problems, not (scene.root / FOLDERS[stack] / "backend.tf").exists(), f"{name}: {command} {extra} wrote backend.tf")
            if kind == "local":
                local.write_bytes(original)
            else:
                cause.rmdir()
            code, output = scene.run("migrate", stack)
            expect(problems, code == 0 and "migration: done" in output, f"{name}: migrate once the cause is fixed: exit {code}: {output}")


def exact_restores(template: Path, work: Path, problems: list[str]) -> None:
    """Every restore puts back the exact bytes, or the exact absence, that the step found before it wrote. A backend step refused on a migrated stack (the
    remote object missing) keeps a backend.tf of the earlier generator with CRLF line endings and the cache of a real init byte for byte; an ordinary pull
    reads the state once the object is back. A failed switch of a first migrate keeps an accepted earlier backend.tf with CRLF line endings, or keeps
    backend.tf absent, byte for byte, with the local state and the cache as found and an ordinary pull answering as it did before the step."""
    stack = "alerts"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "exact_restore_backend")
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, stack, problems)
        code, output = init_earlier(scene, stack)
        expect(problems, code == 0, f"exact restores: the init on the earlier file: {output[-300:]}")
        backend = scene.root / FOLDERS[stack] / "backend.tf"
        backend.write_bytes(backend.read_bytes().replace(b"\n", b"\r\n"))
        found = as_found(scene, stack)
        state = bucket.objects.pop(scene.key(stack))
        code, output = scene.run("backend", stack)
        expect(
            problems, code == 1 and "remote state object is missing" in output, f"exact restores: the backend step with no remote object: exit {code}: {output}"
        )
        expect(
            problems,
            as_found(scene, stack) == found,
            "exact restores: the refused backend step did not put back the CRLF backend.tf and the cache byte for byte",
        )
        bucket.objects[scene.key(stack)] = state
        pulled_code, pulled = ordinary_pull(scene, stack)
        expect(
            problems,
            pulled_code == 0 and state_migration.same_state(state, pulled),
            f"exact restores: an ordinary pull after the refused backend step: exit {pulled_code}",
        )
    for label, earlier in (("an earlier backend.tf with CRLF line endings", True), ("no backend.tf", False)):
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene = fresh(template, work, f"exact_restore_switch_{'earlier' if earlier else 'absent'}")
            scene.bucket = bucket
            scene.protect()
            code, output = scene.run("plan", stack, "--phase", "before")
            expect(problems, code == 0, f"exact restores: plan before: exit {code}: {output}")
            backend = scene.root / FOLDERS[stack] / "backend.tf"
            if earlier:
                backend.write_bytes(earlier_backend_text(stack).replace("\n", "\r\n").encode())
            local = scene.state_file(stack).read_bytes()
            found = as_found(scene, stack)
            pull_before = ordinary_pull(scene, stack)[0]
            bucket.faults.corrupt_get_after = {scene.key(stack): 1}
            code, output = scene.run("migrate", stack)
            expect(
                problems,
                code == 1 and "backend: restored" in output and "the stack is back on its local state" in output,
                f"exact restores: a failed switch with {label}: exit {code}: {output}",
            )
            expect(
                problems,
                as_found(scene, stack) == found,
                f"exact restores: a failed switch with {label} did not put backend.tf and the cache back byte for byte",
            )
            expect(problems, scene.state_file(stack).read_bytes() == local, f"exact restores: a failed switch with {label} changed the local state")
            expect(
                problems,
                ordinary_pull(scene, stack)[0] == pull_before,
                f"exact restores: an ordinary pull after a failed switch with {label} answers otherwise",
            )


INPUT_SECONDS = 20
INPUT_KINDS = ("a named pipe", "a socket", "a folder", "a link to a named pipe")


def plant(path: Path, kind: str) -> None:
    """Put an entry of ``kind`` at ``path``, which holds nothing: a named pipe with no writer, a socket, a folder or a link to a named pipe beside it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if kind == "a named pipe":
        os.mkfifo(path, 0o600)
    elif kind == "a socket":
        # A socket path holds at most 104 characters on macOS: bind the bare name from inside its folder.
        with contextlib.chdir(path.parent), socket.socket(socket.AF_UNIX) as server:
            server.bind(path.name)
    elif kind == "a folder":
        path.mkdir()
    else:
        pipe = path.with_name(f"{path.name}.pipe")
        os.mkfifo(pipe, 0o600)
        path.symlink_to(pipe.name)


def unplant(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        path.rmdir()
        return
    path.unlink()
    path.with_name(f"{path.name}.pipe").unlink(missing_ok=True)


def input_kinds(template: Path, work: Path, problems: list[str]) -> None:
    """Every path a step reads holds a named pipe with no writer, a socket, a folder or a link to a named pipe: each step that reads it refuses it by name,
    without blocking and without a traceback, before any write (no PUT, the record folder, the local state and backend.tf as found). The reads are the
    record, Terraform's cached backend settings, the selected workspace, the local state, the change lists, backend.tf and the saved plan of approve-plan."""
    stack = "platform"

    def places(scene: Scene) -> dict[str, tuple[Path, str]]:
        folder, records = scene.root / FOLDERS[stack], scene.root / RECORD_FOLDER
        return {
            "the record": (scene.record(stack), "record"),
            "the cached backend settings": (folder / ".terraform" / "terraform.tfstate", ".terraform/terraform.tfstate"),
            "the selected workspace": (folder / ".terraform" / "environment", ".terraform/environment"),
            "the local state": (scene.state_file(stack), "local state: terraform.tfstate"),
            "the change list before": (records / f"{stack}_before.changes.txt", "changes.txt"),
            "the change list after": (records / f"{stack}_after.changes.txt", "changes.txt"),
            "backend.tf": (folder / "backend.tf", "backend.tf"),
            "the saved plan": (scene.root / "saved.tfplan", "plan shape: the plan is not a readable file"),
        }

    local_reads = ["the record", "the cached backend settings", "the selected workspace", "the local state"]
    fresh_steps: tuple[tuple[tuple[str, ...], list[str]], ...] = (
        (("backend",), ["the record", "the cached backend settings", "backend.tf"]),
        (("check",), local_reads),
        (("plan", "--phase", "before"), local_reads),
        (("plan", "--phase", "after"), ["the record"]),
        (("migrate",), [*local_reads, "the change list before", "backend.tf"]),
        (("approve-plan", "--plan", "SAVED", "--update", PLAN_UPDATES[0]), ["the saved plan"]),
    )
    moved_steps: tuple[tuple[tuple[str, ...], list[str]], ...] = (
        (("plan", "--phase", "before"), ["the change list before"]),
        (("verify",), ["the change list before", "the change list after"]),
    )
    for moved, steps in ((False, fresh_steps), (True, moved_steps)):
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene = fresh(template, work, f"input_kinds_{'moved' if moved else 'fresh'}")
            scene.bucket = bucket
            scene.protect()
            code, output = scene.run("plan", stack, "--phase", "before")
            expect(problems, code == 0, f"input kinds: plan before: exit {code}: {output}")
            if moved:
                code, output = scene.run("migrate", stack)
                expect(problems, code == 0 and "migration: done" in output, f"input kinds: migrate: exit {code}: {output}")
            puts = len(bucket.requests("PUT"))
            local = scene.state_file(stack)
            for (command, *extra), reads in steps:
                arguments = [str(scene.root / "saved.tfplan") if item == "SAVED" else item for item in extra]
                for label in reads:
                    path, name = places(scene)[label]
                    made = not path.parent.exists()
                    held = path.read_bytes() if path.is_file() else None
                    path.unlink(missing_ok=True)
                    for kind in INPUT_KINDS:
                        plant(path, kind)
                        listed = record_folder_files(scene)
                        payload = local.read_bytes() if label != "the local state" else None
                        backend = as_found(scene, stack)[0]
                        try:
                            code, output = scene.run(command, stack, *arguments, seconds=INPUT_SECONDS)
                        except TimeoutExpired:
                            code, output = -1, f"blocked for {INPUT_SECONDS} seconds"
                        written = record_folder_files(scene) != listed
                        unplant(path)
                        case = f"input kinds: {kind} at {label}, {command} {' '.join(extra)}"
                        expect(
                            problems,
                            code == 1 and name in output and "Traceback" not in output and "copy: done" not in output,
                            f"{case} must be refused by name without blocking: exit {code}: {output[-300:]}",
                        )
                        expect(problems, len(bucket.requests("PUT")) == puts, f"{case} wrote to the bucket")
                        expect(problems, not written, f"{case} wrote into the record folder")
                        expect(problems, payload is None or local.read_bytes() == payload, f"{case} changed the local state")
                        expect(problems, label == "backend.tf" or as_found(scene, stack)[0] == backend, f"{case} changed backend.tf")
                    if held is not None:
                        path.write_bytes(held)
                    if made:
                        path.parent.rmdir()


def unused_paths_ignored(template: Path, work: Path, problems: list[str]) -> None:
    """A step judges only the paths it reads or writes. A folder at every temporary or saved-plan path that a step does not use leaves the step as it was:
    the plan before (fresh and kept after the copy), check, migrate, the plan after, verify and the backend step all pass with folders at the paths that
    they never touch (``.<stack>_<phase>.tfplan.writing`` is used by no step: Terraform writes the saved plan itself)."""
    stack = "services"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "unused_paths_ignored")
        scene.bucket = bucket
        scene.protect()
        records = scene.root / RECORD_FOLDER
        paths = {
            "saved plan before": records / f"{stack}_before.tfplan",
            "saved plan after": records / f"{stack}_after.tfplan",
            "saved plan before temporary": records / f".{stack}_before.tfplan.writing",
            "saved plan after temporary": records / f".{stack}_after.tfplan.writing",
            "change list before temporary": records / f".{stack}_before.changes.txt.writing",
            "change list after temporary": records / f".{stack}_after.changes.txt.writing",
            "record temporary": records / f".{stack}.json.writing",
            "backup temporary": records / f".{stack}.local_state.json.writing",
        }
        steps: tuple[tuple[str, tuple[str, ...], set[str], str], ...] = (
            ("plan before", ("plan", "--phase", "before"), {"saved plan before", "change list before temporary"}, "plan before:"),
            ("check", ("check",), set(), "check: ok"),
            ("migrate", ("migrate",), {"record temporary", "backup temporary"}, "migration: done"),
            ("plan before after the copy", ("plan", "--phase", "before"), set(), "plan before: kept"),
            ("plan after", ("plan", "--phase", "after"), {"saved plan after", "change list after temporary"}, "plan after:"),
            ("verify", ("verify",), {"record temporary"}, "plans: equal"),
            ("backend", ("backend",), set(), "backend: verified"),
        )
        for label, (command, *extra), used, success in steps:
            unused = [path for name, path in paths.items() if name not in used]
            for path in unused:
                path.mkdir(parents=True)
            code, output = scene.run(command, stack, *extra)
            expect(
                problems,
                code == 0 and success in output,
                f"unused paths: {label} with folders at the paths it does not use must pass: exit {code}: {output[-300:]}",
            )
            for path in unused:
                expect(problems, path.is_dir(), f"unused paths: {label} changed the folder at {path.name}")
                path.rmdir()


def parents_links_and_line_ends(template: Path, work: Path, problems: list[str]) -> None:
    """A regular file where the ``.terraform`` folder belongs, a backend.tf that is a symbolic link, a backend.tf with CR-only line endings (Terraform
    itself refuses them, CRLF it reads), a link at the backend settings Terraform cached and a link at the record's temporary name (migrate writes both in
    place) are each refused by name before any write: no PUT, no record, the link and the file it names as found. Once fixed, the stack migrates."""
    stack = "jobs"
    folder_of = FOLDERS[stack]
    # Terraform refuses a backend block with CR-only line endings and reads it with CRLF. (On the generated text, whose first line is a comment, CR-only
    # text is one comment line, so it holds no backend block at all.)
    pins = work / "line_ends"
    block = 'terraform {\n  backend "s3" {\n    use_lockfile = true\n  }\n}\n'
    for name, ending in (("cr", "\r"), ("crlf", "\r\n")):
        (pins / name).mkdir(parents=True, exist_ok=True)
        (pins / name / "backend.tf").write_bytes(block.replace("\n", ending).encode())
        result = run_command("terraform", [f"-chdir={pins / name}", "fmt", "-check", "-no-color"], timeout=STEP_SECONDS)
        expect(problems, (result.returncode != 0) == (name == "cr"), f"line ends: Terraform fmt on {name} line endings: exit {result.returncode}")
    variants = ("a file at .terraform", "a linked backend.tf", "a CR-only backend.tf", "a linked cache", "a linked record temporary")
    for index, label in enumerate(variants):
        with StateBucket(KEYS, IDENTITIES) as bucket:
            scene = fresh(template, work, f"parents_links_{index}")
            scene.bucket = bucket
            scene.protect()
            folder = scene.root / folder_of
            code, output = scene.run("plan", stack, "--phase", "before")
            expect(problems, code == 0, f"{label}: plan before: exit {code}: {output}")
            backend, source, cache = folder / "backend.tf", folder / "backend_source.txt", folder / ".terraform"
            marker, temporary = cache / "terraform.tfstate", scene.root / RECORD_FOLDER / f".{stack}.json.writing"
            steps: tuple[str, ...]
            if label == "a linked cache":
                cache.mkdir(exist_ok=True)
                source.write_bytes(marker.read_bytes() if marker.is_file() else b'{"version": 3}\n')
                marker.unlink(missing_ok=True)
                marker.symlink_to(source)
                steps, token = ("migrate",), ".terraform/terraform.tfstate"
            elif label == "a linked record temporary":
                source.write_bytes(b"not the record\n")
                temporary.symlink_to(source)
                steps, token = ("migrate",), temporary.name
            elif label == "a file at .terraform":
                if cache.is_dir():
                    cache.rename(folder / ".terraform_aside")
                cache.write_bytes(b"ordinary file\n")
                steps, token = ("check", "plan", "migrate", "backend"), "local state: .terraform is not a folder"
            elif label == "a linked backend.tf":
                source.write_bytes(earlier_backend_text(stack).replace("\n", "\r\n").encode())
                backend.symlink_to(source.name)
                steps, token = ("backend", "migrate"), "backend.tf"
            else:
                backend.write_bytes(earlier_backend_text(stack).replace("\n", "\r").encode())
                steps, token = ("backend", "migrate"), "backend:"
            watched = (backend, source, cache, marker, temporary)
            found = {path.name: (path.is_symlink(), path.read_bytes() if path.is_file() else None) for path in watched}
            listed = record_folder_files(scene)
            for command in steps:
                extra = ["--phase", "before"] if command == "plan" else []
                code, output = scene.run(command, stack, *extra)
                expect(
                    problems,
                    code == 1 and token in output and "Traceback" not in output and "copy: done" not in output,
                    f"{label}: {command} must refuse it by name before any write: exit {code}: {output[-300:]}",
                )
                now = {path.name: (path.is_symlink(), path.read_bytes() if path.is_file() else None) for path in watched}
                expect(problems, now == found, f"{label}: {command} changed backend.tf, the file it links to or .terraform")
                expect(problems, not bucket.requests("PUT") and not state_objects_of(bucket), f"{label}: {command} wrote to the bucket")
                expect(problems, record_folder_files(scene) == listed, f"{label}: {command} wrote into the record folder")
            if label == "a file at .terraform":
                if cache.is_file():
                    cache.unlink()
                if (folder / ".terraform_aside").is_dir() and not cache.exists():
                    (folder / ".terraform_aside").rename(cache)
            elif label == "a linked cache":
                marker.unlink(missing_ok=True)
                source.unlink(missing_ok=True)
            elif label == "a linked record temporary":
                temporary.unlink(missing_ok=True)
            else:
                backend.unlink(missing_ok=True)
            code, output = scene.run("migrate", stack)
            expect(problems, code == 0 and "migration: done" in output, f"{label}: migrate once fixed: exit {code}: {output[-300:]}")
            if label == "a linked cache":
                expect(problems, marker.is_file() and not marker.is_symlink(), f"{label}: the migration left no cached settings of its own")
            if label == "a linked cache" and marker.is_file() and not marker.is_symlink():
                # The backend step on a migrated stack writes the cached settings back in place on a failure: a link there is refused before it writes.
                source.write_bytes(marker.read_bytes())
                marker.unlink()
                marker.symlink_to(source)
                found = {path.name: (path.is_symlink(), path.read_bytes() if path.is_file() else None) for path in watched}
                code, output = scene.run("backend", stack)
                expect(
                    problems,
                    code == 1 and token in output and "Traceback" not in output,
                    f"{label}: backend on the migrated stack must refuse it: exit {code}: {output[-300:]}",
                )
                now = {path.name: (path.is_symlink(), path.read_bytes() if path.is_file() else None) for path in watched}
                expect(problems, now == found, f"{label}: backend on the migrated stack changed backend.tf, the cache or the file it links to")


ADMISSION_SECONDS = 20
TERRAFORM_LOG = "terraform_calls.log"
TERRAFORM_ENV_LOG = "terraform_env.log"
WRONG_FILE_KINDS = ("a named pipe", "a socket", "a folder")
WRONG_FOLDER_KINDS = ("a named pipe", "a socket", "a regular file")
# Terraform skips a folder that has a configuration file name, so a configuration name is judged only when it holds another entry.
WRONG_CONFIGURATION_KINDS = ("a named pipe", "a socket", "a link to a named pipe")
WRONG_VARIABLES_KINDS = (*WRONG_CONFIGURATION_KINDS, "a folder")
# The stack-folder paths that the Terraform calls of a step open, found with real Terraform 1.16.4 (a named pipe at the path blocks the call; see
# terraform_reads*.log in the evidence folder). extra.tf stands for every configuration file Terraform loads, extra.auto.tfvars.json for every variables file.
DOT_TERRAFORM = ".terraform"
MARKER = ".terraform/terraform.tfstate"
ENVIRONMENT = ".terraform/environment"
MODULES = ".terraform/modules/modules.json"
LOCK = ".terraform.lock.hcl"
STATE = "terraform.tfstate"
WORKSPACES = "terraform.tfstate.d"
LOCAL_LOCK = ".terraform.tfstate.lock.info"
BACKEND_FILE = "backend.tf"
CONFIGURATION = "extra.tf"
VARIABLES = "extra.auto.tfvars.json"
RENDERED = "deployment.auto.tfvars.json"
FOLDER_PATHS = frozenset({DOT_TERRAFORM, WORKSPACES})
LOADED_CONFIGURATION = ("extra.tf.json", "extra~.tf", "#extra.tf")
LOADED_VARIABLES = ("terraform.tfvars", "terraform.tfvars.json", "x.auto.tfvars", ".dot.auto.tfvars.json")
IGNORED_NAMES = (".hidden.tf", "extra.tf~", "#extra.tf#", "extra.tf.bak", "extra.TF", "terraform.tfvars.bak", "extra.auto.tfvars.json.bak", "other.tfvars.json")
CONFIGURATION_PATHS = frozenset({BACKEND_FILE, CONFIGURATION, *LOADED_CONFIGURATION})
VARIABLES_PATHS = frozenset({VARIABLES, RENDERED, *LOADED_VARIABLES})
IMAGE_RECORD = Path("infra/services/images.auto.tfvars.json")
# The paths of the steps: init, state pull and plan open the configuration, the variables files and the backend files; show opens the variables files, the
# backend folder, the selected workspace, the module list and the lock file; version opens the lock file only.
CHECK_PATHS = (DOT_TERRAFORM, MARKER, ENVIRONMENT, STATE, LOCK)
PLAN_LOCAL_PATHS = (BACKEND_FILE, CONFIGURATION, VARIABLES, DOT_TERRAFORM, MARKER, ENVIRONMENT, MODULES, LOCK, STATE, LOCAL_LOCK)
SWITCHED_PATHS = (BACKEND_FILE, CONFIGURATION, VARIABLES, DOT_TERRAFORM, MARKER, ENVIRONMENT, MODULES, LOCK)
MIGRATE_PATHS = (*SWITCHED_PATHS, STATE, WORKSPACES)
APPROVE_PATHS = (VARIABLES, DOT_TERRAFORM, ENVIRONMENT, MODULES, LOCK)


def wrong_kinds(relative: str) -> tuple[str, ...]:
    if relative in FOLDER_PATHS:
        return WRONG_FOLDER_KINDS
    if relative in CONFIGURATION_PATHS:
        return WRONG_CONFIGURATION_KINDS
    return WRONG_VARIABLES_KINDS if relative in VARIABLES_PATHS else WRONG_FILE_KINDS


def logged_terraform(scene: Scene) -> dict[str, str]:
    """A PATH whose ``terraform`` appends each call to the scene's call log before it runs the real Terraform, so a case can show that a refused step
    started no Terraform."""
    real = shutil.which("terraform", path=os.environ["PATH"])
    if real is None:
        raise RuntimeError("terraform is not on PATH")
    folder = scene.root / "logged_bin"
    folder.mkdir(exist_ok=True)
    shim = folder / "terraform"
    shim.write_text(
        f'#!/bin/bash\nprintf "%s\\n" "$*" >> "{scene.root / TERRAFORM_LOG}"\n'
        f'printf "TF_WORKSPACE=%s %s\\n" "${{TF_WORKSPACE-unset}}" "$*" >> "{scene.root / TERRAFORM_ENV_LOG}"\n'
        f'exec "{real}" "$@"\n',
        encoding="utf-8",
    )
    shim.chmod(0o755)
    return {"PATH": f"{folder}:{os.environ['PATH']}"}


def terraform_calls(scene: Scene) -> int:
    return len((text_of(scene.root / TERRAFORM_LOG) or "").splitlines())


def tree_of(folder: Path) -> dict[str, bytes | None]:
    """Every entry under ``folder`` with its bytes (a link as its target, a folder as None, any other entry as its kind), to show a step changed nothing."""
    entries: dict[str, bytes | None] = {}
    for path in sorted(folder.rglob("*")):
        name = str(path.relative_to(folder))
        if path.is_symlink():
            entries[name] = f"link to {os.readlink(path)}".encode()
        elif path.is_file():
            entries[name] = path.read_bytes()
        elif path.is_dir():
            entries[name] = None
        else:
            entries[name] = b"not a file or folder"
    return entries


def plant_kind(path: Path, kind: str) -> Path | None:
    """Put an entry of ``kind`` at ``path`` and return where the entry found there was moved aside (None when there was none)."""
    aside = None
    if path.exists() or path.is_symlink():
        aside = path.with_name(f"aside_{path.name.lstrip('.')}")
        path.rename(aside)
    if kind == "a regular file":
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"a regular file\n")
    else:
        plant(path, kind)
    return aside


def unplant_kind(path: Path, aside: Path | None, made: list[Path]) -> None:
    if path.is_dir() and not path.is_symlink():
        path.rmdir()
    else:
        path.unlink()
        path.with_name(f"{path.name}.pipe").unlink(missing_ok=True)
    for folder in made:
        folder.rmdir()
    if aside is not None:
        aside.rename(path)


def refused_by_name(output: str, relative: str) -> bool:
    """The step's stop line names the path and its wrong kind."""
    name = re.escape(relative)
    return re.search(rf"(^|[ (/:]){name}\)? is (not a readable file|not a folder|a symbolic link)", output, re.MULTILINE) is not None


def plant_all(base: Path, paths: tuple[str, ...], kind: str) -> list[tuple[Path, Path | None, list[Path]]]:
    """Plant an entry of ``kind`` at each path under ``base``; each item holds the path, where the entry found there was moved aside and the folders made."""
    planted = []
    for name in paths:
        relative = name.rstrip("/")
        path = base / relative
        made = [base / parent for parent in path.relative_to(base).parents if parent != Path(".") and not (base / parent).exists()]
        planted.append((path, plant_kind(path, "a folder" if name.endswith("/") else kind), made))
    return planted


def unplant_all(planted: list[tuple[Path, Path | None, list[Path]]]) -> None:
    for path, aside, made in reversed(planted):
        unplant_kind(path, aside, made)


def admission_round(
    scene: Scene,
    stack: str,
    label: str,
    command: tuple[str, ...],
    paths: tuple[str, ...],
    problems: list[str],
    relative_to_root: bool = False,
    outputs_of: str = "",
) -> None:
    """For each path, each entry of the wrong kind: the step refuses it by name within the deadline, before it starts Terraform or writes anything."""
    folder = scene.root / FOLDERS[outputs_of or stack]
    base = scene.root if relative_to_root else folder
    for relative in paths:
        for kind in wrong_kinds(relative):
            planted = plant_all(base, (relative,), kind)
            stack_before, records_before = tree_of(folder), record_folder_files(scene)
            calls, puts = terraform_calls(scene), len(scene.bucket.requests("PUT"))
            case = f"stack admission: {kind} at {relative}, {label}"
            try:
                code, output = scene.run(command[0], stack, *command[1:], environment=logged_terraform(scene), seconds=ADMISSION_SECONDS)
            except TimeoutExpired:
                code, output = -1, f"blocked for {ADMISSION_SECONDS} seconds"
            expect(
                problems,
                code == 1 and refused_by_name(output, relative) and "Traceback" not in output and (not outputs_of or f"{outputs_of} stack outputs:" in output),
                f"{case} must be refused by name without blocking: exit {code}: {output[-300:]}",
            )
            expect(problems, terraform_calls(scene) == calls, f"{case} started Terraform before it refused")
            expect(problems, tree_of(folder) == stack_before, f"{case} changed the stack folder")
            expect(problems, record_folder_files(scene) == records_before, f"{case} wrote into the record folder")
            expect(problems, len(scene.bucket.requests("PUT")) == puts, f"{case} wrote to the bucket")
            unplant_all(planted)


def stack_admission(template: Path, work: Path, problems: list[str]) -> None:
    """Every stack-folder path that a step's Terraform calls open is admitted before the step starts Terraform or writes anything: a named pipe, a socket
    and a folder (a named pipe, a socket and a regular file where a folder belongs) at each one is refused by name within the deadline, with no Terraform
    call, no change in the stack folder (the rendered inputs, backend.tf, the cached settings and the local state included), the record folder or the
    bucket. The steps are check, the plan before (fresh and on a finished stack), migrate (fresh and resumed), the plan after (also on the storage stack,
    whose plan renders its inputs), verify, the backend step on a migrated stack and approve-plan, whose saved plan may be one link to a regular file and
    never a chain of links."""
    stack = "alerts"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "stack_admission")
        scene.bucket = bucket
        scene.protect()
        code, output = scene.run("plan", stack, "--phase", "before")
        expect(problems, code == 0, f"stack admission: plan before: exit {code}: {output}")
        admission_round(scene, stack, "check", ("check",), CHECK_PATHS, problems)
        admission_round(scene, stack, "plan before", ("plan", "--phase", "before"), PLAN_LOCAL_PATHS, problems)
        admission_round(scene, stack, "migrate", ("migrate",), MIGRATE_PATHS, problems)
        saved = scene.root / "saved.tfplan"
        result = run_command(
            "terraform", [f"-chdir={scene.root / FOLDERS[stack]}", "plan", "-input=false", "-out", str(saved)], env=scene.environment(), timeout=STEP_SECONDS
        )
        expect(problems, result.returncode == 0, f"stack admission: the saved plan: {result.stdout[-300:]}")
        approve = ("approve-plan", "--plan", str(saved), "--update", PLAN_UPDATES[0])
        admission_round(scene, stack, "approve-plan", approve, APPROVE_PATHS, problems)
        one, two = scene.root / "one_link.tfplan", scene.root / "two_links.tfplan"
        one.symlink_to(saved)
        two.symlink_to(one)
        code, output = scene.run("approve-plan", stack, "--plan", str(one), "--update", PLAN_UPDATES[0])
        expect(
            problems,
            code == 1 and "plan shape: refused (" in output,
            f"stack admission: approve-plan through one link must read the plan: exit {code}: {output}",
        )
        code, output = scene.run("approve-plan", stack, "--plan", str(two), "--update", PLAN_UPDATES[0])
        expect(
            problems,
            code == 1 and "plan shape: the plan is not a readable file" in output,
            f"stack admission: approve-plan must refuse a chain of two links: exit {code}: {output}",
        )
        code, output = scene.run("migrate", stack)
        expect(problems, code == 0 and "migration: done" in output, f"stack admission: migrate: exit {code}: {output}")
        admission_round(scene, stack, "plan after", ("plan", "--phase", "after"), SWITCHED_PATHS, problems)
        admission_round(scene, stack, "migrate resumed", ("migrate",), SWITCHED_PATHS, problems)
        backend_file = scene.root / FOLDERS[stack] / BACKEND_FILE
        generated = backend_file.read_bytes()
        backend_file.write_bytes(state_migration.earlier_backend_text(stack).encode())
        admission_round(scene, stack, "backend on a migrated stack", ("backend",), MIGRATE_PATHS, problems)
        backend_file.write_bytes(generated)
        code, output = scene.run("plan", stack, "--phase", "after")
        expect(problems, code == 0, f"stack admission: plan after: exit {code}: {output}")
        admission_round(scene, stack, "verify", ("verify",), SWITCHED_PATHS, problems)
        code, output = scene.run("verify", stack)
        expect(problems, code == 0 and "plans: equal" in output, f"stack admission: verify: exit {code}: {output}")
        admission_round(scene, stack, "plan before on a finished stack", ("plan", "--phase", "before"), SWITCHED_PATHS, problems)
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "stack_admission_storage")
        scene.bucket = bucket
        scene.protect()
        migrate_fully(scene, "storage", problems)
        inputs = scene.root / FOLDERS["storage"] / RENDERED
        inputs.unlink(missing_ok=True)
        admission_round(scene, "storage", "plan after on the storage stack", ("plan", "--phase", "after"), (*SWITCHED_PATHS, RENDERED), problems)
        expect(problems, not inputs.exists(), "stack admission: a refused storage plan after rendered its inputs")
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "stack_admission_jobs")
        scene.bucket = bucket
        scene.protect()
        declare_selection(scene, {name: terraform_default(ROOT / "infra" / "jobs", name) for name in SELECTION_SETTINGS})
        admission_round(
            scene, "jobs", "plan before reads the image record", ("plan", "--phase", "before"), (str(IMAGE_RECORD),), problems, relative_to_root=True
        )


def loaded_names(template: Path, work: Path, problems: list[str]) -> None:
    """Terraform loads a configuration file named ``*.tf`` or ``*.tf.json`` that does not start with a dot, end with a tilde or start and end with a number
    sign, and the variables files ``terraform.tfvars``, ``terraform.tfvars.json``, ``*.auto.tfvars`` and ``*.auto.tfvars.json`` (a dot at the start included):
    a named pipe at each loaded name is refused by name without blocking, and a named pipe at an ignored name leaves the plan passing."""
    stack = "alerts"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "loaded_names")
        scene.bucket = bucket
        scene.protect()
        admission_round(scene, stack, "plan before", ("plan", "--phase", "before"), (*LOADED_CONFIGURATION, *LOADED_VARIABLES), problems)
        folder = scene.root / FOLDERS[stack]
        ignored = (*IGNORED_NAMES, "skipped.tf/")
        planted = [*plant_all(folder, ignored, "a named pipe"), *plant_all(scene.root, (str(IMAGE_RECORD),), "a named pipe")]
        try:
            code, output = scene.run("plan", stack, "--phase", "before", seconds=ADMISSION_SECONDS)
        except TimeoutExpired:
            code, output = -1, f"blocked for {ADMISSION_SECONDS} seconds"
        expect(
            problems,
            code == 0 and "plan before:" in output,
            f"loaded names: named pipes at {', '.join((*ignored, str(IMAGE_RECORD)))}: exit {code}: {output[-300:]}",
        )
        unplant_all(planted)


def unused_stack_paths(template: Path, work: Path, problems: list[str]) -> None:
    """A step judges only the stack-folder paths it uses: a named pipe at a path that no Terraform call of the step opens leaves the step passing. The
    backend step of a stack not yet migrated and check run no Terraform in the stack folder but the version call (the lock file), the plan before kept after
    the copy runs none, the plan after, verify and approve-plan never open the local state, and show opens no configuration file."""
    stack = "jobs"
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "unused_stack_paths")
        scene.bucket = bucket
        scene.protect()
        folder = scene.root / FOLDERS[stack]
        steps: tuple[tuple[str, tuple[str, ...], tuple[str, ...], str], ...] = (
            ("backend", ("backend",), (ENVIRONMENT, CONFIGURATION, LOCK, VARIABLES, MODULES, STATE), "backend: written"),
            ("check", ("check",), (BACKEND_FILE, CONFIGURATION, VARIABLES, MODULES, "terraform.tfstate.backup"), "check: ok"),
            (
                "plan before",
                ("plan", "--phase", "before"),
                ("other.tfvars.json", "terraform.tfstate.backup", WORKSPACES, "extra.tf~", "skipped.tf.json/"),
                "plan before:",
            ),
            ("migrate", ("migrate",), ("other.tfvars.json", "terraform.tfstate.backup", ".hidden.tf", "#extra.tf#"), "migration: done"),
            ("plan before kept", ("plan", "--phase", "before"), (CONFIGURATION, ENVIRONMENT, LOCK, VARIABLES, STATE), "plan before: kept"),
            ("plan after", ("plan", "--phase", "after"), ("other.tfvars.json", "terraform.tfstate.backup", STATE, LOCAL_LOCK, WORKSPACES), "plan after:"),
            ("verify", ("verify",), ("other.tfvars.json", LOCAL_LOCK, "terraform.tfstate.backup", STATE, WORKSPACES), "plans: equal"),
        )
        for label, command, unused, success in steps:
            planted = plant_all(folder, unused, "a named pipe")
            try:
                code, output = scene.run(command[0], stack, *command[1:], seconds=ADMISSION_SECONDS)
            except TimeoutExpired:
                code, output = -1, f"blocked for {ADMISSION_SECONDS} seconds"
            expect(
                problems, code == 0 and success in output, f"unused stack paths: {label} with named pipes at {', '.join(unused)}: exit {code}: {output[-300:]}"
            )
            unplant_all(planted)
            if label == "plan before kept":
                # The kept list needs no stack path: a stack folder that is now a link to a missing folder must not stop the resume.
                aside = folder.with_name(folder.name + ".aside")
                folder.rename(aside)
                folder.symlink_to(folder.with_name("missing_stack_folder"))
                try:
                    code, output = scene.run(command[0], stack, *command[1:], seconds=ADMISSION_SECONDS)
                except TimeoutExpired:
                    code, output = -1, f"blocked for {ADMISSION_SECONDS} seconds"
                finally:
                    folder.unlink()
                    aside.rename(folder)
                expect(
                    problems, code == 0 and success in output, f"unused stack paths: {label} with a dangling stack folder link: exit {code}: {output[-300:]}"
                )
            if label == "backend":
                (folder / BACKEND_FILE).unlink()
        scene_approve = fresh(template, work, "unused_stack_paths_approve")
        scene_approve.bucket = bucket
        scene_approve.protect()
        approve_folder = scene_approve.root / FOLDERS[stack]
        saved = scene_approve.root / "saved.tfplan"
        result = run_command(
            "terraform", [f"-chdir={approve_folder}", "plan", "-input=false", "-out", str(saved)], env=scene_approve.environment(), timeout=STEP_SECONDS
        )
        expect(problems, result.returncode == 0, f"unused stack paths: the saved plan: {result.stdout[-300:]}")
        unused = (BACKEND_FILE, CONFIGURATION, MARKER, STATE, LOCAL_LOCK)
        planted = plant_all(approve_folder, unused, "a named pipe")
        try:
            code, output = scene_approve.run("approve-plan", stack, "--plan", str(saved), "--update", PLAN_UPDATES[0], seconds=ADMISSION_SECONDS)
        except TimeoutExpired:
            code, output = -1, f"blocked for {ADMISSION_SECONDS} seconds"
        expect(
            problems,
            code == 1 and "plan shape: refused (" in output,
            f"unused stack paths: approve-plan with named pipes at {', '.join(unused)} must read the plan: exit {code}: {output[-300:]}",
        )
        unplant_all(planted)


# What ``terraform output -json`` opens in the folder of another stack (real Terraform 1.16.4, a named pipe at the path blocks the call): no variables file,
# no workspace folder and no local lock, and the local state only while that stack's backend is not switched.
OUTPUT_PATHS = (BACKEND_FILE, CONFIGURATION, DOT_TERRAFORM, MARKER, ENVIRONMENT, MODULES, LOCK, STATE)
OUTPUT_UNUSED = (VARIABLES, "terraform.tfvars", WORKSPACES, LOCAL_LOCK)
# The stacks whose outputs each wrapper renderer reads with the committed defaults of the jobs switches and the IAM preparation file.
OUTPUT_READS = {"services": ("platform",), "alerts": ("platform",), "jobs": ("services", "platform", "storage"), "iam": ("storage",)}
IAM_INPUTS = ("config/aws/iam_preparation.json", "config/lakehouse/bronze_tables.json")


def declare_selection(scene: Scene, values: dict[str, Any]) -> None:
    """Declare the jobs switches in the synthetic jobs stack, one line per default, as the committed stack writes them."""
    blocks = "".join(f'variable "{name}" {{\n  default = {json.dumps(value)}\n}}\n\n' for name, value in values.items())
    (scene.root / FOLDERS["jobs"] / "selection.tf").write_text(blocks, encoding="utf-8")


def passes_with(scene: Scene, stack: str, label: str, paths: tuple[str, ...], problems: list[str], *extra: str) -> None:
    """The plan before of ``stack`` passes with a named pipe at each path (from the repository root) that its renderer never opens."""
    planted = plant_all(scene.root, paths, "a named pipe")
    try:
        code, output = scene.run("plan", stack, "--phase", "before", *extra, seconds=ADMISSION_SECONDS * 3)
    except TimeoutExpired:
        code, output = -1, "blocked"
    expect(problems, code == 0 and "plan before:" in output, f"unused outputs: {label} must pass: exit {code}: {output[-300:]}")
    unplant_all(planted)


def in_stack(stack: str, *names: str) -> tuple[str, ...]:
    return tuple(str(Path(FOLDERS[stack]) / name) for name in names)


def real_wrapper_refusal(scene: Scene, problems: list[str]) -> None:
    """The committed wrapper and renderers: a folder at the platform backend marker stops the services plan before the record folder exists and before any
    Terraform call, the platform outputs lookup included."""
    for name in ("scripts", "orchestration"):
        shutil.copytree(ROOT / name, scene.root / name, ignore=shutil.ignore_patterns("__pycache__"), dirs_exist_ok=True)
    shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
    planted = plant_all(scene.root, in_stack("platform", MARKER), "a folder")
    environment = {**logged_terraform(scene), "PYTHON_BIN": sys.executable}
    calls = terraform_calls(scene)
    code, output = scene.run("plan", "services", "--phase", "after", environment=environment)
    case = "real wrapper: a folder at the platform marker"
    expect(problems, code == 1 and "platform stack outputs:" in output, f"{case} must be refused by name: exit {code}: {output[-300:]}")
    started = (text_of(scene.root / TERRAFORM_LOG) or "").splitlines()[calls:]
    expect(problems, not started, f"{case} started Terraform: {[line.replace(str(scene.root), '<root>') for line in started]}")
    expect(problems, not (scene.root / RECORD_FOLDER).exists(), f"{case} created the record folder")
    unplant_all(planted)


def outputs_admission(template: Path, work: Path, problems: list[str]) -> None:
    """A plan whose renderer reads another stack's outputs admits that stack's folder, and the IAM renderer's inputs, before it writes anything or starts
    Terraform. A stack and a path that the renderer's branches never read stay unjudged."""
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "outputs_admission")
        scene.bucket = bucket
        scene.protect()
        committed = {name: terraform_default(ROOT / "infra" / "jobs", name) for name in SELECTION_SETTINGS}
        declare_selection(scene, committed)
        for name in IAM_INPUTS:
            (scene.root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, scene.root / name)
        for stack, others in OUTPUT_READS.items():
            command = ("plan", "--phase", "before")
            for other in others:
                admission_round(scene, stack, f"the {stack} plan reads the {other} outputs", command, OUTPUT_PATHS, problems, outputs_of=other)
        admission_round(scene, "iam", "the IAM renderer inputs", ("plan", "--phase", "before"), IAM_INPUTS, problems, relative_to_root=True)

        markers = tuple(path for stack in STACKS for path in in_stack(stack, MARKER))
        for stack in ("storage", "platform"):
            passes_with(scene, stack, f"the {stack} plan", tuple(p for p in markers if p not in in_stack(stack, MARKER)), problems)
        passes_with(
            scene, "alerts", "the alerts plan beside the services and storage stacks", in_stack("services", MARKER) + in_stack("storage", MARKER), problems
        )
        passes_with(scene, "services", "the services plan at paths that terraform output never opens", in_stack("platform", *OUTPUT_UNUSED), problems)
        declare_selection(scene, {name: [] if isinstance(value, list) else False for name, value in committed.items()})
        others = in_stack("services", MARKER) + in_stack("platform", MARKER) + in_stack("storage", MARKER)
        passes_with(scene, "jobs", "the jobs plan with every switch off", others, problems)
        preparation = json.loads((scene.root / IAM_INPUTS[0]).read_text(encoding="utf-8"))
        preparation.update(data_key_enabled=False, bronze_qualification_collection="")
        (scene.root / IAM_INPUTS[0]).write_text(json.dumps(preparation), encoding="utf-8")
        (scene.root / IAM_INPUTS[1]).unlink()
        passes_with(scene, "iam", "the IAM plan without a data key or collection", in_stack("storage", MARKER) + (IAM_INPUTS[1],), problems)

        code, output = scene.run("migrate", "platform")
        expect(problems, code == 0 and "migration: done" in output, f"unused outputs: platform migrate: exit {code}: {output[-300:]}")
        passes_with(scene, "services", "the services plan beside a switched platform's local state", in_stack("platform", STATE), problems)
        real_wrapper_refusal(scene, problems)


def run_spied(scene: Scene, command: str, stack: str, *extra: str, environment: dict[str, str] | None = None) -> tuple[int, str, list[Path]]:
    """Run ``state_migration.run`` in-process against ``scene.root`` while recording every path passed to ``found_bytes``."""
    opened: list[Path] = []
    real_found = state_migration.found_bytes

    def spy_found(path: Path, what: str, link: bool = True) -> bytes | None:
        opened.extend((path, path.resolve()))
        return real_found(path, what, link)

    buffer = io.StringIO()
    env = {**scene.environment(), **(environment or {})}
    with (
        mock.patch.dict(os.environ, env, clear=True),
        mock.patch.object(state_migration, "found_bytes", side_effect=spy_found),
        contextlib.redirect_stdout(buffer),
        contextlib.redirect_stderr(buffer),
    ):
        try:
            code = state_migration.run(["--root", str(scene.root), command, "--stack", stack, *extra])
        except SystemExit as exit_error:
            code = int(exit_error.code) if isinstance(exit_error.code, int) else 2
    return code, buffer.getvalue(), opened


def two_pass_and_renderer_admission(template: Path, work: Path, problems: list[str]) -> None:
    """Two-pass dependency admission, renderer ``*.tf`` admission and conditional image record admission."""
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "two_pass_and_renderer_admission")
        scene.bucket = bucket
        scene.protect()
        committed = {name: terraform_default(ROOT / "infra" / "jobs", name) for name in SELECTION_SETTINGS}
        declare_selection(scene, committed)
        for command, extra in (("plan", ("--phase", "before")), ("migrate", ())):
            code, output = scene.run(command, "services", *extra)
            expect(problems, code == 0, f"two-pass admission: setup services {command}: exit {code}: {output[-300:]}")
        shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
        services_marker = (scene.root / FOLDERS["services"] / MARKER).resolve()
        platform_marker = (scene.root / FOLDERS["platform"] / MARKER).resolve()
        expect(problems, services_marker.is_file(), "two-pass admission: services marker must start as a regular file")

        # 1. jobs reading services and platform with a FIFO at platform's marker refuses before reading services's marker or creating the record folder.
        planted = plant_all(scene.root, in_stack("platform", MARKER), "a named pipe")
        code, output, opened = run_spied(scene, "plan", "jobs", "--phase", "before")
        expect(
            problems,
            code == 1 and "platform stack outputs:" in output and refused_by_name(output, MARKER),
            f"two-pass admission: FIFO at platform marker must refuse by name: exit {code}: {output[-300:]}",
        )
        expect(problems, not (scene.root / RECORD_FOLDER).exists(), "two-pass admission: FIFO at platform marker created the record folder")
        expect(problems, services_marker not in opened, "two-pass admission: services marker was read before platform marker was admitted")
        unplant_all(planted)

        # Pass 2 proof: with platform's marker regular and platform's local state a FIFO, Pass 1 passes and Pass 2 reads markers before refusing local state.
        planted = plant_all(scene.root, in_stack("platform", STATE), "a named pipe")
        code, output, opened = run_spied(scene, "plan", "jobs", "--phase", "before")
        expect(
            problems,
            code == 1 and "platform stack outputs:" in output and refused_by_name(output, STATE),
            f"two-pass admission: FIFO at platform local state must refuse by name: exit {code}: {output[-300:]}",
        )
        expect(problems, not (scene.root / RECORD_FOLDER).exists(), "two-pass admission: FIFO at platform local state created the record folder")
        expect(problems, services_marker in opened and platform_marker in opened, "two-pass admission: Pass 2 must inspect backend markers")
        unplant_all(planted)

        # 2. jobs with a hidden .x.tf FIFO and with a directory named a.tf: refused before the record folder exists and before any dependency marker read.
        for label, relative, kind in (("hidden .x.tf FIFO", ".x.tf", "a named pipe"), ("a.tf directory", "a.tf", "a folder")):
            shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
            planted = plant_all(scene.root, in_stack("jobs", relative), kind)
            calls = terraform_calls(scene)
            code, output, opened = run_spied(scene, "plan", "jobs", "--phase", "before", environment=logged_terraform(scene))
            expect(
                problems,
                code == 1 and refused_by_name(output, relative) and "Traceback" not in output,
                f"jobs renderer admission ({label}): exit {code}: {output[-300:]}",
            )
            expect(problems, not (scene.root / RECORD_FOLDER).exists(), f"jobs renderer admission ({label}): created the record folder")
            expect(problems, terraform_calls(scene) == calls, f"jobs renderer admission ({label}): started Terraform")
            expect(problems, services_marker not in opened and platform_marker not in opened, f"jobs renderer admission ({label}): read dependency marker")
            unplant_all(planted)

        # 3. services with a non-default project name and a hidden .x.tf FIFO (and a.tf directory): refused before any platform read or record folder.
        for label, relative, kind in (("hidden .x.tf FIFO", ".x.tf", "a named pipe"), ("a.tf directory", "a.tf", "a folder")):
            shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
            planted = plant_all(scene.root, in_stack("services", relative), kind)
            calls = terraform_calls(scene)
            code, output, opened = run_spied(scene, "plan", "services", "--phase", "before", environment=logged_terraform(scene))
            expect(
                problems,
                code == 1 and refused_by_name(output, relative) and "Traceback" not in output,
                f"services renderer admission ({label}): exit {code}: {output[-300:]}",
            )
            expect(problems, not (scene.root / RECORD_FOLDER).exists(), f"services renderer admission ({label}): created the record folder")
            expect(problems, terraform_calls(scene) == calls, f"services renderer admission ({label}): started Terraform")
            expect(problems, platform_marker not in opened, f"services renderer admission ({label}): read platform marker before refusal")
            unplant_all(planted)

        # Control: services with the default project name does not read *.tf, so a hidden .x.tf FIFO does not block.
        env_file = scene.root / ".env"
        original_env = env_file.read_text(encoding="utf-8")
        env_file.write_text(
            original_env.replace("PROJECT_NAME=example_project", "PROJECT_NAME=healthcare_hai_prediction").replace(
                "AWS_PROFILE=example_project", "AWS_PROFILE=healthcare_hai_prediction"
            ),
            encoding="utf-8",
        )
        planted = plant_all(scene.root, in_stack("services", ".x.tf"), "a named pipe")
        code, output = scene.run("plan", "services", "--phase", "before", seconds=ADMISSION_SECONDS)
        expect(problems, code == 0 and "plan before:" in output, f"services default project with .x.tf FIFO must pass: exit {code}: {output[-300:]}")
        unplant_all(planted)
        env_file.write_text(original_env, encoding="utf-8")

        # 4. jobs with every job switch off and a FIFO at the services image record path: not blocking.
        declare_selection(scene, {name: [] if isinstance(value, list) else False for name, value in committed.items()})
        shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
        planted = plant_all(scene.root, (str(IMAGE_RECORD),), "a named pipe")
        code, output = scene.run("plan", "jobs", "--phase", "before", seconds=ADMISSION_SECONDS)
        expect(
            problems,
            code == 0 and "plan before:" in output,
            f"jobs with every switch off and FIFO at image record must pass: exit {code}: {output[-300:]}",
        )
        unplant_all(planted)


ROOT_KINDS = ("a dangling link", "a link to a folder", "a regular file")


def swap_root(scene: Scene, stack: str, kind: str) -> Callable[[], None]:
    """Put an entry of ``kind`` where the folder of ``stack`` is (the real folder moves to a name beside it) and return the call that puts it back."""
    folder = scene.root / FOLDERS[stack]
    aside = folder.with_name(f"{folder.name}_aside")
    folder.rename(aside)
    if kind == "a dangling link":
        folder.symlink_to("missing_folder")
    elif kind == "a link to a folder":
        folder.symlink_to(aside.name)
    else:
        folder.write_bytes(b"a regular file\n")

    def restore() -> None:
        folder.unlink()
        aside.rename(folder)

    return restore


def read_inside(opened: list[Path], scene: Scene, stacks: tuple[str, ...]) -> list[Path]:
    """The paths that the step opened inside the folders of ``stacks``, as it wrote them."""
    return [path for path in opened if any(scene.root / FOLDERS[stack] in path.parents for stack in stacks)]


def refused_root(scene: Scene, problems: list[str], stack: str, dependency: str, kind: str, phase: str, dependencies: tuple[str, ...]) -> None:
    """The plan of ``stack`` with ``kind`` where the folder of ``dependency`` is: refused by name before the record folder, any Terraform call and any read
    inside the folders of ``dependencies`` (a marker included)."""
    shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
    restore = swap_root(scene, dependency, kind)
    calls = terraform_calls(scene)
    code, output, opened = run_spied(scene, "plan", stack, "--phase", phase, environment=logged_terraform(scene))
    case = f"dependency roots: the {stack} plan {phase} with {kind} at the {dependency} folder"
    # the default jobs fixture needs service images, so jobs checks the services folder for its image record first and names it
    reader = "image record" if (stack, dependency) == ("jobs", "services") else "stack outputs"
    named = f"{dependency} {reader}:" in output if dependency != stack else True
    expect(
        problems, code == 1 and named and refused_by_name(output, FOLDERS[dependency]) and "Traceback" not in output, f"{case}: exit {code}: {output[-300:]}"
    )
    expect(problems, not (scene.root / RECORD_FOLDER).exists(), f"{case} created the record folder")
    expect(problems, terraform_calls(scene) == calls, f"{case} started Terraform")
    expect(problems, not read_inside(opened, scene, dependencies), f"{case} read inside a dependency folder: {read_inside(opened, scene, dependencies)}")
    restore()


def environment_file(scene: Scene, stack: str, text: str | None) -> Path:
    """Write the selected workspace of ``stack`` (``.terraform/environment``) or remove it."""
    path = scene.root / FOLDERS[stack] / ENVIRONMENT
    if text is None:
        path.unlink(missing_ok=True)
    else:
        path.parent.mkdir(exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return path


def selected_workspace(scene: Scene, problems: list[str], case: str) -> None:
    """The services plan with a named workspace selected in the platform folder: refused by the workspace line, before the record folder and before any
    Terraform call, whichever state path holds the wrong kind."""
    shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
    calls = terraform_calls(scene)
    code, output = scene.run("plan", "services", "--phase", "before", environment=logged_terraform(scene), seconds=ADMISSION_SECONDS)
    wanted = "stack platform selects workspace review; the migration reads only the default workspace"
    expect(
        problems,
        code == 1 and wanted in output and "platform stack outputs:" in output,
        f"{case}: must be refused by the workspace line: exit {code}: {output[-300:]}",
    )
    expect(problems, "is not a readable file" not in output and "Traceback" not in output, f"{case}: refused by a path kind or a traceback: {output[-300:]}")
    expect(problems, not (scene.root / RECORD_FOLDER).exists(), f"{case} created the record folder")
    expect(problems, terraform_calls(scene) == calls, f"{case} started Terraform")


def dependency_roots_and_workspaces(template: Path, work: Path, problems: list[str]) -> None:
    """Pass 1 of the dependency admission judges the folder of each dependency before any path inside it, and the helper moves only the default workspace.

    A dependency folder that is a dangling link, a link to a folder or a regular file is refused by name before the record folder, any Terraform call and
    any read inside a dependency folder (the services plan reading platform, the jobs plan reading services and platform, and the plan's own folder). A
    dependency that selects a named workspace (``.terraform/environment``) is refused by the workspace line before any ``terraform output``, whichever
    state path holds a named pipe; ``default`` and an absent file pass. The wrapper runs with ``TF_WORKSPACE=default``, so Terraform and the admission
    read the same state path.
    """
    with StateBucket(KEYS, IDENTITIES) as bucket:
        scene = fresh(template, work, "dependency_roots_and_workspaces")
        scene.bucket = bucket
        scene.protect()
        declare_selection(scene, {name: terraform_default(ROOT / "infra" / "jobs", name) for name in SELECTION_SETTINGS})
        for kind in ROOT_KINDS:
            refused_root(scene, problems, "services", "platform", kind, "before", ("platform",))
            refused_root(scene, problems, "alerts", "platform", kind, "before", ("platform",))
            for dependency in ("platform", "services"):
                refused_root(scene, problems, "jobs", dependency, kind, "before", ("services", "platform"))
            refused_root(scene, problems, "services", "services", kind, "after", ("platform",))
        shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
        for stack in ("services", "jobs"):
            code, output = scene.run("plan", stack, "--phase", "before", seconds=ADMISSION_SECONDS)
            expect(
                problems,
                code == 0 and "plan before:" in output,
                f"dependency roots: the {stack} plan with every folder in place must pass: exit {code}: {output[-300:]}",
            )

        folder = scene.root / FOLDERS["platform"]
        environment_file(scene, "platform", "review")
        pipe = plant_all(folder, ("terraform.tfstate.d/review/terraform.tfstate",), "a named pipe")
        selected_workspace(scene, problems, "workspaces: review selected, a named pipe at the review state")
        unplant_all(pipe)
        review = folder / "terraform.tfstate.d/review/terraform.tfstate"
        review.parent.mkdir(parents=True)
        review.write_bytes((folder / STATE).read_bytes())
        planted = plant_all(folder, (STATE,), "a named pipe")
        selected_workspace(scene, problems, "workspaces: review selected, a named pipe at the unused default state")
        unplant_all(planted)
        review.unlink()
        review.parent.rmdir()
        (folder / WORKSPACES).rmdir()

        environment_file(scene, "platform", "not a\nworkspace name")
        code, output = scene.run("plan", "services", "--phase", "before", seconds=ADMISSION_SECONDS)
        expect(
            problems,
            code == 1 and "stack platform selects workspace with an invalid name;" in output and "not a" not in output,
            f"workspaces: a selection that is no workspace name must be refused without printing it: exit {code}: {output[-300:]}",
        )

        for label, text in (("absent", None), ("default", "default"), ("default and a line end", "default\n")):
            shutil.rmtree(scene.root / RECORD_FOLDER, ignore_errors=True)
            environment_file(scene, "platform", text)
            (scene.root / TERRAFORM_ENV_LOG).unlink(missing_ok=True)
            code, output = scene.run("plan", "services", "--phase", "before", environment=logged_terraform(scene), seconds=ADMISSION_SECONDS)
            expect(problems, code == 0 and "plan before:" in output, f"workspaces: {label} selected must pass: exit {code}: {output[-300:]}")
            wrapper_calls = [line for line in (text_of(scene.root / TERRAFORM_ENV_LOG) or "").splitlines() if "plan -detailed-exitcode" in line]
            expect(problems, bool(wrapper_calls), f"workspaces: {label} selected: the wrapper's plan call was not logged")
            expect(
                problems,
                all(line.startswith("TF_WORKSPACE=default ") for line in wrapper_calls),
                f"workspaces: {label} selected: the wrapper must run with TF_WORKSPACE=default: {wrapper_calls}",
            )


def owner_order_before_the_data_key(template: Path, work: Path, problems: list[str]) -> None:
    """The owner order of the guide up to the review of the key plan, with the committed sheets, wrapper and renderers and the
    committed preparation without the services on the data key (``owner_order_case``)."""
    del template
    owner_order(work, problems)


def first_storage_guide_is_the_written_one(template: Path, work: Path, problems: list[str]) -> None:
    """The page of the guide shows the written commands and answers, and each guide that shows others is refused at reading (``new_account_case``)."""
    del template, work
    changed_guides(problems)


def first_storage_option_refusals(template: Path, work: Path, problems: list[str]) -> None:
    """What refuses an empty account without ``--new-account``, and the refusals of the option that need no request (``new_account_case``)."""
    del template
    refusals_before_any_plan(work, problems)


def first_storage_of_a_new_account(template: Path, work: Path, problems: list[str]) -> None:
    """The first storage apply of an empty account with ``--new-account``, which plans and asks, what an account that holds the bucket refuses and the
    order of a new account that follows (``new_account_case``)."""
    del template
    new_account(work, problems)


def first_storage_after_a_stopped_apply(template: Path, work: Path, problems: list[str]) -> None:
    """First storage applies that stopped and the way back to nothing after each, up to the run that creates all seven (``new_account_case``)."""
    del template
    stopped_new_account(work, problems)


def iam_stand_in_refuses_as_the_service(template: Path, work: Path, problems: list[str]) -> None:
    """The IAM stand-in of the owner order refuses what the service refuses and what it does not model, reads each accepted call back whole and
    loses no parallel connection."""
    del template, work
    iam_stand_in(problems)
    parallel_calls(problems)


def key_policy_principals_compare_whole(template: Path, work: Path, problems: list[str]) -> None:
    """A principal of the printed key policy that differs from an existing one in its account, partition, type or path counts as missing, and so does
    every principal collection that is not a nonempty string or a nonempty list of nonempty strings."""
    del template, work
    key_policy_principals(problems)


def iam_stand_in_refuses_the_model_probes(template: Path, work: Path, problems: list[str]) -> None:
    """Probes generated from the installed IAM service model: every constraint of every member of every modelled operation, at every depth, is refused."""
    del template, work
    iam_model_probes(problems)


def refused_requests_fail_the_owner_order(template: Path, work: Path, problems: list[str]) -> None:
    """Every refused request is recorded, and the owner order fails on one that Terraform sent again with success."""
    del template
    refusals_are_recorded(problems)
    refusals_are_recorded_before_the_answer(problems)
    retried_refusal_fails_the_owner_order(work, problems)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="A new folder for the report.")
    parser.add_argument("--cases", action=Once, default="", help="Comma-separated case names to run (the function names); all when omitted.")
    arguments = parser.parse_args()
    chosen = {name for name in arguments.cases.split(",") if name}
    arguments.out.mkdir(parents=True, exist_ok=False)
    problems: list[str] = []
    report: dict[str, object] = {}
    with tempfile.TemporaryDirectory(prefix="state_migration_e2e_") as temporary:
        work = Path(temporary)
        template = work / "template"
        template.mkdir()
        Scene.template(template)
        if not chosen or "full_run" in chosen:
            scene = fresh(template, work, "full")
            with StateBucket(KEYS, IDENTITIES) as bucket:
                scene.bucket = bucket
                scene.protect()
                full_run(scene, problems, report)
                second_run(scene, problems)
        cases = (
            interrupted_and_mismatch,
            refusals,
            iam_state_keys,
            exact_state_statements,
            canonical_documents,
            tampered_verification,
            output_only_plan,
            resumed_runs,
            storage_protection,
            approved_plan_shape,
            state_rules_at_approval,
            state_rules_at_read_back,
            profile_split,
            symlinked_state,
            backend_contract,
            protection_fails_closed,
            lifecycle_other_prefixes_accepted,
            other_rules_keep_the_state_history,
            other_rules_keep_the_state_readable,
            check_compares_the_recorded_administrator,
            check_admits_the_recorded_key_statements_whole,
            failed_restore,
            approve_plan_recovery,
            first_prefix_apply_needs_no_record,
            retry_checks_the_live_protection,
            resumed_move_sheets,
            switched_resume_needs_the_saved_list,
            backend_end_state,
            data_key_is_named_on_every_state_write,
            migrated_backend_needs_the_durable_record,
            backend_cache_loss_keeps_the_recorded_key,
            backend_without_cache,
            backend_whole_document,
            record_admission,
            whole_document_reads,
            prior_patch_version,
            exact_values,
            data_key_partial_create,
            write_rules_first,
            exact_restores,
            input_kinds,
            unused_paths_ignored,
            parents_links_and_line_ends,
            stack_admission,
            loaded_names,
            unused_stack_paths,
            outputs_admission,
            two_pass_and_renderer_admission,
            dependency_roots_and_workspaces,
            iam_stand_in_refuses_as_the_service,
            key_policy_principals_compare_whole,
            iam_stand_in_refuses_the_model_probes,
            refused_requests_fail_the_owner_order,
            owner_order_before_the_data_key,
            first_storage_guide_is_the_written_one,
            first_storage_option_refusals,
            first_storage_of_a_new_account,
            first_storage_after_a_stopped_apply,
        )
        for case in cases:
            if not chosen or case.__name__ in chosen:
                case(template, work, problems)
    report["problems"] = problems
    (arguments.out / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for problem in problems:
        sys.stdout.write(f"FAIL: {problem}\n")
    sys.stdout.write(f"state migration E2E: {'FAILED' if problems else 'passed'} ({len(problems)} problem(s)); report {arguments.out / 'report.json'}\n")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
