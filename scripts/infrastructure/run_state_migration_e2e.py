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
  local state and a wrong account, each refused with nothing changed;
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
- a stop after the switch resumes from the sheet's first step, and a failed restore ends with its own exit code and no success line;
- the record says ``switched`` after the move and ``done`` only after the verification, so a stop between them resumes at the plan after in both move sheets
  (the project profile sheet and the iam sheet, run as delivered) without copying the state again;
- the prefix plan as Terraform writes it (``state_migration_native_plans.json``: the plans of a first apply, of a retry after the policy was applied and of
  a retry after both updates, from ``terraform show -json`` of the two resources of ``infra/main.tf`` with Terraform 1.16.4, provider 6.66.0, offline and
  synthetic credentials) and the recovery of a pending record: an update that a partial apply already made must be live in the bucket, the rest is checked
  as before.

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
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast
from unittest import mock

from scripts.infrastructure import state_migration, state_protection
from scripts.infrastructure.state_migration import RECORD_FOLDER, STACKS, backend_text, plan_shape_problems
from scripts.infrastructure.state_migration_s3_stand_in import ACCOUNT, BUCKET, SAVED_PLANS_RULE, STATE_RULE, STATE_RULES, StateBucket, state_policy
from scripts.infrastructure.state_protection import PENDING, VERIFIED, deployment_digest, load_deployment
from scripts.infrastructure.state_protection import RECORD as STATE_PROTECTION_RECORD
from scripts.process import run_command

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
log="$PWD/wrapper_calls.log"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --iam | --platform | --services | --jobs | --alerts) stack="infra/${1#--}"; shift ;;
    --state-admin) state_admin="$2"; shift 2 ;;
    *) break ;;
  esac
done
printf '%s state_admin=%s\\n' "$stack" "${state_admin:-none}" >> "$log"
if [[ "$stack" == infra ]]; then
  if [[ -n "$state_admin" ]]; then
    printf '{"terraform_state_enabled": true, "terraform_state_admin_principals": ["%s"]}\\n' "$state_admin" > "$stack/deployment.auto.tfvars.json"
  else
    rm -f "$stack/deployment.auto.tfvars.json"
  fi
fi
exec terraform -chdir="$stack" "$@" -input=false
"""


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

    def run(self, command: str, stack: str, *extra: str, environment: dict[str, str] | None = None) -> tuple[int, str]:
        arguments = ["-m", "scripts.infrastructure.state_migration", "--root", str(self.root), command, "--stack", stack, *extra]
        result = run_command(sys.executable, arguments, cwd=ROOT, env={**self.environment(), **(environment or {})}, timeout=STEP_SECONDS)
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
        """Give the stand-in bucket the state protection the migration requires: the version history, the lifecycle rule and the state statements of the bucket
        policy of ``infra/main.tf`` (effects, principals, actions, resources and deny conditions). With ``record`` the checkout also holds the verified record
        of that policy's administrator, as the prefix sheet leaves it."""
        if record:
            self.approve_state_admin(STATE_ADMIN)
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
        expect(problems, code == 1 and "copy: failed" in output, f"interrupted copy: exit {code}: {output}")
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
    }
    for name, (status, tag) in cases.items():
        scene = fresh(template, work, f"refuse_{tag}")
        with StateBucket(KEYS, dict(IDENTITIES)) as bucket:
            scene.bucket = bucket
            scene.protect()
            local = scene.state_file(stack)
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
            elif tag == "key_missing":
                bucket.policy = json.loads(json.dumps(bucket.policy).replace("terraform_state/services/", "terraform_state/other/"))
            elif tag == "identity":
                bucket.identities = {"project": ("222222222222", IDENTITIES["project"][1])}
            elif tag in POLICY_MUTATIONS:
                POLICY_MUTATIONS[tag](scene)
            elif tag.startswith("lifecycle_"):
                bucket.lifecycle = ["abort_incomplete_uploads", SAVED_PLANS_RULE, *LIFECYCLE_MUTATIONS[tag]]
            elif tag.startswith("workspace_"):
                folder = scene.root / FOLDERS[stack]
                terraform = [f"-chdir={folder}", "workspace"]
                created = run_command("terraform", [*terraform, "new", "dev"], timeout=STEP_SECONDS)
                if tag == "workspace_dir":
                    created = run_command("terraform", [*terraform, "select", "default"], timeout=STEP_SECONDS)
                expect(problems, created.returncode == 0, f"{name}: the workspace could not be prepared: {created.stdout[-300:]}")
            before = dict(bucket.objects)
            local_before = local.read_bytes() if local.exists() else None
            record = scene.root / RECORD_FOLDER
            record.mkdir(exist_ok=True)
            (record / f"{stack}_before.changes.txt").write_text("", encoding="utf-8")
            code, output = scene.run("migrate", stack)
            expect(problems, code == 1 and status in output, f"{name}: exit {code}: {output}")
            expect(problems, bucket.objects == before, f"{name}: the bucket changed")
            expect(
                problems,
                not (scene.root / FOLDERS[stack] / "backend.tf").exists() and not scene.record(stack).exists(),
                f"{name}: a backend or a record was written",
            )
            expect(problems, (local.read_bytes() if local.exists() else None) == local_before, f"{name}: the local state changed")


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
        expect(problems, not bucket.requests("PUT") and not bucket.objects, "a refused profile choice reached the bucket")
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
        with (
            mock.patch.dict(os.environ, environment, clear=True),
            mock.patch.object(state_migration.Terraform, "call", return_value=(0, json.dumps(plan))),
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
    """A failed read through the backend whose restore also fails ends with its own exit code and message, never the line that says the stack is back."""
    stack = "jobs"
    scene = fresh(template, work, "restore_fails")
    shim = scene.root / "shim"
    shim.mkdir()
    program = shim / "terraform"
    program.write_text(
        '#!/bin/bash\ncase "$1" in -chdir=*) folder="${1#-chdir=}" ;; esac\n'
        'if [[ " $* " == *" state pull "* ]] && ! grep -q \'"type": "s3"\' "$folder/.terraform/terraform.tfstate" 2>/dev/null; then exit 1; fi\n'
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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, required=True, help="A new folder for the report.")
    parser.add_argument("--cases", default="", help="Comma-separated case names to run (the function names); all when omitted.")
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
            failed_restore,
            approve_plan_recovery,
            first_prefix_apply_needs_no_record,
            retry_checks_the_live_protection,
            resumed_move_sheets,
            switched_resume_needs_the_saved_list,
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
