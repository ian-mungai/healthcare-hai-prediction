"""Cases for the secret metadata root (``infra/secrets``) and its wrapper (``secret_metadata_apply``): the real root files and real Terraform against the
loopback stand-in of Parameter Store.

Each case copies the committed root into a new folder, adds one override file that points the provider at the stand-in with dummy credentials (the only
difference from the committed root), and creates every parameter through the setup path (``SecretStore.ensure``) with its own synthetic sentinel value. A case
passes only when no sentinel is in any file of the folder (state, backups, plan files and their entries, logs), in any text the wrapper printed or in any
output Terraform produced, and the stored values are unchanged.
"""

from __future__ import annotations

import base64
import contextlib
import gc
import io
import json
import os
import re
import shutil
import signal
import stat
import sys
import tempfile
import threading
import time
import zipfile
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import Any, cast
from unittest import mock
from xml.sax.saxutils import escape

from botocore.config import Config

from scripts import project_names
from scripts.infrastructure import secret_metadata_apply as wrapper
from scripts.infrastructure import secret_metadata_proof as proof
from scripts.infrastructure import secret_store
from scripts.infrastructure.case_cleanup import CleanupFailed, Register, cleaned_up, failed_checks, launched
from scripts.infrastructure.secret_store_stand_in import ACCOUNT, DESCRIBE_PAGE, MANAGED_KEY, StandIn, StandInHandler
from scripts.process import CompletedProcess, TimeoutExpired, run_command, start

REPO = Path(__file__).resolve().parents[2]
ROOT_SOURCE = REPO / "infra" / "secrets"
MODULE_SOURCE = REPO / "infra" / "modules" / "secret_metadata"
PROJECT = "healthcare_hai_prediction"
OVERRIDE = """provider "aws" {
  profile                     = null
  access_key                  = "stand-in"
  secret_key                  = "stand-in"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_region_validation      = true

  endpoints {
    ssm = "%s"
    sts = "%s"
  }
}
"""
EXCLUDED_NAMES = (
    "pseudonym_key",
    "current_code_run",
    "host_launch_hold",
    "services_apply_lock",
)
STALL_SECONDS = 25
UNHANDLED = -1
GROUP_NAME = f"{PROJECT}_host_dev"
CLUSTER_NAME = f"{PROJECT}_cluster_dev"
DEPLOYMENT = {"aws_profile": f"{PROJECT}_dev", "aws_region": "us-west-2", "environment": "dev", "expected_account_id": ACCOUNT, "project_name": PROJECT}
DATA_KEY = f"arn:aws:kms:us-west-2:{ACCOUNT}:key/0a1b2c3d-1111-2222-3333-444455556666"


OTHER_ACCOUNT = "999988887777"
OTHER_REGION = "eu-west-1"


def root_names() -> dict[str, str]:
    """The committed root's secret variables by variable name."""
    return {key: value for key, value in secret_store.terraform_variables(ROOT_SOURCE / "variables.tf").items() if value.startswith(secret_store.PREFIX)}


def made(value: str) -> Callable[[], str]:
    """The setup path's value maker for one parameter: it always makes this synthetic value."""
    return lambda: value


def sentinel(name: str) -> str:
    return f"SENTINEL-{name.rsplit('/', 1)[1]}-4f9d2c71a8e3"


class Scene:
    """One copy of the root, its stand-in and the project inputs."""

    def __init__(self, folder: Path, stand_in: StandIn, missing: str | None = None) -> None:
        self.base = folder
        self.folder = folder / "infra" / "secrets"
        self.stand_in = stand_in
        self.names = list(root_names().values())
        self.sentinels = {name: sentinel(name) for name in self.names}
        self.folder.mkdir(parents=True)
        shutil.copytree(MODULE_SOURCE, folder / "infra" / "modules" / "secret_metadata")
        for path in (*ROOT_SOURCE.glob("*.tf"), ROOT_SOURCE / ".terraform.lock.hcl"):
            shutil.copy(path, self.folder / path.name)
        self.deployment = dict(DEPLOYMENT)
        (self.folder / "deployment.auto.tfvars.json").write_text(json.dumps(self.deployment))
        (self.folder / "zz_stand_in_override.tf").write_text(OVERRIDE % (stand_in.endpoint, stand_in.endpoint))
        store = secret_store.open_store(REPO, stand_in.endpoint, writable=tuple(self.names))
        for name in self.names:
            if name != missing:
                store.ensure(name, made(self.sentinels[name]))
        self.setup_changes = len([1 for _, changed in stand_in.changed() if changed in self.names])
        environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
        self.root = self.make_root(environment)
        code, output = wrapper.terraform(self.root, ["init", "-input=false"], 180)
        if code != 0:
            raise RuntimeError("terraform init failed; check TF_CLI_ARGS_init names the plugin directory")

    def use_key(self, key: str) -> None:
        """Put the root's secrets on this key from now on, as the command does by the recorded stage or by its option."""
        self.root = replace(self.root, key=key)

    def key_plan(self) -> tuple[str, str]:
        """The text and the digest of the command's own plan, which chooses what each secret needs."""
        code, text, _ = run_command_apply(self, None)
        return text, text.partition("Plan digest: ")[2].split("\n")[0] if code == wrapper.DONE else ""

    def writes_from(self, since: int) -> dict[str, list[tuple[str, bool]]]:
        """Of each parameter, the writes after the first ``since`` ones: the key each one named and whether the stored value is still the setup's own."""
        found: dict[str, list[tuple[str, bool]]] = {}
        for item in self.stand_in.writes_seen[since:]:
            found.setdefault(item["name"], []).append((item["key"], self.stand_in.values.get(item["name"]) == self.sentinels.get(item["name"])))
        return found

    def make_root(self, environment: Mapping[str, str]) -> wrapper.Root:
        """The scene's root with the settings that its inputs were rendered from."""
        return wrapper.Root(self.folder, environment, deployment=self.deployment)

    def holders(self, printed: str = "") -> list[str]:
        """Every file, plan-file entry and text that holds any sentinel."""
        needles = [value.encode() for value in self.sentinels.values()]
        found: list[str] = []
        for path in sorted(self.folder.rglob("*")):
            if not path.is_file() or ".terraform" in path.relative_to(self.folder).parts:
                continue
            relative = str(path.relative_to(self.folder))
            if any(needle in path.read_bytes() for needle in needles):
                found.append(relative)
            if zipfile.is_zipfile(path):
                with zipfile.ZipFile(path) as archive:
                    found.extend(f"{relative}:{entry}" for entry in archive.namelist() if any(needle in archive.read(entry) for needle in needles))
        if any(value in printed for value in self.sentinels.values()):
            found.append("printed text")
        return found

    def values_intact(self) -> bool:
        return all(self.stand_in.values.get(name) == value for name, value in self.sentinels.items() if name in self.stand_in.values)

    def creates_by_terraform(self) -> int:
        return sum(1 for action, changed in self.stand_in.changed() if action == "CreateParameter" and changed in self.names) - self.setup_changes

    def terraform_puts(self) -> int:
        return len([1 for action, changed in self.stand_in.requests() if action == "PutParameter" and changed in self.names]) - self.setup_changes


GroupPage = Mapping[str, tuple[int, tuple[str | None, ...] | None]]


def group_xml(name: str, desired: int, states: tuple[str | None, ...] | None) -> str:
    """One Auto Scaling group of an answer. ``states`` of None leaves the ``Instances`` element out and a state of None leaves that instance's state out."""
    instances = ""
    if states is not None:
        members = "".join(
            f"<member><InstanceId>i-{index}</InstanceId>" + ("" if state is None else f"<LifecycleState>{escape(state)}</LifecycleState>") + "</member>"
            for index, state in enumerate(states)
        )
        instances = f"<Instances>{members}</Instances>"
    return f"<member><AutoScalingGroupName>{escape(name)}</AutoScalingGroupName><DesiredCapacity>{desired}</DesiredCapacity>{instances}</member>"


class PartialAnswerHandler(StandInHandler):
    """The stand-in's handler with the incomplete answers that a ``PartialAnswers`` stand-in is set to give; every other call is answered as usual."""

    def query(self, stand_in: StandIn, form: dict[str, list[str]]) -> None:
        partial = cast(PartialAnswers, stand_in)
        pages: list[GroupPage] = partial.group_pages or ([stand_in.groups] if partial.endless_group_pages else [])
        if form.get("Action", [""])[0] != "DescribeAutoScalingGroups" or not pages:
            super().query(stand_in, form)
            return
        number = int(form.get("NextToken", ["0"])[0])
        groups = "".join(group_xml(name, *group) for name, group in pages[min(number, len(pages) - 1)].items())
        more = partial.endless_group_pages or number + 1 < len(pages)
        token = f"<NextToken>{number + 1}</NextToken>" if more else ""
        with stand_in.lock:
            stand_in.raw_requests.append(("DescribeAutoScalingGroups", str(number)))
        self.answer_xml(
            200,
            "<DescribeAutoScalingGroupsResponse xmlns='http://autoscaling.amazonaws.com/doc/2011-01-01/'><DescribeAutoScalingGroupsResult>"
            f"<AutoScalingGroups>{groups}</AutoScalingGroups>{token}</DescribeAutoScalingGroupsResult></DescribeAutoScalingGroupsResponse>",
        )

    def describe_clusters(self, stand_in: StandIn, request: dict[str, Any]) -> None:
        partial = cast(PartialAnswers, stand_in)
        if partial.cluster_answer is not None:
            self.reply(200, partial.cluster_answer)
            return
        if not partial.cluster_failures and not partial.clusters_without_failures:
            super().describe_clusters(stand_in, request)
            return
        found = [
            {"clusterName": name, "status": "ACTIVE", "runningTasksCount": running, "pendingTasksCount": pending}
            for name, (running, pending) in stand_in.clusters.items()
        ]
        self.reply(200, {"clusters": found} | ({} if partial.clusters_without_failures else {"failures": partial.cluster_failures}))

    def describe_parameters(self, stand_in: StandIn, request: dict[str, Any]) -> None:
        partial = cast(PartialAnswers, stand_in)
        page = partial.describe_fails_from_page
        if page is not None and int(request.get("NextToken") or 0) >= page * DESCRIBE_PAGE:
            self.refuse("AccessDeniedException", "not allowed: this page of DescribeParameters")
            return
        every = stand_in.values
        stand_in.values = {name: value for name, value in every.items() if name not in partial.hidden_names}
        again = [{"Name": name, "Type": "SecureString", "KeyId": MANAGED_KEY, "Version": version} for name, version in partial.second_page.items()]
        plain = self.reply

        def as_the_second_page(status: int, body: dict[str, Any], error: str = "") -> None:
            changed = {**body, "Parameters": [*again, *partial.second_page_members, *body["Parameters"]]}
            plain(status, changed | partial.second_page_changes, error)

        second = int(request.get("NextToken") or 0) == DESCRIBE_PAGE
        try:
            with mock.patch.object(self, "reply", as_the_second_page) if second else contextlib.nullcontext():
                super().describe_parameters(stand_in, request)
        finally:
            stand_in.values = every


class PartialAnswers(StandIn):
    """A stand-in that can answer incompletely: the host group listing in the pages of ``group_pages`` (with a next token on every page when
    ``endless_group_pages`` is set), ``cluster_failures`` beside the clusters or no failure list at all, and ``DescribeParameters`` without the names in
    ``hidden_names``, refused from page ``describe_fails_from_page`` on or with the names of ``second_page`` listed once more on its second page, at the
    version given there. ``second_page_members`` stand before the members of that page as they are, whatever their form, ``second_page_changes`` replace members
    of its answer and ``cluster_answer`` is the whole ``DescribeClusters`` answer."""

    def __init__(self) -> None:
        super().__init__()
        self.server.RequestHandlerClass = PartialAnswerHandler
        self.complete()

    def complete(self) -> None:
        """Answer completely again."""
        self.group_pages: list[GroupPage] = []
        self.endless_group_pages = False
        self.cluster_failures: list[dict[str, str]] = []
        self.clusters_without_failures = False
        self.hidden_names: set[str] = set()
        self.describe_fails_from_page: int | None = None
        self.second_page: dict[str, int] = {}
        self.second_page_members: list[Any] = []
        self.second_page_changes: dict[str, Any] = {}
        self.cluster_answer: dict[str, Any] | None = None


@contextmanager
def scene(work: Path, label: str, missing: str | None = None, make: Callable[[], StandIn] = StandIn) -> Iterator[Scene]:
    with make() as stand_in:
        yield Scene(work / label, stand_in, missing)


def partial_answers(item: Scene) -> PartialAnswers:
    return cast(PartialAnswers, item.stand_in)


def run_apply(
    item: Scene,
    digest: str,
    *,
    root: wrapper.Root | None = None,
    confirmation: str = wrapper.confirm_word(PROJECT),
    report: Callable[[str], None] | None = None,
    **options: Any,
) -> int:
    """One apply of the scene's root, without the deployment reads that the command adds (``run_command_apply``)."""
    return wrapper.apply(root or item.root, digest, confirmation, reads=None, report=report or (lambda line: None), **options)


def reviewed(item: Scene) -> tuple[str, str]:
    """The reviewed plan text and its digest."""
    code, text = wrapper.plan(item.root)
    return (text, wrapper.digest_of(text)) if code == 0 else ("", "")


def owned_names(item: Scene) -> list[str]:
    """The parameter name of every address in the scene's state, in order; an address that the root does not declare stands for itself."""
    wanted = wrapper.expectation(item.root)
    names = wanted.names if wanted else {}
    return sorted(names.get(address, address) for address in wrapper.state_addresses(item.root) or [])


def adopted_names() -> set[str]:
    variables = REPO / "infra" / "iam" / "variables.tf"
    protected = secret_store.protected_names(variables)
    return {
        secret_store.terraform_variables(variables)["airflow_admin_secret_name"],
        *secret_store.openmetadata_names(variables).values(),
        protected["OPENMETADATA_BOT_LINEAGE_TOKEN_NAME"],
        protected["OPENMETADATA_BOT_INGESTION_TOKEN_NAME"],
    }


def case_root_policy(work: Path) -> dict[str, bool]:
    from scripts.infrastructure import policy_cases, run_policy_e2e

    held = policy_cases.principals(run_policy_e2e.load_all())["user"]
    adopted = {secret_store.PREFIX + name for name in policy_cases.ADOPTED_PARAMETERS}

    def allowed(name: str, action: str) -> bool:
        request = policy_cases.request(
            "ssm:" + action,
            run_policy_e2e.parameter_arn(project_names.for_project(name, policy_cases.P)),
            region=None,
            tags=policy_cases.SECRET_METADATA_TAGS if action == "AddTagsToResource" else None,
            extra={"ssm:Overwrite": "true"} if action == "PutParameter" else None,
        )
        return run_policy_e2e.decide(held, request).allowed

    with scene(work, "policy") as item:
        wanted = wrapper.expectation(item.root)
        names = set(wanted.names.values()) if wanted else set()
        tags = ("ListTagsForResource", "AddTagsToResource")
        excluded = (
            secret_store.PREFIX + policy_cases.PSEUDONYM_KEY_PREFIX,
            secret_store.PREFIX + "host_launch_hold",
            secret_store.PREFIX + "services_apply_lock",
            f"/{policy_cases.P}/current_code_run",
        )
        return {
            "the map owns exactly the declared names including the six": names == set(item.names) and adopted == adopted_names() <= names,
            "the user can adopt every name": all(allowed(name, action) for name in names for action in ("GetParameter", "PutParameter", *tags)),
            "excluded names cannot be tagged or listed": not any(allowed(name, action) for name in excluded for action in tags),
        }


def case_join_existing_state(work: Path) -> dict[str, bool]:
    """Apply the original map, then import the six without rewriting an old entry."""
    with scene(work, "join") as item:
        added = adopted_names()
        main = item.folder / "main.tf"
        full = main.read_text()
        keys = tuple("= var." + key for key, value in root_names().items() if value in added)
        main.write_text("".join(line for line in full.splitlines(keepends=True) if not line.rstrip().endswith(keys)))
        first, digest = reviewed(item)
        reports: list[str] = []
        before = run_apply(item, digest, report=reports.append)
        versions = dict(item.stand_in.versions)
        puts = item.terraform_puts()
        clean = not item.holders(first + "".join(reports))
        main.write_text(full)
        text, digest = reviewed(item)
        after = run_apply(item, digest, report=reports.append)
        return {
            "every name but the six was adopted first": before == wrapper.DONE and puts == len(set(item.names) - added),
            "the second plan imports six": "Plan: 6 to import, 0 to add, 6 to change, 0 to destroy." in text,
            "only the six advance once": item.terraform_puts() - puts == 6
            and item.stand_in.versions == {name: v + int(name in added) for name, v in versions.items()},
            "complete state": after == wrapper.DONE
            and owned_names(item) == sorted(item.names)
            and wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE,
            "no values exposed or changed": clean and not item.holders(text + "".join(reports)) and item.values_intact(),
        }


def case_bootstrap_rotation(work: Path) -> dict[str, bool]:
    with scene(work, "rotation") as item:
        name = secret_store.PREFIX + "openmetadata_bot_lineage"
        if name not in item.names:
            return {"the root owns the bot token": False}
        first, digest = reviewed(item)
        adopted = run_apply(item, digest)
        rotated = sentinel(name) + "-rotated"
        stand_in_client(item.stand_in.endpoint)(item.deployment, "ssm").put_parameter(Name=name, Type="SecureString", Value=rotated, Overwrite=True)
        puts = item.terraform_puts()
        text, digest = reviewed(item)
        repeated = run_apply(item, digest)
        return {
            "adopted before rotation": adopted == wrapper.DONE,
            "rotation causes no drift": "No changes" in text and repeated == wrapper.DONE and item.terraform_puts() == puts,
            "the rotated token stays only in the store": item.stand_in.values.get(name) == rotated and not item.holders(first + text),
        }


def case_plan_missing_names(work: Path) -> dict[str, bool]:
    with scene(work, "missing_plan") as item:
        missing = sorted((secret_store.POSTGRES_PASSWORD, secret_store.PREFIX + "openmetadata_bot_lineage"))
        ok, plan, commands = run_command_apply(item, None)
        reviewed_text, _, digest = plan.rpartition("\n\nPlan digest: ")
        with item.stand_in.lock:
            for name in missing:
                item.stand_in.forget(name)
        start_at = len(item.stand_in.requests())
        code, text, ran = run_command_apply(item, None)
        calls = item.stand_in.requests()[start_at:]
        expected = (
            f"the parameter versions could not be read: Parameter Store lists no {', '.join(missing)}; "
            "a name that does not exist yet needs its setup code to run first"
        )
        return {
            "complete plan includes its digest": ok == 0
            and "plan" in commands
            and "Plan: " in reviewed_text
            and digest.splitlines() == [wrapper.digest_of(reviewed_text), "This plan puts every secret on the AWS managed key."],
            "both missing names are reported": code == 2 and text.strip() == expected,
            "no plan or value read": "plan" not in ran and not any(action == "GetParameter" for action, _ in calls),
            "no state or writes": not (item.folder / "terraform.tfstate").exists() and item.terraform_puts() == 0 and not item.holders(plan + text),
        }


def case_names_match_the_policy_names(work: Path) -> dict[str, bool]:
    """The root owns setup and bootstrap secrets and excludes operational and run-time names."""
    iam = REPO / "infra" / "iam"
    expected = {*secret_store.policy_names(iam / "variables.tf")["MANAGED_PARAMETER_NAME"]}
    expected |= {name for key, name in secret_store.terraform_variables(iam / "variables.tf").items() if key in secret_store.AWS_POLARIS_VARIABLES}
    expected |= {name for key, name in secret_store.terraform_variables(iam / "job_writer_variables.tf").items() if key in secret_store.FEATURES_PAIR_VARIABLES}
    expected |= adopted_names()
    with scene(work, "names") as item:
        wanted = wrapper.expectation(item.root)
        owned = set(wanted.names.values()) if wanted else set()
    return {
        "the root owns the managed names, the AWS Polaris pairs, the features pair and the six adopted names": owned == expected == set(item.names),
        "every entry of the root has its own name": wanted is not None and len(wanted.names) == len(owned),
        "no excluded name is owned": not any(part in name for name in owned for part in EXCLUDED_NAMES),
        "every name is under the project prefix": all(name.startswith(secret_store.PREFIX) for name in owned),
    }


def case_import_apply_refresh_repeat(work: Path) -> dict[str, bool]:
    """Plan, direct apply, refresh and a repeat apply: no value anywhere, one rewrite per parameter, tags set, nothing created, a repeat writes nothing."""
    with scene(work, "happy") as item:
        text, digest = reviewed(item)
        printed = text
        reports: list[str] = []
        applied = run_apply(item, digest, report=reports.append)
        first_puts = item.terraform_puts()
        versions = {item.stand_in.versions.get(name) for name in item.names}
        verified = wrapper.verify(item.root, report=lambda line: None)
        again_text, again_digest = reviewed(item)
        printed += again_text
        repeated = run_apply(item, again_digest, report=reports.append)
        code, refresh = wrapper.terraform(item.root, ["plan", "-refresh-only", "-input=false"], 120)
        printed += refresh
        tagged = all(item.stand_in.tags.get(name) == {"Project": PROJECT, "Environment": "dev"} for name in item.names)
        return {
            "the plan text imports every name and creates none": f"Plan: {len(item.names)} to import, 0 to add, {len(item.names)} to change, 0 to destroy."
            in text,
            "the apply finishes": applied == wrapper.DONE,
            "no value is in any file or text": item.holders(printed + "".join(reports)) == [],
            "the state check passes": verified == wrapper.DONE,
            "every parameter is rewritten once with its own value": first_puts == len(item.names) and versions == {2},
            "the stored values are unchanged": item.values_intact(),
            "every parameter carries the Project and Environment tags": tagged,
            "Terraform created no parameter": item.creates_by_terraform() == 0,
            "the repeat plan shows no change and the repeat apply writes nothing": repeated == wrapper.DONE
            and "No changes" in again_text
            and item.terraform_puts() == first_puts,
            "the refresh-only plan finds no difference": code == 0 and "No changes" in refresh,
        }


def case_the_secrets_move_to_the_data_key_and_back(work: Path) -> dict[str, bool]:
    """The root that already owns every secret moves each one to the data key with one write of its own value, and the same root with the key input off moves
    each one back with one write. A repeat of either writes nothing. The state holds the key and no value."""
    results: dict[str, bool] = {}
    with scene(work, "rekey") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        results["the first apply takes every secret over on the AWS managed key"] = run_command_apply(item, digest)[0] == wrapper.DONE and set(
            item.stand_in.keys.values()
        ) == {MANAGED_KEY}
        printed = ""
        for label, key, version in (("to the data key", DATA_KEY, 3), ("back to the AWS managed key", MANAGED_KEY, 4)):
            item.use_key(key)
            start_at = len(item.stand_in.writes_seen)
            text, digest = item.key_plan()
            code, report, _ = run_command_apply(item, digest)
            writes = item.writes_from(start_at)
            results[f"{label}: the plan changes every secret in place"] = f"Plan: 0 to add, {len(item.names)} to change, 0 to destroy." in text
            results[f"{label}: the apply is done and names no parameter"] = code == wrapper.DONE and not any(
                f"{name}: version" in report for name in item.names
            )
            results[f"{label}: each secret is written once with its own value and the key"] = writes == {name: [(key, True)] for name in item.names}
            results[f"{label}: every secret is on the key"] = {name: item.stand_in.keys.get(name) for name in item.names} == dict.fromkeys(item.names, key)
            results[f"{label}: every version rose by one"] = {item.stand_in.versions.get(name) for name in item.names} == {version}
            state = json.loads((item.folder / "terraform.tfstate").read_text())
            held = {instance["attributes"]["key_id"] for instance in state["resources"][0]["instances"]}
            results[f"{label}: the state holds the key"] = held == {key} and wrapper.read_state(item.root).status == wrapper.VERIFIED
            verified, answer, _ = run_command_apply(item, None, command=["verify"])
            results[f"{label}: verify passes"] = verified == wrapper.DONE
            again_text, again = item.key_plan()
            repeated, more, _ = run_command_apply(item, again)
            results[f"{label}: a repeat writes nothing"] = (
                repeated == wrapper.DONE and "No changes" in again_text and len(item.stand_in.writes_seen) == start_at + len(item.names)
            )
            printed += text + report + answer + again_text + more
            results[f"{label}: no value is in any file or text"] = item.holders(printed) == []
        results["the stored values are unchanged"] = item.values_intact()
    return results


def case_the_first_import_writes_each_secret_with_the_data_key(work: Path) -> dict[str, bool]:
    """A root that takes the secrets over and moves them in one apply writes each one once: with the key and its own value."""
    with scene(work, "import_keyed") as item:
        quiet_deployment(item.stand_in)
        item.use_key(DATA_KEY)
        start_at = len(item.stand_in.writes_seen)
        text, digest = item.key_plan()
        code, report, _ = run_command_apply(item, digest)
        return {
            "the apply is done": code == wrapper.DONE,
            "each secret is written once with its own value and the key": item.writes_from(start_at) == {name: [(DATA_KEY, True)] for name in item.names},
            "the state is verified and no value is in any file or text": wrapper.read_state(item.root).status == wrapper.VERIFIED
            and item.holders(text + report) == [],
        }


def case_a_secret_that_is_on_the_data_key_already_is_taken_over_in_two_steps(work: Path) -> dict[str, bool]:
    """The provider writes an imported parameter without naming a key that did not change, which would move the secret off the data key and leave the state
    unpublished for good. So the first apply takes such a secret over on the AWS managed key and says so, and the second one moves it to the data key."""
    results: dict[str, bool] = {}
    early = secret_store.POSTGRES_PASSWORD
    with scene(work, "import_on_key") as item:
        quiet_deployment(item.stand_in)
        item.stand_in.keys[early] = DATA_KEY
        item.use_key(DATA_KEY)
        expected = f"run plan and apply once more after this apply to put {early} on the data key"
        text, digest = item.key_plan()
        code, report, _ = run_command_apply(item, digest)
        results["the first apply is done and its plan and report name the secret"] = code == wrapper.DONE and expected in text and expected in report
        results["the first apply puts every other secret on the key"] = {name for name in item.names if item.stand_in.keys[name] != DATA_KEY} == {early}
        verified, answer, _ = run_command_apply(item, None, command=["verify"])
        results["verify fails and names the secret"] = verified == wrapper.FAILED and early in answer
        start_at = len(item.stand_in.writes_seen)
        text, digest = item.key_plan()
        code, report, _ = run_command_apply(item, digest)
        results["the second apply writes that secret alone, with the key and its own value"] = (
            code == wrapper.DONE and item.writes_from(start_at) == {early: [(DATA_KEY, True)]} and expected not in text + report
        )
        results["verify passes then"] = run_command_apply(item, None, command=["verify"])[0] == wrapper.DONE
        results["no value is in any file or text"] = item.holders(text + report + answer) == []
    return results


def case_a_move_that_stops_half_way_is_finished_or_taken_back(work: Path) -> dict[str, bool]:
    """One refused write stops the move: nothing is published and every parameter is named, because no outcome is known. The next plan and apply write only the
    secret that is not on the key yet, and the way back from the same point writes only the others. A secret that someone else changes meanwhile is named."""
    results: dict[str, bool] = {}
    refused = secret_store.REDIS_PASSWORD
    foreign = "SENTINEL-written-by-someone-else"
    with scene(work, "rekey_stopped") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        results["the first apply is done"] = run_command_apply(item, digest)[0] == wrapper.DONE
        before = (item.folder / "terraform.tfstate").read_bytes()
        item.use_key(DATA_KEY)
        first, digest = item.key_plan()
        item.stand_in.refused_names = {refused}
        code, stopped, _ = run_command_apply(item, digest)
        results["the stopped move exits 1 and publishes nothing"] = code == wrapper.FAILED and (item.folder / "terraform.tfstate").read_bytes() == before
        results["the stopped move names every parameter"] = all(f"{name}: version 2 before the apply" in stopped for name in item.names)
        item.stand_in.refused_names = set()
        moved = {name for name in item.names if item.stand_in.keys[name] == DATA_KEY}
        with item.stand_in.lock:
            kept = dict(item.stand_in.keys)
        results["the stopped move left the secrets on two keys"] = refused not in moved and bool(moved)
        for label, key, left in (("the way back", MANAGED_KEY, moved), ("the next move", DATA_KEY, set(item.names) - moved)):
            with item.stand_in.lock:
                item.stand_in.keys.update(kept)
            (item.folder / "terraform.tfstate").write_bytes(before)
            item.use_key(key)
            start_at = len(item.stand_in.writes_seen)
            text, digest = item.key_plan()
            if key == DATA_KEY:
                item.stand_in.writes_before = {refused: foreign}
            code, report, _ = run_command_apply(item, digest)
            named = [name for name in item.names if f"{name}: version" in report]
            results[f"{label} writes only what is not on its key"] = {
                name: [used for used, _ in writes] for name, writes in item.writes_from(start_at).items()
            } == {name: [key] for name in left}
            results[f"{label} names a write by someone else and nothing more"] = (code, named) == (
                (wrapper.FAILED, [refused]) if key == DATA_KEY else (wrapper.DONE, [])
            )
            results[f"{label} publishes the state with its key"] = wrapper.read_state(item.root).status == wrapper.VERIFIED
            results[f"{label}: no value is in any file or text"] = item.holders(first + stopped + text + report) == [] and foreign not in report
    return results


def case_verify_names_each_secret_that_is_off_the_data_key(work: Path) -> dict[str, bool]:
    """``verify`` reads the key of every SecureString in the project's folder: a secret off the data key is named and fails it, whoever wrote it. The
    pseudonym key versions that stay on the AWS managed key are listed and fail nothing. A listing that cannot be read fails."""
    results: dict[str, bool] = {}
    moved_back, unknown = secret_store.POSTGRES_PASSWORD, secret_store.PREFIX + "made_by_hand"
    pseudonym, plain = secret_store.PREFIX + "pseudonym_key_v1", secret_store.PREFIX + "host_launch_hold"
    lookalike = secret_store.PREFIX + "pseudonym_key_backup"
    with scene(work, "off_the_key") as item:
        quiet_deployment(item.stand_in)
        item.use_key(DATA_KEY)
        _, digest = item.key_plan()
        results["the move is done"] = run_command_apply(item, digest)[0] == wrapper.DONE
        client = stand_in_client(item.stand_in.endpoint)(item.deployment, "ssm")
        client.put_parameter(Name=pseudonym, Type="SecureString", Value=sentinel(pseudonym))
        item.stand_in.values[plain], item.stand_in.types[plain] = "held", "String"

        def verified() -> tuple[int, str]:
            code, text, _ = run_command_apply(item, None, command=["verify"])
            return code, text

        code, text = verified()
        results["every secret on the key: verify passes"] = code == wrapper.DONE
        results["the pseudonym key version is listed and fails nothing"] = pseudonym in text and plain not in text
        client.put_parameter(Name=lookalike, Type="SecureString", Value=sentinel(lookalike))
        code, text = verified()
        results["a name that only starts like a key version is no key version: verify names it"] = (
            code == wrapper.FAILED and f"not on the data key: {lookalike};" in text
        )
        with item.stand_in.lock:
            item.stand_in.forget(lookalike)
        client.put_parameter(Name=moved_back, Type="SecureString", Value=item.sentinels[moved_back], Overwrite=True)
        code, text = verified()
        results["a write that names no key moves the secret back and verify names it alone"] = code == wrapper.FAILED and [
            name for name in item.names if name in text
        ] == [moved_back]
        results["verify prints no value"] = item.holders(text) == []
        start_at = len(item.stand_in.writes_seen)
        _, digest = item.key_plan()
        repaired = run_command_apply(item, digest)[0] == wrapper.DONE and item.writes_from(start_at) == {moved_back: [(DATA_KEY, True)]}
        results["the next plan and apply move that secret back to the key and write no other"] = repaired and verified()[0] == wrapper.DONE
        client.put_parameter(Name=unknown, Type="SecureString", Value=sentinel(unknown))
        code, text = verified()
        results["a secret that the root does not own is named too"] = code == wrapper.FAILED and unknown in text and moved_back not in text
        with item.stand_in.lock:
            item.stand_in.forget(unknown)
        item.stand_in.denied = {"DescribeParameters"}
        code, text = verified()
        results["a listing that cannot be read is no pass"] = code != wrapper.DONE and "could not be read" in text
    first = {"Name": moved_back, "Type": "SecureString", "KeyId": wrapper.MANAGED_KEY, "Version": 4}
    for label, second, passes in (
        ("the same twice", first, True),
        ("another key", {**first, "KeyId": DATA_KEY}, False),
        ("another version", {**first, "Version": 5}, False),
        ("another type", {**first, "Type": "String"}, False),
    ):
        reads = wrapper.DeploymentReads(dict(DEPLOYMENT), lambda *_: None)
        pages = [{"Parameters": [first], "NextToken": "2"}, {"Parameters": [second]}]
        with mock.patch.object(wrapper.DeploymentReads, "call", side_effect=pages):
            try:
                outcome = str(reads.secret_keys())
            except wrapper.MetadataApplyError as error:
                outcome = f"refused: {error}"
        wanted = str({moved_back: wrapper.MANAGED_KEY}) if passes else "listed twice with different answers"
        results[f"two pages that name one secret with {label}: {'read' if passes else 'refused'}"] = wanted in outcome and moved_back in outcome
    return results


def case_the_command_takes_the_key_from_the_recorded_stage(work: Path) -> dict[str, bool]:
    """The command takes the data key only from the stage ``parameters-named`` on. Before it, and with ``--aws-managed-key``, the secrets stay on or go
    back to the AWS managed key. A record that cannot be read refuses, except for the way back, which needs none."""
    results: dict[str, bool] = {}
    record = wrapper.cutover.Record
    settings = {**DEPLOYMENT, "data_bucket_name": "example-bucket"}
    repo = work / "stages"
    (repo / wrapper.ROOT_FOLDER).mkdir(parents=True)

    def rendered(held: Any, managed_key: bool = False) -> str:
        def load(root: Path, target: Any) -> Any:
            if isinstance(held, Exception):
                raise held
            return held

        with (
            mock.patch.object(wrapper, "load_configuration", lambda env_file: (settings, {})),
            mock.patch.object(wrapper, "verify_project_identity", lambda storage: None),
            mock.patch.object(wrapper.cutover, "load_deployment", lambda root: None),
            mock.patch.object(wrapper.cutover, "load", load),
        ):
            root, _ = wrapper.render_inputs(repo / ".env", managed_key, repo=repo)
        return root.key

    for stage in ("key", "roles-named", "services-named"):
        results[f"the stage {stage} keeps the AWS managed key"] = rendered(record(stage, DATA_KEY)) == MANAGED_KEY
    results["no record keeps the AWS managed key"] = rendered(None) == MANAGED_KEY and rendered(record("pre-key", "")) == MANAGED_KEY
    results["the stage parameters-named gives the recorded key"] = rendered(record("parameters-named", DATA_KEY)) == DATA_KEY
    unreadable = wrapper.cutover.Refused("the record could not be read")
    results["the way back needs no record"] = rendered(record("parameters-named", DATA_KEY), True) == MANAGED_KEY == rendered(unreadable, True)
    try:
        rendered(unreadable)
        results["a record that cannot be read refuses"] = False
    except (wrapper.MetadataApplyError, wrapper.ConfigurationError):
        results["a record that cannot be read refuses"] = True
    return results


def case_refusals(work: Path) -> dict[str, bool]:
    """No confirmation, another digest, a Terraform log level and a missing parameter are each refused with nothing written and nothing created."""
    results: dict[str, bool] = {}
    with scene(work, "refused") as item:
        _, digest = reviewed(item)

        def refused(call: Callable[[], object]) -> bool:
            try:
                call()
            except wrapper.MetadataApplyError:
                return True
            return False

        results["no confirmation is refused"] = refused(lambda: run_apply(item, digest, confirmation=""))
        results["another digest is refused"] = refused(lambda: run_apply(item, "0" * 64))
        logged = wrapper.Root(item.folder, {**item.root.environment, "TF_LOG": "TRACE"})
        results["a Terraform log level is refused"] = refused(lambda: run_apply(item, digest, root=logged))
        wanted = wrapper.expectation(item.root)
        results["a secret whose key could not be read is refused"] = wanted is not None and refused(
            lambda: wrapper.chosen_writes(item.root, wanted, wrapper.VersionReading())
        )
        results["a refused run wrote no parameter and left no state"] = item.terraform_puts() == 0 and wrapper.state_addresses(item.root) == []
    with scene(work, "missing", missing=secret_store.POSTGRES_PASSWORD) as item:
        code, _ = wrapper.plan(item.root)
        results["a name that setup code has not created fails the plan"] = code != 0
        results["Terraform creates no parameter for it"] = item.creates_by_terraform() == 0 and secret_store.POSTGRES_PASSWORD not in item.stand_in.values
        results["the failed plan left no state"] = wrapper.state_addresses(item.root) == []
    return results


def case_failed_write_after_import(work: Path) -> dict[str, bool]:
    """Every write refused after the imports: the apply fails, the state holds no value afterwards and a rerun after the fix succeeds."""
    with scene(work, "write_denied") as item:
        _, digest = reviewed(item)
        item.stand_in.refused_names = set(item.names)
        report: list[str] = []
        code = run_apply(item, digest, report=report.append)
        holders = item.holders("\n".join(report))
        leftover = wrapper.state_addresses(item.root)
        item.stand_in.refused_names = set()
        _, again = reviewed(item)
        recovered = run_apply(item, again)
        return {
            "the apply fails": code == wrapper.FAILED,
            "no value is in any file or in the wrapper's text after the failure": holders == [],
            "the state holds no resource after the failure": leftover == [],
            "the stored values are unchanged": item.values_intact(),
            "a rerun after the write is allowed again finishes with a clean state": recovered == wrapper.DONE
            and item.holders() == []
            and wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE,
        }


def case_one_write_refused(work: Path) -> dict[str, bool]:
    """One parameter's write refused: the run fails, nothing at all is published (a state that lacks a parameter is never published), and the rerun finishes."""
    with scene(work, "one_refused") as item:
        item.stand_in.refused_names = {secret_store.REDIS_PASSWORD}
        _, digest = reviewed(item)
        report: list[str] = []
        code = run_apply(item, digest, report=report.append)
        kept = wrapper.state_addresses(item.root) or []
        puts_before = item.terraform_puts()
        item.stand_in.refused_names = set()
        _, again = reviewed(item)
        recovered = run_apply(item, again)
        return {
            "the apply fails": code == wrapper.FAILED,
            "no value is in any file after the failure": item.holders() == [],
            "nothing is published after the failure": kept == [],
            "the failure names the parameter that holds a value or is missing": any("redis_password" in line for line in report),
            "the rerun writes every parameter and finishes": recovered == wrapper.DONE and item.terraform_puts() - puts_before == len(item.names),
            "the final state is clean and complete": owned_names(item) == sorted(item.names) and item.holders() == [],
        }


def case_stalled_write_stops_at_the_deadline(work: Path) -> dict[str, bool]:
    """A write that never answers: the apply stops at its deadline, the state is cleaned and no process stays."""
    with scene(work, "stalled") as item:
        _, digest = reviewed(item)
        item.stand_in.stalled_names = set(item.names)
        report: list[str] = []
        code = run_apply(item, digest, report=report.append, seconds=STALL_SECONDS)
        item.stand_in.released.set()
        return {
            "the apply ends with a failure at the deadline": code == wrapper.FAILED and any("status 124" in line for line in report),
            "no value is in any file or text": item.holders("\n".join(report)) == [],
            "the state holds no unclean resource": wrapper.read_state(item.root).dirty == [],
            "the stored values are unchanged": item.values_intact(),
        }


def case_trace_log_is_why_logging_is_refused(work: Path) -> dict[str, bool]:
    """Terraform's own TRACE log of the same apply holds the values, so the wrapper refuses a log level (the log is the leak that no state check sees)."""
    with scene(work, "trace") as item:
        log = item.base / "trace_log_outside_the_root.txt"
        environment = {**item.root.environment, "TF_LOG": "TRACE", "TF_LOG_PATH": str(log)}
        run_command(
            "terraform",
            [f"-chdir={item.folder}", "apply", "-input=false", "-auto-approve", "-no-color"],
            env=environment,
            timeout=wrapper.APPLY_SECONDS,
        )
        held = log.is_file() and any(value.encode() in log.read_bytes() for value in item.sentinels.values())
        log.unlink(missing_ok=True)
        return {"a TRACE log of the apply holds the secret values": held, "the state of that apply holds none": item.holders() == []}


def case_live_proof_script(work: Path) -> dict[str, bool]:
    """The live proof script, run offline against the stand-in: a full run, a run whose rewrite is refused after the import and a name with a foreign value.

    The first two must delete the throwaway parameter, empty the state and delete the folder whatever happened. The third leaves the foreign one alone.
    """
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    for label, run_id in (("a full run", "a1b2c3d4"), ("a refused rewrite", "b2c3d4e5")):
        name = proof.proof_name(run_id, PROJECT)
        with StandIn() as stand_in:
            if label == "a refused rewrite":
                stand_in.denied = {"OverwriteParameter"}
            out = work / f"proof_{run_id}"
            out.mkdir(parents=True)
            checks = proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, run_id, ACCOUNT, environment, report=lambda line: None
            )
            changes = {change for change, changed in stand_in.changed() if changed == name}
            results.update({f"{label}: {check}": ok for check, ok in checks.items() if label == "a full run" or check.startswith(("cleanup", "no file"))})
            results[f"{label}: the throwaway parameter is gone from the stand-in"] = name not in stand_in.values
            results[f"{label}: nothing but the throwaway name was written"] = {changed for _, changed in stand_in.changed()} <= {name}
            results[f"{label}: the parameter was created without overwrite"] = "CreateParameter" in changes
            results[f"{label}: the folder is gone"] = not out.joinpath(f"proof_{run_id}").exists()
            if label == "a refused rewrite":
                results[f"{label}: the direct apply is reported as failed"] = checks["the direct apply finishes"] is False
                results[f"{label}: an empty state is not called verified"] = checks["the state check passes"] is False
    foreign = proof.proof_name("c3d4e5f6", PROJECT)
    with StandIn(values={foreign: "SENTINEL-of-somebody-else"}) as stand_in:
        out = work / "proof_c3d4e5f6"
        out.mkdir(parents=True)
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, "c3d4e5f6", ACCOUNT, environment, report=lambda line: None
        )
        results["a foreign value: the run is refused"] = checks.get("the proof ran to the end") is False
        results["a foreign value: the parameter is left as it was"] = stand_in.values.get(foreign) == "SENTINEL-of-somebody-else"
        results["a foreign value: nothing was written or deleted"] = stand_in.changed() == []
    return results


def watch_for_values(folder: Path, sentinels: Mapping[str, str], stop: threading.Event, seen: list[str]) -> None:
    """Scan the folder every 50 ms until stopped and record every file that ever holds a sentinel, however briefly."""
    needles = [value.encode() for value in sentinels.values()]
    while not stop.is_set():
        for path in folder.rglob("*"):
            try:
                if path.is_file() and ".terraform" not in path.relative_to(folder).parts and any(needle in path.read_bytes() for needle in needles):
                    seen.append(path.name)
            except OSError:
                continue
        stop.wait(0.05)


WATCHER_SECONDS = 10.0


def ends_with_its_block(at_end: Register, name: str, thread: threading.Thread, request: Callable[[], object], seconds: float) -> None:
    """Register the end of a thread before it starts, as cleanup steps of their own: the request that lets it end, the wait for its end within ``seconds``
    and the look at whether it ended, which fails when it did not."""

    def require_ended() -> None:
        if thread.is_alive():
            raise RuntimeError(f"{name} did not end within {seconds} seconds")

    at_end(f"the request to end {name}", request)
    at_end(f"the wait for {name}", partial(thread.join, seconds))
    at_end(f"the end of {name}", require_ended)


@contextmanager
def watched(item: Scene, seen: list[str]) -> Iterator[None]:
    """Watch the folder of the scene for values while the block runs. The watcher ends with the block, also when the block raises, and one that ended before the
    block did, or that does not end, fails the case: it saw only a part of the run."""
    stop = threading.Event()
    watcher = threading.Thread(target=watch_for_values, args=(item.base, item.sentinels, stop, seen), daemon=True)
    with cleaned_up() as at_end:
        ends_with_its_block(at_end, "the watcher", watcher, stop.set, WATCHER_SECONDS)
        watcher.start()
        yield
        if not watcher.is_alive():
            raise RuntimeError("the watcher ended before the run did")


def signal_while_running(child: Any, number: int) -> bool:
    """Send the signal to a child that still runs; false, and no signal, when it ended before."""
    if child.poll() is not None:
        return False
    os.kill(child.pid, number)
    return True


def processes_of(folder: Path) -> list[str]:
    """The running programs whose command line names the folder."""
    listing = run_command("ps", ["-A", "-o", "pid=,command="], timeout=30).stdout
    return [line for line in listing.splitlines() if str(folder) in line and "ps -A" not in line]


def private_folders() -> set[str]:
    return {name for name in os.listdir(tempfile.gettempdir()) if name.startswith("secret_metadata_")}


def case_inherited_terraform_options_are_refused(work: Path) -> dict[str, bool]:
    """Options that Terraform takes from the environment (a plan file, a data folder, a workspace, variables, a log, a CLI configuration) are refused for every
    command, and a plan file that an inherited option would write is never written. Only the offline provider folder of ``init`` passes."""
    results: dict[str, bool] = {}
    with scene(work, "inherited") as item:
        leak = item.folder / "leak.plan"
        inherited = {
            "TF_CLI_ARGS": f"-out={leak}",
            "TF_CLI_ARGS_plan": f"-out={leak}",
            "TF_CLI_ARGS_apply": "-state-out=/tmp/x",
            "TF_CLI_ARGS_init": "-backend=false",
            "TF_DATA_DIR": str(item.base / "data_dir"),
            "TF_WORKSPACE": "other",
            "TF_VAR_project_name": "other",
            "TF_LOG_PATH": str(item.base / "log.txt"),
            "TF_CLI_CONFIG_FILE": str(item.base / "cli.tfrc"),
            "TERRAFORM_CONFIG": str(item.base / "legacy.tfrc"),
        }

        def refused(call: Callable[[wrapper.Root], object], environment: dict[str, str]) -> bool:
            try:
                call(wrapper.Root(item.folder, {**item.root.environment, **environment}))
            except wrapper.MetadataApplyError:
                return True
            return False

        for name, value in inherited.items():
            commands: dict[str, Callable[[wrapper.Root], object]] = {
                "plan": wrapper.plan,
                "verify": lambda root: wrapper.verify(root, report=lambda line: None),
                "init": lambda root: wrapper.terraform(root, ["init", "-input=false"], 60),
                "apply": lambda root: run_apply(item, "0" * 64, root=root),
            }
            for command, call in commands.items():
                results[f"{name} is refused by {command}"] = refused(call, {name: value})
        results["no plan file was written by an inherited option"] = not leak.exists()
        results["the offline provider folder alone passes for init"] = not refused(
            lambda root: wrapper.terraform(root, ["init", "-input=false"], 60), {"TF_CLI_ARGS_init": "-plugin-dir=/some/offline/providers"}
        )
        results["nothing was written by the refused runs"] = item.holders() == [] and item.terraform_puts() == 0
    return results


def case_a_failed_import_never_persists_a_value(work: Path) -> dict[str, bool]:
    """A watcher reads every file under the root folder every 50 ms through failed, stalled and successful runs: no file ever holds a value, not for an instant,
    and the failed runs leave no backup that others could read."""
    results: dict[str, bool] = {}
    for label, setup in (("a refused write", {"refused": True}), ("a successful apply", {})):
        with scene(work, f"watch_{label.replace(' ', '_')}") as item:
            _, digest = reviewed(item)
            item.stand_in.refused_names = set(item.names) if setup else set()
            seen: list[str] = []
            with watched(item, seen):
                code = run_apply(item, digest)
            results[f"{label}: no file under the folder ever held a value"] = seen == []
            results[f"{label}: the outcome is as expected"] = code == (wrapper.FAILED if setup else wrapper.DONE)
            results[f"{label}: no state backup or crash file is left"] = not [
                path for path in item.folder.iterdir() if "backup" in path.name or path.name in ("crash.log", "errored.tfstate")
            ]
            if not setup:
                state = item.folder / "terraform.tfstate"
                results[f"{label}: the published state is private to its owner"] = state.is_file() and (state.stat().st_mode & 0o077) == 0
    return results


CHILD = """
import os, sys
from pathlib import Path
from scripts.infrastructure import secret_metadata_apply as w
from scripts.infrastructure import secret_metadata_root_cases as c
root = w.Root(Path(sys.argv[1]), dict(os.environ), deployment=c.DEPLOYMENT)
code, text = w.plan(root)
sys.exit(w.apply(root, w.digest_of(text), w.confirm_word(c.PROJECT), reads=None, report=lambda line: print(line, flush=True)))
"""
PROOF_CHILD = """
import os, sys
from pathlib import Path
from scripts.infrastructure import secret_metadata_proof as p
connection = p.Connection(region="us-west-2", project="healthcare_hai_prediction", endpoint=sys.argv[1])
p.run_proof(connection, Path(sys.argv[2]), sys.argv[3], "111122223333", dict(os.environ), report=lambda line: print(line, flush=True))
"""


def case_interrupts_clean_up(work: Path) -> dict[str, bool]:
    """SIGTERM and SIGINT during the apply: the wrapper stops, the Terraform it started is gone, no value, private folder or crash file is left."""
    results: dict[str, bool] = {}
    for name, number in (("SIGTERM", signal.SIGTERM), ("SIGINT", signal.SIGINT)):
        with scene(work, f"interrupt_{name.lower()}") as item, cleaned_up() as at_end:
            item.stand_in.stalled_names = set(item.names)
            before = private_folders()
            child = launched(
                at_end,
                "the wrapper",
                lambda: start([sys.executable, "-c", CHILD, str(item.folder)], REPO, dict(item.root.environment) | {"PYTHONPATH": str(REPO)}, new_session=True),
            )
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline and not [line for line in processes_of(item.folder) if " apply " in line and "-auto-approve" in line]:
                time.sleep(0.5)
            started = bool([line for line in processes_of(item.folder) if " apply " in line and "-auto-approve" in line])
            time.sleep(3)
            started = signal_while_running(child, number) and started
            try:
                child.wait(timeout=90)
                ended = True
            except TimeoutExpired:
                ended = False
            item.stand_in.released.set()
            time.sleep(1)
            results[f"{name}: the apply was running when the signal came"] = started
            results[f"{name}: the wrapper ended"] = ended
            results[f"{name}: no Terraform of the folder is left"] = processes_of(item.folder) == []
            results[f"{name}: no value is in any file"] = item.holders() == []
            results[f"{name}: no private folder, crash file or backup is left"] = (
                private_folders() <= before
                and not (REPO / "crash.log").exists()
                and not [path for path in item.folder.iterdir() if "backup" in path.name or path.name in ("crash.log", "errored.tfstate")]
            )
            results[f"{name}: a later verify does not call the state clean when it is empty"] = (
                wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED
            )
    return results


def case_a_crashing_terraform_leaves_nothing_in_the_folders(work: Path) -> dict[str, bool]:
    """A program in place of Terraform that writes ``crash.log`` into its working folder: the file lands in a private folder that is removed, never in the
    root folder or the caller's folder."""
    with scene(work, "crash") as item:
        stub_folder = item.base / "stub"
        stub_folder.mkdir()
        stub = stub_folder / "terraform"
        stub.write_text("#!/bin/sh\necho 'panic: crashing with a value' > crash.log\nexit 1\n")
        stub.chmod(0o755)
        environment = {**item.root.environment, "PATH": f"{stub_folder}:{os.environ['PATH']}"}
        caller = item.base / "caller"
        caller.mkdir()
        before = private_folders()
        previous = Path.cwd()
        os.chdir(caller)
        try:
            code, _ = wrapper.plan(wrapper.Root(item.folder, environment))
        finally:
            os.chdir(previous)
        return {
            "the stub ran and failed": code != 0,
            "no crash file is in the caller's folder": not (caller / "crash.log").exists(),
            "no crash file is in the root folder": not (item.folder / "crash.log").exists(),
            "no private folder is left": private_folders() <= before,
        }


def case_state_reading_is_three_valued(work: Path) -> dict[str, bool]:
    """A state that is missing, unreadable or incomplete is never called clean, only entries that hold a value are called dirty and verify changes no state."""
    results: dict[str, bool] = {}
    with scene(work, "reading") as item:
        results["no state at all is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED
        _, digest = reviewed(item)
        results["the apply finishes"] = run_apply(item, digest) == wrapper.DONE
        state_path = item.folder / "terraform.tfstate"
        good = state_path.read_text()
        results["a complete clean state is verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
        document = json.loads(good)
        instances = next(entry for entry in document["resources"] if entry["type"] == "aws_ssm_parameter")["instances"]
        instances[0]["attributes"]["insecure_value"] = "a-value"
        instances[1]["attributes"]["value"] = "another-value"
        state_path.write_text(json.dumps(document))
        report: list[str] = []
        refused = wrapper.verify(item.root, report=report.append) == wrapper.FAILED
        results["an insecure_value and a value are both found"] = refused and len(instances) == len(item.names)
        reading = wrapper.read_state(item.root)
        results["only the two entries that hold a value are called dirty"] = len(reading.dirty) == 2 and len(reading.clean) == len(instances) - 2
        state_path.write_text(good)
        wrapper.terraform(
            item.root, ["state", "rm", f"-backup={item.base / 'rm.backup'}", 'module.secret_metadata.aws_ssm_parameter.secret["redis_password"]'], 60
        )
        results["a state that lacks an expected address is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED

        def changed_state_is_verified(label: str, change: Callable[[dict[str, Any]], None]) -> None:
            document = json.loads(good)
            change(document)
            state_path.write_text(json.dumps(document))
            results[f"{label} is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED

        changed_state_is_verified(
            "a sensitive output that the root cannot own", lambda doc: doc["outputs"].update({"leak": {"value": "x", "type": "string", "sensitive": True}})
        )
        changed_state_is_verified(
            "an output that the root owns but marks sensitive", lambda doc: doc["outputs"]["secret_parameter_names"].update({"sensitive": True})
        )
        changed_state_is_verified(
            "an output that the root owns with another value", lambda doc: doc["outputs"]["secret_parameter_names"].update({"value": ["a-value"]})
        )
        changed_state_is_verified(
            "an attribute that the parameter resource does not have",
            lambda doc: next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")["instances"][0]["attributes"].update({"extra": "x"}),
        )
        changed_state_is_verified(
            "a resource of another type",
            lambda doc: doc["resources"].append(
                {
                    "mode": "managed",
                    "type": "terraform_data",
                    "name": "x",
                    "provider": 'provider["terraform.io/builtin/terraform"]',
                    "instances": [{"schema_version": 0, "attributes": {"id": "1", "input": "v"}}],
                }
            ),
        )
        changed_state_is_verified("a top-level member of the state document that the root does not write", lambda doc: doc.update({"secrets": {"a": "b"}}))
        changed_state_is_verified("a state without the output that the root owns", lambda doc: doc["outputs"].pop("secret_parameter_names"))
        changed_state_is_verified(
            "the output that the root owns with an extra field", lambda doc: doc["outputs"]["secret_parameter_names"].update({"extra": "x"})
        )
        changed_state_is_verified(
            "the output that the root owns with another type", lambda doc: doc["outputs"]["secret_parameter_names"].update({"type": "string"})
        )
        changed_state_is_verified(
            "a duplicated instance",
            lambda doc: next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")["instances"].append(
                json.loads(json.dumps(next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")["instances"][0]))
            ),
        )
        changed_state_is_verified(
            "a duplicated resource entry",
            lambda doc: doc["resources"].append(json.loads(json.dumps(next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")))),
        )

        def raw_state_is_verified(label: str, edit: Callable[[str], str]) -> None:
            state_path.write_text(edit(good))
            results[f"{label} is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED

        raw_state_is_verified(
            "a state with a duplicated member that hides a value", lambda text: text.replace('"value": ""', '"value": "SENTINEL-hidden", "value": ""', 1)
        )

        def first_instance(doc: dict[str, Any]) -> dict[str, Any]:
            return next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")["instances"][0]

        changed_state_is_verified(
            "a foreign resource with no instances",
            lambda doc: doc["resources"].append(
                {"mode": "managed", "type": "terraform_data", "name": "x", "provider": 'provider["terraform.io/builtin/terraform"]', "instances": []}
            ),
        )
        changed_state_is_verified("an instance that holds only has_value_wo", lambda doc: first_instance(doc).update({"attributes": {"has_value_wo": True}}))
        changed_state_is_verified(
            "an instance named after another parameter", lambda doc: first_instance(doc)["attributes"].update({"name": "/healthcare_hai_prediction/other"})
        )
        changed_state_is_verified("an instance of the String type", lambda doc: first_instance(doc)["attributes"].update({"type": "String"}))
        changed_state_is_verified("an instance with write-only version 0", lambda doc: first_instance(doc)["attributes"].update({"value_wo_version": 0}))
        changed_state_is_verified(
            "an instance whose write-only version is a truth value", lambda doc: first_instance(doc)["attributes"].update({"value_wo_version": True})
        )
        changed_state_is_verified(
            "an instance whose write-only mode is a string", lambda doc: first_instance(doc)["attributes"].update({"has_value_wo": "true"})
        )
        changed_state_is_verified(
            "a resource entry of another provider",
            lambda doc: next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter").update({"provider": 'provider["x/y/z"]'}),
        )
        state_path.write_text(good)
        results["the unchanged state is verified again"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
        state_path.write_text("this is not a state file")
        results["an unreadable state is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED
        results["an unreadable state is left as it was, not emptied"] = state_path.read_text() == "this is not a state file"
    return results


def case_the_proof_survives_a_lost_create_response(work: Path) -> dict[str, bool]:
    """The create reply is lost after the parameter was made: the proof reads the exact name back, finds its own value and still deletes it. A client that
    cannot start leaves no folder."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    name = proof.proof_name("d4e5f607", PROJECT)
    with StandIn() as stand_in:
        stand_in.lose_replies = {"CreateParameter"}
        out = work / "lost_reply"
        out.mkdir(parents=True)
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, "d4e5f607", ACCOUNT, environment, report=lambda line: None
        )
        results["the lost reply: the throwaway parameter is gone"] = name not in stand_in.values
        results["the lost reply: the cleanup checks pass"] = all(ok for check, ok in checks.items() if check.startswith("cleanup"))
    out = work / "no_client"
    out.mkdir(parents=True)
    try:
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, profile="no_such_profile_for_the_proof"),
            out,
            "e5f60718",
            ACCOUNT,
            environment,
            report=lambda line: None,
        )
        raised = False
    except Exception:
        checks, raised = {}, True
    results["a client that cannot start: the proof returns its checks"] = not raised and checks.get("the proof ran to the end") is False
    results["a client that cannot start: no folder is left"] = not (out / "proof_e5f60718").exists()
    return results


def case_the_proof_keeps_its_budget_and_reads_all_output(work: Path) -> dict[str, bool]:
    """One time budget covers every step and leaves room for the cleanup; the text of every Terraform command is searched for the sentinel, the apply's too."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    with StandIn() as stand_in:
        stand_in.stalled = {"OverwriteParameter"}
        out = work / "budget"
        out.mkdir(parents=True)
        started = time.monotonic()
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            "f6071829",
            ACCOUNT,
            environment,
            report=lambda line: None,
            seconds=60,
        )
        elapsed = time.monotonic() - started
        stand_in.released.set()
        results["the whole run ends within its budget"] = elapsed <= 60 + 5
        results["the stalled apply does not finish and the run stops at its deadline"] = (
            checks.get("the direct apply finishes") is not True and checks.get("the proof ran to the end") is False
        )
        results["the cleanup still completes"] = all(ok for check, ok in checks.items() if check.startswith("cleanup")) and any(
            check.startswith("cleanup") for check in checks
        )
    with StandIn() as stand_in:
        stand_in.denied = {"OverwriteParameter"}
        stand_in.echo_values = True
        out = work / "echo"
        out.mkdir(parents=True)
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, "07182930", ACCOUNT, environment, report=lambda line: None
        )
        results["a value in the text of the apply is found"] = checks.get("no file or text holds the sentinel") is False
        results["the cleanup still completes after it"] = all(ok for check, ok in checks.items() if check.startswith("cleanup"))
    return results


def case_the_private_state_is_owner_only(work: Path) -> dict[str, bool]:
    """While a stalled apply runs and after it is released, every private folder is 0700 and every file in it, Terraform's own state and lock files included,
    is readable by its owner only. The apply runs in a thread of its own, which is released and waited for on every path."""
    with scene(work, "modes") as item, cleaned_up() as at_end:
        _, digest = reviewed(item)
        item.stand_in.stalled_names = set(item.names)
        before = private_folders()
        outcome: list[int] = []
        thread = threading.Thread(target=lambda: outcome.append(run_apply(item, digest, seconds=90)), daemon=True)
        ends_with_its_block(at_end, "the apply", thread, item.stand_in.released.set, 30)
        thread.start()
        folder_modes: dict[str, int] = {}
        file_modes: dict[str, int] = {}
        started = time.monotonic()
        released = False
        while thread.is_alive() and time.monotonic() - started < 150:
            for name in private_folders() - before:
                folder = Path(tempfile.gettempdir()) / name
                try:
                    folder_modes[name] = stat.S_IMODE(folder.stat().st_mode)
                    for path in folder.rglob("*"):
                        file_modes[f"{name}/{path.relative_to(folder)}"] = stat.S_IMODE(path.lstat().st_mode)
                except OSError:
                    continue
            if not released and time.monotonic() - started > 6:
                item.stand_in.released.set()
                released = True
            time.sleep(0.02)
        item.stand_in.released.set()
        thread.join(30)
        return {
            "the apply finishes": outcome == [wrapper.DONE],
            "private folders were seen": bool(folder_modes),
            "every private folder is 0700": bool(folder_modes) and all(mode == 0o700 for mode in folder_modes.values()),
            "the private state file was seen": any(path.endswith("terraform.tfstate") for path in file_modes),
            "every file in a private folder is readable by its owner only": bool(file_modes) and all(mode & 0o077 == 0 for mode in file_modes.values()),
            "no private folder is left": private_folders() <= before,
        }


def failing_state_rm(folder: Path) -> Path:
    """A ``terraform`` in front of the real one that fails ``state rm`` and passes every other command on."""
    folder.mkdir(parents=True)
    stub = folder / "terraform"
    real = shutil.which("terraform")
    stub.write_text(f'#!/bin/sh\nfor argument in "$@"; do\n  if [ "$argument" = rm ]; then exit 1; fi\ndone\nexec {real} "$@"\n')
    stub.chmod(0o755)
    return folder


def case_a_failed_cleanup_publishes_nothing(work: Path) -> dict[str, bool]:
    """``terraform state rm`` fails after a refused write: nothing is published, an earlier published state stays byte for byte, the private folder is gone,
    no value is ever in the root folder and the run ends nonzero naming the unclean addresses."""
    results: dict[str, bool] = {}
    with scene(work, "cleanup_failure") as item:
        stub = failing_state_rm(item.base / "stub")
        broken = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        item.stand_in.refused_names = set(item.names)
        before = private_folders()
        seen: list[str] = []
        report: list[str] = []
        with watched(item, seen):
            code = run_apply(item, digest, root=broken, report=report.append)
        results["no earlier state: the run ends nonzero"] = code == wrapper.FAILED
        results["no earlier state: nothing is published"] = not (item.folder / "terraform.tfstate").exists()
        results["no earlier state: no file under the folder ever held a value"] = seen == []
        results["no earlier state: the unclean addresses are named"] = any('aws_ssm_parameter.secret["' in line for line in report)
        results["no earlier state: no private folder is left"] = private_folders() <= before
    with scene(work, "cleanup_failure_after") as item:
        _, digest = reviewed(item)
        results["an earlier state: the first apply finishes"] = run_apply(item, digest) == wrapper.DONE
        wrapper.terraform(
            item.root, ["state", "rm", f"-backup={item.base / 'rm.backup'}", 'module.secret_metadata.aws_ssm_parameter.secret["redis_password"]'], 60
        )
        published = item.folder / "terraform.tfstate"
        kept = published.read_bytes()
        stub = failing_state_rm(item.base / "stub")
        broken = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        item.stand_in.refused_names = set(item.names)
        code = run_apply(item, digest, root=broken)
        results["an earlier state: the run ends nonzero"] = code == wrapper.FAILED
        results["an earlier state: the published state is unchanged"] = published.read_bytes() == kept
        results["an earlier state: no value is in any file"] = item.holders() == []
    return results


def case_publishing_ignores_a_leftover_temporary_file(work: Path) -> dict[str, bool]:
    """A world-readable temporary file left in the root folder under the old staging name does not decide the mode of the published state."""
    with scene(work, "leftover") as item:
        for name in (".terraform.tfstate.publish", ".terraform.tfstate.tmp"):
            leftover = item.folder / name
            leftover.write_text("an old leftover")
            leftover.chmod(0o644)
        _, digest = reviewed(item)
        code = run_apply(item, digest)
        published = item.folder / "terraform.tfstate"
        return {
            "the apply finishes": code == wrapper.DONE,
            "the published state is readable by its owner only": published.is_file() and stat.S_IMODE(published.stat().st_mode) == 0o600,
            "the published state is the state of this run": wrapper.read_state(item.root).status == wrapper.VERIFIED,
            "no value is in any file": item.holders() == [],
        }


def case_the_proof_survives_sigterm_outside_the_apply(work: Path) -> dict[str, bool]:
    """SIGTERM while the proof waits on Parameter Store, long before the apply: its bounded cleanup still deletes the throwaway parameter and its folder."""
    run_id = "a7b8c9d0"
    name = proof.proof_name(run_id, PROJECT)
    results: dict[str, bool] = {}
    with StandIn() as stand_in, cleaned_up() as at_end:
        stand_in.stalled = {"GetParameter"}
        out = work / "proof_signal"
        out.mkdir(parents=True)
        environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")} | {"PYTHONPATH": str(REPO)}
        command = [sys.executable, "-c", PROOF_CHILD, stand_in.endpoint, str(out), run_id]
        child = launched(at_end, "the proof", lambda: start(command, REPO, environment, new_session=True))
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and name not in stand_in.values:
            time.sleep(0.1)
        results["the parameter was created before the signal"] = name in stand_in.values
        time.sleep(1)
        results["the proof was running when the signal came"] = signal_while_running(child, signal.SIGTERM)
        stand_in.released.set()
        try:
            child.wait(timeout=90)
            ended = True
        except TimeoutExpired:
            ended = False
        results["the proof ended"] = ended
        results["the throwaway parameter is deleted"] = name not in stand_in.values
        results["the proof folder is deleted"] = not (out / f"proof_{run_id}").exists()
        results["no Terraform of the folder is left"] = processes_of(out) == []
    return results


def case_the_proof_deadline_is_absolute(work: Path) -> dict[str, bool]:
    """Parameter Store calls that never answer cannot stretch the run: the setup, every SDK call (its timeout and retries cut to what is left), every Terraform
    step and the cleanup all end inside one deadline."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    with StandIn() as stand_in:
        stand_in.stalled = {"GetParameter"}
        out = work / "absolute"
        out.mkdir(parents=True)
        started = time.monotonic()
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            "b8c9d0e1",
            ACCOUNT,
            environment,
            report=lambda line: None,
            seconds=30,
        )
        elapsed = time.monotonic() - started
        stand_in.released.set()
        return {
            "the whole run, cleanup included, ends inside its deadline": elapsed <= 30 + 3,
            "the run reports that it did not reach the end": checks.get("the proof ran to the end") is False,
            "the folder is deleted": checks.get("cleanup: the folder is deleted") is True,
        }


def case_an_uncertain_proof_create_is_reported_with_its_run_id(work: Path) -> dict[str, bool]:
    """A create that times out and lands only after the cleanup read the name is not hidden: the proof reports the exact name and the run ID that reconciles it,
    and the late parameter is there afterwards to prove why."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    run_id = "c9d0e1f2"
    name = proof.proof_name(run_id, PROJECT)
    report: list[str] = []
    with StandIn() as stand_in:
        stand_in.late_commits = {"CreateParameter": 12.0}
        out = work / "uncertain"
        out.mkdir(parents=True)
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            run_id,
            ACCOUNT,
            environment,
            report=report.append,
            seconds=8,
        )
        deadline = time.monotonic() + 20
        while name not in stand_in.values and time.monotonic() < deadline:
            time.sleep(0.2)
        landed = name in stand_in.values
    text = "\n".join(report)
    return {
        "the late create did land after the run": landed,
        "the proof says that the create outcome is not settled": checks.get("the create outcome is settled") is False,
        "the report names the exact proof name": name in text,
        "the report names the run ID that reconciles it": f"--run-id {run_id}" in text,
        "the proof folder is deleted": checks.get("cleanup: the folder is deleted") is True,
    }


def case_the_proof_enforces_its_deadline_across_construction(work: Path) -> dict[str, bool]:
    """A client that takes too long to build cannot stretch the run, and the account check before it is inside the same deadline."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}

    def slow(connection: proof.Connection, seconds: float | None = None) -> Any:
        time.sleep(15)
        return proof.ssm_client(connection, seconds)

    def slow_account_check(seconds: float) -> Any:
        time.sleep(15)

    with StandIn() as stand_in:
        out = work / "slow_client"
        out.mkdir(parents=True)
        started = time.monotonic()
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            "d0e1f203",
            ACCOUNT,
            environment,
            report=lambda line: None,
            seconds=8,
            make_client=slow,
        )
        results["a slow client: the whole run ends inside its deadline"] = time.monotonic() - started <= 8 + 3
        results["a slow client: the run reports that it did not reach the end"] = checks.get("the proof ran to the end") is False
        results["a slow client: the folder is deleted"] = checks.get("cleanup: the folder is deleted") is True
    started = time.monotonic()
    try:
        proof.verify_account(proof.Budget(4), ACCOUNT, slow_account_check)
        bounded = False
    except wrapper.MetadataApplyError:
        bounded = True
    results["the account check is inside the deadline too"] = bounded and time.monotonic() - started <= 4 + 3
    return results


def case_terraform_inputs_come_only_from_the_verified_settings(work: Path) -> dict[str, bool]:
    """Every way that Terraform's inputs could come from somewhere other than the verified settings is refused before any request: another tfvars file in the
    root folder (in every name that Terraform loads by itself), a rendered input file that was changed, and environment settings of another region, profile or
    endpoint. The five settings also travel as ``-var`` options, which no file overrides."""
    results: dict[str, bool] = {}
    other = {"aws_region": OTHER_REGION, "expected_account_id": OTHER_ACCOUNT}

    def trial(label: str, prepare: Callable[[Scene], dict[str, str]]) -> None:
        with scene(work, label.replace(" ", "_")) as item:
            extra = prepare(item)
            root = item.make_root({**item.root.environment, **extra})
            try:
                _, text = wrapper.plan(root)
                run_apply(item, wrapper.digest_of(text), root=root)
                refused = False
            except wrapper.MetadataApplyError:
                refused = True
            foreign = [name for _, name in item.stand_in.raw_requests if OTHER_ACCOUNT in name or OTHER_REGION in name]
            results[f"{label}: the apply is refused"] = refused
            results[f"{label}: no request carries the other deployment"] = not foreign
            results[f"{label}: no parameter was written"] = item.terraform_puts() == 0

    def write(name: str, text: str) -> Callable[[Scene], dict[str, str]]:
        def prepare(item: Scene) -> dict[str, str]:
            (item.folder / name).write_text(text)
            return {}

        return prepare

    def tamper(item: Scene) -> dict[str, str]:
        path = item.folder / "deployment.auto.tfvars.json"
        path.write_text(json.dumps({**json.loads(path.read_text()), **other}))
        return {}

    trial("another auto tfvars json file", write("zz_other.auto.tfvars.json", json.dumps(other)))
    trial("another auto tfvars file", write("other.auto.tfvars", f'aws_region = "{OTHER_REGION}"\nexpected_account_id = "{OTHER_ACCOUNT}"\n'))
    trial("terraform tfvars", write("terraform.tfvars", f'aws_region = "{OTHER_REGION}"\nexpected_account_id = "{OTHER_ACCOUNT}"\n'))
    trial("terraform tfvars json", write("terraform.tfvars.json", json.dumps(other)))
    trial("a changed rendered file", tamper)
    trial("an environment region of another deployment", lambda item: {"AWS_REGION": OTHER_REGION})
    trial("an environment profile of another deployment", lambda item: {"AWS_PROFILE": "another_project_dev"})
    trial("an endpoint override", lambda item: {"AWS_ENDPOINT_URL_SSM": "http://127.0.0.1:9"})
    return results


def case_a_published_state_ends_the_run(work: Path) -> dict[str, bool]:
    """The atomic replace is the last step that can fail: when Terraform cannot evaluate the expectation any more once the state is published (here ``console``
    fails while a published state exists), the apply still ends done with the verified state in place, and no private folder is left."""
    with scene(work, "last_step") as item:
        stub = item.base / "stub"
        stub.mkdir()
        script = stub / "terraform"
        script.write_text(
            f'#!/bin/sh\nfor argument in "$@"; do\n  if [ "$argument" = console ] && [ -f "{item.folder / "terraform.tfstate"}" ]; then exit 1; fi\n'
            f'done\nexec {shutil.which("terraform")} "$@"\n'
        )
        script.chmod(0o755)
        broken = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        before = private_folders()
        code = run_apply(item, digest, root=broken)
        return {
            "the apply ends done": code == wrapper.DONE,
            "the published state is the verified one": wrapper.read_state(item.root).status == wrapper.VERIFIED,
            "no private folder is left": private_folders() <= before,
            "no value is in any file": item.holders() == [],
        }


def case_every_apply_write_is_counted_once(work: Path) -> dict[str, bool]:
    """Terraform rewrites each parameter of the root exactly once."""
    with scene(work, "counted") as item:
        _, digest = reviewed(item)
        code = run_apply(item, digest)
        counts: dict[str, int] = {}
        for action, name in item.stand_in.changed():
            if action == "OverwriteParameter" and name in item.names:
                counts[name] = counts.get(name, 0) + 1
        return {
            "the apply finishes": code == wrapper.DONE,
            "Terraform rewrote every name of the root exactly once": sorted(counts) == sorted(item.names) and set(counts.values()) == {1},
        }


def case_a_write_that_the_client_sends_again_is_carried_out_once(work: Path) -> dict[str, bool]:
    """On a busy computer the answer to a write can get lost on its way, and the provider's client sends the same call again. The stand-in answers it as
    before and writes nothing, so no case counts a second write. A reply that a case loses on purpose (``lose_replies``) still leads to a second write, as at
    the service."""

    lost: list[str] = []
    real = StandInHandler.reply

    def reply(handler: Any, status: int, body: dict[str, Any], error: str = "") -> None:
        """Lose the first answer to a write, after the stand-in has carried the write out."""
        if status == 200 and set(body) == {"Version", "Tier"} and not lost:
            lost.append("answer")
            return
        real(handler, status, body, error)

    class First(set[str]):
        """A set that holds its members for the first question only."""

        def __contains__(self, member: object) -> bool:
            if not super().__contains__(member):
                return False
            self.clear()
            return True

    results: dict[str, bool] = {}
    for label, on_purpose in (("an answer that the network loses", False), ("a reply that the case loses", True)):
        with scene(work, "purpose" if on_purpose else "network") as item, contextlib.ExitStack() as stack:
            _, digest = reviewed(item)
            if on_purpose:
                item.stand_in.lose_replies = First({"OverwriteParameter"})
            else:
                stack.enter_context(mock.patch.object(StandInHandler, "reply", reply))
            start_at = len(item.stand_in.raw_requests)
            code = run_apply(item, digest)
            puts = [name for action, name in item.stand_in.raw_requests[start_at:] if action == "PutParameter"]
            again = {name for name in puts if puts.count(name) > 1}
            versions = {name: item.stand_in.versions[name] for name in item.names}
            twice = {name for name, version in versions.items() if version != 2}
            results[f"{label}: the client sends that write again"] = bool(again) and twice <= again
            results[f"{label}: the apply finishes"] = code == wrapper.DONE
            results[f"{label}: {'two writes' if on_purpose else 'one write'} of that parameter and one of each other"] = (
                sorted(versions[name] for name in twice) == [3] * on_purpose
            )
    return results


def case_an_interrupted_proof_create_reports_its_name_and_run_id(work: Path) -> dict[str, bool]:
    """SIGTERM while the throwaway create has no answer: the create is tracked from dispatch to acknowledgement, so the report names the exact proof name and
    run ID even though the read-back found nothing yet; the create lands afterwards."""
    run_id = "e1f20314"
    name = proof.proof_name(run_id, PROJECT)
    results: dict[str, bool] = {}
    with StandIn() as stand_in, cleaned_up() as at_end:
        stand_in.stalled = {"CreateParameter"}
        out = work / "proof_create_signal"
        out.mkdir(parents=True)
        environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")} | {"PYTHONPATH": str(REPO)}
        command = [sys.executable, "-c", PROOF_CHILD, stand_in.endpoint, str(out), run_id]
        child = launched(at_end, "the proof", lambda: start(command, REPO, environment, new_session=True))
        time.sleep(4)
        results["the proof was running when the signal came"] = signal_while_running(child, signal.SIGTERM)
        output = ""
        with contextlib.suppress(TimeoutExpired):
            stdout, stderr = child.communicate(timeout=90)
            output = f"{stdout}\n{stderr}"
        stand_in.released.set()
        deadline = time.monotonic() + 15
        while name not in stand_in.values and time.monotonic() < deadline:
            time.sleep(0.2)
        results["the stalled create landed after the proof was gone"] = name in stand_in.values
        results["the report names the exact proof name"] = name in output
        results["the report names the run ID that reconciles it"] = f"--run-id {run_id}" in output
        results["the proof folder is deleted"] = not (out / f"proof_{run_id}").exists()
    return results


def case_the_proof_bounds_setup_requests_and_removal_by_its_deadline(work: Path) -> dict[str, bool]:
    """A slow setup, a client that takes most of the time that is left, and a slow folder removal each stay inside the one deadline, and the folder is gone."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    real_copy = shutil.copy

    def slow_copy(source: Any, destination: Any, **options: Any) -> Any:
        time.sleep(1.5)
        return real_copy(source, destination, **options)

    with StandIn() as stand_in, mock.patch.object(proof.shutil, "copy", slow_copy):
        out = work / "slow_setup"
        out.mkdir(parents=True)
        started = time.monotonic()
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            "f2031425",
            ACCOUNT,
            environment,
            report=lambda line: None,
            seconds=3.5,
        )
        elapsed = time.monotonic() - started
        time.sleep(4)
        results["a slow setup: the run stays inside its deadline"] = elapsed <= 3.5 + 0.4
        results["a slow setup: the run reports that it did not reach the end"] = checks.get("the proof ran to the end") is False
        results["a slow setup: no folder is left, also after the slow copy would have ended"] = not (out / "proof_f2031425").exists()
    with StandIn() as stand_in:
        stand_in.stalled = {"GetParameter"}
        budget = proof.Budget(4)

        def build_slowly(connection: proof.Connection, seconds: float | None = None) -> Any:
            time.sleep(2.3)
            return proof.ssm_client(connection, seconds)

        api = proof.Api(proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), budget, build_slowly)
        started = time.monotonic()
        with contextlib.suppress(wrapper.MetadataApplyError):
            api("get_parameter", Name=proof.proof_name("a3041526", PROJECT))
        results["a client build plus the request wait stay inside the time that the call was given (2.4 s)"] = time.monotonic() - started <= 2.4 + 0.25
        stand_in.released.set()
    real_rmtree = shutil.rmtree

    def slow_rmtree(path: Any, *arguments: Any, **options: Any) -> Any:
        time.sleep(4)
        return real_rmtree(path, *arguments, **options)

    with StandIn() as stand_in, mock.patch.object(proof.shutil, "rmtree", slow_rmtree):
        stand_in.stalled = {"GetParameter"}
        out = work / "slow_removal"
        out.mkdir(parents=True)
        started = time.monotonic()
        proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            out,
            "b4051627",
            ACCOUNT,
            environment,
            report=lambda line: None,
            seconds=6,
        )
        results["a slow folder removal stays inside the deadline"] = time.monotonic() - started <= 6 + 0.5
        stand_in.released.set()
    folder = work / "scan"
    folder.mkdir()
    (folder / "one.txt").write_text("x")
    expired = proof.Budget(0.05)
    time.sleep(0.2)
    try:
        proof.holders(folder, "value", "", expired)
        scanned = True
    except wrapper.MetadataApplyError:
        scanned = False
    results["a scan of the folder past the deadline does not run"] = not scanned
    return results


def case_the_proof_survives_a_malformed_reply(work: Path) -> dict[str, bool]:
    """HTTP 200 with an empty body from Parameter Store, during the run and during the cleanup: the proof returns its checks, records the failed ownership read
    and still deletes its folder. An account check that is answered in another form or fails in any way is a refusal, and a create whose answer cannot be parsed
    is settled by the read back. A run ID with a trailing newline is no run ID."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    with StandIn() as stand_in:
        stand_in.bare_replies = {"GetParameter"}
        out = work / "bare"
        out.mkdir(parents=True)
        try:
            checks = proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
                out,
                "c5061728",
                ACCOUNT,
                environment,
                report=lambda line: None,
                seconds=20,
            )
            raised = False
        except Exception:
            checks, raised = {}, True
        results["the proof returns its checks"] = not raised
        results["the proof records that it did not reach the end"] = checks.get("the proof ran to the end") is False
        results["the failed ownership read is recorded"] = checks.get("cleanup: the throwaway parameter is gone") is False
        results["the folder is deleted"] = not (out / "proof_c5061728").exists()

    def answering(answer: Callable[..., Any]) -> Callable[[float], Any]:
        return lambda seconds: mock.Mock(get_caller_identity=answer)

    private = "SENTINEL-in-an-answer"
    for label, answer in {
        "no account": lambda: {},
        "a text": lambda: private,
        "an account that is a number": lambda: {"Account": int(ACCOUNT)},
        "a ValueError": raising(ValueError(private)),
    }.items():
        try:
            proof.verify_account(proof.Budget(10), ACCOUNT, answering(answer))
            outcome = "accepted"
        except wrapper.MetadataApplyError as error:
            outcome = str(error)
        except Exception as error:
            outcome = f"unhandled {type(error).__name__}"
        results[f"an account check answered with {label} is refused"] = outcome.startswith("the account check failed") and private not in outcome

    def unparsable_create(connection: proof.Connection, seconds: float | None = None) -> Any:
        client = proof.ssm_client(connection, seconds)

        def unparsed(answer: Any) -> Any:
            raise ValueError(private)

        client.put_parameter = changed_call(client.put_parameter, unparsed)
        return client

    with StandIn() as stand_in:
        api = proof.Api(proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), proof.Budget(30), unparsable_create)
        name = proof.proof_name("c5061729", PROJECT)
        try:
            proof.create_throwaway(api, name, proof.proof_value("c5061729"))
            outcome = "settled"
        except Exception as error:
            outcome = type(error).__name__
        results["a create whose answer cannot be parsed is settled by the read back"] = outcome == "settled" and name in stand_in.values
    try:
        proof.proof_name("a1b2c3d4\n", PROJECT)
        accepted = True
    except wrapper.MetadataApplyError:
        accepted = False
    results["a run ID with a trailing newline is refused"] = not accepted
    return results


def case_a_state_terraform_cannot_load_is_not_verified(work: Path) -> dict[str, bool]:
    """Every state field that Terraform requires is checked with its type, and a state is verified only when Terraform itself lists it. An apply whose private
    state Terraform cannot load publishes nothing."""
    results: dict[str, bool] = {}
    with scene(work, "loadable") as item:
        _, digest = reviewed(item)
        results["the apply finishes"] = run_apply(item, digest) == wrapper.DONE
        state_path = item.folder / "terraform.tfstate"
        good = state_path.read_text()

        def first(doc: dict[str, Any]) -> dict[str, Any]:
            return next(e for e in doc["resources"] if e["type"] == "aws_ssm_parameter")["instances"][0]

        variants: dict[str, Callable[[dict[str, Any]], None]] = {
            "an instance schema_version that is text": lambda doc: first(doc).update({"schema_version": "invalid"}),
            "an instance without a schema_version": lambda doc: first(doc).pop("schema_version"),
            "private data that is a number": lambda doc: first(doc).update({"private": 5}),
            "dependencies that are text": lambda doc: first(doc).update({"dependencies": "x"}),
            "sensitive attributes that are text": lambda doc: first(doc).update({"sensitive_attributes": "x"}),
            "an identity schema version that is text": lambda doc: first(doc).update({"identity_schema_version": "x"}),
            "a serial that is text": lambda doc: doc.update({"serial": "x"}),
            "a lineage that is a number": lambda doc: doc.update({"lineage": 5}),
            "a Terraform version that no Terraform can parse": lambda doc: doc.update({"terraform_version": "not a version"}),
        }
        for label, change in variants.items():
            document = json.loads(good)
            change(document)
            state_path.write_text(json.dumps(document))
            results[f"{label}: the state is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED
        state_path.write_text(good)
        results["the unchanged state is verified again"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
    with scene(work, "unloadable_apply") as item:
        stub = item.base / "stub"
        stub.mkdir()
        script = stub / "terraform"
        script.write_text(
            f"""#!{sys.executable}
import json, subprocess, sys
code = subprocess.call([{shutil.which("terraform")!r}, *sys.argv[1:]])
state = next((a.removeprefix("-state=") for a in sys.argv if a.startswith("-state=")), None)
if code == 0 and "apply" in sys.argv[1:3] and state:
    document = json.load(open(state))
    document["terraform_version"] = "not a version"
    open(state, "w").write(json.dumps(document))
raise SystemExit(code)
"""
        )
        script.chmod(0o755)
        broken = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        lines: list[str] = []
        code = run_apply(item, digest, root=broken, report=lines.append)
        results["an apply whose state Terraform cannot load fails"] = code == wrapper.FAILED
        results["an apply whose state Terraform cannot load publishes nothing"] = not (item.folder / "terraform.tfstate").exists()
        results["an apply whose state Terraform cannot load reports no success"] = not any(line.startswith("applied") for line in lines)
    return results


def case_local_cleanup_finishes_before_the_publish(work: Path) -> dict[str, bool]:
    """A folder named ``errored.tfstate`` in the root folder cannot be removed like the file it stands for: the run fails before the atomic replace, so nothing
    is published and no success is reported."""
    with scene(work, "errored_folder") as item:
        _, digest = reviewed(item)
        (item.folder / "errored.tfstate").mkdir()
        (item.folder / "errored.tfstate" / "kept").write_text("not the wrapper's to remove\n")
        lines: list[str] = []
        outcome = "done"
        try:
            outcome = "done" if run_apply(item, digest, report=lines.append) == wrapper.DONE else "failed"
        except wrapper.MetadataApplyError:
            outcome = "failed"
        except Exception as error:
            outcome = type(error).__name__
        return {
            "the run fails with the wrapper's own error": outcome == "failed",
            "nothing is published": not (item.folder / "terraform.tfstate").exists(),
            "no success is reported": not any(line.startswith("applied") for line in lines),
            "no staging file is left": not list(item.folder.glob(".terraform.tfstate.*.publish")),
            "the folder that is not the wrapper's is untouched": (item.folder / "errored.tfstate" / "kept").is_file(),
        }


def case_the_proof_names_an_unconfirmed_parameter(work: Path) -> dict[str, bool]:
    """A server error on the create is uncertain, and whatever keeps the cleanup from confirming the deletion (a late create, a refused delete, no time left),
    the report names the exact parameter and the run ID."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}

    def run(label: str, run_id: str, prepare: Callable[[StandIn], None], patch: Any = None) -> tuple[dict[str, bool], str, str]:
        name = proof.proof_name(run_id, PROJECT)
        report: list[str] = []
        with StandIn() as stand_in, patch or contextlib.nullcontext():
            prepare(stand_in)
            out = work / f"unconfirmed_{label}"
            out.mkdir(parents=True)
            checks = proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
                out,
                run_id,
                ACCOUNT,
                environment,
                report=report.append,
                seconds=40,
            )
        return checks, "\n".join(report), name

    def server_error(stand_in: StandIn) -> None:
        stand_in.server_errors = {"CreateParameter"}

    checks, text, name = run("server_error", "a1a2a3a4", server_error)
    results["a server error on the create: the outcome is not settled"] = checks.get("the create outcome is settled") is False
    results["a server error on the create: the report names the parameter"] = name in text
    results["a server error on the create: the report names the run ID"] = "--run-id a1a2a3a4" in text

    def refused_delete(stand_in: StandIn) -> None:
        stand_in.denied = {"DeleteParameter", "OverwriteParameter"}

    checks, text, name = run("refused_delete", "b1b2b3b4", refused_delete)
    results["a refused delete: the report names the parameter"] = name in text
    results["a refused delete: the report names the run ID"] = "--run-id b1b2b3b4" in text

    def no_time(budget: proof.Budget) -> float:
        raise proof.BudgetExhausted("the deadline of the proof has passed")

    def deny_writes(stand_in: StandIn) -> None:
        stand_in.denied = {"OverwriteParameter"}

    checks, text, name = run("no_time", "c1c2c3c4", deny_writes, mock.patch.object(proof.Budget, "cleanup_step", no_time))
    results["no time left for the cleanup: the report names the parameter"] = name in text
    results["no time left for the cleanup: the report names the run ID"] = "--run-id c1c2c3c4" in text
    report: list[str] = []
    with StandIn() as stand_in:
        out = work / "unconfirmed_clean"
        out.mkdir(parents=True)
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, "d1d2d3d4", ACCOUNT, environment, report=report.append
        )
    results["a confirmed deletion: no such report"] = checks.get("cleanup: the throwaway parameter is gone") is True and "--run-id" not in "\n".join(report)
    return results


PROOF_MARKER_CHILD = """
import os, signal, sys, time
from pathlib import Path
from scripts.infrastructure import secret_metadata_proof as p
real = Path.write_text
def interrupted(path, *arguments, **options):
    if path.name == p.MARKER:
        os.kill(os.getpid(), signal.SIGTERM)
        time.sleep(5)
    return real(path, *arguments, **options)
Path.write_text = interrupted
connection = p.Connection(region="us-west-2", project="healthcare_hai_prediction", endpoint=sys.argv[1])
p.run_proof(connection, Path(sys.argv[2]), sys.argv[3], "111122223333", dict(os.environ), report=lambda line: print(line, flush=True))
"""


def case_the_proof_folder_cleanup_is_armed_at_once(work: Path) -> dict[str, bool]:
    """SIGTERM after the proof folder exists and before its marker file is written: the folder is deleted all the same. A folder that was there before the run
    and carries no marker is not the proof's to delete."""
    results: dict[str, bool] = {}
    with StandIn() as stand_in, cleaned_up() as at_end:
        out = work / "proof_marker_signal"
        out.mkdir(parents=True)
        environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")} | {"PYTHONPATH": str(REPO)}
        command = [sys.executable, "-c", PROOF_MARKER_CHILD, stand_in.endpoint, str(out), "e1e2e3e4"]
        child = launched(at_end, "the proof", lambda: start(command, REPO, environment, new_session=True))
        output = ""
        with contextlib.suppress(TimeoutExpired):
            stdout, stderr = child.communicate(timeout=90)
            output = f"{stdout}\n{stderr}"
        results["the signal arrived before the marker was written"] = "the proof stopped with KeyboardInterrupt" in output
        results["the proof folder is deleted"] = not (out / "proof_e1e2e3e4").exists()
        foreign = work / "proof_foreign"
        kept = foreign / "proof_f1f2f3f4"
        kept.mkdir(parents=True)
        (kept / "someone_elses.txt").write_text("keep\n")
        with mock.patch.object(Path, "write_text", mock.Mock(side_effect=PermissionError("no marker"))):
            proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
                foreign,
                "f1f2f3f4",
                ACCOUNT,
                {},
                report=lambda line: None,
                seconds=10,
            )
        results["a folder that was there before the run without a marker is kept"] = (kept / "someone_elses.txt").is_file()
    return results


def stand_in_client(endpoint: str) -> Callable[[Mapping[str, str], str], Any]:
    """In place of the project profile's clients: the same services on the stand-in, with dummy credentials."""

    def client(settings: Mapping[str, str], service: str) -> Any:
        import boto3

        session: Any = boto3.Session(
            aws_access_key_id=secret_store.STAND_IN_CREDENTIAL, aws_secret_access_key=secret_store.STAND_IN_CREDENTIAL, region_name=settings["aws_region"]
        )
        return session.client(service, endpoint_url=endpoint, config=Config(connect_timeout=5, read_timeout=15, retries={"total_max_attempts": 1}))

    return client


def quiet_deployment(stand_in: StandIn) -> None:
    """The host group at zero and an idle cluster, with every call allowed and every answer complete."""
    stand_in.denied = set()
    stand_in.groups = {GROUP_NAME: (0, ())}
    stand_in.clusters = {CLUSTER_NAME: (0, 0)}
    if isinstance(stand_in, PartialAnswers):
        stand_in.complete()


def changed_call(real: Callable[..., Any], change: Callable[[Any], Any]) -> Callable[..., Any]:
    """The client operation with its answer passed through ``change``."""
    return lambda **arguments: change(real(**arguments))


def run_command_apply(
    item: Scene,
    digest: str | None,
    settings: Mapping[str, str] | None = None,
    after_apply: Callable[[], None] | None = None,
    before_plan: Callable[[], None] | None = None,
    apply_seconds: float | None = None,
    alter: Mapping[str, Callable[[Any], Any]] | None = None,
    stdout: io.StringIO | None = None,
    command: Sequence[str] | None = None,
) -> tuple[int, str, list[str]]:
    """``secret_metadata_apply apply`` (plan when digest is None, or the arguments ``command``) against the stand-in: the exit code, everything it printed
    and the Terraform subcommands that it ran. ``before_plan`` runs before ``terraform plan`` starts, which is after the versions were recorded, and
    ``after_apply`` as soon as ``terraform apply`` has ended; either may raise ``KeyboardInterrupt`` as a signal at that moment would. ``apply_seconds``
    shortens the deadline of ``terraform apply``. ``alter`` gives, by client operation, a function that takes the client's answer and returns another one or
    raises. ``stdout`` takes the place of standard output. An exit that is raised gives the status that the process would end with, and any other exception that
    the command does not handle gives exit code ``UNHANDLED`` and its type in the text."""
    ran: list[str] = []
    real = wrapper.run_command

    def recording(program: str, arguments: Any, **options: Any) -> Any:
        subcommand = next(argument for argument in arguments if not argument.startswith("-"))
        if program == "terraform":
            if subcommand == "plan" and before_plan is not None:
                before_plan()
            ran.append(subcommand)
            if subcommand == "apply" and apply_seconds is not None:
                options["timeout"] = apply_seconds
        result = real(program, arguments, **options)
        if program == "terraform" and subcommand == "apply" and after_apply is not None:
            after_apply()
        return result

    printed = io.StringIO()
    connect = stand_in_client(item.stand_in.endpoint)

    def altered(given: Mapping[str, str], service: str) -> Any:
        client = connect(given, service)
        for operation, change in (alter or {}).items():
            if hasattr(client, operation):
                setattr(client, operation, changed_call(getattr(client, operation), change))
        return client

    with (
        mock.patch.object(wrapper, "render_inputs", lambda env_file, managed_key: (item.root, dict(settings or item.deployment))),
        mock.patch.object(wrapper, "aws_client", altered),
        mock.patch.object(wrapper, "run_command", recording),
        mock.patch.dict(os.environ, {wrapper.CONFIRM_VARIABLE: wrapper.confirm_word(PROJECT)}),
        contextlib.redirect_stdout(stdout or printed),
        contextlib.redirect_stderr(printed),
    ):
        try:
            code = wrapper.main(command or (["plan"] if digest is None else ["apply", "--digest", digest]))
        except SystemExit as stopped:
            code = stopped.code if isinstance(stopped.code, int) else int(stopped.code is not None)
        except BaseException as error:
            code = UNHANDLED
            printed.write(f"unhandled {type(error).__name__}\n")
    return code, printed.getvalue(), ran


def case_only_a_quiet_deployment_is_applied(work: Path) -> dict[str, bool]:
    """The apply command is refused with exit 2, before any Terraform command and with nothing but the two reads sent, unless the host group has desired and
    in-service capacity 0 and the cluster has no running and no pending task. A group or cluster that is absent or cannot be read refuses too."""
    results: dict[str, bool] = {}
    with scene(work, "quiet") as item:
        _, digest = reviewed(item)
        stand_in = item.stand_in

        def trial(label: str, reason: str, change: Callable[[StandIn], None]) -> None:
            quiet_deployment(stand_in)
            change(stand_in)
            start_at = len(stand_in.raw_requests)
            code, text, ran = run_command_apply(item, digest)
            sent = {action for action, _ in stand_in.raw_requests[start_at:]}
            results[f"{label}: the apply is refused with exit 2"] = code == 2
            results[f"{label}: the refusal gives the reason"] = reason in text
            results[f"{label}: no Terraform command ran"] = ran == []
            results[f"{label}: only the read-only checks were sent"] = bool(sent) and sent <= {"DescribeAutoScalingGroups", "DescribeClusters"}

        trial("a host is requested", "desired capacity 1", lambda s: s.groups.update({GROUP_NAME: (1, ())}))
        trial("a host is in service", "1 instance(s) in service", lambda s: s.groups.update({GROUP_NAME: (0, ("InService",))}))
        trial("a task is running", "1 running", lambda s: s.clusters.update({CLUSTER_NAME: (1, 0)}))
        trial("a task is pending", "1 pending", lambda s: s.clusters.update({CLUSTER_NAME: (0, 1)}))
        trial("no host group of that name", f"the host group {GROUP_NAME} was not found", lambda s: s.groups.clear())
        trial("no cluster of that name", f"the cluster {CLUSTER_NAME} was not found", lambda s: s.clusters.clear())
        trial("the host group cannot be read", "the host group could not be read", lambda s: s.denied.add("DescribeAutoScalingGroups"))
        trial("the cluster cannot be read", "the cluster could not be read", lambda s: s.denied.add("DescribeClusters"))
        quiet_deployment(stand_in)
        code, text, _ = run_command_apply(item, digest, settings={**item.deployment, "project_name": "another_project", "environment": "prod"})
        results["the group name comes from the deployment settings"] = code == 2 and ("DescribeAutoScalingGroups", "another_project_host_prod") in (
            stand_in.raw_requests
        )
        stand_in.groups["another_project_host_prod"] = (0, ())
        code, text, _ = run_command_apply(item, digest, settings={**item.deployment, "project_name": "another_project", "environment": "prod"})
        results["the cluster name comes from the deployment settings"] = code == 2 and "another_project_cluster_prod" in stand_in.cluster_requests
        quiet_deployment(stand_in)
        results["nothing was written by the refused runs"] = item.terraform_puts() == 0 and not (item.folder / "terraform.tfstate").exists()
        code, text, ran = run_command_apply(item, digest)
        results["a quiet deployment is applied"] = code == 0 and "apply" in ran and wrapper.read_state(item.root).status == wrapper.VERIFIED
    return results


def case_a_version_that_did_not_rise_exactly_once_is_reported(work: Path) -> dict[str, bool]:
    """The apply command records every parameter's version with DescribeParameters before the first value is read and compares it afterwards: an imported
    parameter must have risen by exactly 1 and one the state already owned not at all. Anything else is named with its two versions and exits 1; a clean state
    is published all the same."""
    results: dict[str, bool] = {}
    advice = "rewrite it with the project's secret setup path"
    rotated, still = secret_store.POSTGRES_PASSWORD, secret_store.REDIS_PASSWORD
    foreign = "SENTINEL-written-by-someone-else"

    def named(item: Scene, text: str) -> list[str]:
        return [name for name in item.names if f"{name}: version" in text]

    with scene(work, "version_clean") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        item.stand_in.denied = {"DescribeParameters"}
        code, text, ran = run_command_apply(item, digest)
        results["versions unreadable before the apply: refused with exit 2"] = code == 2 and "the parameter versions could not be read" in text
        results["versions unreadable before the apply: no plan or apply ran"] = not {"plan", "apply"} & set(ran)
        results["versions unreadable before the apply: nothing was written"] = item.terraform_puts() == 0
        item.stand_in.denied = set()
        start_at = len(item.stand_in.raw_requests)
        code, text, _ = run_command_apply(item, digest)
        actions = [action for action, _ in item.stand_in.raw_requests[start_at:]]
        first_read = actions.index("GetParameter") if "GetParameter" in actions else 0
        results["the versions are recorded before the first value is read"] = "DescribeParameters" in actions[:first_read]
        results["every version rose once: the apply is done"] = code == 0 and named(item, text) == []
        _, again = reviewed(item)
        code, text, _ = run_command_apply(item, again)
        results["a repeat apply that writes nothing is done"] = code == 0 and named(item, text) == [] and set(item.stand_in.versions.values()) == {2}
        _, third = reviewed(item)
        code, text, _ = run_command_apply(item, third, after_apply=lambda: item.stand_in.versions.update({rotated: 3}))
        results["a write to a parameter that the state already owns: exit 1 and it alone is named"] = (
            code == 1 and named(item, text) == [rotated] and f"{rotated}: version 2 before the apply, 3 after it" in text
        )
    with scene(work, "version_rotated") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        item.stand_in.writes_before = {rotated: foreign}
        code, text, _ = run_command_apply(item, digest)
        results["a write by someone else: the apply exits 1"] = code == 1
        results["a write by someone else: the parameter is named with its two versions"] = f"{rotated}: version 1 before the apply, 3 after it" in text
        results["a write by someone else: the owner is told to rewrite it"] = advice in text
        results["a write by someone else: no other parameter is named"] = named(item, text) == [rotated]
        results["a write by someone else: no value is printed"] = foreign not in text and not any(value in text for value in item.sentinels.values())
        results["a write by someone else: the clean state is published"] = wrapper.read_state(item.root).status == wrapper.VERIFIED
    with scene(work, "version_still") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        item.stand_in.unversioned_names = {still}
        code, text, _ = run_command_apply(item, digest)
        results["a version that did not rise: the apply exits 1"] = code == 1
        results["a version that did not rise: the parameter is named with its two versions"] = f"{still}: version 1 before the apply, 1 after it" in text
        results["a version that did not rise: no other parameter is named"] = named(item, text) == [still]
    with scene(work, "version_unread") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        code, text, _ = run_command_apply(item, digest, after_apply=lambda: item.stand_in.denied.add("DescribeParameters"))
        results["versions unreadable after the apply: the apply exits 1"] = code == 1
        results["versions unreadable after the apply: the reason is given"] = "the parameter versions could not be read after the apply" in text
        results["versions unreadable after the apply: the clean state is published"] = wrapper.read_state(item.root).status == wrapper.VERIFIED
    with scene(work, "version_failed") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        item.stand_in.refused_names = {still}
        item.stand_in.writes_before = {rotated: foreign}
        code, text, _ = run_command_apply(item, digest)
        rewritten = item.stand_in.versions.get(rotated) == 3
        results["a failed apply: it exits 1 and publishes nothing"] = code == 1 and not (item.folder / "terraform.tfstate").exists()
        results["a failed apply: a parameter that rose twice is named as written by someone else"] = (
            rewritten and f"{rotated}: version 1 before the apply, 3 after it, so it was written by someone else" in text
        )
        results["a failed apply: every parameter is named, because no outcome is known"] = named(item, text) == item.names
        results["a failed apply: a parameter whose version did not move is named as unknown"] = (
            f"{still}: version 1 before the apply, 1 after it. The apply did not finish, so the outcome is unknown" in text
        )
    return results


def case_only_the_exact_state_record_is_verified(work: Path) -> dict[str, bool]:
    """The whole state document is compared with the record that the root writes: any other value of any member, nested ones and the provider's private data
    included, is not verified, and an apply that produces one publishes nothing. The order of the resources' instances and of the check results is free."""
    results: dict[str, bool] = {}
    with scene(work, "record") as item:
        _, digest = reviewed(item)
        results["the apply finishes"] = run_apply(item, digest) == wrapper.DONE
        state_path = item.folder / "terraform.tfstate"
        good = state_path.read_text()

        def first(doc: dict[str, Any]) -> dict[str, Any]:
            found: dict[str, Any] = doc["resources"][0]["instances"][0]
            return found

        def values(doc: dict[str, Any]) -> dict[str, Any]:
            found: dict[str, Any] = first(doc)["attributes"]
            return found

        def resource_check(doc: dict[str, Any]) -> dict[str, Any]:
            found: dict[str, Any] = next(entry for entry in doc["check_results"] if entry["object_kind"] == "resource")
            return found

        variants: dict[str, Callable[[dict[str, Any]], object]] = {
            "a write-only value that is a list": lambda doc: values(doc).update({"value_wo": []}),
            "a write-only value that is an empty string": lambda doc: values(doc).update({"value_wo": ""}),
            "a value that is a list": lambda doc: values(doc).update({"value": []}),
            "a value that is null": lambda doc: values(doc).update({"value": None}),
            "an insecure value that is an empty string": lambda doc: values(doc).update({"insecure_value": ""}),
            "an insecure value that is false": lambda doc: values(doc).update({"insecure_value": False}),
            "a Project tag that is a list": lambda doc: values(doc)["tags_all"].update({"Project": [PROJECT]}),
            "a Project tag of another project": lambda doc: values(doc)["tags_all"].update({"Project": "another_project"}),
            "a tag that the root does not set": lambda doc: values(doc)["tags_all"].update({"Owner": "x"}),
            "a resource tag": lambda doc: values(doc).update({"tags": {"Owner": "x"}}),
            "a description": lambda doc: values(doc).update({"description": "x"}),
            "an allowed pattern": lambda doc: values(doc).update({"allowed_pattern": "x"}),
            "an overwrite flag": lambda doc: values(doc).update({"overwrite": True}),
            "another key": lambda doc: values(doc).update({"key_id": "alias/other"}),
            "the data key while the key input is off": lambda doc: values(doc).update({"key_id": DATA_KEY}),
            "another tier": lambda doc: values(doc).update({"tier": "Advanced"}),
            "another data type": lambda doc: values(doc).update({"data_type": "aws:ec2:image"}),
            "another region": lambda doc: values(doc).update({"region": "eu-west-1"}),
            "an ARN of another account": lambda doc: values(doc).update({"arn": values(doc)["arn"].replace(ACCOUNT, "999988887777")}),
            "a parameter version that is text": lambda doc: values(doc).update({"version": "2"}),
            "a write-only version that is a decimal": lambda doc: values(doc).update({"value_wo_version": 1.0}),
            "an attribute that is absent": lambda doc: values(doc).pop("allowed_pattern"),
            "an extra member under identity": lambda doc: first(doc)["identity"].update({"extra": "x"}),
            "an identity of another account": lambda doc: first(doc)["identity"].update({"account_id": OTHER_ACCOUNT}),
            "an identity of another name": lambda doc: first(doc)["identity"].update({"name": "/another"}),
            "provider private data": lambda doc: first(doc).update({"private": base64.b64encode(b"placeholder").decode()}),
            "a dependency that the root does not have": lambda doc: first(doc)["dependencies"].append("module.other.terraform_data.x"),
            "no sensitive paths": lambda doc: first(doc).update({"sensitive_attributes": []}),
            "a schema version of another resource version": lambda doc: first(doc).update({"schema_version": 7}),
            "create before destroy": lambda doc: first(doc).update({"create_before_destroy": True}),
            "an extra member under check_results": lambda doc: resource_check(doc).update({"extra": "x"}),
            "an extra member under a checked object": lambda doc: resource_check(doc)["objects"][0].update({"failure_messages": ["x"]}),
            "a check result that failed": lambda doc: resource_check(doc).update({"status": "fail"}),
            "a check result of something else": lambda doc: doc["check_results"].append(
                {"object_kind": "check", "config_addr": "check.x", "status": "pass", "objects": []}
            ),
            "no check results": lambda doc: doc.update({"check_results": None}),
            "a format version that is a decimal": lambda doc: doc.update({"version": 4.0}),
        }
        for label, change in variants.items():
            document = json.loads(good)
            change(document)
            state_path.write_text(json.dumps(document))
            results[f"{label}: the state is not verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.FAILED
        reordered = json.loads(good)
        reordered["check_results"].reverse()
        resource_check(reordered)["objects"].reverse()
        reordered["resources"][0]["instances"].reverse()
        state_path.write_text(json.dumps(reordered))
        results["the same record in another order is verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
        state_path.write_text(good)
        results["the unchanged state is verified again"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
    with scene(work, "record_apply") as item:
        stub = item.base / "stub"
        stub.mkdir()
        script = stub / "terraform"
        script.write_text(
            f"""#!{sys.executable}
import json, subprocess, sys
code = subprocess.call([{shutil.which("terraform")!r}, *sys.argv[1:]])
state = next((a.removeprefix("-state=") for a in sys.argv if a.startswith("-state=")), None)
if code == 0 and "apply" in sys.argv[1:3] and state:
    document = json.load(open(state))
    document["resources"][0]["instances"][0]["private"] = "cGxhY2Vob2xkZXI="
    open(state, "w").write(json.dumps(document))
raise SystemExit(code)
"""
        )
        script.chmod(0o755)
        altered = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        lines: list[str] = []
        code = run_apply(item, digest, root=altered, report=lines.append)
        results["an apply whose state holds private data fails"] = code == wrapper.FAILED
        results["an apply whose state holds private data publishes nothing"] = not (item.folder / "terraform.tfstate").exists()
        results["an apply whose state holds private data reports no success"] = not any(line.startswith("applied") for line in lines)
    return results


def case_the_proof_takes_only_a_folder_that_it_created(work: Path) -> dict[str, bool]:
    """The proof owns its folder only once its own exclusive create has succeeded. A folder that another writer makes just before, or that was there without
    the proof's marker, is refused untouched: nothing is written into it, nothing is deleted and no request is sent. A signal that arrives as the folder is
    made waits until the ownership is recorded, and a marked folder of an earlier run is taken again."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    real_mkdir = Path.mkdir

    def untouched(label: str, folder: Path, stand_in: StandIn, checks: Mapping[str, bool]) -> None:
        results[f"{label}: its file is kept"] = (folder / "keep.txt").is_file()
        results[f"{label}: nothing is written into it"] = folder.is_dir() and sorted(path.name for path in folder.iterdir()) == ["keep.txt"]
        results[f"{label}: no request reached Parameter Store"] = stand_in.raw_requests == []
        results[f"{label}: the proof says that it did not run"] = checks.get("the proof ran to the end") is False

    raced = work / "proof_race" / "proof_a6b7c8d1"
    done: list[bool] = []

    def racing(path: Path, *arguments: Any, **options: Any) -> None:
        if path == raced and not done:
            done.append(True)
            real_mkdir(path, parents=True)
            (path / "keep.txt").write_text("another writer's file\n")
        real_mkdir(path, *arguments, **options)

    raced.parent.mkdir(parents=True)
    with StandIn() as stand_in:
        with mock.patch.object(Path, "mkdir", racing):
            checks = proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
                raced.parent,
                "a6b7c8d1",
                ACCOUNT,
                environment,
                report=lambda line: None,
            )
        untouched("a folder another writer made just before", raced, stand_in, checks)
    existing = work / "proof_existing" / "proof_a6b7c8d2"
    existing.mkdir(parents=True)
    (existing / "keep.txt").write_text("another writer's file\n")
    with StandIn() as stand_in:
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            existing.parent,
            "a6b7c8d2",
            ACCOUNT,
            environment,
            report=lambda line: None,
        )
        untouched("an existing folder without the marker", existing, stand_in, checks)
    signalled = work / "proof_mkdir_signal" / "proof_a6b7c8d3"
    signalled.parent.mkdir(parents=True)
    sent: list[bool] = []

    def interrupted(path: Path, *arguments: Any, **options: Any) -> None:
        real_mkdir(path, *arguments, **options)
        if path == signalled and not sent:
            sent.append(True)
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(1)

    stopped = False
    previous = signal.signal(signal.SIGTERM, lambda *_: None)
    try:
        with StandIn() as stand_in, mock.patch.object(Path, "mkdir", interrupted):
            try:
                proof.run_proof(
                    proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
                    signalled.parent,
                    "a6b7c8d3",
                    ACCOUNT,
                    environment,
                    report=lambda line: None,
                )
            except KeyboardInterrupt:
                stopped = True
            results["a signal as the folder is made: the run is stopped by it"] = bool(sent) and stopped
            results["a signal as the folder is made: nothing was created in Parameter Store"] = stand_in.changed() == []
    finally:
        signal.signal(signal.SIGTERM, previous)
    results["a signal as the folder is made: the folder is deleted"] = not signalled.exists()
    marked = work / "proof_marked" / "proof_a6b7c8d4"
    marked.mkdir(parents=True)
    (marked / proof.MARKER).write_text("the folder of an earlier run\n")
    with StandIn() as stand_in:
        checks = proof.run_proof(
            proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint),
            marked.parent,
            "a6b7c8d4",
            ACCOUNT,
            environment,
            report=lambda line: None,
        )
        results["a marked folder of an earlier run: the proof runs in it"] = checks.get("the direct apply finishes") is True
        results["a marked folder of an earlier run: the folder is deleted"] = not marked.exists()
    return results


def case_a_value_the_proof_does_not_own_is_left_to_the_ownership_checked_rerun(work: Path) -> dict[str, bool]:
    """A foreign value at the reserved name, or a delete that was refused: the report keeps the exact name and the run ID, points to the rerun that checks
    ownership and never suggests a deletion by hand."""
    environment = {key: value for key, value in os.environ.items() if key not in ("AWS_PROFILE", "TF_LOG", "TF_LOG_PATH")}
    results: dict[str, bool] = {}
    for label, run_id, foreign in (("a foreign value", "b6c7d8e9", True), ("a refused delete", "b6c7d8ea", False)):
        name = proof.proof_name(run_id, PROJECT)
        report: list[str] = []
        with StandIn(values={name: "SENTINEL-of-somebody-else"} if foreign else None) as stand_in:
            if not foreign:
                stand_in.denied = {"DeleteParameter", "OverwriteParameter"}
            out = work / f"proof_report_{run_id}"
            out.mkdir(parents=True)
            proof.run_proof(
                proof.Connection(region="us-west-2", project=PROJECT, endpoint=stand_in.endpoint), out, run_id, ACCOUNT, environment, report=report.append
            )
            if foreign:
                results[f"{label}: it is left as it was"] = stand_in.values.get(name) == "SENTINEL-of-somebody-else"
                results[f"{label}: no delete was sent"] = not [action for action, _ in stand_in.raw_requests if action == "DeleteParameter"]
        text = "\n".join(report)
        results[f"{label}: the report names the exact parameter"] = name in text
        results[f"{label}: the report names the run ID of the rerun"] = f"--run-id {run_id}" in text
        results[f"{label}: the report says that the rerun checks ownership"] = "only when it holds this run's own value" in text
        results[f"{label}: no deletion by hand is suggested"] = not any(words in text.lower() for words in ("remove it by hand", "delete it by hand"))
        if foreign:
            results[f"{label}: the report says that the value is not this run's"] = "holds a value that this run did not write" in text
            results[f"{label}: the report does not call it a parameter that may appear"] = "may exist now or appear" not in text
    return results


def case_an_incomplete_quiet_answer_is_refused(work: Path) -> dict[str, bool]:
    """The quiet check takes only a complete answer: every page of the host group listing, an instance list whose lifecycle states are all known and an ECS
    answer with an empty failure list. Anything else is refused with exit 2 before any Terraform command; a group that is listed on a later page is found."""
    results: dict[str, bool] = {}
    with scene(work, "quiet_incomplete", make=PartialAnswers) as item:
        _, digest = reviewed(item)
        stand_in = partial_answers(item)

        def trial(label: str, reason: str, change: Callable[[PartialAnswers], None]) -> None:
            quiet_deployment(stand_in)
            change(stand_in)
            code, text, ran = run_command_apply(item, "0" * 64)
            results[f"{label}: the apply is refused with exit 2"] = code == 2
            results[f"{label}: the refusal gives the reason"] = reason in text
            results[f"{label}: no Terraform command ran"] = ran == []

        def pages(*listed: GroupPage) -> Callable[[PartialAnswers], None]:
            return lambda s: setattr(s, "group_pages", list(listed))

        trial("desired 0 and no instance list", "without its instance list", pages({GROUP_NAME: (0, None)}))
        trial("an instance without a lifecycle state", "without a known lifecycle state", pages({GROUP_NAME: (0, ("Terminated", None))}))
        trial("an instance with an unknown lifecycle state", "without a known lifecycle state", pages({GROUP_NAME: (0, ("Unheard",))}))
        trial("a host in service on the second page", "1 instance(s) in service", pages({}, {GROUP_NAME: (0, ("InService",))}))
        trial("the group again on the second page", "is listed 2 times", pages({GROUP_NAME: (0, ())}, {GROUP_NAME: (0, ("InService",))}))
        trial("a listing that does not end", "did not end", lambda s: setattr(s, "endless_group_pages", True))
        trial("an ECS failure beside the cluster", "failure", lambda s: s.cluster_failures.append({"reason": "ATTRIBUTE"}))
        trial("an ECS answer without its failure list", "failure", lambda s: setattr(s, "clusters_without_failures", True))
        quiet_deployment(stand_in)
        stand_in.group_pages = [{}, {GROUP_NAME: (0, ("Terminating",))}]
        code, text, ran = run_command_apply(item, "0" * 64)
        results["a quiet group on the second page passes the check"] = "plan" in ran and "the plan differs from the reviewed one" in text
        quiet_deployment(stand_in)
        code, text, ran = run_command_apply(item, digest)
        results["a complete quiet answer is applied"] = code == 0 and "apply" in ran
    return results


def case_a_version_change_is_reported_after_any_stop(work: Path) -> dict[str, bool]:
    """Once the versions are recorded they are read again however the run ends: a failed apply, a refused plan, an interrupt. Every pair that could be read is
    compared, a rise that the run cannot claim is named and so is every parameter whose version could not be read afterwards."""
    results: dict[str, bool] = {}
    rotated, hidden = secret_store.POSTGRES_PASSWORD, secret_store.REDIS_PASSWORD
    foreign = "SENTINEL-written-by-someone-else"

    def named(item: Scene, text: str) -> list[str]:
        return [name for name in item.names if f"{name}: version" in text]

    def hand_write(item: Scene, name: str, version: int) -> Callable[[], None]:
        def write() -> None:
            item.stand_in.values[name] = foreign
            item.stand_in.versions[name] = version

        return write

    def stopping(before: Callable[[], None] | None = None) -> Callable[[], None]:
        def stop() -> None:
            if before is not None:
                before()
            raise KeyboardInterrupt("signal 15")

        return stop

    with scene(work, "version_stops") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        published = item.folder / "terraform.tfstate"
        item.stand_in.refused_names = set(item.names)
        code, text, _ = run_command_apply(item, digest, after_apply=hand_write(item, rotated, 2))
        results["a failed import and a hand write 1 -> 2: it exits 1 and publishes nothing"] = code == 1 and not published.exists()
        results["a failed import and a hand write 1 -> 2: every parameter is named"] = named(item, text) == item.names
        results["a failed import and a hand write 1 -> 2: the unmoved parameters are named as unknown"] = (
            text.count("version 1 before the apply, 1 after it. The apply did not finish, so the outcome is unknown") == len(item.names) - 1
        )
        results["a failed import and a hand write 1 -> 2: both versions are given"] = f"{rotated}: version 1 before the apply, 2 after it" in text
        results["a failed import and a hand write 1 -> 2: the rise is called unattributable"] = "cannot be attributed" in text
        results["a failed import and a hand write 1 -> 2: no value is printed"] = foreign not in text
        item.stand_in.refused_names = set()
        item.stand_in.versions[rotated] = 1
        code, text, ran = run_command_apply(item, "0" * 64, before_plan=hand_write(item, rotated, 2))
        results["a refused plan and a hand write 1 -> 2: the refusal stays exit 2"] = code == 2 and "apply" not in ran
        results["a refused plan and a hand write 1 -> 2: the parameter is named with both versions"] = (
            named(item, text) == [rotated] and f"{rotated}: version 1 before the apply, 2 after it" in text
        )
        item.stand_in.versions[rotated] = 1
        code, text, ran = run_command_apply(item, "0" * 64)
        results["a refused plan and no write: no parameter is named"] = code == 2 and named(item, text) == []
        code, text, ran = run_command_apply(item, digest, before_plan=stopping(hand_write(item, rotated, 2)))
        results["an interrupt after the first read: it exits 1 and no apply ran"] = code == 1 and "apply" not in ran
        results["an interrupt after the first read: the parameter is named with both versions"] = (
            named(item, text) == [rotated] and f"{rotated}: version 1 before the apply, 2 after it" in text
        )
        item.stand_in.versions = {name: 1 for name in item.names}
        _, fresh = reviewed(item)
        code, text, ran = run_command_apply(item, fresh, after_apply=stopping())
        results["an interrupt as the apply ends: it exits 1 and publishes nothing"] = code == 1 and "apply" in ran and not published.exists()
        results["an interrupt as the apply ends: every rewritten parameter is named with both versions"] = named(item, text) == item.names and all(
            f"{name}: version 1 before the apply, 2 after it" in text for name in item.names
        )
        results["an interrupt as the apply ends: every rise is called unattributable"] = text.count("cannot be attributed") == len(item.names)
    with scene(work, "version_partial", make=PartialAnswers) as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)

        def hide_one_and_write_another() -> None:
            hand_write(item, rotated, 3)()
            partial_answers(item).hidden_names = {hidden}

        code, text, _ = run_command_apply(item, digest, after_apply=hide_one_and_write_another)
        results["a partial read after the apply: it exits 1"] = code == 1
        results["a partial read after the apply: the parameter that went 1 -> 3 is named with both versions"] = (
            f"{rotated}: version 1 before the apply, 3 after it" in text
        )
        results["a partial read after the apply: the parameter without an after-version is named"] = (
            f"{hidden}: version 1 before the apply, no version could be read after it" in text
        )
        results["a partial read after the apply: no other parameter is named"] = sorted(named(item, text)) == sorted([rotated, hidden])
        results["a partial read after the apply: the clean state is published"] = wrapper.read_state(item.root).status == wrapper.VERIFIED
        quiet_deployment(item.stand_in)
        first, *_ = ordered = sorted(item.names)

        def write_and_fail_the_second_page() -> None:
            hand_write(item, first, item.stand_in.versions[first] + 1)()
            partial_answers(item).describe_fails_from_page = 1

        was = item.stand_in.versions[first]
        _, again = reviewed(item)
        code, text, _ = run_command_apply(item, again, after_apply=write_and_fail_the_second_page)
        results["a read that fails on its second page: it exits 1"] = code == 1
        results["a read that fails on its second page: the change on the first page is named with both versions"] = (
            f"{first}: version {was} before the apply, {was + 1} after it" in text
        )
        results["a read that fails on its second page: the parameters of the later pages are named as not read"] = all(
            f"{name}: version" in text and "no version could be read after it" in text for name in ordered[10:]
        )
        results["a read that fails on its second page: the unchanged parameters of the first page are not named"] = not any(
            f"{name}: version" in text for name in ordered[1:10]
        )
        results["a read that fails on its second page: the reason is given"] = "the parameter versions could not be read after the apply" in text
    return results


def case_an_unfinished_apply_leaves_every_outcome_unknown(work: Path) -> dict[str, bool]:
    """An apply that ends without a clean finish (its deadline, a signal) may have sent a write that lands after the versions were read again, so an unmoved
    version proves nothing: every parameter is named with its recorded and its observed version and the operator is told to reconcile before resuming."""
    results: dict[str, bool] = {}
    delayed = secret_store.POSTGRES_PASSWORD
    unknown = "The apply did not finish, so the outcome is unknown"
    reconcile = "Reconcile before you run plan or apply again"

    def named(item: Scene, text: str) -> list[str]:
        return [name for name in item.names if f"{name}: version" in text]

    def stop() -> None:
        raise KeyboardInterrupt("signal 15")

    with scene(work, "unknown_outcome") as item:
        stand_in = item.stand_in
        quiet_deployment(stand_in)
        _, digest = reviewed(item)
        published = item.folder / "terraform.tfstate"
        stand_in.stalled_names = {delayed}
        start_at = len(stand_in.raw_requests)
        code, text, _ = run_command_apply(item, digest, apply_seconds=STALL_SECONDS)
        results["a timeout: Terraform ended at its deadline"] = "the apply ended with status 124" in text
        results["a timeout: the write was sent before the deadline"] = ("PutParameter", delayed) in stand_in.raw_requests[start_at:]
        results["a timeout: the read after it still showed 1"] = stand_in.versions.get(delayed) == 1
        results["a timeout: it exits 1 and publishes nothing"] = code == 1 and not published.exists()
        results["a timeout: the delayed parameter is named as unknown with 1 and 1"] = f"{delayed}: version 1 before the apply, 1 after it. {unknown}" in text
        results["a timeout: every imported parameter is named"] = named(item, text) == item.names
        results["a timeout: the operator is told to reconcile before resuming"] = reconcile in text
        results["a timeout: no value is printed"] = not any(value in text for value in item.sentinels.values())
        stand_in.released.set()
        deadline = time.monotonic() + 30
        while stand_in.versions.get(delayed) != 2 and time.monotonic() < deadline:
            time.sleep(0.1)
        results["a timeout: the remote write landed as 2 after the report"] = stand_in.versions.get(delayed) == 2
        stand_in.stalled_names = set()

        stand_in.versions = {name: 1 for name in item.names}
        _, fresh = reviewed(item)
        stand_in.refused_names = set(item.names)
        code, text, _ = run_command_apply(item, fresh, after_apply=stop)
        results["a signal before any write landed: it exits 1 and publishes nothing"] = code == 1 and not published.exists()
        results["a signal before any write landed: every parameter is named as unknown with 1 and 1"] = text.count(
            f"version 1 before the apply, 1 after it. {unknown}"
        ) == len(item.names)
        results["a signal before any write landed: the operator is told to reconcile before resuming"] = reconcile in text

        stand_in.refused_names = set()
        _, clean = reviewed(item)
        code, text, _ = run_command_apply(item, clean)
        results["a clean finish names no parameter and asks for no reconciliation"] = code == 0 and named(item, text) == [] and reconcile not in text
        _, owned = reviewed(item)
        code, text, _ = run_command_apply(item, owned, after_apply=stop)
        results["a signal with every parameter owned already: the earlier state is not called new"] = "no state was published" in text and published.exists()
        results["a signal with every parameter owned already: every parameter is named as unknown"] = code == 1 and text.count(
            f"version 2 before the apply, 2 after it. {unknown}"
        ) == len(item.names)
    return results


def case_conflicting_version_pages_are_refused(work: Path) -> dict[str, bool]:
    """A listing that gives one name two different versions on two pages decides nothing about that name: before the apply it refuses the run, after the apply
    the name is reported with every listed version. The other names are compared as usual."""
    results: dict[str, bool] = {}

    def named(item: Scene, text: str) -> list[str]:
        return [name for name in item.names if f"{name}: version" in text]

    with scene(work, "version_pages", make=PartialAnswers) as item:
        stand_in = item.stand_in
        answers = partial_answers(item)
        quiet_deployment(stand_in)
        _, digest = reviewed(item)
        first = sorted(item.names)[0]
        answers.second_page = {first: 2}
        code, text, ran = run_command_apply(item, digest)
        results["1 and 2 before the apply: refused with exit 2"] = code == 2
        results["1 and 2 before the apply: no plan or apply ran"] = not {"plan", "apply"} & set(ran)
        results["1 and 2 before the apply: the name is given with both versions"] = f"{first} at versions 1 and 2" in text
        results["1 and 2 before the apply: no other name is given"] = not any(name in text for name in item.names if name != first)
        results["1 and 2 before the apply: nothing was written"] = item.terraform_puts() == 0

        answers.second_page = {}

        def write_twice_and_list_the_older_version_second() -> None:
            stand_in.versions[first] = 3
            answers.second_page = {first: 2}

        code, text, _ = run_command_apply(item, digest, after_apply=write_twice_and_list_the_older_version_second)
        results["3 on page one and 2 on page two after the apply: it exits 1"] = code == 1
        results["3 on page one and 2 on page two after the apply: the name is reported with every version"] = (
            f"{first}: version 1 before the apply, conflicting versions 2 and 3 after it" in text
        )
        results["3 on page one and 2 on page two after the apply: the other names stay usable"] = named(item, text) == [first]
        results["3 on page one and 2 on page two after the apply: the clean state is published"] = wrapper.read_state(item.root).status == wrapper.VERIFIED
        results["3 on page one and 2 on page two after the apply: no value is printed"] = not any(value in text for value in item.sentinels.values())

        answers.second_page = {first: 3}
        _, again = reviewed(item)
        code, text, _ = run_command_apply(item, again)
        results["the same version on both pages is no conflict"] = code == 0 and named(item, text) == []
    return results


def raising(error: BaseException) -> Callable[..., Any]:
    """A function that takes anything and raises ``error``."""

    def fail(*arguments: Any, **options: Any) -> Any:
        raise error

    return fail


def case_a_malformed_answer_is_never_an_exception(work: Path) -> dict[str, bool]:
    """An answer of a form that AWS does not document, or any exception of the client, ends in the command's own report. Before the apply it refuses with exit
    2 and the reason. After the apply the listing is incomplete: what its other members say is kept and compared, and the run exits 1."""
    results: dict[str, bool] = {}
    private = "SENTINEL-in-an-answer"
    unread = "the parameter versions could not be read"

    for label, answer, token in (
        ("no token", {}, ""),
        ("a null token", {"NextToken": None}, ""),
        ("a token", {"NextToken": "2"}, "2"),
        ("no object", None, None),
    ):
        try:
            found: str | None = wrapper.next_token(answer, unread)
        except wrapper.MetadataApplyError:
            found = None
        results[f"the next page of an answer with {label}"] = found == token

    with scene(work, "malformed", make=PartialAnswers) as item:
        stand_in = partial_answers(item)
        ordered = sorted(item.names)
        first, later = ordered[0], ordered[10]
        published = item.folder / "terraform.tfstate"

        def refused(label: str, reason: str, change: Callable[[], None] = lambda: None, alter: Mapping[str, Callable[[Any], Any]] | None = None) -> None:
            quiet_deployment(stand_in)
            change()
            code, text, ran = run_command_apply(item, "0" * 64, alter=alter)
            results[f"{label}: refused with exit 2"] = code == 2
            results[f"{label}: the reason is given"] = reason in text and ("nothing was changed" in text or "wrote no parameter" in text)
            results[f"{label}: no plan or apply ran"] = not {"plan", "apply"} & set(ran)
            results[f"{label}: no part of the answer is printed"] = private not in text

        def clusters(*members: Any, **changes: Any) -> Callable[[], None]:
            return lambda: setattr(stand_in, "cluster_answer", {"clusters": list(members), "failures": []} | changes)

        idle = {"clusterName": CLUSTER_NAME, "runningTasksCount": 0, "pendingTasksCount": 0}
        group = {"AutoScalingGroupName": GROUP_NAME, "DesiredCapacity": 0, "Instances": []}

        def groups(*members: Any, **changes: Any) -> dict[str, Callable[[Any], Any]]:
            return {"describe_auto_scaling_groups": lambda answer: {"AutoScalingGroups": list(members)} | changes}

        cluster, host = f"the cluster {CLUSTER_NAME}", f"the host group {GROUP_NAME}"
        refused("a null cluster beside the idle one", cluster, clusters(None, idle))
        refused("a cluster that is a text", "the cluster could not be read", clusters(private, idle))
        refused("a cluster without its name", cluster, clusters({"runningTasksCount": 0, "pendingTasksCount": 0}, idle))
        refused("a cluster without its pending count", cluster, clusters({"clusterName": CLUSTER_NAME, "runningTasksCount": 0}))
        refused("a running count that is a text", cluster, clusters(idle | {"runningTasksCount": private}))
        refused("a running count that is a truth value", cluster, clusters(idle | {"runningTasksCount": False}))
        refused("a cluster answer without its list", cluster, clusters(clusters=None))
        refused("a null host group beside the quiet one", host, alter=groups(None, group))
        refused("a host group that is a text", host, alter=groups(private, group))
        refused("a host group without its name", host, alter=groups({"DesiredCapacity": 1, "Instances": []}, group))
        refused("a desired capacity that is a text", host, alter=groups(group | {"DesiredCapacity": private}))
        refused("a null instance", host, alter=groups(group | {"Instances": [None]}))
        refused("a host group token that is no text", host, alter=groups(group, NextToken=0))
        refused("a host group answer that is no object", host, alter={"describe_auto_scaling_groups": lambda answer: [private]})
        for what, operation in (
            ("the host group", "describe_auto_scaling_groups"),
            ("the cluster", "describe_clusters"),
            ("the parameter versions", "describe_parameters"),
        ):
            for error in (RuntimeError(private), ValueError(private), RecursionError(private)):
                kind = type(error).__name__
                refused(f"{kind} of the client reading {what}", f"{what} could not be read ({kind})", alter={operation: raising(error)})

        named_member = {"Name": later, "Type": "SecureString", "Version": 1}
        members: dict[str, tuple[list[Any], dict[str, Any]]] = {
            "a null member": ([None], {}),
            "a date that is none": ([named_member | {"LastModifiedDate": private}], {}),
            "a member that is a text": ([private], {}),
            "a member without its name": ([{"Version": 9}], {}),
            "a member without its version": ([{"Name": later}], {}),
            "a version that is a text": ([named_member | {"Version": private}], {}),
            "a version that is a truth value": ([named_member | {"Version": True}], {}),
            "no parameter list": ([], {"Parameters": None}),
            "a token that is no text": ([], {"NextToken": 0}),
        }
        for label, (extra, changes) in members.items():

            def change(extra: list[Any] = extra, changes: dict[str, Any] = changes) -> None:
                stand_in.second_page_members, stand_in.second_page_changes = extra, changes

            refused(f"{label} on the second page before the apply", unread, change)
        results["no refused run wrote a parameter"] = item.terraform_puts() == 0 and not published.exists()

        def after(label: str, change: Callable[[], None], alter: Mapping[str, Callable[[Any], Any]] | None = None, unread_from: int | None = 10) -> None:
            """A clean apply, then a write by someone else on the first page and the malformed answer on the second one. The names from ``unread_from`` on are
            on no page that could be read."""
            quiet_deployment(stand_in)
            _, digest = reviewed(item)
            was = stand_in.versions[first]
            expected = was + (1 if not published.exists() else 0)

            def stop() -> None:
                stand_in.versions[first] = expected + 1
                change()

            code, text, _ = run_command_apply(item, digest, after_apply=stop, alter=alter)
            named = [name for name in ordered if f"{name}: version" in text]
            results[f"{label}: it exits 1"] = code == 1
            results[f"{label}: the reason is given"] = unread in text
            results[f"{label}: the change on the first page is named with both versions"] = (
                f"{first}: version {was} before the apply, {expected + 1} after it" in text
            )
            results[f"{label}: the parameters that could not be read are named and no other"] = named == [
                first,
                *([] if unread_from is None else ordered[unread_from:]),
            ]
            results[f"{label}: no value and no part of the answer is printed"] = private not in text and not any(
                value in text for value in item.sentinels.values()
            )
            results[f"{label}: the clean state is published"] = wrapper.read_state(item.root).status == wrapper.VERIFIED

        unread_from: dict[str, int | None] = {
            "a null member": None,
            "a date that is none": 10,
            "a member that is a text": 10,
            "no parameter list": 10,
            "a token that is no text": 20,
        }
        for label, unread_index in unread_from.items():

            def worse(form: tuple[list[Any], dict[str, Any]] = members[label]) -> None:
                stand_in.second_page_members, stand_in.second_page_changes = form

            after(f"{label} on the second page after the apply", worse, unread_from=unread_index)
        calls: list[int] = []

        # The first listing visits every page before apply. Both faults target the second page of the next listing.
        second_after_apply = len(range(0, len(ordered), DESCRIBE_PAGE)) + 2

        def second_page_fails(answer: Any) -> Any:
            calls.append(1)
            if len(calls) == second_after_apply:
                raise RuntimeError(private)
            return answer

        after("RuntimeError of the client on the second page after the apply", lambda: None, {"describe_parameters": second_page_fails})
        results["the plant of the client's error was on the second page after the apply"] = len(calls) == second_after_apply
        calls = []

        def a_text_among_the_members(answer: Any) -> Any:
            calls.append(1)
            return {**answer, "Parameters": [private, *answer["Parameters"]]} if len(calls) == second_after_apply else answer

        after("a member that reaches the reader as a text", lambda: None, {"describe_parameters": a_text_among_the_members}, unread_from=None)
    return results


def planted(owner: Any, name: str, fault: Callable[[], None], call: int = 1, after: bool = False) -> Any:
    """``owner.name`` with ``fault`` made before (or ``after``) its numbered call; every call still reaches the real function."""
    real = getattr(owner, name)
    count = [0]

    def function(*arguments: Any, **options: Any) -> Any:
        count[0] += 1
        chosen = count[0] == call
        if chosen and not after:
            fault()
        result = real(*arguments, **options)
        if chosen and after:
            fault()
        return result

    return mock.patch.object(owner, name, function)


class ClosedOutput(io.StringIO):
    """A standard output whose reader has gone away: a pipe takes the text into its buffer and fails when the buffer is written out."""

    def flush(self) -> None:
        raise BrokenPipeError


PRIVATE_ERROR = "SENTINEL-in-an-error"


class PlantedExit(BaseException):
    """An exit of a type that no code of the wrapper knows."""


class Killed(BaseException):
    """A signal came while its default action was in force, which ends a real process at once and with a nonzero status."""


@contextmanager
def killing_signals(numbers: Sequence[int], at_the_end: Callable[[], None]) -> Iterator[None]:
    """In place of the default action of the signals: ``at_the_end`` notes what the process had done when it would have ended. What runs after that counts for
    nothing."""

    def kill(number: int, frame: Any) -> None:
        at_the_end()
        raise Killed

    previous = {number: signal.signal(number, kill) for number in numbers}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


def stop_trials(item: Scene, results: dict[str, bool]) -> Callable[..., str]:
    """The function that makes one stopped apply of the scene's root, adds what its report must say to ``results`` and returns what the command printed."""
    stand_in, published, private = item.stand_in, item.folder / "terraform.tfstate", PRIVATE_ERROR
    wrote_nothing, settled = "this run wrote no parameter", "no parameter's outcome is unknown"
    reconcile, unread = "Reconcile before you run plan or apply again", "no version could be read after it"
    quiet_deployment(stand_in)

    def trial(label: str, expected: str, patches: Sequence[Any] = (), code: int = 1, state: bool = False, **options: Any) -> str:
        """One first apply. ``expected`` is what the report must say: ``before``, ``settled``, ``unknown`` or ``unread``. ``state`` is whether a state was
        published."""
        for leftover in (published, *item.folder.glob(".terraform.tfstate.*.publish")):
            leftover.unlink(missing_ok=True)
        stand_in.versions = dict.fromkeys(item.names, 1)
        _, digest = reviewed(item)
        folders = private_folders()
        killed: list[bool] = []
        with contextlib.ExitStack() as stack:
            stack.enter_context(killing_signals([signal.SIGTERM], lambda: killed.append(True)))
            for patch in patches:
                stack.enter_context(patch)
            found, text, ran = run_command_apply(item, digest, **options)
        named = [name for name in item.names if f"{name}: version" in text]
        results[f"{label}: it exits {code}"] = found == code and not killed
        if expected == "before":
            results[f"{label}: the report says that this run wrote nothing"] = wrote_nothing in text and "apply" not in ran and named == []
            results[f"{label}: the apply itself ends the command and says what stopped it"] = "the command ended with" not in text
        elif expected == "settled":
            results[f"{label}: the report says that the comparison found nothing outstanding"] = (
                settled in text and named == [] and reconcile not in text and "above" not in text
            )
        elif expected == "unknown":
            results[f"{label}: every parameter is named with the versions that were read"] = all(
                f"{name}: version 1 before the apply, {stand_in.versions[name]} after it." in text for name in item.names
            )
            results[f"{label}: the operator is told to reconcile before resuming"] = reconcile in text and settled not in text
        else:
            results[f"{label}: every parameter is named as not read"] = named == item.names and text.count(unread) == len(item.names)
            results[f"{label}: the report does not call the comparison settled"] = settled not in text
        if expected != "before":
            results[f"{label}: the report says whether a state was published"] = ("the new state is published" in text) == state == published.exists() and (
                "no state was published" in text
            ) != state
        results[f"{label}: no value and no error text is printed"] = private not in text and not any(value in text for value in item.sentinels.values())
        results[f"{label}: no private folder is left"] = private_folders() <= folders
        results[f"{label}: no staging file and no value is left in the root folder"] = (
            not list(item.folder.glob(".terraform.tfstate.*.publish")) and item.holders() == []
        )
        return text

    return trial


def case_every_stop_ends_in_the_recovery_report(work: Path) -> dict[str, bool]:
    """A failure of any type or a signal at every stage boundary of the apply ends in one report that says only what the run knows. Before ``terraform apply``
    starts: no parameter was written. After it: each parameter whose outcome is unknown with its two versions, or that the comparison was complete and found
    nothing outstanding, and whether a state was published. The exit is nonzero and no private folder or staging file is left."""
    results: dict[str, bool] = {}
    private = PRIVATE_ERROR

    def fail() -> None:
        raise RuntimeError(private)

    def refuse() -> None:
        raise wrapper.MetadataApplyError("a planted refusal")

    def terminate() -> None:
        signal.raise_signal(signal.SIGTERM)

    def interrupt() -> None:
        signal.raise_signal(signal.SIGINT)

    faults: dict[str, Callable[[], None]] = {"an error": fail, "a refusal": refuse, "SIGTERM": terminate, "SIGINT": interrupt}
    with scene(work, "stops") as item:
        trial = stop_trials(item, results)
        everywhere = ("an error", "SIGTERM")
        for kind, fault in faults.items():
            refusal = 2 if kind == "a refusal" else 1
            for stage, patch in (
                ("reading the names of the root", planted(wrapper, "expectation", fault)),
                ("recording the versions", planted(wrapper.DeploymentReads, "versions", fault, after=True)),
                ("the re-plan", planted(wrapper, "plan", fault)),
                ("reading the published state", planted(wrapper, "read_state", fault)),
            ):
                if kind in everywhere or stage == "recording the versions":
                    trial(f"{kind} at {stage}", "before", [patch], refusal)
            trial(f"{kind} as terraform apply ends", "unknown", after_apply=fault)
            for stage, patch, state in (
                ("reading the state of the run", planted(wrapper, "read_state", fault, 2), False),
                ("the state staging", planted(wrapper, "stage", fault), False),
                ("the last check before the publish", planted(wrapper, "remove_errored_state", fault, 2), False),
                ("the cleanup after the publish", planted(wrapper, "discard_errored_state", fault), True),
            ):
                if kind in everywhere or stage == "the state staging":
                    trial(f"{kind} at {stage}", "settled", [patch], state=state)
        trial("an error of the comparison's read", "unread", [planted(wrapper.DeploymentReads, "read_versions", fail, 2)])
        trial("a SystemExit at the state staging", "settled", [planted(wrapper, "stage", raising(SystemExit(private)))])
        trial("SIGTERM just before the report", "settled", [planted(wrapper.Recovery, "finish", terminate)], state=True)
        trial("SIGTERM as the state is staged", "settled", [planted(wrapper, "stage", terminate, after=True)])
        trial("SIGTERM during the comparison", "settled", [planted(wrapper.DeploymentReads, "read_versions", terminate, 2)])
        trial("the replace fails", "settled", [planted(os, "replace", raising(PermissionError(private)))])
        trial("an error and then SIGTERM in the cleanup", "unknown", [planted(wrapper.shutil, "rmtree", terminate, 3)], after_apply=fail)
        trial("SIGTERM twice", "unknown", [planted(wrapper.shutil, "rmtree", terminate, 3)], after_apply=terminate)
        _, digest = reviewed(item)
        own = item.base / "temporary"
        own.mkdir()
        with (
            mock.patch.object(tempfile, "tempdir", str(own)),
            mock.patch.object(wrapper, "make_deletable", lambda folder: terminate()),
            mock.patch.object(wrapper.shutil, "rmtree", lambda *arguments, **options: None),
        ):
            code, text, ran = run_command_apply(item, digest)
            stuck = [path.name for path in own.iterdir()]
        results["a private folder that cannot be deleted, and SIGTERM then: the run is refused"] = code == 2 and "plan" not in ran
        results["a private folder that cannot be deleted, and SIGTERM then: the folder is named"] = bool(stuck) and all(name in text for name in stuck)
        shutil.rmtree(own)
        trial("standard output is gone when terraform apply fails", "unknown", stdout=ClosedOutput(), after_apply=fail)
    return results


def after_the_call(owner: Any, name: str, chosen: Callable[..., bool], fault: Callable[[], None]) -> Any:
    """``owner.name`` with ``fault`` made as soon as a call that ``chosen`` picks by its arguments has done its work."""
    real = getattr(owner, name)

    def function(*arguments: Any, **options: Any) -> Any:
        picked = chosen(*arguments, **options)
        result = real(*arguments, **options)
        if picked:
            fault()
        return result

    return mock.patch.object(owner, name, function)


class ExitingOutput(io.StringIO):
    """A standard output on which every write ends the process with status 0."""

    def write(self, text: str) -> int:
        raise SystemExit(0)


def case_only_the_clean_finish_exits_zero(work: Path) -> dict[str, bool]:
    """An exit that is raised below the apply, with status 0, with status 1 or of a type that the wrapper does not know, ends the command with a nonzero status
    and the report, wherever it is raised: before the apply, in the recovery reading, in the report itself and in the cleanup of every context. What was read
    before a second failure stays in the report. Only an apply whose every step and cleanup has finished exits 0."""
    results: dict[str, bool] = {}
    reconcile = "Reconcile before you run plan or apply again"

    def ends(error: BaseException) -> Callable[[], None]:
        return raising(error)

    def terminate() -> None:
        signal.raise_signal(signal.SIGTERM)

    exits: dict[str, BaseException] = {
        "SystemExit(0)": SystemExit(0),
        "SystemExit(1)": SystemExit(1),
        "an exit of an unknown type": PlantedExit(PRIVATE_ERROR),
    }
    with scene(work, "exits") as item:
        trial = stop_trials(item, results)
        stand_in, ordered = item.stand_in, sorted(item.names)
        first, published = ordered[0], item.folder / "terraform.tfstate"

        def two_stages(label: str, first_stop: BaseException, second_stop: Callable[[], None], read_to: int) -> None:
            """A first apply that stops, a write by someone else, and a second failure as page two of the recovery listing is answered and at every call after
            it. Names from ``read_to`` on have no version that could be read."""
            published.unlink(missing_ok=True)
            stand_in.versions = dict.fromkeys(item.names, 1)
            _, digest = reviewed(item)
            stopped: list[bool] = []

            def stop() -> None:
                stand_in.versions[first] = 3
                stopped.append(True)
                raise first_stop

            def page_two_fails(answer: Any) -> Any:
                if len(stopped) > 1 or (stopped and ordered[DESCRIBE_PAGE] in [member["Name"] for member in answer["Parameters"]]):
                    stopped.append(True)
                    second_stop()
                return answer

            code, text, _ = run_command_apply(item, digest, after_apply=stop, alter={"describe_parameters": page_two_fails})
            results[f"{label}: it exits 1"] = code == 1
            results[f"{label}: the write that page one showed is named with both versions"] = f"{first}: version 1 before the apply, 3 after it" in text
            results[f"{label}: every parameter that was read is named with its versions"] = all(
                f"{name}: version 1 before the apply, 2 after it" in text for name in ordered[1:read_to]
            )
            results[f"{label}: every parameter that was not read is named as not read"] = all(
                f"{name}: version 1 before the apply, no version could be read after it" in text for name in ordered[read_to:]
            )
            results[f"{label}: a listing that was cut short is called so"] = ("(the read did not finish)" in text) == (read_to < len(ordered))
            results[f"{label}: the operator is told to reconcile"] = reconcile in text and not published.exists()
            results[f"{label}: no value and no error text is printed"] = PRIVATE_ERROR not in text and item.holders(text) == []

        for name, error in exits.items():
            two_stages(f"a timeout, then {name} on page two", TimeoutExpired("terraform", 1), ends(error), DESCRIBE_PAGE)
            trial(f"{name} as terraform apply ends", "unknown", after_apply=ends(error))
            trial(f"{name} at the cleanup after the publish", "settled", [planted(wrapper, "discard_errored_state", ends(error))], state=True)
            trial(f"{name} at the report", "unknown", [planted(wrapper.Recovery, "finish", ends(error))], after_apply=raising(RuntimeError(PRIVATE_ERROR)))
        two_stages("a signal, then SystemExit(0) on page two", KeyboardInterrupt("signal 15"), ends(SystemExit(0)), DESCRIBE_PAGE)
        two_stages("a timeout, then SIGTERM on page two", TimeoutExpired("terraform", 1), terminate, len(ordered))
        two_stages("an exit, then SIGTERM on page two", SystemExit(0), terminate, len(ordered))

        root_folder = item.folder.stat().st_ino

        def is_root_folder(descriptor: int) -> bool:
            return os.fstat(descriptor).st_ino == root_folder

        def restores_umask(mask: int) -> bool:
            return mask != wrapper.OWNER_ONLY

        def restores_signals(number: int, handler: Any) -> bool:
            return number == signal.SIGHUP and handler is signal.SIG_DFL

        closing = raising(OSError(PRIVATE_ERROR))
        trial("SIGTERM during the umask restoration", "settled", [after_the_call(os, "umask", restores_umask, terminate)], state=True)
        trial("SIGTERM as the root folder is let go", "settled", [after_the_call(os, "close", is_root_folder, terminate)], state=True)
        trial("the root folder's descriptor cannot be closed", "settled", [after_the_call(os, "close", is_root_folder, closing)], state=True)
        stuck = raising(wrapper.MetadataApplyError("a planted folder that is left"))
        text = trial("a cleanup that fails after a failed cleanup", "unknown", [after_the_call(os, "close", is_root_folder, closing)], after_apply=stuck)
        results["a cleanup that fails after a failed cleanup: both failures are reported"] = (
            "the run stopped with OSError" in text and "the run stopped: a planted folder that is left" in text
        )
        zero = ends(SystemExit(0))
        for label, expected, patch, state in (
            ("the quiet check", "before", planted(wrapper.DeploymentReads, "require_quiet", zero), False),
            ("the lock of the root folder", "before", planted(wrapper.fcntl, "flock", zero), False),
            ("the re-plan", "before", planted(wrapper, "plan", zero), False),
            ("the replace, once it is done", "settled", planted(os, "replace", zero, after=True), True),
            ("the umask restoration", "settled", after_the_call(os, "umask", restores_umask, zero), True),
            ("the close of the root folder's descriptor", "settled", after_the_call(os, "close", is_root_folder, zero), True),
            ("the restoration of the signal handlers", "settled", after_the_call(signal, "signal", restores_signals, zero), True),
        ):
            # A run that was started detached ignores SIGHUP, and the command then also sets "ignored" on its way in. The default is set for the trial, so
            # that the only call that sets it is the command's last restoration, in a terminal and in a detached run alike.
            hangup_before = signal.signal(signal.SIGHUP, signal.SIG_DFL)
            try:
                trial(f"SystemExit(0) at {label}", expected, [patch], state=state)
            finally:
                signal.signal(signal.SIGHUP, hangup_before)
        again = planted(wrapper, "version_findings", terminate), planted(wrapper.Recovery, "conclusion", terminate)
        trial("SIGTERM again and again while the report is made", "unknown", again, after_apply=raising(RuntimeError(PRIVATE_ERROR)))
        trial("a standard output that ends the process", "unknown", stdout=ExitingOutput(), after_apply=raising(RuntimeError(PRIVATE_ERROR)))

        published.unlink(missing_ok=True)
        _, digest = reviewed(item)
        code, text, _ = run_command_apply(item, digest)
        results["an apply whose every step and cleanup has finished exits 0"] = code == 0 and published.exists() and "the run" not in text
    return results


class PlayedClient:
    """The three read-only operations of an apply, answered from memory: a quiet deployment and ten parameters a page at their current versions. ``pages``
    holds the names of every page that was answered since it was last emptied."""

    def __init__(self, names: Sequence[str]) -> None:
        self.versions = dict.fromkeys(sorted(names), 1)
        self.pages: list[set[str]] = []

    def describe_auto_scaling_groups(self, **arguments: Any) -> dict[str, Any]:
        return {"AutoScalingGroups": [{"AutoScalingGroupName": GROUP_NAME, "DesiredCapacity": 0, "Instances": []}]}

    def describe_clusters(self, **arguments: Any) -> dict[str, Any]:
        return {"clusters": [{"clusterName": CLUSTER_NAME, "runningTasksCount": 0, "pendingTasksCount": 0}], "failures": []}

    def describe_parameters(self, **arguments: Any) -> dict[str, Any]:
        begin = int(arguments.get("NextToken", "0"))
        page = list(self.versions.items())[begin : begin + DESCRIBE_PAGE]
        self.pages.append({name for name, _ in page})
        more = {"NextToken": str(begin + DESCRIBE_PAGE)} if begin + DESCRIBE_PAGE < len(self.versions) else {}
        return {"Parameters": [{"Name": name, "KeyId": MANAGED_KEY, "Version": version} for name, version in page]} | more


@dataclass
class Played:
    """What one played apply did: its exit code and text, whether ``terraform apply`` ran and where the second failure was planted."""

    code: int = UNHANDLED
    text: str = ""
    applied: bool = False
    killed: bool = False
    over: bool = False
    line: tuple[str, int, int] | None = None
    lines: list[tuple[str, int, int]] = field(default_factory=list)
    pages: list[set[str]] = field(default_factory=list)


def is_open(descriptor: int) -> bool:
    try:
        os.fstat(descriptor)
    except OSError:
        return False
    return True


class PlayedApply:
    """One real apply of a scene recorded once and played back without Terraform, so that a failure can be planted at every line that the wrapper runs. The
    isolation is needed because a real apply takes seconds and there are some hundred lines; the failure is a signal or an exit that is raised before the line
    runs. The real commands reach the same rule in ``only_the_clean_finish_exits_zero``."""

    def __init__(self, item: Scene, digest: str) -> None:
        self.item, self.digest = item, digest
        self.published = item.folder / "terraform.tfstate"
        self.results: dict[str, Any] = {}
        self.state = ""
        real = wrapper.run_command

        def recorded(program: str, arguments: Any, **options: Any) -> Any:
            result = real(program, arguments, **options)
            self.results[self.subcommand(arguments)] = result
            if self.subcommand(arguments) == "apply":
                self.state = self.state_of(arguments).read_text()
            return result

        with mock.patch.object(wrapper, "run_command", recorded):
            self.recorded = run_command_apply(item, digest)[0] == wrapper.DONE

    @staticmethod
    def subcommand(arguments: Sequence[str]) -> str:
        return next(argument for argument in arguments if not argument.startswith("-"))

    @staticmethod
    def state_of(arguments: Sequence[str]) -> Path:
        return Path(next(argument for argument in arguments if argument.startswith("-state=")).removeprefix("-state="))

    def play(self, stop: BaseException | int | None, fault: Callable[[], None] | None = None, at: tuple[str, int, int] | None = None) -> Played:
        """One played apply by itself. A failure that is raised before the last line of a ``finally`` can stay the current exception of the code that called
        it, and the next play would take it for its own stop. A generator has its own current exception, so it ends with the play."""
        return next(self.playing(stop, fault, at))

    def playing(self, stop: BaseException | int | None, fault: Callable[[], None] | None, at: tuple[str, int, int] | None) -> Iterator[Played]:
        """One played apply, stopped by ``stop`` as ``terraform apply`` ends or failed with that exit status, with ``fault`` before the given line (function,
        line, how many times it ran).
        Without a place every line from the stop on, or from the start of the apply without a ``stop``, is listed in ``lines``."""
        for leftover in (self.published, *self.item.folder.glob(".terraform.tfstate.*.publish")):
            leftover.unlink(missing_ok=True)
        played, client = Played(), PlayedClient(self.item.names)
        watching, counts = [stop is None], dict[tuple[str, int], int]()

        def run(program: str, arguments: Any, **options: Any) -> Any:
            if self.subcommand(arguments) == "apply":
                played.applied = True
                client.versions = dict.fromkeys(client.versions, 2)
                client.pages.clear()
                self.state_of(arguments).write_text(self.state)
                if stop is not None:
                    watching[0] = True
                    if isinstance(stop, int):
                        return CompletedProcess(arguments, stop, "", "")
                    raise stop
            return self.results[self.subcommand(arguments)]

        def trace(frame: FrameType, event: str, argument: Any) -> Any:
            if frame.f_code.co_filename != wrapper.__file__ or frame.f_code.co_name in OUTSIDE_THE_APPLY:
                return None
            if event == "line" and watching[0] and played.line is None:
                place = (frame.f_code.co_qualname, frame.f_lineno)
                counts[place] = counts.get(place, 0) + 1
                played.lines.append((*place, counts[place]))
                if (*place, counts[place]) == at and fault is not None:
                    played.line = at
                    played.over = over()
                    fault()
            return trace

        opened: list[int] = []
        default: list[Any] = []
        real_open = os.open

        def opening(path: Any, *arguments: Any, **options: Any) -> int:
            descriptor = real_open(path, *arguments, **options)
            if path == self.item.root.directory:
                opened.append(descriptor)
            return descriptor

        text = io.StringIO()

        def over() -> bool:
            """Whether nothing is left to clean up: the umask and the signals are as they were and the root folder is let go."""
            found = os.umask(0o022)
            os.umask(found)
            return found == 0o022 and signal.getsignal(signal.SIGTERM) is default[0] and not [item for item in opened if is_open(item)]

        def ended() -> None:
            played.killed, played.text, played.over = True, text.getvalue(), over()

        mask = os.umask(0o022)
        tracing = sys.gettrace()
        # A fault can leave a context of an earlier play unfinished. Its collection would run that context's last lines inside this play, where Python drops
        # whatever they raise, so nothing is collected while the lines are watched.
        gc.disable()
        try:
            with (
                killing_signals((signal.SIGTERM, signal.SIGHUP, signal.SIGINT), ended),
                mock.patch.object(wrapper, "render_inputs", lambda env_file, managed_key: (self.item.root, dict(self.item.deployment))),
                mock.patch.object(wrapper, "aws_client", lambda settings, service: client),
                mock.patch.object(wrapper, "run_command", run),
                mock.patch.object(os, "open", opening),
                mock.patch.dict(os.environ, {wrapper.CONFIRM_VARIABLE: wrapper.confirm_word(PROJECT)}),
                contextlib.redirect_stdout(text),
                contextlib.redirect_stderr(text),
            ):
                default.append(signal.getsignal(signal.SIGTERM))
                sys.settrace(trace)
                try:
                    played.code = wrapper.main(["apply", "--digest", self.digest])
                except SystemExit as stopped:
                    played.code = stopped.code if isinstance(stopped.code, int) else int(stopped.code is not None)
                finally:
                    sys.settrace(tracing)
        except BaseException as error:
            text.write(f"unhandled {type(error).__name__}\n")
        finally:
            gc.enable()
            os.umask(mask)
            for descriptor in opened:
                # A fault on the line that closes the folder leaves its lock to this process; a real one ends with its process.
                with contextlib.suppress(OSError):
                    os.close(descriptor)
        if not played.killed:
            played.text = text.getvalue()
        played.pages = client.pages
        yield played

    def complaint(self, played: Played, signalled: bool = False) -> str:
        """What is wrong with a stopped run by the one rule: a nonzero status, and once ``terraform apply`` has started a report that is true. Empty when
        nothing is. Two things are no fault when the run did everything: status 0 after a signal that came while signals are ignored, and a stop that comes
        when nothing is left to clean up, for a signal its default action."""
        text, names = played.text, set(self.item.names)
        complete = self.published.exists() and f"applied; {len(names)} " in text and "the run" not in text
        if played.code == 0:
            return "" if signalled and complete else "it exits 0"
        if not played.applied or (played.over and complete):
            return ""
        if "the command ended with" in text and played.line is not None and played.line[0] not in ("apply", "Recovery.leave"):
            return "an exit passed the apply"
        unknown, settled = "Reconcile before you run plan or apply again" in text, "no parameter's outcome is unknown" in text
        if not unknown and "terraform apply had finished" not in text:
            return "killed without a report" if played.killed else "no report"
        read = {name for name in names if f"{name}: version 1 before the apply, 2 after it" in text}
        named = read | {name for name in names if f"{name}: version 1 before the apply, no version could be read after it" in text}
        if unknown and named != names:
            return "a parameter of unknown outcome is not named"
        if unknown and not set().union(*played.pages[:-1]) <= read:
            return "a version of an earlier page is lost"
        if settled and named:
            return "called settled although a parameter is named"
        if not names - set().union(*played.pages) <= named:
            return "a parameter that was not read is not named"
        if ("the new state is published" in text) != self.published.exists():
            return "the report is wrong about the published state"
        return ""


# The frames of the command around the apply: its argument parsing and the guard that gives every exception a failure status.
OUTSIDE_THE_APPLY = frozenset({"main", "command_line", "run", "fails_closed"})


def case_a_stop_at_any_line_is_reported(work: Path) -> dict[str, bool]:
    """A ``SystemExit(0)`` and a SIGTERM before every line that the apply runs, and before every line that it runs after a first stop (the recovery reading, the
    report and every cleanup): the status is never 0 for an exit, 0 for a signal only when the run had nothing left to lose, and the report is there and true
    as soon as ``terraform apply`` had started."""
    results: dict[str, bool] = {}

    def leave() -> None:
        raise SystemExit(0)

    def terminate() -> None:
        signal.raise_signal(signal.SIGTERM)

    with scene(work, "any_line") as item:
        quiet_deployment(item.stand_in)
        _, digest = reviewed(item)
        player = PlayedApply(item, digest)
        results["the recorded apply finished"] = player.recorded
        own = item.base / "temporary"
        own.mkdir()
        mask = os.umask(0o022)
        with contextlib.ExitStack() as stack:
            # The contexts that a fault left unfinished are finished here, before the umask of this process is put back.
            stack.callback(os.umask, mask)
            stack.callback(gc.collect)
            stack.enter_context(mock.patch.object(tempfile, "tempdir", str(own)))
            played = player.play(None)
            results["the played apply exits 0 like the real one"] = played.code == 0 and player.published.exists()
            stops: dict[str, BaseException | int | None] = {"a running apply": None, "a stopped apply": PlantedExit(PRIVATE_ERROR), "a failed apply": 1}
            for stage, stop in stops.items():
                whole = player.play(stop)
                results[f"{stage}: it is reported as it is without a second failure"] = (whole.code == 0) == (stop is None) and (
                    stop is None or player.complaint(whole) == ""
                )
                runs = {place[:2]: place[2] for place in whole.lines}
                places = [place for place in whole.lines if place[2] in (1, runs[place[:2]])]
                for kind, fault in (("SystemExit(0)", leave), ("SIGTERM", terminate)):
                    wrong, planted_at = [], 0
                    for place in places:
                        found = player.play(stop, fault, place)
                        planted_at += found.line is not None
                        complaint = player.complaint(found, kind == "SIGTERM")
                        if complaint:
                            wrong.append(f"{complaint} ({place[0]} line {place[1]}, time {place[2]})")
                    results[f"{stage}, {kind} at every line: each one was reached"] = planted_at == len(places) > 60
                    results[f"{stage}, {kind} at every line: nonzero and reported{': ' + '; '.join(wrong[:8]) if wrong else ''}"] = not wrong
    return results


# A run of the runner through its own entry point, started as a command. Its first case raises with a value in its text while a watcher runs, and the
# watcher sends the run an interrupt signal when it is told to stop and ends half a second later. A second case would print that it ran.
INTERRUPTED_RUN = """
import os, runpy, signal, sys, time
from types import SimpleNamespace
from scripts.infrastructure import secret_metadata_root_cases as cases

def watch(folder, sentinels, stop, seen):
    stop.wait()
    os.kill(os.getpid(), signal.SIGINT)
    time.sleep(0.5)
    print("the watcher ended after the interrupt signal")

def interrupted(work):
    with cases.watched(SimpleNamespace(base=work, sentinels={}), []):
        raise cases.wrapper.MetadataApplyError("the step failed near SENTINEL-of-the-case")

cases.watch_for_values = watch
cases.CASES = {"interrupted": interrupted, "next": lambda work: print("the next case ran") or {"it ran": True}}
sys.argv[1:] = ["--out", sys.argv[1], "--only", "interrupted,next"]
runpy.run_module("scripts.infrastructure.run_secret_metadata_e2e", run_name="__main__")
"""

# In place of the proof: it stores the parameter and deletes it, and ends on its own before the case sends its signal.
PROOF_THAT_ENDS_EARLY = """
import sys, time
from scripts.infrastructure import secret_metadata_proof as p
client = p.ssm_client(p.Connection(region="us-west-2", project="healthcare_hai_prediction", endpoint=sys.argv[1]))
client.put_parameter(Name=p.proof_name(sys.argv[3], "healthcare_hai_prediction"), Value=p.proof_value(sys.argv[3]), Type="SecureString")
time.sleep(0.5)
client.delete_parameter(Name=p.proof_name(sys.argv[3], "healthcare_hai_prediction"))
"""


def failures_that_a_case_must_show(work: Path) -> dict[str, bool]:
    """A run that raises ends the watcher of its case and leaves the text of the failure without a value in the result. A watcher or a proof that ends before
    the case is done with it fails the case. A cleanup step that fails is an entry of its own in the result, whole and without a value. A run that raises
    while its apply runs in a thread of its own releases that apply and waits for its end. An interrupt signal while a watcher is ended lets the watcher end
    and then ends the run, with the text of the failure without a value and no other text."""
    results: dict[str, bool] = {}
    folder = work / "watched"
    folder.mkdir()
    values = {name: sentinel(name) for name in root_names().values()}
    planted = next(iter(values.values()))
    released = threading.Event()
    item = SimpleNamespace(
        base=folder, folder=folder, names=list(values), sentinels=values, stand_in=SimpleNamespace(released=released), root=SimpleNamespace(environment={})
    )
    item.make_root = lambda environment: item.root

    @contextmanager
    def without_terraform(*given: object) -> Iterator[SimpleNamespace]:
        yield item

    def failing(*given: object, **options: object) -> int:
        raise wrapper.MetadataApplyError(f"the step failed near '{planted}'\nand {proof.proof_value('a1b2c3d4')}, then stopped")

    def slow(*given: object, **options: object) -> int:
        time.sleep(0.3)
        return wrapper.FAILED

    def lingering(*given: object) -> None:
        time.sleep(1)

    ended: list[str] = []
    listings = [set[str]()]

    def stalled(*given: object, **options: object) -> int:
        released.wait(60)
        time.sleep(0.5)
        ended.append("the apply")
        return wrapper.DONE

    def listed_once() -> set[str]:
        if not listings:
            raise OSError("the folders could not be listed")
        return listings.pop()

    def outcome(name: str, within: Path = work, **patches: Any) -> dict[str, bool]:
        shutil.rmtree(folder / "stub", ignore_errors=True)
        with mock.patch.multiple(sys.modules[__name__], **patches):
            return run_all(within, {name})[name]

    for name in ("a_failed_import_never_persists_a_value", "a_failed_cleanup_publishes_nothing"):
        checks = outcome(name, scene=without_terraform, reviewed=lambda item: ("", ""), run_apply=failing)
        text = "\n".join(checks)
        results[f"a run that raises in {name}: no watcher is left"] = not [thread for thread in threading.enumerate() if "watch_for_values" in thread.name]
        results[f"a run that raises in {name}: the result keeps the text of the failure on one line"] = list(checks.values()) == [False] and (
            "MetadataApplyError: the step failed near" in text and "then stopped" in text and "\n" not in text
        )
        results[f"a run that raises in {name}: no value is in the result"] = "SENTINEL-" not in text and "PROOF-" not in text
        checks = outcome(name, scene=without_terraform, reviewed=lambda item: ("", ""), run_apply=failing, WATCHER_SECONDS=0.1, watch_for_values=lingering)
        text = "\n".join(checks)
        first, *others = checks
        results[f"a watcher that does not end in {name} is reported on an entry of its own after the failure of the run"] = (
            "MetadataApplyError: the step failed near" in first
            and others == ["the case ended with cleanup step failed, the end of the watcher: RuntimeError: the watcher did not end within 0.1 seconds (2 of 2)"]
            and "SENTINEL-" not in text
        )
        checks = outcome(name, scene=without_terraform, reviewed=lambda item: ("", ""), run_apply=slow, watch_for_values=lambda *given: None)
        results[f"a watcher that ends early in {name} fails the case by name"] = checks == {
            "the case ended with RuntimeError: the watcher ended before the run did": False
        }
    long = {f"step {number}": f"{number} of 3 " + "x" * 183 for number in (1, 2, 3)}

    def with_failed_steps(given: Path) -> dict[str, bool]:
        with cleaned_up() as at_end:
            for step, said in long.items():
                at_end(step, raising(OSError(said)))
            at_end("a step with a value", raising(OSError(f"it failed near {planted}")))
            at_end("a step with a value at the cut", raising(OSError("y" * 280 + " " + planted)))
            at_end("a step with a long text", raising(OSError("z" * 400)))
        return {"the block passed": True}

    entries = [*outcome("failed_steps", CASES={"failed_steps": with_failed_steps}), *[""] * 6][:6]
    results["failed cleanup steps of 190 characters: each one is named whole on an entry of its own"] = [
        [step for step, said in long.items() if step in entry and said in entry] for entry in entries[:3]
    ] == [[step] for step in long]
    results["failed cleanup steps with a value: no value is in the result, also not one that the cut divides"] = (
        "SENTINEL" not in "\n".join(entries)
        and "a step with a value: OSError: it failed near <value>" in entries[3]
        and entries[4].endswith(" <value> (5 of 6)")
    )
    results["a failed cleanup step with a long text: its entry keeps 300 characters of the error"] = entries[5].count("z") == 300 - len("OSError: ")
    # The real case makes the same folder below ``work``, so this run of it gets a place of its own.
    checks = outcome("the_proof_survives_sigterm_outside_the_apply", within=work / "ends_early", PROOF_CHILD=PROOF_THAT_ENDS_EARLY)
    results["a proof that ends before the signal fails its case by name"] = [check for check, ok in checks.items() if not ok] == [
        "the proof was running when the signal came"
    ]
    checks = outcome("the_private_state_is_owner_only", scene=without_terraform, reviewed=lambda item: ("", ""), run_apply=stalled, private_folders=listed_once)
    results["a run that raises in the_private_state_is_owner_only: its stalled apply was released and had ended when the case did"] = checks == {
        "the case ended with OSError: the folders could not be listed": False
    } and ended == ["the apply"]
    run = run_command(sys.executable, ["-c", INTERRUPTED_RUN, str(work / "interrupted_run")], cwd=REPO, timeout=120)
    results["an interrupt signal while a watcher is ended: the watcher ends, no later case runs and the run ends as an interrupt without a value"] = (
        run.returncode,
        run.stdout,
        run.stderr,
    ) == (130, "the watcher ended after the interrupt signal\n", "MetadataApplyError: the step failed near <value>\n")
    return results


def case_an_exit_never_passes_for_a_result(work: Path) -> dict[str, bool]:
    """An exit with status 0 that is raised below a command of this lane is a failure of that command: the live proof after its create, also in its cleanup,
    ``verify``, and the two case runners, which go on with their next case."""
    from scripts.infrastructure import run_secret_metadata_e2e as runner
    from scripts.infrastructure import secret_store_cases

    results: dict[str, bool] = {}
    storage = {"aws_region": "us-west-2", "expected_account_id": ACCOUNT, "project_name": PROJECT}
    zero = raising(SystemExit(0))

    def status(command: Callable[[], int]) -> tuple[int, str]:
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            try:
                code = command()
            except SystemExit as stopped:
                code = stopped.code if isinstance(stopped.code, int) else int(stopped.code is not None)
        return code, printed.getvalue()

    work.mkdir(parents=True, exist_ok=True)
    for label, run_id, patches in (
        ("the proof's setup", "d1e2f3a4", {"copy_files": zero}),
        ("the proof's setup and its cleanup", "d1e2f3a5", {"copy_files": zero, "remove_folder": zero}),
        ("the proof's setup and its ownership read", "d1e2f3a6", {"copy_files": zero, "read_back": zero}),
    ):
        with StandIn() as stand_in, contextlib.ExitStack() as stack:
            connect = partial(proof.Connection, endpoint=stand_in.endpoint)
            for name, value in {
                "load_configuration": lambda path: (storage, None),
                "verify_account": lambda *given: None,
                "Connection": connect,
                **patches,
            }.items():
                stack.enter_context(mock.patch.object(proof, name, value))
            stack.enter_context(mock.patch.dict(os.environ, {proof.CONFIRM_VARIABLE: proof.confirm_word(PROJECT)}))
            arguments = ["--profile", "none", "--out", str(work / f"exit_{run_id}"), "--run-id", run_id]
            code, text = status(partial(proof.main, arguments))
            left = proof.proof_name(run_id, PROJECT) in stand_in.values
            created = ("PutParameter", proof.proof_name(run_id, PROJECT)) in stand_in.requests()
        results[f"SystemExit(0) in {label}: the create had run and the command exits 1"] = created and code == 1
        results[f"SystemExit(0) in {label}: a parameter that is left is reported"] = left == ("NOT CONFIRMED DELETED" in text)

    with mock.patch.object(wrapper, "render_inputs", zero):
        code, text = status(partial(wrapper.main, ["verify"]))
    results["SystemExit(0) in verify: it exits 1 and says so"] = code == 1 and "the command ended with SystemExit" in text

    ran: list[str] = []

    def second(folder: Path) -> dict[str, bool]:
        ran.append("second")
        return {"it ran": True}

    found: dict[str, dict[str, bool]] = {}
    with mock.patch.dict(CASES, {"first": zero, "second": second}, clear=True):
        status(lambda: found.update(run_all(work / "cases")) or 0)
    results["SystemExit(0) in a root case: the case is failed and the next one runs"] = found.get("first") == {
        "the case ended with SystemExit: 0": False
    } and bool(ran)
    results |= failures_that_a_case_must_show(work)
    with mock.patch.object(runner, "run_scenario", zero), mock.patch.object(runner.secret_metadata_root_cases, "run_all", lambda *given: {}):
        code, _ = status(partial(runner.main, ["--out", str(work / "scenarios"), "--only", "naive_direct_apply"]))
    results["SystemExit(0) in a scenario: the runner exits 1 and keeps its record"] = code == 1 and (work / "scenarios" / "result.json").is_file()
    ran.clear()
    with mock.patch.dict(secret_store_cases.CASES, {"first": zero, "second": second}, clear=True):
        code, text = status(partial(secret_store_cases.main, []))
    results["SystemExit(0) in a secret store case: the run exits 1 and the next case runs"] = code == 1 and bool(ran) and "FAIL first" in text
    return results


def case_only_a_known_state_header_is_verified(work: Path) -> dict[str, bool]:
    """The state's header is part of the exact record: format version 4, a pinned Terraform version, a serial of at least 1 and a UUID lineage. A state with
    anything else is not verified, and an apply that produces one publishes nothing."""
    results: dict[str, bool] = {}
    with scene(work, "header") as item:
        _, digest = reviewed(item)
        results["the apply finishes"] = run_apply(item, digest) == wrapper.DONE
        state_path = item.folder / "terraform.tfstate"
        good = state_path.read_text()
        lineage = json.loads(good)["lineage"]
        refused: dict[str, tuple[str, Any]] = {
            "a lineage that is no UUID": ("lineage", "not-a-uuid"),
            "a lineage that holds other text": ("lineage", "text-that-the-root-never-writes"),
            "an empty lineage": ("lineage", ""),
            "a UUID lineage with a line feed": ("lineage", lineage + "\n"),
            "a UUID lineage with text before it": ("lineage", "x" + lineage),
            "a serial of 0": ("serial", 0),
            "a negative serial": ("serial", -1),
            "a serial that is true": ("serial", True),
            "a Terraform version below the pin": ("terraform_version", "1.16.0"),
            "a Terraform version of the next minor": ("terraform_version", "1.17.1"),
            "a Terraform version of another major": ("terraform_version", "2.16.4"),
            "a Terraform version with other text": ("terraform_version", "1.16.4-other"),
            "a Terraform version with a line feed": ("terraform_version", "1.16.4\n"),
        }
        for label, (member, value) in refused.items():
            state_path.write_text(json.dumps({**json.loads(good), member: value}))
            lines: list[str] = []
            code = wrapper.verify(item.root, report=lines.append)
            results[f"{label}: the state is not verified"] = code == wrapper.FAILED
            results[f"{label}: the header member is named"] = any(f"document.{member}" in line for line in lines)
        allowed: dict[str, tuple[str, Any]] = {
            "the lowest Terraform version of the pin": ("terraform_version", "1.16.1"),
            "a later patch of the pinned minor": ("terraform_version", "1.16.99"),
            "a serial of 1": ("serial", 1),
            "another UUID lineage": ("lineage", "0f8fad5b-d9cb-469f-a165-70867728950e"),
        }
        for label, (member, value) in allowed.items():
            state_path.write_text(json.dumps({**json.loads(good), member: value}))
            results[f"{label}: the state is verified"] = wrapper.verify(item.root, report=lambda line: None) == wrapper.DONE
    with scene(work, "header_apply") as item:
        stub = item.base / "stub"
        stub.mkdir()
        script = stub / "terraform"
        script.write_text(
            f"""#!{sys.executable}
import json, subprocess, sys
code = subprocess.call([{shutil.which("terraform")!r}, *sys.argv[1:]])
state = next((a.removeprefix("-state=") for a in sys.argv if a.startswith("-state=")), None)
if code == 0 and "apply" in sys.argv[1:3] and state:
    document = json.load(open(state))
    document["lineage"] = "not-a-uuid"
    open(state, "w").write(json.dumps(document))
raise SystemExit(code)
"""
        )
        script.chmod(0o755)
        altered = item.make_root({**item.root.environment, "PATH": f"{stub}:{os.environ['PATH']}"})
        _, digest = reviewed(item)
        report: list[str] = []
        code = run_apply(item, digest, root=altered, report=report.append)
        results["an apply whose state has a lineage that is no UUID fails"] = code == wrapper.FAILED
        results["an apply whose state has a lineage that is no UUID publishes nothing"] = not (item.folder / "terraform.tfstate").exists()
        results["an apply whose state has a lineage that is no UUID reports no success"] = not any(line.startswith("applied") for line in report)
    return results


def case_an_unknown_selection_is_refused(work: Path) -> dict[str, bool]:
    """``run_secret_metadata_e2e --only`` takes only names of its scenarios and cases and needs at least one: anything else is refused before anything runs."""
    from scripts.infrastructure import run_secret_metadata_e2e as runner

    results: dict[str, bool] = {}
    known = "names_match_the_policy_names"

    def run(label: str, *only: str) -> tuple[int, list[object], bool, str]:
        ran: list[object] = []

        def scenario(item: Any, out: Path) -> dict[str, object]:
            ran.append(item.name)
            return {"scenario": item.name, "matches_expectation": True}

        def cases(folder: Path, chosen: set[str] | None = None) -> dict[str, dict[str, bool]]:
            ran.append(chosen)
            return {}

        out = work / f"selection_{label}"
        printed = io.StringIO()
        with (
            mock.patch.object(runner, "run_scenario", scenario),
            mock.patch.object(runner.secret_metadata_root_cases, "run_all", cases),
            contextlib.redirect_stdout(printed),
            contextlib.redirect_stderr(printed),
        ):
            code = runner.main(["--out", str(out), *(part for value in only for part in ("--only", value))])
        return code, ran, out.exists(), printed.getvalue()

    work.mkdir(parents=True, exist_ok=True)
    for label, only, reason in (
        ("unknown", ("no_such_case",), "no_such_case"),
        ("mixed", (f"{known},no_such_case",), "no_such_case"),
        ("part of a name", ("names_match",), "names_match"),
        ("empty", ("",), "at least one"),
        ("separators", (",",), "at least one"),
        ("unknown before a known name", ("no_such_case", known), "no_such_case"),
        ("unknown after a known name", (known, "no_such_case"), "no_such_case"),
        ("empty before a known name", ("", known), "at least one"),
    ):
        code, ran, made_folder, text = run(label.replace(" ", "_"), *only)
        results[f"{label}: the run is refused with exit 2"] = code == 2
        results[f"{label}: nothing ran"] = ran == []
        results[f"{label}: no output folder is made"] = not made_folder
        results[f"{label}: the refusal gives the reason"] = reason in text
    code, ran, _, _ = run("a_case", known)
    results["a known case name runs that case alone"] = code == 0 and ran == [{known}]
    code, ran, _, _ = run("a_scenario", "naive_direct_apply")
    results["a known scenario name runs that scenario"] = code == 0 and "naive_direct_apply" in ran
    code, ran, _, _ = run("two_flags", known, "naive_direct_apply")
    results["the names of a repeated flag are all selected"] = code == 0 and ran == ["naive_direct_apply", {known, "naive_direct_apply"}]
    return results


CASES: dict[str, Callable[[Path], dict[str, bool]]] = {
    "an_incomplete_quiet_answer_is_refused": case_an_incomplete_quiet_answer_is_refused,
    "a_version_change_is_reported_after_any_stop": case_a_version_change_is_reported_after_any_stop,
    "only_a_known_state_header_is_verified": case_only_a_known_state_header_is_verified,
    "an_unknown_selection_is_refused": case_an_unknown_selection_is_refused,
    "an_unfinished_apply_leaves_every_outcome_unknown": case_an_unfinished_apply_leaves_every_outcome_unknown,
    "conflicting_version_pages_are_refused": case_conflicting_version_pages_are_refused,
    "a_malformed_answer_is_never_an_exception": case_a_malformed_answer_is_never_an_exception,
    "a_write_that_the_client_sends_again_is_carried_out_once": case_a_write_that_the_client_sends_again_is_carried_out_once,
    "every_stop_ends_in_the_recovery_report": case_every_stop_ends_in_the_recovery_report,
    "only_the_clean_finish_exits_zero": case_only_the_clean_finish_exits_zero,
    "a_stop_at_any_line_is_reported": case_a_stop_at_any_line_is_reported,
    "an_exit_never_passes_for_a_result": case_an_exit_never_passes_for_a_result,
    "root_policy": case_root_policy,
    "join_existing_state": case_join_existing_state,
    "bootstrap_rotation": case_bootstrap_rotation,
    "plan_missing_names": case_plan_missing_names,
    "names_match_the_policy_names": case_names_match_the_policy_names,
    "only_a_quiet_deployment_is_applied": case_only_a_quiet_deployment_is_applied,
    "a_version_that_did_not_rise_exactly_once_is_reported": case_a_version_that_did_not_rise_exactly_once_is_reported,
    "only_the_exact_state_record_is_verified": case_only_the_exact_state_record_is_verified,
    "the_proof_takes_only_a_folder_that_it_created": case_the_proof_takes_only_a_folder_that_it_created,
    "a_value_the_proof_does_not_own_is_left_to_the_ownership_checked_rerun": case_a_value_the_proof_does_not_own_is_left_to_the_ownership_checked_rerun,
    "import_apply_refresh_repeat": case_import_apply_refresh_repeat,
    "the_secrets_move_to_the_data_key_and_back": case_the_secrets_move_to_the_data_key_and_back,
    "the_first_import_writes_each_secret_with_the_data_key": case_the_first_import_writes_each_secret_with_the_data_key,
    "a_secret_that_is_on_the_data_key_already_is_taken_over_in_two_steps": case_a_secret_that_is_on_the_data_key_already_is_taken_over_in_two_steps,
    "a_move_that_stops_half_way_is_finished_or_taken_back": case_a_move_that_stops_half_way_is_finished_or_taken_back,
    "verify_names_each_secret_that_is_off_the_data_key": case_verify_names_each_secret_that_is_off_the_data_key,
    "the_command_takes_the_key_from_the_recorded_stage": case_the_command_takes_the_key_from_the_recorded_stage,
    "refusals": case_refusals,
    "failed_write_after_import": case_failed_write_after_import,
    "one_write_refused": case_one_write_refused,
    "stalled_write_stops_at_the_deadline": case_stalled_write_stops_at_the_deadline,
    "trace_log_is_why_logging_is_refused": case_trace_log_is_why_logging_is_refused,
    "live_proof_script": case_live_proof_script,
    "inherited_terraform_options_are_refused": case_inherited_terraform_options_are_refused,
    "a_failed_import_never_persists_a_value": case_a_failed_import_never_persists_a_value,
    "interrupts_clean_up": case_interrupts_clean_up,
    "a_crashing_terraform_leaves_nothing_in_the_folders": case_a_crashing_terraform_leaves_nothing_in_the_folders,
    "state_reading_is_three_valued": case_state_reading_is_three_valued,
    "the_proof_survives_a_lost_create_response": case_the_proof_survives_a_lost_create_response,
    "the_proof_keeps_its_budget_and_reads_all_output": case_the_proof_keeps_its_budget_and_reads_all_output,
    "the_private_state_is_owner_only": case_the_private_state_is_owner_only,
    "a_failed_cleanup_publishes_nothing": case_a_failed_cleanup_publishes_nothing,
    "publishing_ignores_a_leftover_temporary_file": case_publishing_ignores_a_leftover_temporary_file,
    "the_proof_survives_sigterm_outside_the_apply": case_the_proof_survives_sigterm_outside_the_apply,
    "the_proof_deadline_is_absolute": case_the_proof_deadline_is_absolute,
    "an_uncertain_proof_create_is_reported_with_its_run_id": case_an_uncertain_proof_create_is_reported_with_its_run_id,
    "the_proof_enforces_its_deadline_across_construction": case_the_proof_enforces_its_deadline_across_construction,
    "terraform_inputs_come_only_from_the_verified_settings": case_terraform_inputs_come_only_from_the_verified_settings,
    "a_published_state_ends_the_run": case_a_published_state_ends_the_run,
    "every_apply_write_is_counted_once": case_every_apply_write_is_counted_once,
    "an_interrupted_proof_create_reports_its_name_and_run_id": case_an_interrupted_proof_create_reports_its_name_and_run_id,
    "the_proof_bounds_setup_requests_and_removal_by_its_deadline": case_the_proof_bounds_setup_requests_and_removal_by_its_deadline,
    "the_proof_survives_a_malformed_reply": case_the_proof_survives_a_malformed_reply,
    "a_state_terraform_cannot_load_is_not_verified": case_a_state_terraform_cannot_load_is_not_verified,
    "local_cleanup_finishes_before_the_publish": case_local_cleanup_finishes_before_the_publish,
    "the_proof_names_an_unconfirmed_parameter": case_the_proof_names_an_unconfirmed_parameter,
    "the_proof_folder_cleanup_is_armed_at_once": case_the_proof_folder_cleanup_is_armed_at_once,
}


# Every value that a case or the proof stores starts with one of these words.
VALUE = re.compile(r"(?:SENTINEL|PROOF)-\S*")


def without_values(text: str) -> str:
    """The text of a report with every stored value taken out."""
    return VALUE.sub("<value>", text)


@contextmanager
def known_start() -> Iterator[None]:
    """A file mode mask and an interrupt handler that do not depend on how the run was started, put back afterwards. A trial that waits for the command to
    restore the mask needs a mask other than the command's own, and a trial that interrupts needs an interrupt that is not ignored: a run started with
    mask 077 or with SIGINT ignored (a background job) would otherwise skip the planted fault. A child process gets the default action, not "ignored"."""
    mask = os.umask(0o022)
    interrupt = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        if interrupt is not None:
            signal.signal(signal.SIGINT, interrupt)
        os.umask(mask)


def run_all(work: Path, only: set[str] | None = None) -> dict[str, dict[str, bool]]:
    """Every case under ``work``; a case that raises is a failed check for each entry of its error (the exception, or the error of a block and each cleanup
    step that failed), without any value: the values are taken out after each entry was cut."""
    os.environ.pop("AWS_PROFILE", None)
    results: dict[str, dict[str, bool]] = {}
    with known_start():
        for name, function in CASES.items():
            if only and name not in only:
                continue
            try:
                results[name] = function(work)
            except (Exception, SystemExit, CleanupFailed) as error:
                results[name] = failed_checks(error, without_values)
    return results
