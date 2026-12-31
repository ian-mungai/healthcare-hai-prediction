"""Plan and apply the secret metadata root (``infra/secrets``) with the project profile: one direct apply, no saved plan, and a state that holds no value.

    .venv/bin/python -m scripts.infrastructure.secret_metadata_apply init
    .venv/bin/python -m scripts.infrastructure.secret_metadata_apply plan
    CONFIRM_SECRET_METADATA=apply-<PROJECT WITH HYPHENS>-secret-metadata \\
        .venv/bin/python -m scripts.infrastructure.secret_metadata_apply apply --digest <DIGEST>
    .venv/bin/python -m scripts.infrastructure.secret_metadata_apply verify

From the data key cutover stage ``parameters-named`` on (``data_key_cutover.py``) the root puts every secret on the project's data key, whose ARN is the one of
the cutover record. The first apply at that stage writes each secret back once with the key. ``--aws-managed-key`` turns the key off for ``plan``, ``apply``
and ``verify`` alike: that apply writes each secret back once to the AWS managed key of Parameter Store and is the rollback. The data key must stay enabled
until it is done.

``plan`` and ``apply`` choose what each parameter needs from its live key and the published state (``chosen_writes``), so either direction can be run again
after a run that stopped half way, and a secret that a setup path moved off the key is moved back. The provider names the key in a write only when the key
changes, so a secret that is on the data key and not in the state yet is first taken over on the AWS managed key. The commands name it, and the next plan and
apply move it.

The root imports every project parameter and holds its value only in memory (an ephemeral read passed through ``value_wo``). The provider reads an imported
SecureString with its value, so a saved plan, a plan JSON or the state of a failed apply would hold it. This is a one-time exception to the saved-plan rule
(owner, Dec 15 2026). ``plan`` prints the reviewed text (sensitive values are masked) and a digest of it. ``apply`` re-plans, refuses a text that differs from
the reviewed digest and runs one ``terraform apply -auto-approve``.

The apply runs attended. The rewrite puts back the value that the ephemeral read saw, so a secret that someone changes between that read and the
rewrite is undone. Such a write is detected, not blocked: the owner stops the host first and changes no secret while the apply runs. ``apply`` takes no lock
and sets no hold. Before any Terraform command it refuses, with exit 2, unless the project's host Auto Scaling group has desired and in-service capacity 0 and
the project's ECS cluster has no running and no pending task; an answer that is not complete (a page left out, an instance without a known lifecycle state, an
ECS failure entry) refuses too. It records every parameter's version (``DescribeParameters``, metadata only) before the first value is read and reads the
versions again however the run ends, also after a failure or an interrupt: a parameter that a successful apply imports or moves to another key must have risen
by exactly 1 and one that the state already owns on that key or that no apply touched not at all. Every other parameter is named with its two versions, and so
is one whose version could not be read afterwards, for the owner to check and rewrite with the project's secret setup path. Version evidence fails closed: after
an apply that did not finish (a deadline, a signal or any other exit than 0) a write that it sent can still land, so the outcome of every parameter is unknown,
each one is named, an unmoved one too, and the operator reconciles them before running plan or apply again. A name that the listing gives with two different
versions has no version: it refuses the apply before the run and is reported with every listed version after it.

An apply fails by default. Its status is a failure until its last statement, which runs after every step and every cleanup has finished, and whatever ends it
before that (an error, a signal or an exit of any type and status, also in the recovery or in a cleanup) ends in one report and a nonzero status. No code
names the ways out. The report comes from one ``Recovery``, which holds the recorded versions, what was read after the run and whether a state was published,
and it says only that. An answer of AWS that is malformed or that the client cannot parse makes the reading incomplete and is never an exception of its own.

That apply never writes the root folder. It runs in an owner-only private folder (mode 0700, every file in it mode 0600, because every Terraform command
runs under umask 077) that is also its working folder, so a crash file lands there, against a private copy of the published state. A failed import can leave
the decrypted value in that private state for a moment (provider behavior); the folder is deleted on every way out. The private state is read in memory
afterwards. Only a state that is complete and proven clean is published: the whole document equals the record that this root writes (format version 4, a
Terraform version of the root's pinned constraint, a serial of at least 1, a UUID lineage, an empty ``value``, a null ``insecure_value`` and ``value_wo``,
``has_value_wo`` true, the root's tags, identity and check results, no provider private data and nothing else). It is
published only after a successful apply: an atomic replace by a new exclusive file of
mode 0600. Any other outcome publishes nothing, leaves the published state as it was, names the unclean addresses and exits nonzero.

``verify`` checks the published state and then the key of every SecureString in the project's folder (``DescribeParameters``, metadata only). With the data
key it names each one that is not on that key and fails: a setup path that wrote without naming the key moves a parameter back. The pseudonym key versions
are the exception. They are written once and never again, so an old one stays on the AWS managed key; each is listed and fails nothing.

Every Terraform command takes its options from the command line only: an inherited ``TF_*`` variable (a plan file, a data folder, a workspace, variables, a
log, a CLI configuration) is refused, except the offline provider folder of ``init``. Output carries addresses and counts only.

Exit codes: 0 done and verified, 1 a step failed, the run was interrupted or the state is not verified, 2 refused before any change.
"""

from __future__ import annotations

import argparse
import contextlib
import fcntl
import hashlib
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
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Any, overload

from botocore.config import Config

from scripts import data_key, project_names, pseudonym_core
from scripts.infrastructure import data_key_cutover as cutover
from scripts.infrastructure.data_key_policy import PARAMETERS_NAMED
from scripts.infrastructure.render_platform_config import platform_values, project_environment
from scripts.infrastructure.render_project_config import REPO_ROOT, ConfigurationError, load_configuration, verify_project_identity, write_or_check
from scripts.infrastructure.secret_metadata_structure import loads_unique
from scripts.infrastructure.stack_settings import project_parameter_values
from scripts.process import TimeoutExpired, run_command

ROOT_FOLDER = "infra/secrets"
CONFIRM_VARIABLE = "CONFIRM_SECRET_METADATA"
INIT_SECONDS = 180
PLAN_SECONDS = 300
APPLY_SECONDS = 900
STATE_SECONDS = 120
PARAMETER_TYPE = "aws_ssm_parameter"
MODULE_ADDRESS = "module.secret_metadata"
OUTPUT_NAME = "secret_parameter_names"
STATE_FILE = "terraform.tfstate"
PARAMETER_PROVIDER = 'provider["registry.terraform.io/hashicorp/aws"]'
LEGACY_CLI_CONFIG = "TERRAFORM_CONFIG"
PRIVATE_PREFIX = "secret_metadata_"
OWNER_ONLY = 0o077
RENDERED_INPUTS = "deployment.auto.tfvars.json"
INPUT_FILES = re.compile(r"^(terraform\.tfvars(\.json)?|.*\.auto\.tfvars(\.json)?)$")
INPUT_COMMANDS = ("plan", "apply", "console")
ALLOWED_VARIABLES = frozenset({"TF_IN_AUTOMATION", "TF_INPUT"})
PLUGIN_DIR_OPTION = re.compile(r"^-plugin-dir=\S+$")
PROGRESS_LINE = re.compile(r"^\S.*: (Opening|Closing|Refreshing state|Preparing import|Reading|Read complete)")
STATE_KEYS = frozenset({"version", "terraform_version", "serial", "lineage", "outputs", "resources", "check_results"})
RESOURCE_KEYS = frozenset({"module", "mode", "type", "name", "provider", "instances"})
STATE_FORMAT = 4
LINEAGE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
VERSIONS_FILE = REPO_ROOT / ROOT_FOLDER / "versions.tf"
PINNED_TERRAFORM = re.compile(r'required_version\s*=\s*"~> (\d+)\.(\d+)\.(\d+)"')
RELEASE = re.compile(r"(\d+)\.(\d+)\.(\d+)")
# Every lifecycle state that Auto Scaling documents for an instance.
LIFECYCLE_STATES = frozenset(
    {
        "Pending",
        "Pending:Wait",
        "Pending:Proceed",
        "Quarantined",
        "InService",
        "Terminating",
        "Terminating:Wait",
        "Terminating:Proceed",
        "Terminated",
        "Detaching",
        "Detached",
        "EnteringStandby",
        "Standby",
        "Warmed:Pending",
        "Warmed:Pending:Wait",
        "Warmed:Pending:Proceed",
        "Warmed:Terminating",
        "Warmed:Terminating:Wait",
        "Warmed:Terminating:Proceed",
        "Warmed:Terminated",
        "Warmed:Stopped",
        "Warmed:Running",
        "Warmed:Hibernated",
    }
)
INSTANCE_KEY = re.compile(r'\["([^"\[\]]+)"\]$')
DEPENDENCIES = [f"{MODULE_ADDRESS}.ephemeral.{PARAMETER_TYPE}.secret"]
SENSITIVE_PATHS = [[{"type": "get_attr", "value": "value"}], [{"type": "get_attr", "value": "value_wo"}]]
NO_PRIVATE_DATA = "bnVsbA=="  # base64 of JSON null: the provider keeps nothing of its own for a parameter
MANAGED_KEY = data_key.MANAGED_KEY
VALIDATED_VARIABLES = ("aws_profile", "aws_region", "environment", "expected_account_id", "project_name", "writes")
# Given as keyword arguments from a mapping, because the client stubs do not list the endpoint option yet.
CALL_OPTIONS: dict[str, Any] = {
    "connect_timeout": 5,
    "read_timeout": 15,
    "retries": {"total_max_attempts": 3, "mode": "standard"},
    "ignore_configured_endpoint_urls": True,
}
CALL_CONFIG = Config(**CALL_OPTIONS)
MAX_PAGES = 100
DONE, FAILED, REFUSED = 0, 1, 2
UNTOUCHED, UNFINISHED, APPLIED = "untouched", "unfinished", "applied"
VERIFIED, MISSING, UNREADABLE, DIRTY, INCOMPLETE = "verified", "missing", "unreadable", "dirty", "incomplete"


class MetadataApplyError(RuntimeError):
    """A step is refused or failed; the message names the step and never a value."""


@overload
def member[Kind](source: Any, key: str, kind: type[Kind], problem: str) -> Kind: ...
@overload
def member[Kind](source: Any, key: str, kind: type[Kind], problem: str, *, optional: bool) -> Kind | None: ...
def member[Kind](source: Any, key: str, kind: type[Kind], problem: str, *, optional: bool = False) -> Kind | None:
    """One member of an AWS answer, read the only way that an answer is read here: ``source`` must be an object and the member exactly of type ``kind`` (a
    ``bool`` is no ``int``). Anything else raises ``problem``, which says what is missing and never what was found. An ``optional`` member of an object may be
    absent or null."""
    found = source.get(key) if isinstance(source, dict) else None
    if optional and isinstance(source, dict) and found is None:
        return None
    if type(found) is not kind:
        raise MetadataApplyError(problem)
    return found


def next_token(answer: Any, problem: str) -> str:
    """The token of the next page, empty when the answer is the last page; a token of another form is an error, not an end."""
    return member(answer, "NextToken", str, problem, optional=True) or ""


def failure_code(error: Exception) -> str:
    """The error code that AWS gave, or the type of any other exception; never its text, which can hold a part of an answer."""
    try:
        return member(member(getattr(error, "response", None), "Error", dict, ""), "Code", str, "") or type(error).__name__
    except MetadataApplyError:
        return type(error).__name__


@dataclass
class VersionReading:
    """What one listing has given so far: every version of each name that it listed, its KMS key and why the listing is not complete (empty only when it is).
    It is filled while the listing runs, so whatever ends the listing leaves what was read."""

    observed: dict[str, set[int]] = field(default_factory=dict)
    keys: dict[str, str] = field(default_factory=dict)
    problem: str = "the read did not finish"

    @property
    def versions(self) -> dict[str, int]:
        """The version of each name that is listed at one version."""
        return {name: min(seen) for name, seen in self.observed.items() if len(seen) == 1}

    @property
    def conflicting(self) -> dict[str, list[int]]:
        """Every version of each name that is listed at more than one."""
        return {name: sorted(seen) for name, seen in self.observed.items() if len(seen) > 1}


def listed_versions(versions: Sequence[int]) -> str:
    """Two or more versions as one phrase: ``2 and 3``."""
    return ", ".join(str(version) for version in versions[:-1]) + f" and {versions[-1]}"


@dataclass(frozen=True)
class Root:
    """The Terraform root folder, the environment of its commands and, for a root that is not ``infra/secrets``, what it can own.

    ``expected`` holds the resource addresses and ``expected_outputs`` the complete output records (by name, as the state stores them: ``value`` and ``type``)
    that the state of this root must hold. A root without ``expected`` asks Terraform for the keys and names of ``local.secret_names``.

    ``key`` is the KMS key that the root puts its parameters on, and ``writes`` what ``chosen_writes`` chose for each of them (empty before that).

    ``deployment`` holds the five verified settings (profile, region, account, project and environment) that the root's inputs were rendered from. When it is
    set, every command that evaluates the configuration gets them as ``-var`` options, which no tfvars file overrides, and is refused when any other source
    could set an input: another tfvars file in the folder, a rendered file that differs, or an AWS setting of another region, profile or endpoint. A root with
    ``expected`` and no ``deployment`` gives the region, account, project and environment of its parameters as ``expected_record``. ``names`` holds the
    parameter names of a project whose names differ from the committed defaults; they travel with the settings.
    """

    directory: Path
    environment: Mapping[str, str]
    expected: tuple[str, ...] | None = None
    expected_outputs: Mapping[str, Any] | None = None
    deployment: Mapping[str, str] | None = None
    names: Mapping[str, str] = field(default_factory=dict)
    expected_names: Mapping[str, str] | None = None
    expected_record: Mapping[str, str] | None = None
    key: str = MANAGED_KEY
    writes: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)


@dataclass
class StateReading:
    """What a state file holds, read in memory: its status and the addresses behind it, never a value."""

    status: str
    clean: list[str] = field(default_factory=list)
    dirty: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    unexpected: list[str] = field(default_factory=list)

    def describe(self) -> str:
        parts = [self.status]
        for label, addresses in (("dirty", self.dirty), ("missing", self.missing), ("unexpected", self.unexpected)):
            if addresses:
                parts.append(f"{label}: {', '.join(addresses)}")
        return "; ".join(parts)


def check_environment(environment: Mapping[str, str]) -> None:
    """Refuse every Terraform option that the environment could inject: a plan file, a data folder, a workspace, variables, a log or a CLI configuration.

    Only the offline provider folder of ``init`` (``TF_CLI_ARGS_init=-plugin-dir=...``) and the automation switches pass. An empty value is no setting.
    """
    for name, value in sorted(environment.items()):
        if not value or name in ALLOWED_VARIABLES or not (name.startswith("TF_") or name == LEGACY_CLI_CONFIG):
            continue
        if name == "TF_CLI_ARGS_init" and PLUGIN_DIR_OPTION.match(value):
            continue
        raise MetadataApplyError(
            f"unset {name}: Terraform options come from the command line only, and a log, a plan file or a data folder can hold a secret value"
        )


def bound_options(root: Root) -> list[str]:
    """The ``-var`` options for the verified settings, after refusing every other source of Terraform inputs; none for a root without ``deployment``."""
    settings = root.deployment
    if settings is None:
        return []
    folder = root.directory
    stray = sorted(path.name for path in folder.iterdir() if path.name != RENDERED_INPUTS and INPUT_FILES.match(path.name))
    if stray:
        raise MetadataApplyError(f"{', '.join(stray)} would set Terraform inputs besides the verified settings; remove it")
    try:
        rendered = loads_unique((folder / RENDERED_INPUTS).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        rendered = None
    inputs = {**settings, **root.names}
    if rendered != inputs:
        raise MetadataApplyError(f"{RENDERED_INPUTS} does not hold the verified settings; render the inputs again")
    environment = root.environment
    for name, wanted in (("AWS_PROFILE", settings["aws_profile"]), ("AWS_REGION", settings["aws_region"]), ("AWS_DEFAULT_REGION", settings["aws_region"])):
        if environment.get(name) not in (None, "", wanted):
            raise MetadataApplyError(f"{name} names another deployment than the verified settings")
    overrides = sorted(name for name, value in environment.items() if name.startswith("AWS_ENDPOINT_URL") and value)
    if overrides:
        raise MetadataApplyError(f"unset {', '.join(overrides)}: an endpoint override would send the requests elsewhere")
    writes = [f"-var=writes={json.dumps(root.writes, sort_keys=True)}"] if root.writes else []
    return [f"-var={key}={value}" for key, value in sorted(inputs.items())] + writes


def terraform_environment(environment: Mapping[str, str], command: str, bound: bool = False) -> dict[str, str]:
    """The environment of one Terraform command after ``check_environment``; the provider folder option reaches ``init`` only. For a root bound to verified
    settings, endpoints that a config file names are ignored, as they are by the clients of the deployment reads, so both reach the same endpoints."""
    check_environment(environment)
    result = dict(environment)
    if command != "init":
        result.pop("TF_CLI_ARGS_init", None)
    if bound:
        result["AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"] = "true"
    return result


@contextlib.contextmanager
def owner_only() -> Iterator[None]:
    """Umask 077 for the block, so every file that this process or a child of it creates is readable by its owner only."""
    previous = os.umask(OWNER_ONLY)
    try:
        yield
    finally:
        os.umask(previous)


def terraform(root: Root, arguments: Sequence[str], seconds: float, cwd: Path | None = None) -> tuple[int, str]:
    """One Terraform command under a deadline; exit status 124 for the deadline. The output is returned, never printed.

    The command runs under umask 077, in ``cwd`` or, when none is given, in a new private folder that is deleted afterwards: Terraform writes a crash file into
    the folder it was started in, so no crash file lands in the root folder or the caller's folder.
    """
    environment = terraform_environment(root.environment, arguments[0], root.deployment is not None)
    options = bound_options(root) if arguments[0] in INPUT_COMMANDS else []
    command = list(arguments) if arguments[0] == "state" else [arguments[0], "-no-color", *options, *arguments[1:]]
    with contextlib.ExitStack() as stack:
        stack.enter_context(owner_only())
        folder = cwd if cwd is not None else stack.enter_context(private_directory())
        try:
            result = run_command("terraform", [f"-chdir={root.directory}", *command], cwd=folder, env=environment, timeout=seconds)
        except TimeoutExpired:
            return 124, ""
    return result.returncode, result.stdout + result.stderr


@contextlib.contextmanager
def private_directory() -> Iterator[Path]:
    """An owner-only folder (mode 0700) outside the repository that is deleted on every way out, also when a second signal comes; a folder that cannot be
    deleted is an error."""
    folder = Path(tempfile.mkdtemp(prefix=PRIVATE_PREFIX))
    try:
        yield folder
    finally:
        with signals_deferred():
            shutil.rmtree(folder, ignore_errors=True)
            if folder.exists():
                make_deletable(folder)
                shutil.rmtree(folder, ignore_errors=True)
            if folder.exists():
                raise MetadataApplyError(f"the private folder {folder} could not be deleted; delete it by hand, it may hold a value")


def make_deletable(folder: Path) -> None:
    """Make every entry of a folder writable by its owner, so that a second delete can remove it."""
    for path in [folder, *folder.rglob("*")]:
        with contextlib.suppress(OSError):
            path.chmod(stat.S_IRWXU if path.is_dir() and not path.is_symlink() else stat.S_IRUSR | stat.S_IWUSR)


@contextlib.contextmanager
def signals_as_interrupts() -> Iterator[None]:
    """Turn SIGTERM and SIGHUP into ``KeyboardInterrupt`` for the block, so the cleanup of the block runs and ``run_command`` stops its Terraform."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def interrupted(signal_number: int, frame: Any) -> None:
        raise KeyboardInterrupt(f"signal {signal_number}")

    previous = {number: signal.signal(number, interrupted) for number in (signal.SIGTERM, signal.SIGHUP)}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


@contextlib.contextmanager
def signals_deferred() -> Iterator[None]:
    """Hold SIGINT, SIGTERM and SIGHUP for the block and raise ``KeyboardInterrupt`` for the first that came once the block has ended, so a create and the
    record of who owns it are never split. A signal that is ignored (``signals_ignored``) stays ignored."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    received: list[int] = []
    held = [number for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP) if signal.getsignal(number) is not signal.SIG_IGN]
    previous = {number: signal.signal(number, lambda arrived, frame: received.append(arrived)) for number in held}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)
    if received:
        raise KeyboardInterrupt(f"signal {received[0]}")


@contextlib.contextmanager
def signals_ignored() -> Iterator[None]:
    """Ignore SIGINT, SIGTERM and SIGHUP for the block: a bounded cleanup finishes even when a second signal comes."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = {number: signal.signal(number, signal.SIG_IGN) for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        yield
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)


@contextlib.contextmanager
def exclusive(root: Root) -> Iterator[None]:
    """One run at a time on the root folder: a second run is refused at once."""
    descriptor = os.open(root.directory, os.O_RDONLY)
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise MetadataApplyError("another secret metadata run holds the root folder") from None
        yield
    finally:
        os.close(descriptor)


def aws_client(settings: Mapping[str, str], service: str) -> Any:
    """A client of the project profile in the project's region, for the read-only calls of an apply."""
    import boto3

    session: Any = boto3.Session(profile_name=settings["aws_profile"], region_name=settings["aws_region"])
    return session.client(service, config=CALL_CONFIG)


class DeploymentReads:
    """The read-only AWS calls of one apply: whether the deployment is quiet and the parameters' versions. No call returns or changes a value.

    ``settings`` are the verified deployment settings; the host group and the cluster carry the names that the platform and IAM stacks build from the project
    and the environment. ``connect`` makes the client of one service.
    """

    def __init__(self, settings: Mapping[str, str], connect: Callable[[Mapping[str, str], str], Any]) -> None:
        self.settings = settings
        self.connect = connect
        self.group = f"{settings['project_name']}_host_{settings['environment']}"
        self.cluster = f"{settings['project_name']}_cluster_{settings['environment']}"

    def call(self, what: str, service: str, operation: str, **arguments: Any) -> Any:
        """The answer of one operation, which is read with ``member`` only. Every failure of the client, also one to parse the answer, is the same error."""
        try:
            return getattr(self.connect(self.settings, service), operation)(**arguments)
        except Exception as error:
            raise MetadataApplyError(f"{what} could not be read ({failure_code(error)})") from None

    def require_quiet(self) -> None:
        """Refuse unless the host group has desired and in-service capacity 0 and the cluster has no running and no pending task, by answers that are
        complete: every page of the group listing, a known lifecycle state for every instance and a cluster answer with an empty failure list."""
        try:
            self.check_host_group()
            self.check_cluster()
        except MetadataApplyError as error:
            raise MetadataApplyError(f"{error}; nothing was changed") from None

    def check_host_group(self) -> None:
        group = self.host_group()
        what = f"the host group {self.group}"
        unknown_state = f"{what} lists an instance without a known lifecycle state"
        instances = member(group, "Instances", list, f"{what} was answered without its instance list")
        states = [member(instance, "LifecycleState", str, unknown_state) for instance in instances]
        if not LIFECYCLE_STATES.issuperset(states):
            raise MetadataApplyError(unknown_state)
        desired = member(group, "DesiredCapacity", int, f"{what} was answered without its desired capacity")
        in_service = states.count("InService")
        if desired or in_service:
            raise MetadataApplyError(f"{what} has desired capacity {desired} and {in_service} instance(s) in service, so stop the host and run the apply again")

    def check_cluster(self) -> None:
        answer = self.call("the cluster", "ecs", "describe_clusters", clusters=[self.cluster])
        what = f"the cluster {self.cluster}"
        failed = f"{what} was not found or was answered with a failure or without its failure list"
        if member(answer, "failures", list, failed):
            raise MetadataApplyError(failed)
        nameless = f"{what} was answered with a cluster list that is missing or malformed"
        clusters = [item for item in member(answer, "clusters", list, nameless) if member(item, "clusterName", str, nameless) == self.cluster]
        if len(clusters) != 1:
            raise MetadataApplyError(f"{what} was not found")
        running, pending = (member(clusters[0], key, int, f"{what} was answered without its task counts") for key in ("runningTasksCount", "pendingTasksCount"))
        if running or pending:
            raise MetadataApplyError(f"{what} has {running} running and {pending} pending task(s), so stop them and run the apply again")

    def host_group(self) -> Any:
        """The one listing of the host group over all pages of the answer; a listing that does not end, holds no page list or names the group not exactly once
        is refused."""
        what = f"the host group {self.group}"
        malformed = f"{what} was answered without a group list or with a malformed one"
        groups: list[Any] = []
        arguments: dict[str, Any] = {"AutoScalingGroupNames": [self.group]}
        for _ in range(MAX_PAGES):
            answer = self.call("the host group", "autoscaling", "describe_auto_scaling_groups", **arguments)
            listed = member(answer, "AutoScalingGroups", list, malformed)
            groups.extend(item for item in listed if member(item, "AutoScalingGroupName", str, malformed) == self.group)
            token = next_token(answer, malformed)
            if not token:
                break
            arguments["NextToken"] = token
        else:
            raise MetadataApplyError(f"the listing of {what} did not end")
        if not groups:
            raise MetadataApplyError(f"{what} was not found")
        if len(groups) != 1:
            raise MetadataApplyError(f"{what} is listed {len(groups)} times")
        return groups[0]

    def read_versions(self, names: Collection[str], reading: VersionReading) -> None:
        """Fill ``reading`` with the versions that ``DescribeParameters`` gives for the named parameters, over all its pages. A malformed member and a page that
        fails make the reading incomplete and keep everything else that was read."""
        what = "the parameter versions"
        malformed = f"{what} could not be read: Parameter Store answered without a parameter list or with a malformed one"
        problem = ""
        arguments: dict[str, Any] = {"ParameterFilters": [{"Key": "Name", "Option": "Equals", "Values": sorted(names)}], "MaxResults": 50}
        for _ in range(MAX_PAGES):
            try:
                answer = self.call(what, "ssm", "describe_parameters", **arguments)
                for item in member(answer, "Parameters", list, malformed):
                    try:
                        name, version = member(item, "Name", str, malformed), member(item, "Version", int, malformed)
                    except MetadataApplyError as error:
                        problem = str(error)
                        continue
                    if name in names:
                        reading.observed.setdefault(name, set()).add(version)
                        reading.keys[name] = member(item, "KeyId", str, malformed, optional=True) or ""
                token = next_token(answer, malformed)
            except MetadataApplyError as error:
                problem = str(error)
                break
            if not token:
                break
            arguments["NextToken"] = token
        else:
            problem = f"{what} could not be read: the listing did not end"
        reading.problem = problem

    def versions(self, names: Collection[str]) -> VersionReading:
        """The version and the key of every named parameter; a listing that is not complete, a name without a version or a name with conflicting versions is an
        error."""
        reading = VersionReading()
        self.read_versions(names, reading)
        if reading.conflicting:
            conflicts = "; ".join(f"{name} at versions {listed_versions(seen)}" for name, seen in sorted(reading.conflicting.items()))
            raise MetadataApplyError(
                f"the parameter versions could not be read: Parameter Store lists {conflicts}, so nothing was changed; "
                "find out who writes it, reconcile it and run the command again"
            )
        if reading.problem:
            raise MetadataApplyError(reading.problem)
        absent = sorted(set(names) - set(reading.versions))
        if absent:
            raise MetadataApplyError(
                f"the parameter versions could not be read: Parameter Store lists no {', '.join(absent)}; "
                "a name that does not exist yet needs its setup code to run first"
            )
        return reading

    def secret_keys(self) -> dict[str, str]:
        """The KMS key of every SecureString in the project's folder, by name, over all pages of ``DescribeParameters``; an incomplete listing is an error."""
        what = "the keys of the parameters"
        malformed = f"{what} could not be read: Parameter Store answered without a parameter list or with a malformed one"
        folder = f"/{self.settings['project_name']}/"
        arguments: dict[str, Any] = {"ParameterFilters": [{"Key": "Name", "Option": "BeginsWith", "Values": [folder]}], "MaxResults": 50}
        found: dict[str, tuple[str, str, int]] = {}
        for _ in range(MAX_PAGES):
            answer = self.call(what, "ssm", "describe_parameters", **arguments)
            for item in member(answer, "Parameters", list, malformed):
                name, kind = member(item, "Name", str, malformed), member(item, "Type", str, malformed)
                held = (kind, member(item, "KeyId", str, malformed) if kind == "SecureString" else "", member(item, "Version", int, malformed))
                if found.setdefault(name, held) != held:
                    raise MetadataApplyError(f"{what} changed while they were read: {name} is listed twice with different answers. Run the command again")
            token = next_token(answer, malformed)
            if not token:
                return {name: key for name, (kind, key, _) in found.items() if kind == "SecureString"}
            arguments["NextToken"] = token
        raise MetadataApplyError(f"{what} could not be read: the listing did not end")


def version_findings(recorded: Mapping[str, int], reading: VersionReading, rewritten: Collection[str], stage: str) -> dict[str, str]:
    """One sentence for every parameter whose version moved in a way that this run alone does not explain, whose version could not be read afterwards or whose
    outcome is unknown.

    A successful apply rewrites each parameter that it imports or moves to another key once (``rewritten``) and no other, and before an apply starts the run
    rewrites nothing. An apply that did not finish may have sent a write that lands after this read, so no version of any parameter proves its outcome: an
    unmoved one is named too.
    """
    findings: dict[str, str] = {}
    for name, before in sorted(recorded.items()):
        after = reading.versions.get(name)
        conflicting = reading.conflicting.get(name)
        if conflicting:
            findings[name] = (
                f"version {before} before the apply, conflicting versions {listed_versions(conflicting)} after it, so none of them is taken as its "
                "version and a write by someone else is not ruled out; reconcile it before resuming, and rewrite it with the project's secret setup path if it "
                "was written meanwhile"
            )
        elif after is None:
            findings[name] = (
                f"version {before} before the apply, no version could be read after it, so a write by someone else is not ruled out; compare it before "
                "anything uses the secret, and rewrite it with the project's secret setup path if it was written meanwhile"
            )
        elif stage == UNFINISHED and after == before:
            findings[name] = (
                f"version {before} before the apply, {after} after it. The apply did not finish, so the outcome is unknown: a write that this run sent "
                "can still land; reconcile it before resuming"
            )
        elif stage == UNFINISHED and after - before == 1:
            findings[name] = (
                f"version {before} before the apply, {after} after it. The apply did not finish, so the rise cannot be attributed: it can be this "
                "run's rewrite or a write by someone else that the run undid; check the value and rewrite it with the project's secret setup path"
            )
        elif after - before != (1 if name in rewritten and stage == APPLIED else 0):
            findings[name] = (
                f"version {before} before the apply, {after} after it, so it was written by someone else or not rewritten by this run, and a value "
                "written meanwhile may have been undone; rewrite it with the project's secret setup path"
            )
    return findings


def review_text(output: str) -> str:
    """The plan text without the progress lines, whose timings change between runs."""
    return "\n".join(line for line in output.splitlines() if not PROGRESS_LINE.match(line)).strip()


def digest_of(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def plan(root: Root, seconds: float = PLAN_SECONDS, captured: list[str] | None = None) -> tuple[int, str]:
    """The reviewed plan text; nothing is saved and the human text masks sensitive values. ``captured`` receives the raw output for a search."""
    check_environment(root.environment)
    code, output = terraform(root, ["plan", "-input=false", "-lock-timeout=60s"], seconds)
    if captured is not None:
        captured.append(output)
    return code, review_text(output)


@dataclass(frozen=True)
class Expectation:
    """What the state of a root must hold: its resource addresses, its output records and the parameter name and KMS key of each address."""

    addresses: list[str]
    outputs: dict[str, Any]
    names: dict[str, str]
    record: Mapping[str, str]
    validated: tuple[str, ...]
    keys: dict[str, str]


def expectation(root: Root, seconds: float = STATE_SECONDS) -> Expectation | None:
    """The addresses, output records and parameter names that the root's state must hold, from Terraform's own evaluation of ``local.secret_names`` against an
    empty state, so that no state file decides what is expected; ``None`` when they cannot be evaluated."""
    if root.expected is not None:
        if root.expected_names is None or root.expected_record is None:
            return None
        return Expectation(
            list(root.expected),
            dict(root.expected_outputs or {}),
            dict(root.expected_names),
            dict(root.expected_record),
            (),
            dict.fromkeys(root.expected, root.key),
        )
    if root.deployment is None:
        return None
    check_environment(root.environment)
    with private_directory() as folder:
        try:
            result = run_command(
                "terraform",
                [f"-chdir={root.directory}", "console", "-no-color", f"-state={folder / 'no_state.tfstate'}", *bound_options(root)],
                cwd=folder,
                env=terraform_environment(root.environment, "console", root.deployment is not None),
                timeout=seconds,
                input_text="jsonencode(local.secret_names)\n",
            )
        except TimeoutExpired:
            return None
    if result.returncode != 0:
        return None
    try:
        named = json.loads(json.loads(result.stdout.strip()))
    except ValueError:
        return None
    if not isinstance(named, dict) or not named or not all(isinstance(key, str) and isinstance(value, str) for key, value in named.items()):
        return None
    addresses = {f'{MODULE_ADDRESS}.{PARAMETER_TYPE}.secret["{key}"]': value for key, value in sorted(named.items())}
    outputs = {OUTPUT_NAME: {"value": sorted(addresses.values()), "type": ["list", "string"]}}
    keys = {f'{MODULE_ADDRESS}.{PARAMETER_TYPE}.secret["{key}"]': str(root.writes.get(key, {}).get("key_id", root.key)) for key in named}
    return Expectation(list(addresses), outputs, addresses, dict(root.deployment), VALIDATED_VARIABLES, keys)


def held_write_versions(state: Path) -> dict[str, int]:
    """The write-only version of each parameter in the published state, by its key; nothing for a state that cannot be read, which ``planned_apply`` refuses."""
    try:
        instances = loads_unique(state.read_text(encoding="utf-8"))["resources"][0]["instances"]
        return {item["index_key"]: int(item["attributes"]["value_wo_version"] or 0) for item in instances}
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return {}


@dataclass(frozen=True)
class Choice:
    """What one apply writes: the root with its ``writes``, the names that it writes once and the names of those that need a second plan and apply."""

    root: Root
    rewritten: frozenset[str]
    unfinished: tuple[str, ...]


def chosen_writes(root: Root, wanted: Expectation, reading: VersionReading) -> Choice:
    """Choose the key and the write-only version of each parameter. The provider writes a parameter when either changes. It sends the value only with another
    write-only version and names the key only when the key changes, and a write without a key goes to the AWS managed key. So the two change together, and a
    parameter that is on its key already keeps both.

    A parameter that is not in the state yet is always written. When it is on the data key already, that write would lose the key, so it is taken over on the
    AWS managed key and the next apply moves it."""
    held = held_write_versions(root.directory / STATE_FILE)
    writes: dict[str, dict[str, Any]] = {}
    rewritten, unfinished = set(), []
    for address, name in wanted.names.items():
        key = instance_key(address)
        live = reading.keys.get(name)
        if not live:
            raise MetadataApplyError(f"the key of {name} could not be read, so nothing was changed")
        taken_over = key in held
        first_on_managed = not taken_over and live == root.key != MANAGED_KEY
        writes[key] = {"key_id": MANAGED_KEY if first_on_managed else root.key, "value_wo_version": held.get(key, 0) + (not taken_over or live != root.key)}
        if not taken_over or live != root.key:
            rewritten.add(name)
        if first_on_managed:
            unfinished.append(name)
    return Choice(replace(root, writes=writes), frozenset(rewritten), tuple(sorted(unfinished)))


def second_run_line(names: Sequence[str]) -> str:
    """What the operator does about the secrets that this run leaves on the AWS managed key."""
    return f"run plan and apply once more after this apply to put {', '.join(names)} on the data key: a secret that is on it is first taken over without it"


def is_dirty(values: Mapping[str, Any]) -> bool:
    """True when a parameter's state holds a value or does not show the write-only mode."""
    return bool(values.get("value") or values.get("insecure_value") or values.get("value_wo")) or values.get("has_value_wo") is not True


def canonical(value: Any) -> str:
    """One text per JSON value, so a comparison tells ``1``, ``1.0`` and ``true`` apart and ignores the order of an object's members."""
    return json.dumps(value, sort_keys=True)


def instance_key(address: str) -> str:
    """The key of a parameter in its address, empty for an address without one."""
    found = INSTANCE_KEY.search(address)
    return found.group(1) if found else ""


def expected_instance(address: str, wanted: Expectation, version: int, write_version: int) -> dict[str, Any] | None:
    """The instance that this root writes for the parameter at ``address`` with the given parameter version and write-only version; ``None`` for an address
    that it does not own."""
    name, key = wanted.names.get(address), instance_key(address)
    if name is None or not key:
        return None
    record = wanted.record
    region, account = record["aws_region"], record["expected_account_id"]
    return {
        "index_key": key,
        "schema_version": 0,
        "attributes": {
            "allowed_pattern": "",
            "arn": f"arn:aws:ssm:{region}:{account}:parameter{name}",
            "data_type": "text",
            "description": "",
            "has_value_wo": True,
            "id": name,
            "insecure_value": None,
            "key_id": wanted.keys[address],
            "name": name,
            "overwrite": None,
            "region": region,
            "tags": {},
            "tags_all": {"Environment": record["environment"], "Project": record["project_name"]},
            "tier": "Standard",
            "type": "SecureString",
            "value": "",
            "value_wo": None,
            "value_wo_version": write_version,
            "version": version,
        },
        "sensitive_attributes": SENSITIVE_PATHS,
        "identity_schema_version": 0,
        "identity": {"account_id": account, "name": name, "region": region},
        "private": NO_PRIVATE_DATA,
        "dependencies": DEPENDENCIES,
    }


def instance_matches(address: str, instance: Mapping[str, Any], wanted: Expectation) -> bool:
    """True when the instance equals the expected record in every member. The parameter's version and its write-only version count writes: each must be a whole
    number of at least 1. The order of the two sensitive paths is free."""
    attributes = instance.get("attributes")
    found = attributes if isinstance(attributes, dict) else {}
    version, write_version = found.get("version"), found.get("value_wo_version")
    if type(version) is not int or version < 1 or type(write_version) is not int or write_version < 1:
        return False
    expected = expected_instance(address, wanted, version, write_version)
    paths = instance.get("sensitive_attributes")
    if expected is None or not isinstance(paths, list):
        return False
    return canonical({**instance, "sensitive_attributes": sorted(paths, key=canonical)}) == canonical(
        {**expected, "sensitive_attributes": sorted(SENSITIVE_PATHS, key=canonical)}
    )


def passed(kind: str, address: str, objects: Sequence[str]) -> dict[str, Any]:
    """The check result of one configuration object whose checks all passed."""
    return {"object_kind": kind, "config_addr": address, "status": "pass", "objects": [{"object_addr": item, "status": "pass"} for item in sorted(objects)]}


def pinned_terraform(version: Any) -> bool:
    """True for a release that the root's ``required_version`` allows: the pinned major and minor version, from the pinned patch on."""
    pinned = PINNED_TERRAFORM.search(VERSIONS_FILE.read_text(encoding="utf-8"))
    found = RELEASE.fullmatch(version) if isinstance(version, str) else None
    if pinned is None or found is None:
        return False
    major, minor, patch = (int(part) for part in found.groups())
    return (major, minor) == (int(pinned[1]), int(pinned[2])) and patch >= int(pinned[3])


def header_offenders(document: Mapping[str, Any]) -> list[str]:
    """The members of the state's header that hold anything but what this root's Terraform writes there."""
    serial, lineage = document.get("serial"), document.get("lineage")
    known = {
        "version": canonical(document.get("version")) == canonical(STATE_FORMAT),
        "terraform_version": pinned_terraform(document.get("terraform_version")),
        "serial": type(serial) is int and serial >= 1,
        "lineage": isinstance(lineage, str) and LINEAGE.fullmatch(lineage) is not None,
    }
    return [f"document.{key}" for key, ok in known.items() if not ok]


def check_results_match(found: Any, wanted: Expectation) -> bool:
    """True when the check results are exactly the passed precondition of every parameter and the passed validations of the root, in any order."""
    expected = [passed("var", f"var.{name}", [f"var.{name}"]) for name in wanted.validated]
    expected.append(passed("resource", f"{MODULE_ADDRESS}.{PARAMETER_TYPE}.secret", wanted.addresses))
    if not isinstance(found, list) or not all(isinstance(entry, dict) and isinstance(entry.get("objects"), list) for entry in found):
        return False
    ordered = [{**entry, "objects": sorted(entry["objects"], key=canonical)} for entry in found]
    return canonical(sorted(ordered, key=canonical)) == canonical(sorted(expected, key=canonical))


def read_state(root: Root, state: Path | None = None, seconds: float = STATE_SECONDS) -> StateReading:
    """Read a whole state document in memory: ``missing`` (no file or nothing in it), ``unreadable`` (also a document with a repeated member, which a reader
    could take two ways, and one that Terraform itself cannot list), ``dirty`` (an entry holds a value), ``incomplete`` (an expected address or output is
    absent, or any part of the document differs from the record that this root writes) or ``verified``. The file is never changed and no value is printed."""
    path = state if state is not None else root.directory / STATE_FILE
    if not path.is_file() or path.stat().st_size == 0:
        return StateReading(MISSING)
    try:
        document = loads_unique(path.read_text(encoding="utf-8"))
        resources, outputs = document["resources"], document["outputs"]
        if document["version"] != STATE_FORMAT or not isinstance(resources, list) or not isinstance(outputs, dict):
            return StateReading(UNREADABLE)
    except (ValueError, KeyError, TypeError, OSError):
        return StateReading(UNREADABLE)
    wanted = expectation(root, seconds)
    if wanted is None:
        return StateReading(UNREADABLE)
    clean: list[str] = []
    dirty: list[str] = []
    unexpected = [f"document.{key}" for key in sorted(set(document) - STATE_KEYS)]
    for name, item in outputs.items():
        record = wanted.outputs.get(name)
        if record is None or canonical(item) not in (canonical(record), canonical({**record, "sensitive": False})):
            unexpected.append(f"output.{name}")
    missing_outputs = [f"output.{name}" for name in wanted.outputs if name not in outputs]
    seen: set[str] = set()
    heads: set[str] = set()
    for entry in resources:
        if not isinstance(entry, dict) or not isinstance(entry.get("instances"), list):
            unexpected.append("resource.invalid")
            continue
        head = f"{entry.get('module', '')}.{entry.get('type', '')}.{entry.get('name', '')}".strip(".")
        envelope_ok = set(entry) == RESOURCE_KEYS and (entry["module"], entry["mode"], entry["type"], entry["name"], entry["provider"]) == (
            MODULE_ADDRESS,
            "managed",
            PARAMETER_TYPE,
            "secret",
            PARAMETER_PROVIDER,
        )
        if not envelope_ok or head in heads:
            unexpected.append(head + (" (duplicate resource entry)" if head in heads else ""))
        heads.add(head)
        for instance in entry["instances"]:
            instance = instance if isinstance(instance, dict) else {}
            address = f'{head}["{instance.get("index_key", "")}"]'
            if address in seen:
                unexpected.append(f"{address} (duplicate)")
                continue
            seen.add(address)
            attributes = instance.get("attributes")
            if envelope_ok and isinstance(attributes, dict) and is_dirty(attributes):
                dirty.append(address)
            elif envelope_ok and instance_matches(address, instance, wanted):
                clean.append(address)
            else:
                unexpected.append(address)
    found = set(clean) | set(dirty)
    unexpected += [address for address in found if address not in wanted.addresses]
    missing = [address for address in wanted.addresses if address not in found] + missing_outputs
    if not resources and not set(unexpected) - {"document.check_results"}:
        return StateReading(MISSING)
    unexpected += header_offenders(document)
    if not missing and not dirty and not check_results_match(document.get("check_results"), wanted):
        unexpected.append("document.check_results")
    status = DIRTY if dirty else INCOMPLETE if missing or unexpected else VERIFIED
    if status == VERIFIED:
        listed = state_addresses(root, path.resolve(), seconds)
        if listed is None or not set(clean) <= set(listed):
            return StateReading(UNREADABLE)
    return StateReading(status, sorted(clean), sorted(dirty), sorted(missing), sorted(set(unexpected)))


def state_addresses(root: Root, state: Path | None = None, seconds: float = STATE_SECONDS) -> list[str] | None:
    """Every resource address in a state; ``None`` when the state cannot be listed."""
    arguments = ["state", "list"] + ([f"-state={state}"] if state is not None else [])
    code, output = terraform(root, arguments, seconds)
    if code == 0:
        return [line.strip() for line in output.splitlines() if line.strip()]
    return [] if "No state file was found" in output else None


def scrub(root: Root, addresses: Sequence[str], state: Path | None = None, seconds: float = STATE_SECONDS) -> list[str]:
    """Remove the given resources from a state; return the addresses still there. The backup that ``terraform state rm`` always writes goes to a private
    folder that is deleted at once, so no copy of the state with a value stays anywhere readable."""
    if addresses:
        with private_directory() as folder:
            target = [f"-state={state}"] if state is not None else []
            terraform(root, ["state", "rm", f"-backup={folder / 'rm.backup'}", *target, *addresses], seconds, cwd=folder)
    remaining = state_addresses(root, state, seconds)
    return [address for address in addresses if remaining is None or address in remaining]


def remove_errored_state(folder: Path) -> None:
    """Remove an ``errored.tfstate`` from the root folder. One that cannot be removed (a folder of that name, for example) is an error, raised before the
    state is published."""
    path = folder / "errored.tfstate"
    try:
        path.unlink(missing_ok=True)
    except OSError as error:
        raise MetadataApplyError(f"{path} could not be removed ({type(error).__name__}); move it away before the next apply") from None


def discard_errored_state(folder: Path, report: Callable[[str], None]) -> None:
    """The same removal on the way out of a run, whatever the run did: a failure is reported and replaces no other outcome."""
    try:
        remove_errored_state(folder)
    except MetadataApplyError as error:
        report(str(error))


def stage(source: Path, target: Path) -> Path:
    """Write the private state to a new exclusive file of mode 0600 in the folder of the published state, ready for the atomic replace. A file that is already
    there under any name is never reused, so its mode never decides the mode of the state."""
    descriptor, name = tempfile.mkstemp(prefix=f".{target.name}.", suffix=".publish", dir=target.parent)
    staging = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(source.read_bytes())
        staging.chmod(stat.S_IRUSR | stat.S_IWUSR)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise
    return staging


def confirm_word(project: str) -> str:
    """The word that ``apply`` needs for ``project``."""
    return project_names.confirmation(project, "secret-metadata")


def apply(
    root: Root,
    reviewed_digest: str,
    confirmation: str,
    *,
    reads: DeploymentReads | None,
    report: Callable[[str], None] = print,
    seconds: float = APPLY_SECONDS,
    captured: list[str] | None = None,
    plan_seconds: float = PLAN_SECONDS,
    deadline: float | None = None,
) -> int:
    """Re-plan, refuse a text that differs from the reviewed digest, run one direct apply in a private folder and publish only a state that is proven clean.

    ``reads`` are the read-only calls of the project's deployment: the quiet check comes before any Terraform command and the parameter versions are compared
    around the run, and every way out ends in the report of ``Recovery``. ``None`` makes neither and is for the throwaway parameter of the live proof, which no
    service reads and which the proof itself recovers: a failure is raised to it. ``deadline`` is an absolute
    ``time.monotonic()`` time that every step of the run, the plan, the state reads and the apply itself, is cut to, so the steps of one apply cannot add up
    past it.
    """
    check_environment(root.environment)
    wanted = confirm_word((root.deployment or root.expected_record or {}).get("project_name", ""))
    if confirmation != wanted:
        raise MetadataApplyError(f"set {CONFIRM_VARIABLE}={wanted} to apply")
    recovery = None if reads is None else Recovery(reads, report, root.directory / STATE_FILE)
    say = report if recovery is None else recovery.say

    def steps() -> int:
        if recovery is not None:
            recovery.reads.require_quiet()
        with exclusive(root), owner_only(), contextlib.ExitStack() as cleanup:
            cleanup.callback(discard_errored_state, root.directory, say)
            remove_errored_state(root.directory)
            chosen = root if recovery is None else recovery.record(root, limited(deadline, min(plan_seconds, STATE_SECONDS)))
            return planned_apply(chosen, reviewed_digest, recovery, say, seconds, captured, plan_seconds, deadline)

    if recovery is None:
        with signals_as_interrupts():
            return steps()
    status = code = FAILED
    try:
        with signals_as_interrupts():
            try:
                code = steps()
            finally:
                recovery.finish(code, sys.exception())
        status = code  # the only statement that can make the status of an apply 0; every step and every cleanup is behind it
    finally:
        recovery.leave(status, sys.exception())
    return status


def limited(deadline: float | None, limit: float) -> float:
    """The seconds a step may take: its own limit or what is left before the absolute ``deadline``; a step with nothing left does not start."""
    if deadline is None:
        return limit
    left = deadline - time.monotonic()
    if left < 1:
        raise MetadataApplyError("the deadline of this run is used up, so the next step did not start")
    return min(limit, left)


class Recovery:
    """Everything that one apply knows about the parameters, and the report that is made from it alone: the versions ``recorded`` before any value is read, how
    far the apply got (``stage``), the names that the apply writes (``rewritten``), what was read after the run (``reading``) and which file is the
    new state (``staged``). ``said`` holds the lines that were reported, so a report that was cut short is completed and never repeated."""

    def __init__(self, reads: DeploymentReads, report: Callable[[str], None], target: Path) -> None:
        self.reads = reads
        self.report = report
        self.target = target
        self.recorded: Mapping[str, int] = {}
        self.stage = UNTOUCHED
        self.rewritten: Collection[str] = ()
        self.unfinished: Sequence[str] = ()
        self.reading: VersionReading | None = None
        self.staged: int | None = None
        self.said: list[str] = []

    def say(self, line: str) -> None:
        """Report one line; on standard error when the report does not take it, for example because the reader of a pipe has gone away."""
        taken = False
        try:
            with contextlib.suppress(Exception):
                self.report(line)
                taken = True
        finally:
            if not taken:
                sys.stderr.write(f"{line}\n")
            self.said.append(line)

    def record(self, root: Root, seconds: float) -> Root:
        """Take the names that the root owns and the version of each of its parameters now, before any value is read, and return the root with the key and the
        write that each parameter gets."""
        wanted = expectation(root, seconds)
        if wanted is None:
            raise MetadataApplyError("the parameter names of the root could not be evaluated, so nothing was applied")
        reading = self.reads.versions(set(wanted.names.values()))
        choice = chosen_writes(root, wanted, reading)
        self.recorded, self.rewritten, self.unfinished = reading.versions, choice.rewritten, choice.unfinished
        return choice.root

    def read(self) -> None:
        """Read the versions again, once; a signal waits until the listing has ended. A read that something cut short is not made again: what it gave stays."""
        with signals_deferred():
            if self.reading is None and self.recorded:
                self.reading = VersionReading()
                self.reads.read_versions(set(self.recorded), self.reading)

    def findings(self) -> dict[str, str]:
        """What ``version_findings`` says of the recorded versions and of the reading as it is."""
        return version_findings(self.recorded, self.reading or VersionReading(), self.rewritten, self.stage)

    def observations(self) -> list[str]:
        """One line for a reading that is not complete and one for every finding."""
        problem = (self.reading or VersionReading()).problem if self.recorded else ""
        lines = [f"the parameter versions could not be read after the apply ({problem})"] if problem else []
        return [*lines, *(f"{name}: {finding}" for name, finding in self.findings().items())]

    def published(self) -> bool:
        """Whether the published state is the file that this run staged: the atomic replace keeps the file, so no failure around it can leave this wrong."""
        return self.staged is not None and self.target.is_file() and self.target.stat().st_ino == self.staged

    def refused(self, stop: BaseException | None) -> bool:
        """Whether the run was refused before ``terraform apply`` started; the command prints the reason."""
        return self.stage == UNTOUCHED and isinstance(stop, MetadataApplyError)

    def finish(self, status: int, stop: BaseException | None) -> None:
        """Read the versions unless that was done and report what is known; nothing for the status ``DONE``. A line that cannot be reported stops no other:
        the status is a failure already."""
        if status == DONE:
            return
        with signals_ignored():
            self.read()
            for line in (*self.observations(), *self.stops(stop), self.conclusion()):
                if line not in self.said:
                    with contextlib.suppress(BaseException):
                        self.say(line)

    def leave(self, status: int, stop: BaseException | None) -> None:
        """The way out of the process: complete the report, also one that a second failure stopped, and end with ``FAILED``, whatever was raised. Only a clean
        finish and a refusal, which the command gives its own status, go on from here."""
        ended = False
        try:
            self.finish(status, stop)
            ended = status == DONE or self.refused(stop)
        finally:
            if not ended:
                raise SystemExit(FAILED) from None

    def stops(self, stop: BaseException | None) -> list[str]:
        """What ended the run and, when a cleanup failed on the way out, what had ended it before; never the text of an error that is not this module's."""
        lines: list[str] = []
        if self.refused(stop):
            return lines
        while stop is not None:
            if isinstance(stop, KeyboardInterrupt):
                lines.append("the run was interrupted")
            else:
                lines.append(f"the run stopped: {stop}" if isinstance(stop, MetadataApplyError) else f"the run stopped with {type(stop).__name__}")
            stop = None if stop.__suppress_context__ else stop.__context__
        return lines

    def conclusion(self) -> str:
        """What the operator does next, by what is known of the parameters and of the state."""
        if self.stage == UNTOUCHED:
            return "terraform apply was not started, so this run wrote no parameter and published no state"
        state = "the new state is published" if self.published() else "no state was published, so the published state is as it was"
        if self.stage == UNFINISHED:
            return (
                f"the apply did not finish, so the outcome of all {len(self.recorded)} parameters is unknown, and {state}. Reconcile before you run plan or "
                "apply again: once no request of this run can still arrive, read each version again, compare it with what this run reported "
                "for it and rewrite with the project's secret setup path every parameter that someone else wrote or that a late write of this run changed back"
            )
        findings = self.findings()
        if not self.observations():
            return (
                f"terraform apply had finished and the comparison of all {len(self.recorded)} versions was complete with nothing outstanding, so no "
                f"parameter's outcome is unknown; {state}"
            )
        outstanding = f"check {', '.join(findings)} before anything uses them" if findings else "read the versions again, the listing was incomplete"
        return f"terraform apply had finished; {outstanding}; {state}"


def planned_apply(
    root: Root,
    reviewed_digest: str,
    recovery: Recovery | None,
    report: Callable[[str], None],
    seconds: float,
    captured: list[str] | None,
    plan_seconds: float,
    deadline: float | None,
) -> int:
    """The re-plan, the apply in a private folder and the publish of a state that is proven clean."""
    published = root.directory / STATE_FILE
    steps = min(plan_seconds, STATE_SECONDS)
    code, text = plan(root, limited(deadline, plan_seconds), captured)
    if code != 0:
        raise MetadataApplyError("the plan failed, so nothing was applied; a name that does not exist yet needs its setup code to run first")
    if digest_of(text) != reviewed_digest:
        raise MetadataApplyError(f"the plan differs from the reviewed one (digest {digest_of(text)}); review it again")
    before = read_state(root, None, limited(deadline, steps))
    if before.status in (UNREADABLE, DIRTY):
        raise MetadataApplyError(f"the published state is {before.status}: {before.describe()}; fix it before another apply")
    staging: Path | None = None
    settled = True
    try:
        with private_directory() as private:
            state = private / STATE_FILE
            if before.status != MISSING:
                shutil.copyfile(published, state)
            budget = limited(deadline, seconds)
            if recovery is not None:
                recovery.stage = UNFINISHED
            code, output = terraform(root, ["apply", "-input=false", "-auto-approve", "-backup=-", "-lock-timeout=60s", f"-state={state}"], budget, cwd=private)
            if captured is not None:
                captured.append(output)
            if code != 0:
                report(f"the apply ended with status {code}")
            if recovery is not None:
                recovery.stage = APPLIED if code == 0 else UNFINISHED
                recovery.read()
                outstanding = recovery.observations()
                for line in outstanding:
                    report(line)
                settled = not outstanding
            reading = read_state(root, state, limited(deadline, steps))
            if code != 0 or reading.status != VERIFIED:
                report(f"nothing was published and the published state is as it was; the state of this run is {reading.describe()}")
                return FAILED
            with signals_deferred():
                staging = stage(state, published)
                if recovery is not None:
                    recovery.staged = staging.stat().st_ino
            count = len(reading.clean)
        remove_errored_state(root.directory)
        # Every local step that can fail is behind us: the private folder and any errored state are gone and the verified state is staged. The replace is last.
        with signals_ignored():
            os.replace(staging, published)
            staging = None
    finally:
        if staging is not None:
            staging.unlink(missing_ok=True)
    report(f"applied; {count} parameter resource(s) in the state hold no value")
    if recovery is not None and recovery.unfinished:
        report(second_run_line(recovery.unfinished))
    return DONE if settled else FAILED


def verify(root: Root, report: Callable[[str], None] = print) -> int:
    """Check the published state: done only for a state that is readable, complete and clean."""
    check_environment(root.environment)
    reading = read_state(root)
    report("the state is readable, complete and holds no value" if reading.status == VERIFIED else f"the state is not verified: {reading.describe()}")
    return DONE if reading.status == VERIFIED else FAILED


def verify_keys(key: str, names: Collection[str], reads: DeploymentReads, report: Callable[[str], None] = print) -> int:
    """Check the key of every secret: done only when each of ``names`` and, with the data key, each other SecureString of the project's folder is on the key
    ``key``. The pseudonym key versions off the data key are listed and fail nothing."""
    keys, label = reads.secret_keys(), key_label(key)
    off = {name for name in names if keys.get(name) != key}
    if key != MANAGED_KEY:
        off |= {name for name, held in keys.items() if held != key}
    staying = {name for name in off if is_key_version(name, reads.settings["project_name"]) and keys.get(name) == MANAGED_KEY}
    if staying:
        report(f"pseudonym key versions that stay on the AWS managed key: {', '.join(sorted(staying))}")
    if off - staying:
        report(
            f"not on {label}: {', '.join(sorted(off - staying))}; stop the host and run plan and apply, which move each secret of the root, "
            "and write any other one again with DATA_KEY_ARN set"
        )
        return FAILED
    report(f"the {len(set(names) | (set(keys) - staying if key != MANAGED_KEY else set()))} secrets are on {label}")
    return DONE


def is_key_version(name: str, project: str) -> bool:
    """Whether the name is the one of a pseudonym key version: the prefix and a version number, and nothing else that starts with the prefix."""
    prefix = pseudonym_core.key_name("", project)
    return name.startswith(prefix) and pseudonym_core.KEY_VERSION.fullmatch(name.removeprefix(prefix)) is not None


def key_label(key: str) -> str:
    return "the AWS managed key" if key == MANAGED_KEY else "the data key"


def recorded_key(repo: Path) -> str:
    """The data key when the cutover record of the deployment has the stage ``parameters-named`` or a later one, else the AWS managed key: the key policy does
    not let the project user and the roles use the data key for a parameter before that."""
    try:
        held = cutover.load(repo, cutover.load_deployment(repo))
    except cutover.Refused as error:
        raise MetadataApplyError(str(error)) from None
    reached = held is not None and held.stage in cutover.KEYED[cutover.KEYED.index(PARAMETERS_NAMED) :]
    return held.data_key_arn if held is not None and reached else MANAGED_KEY


def secrets_root(folder: Path, environment: Mapping[str, str], storage: Mapping[str, str], key: str = MANAGED_KEY) -> Root:
    """The root of ``infra/secrets`` for the verified settings, with the parameter names of their project."""
    names = project_parameter_values(REPO_ROOT / ROOT_FOLDER, storage["project_name"])
    return Root(folder, environment, deployment=platform_values(dict(storage)), names=names, key=key)


def render_inputs(env_file: Path, managed_key: bool, repo: Path = REPO_ROOT) -> tuple[Root, dict[str, str]]:
    """Verify the project identity, write the ignored inputs of the root from the env file and return the root with the project environment, the key of the
    cutover record (the AWS managed key when ``managed_key`` is set) and the verified settings that the deployment reads are made with too."""
    storage, _ = load_configuration(env_file)
    verify_project_identity(storage)
    folder = repo / ROOT_FOLDER
    key = MANAGED_KEY if managed_key else recorded_key(repo)
    root = secrets_root(folder, project_environment(storage), storage, key)
    write_or_check(folder / RENDERED_INPUTS, {**(root.deployment or {}), **root.names}, False)
    return root, storage


@contextlib.contextmanager
def fails_closed() -> Iterator[None]:
    """The guard around a command: its process ends with ``FAILED`` unless the block returns a status. An exit that is raised below never gives its own."""
    returned = False
    try:
        yield
        returned = True
    finally:
        if not returned:
            error = sys.exception()
            try:
                if not (isinstance(error, SystemExit) and error.code == FAILED):
                    sys.stderr.write(f"the command ended with {type(error).__name__}\n")
            finally:
                raise SystemExit(FAILED) from None


def command_line() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("init", "plan", "apply", "verify"))
    parser.add_argument("--digest", help="the digest that plan printed")
    parser.add_argument("--aws-managed-key", action="store_true", help="leave the data key out: the way back to the AWS managed key of Parameter Store")
    parser.add_argument("--env-file", type=Path, default=REPO_ROOT / ".env")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    arguments = command_line().parse_args(argv)
    with fails_closed():
        return run(arguments)


def run(arguments: argparse.Namespace) -> int:
    """One command; a refusal is printed and gives ``REFUSED``."""
    try:
        check_environment(os.environ)
        root, storage = render_inputs(arguments.env_file, arguments.aws_managed_key)
        if arguments.command == "init":
            code, output = terraform(root, ["init", "-input=false"], INIT_SECONDS)
            sys.stdout.write("initialized\n" if code == 0 else output[-2000:])
            return DONE if code == 0 else FAILED
        if arguments.command == "plan":
            wanted = expectation(root)
            if wanted is None:
                raise MetadataApplyError("the parameter names of the root could not be evaluated, so nothing was planned; run init first, then plan again")
            choice = chosen_writes(root, wanted, DeploymentReads(storage, aws_client).versions(set(wanted.names.values())))
            code, text = plan(choice.root)
            sys.stdout.write(
                text + f"\n\nPlan digest: {digest_of(text)}\nThis plan puts every secret on {key_label(root.key)}.\n"
                if code == 0
                else "the plan failed\n" + text[-2000:] + "\n"
            )
            if code == 0 and choice.unfinished:
                sys.stdout.write(second_run_line(choice.unfinished) + "\n")
            return DONE if code == 0 else FAILED
        if arguments.command == "verify":
            wanted = expectation(root)
            if wanted is None:
                raise MetadataApplyError("the parameter names of the root could not be evaluated, so nothing was checked; run init first, then verify again")
            return max(verify(root), verify_keys(root.key, set(wanted.names.values()), DeploymentReads(storage, aws_client)))
        if not arguments.digest:
            raise MetadataApplyError("apply needs --digest from the reviewed plan")
        return apply(
            root, arguments.digest, os.environ.get(CONFIRM_VARIABLE, ""), reads=DeploymentReads(storage, aws_client), report=partial(print, flush=True)
        )
    except (MetadataApplyError, ConfigurationError) as error:
        sys.stderr.write(f"{error}\n")
        return REFUSED


if __name__ == "__main__":
    raise SystemExit(main())
