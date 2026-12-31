"""The owner commands of the alert email, one subcommand per owner block.

The project user subscribes the address in ``.env`` from the alerts root, ``infra/alerts``: to the IAM stack's budget alerts topic and, when the root's
``run_alert_email`` is on, to the platform alerts topic of failed runs. The owner clicks the confirmation link in each email. Teardown destroys the
subscriptions with the same project profile. Run it from the repository root: ``.venv/bin/python -m scripts.infrastructure.alert_email <command>``.

Every read is strict and typed. A command that fails, prints something the parser does not expect or returns a value of the wrong type stops with a status
word and exit code 1, and no later step runs. The only text a command prints is ``<subject>: <status>`` from two closed vocabularies (``Subject`` and
``Status``), so no ARN, topic name, account number, address or subscription identifier can reach the terminal. That holds for a bad argument too: the parser
reports a fixed status word and never the value. The ignored file ``plans/alert_email/last_run.log`` keeps only the identity of each command it runs (the
subject, the program name and a fixed category: the exit status, ``could not run`` or ``timed out``), never its output. A plan is read with
``terraform show -json``, its envelope and its addresses are checked, and it is checked again before it is applied.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, NoReturn

from scripts import project_names
from scripts.command_flags import Once
from scripts.infrastructure.render_platform_config import NO_STATE_TEXT, made_up_empty_state
from scripts.infrastructure.render_project_config import ConfigurationError, load_alert_email, load_configuration, storage_data_key_arn
from scripts.process import CompletedProcess, TimeoutExpired, run_command

RECORD = Path("plans/alert_email")
LOG = RECORD / "last_run.log"
DIGEST_FILE = RECORD / "policy_digest.txt"
TIMEOUT_SECONDS = 600
EXIT_STOPPED = 1
EXIT_PENDING = 3
# The exit code of infra/iam/scripts/manage_policies.py when the full plan of a run with --policy changes another policy.
EXIT_FULL_PLAN = 4
ADMIN_PROFILE = re.compile(r"[A-Za-z0-9_.@+=,-]{1,128}")
DIGEST_LINE = re.compile(r"^Plan digest: ([0-9a-f]{64})$", re.MULTILINE)
APPLIED_LINE = re.compile(r"^Applied \d+ step\(s\)\.$", re.MULTILINE)
# The steps of the SNS policy in a contained plan: its creation (with denies only when an update follows), its narrowed version and its final version.
VERSION = r"v[1-9][0-9]*(?:\.[A-Za-z0-9-]*)?"
DELETES = rf"(?: \(deletes versions? {VERSION}(?:, {VERSION})*\))?"
# The steps that a scoped plan of the SNS policy may hold, with the project name in place of {project}. It may attach the policy to the platform group and
# detach its redundant direct attachment from the project user. It prints the full plan, so every other policy of the project may appear, only unchanged.
POLICY_STEP = (
    r"(?:CREATE POLICY {{1,12}}{project}_sns_policy(?: \(denies only\))?"
    r"|NARROW POLICY {{1,12}}{project}_sns_policy \((?:denies only|shared allows and every deny)\){deletes}"
    r"|UPDATE POLICY {{1,12}}{project}_sns_policy{deletes})"
)
ATTACH_STEP = r"ATTACH POLICY {{1,12}}{project}_sns_policy -> (\S+)"
DETACH_STEP = r"DETACH USER {{1,12}}{project}_sns_policy -> (\S+)"
KEEP_STEP = r"KEEP POLICY {{1,12}}{project}_[a-z0-9]+_policy"
STEP_WORDS = re.compile(r"^(CREATE|NARROW|KEEP|UPDATE|RETIRE|ATTACH|DETACH|ADD) [A-Z]+ ")
SUBSCRIPTION_ID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
FORMAT_VERSION = re.compile(r"1\.\d+")
ALERTS_ADDRESS = 'aws_sns_topic_subscription.email["alerts"]'
BUDGET_ADDRESS = 'aws_sns_topic_subscription.email["budget"]'
# The stack folder, the wrapper option and the saved plan of each stack the owner blocks plan and apply.
STACKS = {"platform": "infra/platform", "alerts": "infra/alerts"}
WRAPPER_SCRIPT = (
    'plan_args=(-out "$WRAPPER_PLAN"); [ -z "${WRAPPER_DESTROY:-}" ] || plan_args=(-destroy -out "$WRAPPER_PLAN"); '
    'case "$WRAPPER_ACTION" in plan) exec bash scripts/infrastructure/terraform.sh "--$WRAPPER_STACK" plan "${plan_args[@]}" ;; '
    'apply) exec bash scripts/infrastructure/terraform.sh "--$WRAPPER_STACK" apply "$WRAPPER_PLAN" ;; esac'
)


class Subject(StrEnum):
    STEP = "step"
    ENVIRONMENT = "repository"
    ADDRESS = "address"
    ADMIN = "administrator profile"
    POLICY = "policy"
    DIGEST = "plan digest"
    PLATFORM = "platform"
    ALERTS = "alerts"
    TOPICS = "topics"
    ALERTS_TOPIC = "alerts topic"
    BUDGET_TOPIC = "budget topic"
    STATE = "state"
    ALERTS_SUBSCRIPTION = "alerts subscription"
    BUDGET_SUBSCRIPTION = "budget subscription"


class Status(StrEnum):
    READY = "ready"
    PLANNED = "planned"
    REMOVAL = "removal planned"
    APPLIED = "applied"
    DESTROYED = "destroyed"
    SAVED = "saved"
    NOTHING_TO_DO = "nothing to do"
    NONE = "none"
    PENDING = "pending"
    CONFIRMED = "confirmed"
    PRESENT = "present"
    ABSENT = "absent"
    EMPTY = "empty"
    MISSING = "missing"
    FAILED = "failed"
    UNEXPECTED = "unexpected"
    STOPPED = "stopped"
    FULL_PLAN = "run the full IAM plan"


class Stop(Exception):
    """A step that must not go on. It carries a subject and a status only, never text from a command."""

    def __init__(self, subject: Subject, status: Status) -> None:
        super().__init__(f"{subject.value}: {status.value}")
        self.subject = subject
        self.status = status


def say(subject: Subject, status: Status) -> None:
    sys.stdout.write(f"{subject.value}: {status.value}\n")


def note(text: str) -> None:
    """Append one line of command identity to the log: only fixed words, program names and exit statuses are written, and the file is for the owner only."""
    RECORD.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(text.rstrip("\n") + "\n")
    LOG.chmod(0o600)


def attempt(subject: Subject, program: str, args: list[str], *, env: dict[str, str] | None = None) -> CompletedProcess[str]:
    """Run one command and return its result, whatever its exit status; only a timeout or a command that cannot start stops the step. The log gets the
    identity and the exit status, never the output."""
    environment = {**os.environ, **(env or {})}
    identity = f"{subject.value}: {Path(program).name}"
    try:
        result = run_command(program, args, env=environment, timeout=TIMEOUT_SECONDS)
    except TimeoutExpired:
        note(f"{identity} timed out")
        raise Stop(subject, Status.FAILED) from None
    except OSError:
        note(f"{identity} could not run")
        raise Stop(subject, Status.FAILED) from None
    note(f"{identity} exit {result.returncode}")
    return result


def run(subject: Subject, program: str, args: list[str], *, env: dict[str, str] | None = None) -> str:
    """Run one command and return its standard output; a failed command stops the step."""
    result = attempt(subject, program, args, env=env)
    if result.returncode != 0:
        raise Stop(subject, Status.FAILED)
    return result.stdout


@dataclass(frozen=True)
class Settings:
    """What ``.env`` says, validated: the project profile and region, the topic ARNs that Terraform must report, and the address."""

    project: str
    profile: str
    user: str
    platform_group: str
    region: str
    account: str
    address: str
    alerts_topic: str
    budget_topic: str


def settings() -> Settings:
    if not Path(".env").is_file() or not Path("infra/alerts").is_dir():
        raise Stop(Subject.ENVIRONMENT, Status.MISSING)
    try:
        storage, _ = load_configuration(Path(".env"))
        address = load_alert_email(Path(".env")).get("alert_email", "")
    except ConfigurationError:
        raise Stop(Subject.ENVIRONMENT, Status.UNEXPECTED) from None
    prefix = f"arn:aws:sns:{storage['aws_region']}:{storage['expected_account_id']}:{storage['project_name']}"
    return Settings(
        project=storage["project_name"],
        profile=storage["aws_profile"],
        user=f"{storage['project_name']}_{storage['environment']}",
        platform_group=f"{storage['project_name']}_platform_{storage['environment']}",
        region=storage["aws_region"],
        account=storage["expected_account_id"],
        address=address,
        alerts_topic=f"{prefix}_alerts_{storage['environment']}",
        budget_topic=f"{prefix}_budget_alerts_{storage['environment']}",
    )


def admin_profile(value: str) -> str:
    if not value:
        raise Stop(Subject.ADMIN, Status.MISSING)
    if not ADMIN_PROFILE.fullmatch(value):
        raise Stop(Subject.ADMIN, Status.UNEXPECTED)
    return value


def read_json(subject: Subject, text: str) -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        raise Stop(subject, Status.UNEXPECTED) from None


def topics(config: Settings) -> None:
    """Terraform reports exactly the two topic ARNs that .env names, as a string and as the ``alerts_topic`` field of the budget output."""
    alerts = run(Subject.TOPICS, "terraform", ["-chdir=infra/platform", "output", "-raw", "alerts_topic_arn"])
    if alerts != config.alerts_topic:
        raise Stop(Subject.TOPICS, Status.UNEXPECTED)
    budget = read_json(Subject.TOPICS, run(Subject.TOPICS, "terraform", ["-chdir=infra/iam", "output", "-json", "budget"]))
    if not isinstance(budget, dict) or budget.get("alerts_topic") != config.budget_topic:
        raise Stop(Subject.TOPICS, Status.UNEXPECTED)


def subscribed_topics(config: Settings) -> set[str]:
    """The topics that the applied alerts root reports as subscribed, by name: the budget topic, and the alerts topic when mail about failed runs is on. Any
    other report stops the step."""
    budget = {"budget": config.budget_topic}
    allowed = (budget, {"alerts": config.alerts_topic, **budget})
    reported = read_json(Subject.ALERTS, run(Subject.ALERTS, "terraform", ["-chdir=infra/alerts", "output", "-json", "subscribed_topic_arns"]))
    if reported not in allowed:
        raise Stop(Subject.ALERTS, Status.UNEXPECTED)
    return set(reported)


def subscription_status(config: Settings, subject: Subject, topic: str) -> Status:
    """The state of the address on one topic from the project profile's own listing: none, pending or confirmed. Any other shape stops the step."""
    listing = read_json(
        subject,
        run(
            subject,
            "aws",
            ["sns", "list-subscriptions-by-topic", "--profile", config.profile, "--region", config.region, "--topic-arn", topic, "--output", "json"],
        ),
    )
    rows = listing.get("Subscriptions") if isinstance(listing, dict) else None
    if not isinstance(rows, list):
        raise Stop(subject, Status.UNEXPECTED)
    found: list[str] = []
    for row in rows:
        if not isinstance(row, dict) or not all(isinstance(row.get(key), str) for key in ("SubscriptionArn", "Protocol", "Endpoint")):
            raise Stop(subject, Status.UNEXPECTED)
        if row["Protocol"] == "email" and row["Endpoint"] == config.address:
            found.append(row["SubscriptionArn"])
    if not found:
        return Status.NONE
    if len(found) > 1:
        raise Stop(subject, Status.UNEXPECTED)
    if found[0] == "PendingConfirmation":
        return Status.PENDING
    if re.fullmatch(f"{re.escape(topic)}:{SUBSCRIPTION_ID}", found[0]):
        return Status.CONFIRMED
    raise Stop(subject, Status.UNEXPECTED)


def state_addresses() -> set[str] | None:
    """The resources of the alerts root state, or ``None`` when there is no state. A resource other than the two subscriptions stops the step.

    The state is read through Terraform (``state pull``), so a local file and a remote backend work alike. Terraform prints nothing for a stack with no state,
    and for a local file that is empty, such as the one that ``init -reconfigure`` leaves after a move to the project bucket. For a remote backend that holds
    no state object it prints an empty state (serial 0, no lineage, no resources) while ``state list`` fails with "No state file was found"; that is no state
    too. ``terraform state push`` can persist the same document, and ``state list`` then succeeds: that is a state with no addresses. Any other failure of
    ``state list`` stops the step."""
    pulled = run(Subject.STATE, "terraform", ["-chdir=infra/alerts", "state", "pull"])
    if not pulled.strip():
        return None
    document = read_json(Subject.STATE, pulled)
    if not isinstance(document, dict):
        raise Stop(Subject.STATE, Status.UNEXPECTED)
    listing = attempt(Subject.STATE, "terraform", ["-chdir=infra/alerts", "state", "list"])
    if listing.returncode != 0:
        if made_up_empty_state(document) and NO_STATE_TEXT in listing.stderr:
            return None
        raise Stop(Subject.STATE, Status.FAILED)
    listed = listing.stdout.splitlines()
    if not set(listed) <= {ALERTS_ADDRESS, BUDGET_ADDRESS} or len(listed) != len(set(listed)):
        raise Stop(Subject.STATE, Status.UNEXPECTED)
    return set(listed)


def plan_entries(document: Any, subject: Subject) -> list[Any]:
    """The ``resource_changes`` of a supported plan document. The envelope that ``terraform show -json`` prints for every plan must be there: a format version
    1.x, the Terraform version, the planned values and the configuration, each with a root module, and no error. A plan without changes has no change list."""
    if not isinstance(document, dict):
        raise Stop(subject, Status.UNEXPECTED)
    version, tool = document.get("format_version"), document.get("terraform_version")
    if not isinstance(version, str) or not FORMAT_VERSION.fullmatch(version) or not isinstance(tool, str) or not tool:
        raise Stop(subject, Status.UNEXPECTED)
    for member in ("planned_values", "configuration"):
        section = document.get(member)
        if not isinstance(section, dict) or not isinstance(section.get("root_module"), dict):
            raise Stop(subject, Status.UNEXPECTED)
    entries = document.get("resource_changes", [])
    if document.get("errored", False) is not False or not isinstance(entries, list):
        raise Stop(subject, Status.UNEXPECTED)
    return entries


def read_plan(stack: str, plan: Path, subject: Subject) -> dict[str, tuple[str, ...]]:
    """The changes of a saved plan by resource address and actions, from ``terraform show -json``, the envelope and every type checked. A resource address that
    appears twice stops the step. No-op and read entries are left out."""
    raw = run(subject, "terraform", [f"-chdir={STACKS[stack]}", "show", "-json", str(plan.resolve())])
    changes: dict[str, tuple[str, ...]] = {}
    seen: set[str] = set()
    for entry in plan_entries(read_json(subject, raw), subject):
        change = entry.get("change") if isinstance(entry, dict) else None
        actions = change.get("actions") if isinstance(change, dict) else None
        address = entry.get("address") if isinstance(entry, dict) else None
        if not isinstance(address, str) or address in seen or not isinstance(actions, list) or not all(isinstance(action, str) for action in actions):
            raise Stop(subject, Status.UNEXPECTED)
        seen.add(address)
        if actions not in (["no-op"], ["read"]):
            changes[address] = tuple(actions)
    return changes


def check_plan(stack: str, destroy: bool, changes: dict[str, tuple[str, ...]], subject: Subject) -> None:
    """An alerts plan creates only subscriptions of the two topics and removes at most the one to failed runs, which goes when ``run_alert_email`` is turned
    off. A destroy plan holds exactly the subscriptions in the state. The platform plan deletes nothing."""
    if stack == "platform":
        if any("delete" in actions for actions in changes.values()):
            raise Stop(subject, Status.UNEXPECTED)
        return
    create, delete = ("create",), ("delete",)
    allowed = {ALERTS_ADDRESS: (delete,), BUDGET_ADDRESS: (delete,)} if destroy else {ALERTS_ADDRESS: (create, delete), BUDGET_ADDRESS: (create,)}
    if any(actions not in allowed.get(address, ()) for address, actions in changes.items()):
        raise Stop(subject, Status.UNEXPECTED)
    if destroy and set(changes) != (state_addresses() or set()):
        raise Stop(subject, Status.UNEXPECTED)


def plan_path(stack: str, destroy: bool) -> Path:
    return RECORD / f"{stack}{'_destroy' if destroy else ''}.tfplan"


def wrapper(subject: Subject, stack: str, action: str, plan: Path, destroy: bool) -> None:
    environment = {"WRAPPER_STACK": stack, "WRAPPER_ACTION": action, "WRAPPER_PLAN": str(plan.resolve())}
    if destroy:
        environment["WRAPPER_DESTROY"] = "1"
    run(subject, "bash", ["-c", WRAPPER_SCRIPT], env=environment)


def stack_subject(stack: str) -> Subject:
    return Subject.PLATFORM if stack == "platform" else Subject.ALERTS


def policy_command(config: Settings, args: list[str], *, env: dict[str, str] | None = None) -> str:
    """Run the policy tool and return its standard output. A scoped run whose full plan changes another policy gets its own status: the owner runs the full
    IAM plan; any other failure stops with the usual status."""
    try:
        key = storage_data_key_arn({"aws_region": config.region, "expected_account_id": config.account}, Path("infra"))
    except ConfigurationError:
        raise Stop(Subject.POLICY, Status.FAILED) from None
    result = attempt(Subject.POLICY, ".venv/bin/python", ["-m", "infra.iam.scripts.manage_policies", *args, "--data-key-arn", key, "--policy", "sns"], env=env)
    if result.returncode == EXIT_FULL_PLAN:
        raise Stop(Subject.POLICY, Status.FULL_PLAN)
    if result.returncode != 0:
        raise Stop(Subject.POLICY, Status.FAILED)
    return result.stdout


def reviewed_policy_step(line: str, config: Settings) -> bool:
    """A step that a contained plan of the SNS policy holds: the creation, narrowed or final version of the SNS policy, its attachment to the platform
    group, the detach of its direct attachment from the project user, or a policy of the project kept unchanged. A group creation or a join gives every
    platform policy, so the policy tool refuses a scoped plan that holds one, and so does this check."""
    policy, attach, detach, keep = (
        re.fullmatch(step.format(project=re.escape(config.project), deletes=DELETES), line) for step in (POLICY_STEP, ATTACH_STEP, DETACH_STEP, KEEP_STEP)
    )
    return (
        policy is not None
        or keep is not None
        or (attach is not None and attach.group(1) == config.platform_group)
        or (detach is not None and detach.group(1) == config.user)
    )


def command_policy_plan(arguments: argparse.Namespace) -> int:
    profile = admin_profile(arguments.admin_profile)
    config = settings()
    if profile == config.profile:
        raise Stop(Subject.ADMIN, Status.UNEXPECTED)
    output = policy_command(config, ["plan", "--admin-profile", profile])
    digests = DIGEST_LINE.findall(output)
    steps = [line for line in output.splitlines() if STEP_WORDS.match(line)]
    if len(digests) != 1:
        raise Stop(Subject.DIGEST, Status.UNEXPECTED)
    if not all(reviewed_policy_step(line, config) for line in steps):
        raise Stop(Subject.POLICY, Status.UNEXPECTED)
    DIGEST_FILE.parent.mkdir(parents=True, exist_ok=True)
    DIGEST_FILE.write_text(digests[0] + "\n", encoding="utf-8")
    DIGEST_FILE.chmod(0o600)
    say(Subject.DIGEST, Status.SAVED)
    say(Subject.POLICY, Status.PLANNED if any(not line.startswith("KEEP") for line in steps) else Status.NOTHING_TO_DO)
    return 0


def command_policy_apply(arguments: argparse.Namespace) -> int:
    profile = admin_profile(arguments.admin_profile)
    config = settings()
    if profile == config.profile:
        raise Stop(Subject.ADMIN, Status.UNEXPECTED)
    if not DIGEST_FILE.is_file():
        raise Stop(Subject.DIGEST, Status.MISSING)
    saved = DIGEST_FILE.read_text(encoding="utf-8")
    if not re.fullmatch(r"[0-9a-f]{64}\n?", saved):
        raise Stop(Subject.DIGEST, Status.UNEXPECTED)
    environment = {"CONFIRM_IAM_POLICIES": project_names.confirmation(config.project, "policies")}
    output = policy_command(config, ["apply", "--admin-profile", profile, "--digest", saved.strip()], env=environment)
    if len(APPLIED_LINE.findall(output)) != 1:
        raise Stop(Subject.POLICY, Status.UNEXPECTED)
    say(Subject.POLICY, Status.APPLIED)
    return 0


def command_prepare(arguments: argparse.Namespace) -> int:
    settings()
    run(Subject.ALERTS, "terraform", ["-chdir=infra/alerts", "init", "-input=false", "-lockfile=readonly"])
    run(Subject.ALERTS, ".venv/bin/python", ["-m", "scripts.infrastructure.render_platform_config", "--stack", "alerts"])
    say(Subject.ALERTS, Status.READY)
    return 0


def command_plan(arguments: argparse.Namespace) -> int:
    settings()
    stack, destroy = arguments.stack, arguments.destroy
    subject = stack_subject(stack)
    plan = plan_path(stack, destroy)
    plan.parent.mkdir(parents=True, exist_ok=True)
    wrapper(subject, stack, "plan", plan, destroy)
    changes = read_plan(stack, plan, subject)
    check_plan(stack, destroy, changes, subject)
    if stack == "alerts":
        for address, topic in ((ALERTS_ADDRESS, Subject.ALERTS_TOPIC), (BUDGET_ADDRESS, Subject.BUDGET_TOPIC)):
            if address in changes:
                say(topic, Status.REMOVAL if changes[address] == ("delete",) and not destroy else Status.PLANNED)
    say(subject, Status.PLANNED if changes else Status.NOTHING_TO_DO)
    return 0


def command_apply(arguments: argparse.Namespace) -> int:
    settings()
    stack, destroy = arguments.stack, arguments.destroy
    subject = stack_subject(stack)
    plan = plan_path(stack, destroy)
    if not plan.is_file():
        raise Stop(subject, Status.MISSING)
    check_plan(stack, destroy, read_plan(stack, plan, subject), subject)
    wrapper(subject, stack, "apply", plan, destroy)
    say(subject, Status.DESTROYED if destroy else Status.APPLIED)
    return 0


def command_topics(arguments: argparse.Namespace) -> int:
    topics(settings())
    say(Subject.ALERTS_TOPIC, Status.READY)
    say(Subject.BUDGET_TOPIC, Status.READY)
    return 0


def command_subscriptions(arguments: argparse.Namespace) -> int:
    config = settings()
    if not config.address:
        say(Subject.ADDRESS, Status.EMPTY)
        return 0
    topics(config)
    wanted = dict.fromkeys((Subject.ALERTS_TOPIC, Subject.BUDGET_TOPIC), Status.CONFIRMED if arguments.expect == "confirmed" else Status.NONE)
    if arguments.expect == "confirmed" and "alerts" not in subscribed_topics(config):
        wanted[Subject.ALERTS_TOPIC] = Status.NONE
    found = {
        Subject.ALERTS_TOPIC: subscription_status(config, Subject.ALERTS_TOPIC, config.alerts_topic),
        Subject.BUDGET_TOPIC: subscription_status(config, Subject.BUDGET_TOPIC, config.budget_topic),
    }
    for subject, status in found.items():
        say(subject, status)
    if arguments.expect == "any" or found == wanted:
        return 0
    return EXIT_PENDING if all(status in (wanted[subject], Status.PENDING) for subject, status in found.items()) else EXIT_STOPPED


def command_state(arguments: argparse.Namespace) -> int:
    settings()
    addresses = state_addresses()
    if addresses is None:
        say(Subject.STATE, Status.ABSENT)
        return 0
    for address, subject in ((ALERTS_ADDRESS, Subject.ALERTS_SUBSCRIPTION), (BUDGET_ADDRESS, Subject.BUDGET_SUBSCRIPTION)):
        say(subject, Status.PRESENT if address in addresses else Status.ABSENT)
    return 0


class QuietParser(argparse.ArgumentParser):
    """An argument parser whose error is the fixed status ``step: unexpected``: the message, which holds the value that failed, is never printed. Subparsers
    use the same class."""

    def error(self, message: str) -> NoReturn:
        raise Stop(Subject.STEP, Status.UNEXPECTED)


def parser() -> argparse.ArgumentParser:
    main = QuietParser(description=(__doc__ or "").splitlines()[0])
    commands = main.add_subparsers(dest="command", required=True)
    for name, function in (("policy-plan", command_policy_plan), ("policy-apply", command_policy_apply)):
        item = commands.add_parser(name)
        item.add_argument("--admin-profile", default="")
        item.set_defaults(function=function)
    for name, function in (("plan", command_plan), ("apply", command_apply)):
        item = commands.add_parser(name)
        item.add_argument("stack", choices=sorted(STACKS))
        item.add_argument("--destroy", action="store_true")
        item.set_defaults(function=function)
    item = commands.add_parser("subscriptions")
    item.add_argument("--expect", action=Once, choices=("any", "confirmed", "none"), default="any")
    item.set_defaults(function=command_subscriptions)
    for name, function in (("prepare", command_prepare), ("topics", command_topics), ("state", command_state)):
        commands.add_parser(name).set_defaults(function=function)
    return main


def main(argv: list[str] | None = None) -> int:
    try:
        arguments = parser().parse_args(argv)
        return int(arguments.function(arguments))
    except Stop as stop:
        note(f"STOP {stop.subject.value}: {stop.status.value}")
        say(stop.subject, stop.status)
        return EXIT_STOPPED
    except (OSError, KeyError, ValueError, TypeError):
        note("STOP step: stopped")
        say(Subject.STEP, Status.STOPPED)
        return EXIT_STOPPED


if __name__ == "__main__":
    sys.exit(main())
