"""The reader of the access logs the owner approved for the storage stack, kept so that every later storage plan and apply carries the logging setting.

The storage stack turns server access logging of the project bucket on with two inputs, ``access_logging_enabled`` and ``access_logging_reader_principals``.
A storage plan rendered without them removes the logging setting of the project bucket (``prevent_destroy`` in ``infra/logging.tf`` makes Terraform refuse
that plan) and the logging bucket, so the wrapper (``scripts/infrastructure/terraform.sh``) reads the approved reader from
``plans/access_logging/access_logging.json`` (ignored, owner only) and passes it to the renderer on every storage render. The record holds the reader, a digest
of the bucket and the account it was approved for (taken from ``.env``) and a status. Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.access_logging resolve [--access-logging role/NAME]
    .venv/bin/python -m scripts.infrastructure.access_logging remember --access-logging role/NAME PLAN
    .venv/bin/python -m scripts.infrastructure.access_logging verify --access-logging role/NAME
    .venv/bin/python -m scripts.infrastructure.access_logging check-plan --access-logging role/NAME PLAN

``resolve`` prints the reader the render must carry (empty when none was approved and none was given). It refuses a different reader than the approved one and
a record that belongs to another bucket or account. ``check-plan`` is the owner sheet's check of the saved plan and ``remember`` is the wrapper's preparation
of the apply of that plan. Both look up one cell of ``TRANSITIONS``: the record as found (none, pending or verified, for this reader or another one) by the
shape of the saved plan over the seven logging resources (all created; some created and the rest unchanged; all unchanged; anything else, which includes a
move, an import, an output change or any other resource change). The cell refuses, or lets the apply go on and names the status ``remember`` writes before it:
always ``pending``, which is no approval, so an apply that fails part way can be run again from the plan that creates the rest. ``verify`` runs after the
apply exited 0: it reads the live bucket back (the project bucket logs into its logging bucket under ``data_bucket_logs/``, and every statement of the logging
bucket's policy is the one ``infra/logging.tf`` writes for the reader) and only then marks the record ``verified``. To change the reader, remove the record by
hand. To turn the logs off on purpose, remove ``prevent_destroy`` in a reviewed commit, plan and apply without the option, then remove the record by hand. Exit
code 0 is done, 2 is a refusal (the reason is on stderr).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

from botocore.exceptions import BotoCoreError, ClientError

from scripts.infrastructure.render_project_config import OWNER_PRINCIPAL_RULE, owner_principal
from scripts.infrastructure.state_migration import keyless, unreviewed_changes
from scripts.infrastructure.state_protection import NO_POLICY, Deployment, Refused, load_deployment, s3_client
from scripts.process import TimeoutExpired, run_command

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD = Path("plans/access_logging/access_logging.json")
LOGS_PREFIX = "data_bucket_logs/"
PENDING, VERIFIED = "pending", "verified"
# The resources that turning access logging on creates, as a saved plan names them (infra/logging.tf): the logging bucket, its five settings and the logging
# setting of the project bucket.
CREATED = (
    "aws_s3_bucket.logs[0]",
    "aws_s3_bucket_ownership_controls.logs[0]",
    "aws_s3_bucket_public_access_block.logs[0]",
    "aws_s3_bucket_server_side_encryption_configuration.logs[0]",
    "aws_s3_bucket_lifecycle_configuration.logs[0]",
    "aws_s3_bucket_policy.logs[0]",
    "aws_s3_bucket_logging.data[0]",
)
UNCHANGED = (["no-op"], ["read"])
# The record as found, for the reader of the run.
ABSENT, PENDING_THIS, PENDING_OTHER, VERIFIED_THIS, VERIFIED_OTHER = (
    "absent",
    "pending for this reader",
    "pending for another reader",
    "verified for this reader",
    "verified for another reader",
)
# The shape of the saved plan.
ALL_CREATES, CREATES_AND_NO_OPS, ALL_NO_OPS, ANYTHING_ELSE = "all seven created", "some created, the rest unchanged", "all seven unchanged", "anything else"
APPLY, READ_BACK, REFUSE = "apply", "read back", "refuse"


class Transition(NamedTuple):
    """One cell: the outcome, the status written before the apply (None for a refusal) and the sentence the guard reports or refuses with. The sentence may
    name {made}, the number of the seven held unchanged, {left}, the number created, and {problems}, what makes a plan anything else."""

    outcome: str
    status: str | None
    message: str


CREATES_SEVEN = Transition(APPLY, PENDING, "the saved plan creates exactly the seven logging resources and changes nothing else")
NOT_THE_REVIEWED_PLAN = Transition(
    REFUSE,
    None,
    "the saved plan must create exactly the seven logging resources, less those a pending run for this reader made, and change nothing else: {problems}",
)
NO_PENDING_RECORD = Transition(
    REFUSE, None, "the saved plan holds {made} of the seven logging resources as made already; that needs a pending access logging record of this reader"
)
ANOTHER_READER = Transition(
    REFUSE, None, "the access logging record belongs to another reader; the reader is changed only by removing the record by hand (see the module notes)"
)
TRANSITIONS = MappingProxyType(
    {
        (ABSENT, ALL_CREATES): CREATES_SEVEN,
        (ABSENT, CREATES_AND_NO_OPS): NO_PENDING_RECORD,
        (ABSENT, ALL_NO_OPS): NO_PENDING_RECORD,
        (ABSENT, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (PENDING_THIS, ALL_CREATES): CREATES_SEVEN,
        (PENDING_THIS, CREATES_AND_NO_OPS): Transition(
            APPLY, PENDING, "the saved plan creates the {left} logging resources not made yet and changes nothing else"
        ),
        (PENDING_THIS, ALL_NO_OPS): Transition(
            READ_BACK, PENDING, "the saved plan holds the seven logging resources as made and changes nothing; the apply goes on to the read-back"
        ),
        (PENDING_THIS, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (PENDING_OTHER, ALL_CREATES): ANOTHER_READER,
        (PENDING_OTHER, CREATES_AND_NO_OPS): ANOTHER_READER,
        (PENDING_OTHER, ALL_NO_OPS): ANOTHER_READER,
        (PENDING_OTHER, ANYTHING_ELSE): ANOTHER_READER,
        (VERIFIED_THIS, ALL_CREATES): Transition(
            APPLY,
            PENDING,
            "the saved plan recreates the seven logging resources and changes nothing else; the record is pending again until the read-back",
        ),
        (VERIFIED_THIS, CREATES_AND_NO_OPS): Transition(
            REFUSE,
            None,
            "the saved plan holds {made} of the seven logging resources as made already under a verified record of this reader; only a recreation of all "
            "seven is applied then, and a retry needs a pending record",
        ),
        (VERIFIED_THIS, ALL_NO_OPS): Transition(
            REFUSE, None, "the saved plan changes nothing and the record of this reader is verified: the logging is on already"
        ),
        (VERIFIED_THIS, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (VERIFIED_OTHER, ALL_CREATES): ANOTHER_READER,
        (VERIFIED_OTHER, CREATES_AND_NO_OPS): ANOTHER_READER,
        (VERIFIED_OTHER, ALL_NO_OPS): ANOTHER_READER,
        (VERIFIED_OTHER, ANYTHING_ELSE): ANOTHER_READER,
    }
)


def load(path: Path, digest: str) -> tuple[str, str] | None:
    """The reader and the status of the record, or None when no record exists. An unreadable, invalid or foreign record is a refusal."""
    if not path.is_file():
        return None
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        names, status, recorded = document["access_logging_reader_principals"], document["status"], document["deployment"]
    except (OSError, ValueError, KeyError, TypeError):
        raise Refused(f"the approved access logging inputs cannot be read ({path}); repair or remove the record") from None
    if not isinstance(names, list) or len(names) != 1 or not owner_principal(names[0]) or status not in (PENDING, VERIFIED) or not isinstance(recorded, str):
        raise Refused(f"the approved access logging inputs are not valid ({path}): one role/NAME or user/NAME, a status and a deployment are expected")
    if recorded != digest:
        raise Refused(f"the approved access logging inputs belong to another bucket or account ({path}); repair or remove the record")
    return str(names[0]), str(status)


def write(path: Path, reader: str, digest: str, status: str) -> None:
    """Keep the reader, owner only. The write replaces the file in one step."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(f".{path.name}.writing")
    descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(json.dumps({"access_logging_reader_principals": [reader], "deployment": digest, "status": status}, indent=2) + "\n")
    os.replace(temporary, path)


def resolve(root: Path, given: str | None) -> str:
    """The reader a storage render must carry: the approved one (a verified record), or the given one when none is approved yet. A different reader than the
    approved one is refused, and so is a record of another deployment."""
    if given is not None and not owner_principal(given):
        raise Refused(f"--access-logging takes {OWNER_PRINCIPAL_RULE}")
    path = root / RECORD
    approved = None
    if path.is_file():
        found = load(path, load_deployment(root).digest)
        approved = found[0] if found is not None and found[1] == VERIFIED else None
    if approved is not None and given is not None and given != approved:
        raise Refused("--access-logging differs from the approved access logging reader on record; the logging reader is not changed here")
    return given or approved or ""


def remember(root: Path, plan_path: Path, given: str) -> None:
    """Before the apply of the saved plan: refuse it, or write the status its cell of ``TRANSITIONS`` names for the reader."""
    transition, _ = decide(root, plan_path, given)
    if transition.status is None:
        raise Refused("the apply is not prepared: the saved plan was not accepted")
    write(root / RECORD, given, load_deployment(root).digest, transition.status)


def logs_policy(target: Deployment) -> object:
    """The live bucket policy of the logging bucket. A missing policy or an unreadable one is a refusal."""
    try:
        document = json.loads(s3_client(target).get_bucket_policy(Bucket=f"{target.bucket}-logs")["Policy"])
    except ClientError as error:
        raise Refused(
            "the live logging bucket has no policy after the apply"
            if error.response.get("Error", {}).get("Code") in NO_POLICY
            else "the live logging bucket policy could not be read, so the access logging cannot be confirmed"
        ) from None
    except (BotoCoreError, ValueError, KeyError):
        raise Refused("the live logging bucket policy could not be read, so the access logging cannot be confirmed") from None
    return document


def expected_policy(target: Deployment, reader: str) -> dict[str, Any]:
    """The policy of the logging bucket that ``infra/logging.tf`` writes for the reader."""
    logs = f"arn:aws:s3:::{target.bucket}-logs"
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [logs, f"{logs}/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            },
            {
                "Sid": "AllowLogDeliveryFromTheProjectBucket",
                "Effect": "Allow",
                "Principal": {"Service": "logging.s3.amazonaws.com"},
                "Action": "s3:PutObject",
                "Resource": f"{logs}/{LOGS_PREFIX}*",
                "Condition": {"ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{target.bucket}"}, "StringEquals": {"aws:SourceAccount": target.account}},
            },
            {
                "Sid": "DenyLogReadsToEveryoneElse",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging"],
                "Resource": [logs, f"{logs}/*"],
                "Condition": {"ArnNotLike": {"aws:PrincipalArn": [f"arn:aws:iam::{target.account}:{reader}"]}},
            },
        ],
    }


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


def read_back(target: Deployment, reader: str) -> None:
    """Refuse unless the live project bucket logs into its logging bucket under the logs prefix and the logging bucket's policy is, statement by statement and
    each statement whole, the one ``infra/logging.tf`` writes for the reader: the log delivery may write, and reading the logs is denied to everyone else."""
    try:
        enabled = s3_client(target).get_bucket_logging(Bucket=target.bucket).get("LoggingEnabled")
    except (BotoCoreError, ClientError):
        raise Refused("the live logging setting of the project bucket could not be read, so the access logging cannot be confirmed") from None
    if not isinstance(enabled, dict) or enabled.get("TargetBucket") != f"{target.bucket}-logs" or enabled.get("TargetPrefix") != LOGS_PREFIX:
        raise Refused(f"the live project bucket does not deliver its access logs to its logging bucket under {LOGS_PREFIX}")
    live = by_sid(logs_policy(target))
    if live is None or live != by_sid(expected_policy(target, reader)):
        raise Refused("the live logging bucket policy is not the policy of infra/logging.tf for the approved reader (each statement is compared whole)")


def verify(root: Path, given: str) -> None:
    """After an apply that exited 0: mark the record verified only when the live buckets carry the logging for the reader."""
    if not owner_principal(given):
        raise Refused(f"--access-logging takes {OWNER_PRINCIPAL_RULE}")
    target = load_deployment(root)
    found = load(root / RECORD, target.digest)
    if found is None or found[0] != given:
        raise Refused("no access logging record of this reader was kept before the apply")
    read_back(target, given)
    write(root / RECORD, given, target.digest, VERIFIED)


def record_state(root: Path, reader: str) -> str:
    """The record as found, for the reader of the run. An unreadable or invalid record and one of another deployment are refused by ``load``."""
    found = load(root / RECORD, load_deployment(root).digest)
    if found is None:
        return ABSENT
    if found[1] == PENDING:
        return PENDING_THIS if found[0] == reader else PENDING_OTHER
    return VERIFIED_THIS if found[0] == reader else VERIFIED_OTHER


def saved_plan(root: Path, plan_path: Path) -> dict[str, Any]:
    """The saved plan as ``terraform show -json`` prints it. A relative path and a plan that cannot be inspected are refused."""
    if not plan_path.is_absolute():
        raise Refused("give the saved plan as an absolute path")
    try:
        result = run_command("terraform", [f"-chdir={root / 'infra'}", "show", "-json", str(plan_path)], timeout=120)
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


def plan_shape(plan: dict[str, Any]) -> tuple[str, int, str]:
    """The shape of the saved plan, the number of the seven logging resources it holds unchanged and, for anything else, what makes it so (addresses without
    their instance keys). Only a complete plan whose only changes are creates of the seven has one of the three accepted shapes."""
    try:
        actions = {str(change["address"]): list(change["change"]["actions"]) for change in plan.get("resource_changes", [])}
        unreviewed = unreviewed_changes(plan)
    except (KeyError, TypeError, AttributeError):
        raise Refused("the saved plan holds no readable resource changes") from None
    if plan.get("errored") or not plan.get("complete"):
        return ANYTHING_ELSE, 0, "only a complete, successful saved plan may be applied"
    made = [address for address in CREATED if actions.get(address) == ["no-op"]]
    expected = {address: ["create"] for address in CREATED if address not in made}
    changes = {address: change for address, change in actions.items() if change not in UNCHANGED}
    if unreviewed or changes != expected:
        missing = sorted(keyless(address) for address in set(expected) - set(changes))
        other = [*unreviewed, *sorted(f"{keyless(address)} {' '.join(change)}" for address, change in changes.items() if expected.get(address) != change)]
        return ANYTHING_ELSE, len(made), f"missing {missing or 'none'}, other changes {other or 'none'}"
    if not made:
        return ALL_CREATES, 0, ""
    return (ALL_NO_OPS if len(made) == len(CREATED) else CREATES_AND_NO_OPS), len(made), ""


def decide(root: Path, plan_path: Path, reader: str) -> tuple[Transition, str]:
    """The cell of ``TRANSITIONS`` for the record as found and the saved plan, with its sentence. A refusing cell raises ``Refused`` with that sentence."""
    if not owner_principal(reader):
        raise Refused(f"--access-logging takes {OWNER_PRINCIPAL_RULE}")
    shape, made, problems = plan_shape(saved_plan(root, plan_path))
    transition = TRANSITIONS[record_state(root, reader), shape]
    message = transition.message.format(made=made, left=len(CREATED) - made, problems=problems)
    if transition.outcome == REFUSE:
        raise Refused(message)
    return transition, message


def check_plan(root: Path, plan_path: Path, reader: str) -> None:
    """The owner sheet's check of the saved plan before the apply: refuse it, or report what its cell of ``TRANSITIONS`` lets the apply do."""
    _, message = decide(root, plan_path, reader)
    sys.stdout.write(f"access logging: {message}\n")


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("resolve", "remember", "verify", "check-plan"))
    parser.add_argument("plan", nargs="?", type=Path, help="check-plan and remember: the absolute path of the saved plan.")
    parser.add_argument("--access-logging")
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="The repository root (the E2E uses a synthetic one).")
    parsed = parser.parse_args(arguments)
    try:
        if parsed.command in ("check-plan", "remember"):
            if parsed.plan is None or parsed.access_logging is None:
                raise Refused(f"{parsed.command} needs --access-logging and the saved plan path")
            if parsed.command == "check-plan":
                check_plan(parsed.root, parsed.plan, parsed.access_logging)
            else:
                remember(parsed.root, parsed.plan, parsed.access_logging)
        elif parsed.command == "verify":
            if parsed.access_logging is None:
                raise Refused("verify needs --access-logging")
            verify(parsed.root, parsed.access_logging)
        else:
            sys.stdout.write(f"{resolve(parsed.root, parsed.access_logging)}\n")
    except Refused as refusal:
        sys.stderr.write(f"access logging: {refusal}\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
