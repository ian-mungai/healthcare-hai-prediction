"""The reader of the access logs the owner approved for the storage stack, kept so that every later storage plan and apply carries the logging setting.

The storage stack turns server access logging of the project bucket on with two inputs, ``access_logging_enabled`` and ``access_logging_reader_principals``.
The logs go under ``data_bucket_logs/`` of the project bucket itself (``infra/logging.tf``), so turning them on changes three resources of that bucket in
place: its logging setting, its policy (the statements of the log prefix) and its lifecycle rules (the 30 day expiry). A storage plan rendered without the two
inputs removes the logging setting (``prevent_destroy`` in ``infra/logging.tf`` makes Terraform refuse that plan), so the wrapper
(``scripts/infrastructure/terraform.sh``) reads the approved reader from ``plans/access_logging/access_logging.json`` (ignored, owner only) and passes it to the
renderer on every storage render. The record holds the reader, a digest of the bucket and the account it was approved for (taken from ``.env``) and a status.
Run from the repository root:

    .venv/bin/python -m scripts.infrastructure.access_logging resolve [--access-logging role/NAME]
    .venv/bin/python -m scripts.infrastructure.access_logging remember --access-logging role/NAME PLAN
    .venv/bin/python -m scripts.infrastructure.access_logging verify --access-logging role/NAME
    .venv/bin/python -m scripts.infrastructure.access_logging check-plan --access-logging role/NAME PLAN

``resolve`` prints the reader the render must carry (empty when none is on record and none was given). A pending record counts here: a storage apply that
stopped part way may have made the logging setting already, so a plan without the reader would remove it. The reader stays no approval, and the apply of the
logging changes still needs ``--access-logging``. ``resolve`` refuses a different reader than the approved one and a record that belongs to another bucket or
account. ``check-plan`` is the owner sheet's check of the saved plan and ``remember`` is the wrapper's preparation of the apply of that plan. Both belong to
the stages ``key``, ``roles-named`` and ``services-named`` of the data key cutover (``data_key_cutover.py``) and are refused outside them: the key exists then
and no write is denied for its encryption. Both look up one cell of ``TRANSITIONS``: the record as found (none, pending or verified, for this reader or
another one) by the shape of the saved plan over the three logging changes (all three made by the plan; some made by the plan and the rest unchanged; all
unchanged; anything else, which includes a move, an import, a destroy of a resource of the old separate logging bucket, the write denies of the data key
switched on, a create of the key, any other resource or any other change inside the three resources). Each change is compared with what is approved: the
logging setting delivers into the project bucket under the prefix, the bucket policy gains the three statements of the log prefix for the reader and the
lifecycle rules gain the two rules of the logs, with everything else as it was. The cell refuses, or lets the apply go on and names the status ``remember``
writes before it: always ``pending``, which is no approval, so an apply that fails part way can be run again from the plan that makes the rest. ``verify``
runs after the apply exited 0: it reads the live bucket back (the project bucket logs into itself under ``data_bucket_logs/``, and its policy holds each
statement of the log prefix as ``infra/logging.tf`` writes it for the reader) and only then marks the record ``verified``. To change the reader, remove the
record by hand. A storage apply whose saved plan changes the logging runs this check whatever its options are (``data_key_cutover.classify``), so turning the
logs off needs a reviewed change of this guard beside the removal of ``prevent_destroy``. Exit code 0 is done, 2 is a refusal (the reason is on stderr).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

from scripts.infrastructure import data_key_cutover
from scripts.infrastructure.aws_answers import MalformedAnswer, member, optional_member, refusal_code
from scripts.infrastructure.data_key_cutover import LOGS_PREFIX, has_unknown, normal, stated
from scripts.infrastructure.render_project_config import OWNER_PRINCIPAL_RULE, owner_principal
from scripts.infrastructure.state_migration import keyless, unreviewed_changes
from scripts.infrastructure.state_protection import NO_POLICY, Deployment, Refused, Unmappable, load_deployment, normal_policy, s3_client

REPO_ROOT = Path(__file__).resolve().parents[2]
RECORD = Path("plans/access_logging/access_logging.json")
PENDING, VERIFIED = "pending", "verified"
# The resources that turning access logging on changes, as a saved plan names them (infra/logging.tf and infra/main.tf), with the actions each may have. The
# logging setting is created where the logs were off and updated where they went to the old separate logging bucket.
LOGGING_SETTING = "aws_s3_bucket_logging.data[0]"
POLICY = "aws_s3_bucket_policy.tls"
LIFECYCLE = "aws_s3_bucket_lifecycle_configuration.data"
TURNED_ON: Mapping[str, tuple[list[str], ...]] = MappingProxyType(
    {
        LOGGING_SETTING: (["create"], ["update"]),
        POLICY: (["update"],),
        LIFECYCLE: (["update"],),
    }
)
# The two lifecycle rules of the access logs as infra/main.tf writes them, in its order and without the fields a plan leaves empty.
LOG_RULES: tuple[dict[str, Any], ...] = (
    {
        "id": "expire_access_logs",
        "status": "Enabled",
        "filter": [{"prefix": LOGS_PREFIX}],
        "expiration": [{"days": 30}],
        "noncurrent_version_expiration": [{"noncurrent_days": 1}],
    },
    {"id": "clear_access_log_delete_markers", "status": "Enabled", "filter": [{"prefix": LOGS_PREFIX}], "expiration": [{"expired_object_delete_marker": True}]},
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
TURNS_ON, PART_MADE, ALL_MADE, ANYTHING_ELSE = "all three changed", "some changed, the rest unchanged", "all three unchanged", "anything else"
APPLY, READ_BACK, REFUSE = "apply", "read back", "refuse"


class Transition(NamedTuple):
    """One cell: the outcome, the status written before the apply (None for a refusal) and the sentence the guard reports or refuses with. The sentence may
    name {made}, the number of the three held unchanged, {left}, the number the plan makes, and {problems}, what makes a plan anything else."""

    outcome: str
    status: str | None
    message: str


TURNS_THE_LOGGING_ON = Transition(APPLY, PENDING, "the saved plan turns the access logging on in place and changes nothing else")
NOT_THE_REVIEWED_PLAN = Transition(
    REFUSE,
    None,
    "the saved plan must turn the access logging on in place (the logging setting, the bucket policy and the lifecycle rules of the project bucket, less what "
    "a pending run for this reader made) and change nothing else: {problems}",
)
NO_PENDING_RECORD = Transition(
    REFUSE, None, "the saved plan holds {made} of the three logging changes as made already; that needs a pending access logging record of this reader"
)
ANOTHER_READER = Transition(
    REFUSE, None, "the access logging record belongs to another reader; the reader is changed only by removing the record by hand (see the module notes)"
)
TRANSITIONS = MappingProxyType(
    {
        (ABSENT, TURNS_ON): TURNS_THE_LOGGING_ON,
        (ABSENT, PART_MADE): NO_PENDING_RECORD,
        (ABSENT, ALL_MADE): NO_PENDING_RECORD,
        (ABSENT, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (PENDING_THIS, TURNS_ON): TURNS_THE_LOGGING_ON,
        (PENDING_THIS, PART_MADE): Transition(APPLY, PENDING, "the saved plan makes the {left} logging changes not made yet and changes nothing else"),
        (PENDING_THIS, ALL_MADE): Transition(
            READ_BACK, PENDING, "the saved plan holds the three logging changes as made and changes nothing; the apply goes on to the read-back"
        ),
        (PENDING_THIS, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (PENDING_OTHER, TURNS_ON): ANOTHER_READER,
        (PENDING_OTHER, PART_MADE): ANOTHER_READER,
        (PENDING_OTHER, ALL_MADE): ANOTHER_READER,
        (PENDING_OTHER, ANYTHING_ELSE): ANOTHER_READER,
        (VERIFIED_THIS, TURNS_ON): Transition(
            APPLY,
            PENDING,
            "the saved plan turns the access logging on again in place; the record is pending again until the read-back",
        ),
        (VERIFIED_THIS, PART_MADE): Transition(
            REFUSE,
            None,
            "the saved plan holds {made} of the three logging changes as made already under a verified record of this reader; only a plan that makes all three "
            "is applied then, and a retry needs a pending record",
        ),
        (VERIFIED_THIS, ALL_MADE): Transition(
            REFUSE, None, "the saved plan changes nothing and the record of this reader is verified: the logging is on already"
        ),
        (VERIFIED_THIS, ANYTHING_ELSE): NOT_THE_REVIEWED_PLAN,
        (VERIFIED_OTHER, TURNS_ON): ANOTHER_READER,
        (VERIFIED_OTHER, PART_MADE): ANOTHER_READER,
        (VERIFIED_OTHER, ALL_MADE): ANOTHER_READER,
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


def resolve(root: Path, given: str | None, *, pending: bool = False) -> str:
    """The approved reader (a verified record), or the given one when none is approved yet. With ``pending``, as every storage render asks, the reader of a
    pending record stands in when none is approved or given. A different reader than the approved one is refused, and so is a record of another deployment."""
    if given is not None and not owner_principal(given):
        raise Refused(f"--access-logging takes {OWNER_PRINCIPAL_RULE}")
    path = root / RECORD
    found = load(path, load_deployment(root).digest) if path.is_file() else None
    approved = found[0] if found is not None and found[1] == VERIFIED else None
    if approved is not None and given is not None and given != approved:
        raise Refused("--access-logging differs from the approved access logging reader on record; the logging reader is not changed here")
    return given or approved or (found[0] if pending and found is not None else "")


def remember(root: Path, plan_path: Path, given: str) -> None:
    """Before the apply of the saved plan: refuse it, or write the status its cell of ``TRANSITIONS`` names for the reader."""
    transition, _ = decide(root, plan_path, given)
    if transition.status is None:
        raise Refused("the apply is not prepared: the saved plan was not accepted")
    write(root / RECORD, given, load_deployment(root).digest, transition.status)


def live_policy(target: Deployment) -> str:
    """The live policy of the project bucket, as S3 answers it. A missing policy or an unreadable one is a refusal."""
    try:
        return member(s3_client(target).get_bucket_policy(Bucket=target.bucket), "Policy", str)
    except MalformedAnswer:
        raise Refused("the live bucket policy was answered without its text, so the access logging cannot be confirmed") from None
    except Exception as error:
        raise Refused(
            "the live project bucket has no policy after the apply"
            if refusal_code(error) in NO_POLICY
            else "the live bucket policy could not be read, so the access logging cannot be confirmed"
        ) from None


def expected_statements(target: Deployment, reader: str) -> list[dict[str, Any]]:
    """The statements of the log prefix that ``infra/logging.tf`` writes into the policy of the project bucket for the reader."""
    bucket = f"arn:aws:s3:::{target.bucket}"
    logs = f"{bucket}/{LOGS_PREFIX}*"
    return [
        {
            "Sid": "DenyLogPrefixWritesExceptLogDelivery",
            "Effect": "Deny",
            "Principal": "*",
            "Action": ["s3:PutObject"],
            "Resource": [logs],
            "Condition": {"StringNotEquals": {"aws:PrincipalServiceName": "logging.s3.amazonaws.com"}},
        },
        {
            "Sid": "AllowLogDeliveryFromTheProjectBucket",
            "Effect": "Allow",
            "Principal": {"Service": "logging.s3.amazonaws.com"},
            "Action": "s3:PutObject",
            "Resource": logs,
            "Condition": {"ArnLike": {"aws:SourceArn": bucket}, "StringEquals": {"aws:SourceAccount": target.account}},
        },
        {
            "Sid": "DenyLogReadsToEveryoneElse",
            "Effect": "Deny",
            "Principal": "*",
            "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAttributes", "s3:GetObjectTagging", "s3:GetObjectVersionTagging"],
            "Resource": [logs],
            "Condition": {"ArnNotLike": {"aws:PrincipalArn": [f"arn:aws:iam::{target.account}:{reader}"]}},
        },
    ]


def read_back(target: Deployment, reader: str) -> None:
    """Refuse unless the live project bucket logs into itself under the logs prefix and its policy holds each statement of the log prefix, compared
    whole in canonical form (``normal_policy``), as ``infra/logging.tf`` writes it for the reader: only the log delivery may write there, and reading the logs
    is denied to everyone else. The other statements of the policy (transport, state, data key) belong to their own checks."""
    try:
        enabled = optional_member(s3_client(target).get_bucket_logging(Bucket=target.bucket), "LoggingEnabled", dict)  # S3 leaves it out while logging is off
        delivery = None if enabled is None else tuple(member(enabled, name, str) for name in ("TargetBucket", "TargetPrefix"))
    except Exception:
        raise Refused("the live logging setting of the project bucket could not be read, so the access logging cannot be confirmed") from None
    if delivery != (target.bucket, LOGS_PREFIX):
        raise Refused(f"the live project bucket does not deliver its access logs to itself under {LOGS_PREFIX}")
    try:
        live = normal_policy(live_policy(target)).statements
    except Unmappable as problem:
        raise Refused(f"the live bucket policy cannot be mapped exactly ({problem}), so the statements of the log prefix cannot be confirmed") from None
    wanted = normal_policy(json.dumps({"Version": "2012-10-17", "Statement": expected_statements(target, reader)})).statements
    for sid, statement in wanted.items():
        if live.get(sid) != statement:
            raise Refused(f"the live bucket policy does not hold the statement {sid} of infra/logging.tf for the approved reader")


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


def policy_problem(change: Mapping[str, Any], target: Deployment, reader: str) -> str | None:
    """Why the update of the bucket policy is not the approved one, or None: the policy gains or keeps the three statements of the log prefix as
    ``infra/logging.tf`` writes them for the reader, and every other statement, their order and every other attribute stay. A statement of
    the log prefix that the bucket holds with other content is not replaced."""
    before, after = change.get("before"), change.get("after")
    if not isinstance(before, dict) or not isinstance(after, dict) or has_unknown(change.get("after_unknown")):
        return "its bucket policy before and after cannot be compared"
    try:
        old, new = json.loads(before["policy"]), json.loads(after["policy"])
        old_statements, new_statements = list(old["Statement"]), list(new["Statement"])
        sids = [statement.get("Sid") for statement in (*old_statements, *new_statements)]
    except (KeyError, TypeError, ValueError, AttributeError):
        return "its bucket policy cannot be read"
    expected = expected_statements(target, reader)
    log_sids = [statement["Sid"] for statement in expected]

    def others(statements: list[dict[str, Any]]) -> list[object]:
        return [normal(statement) for statement in statements if statement.get("Sid") not in log_sids]

    approved = [normal(statement) for statement in expected]

    if not sids or others(old_statements) != others(new_statements) or normal({**old, "Statement": None}) != normal({**new, "Statement": None}):
        return "its bucket policy changes a statement other than the three statements of the log prefix"
    if any(normal(statement) not in approved for statement in old_statements if statement.get("Sid") in log_sids):
        return "its bucket policy replaces a statement of the log prefix that the bucket holds with other content"
    if [normal(statement) for statement in new_statements if statement.get("Sid") in log_sids] != approved:
        return "its bucket policy does not hold the three statements of the log prefix once each, as infra/logging.tf writes them for the reader"
    if {key: value for key, value in before.items() if key != "policy"} != {key: value for key, value in after.items() if key != "policy"}:
        return "its bucket policy resource changes an attribute other than the policy"
    return None


def lifecycle_problem(change: Mapping[str, Any], target: Deployment, reader: str) -> str | None:
    """Why the update of the lifecycle rules is not the approved one, or None: the two rules of the access logs as ``infra/main.tf`` writes them, and every
    other rule and attribute as it was. A rule of the access logs that the bucket holds with other content is not replaced."""
    before, after = change.get("before"), change.get("after")
    if not isinstance(before, dict) or not isinstance(after, dict) or has_unknown(change.get("after_unknown")):
        return "its lifecycle rules before and after cannot be compared"
    old, new = before.get("rule"), after.get("rule")
    if not isinstance(old, list) or not isinstance(new, list) or not all(isinstance(rule, dict) for rule in (*old, *new)):
        return "its lifecycle rules cannot be read"
    log_ids = [rule["id"] for rule in LOG_RULES]
    if [rule for rule in old if rule.get("id") not in log_ids] != [rule for rule in new if rule.get("id") not in log_ids]:
        return "its lifecycle rules change a rule other than the two rules of the access logs"
    if any(stated(rule) not in LOG_RULES for rule in old if rule.get("id") in log_ids):
        return "its lifecycle rules replace a rule of the access logs that the bucket holds with other content"
    if [stated(rule) for rule in new if rule.get("id") in log_ids] != list(LOG_RULES):
        return "its lifecycle rules do not hold the two rules of the access logs once each, as infra/main.tf writes them"
    if {key: value for key, value in before.items() if key != "rule"} != {key: value for key, value in after.items() if key != "rule"}:
        return "its lifecycle rules resource changes an attribute other than the rules"
    return None


def setting_problem(change: Mapping[str, Any], target: Deployment, reader: str) -> str | None:
    """Why the change of the logging setting is not the approved one, or None. Every field of the resource is compared: an update changes the target bucket to
    the project bucket and nothing else, and a create delivers the logs of the project bucket into it under the logs prefix and states no other field (no
    object key format, no grant, no expected owner). Only what AWS fills in on a create (the id and the region of the deployment) may be left to it."""
    before, after, unknown = change.get("before"), change.get("after"), change.get("after_unknown")
    computed = ("id", "region") if before is None else ()
    marks = {name: mark for name, mark in unknown.items() if name not in computed} if isinstance(unknown, dict) else unknown
    if not isinstance(after, dict) or not (before is None or isinstance(before, dict)) or has_unknown(marks):
        return "its logging setting cannot be compared"
    approved = {"bucket": target.bucket, "target_bucket": target.bucket, "target_prefix": LOGS_PREFIX}
    if any(after.get(name) != value for name, value in approved.items()):
        return f"its logging setting does not deliver the access logs of the project bucket into it under {LOGS_PREFIX}"
    if before is None:
        given = stated(after)
        other = {name for name in given if name not in (*approved, *computed)} if isinstance(given, dict) else set()
        if after.get("region") not in (None, target.region):
            other.add("region")
    else:
        other = {name for name in {*before, *after} if name != "target_bucket" and before.get(name) != after.get(name)}
    if other:
        return f"its logging setting changes more than the target bucket of the access logs: {', '.join(sorted(other))}"
    return None


DELTAS: Mapping[str, Callable[[Mapping[str, Any], Deployment, str], str | None]] = MappingProxyType(
    {LOGGING_SETTING: setting_problem, POLICY: policy_problem, LIFECYCLE: lifecycle_problem}
)


def plan_shape(plan: dict[str, Any], target: Deployment, reader: str) -> tuple[str, int, str]:
    """The shape of the saved plan, the number of the three logging resources it holds unchanged and, for anything else, what makes it so (addresses without
    their instance keys). Only a complete plan made with the write denies switched off, whose only changes are the approved logging changes, has one of the
    three accepted shapes."""
    try:
        bodies = {str(change["address"]): dict(change["change"]) for change in plan.get("resource_changes", [])}
        actions = {address: list(body["actions"]) for address, body in bodies.items()}
        unreviewed = unreviewed_changes(plan)
    except (KeyError, TypeError, ValueError, AttributeError):
        raise Refused("the saved plan holds no readable resource changes") from None
    if plan.get("errored") or not plan.get("complete"):
        return ANYTHING_ELSE, 0, "only a complete, successful saved plan may be applied"
    destroyed = sorted(
        keyless(address) for address, change in actions.items() if data_key_cutover.OLD_LOGGING_RESOURCE.fullmatch(address) and "delete" in change
    )
    if destroyed:
        return (
            ANYTHING_ELSE,
            0,
            f"it destroys resources of the old separate logging bucket ({', '.join(destroyed)}); take them out of the state first with terraform state rm "
            "(docs/terraform_state_migration.md, data key cutover) and plan again",
        )
    if not data_key_cutover.requirement_off(plan):
        return (
            ANYTHING_ELSE,
            0,
            "data_key_writes_required is not false; the write denies of the data key come only at the last cutover step, so plan with --data-key-cutover",
        )
    made = [address for address in TURNED_ON if actions.get(address) == ["no-op"]]
    changes = {address: change for address, change in actions.items() if change not in UNCHANGED}
    missing = sorted(keyless(address) for address in TURNED_ON if address not in made and address not in changes)
    other = [*unreviewed, *sorted(f"{keyless(address)} {' '.join(change)}" for address, change in changes.items() if change not in TURNED_ON.get(address, ()))]
    for address, change in changes.items():
        problem = DELTAS[address](bodies[address], target, reader) if change in TURNED_ON.get(address, ()) else None
        if problem:
            other.append(problem)
    if missing or other:
        return ANYTHING_ELSE, len(made), f"missing {missing or 'none'}, other changes {other or 'none'}"
    if not made:
        return TURNS_ON, 0, ""
    return (ALL_MADE if len(made) == len(TURNED_ON) else PART_MADE), len(made), ""


def decide(root: Path, plan_path: Path, reader: str) -> tuple[Transition, str]:
    """The cell of ``TRANSITIONS`` for the record as found and the saved plan, with its sentence. A refusing cell raises ``Refused`` with that sentence, and so
    does a data key cutover that is not at one of its stages ``key``, ``roles-named`` or ``services-named``."""
    if not owner_principal(reader):
        raise Refused(f"--access-logging takes {OWNER_PRINCIPAL_RULE}")
    plan = data_key_cutover.saved_plan(root, plan_path)
    target = load_deployment(root)
    held = data_key_cutover.load(root, target)
    if held is None or held.stage not in data_key_cutover.KEYED:
        raise Refused(
            "the access logging migration needs the stage key, roles-named or services-named of the data key cutover; the recorded stage is "
            f"{held.stage if held else 'none'} "
            "(docs/terraform_state_migration.md, data key cutover)"
        )
    shape, made, problems = plan_shape(plan, target, reader)
    transition = TRANSITIONS[record_state(root, reader), shape]
    message = transition.message.format(made=made, left=len(TURNED_ON) - made, problems=problems)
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
            sys.stdout.write(f"{resolve(parsed.root, parsed.access_logging, pending=True)}\n")
    except Refused as refusal:
        sys.stderr.write(f"access logging: {refusal}\n")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
