"""The one key policy of the data key that a checkout approves: ``render`` writes it from the two committed tables and the deployment facts.

The key policy table (``infra/kms_key_policy.json``) holds the statements of the key policy in the order that ``infra/kms.tf`` writes them: each with its Sid,
its principal kinds, actions, condition and first stage. Each stage extends the previous one. The role table lists bucket and service roles,
delivery switches and lakehouse names. Both tables have closed shapes.

``render`` takes the tables and the deployment facts (account, region, project, environment, project user, approved administrators) and the stage, and no
plan, state or live value. It names exact ARNs and service principals, leaves out a statement that names no principal (the lifecycle statement while there is
no administrator) and refuses two principals of one IAM identity (kind and name, whatever the path; every delivery role counts, whatever its switch). The
cutover guard (``data_key_cutover.py``) admits a key policy only when it equals this rendering whole. ``infra/kms.tf`` renders the same document from the same
tables with one loop, and the Terraform tests compare its result with the golden files that ``golden --write`` writes:

    .venv/bin/python -m scripts.infrastructure.data_key_policy golden [--write]

Without ``--write`` the command names each golden file that the tables would render otherwise and exits 1.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from scripts.infrastructure.policy_form import ACTION, SID, unique_keys
from scripts.project_names import DEFAULT_PROJECT

REPO_ROOT = Path(__file__).resolve().parents[2]
POLICY_TABLE = Path("infra/kms_key_policy.json")
ROLE_TABLE = Path("infra/kms_key_roles.json")
KEY, ROLES_NAMED = "key", "roles-named"
# The stages in order: a statement is in the key policy from its stage on.
SERVICES_NAMED = "services-named"
PARAMETERS_NAMED = "parameters-named"
STAGES = (KEY, ROLES_NAMED, SERVICES_NAMED, PARAMETERS_NAMED)
# The kinds of principal of the key policy, with their display names.
KINDS = {
    "account_root": "the account root",
    "administrator": "the administrator",
    "project_user": "the project user",
    "reader_role": "a reader role",
    "writer_role": "a writer role",
    "volume_role": "a volume role",
    "log_role": "a log role",
    "alert_publisher_role": "an alert publisher",
    "parameter_reader_role": "a parameter reader",
    "parameter_writer_role": "a parameter writer",
    "autoscaling_service_role": "the Auto Scaling role",
    "logs_service": "CloudWatch Logs",
    "budgets_service": "Budgets",
}
SERVICE_ROLES = ("volume_role", "log_role", "alert_publisher_role", "parameter_reader_role", "parameter_writer_role")
SERVICE_PRINCIPALS = ("logs_service", "budgets_service")
VOLUME_CONDITIONS = ("through_ec2_in_the_account", "grant_through_ec2_in_the_account")
CONDITIONS = {
    "account_root": ("none",),
    "administrator": ("none", "through_s3_in_the_account"),
    "project_user": (
        "none",
        "through_s3_in_the_account",
        *VOLUME_CONDITIONS,
        "through_ecr_in_the_account",
        "through_logs_in_the_account",
        "through_sns_in_the_account",
        "for_the_project_parameters",
    ),
    "reader_role": ("through_s3",),
    "writer_role": ("through_s3",),
    "volume_role": VOLUME_CONDITIONS,
    "log_role": ("through_logs_in_the_account",),
    "alert_publisher_role": ("through_sns_in_the_account",),
    "parameter_reader_role": ("for_the_project_parameters",),
    "parameter_writer_role": ("for_the_project_parameters",),
    "autoscaling_service_role": ("none", "grant_for_an_aws_resource"),
    "logs_service": ("for_the_project_log_groups",),
    "budgets_service": ("from_the_account_budgets",),
}
STATEMENT_FIELDS = frozenset({"sid", "principal", "action", "condition", "from_stage"})
ROLE_FIELDS = frozenset({*SERVICE_ROLES, "reader_role", "writer_role", "delivery_writer_role", "lakehouse_role", "delivery_switch"})
LAKEHOUSE_KINDS = frozenset({"reader_role", "writer_role"})
SUFFIX = re.compile(r"[A-Za-z0-9_]+")
SWITCH = re.compile(r"[a-z0-9_]+")
IAM_NAME = re.compile(r"[A-Za-z0-9+=,.@_-]{1,64}")
ADMINISTRATOR = re.compile(r"(user|role)/([A-Za-z0-9_+=,.@-]+/)*([A-Za-z0-9_+=,.@-]+)")
POLICY_TABLE_REFUSAL = (
    f"the key policy table {POLICY_TABLE} cannot be read as a nonempty list of statements, each with exactly the fields {sorted(STATEMENT_FIELDS)}: an "
    f"alphanumeric Sid written once, a nonempty list of distinct principal kinds of {sorted(KINDS)}, a nonempty list of distinct kms actions, "
    "a condition allowed for its principal kinds "
    f"and stages in order from {list(STAGES)}"
)
ROLE_TABLE_REFUSAL = (
    f"the project role table {ROLE_TABLE} cannot be read as exactly {sorted(ROLE_FIELDS)}: the role name suffixes of the reader_role and the writer_role, "
    "each suffix once, each delivery role with the switches that create it, the committed value of each of those switches (true or false) and the "
    "lakehouse_role name suffixes of the reader_role and the writer_role, each a separate project role"
)
IDENTITY_REFUSAL = (
    "the administrator, the project user and the project roles are separate identities, and one identity is named twice (by kind and name, whatever the path)"
)
# The deployment of infra/tests/storage.tftest.hcl and of the pinned run of infra/iam/tests/data_key.tftest.hcl, with the administrators of each golden case.
GOLDEN_STORAGE = {"account": "111111111111", "region": "eu-west-1", "project": "example_project", "environment": "dev", "project_user": "example_project_dev"}
GOLDEN_ADMINISTRATORS = {
    "no_administrator": (),
    "one_administrator": ("role/example_admin",),
    "two_administrators": ("role/example_admin", "user/ops/example_second_admin"),
}
GOLDEN_IAM = {"project": DEFAULT_PROJECT, "environment": "dev"}
GOLDEN_FILES = (
    "infra/tests/data_key_policy_key.golden.json",
    "infra/tests/data_key_policy_roles_named.golden.json",
    "infra/iam/tests/data_key_roles.golden.json",
    "infra/tests/data_key_policy_services_named.golden.json",
    "infra/iam/tests/data_key_service_roles.golden.json",
    "infra/tests/data_key_policy_parameters_named.golden.json",
)


class PolicyRefused(ValueError):
    """A table outside its closed shape, or deployment facts whose identities are not separate."""


@dataclass(frozen=True)
class Statement:
    """One statement of the key policy table."""

    sid: str
    principal: tuple[str, ...]
    action: tuple[str, ...]
    condition: str
    from_stage: str


@dataclass(frozen=True)
class Tables:
    """The two committed tables in their closed shape."""

    statements: tuple[Statement, ...]
    readers: tuple[str, ...]
    writers: tuple[str, ...]
    delivery: Mapping[str, tuple[str, ...]]
    switches: Mapping[str, bool]
    services: Mapping[str, tuple[str, ...]]
    lakehouse: Mapping[str, str]


@dataclass(frozen=True)
class Facts:
    """The deployment that a key policy is rendered for: the account, region, project and environment of ``.env``, the project user (the project profile) and
    the approved state administrators (``role/NAME`` or ``user/NAME``, under any path)."""

    account: str
    region: str
    project: str
    environment: str
    project_user: str
    administrators: tuple[str, ...]


@dataclass(frozen=True)
class ProjectRoles:
    """The project roles of a deployment by name: those that bucket and service statements name (``named``, by kind, the delivery roles whose
    committed switches are on included) and every project role (``every``, every delivery role included, whatever its switch)."""

    named: Mapping[str, tuple[str, ...]]
    every: tuple[str, ...]


def read_table(root: Path, name: Path, refusal: str) -> object:
    """A table under ``root`` as JSON, a key written twice refused."""
    try:
        return cast(object, json.loads((root / name).read_text(encoding="utf-8"), object_pairs_hook=unique_keys))
    except (OSError, ValueError):
        raise PolicyRefused(refusal) from None


def distinct_strings(value: object, pattern: re.Pattern[str]) -> tuple[str, ...] | None:
    """A nonempty list of distinct strings that each match ``pattern``, or None."""
    if not isinstance(value, list) or not value or len(set(map(str, value))) != len(value):
        return None
    if not all(isinstance(item, str) and pattern.fullmatch(item) for item in value):
        return None
    return tuple(value)


def statement_of(item: object) -> Statement:
    if not isinstance(item, dict) or set(item) != STATEMENT_FIELDS:
        raise PolicyRefused(POLICY_TABLE_REFUSAL)
    sid, condition, stage = item["sid"], item["condition"], item["from_stage"]
    principal = distinct_strings(item["principal"], re.compile("|".join(KINDS)))
    action = distinct_strings(item["action"], ACTION)
    if (
        not (isinstance(sid, str) and SID.fullmatch(sid))
        or principal is None
        or action is None
        or any(condition not in CONDITIONS[kind] for kind in principal)
        or (len(principal) > 1 and any(kind in SERVICE_PRINCIPALS for kind in principal))
        or stage not in STAGES
    ):
        raise PolicyRefused(POLICY_TABLE_REFUSAL)
    return Statement(sid, principal, action, condition, stage)


def load(root: Path) -> Tables:
    """The two tables of the checkout at ``root`` in their closed shape. A table that cannot be read or has another shape is refused."""
    statements_table = read_table(root, POLICY_TABLE, POLICY_TABLE_REFUSAL)
    if not isinstance(statements_table, list) or not statements_table:
        raise PolicyRefused(POLICY_TABLE_REFUSAL)
    statements = tuple(statement_of(item) for item in statements_table)
    if len({statement.sid for statement in statements}) != len(statements):
        raise PolicyRefused(POLICY_TABLE_REFUSAL)
    order = [STAGES.index(row.from_stage) for row in statements]
    if order != sorted(order):
        raise PolicyRefused(POLICY_TABLE_REFUSAL)
    roles = read_table(root, ROLE_TABLE, ROLE_TABLE_REFUSAL)
    if not isinstance(roles, dict) or set(roles) != ROLE_FIELDS:
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    readers, writers = distinct_strings(roles["reader_role"], SUFFIX), distinct_strings(roles["writer_role"], SUFFIX)
    delivery, lakehouse, switches = roles["delivery_writer_role"], roles["lakehouse_role"], roles["delivery_switch"]
    if readers is None or writers is None or not isinstance(delivery, dict) or not delivery or not isinstance(switches, dict) or not switches:
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    needs = {suffix: distinct_strings(names, SWITCH) for suffix, names in delivery.items()}
    if (
        not all(SUFFIX.fullmatch(suffix) for suffix in delivery)
        or len({*readers, *writers, *delivery}) != len(readers) + len(writers) + len(delivery)
        or any(names is None for names in needs.values())
        or not all(SWITCH.fullmatch(name) and type(value) is bool for name, value in switches.items())
        or {name for names in needs.values() for name in names or ()} != set(switches)
        or not isinstance(lakehouse, dict)
        or set(lakehouse) != LAKEHOUSE_KINDS
        or not all(isinstance(name, str) and SUFFIX.fullmatch(name) for name in lakehouse.values())
    ):
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    services = {}
    for kind in SERVICE_ROLES:
        suffixes = distinct_strings(roles[kind], SUFFIX)
        if not suffixes:
            raise PolicyRefused(ROLE_TABLE_REFUSAL)
        services[kind] = suffixes
    return Tables(statements, readers, writers, {suffix: tuple(names or ()) for suffix, names in needs.items()}, dict(switches), services, dict(lakehouse))


def project_roles(tables: Tables, project: str, environment: str) -> ProjectRoles:
    """The project roles for a deployment as ``infra/kms.tf`` names them: ``PROJECT_SUFFIX`` for the lakehouse reader and writer of the role table and
    ``PROJECT_SUFFIX_ENVIRONMENT`` for each other suffix, the delivery roles in the order of their suffixes, each named while every switch that it needs is
    on. Two project roles of one name are refused."""

    def names(suffixes: Sequence[str]) -> tuple[str, ...]:
        return tuple(f"{project}_{suffix}_{environment}" for suffix in suffixes)

    lakehouse = {kind: f"{project}_{suffix}" for kind, suffix in tables.lakehouse.items()}
    delivery = sorted(tables.delivery)
    active = [suffix for suffix in delivery if all(tables.switches[name] for name in tables.delivery[suffix])]
    named = {
        "reader_role": (lakehouse["reader_role"], *names(tables.readers)),
        "writer_role": (lakehouse["writer_role"], *names(tables.writers), *names(active)),
    }
    named.update({kind: names(suffixes) for kind, suffixes in tables.services.items()})
    suffixes_all = dict.fromkeys([*tables.readers, *tables.writers, *delivery, *(suffix for group in tables.services.values() for suffix in group)])
    every = (lakehouse["reader_role"], lakehouse["writer_role"], *names(tuple(suffixes_all)))
    if len(set(every)) != len(every):
        raise PolicyRefused(ROLE_TABLE_REFUSAL)
    return ProjectRoles(named, every)


def principals(tables: Tables, facts: Facts) -> dict[str, tuple[str, tuple[str, ...]]]:
    """The principals of each kind by exact ARN. The administrators, the project user and every project role are separate identities: two of one kind and
    name, whatever the path, are refused."""
    if not all(ADMINISTRATOR.fullmatch(name) for name in facts.administrators):
        raise PolicyRefused("an approved administrator is not role/NAME or user/NAME")
    roles = project_roles(tables, facts.project, facts.environment)
    identities = [f"{name.split('/', 1)[0]}/{name.rsplit('/', 1)[1]}" for name in facts.administrators]
    identities += ["role/AWSServiceRoleForAutoScaling", f"user/{facts.project_user}", *(f"role/{name}" for name in roles.every)]
    if len(set(identities)) != len(identities):
        raise PolicyRefused(IDENTITY_REFUSAL)
    arn = f"arn:aws:iam::{facts.account}:"
    return {
        "account_root": ("AWS", (f"{arn}root",)),
        "administrator": ("AWS", tuple(f"{arn}{name}" for name in facts.administrators)),
        "project_user": ("AWS", (f"{arn}user/{facts.project_user}",)),
        "autoscaling_service_role": ("AWS", (f"{arn}role/aws-service-role/autoscaling.amazonaws.com/AWSServiceRoleForAutoScaling",)),
        "logs_service": ("Service", (f"logs.{facts.region}.amazonaws.com",)),
        "budgets_service": ("Service", ("budgets.amazonaws.com",)),
        **{kind: ("AWS", tuple(f"{arn}role/{name}" for name in names)) for kind, names in roles.named.items()},
    }


def conditions_for(facts: Facts) -> dict[str, Any]:
    grant = {"Bool": {"kms:GrantIsForAWSResource": "true"}}
    via = {
        service: {"StringEquals": {"kms:ViaService": f"{service}.{facts.region}.amazonaws.com", "kms:CallerAccount": facts.account}}
        for service in ("s3", "ec2", "logs", "sns", "ecr", "ssm")
    }
    return {
        "through_s3": {"StringEquals": {"kms:ViaService": f"s3.{facts.region}.amazonaws.com"}},
        **{f"through_{service}_in_the_account": condition for service, condition in via.items()},
        "grant_for_an_aws_resource": grant,
        "grant_through_ec2_in_the_account": {**via["ec2"], **grant},
        "for_the_project_log_groups": {
            "ArnLike": {"kms:EncryptionContext:aws:logs:arn": f"arn:aws:logs:{facts.region}:{facts.account}:log-group:{facts.project}_*_{facts.environment}"}
        },
        "for_the_project_parameters": {
            **via["ssm"],
            "ArnLike": {"kms:EncryptionContext:PARAMETER_ARN": f"arn:aws:ssm:{facts.region}:{facts.account}:parameter/{facts.project}/*"},
        },
        "from_the_account_budgets": {"StringEquals": {"aws:SourceAccount": facts.account}, "ArnLike": {"aws:SourceArn": f"arn:aws:budgets::{facts.account}:*"}},
    }


def render(tables: Tables, facts: Facts, stage: str) -> dict[str, Any]:
    """The key policy that the tables approve for the deployment ``facts`` at ``stage``: every statement of the table from its stage on, in the table's
    order, an Allow of its actions on the key (``Resource`` ``*``) to its AWS or service principals, with its condition. A statement that names no
    principal is left out."""
    if stage not in STAGES:
        raise PolicyRefused(f"no stage {stage!r}: the stages are {list(STAGES)}")
    named = principals(tables, facts)
    conditions = conditions_for(facts)
    statements = []
    for statement in tables.statements:
        arns = [arn for kind in statement.principal for arn in named[kind][1]]
        if STAGES.index(statement.from_stage) > STAGES.index(stage) or not arns:
            continue
        rendered: dict[str, Any] = {
            "Sid": statement.sid,
            "Effect": "Allow",
            "Principal": {named[statement.principal[0]][0]: arns},
            "Action": list(statement.action),
            "Resource": "*",
        }
        if statement.condition != "none":
            rendered["Condition"] = conditions[statement.condition]
        statements.append(rendered)
    document = {"Version": "2012-10-17", "Statement": statements}
    if len(json.dumps(document, separators=(",", ":"))) > 32768:
        raise PolicyRefused("the rendered key policy exceeds 32768 characters")
    return document


def service_roles(tables: Tables, project: str, environment: str, stage: str) -> dict[str, list[str]]:
    """The roles of each service kind that the key policy names at ``stage``, by name: the IAM stack's output ``data_key_service_roles``."""
    named = project_roles(tables, project, environment).named
    kinds = {kind for row in tables.statements if STAGES.index(row.from_stage) <= STAGES.index(stage) for kind in row.principal}
    return {kind: sorted(named[kind]) for kind in SERVICE_ROLES if kind in kinds}


def role_uses(tables: Tables, project: str, environment: str) -> dict[str, str]:
    """Each role that the key policy names with the roles named, by name, with its use of the key: the IAM stack's output ``data_key_roles``."""
    named = project_roles(tables, project, environment).named
    return {**dict.fromkeys(named["reader_role"], "read"), **dict.fromkeys(named["writer_role"], "write")}


def encoded(document: object) -> bytes:
    return (json.dumps(document, indent=2) + "\n").encode()


def golden(root: Path) -> dict[Path, bytes]:
    """The golden files that the tables of ``root`` render: the key policy at each stage for the deployment of the storage stack's tests, with no, one and
    two administrators, and the role map of the IAM stack's pinned run."""
    tables = load(root)
    policies = {
        stage: {case: render(tables, Facts(**GOLDEN_STORAGE, administrators=administrators), stage) for case, administrators in GOLDEN_ADMINISTRATORS.items()}
        for stage in STAGES
    }
    key_file, named_file, roles_file, services_file, service_roles_file, parameters_file = (Path(name) for name in GOLDEN_FILES)
    return {
        services_file: encoded(policies[SERVICES_NAMED]),
        parameters_file: encoded(policies[PARAMETERS_NAMED]),
        service_roles_file: encoded(service_roles(tables, **GOLDEN_IAM, stage=PARAMETERS_NAMED)),
        key_file: encoded(policies[KEY]),
        named_file: encoded(policies[ROLES_NAMED]),
        roles_file: encoded(role_uses(tables, **GOLDEN_IAM)),
    }


def main(arguments: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="The repository root whose tables and golden files are used.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("golden").add_argument("--write", action="store_true", help="Write the golden files instead of checking them.")
    parsed = parser.parse_args(arguments)
    root: Path = parsed.root
    try:
        files = golden(root)
    except PolicyRefused as refusal:
        sys.stderr.write(f"data key policy: {refusal}\n")
        return 2
    stale = [name for name, data in files.items() if not (root / name).is_file() or (root / name).read_bytes() != data]
    if parsed.write:
        for name in stale:
            (root / name).write_bytes(files[name])
        sys.stdout.write(f"data key policy: {len(stale)} golden file(s) written, {len(files) - len(stale)} current\n")
        return 0
    for name in stale:
        sys.stdout.write(f"data key policy: {name} is not what the tables render; run golden --write\n")
    return 1 if stale else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
